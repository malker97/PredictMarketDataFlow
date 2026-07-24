//! Asynchronous Redis materialized views for the in-memory order books.
//!
//! Book application only calls [`RedisPublisherHandle::notify_asset`], which uses `try_send` and
//! never awaits Redis. The publisher task coalesces intents by asset, reads the latest
//! [`SharedBookSet`] state, and writes top-of-book plus an optional verified snapshot.

use std::collections::{btree_map::Entry, BTreeMap};
use std::fmt;
use std::future::{pending, Future};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, TryLockError};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use pm_core::types::{BookLevel, Price};
use pm_orderbook::{DirtyReason, OrderBook, SyncState, SyncStateKind, VerifiedWsHashEntry};
use serde::{Deserialize, Serialize};
use thiserror::Error;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio::time::{interval, sleep, sleep_until, timeout, Instant, MissedTickBehavior};

use crate::discovery::DiscoveredMarket;
use crate::metrics::MetricsHandle;
use crate::ws::SharedBookSet;

/// Schema version embedded in every v2 JSON materialized view.
pub const REDIS_VIEW_SCHEMA_VERSION: u8 = 1;

/// Redis key for one asset's top-of-book and consistency state.
#[must_use]
pub fn asset_top_key(asset_id: &str) -> String {
    format!("pm:v2:{{asset:{asset_id}}}:top")
}

/// Redis key for one asset's latest hash-verified full snapshot.
#[must_use]
pub fn asset_snapshot_key(asset_id: &str) -> String {
    format!("pm:v2:{{asset:{asset_id}}}:snapshot")
}

/// Redis key for the complete market catalog of one daemon source.
#[must_use]
pub fn source_catalog_key(source: &str) -> String {
    format!("pm:v2:catalog:{source}")
}

/// One outcome entry in a source catalog market.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RedisCatalogOutcome {
    /// Human-readable Gamma outcome label.
    pub label: String,
    /// CLOB outcome token / asset id.
    pub asset_id: String,
}

/// One binary market in a source catalog.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RedisCatalogMarket {
    /// Polymarket condition identifier.
    pub condition_id: String,
    /// Parent event slug.
    pub event_slug: String,
    /// Market slug.
    pub slug: String,
    /// Human-readable question.
    pub question: String,
    /// Gamma end time, when supplied.
    pub end_time: Option<String>,
    /// Positive and negative outcomes, in that order.
    pub outcomes: [RedisCatalogOutcome; 2],
    /// Minimum price increment, preserving the source decimal spelling.
    pub tick_size: Option<String>,
    /// Negative-risk flag from Gamma.
    pub neg_risk: Option<bool>,
}

/// Source-scoped catalog consumed by validators and dashboards.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RedisCatalogDocument {
    /// JSON schema revision.
    pub schema_version: u8,
    /// Stable daemon source name.
    pub source: String,
    /// Local wall-clock publication timestamp.
    pub published_at_ms: u64,
    /// Markets sorted by condition id.
    pub markets: Vec<RedisCatalogMarket>,
}

/// One source catalog Redis write request.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RedisCatalogWrite {
    /// Source-scoped key.
    pub key: String,
    /// Compact serialized [`RedisCatalogDocument`].
    pub json: String,
    /// Catalog lifetime in whole seconds; `None` preserves a persistent key.
    pub ttl_seconds: Option<u64>,
}

/// Redis key for a source-scoped legacy-compatible runtime health hash.
#[must_use]
pub fn runtime_health_key(source: &str, component: HealthComponent) -> String {
    format!("pm:v1:runtime:{source}:{}", component.as_str())
}

/// Stable synchronization-state spelling carried by the top-level Redis document.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub enum RedisSyncState {
    /// The complete local book passed hash verification.
    Synced,
    /// A normal price-change batch is awaiting boundary or timeout verification.
    Pending,
    /// The local book is unsafe and consumers must fail closed.
    Dirty,
    /// A controlled full snapshot rebase is in progress.
    Resyncing,
}

/// Structured reason attached to a non-Synced Redis top document.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum RedisSyncReason {
    /// A price-change batch is still being accumulated.
    BatchPending {
        /// Exchange timestamp identifying the batch.
        timestamp: String,
        /// Server-provided batch-final hash.
        expected_hash: String,
    },
    /// The server and locally calculated hashes differed.
    HashMismatch {
        /// Hash supplied by the server.
        expected: String,
        /// Hash calculated from the local book.
        actual: String,
    },
    /// An incremental event moved backward.
    StaleEvent {
        /// Timestamp already installed.
        current_timestamp: String,
        /// Timestamp carried by the rejected event.
        event_timestamp: String,
    },
    /// The market-data transport disconnected.
    Disconnected,
    /// A snapshot moved backward relative to the current watermark.
    SnapshotRollback {
        /// Current timestamp or resync epoch.
        current_timestamp: String,
        /// Timestamp carried by the rejected snapshot.
        snapshot_timestamp: String,
    },
    /// An upper layer explicitly invalidated the book.
    ExternalMark,
    /// A low-rate audit proved that REST and an unchanged Synced mirror persistently disagreed.
    PersistentRestMismatch {
        /// Timestamp of the captured mirror.
        local_timestamp: String,
        /// Hash authorizing the captured mirror.
        local_hash: String,
        /// Timestamp of the repeated REST reference.
        rest_timestamp: String,
        /// Independently verified REST hash.
        rest_hash: String,
    },
    /// A state-changing event omitted its hash.
    MissingHash,
    /// Required metadata for hash calculation was unavailable.
    HashUnavailable {
        /// Human-readable hash calculation failure.
        detail: String,
    },
    /// One event supplied incompatible final hashes.
    ConflictingHashes {
        /// First hash in the event.
        first: String,
        /// Conflicting hash in the same event.
        second: String,
    },
    /// A controlled resync is waiting for a snapshot at or after this epoch.
    Resyncing {
        /// Snapshot timestamp watermark.
        epoch: String,
    },
}

/// Compact JSON value stored at [`asset_top_key`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct RedisTopDocument {
    /// JSON schema revision.
    pub schema_version: u8,
    /// Process-local monotonic publication revision.
    pub view_version: u64,
    /// Outcome asset identifier.
    pub asset_id: String,
    /// Condition identifier.
    pub condition_id: String,
    /// Most recent exchange timestamp installed in the local book.
    pub timestamp: Option<String>,
    /// Local wall-clock publication timestamp.
    pub published_at_ms: u64,
    /// Whether the view is verified, dirty, or being resynchronized.
    pub sync_state: RedisSyncState,
    /// First dirty reason or current resync epoch.
    pub sync_reason: Option<RedisSyncReason>,
    /// Elapsed duration of the current Dirty interval.
    pub dirty_for_ms: Option<u64>,
    /// Hash authorizing this exact view; non-null only while Synced.
    pub last_verified_hash: Option<String>,
    /// Highest-priced bid including size.
    pub best_bid: Option<BookLevel>,
    /// Lowest-priced ask including size.
    pub best_ask: Option<BookLevel>,
    /// Non-negative best-ask minus best-bid spread.
    pub spread: Option<Price>,
}

/// Compact JSON value stored at [`asset_snapshot_key`] only for a Synced book.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct RedisSnapshotDocument {
    /// JSON schema revision.
    pub schema_version: u8,
    /// Same revision as the top document written in the transaction.
    pub view_version: u64,
    /// Outcome asset identifier.
    pub asset_id: String,
    /// Condition identifier.
    pub condition_id: String,
    /// Exchange timestamp of this complete book.
    pub timestamp: String,
    /// Local wall-clock publication timestamp.
    pub published_at_ms: u64,
    /// Always `Synced`; included so a snapshot remains self-describing.
    pub sync_state: RedisSyncState,
    /// Full-book hash verified by `pm-orderbook`.
    pub last_verified_hash: String,
    /// Current-session same-timestamp verified WS delta chain used to identify REST prefixes.
    pub verified_ws_hash_chain: Vec<VerifiedWsHashEntry>,
    /// Bids from best price to worst price.
    pub bids: Vec<BookLevel>,
    /// Asks from best price to worst price.
    pub asks: Vec<BookLevel>,
}

/// Optional snapshot command bundled with a top write.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RedisSnapshotWrite {
    /// Snapshot key.
    pub key: String,
    /// Compact serialized [`RedisSnapshotDocument`].
    pub json: String,
    /// Snapshot lifetime in whole seconds.
    pub ttl_seconds: u64,
}

/// One atomic per-asset Redis write request.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RedisAssetWrite {
    /// Top-of-book key.
    pub top_key: String,
    /// Compact serialized [`RedisTopDocument`].
    pub top_json: String,
    /// Top-document lifetime in whole seconds; `None` preserves a persistent key.
    pub top_ttl_seconds: Option<u64>,
    /// Present only when the source book is Synced.
    pub snapshot: Option<RedisSnapshotWrite>,
}

/// One legacy-compatible health hash update.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RedisHealthWrite {
    /// `pm:v1:runtime:{source}:...` key.
    pub key: String,
    /// String hash fields passed to `HSET`.
    pub fields: BTreeMap<String, String>,
    /// Health-key lifetime in whole seconds.
    pub ttl_seconds: u64,
}

/// Error returned by an injectable Redis client.
#[derive(Clone, Debug, Error, PartialEq, Eq)]
#[error("Redis materialized-view write failed: {message}")]
pub struct RedisViewError {
    message: String,
}

impl RedisViewError {
    /// Builds a transport or mock error without depending on redis-rs internals.
    #[must_use]
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}

/// Boxed asynchronous result used by [`RedisViewClient`].
pub type RedisViewFuture<'a> =
    Pin<Box<dyn Future<Output = Result<(), RedisViewError>> + Send + 'a>>;

/// Injectable Redis boundary. Catalog writes default to a no-op for source-compatible fakes.
pub trait RedisViewClient: Send + Sync {
    /// Atomically writes one top document and, when present, its verified snapshot.
    fn write_asset<'a>(&'a self, write: &'a RedisAssetWrite) -> RedisViewFuture<'a>;

    /// Pipelines the three legacy-compatible health hash heartbeats.
    fn write_health<'a>(&'a self, writes: &'a [RedisHealthWrite]) -> RedisViewFuture<'a>;

    /// Replaces one source catalog. The default keeps existing injectable fakes source compatible.
    fn write_catalog<'a>(&'a self, _write: &'a RedisCatalogWrite) -> RedisViewFuture<'a> {
        Box::pin(async { Ok(()) })
    }

    /// Discards any cached connection after a failure or operation timeout.
    fn invalidate(&self) {}
}

#[derive(Debug)]
struct RedisClientInner {
    client: ::redis::Client,
    connection: Mutex<Option<::redis::aio::MultiplexedConnection>>,
}

/// redis-rs production implementation of [`RedisViewClient`].
#[derive(Clone, Debug)]
pub struct RedisMaterializedViewClient {
    inner: Arc<RedisClientInner>,
}

impl RedisMaterializedViewClient {
    /// Parses a Redis URL without opening a connection.
    pub fn from_url(url: &str) -> Result<Self, RedisViewError> {
        let client =
            ::redis::Client::open(url).map_err(|error| RedisViewError::new(error.to_string()))?;
        Ok(Self {
            inner: Arc::new(RedisClientInner {
                client,
                connection: Mutex::new(None),
            }),
        })
    }

    async fn connection(&self) -> Result<::redis::aio::MultiplexedConnection, RedisViewError> {
        if let Some(connection) = lock_recover(&self.inner.connection).clone() {
            return Ok(connection);
        }

        let connection = self
            .inner
            .client
            .get_multiplexed_tokio_connection()
            .await
            .map_err(|error| RedisViewError::new(error.to_string()))?;
        let mut slot = lock_recover(&self.inner.connection);
        let stored = slot.get_or_insert_with(|| connection.clone());
        Ok(stored.clone())
    }

    async fn execute(&self, pipeline: &::redis::Pipeline) -> Result<(), RedisViewError> {
        let mut connection = self.connection().await?;
        let result: ::redis::RedisResult<()> = pipeline.query_async(&mut connection).await;
        match result {
            Ok(()) => Ok(()),
            Err(error) => {
                self.invalidate();
                Err(RedisViewError::new(error.to_string()))
            }
        }
    }
}

impl RedisViewClient for RedisMaterializedViewClient {
    fn write_asset<'a>(&'a self, write: &'a RedisAssetWrite) -> RedisViewFuture<'a> {
        Box::pin(async move {
            let mut pipeline = ::redis::pipe();
            pipeline.atomic();
            let top_command = pipeline.cmd("SET").arg(&write.top_key).arg(&write.top_json);
            if let Some(ttl_seconds) = write.top_ttl_seconds {
                top_command.arg("EX").arg(ttl_seconds);
            }
            top_command.ignore();
            if let Some(snapshot) = &write.snapshot {
                pipeline
                    .cmd("SET")
                    .arg(&snapshot.key)
                    .arg(&snapshot.json)
                    .arg("EX")
                    .arg(snapshot.ttl_seconds)
                    .ignore();
            }
            self.execute(&pipeline).await
        })
    }

    fn write_health<'a>(&'a self, writes: &'a [RedisHealthWrite]) -> RedisViewFuture<'a> {
        Box::pin(async move {
            if writes.is_empty() {
                return Ok(());
            }
            let mut pipeline = ::redis::pipe();
            for write in writes {
                let command = pipeline.cmd("HSET").arg(&write.key);
                for (field, value) in &write.fields {
                    command.arg(field).arg(value);
                }
                command.ignore();
                pipeline
                    .cmd("EXPIRE")
                    .arg(&write.key)
                    .arg(write.ttl_seconds)
                    .ignore();
            }
            self.execute(&pipeline).await
        })
    }

    fn write_catalog<'a>(&'a self, write: &'a RedisCatalogWrite) -> RedisViewFuture<'a> {
        Box::pin(async move {
            let mut pipeline = ::redis::pipe();
            let command = pipeline.cmd("SET").arg(&write.key).arg(&write.json);
            if let Some(ttl_seconds) = write.ttl_seconds {
                command.arg("EX").arg(ttl_seconds);
            }
            command.ignore();
            self.execute(&pipeline).await
        })
    }

    fn invalidate(&self) {
        *lock_recover(&self.inner.connection) = None;
    }
}

/// Kind of in-memory change that produced a publication intent.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RedisPublishChange {
    /// Price levels or top-of-book changed.
    BookChanged,
    /// Only synchronization or lifecycle state changed.
    StateChanged,
}

/// Legacy runtime health component suffix.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum HealthComponent {
    /// Market WebSocket connection and subscription status.
    MarketWs,
    /// Market discovery status.
    Discovery,
    /// Hash-validation and dirty-book status.
    OrderbookValidation,
}

impl HealthComponent {
    const ALL: [Self; 3] = [Self::MarketWs, Self::Discovery, Self::OrderbookValidation];

    const fn as_str(self) -> &'static str {
        match self {
            Self::MarketWs => "market_ws",
            Self::Discovery => "discovery",
            Self::OrderbookValidation => "orderbook_validation",
        }
    }
}

/// Caller-supplied component status retained and refreshed by periodic heartbeats.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RedisRuntimeHealth {
    /// Legacy `state` field.
    pub state: String,
    /// Additional component-specific string fields.
    pub fields: BTreeMap<String, String>,
}

impl RedisRuntimeHealth {
    /// Creates a status with no component-specific fields.
    #[must_use]
    pub fn new(state: impl Into<String>) -> Self {
        Self {
            state: state.into(),
            fields: BTreeMap::new(),
        }
    }

    /// Adds one component-specific string field.
    #[must_use]
    pub fn with_field(mut self, field: impl Into<String>, value: impl Into<String>) -> Self {
        self.fields.insert(field.into(), value.into());
        self
    }
}

/// Bounded queue, TTL, heartbeat, timeout, and retry settings.
#[derive(Clone, Debug)]
pub struct RedisPublisherConfig {
    /// Legacy source name embedded in health keys.
    pub source: String,
    /// Maximum number of publication intents buffered in Tokio's channel.
    pub channel_capacity: usize,
    /// Short batching window used to coalesce repeated asset intents.
    pub coalesce_window: Duration,
    /// TTL applied to top documents; zero preserves persistent keys.
    pub top_ttl: Duration,
    /// TTL applied only to verified full snapshots.
    pub snapshot_ttl: Duration,
    /// TTL applied to legacy runtime health hashes.
    pub health_ttl: Duration,
    /// Interval at which cached health states are refreshed.
    pub heartbeat_interval: Duration,
    /// Interval between all-asset freshness republishes; zero disables them.
    pub republish_interval: Duration,
    /// Maximum duration of one injected Redis operation.
    pub operation_timeout: Duration,
    /// Delay after the first failed operation.
    pub initial_backoff: Duration,
    /// Upper bound for exponential retry delay.
    pub max_backoff: Duration,
}

impl Default for RedisPublisherConfig {
    fn default() -> Self {
        let republish_interval = Duration::from_secs(60);
        Self {
            source: "pm-marketdata".to_owned(),
            channel_capacity: 1_024,
            coalesce_window: Duration::from_millis(2),
            top_ttl: republish_interval.saturating_mul(3),
            snapshot_ttl: Duration::from_secs(60 * 60),
            health_ttl: Duration::from_secs(90),
            heartbeat_interval: Duration::from_secs(30),
            republish_interval,
            operation_timeout: Duration::from_secs(2),
            initial_backoff: Duration::from_millis(100),
            max_backoff: Duration::from_secs(30),
        }
    }
}

/// Invalid publisher configuration.
#[derive(Clone, Debug, Error, PartialEq, Eq)]
pub enum RedisPublisherConfigError {
    /// Source names form part of a Redis key and must be simple, non-empty tokens.
    #[error("Redis publisher source must use only ASCII letters, digits, '.', '_', or '-'")]
    InvalidSource,
    /// A bounded channel must admit at least one intent.
    #[error("Redis publisher channel_capacity must be greater than zero")]
    ZeroChannelCapacity,
    /// Redis `EX` uses whole seconds, so sub-second TTLs are invalid.
    #[error(
        "Redis publisher non-zero top TTL and snapshot/health TTLs must be at least one second"
    )]
    TtlBelowOneSecond,
    /// A live asset must be republished before its top key can expire.
    #[error("Redis publisher top TTL must be zero or strictly greater than republish interval")]
    TopTtlNotAboveRepublishInterval,
    /// A zero duration would make the health heartbeat spin or never bound an operation.
    #[error(
        "Redis publisher health heartbeat, timeout, and initial backoff must be greater than zero"
    )]
    ZeroDuration,
    /// The retry cap cannot be below the first delay.
    #[error("Redis publisher max_backoff must be at least initial_backoff")]
    BackoffCapTooSmall,
}

impl RedisPublisherConfig {
    fn validate(&self) -> Result<(), RedisPublisherConfigError> {
        if self.source.is_empty()
            || !self
                .source
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
        {
            return Err(RedisPublisherConfigError::InvalidSource);
        }
        if self.channel_capacity == 0 {
            return Err(RedisPublisherConfigError::ZeroChannelCapacity);
        }
        if self.snapshot_ttl.as_secs() == 0
            || self.health_ttl.as_secs() == 0
            || (!self.top_ttl.is_zero() && self.top_ttl.as_secs() == 0)
        {
            return Err(RedisPublisherConfigError::TtlBelowOneSecond);
        }
        if !self.top_ttl.is_zero() && self.top_ttl <= self.republish_interval {
            return Err(RedisPublisherConfigError::TopTtlNotAboveRepublishInterval);
        }
        if self.heartbeat_interval.is_zero()
            || self.operation_timeout.is_zero()
            || self.initial_backoff.is_zero()
        {
            return Err(RedisPublisherConfigError::ZeroDuration);
        }
        if self.max_backoff < self.initial_backoff {
            return Err(RedisPublisherConfigError::BackoffCapTooSmall);
        }
        Ok(())
    }
}

/// Result of a non-blocking enqueue attempt.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RedisEnqueueResult {
    /// The bounded channel accepted the intent.
    Enqueued,
    /// A full channel retained the latest intent in the per-asset overflow coalescer.
    Coalesced,
    /// Lock contention forced a safe all-assets republish instead of waiting.
    FullResyncScheduled,
    /// The publisher task has stopped; the data plane remains unaffected.
    Closed,
}

/// Point-in-time publisher counters.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct RedisPublisherMetrics {
    /// Intents submitted by all handles.
    pub intents_received: u64,
    /// `try_send` calls that observed a full bounded channel.
    pub channel_full: u64,
    /// Same-asset or same-health-component intents replaced by a newer revision.
    pub intents_coalesced: u64,
    /// Overflow lock contention converted into an all-assets republish.
    pub overflow_full_resyncs: u64,
    /// Intents submitted after the worker stopped.
    pub closed_intents: u64,
    /// Successful top write transactions.
    pub asset_writes_succeeded: u64,
    /// Successful verified snapshot writes.
    pub snapshots_written: u64,
    /// Successful three-key health heartbeat pipelines.
    pub health_writes_succeeded: u64,
    /// Redis errors and operation timeouts.
    pub publish_failures: u64,
    /// Successful all-assets republish rounds.
    pub full_resyncs_completed: u64,
    /// Redis recoveries completed only after an all-assets republish.
    pub recoveries_completed: u64,
    /// Successful periodic all-assets freshness republish rounds.
    pub heartbeat_republish_rounds: u64,
    /// Successful asset writes completed during periodic freshness republish attempts.
    pub heartbeat_republish_writes: u64,
    /// Successful source catalog replacements.
    pub catalog_writes_succeeded: u64,
}

#[derive(Debug, Default)]
pub(crate) struct PublisherCounters {
    intents_received: AtomicU64,
    channel_full: AtomicU64,
    intents_coalesced: AtomicU64,
    overflow_full_resyncs: AtomicU64,
    closed_intents: AtomicU64,
    asset_writes_succeeded: AtomicU64,
    snapshots_written: AtomicU64,
    health_writes_succeeded: AtomicU64,
    publish_failures: AtomicU64,
    full_resyncs_completed: AtomicU64,
    recoveries_completed: AtomicU64,
    heartbeat_republish_rounds: AtomicU64,
    heartbeat_republish_writes: AtomicU64,
    catalog_writes_succeeded: AtomicU64,
}

impl PublisherCounters {
    pub(crate) fn snapshot(&self) -> RedisPublisherMetrics {
        RedisPublisherMetrics {
            intents_received: self.intents_received.load(Ordering::Relaxed),
            channel_full: self.channel_full.load(Ordering::Relaxed),
            intents_coalesced: self.intents_coalesced.load(Ordering::Relaxed),
            overflow_full_resyncs: self.overflow_full_resyncs.load(Ordering::Relaxed),
            closed_intents: self.closed_intents.load(Ordering::Relaxed),
            asset_writes_succeeded: self.asset_writes_succeeded.load(Ordering::Relaxed),
            snapshots_written: self.snapshots_written.load(Ordering::Relaxed),
            health_writes_succeeded: self.health_writes_succeeded.load(Ordering::Relaxed),
            publish_failures: self.publish_failures.load(Ordering::Relaxed),
            full_resyncs_completed: self.full_resyncs_completed.load(Ordering::Relaxed),
            recoveries_completed: self.recoveries_completed.load(Ordering::Relaxed),
            heartbeat_republish_rounds: self.heartbeat_republish_rounds.load(Ordering::Relaxed),
            heartbeat_republish_writes: self.heartbeat_republish_writes.load(Ordering::Relaxed),
            catalog_writes_succeeded: self.catalog_writes_succeeded.load(Ordering::Relaxed),
        }
    }
}

/// Final counter snapshot returned when the publisher channel closes.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RedisPublisherReport {
    /// All counters accumulated by this publisher task.
    pub metrics: RedisPublisherMetrics,
}

#[derive(Clone, Debug)]
struct AssetIntent {
    asset_id: String,
    change: RedisPublishChange,
    revision: u64,
}

#[derive(Clone, Debug)]
struct HealthIntent {
    component: HealthComponent,
    health: RedisRuntimeHealth,
    revision: u64,
}

#[derive(Clone, Debug)]
enum PublishIntent {
    Asset(AssetIntent),
    Health(HealthIntent),
    FullResync,
}

#[derive(Debug, Default)]
struct OverflowIntents {
    assets: BTreeMap<String, AssetIntent>,
    health: BTreeMap<HealthComponent, HealthIntent>,
}

/// Cloneable, non-blocking handle used by book and health update paths.
#[derive(Clone)]
pub struct RedisPublisherHandle {
    sender: mpsc::Sender<PublishIntent>,
    overflow: Arc<Mutex<OverflowIntents>>,
    force_full_resync: Arc<AtomicBool>,
    next_revision: Arc<AtomicU64>,
    counters: Arc<PublisherCounters>,
}

impl fmt::Debug for RedisPublisherHandle {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("RedisPublisherHandle")
            .field("channel_capacity", &self.sender.capacity())
            .field("metrics", &self.metrics())
            .finish_non_exhaustive()
    }
}

impl RedisPublisherHandle {
    /// Enqueues an asset publication intent without waiting for capacity or Redis.
    pub fn notify_asset(
        &self,
        asset_id: impl Into<String>,
        change: RedisPublishChange,
    ) -> RedisEnqueueResult {
        let intent = PublishIntent::Asset(AssetIntent {
            asset_id: asset_id.into(),
            change,
            revision: self.next_revision(),
        });
        self.enqueue(intent)
    }

    /// Replaces the cached status for one legacy health component without awaiting Redis.
    pub fn report_health(
        &self,
        component: HealthComponent,
        health: RedisRuntimeHealth,
    ) -> RedisEnqueueResult {
        let intent = PublishIntent::Health(HealthIntent {
            component,
            health,
            revision: self.next_revision(),
        });
        self.enqueue(intent)
    }

    /// Requests a full republish of every currently configured asset.
    pub fn request_full_resync(&self) -> RedisEnqueueResult {
        self.force_full_resync.store(true, Ordering::Release);
        self.enqueue(PublishIntent::FullResync)
    }

    /// Returns a lock-free point-in-time counter snapshot.
    #[must_use]
    pub fn metrics(&self) -> RedisPublisherMetrics {
        self.counters.snapshot()
    }

    fn next_revision(&self) -> u64 {
        self.next_revision
            .fetch_add(1, Ordering::Relaxed)
            .saturating_add(1)
    }

    fn enqueue(&self, intent: PublishIntent) -> RedisEnqueueResult {
        self.counters
            .intents_received
            .fetch_add(1, Ordering::Relaxed);
        match self.sender.try_send(intent) {
            Ok(()) => RedisEnqueueResult::Enqueued,
            Err(mpsc::error::TrySendError::Full(intent)) => {
                self.counters.channel_full.fetch_add(1, Ordering::Relaxed);
                self.store_overflow(intent)
            }
            Err(mpsc::error::TrySendError::Closed(_)) => {
                self.counters.closed_intents.fetch_add(1, Ordering::Relaxed);
                RedisEnqueueResult::Closed
            }
        }
    }

    fn store_overflow(&self, intent: PublishIntent) -> RedisEnqueueResult {
        match intent {
            PublishIntent::Asset(intent) => match self.overflow.try_lock() {
                Ok(mut overflow) => {
                    merge_asset_intent(&mut overflow.assets, intent, &self.counters);
                    RedisEnqueueResult::Coalesced
                }
                Err(TryLockError::Poisoned(error)) => {
                    let mut overflow = error.into_inner();
                    merge_asset_intent(&mut overflow.assets, intent, &self.counters);
                    RedisEnqueueResult::Coalesced
                }
                Err(TryLockError::WouldBlock) => {
                    self.force_full_resync.store(true, Ordering::Release);
                    self.counters
                        .overflow_full_resyncs
                        .fetch_add(1, Ordering::Relaxed);
                    RedisEnqueueResult::FullResyncScheduled
                }
            },
            PublishIntent::Health(intent) => {
                let mut overflow = lock_recover(&self.overflow);
                merge_health_intent(&mut overflow.health, intent, &self.counters);
                RedisEnqueueResult::Coalesced
            }
            PublishIntent::FullResync => RedisEnqueueResult::FullResyncScheduled,
        }
    }
}

/// Namespace for spawning the independent Tokio publishing task.
pub struct RedisPublisher;

impl RedisPublisher {
    /// Spawns a publisher attached to the authoritative in-memory books.
    pub fn spawn<C>(
        client: C,
        books: SharedBookSet,
        config: RedisPublisherConfig,
    ) -> Result<(RedisPublisherHandle, JoinHandle<RedisPublisherReport>), RedisPublisherConfigError>
    where
        C: RedisViewClient + 'static,
    {
        let metrics = crate::metrics::MetricsRegistry::default().handle();
        Self::spawn_with_metrics(client, books, config, metrics)
    }

    /// Spawns a publisher whose existing atomic counters are owned by a unified registry.
    pub fn spawn_with_metrics<C>(
        client: C,
        books: SharedBookSet,
        config: RedisPublisherConfig,
        metrics: MetricsHandle,
    ) -> Result<(RedisPublisherHandle, JoinHandle<RedisPublisherReport>), RedisPublisherConfigError>
    where
        C: RedisViewClient + 'static,
    {
        config.validate()?;
        let (sender, receiver) = mpsc::channel(config.channel_capacity);
        let overflow = Arc::new(Mutex::new(OverflowIntents::default()));
        let force_full_resync = Arc::new(AtomicBool::new(true));
        let next_revision = Arc::new(AtomicU64::new(0));
        let counters = metrics.redis_counters();
        let handle = RedisPublisherHandle {
            sender,
            overflow: Arc::clone(&overflow),
            force_full_resync: Arc::clone(&force_full_resync),
            next_revision: Arc::clone(&next_revision),
            counters: Arc::clone(&counters),
        };
        let worker = PublisherWorker {
            client: Arc::new(client),
            books,
            config,
            receiver,
            overflow,
            force_full_resync,
            next_revision,
            last_published_at_ms: AtomicU64::new(0),
            counters,
        };
        let task = tokio::spawn(worker.run());
        Ok((handle, task))
    }
}

struct PublisherWorker<C> {
    client: Arc<C>,
    books: SharedBookSet,
    config: RedisPublisherConfig,
    receiver: mpsc::Receiver<PublishIntent>,
    overflow: Arc<Mutex<OverflowIntents>>,
    force_full_resync: Arc<AtomicBool>,
    next_revision: Arc<AtomicU64>,
    last_published_at_ms: AtomicU64,
    counters: Arc<PublisherCounters>,
}

struct WorkerState {
    pending_assets: BTreeMap<String, AssetIntent>,
    health: BTreeMap<HealthComponent, HealthIntent>,
    health_due: bool,
    needs_full_resync: bool,
    heartbeat_republish_due: bool,
    channel_open: bool,
    redis_unavailable: bool,
    consecutive_failures: u32,
    retry_at: Option<Instant>,
}

impl WorkerState {
    fn new() -> Self {
        let health = HealthComponent::ALL
            .into_iter()
            .map(|component| {
                (
                    component,
                    HealthIntent {
                        component,
                        health: RedisRuntimeHealth::new("starting"),
                        revision: 0,
                    },
                )
            })
            .collect();
        Self {
            pending_assets: BTreeMap::new(),
            health,
            health_due: true,
            needs_full_resync: true,
            heartbeat_republish_due: false,
            channel_open: true,
            redis_unavailable: false,
            consecutive_failures: 0,
            retry_at: None,
        }
    }
}

impl<C> PublisherWorker<C>
where
    C: RedisViewClient + 'static,
{
    async fn run(mut self) -> RedisPublisherReport {
        let mut state = WorkerState::new();
        let mut health_heartbeat = interval(self.config.heartbeat_interval);
        health_heartbeat.set_missed_tick_behavior(MissedTickBehavior::Skip);
        health_heartbeat.tick().await;
        let mut republish_heartbeat = republish_interval(self.config.republish_interval);
        if let Some(heartbeat) = republish_heartbeat.as_mut() {
            heartbeat.tick().await;
        }

        loop {
            self.drain_overflow(&mut state);
            if self.force_full_resync.swap(false, Ordering::AcqRel) {
                state.needs_full_resync = true;
            }
            if state
                .retry_at
                .is_some_and(|deadline| deadline <= Instant::now())
            {
                state.retry_at = None;
            }

            if state.retry_at.is_none() {
                if state.needs_full_resync {
                    match self
                        .full_resync(&state.health, state.heartbeat_republish_due)
                        .await
                    {
                        Ok(coverage) => {
                            state.needs_full_resync = false;
                            state.health_due = false;
                            state.retry_at = None;
                            state.consecutive_failures = 0;
                            self.counters
                                .full_resyncs_completed
                                .fetch_add(1, Ordering::Relaxed);
                            if state.heartbeat_republish_due {
                                state.heartbeat_republish_due = false;
                                self.counters
                                    .heartbeat_republish_rounds
                                    .fetch_add(1, Ordering::Relaxed);
                            }
                            if state.redis_unavailable {
                                state.redis_unavailable = false;
                                self.counters
                                    .recoveries_completed
                                    .fetch_add(1, Ordering::Relaxed);
                            }
                            self.drain_ready_intents(&mut state);
                            discard_covered_asset_intents(
                                &mut state.pending_assets,
                                &coverage.asset_revisions,
                            );
                        }
                        Err(error) => self.record_failure(&mut state, error),
                    }
                    continue;
                }

                if !state.pending_assets.is_empty() {
                    let pending = std::mem::take(&mut state.pending_assets);
                    if let Err(error) = self.publish_pending(pending).await {
                        self.record_failure(&mut state, error);
                    }
                    continue;
                }

                if state.health_due {
                    match self.publish_health(&state.health).await {
                        Ok(()) => {
                            state.health_due = false;
                            state.consecutive_failures = 0;
                        }
                        Err(error) => self.record_failure(&mut state, error),
                    }
                    continue;
                }
            }

            if !state.channel_open {
                if state.retry_at.is_some() {
                    break;
                }
                if !state.needs_full_resync && state.pending_assets.is_empty() && !state.health_due
                {
                    break;
                }
            }

            if let Some(deadline) = state.retry_at {
                tokio::select! {
                    intent = self.receiver.recv(), if state.channel_open => {
                        self.receive_intent(intent, &mut state).await;
                    }
                    _ = health_heartbeat.tick() => {
                        state.health_due = true;
                    }
                    _ = republish_tick(&mut republish_heartbeat) => {
                        state.needs_full_resync = true;
                        state.heartbeat_republish_due = true;
                    }
                    _ = sleep_until(deadline) => {
                        state.retry_at = None;
                    }
                }
            } else {
                tokio::select! {
                    intent = self.receiver.recv(), if state.channel_open => {
                        self.receive_intent(intent, &mut state).await;
                    }
                    _ = health_heartbeat.tick() => {
                        state.health_due = true;
                    }
                    _ = republish_tick(&mut republish_heartbeat) => {
                        state.needs_full_resync = true;
                        state.heartbeat_republish_due = true;
                    }
                }
            }
        }

        RedisPublisherReport {
            metrics: self.counters.snapshot(),
        }
    }

    async fn receive_intent(&mut self, intent: Option<PublishIntent>, state: &mut WorkerState) {
        let Some(intent) = intent else {
            state.channel_open = false;
            return;
        };
        self.merge_intent(intent, state);
        if !self.config.coalesce_window.is_zero() {
            sleep(self.config.coalesce_window).await;
        }
        while let Ok(intent) = self.receiver.try_recv() {
            self.merge_intent(intent, state);
        }
    }

    fn merge_intent(&self, intent: PublishIntent, state: &mut WorkerState) {
        match intent {
            PublishIntent::Asset(intent) => {
                merge_asset_intent(&mut state.pending_assets, intent, &self.counters);
            }
            PublishIntent::Health(intent) => {
                merge_health_intent(&mut state.health, intent, &self.counters);
                state.health_due = true;
            }
            PublishIntent::FullResync => state.needs_full_resync = true,
        }
    }

    fn drain_overflow(&self, state: &mut WorkerState) {
        let (assets, health) = {
            let mut overflow = lock_recover(&self.overflow);
            (
                std::mem::take(&mut overflow.assets),
                std::mem::take(&mut overflow.health),
            )
        };
        for (_, intent) in assets {
            merge_asset_intent(&mut state.pending_assets, intent, &self.counters);
        }
        for (_, intent) in health {
            merge_health_intent(&mut state.health, intent, &self.counters);
            state.health_due = true;
        }
    }

    fn drain_ready_intents(&mut self, state: &mut WorkerState) {
        self.drain_overflow(state);
        while let Ok(intent) = self.receiver.try_recv() {
            self.merge_intent(intent, state);
        }
        if self.force_full_resync.swap(false, Ordering::AcqRel) {
            state.needs_full_resync = true;
        }
    }

    async fn full_resync(
        &self,
        health: &BTreeMap<HealthComponent, HealthIntent>,
        heartbeat_republish: bool,
    ) -> Result<FullRepublishCoverage, RedisViewError> {
        self.publish_catalog().await?;
        let asset_ids = {
            let books = self.books.read();
            books.asset_ids()
        };
        let mut asset_revisions = BTreeMap::new();
        for asset_id in asset_ids {
            let revision = self.next_revision();
            let book = {
                let books = self.books.read();
                books.get(&asset_id).cloned()
            };
            let Some(book) = book else {
                continue;
            };
            let write = materialize_asset(
                &book,
                revision,
                self.next_published_at_ms(),
                self.config.top_ttl,
                self.config.snapshot_ttl,
            )?;
            self.write_asset(&write).await?;
            if heartbeat_republish {
                self.counters
                    .heartbeat_republish_writes
                    .fetch_add(1, Ordering::Relaxed);
            }
            asset_revisions.insert(asset_id, revision);
        }
        self.publish_health(health).await?;
        Ok(FullRepublishCoverage { asset_revisions })
    }

    async fn publish_catalog(&self) -> Result<(), RedisViewError> {
        let markets = {
            let books = self.books.read();
            books.markets().values().cloned().collect::<Vec<_>>()
        };
        let write = materialize_catalog(
            &self.config.source,
            &markets,
            self.next_published_at_ms(),
            self.config.top_ttl,
        )?;
        match timeout(
            self.config.operation_timeout,
            self.client.write_catalog(&write),
        )
        .await
        {
            Ok(Ok(())) => {
                self.counters
                    .catalog_writes_succeeded
                    .fetch_add(1, Ordering::Relaxed);
                Ok(())
            }
            Ok(Err(error)) => Err(error),
            Err(_) => Err(RedisViewError::new(format!(
                "catalog write timed out after {} ms",
                self.config.operation_timeout.as_millis()
            ))),
        }
    }

    async fn publish_pending(
        &self,
        pending: BTreeMap<String, AssetIntent>,
    ) -> Result<(), RedisViewError> {
        for (_, intent) in pending {
            let book = {
                let books = self.books.read();
                books.get(&intent.asset_id).cloned()
            };
            let Some(book) = book else {
                continue;
            };
            let _change = intent.change;
            let write = materialize_asset(
                &book,
                intent.revision,
                self.next_published_at_ms(),
                self.config.top_ttl,
                self.config.snapshot_ttl,
            )?;
            self.write_asset(&write).await?;
        }
        Ok(())
    }

    async fn write_asset(&self, write: &RedisAssetWrite) -> Result<(), RedisViewError> {
        let has_snapshot = write.snapshot.is_some();
        match timeout(
            self.config.operation_timeout,
            self.client.write_asset(write),
        )
        .await
        {
            Ok(Ok(())) => {
                self.counters
                    .asset_writes_succeeded
                    .fetch_add(1, Ordering::Relaxed);
                if has_snapshot {
                    self.counters
                        .snapshots_written
                        .fetch_add(1, Ordering::Relaxed);
                }
                Ok(())
            }
            Ok(Err(error)) => Err(error),
            Err(_) => Err(RedisViewError::new(format!(
                "asset write timed out after {} ms",
                self.config.operation_timeout.as_millis()
            ))),
        }
    }

    async fn publish_health(
        &self,
        health: &BTreeMap<HealthComponent, HealthIntent>,
    ) -> Result<(), RedisViewError> {
        let writes = self.health_writes(health);
        match timeout(
            self.config.operation_timeout,
            self.client.write_health(&writes),
        )
        .await
        {
            Ok(Ok(())) => {
                self.counters
                    .health_writes_succeeded
                    .fetch_add(1, Ordering::Relaxed);
                Ok(())
            }
            Ok(Err(error)) => Err(error),
            Err(_) => Err(RedisViewError::new(format!(
                "health write timed out after {} ms",
                self.config.operation_timeout.as_millis()
            ))),
        }
    }

    fn health_writes(
        &self,
        health: &BTreeMap<HealthComponent, HealthIntent>,
    ) -> Vec<RedisHealthWrite> {
        let published_at_ms = unix_timestamp_ms();
        let (asset_count, synced, pending, dirty, resyncing) = {
            let books = self.books.read();
            let mut synced = 0_u64;
            let mut pending = 0_u64;
            let mut dirty = 0_u64;
            let mut resyncing = 0_u64;
            for (_, book) in books.iter() {
                match book.sync_state().kind() {
                    SyncStateKind::Synced => synced = synced.saturating_add(1),
                    SyncStateKind::Pending => pending = pending.saturating_add(1),
                    SyncStateKind::Dirty => dirty = dirty.saturating_add(1),
                    SyncStateKind::Resyncing => resyncing = resyncing.saturating_add(1),
                }
            }
            (books.len() as u64, synced, pending, dirty, resyncing)
        };
        HealthComponent::ALL
            .into_iter()
            .map(|component| {
                let current = health
                    .get(&component)
                    .expect("all health components are initialized");
                let mut fields = current.health.fields.clone();
                fields.insert("state".to_owned(), current.health.state.clone());
                fields.insert("source".to_owned(), self.config.source.clone());
                fields.insert("updated_at_ms".to_owned(), published_at_ms.to_string());
                fields.insert("publisher_state".to_owned(), "connected".to_owned());
                fields.insert(
                    "publish_failures".to_owned(),
                    self.counters
                        .publish_failures
                        .load(Ordering::Relaxed)
                        .to_string(),
                );
                fields.insert(
                    "channel_full".to_owned(),
                    self.counters
                        .channel_full
                        .load(Ordering::Relaxed)
                        .to_string(),
                );
                if component == HealthComponent::OrderbookValidation {
                    fields.insert("asset_count".to_owned(), asset_count.to_string());
                    fields.insert("synced_asset_count".to_owned(), synced.to_string());
                    fields.insert("pending_asset_count".to_owned(), pending.to_string());
                    fields.insert("dirty_asset_count".to_owned(), dirty.to_string());
                    fields.insert("resyncing_asset_count".to_owned(), resyncing.to_string());
                }
                RedisHealthWrite {
                    key: runtime_health_key(&self.config.source, component),
                    fields,
                    ttl_seconds: self.config.health_ttl.as_secs(),
                }
            })
            .collect()
    }

    fn record_failure(&self, state: &mut WorkerState, error: RedisViewError) {
        self.client.invalidate();
        self.counters
            .publish_failures
            .fetch_add(1, Ordering::Relaxed);
        state.redis_unavailable = true;
        state.needs_full_resync = true;
        state.pending_assets.clear();
        state.consecutive_failures = state.consecutive_failures.saturating_add(1);
        let delay = retry_delay(
            self.config.initial_backoff,
            self.config.max_backoff,
            state.consecutive_failures,
        );
        state.retry_at = Some(Instant::now() + delay);
        tracing::warn!(
            component = "redis_publisher",
            source = %self.config.source,
            event_type = "publish_failed",
            error = %error,
            consecutive_failures = state.consecutive_failures,
            retry_after_ms = delay.as_millis(),
            "Redis materialized-view publish failed; data plane remains active"
        );
    }

    fn next_revision(&self) -> u64 {
        self.next_revision
            .fetch_add(1, Ordering::Relaxed)
            .saturating_add(1)
    }

    fn next_published_at_ms(&self) -> u64 {
        let wall_clock_ms = unix_timestamp_ms();
        let mut previous = self.last_published_at_ms.load(Ordering::Relaxed);
        loop {
            let next = wall_clock_ms.max(previous.saturating_add(1));
            match self.last_published_at_ms.compare_exchange_weak(
                previous,
                next,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => return next,
                Err(current) => previous = current,
            }
        }
    }
}

struct FullRepublishCoverage {
    asset_revisions: BTreeMap<String, u64>,
}

fn merge_asset_intent(
    pending: &mut BTreeMap<String, AssetIntent>,
    intent: AssetIntent,
    counters: &PublisherCounters,
) {
    match pending.entry(intent.asset_id.clone()) {
        Entry::Vacant(entry) => {
            entry.insert(intent);
        }
        Entry::Occupied(mut entry) => {
            counters.intents_coalesced.fetch_add(1, Ordering::Relaxed);
            if intent.revision >= entry.get().revision {
                entry.insert(intent);
            }
        }
    }
}

fn merge_health_intent(
    pending: &mut BTreeMap<HealthComponent, HealthIntent>,
    intent: HealthIntent,
    counters: &PublisherCounters,
) {
    match pending.entry(intent.component) {
        Entry::Vacant(entry) => {
            entry.insert(intent);
        }
        Entry::Occupied(mut entry) => {
            if entry.get().revision != 0 {
                counters.intents_coalesced.fetch_add(1, Ordering::Relaxed);
            }
            if intent.revision >= entry.get().revision {
                entry.insert(intent);
            }
        }
    }
}

fn discard_covered_asset_intents(
    pending: &mut BTreeMap<String, AssetIntent>,
    published_revisions: &BTreeMap<String, u64>,
) {
    pending.retain(|asset_id, intent| {
        published_revisions
            .get(asset_id)
            .is_none_or(|published_revision| intent.revision > *published_revision)
    });
}

fn republish_interval(duration: Duration) -> Option<tokio::time::Interval> {
    (!duration.is_zero()).then(|| {
        let mut heartbeat = interval(duration);
        heartbeat.set_missed_tick_behavior(MissedTickBehavior::Skip);
        heartbeat
    })
}

async fn republish_tick(heartbeat: &mut Option<tokio::time::Interval>) {
    match heartbeat {
        Some(heartbeat) => {
            heartbeat.tick().await;
        }
        None => pending::<()>().await,
    }
}

fn materialize_asset(
    book: &OrderBook,
    view_version: u64,
    published_at_ms: u64,
    top_ttl: Duration,
    snapshot_ttl: Duration,
) -> Result<RedisAssetWrite, RedisViewError> {
    let (sync_state, sync_reason, dirty_for_ms, last_verified_hash) = materialized_sync_state(book);
    let top = RedisTopDocument {
        schema_version: REDIS_VIEW_SCHEMA_VERSION,
        view_version,
        asset_id: book.asset_id().to_owned(),
        condition_id: book.market().to_owned(),
        timestamp: book.timestamp().map(str::to_owned),
        published_at_ms,
        sync_state,
        sync_reason,
        dirty_for_ms,
        last_verified_hash: last_verified_hash.clone(),
        best_bid: book.best_bid(),
        best_ask: book.best_ask(),
        spread: book.spread(),
    };
    let top_json =
        serde_json::to_string(&top).map_err(|error| RedisViewError::new(error.to_string()))?;
    let snapshot = last_verified_hash
        .map(|last_verified_hash| {
            let snapshot = RedisSnapshotDocument {
                schema_version: REDIS_VIEW_SCHEMA_VERSION,
                view_version,
                asset_id: book.asset_id().to_owned(),
                condition_id: book.market().to_owned(),
                timestamp: book.timestamp().unwrap_or_default().to_owned(),
                published_at_ms,
                sync_state: RedisSyncState::Synced,
                last_verified_hash,
                verified_ws_hash_chain: book.verified_ws_hash_chain().iter().cloned().collect(),
                bids: book.bids_by_depth().collect(),
                asks: book.asks_by_depth().collect(),
            };
            serde_json::to_string(&snapshot)
                .map(|json| RedisSnapshotWrite {
                    key: asset_snapshot_key(book.asset_id()),
                    json,
                    ttl_seconds: snapshot_ttl.as_secs(),
                })
                .map_err(|error| RedisViewError::new(error.to_string()))
        })
        .transpose()?;
    Ok(RedisAssetWrite {
        top_key: asset_top_key(book.asset_id()),
        top_json,
        top_ttl_seconds: (!top_ttl.is_zero()).then_some(top_ttl.as_secs()),
        snapshot,
    })
}

fn materialize_catalog(
    source: &str,
    markets: &[DiscoveredMarket],
    published_at_ms: u64,
    ttl: Duration,
) -> Result<RedisCatalogWrite, RedisViewError> {
    let document = RedisCatalogDocument {
        schema_version: REDIS_VIEW_SCHEMA_VERSION,
        source: source.to_owned(),
        published_at_ms,
        markets: markets
            .iter()
            .map(|market| RedisCatalogMarket {
                condition_id: market.condition_id.clone(),
                event_slug: market.event_slug.clone(),
                slug: market.slug.clone(),
                question: market.question.clone(),
                end_time: market.end_time.clone(),
                outcomes: [
                    RedisCatalogOutcome {
                        label: market.yes_label.clone(),
                        asset_id: market.yes_asset_id.clone(),
                    },
                    RedisCatalogOutcome {
                        label: market.no_label.clone(),
                        asset_id: market.no_asset_id.clone(),
                    },
                ],
                tick_size: market.tick_size.clone(),
                neg_risk: market.neg_risk,
            })
            .collect(),
    };
    let json =
        serde_json::to_string(&document).map_err(|error| RedisViewError::new(error.to_string()))?;
    Ok(RedisCatalogWrite {
        key: source_catalog_key(source),
        json,
        ttl_seconds: (!ttl.is_zero()).then_some(ttl.as_secs()),
    })
}

fn materialized_sync_state(
    book: &OrderBook,
) -> (
    RedisSyncState,
    Option<RedisSyncReason>,
    Option<u64>,
    Option<String>,
) {
    match book.sync_state() {
        SyncState::Synced { last_verified_hash } => (
            RedisSyncState::Synced,
            None,
            None,
            Some(last_verified_hash.clone()),
        ),
        SyncState::Pending {
            timestamp,
            expected_hash,
            ..
        } => (
            RedisSyncState::Pending,
            Some(RedisSyncReason::BatchPending {
                timestamp: timestamp.clone(),
                expected_hash: expected_hash.clone(),
            }),
            None,
            None,
        ),
        SyncState::Dirty { reason, since } => (
            RedisSyncState::Dirty,
            Some(materialized_dirty_reason(reason)),
            Some(duration_ms(since.elapsed())),
            None,
        ),
        SyncState::Resyncing { epoch } => (
            RedisSyncState::Resyncing,
            Some(RedisSyncReason::Resyncing {
                epoch: epoch.clone(),
            }),
            None,
            None,
        ),
    }
}

fn materialized_dirty_reason(reason: &DirtyReason) -> RedisSyncReason {
    match reason {
        DirtyReason::HashMismatch { expected, actual } => RedisSyncReason::HashMismatch {
            expected: expected.clone(),
            actual: actual.clone(),
        },
        DirtyReason::StaleEvent {
            current_timestamp,
            event_timestamp,
        } => RedisSyncReason::StaleEvent {
            current_timestamp: current_timestamp.clone(),
            event_timestamp: event_timestamp.clone(),
        },
        DirtyReason::Disconnected => RedisSyncReason::Disconnected,
        DirtyReason::SnapshotRollback {
            current_timestamp,
            snapshot_timestamp,
        } => RedisSyncReason::SnapshotRollback {
            current_timestamp: current_timestamp.clone(),
            snapshot_timestamp: snapshot_timestamp.clone(),
        },
        DirtyReason::ExternalMark => RedisSyncReason::ExternalMark,
        DirtyReason::PersistentRestMismatch {
            local_timestamp,
            local_hash,
            rest_timestamp,
            rest_hash,
        } => RedisSyncReason::PersistentRestMismatch {
            local_timestamp: local_timestamp.clone(),
            local_hash: local_hash.clone(),
            rest_timestamp: rest_timestamp.clone(),
            rest_hash: rest_hash.clone(),
        },
        DirtyReason::MissingHash => RedisSyncReason::MissingHash,
        DirtyReason::HashUnavailable { detail } => RedisSyncReason::HashUnavailable {
            detail: detail.clone(),
        },
        DirtyReason::ConflictingHashes { first, second } => RedisSyncReason::ConflictingHashes {
            first: first.clone(),
            second: second.clone(),
        },
        // Redis schema v1 has no dedicated recovery-buffer, cutoff, or metadata-fence reasons.
        // The book remains fail-closed and details stay available in the in-process DirtyReason
        // and structured logs.
        DirtyReason::ResyncBufferOverflow { .. }
        | DirtyReason::AmbiguousResyncCutoff { .. }
        | DirtyReason::UncoveredResyncTickSize { .. } => RedisSyncReason::ExternalMark,
    }
}

fn retry_delay(initial: Duration, maximum: Duration, consecutive_failures: u32) -> Duration {
    let shift = consecutive_failures.saturating_sub(1).min(31);
    let multiplier = 1_u32.checked_shl(shift).unwrap_or(u32::MAX);
    initial
        .checked_mul(multiplier)
        .unwrap_or(maximum)
        .min(maximum)
}

fn unix_timestamp_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(duration_ms)
        .unwrap_or_default()
}

fn duration_ms(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

fn lock_recover<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}
