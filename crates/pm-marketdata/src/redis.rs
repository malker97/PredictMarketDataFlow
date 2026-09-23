//! Asynchronous Redis materialized views for the in-memory order books.
//!
//! Book application only calls [`RedisPublisherHandle::notify_asset`], which uses `try_send` and
//! never awaits Redis. The publisher task coalesces intents by asset, reads the latest
//! [`SharedBookSet`] state, and writes top-of-book plus an optional verified snapshot.

use std::collections::{btree_map::Entry, BTreeMap, BTreeSet};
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
use crate::reference_evidence::{
    ReferenceAssetEvidence, ReferenceBookState, ReferenceIngressFence, ReferenceJournalCheckpoint,
    ReferenceLineageDescriptor, REFERENCE_EVIDENCE_SCHEMA_VERSION,
};
use crate::reference_evidence::{
    ReferenceClosedPrefixSeal, ReferenceClosedPrefixV1, ReferenceMaterializedAnchor,
};
use crate::ws::{ClosedReferencePrefix, RetiredReferenceAsset, SharedBookSet};

/// Schema version embedded in every v2 JSON materialized view.
pub const REDIS_VIEW_SCHEMA_VERSION: u8 = 2;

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

/// Redis key for one asset's bounded reference-lineage descriptor.
#[must_use]
pub fn asset_reference_evidence_key(asset_id: &str) -> String {
    format!("pm:v2:{{asset:{asset_id}}}:reference-evidence")
}

/// Redis-side monotonic lifecycle fence for one asset's live materialized keys.
#[must_use]
pub fn asset_lifecycle_key(asset_id: &str) -> String {
    format!("pm:v2:{{asset:{asset_id}}}:lifecycle-revision")
}

/// Redis key for one producer's immutable, bounded-TTL retired proof bundle.
#[must_use]
pub fn retired_reference_evidence_key(
    asset_id: &str,
    producer_instance_id: &str,
    root_causal_seq: u64,
) -> String {
    format!(
        "pm:v2:{{asset:{asset_id}}}:retired-reference-evidence:{producer_instance_id}:{root_causal_seq}"
    )
}

/// Immutable authority for a root that closed while the asset remained live.
#[must_use]
pub fn closed_reference_evidence_key(
    asset_id: &str,
    producer_instance_id: &str,
    root_causal_seq: u64,
) -> String {
    format!("pm:v2:{{asset:{asset_id}}}:closed-reference-evidence:{producer_instance_id}:{root_causal_seq}")
}

/// Redis gate that every evidence consumer must read before and after per-asset proof material.
#[must_use]
pub fn source_reference_evidence_health_key(source: &str) -> String {
    format!("pm:v2:reference-evidence-health:{source}")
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

/// Process-local recovery authority carried only by the independent evidence document.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct RedisRecoveryToken {
    /// Identity of the current safe/unsafe book incarnation.
    pub incarnation: u64,
    /// Recovery-evidence revision within that incarnation.
    pub revision: u64,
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
    /// Current-session same-timestamp strong and time-bounded WS lineage for REST prefixes.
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

/// Independent schema-v1 evidence document atomically associated with one view revision.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct RedisReferenceEvidenceDocument {
    pub schema_version: u8,
    pub view_version: u64,
    pub producer_instance_id: String,
    pub asset_id: String,
    pub condition_id: String,
    pub published_at_ms: u64,
    pub timestamp: String,
    pub last_verified_hash: String,
    pub recovery_token: RedisRecoveryToken,
    pub global_invalidation_epoch: u64,
    pub ingress_fence: ReferenceIngressFence,
    pub lineage: ReferenceLineageDescriptor,
    pub journal: ReferenceJournalCheckpoint,
}

/// Whether source-wide evidence may be considered by an independent verifier.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum RedisReferenceEvidenceHealthState {
    Invalid,
    Ready,
}

/// Source-wide fail-closed gate around all per-asset evidence documents.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct RedisReferenceEvidenceHealthDocument {
    pub schema_version: u8,
    pub source: String,
    pub producer_instance_id: String,
    pub published_at_ms: u64,
    pub state: RedisReferenceEvidenceHealthState,
    pub global_invalidation_epoch: u64,
    pub raw_gap_epoch: Option<u64>,
    pub writers_healthy: Option<bool>,
}

/// One source-wide evidence gate replacement.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RedisReferenceEvidenceHealthWrite {
    pub key: String,
    pub json: String,
    pub ttl_seconds: u64,
}

/// Mandatory evidence mutation paired with every top/snapshot transaction.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RedisReferenceEvidenceWrite {
    Set {
        key: String,
        json: String,
        ttl_seconds: Option<u64>,
    },
    Delete {
        key: String,
    },
}

/// One atomic per-asset Redis write request.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RedisAssetWrite {
    /// Monotonic server-side lifecycle fence in the same hash slot as every live key.
    pub lifecycle_key: String,
    pub producer_instance_id: String,
    pub producer_epoch: u64,
    pub revision: u64,
    /// Full-resync writes may claim the lifecycle key from a prior producer.
    pub allow_producer_takeover: bool,
    /// Top-of-book key.
    pub top_key: String,
    /// Compact serialized [`RedisTopDocument`].
    pub top_json: String,
    /// Top-document lifetime in whole seconds; `None` preserves a persistent key.
    pub top_ttl_seconds: Option<u64>,
    /// Present only when the source book is Synced.
    pub snapshot_key: String,
    pub snapshot: Option<RedisSnapshotWrite>,
    /// SET for a complete persisted lineage, otherwise DEL to prevent stale proof reuse.
    pub reference_evidence: RedisReferenceEvidenceWrite,
}

/// Explicit tombstone for a catalog-retired asset; all keys share one Redis hash slot.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RedisAssetDelete {
    pub lifecycle_key: String,
    pub producer_instance_id: String,
    pub producer_epoch: u64,
    pub revision: u64,
    pub allow_producer_takeover: bool,
    pub lifecycle_ttl_seconds: u64,
    pub top_key: String,
    pub snapshot_key: String,
    pub reference_evidence_key: String,
}

/// Immutable archive write issued after the retired asset's live tombstone and settle delay.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RedisRetiredReferenceEvidenceWrite {
    pub key: String,
    pub json: String,
    /// Absolute Unix-millisecond expiry frozen with the archive bytes.
    pub expires_at_ms: u64,
}

#[derive(Serialize)]
struct RedisRetiredReferenceEvidenceDocument {
    schema_version: u8,
    source: String,
    producer_instance_id: String,
    archived_at_ms: u64,
    view_version: u64,
    root_causal_seq: u64,
    top_json: String,
    snapshot_json: String,
    reference_evidence_json: String,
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
/// Boxed producer-epoch claim used to fence commands across process restarts.
pub type RedisEpochFuture<'a> =
    Pin<Box<dyn Future<Output = Result<u64, RedisViewError>> + Send + 'a>>;

/// A fenced-out command is not a successful materialized publication.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RedisAssetWriteOutcome {
    Applied,
    Superseded,
}

pub type RedisAssetWriteFuture<'a> =
    Pin<Box<dyn Future<Output = Result<RedisAssetWriteOutcome, RedisViewError>> + Send + 'a>>;

/// Injectable Redis boundary. Catalog writes default to a no-op for source-compatible fakes.
pub trait RedisViewClient: Send + Sync {
    /// Claims a Redis-monotonic producer epoch before any per-asset mutation is issued.
    fn claim_producer_epoch<'a>(
        &'a self,
        source: &'a str,
        producer_instance_id: &'a str,
    ) -> RedisEpochFuture<'a>;

    /// Atomically writes one top document and, when present, its verified snapshot.
    fn write_asset<'a>(&'a self, write: &'a RedisAssetWrite) -> RedisAssetWriteFuture<'a>;

    /// Closed-prefix documents use their own key/schema but the same immutable Redis transport.
    fn write_closed_reference_evidence<'a>(
        &'a self,
        write: &'a RedisRetiredReferenceEvidenceWrite,
    ) -> RedisViewFuture<'a> {
        self.write_retired_reference_evidence(write)
    }

    /// Deletes every materialized key for one catalog-retired asset.
    fn delete_asset<'a>(&'a self, delete: &'a RedisAssetDelete) -> RedisViewFuture<'a> {
        let _ = delete;
        Box::pin(async { Ok(()) })
    }

    /// Creates one immutable retired archive or verifies an exact idempotent retry.
    fn write_retired_reference_evidence<'a>(
        &'a self,
        _write: &'a RedisRetiredReferenceEvidenceWrite,
    ) -> RedisViewFuture<'a> {
        Box::pin(async { Ok(()) })
    }

    /// Pipelines the three legacy-compatible health hash heartbeats.
    fn write_health<'a>(&'a self, writes: &'a [RedisHealthWrite]) -> RedisViewFuture<'a>;

    /// Replaces one source catalog. The default keeps existing injectable fakes source compatible.
    fn write_catalog<'a>(&'a self, _write: &'a RedisCatalogWrite) -> RedisViewFuture<'a> {
        Box::pin(async { Ok(()) })
    }

    /// Replaces the source-wide evidence gate.
    fn write_reference_evidence_health<'a>(
        &'a self,
        write: &'a RedisReferenceEvidenceHealthWrite,
    ) -> RedisViewFuture<'a>;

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
    fn claim_producer_epoch<'a>(
        &'a self,
        source: &'a str,
        _producer_instance_id: &'a str,
    ) -> RedisEpochFuture<'a> {
        Box::pin(async move {
            let key = format!("pm:v2:producer-epoch:{source}");
            let mut connection = self.connection().await?;
            ::redis::cmd("INCR")
                .arg(key)
                .query_async(&mut connection)
                .await
                .map_err(|error| {
                    self.invalidate();
                    RedisViewError::new(error.to_string())
                })
        })
    }

    fn write_asset<'a>(&'a self, write: &'a RedisAssetWrite) -> RedisAssetWriteFuture<'a> {
        Box::pin(async move {
            const SCRIPT: &str = r#"
local current = redis.call('GET', KEYS[1])
if current then
  local first = string.find(current, ':', 1, true)
  local second = first and string.find(current, ':', first + 1, true)
  if not first or not second then return redis.error_reply('invalid lifecycle token') end
  local current_epoch = tonumber(string.sub(current, 1, first - 1))
  local current_revision = tonumber(string.sub(current, first + 1, second - 1))
  local current_producer = string.sub(current, second + 1)
  local incoming_epoch = tonumber(ARGV[2])
  local incoming_revision = tonumber(ARGV[3])
  if current_epoch > incoming_epoch then return 0 end
  if current_epoch == incoming_epoch then
    if current_producer ~= ARGV[1] then return redis.error_reply('producer epoch collision') end
    if current_revision > incoming_revision then return 0 end
  elseif ARGV[4] ~= '1' then
    return 0
  end
end
if ARGV[6] == '0' then redis.call('SET', KEYS[2], ARGV[5])
else redis.call('SET', KEYS[2], ARGV[5], 'EX', ARGV[6]) end
if ARGV[7] == '1' then redis.call('SET', KEYS[3], ARGV[8], 'EX', ARGV[9]) end
if ARGV[10] == 'set' then
  if ARGV[12] == '0' then redis.call('SET', KEYS[4], ARGV[11])
  else redis.call('SET', KEYS[4], ARGV[11], 'EX', ARGV[12]) end
else redis.call('DEL', KEYS[4]) end
redis.call('SET', KEYS[1], ARGV[2] .. ':' .. ARGV[3] .. ':' .. ARGV[1])
return 1
"#;
            let (snapshot_present, snapshot_json, snapshot_ttl) = write
                .snapshot
                .as_ref()
                .map_or((0_u8, "", 0_u64), |snapshot| {
                    (1, snapshot.json.as_str(), snapshot.ttl_seconds)
                });
            let (evidence_mode, evidence_json, evidence_ttl, evidence_key) =
                match &write.reference_evidence {
                    RedisReferenceEvidenceWrite::Set {
                        key,
                        json,
                        ttl_seconds,
                    } => ("set", json.as_str(), ttl_seconds.unwrap_or_default(), key),
                    RedisReferenceEvidenceWrite::Delete { key } => ("delete", "", 0, key),
                };
            let mut connection = self.connection().await?;
            let result: ::redis::RedisResult<i64> = ::redis::Script::new(SCRIPT)
                .key(&write.lifecycle_key)
                .key(&write.top_key)
                .key(&write.snapshot_key)
                .key(evidence_key)
                .arg(&write.producer_instance_id)
                .arg(write.producer_epoch)
                .arg(write.revision)
                .arg(u8::from(write.allow_producer_takeover))
                .arg(&write.top_json)
                .arg(write.top_ttl_seconds.unwrap_or_default())
                .arg(snapshot_present)
                .arg(snapshot_json)
                .arg(snapshot_ttl)
                .arg(evidence_mode)
                .arg(evidence_json)
                .arg(evidence_ttl)
                .invoke_async(&mut connection)
                .await;
            result
                .map_err(|error| {
                    self.invalidate();
                    RedisViewError::new(error.to_string())
                })
                .and_then(|applied| match applied {
                    1 => Ok(RedisAssetWriteOutcome::Applied),
                    0 => Ok(RedisAssetWriteOutcome::Superseded),
                    _ => Err(RedisViewError::new("invalid Redis asset write result")),
                })
        })
    }

    fn delete_asset<'a>(&'a self, delete: &'a RedisAssetDelete) -> RedisViewFuture<'a> {
        Box::pin(async move {
            const SCRIPT: &str = r#"
local current = redis.call('GET', KEYS[1])
if current then
  local first = string.find(current, ':', 1, true)
  local second = first and string.find(current, ':', first + 1, true)
  if not first or not second then return redis.error_reply('invalid lifecycle token') end
  local current_epoch = tonumber(string.sub(current, 1, first - 1))
  local current_revision = tonumber(string.sub(current, first + 1, second - 1))
  local current_producer = string.sub(current, second + 1)
  local incoming_epoch = tonumber(ARGV[2])
  local incoming_revision = tonumber(ARGV[3])
  if current_epoch > incoming_epoch then return 0 end
  if current_epoch == incoming_epoch then
    if current_producer ~= ARGV[1] then return redis.error_reply('producer epoch collision') end
    if current_revision > incoming_revision then return 0 end
  elseif ARGV[4] ~= '1' then
    return 0
  end
end
redis.call('DEL', KEYS[2], KEYS[3], KEYS[4])
redis.call('SET', KEYS[1], ARGV[2] .. ':' .. ARGV[3] .. ':' .. ARGV[1], 'EX', ARGV[5])
return 1
"#;
            let mut connection = self.connection().await?;
            let result: ::redis::RedisResult<i64> = ::redis::Script::new(SCRIPT)
                .key(&delete.lifecycle_key)
                .key(&delete.top_key)
                .key(&delete.snapshot_key)
                .key(&delete.reference_evidence_key)
                .arg(&delete.producer_instance_id)
                .arg(delete.producer_epoch)
                .arg(delete.revision)
                .arg(u8::from(delete.allow_producer_takeover))
                .arg(delete.lifecycle_ttl_seconds)
                .invoke_async(&mut connection)
                .await;
            result.map(|_| ()).map_err(|error| {
                self.invalidate();
                RedisViewError::new(error.to_string())
            })
        })
    }

    fn write_retired_reference_evidence<'a>(
        &'a self,
        write: &'a RedisRetiredReferenceEvidenceWrite,
    ) -> RedisViewFuture<'a> {
        Box::pin(async move {
            const SCRIPT: &str = r#"
local current = redis.call('GET', KEYS[1])
if not current then
  local clock = redis.call('TIME')
  local now_ms = tonumber(clock[1]) * 1000 + math.floor(tonumber(clock[2]) / 1000)
  if tonumber(ARGV[2]) <= now_ms then return 0 end
  redis.call('SET', KEYS[1], ARGV[1], 'PXAT', ARGV[2])
  return 1
end
if current == ARGV[1] then return 2 end
return redis.error_reply('retired archive collision')
"#;
            let mut connection = self.connection().await?;
            let result: ::redis::RedisResult<i64> = ::redis::Script::new(SCRIPT)
                .key(&write.key)
                .arg(&write.json)
                .arg(write.expires_at_ms)
                .invoke_async(&mut connection)
                .await;
            result.map(|_| ()).map_err(|error| {
                self.invalidate();
                RedisViewError::new(error.to_string())
            })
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

    fn write_reference_evidence_health<'a>(
        &'a self,
        write: &'a RedisReferenceEvidenceHealthWrite,
    ) -> RedisViewFuture<'a> {
        Box::pin(async move {
            let mut pipeline = ::redis::pipe();
            pipeline
                .cmd("SET")
                .arg(&write.key)
                .arg(&write.json)
                .arg("EX")
                .arg(write.ttl_seconds)
                .ignore();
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
    /// Unique identity of the daemon process publishing this materialized view.
    pub producer_instance_id: String,
    /// Maximum number of publication intents buffered in Tokio's channel.
    pub channel_capacity: usize,
    /// Short batching window used to coalesce repeated asset intents.
    pub coalesce_window: Duration,
    /// TTL applied to top documents; zero preserves persistent keys.
    pub top_ttl: Duration,
    /// TTL applied only to verified full snapshots.
    pub snapshot_ttl: Duration,
    /// TTL applied to immutable retired reference-proof bundles.
    pub retired_reference_evidence_ttl: Duration,
    /// Delay after live retirement before freezing post-convergence proof evidence.
    pub retired_reference_evidence_settle_delay: Duration,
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
            producer_instance_id: "pm-marketdata-default-instance".to_owned(),
            channel_capacity: 1_024,
            coalesce_window: Duration::from_millis(2),
            top_ttl: republish_interval.saturating_mul(3),
            snapshot_ttl: Duration::from_secs(60 * 60),
            retired_reference_evidence_ttl: Duration::from_secs(24 * 60 * 60),
            retired_reference_evidence_settle_delay: Duration::from_secs(30),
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
    /// A proof-carrying view must identify the exact publishing process.
    #[error("Redis publisher producer_instance_id must not be empty")]
    InvalidProducerInstance,
    /// A bounded channel must admit at least one intent.
    #[error("Redis publisher channel_capacity must be greater than zero")]
    ZeroChannelCapacity,
    /// Redis `EX` uses whole seconds, so sub-second TTLs are invalid.
    #[error(
        "Redis publisher non-zero top TTL and snapshot/retired-evidence/health TTLs must be at least one second"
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
        if self.producer_instance_id.trim().is_empty() {
            return Err(RedisPublisherConfigError::InvalidProducerInstance);
        }
        if self.channel_capacity == 0 {
            return Err(RedisPublisherConfigError::ZeroChannelCapacity);
        }
        if self.snapshot_ttl.as_secs() == 0
            || self.retired_reference_evidence_ttl.as_secs() == 0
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
    /// Coalesced live/tombstone intents that could not be flushed before shutdown.
    pub pending_asset_intents: u64,
    /// Immutable retirement archives that could not be flushed before shutdown.
    pub pending_retired_archives: u64,
    /// True when the bounded shutdown drain left a Redis publication obligation unresolved.
    pub drain_incomplete: bool,
}

#[derive(Clone, Debug)]
struct AssetIntent {
    asset_id: String,
    change: RedisPublishChange,
    retired: bool,
    revision: u64,
    retired_reference_asset: Option<RetiredReferenceAsset>,
}

#[derive(Clone, Debug)]
struct HealthIntent {
    component: HealthComponent,
    health: RedisRuntimeHealth,
    revision: u64,
}

#[derive(Clone, Debug)]
enum PublishIntent {
    Asset(Box<AssetIntent>),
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
    retirement_sender: mpsc::UnboundedSender<Box<AssetIntent>>,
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
        let intent = PublishIntent::Asset(Box::new(AssetIntent {
            asset_id: asset_id.into(),
            change,
            retired: false,
            revision: self.next_revision(),
            retired_reference_asset: None,
        }));
        self.enqueue(intent)
    }

    /// Immediately tombstones every materialized key for a catalog-retired asset.
    pub fn retire_asset(&self, asset_id: impl Into<String>) -> RedisEnqueueResult {
        self.retire_asset_with_evidence(asset_id, None)
    }

    /// Tombstones a retired asset while atomically preserving its frozen proof authority.
    pub(crate) fn retire_asset_with_evidence(
        &self,
        asset_id: impl Into<String>,
        retired_reference_asset: Option<RetiredReferenceAsset>,
    ) -> RedisEnqueueResult {
        let intent = AssetIntent {
            asset_id: asset_id.into(),
            change: RedisPublishChange::StateChanged,
            retired: true,
            revision: self.next_revision(),
            retired_reference_asset,
        };
        self.counters
            .intents_received
            .fetch_add(1, Ordering::Relaxed);
        match self.retirement_sender.send(Box::new(intent)) {
            Ok(()) => RedisEnqueueResult::Enqueued,
            Err(_) => {
                self.counters.closed_intents.fetch_add(1, Ordering::Relaxed);
                RedisEnqueueResult::Closed
            }
        }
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
                    merge_asset_intent(&mut overflow.assets, *intent, &self.counters);
                    RedisEnqueueResult::Coalesced
                }
                Err(TryLockError::Poisoned(error)) => {
                    let mut overflow = error.into_inner();
                    merge_asset_intent(&mut overflow.assets, *intent, &self.counters);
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
        let (retirement_sender, retirement_receiver) = mpsc::unbounded_channel();
        let overflow = Arc::new(Mutex::new(OverflowIntents::default()));
        let force_full_resync = Arc::new(AtomicBool::new(true));
        let next_revision = Arc::new(AtomicU64::new(0));
        let reference_evidence_failure_notify = books.read().reference_evidence_failure_notify();
        let counters = metrics.redis_counters();
        let handle = RedisPublisherHandle {
            sender,
            retirement_sender,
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
            retirement_receiver,
            overflow,
            force_full_resync,
            next_revision,
            reference_evidence_failure_notify,
            last_published_at_ms: AtomicU64::new(0),
            producer_epoch: 0,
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
    retirement_receiver: mpsc::UnboundedReceiver<Box<AssetIntent>>,
    overflow: Arc<Mutex<OverflowIntents>>,
    force_full_resync: Arc<AtomicBool>,
    next_revision: Arc<AtomicU64>,
    reference_evidence_failure_notify: Option<Arc<tokio::sync::Notify>>,
    last_published_at_ms: AtomicU64,
    producer_epoch: u64,
    counters: Arc<PublisherCounters>,
}

struct WorkerState {
    pending_assets: BTreeMap<String, AssetIntent>,
    health: BTreeMap<HealthComponent, HealthIntent>,
    health_due: bool,
    needs_full_resync: bool,
    heartbeat_republish_due: bool,
    channel_open: bool,
    retirement_channel_open: bool,
    redis_unavailable: bool,
    consecutive_failures: u32,
    retry_at: Option<Instant>,
    published_reference_health: Option<ReferenceEvidenceHealthSnapshot>,
    evidence_checkpoint_retry_assets: BTreeSet<String>,
    asset_lifecycle_revisions: BTreeMap<String, (u64, bool)>,
    retired_assets: BTreeMap<String, AssetIntent>,
    pending_retired_archives: BTreeMap<String, PendingRetiredArchive>,
    pending_closed_archives: BTreeMap<String, PendingClosedArchive>,
}

#[derive(Clone, Debug)]
struct PendingClosedArchive {
    capture: ClosedReferencePrefix,
    anchor: ReferenceMaterializedAnchor,
    frozen_write: Option<RedisRetiredReferenceEvidenceWrite>,
    not_before: Instant,
}

#[derive(Clone, Debug)]
struct PendingRetiredArchive {
    intent: AssetIntent,
    not_before: Instant,
    frozen_write: Option<RedisRetiredReferenceEvidenceWrite>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct ReferenceEvidenceHealthSnapshot {
    global_invalidation_epoch: u64,
    raw_gap_epoch: Option<u64>,
    writers_healthy: Option<bool>,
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
            retirement_channel_open: true,
            redis_unavailable: false,
            consecutive_failures: 0,
            retry_at: None,
            published_reference_health: None,
            evidence_checkpoint_retry_assets: BTreeSet::new(),
            asset_lifecycle_revisions: BTreeMap::new(),
            retired_assets: BTreeMap::new(),
            pending_retired_archives: BTreeMap::new(),
            pending_closed_archives: BTreeMap::new(),
        }
    }
}

impl<C> PublisherWorker<C>
where
    C: RedisViewClient + 'static,
{
    async fn run(mut self) -> RedisPublisherReport {
        let mut state = WorkerState::new();
        let Some(producer_epoch) = self.claim_producer_epoch(&mut state).await else {
            return self.report(&state);
        };
        self.producer_epoch = producer_epoch;
        let mut health_heartbeat = interval(self.config.heartbeat_interval);
        health_heartbeat.set_missed_tick_behavior(MissedTickBehavior::Skip);
        health_heartbeat.tick().await;
        let mut republish_heartbeat = republish_interval(self.config.republish_interval);
        if let Some(heartbeat) = republish_heartbeat.as_mut() {
            heartbeat.tick().await;
        }
        let mut evidence_checkpoint_retry = interval(Duration::from_millis(50));
        evidence_checkpoint_retry.set_missed_tick_behavior(MissedTickBehavior::Skip);
        evidence_checkpoint_retry.tick().await;

        loop {
            self.drain_overflow(&mut state);
            self.drain_retirements(&mut state);
            for (capture, anchor) in self.books.write().take_closed_reference_prefixes() {
                let key = closed_reference_evidence_key(
                    &capture.closure.asset_id,
                    &self.config.producer_instance_id,
                    capture.prefix.root_causal_seq.unwrap_or(0),
                );
                if state.pending_closed_archives.len() < 256 {
                    state
                        .pending_closed_archives
                        .entry(key)
                        .or_insert(PendingClosedArchive {
                            capture,
                            anchor,
                            frozen_write: None,
                            not_before: Instant::now(),
                        });
                } else {
                    tracing::error!(
                        event_type = "closed_prefix_publish_overflow",
                        "closed prefix publisher queue is full; no proof authority was published"
                    );
                }
            }
            if self.force_full_resync.swap(false, Ordering::AcqRel) {
                state.needs_full_resync = true;
            }
            let reference_health = {
                let books = self.books.read();
                ReferenceEvidenceHealthSnapshot {
                    global_invalidation_epoch: books.reference_global_invalidation_epoch(),
                    writers_healthy: books.reference_writers_healthy(),
                    raw_gap_epoch: books.reference_raw_gap_epoch(),
                }
            };
            if state.published_reference_health != Some(reference_health) {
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
                    let current_assets = self
                        .books
                        .read()
                        .asset_ids()
                        .into_iter()
                        .collect::<BTreeSet<_>>();
                    state
                        .retired_assets
                        .retain(|asset_id, _| !current_assets.contains(asset_id));
                    let target_retired_assets =
                        state.retired_assets.values().cloned().collect::<Vec<_>>();
                    match self
                        .full_resync(
                            &state.health,
                            state.heartbeat_republish_due,
                            &target_retired_assets,
                            reference_health,
                        )
                        .await
                    {
                        Ok(coverage) => {
                            if !coverage.reference_health_stable {
                                state.published_reference_health = None;
                                state.evidence_checkpoint_retry_assets =
                                    coverage.evidence_checkpoint_pending_assets;
                                // A full-resync request carries both a wake-up intent and an
                                // atomic fence for the in-flight sweep. Consume the already
                                // observed intent before the replacement sweep so it cannot
                                // schedule a redundant third round after the stable round.
                                self.drain_ready_intents(&mut state);
                                continue;
                            }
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
                            state.published_reference_health = Some(reference_health);
                            state.evidence_checkpoint_retry_assets =
                                coverage.evidence_checkpoint_pending_assets;
                            for intent in target_retired_assets {
                                if state
                                    .retired_assets
                                    .get(&intent.asset_id)
                                    .is_some_and(|current| current.revision == intent.revision)
                                {
                                    state.retired_assets.remove(&intent.asset_id);
                                }
                            }
                        }
                        Err(error) => self.record_failure(&mut state, error),
                    }
                    continue;
                }

                if let Some(key) = state
                    .pending_closed_archives
                    .iter()
                    .find(|(_, pending)| pending.not_before <= Instant::now())
                    .map(|(key, _)| key.clone())
                {
                    let mut pending = state
                        .pending_closed_archives
                        .remove(&key)
                        .expect("selected closed prefix exists");
                    match self.publish_closed_archive(&mut pending).await {
                        Ok(true) => {}
                        Ok(false) => {
                            pending.not_before = Instant::now() + Duration::from_millis(50);
                            state.pending_closed_archives.insert(key, pending);
                        }
                        Err(error) => {
                            state.pending_closed_archives.insert(key, pending);
                            self.record_failure(&mut state, error);
                        }
                    }
                    continue;
                }

                if !state.pending_assets.is_empty() {
                    let pending = std::mem::take(&mut state.pending_assets);
                    let published_assets = pending.keys().cloned().collect::<BTreeSet<_>>();
                    match self.publish_pending(pending).await {
                        Ok(evidence_pending) => {
                            state
                                .evidence_checkpoint_retry_assets
                                .retain(|asset_id| !published_assets.contains(asset_id));
                            state
                                .evidence_checkpoint_retry_assets
                                .extend(evidence_pending);
                        }
                        Err(error) => self.record_failure(&mut state, error),
                    }
                    continue;
                }

                let ready_archive = state
                    .pending_retired_archives
                    .iter()
                    .find(|(_, pending)| pending.not_before <= Instant::now())
                    .map(|(asset_id, _)| asset_id.clone());
                if let Some(asset_id) = ready_archive {
                    let mut pending = state
                        .pending_retired_archives
                        .remove(&asset_id)
                        .expect("selected retired archive remains pending");
                    if let Err(error) = self.publish_retired_archive(&mut pending).await {
                        state.pending_retired_archives.insert(asset_id, pending);
                        self.record_failure(&mut state, error);
                    }
                    continue;
                }

                if state.health_due {
                    match self.publish_health(&state.health).await {
                        Ok(()) => {
                            let gate_snapshot = self.reference_evidence_health_snapshot();
                            let gate_state = if state.published_reference_health
                                == Some(gate_snapshot)
                                && gate_snapshot.writers_healthy == Some(true)
                                && !self.force_full_resync.load(Ordering::Acquire)
                            {
                                RedisReferenceEvidenceHealthState::Ready
                            } else {
                                RedisReferenceEvidenceHealthState::Invalid
                            };
                            match self
                                .publish_reference_evidence_health(gate_state, gate_snapshot)
                                .await
                            {
                                Ok(()) => {
                                    let after = self.reference_evidence_health_snapshot();
                                    if gate_state == RedisReferenceEvidenceHealthState::Ready
                                        && (after != gate_snapshot
                                            || self.force_full_resync.load(Ordering::Acquire))
                                    {
                                        match self
                                            .publish_reference_evidence_health(
                                                RedisReferenceEvidenceHealthState::Invalid,
                                                after,
                                            )
                                            .await
                                        {
                                            Ok(()) => {
                                                state.published_reference_health = None;
                                                state.needs_full_resync = true;
                                                state.health_due = false;
                                            }
                                            Err(error) => {
                                                self.record_failure(&mut state, error);
                                            }
                                        }
                                    } else {
                                        state.health_due = false;
                                        state.consecutive_failures = 0;
                                    }
                                }
                                Err(error) => self.record_failure(&mut state, error),
                            }
                        }
                        Err(error) => self.record_failure(&mut state, error),
                    }
                    continue;
                }
            }

            if !state.channel_open && !state.retirement_channel_open {
                if state.retry_at.is_some() {
                    break;
                }
                if !state.needs_full_resync
                    && state.pending_assets.is_empty()
                    && state.pending_retired_archives.is_empty()
                    && state.pending_closed_archives.is_empty()
                    && !state.health_due
                {
                    break;
                }
            }

            if let Some(deadline) = state.retry_at {
                tokio::select! {
                    intent = self.receiver.recv(), if state.channel_open => {
                        self.receive_intent(intent, &mut state).await;
                    }
                    retirement = self.retirement_receiver.recv(), if state.retirement_channel_open => {
                        self.receive_retirement(retirement, &mut state);
                    }
                    _ = health_heartbeat.tick() => {
                        state.health_due = true;
                    }
                    _ = republish_tick(&mut republish_heartbeat) => {
                        state.needs_full_resync = true;
                        state.heartbeat_republish_due = true;
                    }
                    _ = evidence_checkpoint_retry.tick() => {
                        self.schedule_evidence_checkpoint_retries(&mut state);
                    }
                    _ = reference_evidence_failure_tick(&self.reference_evidence_failure_notify) => {
                        state.needs_full_resync = true;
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
                    retirement = self.retirement_receiver.recv(), if state.retirement_channel_open => {
                        self.receive_retirement(retirement, &mut state);
                    }
                    _ = health_heartbeat.tick() => {
                        state.health_due = true;
                    }
                    _ = republish_tick(&mut republish_heartbeat) => {
                        state.needs_full_resync = true;
                        state.heartbeat_republish_due = true;
                    }
                    _ = evidence_checkpoint_retry.tick() => {
                        self.schedule_evidence_checkpoint_retries(&mut state);
                    }
                    _ = reference_evidence_failure_tick(&self.reference_evidence_failure_notify) => {
                        state.needs_full_resync = true;
                    }
                }
            }
        }

        self.report(&state)
    }

    fn report(&self, state: &WorkerState) -> RedisPublisherReport {
        let pending_asset_intents = state
            .pending_assets
            .len()
            .saturating_add(state.retired_assets.len());
        let pending_retired_archives = state
            .pending_retired_archives
            .len()
            .saturating_add(state.pending_closed_archives.len());
        let drain_incomplete = pending_asset_intents != 0
            || pending_retired_archives != 0
            || state.retry_at.is_some()
            || state.needs_full_resync
            || state.health_due;
        RedisPublisherReport {
            metrics: self.counters.snapshot(),
            pending_asset_intents: u64::try_from(pending_asset_intents).unwrap_or(u64::MAX),
            pending_retired_archives: u64::try_from(pending_retired_archives).unwrap_or(u64::MAX),
            drain_incomplete,
        }
    }

    async fn claim_producer_epoch(&mut self, state: &mut WorkerState) -> Option<u64> {
        enum ClaimWait {
            Claim(Result<Result<u64, RedisViewError>, tokio::time::error::Elapsed>),
            Intent(Option<PublishIntent>),
            Retirement(Option<Box<AssetIntent>>),
        }

        let mut delay = self.config.initial_backoff;
        loop {
            let wait = tokio::select! {
                claim = timeout(
                    self.config.operation_timeout,
                    self.client.claim_producer_epoch(
                        &self.config.source,
                        &self.config.producer_instance_id,
                    ),
                ) => ClaimWait::Claim(claim),
                intent = self.receiver.recv(), if state.channel_open => ClaimWait::Intent(intent),
                retirement = self.retirement_receiver.recv(), if state.retirement_channel_open => {
                    ClaimWait::Retirement(retirement)
                }
            };
            let claim = match wait {
                ClaimWait::Claim(claim) => claim,
                ClaimWait::Intent(intent) => {
                    self.receive_intent(intent, state).await;
                    if !state.channel_open && !state.retirement_channel_open {
                        return None;
                    }
                    continue;
                }
                ClaimWait::Retirement(retirement) => {
                    self.receive_retirement(retirement, state);
                    if !state.channel_open && !state.retirement_channel_open {
                        return None;
                    }
                    continue;
                }
            };
            match claim {
                Ok(Ok(epoch)) if epoch > 0 => return Some(epoch),
                Ok(Ok(_)) => tracing::warn!(
                    component = "redis_publisher",
                    "Redis returned an invalid zero producer epoch"
                ),
                Ok(Err(error)) => tracing::warn!(
                    component = "redis_publisher",
                    error = %error,
                    "Redis producer epoch claim failed"
                ),
                Err(_) => tracing::warn!(
                    component = "redis_publisher",
                    "Redis producer epoch claim timed out"
                ),
            }
            self.counters
                .publish_failures
                .fetch_add(1, Ordering::Relaxed);
            self.client.invalidate();
            // An epoch-claim failure is the same Redis outage boundary as any later publish
            // failure. Keep the intents accumulated while retrying, but preserve the outage
            // state so the first successful full resync is counted as a recovery.
            state.redis_unavailable = true;
            state.needs_full_resync = true;
            state.consecutive_failures = state.consecutive_failures.saturating_add(1);
            let retry_at = Instant::now() + delay;
            loop {
                tokio::select! {
                    _ = sleep_until(retry_at) => break,
                    intent = self.receiver.recv(), if state.channel_open => {
                        self.receive_intent(intent, state).await;
                    }
                    retirement = self.retirement_receiver.recv(), if state.retirement_channel_open => {
                        self.receive_retirement(retirement, state);
                    }
                }
                if !state.channel_open && !state.retirement_channel_open {
                    return None;
                }
            }
            delay = delay.saturating_mul(2).min(self.config.max_backoff);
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
        self.drain_retirements(state);
    }

    fn receive_retirement(&self, intent: Option<Box<AssetIntent>>, state: &mut WorkerState) {
        let Some(intent) = intent else {
            state.retirement_channel_open = false;
            return;
        };
        self.merge_asset_lifecycle_intent(*intent, state);
    }

    fn merge_intent(&self, intent: PublishIntent, state: &mut WorkerState) {
        match intent {
            PublishIntent::Asset(intent) => {
                self.merge_asset_lifecycle_intent(*intent, state);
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
            self.merge_asset_lifecycle_intent(intent, state);
        }
        for (_, intent) in health {
            merge_health_intent(&mut state.health, intent, &self.counters);
            state.health_due = true;
        }
    }

    fn merge_asset_lifecycle_intent(&self, intent: AssetIntent, state: &mut WorkerState) {
        // A producer may finish a mutation and enqueue its publication after discovery has already
        // removed the asset and issued a newer tombstone. `retired = false` is therefore not, by
        // itself, proof of a re-add. Only current BookSet membership may clear retirement state.
        if !intent.retired && self.books.read().get(&intent.asset_id).is_none() {
            return;
        }
        if advance_asset_lifecycle_state(
            state,
            &intent,
            &self.config.producer_instance_id,
            self.config.retired_reference_evidence_settle_delay,
            Instant::now(),
        ) {
            merge_asset_intent(&mut state.pending_assets, intent, &self.counters);
        }
    }

    fn drain_ready_intents(&mut self, state: &mut WorkerState) {
        self.drain_overflow(state);
        self.drain_retirements(state);
        while let Ok(intent) = self.receiver.try_recv() {
            self.merge_intent(intent, state);
        }
        if self.force_full_resync.swap(false, Ordering::AcqRel) {
            state.needs_full_resync = true;
        }
    }

    fn drain_retirements(&mut self, state: &mut WorkerState) {
        loop {
            match self.retirement_receiver.try_recv() {
                Ok(intent) => self.receive_retirement(Some(intent), state),
                Err(mpsc::error::TryRecvError::Empty) => break,
                Err(mpsc::error::TryRecvError::Disconnected) => {
                    state.retirement_channel_open = false;
                    break;
                }
            }
        }
    }

    fn schedule_evidence_checkpoint_retries(&self, state: &mut WorkerState) {
        let retry_assets = std::mem::take(&mut state.evidence_checkpoint_retry_assets);
        let current_assets = self
            .books
            .read()
            .asset_ids()
            .into_iter()
            .collect::<BTreeSet<_>>();
        for asset_id in retry_assets {
            if !current_assets.contains(&asset_id) {
                continue;
            }
            let intent = AssetIntent {
                asset_id,
                change: RedisPublishChange::StateChanged,
                retired: false,
                revision: self.next_revision(),
                retired_reference_asset: None,
            };
            merge_asset_intent(&mut state.pending_assets, intent, &self.counters);
        }
    }

    async fn full_resync(
        &self,
        health: &BTreeMap<HealthComponent, HealthIntent>,
        heartbeat_republish: bool,
        retired_assets: &[AssetIntent],
        reference_health: ReferenceEvidenceHealthSnapshot,
    ) -> Result<FullRepublishCoverage, RedisViewError> {
        self.publish_reference_evidence_health(
            RedisReferenceEvidenceHealthState::Invalid,
            reference_health,
        )
        .await?;
        self.publish_catalog().await?;
        let asset_ids = {
            let books = self.books.read();
            books.asset_ids()
        };
        let mut asset_revisions = BTreeMap::new();
        let mut evidence_checkpoint_pending_assets = BTreeSet::new();
        for asset_id in asset_ids {
            let revision = self.next_revision();
            let fence_started_at_ms = unix_timestamp_ms();
            let materialized_source = {
                let books = self.books.read();
                books.get(&asset_id).cloned().map(|book| {
                    let evidence = books.fenced_reference_evidence(&asset_id, fence_started_at_ms);
                    (book, evidence)
                })
            };
            let Some((book, evidence)) = materialized_source else {
                continue;
            };
            let materialized = materialize_asset(
                &book,
                evidence,
                MaterializeAssetOptions {
                    view_version: revision,
                    published_at_ms: self.next_published_at_ms(),
                    producer_instance_id: &self.config.producer_instance_id,
                    producer_epoch: self.producer_epoch,
                    allow_producer_takeover: true,
                    top_ttl: self.config.top_ttl,
                    snapshot_ttl: self.config.snapshot_ttl,
                },
            )?;
            if materialized.evidence_checkpoint_pending {
                evidence_checkpoint_pending_assets.insert(asset_id.clone());
            }
            self.write_asset(&materialized.write).await?;
            if heartbeat_republish {
                self.counters
                    .heartbeat_republish_writes
                    .fetch_add(1, Ordering::Relaxed);
            }
            asset_revisions.insert(asset_id, revision);
        }
        for intent in retired_assets {
            self.delete_asset(intent).await?;
        }
        self.publish_health(health).await?;
        let current_reference_health = self.reference_evidence_health_snapshot();
        let mut reference_health_stable = current_reference_health == reference_health
            && !self.force_full_resync.load(Ordering::Acquire);
        if reference_health_stable && current_reference_health.writers_healthy == Some(true) {
            self.publish_reference_evidence_health(
                RedisReferenceEvidenceHealthState::Ready,
                reference_health,
            )
            .await?;
            let after_ready = self.reference_evidence_health_snapshot();
            if after_ready != reference_health || self.force_full_resync.load(Ordering::Acquire) {
                self.publish_reference_evidence_health(
                    RedisReferenceEvidenceHealthState::Invalid,
                    after_ready,
                )
                .await?;
                reference_health_stable = false;
            }
        }
        Ok(FullRepublishCoverage {
            asset_revisions,
            evidence_checkpoint_pending_assets,
            reference_health_stable,
        })
    }

    fn reference_evidence_health_snapshot(&self) -> ReferenceEvidenceHealthSnapshot {
        let books = self.books.read();
        ReferenceEvidenceHealthSnapshot {
            global_invalidation_epoch: books.reference_global_invalidation_epoch(),
            raw_gap_epoch: books.reference_raw_gap_epoch(),
            writers_healthy: books.reference_writers_healthy(),
        }
    }

    async fn publish_reference_evidence_health(
        &self,
        state: RedisReferenceEvidenceHealthState,
        snapshot: ReferenceEvidenceHealthSnapshot,
    ) -> Result<(), RedisViewError> {
        let document = RedisReferenceEvidenceHealthDocument {
            schema_version: REFERENCE_EVIDENCE_SCHEMA_VERSION,
            source: self.config.source.clone(),
            producer_instance_id: self.config.producer_instance_id.clone(),
            published_at_ms: self.next_published_at_ms(),
            state,
            global_invalidation_epoch: snapshot.global_invalidation_epoch,
            raw_gap_epoch: snapshot.raw_gap_epoch,
            writers_healthy: snapshot.writers_healthy,
        };
        let write = RedisReferenceEvidenceHealthWrite {
            key: source_reference_evidence_health_key(&self.config.source),
            json: serde_json::to_string(&document)
                .map_err(|error| RedisViewError::new(error.to_string()))?,
            ttl_seconds: self.config.health_ttl.as_secs(),
        };
        match timeout(
            self.config.operation_timeout,
            self.client.write_reference_evidence_health(&write),
        )
        .await
        {
            Ok(result) => result,
            Err(_) => Err(RedisViewError::new(format!(
                "reference evidence health write timed out after {} ms",
                self.config.operation_timeout.as_millis()
            ))),
        }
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
    ) -> Result<BTreeSet<String>, RedisViewError> {
        let mut evidence_checkpoint_pending_assets = BTreeSet::new();
        for (_, intent) in pending {
            if intent.retired {
                self.delete_asset(&intent).await?;
                continue;
            }
            let fence_started_at_ms = unix_timestamp_ms();
            let materialized_source = {
                let books = self.books.read();
                books.get(&intent.asset_id).cloned().map(|book| {
                    let evidence =
                        books.fenced_reference_evidence(&intent.asset_id, fence_started_at_ms);
                    (book, evidence)
                })
            };
            let Some((book, evidence)) = materialized_source else {
                continue;
            };
            let _change = intent.change;
            let materialized = materialize_asset(
                &book,
                evidence,
                MaterializeAssetOptions {
                    view_version: intent.revision,
                    published_at_ms: self.next_published_at_ms(),
                    producer_instance_id: &self.config.producer_instance_id,
                    producer_epoch: self.producer_epoch,
                    allow_producer_takeover: false,
                    top_ttl: self.config.top_ttl,
                    snapshot_ttl: self.config.snapshot_ttl,
                },
            )?;
            if materialized.evidence_checkpoint_pending {
                evidence_checkpoint_pending_assets.insert(intent.asset_id.clone());
            }
            self.write_asset(&materialized.write).await?;
        }
        Ok(evidence_checkpoint_pending_assets)
    }

    async fn delete_asset(&self, intent: &AssetIntent) -> Result<(), RedisViewError> {
        let asset_id = &intent.asset_id;
        let delete = RedisAssetDelete {
            lifecycle_key: asset_lifecycle_key(asset_id),
            producer_instance_id: self.config.producer_instance_id.clone(),
            producer_epoch: self.producer_epoch,
            revision: intent.revision,
            allow_producer_takeover: false,
            lifecycle_ttl_seconds: self.config.retired_reference_evidence_ttl.as_secs(),
            top_key: asset_top_key(asset_id),
            snapshot_key: asset_snapshot_key(asset_id),
            reference_evidence_key: asset_reference_evidence_key(asset_id),
        };
        match timeout(
            self.config.operation_timeout,
            self.client.delete_asset(&delete),
        )
        .await
        {
            Ok(result) => result,
            Err(_) => Err(RedisViewError::new(format!(
                "asset retirement delete timed out after {} ms",
                self.config.operation_timeout.as_millis()
            ))),
        }
    }

    async fn publish_retired_archive(
        &self,
        pending: &mut PendingRetiredArchive,
    ) -> Result<(), RedisViewError> {
        if pending.frozen_write.is_none() {
            let Some(retired) = pending.intent.retired_reference_asset.as_ref() else {
                return Ok(());
            };
            pending.frozen_write = self
                .materialize_retired_reference_evidence(&pending.intent, retired)
                .await?;
        }
        let Some(write) = pending.frozen_write.as_ref() else {
            return Ok(());
        };
        match timeout(
            self.config.operation_timeout,
            self.client.write_retired_reference_evidence(write),
        )
        .await
        {
            Ok(result) => result,
            Err(_) => Err(RedisViewError::new(format!(
                "retired reference archive write timed out after {} ms",
                self.config.operation_timeout.as_millis()
            ))),
        }
    }

    async fn publish_closed_archive(
        &self,
        pending: &mut PendingClosedArchive,
    ) -> Result<bool, RedisViewError> {
        if pending.frozen_write.is_none() {
            let fence_started_at_ms = unix_timestamp_ms();
            let first = pending.capture.journal.ingress_sequences();
            let checkpoint = pending.capture.journal.checkpoint();
            let second = pending.capture.journal.ingress_sequences();
            if checkpoint.run_id != self.config.producer_instance_id
                || checkpoint.raw.run_id != self.config.producer_instance_id
                || Some(checkpoint.raw.gap_epoch) != pending.capture.prefix.raw_gap_epoch
                || !checkpoint.writer_alive
                || !checkpoint.raw.writer_alive
            {
                tracing::warn!(event_type = "closed_prefix_seal_invalid", asset_id = %pending.capture.closure.asset_id,
                        "closed prefix lost its writer/gap authority before sealing");
                return Ok(true);
            }
            let ready = first == second
                && first.0 == first.1
                && checkpoint.raw.ingress_started_seq == first.0
                && checkpoint.raw.ingress_completed_seq == first.1
                && checkpoint.accepted_causal_seq == checkpoint.persisted_causal_seq
                && checkpoint.persisted_causal_seq >= pending.capture.closure.causal_seq
                && checkpoint.raw.accepted_record_id == checkpoint.raw.persisted_record_id
                && pending.capture.prefix.max_raw_record_id.map_or_else(
                    || pending.capture.prefix.is_journal_only(),
                    |id| checkpoint.raw.persisted_record_id >= id,
                );
            if ready {
                let archived_at_ms = self.next_published_at_ms();
                let archive_revision = self.next_revision();
                let global_invalidation_epoch =
                    self.books.read().reference_global_invalidation_epoch();
                let closure = pending.capture.closure.clone();
                let root = pending.capture.prefix.root_causal_seq.unwrap_or(0);
                let document = ReferenceClosedPrefixV1 {
                    schema_version: 1,
                    kind: "closed_prefix_v1".to_owned(),
                    source: self.config.source.clone(),
                    producer_instance_id: self.config.producer_instance_id.clone(),
                    asset_id: closure.asset_id.clone(),
                    condition_id: closure.condition_id.clone(),
                    root_causal_seq: root,
                    anchor: pending.anchor.clone(),
                    prefix: pending.capture.prefix.clone(),
                    closure,
                    seal: ReferenceClosedPrefixSeal {
                        archived_at_ms,
                        archive_revision,
                        global_invalidation_epoch,
                        ingress_fence: crate::reference_evidence::ReferenceIngressFence {
                            started_at_ms: fence_started_at_ms,
                            ingress_seq: first.0,
                        },
                        journal: checkpoint,
                    },
                };
                pending.frozen_write = Some(RedisRetiredReferenceEvidenceWrite {
                    key: closed_reference_evidence_key(
                        &document.asset_id,
                        &document.producer_instance_id,
                        root,
                    ),
                    json: serde_json::to_string(&document)
                        .map_err(|error| RedisViewError::new(error.to_string()))?,
                    expires_at_ms: archived_at_ms
                        .saturating_add(duration_ms(self.config.retired_reference_evidence_ttl)),
                });
            } else {
                // Writer/ingress settling is not a Redis outage and must not block live views.
                return Ok(false);
            }
        }
        timeout(
            self.config.operation_timeout,
            self.client.write_closed_reference_evidence(
                pending
                    .frozen_write
                    .as_ref()
                    .expect("closed prefix bytes are frozen"),
            ),
        )
        .await
        .map_err(|_| RedisViewError::new("closed prefix archive write timed out"))??;
        Ok(true)
    }

    async fn materialize_retired_reference_evidence(
        &self,
        intent: &AssetIntent,
        retired: &RetiredReferenceAsset,
    ) -> Result<Option<RedisRetiredReferenceEvidenceWrite>, RedisViewError> {
        let deadline = Instant::now() + self.config.operation_timeout;
        loop {
            let fence_started_at_ms = unix_timestamp_ms();
            let evidence = retired.fenced_reference_evidence(fence_started_at_ms);
            let Some(root_causal_seq) = evidence.lineage.root_causal_seq else {
                return Ok(None);
            };
            let archived_at_ms = self.next_published_at_ms();
            let materialized = materialize_asset(
                &retired.book,
                Some(evidence),
                MaterializeAssetOptions {
                    view_version: intent.revision,
                    published_at_ms: archived_at_ms,
                    producer_instance_id: &self.config.producer_instance_id,
                    producer_epoch: self.producer_epoch,
                    allow_producer_takeover: false,
                    top_ttl: Duration::ZERO,
                    snapshot_ttl: self.config.snapshot_ttl,
                },
            )?;
            if materialized.evidence_checkpoint_pending {
                if Instant::now() >= deadline {
                    return Err(RedisViewError::new(
                        "retired reference evidence did not become durable before timeout",
                    ));
                }
                sleep(Duration::from_millis(10)).await;
                continue;
            }
            let Some(snapshot) = materialized.write.snapshot else {
                return Ok(None);
            };
            let RedisReferenceEvidenceWrite::Set { json, .. } =
                materialized.write.reference_evidence
            else {
                return Ok(None);
            };
            let document = RedisRetiredReferenceEvidenceDocument {
                schema_version: REFERENCE_EVIDENCE_SCHEMA_VERSION,
                source: self.config.source.clone(),
                producer_instance_id: self.config.producer_instance_id.clone(),
                archived_at_ms,
                view_version: intent.revision,
                root_causal_seq,
                top_json: materialized.write.top_json,
                snapshot_json: snapshot.json,
                reference_evidence_json: json,
            };
            return Ok(Some(RedisRetiredReferenceEvidenceWrite {
                key: retired_reference_evidence_key(
                    &intent.asset_id,
                    &self.config.producer_instance_id,
                    root_causal_seq,
                ),
                json: serde_json::to_string(&document)
                    .map_err(|error| RedisViewError::new(error.to_string()))?,
                expires_at_ms: archived_at_ms
                    .saturating_add(duration_ms(self.config.retired_reference_evidence_ttl)),
            }));
        }
    }

    async fn write_asset(&self, write: &RedisAssetWrite) -> Result<(), RedisViewError> {
        let has_snapshot = write.snapshot.is_some();
        match timeout(
            self.config.operation_timeout,
            self.client.write_asset(write),
        )
        .await
        {
            Ok(Ok(RedisAssetWriteOutcome::Applied)) => {
                self.counters
                    .asset_writes_succeeded
                    .fetch_add(1, Ordering::Relaxed);
                if has_snapshot {
                    self.counters
                        .snapshots_written
                        .fetch_add(1, Ordering::Relaxed);
                }
                if let (Some(snapshot), RedisReferenceEvidenceWrite::Set { json, .. }) =
                    (&write.snapshot, &write.reference_evidence)
                {
                    if let Ok(evidence) =
                        serde_json::from_str::<RedisReferenceEvidenceDocument>(json)
                    {
                        if let Some(root) = evidence.lineage.root_causal_seq.filter(|root| {
                            *root > 0
                                && evidence.lineage.is_complete()
                                && evidence.producer_instance_id == self.config.producer_instance_id
                                && write.top_key == asset_top_key(&evidence.asset_id)
                        }) {
                            self.books.write().remember_reference_anchor(
                                &evidence.asset_id,
                                root,
                                ReferenceMaterializedAnchor {
                                    top_json: write.top_json.clone(),
                                    snapshot_json: snapshot.json.clone(),
                                    reference_evidence_json: json.clone(),
                                },
                            );
                        }
                    }
                }
                Ok(())
            }
            Ok(Ok(RedisAssetWriteOutcome::Superseded)) => Ok(()),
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
    evidence_checkpoint_pending_assets: BTreeSet<String>,
    reference_health_stable: bool,
}

fn advance_asset_lifecycle_state(
    state: &mut WorkerState,
    intent: &AssetIntent,
    producer_instance_id: &str,
    settle_delay: Duration,
    observed_at: Instant,
) -> bool {
    // Archive authority belongs to the frozen pre-retirement lineage, not to the mutable live
    // lifecycle. A newer re-add may be observed before this intent is drained; that must fence the
    // stale tombstone without discarding the old root's immutable audit bundle.
    if intent.retired {
        if let Some(root) = intent
            .retired_reference_asset
            .as_ref()
            .and_then(RetiredReferenceAsset::root_causal_seq)
        {
            let archive_id = format!("{}:{producer_instance_id}:{root}", intent.asset_id);
            state
                .pending_retired_archives
                .entry(archive_id)
                .or_insert_with(|| PendingRetiredArchive {
                    intent: intent.clone(),
                    not_before: observed_at + settle_delay,
                    frozen_write: None,
                });
        }
    }
    track_asset_lifecycle(state, intent)
}

fn track_asset_lifecycle(state: &mut WorkerState, intent: &AssetIntent) -> bool {
    let is_newest = state
        .asset_lifecycle_revisions
        .get(&intent.asset_id)
        .is_none_or(|(revision, _)| intent.revision > *revision);
    if !is_newest {
        return false;
    }
    state
        .asset_lifecycle_revisions
        .insert(intent.asset_id.clone(), (intent.revision, intent.retired));
    if intent.retired {
        state
            .evidence_checkpoint_retry_assets
            .remove(&intent.asset_id);
        state
            .retired_assets
            .insert(intent.asset_id.clone(), intent.clone());
    } else {
        state.retired_assets.remove(&intent.asset_id);
    }
    true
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

async fn reference_evidence_failure_tick(notify: &Option<Arc<tokio::sync::Notify>>) {
    match notify {
        Some(notify) => notify.notified().await,
        None => pending::<()>().await,
    }
}

struct MaterializedAsset {
    write: RedisAssetWrite,
    evidence_checkpoint_pending: bool,
}

#[derive(Clone, Copy)]
struct MaterializeAssetOptions<'a> {
    view_version: u64,
    published_at_ms: u64,
    producer_instance_id: &'a str,
    producer_epoch: u64,
    allow_producer_takeover: bool,
    top_ttl: Duration,
    snapshot_ttl: Duration,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ReferenceEvidenceReadiness {
    Ready,
    AwaitingPersistence,
    Unavailable,
}

fn materialize_asset(
    book: &OrderBook,
    reference_evidence: Option<ReferenceAssetEvidence>,
    options: MaterializeAssetOptions<'_>,
) -> Result<MaterializedAsset, RedisViewError> {
    let (sync_state, sync_reason, dirty_for_ms, last_verified_hash) = materialized_sync_state(book);
    let recovery_token = book.recovery_token();
    let recovery_token = RedisRecoveryToken {
        incarnation: recovery_token.incarnation,
        revision: recovery_token.revision,
    };
    let top = RedisTopDocument {
        schema_version: REDIS_VIEW_SCHEMA_VERSION,
        view_version: options.view_version,
        asset_id: book.asset_id().to_owned(),
        condition_id: book.market().to_owned(),
        timestamp: book.timestamp().map(str::to_owned),
        published_at_ms: options.published_at_ms,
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
                view_version: options.view_version,
                asset_id: book.asset_id().to_owned(),
                condition_id: book.market().to_owned(),
                timestamp: book.timestamp().unwrap_or_default().to_owned(),
                published_at_ms: options.published_at_ms,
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
                    ttl_seconds: options.snapshot_ttl.as_secs(),
                })
                .map_err(|error| RedisViewError::new(error.to_string()))
        })
        .transpose()?;
    let evidence_key = asset_reference_evidence_key(book.asset_id());
    let evidence_readiness = reference_evidence
        .as_ref()
        .map_or(ReferenceEvidenceReadiness::Unavailable, |evidence| {
            reference_evidence_readiness(book, options.producer_instance_id, evidence)
        });
    let reference_evidence = (evidence_readiness == ReferenceEvidenceReadiness::Ready)
        .then_some(reference_evidence)
        .flatten()
        .map(|evidence| {
            let document = RedisReferenceEvidenceDocument {
                schema_version: REFERENCE_EVIDENCE_SCHEMA_VERSION,
                view_version: options.view_version,
                producer_instance_id: options.producer_instance_id.to_owned(),
                asset_id: book.asset_id().to_owned(),
                condition_id: book.market().to_owned(),
                published_at_ms: options.published_at_ms,
                timestamp: book.timestamp().unwrap_or_default().to_owned(),
                last_verified_hash: book
                    .verified_view()
                    .map(|view| view.last_verified_hash().to_owned())
                    .unwrap_or_default(),
                recovery_token,
                global_invalidation_epoch: evidence.global_invalidation_epoch,
                ingress_fence: evidence
                    .ingress_fence
                    .expect("ready reference evidence has an ingress fence"),
                lineage: evidence.lineage,
                journal: evidence.journal,
            };
            serde_json::to_string(&document)
                .map(|json| RedisReferenceEvidenceWrite::Set {
                    key: evidence_key.clone(),
                    json,
                    ttl_seconds: (!options.top_ttl.is_zero()).then_some(options.top_ttl.as_secs()),
                })
                .map_err(|error| RedisViewError::new(error.to_string()))
        })
        .transpose()?
        .unwrap_or(RedisReferenceEvidenceWrite::Delete { key: evidence_key });
    Ok(MaterializedAsset {
        write: RedisAssetWrite {
            lifecycle_key: asset_lifecycle_key(book.asset_id()),
            producer_instance_id: options.producer_instance_id.to_owned(),
            producer_epoch: options.producer_epoch,
            revision: options.view_version,
            allow_producer_takeover: options.allow_producer_takeover,
            top_key: asset_top_key(book.asset_id()),
            top_json,
            top_ttl_seconds: (!options.top_ttl.is_zero()).then_some(options.top_ttl.as_secs()),
            snapshot_key: asset_snapshot_key(book.asset_id()),
            snapshot,
            reference_evidence,
        },
        evidence_checkpoint_pending: evidence_readiness
            == ReferenceEvidenceReadiness::AwaitingPersistence,
    })
}

fn reference_evidence_readiness(
    book: &OrderBook,
    producer_instance_id: &str,
    evidence: &ReferenceAssetEvidence,
) -> ReferenceEvidenceReadiness {
    let Some(tail_seq) = evidence.lineage.tail_causal_seq else {
        return ReferenceEvidenceReadiness::Unavailable;
    };
    let max_raw_id = evidence.lineage.max_raw_record_id;
    if max_raw_id.is_none() && !evidence.lineage.is_journal_only() {
        return ReferenceEvidenceReadiness::Unavailable;
    }
    let proof_is_current = evidence.lineage.is_complete()
        && evidence.lineage.run_id == producer_instance_id
        && evidence.journal.run_id == producer_instance_id
        && evidence.journal.raw.run_id == producer_instance_id
        && evidence.journal.writer_alive
        && evidence.journal.raw.writer_alive
        && evidence.lineage.raw_gap_epoch == Some(evidence.journal.raw.gap_epoch)
        && evidence.lineage.tail_state.as_ref() == Some(&ReferenceBookState::capture(book))
        && book.verified_view().is_ok();
    if !proof_is_current {
        return ReferenceEvidenceReadiness::Unavailable;
    }
    let fence_ready = evidence.ingress_fence.is_some_and(|fence| {
        evidence.journal.raw.ingress_started_seq == fence.ingress_seq
            && evidence.journal.raw.ingress_completed_seq == fence.ingress_seq
    });
    if !fence_ready
        || evidence.journal.accepted_causal_seq != evidence.journal.persisted_causal_seq
        || evidence.journal.raw.accepted_record_id != evidence.journal.raw.persisted_record_id
        || evidence.journal.persisted_causal_seq < tail_seq
        || max_raw_id.is_some_and(|id| evidence.journal.raw.persisted_record_id < id)
    {
        ReferenceEvidenceReadiness::AwaitingPersistence
    } else {
        ReferenceEvidenceReadiness::Ready
    }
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;

    use pm_core::types::rest::OrderBookResponse;
    use pm_core::types::{BookLevel, Price, Size};
    use pm_orderbook::{generate_orderbook_summary_hash, OrderBook};

    use crate::discovery::{MarketSource, SubscriptionDiff};
    use crate::reference_evidence::{
        RawRecordingReceipt, RawRecordingStatus, ReferenceBookState, ReferenceDisposition,
        ReferenceJournalHandle, ReferenceMutationSource, ReferenceTransition, WsCausalContext,
    };
    use crate::ws::BookSet;

    const RUN_ID: &str = "redis-targeted-checkpoint-retry-run";
    const CONDITION_ID: &str = "retry-condition";
    const ASSET_A: &str = "retry-asset-a";
    const ASSET_B: &str = "retry-asset-b";

    #[derive(Clone, Debug, Default)]
    struct RetryRedisClient {
        state: Arc<Mutex<RetryRedisState>>,
    }

    #[derive(Debug, Default)]
    struct RetryRedisState {
        catalog_writes: usize,
        asset_writes: Vec<RedisAssetWrite>,
    }

    impl RetryRedisClient {
        fn snapshot(&self) -> (usize, Vec<RedisAssetWrite>) {
            let state = lock_recover(&self.state);
            (state.catalog_writes, state.asset_writes.clone())
        }
    }

    impl RedisViewClient for RetryRedisClient {
        fn claim_producer_epoch<'a>(
            &'a self,
            _source: &'a str,
            _producer_instance_id: &'a str,
        ) -> RedisEpochFuture<'a> {
            Box::pin(async { Ok(1) })
        }

        fn write_asset<'a>(&'a self, write: &'a RedisAssetWrite) -> RedisAssetWriteFuture<'a> {
            Box::pin(async move {
                lock_recover(&self.state).asset_writes.push(write.clone());
                Ok(RedisAssetWriteOutcome::Applied)
            })
        }

        fn write_health<'a>(&'a self, _writes: &'a [RedisHealthWrite]) -> RedisViewFuture<'a> {
            Box::pin(async { Ok(()) })
        }

        fn write_catalog<'a>(&'a self, _write: &'a RedisCatalogWrite) -> RedisViewFuture<'a> {
            Box::pin(async move {
                let mut state = lock_recover(&self.state);
                state.catalog_writes = state.catalog_writes.saturating_add(1);
                Ok(())
            })
        }

        fn write_reference_evidence_health<'a>(
            &'a self,
            _write: &'a RedisReferenceEvidenceHealthWrite,
        ) -> RedisViewFuture<'a> {
            Box::pin(async { Ok(()) })
        }
    }

    fn retry_market() -> DiscoveredMarket {
        DiscoveredMarket {
            condition_id: CONDITION_ID.to_owned(),
            yes_asset_id: ASSET_A.to_owned(),
            no_asset_id: ASSET_B.to_owned(),
            slug: "retry-market".to_owned(),
            event_slug: "retry-event".to_owned(),
            source: MarketSource::CryptoHourly,
            question: "Retry?".to_owned(),
            yes_label: "A".to_owned(),
            no_label: "B".to_owned(),
            tick_size: Some("0.01".to_owned()),
            neg_risk: Some(false),
            accepting_orders: true,
            end_time: None,
            settled_at: None,
        }
    }

    fn signed_snapshot() -> OrderBookResponse {
        let price = |value: &str| value.parse::<Price>().expect("valid test price");
        let size = |value: &str| value.parse::<Size>().expect("valid test size");
        let mut snapshot = OrderBookResponse {
            market: CONDITION_ID.to_owned(),
            asset_id: ASSET_A.to_owned(),
            timestamp: "100".to_owned(),
            hash: String::new(),
            bids: vec![BookLevel {
                price: price("0.4"),
                size: size("10"),
            }],
            asks: vec![BookLevel {
                price: price("0.6"),
                size: size("12"),
            }],
            min_order_size: size("5"),
            tick_size: price("0.01"),
            neg_risk: false,
            last_trade_price: Some(price("0.5").into()),
        };
        snapshot.hash = generate_orderbook_summary_hash(&snapshot).expect("snapshot must hash");
        snapshot
    }

    fn test_config() -> RedisPublisherConfig {
        RedisPublisherConfig {
            source: "retry-test".to_owned(),
            producer_instance_id: RUN_ID.to_owned(),
            channel_capacity: 64,
            coalesce_window: Duration::ZERO,
            top_ttl: Duration::from_secs(3),
            snapshot_ttl: Duration::from_secs(60),
            retired_reference_evidence_ttl: Duration::from_secs(86_400),
            retired_reference_evidence_settle_delay: Duration::ZERO,
            health_ttl: Duration::from_secs(3),
            heartbeat_interval: Duration::from_secs(3_600),
            republish_interval: Duration::ZERO,
            operation_timeout: Duration::from_secs(1),
            initial_backoff: Duration::from_millis(10),
            max_backoff: Duration::from_millis(20),
        }
    }

    async fn yield_until(mut predicate: impl FnMut() -> bool) {
        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        while !predicate() {
            assert!(
                std::time::Instant::now() < deadline,
                "condition did not become true within two seconds"
            );
            tokio::task::yield_now().await;
        }
    }

    fn unique_test_paths() -> (PathBuf, PathBuf, PathBuf) {
        static NEXT_PATH: AtomicU64 = AtomicU64::new(0);
        let unique = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("system time after epoch")
            .as_nanos();
        let base = std::env::temp_dir().join(format!(
            "pm-marketdata-targeted-checkpoint-retry-{}-{unique}-{}",
            std::process::id(),
            NEXT_PATH.fetch_add(1, Ordering::Relaxed)
        ));
        (
            base.with_extension("raw.jsonl"),
            base.with_extension("raw.index.jsonl"),
            base.with_extension("causal.jsonl"),
        )
    }

    #[tokio::test]
    async fn older_retirement_keeps_archive_after_newer_live_revision_is_tracked() {
        let (raw_path, raw_index_path, journal_path) = unique_test_paths();
        let raw = RawRecordingStatus::new(RUN_ID.to_owned(), raw_path, raw_index_path);
        raw.record_accepted(1);
        raw.record_persisted(1);
        let (journal, journal_writer) = ReferenceJournalHandle::create(&journal_path, 8, raw)
            .await
            .expect("journal must start");

        let mut book_set = BookSet::from_markets([retry_market()]).expect("valid test market");
        book_set.install_reference_journal(journal.clone());
        let snapshot = signed_snapshot();
        let before = ReferenceBookState::capture(book_set.get(ASSET_A).expect("asset A exists"));
        *book_set.get_mut(ASSET_A).expect("asset A exists") =
            OrderBook::from_book_snapshot(&snapshot);
        let after = ReferenceBookState::capture(book_set.get(ASSET_A).expect("asset A exists"));
        book_set.record_reference_ws_mutation(
            ASSET_A,
            ReferenceTransition {
                replay_actions: vec![pm_orderbook::recorded::RecordedBookAction::ApplyBook],
                mutation_started_at_ms: 1,
                source: ReferenceMutationSource::WsBook,
                disposition: ReferenceDisposition::VerifiedRoot,
                connection_generation: Some(1),
                context: Some(
                    WsCausalContext {
                        raw: RawRecordingReceipt {
                            run_id: RUN_ID.to_owned(),
                            raw_record_id: 1,
                            gap_epoch: 0,
                        },
                        connection_generation: 1,
                        frame_ordinal: 1,
                        event_ordinal: 0,
                        asset_ordinal: 0,
                    }
                    .into(),
                ),
                before,
                after,
                barrier_reason: None,
            },
        );
        // Installing the journal writes pristine origins before this verified root. Wait for
        // the captured root itself, not the transient checkpoint of the first genesis record.
        let root_seq = book_set
            .reference_evidence(ASSET_A)
            .unwrap()
            .lineage
            .root_causal_seq
            .unwrap();
        assert_eq!(journal.checkpoint().accepted_causal_seq, root_seq);
        yield_until(|| journal.checkpoint().persisted_causal_seq == root_seq).await;
        let (_, mut retired) = book_set
            .apply_subscription_diff_with_retired_evidence(&SubscriptionDiff {
                removed: vec![retry_market()],
                ..SubscriptionDiff::default()
            })
            .expect("retirement must freeze the prior lineage");
        let retired_reference_asset = retired
            .remove(ASSET_A)
            .expect("asset A must retain retirement evidence");
        let root = retired_reference_asset
            .root_causal_seq()
            .expect("retired lineage must have a root");

        let mut state = WorkerState::new();
        state
            .asset_lifecycle_revisions
            .insert(ASSET_A.to_owned(), (20, false));
        let older_retirement = AssetIntent {
            asset_id: ASSET_A.to_owned(),
            change: RedisPublishChange::StateChanged,
            retired: true,
            revision: 10,
            retired_reference_asset: Some(retired_reference_asset),
        };
        let observed_at = Instant::now();
        assert!(
            !advance_asset_lifecycle_state(
                &mut state,
                &older_retirement,
                RUN_ID,
                Duration::from_secs(30),
                observed_at,
            ),
            "the newer live revision must fence the stale tombstone"
        );
        assert_eq!(
            state.asset_lifecycle_revisions.get(ASSET_A),
            Some(&(20, false))
        );
        assert!(!state.retired_assets.contains_key(ASSET_A));
        let archive_id = format!("{ASSET_A}:{RUN_ID}:{root}");
        let archive = state
            .pending_retired_archives
            .get(&archive_id)
            .expect("the immutable old-root archive must survive lifecycle reordering");
        assert_eq!(archive.intent.revision, 10);
        assert_eq!(archive.not_before, observed_at + Duration::from_secs(30));

        journal.shutdown().await.expect("journal must shut down");
        journal_writer
            .await
            .expect("journal task must join")
            .expect("journal flush must succeed");
        tokio::fs::remove_file(journal_path)
            .await
            .expect("journal file cleanup must succeed");
    }

    #[tokio::test]
    async fn targeted_checkpoint_retry_is_not_starved_by_unrelated_asset_intents() {
        let (raw_path, raw_index_path, journal_path) = unique_test_paths();
        let raw = RawRecordingStatus::new(RUN_ID.to_owned(), raw_path, raw_index_path);
        raw.record_accepted(1);
        let (journal, journal_writer) =
            ReferenceJournalHandle::create(&journal_path, 8, raw.clone())
                .await
                .expect("journal must start");

        let mut book_set = BookSet::from_markets([retry_market()]).expect("valid test market");
        book_set.install_reference_journal(journal.clone());
        let snapshot = signed_snapshot();
        let before = ReferenceBookState::capture(book_set.get(ASSET_A).expect("asset A exists"));
        *book_set.get_mut(ASSET_A).expect("asset A exists") =
            OrderBook::from_book_snapshot(&snapshot);
        let after = ReferenceBookState::capture(book_set.get(ASSET_A).expect("asset A exists"));
        book_set.record_reference_ws_mutation(
            ASSET_A,
            ReferenceTransition {
                replay_actions: vec![pm_orderbook::recorded::RecordedBookAction::ApplyBook],
                mutation_started_at_ms: 1,
                source: ReferenceMutationSource::WsBook,
                disposition: ReferenceDisposition::VerifiedRoot,
                connection_generation: Some(1),
                context: Some(
                    WsCausalContext {
                        raw: RawRecordingReceipt {
                            run_id: RUN_ID.to_owned(),
                            raw_record_id: 1,
                            gap_epoch: 0,
                        },
                        connection_generation: 1,
                        frame_ordinal: 1,
                        event_ordinal: 0,
                        asset_ordinal: 0,
                    }
                    .into(),
                ),
                before,
                after,
                barrier_reason: None,
            },
        );
        // Installing the journal writes pristine origins before this verified root. Wait for
        // the captured root itself, not the transient checkpoint of the first genesis record.
        let root_seq = book_set
            .reference_evidence(ASSET_A)
            .unwrap()
            .lineage
            .root_causal_seq
            .unwrap();
        assert_eq!(journal.checkpoint().accepted_causal_seq, root_seq);
        yield_until(|| journal.checkpoint().persisted_causal_seq == root_seq).await;
        assert_eq!(raw.checkpoint().persisted_record_id, 0);

        let books = SharedBookSet::new(book_set);
        let redis = RetryRedisClient::default();
        let (handle, publisher) =
            RedisPublisher::spawn(redis.clone(), books, test_config()).expect("publisher starts");
        yield_until(|| handle.metrics().full_resyncs_completed == 1).await;

        let (startup_catalog_writes, startup_writes) = redis.snapshot();
        let startup_a_writes = startup_writes
            .iter()
            .filter(|write| write.top_key == asset_top_key(ASSET_A))
            .count();
        assert_eq!(startup_catalog_writes, 1);
        assert_eq!(startup_a_writes, 1);
        // Finish real file I/O and startup ticks before simulating retry time.
        tokio::time::pause();

        let noisy_handle = handle.clone();
        let noisy_b = tokio::spawn(async move {
            loop {
                let _ = noisy_handle.notify_asset(ASSET_B, RedisPublishChange::BookChanged);
                sleep(Duration::from_millis(5)).await;
            }
        });

        for _ in 0..20 {
            tokio::time::advance(Duration::from_millis(5)).await;
            tokio::task::yield_now().await;
        }
        yield_until(|| {
            redis
                .snapshot()
                .1
                .iter()
                .filter(|write| write.top_key == asset_top_key(ASSET_A))
                .count()
                > startup_a_writes
        })
        .await;
        assert_eq!(handle.metrics().full_resyncs_completed, 1);
        assert_eq!(redis.snapshot().0, startup_catalog_writes);
        assert!(redis
            .snapshot()
            .1
            .iter()
            .filter(|write| write.top_key == asset_top_key(ASSET_A))
            .all(|write| matches!(
                write.reference_evidence,
                RedisReferenceEvidenceWrite::Delete { .. }
            )));

        raw.record_persisted(1);
        for _ in 0..20 {
            tokio::time::advance(Duration::from_millis(5)).await;
            tokio::task::yield_now().await;
            if redis.snapshot().1.iter().any(|write| {
                write.top_key == asset_top_key(ASSET_A)
                    && matches!(
                        write.reference_evidence,
                        RedisReferenceEvidenceWrite::Set { .. }
                    )
            }) {
                break;
            }
        }
        assert!(redis.snapshot().1.iter().any(|write| {
            write.top_key == asset_top_key(ASSET_A)
                && matches!(
                    write.reference_evidence,
                    RedisReferenceEvidenceWrite::Set { .. }
                )
        }));
        assert_eq!(handle.metrics().full_resyncs_completed, 1);
        assert_eq!(redis.snapshot().0, startup_catalog_writes);

        noisy_b.abort();
        let _ = noisy_b.await;
        drop(handle);
        publisher.await.expect("publisher task must stop");
        journal.shutdown().await.expect("journal must shut down");
        journal_writer
            .await
            .expect("journal task must join")
            .expect("journal flush must succeed");
        tokio::fs::remove_file(journal_path)
            .await
            .expect("journal file cleanup must succeed");
    }
}
