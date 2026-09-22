use pm_orderbook::recorded::RecordedBookAction as Action;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

use pm_core::types::events::{LastTradePriceEvent, MarketEvent, PriceChangeEvent};
use pm_orderbook::{ApplyOutcome, DirtyReason, OrderBook, RecoveryToken, SyncState, SyncStateKind};
use serde::Serialize;
use serde_json::Value;
use thiserror::Error;

use crate::discovery::{BackoffPolicy, SubscriptionDiff};
use crate::metrics::{Counter, MetricsHandle, MetricsRegistry};
use crate::redis::{RedisPublishChange, RedisPublisherHandle};
use crate::reference_evidence::{
    RawRecordingReceipt, ReferenceBookState, ReferenceDisposition, ReferenceJournalHandle,
    ReferenceMutationSource, ReferenceTransition, WsCausalContext,
};

use super::book_set::{BookSet, BookSetError, BookSetUpdate, RecordingContinuity, SharedBookSet};

/// Production public market-channel endpoint from the local Polymarket protocol reference.
pub const DEFAULT_MARKET_WS_ENDPOINT: &str = "wss://ws-subscriptions-clob.polymarket.com/ws/market";

/// Initial market-channel subscription settings.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SubscriptionOptions {
    /// Request an initial full order-book snapshot.
    pub initial_dump: bool,
    /// Market-channel detail level (officially 1, 2, or 3).
    pub level: u8,
    /// Enable best-bid/ask and lifecycle notifications.
    pub custom_feature_enabled: bool,
}

impl Default for SubscriptionOptions {
    fn default() -> Self {
        Self {
            initial_dump: true,
            level: 2,
            custom_feature_enabled: true,
        }
    }
}

/// Dynamic market-channel subscription operation.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SubscriptionOperation {
    /// Add asset ids to the live connection.
    Subscribe,
    /// Remove asset ids from the live connection.
    Unsubscribe,
}

/// A market-channel subscription message could not be constructed.
#[derive(Debug, Error)]
pub enum SubscriptionMessageError {
    /// At least one asset id is required.
    #[error("market WebSocket subscription requires at least one asset id")]
    EmptyAssets,
    /// Only the levels in the local AsyncAPI contract are accepted.
    #[error("market WebSocket level must be 1, 2, or 3; found {0}")]
    InvalidLevel(u8),
    /// JSON encoding failed.
    #[error("failed to encode market WebSocket subscription: {0}")]
    Encode(#[from] serde_json::Error),
}

#[derive(Serialize)]
struct InitialSubscription<'a> {
    assets_ids: &'a [String],
    r#type: &'static str,
    initial_dump: bool,
    level: u8,
    custom_feature_enabled: bool,
}

#[derive(Serialize)]
struct SubscriptionUpdate<'a> {
    operation: SubscriptionOperation,
    assets_ids: &'a [String],
    #[serde(skip_serializing_if = "Option::is_none")]
    initial_dump: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    level: Option<u8>,
    #[serde(skip_serializing_if = "Option::is_none")]
    custom_feature_enabled: Option<bool>,
}

fn normalized_assets<I, S>(asset_ids: I) -> Result<Vec<String>, SubscriptionMessageError>
where
    I: IntoIterator<Item = S>,
    S: Into<String>,
{
    let assets = asset_ids
        .into_iter()
        .map(Into::into)
        .filter(|asset_id: &String| !asset_id.trim().is_empty())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect::<Vec<_>>();
    if assets.is_empty() {
        Err(SubscriptionMessageError::EmptyAssets)
    } else {
        Ok(assets)
    }
}

fn validate_subscription_options(
    options: SubscriptionOptions,
) -> Result<(), SubscriptionMessageError> {
    if matches!(options.level, 1..=3) {
        Ok(())
    } else {
        Err(SubscriptionMessageError::InvalidLevel(options.level))
    }
}

/// Builds the initial `type=market` subscription JSON.
pub fn initial_subscription_message<I, S>(
    asset_ids: I,
    options: SubscriptionOptions,
) -> Result<String, SubscriptionMessageError>
where
    I: IntoIterator<Item = S>,
    S: Into<String>,
{
    validate_subscription_options(options)?;
    let assets_ids = normalized_assets(asset_ids)?;
    Ok(serde_json::to_string(&InitialSubscription {
        assets_ids: &assets_ids,
        r#type: "market",
        initial_dump: options.initial_dump,
        level: options.level,
        custom_feature_enabled: options.custom_feature_enabled,
    })?)
}

/// Builds an AsyncAPI dynamic subscribe or unsubscribe JSON message.
pub fn subscription_update_message<I, S>(
    operation: SubscriptionOperation,
    asset_ids: I,
    options: SubscriptionOptions,
) -> Result<String, SubscriptionMessageError>
where
    I: IntoIterator<Item = S>,
    S: Into<String>,
{
    validate_subscription_options(options)?;
    let assets_ids = normalized_assets(asset_ids)?;
    let is_subscribe = operation == SubscriptionOperation::Subscribe;
    Ok(serde_json::to_string(&SubscriptionUpdate {
        operation,
        assets_ids: &assets_ids,
        initial_dump: is_subscribe.then_some(options.initial_dump),
        level: is_subscribe.then_some(options.level),
        custom_feature_enabled: is_subscribe.then_some(options.custom_feature_enabled),
    })?)
}

/// Observable connection/backoff state.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ConnectionHealth {
    /// Whether a transport connection is currently open.
    pub connected: bool,
    /// Whether the current connection's initial subscription send succeeded.
    pub subscribed: bool,
    /// Whether the current connection survived the configured stable period.
    pub stable: bool,
    /// Failure count used to calculate the next retry.
    pub consecutive_failures: u32,
    /// Most recently calculated retry delay.
    pub last_retry_delay: Option<Duration>,
}

/// Atomic snapshot of the transport session that may authorize a REST recovery commit.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ConnectionSession {
    /// Monotonic process-local generation changed on every connect and disconnect boundary.
    pub generation: u64,
    /// Whether the transport is currently open.
    pub connected: bool,
    /// Whether the initial subscription was sent successfully on this generation.
    pub subscribed: bool,
}

impl ConnectionSession {
    /// Whether this exact session may authorize a recovery commit.
    #[must_use]
    pub const fn permits_recovery(self) -> bool {
        self.connected && self.subscribed
    }
}

/// Cloneable connection-generation gate shared by WS ingest, REST audit, and resync.
#[derive(Clone, Debug, Default)]
pub struct SharedConnectionState {
    inner: Arc<RwLock<ConnectionSession>>,
}

impl SharedConnectionState {
    /// Creates a disconnected generation-zero gate.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns one internally consistent session snapshot.
    #[must_use]
    pub fn snapshot(&self) -> ConnectionSession {
        *self.read()
    }

    /// Holds the session stable across an atomic recovery-state commit.
    pub fn read(&self) -> std::sync::RwLockReadGuard<'_, ConnectionSession> {
        self.inner
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Opens a new generation before any subscription can be authorized.
    pub fn on_connected(&self) -> ConnectionSession {
        let mut session = self
            .inner
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        session.generation = session.generation.saturating_add(1);
        session.connected = true;
        session.subscribed = false;
        *session
    }

    /// Authorizes recovery only after the current connection's initial subscription succeeds.
    pub fn on_subscribe_success(&self) -> ConnectionSession {
        let mut session = self
            .inner
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if session.connected {
            session.subscribed = true;
        }
        *session
    }

    /// Invalidates all in-flight recovery work before continuity is declared lost.
    pub fn on_disconnected(&self) -> ConnectionSession {
        let mut session = self
            .inner
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        session.generation = session.generation.saturating_add(1);
        session.connected = false;
        session.subscribed = false;
        *session
    }
}

/// Pure reconnect state machine that cannot be reset by subscription success.
#[derive(Clone, Copy, Debug)]
pub struct ConnectionBackoff {
    policy: BackoffPolicy,
    stable_period: Duration,
    connected_since: Option<Duration>,
    subscribed_since: Option<Duration>,
    subscribed: bool,
    stable: bool,
    consecutive_failures: u32,
    last_retry_delay: Option<Duration>,
}

impl ConnectionBackoff {
    /// Creates a backoff state machine.
    #[must_use]
    pub const fn new(policy: BackoffPolicy, stable_period: Duration) -> Self {
        Self {
            policy,
            stable_period,
            connected_since: None,
            subscribed_since: None,
            subscribed: false,
            stable: false,
            consecutive_failures: 0,
            last_retry_delay: None,
        }
    }

    /// Records a successfully opened transport without changing the failure counter.
    pub fn on_connected(&mut self, now: Duration) {
        self.connected_since = Some(now);
        self.subscribed_since = None;
        self.subscribed = false;
        self.stable = false;
    }

    /// Records a successful subscription send.
    ///
    /// This intentionally does not reset `consecutive_failures`; the incident regression test
    /// pins that only [`observe_alive`](Self::observe_alive) may do so.
    pub fn on_subscribe_success(&mut self, now: Duration) {
        if self.connected_since.is_some() {
            self.subscribed_since = Some(now);
            self.subscribed = true;
        }
    }

    /// Resets accumulated failures only after a subscribed connection survives the stable period.
    ///
    /// Returns true exactly once for each connection that reaches stability.
    pub fn observe_alive(&mut self, now: Duration) -> bool {
        if self.stable || !self.subscribed {
            return false;
        }
        let Some(subscribed_since) = self.subscribed_since else {
            return false;
        };
        let alive_for = now.checked_sub(subscribed_since).unwrap_or_default();
        if alive_for < self.stable_period {
            return false;
        }

        self.consecutive_failures = 0;
        self.last_retry_delay = None;
        self.stable = true;
        true
    }

    /// Records a failed connect or a disconnected live connection and returns its retry delay.
    pub fn on_failure(&mut self, now: Duration) -> Duration {
        let _ = self.observe_alive(now);
        self.connected_since = None;
        self.subscribed_since = None;
        self.subscribed = false;
        self.stable = false;
        self.consecutive_failures = self.consecutive_failures.saturating_add(1);
        let delay = self.policy.delay_for_failure(self.consecutive_failures);
        self.last_retry_delay = Some(delay);
        delay
    }

    /// Clears live-connection flags for an intentional stop without recording a failure.
    pub fn on_intentional_disconnect(&mut self, now: Duration) {
        let _ = self.observe_alive(now);
        self.connected_since = None;
        self.subscribed_since = None;
        self.subscribed = false;
        self.stable = false;
    }

    /// Current state for health reporting and deterministic tests.
    #[must_use]
    pub const fn health(&self) -> ConnectionHealth {
        ConnectionHealth {
            connected: self.connected_since.is_some(),
            subscribed: self.subscribed,
            stable: self.stable,
            consecutive_failures: self.consecutive_failures,
            last_retry_delay: self.last_retry_delay,
        }
    }
}

/// Explicit handling of a non-data control message.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ControlMessage {
    /// Server heartbeat response.
    Pong,
    /// Server heartbeat request.
    Ping,
    /// Empty JSON event array.
    EmptyBatch,
}

/// Why T2.3 should obtain a controlled snapshot for an asset.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ResyncTrigger {
    /// The transport disconnected.
    Disconnected,
    /// A new request issued after the immediately following subscription, with unchanged evidence.
    CurrentSubscribedTransportRecovery {
        /// The disconnected generation immediately preceding this request's current generation.
        disconnected_generation: u64,
    },
    /// A hash, timestamp, or local order-book rule made the book dirty.
    IntegrityFault(DirtyReason),
    /// An unrecognized event targeted a subscribed asset.
    UnknownEvent(String),
    /// A malformed message may have contained state-changing data.
    MalformedEvent(Option<String>),
    /// The market was resolved and must no longer be treated as tradable.
    MarketResolved,
    /// A periodic audit confirmed a trusted REST disagreement against an unchanged live book.
    PersistentRestAudit {
        /// Mirror timestamp captured before both audit samples.
        local_timestamp: String,
        /// Hash authorizing the captured mirror.
        local_hash: String,
        /// Timestamp carried by the repeated REST reference.
        rest_timestamp: String,
        /// Independently verified hash carried by the repeated REST reference.
        rest_hash: String,
    },
}

impl ResyncTrigger {
    pub(crate) fn rollback_stall_origin(&self, current_generation: u64) -> Option<&Self> {
        match self {
            Self::IntegrityFault(reason)
                if live_integrity_fault(reason)
                    || matches!(reason, DirtyReason::SnapshotRollback { .. }) =>
            {
                Some(self)
            }
            Self::CurrentSubscribedTransportRecovery {
                disconnected_generation,
            } if disconnected_generation.checked_add(1) == Some(current_generation) => Some(self),
            Self::Disconnected
            | Self::CurrentSubscribedTransportRecovery { .. }
            | Self::IntegrityFault(_)
            | Self::UnknownEvent(_)
            | Self::MalformedEvent(_)
            | Self::MarketResolved
            | Self::PersistentRestAudit { .. } => None,
        }
    }
}

/// One deduplicated resync request exported to the later T2.3 worker.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResyncRequest {
    /// Outcome asset id.
    pub asset_id: String,
    /// Condition id associated with the asset.
    pub market: String,
    /// Fault that requested resynchronization.
    pub trigger: ResyncTrigger,
    /// Connection generation authorizing this request; old requests are never retagged.
    pub connection_generation: u64,
    /// Exact recovery episode and evidence revision captured with the live book mutation.
    pub recovery_token: RecoveryToken,
}

/// Stable metric/log classification for one target-scoped fresh-snapshot request.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TargetRefreshCauseKind {
    /// A REST snapshot shared a cutoff with buffered deltas without ordering proof.
    AmbiguousResyncCutoff,
    /// A self-verified REST snapshot failed while replaying the verified WS tail.
    VerifiedReplayHashMismatch,
    /// Two spaced REST audits disagreed with one unchanged verified mirror root.
    PersistentRestMismatch,
    /// Self-valid REST snapshots remained behind one same-generation live integrity fault.
    SnapshotRollbackStall,
}

impl TargetRefreshCauseKind {
    pub(crate) const fn delivery_failed_counter(self) -> Counter {
        match self {
            Self::AmbiguousResyncCutoff => Counter::ResyncAmbiguousTargetRefreshDeliveryFailed,
            Self::VerifiedReplayHashMismatch => {
                Counter::ResyncReplayHashTargetRefreshDeliveryFailed
            }
            Self::PersistentRestMismatch => Counter::RestAuditTargetRefreshDeliveryFailed,
            Self::SnapshotRollbackStall => Counter::ResyncRollbackTargetRefreshDeliveryFailed,
        }
    }

    pub(crate) const fn succeeded_counter(self) -> Counter {
        match self {
            Self::AmbiguousResyncCutoff => Counter::ResyncAmbiguousTargetRefreshSucceeded,
            Self::VerifiedReplayHashMismatch => Counter::ResyncReplayHashTargetRefreshSucceeded,
            Self::PersistentRestMismatch => Counter::RestAuditTargetRefreshSucceeded,
            Self::SnapshotRollbackStall => Counter::ResyncRollbackTargetRefreshSucceeded,
        }
    }

    pub(crate) const fn stale_counter(self) -> Counter {
        match self {
            Self::AmbiguousResyncCutoff => Counter::ResyncAmbiguousTargetRefreshStale,
            Self::VerifiedReplayHashMismatch => Counter::ResyncReplayHashTargetRefreshStale,
            Self::PersistentRestMismatch => Counter::RestAuditTargetRefreshStale,
            Self::SnapshotRollbackStall => Counter::ResyncRollbackTargetRefreshStale,
        }
    }
}

/// Exact lower bound a target refresh must cover.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TargetRefreshFloor {
    /// A hash-verified local root captured before fail-closed recovery began.
    VerifiedRoot {
        /// Exact exchange timestamp of the verified root.
        timestamp: String,
        /// Exact official summary hash of the verified root.
        hash: String,
    },
    /// Highest observed timestamp, which may include an unverified live integrity fault.
    ObservedWatermark {
        /// Exact exchange timestamp that a fresh snapshot must cover.
        timestamp: String,
    },
}

impl TargetRefreshFloor {
    /// Timestamp component used in structured logs and snapshot coverage checks.
    #[must_use]
    pub fn timestamp(&self) -> &str {
        match self {
            Self::VerifiedRoot { timestamp, .. } | Self::ObservedWatermark { timestamp } => {
                timestamp
            }
        }
    }
}

/// Typed evidence authorizing one target-scoped fresh-snapshot boundary.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TargetRefreshCause {
    /// T2.3d ambiguous cutoff remained unresolved for one bounded REST round.
    AmbiguousResyncCutoff {
        /// Snapshot timestamp shared with buffered deltas.
        snapshot_timestamp: String,
        /// Verified full-summary hash carried by that snapshot.
        snapshot_hash: String,
    },
    /// T2.3f verified snapshot plus replay ended in this exact hash mismatch.
    VerifiedReplayHashMismatch {
        /// Hash advertised by the replayed WS event.
        expected: String,
        /// Hash computed after replay.
        actual: String,
    },
    /// A same-timestamp periodic audit mismatch against a verified local root.
    PersistentRestMismatch {
        /// Mirror timestamp captured before both REST samples.
        local_timestamp: String,
        /// Hash authorizing the captured mirror.
        local_hash: String,
        /// Timestamp carried by the repeated REST reference.
        rest_timestamp: String,
        /// Independently verified hash carried by the repeated REST reference.
        rest_hash: String,
    },
    /// A live integrity fault was followed by a homogeneous, self-valid rollback stall.
    SnapshotRollbackStall {
        /// Explicit current-generation ingest or re-subscribed transport origin.
        original_trigger: ResyncTrigger,
        /// Highest observed timestamp that every recovery snapshot remained behind.
        observed_watermark: String,
        /// Timestamp carried by every homogeneous self-valid REST snapshot.
        rest_timestamp: String,
        /// Official summary hash carried by every homogeneous self-valid REST snapshot.
        rest_hash: String,
        /// Number of complete homogeneous bounded rounds.
        homogeneous_rounds: u32,
        /// Elapsed monotonic evidence window in milliseconds.
        elapsed_ms: u64,
    },
}

impl TargetRefreshCause {
    /// Stable cause bucket shared by metrics and logs.
    #[must_use]
    pub const fn kind(&self) -> TargetRefreshCauseKind {
        match self {
            Self::AmbiguousResyncCutoff { .. } => TargetRefreshCauseKind::AmbiguousResyncCutoff,
            Self::VerifiedReplayHashMismatch { .. } => {
                TargetRefreshCauseKind::VerifiedReplayHashMismatch
            }
            Self::PersistentRestMismatch { .. } => TargetRefreshCauseKind::PersistentRestMismatch,
            Self::SnapshotRollbackStall { .. } => TargetRefreshCauseKind::SnapshotRollbackStall,
        }
    }
}

/// One generation-bound request to obtain an initial full dump for exactly one asset.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TargetRefreshRequest {
    /// Outcome asset id requested on the isolated one-shot subscription.
    pub asset_id: String,
    /// Condition id that must still own the asset.
    pub market: String,
    /// Exact live connection generation that authorized the request.
    pub connection_generation: u64,
    /// Typed recovery evidence.
    pub cause: TargetRefreshCause,
    /// Exact verified root or observed watermark the fresh dump must cover.
    pub floor: TargetRefreshFloor,
    /// Exact recovery episode and evidence revision captured when the command was authorized.
    pub recovery_token: RecoveryToken,
}

impl TargetRefreshRequest {
    pub(crate) fn matches_book(&self, book: &pm_orderbook::OrderBook) -> bool {
        book.market() == self.market
            && matches!(
                book.sync_state().kind(),
                SyncStateKind::Dirty | SyncStateKind::Resyncing
            )
            && book.recovery_token() == self.recovery_token
            && target_refresh_floor_matches(book, &self.floor)
    }
}

/// Complete homogeneous rollback rounds required before escalating a live integrity fault.
pub const SNAPSHOT_ROLLBACK_STALL_MIN_ROUNDS: u32 = 3;
/// Minimum elapsed evidence window for snapshot-rollback escalation.
pub const SNAPSHOT_ROLLBACK_STALL_MIN_ELAPSED_MS: u64 = 15_000;

/// Explicit disposition for every decoded market-channel event.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EventDisposition {
    /// A full book event reached its mapped order book.
    Book {
        /// Target asset.
        asset_id: String,
        /// Order-book state-machine result.
        outcome: ApplyOutcome,
    },
    /// A price-change event reached one mapped order book.
    PriceChange {
        /// Target asset.
        asset_id: String,
        /// Order-book state-machine result.
        outcome: ApplyOutcome,
    },
    /// A tick-size event was applied or explicitly rejected.
    TickSizeChange {
        /// Target asset.
        asset_id: String,
        /// Whether the order-book API accepted the update.
        applied: bool,
    },
    /// A last-trade notification was staged or confirmed for the market's books.
    LastTradePrice {
        /// Subscribed assets whose summary metadata can use the observation.
        affected_assets: Vec<String>,
    },
    /// A documented event was intentionally observed but did not mutate depth.
    IgnoredKnown {
        /// Stable event type.
        event_type: &'static str,
        /// Asset when the event is asset-scoped.
        asset_id: Option<String>,
    },
    /// A resolution event invalidated mapped books.
    MarketResolved {
        /// Subscribed assets made dirty by the resolution.
        affected_assets: Vec<String>,
    },
    /// A known event referenced no subscribed mapping.
    MappingMissing {
        /// Stable event type.
        event_type: String,
        /// Asset id, when present.
        asset_id: Option<String>,
    },
    /// A mapped asset was paired with a different condition.
    MappingMismatch {
        /// Stable event type.
        event_type: String,
        /// Target asset.
        asset_id: String,
        /// Condition expected by the current mapping.
        expected_market: String,
        /// Condition supplied by the message.
        actual_market: String,
    },
    /// A documented event could not be decoded into its typed model.
    ParseFailed {
        /// Event type found in the JSON, if any.
        event_type: Option<String>,
        /// Mapped assets conservatively made dirty.
        affected_assets: Vec<String>,
    },
    /// An undocumented event type was observed.
    Unknown {
        /// Event type string, or a stable missing marker.
        event_type: String,
        /// Mapped assets made dirty because they were explicitly targeted.
        affected_assets: Vec<String>,
    },
    /// A WebSocket control path was explicitly handled.
    Control(ControlMessage),
    /// An impossible local resync transition was surfaced rather than dropped.
    StateTransitionFailed {
        /// Target asset.
        asset_id: String,
        /// Transition error.
        detail: String,
    },
}

/// Result of processing one raw text or JSON data frame.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct FrameReport {
    /// Per-event dispositions in wire order.
    pub dispositions: Vec<EventDisposition>,
    /// Time spent enqueueing coalesced publication intents after all frame mutations completed.
    pub apply_to_publish_intent_us: u64,
}

/// Monotonic protocol counters ready for a later T2.5 exporter.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct ProtocolCounters {
    /// JSON market-data frames processed.
    pub json_frames: u64,
    /// Individual event objects seen, including malformed and unknown objects.
    pub events_seen: u64,
    /// Full book events.
    pub book_events: u64,
    /// Price-change events.
    pub price_change_events: u64,
    /// Tick-size events.
    pub tick_size_change_events: u64,
    /// Known top-of-book events intentionally ignored.
    pub best_bid_ask_ignored: u64,
    /// Last-trade notifications seen. The legacy field name is retained by metrics schema v1.
    pub last_trade_price_ignored: u64,
    /// New-market notifications delegated to discovery.
    pub new_market_ignored: u64,
    /// Market-resolution notifications.
    pub market_resolved_events: u64,
    /// Unknown event types.
    pub unknown_events: u64,
    /// JSON or typed-event parsing failures.
    pub parse_failures: u64,
    /// Events referencing no current asset mapping.
    pub mapping_misses: u64,
    /// Asset/condition mapping mismatches.
    pub mapping_mismatches: u64,
    /// Applied book operations.
    pub applied_book_updates: u64,
    /// Rejected book operations.
    pub rejected_book_updates: u64,
    /// Applied operations that ended unverified.
    pub unverified_book_updates: u64,
    /// WebSocket disconnects or connect failures.
    pub disconnects: u64,
    /// Successful initial subscription sends.
    pub subscription_successes: u64,
    /// Successful dynamic subscription messages.
    pub subscription_updates: u64,
    /// Heartbeat/control messages.
    pub control_messages: u64,
    /// Segmented latency observations.
    pub latency_observations: u64,
    /// Recording hook failures.
    pub recording_failures: u64,
    /// Binary frames received.
    pub binary_frames: u64,
    /// Unsupported low-level WebSocket messages.
    pub unsupported_transport_messages: u64,
    /// T2.3 resync requests that could not be delivered because the hook receiver was closed.
    pub resync_delivery_failures: u64,
}

/// Pure market-channel protocol and book-routing state.
#[derive(Clone, Debug)]
pub struct MarketWsProtocol {
    books: SharedBookSet,
    connection: ConnectionBackoff,
    connection_state: SharedConnectionState,
    fresh_session_snapshot_assets: BTreeSet<String>,
    pending_transport_recovery: BTreeMap<String, PendingTransportRecovery>,
    counters: ProtocolCounters,
    resync_requests: VecDeque<ResyncRequest>,
    pending_resync_assets: BTreeSet<String>,
    diagnostic_sample_every: u64,
    redis_publisher: Option<RedisPublisherHandle>,
    metrics: MetricsHandle,
    pending_frame_publications: Option<BTreeMap<String, RedisPublishChange>>,
    next_reference_frame_ordinal: u64,
    active_reference_frame: Option<ActiveReferenceFrame>,
}

#[derive(Clone, Debug)]
struct ActiveReferenceFrame {
    raw: Option<RawRecordingReceipt>,
    connection_generation: u64,
    frame_ordinal: u64,
    event_ordinal: u32,
}

#[derive(Clone, Debug)]
struct PendingTransportRecovery {
    market: String,
    recovery_token: RecoveryToken,
    disconnected_generation: u64,
    recording: RecordingContinuity,
}

impl PendingTransportRecovery {
    fn matches(&self, book: &pm_orderbook::OrderBook, generation: u64) -> bool {
        self.disconnected_generation.checked_add(1) == Some(generation)
            && book.market() == self.market
            && book.recovery_token() == self.recovery_token
            && matches!(
                book.sync_state().kind(),
                SyncStateKind::Dirty | SyncStateKind::Resyncing
            )
    }
}

impl MarketWsProtocol {
    /// Creates protocol state around a validated multi-book collection.
    #[must_use]
    pub fn new(books: BookSet, backoff: BackoffPolicy, stable_connection_period: Duration) -> Self {
        Self::new_shared(SharedBookSet::new(books), backoff, stable_connection_period)
    }

    /// Creates protocol state around the same synchronized books used by a resync worker.
    #[must_use]
    pub fn new_shared(
        books: SharedBookSet,
        backoff: BackoffPolicy,
        stable_connection_period: Duration,
    ) -> Self {
        let metrics = MetricsRegistry::default().handle();
        Self {
            books,
            connection: ConnectionBackoff::new(backoff, stable_connection_period),
            connection_state: SharedConnectionState::new(),
            fresh_session_snapshot_assets: BTreeSet::new(),
            pending_transport_recovery: BTreeMap::new(),
            counters: ProtocolCounters::default(),
            resync_requests: VecDeque::new(),
            pending_resync_assets: BTreeSet::new(),
            diagnostic_sample_every: 100,
            redis_publisher: None,
            metrics,
            pending_frame_publications: None,
            next_reference_frame_ordinal: 0,
            active_reference_frame: None,
        }
    }

    /// Wires protocol counters and order-book deltas into a shared unified registry.
    #[must_use]
    pub fn with_metrics(mut self, metrics: MetricsHandle) -> Self {
        self.metrics = metrics;
        self
    }

    /// Replaces the metrics sink. Install it before processing events to retain complete totals.
    pub fn set_metrics(&mut self, metrics: MetricsHandle) {
        self.metrics = metrics;
    }

    /// Installs the non-blocking T2.4 materialized-view publication hook.
    #[must_use]
    pub fn with_redis_publisher(mut self, publisher: RedisPublisherHandle) -> Self {
        self.redis_publisher = Some(publisher);
        self
    }

    /// Installs or replaces the non-blocking T2.4 publication hook.
    pub fn set_redis_publisher(&mut self, publisher: RedisPublisherHandle) {
        self.redis_publisher = Some(publisher);
    }

    /// Installs the append-only causal journal used by T3.1e reference-fork proof.
    pub fn install_reference_journal(&mut self, journal: ReferenceJournalHandle) {
        self.books.write().install_reference_journal(journal);
    }

    /// Sets the interval used for sampled parse/mapping/unknown-event logs.
    pub fn set_diagnostic_sample_every(&mut self, every: u64) {
        self.diagnostic_sample_every = every.max(1);
    }

    /// Current multi-book state.
    pub fn books(&self) -> std::sync::RwLockReadGuard<'_, BookSet> {
        self.books.read()
    }

    /// Mutable book access for the later controlled T2.3 resync worker.
    pub fn books_mut(&self) -> std::sync::RwLockWriteGuard<'_, BookSet> {
        self.books.write()
    }

    /// Cloneable handle used to attach the REST resync worker to this exact live state.
    #[must_use]
    pub fn shared_books(&self) -> SharedBookSet {
        self.books.clone()
    }

    /// Cloneable generation gate used to prevent cross-session REST recovery commits.
    #[must_use]
    pub fn shared_connection_state(&self) -> SharedConnectionState {
        self.connection_state.clone()
    }

    /// Connection state.
    #[must_use]
    pub const fn connection_health(&self) -> ConnectionHealth {
        self.connection.health()
    }

    /// Protocol counters.
    #[must_use]
    pub const fn counters(&self) -> &ProtocolCounters {
        &self.counters
    }

    /// Finalizes batches that have received no matching event for at least `finalize_after`.
    ///
    /// Returns the number of batches settled. Failed settlements enqueue the same integrity-fault
    /// resync path as a boundary-triggered mismatch.
    pub fn finalize_quiet_batches(&mut self, finalize_after: Duration) -> usize {
        let metrics = self.metrics.clone();
        let connection_generation = self.connection_state.snapshot().generation;
        let finalized = {
            let mut books = self.books.write();
            let _mutation_started_at_ms = crate::reference_evidence::mutation_started_at_ms();
            let mut finalized = Vec::new();
            for asset_id in books.asset_ids() {
                let transition = {
                    let book = books
                        .get_mut(&asset_id)
                        .expect("asset id came from the same locked book set");
                    if book
                        .pending_batch_for()
                        .is_none_or(|age| age < finalize_after)
                    {
                        None
                    } else {
                        let state_before = ReferenceBookState::capture(book);
                        let counters_before = book.counters().clone();
                        let before = book.sync_state().kind();
                        let _ = book.finalize_pending_batch_at(_mutation_started_at_ms);
                        let reason = newly_dirty_reason(book, before);
                        metrics.record_orderbook_delta(&counters_before, book.counters());
                        let state_after = ReferenceBookState::capture(book);
                        let resync_request = reason.clone().map(|reason| ResyncRequest {
                            asset_id: asset_id.clone(),
                            market: book.market().to_owned(),
                            trigger: ResyncTrigger::IntegrityFault(reason),
                            connection_generation,
                            recovery_token: book.recovery_token(),
                        });
                        Some((state_before, state_after, reason, resync_request))
                    }
                };
                let Some((state_before, state_after, reason, resync_request)) = transition else {
                    continue;
                };
                let disposition = if reason.is_some() {
                    ReferenceDisposition::Barrier
                } else if state_after.is_verified() {
                    ReferenceDisposition::VerifiedMutation
                } else {
                    ReferenceDisposition::PendingMutation
                };
                books.record_reference_ws_mutation(
                    &asset_id,
                    ReferenceTransition {
                        replay_actions: vec![pm_orderbook::recorded::RecordedBookAction::Finalize],
                        mutation_started_at_ms: _mutation_started_at_ms,
                        source: ReferenceMutationSource::WsQuietFinalize,
                        disposition,
                        connection_generation: Some(connection_generation),
                        context: None,
                        before: state_before,
                        after: state_after,
                        barrier_reason: reason.as_ref().map(|_| "quiet_finalize_failed".to_owned()),
                    },
                );
                finalized.push((asset_id, resync_request));
            }
            finalized
        };

        for (asset_id, resync_request) in &finalized {
            if let Some(request) = resync_request {
                self.enqueue_resync_request(request.clone());
            }
            self.notify_asset(asset_id, RedisPublishChange::BookChanged);
        }
        finalized.len()
    }

    /// Applies the exact T2.1 diff type and returns its wire-level asset change.
    pub fn apply_subscription_diff(
        &mut self,
        diff: &SubscriptionDiff,
    ) -> Result<BookSetUpdate, BookSetError> {
        let (update, mut retired_reference_assets) = self
            .books
            .write()
            .apply_subscription_diff_with_retired_evidence(diff)?;
        for asset_id in &update.removed_assets {
            self.fresh_session_snapshot_assets.remove(asset_id);
            self.pending_transport_recovery.remove(asset_id);
        }
        self.fresh_session_snapshot_assets
            .extend(update.added_assets.iter().cloned());
        if let Some(publisher) = &self.redis_publisher {
            for asset_id in &update.removed_assets {
                let _ = publisher.retire_asset_with_evidence(
                    asset_id,
                    retired_reference_assets.remove(asset_id),
                );
            }
        }
        self.notify_assets(&update.added_assets, RedisPublishChange::StateChanged);
        if !diff.is_empty() {
            if let Some(publisher) = &self.redis_publisher {
                publisher.request_full_resync();
            }
        }
        Ok(update)
    }

    /// Records an opened transport.
    pub fn on_connected(&mut self, now: Duration) {
        self.connection_state.on_connected();
        let assets = {
            let mut books = self.books.write();
            let _mutation_started_at_ms = crate::reference_evidence::mutation_started_at_ms();
            books.record_reference_barriers_for_all(
                ReferenceMutationSource::WsContinuityBarrier,
                "connection_generation_started",
            );
            books.asset_ids()
        };
        self.fresh_session_snapshot_assets = assets.into_iter().collect();
        if let Some(publisher) = &self.redis_publisher {
            let _ = publisher.request_full_resync();
        }
        self.connection.on_connected(now);
    }

    /// Records a successful initial subscription send without resetting backoff.
    pub fn on_subscribe_success(&mut self, now: Duration) {
        self.increment_counter(Counter::WsSubscriptionSuccesses);
        self.connection.on_subscribe_success(now);
        let session = self.connection_state.on_subscribe_success();
        if session.permits_recovery() {
            let episodes = std::mem::take(&mut self.pending_transport_recovery);
            let requests = {
                let mut books = self.books.write();
                let recording_before = books.recording_continuity();
                let eligible = episodes
                    .into_iter()
                    .filter(|(asset, episode)| {
                        recording_before.as_ref() == Some(&episode.recording)
                            && books
                                .get(asset)
                                .is_some_and(|book| episode.matches(book, session.generation))
                    })
                    .collect::<Vec<_>>();
                books.subscribe_transport_replay(session.generation);
                let recording_after = books.recording_continuity();
                eligible
                    .into_iter()
                    .filter_map(|(asset_id, episode)| {
                        let book = books.get(&asset_id)?;
                        (recording_after.as_ref() == Some(&episode.recording)
                            && episode.matches(book, session.generation))
                        .then_some(ResyncRequest {
                            asset_id,
                            market: episode.market,
                            trigger: ResyncTrigger::CurrentSubscribedTransportRecovery {
                                disconnected_generation: episode.disconnected_generation,
                            },
                            connection_generation: session.generation,
                            recovery_token: book.recovery_token(),
                        })
                    })
                    .collect::<Vec<_>>()
            };
            self.enqueue_resync_requests(requests);
        }
    }

    /// Records a successful dynamic subscription message.
    pub fn on_subscription_update_success(&mut self) {
        self.increment_counter(Counter::WsSubscriptionUpdates);
    }

    /// Gives the backoff state machine an explicit stable-alive observation.
    pub fn observe_connection_alive(&mut self, now: Duration) -> bool {
        self.connection.observe_alive(now)
    }

    /// Records a connect failure or disconnect, dirties every affected book, and returns retry.
    pub fn on_disconnected(&mut self, now: Duration) -> Duration {
        self.increment_counter(Counter::WsDisconnects);
        let previous_generation = self.connection_state.snapshot().generation;
        let connection_generation = self.connection_state.on_disconnected().generation;
        self.fresh_session_snapshot_assets.clear();
        let (affected, resync_requests, episodes) = {
            let mut books = self.books.write();
            let _mutation_started_at_ms = crate::reference_evidence::mutation_started_at_ms();
            let affected = books.mark_transport_disconnected_with_reference(previous_generation);
            let requests = capture_resync_requests(
                &books,
                &affected,
                ResyncTrigger::Disconnected,
                connection_generation,
            );
            let recording = books.recording_continuity();
            let episodes = requests
                .iter()
                .filter_map(|request| {
                    Some((
                        request.asset_id.clone(),
                        PendingTransportRecovery {
                            market: request.market.clone(),
                            recovery_token: request.recovery_token,
                            disconnected_generation: connection_generation,
                            recording: recording.clone()?,
                        },
                    ))
                })
                .collect();
            (affected, requests, episodes)
        };
        self.pending_transport_recovery = episodes;
        self.notify_assets(&affected, RedisPublishChange::StateChanged);
        self.enqueue_resync_requests(resync_requests);
        self.connection.on_failure(now)
    }

    /// Records an intentional shutdown without changing the retry counter.
    pub fn on_intentional_disconnect(&mut self, now: Duration) {
        self.connection_state.on_disconnected();
        self.fresh_session_snapshot_assets.clear();
        self.pending_transport_recovery.clear();
        self.books.write().record_reference_barriers_for_all(
            ReferenceMutationSource::WsContinuityBarrier,
            "intentional_disconnect",
        );
        if let Some(publisher) = &self.redis_publisher {
            let _ = publisher.request_full_resync();
        }
        self.connection.on_intentional_disconnect(now);
    }

    /// Records one latency sample. It deliberately returns no control action.
    pub fn observe_latency(&mut self, _observation: &super::io::LatencyObservation) {
        self.increment_counter(Counter::WsLatencyObservations);
    }

    /// Accounts for a recording hook failure without changing connection state.
    pub fn record_recording_failure(&mut self) {
        self.increment_counter(Counter::WsRecordingFailures);
        self.pending_transport_recovery.clear();
        {
            let mut books = self.books.write();
            let _mutation_started_at_ms = crate::reference_evidence::mutation_started_at_ms();
            books.invalidate_transport_gap_replay();
            books.record_reference_barriers_for_all(
                ReferenceMutationSource::WsContinuityBarrier,
                "raw_recording_gap",
            );
        }
        if let Some(publisher) = &self.redis_publisher {
            let _ = publisher.request_full_resync();
        }
    }

    /// Accounts for a closed T2.3 resync hook without changing book or connection state.
    pub fn record_resync_delivery_failure(&mut self) {
        self.increment_counter(Counter::WsResyncDeliveryFailures);
    }

    /// Accounts for a binary transport frame.
    pub fn record_binary_frame(&mut self) {
        self.increment_counter(Counter::WsBinaryFrames);
    }

    /// Explicitly handles a heartbeat or empty batch.
    pub fn handle_control(&mut self, control: ControlMessage) -> FrameReport {
        self.increment_counter(Counter::WsControlMessages);
        FrameReport {
            dispositions: vec![EventDisposition::Control(control)],
            ..FrameReport::default()
        }
    }

    /// Handles invalid JSON conservatively and without disconnecting.
    pub fn handle_json_parse_failure(&mut self, raw: &str) -> FrameReport {
        self.begin_frame_publications();
        let parse_failures = self.increment_counter(Counter::WsParseFailures);
        let connection_generation = self.resync_connection_generation();
        let (affected, resync_requests) = {
            let mut books = self.books.write();
            let _mutation_started_at_ms = crate::reference_evidence::mutation_started_at_ms();
            let affected = books.mark_all_dirty_after_continuity_gap_with_reference(
                DirtyReason::ExternalMark,
                ReferenceMutationSource::WsContinuityBarrier,
                "json_parse_failure",
            );
            let requests = capture_resync_requests(
                &books,
                &affected,
                ResyncTrigger::MalformedEvent(None),
                connection_generation,
            );
            (affected, requests)
        };
        self.notify_assets(&affected, RedisPublishChange::StateChanged);
        self.enqueue_resync_requests(resync_requests);
        if self.should_sample(parse_failures) {
            tracing::warn!(
                component = "market_ws",
                source = "clob_market",
                event_type = "json_parse_failure",
                sample = %sample_text(raw),
                affected_books = affected.len(),
                "failed to parse market WebSocket JSON; books marked dirty"
            );
        }
        let apply_to_publish_intent_us = self.finish_frame_publications();
        FrameReport {
            dispositions: vec![EventDisposition::ParseFailed {
                event_type: None,
                affected_assets: affected,
            }],
            apply_to_publish_intent_us,
        }
    }

    /// Routes one parsed JSON event object or array and accounts for every element.
    pub fn handle_json_value(&mut self, payload: Value) -> FrameReport {
        self.handle_json_value_with_receipt(payload, None)
    }

    /// Routes a parsed frame bound to one writer-assigned raw-record receipt.
    pub fn handle_recorded_json_value(
        &mut self,
        payload: Value,
        receipt: Option<RawRecordingReceipt>,
    ) -> FrameReport {
        self.handle_json_value_with_receipt(payload, receipt)
    }

    fn handle_json_value_with_receipt(
        &mut self,
        payload: Value,
        receipt: Option<RawRecordingReceipt>,
    ) -> FrameReport {
        self.increment_counter(Counter::WsJsonFrames);
        let session = self.connection_state.snapshot();
        self.books.write().validate_transport_replay_frame(
            session.permits_recovery().then_some(session.generation),
            receipt.as_ref(),
        );
        self.next_reference_frame_ordinal = self.next_reference_frame_ordinal.saturating_add(1);
        self.active_reference_frame = Some(ActiveReferenceFrame {
            raw: receipt,
            connection_generation: self.connection_state.snapshot().generation,
            frame_ordinal: self.next_reference_frame_ordinal,
            event_ordinal: 0,
        });
        let events = match payload {
            Value::Array(events) if events.is_empty() => {
                self.active_reference_frame = None;
                return self.handle_control(ControlMessage::EmptyBatch);
            }
            Value::Array(events) => events,
            event => vec![event],
        };

        self.begin_frame_publications();
        let mut report = FrameReport::default();
        for (event_ordinal, event) in events.into_iter().enumerate() {
            if let Some(active) = &mut self.active_reference_frame {
                active.event_ordinal = u32::try_from(event_ordinal).unwrap_or(u32::MAX);
            }
            self.increment_counter(Counter::WsEventsSeen);
            self.handle_event_value(event, &mut report.dispositions);
        }
        report.apply_to_publish_intent_us = self.finish_frame_publications();
        self.active_reference_frame = None;
        report
    }

    fn reference_context(&self, asset_ordinal: u32) -> Option<WsCausalContext> {
        let active = self.active_reference_frame.as_ref()?;
        Some(WsCausalContext {
            raw: active.raw.clone()?,
            connection_generation: active.connection_generation,
            frame_ordinal: active.frame_ordinal,
            event_ordinal: active.event_ordinal,
            asset_ordinal,
        })
    }

    fn resync_connection_generation(&self) -> u64 {
        self.active_reference_frame.as_ref().map_or_else(
            || self.connection_state.snapshot().generation,
            |frame| frame.connection_generation,
        )
    }

    /// Marks all books dirty for a non-decodable binary or unsupported transport message.
    pub fn handle_unsupported_transport_message(&mut self, label: &str) -> FrameReport {
        self.begin_frame_publications();
        let unsupported = self.increment_counter(Counter::WsUnsupportedTransportMessages);
        let connection_generation = self.resync_connection_generation();
        let trigger = ResyncTrigger::UnknownEvent(label.to_owned());
        let (affected, resync_requests) = {
            let mut books = self.books.write();
            let _mutation_started_at_ms = crate::reference_evidence::mutation_started_at_ms();
            let affected = books.mark_all_dirty_after_continuity_gap_with_reference(
                DirtyReason::ExternalMark,
                ReferenceMutationSource::WsContinuityBarrier,
                "unsupported_transport_message",
            );
            let requests =
                capture_resync_requests(&books, &affected, trigger, connection_generation);
            (affected, requests)
        };
        self.notify_assets(&affected, RedisPublishChange::StateChanged);
        self.enqueue_resync_requests(resync_requests);
        if self.should_sample(unsupported) {
            tracing::warn!(
                component = "market_ws",
                source = "clob_market",
                event_type = "unsupported_transport_message",
                message_kind = label,
                affected_books = affected.len(),
                "unsupported WebSocket message; books marked dirty"
            );
        }
        let apply_to_publish_intent_us = self.finish_frame_publications();
        FrameReport {
            dispositions: vec![EventDisposition::Unknown {
                event_type: label.to_owned(),
                affected_assets: affected,
            }],
            apply_to_publish_intent_us,
        }
    }

    /// Drains deduplicated controlled-resync requests.
    pub fn drain_resync_requests(&mut self) -> Vec<ResyncRequest> {
        let requests = self.resync_requests.drain(..).collect::<Vec<_>>();
        for request in &requests {
            self.pending_resync_assets.remove(&request.asset_id);
        }
        requests
    }

    fn handle_event_value(&mut self, value: Value, dispositions: &mut Vec<EventDisposition>) {
        let event_type = value
            .get("event_type")
            .and_then(Value::as_str)
            .map(str::to_owned);
        let Some(event_type_name) = event_type.as_deref() else {
            self.handle_unknown_or_malformed(value, None, dispositions);
            return;
        };

        if !matches!(
            event_type_name,
            "book"
                | "price_change"
                | "tick_size_change"
                | "best_bid_ask"
                | "last_trade_price"
                | "new_market"
                | "market_resolved"
        ) {
            self.handle_unknown_or_malformed(value, event_type, dispositions);
            return;
        }

        let parsed = serde_json::from_value::<MarketEvent>(value.clone());
        let event = match parsed {
            Ok(event) => event,
            Err(error) => {
                let parse_failures = self.increment_counter(Counter::WsParseFailures);
                let targets = target_assets(&value);
                self.count_unmapped_targets(event_type_name, &targets);
                let (affected, resync_requests) = self.mark_targets_dirty(
                    &value,
                    DirtyReason::ExternalMark,
                    ResyncTrigger::MalformedEvent(Some(event_type_name.to_owned())),
                );
                self.enqueue_resync_requests(resync_requests);
                if self.should_sample(parse_failures) {
                    tracing::warn!(
                        component = "market_ws",
                        source = "clob_market",
                        event_type = event_type_name,
                        error = %error,
                        affected_books = affected.len(),
                        "failed to decode typed market WebSocket event"
                    );
                }
                dispositions.push(EventDisposition::ParseFailed {
                    event_type: Some(event_type_name.to_owned()),
                    affected_assets: affected,
                });
                return;
            }
        };

        match event {
            MarketEvent::Book(snapshot) => self.handle_book(snapshot, dispositions),
            MarketEvent::PriceChange(event) => self.handle_price_change(event, dispositions),
            MarketEvent::TickSizeChange(event) => {
                self.increment_counter(Counter::WsTickSizeChangeEvents);
                let asset_id = event.asset_id.clone();
                if !self.mapping_matches("tick_size_change", &asset_id, &event.market, dispositions)
                {
                    return;
                }

                let connection_generation = self.resync_connection_generation();
                let context = self.reference_context(0);
                let (applied, resync_request) = {
                    let mut books = self.books.write();
                    let _mutation_started_at_ms =
                        crate::reference_evidence::mutation_started_at_ms();
                    let (applied, dirty_reason, state_before, state_after, resync_request) = {
                        let book = books
                            .get_mut(&asset_id)
                            .expect("mapping was checked immediately above");
                        let state_before = ReferenceBookState::capture(book);
                        let counters_before = book.counters().clone();
                        let before = book.sync_state().kind();
                        let applied =
                            book.apply_tick_size_change_at(&event, _mutation_started_at_ms);
                        let dirty_reason = newly_dirty_reason(book, before);
                        self.metrics
                            .record_orderbook_delta(&counters_before, book.counters());
                        let state_after = ReferenceBookState::capture(book);
                        let resync_request = dirty_reason.clone().map(|reason| ResyncRequest {
                            asset_id: asset_id.clone(),
                            market: book.market().to_owned(),
                            trigger: ResyncTrigger::IntegrityFault(reason),
                            connection_generation,
                            recovery_token: book.recovery_token(),
                        });
                        (
                            applied,
                            dirty_reason,
                            state_before,
                            state_after,
                            resync_request,
                        )
                    };
                    let disposition = if dirty_reason.is_some() {
                        ReferenceDisposition::Barrier
                    } else if !applied {
                        ReferenceDisposition::Rejected
                    } else if state_after.is_verified() {
                        ReferenceDisposition::VerifiedMutation
                    } else {
                        ReferenceDisposition::PendingMutation
                    };
                    books.record_reference_ws_mutation(
                        &asset_id,
                        ReferenceTransition {
                            replay_actions: vec![
                                pm_orderbook::recorded::RecordedBookAction::TickSize,
                            ],
                            mutation_started_at_ms: _mutation_started_at_ms,
                            source: ReferenceMutationSource::WsTickSize,
                            disposition,
                            connection_generation: None,
                            context: context.clone().map(Into::into),
                            before: state_before,
                            after: state_after,
                            barrier_reason: dirty_reason
                                .as_ref()
                                .map(|_| "tick_size_integrity_fault".to_owned()),
                        },
                    );
                    (applied, resync_request)
                };
                if applied {
                    self.increment_counter(Counter::WsAppliedBookUpdates);
                    self.increment_counter(Counter::WsUnverifiedBookUpdates);
                } else {
                    self.increment_counter(Counter::WsRejectedBookUpdates);
                }
                if let Some(request) = resync_request {
                    self.enqueue_resync_request(request);
                }
                self.notify_asset(&asset_id, RedisPublishChange::BookChanged);
                dispositions.push(EventDisposition::TickSizeChange { asset_id, applied });
            }
            MarketEvent::BestBidAsk(event) => {
                self.increment_counter(Counter::WsBestBidAskIgnored);
                self.record_ignored_asset(
                    "best_bid_ask",
                    event.asset_id,
                    event.market,
                    dispositions,
                );
            }
            MarketEvent::LastTradePrice(event) => {
                self.handle_last_trade_price(event, dispositions);
            }
            MarketEvent::NewMarket(_) => {
                self.increment_counter(Counter::WsNewMarketIgnored);
                dispositions.push(EventDisposition::IgnoredKnown {
                    event_type: "new_market",
                    asset_id: None,
                });
            }
            MarketEvent::MarketResolved(event) => {
                self.increment_counter(Counter::WsMarketResolvedEvents);
                let connection_generation = self.resync_connection_generation();
                let mut targets = event.assets_ids;
                if targets.is_empty() {
                    targets = self.books.read().assets_for_market(&event.market);
                }
                let raw_context = self.reference_context(0);
                let (affected, missing, resync_requests) = {
                    let mut books = self.books.write();
                    let _mutation_started_at_ms =
                        crate::reference_evidence::mutation_started_at_ms();
                    let mut affected = Vec::new();
                    for (ordinal, asset) in targets
                        .iter()
                        .collect::<BTreeSet<_>>()
                        .into_iter()
                        .enumerate()
                    {
                        let Some(book) = books.get_mut(asset) else {
                            continue;
                        };
                        let before = ReferenceBookState::capture(book);
                        book.invalidate_resync_replay_proof_for_new_fault();
                        book.mark_dirty_preserving_verified_floor(DirtyReason::ExternalMark);
                        let after = ReferenceBookState::capture(book);
                        let context = raw_context.clone().map(|mut context| {
                            context.asset_ordinal = u32::try_from(ordinal).unwrap_or(u32::MAX);
                            context.into()
                        });
                        books.record_reference_ws_mutation(
                            asset,
                            ReferenceTransition {
                                replay_actions: vec![
                                    Action::InvalidateReplayForNewFault,
                                    Action::MarkDirtyPreservingFloor {
                                        reason: DirtyReason::ExternalMark,
                                    },
                                ],
                                mutation_started_at_ms: _mutation_started_at_ms,
                                source: ReferenceMutationSource::WsContinuityBarrier,
                                disposition: ReferenceDisposition::Barrier,
                                connection_generation: Some(connection_generation),
                                context,
                                before,
                                after,
                                barrier_reason: Some("market_resolved".to_owned()),
                            },
                        );
                        affected.push(asset.clone());
                    }
                    let missing = targets
                        .iter()
                        .filter(|asset_id| books.get(asset_id).is_none())
                        .cloned()
                        .collect::<Vec<_>>();
                    let requests = capture_resync_requests(
                        &books,
                        &affected,
                        ResyncTrigger::MarketResolved,
                        connection_generation,
                    );
                    (affected, missing, requests)
                };
                for asset_id in missing {
                    self.record_mapping_miss("market_resolved", Some(asset_id), dispositions);
                }
                self.notify_assets(&affected, RedisPublishChange::StateChanged);
                self.enqueue_resync_requests(resync_requests);
                dispositions.push(EventDisposition::MarketResolved {
                    affected_assets: affected,
                });
            }
        }
    }

    fn handle_book(
        &mut self,
        snapshot: pm_core::types::events::BookEvent,
        dispositions: &mut Vec<EventDisposition>,
    ) {
        self.increment_counter(Counter::WsBookEvents);
        let asset_id = snapshot.asset_id.clone();
        if !self.mapping_matches("book", &asset_id, &snapshot.market, dispositions) {
            return;
        }

        let fresh_session_snapshot = self.fresh_session_snapshot_assets.contains(&asset_id);
        let connection_generation = self.resync_connection_generation();
        let context = self.reference_context(0);
        let has_raw_context = context.is_some();
        let isolated_root = context.as_ref().and_then(|_| {
            let isolated = OrderBook::from_book_snapshot(&snapshot);
            isolated.verified_view().is_ok().then_some(isolated)
        });
        let mut replay_actions = Vec::new();
        let (outcome, transition_error, resync_request) = {
            let mut books = self.books.write();
            let _mutation_started_at_ms = crate::reference_evidence::mutation_started_at_ms();
            let (
                outcome,
                dirty_reason,
                transition_error,
                state_before,
                state_after,
                recovery_snapshot,
                root_replay_equivalent,
                resync_request,
            ) = {
                let book = books
                    .get_mut(&asset_id)
                    .expect("mapping was checked immediately above");
                let state_before = ReferenceBookState::capture(book);
                let counters_before = book.counters().clone();
                let before = book.sync_state().kind();
                // A fresh-session snapshot clears the disconnected session's recovery buffer and
                // is a valid new root. Same-session `complete_resync`, however, may replay earlier
                // buffered frames after this raw snapshot, so that snapshot cannot stand alone as
                // the resulting state's audit root.
                let recovery_snapshot =
                    !fresh_session_snapshot && before == SyncStateKind::Resyncing;
                replay_actions.push(
                    if fresh_session_snapshot
                        && matches!(before, SyncStateKind::Dirty | SyncStateKind::Resyncing)
                    {
                        Action::CompleteWsSession
                    } else if before == SyncStateKind::Resyncing {
                        Action::CompleteResync
                    } else {
                        Action::ApplyBook
                    },
                );
                let result = if fresh_session_snapshot
                    && matches!(before, SyncStateKind::Dirty | SyncStateKind::Resyncing)
                {
                    book.complete_ws_session_snapshot(&snapshot)
                        .map_err(|error| error.to_string())
                } else if before == SyncStateKind::Resyncing {
                    book.complete_resync(&snapshot)
                        .map_err(|error| error.to_string())
                } else {
                    Ok(book.apply_book_snapshot_checked_at(&snapshot, _mutation_started_at_ms))
                };
                let result = match result {
                    Ok(outcome) => (Some(outcome), newly_dirty_reason(book, before), None),
                    Err(error) => {
                        replay_actions.extend([
                            Action::InvalidateReplay,
                            Action::MarkDirty {
                                reason: DirtyReason::ExternalMark,
                            },
                        ]);
                        book.invalidate_resync_replay_proof();
                        book.mark_dirty(DirtyReason::ExternalMark);
                        (None, dirty_reason(book), Some(error))
                    }
                };
                self.metrics
                    .record_orderbook_delta(&counters_before, book.counters());
                let state_after = ReferenceBookState::capture(book);
                let root_replay_equivalent = isolated_root
                    .as_ref()
                    .is_some_and(|isolated| isolated.reference_replay_equivalent(book));
                // Dirty books preserve their first fault, while the request must describe this
                // actual rejection. Prefer its typed reason; reconstruct only the discarded floor.
                let rollback = matches!(
                    result.0,
                    Some(ApplyOutcome::Rejected {
                        reason: pm_orderbook::ApplyRejection::SnapshotRollback,
                    })
                )
                .then(|| {
                    result
                        .1
                        .as_ref()
                        .filter(|reason| matches!(reason, DirtyReason::SnapshotRollback { .. }))
                        .cloned()
                        .or_else(|| {
                            book.resync_observed_watermark()
                                .or_else(|| book.timestamp())
                                .map(|floor| DirtyReason::SnapshotRollback {
                                    current_timestamp: floor.to_owned(),
                                    snapshot_timestamp: snapshot.timestamp.clone(),
                                })
                        })
                })
                .flatten();
                let resync_trigger = rollback
                    .or_else(|| result.1.clone())
                    .map(ResyncTrigger::IntegrityFault)
                    .or_else(|| {
                        (fresh_session_snapshot
                            && matches!(before, SyncStateKind::Dirty | SyncStateKind::Resyncing)
                            && book.sync_state().kind() != SyncStateKind::Synced)
                            .then_some(ResyncTrigger::Disconnected)
                    });
                let resync_request = resync_trigger.map(|trigger| ResyncRequest {
                    asset_id: asset_id.clone(),
                    market: book.market().to_owned(),
                    trigger,
                    connection_generation,
                    recovery_token: book.recovery_token(),
                });
                (
                    result.0,
                    result.1,
                    result.2,
                    state_before,
                    state_after,
                    recovery_snapshot,
                    root_replay_equivalent,
                    resync_request,
                )
            };
            let verified_application = outcome.as_ref().is_some_and(|outcome| {
                matches!(outcome, ApplyOutcome::Applied { verified: true, .. })
            }) && state_after.is_verified()
                && dirty_reason.is_none()
                && transition_error.is_none();
            // An invalid first dump must not spend this generation's recovery authority. A
            // successful normal-path dump also consumes it when REST already recovered the book.
            if verified_application {
                self.fresh_session_snapshot_assets.remove(&asset_id);
            }
            let verified_mutation = verified_application
                && !recovery_snapshot
                && context.as_ref().is_some_and(|context| {
                    books.can_extend_reference_ws_book(
                        &asset_id,
                        context,
                        &state_before,
                        &state_after,
                    )
                });
            let verified_root = context.is_some()
                && !recovery_snapshot
                && verified_application
                && root_replay_equivalent;
            let root_barrier_reason = (!verified_mutation && !verified_root).then(|| {
                if !has_raw_context {
                    "ws_book_missing_raw_context".to_owned()
                } else if recovery_snapshot {
                    "ws_recovery_snapshot_not_direct_root".to_owned()
                } else if !root_replay_equivalent {
                    "ws_book_not_self_contained".to_owned()
                } else {
                    "ws_book_did_not_establish_verified_root".to_owned()
                }
            });
            books.record_reference_ws_mutation(
                &asset_id,
                ReferenceTransition {
                    replay_actions,
                    mutation_started_at_ms: _mutation_started_at_ms,
                    source: ReferenceMutationSource::WsBook,
                    disposition: if verified_mutation {
                        ReferenceDisposition::VerifiedMutation
                    } else if verified_root {
                        ReferenceDisposition::VerifiedRoot
                    } else {
                        ReferenceDisposition::Barrier
                    },
                    connection_generation: None,
                    context: context.map(Into::into),
                    before: state_before,
                    after: state_after,
                    barrier_reason: root_barrier_reason,
                },
            );
            (outcome, transition_error, resync_request)
        };

        if let Some(request) = resync_request {
            self.enqueue_resync_request(request);
        }
        self.notify_asset(&asset_id, RedisPublishChange::BookChanged);
        if let Some(detail) = transition_error {
            self.increment_counter(Counter::WsRejectedBookUpdates);
            dispositions.push(EventDisposition::StateTransitionFailed { asset_id, detail });
            return;
        }

        let outcome = outcome.expect("successful branch always supplies an outcome");
        self.record_apply_outcome(&outcome);
        dispositions.push(EventDisposition::Book { asset_id, outcome });
    }

    fn handle_price_change(
        &mut self,
        event: PriceChangeEvent,
        dispositions: &mut Vec<EventDisposition>,
    ) {
        self.increment_counter(Counter::WsPriceChangeEvents);
        let connection_generation = self.resync_connection_generation();
        let target_assets = event
            .price_changes
            .iter()
            .map(|change| change.asset_id.clone())
            .collect::<BTreeSet<_>>();

        if target_assets.is_empty() {
            self.increment_counter(Counter::WsParseFailures);
            let (affected, resync_requests) = {
                let mut books = self.books.write();
                let _mutation_started_at_ms = crate::reference_evidence::mutation_started_at_ms();
                let assets = books.assets_for_market(&event.market);
                let affected = books.mark_assets_dirty_after_continuity_gap_with_reference(
                    assets,
                    DirtyReason::ExternalMark,
                    ReferenceMutationSource::WsContinuityBarrier,
                    "empty_price_change",
                );
                let requests = capture_resync_requests(
                    &books,
                    &affected,
                    ResyncTrigger::MalformedEvent(Some("price_change".to_owned())),
                    connection_generation,
                );
                (affected, requests)
            };
            self.enqueue_resync_requests(resync_requests);
            dispositions.push(EventDisposition::ParseFailed {
                event_type: Some("price_change".to_owned()),
                affected_assets: affected,
            });
            return;
        }

        for (asset_ordinal, asset_id) in target_assets.into_iter().enumerate() {
            if !self.mapping_matches("price_change", &asset_id, &event.market, dispositions) {
                continue;
            }

            let context = self.reference_context(u32::try_from(asset_ordinal).unwrap_or(u32::MAX));
            let (outcome, resync_request) = {
                let mut books = self.books.write();
                let _mutation_started_at_ms = crate::reference_evidence::mutation_started_at_ms();
                let (outcome, dirty_reason, state_before, state_after, resync_request) = {
                    let book = books
                        .get_mut(&asset_id)
                        .expect("mapping was checked immediately above");
                    let state_before = ReferenceBookState::capture(book);
                    let counters_before = book.counters().clone();
                    let before = book.sync_state().kind();
                    let outcome =
                        book.apply_price_change_checked_at(&event, _mutation_started_at_ms);
                    let dirty_reason = newly_dirty_reason(book, before);
                    self.metrics
                        .record_orderbook_delta(&counters_before, book.counters());
                    let state_after = ReferenceBookState::capture(book);
                    let resync_request = dirty_reason.clone().map(|reason| ResyncRequest {
                        asset_id: asset_id.clone(),
                        market: book.market().to_owned(),
                        trigger: ResyncTrigger::IntegrityFault(reason),
                        connection_generation,
                        recovery_token: book.recovery_token(),
                    });
                    (
                        outcome,
                        dirty_reason,
                        state_before,
                        state_after,
                        resync_request,
                    )
                };
                let disposition = if dirty_reason.is_some() {
                    ReferenceDisposition::Barrier
                } else {
                    match &outcome {
                        ApplyOutcome::Rejected { .. } | ApplyOutcome::Ignored => {
                            ReferenceDisposition::Rejected
                        }
                        ApplyOutcome::Applied { .. } if state_after.is_verified() => {
                            ReferenceDisposition::VerifiedMutation
                        }
                        ApplyOutcome::Applied { .. } => ReferenceDisposition::PendingMutation,
                    }
                };
                books.record_reference_ws_mutation(
                    &asset_id,
                    ReferenceTransition {
                        replay_actions: vec![
                            pm_orderbook::recorded::RecordedBookAction::PriceChange,
                        ],
                        mutation_started_at_ms: _mutation_started_at_ms,
                        source: ReferenceMutationSource::WsPriceChange,
                        disposition,
                        connection_generation: None,
                        context: context.map(Into::into),
                        before: state_before,
                        after: state_after,
                        barrier_reason: dirty_reason
                            .as_ref()
                            .map(|_| "price_change_integrity_fault".to_owned()),
                    },
                );
                (outcome, resync_request)
            };
            if let Some(request) = resync_request {
                self.enqueue_resync_request(request);
            }
            self.notify_asset(&asset_id, RedisPublishChange::BookChanged);
            self.record_apply_outcome(&outcome);
            dispositions.push(EventDisposition::PriceChange { asset_id, outcome });
        }
    }

    fn handle_last_trade_price(
        &mut self,
        event: LastTradePriceEvent,
        dispositions: &mut Vec<EventDisposition>,
    ) {
        self.increment_counter(Counter::WsLastTradePriceEvents);
        if !self.mapping_matches(
            "last_trade_price",
            &event.asset_id,
            &event.market,
            dispositions,
        ) {
            return;
        }

        let targets = self.books.read().assets_for_market(&event.market);
        let mut affected_assets = Vec::new();
        {
            let mut books = self.books.write();
            let _mutation_started_at_ms = crate::reference_evidence::mutation_started_at_ms();
            for (asset_ordinal, asset_id) in targets.into_iter().enumerate() {
                let transition = {
                    let Some(book) = books.get_mut(&asset_id) else {
                        continue;
                    };
                    let state_before = ReferenceBookState::capture(book);
                    let _ = book.observe_last_trade_price(&event);
                    let state_after = ReferenceBookState::capture(book);
                    Some((state_before, state_after))
                };
                let Some((state_before, state_after)) = transition else {
                    continue;
                };
                books.record_reference_ws_mutation(
                    &asset_id,
                    ReferenceTransition {
                        replay_actions: vec![pm_orderbook::recorded::RecordedBookAction::LastTrade],
                        mutation_started_at_ms: _mutation_started_at_ms,
                        source: ReferenceMutationSource::WsLastTradePrice,
                        // A last-trade notification carries no summary hash. Even when the
                        // currently visible depth remains Synced, candidate staging is authorized
                        // only by a later hash-bearing event.
                        disposition: ReferenceDisposition::PendingMutation,
                        connection_generation: None,
                        context: self
                            .reference_context(u32::try_from(asset_ordinal).unwrap_or(u32::MAX))
                            .map(Into::into),
                        before: state_before,
                        after: state_after,
                        barrier_reason: None,
                    },
                );
                affected_assets.push(asset_id);
            }
        }
        self.notify_assets(&affected_assets, RedisPublishChange::StateChanged);
        dispositions.push(EventDisposition::LastTradePrice { affected_assets });
    }

    fn record_apply_outcome(&mut self, outcome: &ApplyOutcome) {
        match outcome {
            ApplyOutcome::Applied { verified, .. } => {
                self.increment_counter(Counter::WsAppliedBookUpdates);
                if !verified {
                    self.increment_counter(Counter::WsUnverifiedBookUpdates);
                }
            }
            ApplyOutcome::Rejected { .. } => {
                self.increment_counter(Counter::WsRejectedBookUpdates);
            }
            ApplyOutcome::Ignored => {
                self.increment_counter(Counter::WsMappingMismatches);
            }
        }
    }

    fn mapping_matches(
        &mut self,
        event_type: &str,
        asset_id: &str,
        market: &str,
        dispositions: &mut Vec<EventDisposition>,
    ) -> bool {
        let mapped_market = self
            .books
            .read()
            .get(asset_id)
            .map(|book| book.market().to_owned());
        let Some(expected_market) = mapped_market else {
            self.record_mapping_miss(event_type, Some(asset_id.to_owned()), dispositions);
            return false;
        };
        if expected_market == market {
            return true;
        }

        let mapping_mismatches = self.increment_counter(Counter::WsMappingMismatches);
        let connection_generation = self.resync_connection_generation();
        let resync_request = {
            let mut books = self.books.write();
            let _mutation_started_at_ms = crate::reference_evidence::mutation_started_at_ms();
            books.mark_assets_dirty_after_continuity_gap_with_reference(
                [asset_id],
                DirtyReason::ExternalMark,
                ReferenceMutationSource::WsContinuityBarrier,
                "asset_market_mapping_mismatch",
            );
            capture_resync_request(
                &books,
                asset_id,
                ResyncTrigger::MalformedEvent(Some(event_type.to_owned())),
                connection_generation,
            )
        };
        self.notify_asset(asset_id, RedisPublishChange::StateChanged);
        if let Some(request) = resync_request {
            self.enqueue_resync_request(request);
        }
        if self.should_sample(mapping_mismatches) {
            tracing::warn!(
                component = "market_ws",
                source = "clob_market",
                event_type,
                asset_id,
                expected_market,
                actual_market = market,
                "market WebSocket asset/condition mapping mismatch"
            );
        }
        dispositions.push(EventDisposition::MappingMismatch {
            event_type: event_type.to_owned(),
            asset_id: asset_id.to_owned(),
            expected_market,
            actual_market: market.to_owned(),
        });
        false
    }

    fn record_ignored_asset(
        &mut self,
        event_type: &'static str,
        asset_id: String,
        market: String,
        dispositions: &mut Vec<EventDisposition>,
    ) {
        if self.mapping_matches(event_type, &asset_id, &market, dispositions) {
            dispositions.push(EventDisposition::IgnoredKnown {
                event_type,
                asset_id: Some(asset_id),
            });
        }
    }

    fn record_mapping_miss(
        &mut self,
        event_type: &str,
        asset_id: Option<String>,
        dispositions: &mut Vec<EventDisposition>,
    ) {
        let mapping_misses = self.increment_counter(Counter::WsMappingMisses);
        if self.should_sample(mapping_misses) {
            tracing::warn!(
                component = "market_ws",
                source = "clob_market",
                event_type,
                asset_id = asset_id.as_deref().unwrap_or(""),
                "market WebSocket event had no subscription mapping"
            );
        }
        dispositions.push(EventDisposition::MappingMissing {
            event_type: event_type.to_owned(),
            asset_id,
        });
    }

    fn handle_unknown_or_malformed(
        &mut self,
        value: Value,
        event_type: Option<String>,
        dispositions: &mut Vec<EventDisposition>,
    ) {
        let unknown_events = self.increment_counter(Counter::WsUnknownEvents);
        let label = event_type
            .clone()
            .unwrap_or_else(|| "<missing-event-type>".to_owned());
        let targets = target_assets(&value);
        self.count_unmapped_targets(&label, &targets);
        let (affected, resync_requests) = self.mark_targets_dirty(
            &value,
            DirtyReason::ExternalMark,
            ResyncTrigger::UnknownEvent(label.clone()),
        );
        self.enqueue_resync_requests(resync_requests);
        if self.should_sample(unknown_events) {
            tracing::warn!(
                component = "market_ws",
                source = "clob_market",
                event_type = %label,
                affected_books = affected.len(),
                sample = %sample_text(&value.to_string()),
                "unknown market WebSocket event"
            );
        }
        dispositions.push(EventDisposition::Unknown {
            event_type: label,
            affected_assets: affected,
        });
    }

    fn mark_targets_dirty(
        &mut self,
        value: &Value,
        reason: DirtyReason,
        trigger: ResyncTrigger,
    ) -> (Vec<String>, Vec<ResyncRequest>) {
        let connection_generation = self.resync_connection_generation();
        let mut targets = target_assets(value);
        if targets.is_empty() {
            if let Some(market) = value.get("market").and_then(Value::as_str) {
                targets.extend(self.books.read().assets_for_market(market));
            }
        }
        let (affected, resync_requests) = {
            let mut books = self.books.write();
            let _mutation_started_at_ms = crate::reference_evidence::mutation_started_at_ms();
            let affected = books.mark_assets_dirty_after_continuity_gap_with_reference(
                targets,
                reason,
                ReferenceMutationSource::WsContinuityBarrier,
                "unknown_or_malformed_event",
            );
            let requests =
                capture_resync_requests(&books, &affected, trigger, connection_generation);
            (affected, requests)
        };
        self.notify_assets(&affected, RedisPublishChange::StateChanged);
        (affected, resync_requests)
    }

    fn count_unmapped_targets(&mut self, event_type: &str, targets: &BTreeSet<String>) {
        let known_targets = {
            let books = self.books.read();
            targets
                .iter()
                .filter(|asset_id| books.get(asset_id).is_some())
                .cloned()
                .collect::<BTreeSet<_>>()
        };
        for asset_id in targets {
            if known_targets.contains(asset_id) {
                continue;
            }
            let mapping_misses = self.increment_counter(Counter::WsMappingMisses);
            if self.should_sample(mapping_misses) {
                tracing::warn!(
                    component = "market_ws",
                    source = "clob_market",
                    event_type,
                    asset_id,
                    "market WebSocket event target had no subscription mapping"
                );
            }
        }
    }

    fn enqueue_resync_requests<I>(&mut self, requests: I)
    where
        I: IntoIterator<Item = ResyncRequest>,
    {
        for request in requests {
            self.enqueue_resync_request(request);
        }
    }

    fn enqueue_resync_request(&mut self, request: ResyncRequest) {
        let asset_id = request.asset_id.clone();
        if !matches!(request.trigger, ResyncTrigger::Disconnected) {
            self.pending_transport_recovery.remove(&asset_id);
        }
        if let Some(pending) = self
            .resync_requests
            .iter_mut()
            .find(|pending| pending.asset_id == asset_id)
        {
            if !same_request_version(&request, pending) {
                *pending = request;
            }
            return;
        }
        self.pending_resync_assets.insert(asset_id);
        self.resync_requests.push_back(request);
    }

    fn notify_asset(&mut self, asset_id: &str, change: RedisPublishChange) {
        if let Some(pending) = &mut self.pending_frame_publications {
            pending.insert(asset_id.to_owned(), change);
        } else if let Some(publisher) = &self.redis_publisher {
            let _ = publisher.notify_asset(asset_id, change);
        }
    }

    fn notify_assets<I, S>(&mut self, asset_ids: I, change: RedisPublishChange)
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        for asset_id in asset_ids {
            self.notify_asset(asset_id.as_ref(), change);
        }
    }

    fn begin_frame_publications(&mut self) {
        debug_assert!(self.pending_frame_publications.is_none());
        self.pending_frame_publications = Some(BTreeMap::new());
    }

    fn finish_frame_publications(&mut self) -> u64 {
        let pending = self.pending_frame_publications.take().unwrap_or_default();
        let started = Instant::now();
        if let Some(publisher) = &self.redis_publisher {
            for (asset_id, change) in pending {
                let _ = publisher.notify_asset(asset_id, change);
            }
        }
        started.elapsed().as_micros().try_into().unwrap_or(u64::MAX)
    }

    fn increment_counter(&mut self, counter: Counter) -> u64 {
        let value = match counter {
            Counter::WsJsonFrames => &mut self.counters.json_frames,
            Counter::WsEventsSeen => &mut self.counters.events_seen,
            Counter::WsBookEvents => &mut self.counters.book_events,
            Counter::WsPriceChangeEvents => &mut self.counters.price_change_events,
            Counter::WsTickSizeChangeEvents => &mut self.counters.tick_size_change_events,
            Counter::WsBestBidAskIgnored => &mut self.counters.best_bid_ask_ignored,
            Counter::WsLastTradePriceEvents => &mut self.counters.last_trade_price_ignored,
            Counter::WsNewMarketIgnored => &mut self.counters.new_market_ignored,
            Counter::WsMarketResolvedEvents => &mut self.counters.market_resolved_events,
            Counter::WsUnknownEvents => &mut self.counters.unknown_events,
            Counter::WsParseFailures => &mut self.counters.parse_failures,
            Counter::WsMappingMisses => &mut self.counters.mapping_misses,
            Counter::WsMappingMismatches => &mut self.counters.mapping_mismatches,
            Counter::WsAppliedBookUpdates => &mut self.counters.applied_book_updates,
            Counter::WsRejectedBookUpdates => &mut self.counters.rejected_book_updates,
            Counter::WsUnverifiedBookUpdates => &mut self.counters.unverified_book_updates,
            Counter::WsDisconnects => &mut self.counters.disconnects,
            Counter::WsSubscriptionSuccesses => &mut self.counters.subscription_successes,
            Counter::WsSubscriptionUpdates => &mut self.counters.subscription_updates,
            Counter::WsControlMessages => &mut self.counters.control_messages,
            Counter::WsLatencyObservations => &mut self.counters.latency_observations,
            Counter::WsRecordingFailures => &mut self.counters.recording_failures,
            Counter::WsBinaryFrames => &mut self.counters.binary_frames,
            Counter::WsUnsupportedTransportMessages => {
                &mut self.counters.unsupported_transport_messages
            }
            Counter::WsResyncDeliveryFailures => &mut self.counters.resync_delivery_failures,
            _ => unreachable!("MarketWsProtocol only increments WebSocket counters"),
        };
        *value = value.saturating_add(1);
        self.metrics.increment(counter);
        *value
    }

    fn should_sample(&self, count: u64) -> bool {
        count == 1 || count.is_multiple_of(self.diagnostic_sample_every)
    }
}

fn newly_dirty_reason(
    book: &pm_orderbook::OrderBook,
    before: SyncStateKind,
) -> Option<DirtyReason> {
    (before != SyncStateKind::Dirty)
        .then(|| dirty_reason(book))
        .flatten()
}

fn same_request_version(left: &ResyncRequest, right: &ResyncRequest) -> bool {
    left.market == right.market
        && left.connection_generation == right.connection_generation
        && left.recovery_token == right.recovery_token
        && left.trigger == right.trigger
}

fn capture_resync_request(
    books: &BookSet,
    asset_id: &str,
    trigger: ResyncTrigger,
    connection_generation: u64,
) -> Option<ResyncRequest> {
    let book = books.get(asset_id)?;
    Some(ResyncRequest {
        asset_id: asset_id.to_owned(),
        market: book.market().to_owned(),
        trigger,
        connection_generation,
        recovery_token: book.recovery_token(),
    })
}

fn capture_resync_requests(
    books: &BookSet,
    asset_ids: &[String],
    trigger: ResyncTrigger,
    connection_generation: u64,
) -> Vec<ResyncRequest> {
    asset_ids
        .iter()
        .filter_map(|asset_id| {
            capture_resync_request(books, asset_id, trigger.clone(), connection_generation)
        })
        .collect()
}

fn dirty_reason(book: &pm_orderbook::OrderBook) -> Option<DirtyReason> {
    match book.sync_state() {
        SyncState::Dirty { reason, .. } => Some(reason.clone()),
        SyncState::Synced { .. } | SyncState::Pending { .. } | SyncState::Resyncing { .. } => None,
    }
}

fn target_refresh_floor_matches(
    book: &pm_orderbook::OrderBook,
    floor: &TargetRefreshFloor,
) -> bool {
    match floor {
        TargetRefreshFloor::VerifiedRoot { timestamp, hash } => {
            book.timestamp() == Some(timestamp.as_str())
                && book.calculate_hash().as_deref() == Ok(hash.as_str())
        }
        TargetRefreshFloor::ObservedWatermark { timestamp } => {
            book.resync_observed_watermark() == Some(timestamp.as_str())
        }
    }
}

fn live_integrity_fault(reason: &DirtyReason) -> bool {
    matches!(
        reason,
        DirtyReason::HashMismatch { .. }
            | DirtyReason::StaleEvent { .. }
            | DirtyReason::MissingHash
            | DirtyReason::HashUnavailable { .. }
            | DirtyReason::ConflictingHashes { .. }
            | DirtyReason::ResyncBufferOverflow { .. }
    )
}

fn target_assets(value: &Value) -> BTreeSet<String> {
    let mut targets = BTreeSet::new();
    if let Some(asset_id) = value.get("asset_id").and_then(Value::as_str) {
        targets.insert(asset_id.to_owned());
    }
    for key in ["assets_ids", "clob_token_ids"] {
        if let Some(asset_ids) = value.get(key).and_then(Value::as_array) {
            targets.extend(
                asset_ids
                    .iter()
                    .filter_map(Value::as_str)
                    .map(str::to_owned),
            );
        }
    }
    if let Some(changes) = value.get("price_changes").and_then(Value::as_array) {
        targets.extend(changes.iter().filter_map(|change| {
            change
                .get("asset_id")
                .and_then(Value::as_str)
                .map(str::to_owned)
        }));
    }
    targets
}

fn sample_text(raw: &str) -> String {
    const LIMIT: usize = 256;
    let mut chars = raw.chars();
    let sample = chars.by_ref().take(LIMIT).collect::<String>();
    if chars.next().is_some() {
        format!("{sample}…")
    } else {
        sample
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::DiscoveredMarket;

    fn recovery_protocol() -> MarketWsProtocol {
        let market = DiscoveredMarket {
            condition_id: "market".into(),
            yes_asset_id: "yes".into(),
            no_asset_id: "no".into(),
            slug: "market".into(),
            event_slug: "event".into(),
            source: crate::MarketSource::CryptoHourly,
            question: "test".into(),
            yes_label: "yes".into(),
            no_label: "no".into(),
            tick_size: None,
            neg_risk: None,
            accepting_orders: true,
            end_time: None,
            settled_at: None,
        };
        MarketWsProtocol::new(
            BookSet::from_markets([market]).unwrap(),
            BackoffPolicy::default(),
            Duration::from_secs(30),
        )
    }

    fn disconnect_episode(protocol: &mut MarketWsProtocol) -> Vec<ResyncRequest> {
        protocol.on_connected(Duration::ZERO);
        protocol.on_subscribe_success(Duration::ZERO);
        assert_eq!(protocol.shared_connection_state().snapshot().generation, 1);
        protocol.on_disconnected(Duration::from_secs(1));
        let old = protocol.drain_resync_requests();
        assert_eq!(old.len(), 2);
        assert!(old.iter().all(|r| r.connection_generation == 2));
        old
    }

    #[test]
    fn current_subscription_reissues_full_token_once_and_fault_replaces_same_token() {
        let mut protocol = recovery_protocol();
        let old = disconnect_episode(&mut protocol);
        protocol.on_connected(Duration::from_secs(2));
        protocol.on_subscribe_success(Duration::from_secs(2));
        let current = protocol.drain_resync_requests();
        assert_eq!(current.len(), old.len());
        for request in &current {
            assert_eq!(request.connection_generation, 3);
            assert_eq!(
                request.trigger,
                ResyncTrigger::CurrentSubscribedTransportRecovery {
                    disconnected_generation: 2
                }
            );
            assert_eq!(
                request.recovery_token,
                old.iter()
                    .find(|r| r.asset_id == request.asset_id)
                    .unwrap()
                    .recovery_token
            );
        }
        protocol.on_subscribe_success(Duration::from_secs(3));
        assert!(protocol.drain_resync_requests().is_empty());
        let mut request = current[0].clone();
        protocol.enqueue_resync_request(request.clone());
        for trigger in [
            ResyncTrigger::UnknownEvent("new fault".into()),
            ResyncTrigger::MalformedEvent(None),
        ] {
            request.trigger = trigger.clone();
            protocol.enqueue_resync_request(request.clone());
            assert_eq!(protocol.resync_requests.front().unwrap().trigger, trigger);
        }
    }

    #[test]
    fn already_invalidated_unknown_and_malformed_faults_revoke_saved_transport_origin() {
        for malformed in [false, true] {
            let mut protocol = recovery_protocol();
            disconnect_episode(&mut protocol);
            let token = protocol.books.read().get("yes").unwrap().recovery_token();
            if malformed {
                protocol.handle_json_parse_failure("{");
            } else {
                protocol.handle_unsupported_transport_message("binary");
            }
            assert_ne!(
                protocol.books.read().get("yes").unwrap().recovery_token(),
                token
            );
            assert!(protocol.pending_transport_recovery.is_empty());
            protocol.drain_resync_requests();
            protocol.on_connected(Duration::from_secs(2));
            protocol.on_subscribe_success(Duration::from_secs(2));
            assert!(protocol.drain_resync_requests().is_empty());
        }
    }

    #[test]
    fn revised_retired_or_shutdown_episodes_do_not_reissue() {
        for mode in [
            "revision",
            "removed",
            "shutdown",
            "recording_failure",
            "old_generation",
        ] {
            let mut protocol = recovery_protocol();
            disconnect_episode(&mut protocol);
            match mode {
                "revision" => {
                    let event = serde_json::from_value(serde_json::json!({"market":"market", "timestamp":"101",
                        "price_changes":[{"asset_id":"yes", "price":"0.4", "size":"1", "side":"BUY"}]})).unwrap();
                    let mut books = protocol.books.write();
                    let before = books.get("yes").unwrap().recovery_token();
                    let _ = books
                        .get_mut("yes")
                        .unwrap()
                        .apply_price_change_checked(&event);
                    let after = books.get("yes").unwrap().recovery_token();
                    assert_eq!(before.incarnation, after.incarnation);
                    assert_ne!(before.revision, after.revision);
                }
                "removed" => {
                    let removed = protocol.books.read().markets().values().cloned().collect();
                    protocol
                        .apply_subscription_diff(&SubscriptionDiff {
                            removed,
                            ..SubscriptionDiff::default()
                        })
                        .unwrap();
                }
                "shutdown" => protocol.on_intentional_disconnect(Duration::from_secs(2)),
                "recording_failure" => protocol.record_recording_failure(),
                "old_generation" => {
                    protocol.connection_state.on_connected();
                }
                _ => unreachable!(),
            }
            protocol.drain_resync_requests();
            protocol.on_connected(Duration::from_secs(3));
            protocol.on_subscribe_success(Duration::from_secs(3));
            let reissued = protocol.drain_resync_requests();
            assert!(!reissued.iter().any(|r| r.asset_id == "yes"), "{mode}");
        }
    }

    #[tokio::test]
    async fn enabled_recording_identity_failure_and_mode_changes_revoke_reissue() {
        use crate::reference_evidence::RawRecordingStatus;
        for mode in [
            "healthy",
            "gap",
            "writer_stopped",
            "journal_stopped",
            "run",
            "disable",
            "enable",
            "binding_invalidates",
        ] {
            let root = std::env::temp_dir().join(format!(
                "pm-transport-reissue-{}",
                crate::new_evidence_run_id().unwrap()
            ));
            tokio::fs::create_dir(&root).await.unwrap();
            let status =
                RawRecordingStatus::new("run-a".into(), root.join("raw"), root.join("index"));
            let (journal, task) =
                ReferenceJournalHandle::create(root.join("journal"), 128, status.clone())
                    .await
                    .unwrap();
            let mut protocol = recovery_protocol();
            if mode != "enable" {
                protocol.install_reference_journal(journal.clone());
            }
            if mode == "binding_invalidates" {
                let mut snapshot: pm_core::types::rest::OrderBookResponse = serde_json::from_value(serde_json::json!({
                    "market":"market", "asset_id":"yes", "timestamp":"100", "hash":"",
                    "bids":[{"price":"0.4","size":"10"}], "asks":[{"price":"0.7","size":"10"}],
                    "min_order_size":"1", "tick_size":"0.01", "neg_risk":false, "last_trade_price":"0.5"
                })).unwrap();
                snapshot.hash = pm_orderbook::generate_orderbook_summary_hash(&snapshot).unwrap();
                *protocol.books.write().get_mut("yes").unwrap() =
                    pm_orderbook::OrderBook::from_book_snapshot(&snapshot);
            }
            disconnect_episode(&mut protocol);
            let mut extra = None;
            match mode {
                "gap" => status.record_gap(),
                "writer_stopped" => status.mark_writer_stopped(),
                "journal_stopped" => {
                    journal.shutdown().await.unwrap();
                    while journal.checkpoint().writer_alive {
                        tokio::task::yield_now().await;
                    }
                }
                "run" => {
                    let other = RawRecordingStatus::new(
                        "run-b".into(),
                        root.join("raw-b"),
                        root.join("index-b"),
                    );
                    let (j, t) = ReferenceJournalHandle::create(root.join("journal-b"), 128, other)
                        .await
                        .unwrap();
                    protocol.install_reference_journal(j.clone());
                    extra = Some((j, t));
                }
                "disable" => {
                    let old = protocol.books.read().clone();
                    let mut fresh = BookSet::from_markets(old.markets().values().cloned()).unwrap();
                    for (asset, book) in old.iter() {
                        *fresh.get_mut(asset).unwrap() = book.clone();
                    }
                    *protocol.books.write() = fresh;
                }
                "enable" => protocol.install_reference_journal(journal.clone()),
                "binding_invalidates" => {
                    let mut books = protocol.books.write();
                    assert!(books.get("yes").unwrap().has_transport_gap_replay());
                    let token = books.get("yes").unwrap().recovery_token();
                    // An unexpected prior binding changes no book yet, but the real subscribe
                    // must revoke it. Only the second full-token check can catch that mutation.
                    books.subscribe_transport_replay(77);
                    assert_eq!(books.get("yes").unwrap().recovery_token(), token);
                }
                _ => {}
            }
            protocol.on_connected(Duration::from_secs(2));
            protocol.on_subscribe_success(Duration::from_secs(2));
            let requests = protocol.drain_resync_requests();
            assert_eq!(
                requests.len(),
                match mode {
                    "healthy" => 2,
                    "binding_invalidates" => 1,
                    _ => 0,
                },
                "{mode}"
            );
            if mode == "binding_invalidates" {
                assert!(requests.iter().all(|r| r.asset_id != "yes"));
            }
            if mode != "journal_stopped" {
                journal.shutdown().await.unwrap();
            }
            task.await.unwrap().unwrap();
            if let Some((j, t)) = extra {
                j.shutdown().await.unwrap();
                t.await.unwrap().unwrap();
            }
            tokio::fs::remove_dir_all(root).await.unwrap();
        }
    }

    #[test]
    fn rollback_stall_accepts_only_explicit_current_origins() {
        assert!(ResyncTrigger::IntegrityFault(DirtyReason::MissingHash)
            .rollback_stall_origin(3)
            .is_some());
        assert!(
            ResyncTrigger::IntegrityFault(DirtyReason::SnapshotRollback {
                current_timestamp: "2".to_owned(),
                snapshot_timestamp: "1".to_owned(),
            })
            .rollback_stall_origin(3)
            .is_some()
        );
        assert!(ResyncTrigger::CurrentSubscribedTransportRecovery {
            disconnected_generation: 2
        }
        .rollback_stall_origin(3)
        .is_some());
        for disconnected_generation in [0, 1, 3, u64::MAX] {
            assert!(ResyncTrigger::CurrentSubscribedTransportRecovery {
                disconnected_generation
            }
            .rollback_stall_origin(3)
            .is_none());
        }
        for reason in [
            DirtyReason::ExternalMark,
            DirtyReason::AmbiguousResyncCutoff {
                snapshot_timestamp: "1".to_owned(),
                snapshot_hash: "hash".to_owned(),
            },
        ] {
            assert!(ResyncTrigger::IntegrityFault(reason)
                .rollback_stall_origin(3)
                .is_none());
        }
        for trigger in [
            ResyncTrigger::Disconnected,
            ResyncTrigger::UnknownEvent("x".into()),
            ResyncTrigger::MalformedEvent(None),
            ResyncTrigger::MarketResolved,
        ] {
            assert!(trigger.rollback_stall_origin(3).is_none());
        }
    }

    #[test]
    fn prechannel_version_identity_includes_market_even_when_token_collides() {
        let token = RecoveryToken {
            incarnation: 1,
            revision: 0,
        };
        let old = ResyncRequest {
            asset_id: "asset".to_owned(),
            market: "retired-market".to_owned(),
            trigger: ResyncTrigger::Disconnected,
            connection_generation: 7,
            recovery_token: token,
        };
        let current = ResyncRequest {
            market: "current-market".to_owned(),
            ..old.clone()
        };

        assert!(!same_request_version(&old, &current));
    }
}
