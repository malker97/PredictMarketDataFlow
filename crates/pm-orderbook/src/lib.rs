//! Hash-verified in-memory order book for one Polymarket outcome asset.

#![deny(missing_docs)]
#![forbid(unsafe_code)]

use std::cmp::Ordering;
use std::collections::{BTreeMap, VecDeque};
use std::error::Error;
use std::fmt;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use pm_core::types::events::{
    BookEvent, LastTradePriceEvent, PriceChangeEvent, Side, TickSizeChangeEvent,
};
use pm_core::types::rest::OrderBookResponse;
use pm_core::types::{BookLevel, LastTradePrice, Price, Size};
use serde::{Deserialize, Serialize};
use sha1::{Digest, Sha1};

pub mod replay;

/// Maximum recovery events retained per asset during one REST resync attempt.
///
/// The queue allocates on demand. Overflow fails closed and advances the next snapshot floor
/// rather than dropping one delta and pretending continuity.
pub const RESYNC_DELTA_BUFFER_CAPACITY: usize = 1_024;

/// Maximum same-timestamp, final-hash-authorized WS states retained for REST-prefix arbitration.
pub const VERIFIED_WS_HASH_CHAIN_CAPACITY: usize = 64;

/// Lifetime of one derived intra-batch prefix proof, measured from prefix arrival.
pub const INTRA_BATCH_PREFIX_PROOF_TTL_MS: u64 = 5_000;

/// Common read-only view over a complete WebSocket or REST book snapshot.
///
/// WebSocket snapshots may omit metadata needed by the official summary hash. Implementations
/// return that metadata as optional so callers never synthesize values that were not observed.
pub trait BookSnapshot {
    /// Returns the outcome asset identifier represented by the snapshot.
    fn asset_id(&self) -> &str;

    /// Returns the market condition identifier represented by the snapshot.
    fn market(&self) -> &str;

    /// Returns the server timestamp carried by the snapshot.
    fn timestamp(&self) -> &str;

    /// Returns the server-provided book hash when present.
    fn hash(&self) -> Option<&str>;

    /// Returns all bid levels in their wire order.
    fn bids(&self) -> &[BookLevel];

    /// Returns all ask levels in their wire order.
    fn asks(&self) -> &[BookLevel];

    /// Returns the minimum accepted order quantity when supplied.
    fn min_order_size(&self) -> Option<Size>;

    /// Returns the tick size when supplied.
    fn tick_size(&self) -> Option<Price>;

    /// Returns the negative-risk flag when supplied.
    fn neg_risk(&self) -> Option<bool>;

    /// Returns the most recent trade-price wire value when supplied.
    fn last_trade_price(&self) -> Option<LastTradePrice>;
}

impl BookSnapshot for BookEvent {
    fn asset_id(&self) -> &str {
        &self.asset_id
    }

    fn market(&self) -> &str {
        &self.market
    }

    fn timestamp(&self) -> &str {
        &self.timestamp
    }

    fn hash(&self) -> Option<&str> {
        self.hash.as_deref()
    }

    fn bids(&self) -> &[BookLevel] {
        &self.bids
    }

    fn asks(&self) -> &[BookLevel] {
        &self.asks
    }

    fn min_order_size(&self) -> Option<Size> {
        self.min_order_size
    }

    fn tick_size(&self) -> Option<Price> {
        self.tick_size
    }

    fn neg_risk(&self) -> Option<bool> {
        self.neg_risk
    }

    fn last_trade_price(&self) -> Option<LastTradePrice> {
        self.last_trade_price
    }
}

impl BookSnapshot for OrderBookResponse {
    fn asset_id(&self) -> &str {
        &self.asset_id
    }

    fn market(&self) -> &str {
        &self.market
    }

    fn timestamp(&self) -> &str {
        &self.timestamp
    }

    fn hash(&self) -> Option<&str> {
        Some(&self.hash)
    }

    fn bids(&self) -> &[BookLevel] {
        &self.bids
    }

    fn asks(&self) -> &[BookLevel] {
        &self.asks
    }

    fn min_order_size(&self) -> Option<Size> {
        Some(self.min_order_size)
    }

    fn tick_size(&self) -> Option<Price> {
        Some(self.tick_size)
    }

    fn neg_risk(&self) -> Option<bool> {
        Some(self.neg_risk)
    }

    fn last_trade_price(&self) -> Option<LastTradePrice> {
        self.last_trade_price
    }
}

/// Failure to construct the exact payload required by the Polymarket summary hash.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BookHashError {
    /// A required server field was not available locally.
    MissingField(&'static str),
    /// Compact JSON serialization failed.
    Serialization(String),
}

impl fmt::Display for BookHashError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MissingField(field) => write!(formatter, "missing hash field: {field}"),
            Self::Serialization(message) => {
                write!(
                    formatter,
                    "failed to serialize order-book hash payload: {message}"
                )
            }
        }
    }
}

impl Error for BookHashError {}

/// Computes the official py-clob-client order-book summary hash for a REST snapshot.
///
/// This mirrors Polymarket/py-clob-client, py_clob_client/utilities.py,
/// generate_orderbook_summary_hash (main branch, verified 2026-07-23). The function serializes
/// compact UTF-8 JSON, without spaces, in this exact field order:
///
/// market, asset_id, timestamp, hash, bids, asks, min_order_size, tick_size, neg_risk,
/// last_trade_price.
///
/// The hash field is the empty string during serialization. An observed empty
/// `last_trade_price` is also serialized as `""`, matching py-clob-client rather than omitting the
/// field. Each level is encoded as price then size, both as their retained wire strings. Bid and
/// ask array order is preserved exactly. The lowercase hexadecimal SHA-1 digest of the JSON bytes
/// is returned.
pub fn generate_orderbook_summary_hash(
    snapshot: &OrderBookResponse,
) -> Result<String, BookHashError> {
    let last_trade_price = snapshot
        .last_trade_price
        .ok_or(BookHashError::MissingField("last_trade_price"))?;
    hash_payload(
        &snapshot.market,
        &snapshot.asset_id,
        &snapshot.timestamp,
        &snapshot.bids,
        &snapshot.asks,
        snapshot.min_order_size,
        snapshot.tick_size,
        snapshot.neg_risk,
        last_trade_price,
    )
}

#[derive(Serialize)]
struct HashPayload<'a> {
    market: &'a str,
    asset_id: &'a str,
    timestamp: &'a str,
    hash: &'static str,
    bids: &'a [BookLevel],
    asks: &'a [BookLevel],
    min_order_size: Size,
    tick_size: Price,
    neg_risk: bool,
    last_trade_price: LastTradePrice,
}

#[allow(clippy::too_many_arguments)]
fn hash_payload(
    market: &str,
    asset_id: &str,
    timestamp: &str,
    bids: &[BookLevel],
    asks: &[BookLevel],
    min_order_size: Size,
    tick_size: Price,
    neg_risk: bool,
    last_trade_price: LastTradePrice,
) -> Result<String, BookHashError> {
    let payload = HashPayload {
        market,
        asset_id,
        timestamp,
        hash: "",
        bids,
        asks,
        min_order_size,
        tick_size,
        neg_risk,
        last_trade_price,
    };
    let serialized = serde_json::to_vec(&payload)
        .map_err(|error| BookHashError::Serialization(error.to_string()))?;
    Ok(hex::encode(Sha1::digest(serialized)))
}

/// Stable name for one synchronization state.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SyncStateKind {
    /// Hash-verified and eligible for fail-closed reads.
    Synced,
    /// A price-change batch has been applied but not yet finalized.
    Pending,
    /// Known unsafe until a controlled resync completes.
    Dirty,
    /// A controlled snapshot rebase is in progress.
    Resyncing,
}

/// Opaque compare-and-swap token for one order-book recovery episode.
///
/// `incarnation` changes when a previously safe live book enters a new unsafe episode. `revision`
/// changes whenever recovery evidence inside that episode changes. Callers may retain this value
/// across [`OrderBook::begin_resync`], but must reject a recovery result when the current token no
/// longer equals the value captured before its asynchronous fetch began.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RecoveryToken {
    /// Monotonic process-local identity of the unsafe episode.
    pub incarnation: u64,
    /// Monotonic process-local recovery-evidence revision within that incarnation.
    pub revision: u64,
}

/// Why an order book became dirty.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DirtyReason {
    /// The locally computed hash did not equal the server-provided hash.
    HashMismatch {
        /// Hash supplied by the server event.
        expected: String,
        /// Hash computed from the resulting local book.
        actual: String,
    },
    /// An incremental event was older than or incomparable with the current engine timestamp.
    StaleEvent {
        /// Timestamp already installed on the local book.
        current_timestamp: String,
        /// Timestamp carried by the rejected event.
        event_timestamp: String,
    },
    /// The market-data connection was lost.
    Disconnected,
    /// A live snapshot was older than or incomparable with the accepted watermark.
    SnapshotRollback {
        /// Current timestamp or explicit resync epoch used as the watermark.
        current_timestamp: String,
        /// Timestamp carried by the rejected snapshot.
        snapshot_timestamp: String,
    },
    /// An upper layer explicitly invalidated the book.
    ExternalMark,
    /// Two spaced, self-verified REST audits disagreed with an unchanged Synced mirror.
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
    /// A state-changing event did not carry a hash.
    MissingHash,
    /// A hash was present but required summary metadata was unavailable.
    HashUnavailable {
        /// Human-readable calculation failure.
        detail: String,
    },
    /// Matching changes in one event supplied inconsistent final hashes.
    ConflictingHashes {
        /// First non-empty hash in the event.
        first: String,
        /// Different non-empty hash observed later in the event.
        second: String,
    },
    /// The bounded resync delta queue filled before the REST snapshot arrived.
    ResyncBufferOverflow {
        /// Fixed per-asset event capacity.
        capacity: usize,
        /// Highest observed exchange timestamp that the next snapshot must cover.
        observed_timestamp: String,
    },
    /// Snapshot and buffered deltas shared a timestamp but no hash proved their relative order.
    AmbiguousResyncCutoff {
        /// Depth timestamp shared by the snapshot and one or more buffered deltas.
        snapshot_timestamp: String,
        /// Verified full-summary hash carried by the snapshot.
        snapshot_hash: String,
    },
    /// A verified recovery snapshot did not cover the latest observed tick-size metadata fence.
    UncoveredResyncTickSize {
        /// Timestamp of the latest ordered tick-size announcement.
        fence_timestamp: String,
        /// Latest tick size announced on the WebSocket connection.
        expected: Price,
        /// Timestamp carried by the verified recovery snapshot.
        snapshot_timestamp: String,
        /// Tick size carried by the verified recovery snapshot.
        snapshot: Price,
    },
}

/// Synchronization state attached to every order-book read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SyncState {
    /// The current state passed a full summary-hash check.
    Synced {
        /// Most recent locally verified server hash.
        last_verified_hash: String,
    },
    /// A normal transient price-change batch awaiting boundary or timeout finalization.
    Pending {
        /// Exchange timestamp grouping all events in this batch.
        timestamp: String,
        /// Batch-final summary hash supplied by the server.
        expected_hash: String,
        /// Monotonic time at which the most recent matching event was applied.
        last_update: Instant,
    },
    /// The current levels remain readable but must not drive trading.
    Dirty {
        /// First fault that made the current dirty interval unsafe.
        reason: DirtyReason,
        /// Monotonic start time of the current dirty interval.
        since: Instant,
    },
    /// A snapshot rebase has begun but has not yet been verified.
    Resyncing {
        /// Caller-provided epoch or timestamp watermark for the incoming snapshot.
        epoch: String,
    },
}

impl SyncState {
    /// Returns the stable variant name without cloning state details.
    #[must_use]
    pub const fn kind(&self) -> SyncStateKind {
        match self {
            Self::Synced { .. } => SyncStateKind::Synced,
            Self::Pending { .. } => SyncStateKind::Pending,
            Self::Dirty { .. } => SyncStateKind::Dirty,
            Self::Resyncing { .. } => SyncStateKind::Resyncing,
        }
    }

    /// Returns whether this state is currently hash verified.
    #[must_use]
    pub const fn is_synced(&self) -> bool {
        matches!(self, Self::Synced { .. })
    }
}

/// Result of explicitly settling a pending price-change batch.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BatchFinalizeOutcome {
    /// No price-change batch was pending.
    NoPending,
    /// The pending batch matched its server-provided final hash.
    Verified {
        /// Verified complete-book hash.
        hash: String,
    },
    /// The pending batch could not be verified and made the book Dirty.
    Failed {
        /// Integrity fault produced while settling the batch.
        reason: DirtyReason,
    },
}

/// Rejected explicit state-machine operation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TransitionError {
    /// begin_resync was called from a state other than Dirty.
    BeginResyncRequiresDirty {
        /// State in which the invalid call was made.
        current: SyncStateKind,
    },
    /// complete_resync was called from a state other than Resyncing.
    CompleteResyncRequiresResyncing {
        /// State in which the invalid call was made.
        current: SyncStateKind,
    },
    /// A connection-scoped WS snapshot was offered while the book was already safe to read.
    WsSessionSnapshotRequiresRecovery {
        /// State in which the invalid call was made.
        current: SyncStateKind,
    },
}

impl fmt::Display for TransitionError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::BeginResyncRequiresDirty { current } => {
                write!(formatter, "begin_resync requires Dirty, found {current:?}")
            }
            Self::CompleteResyncRequiresResyncing { current } => {
                write!(
                    formatter,
                    "complete_resync requires Resyncing, found {current:?}"
                )
            }
            Self::WsSessionSnapshotRequiresRecovery { current } => {
                write!(
                    formatter,
                    "complete_ws_session_snapshot requires Dirty or Resyncing, found {current:?}"
                )
            }
        }
    }
}

impl Error for TransitionError {}

/// Why a market-data event was rejected without changing book levels.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ApplyRejection {
    /// A live update was attempted while the book was not Synced.
    NotSynced {
        /// State that blocked the update.
        current: SyncStateKind,
    },
    /// An incremental timestamp was older than or incomparable with the current timestamp.
    StaleEvent,
    /// A snapshot timestamp was older than or incomparable with the current timestamp.
    SnapshotRollback,
    /// One event contained incompatible hashes for the same asset.
    ConflictingHashes,
    /// A resync delta could not be retained without exceeding the fixed safety bound.
    ResyncBufferOverflow {
        /// Fixed per-asset event capacity.
        capacity: usize,
    },
}

/// Result of applying or rejecting one snapshot or incremental event.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ApplyOutcome {
    /// The event did not target this market and asset.
    Ignored,
    /// Matching state was installed.
    Applied {
        /// Number of non-zero snapshot levels or matching incremental entries processed.
        levels: usize,
        /// Whether the resulting complete book passed its hash check.
        verified: bool,
    },
    /// The event was rejected before any level mutation.
    Rejected {
        /// Explicit rejection path.
        reason: ApplyRejection,
    },
}

impl ApplyOutcome {
    /// Returns the number of level entries processed by this outcome.
    #[must_use]
    pub const fn applied_levels(&self) -> usize {
        match self {
            Self::Applied { levels, .. } => *levels,
            Self::Ignored | Self::Rejected { .. } => 0,
        }
    }

    /// Returns whether the event was rejected before level mutation.
    #[must_use]
    pub const fn is_rejected(&self) -> bool {
        matches!(self, Self::Rejected { .. })
    }
}

/// Monotonic counters intended for later metric export.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct OrderBookCounters {
    /// Successful comparisons against server-provided hashes.
    pub hash_verifications_succeeded: u64,
    /// Failed comparisons against server-provided hashes.
    pub hash_verifications_failed: u64,
    /// Snapshot or incremental events rejected before level mutation.
    pub rejected_events: u64,
    /// Applied events that could not be checked because hash data was absent or incomplete.
    pub unverified_events: u64,
    /// Price-change events applied while their batch remained pending.
    pub pending_batch_events: u64,
    /// Pending batches explicitly finalized by a flush or external event.
    pub pending_batch_flushes: u64,
}

enum HashResolution {
    Matched {
        hash: String,
        last_trade_price: Option<LastTradePrice>,
    },
    Mismatched {
        actual: String,
    },
    Unavailable(BookHashError),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum VerificationOrigin {
    Snapshot,
    WsDelta,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum LevelOrder {
    Ascending,
    Descending,
}

impl LevelOrder {
    fn infer(levels: &[BookLevel]) -> Option<Self> {
        levels
            .windows(2)
            .find_map(|pair| match pair[0].price.cmp(&pair[1].price) {
                Ordering::Less => Some(Self::Ascending),
                Ordering::Greater => Some(Self::Descending),
                Ordering::Equal => None,
            })
    }
}

/// A read handle that only exists while the underlying book is Synced.
#[derive(Clone, Copy, Debug)]
pub struct VerifiedBookView<'a> {
    book: &'a OrderBook,
}

impl VerifiedBookView<'_> {
    /// Returns the verified synchronization state attached to this view.
    #[must_use]
    pub fn sync_state(&self) -> &SyncState {
        &self.book.sync_state
    }

    /// Returns the hash that authorized this view.
    #[must_use]
    pub fn last_verified_hash(&self) -> &str {
        match &self.book.sync_state {
            SyncState::Synced { last_verified_hash } => last_verified_hash,
            SyncState::Pending { .. } | SyncState::Dirty { .. } | SyncState::Resyncing { .. } => {
                unreachable!("VerifiedBookView is only constructed for Synced books")
            }
        }
    }

    /// Returns the highest-priced bid.
    #[must_use]
    pub fn best_bid(&self) -> Option<BookLevel> {
        self.book.best_bid()
    }

    /// Returns the lowest-priced ask.
    #[must_use]
    pub fn best_ask(&self) -> Option<BookLevel> {
        self.book.best_ask()
    }

    /// Returns the non-negative bid/ask spread.
    #[must_use]
    pub fn spread(&self) -> Option<Price> {
        self.book.spread()
    }

    /// Returns whether the current top of book is locked or crossed.
    #[must_use]
    pub fn is_crossed(&self) -> bool {
        self.book.is_crossed()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum BufferedResyncEvent {
    PriceChange(PriceChangeEvent),
    LastTradePrice(LastTradePriceEvent),
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct ResyncTickSizeFence {
    timestamp: String,
    expected: Price,
    order_ambiguous: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct ProvisionalWsPrefixHash {
    last_trade_price: LastTradePrice,
    hash: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct ProvisionalWsPrefix {
    timestamp: String,
    candidates: Vec<ProvisionalWsPrefixHash>,
    proof_created_at_ms: u64,
    valid_until_ms: u64,
}

/// One arrival-ordered WS state retained after the batch-final summary hash authorizes it.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct VerifiedWsHashEntry {
    /// Exchange timestamp attached to the verified state.
    pub timestamp: String,
    /// Full-summary hash that verified the state.
    pub hash: String,
    /// Arrival time for a final-hash-authorized intra-batch prefix; absent for strong proof.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub proof_created_at_ms: Option<u64>,
    /// Exclusive expiry for a derived prefix; absent for advertised WS/equal-cutoff proof.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub valid_until_ms: Option<u64>,
}

/// Aggregated bid and ask state for one outcome asset.
///
/// Ordinary read methods remain available while Pending, Dirty, or Resyncing for observability.
/// Trading callers should use OrderBook::verified_view and fail closed when it returns the current
/// state as an error.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OrderBook {
    asset_id: String,
    market: String,
    timestamp: Option<String>,
    min_order_size: Option<Size>,
    tick_size: Option<Price>,
    neg_risk: Option<bool>,
    last_trade_price: Option<LastTradePrice>,
    announced_last_trade_candidates: Vec<LastTradePrice>,
    pending_last_trade_candidates: Vec<LastTradePrice>,
    last_trade_event_timestamp: Option<String>,
    resync_events: VecDeque<BufferedResyncEvent>,
    resync_observed_watermark: Option<String>,
    resync_observed_hash: Option<String>,
    resync_floor_requires_proof: bool,
    resync_replay_proof_invalidated: bool,
    transport_gap_floor: Option<String>,
    resync_tick_size_fence: Option<ResyncTickSizeFence>,
    last_event_hash: Option<String>,
    provisional_ws_prefixes: VecDeque<ProvisionalWsPrefix>,
    verified_ws_hash_chain: VecDeque<VerifiedWsHashEntry>,
    bids: BTreeMap<Price, Size>,
    asks: BTreeMap<Price, Size>,
    bid_hash_order: LevelOrder,
    ask_hash_order: LevelOrder,
    sync_state: SyncState,
    recovery_token: RecoveryToken,
    counters: OrderBookCounters,
}

impl Default for OrderBook {
    fn default() -> Self {
        Self {
            asset_id: String::new(),
            market: String::new(),
            timestamp: None,
            min_order_size: None,
            tick_size: None,
            neg_risk: None,
            last_trade_price: None,
            announced_last_trade_candidates: Vec::new(),
            pending_last_trade_candidates: Vec::new(),
            last_trade_event_timestamp: None,
            resync_events: VecDeque::new(),
            resync_observed_watermark: None,
            resync_observed_hash: None,
            resync_floor_requires_proof: false,
            resync_replay_proof_invalidated: false,
            transport_gap_floor: None,
            resync_tick_size_fence: None,
            last_event_hash: None,
            provisional_ws_prefixes: VecDeque::new(),
            verified_ws_hash_chain: VecDeque::new(),
            bids: BTreeMap::new(),
            asks: BTreeMap::new(),
            bid_hash_order: LevelOrder::Descending,
            ask_hash_order: LevelOrder::Ascending,
            sync_state: SyncState::Resyncing {
                epoch: String::new(),
            },
            // An empty book is already in its first unsafe episode. The first successfully
            // verified snapshot completes this incarnation; a later live fault starts the next.
            recovery_token: RecoveryToken {
                incarnation: 1,
                revision: 0,
            },
            counters: OrderBookCounters::default(),
        }
    }
}

impl OrderBook {
    /// Creates an empty book in the Resyncing state.
    #[must_use]
    pub fn new(asset_id: impl Into<String>, market: impl Into<String>) -> Self {
        Self {
            asset_id: asset_id.into(),
            market: market.into(),
            ..Self::default()
        }
    }

    /// Whether two books will replay subsequent market events from the same semantic state.
    ///
    /// This is intentionally stricter than comparing the official summary hash: event timestamp
    /// fences, inferred level ordering, staged last-trade candidates, and recovery proof queues can
    /// affect a later mutation without changing the current hash. Process-local counters and the
    /// recovery CAS token are excluded because they do not alter event application or hashing.
    #[must_use]
    pub fn reference_replay_equivalent(&self, other: &Self) -> bool {
        self.asset_id == other.asset_id
            && self.market == other.market
            && self.timestamp == other.timestamp
            && self.min_order_size == other.min_order_size
            && self.tick_size == other.tick_size
            && self.neg_risk == other.neg_risk
            && self.last_trade_price == other.last_trade_price
            && self.announced_last_trade_candidates == other.announced_last_trade_candidates
            && self.pending_last_trade_candidates == other.pending_last_trade_candidates
            && self.last_trade_event_timestamp == other.last_trade_event_timestamp
            && self.resync_events == other.resync_events
            && self.resync_observed_watermark == other.resync_observed_watermark
            && self.resync_observed_hash == other.resync_observed_hash
            && self.resync_floor_requires_proof == other.resync_floor_requires_proof
            && self.resync_replay_proof_invalidated == other.resync_replay_proof_invalidated
            && self.transport_gap_floor == other.transport_gap_floor
            && self.resync_tick_size_fence == other.resync_tick_size_fence
            && self.last_event_hash == other.last_event_hash
            && self.provisional_ws_prefixes == other.provisional_ws_prefixes
            && self.verified_ws_hash_chain == other.verified_ws_hash_chain
            && self.bids == other.bids
            && self.asks == other.asks
            && self.bid_hash_order == other.bid_hash_order
            && self.ask_hash_order == other.ask_hash_order
            && self.sync_state == other.sync_state
    }

    /// Creates a book and treats the supplied complete snapshot as its initial resync result.
    ///
    /// With no prior timestamp floor, bootstrap installation may retain an opaque timestamp.
    /// Later updates must still prove their order relative to that installed value.
    #[must_use]
    pub fn from_book_snapshot(snapshot: &(impl BookSnapshot + ?Sized)) -> Self {
        let mut book = Self::default();
        let _ = book.install_resync_snapshot(snapshot);
        book
    }

    /// Applies a live snapshot and discards the detailed outcome.
    ///
    /// Use OrderBook::apply_book_snapshot_checked when the caller needs the rejection reason.
    pub fn apply_book_snapshot(&mut self, snapshot: &(impl BookSnapshot + ?Sized)) {
        let _ = self.apply_book_snapshot_checked(snapshot);
    }

    /// Applies a live snapshot only while Synced, rejecting older or unordered timestamps.
    ///
    /// Dirty and Resyncing books require begin_resync followed by complete_resync. Rejected
    /// matching, ordered snapshots still constrain recovery by their timestamp and advertised hash.
    /// A successfully installed snapshot must pass the official hash before the state remains Synced.
    #[must_use]
    pub fn apply_book_snapshot_checked(
        &mut self,
        snapshot: &(impl BookSnapshot + ?Sized),
    ) -> ApplyOutcome {
        if matches!(
            self.sync_state,
            SyncState::Dirty { .. } | SyncState::Resyncing { .. }
        ) {
            self.observe_rejected_snapshot(snapshot);
            return self.reject_not_synced();
        }

        if self.timestamp_is_before_or_unordered(snapshot.timestamp(), self.timestamp.as_deref()) {
            let current_timestamp = self.timestamp.clone().unwrap_or_default();
            let reason = DirtyReason::SnapshotRollback {
                current_timestamp,
                snapshot_timestamp: snapshot.timestamp().to_owned(),
            };
            self.counters.rejected_events += 1;
            self.mark_dirty(reason);
            return ApplyOutcome::Rejected {
                reason: ApplyRejection::SnapshotRollback,
            };
        }

        if matches!(self.sync_state, SyncState::Pending { .. }) {
            let _ = self.finalize_pending_batch();
            if !self.sync_state.is_synced() {
                self.observe_rejected_snapshot(snapshot);
                return self.reject_not_synced();
            }
        }

        self.install_snapshot(snapshot);
        self.verify_after_mutation(snapshot.hash(), self.level_count())
    }

    /// Applies matching incremental levels and returns how many were processed.
    ///
    /// The detailed state/rejection result is available from
    /// OrderBook::apply_price_change_checked.
    pub fn apply_price_change(&mut self, event: &PriceChangeEvent) -> usize {
        self.apply_price_change_checked(event).applied_levels()
    }

    /// Applies an incremental event to a Synced or same-batch Pending book.
    ///
    /// A one-event batch that already matches its final hash verifies immediately for T1.3
    /// compatibility. Otherwise the batch remains Pending until a timestamp boundary or explicit
    /// flush settles its final hash. During Resyncing, the complete frame is retained for atomic
    /// replay after the REST snapshot while the public outcome remains fail-closed NotSynced.
    #[must_use]
    pub fn apply_price_change_checked(&mut self, event: &PriceChangeEvent) -> ApplyOutcome {
        self.apply_price_change_checked_inner(event, true)
    }

    fn apply_price_change_checked_inner(
        &mut self,
        event: &PriceChangeEvent,
        allow_intra_batch_prefix_proof: bool,
    ) -> ApplyOutcome {
        if event.market != self.market {
            return ApplyOutcome::Ignored;
        }

        let matching_count = event
            .price_changes
            .iter()
            .filter(|change| change.asset_id == self.asset_id)
            .count();
        if matching_count == 0 {
            return ApplyOutcome::Ignored;
        }
        match self.sync_state.kind() {
            SyncStateKind::Dirty => {
                return self.buffer_resync_delta(event);
            }
            SyncStateKind::Resyncing => return self.buffer_resync_delta(event),
            SyncStateKind::Synced | SyncStateKind::Pending => {}
        }
        if !allow_intra_batch_prefix_proof {
            self.provisional_ws_prefixes.clear();
        }
        let prefix_proof_created_at_ms = allow_intra_batch_prefix_proof.then(unix_timestamp_ms);

        if self.timestamp_is_before_or_unordered(&event.timestamp, self.timestamp.as_deref()) {
            let reason = DirtyReason::StaleEvent {
                current_timestamp: self.timestamp.clone().unwrap_or_default(),
                event_timestamp: event.timestamp.clone(),
            };
            self.counters.rejected_events += 1;
            self.mark_dirty(reason);
            return ApplyOutcome::Rejected {
                reason: ApplyRejection::StaleEvent,
            };
        }

        let mut expected_hash: Option<String> = None;
        let mut missing_hash = false;
        for change in event
            .price_changes
            .iter()
            .filter(|change| change.asset_id == self.asset_id)
        {
            match non_empty_hash(change.hash.as_deref()) {
                Some(candidate) => {
                    if let Some(first) = &expected_hash {
                        if first != candidate {
                            let reason = DirtyReason::ConflictingHashes {
                                first: first.clone(),
                                second: candidate.to_owned(),
                            };
                            self.counters.rejected_events += 1;
                            self.counters.unverified_events += 1;
                            self.mark_dirty(reason);
                            self.observe_resync_depth_event(event);
                            return ApplyOutcome::Rejected {
                                reason: ApplyRejection::ConflictingHashes,
                            };
                        }
                    } else {
                        expected_hash = Some(candidate.to_owned());
                    }
                }
                None => missing_hash = true,
            }
        }

        let crosses_pending_boundary = match &self.sync_state {
            SyncState::Pending {
                timestamp,
                expected_hash: pending_hash,
                ..
            } => {
                timestamp != &event.timestamp
                    || expected_hash
                        .as_ref()
                        .is_some_and(|event_hash| event_hash != pending_hash)
            }
            SyncState::Synced { .. } | SyncState::Dirty { .. } | SyncState::Resyncing { .. } => {
                false
            }
        };
        if crosses_pending_boundary {
            if allow_intra_batch_prefix_proof && !missing_hash {
                if let Some(successor) = expected_hash
                    .as_deref()
                    .and_then(|hash| self.verified_pending_successor(event, hash))
                {
                    *self = successor;
                    return ApplyOutcome::Applied {
                        levels: matching_count,
                        verified: true,
                    };
                }
            }
            let _ = self.settle_pending_batch(allow_intra_batch_prefix_proof);
            if !self.sync_state.is_synced() {
                return self.buffer_resync_delta(event);
            }
        }

        let continuing_pending = matches!(self.sync_state, SyncState::Pending { .. });
        if !continuing_pending {
            self.pending_last_trade_candidates.clear();
            self.provisional_ws_prefixes.clear();
        }
        for change in &event.price_changes {
            self.add_pending_last_trade_candidates(change.price);
        }
        for change in event
            .price_changes
            .iter()
            .filter(|change| change.asset_id == self.asset_id)
        {
            let levels = match change.side {
                Side::Buy => &mut self.bids,
                Side::Sell => &mut self.asks,
            };
            Self::set_level(levels, change.price, change.size);
        }
        self.timestamp = Some(event.timestamp.clone());

        if missing_hash {
            if let Some(hash) = expected_hash {
                self.last_event_hash = Some(hash);
            }
            self.counters.unverified_events += 1;
            self.mark_dirty(DirtyReason::MissingHash);
            self.observe_resync_depth_event(event);
            return ApplyOutcome::Applied {
                levels: matching_count,
                verified: false,
            };
        }

        let expected_hash =
            expected_hash.expect("a non-missing matching change always supplies a hash");
        self.last_event_hash = Some(expected_hash.clone());

        if continuing_pending {
            self.counters.pending_batch_events += 1;
            if allow_intra_batch_prefix_proof {
                self.record_provisional_ws_prefix(
                    &event.timestamp,
                    &expected_hash,
                    prefix_proof_created_at_ms
                        .expect("live prefix proof captures its arrival timestamp"),
                );
            }
            self.sync_state = SyncState::Pending {
                timestamp: event.timestamp.clone(),
                expected_hash,
                last_update: Instant::now(),
            };
            return ApplyOutcome::Applied {
                levels: matching_count,
                verified: false,
            };
        }

        match self.resolve_expected_hash(&expected_hash) {
            HashResolution::Matched {
                hash,
                last_trade_price,
            } => {
                let selected_last_trade_price = last_trade_price.or(self.last_trade_price);
                self.commit_hash_match(last_trade_price);
                self.counters.hash_verifications_succeeded += 1;
                if allow_intra_batch_prefix_proof {
                    self.promote_provisional_ws_prefixes(
                        &event.timestamp,
                        selected_last_trade_price,
                        &hash,
                    );
                }
                self.set_synced(hash, VerificationOrigin::WsDelta);
                ApplyOutcome::Applied {
                    levels: matching_count,
                    verified: true,
                }
            }
            HashResolution::Mismatched { .. } => {
                self.counters.pending_batch_events += 1;
                if allow_intra_batch_prefix_proof {
                    self.record_provisional_ws_prefix(
                        &event.timestamp,
                        &expected_hash,
                        prefix_proof_created_at_ms
                            .expect("live prefix proof captures its arrival timestamp"),
                    );
                }
                self.sync_state = SyncState::Pending {
                    timestamp: event.timestamp.clone(),
                    expected_hash,
                    last_update: Instant::now(),
                };
                ApplyOutcome::Applied {
                    levels: matching_count,
                    verified: false,
                }
            }
            HashResolution::Unavailable(error) => {
                self.counters.unverified_events += 1;
                self.mark_dirty(DirtyReason::HashUnavailable {
                    detail: error.to_string(),
                });
                self.observe_resync_depth_event(event);
                ApplyOutcome::Applied {
                    levels: matching_count,
                    verified: false,
                }
            }
        }
    }

    /// Applies a matching tick-size event.
    ///
    /// Tick-size events carry no full-book hash. The latest matching announcement is retained as
    /// a metadata fence in every recovery state. A live update is installed without changing the
    /// depth timestamp and immediately marks the book Dirty(MissingHash); recovery succeeds only
    /// after a hash-verified snapshot proves it covers the announcement timestamp and value.
    pub fn apply_tick_size_change(&mut self, event: &TickSizeChangeEvent) -> bool {
        if event.asset_id != self.asset_id || event.market != self.market {
            return false;
        }
        let state = self.sync_state.kind();
        if matches!(state, SyncStateKind::Synced | SyncStateKind::Pending)
            && self.timestamp_is_before_or_unordered(&event.timestamp, self.timestamp.as_deref())
        {
            let reason = DirtyReason::StaleEvent {
                current_timestamp: self.timestamp.clone().unwrap_or_default(),
                event_timestamp: event.timestamp.clone(),
            };
            self.counters.rejected_events += 1;
            self.mark_dirty(reason);
            return false;
        }
        if !self.observe_resync_tick_size(event) {
            self.counters.rejected_events += 1;
            return false;
        }
        if matches!(state, SyncStateKind::Dirty | SyncStateKind::Resyncing) {
            self.counters.rejected_events += 1;
            return false;
        }

        if matches!(self.sync_state, SyncState::Pending { .. }) {
            let _ = self.finalize_pending_batch();
            if !self.sync_state.is_synced() {
                self.counters.rejected_events += 1;
                return false;
            }
        }

        self.tick_size = Some(event.new_tick_size);
        self.counters.unverified_events += 1;
        self.mark_dirty(DirtyReason::MissingHash);
        true
    }

    /// Observes a market-scoped last-trade notification for later hash-authorized application.
    ///
    /// The notification's asset price may be either the value serialized by the book summary or
    /// its binary complement, and the notification carries no summary hash. The book therefore
    /// stages both losslessly normalized candidates. A later price-change or snapshot hash may
    /// select and commit exactly one of them; an already matching value is treated as a late
    /// confirmation and leaves the verified state unchanged. Recovery retains notifications in
    /// the same arrival-ordered queue as depth changes because trade timestamps are not depth
    /// snapshot watermarks.
    pub fn observe_last_trade_price(&mut self, event: &LastTradePriceEvent) -> bool {
        if event.market != self.market {
            return false;
        }
        if self
            .last_trade_event_timestamp
            .as_deref()
            .is_some_and(|current| {
                !matches!(
                    compare_timestamps(&event.timestamp, current),
                    Some(Ordering::Equal | Ordering::Greater)
                )
            })
        {
            return false;
        }

        match &self.sync_state {
            SyncState::Dirty { .. } | SyncState::Resyncing { .. } => {
                return self.buffer_resync_last_trade(event)
            }
            SyncState::Synced { .. } | SyncState::Pending { .. } => {}
        }

        self.last_trade_event_timestamp = Some(event.timestamp.clone());
        let candidates = LastTradePrice::candidates_from_event_price(event.price);
        if self.last_trade_price.is_some_and(|current| {
            candidates
                .iter()
                .any(|candidate| current.wire_eq(*candidate))
        }) {
            self.announced_last_trade_candidates.clear();
            return true;
        }

        self.announced_last_trade_candidates.clear();
        for candidate in candidates {
            Self::push_unique_candidate(&mut self.announced_last_trade_candidates, candidate);
        }
        true
    }

    /// Immediately settles the current pending batch, if any.
    ///
    /// This is the fallback used by time-based callers when no later event arrives to expose a
    /// batch boundary.
    #[must_use]
    pub fn finalize_pending_batch(&mut self) -> BatchFinalizeOutcome {
        if !matches!(self.sync_state, SyncState::Pending { .. }) {
            return BatchFinalizeOutcome::NoPending;
        }
        self.counters.pending_batch_flushes += 1;
        self.settle_pending_batch(true)
    }

    /// Returns how long the current batch has been quiet, or `None` when no batch is pending.
    #[must_use]
    pub fn pending_batch_for(&self) -> Option<Duration> {
        match &self.sync_state {
            SyncState::Pending { last_update, .. } => Some(last_update.elapsed()),
            SyncState::Synced { .. } | SyncState::Dirty { .. } | SyncState::Resyncing { .. } => {
                None
            }
        }
    }

    /// Number of complete price-change events retained for the active REST resync attempt.
    #[must_use]
    pub fn resync_buffered_delta_count(&self) -> usize {
        self.resync_events
            .iter()
            .filter(|event| matches!(event, BufferedResyncEvent::PriceChange(_)))
            .count()
    }

    /// Highest comparable depth timestamp observed since the book entered its current dirty cycle.
    ///
    /// Resync orchestration uses this as the next REST snapshot floor after queued or buffered
    /// deltas could not be replayed safely.
    #[must_use]
    pub fn resync_observed_watermark(&self) -> Option<&str> {
        self.resync_observed_watermark.as_deref()
    }

    /// Returns the compare-and-swap token for the current recovery evidence.
    ///
    /// A target snapshot fetched asynchronously may commit only while this exact token is still
    /// current. Beginning a REST resync without changing its floor deliberately preserves it;
    /// buffered events, metadata fences, proof invalidation, and recovery completion do not.
    #[must_use]
    pub const fn recovery_token(&self) -> RecoveryToken {
        self.recovery_token
    }

    fn start_recovery_incarnation(&mut self) {
        self.recovery_token.incarnation = self.recovery_token.incarnation.wrapping_add(1);
        self.recovery_token.revision = 0;
    }

    fn bump_recovery_revision(&mut self) {
        let (revision, overflowed) = self.recovery_token.revision.overflowing_add(1);
        if overflowed {
            self.recovery_token.incarnation = self.recovery_token.incarnation.wrapping_add(1);
            self.recovery_token.revision = 0;
        } else {
            self.recovery_token.revision = revision;
        }
    }

    /// Marks a Synced, Pending, or Resyncing book Dirty.
    ///
    /// Re-marking an already Dirty book preserves the original reason and start time, so metrics
    /// measure one continuous unsafe interval and root-cause evidence is not overwritten.
    pub fn mark_dirty(&mut self, reason: DirtyReason) {
        self.mark_dirty_inner(reason, true);
    }

    fn mark_dirty_inner(&mut self, reason: DirtyReason, invalidate_disconnect: bool) {
        let starts_new_incarnation = matches!(
            self.sync_state,
            SyncState::Synced { .. } | SyncState::Pending { .. }
        );
        let returns_to_dirty = matches!(self.sync_state, SyncState::Resyncing { .. });
        if starts_new_incarnation {
            self.start_recovery_incarnation();
        }
        if !self.provisional_ws_prefixes.is_empty() {
            self.provisional_ws_prefixes.clear();
            self.bump_recovery_revision();
        }
        if invalidate_disconnect && matches!(&reason, DirtyReason::Disconnected) {
            self.invalidate_resync_replay_proof();
        }
        if matches!(self.sync_state, SyncState::Dirty { .. }) {
            return;
        }
        let pending_fence = match &self.sync_state {
            SyncState::Pending {
                timestamp,
                expected_hash,
                ..
            } => Some((timestamp.clone(), expected_hash.clone())),
            SyncState::Synced { .. } | SyncState::Dirty { .. } | SyncState::Resyncing { .. } => {
                None
            }
        };
        if let Some(timestamp) = self.timestamp.clone() {
            self.advance_resync_watermark(&timestamp);
        }
        if let Some((timestamp, expected_hash)) = pending_fence {
            self.observe_resync_depth_fence(&timestamp, Some(&expected_hash));
        }
        self.pending_last_trade_candidates.clear();
        self.announced_last_trade_candidates.clear();
        self.sync_state = SyncState::Dirty {
            reason,
            since: Instant::now(),
        };
        if returns_to_dirty {
            self.bump_recovery_revision();
        }
    }

    /// Marks a verified live view dirty while retaining its exact `(timestamp, hash)` floor.
    ///
    /// Use this only for upper-layer continuity gaps. Internal verification failures must use
    /// [`Self::mark_dirty`] so an unsuccessfully installed candidate cannot become recovery proof.
    pub fn mark_dirty_preserving_verified_floor(&mut self, reason: DirtyReason) {
        let verified_floor = match (&self.sync_state, self.timestamp.as_deref()) {
            (SyncState::Synced { last_verified_hash }, Some(timestamp))
                if self.calculate_hash().as_deref() == Ok(last_verified_hash.as_str()) =>
            {
                Some((timestamp.to_owned(), last_verified_hash.clone()))
            }
            _ => None,
        };
        self.mark_dirty(reason);
        if let Some((timestamp, expected_hash)) = verified_floor {
            self.observe_resync_depth_fence(&timestamp, Some(&expected_hash));
        }
    }

    /// Captures only a known transport gap, with a fixed pre-gap frontier. The caller must clear
    /// old-session ownership and authorize all later buffered input for one subscribed session.
    /// Existing hard invalidation is never converted into this finite exception.
    pub fn mark_transport_disconnected(&mut self) {
        let mut frontier: Option<String> = None;
        let mut ordered = true;
        let state_floor = match &self.sync_state {
            SyncState::Pending { timestamp, .. } => Some(timestamp),
            SyncState::Resyncing { epoch } if !epoch.is_empty() => Some(epoch),
            _ => None,
        };
        for floor in self
            .timestamp
            .iter()
            .chain(self.resync_observed_watermark.iter())
            .chain(self.transport_gap_floor.iter())
            .chain(state_floor)
        {
            match frontier.as_deref().map_or_else(
                || compare_timestamps(floor, floor),
                |current| compare_timestamps(floor, current),
            ) {
                Some(Ordering::Greater) | Some(Ordering::Equal) if frontier.is_none() => {
                    frontier = Some(floor.clone())
                }
                Some(Ordering::Greater) => frontier = Some(floor.clone()),
                Some(Ordering::Equal | Ordering::Less) => {}
                None => ordered = false,
            }
        }
        let verified_floor = match (&self.sync_state, self.timestamp.as_deref()) {
            (SyncState::Synced { last_verified_hash }, Some(timestamp))
                if self.calculate_hash().as_deref() == Ok(last_verified_hash.as_str()) =>
            {
                Some((timestamp.to_owned(), last_verified_hash.clone()))
            }
            _ => None,
        };
        let finite = !self.resync_replay_proof_invalidated
            && ordered
            && frontier.is_some()
            && self.resync_tick_size_fence.is_none()
            && self.resync_depth_order_is_valid()
            && (!self.sync_state.is_synced() || verified_floor.is_some());
        self.resync_events.clear();
        self.provisional_ws_prefixes.clear();
        self.verified_ws_hash_chain.clear();
        self.transport_gap_floor = finite.then_some(frontier).flatten();
        self.resync_replay_proof_invalidated |= !finite;
        self.mark_dirty_inner(DirtyReason::Disconnected, false);
        if let Some((timestamp, hash)) = verified_floor {
            self.observe_resync_depth_fence(&timestamp, Some(&hash));
        }
        self.bump_recovery_revision();
    }

    /// Whether a known transport gap still permits bounded replay after a covering snapshot.
    #[must_use]
    pub fn has_transport_gap_replay(&self) -> bool {
        self.transport_gap_floor.is_some() && !self.resync_replay_proof_invalidated
    }

    fn resync_depth_order_is_valid(&self) -> bool {
        let mut previous: Option<&str> = None;
        self.resync_events.iter().all(|event| {
            let BufferedResyncEvent::PriceChange(event) = event else {
                return true;
            };
            let valid = matches!(
                compare_timestamps(&event.timestamp, previous.unwrap_or(&event.timestamp)),
                Some(Ordering::Equal | Ordering::Greater)
            );
            previous = Some(&event.timestamp);
            valid
        })
    }

    /// Invalidates proof that the current recovery queue continuously covers an older snapshot.
    ///
    /// Transport/session gaps and unparseable targeted frames must call this even if the book is
    /// already Dirty. Later deltas cannot repair an unknown gap; only a normally covering verified
    /// snapshot can clear the invalidation fence.
    pub fn invalidate_resync_replay_proof(&mut self) {
        let changed = !self.resync_replay_proof_invalidated
            || self.transport_gap_floor.is_some()
            || !self.provisional_ws_prefixes.is_empty()
            || !self.verified_ws_hash_chain.is_empty();
        self.resync_replay_proof_invalidated = true;
        self.transport_gap_floor = None;
        self.provisional_ws_prefixes.clear();
        self.verified_ws_hash_chain.clear();
        if changed {
            self.bump_recovery_revision();
        }
    }

    /// Starts a controlled resync from Dirty.
    ///
    /// Synced callers must explicitly mark the book dirty first; a second begin while already
    /// Resyncing is rejected rather than silently changing the epoch. A requested epoch that is
    /// incomparable with the existing floor remains an explicit bound and cannot be ignored.
    pub fn begin_resync(&mut self, epoch: impl Into<String>) -> Result<(), TransitionError> {
        if !matches!(self.sync_state, SyncState::Dirty { .. }) {
            return Err(TransitionError::BeginResyncRequiresDirty {
                current: self.sync_state.kind(),
            });
        }
        let requested_epoch = epoch.into();
        if let Some(timestamp) = self.timestamp.clone() {
            self.advance_resync_watermark(&timestamp);
        }
        let requested_epoch_is_incomparable = !requested_epoch.is_empty()
            && self
                .resync_observed_watermark
                .as_deref()
                .is_some_and(|current| compare_timestamps(&requested_epoch, current).is_none());
        if !requested_epoch.is_empty() {
            self.advance_resync_watermark(&requested_epoch);
        }
        // An incomparable requested bound must not disappear inside a numeric/ISO max update.
        let epoch = if requested_epoch_is_incomparable {
            requested_epoch
        } else {
            self.resync_observed_watermark
                .clone()
                .unwrap_or(requested_epoch)
        };
        self.sync_state = SyncState::Resyncing { epoch };
        Ok(())
    }

    /// Completes a controlled rebase by installing and verifying one full snapshot.
    ///
    /// A numeric or canonical ISO-8601 epoch normally acts as a lower timestamp bound. A verified
    /// older snapshot may be used only when the complete recovery buffer cryptographically proves
    /// the exact observed `(timestamp, hash)` after replay. Buffered deltas at the same or a later
    /// timestamp replay in arrival order; equal timestamps cannot be treated as already covered
    /// because they may contain distinct hashes. Ordinary replay tails remain fail-closed Pending,
    /// while the older-snapshot exception must settle directly to Synced. Hash mismatch, missing
    /// hash, incomplete metadata, or incomplete proof transitions to Dirty.
    pub fn complete_resync(
        &mut self,
        snapshot: &(impl BookSnapshot + ?Sized),
    ) -> Result<ApplyOutcome, TransitionError> {
        if !matches!(self.sync_state, SyncState::Resyncing { .. }) {
            return Err(TransitionError::CompleteResyncRequiresResyncing {
                current: self.sync_state.kind(),
            });
        }
        let mut candidate = self.clone();
        let outcome = candidate.install_resync_snapshot(snapshot);
        if matches!(
            candidate.sync_state,
            SyncState::Synced { .. } | SyncState::Pending { .. }
        ) {
            *self = candidate;
        } else {
            self.absorb_failed_resync_attempt(&candidate);
        }
        Ok(outcome)
    }

    /// Installs the first full book from a newly connected WS subscription.
    ///
    /// A transport boundary invalidates buffered incremental proof, but the new connection's
    /// self-verifying full snapshot establishes a fresh continuity root. Unlike REST recovery, it
    /// may therefore arbitrate a different hash at the same timestamp. It may never move the
    /// timestamp backward, and a failed hash or metadata check leaves the prior book fail-closed.
    pub fn complete_ws_session_snapshot(
        &mut self,
        snapshot: &(impl BookSnapshot + ?Sized),
    ) -> Result<ApplyOutcome, TransitionError> {
        if !matches!(
            self.sync_state,
            SyncState::Dirty { .. } | SyncState::Resyncing { .. }
        ) {
            return Err(TransitionError::WsSessionSnapshotRequiresRecovery {
                current: self.sync_state.kind(),
            });
        }

        let mut candidate = self.clone();
        candidate.clear_ws_session_recovery_evidence();
        let mut epoch = candidate
            .resync_observed_watermark
            .clone()
            .or_else(|| candidate.timestamp.clone())
            .unwrap_or_default();
        if let SyncState::Resyncing { epoch: requested } = &candidate.sync_state {
            if !requested.is_empty() && compare_timestamps(requested, &epoch).is_none() {
                // A fresh session clears incremental proof, not an explicit unordered bound.
                epoch.clone_from(requested);
            }
        }
        candidate.sync_state = SyncState::Resyncing { epoch };
        let outcome = candidate.install_resync_snapshot(snapshot);
        if matches!(candidate.sync_state, SyncState::Synced { .. }) {
            *self = candidate;
        } else {
            self.absorb_failed_resync_attempt(&candidate);
        }
        Ok(outcome)
    }

    /// Computes the official summary hash from the current local book.
    ///
    /// The bid/ask direction learned from the last full snapshot is retained because the official
    /// Python algorithm hashes array order exactly rather than sorting inside the hash function.
    pub fn calculate_hash(&self) -> Result<String, BookHashError> {
        let last_trade_price = self
            .last_trade_price
            .ok_or(BookHashError::MissingField("last_trade_price"))?;
        self.calculate_hash_with_last_trade_price(last_trade_price)
    }

    fn calculate_hash_with_last_trade_price(
        &self,
        last_trade_price: LastTradePrice,
    ) -> Result<String, BookHashError> {
        let timestamp = self
            .timestamp
            .as_deref()
            .ok_or(BookHashError::MissingField("timestamp"))?;
        let min_order_size = self
            .min_order_size
            .ok_or(BookHashError::MissingField("min_order_size"))?;
        let tick_size = self
            .tick_size
            .ok_or(BookHashError::MissingField("tick_size"))?;
        let neg_risk = self
            .neg_risk
            .ok_or(BookHashError::MissingField("neg_risk"))?;
        let bids = ordered_levels(&self.bids, self.bid_hash_order);
        let asks = ordered_levels(&self.asks, self.ask_hash_order);
        hash_payload(
            &self.market,
            &self.asset_id,
            timestamp,
            &bids,
            &asks,
            min_order_size,
            tick_size,
            neg_risk,
            last_trade_price,
        )
    }

    /// Returns a fail-closed read view or the non-Synced state that blocked it.
    pub fn verified_view(&self) -> Result<VerifiedBookView<'_>, &SyncState> {
        if self.sync_state.is_synced() {
            Ok(VerifiedBookView { book: self })
        } else {
            Err(&self.sync_state)
        }
    }

    /// Returns the current synchronization state.
    #[must_use]
    pub fn sync_state(&self) -> &SyncState {
        &self.sync_state
    }

    /// Returns counters accumulated by this book.
    #[must_use]
    pub const fn counters(&self) -> &OrderBookCounters {
        &self.counters
    }

    /// Returns elapsed time in the current Dirty interval.
    #[must_use]
    pub fn dirty_for(&self) -> Option<Duration> {
        match &self.sync_state {
            SyncState::Dirty { since, .. } => Some(since.elapsed()),
            SyncState::Synced { .. } | SyncState::Pending { .. } | SyncState::Resyncing { .. } => {
                None
            }
        }
    }

    /// Returns the outcome asset identifier represented by this book.
    #[must_use]
    pub fn asset_id(&self) -> &str {
        &self.asset_id
    }

    /// Returns the market condition identifier represented by this book.
    #[must_use]
    pub fn market(&self) -> &str {
        &self.market
    }

    /// Returns the timestamp of the last installed snapshot or matching depth event.
    #[must_use]
    pub fn timestamp(&self) -> Option<&str> {
        self.timestamp.as_deref()
    }

    /// Returns the currently known minimum order size.
    #[must_use]
    pub const fn min_order_size(&self) -> Option<Size> {
        self.min_order_size
    }

    /// Returns the currently known minimum price increment.
    #[must_use]
    pub const fn tick_size(&self) -> Option<Price> {
        self.tick_size
    }

    /// Returns the currently known negative-risk flag.
    #[must_use]
    pub const fn neg_risk(&self) -> Option<bool> {
        self.neg_risk
    }

    /// Returns the currently known most recent trade price.
    #[must_use]
    pub const fn last_trade_price(&self) -> Option<Price> {
        match self.last_trade_price {
            Some(last_trade_price) => last_trade_price.price(),
            None => None,
        }
    }

    /// Returns the exact summary-wire last-trade value, preserving empty and decimal spelling.
    #[must_use]
    pub const fn last_trade_price_wire(&self) -> Option<LastTradePrice> {
        self.last_trade_price
    }

    /// Returns the most recently observed non-empty server hash.
    #[must_use]
    pub fn last_event_hash(&self) -> Option<&str> {
        self.last_event_hash.as_deref()
    }

    /// Returns the current-session, current-timestamp chain of verified WS delta states.
    #[must_use]
    pub const fn verified_ws_hash_chain(&self) -> &VecDeque<VerifiedWsHashEntry> {
        &self.verified_ws_hash_chain
    }

    /// Whether `reference_hash` is a strictly earlier state in the current verified WS chain.
    ///
    /// The chain must end at the book's current verified hash, preventing a stale entry from a
    /// different timestamp, snapshot origin, or disconnected session from proving REST staleness.
    #[must_use]
    pub fn rest_hash_is_prior_verified_ws_state(
        &self,
        timestamp: &str,
        reference_hash: &str,
        current_hash: &str,
    ) -> bool {
        self.rest_hash_is_prior_verified_ws_state_at(
            timestamp,
            reference_hash,
            current_hash,
            unix_timestamp_ms(),
        )
    }

    /// Deterministic-clock variant of [`Self::rest_hash_is_prior_verified_ws_state`].
    #[must_use]
    pub fn rest_hash_is_prior_verified_ws_state_at(
        &self,
        timestamp: &str,
        reference_hash: &str,
        current_hash: &str,
        checked_at_ms: u64,
    ) -> bool {
        let Some(tail) = self.verified_ws_hash_chain.back() else {
            return false;
        };
        if self.timestamp.as_deref() != Some(timestamp)
            || tail.timestamp != timestamp
            || tail.hash != current_hash
            || reference_hash == current_hash
        {
            return false;
        }
        self.verified_ws_hash_chain
            .iter()
            .take(self.verified_ws_hash_chain.len().saturating_sub(1))
            .any(|entry| {
                entry.timestamp == timestamp
                    && entry.hash == reference_hash
                    && ws_hash_proof_is_valid_at(entry, checked_at_ms)
            })
    }

    /// Fails closed after a persistent REST disagreement if the audit capture is still current.
    ///
    /// The current verified `(timestamp, hash)` is retained as the recovery floor. Consequently a
    /// normal REST resync cannot silently install a different same-timestamp state; a newer
    /// snapshot or a hash-proved replay is required.
    pub fn mark_persistent_rest_mismatch(
        &mut self,
        expected_timestamp: &str,
        expected_hash: &str,
        rest_timestamp: impl Into<String>,
        rest_hash: impl Into<String>,
    ) -> bool {
        let capture_matches = self.timestamp.as_deref() == Some(expected_timestamp)
            && matches!(
                &self.sync_state,
                SyncState::Synced { last_verified_hash } if last_verified_hash == expected_hash
            );
        if !capture_matches {
            return false;
        }
        self.mark_dirty_preserving_verified_floor(DirtyReason::PersistentRestMismatch {
            local_timestamp: expected_timestamp.to_owned(),
            local_hash: expected_hash.to_owned(),
            rest_timestamp: rest_timestamp.into(),
            rest_hash: rest_hash.into(),
        });
        true
    }

    /// Returns the bid map in ascending numeric key order.
    #[must_use]
    pub const fn bids(&self) -> &BTreeMap<Price, Size> {
        &self.bids
    }

    /// Returns the ask map in ascending numeric key order.
    #[must_use]
    pub const fn asks(&self) -> &BTreeMap<Price, Size> {
        &self.asks
    }

    /// Iterates bids from highest price to lowest price.
    pub fn bids_by_depth(&self) -> impl Iterator<Item = BookLevel> + '_ {
        self.bids
            .iter()
            .rev()
            .map(|(&price, &size)| BookLevel { price, size })
    }

    /// Iterates asks from lowest price to highest price.
    pub fn asks_by_depth(&self) -> impl Iterator<Item = BookLevel> + '_ {
        self.asks
            .iter()
            .map(|(&price, &size)| BookLevel { price, size })
    }

    /// Returns the highest-priced bid, including aggregate size.
    #[must_use]
    pub fn best_bid(&self) -> Option<BookLevel> {
        self.bids
            .last_key_value()
            .map(|(&price, &size)| BookLevel { price, size })
    }

    /// Returns the lowest-priced ask, including aggregate size.
    #[must_use]
    pub fn best_ask(&self) -> Option<BookLevel> {
        self.asks
            .first_key_value()
            .map(|(&price, &size)| BookLevel { price, size })
    }

    /// Returns best_ask minus best_bid when both sides exist and are not strictly crossed.
    #[must_use]
    pub fn spread(&self) -> Option<Price> {
        let best_bid = self.best_bid()?.price.as_scaled();
        let best_ask = self.best_ask()?.price.as_scaled();
        let scaled = best_ask.checked_sub(best_bid)?;
        Price::from_scaled(scaled).ok()
    }

    /// Returns whether both sides exist and best_bid is at least best_ask.
    #[must_use]
    pub fn is_crossed(&self) -> bool {
        match (self.best_bid(), self.best_ask()) {
            (Some(bid), Some(ask)) => bid.price >= ask.price,
            _ => false,
        }
    }

    /// Returns the combined number of retained bid and ask levels.
    #[must_use]
    pub fn level_count(&self) -> usize {
        self.bids.len() + self.asks.len()
    }

    /// Returns whether both sides contain no levels.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.bids.is_empty() && self.asks.is_empty()
    }

    fn install_resync_snapshot(&mut self, snapshot: &(impl BookSnapshot + ?Sized)) -> ApplyOutcome {
        let epoch = match &self.sync_state {
            SyncState::Resyncing { epoch } => epoch.clone(),
            SyncState::Synced { .. } | SyncState::Pending { .. } | SyncState::Dirty { .. } => {
                unreachable!("install_resync_snapshot requires Resyncing")
            }
        };
        let epoch_relation =
            (!epoch.is_empty()).then(|| compare_timestamps(snapshot.timestamp(), &epoch));
        // Inspect only pre-existing floors. With no floor, the initial snapshot may still be
        // retained as a hash-verified diagnostic root even if its timestamp is opaque.
        let incomparable_existing_floor = self
            .timestamp
            .iter()
            .chain(self.resync_observed_watermark.iter())
            .any(|floor| compare_timestamps(snapshot.timestamp(), floor).is_none());
        let snapshot_precedes_epoch = epoch_relation == Some(Some(Ordering::Less));
        let covers_transport_gap = self.transport_gap_floor.as_deref().is_none_or(|floor| {
            compare_timestamps(snapshot.timestamp(), floor) == Some(Ordering::Greater)
        });
        let rollback_replay_target = snapshot_precedes_epoch
            .then(|| {
                let watermark = self.resync_observed_watermark.as_deref()?;
                let expected_hash = self.resync_observed_hash.as_deref()?;
                if !self.resync_floor_requires_proof
                    || self.resync_replay_proof_invalidated
                    || compare_timestamps(watermark, &epoch) != Some(Ordering::Equal)
                    || !self.resync_events.iter().any(|event| {
                        matches!(
                            event,
                            BufferedResyncEvent::PriceChange(event)
                                if event.timestamp == watermark
                                    && price_change_hash_for_asset(event, &self.asset_id)
                                        == Some(expected_hash)
                        )
                    })
                {
                    return None;
                }
                Some((watermark.to_owned(), expected_hash.to_owned()))
            })
            .flatten();
        if snapshot_precedes_epoch && (!covers_transport_gap || rollback_replay_target.is_none()) {
            let reason = DirtyReason::SnapshotRollback {
                current_timestamp: epoch,
                snapshot_timestamp: snapshot.timestamp().to_owned(),
            };
            self.counters.rejected_events += 1;
            self.mark_dirty(reason);
            return ApplyOutcome::Rejected {
                reason: ApplyRejection::SnapshotRollback,
            };
        }
        let snapshot_timestamp = snapshot.timestamp().to_owned();
        self.advance_resync_watermark(&snapshot_timestamp);
        self.install_snapshot(snapshot);
        let snapshot_levels = self.level_count();
        let snapshot_outcome = self.verify_after_mutation(snapshot.hash(), snapshot_levels);
        if !matches!(
            snapshot_outcome,
            ApplyOutcome::Applied { verified: true, .. }
        ) || !self.sync_state.is_synced()
        {
            return snapshot_outcome;
        }

        if let Some(fence) = &self.resync_tick_size_fence {
            let snapshot = self
                .tick_size
                .expect("a verified snapshot always supplies usable tick-size metadata");
            if !tick_size_fence_is_covered(fence, &snapshot_timestamp, snapshot) {
                self.counters.unverified_events += 1;
                self.mark_dirty(DirtyReason::UncoveredResyncTickSize {
                    fence_timestamp: fence.timestamp.clone(),
                    expected: fence.expected,
                    snapshot_timestamp,
                    snapshot,
                });
                return ApplyOutcome::Applied {
                    levels: snapshot_levels,
                    verified: false,
                };
            }
        }

        let snapshot_hash = non_empty_hash(snapshot.hash())
            .expect("a verified resync snapshot always has a non-empty hash");
        let observed_relation = self
            .resync_observed_watermark
            .as_deref()
            .map(|watermark| compare_timestamps(&snapshot_timestamp, watermark));
        let has_unknown_order = self.resync_events.iter().any(|event| {
            let BufferedResyncEvent::PriceChange(event) = event else {
                return false;
            };
            compare_timestamps(&event.timestamp, &snapshot_timestamp).is_none()
        });
        let mut previous_depth_timestamp: Option<&str> = None;
        let has_non_monotonic_depth_order = self.resync_events.iter().any(|event| {
            let BufferedResyncEvent::PriceChange(event) = event else {
                return false;
            };
            let non_monotonic = previous_depth_timestamp.is_some_and(|previous| {
                !matches!(
                    compare_timestamps(&event.timestamp, previous),
                    Some(Ordering::Equal | Ordering::Greater)
                )
            });
            previous_depth_timestamp = Some(&event.timestamp);
            non_monotonic
        });
        let snapshot_strictly_covers_all_depth_events = self.resync_events.iter().all(|event| {
            let BufferedResyncEvent::PriceChange(event) = event else {
                return true;
            };
            compare_timestamps(&event.timestamp, &snapshot_timestamp) == Some(Ordering::Less)
        });
        let has_equal_delta = self.resync_events.iter().any(|event| {
            matches!(
                event,
                BufferedResyncEvent::PriceChange(event)
                    if compare_timestamps(&event.timestamp, &snapshot_timestamp)
                        == Some(Ordering::Equal)
            )
        });
        let verified_equal_cutoff = (!self.resync_replay_proof_invalidated)
            .then(|| {
                self.resync_events
                    .iter()
                    .enumerate()
                    .filter_map(|(index, event)| {
                        let BufferedResyncEvent::PriceChange(event) = event else {
                            return None;
                        };
                        (compare_timestamps(&event.timestamp, &snapshot_timestamp)
                            == Some(Ordering::Equal)
                            && price_change_hash_for_asset(event, &self.asset_id)
                                == Some(snapshot_hash))
                        .then_some(index)
                    })
                    .next_back()
            })
            .flatten();
        let snapshot_at_observed_floor = observed_relation == Some(Some(Ordering::Equal));
        let snapshot_matches_observed_hash = snapshot_at_observed_floor
            && self.resync_observed_hash.as_deref() == Some(snapshot_hash);
        let observed_floor_is_proved =
            snapshot_matches_observed_hash || verified_equal_cutoff.is_some();
        let epoch_is_incomparable = epoch_relation == Some(None);
        if epoch_is_incomparable
            || incomparable_existing_floor
            || has_unknown_order
            || (has_non_monotonic_depth_order && !snapshot_strictly_covers_all_depth_events)
            || (self.resync_floor_requires_proof
                && snapshot_at_observed_floor
                && !observed_floor_is_proved)
            || (has_equal_delta
                && verified_equal_cutoff.is_none()
                && !snapshot_matches_observed_hash
                && rollback_replay_target.is_none())
        {
            self.counters.unverified_events += 1;
            self.mark_dirty(DirtyReason::AmbiguousResyncCutoff {
                snapshot_timestamp,
                snapshot_hash: snapshot_hash.to_owned(),
            });
            return ApplyOutcome::Applied {
                levels: snapshot_levels,
                verified: false,
            };
        }

        // Snapshot self-verification turns the matching buffered current-session WS hash into a
        // lineage anchor. Snapshot origin alone never enters the WS chain.
        if verified_equal_cutoff.is_some() {
            debug_assert!(self.verified_ws_hash_chain.is_empty());
            self.verified_ws_hash_chain.push_back(VerifiedWsHashEntry {
                timestamp: snapshot_timestamp.clone(),
                hash: snapshot_hash.to_owned(),
                proof_created_at_ms: None,
                valid_until_ms: None,
            });
        }

        let buffered = std::mem::take(&mut self.resync_events);
        if !buffered.is_empty() {
            self.bump_recovery_revision();
        }
        for (index, event) in buffered.iter().enumerate() {
            let replay_outcome = match event {
                BufferedResyncEvent::LastTradePrice(event) => {
                    let _ = self.observe_last_trade_price(event);
                    continue;
                }
                BufferedResyncEvent::PriceChange(event) => {
                    if let Some(cutoff) = verified_equal_cutoff {
                        if index <= cutoff {
                            continue;
                        }
                        self.apply_price_change_checked_inner(event, false)
                    } else {
                        match compare_timestamps(&event.timestamp, &snapshot_timestamp) {
                            Some(Ordering::Less) => continue,
                            Some(Ordering::Equal) if snapshot_matches_observed_hash => continue,
                            Some(Ordering::Equal | Ordering::Greater) => {
                                self.apply_price_change_checked_inner(event, false)
                            }
                            None => unreachable!("unknown timestamp order was rejected above"),
                        }
                    }
                }
            };
            if matches!(
                replay_outcome,
                ApplyOutcome::Ignored | ApplyOutcome::Rejected { .. }
            ) {
                if !matches!(self.sync_state, SyncState::Dirty { .. }) {
                    self.mark_dirty(DirtyReason::ExternalMark);
                }
                break;
            }
            if matches!(self.sync_state, SyncState::Dirty { .. }) {
                break;
            }
        }

        if rollback_replay_target.is_some() && matches!(self.sync_state, SyncState::Pending { .. })
        {
            let _ = self.settle_pending_batch(false);
        }

        if matches!(self.sync_state, SyncState::Dirty { .. }) {
            if self.resync_events != buffered {
                self.resync_events = buffered;
                self.bump_recovery_revision();
            }
            return ApplyOutcome::Applied {
                levels: snapshot_levels,
                verified: false,
            };
        }

        let rollback_proof_matches =
            rollback_replay_target
                .as_ref()
                .is_none_or(|(target_timestamp, target_hash)| {
                    self.timestamp.as_deref() == Some(target_timestamp.as_str())
                        && matches!(
                            &self.sync_state,
                            SyncState::Synced { last_verified_hash }
                                if last_verified_hash == target_hash
                        )
                });
        // A rejected full book is not in the delta queue: even a valid cutoff/replay must
        // reach its observed floor, including when it arrived after begin_resync.
        let observed_floor_is_covered = !self.resync_floor_requires_proof
            || self.resync_observed_watermark.as_deref().is_none_or(
                |floor| match compare_timestamps(
                    self.timestamp.as_deref().unwrap_or_default(),
                    floor,
                ) {
                    Some(Ordering::Greater) => true,
                    Some(Ordering::Equal) => {
                        let final_hash = match &self.sync_state {
                            SyncState::Synced { last_verified_hash } => Some(last_verified_hash),
                            SyncState::Pending { expected_hash, .. } => Some(expected_hash),
                            _ => None,
                        };
                        final_hash.is_some() && final_hash == self.resync_observed_hash.as_ref()
                    }
                    Some(Ordering::Less) | None => false,
                },
            );
        if !rollback_proof_matches || !observed_floor_is_covered {
            self.counters.unverified_events += 1;
            self.mark_dirty(DirtyReason::AmbiguousResyncCutoff {
                snapshot_timestamp,
                snapshot_hash: snapshot_hash.to_owned(),
            });
            if self.resync_events != buffered {
                self.resync_events = buffered;
                self.bump_recovery_revision();
            }
            return ApplyOutcome::Applied {
                levels: snapshot_levels,
                verified: false,
            };
        }

        self.clear_completed_recovery_evidence();
        ApplyOutcome::Applied {
            levels: snapshot_levels,
            verified: self.sync_state.is_synced(),
        }
    }

    fn clear_ws_session_recovery_evidence(&mut self) {
        let changed = self.transport_gap_floor.is_some()
            || !self.resync_events.is_empty()
            || self.resync_observed_hash.is_some()
            || self.resync_floor_requires_proof
            || self.resync_replay_proof_invalidated;
        self.transport_gap_floor = None;
        self.resync_events.clear();
        self.resync_observed_hash = None;
        self.resync_floor_requires_proof = false;
        self.resync_replay_proof_invalidated = false;
        // A fresh depth root still has to cover every observed metadata announcement.
        if changed {
            self.bump_recovery_revision();
        }
    }

    fn clear_completed_recovery_evidence(&mut self) {
        let changed = self.transport_gap_floor.is_some()
            || self.resync_observed_watermark.is_some()
            || self.resync_observed_hash.is_some()
            || self.resync_floor_requires_proof
            || self.resync_replay_proof_invalidated
            || self.resync_tick_size_fence.is_some();
        self.transport_gap_floor = None;
        self.resync_observed_watermark = None;
        self.resync_observed_hash = None;
        self.resync_floor_requires_proof = false;
        self.resync_replay_proof_invalidated = false;
        self.resync_tick_size_fence = None;
        if changed {
            self.bump_recovery_revision();
        }
    }

    fn absorb_failed_resync_attempt(&mut self, candidate: &Self) {
        self.counters = candidate.counters.clone();
        let reason = match &candidate.sync_state {
            SyncState::Dirty { reason, .. } => reason.clone(),
            SyncState::Synced { .. } | SyncState::Pending { .. } | SyncState::Resyncing { .. } => {
                DirtyReason::ExternalMark
            }
        };
        self.mark_dirty(reason);
        self.merge_resync_fence(candidate);
    }

    fn merge_resync_fence(&mut self, candidate: &Self) {
        let before = (
            self.resync_replay_proof_invalidated,
            self.resync_observed_watermark.clone(),
            self.resync_observed_hash.clone(),
            self.resync_floor_requires_proof,
        );
        self.resync_replay_proof_invalidated |= candidate.resync_replay_proof_invalidated;
        if self.resync_replay_proof_invalidated {
            self.transport_gap_floor = None;
        }
        if let Some(candidate_watermark) = candidate.resync_observed_watermark.as_deref() {
            let replace = match self.resync_observed_watermark.as_deref() {
                None => true,
                Some(current) => {
                    compare_timestamps(candidate_watermark, current) == Some(Ordering::Greater)
                }
            };
            if replace {
                self.resync_observed_watermark = Some(candidate_watermark.to_owned());
                self.resync_observed_hash = candidate.resync_observed_hash.clone();
                self.resync_floor_requires_proof = candidate.resync_floor_requires_proof;
            } else if let Some(current) = self.resync_observed_watermark.as_deref() {
                match compare_timestamps(candidate_watermark, current) {
                    Some(Ordering::Equal) if !self.resync_floor_requires_proof => {
                        self.resync_observed_hash = candidate.resync_observed_hash.clone();
                        self.resync_floor_requires_proof = candidate.resync_floor_requires_proof;
                    }
                    None => {
                        self.resync_observed_hash = None;
                        self.resync_floor_requires_proof = true;
                    }
                    Some(Ordering::Equal | Ordering::Less | Ordering::Greater) => {}
                }
            }
        }
        let after = (
            self.resync_replay_proof_invalidated,
            self.resync_observed_watermark.clone(),
            self.resync_observed_hash.clone(),
            self.resync_floor_requires_proof,
        );
        if after != before {
            self.bump_recovery_revision();
        }
    }

    fn install_snapshot(&mut self, snapshot: &(impl BookSnapshot + ?Sized)) {
        self.provisional_ws_prefixes.clear();
        let same_instrument =
            self.asset_id == snapshot.asset_id() && self.market == snapshot.market();
        let retained_min_order_size = same_instrument.then_some(self.min_order_size).flatten();
        let retained_tick_size = same_instrument.then_some(self.tick_size).flatten();
        let retained_neg_risk = same_instrument.then_some(self.neg_risk).flatten();
        let retained_last_trade_price = same_instrument.then_some(self.last_trade_price).flatten();
        let retained_last_trade_event_timestamp = same_instrument
            .then_some(self.last_trade_event_timestamp.clone())
            .flatten();
        let retained_bid_order = same_instrument.then_some(self.bid_hash_order);
        let retained_ask_order = same_instrument.then_some(self.ask_hash_order);
        let snapshot_last_trade_price = snapshot.last_trade_price();

        self.bids.clear();
        self.asks.clear();
        for level in snapshot.bids() {
            Self::set_level(&mut self.bids, level.price, level.size);
        }
        for level in snapshot.asks() {
            Self::set_level(&mut self.asks, level.price, level.size);
        }

        self.asset_id = snapshot.asset_id().to_owned();
        self.market = snapshot.market().to_owned();
        self.timestamp = Some(snapshot.timestamp().to_owned());
        self.min_order_size = snapshot.min_order_size().or(retained_min_order_size);
        self.tick_size = snapshot.tick_size().or(retained_tick_size);
        self.neg_risk = snapshot.neg_risk().or(retained_neg_risk);
        self.last_trade_price = snapshot_last_trade_price.or(retained_last_trade_price);
        self.last_trade_event_timestamp = retained_last_trade_event_timestamp;
        self.pending_last_trade_candidates.clear();
        if !same_instrument || snapshot_last_trade_price.is_some() {
            self.announced_last_trade_candidates.clear();
        }
        self.last_event_hash = non_empty_hash(snapshot.hash()).map(str::to_owned);
        self.bid_hash_order = LevelOrder::infer(snapshot.bids())
            .or(retained_bid_order)
            .unwrap_or(LevelOrder::Descending);
        self.ask_hash_order = LevelOrder::infer(snapshot.asks())
            .or(retained_ask_order)
            .unwrap_or(LevelOrder::Ascending);
    }

    /// Tries a later, fully authenticated state without ever authorizing the incomplete prior
    /// batch. The original normal settle path wins whenever its full metadata/hash can verify.
    fn verified_pending_successor(
        &self,
        event: &PriceChangeEvent,
        expected_hash: &str,
    ) -> Option<Self> {
        let SyncState::Pending {
            timestamp,
            expected_hash: prior_hash,
            ..
        } = &self.sync_state
        else {
            return None;
        };
        if self.timestamp.as_deref() != Some(timestamp.as_str())
            || !self.resync_events.is_empty()
            || self.resync_observed_watermark.is_some()
            || self.resync_observed_hash.is_some()
            || self.resync_floor_requires_proof
            || self.resync_replay_proof_invalidated
            || self.transport_gap_floor.is_some()
            || self.resync_tick_size_fence.is_some()
            || compare_timestamps(&event.timestamp, timestamp) != Some(Ordering::Greater)
            || matches!(
                self.resolve_expected_hash(prior_hash),
                HashResolution::Matched { .. }
            )
        {
            return None;
        }
        let mut candidate = self.clone();
        candidate.provisional_ws_prefixes.clear();
        candidate.verified_ws_hash_chain.clear();
        // This is still Pending. Only the actual incoming message advances candidate.timestamp
        // and its levels; neither the old input nor a trusted floor is rewritten.
        candidate.sync_state = SyncState::Pending {
            timestamp: event.timestamp.clone(),
            expected_hash: expected_hash.to_owned(),
            last_update: Instant::now(),
        };
        if !matches!(
            candidate.apply_price_change_checked_inner(event, false),
            ApplyOutcome::Applied { .. }
        ) {
            return None;
        }
        let _ = candidate.settle_pending_batch(false);
        (candidate.timestamp.as_deref() == Some(event.timestamp.as_str())
            && matches!(&candidate.sync_state, SyncState::Synced { last_verified_hash } if last_verified_hash == expected_hash)
            && candidate.calculate_hash().as_deref() == Ok(expected_hash)).then_some(candidate)
    }

    fn verify_after_mutation(
        &mut self,
        expected_hash: Option<&str>,
        levels: usize,
    ) -> ApplyOutcome {
        let Some(expected_hash) = non_empty_hash(expected_hash) else {
            self.counters.unverified_events += 1;
            self.mark_dirty(DirtyReason::MissingHash);
            return ApplyOutcome::Applied {
                levels,
                verified: false,
            };
        };
        self.last_event_hash = Some(expected_hash.to_owned());

        match self.resolve_expected_hash(expected_hash) {
            HashResolution::Matched {
                hash,
                last_trade_price,
            } => {
                self.commit_hash_match(last_trade_price);
                self.counters.hash_verifications_succeeded += 1;
                self.set_synced(hash, VerificationOrigin::Snapshot);
                ApplyOutcome::Applied {
                    levels,
                    verified: true,
                }
            }
            HashResolution::Mismatched { actual } => {
                self.counters.hash_verifications_failed += 1;
                self.mark_dirty(DirtyReason::HashMismatch {
                    expected: expected_hash.to_owned(),
                    actual,
                });
                ApplyOutcome::Applied {
                    levels,
                    verified: false,
                }
            }
            HashResolution::Unavailable(error) => {
                self.counters.unverified_events += 1;
                self.mark_dirty(DirtyReason::HashUnavailable {
                    detail: error.to_string(),
                });
                ApplyOutcome::Applied {
                    levels,
                    verified: false,
                }
            }
        }
    }

    fn settle_pending_batch(
        &mut self,
        allow_intra_batch_prefix_proof: bool,
    ) -> BatchFinalizeOutcome {
        let (timestamp, expected_hash) = match &self.sync_state {
            SyncState::Pending {
                timestamp,
                expected_hash,
                ..
            } => (timestamp.clone(), expected_hash.clone()),
            SyncState::Synced { .. } | SyncState::Dirty { .. } | SyncState::Resyncing { .. } => {
                return BatchFinalizeOutcome::NoPending
            }
        };
        self.last_event_hash = Some(expected_hash.clone());

        match self.resolve_expected_hash(&expected_hash) {
            HashResolution::Matched {
                hash,
                last_trade_price,
            } => {
                let selected_last_trade_price = last_trade_price.or(self.last_trade_price);
                self.commit_hash_match(last_trade_price);
                self.counters.hash_verifications_succeeded += 1;
                if allow_intra_batch_prefix_proof {
                    self.promote_provisional_ws_prefixes(
                        &timestamp,
                        selected_last_trade_price,
                        &hash,
                    );
                } else {
                    self.provisional_ws_prefixes.clear();
                }
                self.set_synced(hash.clone(), VerificationOrigin::WsDelta);
                BatchFinalizeOutcome::Verified { hash }
            }
            HashResolution::Mismatched { actual } => {
                self.counters.hash_verifications_failed += 1;
                let reason = DirtyReason::HashMismatch {
                    expected: expected_hash.clone(),
                    actual,
                };
                self.mark_dirty(reason.clone());
                self.observe_resync_depth_fence(&timestamp, Some(&expected_hash));
                BatchFinalizeOutcome::Failed { reason }
            }
            HashResolution::Unavailable(error) => {
                self.counters.unverified_events += 1;
                let reason = DirtyReason::HashUnavailable {
                    detail: error.to_string(),
                };
                self.mark_dirty(reason.clone());
                self.observe_resync_depth_fence(&timestamp, Some(&expected_hash));
                BatchFinalizeOutcome::Failed { reason }
            }
        }
    }

    fn reject_not_synced(&mut self) -> ApplyOutcome {
        let current = self.sync_state.kind();
        self.counters.rejected_events += 1;
        ApplyOutcome::Rejected {
            reason: ApplyRejection::NotSynced { current },
        }
    }

    fn timestamp_is_before_or_unordered(&self, incoming: &str, current: Option<&str>) -> bool {
        current.is_some_and(|current| {
            !matches!(
                compare_timestamps(incoming, current),
                Some(Ordering::Equal | Ordering::Greater)
            )
        })
    }

    fn buffer_resync_delta(&mut self, event: &PriceChangeEvent) -> ApplyOutcome {
        let epoch = match &self.sync_state {
            SyncState::Resyncing { epoch } => Some(epoch.clone()),
            SyncState::Dirty { .. } => None,
            SyncState::Synced { .. } | SyncState::Pending { .. } => {
                unreachable!("buffer_resync_delta requires Dirty or Resyncing")
            }
        };
        if self.has_transport_gap_replay() {
            let previous = self
                .resync_events
                .iter()
                .rev()
                .find_map(|event| match event {
                    BufferedResyncEvent::PriceChange(event) => Some(event.timestamp.as_str()),
                    _ => None,
                });
            if !matches!(
                compare_timestamps(&event.timestamp, previous.unwrap_or(&event.timestamp)),
                Some(Ordering::Equal | Ordering::Greater)
            ) {
                self.invalidate_resync_replay_proof();
            }
        }
        self.observe_resync_depth_event(event);
        if epoch.as_deref().is_some_and(|epoch| {
            !epoch.is_empty()
                && compare_timestamps(&event.timestamp, epoch)
                    .is_some_and(|ordering| ordering == Ordering::Less)
        }) {
            return self.reject_not_synced();
        }

        if self.resync_events.len() >= RESYNC_DELTA_BUFFER_CAPACITY {
            let observed_timestamp = self
                .resync_observed_watermark
                .clone()
                .unwrap_or_else(|| event.timestamp.clone());
            self.counters.rejected_events += 1;
            let retained_last_trade = latest_buffered_last_trade(&self.resync_events);
            self.resync_events.clear();
            self.resync_replay_proof_invalidated = true;
            self.transport_gap_floor = None;
            if let Some(event) = retained_last_trade {
                self.resync_events
                    .push_back(BufferedResyncEvent::LastTradePrice(event));
            }
            self.bump_recovery_revision();
            self.mark_dirty(DirtyReason::ResyncBufferOverflow {
                capacity: RESYNC_DELTA_BUFFER_CAPACITY,
                observed_timestamp,
            });
            return ApplyOutcome::Rejected {
                reason: ApplyRejection::ResyncBufferOverflow {
                    capacity: RESYNC_DELTA_BUFFER_CAPACITY,
                },
            };
        }

        self.resync_events
            .push_back(BufferedResyncEvent::PriceChange(event.clone()));
        self.bump_recovery_revision();
        self.reject_not_synced()
    }

    fn buffer_resync_last_trade(&mut self, event: &LastTradePriceEvent) -> bool {
        if self.resync_events.len() >= RESYNC_DELTA_BUFFER_CAPACITY {
            let observed_timestamp = self
                .resync_observed_watermark
                .clone()
                .unwrap_or_else(|| self.timestamp.clone().unwrap_or_default());
            self.resync_events.clear();
            self.resync_replay_proof_invalidated = true;
            self.transport_gap_floor = None;
            self.resync_events
                .push_back(BufferedResyncEvent::LastTradePrice(event.clone()));
            self.bump_recovery_revision();
            self.mark_dirty(DirtyReason::ResyncBufferOverflow {
                capacity: RESYNC_DELTA_BUFFER_CAPACITY,
                observed_timestamp,
            });
            return false;
        }
        self.resync_events
            .push_back(BufferedResyncEvent::LastTradePrice(event.clone()));
        self.bump_recovery_revision();
        true
    }

    fn observe_resync_tick_size(&mut self, event: &TickSizeChangeEvent) -> bool {
        if self.has_transport_gap_replay() {
            self.invalidate_resync_replay_proof();
        }
        let before = self.resync_tick_size_fence.clone();
        let applied = match self.resync_tick_size_fence.as_mut() {
            None => {
                self.resync_tick_size_fence = Some(ResyncTickSizeFence {
                    timestamp: event.timestamp.clone(),
                    expected: event.new_tick_size,
                    order_ambiguous: false,
                });
                true
            }
            Some(current) => {
                let ordering = compare_timestamps(&event.timestamp, &current.timestamp);
                match ordering {
                    Some(Ordering::Less) => false,
                    Some(Ordering::Equal | Ordering::Greater) => {
                        current.timestamp.clone_from(&event.timestamp);
                        current.expected = event.new_tick_size;
                        true
                    }
                    None => {
                        current.timestamp.clone_from(&event.timestamp);
                        current.expected = event.new_tick_size;
                        current.order_ambiguous = true;
                        true
                    }
                }
            }
        };
        if self.resync_tick_size_fence != before {
            self.bump_recovery_revision();
        }
        applied
    }

    fn observe_rejected_snapshot(&mut self, snapshot: &(impl BookSnapshot + ?Sized)) {
        let epoch = match &self.sync_state {
            SyncState::Resyncing { epoch } if !epoch.is_empty() => Some(epoch.as_str()),
            _ => None,
        };
        if snapshot.asset_id() != self.asset_id
            || snapshot.market() != self.market
            || compare_timestamps(snapshot.timestamp(), snapshot.timestamp()).is_none()
            || self
                .timestamp
                .iter()
                .chain(self.resync_observed_watermark.iter())
                .map(String::as_str)
                .chain(epoch)
                .any(|floor| {
                    self.timestamp_is_before_or_unordered(snapshot.timestamp(), Some(floor))
                })
        {
            return;
        }
        self.observe_resync_depth_fence(snapshot.timestamp(), non_empty_hash(snapshot.hash()));
    }

    fn observe_resync_depth_event(&mut self, event: &PriceChangeEvent) {
        let expected_hash = price_change_hash_for_asset(event, &self.asset_id);
        self.observe_resync_depth_fence(&event.timestamp, expected_hash);
    }

    fn observe_resync_depth_fence(&mut self, timestamp: &str, expected_hash: Option<&str>) {
        let hash_before = self.resync_observed_hash.clone();
        let proof_before = self.resync_floor_requires_proof;
        let incomparable = self
            .resync_observed_watermark
            .as_deref()
            .is_some_and(|current| {
                current != timestamp && compare_timestamps(timestamp, current).is_none()
            });
        self.advance_resync_watermark(timestamp);
        if self.resync_observed_watermark.as_deref() != Some(timestamp) {
            let matches_current =
                self.resync_observed_watermark
                    .as_deref()
                    .is_some_and(|current| {
                        compare_timestamps(timestamp, current) == Some(Ordering::Equal)
                    });
            if incomparable {
                self.resync_observed_hash = None;
                self.resync_floor_requires_proof = true;
            }
            if !matches_current {
                if self.resync_observed_hash != hash_before
                    || self.resync_floor_requires_proof != proof_before
                {
                    self.bump_recovery_revision();
                }
                return;
            }
        }
        self.resync_observed_hash = expected_hash.map(str::to_owned);
        self.resync_floor_requires_proof = true;
        if self.resync_observed_hash != hash_before
            || self.resync_floor_requires_proof != proof_before
        {
            self.bump_recovery_revision();
        }
    }

    fn advance_resync_watermark(&mut self, timestamp: &str) {
        let replace = match self.resync_observed_watermark.as_deref() {
            None => true,
            Some(current) => match compare_timestamps(timestamp, current) {
                Some(Ordering::Greater) => true,
                Some(Ordering::Equal | Ordering::Less) => false,
                None => false,
            },
        };
        if replace {
            self.resync_observed_watermark = Some(timestamp.to_owned());
            self.resync_observed_hash = None;
            self.resync_floor_requires_proof = false;
            self.bump_recovery_revision();
        }
    }

    fn resolve_expected_hash(&self, expected_hash: &str) -> HashResolution {
        let current = self.calculate_hash();
        if let Ok(actual) = &current {
            if actual == expected_hash {
                return HashResolution::Matched {
                    hash: actual.clone(),
                    last_trade_price: None,
                };
            }
        }

        let mut matched = None;
        for &candidate in self
            .pending_last_trade_candidates
            .iter()
            .chain(&self.announced_last_trade_candidates)
        {
            if self
                .calculate_hash_with_last_trade_price(candidate)
                .as_deref()
                != Ok(expected_hash)
            {
                continue;
            }
            if matched.is_some_and(|existing| existing != candidate) {
                return match current {
                    Ok(actual) => HashResolution::Mismatched { actual },
                    Err(error) => HashResolution::Unavailable(error),
                };
            }
            matched = Some(candidate);
        }

        if let Some(last_trade_price) = matched {
            return HashResolution::Matched {
                hash: expected_hash.to_owned(),
                last_trade_price: Some(last_trade_price),
            };
        }
        match current {
            Ok(actual) => HashResolution::Mismatched { actual },
            Err(error) => HashResolution::Unavailable(error),
        }
    }

    fn record_provisional_ws_prefix(
        &mut self,
        timestamp: &str,
        expected_hash: &str,
        proof_created_at_ms: u64,
    ) {
        let Some(valid_until_ms) = proof_created_at_ms.checked_add(INTRA_BATCH_PREFIX_PROOF_TTL_MS)
        else {
            return;
        };
        let mut last_trade_prices = Vec::new();
        if let Some(current) = self.last_trade_price {
            Self::push_unique_wire_last_trade(&mut last_trade_prices, current);
        }
        for &candidate in self
            .pending_last_trade_candidates
            .iter()
            .chain(&self.announced_last_trade_candidates)
        {
            Self::push_unique_wire_last_trade(&mut last_trade_prices, candidate);
        }

        let candidates = last_trade_prices
            .into_iter()
            .filter_map(|last_trade_price| {
                let hash = self
                    .calculate_hash_with_last_trade_price(last_trade_price)
                    .ok()?;
                (hash != expected_hash).then_some(ProvisionalWsPrefixHash {
                    last_trade_price,
                    hash,
                })
            })
            .collect::<Vec<_>>();
        if candidates.is_empty() {
            return;
        }

        if self
            .provisional_ws_prefixes
            .back()
            .is_some_and(|prefix| prefix.timestamp == timestamp && prefix.candidates == candidates)
        {
            return;
        }
        let prefix = ProvisionalWsPrefix {
            timestamp: timestamp.to_owned(),
            candidates,
            proof_created_at_ms,
            valid_until_ms,
        };
        if self.provisional_ws_prefixes.len() >= VERIFIED_WS_HASH_CHAIN_CAPACITY {
            self.provisional_ws_prefixes.pop_front();
        }
        self.provisional_ws_prefixes.push_back(prefix);
    }

    fn promote_provisional_ws_prefixes(
        &mut self,
        timestamp: &str,
        selected_last_trade_price: Option<LastTradePrice>,
        final_hash: &str,
    ) {
        let prefixes = std::mem::take(&mut self.provisional_ws_prefixes);
        let Some(selected_last_trade_price) = selected_last_trade_price else {
            return;
        };
        let now_ms = unix_timestamp_ms();
        for prefix in prefixes {
            if prefix.timestamp != timestamp
                || now_ms < prefix.proof_created_at_ms
                || now_ms >= prefix.valid_until_ms
            {
                continue;
            }
            let Some(candidate) = prefix.candidates.iter().find(|candidate| {
                candidate
                    .last_trade_price
                    .wire_eq(selected_last_trade_price)
            }) else {
                continue;
            };
            if candidate.hash != final_hash {
                self.append_verified_ws_hash(
                    timestamp,
                    &candidate.hash,
                    Some(prefix.proof_created_at_ms),
                    Some(prefix.valid_until_ms),
                );
            }
        }
    }

    fn commit_hash_match(&mut self, last_trade_price: Option<LastTradePrice>) {
        self.pending_last_trade_candidates.clear();
        if let Some(last_trade_price) = last_trade_price {
            self.last_trade_price = Some(last_trade_price);
            self.announced_last_trade_candidates.clear();
        }
    }

    fn set_synced(&mut self, hash: String, origin: VerificationOrigin) {
        let completed_recovery = matches!(
            self.sync_state,
            SyncState::Dirty { .. } | SyncState::Resyncing { .. }
        );
        if origin == VerificationOrigin::Snapshot {
            self.verified_ws_hash_chain.clear();
        } else if let Some(timestamp) = self.timestamp.clone() {
            self.append_verified_ws_hash(&timestamp, &hash, None, None);
        }
        self.sync_state = SyncState::Synced {
            last_verified_hash: hash,
        };
        if completed_recovery {
            self.bump_recovery_revision();
        }
    }

    fn append_verified_ws_hash(
        &mut self,
        timestamp: &str,
        hash: &str,
        proof_created_at_ms: Option<u64>,
        valid_until_ms: Option<u64>,
    ) {
        if self
            .verified_ws_hash_chain
            .back()
            .is_some_and(|entry| entry.timestamp != timestamp)
        {
            self.verified_ws_hash_chain.clear();
        }
        if let Some(entry) = self
            .verified_ws_hash_chain
            .back_mut()
            .filter(|entry| entry.timestamp == timestamp && entry.hash == hash)
        {
            if proof_created_at_ms.is_none() && valid_until_ms.is_none() {
                entry.proof_created_at_ms = None;
                entry.valid_until_ms = None;
            }
            return;
        }
        if self.verified_ws_hash_chain.len() >= VERIFIED_WS_HASH_CHAIN_CAPACITY {
            self.verified_ws_hash_chain.pop_front();
        }
        self.verified_ws_hash_chain.push_back(VerifiedWsHashEntry {
            timestamp: timestamp.to_owned(),
            hash: hash.to_owned(),
            proof_created_at_ms,
            valid_until_ms,
        });
    }

    fn add_pending_last_trade_candidates(&mut self, price: Price) {
        for candidate in LastTradePrice::candidates_from_event_price(price) {
            Self::push_unique_candidate(&mut self.pending_last_trade_candidates, candidate);
        }
    }

    fn push_unique_candidate(candidates: &mut Vec<LastTradePrice>, candidate: LastTradePrice) {
        if !candidates.contains(&candidate) {
            candidates.push(candidate);
        }
    }

    fn push_unique_wire_last_trade(
        candidates: &mut Vec<LastTradePrice>,
        candidate: LastTradePrice,
    ) {
        if !candidates
            .iter()
            .any(|existing| existing.wire_eq(candidate))
        {
            candidates.push(candidate);
        }
    }

    fn set_level(levels: &mut BTreeMap<Price, Size>, price: Price, size: Size) {
        // Reinsert equal numeric keys so hash serialization uses the latest wire spelling.
        levels.remove(&price);
        if size != Size::ZERO {
            levels.insert(price, size);
        }
    }
}

fn non_empty_hash(hash: Option<&str>) -> Option<&str> {
    hash.filter(|value| !value.is_empty())
}

fn unix_timestamp_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |duration| {
            u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
        })
}

fn ws_hash_proof_is_valid_at(entry: &VerifiedWsHashEntry, checked_at_ms: u64) -> bool {
    match (entry.proof_created_at_ms, entry.valid_until_ms) {
        (None, None) => true,
        (Some(created_at_ms), Some(valid_until_ms)) => {
            valid_until_ms.checked_sub(created_at_ms) == Some(INTRA_BATCH_PREFIX_PROOF_TTL_MS)
                && created_at_ms <= checked_at_ms
                && checked_at_ms < valid_until_ms
        }
        (None, Some(_)) | (Some(_), None) => false,
    }
}

/// Compares numeric millisecond or UTC ISO-8601 exchange timestamps without guessing.
///
/// Numeric values contain only ASCII digits and must fit in a `u128`. ISO values use
/// `YYYY-MM-DDTHH:MM:SS[.digits]Z`, with a valid Gregorian date and no leap second. Fractional
/// precision may vary; absent or trailing zeroes do not change time ordering. Original strings
/// remain untouched for hashing. Mixed domains, offsets, and unsupported values return `None`.
#[must_use]
pub fn compare_timestamps(left: &str, right: &str) -> Option<Ordering> {
    if left.bytes().all(|byte| byte.is_ascii_digit())
        && right.bytes().all(|byte| byte.is_ascii_digit())
    {
        return Some(left.parse::<u128>().ok()?.cmp(&right.parse::<u128>().ok()?));
    }
    let (left_seconds, left_fraction) = utc_iso8601_parts(left)?;
    let (right_seconds, right_fraction) = utc_iso8601_parts(right)?;
    Some(
        left_seconds
            .cmp(right_seconds)
            .then_with(|| left_fraction.cmp(right_fraction)),
    )
}

fn tick_size_fence_is_covered(
    fence: &ResyncTickSizeFence,
    snapshot_timestamp: &str,
    snapshot_tick_size: Price,
) -> bool {
    if fence.order_ambiguous {
        return false;
    }
    let ordering = compare_timestamps(snapshot_timestamp, &fence.timestamp);
    match ordering {
        Some(Ordering::Greater) => true,
        Some(Ordering::Equal) => snapshot_tick_size.wire_eq(fence.expected),
        Some(Ordering::Less) | None => false,
    }
}

fn price_change_hash_for_asset<'a>(event: &'a PriceChangeEvent, asset_id: &str) -> Option<&'a str> {
    let mut expected = None;
    for change in event
        .price_changes
        .iter()
        .filter(|change| change.asset_id == asset_id)
    {
        let candidate = non_empty_hash(change.hash.as_deref())?;
        if expected.is_some_and(|current| current != candidate) {
            return None;
        }
        expected = Some(candidate);
    }
    expected
}

fn latest_buffered_last_trade(
    events: &VecDeque<BufferedResyncEvent>,
) -> Option<LastTradePriceEvent> {
    events.iter().rev().find_map(|event| match event {
        BufferedResyncEvent::LastTradePrice(event) => Some(event.clone()),
        BufferedResyncEvent::PriceChange(_) => None,
    })
}

fn utc_iso8601_parts(value: &str) -> Option<(&str, &str)> {
    let seconds = value.get(..19)?;
    if !seconds
        .bytes()
        .enumerate()
        .all(|(index, byte)| match index {
            4 | 7 => byte == b'-',
            10 => byte == b'T',
            13 | 16 => byte == b':',
            _ => byte.is_ascii_digit(),
        })
    {
        return None;
    }
    let year = seconds[..4].parse::<u16>().ok()?;
    let month = seconds[5..7].parse::<u8>().ok()?;
    let day = seconds[8..10].parse::<u8>().ok()?;
    let leap_year =
        year.is_multiple_of(4) && (!year.is_multiple_of(100) || year.is_multiple_of(400));
    let days_in_month = match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if leap_year => 29,
        2 => 28,
        _ => return None,
    };
    if day == 0
        || day > days_in_month
        || seconds[11..13].parse::<u8>().ok()? > 23
        || seconds[14..16].parse::<u8>().ok()? > 59
        || seconds[17..19].parse::<u8>().ok()? > 59
    {
        return None;
    }
    let suffix = value.get(19..)?.strip_suffix('Z')?;
    let fraction = if suffix.is_empty() {
        ""
    } else {
        let fraction = suffix.strip_prefix('.')?;
        if fraction.is_empty() || !fraction.bytes().all(|byte| byte.is_ascii_digit()) {
            return None;
        }
        fraction.trim_end_matches('0')
    };
    Some((seconds, fraction))
}

fn ordered_levels(levels: &BTreeMap<Price, Size>, order: LevelOrder) -> Vec<BookLevel> {
    match order {
        LevelOrder::Ascending => levels
            .iter()
            .map(|(&price, &size)| BookLevel { price, size })
            .collect(),
        LevelOrder::Descending => levels
            .iter()
            .rev()
            .map(|(&price, &size)| BookLevel { price, size })
            .collect(),
    }
}

#[cfg(test)]
mod tests {
    use pm_core::types::events::{LastTradePriceEvent, PriceChange, PriceChangeEvent};

    use super::*;

    const EMPTY_LAST_TRADE_BOOK: &str =
        include_str!("../../pm-core/tests/fixtures/rest_book_empty_last_trade.json");

    fn price(value: &str) -> Price {
        value.parse().expect("test price must be valid")
    }

    fn size(value: &str) -> Size {
        value.parse().expect("test size must be valid")
    }

    fn level(price_value: &str, size_value: &str) -> BookLevel {
        BookLevel {
            price: price(price_value),
            size: size(size_value),
        }
    }

    fn signed_snapshot(
        timestamp: &str,
        bids: Vec<BookLevel>,
        asks: Vec<BookLevel>,
    ) -> OrderBookResponse {
        let mut snapshot = OrderBookResponse {
            market: "market-a".to_owned(),
            asset_id: "asset-a".to_owned(),
            timestamp: timestamp.to_owned(),
            hash: String::new(),
            bids,
            asks,
            min_order_size: size("100"),
            tick_size: price("0.01"),
            neg_risk: false,
            last_trade_price: Some(price("0.5").into()),
        };
        snapshot.hash =
            generate_orderbook_summary_hash(&snapshot).expect("test snapshot must hash");
        snapshot
    }

    fn change(
        timestamp: &str,
        price_value: &str,
        size_value: &str,
        side: Side,
        hash: Option<&str>,
    ) -> PriceChangeEvent {
        PriceChangeEvent {
            market: "market-a".to_owned(),
            price_changes: vec![PriceChange {
                asset_id: "asset-a".to_owned(),
                price: price(price_value),
                size: size(size_value),
                side,
                hash: hash.map(str::to_owned),
                best_bid: Some(price("0")),
                best_ask: Some(price("1")),
            }],
            timestamp: timestamp.to_owned(),
        }
    }

    fn last_trade_event(price_value: &str, timestamp: &str) -> LastTradePriceEvent {
        LastTradePriceEvent {
            asset_id: "asset-b".to_owned(),
            market: "market-a".to_owned(),
            price: price(price_value),
            size: size("1"),
            fee_rate_bps: Some("0".to_owned()),
            side: Side::Buy,
            timestamp: timestamp.to_owned(),
            transaction_hash: None,
        }
    }

    fn apply_unchecked(book: &mut OrderBook, event: &PriceChangeEvent) {
        for change in event
            .price_changes
            .iter()
            .filter(|change| change.asset_id == book.asset_id)
        {
            let levels = match change.side {
                Side::Buy => &mut book.bids,
                Side::Sell => &mut book.asks,
            };
            OrderBook::set_level(levels, change.price, change.size);
        }
        book.timestamp = Some(event.timestamp.clone());
    }

    fn equal_cutoff_fixture() -> (
        OrderBookResponse,
        PriceChangeEvent,
        PriceChangeEvent,
        OrderBookResponse,
        String,
    ) {
        let initial = signed_snapshot("100", vec![level("0.3", "10")], vec![level("0.7", "30")]);
        let mut authority = OrderBook::from_book_snapshot(&initial);
        let mut first = change("110", "0.4", "11", Side::Buy, None);
        apply_unchecked(&mut authority, &first);
        let first_hash = authority.calculate_hash().unwrap();
        first.price_changes[0].hash = Some(first_hash.clone());
        let mut second = change("110", "0.5", "12", Side::Buy, None);
        apply_unchecked(&mut authority, &second);
        let second_hash = authority.calculate_hash().unwrap();
        second.price_changes[0].hash = Some(second_hash.clone());

        let mut after_first = initial.clone();
        after_first.timestamp = "110".to_owned();
        after_first.bids = vec![level("0.4", "11"), level("0.3", "10")];
        after_first.hash = first_hash;

        (initial, first, second, after_first, second_hash)
    }

    fn complete_pending_batch() -> OrderBook {
        let snapshot = signed_snapshot(
            "100",
            vec![level("0.3", "10"), level("0.2", "20")],
            vec![level("0.7", "30"), level("0.8", "40")],
        );
        let mut book = OrderBook::from_book_snapshot(&snapshot);
        let mut authority = book.clone();
        let mut first = change("110", "0.4", "11", Side::Buy, None);
        let mut second = change("110", "0.6", "31", Side::Sell, None);
        apply_unchecked(&mut authority, &first);
        apply_unchecked(&mut authority, &second);
        let batch_hash = authority.calculate_hash().unwrap();
        first.price_changes[0].hash = Some(batch_hash.clone());
        second.price_changes[0].hash = Some(batch_hash);
        let _ = book.apply_price_change_checked(&first);
        let _ = book.apply_price_change_checked(&second);
        assert_eq!(book.sync_state().kind(), SyncStateKind::Pending);
        book
    }

    #[test]
    fn reference_replay_equivalence_includes_hidden_event_state_but_not_bookkeeping() {
        let snapshot = signed_snapshot("100", vec![level("0.4", "10")], vec![level("0.6", "10")]);
        let baseline = OrderBook::from_book_snapshot(&snapshot);

        let mut stale_trade_fence = baseline.clone();
        stale_trade_fence.last_trade_event_timestamp = Some("200".to_owned());
        assert!(!baseline.reference_replay_equivalent(&stale_trade_fence));

        let mut inherited_order = baseline.clone();
        inherited_order.bid_hash_order = LevelOrder::Ascending;
        assert!(!baseline.reference_replay_equivalent(&inherited_order));

        let mut bookkeeping_only = baseline.clone();
        bookkeeping_only.counters.rejected_events = 99;
        bookkeeping_only.recovery_token.revision = 99;
        assert!(baseline.reference_replay_equivalent(&bookkeeping_only));
    }

    #[test]
    fn timestamp_ordering_validates_numeric_and_utc_iso_domains_without_rounding() {
        for (earlier, later) in [
            ("9", "10"),
            ("2026-07-24T12:00:00Z", "2026-07-24T12:00:00.001Z"),
            ("2026-07-24T12:00:00.009Z", "2026-07-24T12:00:00.01Z"),
            (
                "2026-07-24T12:00:00.1Z",
                "2026-07-24T12:00:00.100000000000000000001Z",
            ),
            ("2026-07-24T12:00:00.999Z", "2026-07-24T12:00:01Z"),
            ("2000-02-29T23:59:59Z", "2000-03-01T00:00:00Z"),
            ("2024-02-29T00:00:00Z", "2024-03-01T00:00:00Z"),
        ] {
            assert_eq!(compare_timestamps(earlier, later), Some(Ordering::Less));
            assert_eq!(compare_timestamps(later, earlier), Some(Ordering::Greater));
        }
        for (left, right) in [
            ("000123", "123"),
            ("2026-07-24T12:00:00Z", "2026-07-24T12:00:00.000Z"),
            ("2026-07-24T12:00:00.1Z", "2026-07-24T12:00:00.1000Z"),
            ("2026-07-24T12:00:00.010Z", "2026-07-24T12:00:00.01Z"),
        ] {
            assert_eq!(compare_timestamps(left, right), Some(Ordering::Equal));
            assert_eq!(compare_timestamps(right, left), Some(Ordering::Equal));
        }
        for invalid in [
            "",
            "+100",
            "-100",
            " 100",
            "100 ",
            "340282366920938463463374607431768211456",
            "2026-07-24T12:00:00+00:00",
            "2026-07-24T12:00:00-04:00",
            "2026-07-24T12:00:00.Z",
            "2026-07-24T12:00:00.1.2Z",
            "2026-07-24T12:00:00.１２Z",
            "2026-07-24T12:00:00z",
            "2026-07-24 12:00:00Z",
            "2026-07-24T12:00:00Zjunk",
            "2026-02-29T12:00:00Z",
            "1900-02-29T12:00:00Z",
            "2026-04-31T12:00:00Z",
            "2026-00-01T12:00:00Z",
            "2026-13-01T12:00:00Z",
            "2026-07-00T12:00:00Z",
            "2026-07-24T24:00:00Z",
            "2026-07-24T12:60:00Z",
            "2026-07-24T12:00:60Z",
            "2026-💥T12:00:00.00Z",
        ] {
            assert_eq!(compare_timestamps(invalid, invalid), None, "{invalid}");
            assert_eq!(compare_timestamps(invalid, "100"), None, "{invalid}");
            assert_eq!(
                compare_timestamps("2026-07-24T12:00:00Z", invalid),
                None,
                "{invalid}"
            );
        }
        assert_eq!(compare_timestamps("100", "2026-07-24T12:00:00Z"), None);
    }

    #[test]
    fn all_snapshot_paths_reject_older_or_incomparable_iso_and_preserve_wire_hashes() {
        let initial = signed_snapshot(
            "2026-07-24T12:00:00.001Z",
            vec![level("0.3", "10")],
            vec![level("0.7", "30")],
        );
        for mode in ["live", "rest", "fresh_ws"] {
            for timestamp in [
                "2026-07-24T12:00:00Z",
                "2026-07-24T13:00:00+02:00",
                "2026-07-24T12:00:00.badZ",
                "1784894400002",
                "2026-07-24T12:00:00.100000Z",
            ] {
                let mut incoming = initial.clone();
                incoming.timestamp = timestamp.to_owned();
                incoming.bids = vec![level("0.4", "20")];
                incoming.hash = generate_orderbook_summary_hash(&incoming).unwrap();
                let mut book = OrderBook::from_book_snapshot(&initial);
                let outcome = match mode {
                    "live" => book.apply_book_snapshot_checked(&incoming),
                    "rest" => {
                        book.mark_dirty(DirtyReason::ExternalMark);
                        book.begin_resync(initial.timestamp.clone()).unwrap();
                        book.complete_resync(&incoming).unwrap()
                    }
                    "fresh_ws" => {
                        book.mark_dirty(DirtyReason::Disconnected);
                        book.complete_ws_session_snapshot(&incoming).unwrap()
                    }
                    _ => unreachable!(),
                };
                if timestamp.ends_with(".100000Z") {
                    assert!(matches!(
                        outcome,
                        ApplyOutcome::Applied { verified: true, .. }
                    ));
                    assert_eq!(book.timestamp(), Some(timestamp));
                    assert_eq!(book.calculate_hash().unwrap(), incoming.hash);
                    let mut normalized = incoming.clone();
                    normalized.timestamp = "2026-07-24T12:00:00.1Z".to_owned();
                    assert_ne!(
                        generate_orderbook_summary_hash(&normalized).unwrap(),
                        incoming.hash
                    );
                } else {
                    assert!(!book.sync_state().is_synced(), "{mode} {timestamp}");
                    assert_eq!(book.timestamp(), Some(initial.timestamp.as_str()));
                    assert_eq!(book.best_bid(), Some(level("0.3", "10")));
                    assert_eq!(book.calculate_hash().unwrap(), initial.hash);
                }
            }
        }
    }

    #[test]
    fn live_delta_tick_and_last_trade_cannot_replace_an_unordered_timestamp_fence() {
        let initial = signed_snapshot(
            "2026-07-24T12:00:00.001Z",
            vec![level("0.3", "10")],
            vec![level("0.7", "30")],
        );
        for timestamp in [
            "2026-07-24T12:00:00Z",
            "2026-07-24T12:00:00+00:00",
            "2026-07-24T12:00:00.badZ",
            "1784894400002",
        ] {
            let mut book = OrderBook::from_book_snapshot(&initial);
            let mut event = change(timestamp, "0.4", "20", Side::Buy, None);
            let mut authority = book.clone();
            apply_unchecked(&mut authority, &event);
            event.price_changes[0].hash = Some(authority.calculate_hash().unwrap());
            assert_eq!(
                book.apply_price_change_checked(&event),
                ApplyOutcome::Rejected {
                    reason: ApplyRejection::StaleEvent
                }
            );
            assert_eq!(book.calculate_hash().unwrap(), initial.hash);

            let mut book = OrderBook::from_book_snapshot(&initial);
            assert!(!book.apply_tick_size_change(&TickSizeChangeEvent {
                asset_id: initial.asset_id.clone(),
                market: initial.market.clone(),
                old_tick_size: initial.tick_size,
                new_tick_size: price("0.001"),
                timestamp: timestamp.to_owned(),
            }));
            assert!(!book.sync_state().is_synced());
            assert_eq!(book.tick_size(), Some(initial.tick_size));
            assert_eq!(book.calculate_hash().unwrap(), initial.hash);

            let mut book = OrderBook::from_book_snapshot(&initial);
            assert!(book.observe_last_trade_price(&last_trade_event("0.6", &initial.timestamp)));
            let candidates = book.announced_last_trade_candidates.clone();
            assert!(!book.observe_last_trade_price(&last_trade_event("0.7", timestamp)));
            assert_eq!(
                book.last_trade_event_timestamp.as_deref(),
                Some(initial.timestamp.as_str())
            );
            assert_eq!(book.announced_last_trade_candidates, candidates);
        }
    }

    #[test]
    fn explicit_incomparable_epoch_cannot_discard_an_existing_recovery_floor() {
        let initial = signed_snapshot("100", vec![level("0.3", "10")], vec![level("0.7", "30")]);
        for epoch in ["opaque-epoch", "2026-07-24T12:00:00Z"] {
            for timestamp in ["200", "2026-07-24T12:00:01Z"] {
                let mut incoming = initial.clone();
                incoming.timestamp = timestamp.to_owned();
                incoming.bids = vec![level("0.4", "20")];
                incoming.hash = generate_orderbook_summary_hash(&incoming).unwrap();
                let mut book = OrderBook::from_book_snapshot(&initial);
                book.mark_dirty(DirtyReason::ExternalMark);
                book.begin_resync(epoch).unwrap();
                assert!(
                    matches!(book.sync_state(), SyncState::Resyncing { epoch: actual } if actual == epoch)
                );
                let _ = book.complete_resync(&incoming).unwrap();
                assert!(!book.sync_state().is_synced(), "{epoch} {timestamp}");
                assert_eq!(book.timestamp(), Some("100"));
                assert_eq!(book.calculate_hash().unwrap(), initial.hash);

                let mut book = OrderBook::from_book_snapshot(&initial);
                book.mark_dirty(DirtyReason::Disconnected);
                book.begin_resync(epoch).unwrap();
                let _ = book.complete_ws_session_snapshot(&incoming).unwrap();
                assert!(
                    !book.sync_state().is_synced(),
                    "fresh_ws {epoch} {timestamp}"
                );
                assert_eq!(book.timestamp(), Some("100"));
                assert_eq!(book.calculate_hash().unwrap(), initial.hash);
            }
        }
    }

    #[test]
    fn opaque_initial_root_remains_supported_but_same_string_cannot_prove_coverage() {
        let timestamp = "2026-02-30T12:00:00Z";
        let initial = signed_snapshot(
            timestamp,
            vec![level("0.3", "10")],
            vec![level("0.7", "30")],
        );
        let mut book = OrderBook::from_book_snapshot(&initial);
        assert!(book.sync_state().is_synced());
        assert_eq!(book.timestamp(), Some(timestamp));
        assert_eq!(book.calculate_hash().unwrap(), initial.hash);
        assert_eq!(
            book.apply_book_snapshot_checked(&initial),
            ApplyOutcome::Rejected {
                reason: ApplyRejection::SnapshotRollback
            }
        );

        let fence = ResyncTickSizeFence {
            timestamp: timestamp.to_owned(),
            expected: price("0.001"),
            order_ambiguous: false,
        };
        assert!(!tick_size_fence_is_covered(
            &fence,
            timestamp,
            fence.expected
        ));
        let tick = TickSizeChangeEvent {
            asset_id: initial.asset_id.clone(),
            market: initial.market.clone(),
            old_tick_size: initial.tick_size,
            new_tick_size: fence.expected,
            timestamp: timestamp.to_owned(),
        };
        assert!(!book.apply_tick_size_change(&tick));
        assert!(!book.apply_tick_size_change(&tick));
        assert!(
            book.resync_tick_size_fence
                .as_ref()
                .unwrap()
                .order_ambiguous
        );

        book.begin_resync(timestamp).unwrap();
        let _ = book.complete_resync(&initial).unwrap();
        assert!(!book.sync_state().is_synced());
        assert_eq!(book.calculate_hash().unwrap(), initial.hash);
    }

    #[test]
    fn official_py_clob_client_golden_hash_matches() {
        let snapshot = OrderBookResponse {
            market: "0xaabbcc".to_owned(),
            asset_id: "100".to_owned(),
            timestamp: "123456789".to_owned(),
            hash: String::new(),
            bids: vec![level("0.3", "100"), level("0.4", "100")],
            asks: vec![level("0.6", "100"), level("0.7", "100")],
            min_order_size: size("100"),
            tick_size: price("0.01"),
            neg_risk: false,
            last_trade_price: Some(price("0.5").into()),
        };

        assert_eq!(
            generate_orderbook_summary_hash(&snapshot).unwrap(),
            "0458ea5755c9f73d64a14636fa5c36ed460ec394"
        );
    }

    #[test]
    fn production_empty_last_trade_fixture_hashes_and_completes_resync() {
        let snapshot: OrderBookResponse =
            serde_json::from_str(EMPTY_LAST_TRADE_BOOK).expect("fixture must deserialize");
        assert_eq!(snapshot.last_trade_price, Some(LastTradePrice::Empty));

        let actual_hash =
            generate_orderbook_summary_hash(&snapshot).expect("empty value must be hashable");
        assert_eq!(actual_hash, "14f6db7f6a80486a1921a82c130687e95f21f9f8");
        assert_eq!(actual_hash, snapshot.hash);

        let expected_levels = snapshot.bids.len() + snapshot.asks.len();
        let mut book = OrderBook::new(snapshot.asset_id.clone(), snapshot.market.clone());
        assert_eq!(
            book.complete_resync(&snapshot).unwrap(),
            ApplyOutcome::Applied {
                levels: expected_levels,
                verified: true,
            }
        );
        assert!(book.sync_state().is_synced());
        assert_eq!(book.calculate_hash().unwrap(), snapshot.hash);
        assert_eq!(book.last_trade_price(), None);
    }

    #[test]
    fn websocket_empty_last_trade_is_known_but_missing_is_hash_unavailable() {
        let snapshot: BookEvent =
            serde_json::from_str(EMPTY_LAST_TRADE_BOOK).expect("fixture must deserialize");
        assert_eq!(snapshot.last_trade_price, Some(LastTradePrice::Empty));

        let book = OrderBook::from_book_snapshot(&snapshot);
        assert!(book.sync_state().is_synced());
        assert_eq!(
            book.calculate_hash().unwrap(),
            "14f6db7f6a80486a1921a82c130687e95f21f9f8"
        );

        let mut missing = snapshot;
        missing.last_trade_price = None;
        let missing_book = OrderBook::from_book_snapshot(&missing);
        assert!(matches!(
            missing_book.sync_state(),
            SyncState::Dirty {
                reason: DirtyReason::HashUnavailable { detail },
                ..
            } if detail == "missing hash field: last_trade_price"
        ));
    }

    #[test]
    fn hash_preserves_wire_number_spelling_and_level_order() {
        let mut dotted = signed_snapshot(
            "100",
            vec![level(".30", "0100")],
            vec![level("0.70", "100.0")],
        );
        let dotted_hash = dotted.hash.clone();
        dotted.bids[0] = level("0.30", "100");
        dotted.asks[0] = level("0.70", "100");
        dotted.hash.clear();

        assert_ne!(
            dotted_hash,
            generate_orderbook_summary_hash(&dotted).unwrap()
        );
    }

    #[test]
    fn initial_verified_snapshot_enables_fail_closed_view() {
        let snapshot = signed_snapshot(
            "100",
            vec![level("0.3", "10"), level("0.4", "20")],
            vec![level("0.6", "30"), level("0.7", "40")],
        );
        let book = OrderBook::from_book_snapshot(&snapshot);

        let view = book.verified_view().expect("valid snapshot must sync");
        assert_eq!(view.last_verified_hash(), snapshot.hash);
        assert_eq!(view.best_bid(), Some(level("0.4", "20")));
        assert_eq!(view.best_ask(), Some(level("0.6", "30")));
        assert!(book.verified_ws_hash_chain().is_empty());
        assert_eq!(book.counters().hash_verifications_succeeded, 1);
    }

    #[test]
    fn dropped_increment_is_detected_by_next_hash() {
        let snapshot = signed_snapshot(
            "100",
            vec![level("0.3", "10"), level("0.2", "20")],
            vec![level("0.7", "30"), level("0.8", "40")],
        );
        let mut mirror = OrderBook::from_book_snapshot(&snapshot);
        let mut authority = mirror.clone();

        let dropped = change("110", "0.4", "11", Side::Buy, None);
        apply_unchecked(&mut authority, &dropped);
        let mut received = change("120", "0.6", "31", Side::Sell, None);
        apply_unchecked(&mut authority, &received);
        received.price_changes[0].hash = Some(authority.calculate_hash().unwrap());

        let outcome = mirror.apply_price_change_checked(&received);

        assert_eq!(
            outcome,
            ApplyOutcome::Applied {
                levels: 1,
                verified: false
            }
        );
        assert_eq!(mirror.sync_state().kind(), SyncStateKind::Pending);
        assert_eq!(mirror.counters().hash_verifications_failed, 0);
        assert!(matches!(
            mirror.finalize_pending_batch(),
            BatchFinalizeOutcome::Failed {
                reason: DirtyReason::HashMismatch { .. }
            }
        ));
        assert!(matches!(
            mirror.sync_state(),
            SyncState::Dirty {
                reason: DirtyReason::HashMismatch { .. },
                ..
            }
        ));
        assert_eq!(mirror.counters().hash_verifications_failed, 1);
        assert!(mirror.verified_view().is_err());
    }

    fn captured_pending_successor_inputs() -> (Vec<OrderBookResponse>, Vec<PriceChangeEvent>) {
        let lines: Vec<serde_json::Value> =
            include_str!("../tests/fixtures/verified-pending-successor.jsonl")
                .lines()
                .map(|line| serde_json::from_str(line).unwrap())
                .collect();
        (
            lines[..2]
                .iter()
                .map(|line| serde_json::from_value(line["payload"].clone()).unwrap())
                .collect(),
            lines[2..]
                .iter()
                .map(|line| serde_json::from_value(line["payload"].clone()).unwrap())
                .collect(),
        )
    }

    #[test]
    fn captured_three_delta_successor_verifies_only_the_real_newer_timestamp() {
        let (roots, deltas) = captured_pending_successor_inputs();
        for root in roots {
            let mut book = OrderBook::from_book_snapshot(&root);
            let token = book.recovery_token();
            for delta in &deltas[..2] {
                assert!(matches!(
                    book.apply_price_change_checked(delta),
                    ApplyOutcome::Applied {
                        verified: false,
                        ..
                    }
                ));
                assert!(matches!(book.sync_state(), SyncState::Pending { .. }));
                assert!(book.verified_view().is_err());
                assert_eq!(book.timestamp(), Some("1788858917001"));
            }
            let expected = price_change_hash_for_asset(&deltas[2], &root.asset_id).unwrap();
            assert!(matches!(
                book.apply_price_change_checked(&deltas[2]),
                ApplyOutcome::Applied { verified: true, .. }
            ));
            assert_eq!(book.timestamp(), Some("1788858917002"));
            assert_eq!(book.calculate_hash().unwrap(), expected);
            assert_eq!(book.recovery_token(), token);
            assert_eq!(book.counters().hash_verifications_failed, 0);
            assert!(book.provisional_ws_prefixes.is_empty());
            assert_eq!(book.verified_ws_hash_chain.len(), 1);
            assert!(book
                .verified_ws_hash_chain
                .iter()
                .all(|entry| entry.timestamp == deltas[2].timestamp
                    && entry.hash == expected
                    && entry.proof_created_at_ms.is_none()
                    && entry.valid_until_ms.is_none()));
        }
    }

    #[test]
    fn pending_successor_exclusions_retain_old_paths_without_partial_commit() {
        let (roots, deltas) = captured_pending_successor_inputs();
        let mut pending = OrderBook::from_book_snapshot(&roots[0]);
        for delta in &deltas[..2] {
            let _ = pending.apply_price_change_checked(delta);
        }
        let old_hash = pending.calculate_hash().unwrap();
        for mode in [
            "bad_hash",
            "missing_hash",
            "conflicting_hash",
            "same_time",
            "older",
            "opaque",
            "wrong_market",
            "wrong_asset",
            "dirty",
            "resyncing",
        ] {
            let mut book = pending.clone();
            let mut delta = deltas[2].clone();
            match mode {
                "bad_hash" => delta
                    .price_changes
                    .iter_mut()
                    .filter(|c| c.asset_id == roots[0].asset_id)
                    .for_each(|c| c.hash = Some("bad".into())),
                "missing_hash" => delta
                    .price_changes
                    .iter_mut()
                    .filter(|c| c.asset_id == roots[0].asset_id)
                    .for_each(|c| c.hash = None),
                "conflicting_hash" => {
                    let mut extra = delta
                        .price_changes
                        .iter()
                        .find(|c| c.asset_id == roots[0].asset_id)
                        .unwrap()
                        .clone();
                    extra.hash = Some("conflict".into());
                    delta.price_changes.push(extra);
                }
                "same_time" => delta.timestamp = deltas[1].timestamp.clone(),
                "older" => delta.timestamp = "1788858917000".into(),
                "opaque" => delta.timestamp = "opaque".into(),
                "wrong_market" => delta.market = "other".into(),
                "wrong_asset" => delta
                    .price_changes
                    .iter_mut()
                    .for_each(|c| c.asset_id = "other".into()),
                "dirty" => book.mark_dirty(DirtyReason::ExternalMark),
                "resyncing" => {
                    book.mark_dirty(DirtyReason::ExternalMark);
                    book.begin_resync(deltas[1].timestamp.clone()).unwrap();
                }
                _ => unreachable!(),
            }
            assert!(
                !matches!(
                    book.apply_price_change_checked(&delta),
                    ApplyOutcome::Applied { verified: true, .. }
                ),
                "{mode}"
            );
            assert_eq!(
                book.calculate_hash().unwrap(),
                old_hash,
                "failed probe leaked levels/metadata: {mode}"
            );
            assert_eq!(book.timestamp(), Some(deltas[1].timestamp.as_str()));
        }
        let mut recovery_replay = pending.clone();
        assert!(
            !matches!(
                recovery_replay.apply_price_change_checked_inner(&deltas[2], false),
                ApplyOutcome::Applied { verified: true, .. }
            ),
            "resync replay must not use the live Pending successor exception"
        );
        assert_eq!(recovery_replay.calculate_hash().unwrap(), old_hash);
        let hash = price_change_hash_for_asset(&deltas[2], &roots[0].asset_id).unwrap();
        for mode in [
            "queue",
            "watermark",
            "observed_hash",
            "floor_proof",
            "hard_invalid",
            "transport_gap",
            "tick",
        ] {
            let mut book = pending.clone();
            match mode {
                "queue" => book
                    .resync_events
                    .push_back(BufferedResyncEvent::PriceChange(deltas[1].clone())),
                "watermark" => book.resync_observed_watermark = Some("1788858917999".into()),
                "observed_hash" => book.resync_observed_hash = Some("floor".into()),
                "floor_proof" => book.resync_floor_requires_proof = true,
                "hard_invalid" => book.resync_replay_proof_invalidated = true,
                "transport_gap" => book.transport_gap_floor = Some("1788858917999".into()),
                "tick" => {
                    book.resync_tick_size_fence = Some(ResyncTickSizeFence {
                        timestamp: deltas[1].timestamp.clone(),
                        expected: price("0.001"),
                        order_ambiguous: false,
                    })
                }
                _ => unreachable!(),
            }
            let before = book.clone();
            assert!(
                book.verified_pending_successor(&deltas[2], hash).is_none(),
                "hidden recovery state: {mode}"
            );
            assert_eq!(book, before, "probe changed original state: {mode}");
        }
    }

    #[test]
    fn pending_successor_preserves_normal_settle_with_last_trade_candidates() {
        let (roots, deltas) = captured_pending_successor_inputs();
        let mut book = OrderBook::from_book_snapshot(&roots[0]);
        for delta in &deltas[..2] {
            let _ = book.apply_price_change_checked(delta);
        }
        let alternate = price("0.123").into();
        let prior_hash = book
            .calculate_hash_with_last_trade_price(alternate)
            .unwrap();
        assert_ne!(book.calculate_hash().unwrap(), prior_hash);
        book.pending_last_trade_candidates.push(alternate);
        if let SyncState::Pending { expected_hash, .. } = &mut book.sync_state {
            *expected_hash = prior_hash;
        }
        let mut expected = book.clone();
        assert!(matches!(
            expected.finalize_pending_batch(),
            BatchFinalizeOutcome::Verified { .. }
        ));
        let mut delta = deltas[2].clone();
        let mut authority = expected.clone();
        apply_unchecked(&mut authority, &delta);
        let next_hash = authority.calculate_hash().unwrap();
        for change in delta
            .price_changes
            .iter_mut()
            .filter(|c| c.asset_id == roots[0].asset_id)
        {
            change.hash = Some(next_hash.clone());
        }
        assert!(
            book.verified_pending_successor(&delta, &next_hash)
                .is_none(),
            "the old LTP-authorized batch has priority"
        );
        let _ = expected.apply_price_change_checked(&delta);
        assert!(matches!(
            book.apply_price_change_checked(&delta),
            ApplyOutcome::Applied { verified: true, .. }
        ));
        assert!(book.reference_replay_equivalent(&expected));
        assert_eq!(
            book.counters().hash_verifications_succeeded,
            expected.counters().hash_verifications_succeeded
        );
    }

    #[test]
    fn verified_increment_keeps_synced_state() {
        let snapshot = signed_snapshot(
            "100",
            vec![level("0.3", "10"), level("0.2", "20")],
            vec![level("0.7", "30"), level("0.8", "40")],
        );
        let mut book = OrderBook::from_book_snapshot(&snapshot);
        let mut event = change("110", "0.4", "11", Side::Buy, None);
        let mut candidate = book.clone();
        apply_unchecked(&mut candidate, &event);
        event.price_changes[0].hash = Some(candidate.calculate_hash().unwrap());

        assert_eq!(
            book.apply_price_change_checked(&event),
            ApplyOutcome::Applied {
                levels: 1,
                verified: true
            }
        );
        assert!(book.sync_state().is_synced());
        assert_eq!(book.best_bid(), Some(level("0.4", "11")));
    }

    #[test]
    fn multi_event_batch_stays_pending_until_boundary_then_syncs() {
        let snapshot = signed_snapshot(
            "100",
            vec![level("0.3", "10"), level("0.2", "20")],
            vec![level("0.7", "30"), level("0.8", "40")],
        );
        let mut book = OrderBook::from_book_snapshot(&snapshot);
        let mut authority = book.clone();
        let mut first = change("110", "0.4", "11", Side::Buy, None);
        let mut second = change("110", "0.6", "31", Side::Sell, None);
        apply_unchecked(&mut authority, &first);
        apply_unchecked(&mut authority, &second);
        let batch_hash = authority.calculate_hash().unwrap();
        first.price_changes[0].hash = Some(batch_hash.clone());
        second.price_changes[0].hash = Some(batch_hash);

        assert_eq!(
            book.apply_price_change_checked(&first),
            ApplyOutcome::Applied {
                levels: 1,
                verified: false
            }
        );
        assert!(matches!(
            book.sync_state(),
            SyncState::Pending { timestamp, .. } if timestamp == "110"
        ));
        assert!(book.verified_view().is_err());
        assert_eq!(book.counters().hash_verifications_failed, 0);

        assert_eq!(
            book.apply_price_change_checked(&second),
            ApplyOutcome::Applied {
                levels: 1,
                verified: false
            }
        );
        assert_eq!(book.sync_state().kind(), SyncStateKind::Pending);

        let mut next = change("120", "0.5", "12", Side::Buy, None);
        apply_unchecked(&mut authority, &next);
        next.price_changes[0].hash = Some(authority.calculate_hash().unwrap());
        assert_eq!(
            book.apply_price_change_checked(&next),
            ApplyOutcome::Applied {
                levels: 1,
                verified: true
            }
        );
        assert!(book.sync_state().is_synced());
        assert_eq!(book.counters().hash_verifications_failed, 0);
        assert_eq!(book.counters().pending_batch_events, 2);
    }

    #[test]
    fn missing_delta_is_reported_only_when_batch_boundary_is_crossed() {
        let snapshot = signed_snapshot(
            "100",
            vec![level("0.3", "10"), level("0.2", "20")],
            vec![level("0.7", "30"), level("0.8", "40")],
        );
        let mut mirror = OrderBook::from_book_snapshot(&snapshot);
        let mut authority = mirror.clone();
        let dropped = change("110", "0.4", "11", Side::Buy, None);
        let mut received = change("110", "0.6", "31", Side::Sell, None);
        apply_unchecked(&mut authority, &dropped);
        apply_unchecked(&mut authority, &received);
        received.price_changes[0].hash = Some(authority.calculate_hash().unwrap());

        assert_eq!(
            mirror.apply_price_change_checked(&received),
            ApplyOutcome::Applied {
                levels: 1,
                verified: false
            }
        );
        assert_eq!(mirror.sync_state().kind(), SyncStateKind::Pending);
        assert_eq!(mirror.counters().hash_verifications_failed, 0);

        let mut next = change("120", "0.5", "12", Side::Buy, None);
        apply_unchecked(&mut authority, &next);
        next.price_changes[0].hash = Some(authority.calculate_hash().unwrap());
        assert_eq!(
            mirror.apply_price_change_checked(&next),
            ApplyOutcome::Rejected {
                reason: ApplyRejection::NotSynced {
                    current: SyncStateKind::Dirty
                }
            }
        );
        assert!(matches!(
            mirror.sync_state(),
            SyncState::Dirty {
                reason: DirtyReason::HashMismatch { .. },
                ..
            }
        ));
        assert_eq!(mirror.counters().hash_verifications_failed, 1);
        assert_ne!(mirror.best_bid(), Some(level("0.5", "12")));
        assert_eq!(mirror.resync_observed_watermark(), Some("120"));
    }

    #[test]
    fn explicit_flush_finalizes_last_multi_event_batch() {
        let snapshot = signed_snapshot(
            "100",
            vec![level("0.3", "10"), level("0.2", "20")],
            vec![level("0.7", "30"), level("0.8", "40")],
        );
        let mut book = OrderBook::from_book_snapshot(&snapshot);
        let mut authority = book.clone();
        let mut first = change("110", "0.4", "11", Side::Buy, None);
        let mut second = change("110", "0.6", "31", Side::Sell, None);
        apply_unchecked(&mut authority, &first);
        apply_unchecked(&mut authority, &second);
        let batch_hash = authority.calculate_hash().unwrap();
        first.price_changes[0].hash = Some(batch_hash.clone());
        second.price_changes[0].hash = Some(batch_hash.clone());

        let _ = book.apply_price_change_checked(&first);
        let _ = book.apply_price_change_checked(&second);
        assert_eq!(book.sync_state().kind(), SyncStateKind::Pending);

        assert_eq!(
            book.finalize_pending_batch(),
            BatchFinalizeOutcome::Verified { hash: batch_hash }
        );
        assert!(book.sync_state().is_synced());
        assert_eq!(book.counters().pending_batch_flushes, 1);
        assert_eq!(
            book.finalize_pending_batch(),
            BatchFinalizeOutcome::NoPending
        );
        assert_eq!(book.counters().pending_batch_flushes, 1);
    }

    #[test]
    fn verified_batch_promotes_calculated_intra_batch_prefixes_in_arrival_order() {
        let snapshot = signed_snapshot(
            "100",
            vec![level("0.3", "10"), level("0.2", "20")],
            vec![level("0.7", "30"), level("0.8", "40")],
        );
        let mut book = OrderBook::from_book_snapshot(&snapshot);
        let mut authority = book.clone();
        let mut first = change("110", "0.4", "11", Side::Buy, None);
        let mut second = change("110", "0.6", "31", Side::Sell, None);
        let mut third = change("110", "0.5", "12", Side::Buy, None);

        apply_unchecked(&mut authority, &first);
        let first_prefix_hash = authority.calculate_hash().unwrap();
        apply_unchecked(&mut authority, &second);
        let second_prefix_hash = authority.calculate_hash().unwrap();
        apply_unchecked(&mut authority, &third);
        let final_hash = authority.calculate_hash().unwrap();
        for event in [&mut first, &mut second, &mut third] {
            event.price_changes[0].hash = Some(final_hash.clone());
        }

        for event in [&first, &second, &third] {
            assert_eq!(
                book.apply_price_change_checked(event),
                ApplyOutcome::Applied {
                    levels: 1,
                    verified: false,
                }
            );
        }
        assert_eq!(
            book.finalize_pending_batch(),
            BatchFinalizeOutcome::Verified {
                hash: final_hash.clone(),
            }
        );
        let chain = book.verified_ws_hash_chain();
        assert_eq!(
            chain
                .iter()
                .map(|entry| entry.hash.as_str())
                .collect::<Vec<_>>(),
            vec![
                first_prefix_hash.as_str(),
                second_prefix_hash.as_str(),
                final_hash.as_str(),
            ]
        );
        let first_created_at = chain[0].proof_created_at_ms.unwrap();
        let first_valid_until = chain[0].valid_until_ms.unwrap();
        assert_eq!(
            first_valid_until - first_created_at,
            INTRA_BATCH_PREFIX_PROOF_TTL_MS
        );
        assert!(chain[1].proof_created_at_ms.is_some());
        assert!(chain[1].valid_until_ms.is_some());
        assert_eq!(chain[2].proof_created_at_ms, None);
        assert_eq!(chain[2].valid_until_ms, None);
        assert!(book.rest_hash_is_prior_verified_ws_state("110", &first_prefix_hash, &final_hash,));
        assert!(book.rest_hash_is_prior_verified_ws_state("110", &second_prefix_hash, &final_hash,));
        assert!(book.rest_hash_is_prior_verified_ws_state_at(
            "110",
            &first_prefix_hash,
            &final_hash,
            first_valid_until - 1,
        ));
        assert!(!book.rest_hash_is_prior_verified_ws_state_at(
            "110",
            &first_prefix_hash,
            &final_hash,
            first_valid_until,
        ));
    }

    #[test]
    fn failed_batch_discards_provisional_prefixes_without_authorizing_rest() {
        let snapshot = signed_snapshot(
            "100",
            vec![level("0.3", "10"), level("0.2", "20")],
            vec![level("0.7", "30"), level("0.8", "40")],
        );
        let mut book = OrderBook::from_book_snapshot(&snapshot);
        let mut authority = book.clone();
        let mut received = change("110", "0.4", "11", Side::Buy, None);
        let dropped = change("110", "0.6", "31", Side::Sell, None);
        apply_unchecked(&mut authority, &received);
        let provisional_hash = authority.calculate_hash().unwrap();
        apply_unchecked(&mut authority, &dropped);
        let unreachable_final_hash = authority.calculate_hash().unwrap();
        received.price_changes[0].hash = Some(unreachable_final_hash.clone());

        assert!(matches!(
            book.apply_price_change_checked(&received),
            ApplyOutcome::Applied {
                verified: false,
                ..
            }
        ));
        assert!(matches!(
            book.finalize_pending_batch(),
            BatchFinalizeOutcome::Failed {
                reason: DirtyReason::HashMismatch { .. }
            }
        ));
        assert!(book.provisional_ws_prefixes.is_empty());
        assert!(book.verified_ws_hash_chain().is_empty());
        assert!(!book.rest_hash_is_prior_verified_ws_state(
            "110",
            &provisional_hash,
            &unreachable_final_hash,
        ));
    }

    #[test]
    fn delayed_batch_finalization_never_renews_an_expired_prefix() {
        let snapshot = signed_snapshot(
            "100",
            vec![level("0.3", "10"), level("0.2", "20")],
            vec![level("0.7", "30"), level("0.8", "40")],
        );
        let mut book = OrderBook::from_book_snapshot(&snapshot);
        let mut authority = book.clone();
        let mut first = change("110", "0.4", "11", Side::Buy, None);
        let mut second = change("110", "0.6", "31", Side::Sell, None);
        apply_unchecked(&mut authority, &first);
        let prefix_hash = authority.calculate_hash().unwrap();
        apply_unchecked(&mut authority, &second);
        let final_hash = authority.calculate_hash().unwrap();
        first.price_changes[0].hash = Some(final_hash.clone());
        second.price_changes[0].hash = Some(final_hash.clone());

        let _ = book.apply_price_change_checked(&first);
        let _ = book.apply_price_change_checked(&second);
        assert!(!book.provisional_ws_prefixes.is_empty());
        let expired_at_ms = unix_timestamp_ms();
        for prefix in &mut book.provisional_ws_prefixes {
            prefix.proof_created_at_ms =
                expired_at_ms.saturating_sub(INTRA_BATCH_PREFIX_PROOF_TTL_MS);
            prefix.valid_until_ms = expired_at_ms;
        }

        assert_eq!(
            book.finalize_pending_batch(),
            BatchFinalizeOutcome::Verified {
                hash: final_hash.clone(),
            }
        );
        assert_eq!(
            book.verified_ws_hash_chain()
                .iter()
                .map(|entry| entry.hash.as_str())
                .collect::<Vec<_>>(),
            vec![final_hash.as_str()]
        );
        assert!(!book.rest_hash_is_prior_verified_ws_state_at(
            "110",
            &prefix_hash,
            &final_hash,
            expired_at_ms,
        ));
    }

    #[test]
    fn adjacent_duplicate_prefix_keeps_earliest_deadline_and_strong_proof_upgrades_it() {
        let snapshot = signed_snapshot("100", vec![level("0.3", "10")], vec![level("0.7", "30")]);
        let mut book = OrderBook::from_book_snapshot(&snapshot);
        let hash = "1111111111111111111111111111111111111111";
        book.append_verified_ws_hash("110", hash, Some(100), Some(5_100));
        book.append_verified_ws_hash("110", hash, Some(200), Some(5_200));

        assert_eq!(book.verified_ws_hash_chain().len(), 1);
        assert_eq!(
            book.verified_ws_hash_chain()[0].proof_created_at_ms,
            Some(100)
        );
        assert_eq!(book.verified_ws_hash_chain()[0].valid_until_ms, Some(5_100));

        book.append_verified_ws_hash("110", hash, None, None);
        assert_eq!(book.verified_ws_hash_chain().len(), 1);
        assert_eq!(book.verified_ws_hash_chain()[0].proof_created_at_ms, None);
        assert_eq!(book.verified_ws_hash_chain()[0].valid_until_ms, None);
    }

    #[test]
    fn provisional_prefixes_clear_on_missing_hash_snapshot_disconnect_and_invalidation() {
        let snapshot = signed_snapshot(
            "100",
            vec![level("0.3", "10"), level("0.2", "20")],
            vec![level("0.7", "30"), level("0.8", "40")],
        );
        let mut pending = OrderBook::from_book_snapshot(&snapshot);
        let mut authority = pending.clone();
        let mut first = change("110", "0.4", "11", Side::Buy, None);
        let mut second = change("110", "0.6", "31", Side::Sell, None);
        apply_unchecked(&mut authority, &first);
        apply_unchecked(&mut authority, &second);
        let final_hash = authority.calculate_hash().unwrap();
        first.price_changes[0].hash = Some(final_hash.clone());
        second.price_changes[0].hash = Some(final_hash);
        let _ = pending.apply_price_change_checked(&first);
        let _ = pending.apply_price_change_checked(&second);
        assert!(!pending.provisional_ws_prefixes.is_empty());

        let mut missing_hash = pending.clone();
        let _ =
            missing_hash.apply_price_change_checked(&change("110", "0.5", "12", Side::Buy, None));
        assert!(missing_hash.provisional_ws_prefixes.is_empty());
        assert!(matches!(missing_hash.sync_state(), SyncState::Dirty { .. }));

        let mut disconnected = pending.clone();
        disconnected.mark_dirty(DirtyReason::Disconnected);
        assert!(disconnected.provisional_ws_prefixes.is_empty());
        assert!(disconnected.verified_ws_hash_chain().is_empty());

        let mut invalidated = pending.clone();
        invalidated.invalidate_resync_replay_proof();
        assert!(invalidated.provisional_ws_prefixes.is_empty());
        assert!(invalidated.verified_ws_hash_chain().is_empty());

        let replacement =
            signed_snapshot("120", vec![level("0.5", "50")], vec![level("0.6", "60")]);
        assert!(matches!(
            pending.apply_book_snapshot_checked(&replacement),
            ApplyOutcome::Applied { verified: true, .. }
        ));
        assert!(pending.provisional_ws_prefixes.is_empty());
        assert!(pending.verified_ws_hash_chain().is_empty());
    }

    #[test]
    fn intra_batch_prefixes_use_only_the_final_selected_last_trade_wire_value() {
        let mut initial =
            signed_snapshot("100", vec![level("0.3", "10")], vec![level("0.7", "30")]);
        initial.last_trade_price = Some(price("0.160").into());
        initial.hash = generate_orderbook_summary_hash(&initial).unwrap();
        let mut book = OrderBook::from_book_snapshot(&initial);
        let mut authority = book.clone();
        let mut first = PriceChangeEvent {
            market: "market-a".to_owned(),
            price_changes: vec![
                PriceChange {
                    asset_id: "asset-a".to_owned(),
                    price: price("0.4"),
                    size: size("11"),
                    side: Side::Buy,
                    hash: None,
                    best_bid: None,
                    best_ask: None,
                },
                PriceChange {
                    asset_id: "asset-b".to_owned(),
                    price: price("0.83"),
                    size: size("11"),
                    side: Side::Sell,
                    hash: Some("sibling-hash".to_owned()),
                    best_bid: None,
                    best_ask: None,
                },
            ],
            timestamp: "110".to_owned(),
        };
        let mut second = change("110", "0.6", "31", Side::Sell, None);

        apply_unchecked(&mut authority, &first);
        let initial_metadata_prefix = authority.calculate_hash().unwrap();
        authority.last_trade_price = Some(price("0.830").into());
        let selected_metadata_prefix = authority.calculate_hash().unwrap();
        apply_unchecked(&mut authority, &second);
        let final_hash = authority.calculate_hash().unwrap();
        first.price_changes[0].hash = Some(final_hash.clone());
        second.price_changes[0].hash = Some(final_hash.clone());

        let _ = book.apply_price_change_checked(&first);
        let _ = book.apply_price_change_checked(&second);
        assert_eq!(
            book.finalize_pending_batch(),
            BatchFinalizeOutcome::Verified {
                hash: final_hash.clone(),
            }
        );
        let chain = book.verified_ws_hash_chain();
        assert_eq!(
            chain
                .iter()
                .map(|entry| entry.hash.as_str())
                .collect::<Vec<_>>(),
            vec![selected_metadata_prefix.as_str(), final_hash.as_str()]
        );
        assert!(chain[0].proof_created_at_ms.is_some());
        assert!(chain[0].valid_until_ms.is_some());
        assert_eq!(chain[1].proof_created_at_ms, None);
        assert_eq!(chain[1].valid_until_ms, None);
        assert!(book.rest_hash_is_prior_verified_ws_state(
            "110",
            &selected_metadata_prefix,
            &final_hash,
        ));
        assert!(!book.rest_hash_is_prior_verified_ws_state(
            "110",
            &initial_metadata_prefix,
            &final_hash,
        ));
        assert!(book
            .last_trade_price_wire()
            .is_some_and(|value| value.wire_eq(price("0.830").into())));
    }

    #[test]
    fn changed_hash_disambiguates_distinct_batches_with_same_timestamp() {
        let snapshot = signed_snapshot(
            "100",
            vec![level("0.3", "10"), level("0.2", "20")],
            vec![level("0.7", "30"), level("0.8", "40")],
        );
        let mut book = OrderBook::from_book_snapshot(&snapshot);
        let mut authority = book.clone();
        let mut first = change("110", "0.4", "11", Side::Buy, None);
        let mut second = change("110", "0.6", "31", Side::Sell, None);
        apply_unchecked(&mut authority, &first);
        apply_unchecked(&mut authority, &second);
        let first_batch_hash = authority.calculate_hash().unwrap();
        first.price_changes[0].hash = Some(first_batch_hash.clone());
        second.price_changes[0].hash = Some(first_batch_hash);
        let mut next_batch = change("110", "0.5", "12", Side::Buy, None);
        apply_unchecked(&mut authority, &next_batch);
        next_batch.price_changes[0].hash = Some(authority.calculate_hash().unwrap());

        let _ = book.apply_price_change_checked(&first);
        let _ = book.apply_price_change_checked(&second);
        assert_eq!(book.sync_state().kind(), SyncStateKind::Pending);
        assert_eq!(
            book.apply_price_change_checked(&next_batch),
            ApplyOutcome::Applied {
                levels: 1,
                verified: true
            }
        );
        assert!(book.sync_state().is_synced());
        assert_eq!(book.counters().hash_verifications_failed, 0);
        assert_eq!(book.counters().rejected_events, 0);
    }

    #[test]
    fn rejected_live_snapshot_retains_recovery_floor_in_every_unsafe_state() {
        let initial = signed_snapshot("300", vec![level("0.3", "10")], vec![level("0.7", "20")]);
        let pending = signed_snapshot("310", vec![level("0.3", "11")], vec![level("0.7", "30")]);
        let newer = signed_snapshot("400", vec![level("0.3", "12")], vec![level("0.7", "40")]);
        for state in [
            SyncStateKind::Pending,
            SyncStateKind::Dirty,
            SyncStateKind::Resyncing,
        ] {
            let mut book = OrderBook::from_book_snapshot(&initial);
            let _ = book.apply_price_change_checked(&change(
                "310",
                "0.3",
                "11",
                Side::Buy,
                Some(&pending.hash),
            ));
            assert_eq!(book.sync_state().kind(), SyncStateKind::Pending);
            if state != SyncStateKind::Pending {
                assert!(matches!(
                    book.finalize_pending_batch(),
                    BatchFinalizeOutcome::Failed { .. }
                ));
            }
            if state == SyncStateKind::Resyncing {
                book.begin_resync("310").unwrap();
            }
            let before_hash = book.calculate_hash().unwrap();
            let before_token = book.recovery_token();
            assert!(matches!(
                book.apply_book_snapshot_checked(&newer),
                ApplyOutcome::Rejected { .. }
            ));
            assert_eq!(book.resync_observed_watermark(), Some("400"), "{state:?}");
            assert_ne!(book.recovery_token(), before_token);
            assert_eq!(book.calculate_hash().unwrap(), before_hash);
            if book.sync_state().kind() == SyncStateKind::Dirty {
                book.begin_resync("310").unwrap();
            }
            let _ = book.complete_resync(&pending).unwrap();
            assert!(book.verified_view().is_err(), "{state:?}");
            assert_eq!(book.timestamp(), Some("310"));
            assert_eq!(book.calculate_hash().unwrap(), before_hash);
            assert_eq!(book.resync_observed_watermark(), Some("400"));
            book.begin_resync("310").unwrap();
            // The observed full-book hash, not just its timestamp, is the floor.
            let conflicting = signed_snapshot("400", pending.bids.clone(), pending.asks.clone());
            let _ = book.complete_resync(&conflicting).unwrap();
            assert!(book.verified_view().is_err());
            assert_eq!(book.calculate_hash().unwrap(), before_hash);
            book.begin_resync("310").unwrap();
            assert!(matches!(
                book.complete_resync(&newer).unwrap(),
                ApplyOutcome::Applied { verified: true, .. }
            ));
            assert_eq!(book.calculate_hash().unwrap(), newer.hash);
        }
    }

    #[test]
    fn rejected_snapshot_observations_preserve_provable_buffer_and_ignore_unordered_inputs() {
        let initial = signed_snapshot("300", vec![level("0.3", "10")], vec![level("0.7", "20")]);
        let final_book = signed_snapshot("400", vec![level("0.3", "11")], vec![level("0.7", "30")]);
        for resyncing in [false, true] {
            for invalid in ["none", "asset", "market", "older", "opaque", "mixed-clock"] {
                let mut book = OrderBook::from_book_snapshot(&initial);
                book.mark_dirty(DirtyReason::ExternalMark);
                let _ = book.apply_price_change_checked(&change(
                    "400",
                    "0.3",
                    "11",
                    Side::Buy,
                    Some(&final_book.hash),
                ));
                let _ = book.apply_price_change_checked(&change(
                    "400",
                    "0.7",
                    "30",
                    Side::Sell,
                    Some(&final_book.hash),
                ));
                if resyncing {
                    book.begin_resync("300").unwrap();
                }
                let mut observed = final_book.clone();
                match invalid {
                    "none" => {}
                    "asset" => observed.asset_id = "foreign-asset".into(),
                    "market" => observed.market = "foreign-market".into(),
                    "older" => observed.timestamp = "350".into(),
                    "opaque" => observed.timestamp = "unknown".into(),
                    "mixed-clock" => observed.timestamp = "2026-10-27T00:00:00Z".into(),
                    _ => unreachable!(),
                }
                observed.hash = generate_orderbook_summary_hash(&observed).unwrap();
                let before = book.recovery_token();
                let _ = book.apply_book_snapshot_checked(&observed);
                assert_eq!(book.recovery_token(), before, "{invalid}");
                assert_eq!(book.resync_observed_watermark(), Some("400"));
                assert_eq!(book.resync_buffered_delta_count(), 2);
                if !resyncing {
                    book.begin_resync("300").unwrap();
                }
                assert!(
                    matches!(
                        book.complete_resync(&initial).unwrap(),
                        ApplyOutcome::Applied { verified: true, .. }
                    ),
                    "{invalid}"
                );
                assert_eq!(book.calculate_hash().unwrap(), final_book.hash);
                assert_eq!(book.resync_buffered_delta_count(), 0);
            }
        }
    }

    #[test]
    fn rejected_snapshot_hash_cannot_be_bypassed_by_an_earlier_buffer_cutoff() {
        let initial = signed_snapshot("300", vec![level("0.3", "10")], vec![level("0.7", "20")]);
        let prior = signed_snapshot("400", vec![level("0.3", "11")], vec![level("0.7", "20")]);
        let latest = signed_snapshot("400", vec![level("0.3", "12")], vec![level("0.7", "40")]);
        let mut book = OrderBook::from_book_snapshot(&initial);
        book.mark_dirty(DirtyReason::ExternalMark);
        book.begin_resync("300").unwrap();
        let _ = book.apply_price_change_checked(&change(
            "400",
            "0.3",
            "11",
            Side::Buy,
            Some(&prior.hash),
        ));
        let before = book.recovery_token();
        let _ = book.apply_book_snapshot_checked(&latest);
        assert_ne!(book.recovery_token(), before);
        assert_eq!(book.resync_buffered_delta_count(), 1);
        let _ = book.complete_resync(&prior).unwrap();
        assert!(book.verified_view().is_err());
        assert_eq!(book.calculate_hash().unwrap(), initial.hash);
        assert_eq!(book.resync_buffered_delta_count(), 1);
        book.begin_resync("300").unwrap();
        assert!(matches!(
            book.complete_resync(&latest).unwrap(),
            ApplyOutcome::Applied { verified: true, .. }
        ));
        assert_eq!(book.calculate_hash().unwrap(), latest.hash);
    }

    #[test]
    fn snapshot_and_tick_paths_finalize_pending_batch_before_applying() {
        let replacement =
            signed_snapshot("120", vec![level("0.5", "50")], vec![level("0.6", "60")]);
        let mut snapshot_book = complete_pending_batch();
        assert!(matches!(
            snapshot_book.apply_book_snapshot_checked(&replacement),
            ApplyOutcome::Applied { verified: true, .. }
        ));
        assert!(snapshot_book.sync_state().is_synced());
        assert_eq!(snapshot_book.counters().pending_batch_flushes, 1);

        let mut tick_book = complete_pending_batch();
        let tick = TickSizeChangeEvent {
            asset_id: "asset-a".to_owned(),
            market: "market-a".to_owned(),
            old_tick_size: price("0.01"),
            new_tick_size: price("0.001"),
            timestamp: "120".to_owned(),
        };
        assert!(tick_book.apply_tick_size_change(&tick));
        assert!(matches!(
            tick_book.sync_state(),
            SyncState::Dirty {
                reason: DirtyReason::MissingHash,
                ..
            }
        ));
        assert_eq!(tick_book.counters().pending_batch_flushes, 1);
    }

    #[test]
    fn tick_size_recovery_requires_verified_metadata_without_advancing_depth_time() {
        let initial = signed_snapshot("100", vec![level("0.3", "10")], vec![level("0.7", "30")]);
        let mut book = OrderBook::from_book_snapshot(&initial);
        let tick = TickSizeChangeEvent {
            asset_id: "asset-a".to_owned(),
            market: "market-a".to_owned(),
            old_tick_size: price("0.01"),
            new_tick_size: price("0.001"),
            timestamp: "150".to_owned(),
        };

        assert!(book.apply_tick_size_change(&tick));
        assert_eq!(book.timestamp(), Some("100"));
        assert_eq!(book.tick_size(), Some(price("0.001")));
        assert_eq!(
            book.resync_tick_size_fence,
            Some(ResyncTickSizeFence {
                timestamp: "150".to_owned(),
                expected: price("0.001"),
                order_ambiguous: false,
            })
        );
        assert!(book.verified_view().is_err());

        let mut older_same_value = initial.clone();
        older_same_value.tick_size = price("0.001");
        older_same_value.hash = generate_orderbook_summary_hash(&older_same_value).unwrap();
        book.begin_resync("100").unwrap();
        assert!(matches!(
            book.complete_resync(&older_same_value),
            Ok(ApplyOutcome::Applied {
                verified: false,
                ..
            })
        ));
        assert!(matches!(
            book.sync_state(),
            SyncState::Dirty {
                reason: DirtyReason::UncoveredResyncTickSize {
                    fence_timestamp,
                    expected,
                    snapshot_timestamp,
                    snapshot,
                },
                ..
            } if fence_timestamp == "150"
                && *expected == price("0.001")
                && snapshot_timestamp == "100"
                && *snapshot == price("0.001")
        ));
        assert_eq!(book.timestamp(), Some("100"));

        let mut stale_metadata = initial.clone();
        stale_metadata.timestamp = "150".to_owned();
        stale_metadata.hash = generate_orderbook_summary_hash(&stale_metadata).unwrap();
        book.begin_resync("100").unwrap();
        assert_eq!(
            book.complete_resync(&stale_metadata),
            Ok(ApplyOutcome::Applied {
                levels: 2,
                verified: false
            })
        );
        assert!(matches!(
            book.sync_state(),
            SyncState::Dirty {
                reason: DirtyReason::UncoveredResyncTickSize {
                    fence_timestamp,
                    expected,
                    snapshot_timestamp,
                    snapshot,
                },
                ..
            } if fence_timestamp == "150"
                && *expected == price("0.001")
                && snapshot_timestamp == "150"
                && *snapshot == price("0.01")
        ));
        assert!(book.resync_tick_size_fence.is_some());
        assert_eq!(book.timestamp(), Some("100"));

        let mut different_wire = stale_metadata.clone();
        different_wire.tick_size = price("0.0010");
        different_wire.hash = generate_orderbook_summary_hash(&different_wire).unwrap();
        book.begin_resync("150").unwrap();
        assert_eq!(
            book.complete_resync(&different_wire),
            Ok(ApplyOutcome::Applied {
                levels: 2,
                verified: false
            })
        );
        assert!(matches!(
            book.sync_state(),
            SyncState::Dirty {
                reason: DirtyReason::UncoveredResyncTickSize {
                    expected, snapshot, ..
                },
                ..
            } if expected.wire_eq(price("0.001"))
                && snapshot.wire_eq(price("0.0010"))
                && !snapshot.wire_eq(*expected)
        ));
        assert!(book.resync_tick_size_fence.is_some());
        assert_eq!(book.timestamp(), Some("100"));

        let mut caught_up = stale_metadata;
        caught_up.tick_size = price("0.001");
        caught_up.hash = generate_orderbook_summary_hash(&caught_up).unwrap();
        book.begin_resync("150").unwrap();
        assert!(matches!(
            book.complete_resync(&caught_up),
            Ok(ApplyOutcome::Applied { verified: true, .. })
        ));
        assert!(book.sync_state().is_synced());
        assert_eq!(book.timestamp(), Some("150"));
        assert_eq!(book.tick_size(), Some(price("0.001")));
        assert_eq!(book.resync_tick_size_fence, None);
        assert_eq!(book.calculate_hash().unwrap(), caught_up.hash);
    }

    #[test]
    fn stale_live_tick_is_rejected_before_it_can_replace_the_recovery_fence() {
        let snapshot = signed_snapshot("200", vec![level("0.3", "10")], vec![level("0.7", "30")]);
        let mut book = OrderBook::from_book_snapshot(&snapshot);

        assert!(!book.apply_tick_size_change(&TickSizeChangeEvent {
            asset_id: "asset-a".to_owned(),
            market: "market-a".to_owned(),
            old_tick_size: price("0.01"),
            new_tick_size: price("0.001"),
            timestamp: "150".to_owned(),
        }));
        assert_eq!(book.timestamp(), Some("200"));
        assert_eq!(book.tick_size(), Some(price("0.01")));
        assert_eq!(book.resync_tick_size_fence, None);
        assert!(matches!(
            book.sync_state(),
            SyncState::Dirty {
                reason: DirtyReason::StaleEvent {
                    current_timestamp,
                    event_timestamp,
                },
                ..
            } if current_timestamp == "200" && event_timestamp == "150"
        ));
    }

    #[test]
    fn strictly_newer_verified_snapshot_can_supersede_tick_fence_value() {
        let initial = signed_snapshot("100", vec![level("0.3", "10")], vec![level("0.7", "30")]);
        let mut book = OrderBook::from_book_snapshot(&initial);
        assert!(book.apply_tick_size_change(&TickSizeChangeEvent {
            asset_id: "asset-a".to_owned(),
            market: "market-a".to_owned(),
            old_tick_size: price("0.01"),
            new_tick_size: price("0.001"),
            timestamp: "200".to_owned(),
        }));

        let mut newer_authority = initial;
        newer_authority.timestamp = "300".to_owned();
        newer_authority.hash = generate_orderbook_summary_hash(&newer_authority).unwrap();
        book.begin_resync("100").unwrap();
        assert!(matches!(
            book.complete_resync(&newer_authority),
            Ok(ApplyOutcome::Applied { verified: true, .. })
        ));
        assert!(book.sync_state().is_synced());
        assert_eq!(book.tick_size(), Some(price("0.01")));
        assert_eq!(book.resync_tick_size_fence, None);
    }

    #[test]
    fn websocket_snapshot_without_tick_metadata_cannot_bypass_recovery_fence() {
        let initial = signed_snapshot("100", vec![level("0.3", "10")], vec![level("0.7", "30")]);
        let mut stale = initial.clone();
        stale.timestamp = "150".to_owned();
        stale.hash = generate_orderbook_summary_hash(&stale).unwrap();
        let websocket = BookEvent {
            asset_id: stale.asset_id.clone(),
            market: stale.market.clone(),
            bids: stale.bids.clone(),
            asks: stale.asks.clone(),
            timestamp: stale.timestamp.clone(),
            hash: Some(stale.hash),
            min_order_size: Some(stale.min_order_size),
            tick_size: None,
            neg_risk: Some(stale.neg_risk),
            last_trade_price: stale.last_trade_price,
        };
        let mut book = OrderBook::from_book_snapshot(&initial);
        book.mark_dirty(DirtyReason::Disconnected);
        book.begin_resync("100").unwrap();
        assert!(!book.apply_tick_size_change(&TickSizeChangeEvent {
            asset_id: "asset-a".to_owned(),
            market: "market-a".to_owned(),
            old_tick_size: price("0.01"),
            new_tick_size: price("0.001"),
            timestamp: "150".to_owned(),
        }));

        assert!(matches!(
            book.complete_resync(&websocket),
            Ok(ApplyOutcome::Applied {
                verified: false,
                ..
            })
        ));
        assert!(matches!(
            book.sync_state(),
            SyncState::Dirty {
                reason: DirtyReason::UncoveredResyncTickSize { .. },
                ..
            }
        ));
        assert!(book.resync_tick_size_fence.is_some());
        assert!(book.verified_view().is_err());
    }

    #[test]
    fn tick_fence_uses_timestamp_order_and_fails_closed_when_incomparable() {
        let initial = signed_snapshot("100", vec![level("0.3", "10")], vec![level("0.7", "30")]);
        let mut book = OrderBook::from_book_snapshot(&initial);
        assert!(book.apply_tick_size_change(&TickSizeChangeEvent {
            asset_id: "asset-a".to_owned(),
            market: "market-a".to_owned(),
            old_tick_size: price("0.01"),
            new_tick_size: price("0.001"),
            timestamp: "300".to_owned(),
        }));
        assert!(!book.apply_tick_size_change(&TickSizeChangeEvent {
            asset_id: "asset-a".to_owned(),
            market: "market-a".to_owned(),
            old_tick_size: price("0.001"),
            new_tick_size: price("0.0001"),
            timestamp: "300".to_owned(),
        }));
        assert!(!book.apply_tick_size_change(&TickSizeChangeEvent {
            asset_id: "asset-a".to_owned(),
            market: "market-a".to_owned(),
            old_tick_size: price("0.0001"),
            new_tick_size: price("0.01"),
            timestamp: "200".to_owned(),
        }));
        assert_eq!(
            book.resync_tick_size_fence.as_ref().map(|fence| (
                fence.timestamp.as_str(),
                fence.expected,
                fence.order_ambiguous,
            )),
            Some(("300", price("0.0001"), false))
        );

        assert!(!book.apply_tick_size_change(&TickSizeChangeEvent {
            asset_id: "asset-a".to_owned(),
            market: "market-a".to_owned(),
            old_tick_size: price("0.0001"),
            new_tick_size: price("0.00001"),
            timestamp: "opaque-tick".to_owned(),
        }));
        assert!(book
            .resync_tick_size_fence
            .as_ref()
            .is_some_and(|fence| fence.order_ambiguous));
        let mut snapshot = initial;
        snapshot.timestamp = "400".to_owned();
        snapshot.tick_size = price("0.00001");
        snapshot.hash = generate_orderbook_summary_hash(&snapshot).unwrap();
        book.begin_resync("100").unwrap();
        assert!(matches!(
            book.complete_resync(&snapshot),
            Ok(ApplyOutcome::Applied {
                verified: false,
                ..
            })
        ));
        assert!(book.verified_view().is_err());
        assert!(book.resync_tick_size_fence.is_some());
    }

    #[test]
    fn pending_tick_failure_retains_fence_until_snapshot_proves_final_batch() {
        let initial = signed_snapshot("100", vec![level("0.3", "10")], vec![level("0.7", "30")]);
        let mut final_state = initial.clone();
        final_state.timestamp = "120".to_owned();
        final_state.tick_size = price("0.001");
        final_state.bids = vec![level("0.5", "12"), level("0.4", "11"), level("0.3", "10")];
        final_state.hash = generate_orderbook_summary_hash(&final_state).unwrap();
        let first = change("120", "0.4", "11", Side::Buy, Some(&final_state.hash));
        let second = change("120", "0.5", "12", Side::Buy, Some(&final_state.hash));
        let mut book = OrderBook::from_book_snapshot(&initial);

        assert!(matches!(
            book.apply_price_change_checked(&first),
            ApplyOutcome::Applied {
                verified: false,
                ..
            }
        ));
        assert_eq!(book.sync_state().kind(), SyncStateKind::Pending);
        assert!(!book.apply_tick_size_change(&TickSizeChangeEvent {
            asset_id: "asset-a".to_owned(),
            market: "market-a".to_owned(),
            old_tick_size: price("0.01"),
            new_tick_size: price("0.001"),
            timestamp: "120".to_owned(),
        }));
        assert_eq!(book.sync_state().kind(), SyncStateKind::Dirty);
        assert_eq!(
            book.resync_tick_size_fence
                .as_ref()
                .map(|fence| (fence.timestamp.as_str(), fence.expected,)),
            Some(("120", price("0.001")))
        );
        assert!(matches!(
            book.apply_price_change_checked(&second),
            ApplyOutcome::Rejected {
                reason: ApplyRejection::NotSynced {
                    current: SyncStateKind::Dirty
                }
            }
        ));
        assert_eq!(book.resync_buffered_delta_count(), 1);

        book.begin_resync("120").unwrap();
        assert!(matches!(
            book.complete_resync(&final_state),
            Ok(ApplyOutcome::Applied { verified: true, .. })
        ));
        assert!(book.sync_state().is_synced());
        assert_eq!(book.calculate_hash().unwrap(), final_state.hash);
        assert_eq!(book.resync_tick_size_fence, None);
    }

    #[test]
    fn stale_increment_is_rejected_and_marks_dirty() {
        let snapshot = signed_snapshot("200", vec![level("0.3", "10")], vec![level("0.7", "30")]);
        let mut book = OrderBook::from_book_snapshot(&snapshot);
        let stale = change("199", "0.4", "11", Side::Buy, Some("unused"));

        assert_eq!(
            book.apply_price_change_checked(&stale),
            ApplyOutcome::Rejected {
                reason: ApplyRejection::StaleEvent
            }
        );
        assert_eq!(book.best_bid(), Some(level("0.3", "10")));
        assert!(matches!(
            book.sync_state(),
            SyncState::Dirty {
                reason: DirtyReason::StaleEvent { .. },
                ..
            }
        ));
        assert_eq!(book.counters().rejected_events, 1);
    }

    #[test]
    fn stale_increment_takes_precedence_over_pending_batch_settlement() {
        let snapshot = signed_snapshot("100", vec![level("0.3", "10")], vec![level("0.7", "30")]);
        let mut book = OrderBook::from_book_snapshot(&snapshot);
        let pending = change("110", "0.4", "11", Side::Buy, Some("batch-final-hash"));
        assert!(matches!(
            book.apply_price_change_checked(&pending),
            ApplyOutcome::Applied {
                verified: false,
                ..
            }
        ));
        assert_eq!(book.sync_state().kind(), SyncStateKind::Pending);

        let stale = change("109", "0.5", "12", Side::Buy, Some("unused"));
        assert_eq!(
            book.apply_price_change_checked(&stale),
            ApplyOutcome::Rejected {
                reason: ApplyRejection::StaleEvent
            }
        );
        assert!(matches!(
            book.sync_state(),
            SyncState::Dirty {
                reason: DirtyReason::StaleEvent { .. },
                ..
            }
        ));
        assert_eq!(book.counters().hash_verifications_failed, 0);
    }

    #[test]
    fn old_live_snapshot_is_rejected_without_rollback() {
        let current = signed_snapshot("200", vec![level("0.4", "10")], vec![level("0.6", "30")]);
        let old = signed_snapshot("199", vec![level("0.1", "99")], vec![level("0.9", "99")]);
        let mut book = OrderBook::from_book_snapshot(&current);

        assert_eq!(
            book.apply_book_snapshot_checked(&old),
            ApplyOutcome::Rejected {
                reason: ApplyRejection::SnapshotRollback
            }
        );
        assert_eq!(book.best_bid(), Some(level("0.4", "10")));
        assert_eq!(book.timestamp(), Some("200"));
        assert!(matches!(
            book.sync_state(),
            SyncState::Dirty {
                reason: DirtyReason::SnapshotRollback { .. },
                ..
            }
        ));
    }

    #[test]
    fn recovery_token_tracks_unsafe_incarnations_but_not_begin_resync() {
        let initial = signed_snapshot("100", vec![level("0.3", "10")], vec![level("0.7", "30")]);
        let mut book = OrderBook::from_book_snapshot(&initial);
        let safe = book.recovery_token();
        assert_eq!(safe.incarnation, 1);

        book.mark_dirty(DirtyReason::ExternalMark);
        let dirty = book.recovery_token();
        assert_eq!(dirty.incarnation, safe.incarnation.wrapping_add(1));
        assert_ne!(dirty, safe);

        book.mark_dirty(DirtyReason::ExternalMark);
        assert_eq!(book.recovery_token(), dirty);
        book.begin_resync("100").unwrap();
        assert_eq!(book.recovery_token(), dirty);

        book.mark_dirty(DirtyReason::ExternalMark);
        let returned_dirty = book.recovery_token();
        assert_eq!(returned_dirty.incarnation, dirty.incarnation);
        assert!(returned_dirty.revision > dirty.revision);

        let mut pending = OrderBook::from_book_snapshot(&initial);
        assert!(matches!(
            pending.apply_price_change_checked(&change(
                "110",
                "0.4",
                "11",
                Side::Buy,
                Some("pending-final-hash"),
            )),
            ApplyOutcome::Applied {
                verified: false,
                ..
            }
        ));
        assert_eq!(pending.sync_state().kind(), SyncStateKind::Pending);
        let pending_token = pending.recovery_token();
        pending.mark_dirty(DirtyReason::ExternalMark);
        assert_eq!(
            pending.recovery_token().incarnation,
            pending_token.incarnation.wrapping_add(1)
        );
    }

    #[test]
    fn recovery_token_revises_for_every_buffer_and_metadata_fence_change() {
        let initial = signed_snapshot("100", vec![level("0.3", "10")], vec![level("0.7", "30")]);
        let mut book = OrderBook::from_book_snapshot(&initial);
        book.mark_dirty(DirtyReason::ExternalMark);
        book.begin_resync("100").unwrap();
        let incarnation = book.recovery_token().incarnation;

        let delta = change("110", "0.3", "12", Side::Buy, Some("delta-hash"));
        let before_delta = book.recovery_token();
        let _ = book.apply_price_change_checked(&delta);
        assert_ne!(book.recovery_token(), before_delta);

        let before_duplicate_delta = book.recovery_token();
        let _ = book.apply_price_change_checked(&delta);
        assert_ne!(book.recovery_token(), before_duplicate_delta);

        let before_trade = book.recovery_token();
        assert!(book.observe_last_trade_price(&last_trade_event("0.6", "111")));
        assert_ne!(book.recovery_token(), before_trade);

        let tick = TickSizeChangeEvent {
            asset_id: "asset-a".to_owned(),
            market: "market-a".to_owned(),
            old_tick_size: price("0.01"),
            new_tick_size: price("0.001"),
            timestamp: "112".to_owned(),
        };
        let before_tick = book.recovery_token();
        assert!(!book.apply_tick_size_change(&tick));
        assert_ne!(book.recovery_token(), before_tick);

        let unchanged_tick = book.recovery_token();
        assert!(!book.apply_tick_size_change(&tick));
        assert_eq!(book.recovery_token(), unchanged_tick);
        assert_eq!(book.recovery_token().incarnation, incarnation);
    }

    #[test]
    fn recovery_token_revises_for_proof_invalidation_failed_merge_and_completion() {
        let initial = signed_snapshot("100", vec![level("0.3", "10")], vec![level("0.7", "30")]);
        let mut book = OrderBook::from_book_snapshot(&initial);
        book.mark_dirty(DirtyReason::ExternalMark);
        let incarnation = book.recovery_token().incarnation;

        let before_invalidation = book.recovery_token();
        book.invalidate_resync_replay_proof();
        assert_ne!(book.recovery_token(), before_invalidation);
        let invalidated = book.recovery_token();
        book.invalidate_resync_replay_proof();
        assert_eq!(book.recovery_token(), invalidated);

        book.begin_resync("100").unwrap();
        assert_eq!(book.recovery_token(), invalidated);
        let mut bad = signed_snapshot("150", vec![level("0.4", "40")], vec![level("0.6", "60")]);
        bad.hash = "bad-hash".to_owned();
        assert!(matches!(
            book.complete_resync(&bad),
            Ok(ApplyOutcome::Applied {
                verified: false,
                ..
            })
        ));
        assert_eq!(book.resync_observed_watermark(), Some("150"));
        assert_ne!(book.recovery_token(), invalidated);
        assert_eq!(book.recovery_token().incarnation, incarnation);

        book.begin_resync("150").unwrap();
        let before_completion = book.recovery_token();
        let recovered = signed_snapshot("160", vec![level("0.4", "40")], vec![level("0.6", "60")]);
        assert!(matches!(
            book.complete_resync(&recovered),
            Ok(ApplyOutcome::Applied { verified: true, .. })
        ));
        assert!(book.sync_state().is_synced());
        assert_ne!(book.recovery_token(), before_completion);
        assert_eq!(book.recovery_token().incarnation, incarnation);
    }

    #[test]
    fn dirty_to_resyncing_to_synced_recovery_is_complete() {
        let initial = signed_snapshot("100", vec![level("0.3", "10")], vec![level("0.7", "30")]);
        let recovered = signed_snapshot("200", vec![level("0.4", "40")], vec![level("0.6", "60")]);
        let mut book = OrderBook::from_book_snapshot(&initial);

        book.mark_dirty(DirtyReason::Disconnected);
        book.begin_resync("150").unwrap();
        assert_eq!(
            book.complete_resync(&recovered).unwrap(),
            ApplyOutcome::Applied {
                levels: 2,
                verified: true
            }
        );
        assert!(book.sync_state().is_synced());
        assert_eq!(book.best_bid(), Some(level("0.4", "40")));
        assert_eq!(book.timestamp(), Some("200"));
    }

    #[test]
    fn resync_epoch_rejects_older_snapshot() {
        let initial = signed_snapshot("200", vec![level("0.4", "10")], vec![level("0.6", "30")]);
        let old = signed_snapshot("149", vec![level("0.1", "99")], vec![level("0.9", "99")]);
        let mut book = OrderBook::from_book_snapshot(&initial);
        book.mark_dirty(DirtyReason::ExternalMark);
        book.begin_resync("150").unwrap();

        assert_eq!(
            book.complete_resync(&old).unwrap(),
            ApplyOutcome::Rejected {
                reason: ApplyRejection::SnapshotRollback
            }
        );
        assert_eq!(book.best_bid(), Some(level("0.4", "10")));
        assert!(matches!(
            book.sync_state(),
            SyncState::Dirty {
                reason: DirtyReason::SnapshotRollback { .. },
                ..
            }
        ));
    }

    #[test]
    fn captured_transport_gap_replay_is_independent_of_resync_start_timing() {
        let rows: Vec<serde_json::Value> = serde_json::from_str(include_str!(
            "../tests/fixtures/transport-gap-rest-delta.json"
        ))
        .unwrap();
        for row in rows {
            let seed: OrderBookResponse = serde_json::from_value(row["seed"].clone()).unwrap();
            let delta: PriceChangeEvent = serde_json::from_value(row["delta"].clone()).unwrap();
            let expected = row["expected_hash"].as_str().unwrap();
            let floor = row["gap_floor"].as_str().unwrap();
            assert_eq!(generate_orderbook_summary_hash(&seed).unwrap(), seed.hash);
            // Exact captured seed/delta; only the pre-gap contents are a retimed model at observed Z.
            let mut initial = seed.clone();
            initial.timestamp = floor.to_owned();
            initial.hash = generate_orderbook_summary_hash(&initial).unwrap();
            for begin_before_delta in [true, false] {
                let mut book = OrderBook::from_book_snapshot(&initial);
                book.mark_transport_disconnected();
                assert!(book.has_transport_gap_replay());
                if begin_before_delta {
                    book.begin_resync(floor).unwrap();
                }
                let _ = book.apply_price_change_checked(&delta);
                if !begin_before_delta {
                    book.begin_resync(delta.timestamp.clone()).unwrap();
                }
                assert_eq!(
                    book.timestamp(),
                    Some(floor),
                    "buffering must not publish the candidate"
                );
                assert!(matches!(
                    book.complete_resync(&seed).unwrap(),
                    ApplyOutcome::Applied { verified: true, .. }
                ));
                assert_eq!(book.timestamp(), Some(delta.timestamp.as_str()));
                assert_eq!(book.calculate_hash().unwrap(), expected);
                assert!(!book.has_transport_gap_replay());
                assert!(
                    !OrderBook::from_book_snapshot(&seed).reference_replay_equivalent(&book),
                    "compound replay must not become a single-snapshot reference root"
                );
            }
        }
    }

    #[test]
    fn transport_gap_requires_strict_coverage_complete_queue_and_retains_hard_failures() {
        let initial = signed_snapshot("100", vec![level("0.3", "10")], vec![level("0.7", "30")]);
        let seed = signed_snapshot("110", vec![level("0.3", "10")], vec![level("0.7", "30")]);
        let mut authority = OrderBook::from_book_snapshot(&seed);
        let mut delta = change("120", "0.4", "11", Side::Buy, None);
        apply_unchecked(&mut authority, &delta);
        delta.price_changes[0].hash = Some(authority.calculate_hash().unwrap());
        for mode in [
            "hard_before",
            "hard_after",
            "equal_gap",
            "below_gap",
            "incomparable",
            "missing_delta",
            "bad_hash",
            "unordered",
            "overflow",
            "tick",
        ] {
            let mut book = OrderBook::from_book_snapshot(&initial);
            if mode == "hard_before" {
                book.invalidate_resync_replay_proof();
            }
            book.mark_transport_disconnected();
            let _ = book.apply_price_change_checked(&delta);
            let mut candidate = seed.clone();
            match mode {
                "hard_after" => book.invalidate_resync_replay_proof(),
                "equal_gap" => candidate.timestamp = "100".into(),
                "below_gap" => candidate.timestamp = "99".into(),
                "incomparable" => candidate.timestamp = "opaque".into(),
                "missing_delta" => book.resync_events.clear(),
                "bad_hash" => {}
                "unordered" => {
                    let mut older = delta.clone();
                    older.timestamp = "119".into();
                    let _ = book.apply_price_change_checked(&older);
                }
                "overflow" => {
                    for _ in 0..RESYNC_DELTA_BUFFER_CAPACITY {
                        let _ = book.apply_price_change_checked(&delta);
                    }
                }
                "tick" => {
                    let _ = book.apply_tick_size_change(&TickSizeChangeEvent {
                        asset_id: initial.asset_id.clone(),
                        market: initial.market.clone(),
                        old_tick_size: initial.tick_size,
                        new_tick_size: price("0.001"),
                        timestamp: "120".into(),
                    });
                }
                _ => {}
            }
            candidate.hash = generate_orderbook_summary_hash(&candidate).unwrap();
            if mode == "bad_hash" {
                candidate.hash = "bad".into();
            }
            book.begin_resync("120").unwrap();
            assert!(
                !matches!(
                    book.complete_resync(&candidate).unwrap(),
                    ApplyOutcome::Applied { verified: true, .. }
                ),
                "{mode}"
            );
            assert!(!book.sync_state().is_synced(), "{mode}");
            assert_eq!(book.timestamp(), Some("100"), "{mode}");
            if matches!(
                mode,
                "hard_before" | "hard_after" | "unordered" | "overflow" | "tick"
            ) {
                book.mark_transport_disconnected();
                assert!(
                    !book.has_transport_gap_replay(),
                    "hard fault downgraded: {mode}"
                );
            }
        }
        for same_hash in [true, false] {
            let mut book = OrderBook::from_book_snapshot(&initial);
            book.mark_transport_disconnected();
            book.begin_resync("100").unwrap();
            let mut snapshot = initial.clone();
            if !same_hash {
                snapshot.bids = vec![level("0.3", "99")];
                snapshot.hash = generate_orderbook_summary_hash(&snapshot).unwrap();
            }
            let outcome = book.complete_resync(&snapshot).unwrap();
            assert_eq!(
                matches!(outcome, ApplyOutcome::Applied { verified: true, .. }),
                same_hash,
                "the existing equal-floor hash proof remains authoritative without any new delta"
            );
        }
        let mut pending = OrderBook::from_book_snapshot(&initial);
        let mut unverified = delta.clone();
        unverified.price_changes[0].hash = Some("unsettled-batch".into());
        let _ = pending.apply_price_change_checked(&unverified);
        pending.mark_transport_disconnected();
        assert_eq!(
            pending.transport_gap_floor.as_deref(),
            Some("120"),
            "Pending frontier may exceed last verified timestamp"
        );
        assert_eq!(pending.resync_buffered_delta_count(), 0);
        let mut retained = OrderBook::from_book_snapshot(&initial);
        retained.mark_dirty(DirtyReason::ExternalMark);
        let _ = retained.apply_price_change_checked(&delta);
        retained.begin_resync("130").unwrap();
        retained.mark_transport_disconnected();
        assert_eq!(retained.transport_gap_floor.as_deref(), Some("130"));
        assert_eq!(
            retained.resync_buffered_delta_count(),
            0,
            "old generation queue is never reused"
        );
    }

    #[test]
    fn older_snapshot_recovers_new_book_when_buffer_proves_latest_watermark() {
        let baseline = signed_snapshot("1000", vec![level("0.3", "10")], vec![level("0.7", "30")]);
        let mut authority = OrderBook::from_book_snapshot(&baseline);
        let mut same_timestamp = change("1000", "0.6", "31", Side::Sell, None);
        apply_unchecked(&mut authority, &same_timestamp);
        same_timestamp.price_changes[0].hash = Some(authority.calculate_hash().unwrap());
        let mut latest = change("1001", "0.4", "11", Side::Buy, None);
        apply_unchecked(&mut authority, &latest);
        let latest_hash = authority.calculate_hash().unwrap();
        latest.price_changes[0].hash = Some(latest_hash.clone());

        let mut book = OrderBook::new("asset-a", "market-a");
        for event in [&same_timestamp, &latest] {
            assert!(matches!(
                book.apply_price_change_checked(event),
                ApplyOutcome::Rejected {
                    reason: ApplyRejection::NotSynced {
                        current: SyncStateKind::Resyncing
                    }
                }
            ));
        }
        assert_eq!(book.resync_observed_watermark(), Some("1001"));
        book.mark_dirty(DirtyReason::ExternalMark);
        book.begin_resync("1001").unwrap();

        assert_eq!(
            book.complete_resync(&baseline).unwrap(),
            ApplyOutcome::Applied {
                levels: 2,
                verified: true
            }
        );
        assert!(book.sync_state().is_synced());
        assert_eq!(book.timestamp(), Some("1001"));
        assert_eq!(book.calculate_hash().unwrap(), latest_hash);
        assert_eq!(book.resync_buffered_delta_count(), 0);
        assert_eq!(book.resync_observed_watermark(), None);
    }

    #[test]
    fn older_snapshot_settles_a_complete_same_timestamp_buffer_for_proof() {
        let baseline = signed_snapshot("1000", vec![level("0.3", "10")], vec![level("0.7", "30")]);
        let mut authority = OrderBook::from_book_snapshot(&baseline);
        let mut first = change("1001", "0.4", "11", Side::Buy, None);
        let mut second = change("1001", "0.6", "31", Side::Sell, None);
        apply_unchecked(&mut authority, &first);
        apply_unchecked(&mut authority, &second);
        let final_hash = authority.calculate_hash().unwrap();
        first.price_changes[0].hash = Some(final_hash.clone());
        second.price_changes[0].hash = Some(final_hash.clone());

        let mut book = OrderBook::new("asset-a", "market-a");
        let _ = book.apply_price_change_checked(&first);
        let _ = book.apply_price_change_checked(&second);
        book.mark_dirty(DirtyReason::ExternalMark);
        book.begin_resync("1001").unwrap();

        assert!(matches!(
            book.complete_resync(&baseline),
            Ok(ApplyOutcome::Applied { verified: true, .. })
        ));
        assert!(book.sync_state().is_synced());
        assert_eq!(book.timestamp(), Some("1001"));
        assert_eq!(book.calculate_hash().unwrap(), final_hash);
    }

    #[test]
    fn older_snapshot_without_final_buffer_hash_remains_a_rollback() {
        let baseline = signed_snapshot("1000", vec![level("0.3", "10")], vec![level("0.7", "30")]);
        let mut book = OrderBook::new("asset-a", "market-a");
        let missing_proof = change("1001", "0.4", "11", Side::Buy, None);
        let _ = book.apply_price_change_checked(&missing_proof);
        book.mark_dirty(DirtyReason::ExternalMark);
        book.begin_resync("1001").unwrap();

        assert_eq!(
            book.complete_resync(&baseline).unwrap(),
            ApplyOutcome::Rejected {
                reason: ApplyRejection::SnapshotRollback
            }
        );
        assert_eq!(book.resync_buffered_delta_count(), 1);
        assert_eq!(book.resync_observed_watermark(), Some("1001"));
    }

    #[test]
    fn older_snapshot_failed_proof_preserves_buffer_and_fence() {
        let baseline = signed_snapshot("1000", vec![level("0.3", "10")], vec![level("0.7", "30")]);
        let mut book = OrderBook::new("asset-a", "market-a");
        let wrong = change("1001", "0.4", "11", Side::Buy, Some("wrong-final-hash"));
        let _ = book.apply_price_change_checked(&wrong);
        book.mark_dirty(DirtyReason::ExternalMark);
        book.begin_resync("1001").unwrap();

        assert!(matches!(
            book.complete_resync(&baseline),
            Ok(ApplyOutcome::Applied {
                verified: false,
                ..
            })
        ));
        assert!(matches!(
            book.sync_state(),
            SyncState::Dirty {
                reason: DirtyReason::HashMismatch { .. },
                ..
            }
        ));
        assert_eq!(book.resync_buffered_delta_count(), 1);
        assert_eq!(book.resync_observed_watermark(), Some("1001"));
    }

    #[test]
    fn older_snapshot_cannot_use_a_post_overflow_buffer_as_complete_proof() {
        let baseline = signed_snapshot("0", vec![level("0.3", "10")], vec![level("0.7", "30")]);
        let mut book = OrderBook::new("asset-a", "market-a");
        for offset in 0..RESYNC_DELTA_BUFFER_CAPACITY {
            let _ = book.apply_price_change_checked(&change(
                &(offset + 1).to_string(),
                "0.4",
                "11",
                Side::Buy,
                Some("buffered-hash"),
            ));
        }
        assert!(matches!(
            book.apply_price_change_checked(&change(
                &(RESYNC_DELTA_BUFFER_CAPACITY + 1).to_string(),
                "0.5",
                "12",
                Side::Buy,
                Some("overflow-hash"),
            )),
            ApplyOutcome::Rejected {
                reason: ApplyRejection::ResyncBufferOverflow { .. }
            }
        ));
        let proof_after_loss = change(
            &(RESYNC_DELTA_BUFFER_CAPACITY + 2).to_string(),
            "0.6",
            "13",
            Side::Buy,
            Some("post-overflow-proof"),
        );
        let _ = book.apply_price_change_checked(&proof_after_loss);
        let floor = book.resync_observed_watermark().unwrap().to_owned();
        book.begin_resync(floor).unwrap();

        assert_eq!(
            book.complete_resync(&baseline).unwrap(),
            ApplyOutcome::Rejected {
                reason: ApplyRejection::SnapshotRollback
            }
        );
        assert_eq!(book.resync_buffered_delta_count(), 1);
    }

    #[test]
    fn continuity_gap_invalidates_buffered_rollback_proof_even_while_dirty() {
        let baseline = signed_snapshot("1000", vec![level("0.3", "10")], vec![level("0.7", "30")]);
        let mut authority = OrderBook::from_book_snapshot(&baseline);
        let mut latest = change("1001", "0.4", "11", Side::Buy, None);
        apply_unchecked(&mut authority, &latest);
        latest.price_changes[0].hash = Some(authority.calculate_hash().unwrap());

        let mut book = OrderBook::new("asset-a", "market-a");
        book.mark_dirty(DirtyReason::ExternalMark);
        assert!(matches!(
            book.apply_price_change_checked(&latest),
            ApplyOutcome::Rejected {
                reason: ApplyRejection::NotSynced {
                    current: SyncStateKind::Dirty
                }
            }
        ));
        assert_eq!(book.resync_observed_watermark(), Some("1001"));

        // The book is already Dirty, so this specifically guards against an early-return that
        // preserves a proof gathered before the transport gap.
        book.mark_dirty(DirtyReason::Disconnected);
        book.begin_resync("1001").unwrap();

        assert_eq!(
            book.complete_resync(&baseline).unwrap(),
            ApplyOutcome::Rejected {
                reason: ApplyRejection::SnapshotRollback
            }
        );
        assert_eq!(book.resync_buffered_delta_count(), 1);
        assert_eq!(book.resync_observed_watermark(), Some("1001"));
        assert!(matches!(
            book.sync_state(),
            SyncState::Dirty {
                reason: DirtyReason::SnapshotRollback { .. },
                ..
            }
        ));
    }

    #[test]
    fn incomparable_resync_epoch_never_accepts_a_verified_snapshot() {
        let initial = signed_snapshot(
            "opaque-a",
            vec![level("0.3", "10")],
            vec![level("0.7", "30")],
        );
        let recovered = signed_snapshot(
            "opaque-b",
            vec![level("0.4", "40")],
            vec![level("0.6", "60")],
        );
        let mut book = OrderBook::from_book_snapshot(&initial);
        book.mark_dirty(DirtyReason::Disconnected);
        book.begin_resync("opaque-a").unwrap();

        assert!(matches!(
            book.complete_resync(&recovered),
            Ok(ApplyOutcome::Applied {
                verified: false,
                ..
            })
        ));
        assert!(matches!(
            book.sync_state(),
            SyncState::Dirty {
                reason: DirtyReason::AmbiguousResyncCutoff { .. },
                ..
            }
        ));
        assert_eq!(book.timestamp(), Some("opaque-a"));
        assert_eq!(book.best_bid(), Some(level("0.3", "10")));
    }

    #[test]
    fn resync_replays_full_frames_and_sibling_last_trade_candidates() {
        let mut snapshot =
            signed_snapshot("100", vec![level("0.3", "10")], vec![level("0.7", "30")]);
        snapshot.last_trade_price = Some(price("0.160").into());
        snapshot.hash = generate_orderbook_summary_hash(&snapshot).unwrap();
        let mut book = OrderBook::from_book_snapshot(&snapshot);
        let mut authority = book.clone();

        let mut first = PriceChangeEvent {
            market: "market-a".to_owned(),
            price_changes: vec![
                PriceChange {
                    asset_id: "asset-a".to_owned(),
                    price: price("0.4"),
                    size: size("11"),
                    side: Side::Buy,
                    hash: None,
                    best_bid: None,
                    best_ask: None,
                },
                PriceChange {
                    asset_id: "asset-b".to_owned(),
                    price: price("0.83"),
                    size: size("11"),
                    side: Side::Sell,
                    hash: Some("sibling-hash".to_owned()),
                    best_bid: None,
                    best_ask: None,
                },
            ],
            timestamp: "110".to_owned(),
        };
        let mut second = change("110", "0.6", "31", Side::Sell, None);
        apply_unchecked(&mut authority, &first);
        apply_unchecked(&mut authority, &second);
        authority.last_trade_price = Some(price("0.830").into());
        let expected_hash = authority.calculate_hash().unwrap();
        first.price_changes[0].hash = Some(expected_hash.clone());
        second.price_changes[0].hash = Some(expected_hash.clone());

        book.mark_dirty(DirtyReason::Disconnected);
        book.begin_resync("100").unwrap();
        for event in [&first, &second] {
            assert_eq!(
                book.apply_price_change_checked(event),
                ApplyOutcome::Rejected {
                    reason: ApplyRejection::NotSynced {
                        current: SyncStateKind::Resyncing
                    }
                }
            );
        }
        assert_eq!(book.resync_buffered_delta_count(), 2);

        assert_eq!(
            book.complete_resync(&snapshot).unwrap(),
            ApplyOutcome::Applied {
                levels: 2,
                verified: false
            }
        );
        assert!(matches!(book.sync_state(), SyncState::Pending { .. }));
        assert!(matches!(
            book.finalize_pending_batch(),
            BatchFinalizeOutcome::Verified { .. }
        ));
        assert!(book.sync_state().is_synced());
        assert_eq!(book.calculate_hash().unwrap(), expected_hash);
        assert!(book
            .last_trade_price_wire()
            .unwrap()
            .wire_eq(price("0.830").into()));
        assert_eq!(book.resync_buffered_delta_count(), 0);
        assert_eq!(book.resync_observed_watermark(), None);
    }

    #[test]
    fn disconnected_watermark_rejects_an_older_snapshot_before_proof_replay() {
        let initial = signed_snapshot("100", vec![level("0.3", "10")], vec![level("0.7", "30")]);
        let old = signed_snapshot("149", vec![level("0.4", "40")], vec![level("0.6", "60")]);
        let mut book = OrderBook::from_book_snapshot(&initial);
        book.mark_dirty(DirtyReason::Disconnected);

        assert!(matches!(
            book.apply_price_change_checked(&change(
                "150",
                "0.4",
                "11",
                Side::Buy,
                Some("not-applied")
            )),
            ApplyOutcome::Rejected {
                reason: ApplyRejection::NotSynced {
                    current: SyncStateKind::Dirty
                }
            }
        ));
        assert_eq!(book.resync_observed_watermark(), Some("150"));

        let floor = book.resync_observed_watermark().unwrap().to_owned();
        book.begin_resync(floor).unwrap();
        assert_eq!(
            book.complete_resync(&old).unwrap(),
            ApplyOutcome::Rejected {
                reason: ApplyRejection::SnapshotRollback
            }
        );
        assert!(matches!(
            book.sync_state(),
            SyncState::Dirty {
                reason: DirtyReason::SnapshotRollback { .. },
                ..
            }
        ));
        assert_eq!(book.resync_buffered_delta_count(), 1);
        assert_eq!(book.resync_observed_watermark(), Some("150"));
    }

    #[test]
    fn dirty_equal_timestamp_snapshot_requires_matching_hash() {
        let initial = signed_snapshot("100", vec![level("0.3", "10")], vec![level("0.7", "30")]);
        let mut authority = OrderBook::from_book_snapshot(&initial);
        let mut event = change("110", "0.4", "11", Side::Buy, None);
        apply_unchecked(&mut authority, &event);
        let observed_hash = authority.calculate_hash().unwrap();
        event.price_changes[0].hash = Some(observed_hash.clone());
        let mut old_same_timestamp = initial.clone();
        old_same_timestamp.timestamp = "110".to_owned();
        old_same_timestamp.hash = generate_orderbook_summary_hash(&old_same_timestamp).unwrap();
        let mut caught_up = old_same_timestamp.clone();
        caught_up.bids = vec![level("0.4", "11"), level("0.3", "10")];
        caught_up.hash = observed_hash;

        let mut book = OrderBook::from_book_snapshot(&initial);
        book.mark_dirty(DirtyReason::Disconnected);
        let _ = book.apply_price_change_checked(&event);
        book.begin_resync("110").unwrap();
        assert!(matches!(
            book.complete_resync(&old_same_timestamp),
            Ok(ApplyOutcome::Applied {
                verified: false,
                ..
            })
        ));
        assert!(matches!(
            book.sync_state(),
            SyncState::Dirty {
                reason: DirtyReason::AmbiguousResyncCutoff { .. },
                ..
            }
        ));

        book.begin_resync("110").unwrap();
        assert!(matches!(
            book.complete_resync(&old_same_timestamp),
            Ok(ApplyOutcome::Applied {
                verified: false,
                ..
            })
        ));
        assert!(matches!(
            book.sync_state(),
            SyncState::Dirty {
                reason: DirtyReason::AmbiguousResyncCutoff { .. },
                ..
            }
        ));
        assert_eq!(book.resync_buffered_delta_count(), 1);

        book.begin_resync("110").unwrap();
        assert!(matches!(
            book.complete_resync(&caught_up),
            Ok(ApplyOutcome::Applied { verified: true, .. })
        ));
        assert_eq!(book.best_bid(), Some(level("0.4", "11")));
    }

    #[test]
    fn resync_equal_timestamp_without_hash_cutoff_requires_matching_snapshot_hash() {
        let initial = signed_snapshot("100", vec![level("0.3", "10")], vec![level("0.7", "30")]);
        let recovery = signed_snapshot("110", vec![level("0.4", "40")], vec![level("0.6", "60")]);
        let mut authority = OrderBook::from_book_snapshot(&recovery);
        let mut equal_timestamp = change("110", "0.9", "999", Side::Buy, None);
        apply_unchecked(&mut authority, &equal_timestamp);
        equal_timestamp.price_changes[0].hash = Some(authority.calculate_hash().unwrap());
        let mut caught_up = recovery.clone();
        caught_up.bids = vec![level("0.9", "999"), level("0.4", "40")];
        caught_up.hash = generate_orderbook_summary_hash(&caught_up).unwrap();
        let mut book = OrderBook::from_book_snapshot(&initial);
        book.mark_dirty(DirtyReason::ExternalMark);
        book.begin_resync("100").unwrap();

        let _ = book.apply_price_change_checked(&change(
            "99",
            "0.9",
            "999",
            Side::Buy,
            Some("pre-epoch"),
        ));
        assert_eq!(book.resync_buffered_delta_count(), 0);

        let _ = book.apply_price_change_checked(&equal_timestamp);
        assert_eq!(book.resync_buffered_delta_count(), 1);
        assert_eq!(
            book.complete_resync(&recovery).unwrap(),
            ApplyOutcome::Applied {
                levels: 2,
                verified: false
            }
        );
        assert!(matches!(
            book.sync_state(),
            SyncState::Dirty {
                reason: DirtyReason::AmbiguousResyncCutoff { .. },
                ..
            }
        ));
        assert!(book.verified_ws_hash_chain().is_empty());
        book.begin_resync("110").unwrap();
        assert!(matches!(
            book.complete_resync(&caught_up),
            Ok(ApplyOutcome::Applied { verified: true, .. })
        ));
        assert_eq!(book.best_bid(), Some(level("0.9", "999")));
        assert_eq!(book.resync_buffered_delta_count(), 0);
        assert_eq!(
            book.verified_ws_hash_chain(),
            &VecDeque::from([VerifiedWsHashEntry {
                timestamp: "110".to_owned(),
                hash: caught_up.hash.clone(),
                proof_created_at_ms: None,
                valid_until_ms: None,
            }])
        );
        assert!(!book.rest_hash_is_prior_verified_ws_state("110", &recovery.hash, &caught_up.hash));
    }

    #[test]
    fn resync_equal_timestamp_hash_cutoff_replays_only_later_batches() {
        let (initial, first, second, after_first, second_hash) = equal_cutoff_fixture();
        let first_hash = after_first.hash.clone();

        let mut book = OrderBook::from_book_snapshot(&initial);
        book.mark_dirty(DirtyReason::ExternalMark);
        book.begin_resync("100").unwrap();
        let _ = book.apply_price_change_checked(&first);
        let _ = book.apply_price_change_checked(&second);

        assert_eq!(
            book.complete_resync(&after_first).unwrap(),
            ApplyOutcome::Applied {
                levels: 3,
                verified: true
            }
        );
        assert!(book.sync_state().is_synced());
        assert_eq!(book.calculate_hash().unwrap(), second_hash);
        assert_eq!(book.best_bid(), Some(level("0.5", "12")));
        assert_eq!(
            book.verified_ws_hash_chain(),
            &VecDeque::from([
                VerifiedWsHashEntry {
                    timestamp: "110".to_owned(),
                    hash: after_first.hash,
                    proof_created_at_ms: None,
                    valid_until_ms: None,
                },
                VerifiedWsHashEntry {
                    timestamp: "110".to_owned(),
                    hash: second_hash.clone(),
                    proof_created_at_ms: None,
                    valid_until_ms: None,
                },
            ])
        );
        assert!(book.rest_hash_is_prior_verified_ws_state("110", &first_hash, &second_hash));
    }

    #[test]
    fn resync_replay_never_mints_fresh_intra_batch_prefix_proof() {
        let initial = signed_snapshot(
            "100",
            vec![level("0.3", "10"), level("0.2", "20")],
            vec![level("0.7", "30"), level("0.8", "40")],
        );
        let mut authority = OrderBook::from_book_snapshot(&initial);
        let mut cutoff = change("110", "0.35", "9", Side::Buy, None);
        apply_unchecked(&mut authority, &cutoff);
        let cutoff_hash = authority.calculate_hash().unwrap();
        cutoff.price_changes[0].hash = Some(cutoff_hash.clone());
        let mut after_cutoff = initial.clone();
        after_cutoff.timestamp = "110".to_owned();
        after_cutoff.bids = vec![level("0.35", "9"), level("0.3", "10"), level("0.2", "20")];
        after_cutoff.hash = cutoff_hash.clone();
        assert_eq!(
            generate_orderbook_summary_hash(&after_cutoff).unwrap(),
            cutoff_hash
        );

        let mut first_fragment = change("110", "0.4", "11", Side::Buy, None);
        apply_unchecked(&mut authority, &first_fragment);
        let replay_prefix_hash = authority.calculate_hash().unwrap();
        let mut final_fragment = change("110", "0.6", "31", Side::Sell, None);
        apply_unchecked(&mut authority, &final_fragment);
        let final_hash = authority.calculate_hash().unwrap();
        first_fragment.price_changes[0].hash = Some(final_hash.clone());
        final_fragment.price_changes[0].hash = Some(final_hash.clone());

        let mut book = OrderBook::from_book_snapshot(&initial);
        book.mark_dirty(DirtyReason::ExternalMark);
        book.begin_resync("100").unwrap();
        let _ = book.apply_price_change_checked(&cutoff);
        let _ = book.apply_price_change_checked(&first_fragment);
        let _ = book.apply_price_change_checked(&final_fragment);
        assert!(matches!(
            book.complete_resync(&after_cutoff),
            Ok(ApplyOutcome::Applied {
                verified: false,
                ..
            })
        ));
        assert_eq!(book.sync_state().kind(), SyncStateKind::Pending);
        assert!(book.provisional_ws_prefixes.is_empty());
        assert_eq!(
            book.finalize_pending_batch(),
            BatchFinalizeOutcome::Verified {
                hash: final_hash.clone(),
            }
        );
        assert_eq!(
            book.verified_ws_hash_chain()
                .iter()
                .map(|entry| (
                    entry.hash.as_str(),
                    entry.proof_created_at_ms,
                    entry.valid_until_ms,
                ))
                .collect::<Vec<_>>(),
            vec![
                (cutoff_hash.as_str(), None, None),
                (final_hash.as_str(), None, None),
            ]
        );
        assert!(!book.rest_hash_is_prior_verified_ws_state(
            "110",
            &replay_prefix_hash,
            &final_hash,
        ));
    }

    #[test]
    fn invalidated_equal_cutoff_proof_cannot_seed_ws_lineage() {
        let (initial, first, second, after_first, second_hash) = equal_cutoff_fixture();
        let first_hash = after_first.hash.clone();
        let mut book = OrderBook::from_book_snapshot(&initial);
        book.mark_dirty(DirtyReason::ExternalMark);
        let _ = book.apply_price_change_checked(&first);
        let _ = book.apply_price_change_checked(&second);
        book.invalidate_resync_replay_proof();
        book.begin_resync("110").unwrap();

        assert!(matches!(
            book.complete_resync(&after_first),
            Ok(ApplyOutcome::Applied {
                verified: false,
                ..
            })
        ));
        assert!(matches!(
            book.sync_state(),
            SyncState::Dirty {
                reason: DirtyReason::AmbiguousResyncCutoff { .. },
                ..
            }
        ));
        assert!(book.verified_ws_hash_chain().is_empty());
        assert!(!book.rest_hash_is_prior_verified_ws_state("110", &first_hash, &second_hash));
    }

    #[test]
    fn disconnected_session_ws_lineage_cannot_authorize_rest_cutoff() {
        let (initial, first, second, after_first, second_hash) = equal_cutoff_fixture();
        let first_hash = after_first.hash.clone();
        let mut book = OrderBook::from_book_snapshot(&initial);
        assert!(matches!(
            book.apply_price_change_checked(&first),
            ApplyOutcome::Applied { verified: true, .. }
        ));
        assert!(matches!(
            book.apply_price_change_checked(&second),
            ApplyOutcome::Applied { verified: true, .. }
        ));
        assert!(book.rest_hash_is_prior_verified_ws_state("110", &first_hash, &second_hash));

        book.mark_dirty_preserving_verified_floor(DirtyReason::Disconnected);
        book.begin_resync("110").unwrap();
        assert!(matches!(
            book.complete_resync(&after_first),
            Ok(ApplyOutcome::Applied {
                verified: false,
                ..
            })
        ));
        assert!(matches!(
            book.sync_state(),
            SyncState::Dirty {
                reason: DirtyReason::AmbiguousResyncCutoff { .. },
                ..
            }
        ));
        assert!(book.verified_ws_hash_chain().is_empty());
        assert!(!book.rest_hash_is_prior_verified_ws_state("110", &first_hash, &second_hash));
    }

    #[test]
    fn post_overflow_equal_cutoff_cannot_seed_ws_lineage() {
        let (initial, first, second, after_first, second_hash) = equal_cutoff_fixture();
        let first_hash = after_first.hash.clone();
        let mut book = OrderBook::from_book_snapshot(&initial);
        book.mark_dirty(DirtyReason::ExternalMark);
        book.begin_resync("100").unwrap();
        for _ in 0..RESYNC_DELTA_BUFFER_CAPACITY {
            let _ = book.apply_price_change_checked(&change(
                "105",
                "0.35",
                "10",
                Side::Buy,
                Some("buffered"),
            ));
        }
        assert!(matches!(
            book.apply_price_change_checked(&change(
                "105",
                "0.35",
                "10",
                Side::Buy,
                Some("overflow"),
            )),
            ApplyOutcome::Rejected {
                reason: ApplyRejection::ResyncBufferOverflow { .. }
            }
        ));
        let _ = book.apply_price_change_checked(&first);
        let _ = book.apply_price_change_checked(&second);
        book.begin_resync("110").unwrap();

        assert!(matches!(
            book.complete_resync(&after_first),
            Ok(ApplyOutcome::Applied {
                verified: false,
                ..
            })
        ));
        assert!(matches!(
            book.sync_state(),
            SyncState::Dirty {
                reason: DirtyReason::AmbiguousResyncCutoff { .. },
                ..
            }
        ));
        assert!(book.verified_ws_hash_chain().is_empty());
        assert!(!book.rest_hash_is_prior_verified_ws_state("110", &first_hash, &second_hash));
    }

    #[test]
    fn bad_snapshot_hash_cannot_seed_equal_cutoff_lineage() {
        let (initial, first, second, mut after_first, second_hash) = equal_cutoff_fixture();
        let first_hash = after_first.hash.clone();
        after_first.hash = "bad-snapshot-hash".to_owned();
        let mut book = OrderBook::from_book_snapshot(&initial);
        book.mark_dirty(DirtyReason::ExternalMark);
        let _ = book.apply_price_change_checked(&first);
        let _ = book.apply_price_change_checked(&second);
        book.begin_resync("110").unwrap();

        assert!(matches!(
            book.complete_resync(&after_first),
            Ok(ApplyOutcome::Applied {
                verified: false,
                ..
            })
        ));
        assert!(matches!(
            book.sync_state(),
            SyncState::Dirty {
                reason: DirtyReason::HashMismatch { .. },
                ..
            }
        ));
        assert!(book.verified_ws_hash_chain().is_empty());
        assert!(!book.rest_hash_is_prior_verified_ws_state("110", &first_hash, &second_hash));
    }

    #[test]
    fn resync_cutoff_never_hides_out_of_order_depth_arrivals() {
        let initial = signed_snapshot("100", vec![level("0.3", "10")], vec![level("0.7", "30")]);
        let mut authority = OrderBook::from_book_snapshot(&initial);
        let mut cutoff_event = change("110", "0.4", "11", Side::Buy, None);
        apply_unchecked(&mut authority, &cutoff_event);
        let cutoff_hash = authority.calculate_hash().unwrap();
        cutoff_event.price_changes[0].hash = Some(cutoff_hash.clone());
        let mut cutoff_snapshot = initial.clone();
        cutoff_snapshot.timestamp = "110".to_owned();
        cutoff_snapshot.bids = vec![level("0.4", "11"), level("0.3", "10")];
        cutoff_snapshot.hash = cutoff_hash;
        let stale_after_cutoff = change("100", "0.5", "12", Side::Buy, Some("stale"));

        let mut book = OrderBook::from_book_snapshot(&initial);
        book.mark_dirty(DirtyReason::Disconnected);
        book.begin_resync("100").unwrap();
        let _ = book.apply_price_change_checked(&cutoff_event);
        let _ = book.apply_price_change_checked(&stale_after_cutoff);
        assert!(matches!(
            book.complete_resync(&cutoff_snapshot),
            Ok(ApplyOutcome::Applied {
                verified: false,
                ..
            })
        ));
        assert!(matches!(
            book.sync_state(),
            SyncState::Dirty {
                reason: DirtyReason::AmbiguousResyncCutoff { .. },
                ..
            }
        ));
        assert_eq!(book.resync_buffered_delta_count(), 2);

        let recovered = signed_snapshot("130", vec![level("0.6", "60")], vec![level("0.8", "80")]);
        book.begin_resync("110").unwrap();
        assert!(matches!(
            book.complete_resync(&recovered),
            Ok(ApplyOutcome::Applied { verified: true, .. })
        ));
        assert_eq!(book.calculate_hash().unwrap(), recovered.hash);
    }

    #[test]
    fn resync_rejects_a_cutoff_that_arrived_after_a_newer_delta() {
        let initial = signed_snapshot("100", vec![level("0.3", "10")], vec![level("0.7", "30")]);
        let newer = change("120", "0.5", "12", Side::Buy, Some("newer"));
        let mut cutoff_snapshot = initial.clone();
        cutoff_snapshot.timestamp = "110".to_owned();
        cutoff_snapshot.bids = vec![level("0.4", "11"), level("0.3", "10")];
        cutoff_snapshot.hash = generate_orderbook_summary_hash(&cutoff_snapshot).unwrap();
        let cutoff_event = change("110", "0.4", "11", Side::Buy, Some(&cutoff_snapshot.hash));

        let mut book = OrderBook::from_book_snapshot(&initial);
        book.mark_dirty(DirtyReason::Disconnected);
        book.begin_resync("100").unwrap();
        let _ = book.apply_price_change_checked(&newer);
        let _ = book.apply_price_change_checked(&cutoff_event);

        assert!(matches!(
            book.complete_resync(&cutoff_snapshot),
            Ok(ApplyOutcome::Applied {
                verified: false,
                ..
            })
        ));
        assert!(matches!(
            book.sync_state(),
            SyncState::Dirty {
                reason: DirtyReason::AmbiguousResyncCutoff { .. },
                ..
            }
        ));
        assert_eq!(book.timestamp(), Some("100"));
        assert_eq!(book.resync_buffered_delta_count(), 2);
    }

    #[test]
    fn resync_tail_batch_stays_pending_until_normal_finalization() {
        let snapshot = signed_snapshot("100", vec![level("0.3", "10")], vec![level("0.7", "30")]);
        let mut authority = OrderBook::from_book_snapshot(&snapshot);
        let mut first = change("110", "0.4", "11", Side::Buy, None);
        let mut second = change("110", "0.5", "12", Side::Buy, None);
        apply_unchecked(&mut authority, &first);
        apply_unchecked(&mut authority, &second);
        let final_hash = authority.calculate_hash().unwrap();
        first.price_changes[0].hash = Some(final_hash.clone());
        second.price_changes[0].hash = Some(final_hash.clone());

        let mut book = OrderBook::from_book_snapshot(&snapshot);
        book.mark_dirty(DirtyReason::Disconnected);
        book.begin_resync("100").unwrap();
        let _ = book.apply_price_change_checked(&first);

        assert_eq!(
            book.complete_resync(&snapshot).unwrap(),
            ApplyOutcome::Applied {
                levels: 2,
                verified: false
            }
        );
        assert!(matches!(book.sync_state(), SyncState::Pending { .. }));
        assert_eq!(book.counters().hash_verifications_failed, 0);
        assert_eq!(book.resync_observed_watermark(), None);

        let _ = book.apply_price_change_checked(&second);
        assert_eq!(
            book.finalize_pending_batch(),
            BatchFinalizeOutcome::Verified { hash: final_hash }
        );
        assert!(book.sync_state().is_synced());
    }

    #[test]
    fn pending_handoff_preserves_hash_proof_when_marked_dirty() {
        let snapshot = signed_snapshot("100", vec![level("0.3", "10")], vec![level("0.7", "30")]);
        let mut authority = OrderBook::from_book_snapshot(&snapshot);
        let mut first = change("110", "0.4", "11", Side::Buy, None);
        let mut second = change("110", "0.5", "12", Side::Buy, None);
        apply_unchecked(&mut authority, &first);
        apply_unchecked(&mut authority, &second);
        let final_hash = authority.calculate_hash().unwrap();
        first.price_changes[0].hash = Some(final_hash.clone());
        second.price_changes[0].hash = Some(final_hash.clone());

        let mut stale_same_timestamp = snapshot.clone();
        stale_same_timestamp.timestamp = "110".to_owned();
        stale_same_timestamp.hash = generate_orderbook_summary_hash(&stale_same_timestamp).unwrap();
        let mut caught_up = stale_same_timestamp.clone();
        caught_up.bids = vec![level("0.5", "12"), level("0.4", "11"), level("0.3", "10")];
        caught_up.hash = final_hash.clone();

        let mut book = OrderBook::from_book_snapshot(&snapshot);
        book.mark_dirty(DirtyReason::Disconnected);
        book.begin_resync("100").unwrap();
        let _ = book.apply_price_change_checked(&first);
        assert!(matches!(
            book.complete_resync(&snapshot),
            Ok(ApplyOutcome::Applied {
                verified: false,
                ..
            })
        ));
        assert_eq!(book.sync_state().kind(), SyncStateKind::Pending);

        book.mark_dirty(DirtyReason::Disconnected);
        assert_eq!(book.resync_observed_watermark(), Some("110"));
        book.begin_resync("110").unwrap();
        assert!(matches!(
            book.complete_resync(&stale_same_timestamp),
            Ok(ApplyOutcome::Applied {
                verified: false,
                ..
            })
        ));
        assert!(matches!(
            book.sync_state(),
            SyncState::Dirty {
                reason: DirtyReason::AmbiguousResyncCutoff { .. },
                ..
            }
        ));

        book.begin_resync("110").unwrap();
        assert!(matches!(
            book.complete_resync(&caught_up),
            Ok(ApplyOutcome::Applied { verified: true, .. })
        ));
        assert_eq!(book.calculate_hash().unwrap(), caught_up.hash);
    }

    #[test]
    fn resync_buffer_overflow_fails_closed_and_keeps_latest_watermark() {
        let snapshot = signed_snapshot("100", vec![level("0.3", "10")], vec![level("0.7", "30")]);
        let mut book = OrderBook::from_book_snapshot(&snapshot);
        book.mark_dirty(DirtyReason::Disconnected);
        book.begin_resync("100").unwrap();
        assert!(!book.apply_tick_size_change(&TickSizeChangeEvent {
            asset_id: "asset-a".to_owned(),
            market: "market-a".to_owned(),
            old_tick_size: price("0.01"),
            new_tick_size: price("0.001"),
            timestamp: "5000".to_owned(),
        }));
        assert_eq!(book.timestamp(), Some("100"));
        assert_eq!(book.resync_observed_watermark(), Some("100"));

        for offset in 0..RESYNC_DELTA_BUFFER_CAPACITY {
            let timestamp = (101 + offset).to_string();
            assert!(matches!(
                book.apply_price_change_checked(&change(
                    &timestamp,
                    "0.4",
                    "11",
                    Side::Buy,
                    Some("buffered")
                )),
                ApplyOutcome::Rejected {
                    reason: ApplyRejection::NotSynced {
                        current: SyncStateKind::Resyncing
                    }
                }
            ));
        }

        let overflow_timestamp = (101 + RESYNC_DELTA_BUFFER_CAPACITY).to_string();
        assert_eq!(
            book.apply_price_change_checked(&change(
                &overflow_timestamp,
                "0.4",
                "11",
                Side::Buy,
                Some("overflow")
            )),
            ApplyOutcome::Rejected {
                reason: ApplyRejection::ResyncBufferOverflow {
                    capacity: RESYNC_DELTA_BUFFER_CAPACITY
                }
            }
        );
        assert_eq!(book.resync_buffered_delta_count(), 0);
        assert_eq!(
            book.resync_tick_size_fence
                .as_ref()
                .map(|fence| (fence.timestamp.as_str(), fence.expected,)),
            Some(("5000", price("0.001")))
        );
        assert_eq!(
            book.resync_observed_watermark(),
            Some(overflow_timestamp.as_str())
        );
        assert!(matches!(
            book.sync_state(),
            SyncState::Dirty {
                reason: DirtyReason::ResyncBufferOverflow {
                    capacity: RESYNC_DELTA_BUFFER_CAPACITY,
                    observed_timestamp,
                },
                ..
            } if observed_timestamp == &overflow_timestamp
        ));

        let mut before_tick_fence = snapshot.clone();
        before_tick_fence.timestamp = overflow_timestamp;
        before_tick_fence.tick_size = price("0.001");
        before_tick_fence.hash = generate_orderbook_summary_hash(&before_tick_fence).unwrap();
        book.begin_resync(book.resync_observed_watermark().unwrap().to_owned())
            .unwrap();
        assert!(matches!(
            book.complete_resync(&before_tick_fence),
            Ok(ApplyOutcome::Applied {
                verified: false,
                ..
            })
        ));
        assert!(book.resync_tick_size_fence.is_some());

        let mut caught_up = before_tick_fence;
        caught_up.timestamp = "5000".to_owned();
        caught_up.hash = generate_orderbook_summary_hash(&caught_up).unwrap();
        book.begin_resync("5000").unwrap();
        assert!(matches!(
            book.complete_resync(&caught_up),
            Ok(ApplyOutcome::Applied { verified: true, .. })
        ));
        assert!(book.sync_state().is_synced());
        assert_eq!(book.resync_tick_size_fence, None);
    }

    #[test]
    fn buffered_replay_hash_failure_never_exposes_synced() {
        let snapshot = signed_snapshot("100", vec![level("0.3", "10")], vec![level("0.7", "30")]);
        let mut book = OrderBook::from_book_snapshot(&snapshot);
        book.mark_dirty(DirtyReason::Disconnected);
        book.begin_resync("100").unwrap();
        let bad = change("110", "0.4", "11", Side::Buy, Some("wrong-final-hash"));
        let _ = book.apply_price_change_checked(&bad);

        assert_eq!(
            book.complete_resync(&snapshot).unwrap(),
            ApplyOutcome::Applied {
                levels: 2,
                verified: false
            }
        );
        assert!(matches!(book.sync_state(), SyncState::Pending { .. }));
        assert!(matches!(
            book.finalize_pending_batch(),
            BatchFinalizeOutcome::Failed {
                reason: DirtyReason::HashMismatch { .. }
            }
        ));
        assert!(matches!(
            book.sync_state(),
            SyncState::Dirty {
                reason: DirtyReason::HashMismatch { .. },
                ..
            }
        ));
        assert_eq!(book.resync_observed_watermark(), Some("110"));
    }

    #[test]
    fn failed_replay_is_transactional_and_preserves_the_full_recovery_queue() {
        let mut initial =
            signed_snapshot("100", vec![level("0.3", "10")], vec![level("0.7", "30")]);
        initial.last_trade_price = Some(price("0.160").into());
        initial.hash = generate_orderbook_summary_hash(&initial).unwrap();
        let mut authority = OrderBook::from_book_snapshot(&initial);
        let mut incomplete = change("110", "0.4", "11", Side::Buy, None);
        apply_unchecked(&mut authority, &incomplete);
        authority.last_trade_price = Some(price("0.820").into());
        let mut missing = change("110", "0.6", "31", Side::Sell, None);
        apply_unchecked(&mut authority, &missing);
        let intermediate_hash = authority.calculate_hash().unwrap();
        incomplete.price_changes[0].hash = Some(intermediate_hash);
        missing.price_changes[0].hash = incomplete.price_changes[0].hash.clone();
        let mut final_event = change("120", "0.5", "12", Side::Buy, None);
        apply_unchecked(&mut authority, &final_event);
        authority.last_trade_price = Some(price("0.770").into());
        let final_hash = authority.calculate_hash().unwrap();
        final_event.price_changes[0].hash = Some(final_hash.clone());

        let mut wrong_base = initial.clone();
        wrong_base.bids = vec![level("0.2", "99")];
        wrong_base.min_order_size = size("200");
        wrong_base.tick_size = price("0.001");
        wrong_base.last_trade_price = Some(price("0.440").into());
        wrong_base.hash = generate_orderbook_summary_hash(&wrong_base).unwrap();

        let mut caught_up = wrong_base.clone();
        caught_up.timestamp = "120".to_owned();
        caught_up.bids = vec![level("0.5", "12"), level("0.4", "11"), level("0.3", "10")];
        caught_up.asks = vec![level("0.6", "31"), level("0.7", "30")];
        caught_up.min_order_size = initial.min_order_size;
        caught_up.tick_size = initial.tick_size;
        caught_up.last_trade_price = Some(price("0.770").into());
        caught_up.hash = final_hash.clone();

        let mut book = OrderBook::from_book_snapshot(&initial);
        book.mark_dirty(DirtyReason::Disconnected);
        book.begin_resync("100").unwrap();
        assert!(!book.apply_tick_size_change(&TickSizeChangeEvent {
            asset_id: "asset-a".to_owned(),
            market: "market-a".to_owned(),
            old_tick_size: price("0.01"),
            new_tick_size: price("0.001"),
            timestamp: "100".to_owned(),
        }));
        assert!(book.observe_last_trade_price(&last_trade_event("0.82", "105")));
        let _ = book.apply_price_change_checked(&incomplete);
        assert!(book.observe_last_trade_price(&last_trade_event("0.77", "115")));
        let _ = book.apply_price_change_checked(&final_event);
        let baseline = book.clone();
        assert!(baseline.resync_tick_size_fence.is_some());

        assert!(matches!(
            book.complete_resync(&wrong_base),
            Ok(ApplyOutcome::Applied {
                verified: false,
                ..
            })
        ));
        assert_eq!(book.bids, baseline.bids);
        assert_eq!(book.asks, baseline.asks);
        assert_eq!(book.min_order_size, baseline.min_order_size);
        assert_eq!(book.tick_size, baseline.tick_size);
        assert_eq!(book.last_trade_price, baseline.last_trade_price);
        assert_eq!(
            book.last_trade_event_timestamp,
            baseline.last_trade_event_timestamp
        );
        assert_eq!(book.resync_events, baseline.resync_events);
        assert_eq!(book.resync_tick_size_fence, baseline.resync_tick_size_fence);
        assert_eq!(
            book.resync_observed_hash.as_deref(),
            Some(final_hash.as_str())
        );
        assert!(matches!(book.sync_state(), SyncState::Dirty { .. }));

        book.begin_resync("120").unwrap();
        assert!(matches!(
            book.complete_resync(&caught_up),
            Ok(ApplyOutcome::Applied { verified: true, .. })
        ));
        assert_eq!(book.calculate_hash().unwrap(), caught_up.hash);
        assert_eq!(book.resync_tick_size_fence, None);
    }

    #[test]
    fn dirty_last_trade_is_staged_before_resync_delta_without_raising_depth_floor() {
        let mut snapshot =
            signed_snapshot("100", vec![level("0.3", "10")], vec![level("0.7", "30")]);
        snapshot.last_trade_price = Some(price("0.160").into());
        snapshot.hash = generate_orderbook_summary_hash(&snapshot).unwrap();
        let mut book = OrderBook::from_book_snapshot(&snapshot);
        let mut authority = book.clone();
        let mut event = change("110", "0.4", "11", Side::Buy, None);
        apply_unchecked(&mut authority, &event);
        authority.last_trade_price = Some(price("0.820").into());
        event.price_changes[0].hash = Some(authority.calculate_hash().unwrap());

        book.mark_dirty(DirtyReason::Disconnected);
        assert!(book.observe_last_trade_price(&last_trade_event("0.82", "120")));
        assert_eq!(book.resync_observed_watermark(), Some("100"));
        book.begin_resync("100").unwrap();
        let _ = book.apply_price_change_checked(&event);
        assert!(matches!(
            book.complete_resync(&snapshot),
            Ok(ApplyOutcome::Applied { verified: true, .. })
        ));
        assert!(book
            .last_trade_price_wire()
            .unwrap()
            .wire_eq(price("0.820").into()));
        assert_eq!(book.resync_observed_watermark(), None);
    }

    #[test]
    fn resync_replays_multiple_last_trade_notifications_in_arrival_order() {
        let mut snapshot =
            signed_snapshot("100", vec![level("0.3", "10")], vec![level("0.7", "30")]);
        snapshot.last_trade_price = Some(price("0.160").into());
        snapshot.hash = generate_orderbook_summary_hash(&snapshot).unwrap();
        let mut authority = OrderBook::from_book_snapshot(&snapshot);
        let mut first = change("110", "0.4", "11", Side::Buy, None);
        apply_unchecked(&mut authority, &first);
        authority.last_trade_price = Some(price("0.820").into());
        first.price_changes[0].hash = Some(authority.calculate_hash().unwrap());
        let mut second = change("120", "0.5", "12", Side::Buy, None);
        apply_unchecked(&mut authority, &second);
        authority.last_trade_price = Some(price("0.770").into());
        let final_hash = authority.calculate_hash().unwrap();
        second.price_changes[0].hash = Some(final_hash.clone());

        let mut book = OrderBook::from_book_snapshot(&snapshot);
        book.mark_dirty(DirtyReason::Disconnected);
        book.begin_resync("100").unwrap();
        assert!(book.observe_last_trade_price(&last_trade_event("0.82", "105")));
        let _ = book.apply_price_change_checked(&first);
        assert!(book.observe_last_trade_price(&last_trade_event("0.77", "115")));
        let _ = book.apply_price_change_checked(&second);

        assert!(matches!(
            book.complete_resync(&snapshot),
            Ok(ApplyOutcome::Applied { verified: true, .. })
        ));
        assert_eq!(book.calculate_hash().unwrap(), final_hash);
        assert!(book
            .last_trade_price_wire()
            .unwrap()
            .wire_eq(price("0.770").into()));
    }

    #[test]
    fn dirty_recovery_replays_all_last_trade_notifications_in_arrival_order() {
        let mut initial =
            signed_snapshot("100", vec![level("0.3", "10")], vec![level("0.7", "30")]);
        initial.last_trade_price = Some(price("0.160").into());
        initial.hash = generate_orderbook_summary_hash(&initial).unwrap();
        let mut authority = OrderBook::from_book_snapshot(&initial);

        let mut cutoff = change("110", "0.35", "10", Side::Buy, None);
        apply_unchecked(&mut authority, &cutoff);
        let cutoff_hash = authority.calculate_hash().unwrap();
        cutoff.price_changes[0].hash = Some(cutoff_hash.clone());
        let mut after_cutoff = initial.clone();
        after_cutoff.timestamp = "110".to_owned();
        after_cutoff.bids = vec![level("0.35", "10"), level("0.3", "10")];
        after_cutoff.hash = cutoff_hash;

        let mut first = change("110", "0.4", "11", Side::Buy, None);
        apply_unchecked(&mut authority, &first);
        authority.last_trade_price = Some(price("0.820").into());
        first.price_changes[0].hash = Some(authority.calculate_hash().unwrap());
        let mut second = change("110", "0.5", "12", Side::Buy, None);
        apply_unchecked(&mut authority, &second);
        authority.last_trade_price = Some(price("0.770").into());
        let final_hash = authority.calculate_hash().unwrap();
        second.price_changes[0].hash = Some(final_hash.clone());

        let mut book = OrderBook::from_book_snapshot(&initial);
        book.mark_dirty(DirtyReason::ExternalMark);
        let _ = book.apply_price_change_checked(&cutoff);
        assert!(book.observe_last_trade_price(&last_trade_event("0.82", "105")));
        let _ = book.apply_price_change_checked(&first);
        assert!(book.observe_last_trade_price(&last_trade_event("0.77", "106")));
        let _ = book.apply_price_change_checked(&second);
        book.begin_resync("110").unwrap();

        assert!(matches!(
            book.complete_resync(&after_cutoff),
            Ok(ApplyOutcome::Applied { verified: true, .. })
        ));
        assert_eq!(book.calculate_hash().unwrap(), final_hash);
        assert!(book
            .last_trade_price_wire()
            .unwrap()
            .wire_eq(price("0.770").into()));
    }

    #[test]
    fn current_session_ws_hash_chain_proves_only_a_strict_prior_state() {
        let initial = signed_snapshot("100", vec![level("0.3", "10")], vec![level("0.7", "30")]);
        let mut authority = OrderBook::from_book_snapshot(&initial);
        let mut first = change("110", "0.4", "11", Side::Buy, None);
        apply_unchecked(&mut authority, &first);
        let first_hash = authority.calculate_hash().unwrap();
        first.price_changes[0].hash = Some(first_hash.clone());
        let mut second = change("110", "0.6", "31", Side::Sell, None);
        apply_unchecked(&mut authority, &second);
        let second_hash = authority.calculate_hash().unwrap();
        second.price_changes[0].hash = Some(second_hash.clone());

        let mut book = OrderBook::from_book_snapshot(&initial);
        assert!(matches!(
            book.apply_price_change_checked(&first),
            ApplyOutcome::Applied { verified: true, .. }
        ));
        assert!(matches!(
            book.apply_price_change_checked(&second),
            ApplyOutcome::Applied { verified: true, .. }
        ));
        assert!(book.rest_hash_is_prior_verified_ws_state("110", &first_hash, &second_hash));
        assert!(!book.rest_hash_is_prior_verified_ws_state("110", &second_hash, &second_hash));

        book.invalidate_resync_replay_proof();
        assert!(!book.rest_hash_is_prior_verified_ws_state("110", &first_hash, &second_hash));
    }

    #[test]
    fn continuity_gap_cannot_accept_a_conflicting_same_timestamp_snapshot() {
        let initial = signed_snapshot("100", vec![level("0.3", "10")], vec![level("0.7", "30")]);
        let conflicting =
            signed_snapshot("100", vec![level("0.4", "40")], vec![level("0.6", "60")]);
        let mut book = OrderBook::from_book_snapshot(&initial);

        book.mark_dirty_preserving_verified_floor(DirtyReason::Disconnected);
        book.begin_resync("100").unwrap();
        assert!(matches!(
            book.complete_resync(&conflicting),
            Ok(ApplyOutcome::Applied {
                verified: false,
                ..
            })
        ));
        assert!(matches!(
            book.sync_state(),
            SyncState::Dirty {
                reason: DirtyReason::AmbiguousResyncCutoff { .. },
                ..
            }
        ));
        assert_eq!(book.calculate_hash().unwrap(), initial.hash);
    }

    #[test]
    fn fresh_ws_session_snapshot_preserves_tick_fence() {
        let initial = signed_snapshot("100", vec![level("0.3", "10")], vec![level("0.7", "30")]);
        let tick = TickSizeChangeEvent {
            asset_id: initial.asset_id.clone(),
            market: initial.market.clone(),
            old_tick_size: price("0.01"),
            new_tick_size: price("0.001"),
            timestamp: "200".to_owned(),
        };
        for (tick_before_disconnect, resyncing) in
            [(false, false), (false, true), (true, false), (true, true)]
        {
            for (timestamp, tick_size, accepted) in [
                ("150", "0.01", false),
                ("150", "0.001", false),
                ("200", "0.01", false),
                ("200", "0.0010", false),
                ("200", "0.001", true),
                ("201", "0.01", true),
            ] {
                let mut book = OrderBook::from_book_snapshot(&initial);
                if tick_before_disconnect {
                    assert!(book.apply_tick_size_change(&tick));
                }
                book.mark_transport_disconnected();
                if !tick_before_disconnect {
                    assert!(!book.apply_tick_size_change(&tick));
                }
                if resyncing {
                    book.begin_resync("100").unwrap();
                }
                let before_hash = book.calculate_hash().unwrap();
                let mut snapshot = signed_snapshot(
                    timestamp,
                    vec![level("0.4", "40")],
                    vec![level("0.6", "60")],
                );
                snapshot.tick_size = price(tick_size);
                snapshot.hash = generate_orderbook_summary_hash(&snapshot).unwrap();
                let outcome = book.complete_ws_session_snapshot(&snapshot).unwrap();
                assert_eq!(
                    book.verified_view().is_ok(),
                    accepted,
                    "{timestamp}/{tick_size}"
                );
                assert_eq!(
                    matches!(outcome, ApplyOutcome::Applied { verified: true, .. }),
                    accepted
                );
                if accepted {
                    assert_eq!(book.calculate_hash().unwrap(), snapshot.hash);
                    // Successful recovery clears the old fence, not future announcements.
                    let mut later_tick = tick.clone();
                    later_tick.timestamp = "300".to_owned();
                    assert!(book.apply_tick_size_change(&later_tick));
                    assert!(book.verified_view().is_err());
                } else {
                    assert_eq!(book.timestamp(), Some("100"));
                    assert_eq!(book.calculate_hash().unwrap(), before_hash);
                    snapshot.timestamp = "200".to_owned();
                    snapshot.tick_size = tick.new_tick_size;
                    snapshot.hash = generate_orderbook_summary_hash(&snapshot).unwrap();
                    assert!(matches!(
                        book.complete_ws_session_snapshot(&snapshot).unwrap(),
                        ApplyOutcome::Applied { verified: true, .. }
                    ));
                }
            }
        }
    }

    #[test]
    fn fresh_ws_session_snapshot_arbitrates_same_timestamp_without_rest_rollback_escape() {
        let initial = signed_snapshot("100", vec![level("0.3", "10")], vec![level("0.7", "30")]);
        let fresh_ws = signed_snapshot("100", vec![level("0.4", "40")], vec![level("0.6", "60")]);

        let mut rest_path = OrderBook::from_book_snapshot(&initial);
        rest_path.mark_dirty_preserving_verified_floor(DirtyReason::Disconnected);
        rest_path.begin_resync("100").unwrap();
        assert!(matches!(
            rest_path.complete_resync(&fresh_ws),
            Ok(ApplyOutcome::Applied {
                verified: false,
                ..
            })
        ));
        assert!(!rest_path.sync_state().is_synced());
        assert_eq!(rest_path.calculate_hash().unwrap(), initial.hash);

        let mut ws_path = OrderBook::from_book_snapshot(&initial);
        ws_path.mark_dirty_preserving_verified_floor(DirtyReason::Disconnected);
        assert!(matches!(
            ws_path.complete_ws_session_snapshot(&fresh_ws),
            Ok(ApplyOutcome::Applied { verified: true, .. })
        ));
        assert!(ws_path.sync_state().is_synced());
        assert_eq!(ws_path.calculate_hash().unwrap(), fresh_ws.hash);
        assert!(ws_path.verified_ws_hash_chain().is_empty());
    }

    #[test]
    fn all_legal_cross_state_transitions_have_explicit_paths() {
        let initial = signed_snapshot("100", vec![level("0.3", "10")], vec![level("0.7", "30")]);
        let recovered = signed_snapshot("200", vec![level("0.4", "40")], vec![level("0.6", "60")]);
        let mut book = OrderBook::from_book_snapshot(&initial);

        // Synced -> Dirty; Dirty -> Dirty preserves the first fault interval.
        book.mark_dirty(DirtyReason::ExternalMark);
        let first_state = book.sync_state().clone();
        book.mark_dirty(DirtyReason::Disconnected);
        assert_eq!(book.sync_state(), &first_state);

        // Dirty -> Resyncing -> Dirty.
        book.begin_resync("150").unwrap();
        book.mark_dirty(DirtyReason::Disconnected);
        assert_eq!(book.sync_state().kind(), SyncStateKind::Dirty);

        // Dirty -> Resyncing -> Synced.
        book.begin_resync("150").unwrap();
        book.complete_resync(&recovered).unwrap();
        assert_eq!(book.sync_state().kind(), SyncStateKind::Synced);
    }

    #[test]
    fn illegal_state_transitions_and_live_updates_are_rejected() {
        let snapshot = signed_snapshot("100", vec![level("0.3", "10")], vec![level("0.7", "30")]);
        let mut book = OrderBook::from_book_snapshot(&snapshot);

        assert_eq!(
            book.begin_resync("101"),
            Err(TransitionError::BeginResyncRequiresDirty {
                current: SyncStateKind::Synced
            })
        );
        assert_eq!(
            book.complete_resync(&snapshot),
            Err(TransitionError::CompleteResyncRequiresResyncing {
                current: SyncStateKind::Synced
            })
        );

        book.mark_dirty(DirtyReason::ExternalMark);
        assert_eq!(
            book.apply_price_change_checked(&change("101", "0.4", "11", Side::Buy, Some("unused"))),
            ApplyOutcome::Rejected {
                reason: ApplyRejection::NotSynced {
                    current: SyncStateKind::Dirty
                }
            }
        );
        assert_eq!(
            book.apply_book_snapshot_checked(&snapshot),
            ApplyOutcome::Rejected {
                reason: ApplyRejection::NotSynced {
                    current: SyncStateKind::Dirty
                }
            }
        );
        assert_eq!(
            book.complete_resync(&snapshot),
            Err(TransitionError::CompleteResyncRequiresResyncing {
                current: SyncStateKind::Dirty
            })
        );
        book.begin_resync("101").unwrap();
        assert_eq!(
            book.begin_resync("102"),
            Err(TransitionError::BeginResyncRequiresDirty {
                current: SyncStateKind::Resyncing
            })
        );
        assert_eq!(
            book.apply_book_snapshot_checked(&snapshot),
            ApplyOutcome::Rejected {
                reason: ApplyRejection::NotSynced {
                    current: SyncStateKind::Resyncing
                }
            }
        );
        assert_eq!(
            book.apply_price_change_checked(&change("102", "0.4", "11", Side::Buy, Some("unused"))),
            ApplyOutcome::Rejected {
                reason: ApplyRejection::NotSynced {
                    current: SyncStateKind::Resyncing
                }
            }
        );
    }

    #[test]
    fn price_change_hash_selects_direct_or_complementary_last_trade_metadata() {
        for (book_price, sibling_price, summary_last_trade) in
            [("0.79", "0.21", "0.790"), ("0.82", "0.18", "0.180")]
        {
            let mut initial =
                signed_snapshot("100", vec![level("0.3", "10")], vec![level("0.7", "30")]);
            initial.last_trade_price = Some(price("0.160").into());
            initial.hash = generate_orderbook_summary_hash(&initial).unwrap();
            let mut book = OrderBook::from_book_snapshot(&initial);
            let mut authority = book.clone();

            let mut event = PriceChangeEvent {
                market: "market-a".to_owned(),
                price_changes: vec![
                    PriceChange {
                        asset_id: "asset-a".to_owned(),
                        price: price(book_price),
                        size: size("11"),
                        side: Side::Sell,
                        hash: None,
                        best_bid: None,
                        best_ask: None,
                    },
                    PriceChange {
                        asset_id: "asset-b".to_owned(),
                        price: price(sibling_price),
                        size: size("11"),
                        side: Side::Buy,
                        hash: Some("sibling-hash".to_owned()),
                        best_bid: None,
                        best_ask: None,
                    },
                ],
                timestamp: "110".to_owned(),
            };
            apply_unchecked(&mut authority, &event);
            authority.last_trade_price = Some(price(summary_last_trade).into());
            let expected_hash = authority.calculate_hash().unwrap();
            event.price_changes[0].hash = Some(expected_hash.clone());

            assert_eq!(
                book.apply_price_change_checked(&event),
                ApplyOutcome::Applied {
                    levels: 1,
                    verified: true
                }
            );
            assert_eq!(book.calculate_hash().unwrap(), expected_hash);
            assert_eq!(
                serde_json::to_string(&book.last_trade_price_wire().unwrap()).unwrap(),
                format!("\"{summary_last_trade}\"")
            );
            assert_eq!(book.counters().hash_verifications_failed, 0);
        }
    }

    #[test]
    fn last_trade_candidate_survives_across_one_pending_batch() {
        let mut initial =
            signed_snapshot("100", vec![level("0.3", "10")], vec![level("0.7", "30")]);
        initial.last_trade_price = Some(price("0.160").into());
        initial.hash = generate_orderbook_summary_hash(&initial).unwrap();
        let mut book = OrderBook::from_book_snapshot(&initial);
        let mut authority = book.clone();

        let mut first = PriceChangeEvent {
            market: "market-a".to_owned(),
            price_changes: vec![
                PriceChange {
                    asset_id: "asset-a".to_owned(),
                    price: price("0.4"),
                    size: size("11"),
                    side: Side::Buy,
                    hash: None,
                    best_bid: None,
                    best_ask: None,
                },
                PriceChange {
                    asset_id: "asset-b".to_owned(),
                    price: price("0.83"),
                    size: size("11"),
                    side: Side::Sell,
                    hash: Some("sibling-hash".to_owned()),
                    best_bid: None,
                    best_ask: None,
                },
            ],
            timestamp: "110".to_owned(),
        };
        let mut second = change("110", "0.6", "31", Side::Sell, None);
        apply_unchecked(&mut authority, &first);
        apply_unchecked(&mut authority, &second);
        authority.last_trade_price = Some(price("0.830").into());
        let expected_hash = authority.calculate_hash().unwrap();
        first.price_changes[0].hash = Some(expected_hash.clone());
        second.price_changes[0].hash = Some(expected_hash.clone());

        let _ = book.apply_price_change_checked(&first);
        let _ = book.apply_price_change_checked(&second);
        assert_eq!(book.sync_state().kind(), SyncStateKind::Pending);
        assert_eq!(
            book.finalize_pending_batch(),
            BatchFinalizeOutcome::Verified {
                hash: expected_hash
            }
        );
        assert_eq!(
            serde_json::to_string(&book.last_trade_price_wire().unwrap()).unwrap(),
            "\"0.830\""
        );
    }

    #[test]
    fn prior_last_trade_notification_supplies_candidates_to_next_hash() {
        let mut initial =
            signed_snapshot("100", vec![level("0.3", "10")], vec![level("0.7", "30")]);
        initial.last_trade_price = Some(price("0.160").into());
        initial.hash = generate_orderbook_summary_hash(&initial).unwrap();
        let mut book = OrderBook::from_book_snapshot(&initial);
        let mut authority = book.clone();

        assert!(book.observe_last_trade_price(&last_trade_event("0.82", "105")));
        let mut event = change("110", "0.4", "11", Side::Buy, None);
        apply_unchecked(&mut authority, &event);
        authority.last_trade_price = Some(price("0.180").into());
        let expected_hash = authority.calculate_hash().unwrap();
        event.price_changes[0].hash = Some(expected_hash);

        assert!(matches!(
            book.apply_price_change_checked(&event),
            ApplyOutcome::Applied { verified: true, .. }
        ));
        assert_eq!(
            serde_json::to_string(&book.last_trade_price_wire().unwrap()).unwrap(),
            "\"0.180\""
        );
        assert!(book.observe_last_trade_price(&last_trade_event("0.82", "115")));
        assert!(book.sync_state().is_synced());
    }

    #[test]
    fn numeric_last_trade_match_does_not_discard_distinct_summary_spelling() {
        let mut initial =
            signed_snapshot("100", vec![level("0.3", "10")], vec![level("0.7", "30")]);
        initial.last_trade_price = Some(price("0.79").into());
        initial.hash = generate_orderbook_summary_hash(&initial).unwrap();
        let mut book = OrderBook::from_book_snapshot(&initial);
        let mut authority = book.clone();

        assert!(book.observe_last_trade_price(&last_trade_event("0.79", "105")));
        let mut event = change("110", "0.4", "11", Side::Buy, None);
        apply_unchecked(&mut authority, &event);
        authority.last_trade_price = Some(price("0.790").into());
        let expected_hash = authority.calculate_hash().unwrap();
        event.price_changes[0].hash = Some(expected_hash.clone());

        assert_eq!(
            book.apply_price_change_checked(&event),
            ApplyOutcome::Applied {
                levels: 1,
                verified: true
            }
        );
        assert_eq!(book.calculate_hash().unwrap(), expected_hash);
        assert!(book
            .last_trade_price_wire()
            .unwrap()
            .wire_eq(price("0.790").into()));
    }

    #[test]
    fn hashless_increment_is_applied_but_fails_closed() {
        let snapshot = signed_snapshot("100", vec![level("0.3", "10")], vec![level("0.7", "30")]);
        let mut book = OrderBook::from_book_snapshot(&snapshot);

        assert_eq!(
            book.apply_price_change_checked(&change("110", "0.4", "11", Side::Buy, None)),
            ApplyOutcome::Applied {
                levels: 1,
                verified: false
            }
        );
        assert_eq!(book.best_bid(), Some(level("0.4", "11")));
        assert!(matches!(
            book.sync_state(),
            SyncState::Dirty {
                reason: DirtyReason::MissingHash,
                ..
            }
        ));
        assert_eq!(book.counters().unverified_events, 1);
    }

    #[test]
    fn hashless_snapshot_is_installed_but_never_claims_synced() {
        let event = BookEvent {
            asset_id: "asset-a".to_owned(),
            market: "market-a".to_owned(),
            bids: vec![level("0.3", "10")],
            asks: vec![level("0.7", "30")],
            timestamp: "100".to_owned(),
            hash: None,
            min_order_size: Some(size("100")),
            tick_size: Some(price("0.01")),
            neg_risk: Some(false),
            last_trade_price: Some(price("0.5").into()),
        };

        let book = OrderBook::from_book_snapshot(&event);

        assert_eq!(book.best_bid(), Some(level("0.3", "10")));
        assert!(matches!(
            book.sync_state(),
            SyncState::Dirty {
                reason: DirtyReason::MissingHash,
                ..
            }
        ));
        assert_eq!(book.counters().unverified_events, 1);
    }

    #[test]
    fn websocket_snapshot_without_hash_metadata_is_dirty_not_false_synced() {
        let event = BookEvent {
            asset_id: "asset-a".to_owned(),
            market: "market-a".to_owned(),
            bids: vec![level("0.3", "10")],
            asks: vec![level("0.7", "30")],
            timestamp: "100".to_owned(),
            hash: Some("server-hash".to_owned()),
            min_order_size: None,
            tick_size: None,
            neg_risk: None,
            last_trade_price: None,
        };

        let book = OrderBook::from_book_snapshot(&event);

        assert!(matches!(
            book.sync_state(),
            SyncState::Dirty {
                reason: DirtyReason::HashUnavailable { .. },
                ..
            }
        ));
        assert_eq!(book.counters().unverified_events, 1);
    }

    #[test]
    fn conflicting_hashes_reject_event_before_mutation() {
        let snapshot = signed_snapshot("100", vec![level("0.3", "10")], vec![level("0.7", "30")]);
        let mut book = OrderBook::from_book_snapshot(&snapshot);
        let mut event = change("110", "0.4", "11", Side::Buy, Some("hash-a"));
        event.price_changes.push(PriceChange {
            asset_id: "asset-a".to_owned(),
            price: price("0.6"),
            size: size("31"),
            side: Side::Sell,
            hash: Some("hash-b".to_owned()),
            best_bid: Some(price("0.4")),
            best_ask: Some(price("0.6")),
        });

        assert_eq!(
            book.apply_price_change_checked(&event),
            ApplyOutcome::Rejected {
                reason: ApplyRejection::ConflictingHashes
            }
        );
        assert_eq!(book.best_bid(), Some(level("0.3", "10")));
        assert_eq!(book.best_ask(), Some(level("0.7", "30")));
        assert_eq!(book.resync_observed_watermark(), Some("110"));
    }

    #[test]
    fn ordinary_reads_remain_available_while_dirty() {
        let snapshot = signed_snapshot("100", vec![level("0.7", "7")], vec![level("0.6", "6")]);
        let mut book = OrderBook::from_book_snapshot(&snapshot);
        book.mark_dirty(DirtyReason::ExternalMark);

        assert_eq!(book.best_bid(), Some(level("0.7", "7")));
        assert_eq!(book.best_ask(), Some(level("0.6", "6")));
        assert!(book.is_crossed());
        assert_eq!(book.spread(), None);
        assert!(book.verified_view().is_err());
        assert!(book.dirty_for().is_some());
    }
}
