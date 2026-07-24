//! Hash-verified in-memory order book for one Polymarket outcome asset.

#![deny(missing_docs)]
#![forbid(unsafe_code)]

use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::error::Error;
use std::fmt;
use std::time::{Duration, Instant};

use pm_core::types::events::{BookEvent, PriceChangeEvent, Side, TickSizeChangeEvent};
use pm_core::types::rest::OrderBookResponse;
use pm_core::types::{BookLevel, LastTradePrice, Price, Size};
use serde::Serialize;
use sha1::{Digest, Sha1};

pub mod replay;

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

/// Stable name for one of the three synchronization states.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SyncStateKind {
    /// Hash-verified and eligible for fail-closed reads.
    Synced,
    /// Known unsafe until a controlled resync completes.
    Dirty,
    /// A controlled snapshot rebase is in progress.
    Resyncing,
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
    /// An incremental event moved backward relative to the current engine timestamp.
    StaleEvent {
        /// Timestamp already installed on the local book.
        current_timestamp: String,
        /// Timestamp carried by the rejected event.
        event_timestamp: String,
    },
    /// The market-data connection was lost.
    Disconnected,
    /// A snapshot was older than the accepted watermark.
    SnapshotRollback {
        /// Current timestamp or explicit resync epoch used as the watermark.
        current_timestamp: String,
        /// Timestamp carried by the rejected snapshot.
        snapshot_timestamp: String,
    },
    /// An upper layer explicitly invalidated the book.
    ExternalMark,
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
}

/// Synchronization state attached to every order-book read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SyncState {
    /// The current state passed a full summary-hash check.
    Synced {
        /// Most recent locally verified server hash.
        last_verified_hash: String,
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
    /// An incremental timestamp moved backward.
    StaleEvent,
    /// A snapshot timestamp moved backward.
    SnapshotRollback,
    /// One event contained incompatible hashes for the same asset.
    ConflictingHashes,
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
            SyncState::Dirty { .. } | SyncState::Resyncing { .. } => {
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

/// Aggregated bid and ask state for one outcome asset.
///
/// Ordinary read methods remain available while Dirty or Resyncing for observability. Trading
/// callers should use OrderBook::verified_view and fail closed when it returns the current state
/// as an error.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OrderBook {
    asset_id: String,
    market: String,
    timestamp: Option<String>,
    min_order_size: Option<Size>,
    tick_size: Option<Price>,
    neg_risk: Option<bool>,
    last_trade_price: Option<LastTradePrice>,
    last_event_hash: Option<String>,
    bids: BTreeMap<Price, Size>,
    asks: BTreeMap<Price, Size>,
    bid_hash_order: LevelOrder,
    ask_hash_order: LevelOrder,
    sync_state: SyncState,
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
            last_event_hash: None,
            bids: BTreeMap::new(),
            asks: BTreeMap::new(),
            bid_hash_order: LevelOrder::Descending,
            ask_hash_order: LevelOrder::Ascending,
            sync_state: SyncState::Resyncing {
                epoch: String::new(),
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

    /// Creates a book and treats the supplied complete snapshot as its initial resync result.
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

    /// Applies a live snapshot only while Synced, rejecting rollback or recovery shortcuts.
    ///
    /// Dirty and Resyncing books require begin_resync followed by complete_resync. A successfully
    /// installed snapshot must still pass the official hash before the state remains Synced.
    #[must_use]
    pub fn apply_book_snapshot_checked(
        &mut self,
        snapshot: &(impl BookSnapshot + ?Sized),
    ) -> ApplyOutcome {
        if !self.sync_state.is_synced() {
            return self.reject_not_synced();
        }

        if self.snapshot_is_older(snapshot.timestamp(), self.timestamp.as_deref()) {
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

    /// Applies an incremental event only to a Synced book and verifies the resulting full hash.
    #[must_use]
    pub fn apply_price_change_checked(&mut self, event: &PriceChangeEvent) -> ApplyOutcome {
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
        if !self.sync_state.is_synced() {
            return self.reject_not_synced();
        }

        if self.snapshot_is_older(&event.timestamp, self.timestamp.as_deref()) {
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
            return ApplyOutcome::Applied {
                levels: matching_count,
                verified: false,
            };
        }

        self.verify_after_mutation(expected_hash.as_deref(), matching_count)
    }

    /// Applies a matching tick-size event.
    ///
    /// Tick-size events carry no full-book hash. A matching event is therefore installed only on
    /// a Synced book and immediately marks it Dirty(MissingHash), forcing a verified rebase before
    /// trading resumes.
    pub fn apply_tick_size_change(&mut self, event: &TickSizeChangeEvent) -> bool {
        if event.asset_id != self.asset_id || event.market != self.market {
            return false;
        }
        if !self.sync_state.is_synced() {
            self.counters.rejected_events += 1;
            return false;
        }
        if self.snapshot_is_older(&event.timestamp, self.timestamp.as_deref()) {
            let reason = DirtyReason::StaleEvent {
                current_timestamp: self.timestamp.clone().unwrap_or_default(),
                event_timestamp: event.timestamp.clone(),
            };
            self.counters.rejected_events += 1;
            self.mark_dirty(reason);
            return false;
        }

        self.tick_size = Some(event.new_tick_size);
        self.timestamp = Some(event.timestamp.clone());
        self.counters.unverified_events += 1;
        self.mark_dirty(DirtyReason::MissingHash);
        true
    }

    /// Marks a Synced or Resyncing book Dirty.
    ///
    /// Re-marking an already Dirty book preserves the original reason and start time, so metrics
    /// measure one continuous unsafe interval and root-cause evidence is not overwritten.
    pub fn mark_dirty(&mut self, reason: DirtyReason) {
        if matches!(self.sync_state, SyncState::Dirty { .. }) {
            return;
        }
        self.sync_state = SyncState::Dirty {
            reason,
            since: Instant::now(),
        };
    }

    /// Starts a controlled resync from Dirty.
    ///
    /// Synced callers must explicitly mark the book dirty first; a second begin while already
    /// Resyncing is rejected rather than silently changing the epoch.
    pub fn begin_resync(&mut self, epoch: impl Into<String>) -> Result<(), TransitionError> {
        if !matches!(self.sync_state, SyncState::Dirty { .. }) {
            return Err(TransitionError::BeginResyncRequiresDirty {
                current: self.sync_state.kind(),
            });
        }
        self.sync_state = SyncState::Resyncing {
            epoch: epoch.into(),
        };
        Ok(())
    }

    /// Completes a controlled rebase by installing and verifying one full snapshot.
    ///
    /// A numeric or canonical ISO-8601 epoch acts as a lower timestamp bound. Hash mismatch,
    /// missing hash, or incomplete hash metadata transitions to Dirty instead of returning Synced.
    pub fn complete_resync(
        &mut self,
        snapshot: &(impl BookSnapshot + ?Sized),
    ) -> Result<ApplyOutcome, TransitionError> {
        if !matches!(self.sync_state, SyncState::Resyncing { .. }) {
            return Err(TransitionError::CompleteResyncRequiresResyncing {
                current: self.sync_state.kind(),
            });
        }
        Ok(self.install_resync_snapshot(snapshot))
    }

    /// Computes the official summary hash from the current local book.
    ///
    /// The bid/ask direction learned from the last full snapshot is retained because the official
    /// Python algorithm hashes array order exactly rather than sorting inside the hash function.
    pub fn calculate_hash(&self) -> Result<String, BookHashError> {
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
        let last_trade_price = self
            .last_trade_price
            .ok_or(BookHashError::MissingField("last_trade_price"))?;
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
            SyncState::Synced { .. } | SyncState::Resyncing { .. } => None,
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

    /// Returns the timestamp of the last installed snapshot or matching event.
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

    /// Returns the most recently observed non-empty server hash.
    #[must_use]
    pub fn last_event_hash(&self) -> Option<&str> {
        self.last_event_hash.as_deref()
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
            SyncState::Synced { .. } | SyncState::Dirty { .. } => {
                unreachable!("install_resync_snapshot requires Resyncing")
            }
        };
        if !epoch.is_empty() && self.snapshot_is_older(snapshot.timestamp(), Some(&epoch)) {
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
        self.install_snapshot(snapshot);
        self.verify_after_mutation(snapshot.hash(), self.level_count())
    }

    fn install_snapshot(&mut self, snapshot: &(impl BookSnapshot + ?Sized)) {
        let same_instrument =
            self.asset_id == snapshot.asset_id() && self.market == snapshot.market();
        let retained_min_order_size = same_instrument.then_some(self.min_order_size).flatten();
        let retained_tick_size = same_instrument.then_some(self.tick_size).flatten();
        let retained_neg_risk = same_instrument.then_some(self.neg_risk).flatten();
        let retained_last_trade_price = same_instrument.then_some(self.last_trade_price).flatten();
        let retained_bid_order = same_instrument.then_some(self.bid_hash_order);
        let retained_ask_order = same_instrument.then_some(self.ask_hash_order);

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
        self.last_trade_price = snapshot.last_trade_price().or(retained_last_trade_price);
        self.last_event_hash = non_empty_hash(snapshot.hash()).map(str::to_owned);
        self.bid_hash_order = LevelOrder::infer(snapshot.bids())
            .or(retained_bid_order)
            .unwrap_or(LevelOrder::Descending);
        self.ask_hash_order = LevelOrder::infer(snapshot.asks())
            .or(retained_ask_order)
            .unwrap_or(LevelOrder::Ascending);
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

        match self.calculate_hash() {
            Ok(actual) if actual == expected_hash => {
                self.counters.hash_verifications_succeeded += 1;
                self.sync_state = SyncState::Synced {
                    last_verified_hash: actual,
                };
                ApplyOutcome::Applied {
                    levels,
                    verified: true,
                }
            }
            Ok(actual) => {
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
            Err(error) => {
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

    fn reject_not_synced(&mut self) -> ApplyOutcome {
        let current = self.sync_state.kind();
        self.counters.rejected_events += 1;
        ApplyOutcome::Rejected {
            reason: ApplyRejection::NotSynced { current },
        }
    }

    fn snapshot_is_older(&self, incoming: &str, current: Option<&str>) -> bool {
        current
            .and_then(|current| compare_timestamps(incoming, current))
            .is_some_and(|ordering| ordering == Ordering::Less)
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

fn compare_timestamps(left: &str, right: &str) -> Option<Ordering> {
    match (left.parse::<u128>(), right.parse::<u128>()) {
        (Ok(left), Ok(right)) => Some(left.cmp(&right)),
        _ if looks_like_canonical_iso8601(left) && looks_like_canonical_iso8601(right) => {
            Some(left.cmp(right))
        }
        _ => None,
    }
}

fn looks_like_canonical_iso8601(value: &str) -> bool {
    value.len() >= 20 && value.as_bytes().get(4) == Some(&b'-') && value.contains('T')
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
    use pm_core::types::events::{PriceChange, PriceChangeEvent};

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
