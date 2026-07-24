//! Deterministic JSONL replay support for [`OrderBook`](crate::OrderBook).

use std::error::Error;
use std::fmt;
use std::io::{self, BufRead};

use pm_core::types::events::{MarketEvent, MarketEventFrame};
use pm_core::types::recording::{RecordingKind, RecordingLine};
use pm_core::types::rest::OrderBookResponse;
use pm_core::types::BookLevel;

use crate::{ApplyOutcome, DirtyReason, OrderBook, SyncState, SyncStateKind, TransitionError};

/// A deterministic, wall-clock-free representation of an order book's synchronization state.
///
/// [`SyncState::Dirty`] contains an [`std::time::Instant`], which correctly supports live metrics
/// but cannot be compared across replay runs. This type retains the state and fault reason while
/// deliberately omitting that process-local instant.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReplaySyncState {
    /// The current levels passed a complete summary-hash verification.
    Synced {
        /// Most recent locally verified server hash.
        last_verified_hash: String,
    },
    /// A normal price-change batch is awaiting boundary or timeout finalization.
    Pending {
        /// Exchange timestamp identifying the batch.
        timestamp: String,
        /// Server-provided batch-final hash.
        expected_hash: String,
    },
    /// The current levels are unsafe until a controlled resync succeeds.
    Dirty {
        /// First fault in the current dirty interval.
        reason: DirtyReason,
    },
    /// A controlled full-snapshot rebase is in progress.
    Resyncing {
        /// Timestamp watermark selected for the rebase.
        epoch: String,
    },
}

impl ReplaySyncState {
    /// Copies the meaningful deterministic fields from a live synchronization state.
    #[must_use]
    pub fn from_sync_state(state: &SyncState) -> Self {
        match state {
            SyncState::Synced { last_verified_hash } => Self::Synced {
                last_verified_hash: last_verified_hash.clone(),
            },
            SyncState::Pending {
                timestamp,
                expected_hash,
                ..
            } => Self::Pending {
                timestamp: timestamp.clone(),
                expected_hash: expected_hash.clone(),
            },
            SyncState::Dirty { reason, .. } => Self::Dirty {
                reason: reason.clone(),
            },
            SyncState::Resyncing { epoch } => Self::Resyncing {
                epoch: epoch.clone(),
            },
        }
    }

    /// Returns the stable synchronization-state variant.
    #[must_use]
    pub const fn kind(&self) -> SyncStateKind {
        match self {
            Self::Synced { .. } => SyncStateKind::Synced,
            Self::Pending { .. } => SyncStateKind::Pending,
            Self::Dirty { .. } => SyncStateKind::Dirty,
            Self::Resyncing { .. } => SyncStateKind::Resyncing,
        }
    }
}

/// Result of calculating a complete hash for a captured replay snapshot.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReplayCalculatedHash {
    /// All required metadata was available and produced this hash.
    Available(String),
    /// Required hash metadata was unavailable; the value is the calculation error.
    Unavailable(String),
}

/// A deterministic, owned order-book snapshot suitable for replay assertions.
///
/// Bid levels use depth order (highest price first); ask levels use depth order (lowest price
/// first). Best levels are included explicitly because they are important replay invariants even
/// though they can also be derived from the two vectors. Hash state is represented by
/// `last_event_hash`, `calculated_hash`, and `sync_state`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReplaySnapshot {
    /// Outcome asset identifier currently bound to the book.
    pub asset_id: String,
    /// Market condition identifier currently bound to the book.
    pub market: String,
    /// Timestamp of the last installed snapshot or matching update.
    pub timestamp: Option<String>,
    /// Bid levels from best to worst.
    pub bids: Vec<BookLevel>,
    /// Ask levels from best to worst.
    pub asks: Vec<BookLevel>,
    /// Highest-priced bid, if one exists.
    pub best_bid: Option<BookLevel>,
    /// Lowest-priced ask, if one exists.
    pub best_ask: Option<BookLevel>,
    /// Most recently observed non-empty server hash.
    pub last_event_hash: Option<String>,
    /// Hash calculated from the complete captured book and metadata.
    pub calculated_hash: ReplayCalculatedHash,
    /// Deterministic synchronization state at capture time.
    pub sync_state: ReplaySyncState,
}

impl ReplaySnapshot {
    /// Captures all replay assertion fields from an order book.
    #[must_use]
    pub fn from_book(book: &OrderBook) -> Self {
        let calculated_hash = match book.calculate_hash() {
            Ok(hash) => ReplayCalculatedHash::Available(hash),
            Err(error) => ReplayCalculatedHash::Unavailable(error.to_string()),
        };

        Self {
            asset_id: book.asset_id().to_owned(),
            market: book.market().to_owned(),
            timestamp: book.timestamp().map(str::to_owned),
            bids: book.bids_by_depth().collect(),
            asks: book.asks_by_depth().collect(),
            best_bid: book.best_bid(),
            best_ask: book.best_ask(),
            last_event_hash: book.last_event_hash().map(str::to_owned),
            calculated_hash,
            sync_state: ReplaySyncState::from_sync_state(book.sync_state()),
        }
    }
}

/// Why one synchronization-state transition occurred during replay.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReplayTransitionReason {
    /// A complete hash check established the Synced state.
    HashVerified {
        /// Verified complete-book hash.
        hash: String,
    },
    /// A price-change batch is waiting for a boundary or timeout.
    BatchPending {
        /// Exchange timestamp identifying the batch.
        timestamp: String,
        /// Server-provided batch-final hash.
        expected_hash: String,
    },
    /// A fault moved the book into the Dirty state.
    BecameDirty {
        /// Integrity or ordering fault reported by the order book.
        reason: DirtyReason,
    },
    /// A REST snapshot began a controlled rebase.
    ResyncStarted {
        /// Snapshot timestamp used as the replay rebase watermark.
        epoch: String,
    },
}

/// One synchronization-state variant change observed during replay.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReplayStateTransition {
    /// One-based ordinal within this replay report.
    pub sequence: usize,
    /// One-based physical JSONL line on which the change occurred.
    pub line_number: usize,
    /// State variant before the change.
    pub from: SyncStateKind,
    /// State variant after the change.
    pub to: SyncStateKind,
    /// Deterministic reason and associated hash or fault detail.
    pub reason: ReplayTransitionReason,
}

/// Aggregate results from one JSONL replay invocation.
///
/// `applied_updates` counts events that mutated or installed book state. `rejected_updates` counts
/// events rejected before book-level mutation. `unverified_updates` is a subset of applied updates
/// whose [`ApplyOutcome`] reported `verified: false`; this includes failed hash comparisons as well
/// as updates for which verification data was unavailable. Known non-book WebSocket events and
/// events for another asset are counted separately as ignored.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReplayReport {
    /// Number of non-empty, valid recording lines processed.
    pub lines_processed: usize,
    /// Number of events that installed or mutated book state.
    pub applied_updates: u64,
    /// Number of events rejected before book-level mutation.
    pub rejected_updates: u64,
    /// Number of applied updates that did not finish hash verified.
    pub unverified_updates: u64,
    /// Number of parsed events that did not target supported state-changing book paths.
    pub ignored_updates: u64,
    /// Deterministic final synchronization state.
    pub final_state: ReplaySyncState,
    /// State-variant transitions in observation order.
    pub state_transitions: Vec<ReplayStateTransition>,
    /// Complete deterministic final snapshot.
    pub final_snapshot: ReplaySnapshot,
}

impl ReplayReport {
    /// Asserts that the final replay snapshot exactly matches an expected snapshot.
    pub fn assert_final_snapshot(
        &self,
        expected: &ReplaySnapshot,
    ) -> Result<(), SnapshotAssertionError> {
        if &self.final_snapshot == expected {
            Ok(())
        } else {
            Err(SnapshotAssertionError::new(
                expected.clone(),
                self.final_snapshot.clone(),
            ))
        }
    }
}

/// A snapshot assertion to evaluate after a specified physical JSONL line.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SnapshotExpectation {
    /// One-based physical input line after which to compare state.
    pub line_number: usize,
    /// Complete expected book, best-level, hash, and synchronization state.
    pub snapshot: ReplaySnapshot,
}

impl SnapshotExpectation {
    /// Creates a line-scoped replay snapshot expectation.
    #[must_use]
    pub const fn new(line_number: usize, snapshot: ReplaySnapshot) -> Self {
        Self {
            line_number,
            snapshot,
        }
    }
}

/// Difference between an expected and actual deterministic replay snapshot.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SnapshotAssertionError {
    expected: Box<ReplaySnapshot>,
    actual: Box<ReplaySnapshot>,
}

impl SnapshotAssertionError {
    fn new(expected: ReplaySnapshot, actual: ReplaySnapshot) -> Self {
        Self {
            expected: Box::new(expected),
            actual: Box::new(actual),
        }
    }

    /// Returns the expected snapshot.
    #[must_use]
    pub fn expected(&self) -> &ReplaySnapshot {
        &self.expected
    }

    /// Returns the actual snapshot.
    #[must_use]
    pub fn actual(&self) -> &ReplaySnapshot {
        &self.actual
    }
}

impl fmt::Display for SnapshotAssertionError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "replay snapshot mismatch: expected {:?}, actual {:?}",
            self.expected, self.actual
        )
    }
}

impl Error for SnapshotAssertionError {}

/// Failure to decode, apply, or assert a JSONL replay stream.
#[derive(Debug)]
pub enum ReplayError {
    /// Reading one physical input line failed.
    ReadLine {
        /// One-based physical line that could not be read.
        line_number: usize,
        /// Underlying reader error.
        source: io::Error,
    },
    /// A physical line was not a valid [`RecordingLine`].
    DecodeLine {
        /// One-based physical line containing invalid envelope JSON.
        line_number: usize,
        /// JSON decoding error.
        source: serde_json::Error,
    },
    /// A recording line used an unsupported schema version.
    UnsupportedVersion {
        /// One-based physical line containing the version.
        line_number: usize,
        /// Unsupported version read from the `v` field.
        found: u32,
    },
    /// A recording payload did not match the protocol selected by its kind.
    DecodePayload {
        /// One-based physical line containing the payload.
        line_number: usize,
        /// Payload protocol selected by the recording envelope.
        kind: RecordingKind,
        /// JSON-to-protocol-type decoding error.
        source: serde_json::Error,
    },
    /// An expected T1.3 state-machine operation was refused.
    StateTransition {
        /// One-based physical line being applied.
        line_number: usize,
        /// T1.3 transition failure.
        source: TransitionError,
    },
    /// State after one requested line did not match its expectation.
    SnapshotMismatch {
        /// One-based physical line whose post-line state was compared.
        line_number: usize,
        /// Expected and actual snapshots.
        mismatch: SnapshotAssertionError,
    },
    /// The stream ended before an expected physical line was applied.
    ExpectationLineNotReached {
        /// One-based line requested by the expectation.
        expected_line_number: usize,
        /// Last physical line observed from the reader, including blank lines.
        last_line_number: usize,
    },
}

impl fmt::Display for ReplayError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ReadLine { line_number, .. } => {
                write!(formatter, "failed to read recording line {line_number}")
            }
            Self::DecodeLine { line_number, .. } => {
                write!(formatter, "invalid recording envelope on line {line_number}")
            }
            Self::UnsupportedVersion { line_number, found } => write!(
                formatter,
                "unsupported recording schema version {found} on line {line_number}"
            ),
            Self::DecodePayload {
                line_number, kind, ..
            } => write!(
                formatter,
                "invalid {kind:?} recording payload on line {line_number}"
            ),
            Self::StateTransition { line_number, .. } => {
                write!(
                    formatter,
                    "order-book state transition failed on line {line_number}"
                )
            }
            Self::SnapshotMismatch {
                line_number,
                mismatch,
            } => write!(
                formatter,
                "snapshot expectation failed after line {line_number}: {mismatch}"
            ),
            Self::ExpectationLineNotReached {
                expected_line_number,
                last_line_number,
            } => write!(
                formatter,
                "snapshot expectation requested line {expected_line_number}, but input ended at line {last_line_number}"
            ),
        }
    }
}

impl Error for ReplayError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::ReadLine { source, .. } => Some(source),
            Self::DecodeLine { source, .. } | Self::DecodePayload { source, .. } => Some(source),
            Self::StateTransition { source, .. } => Some(source),
            Self::SnapshotMismatch { mismatch, .. } => Some(mismatch),
            Self::UnsupportedVersion { .. } | Self::ExpectationLineNotReached { .. } => None,
        }
    }
}

/// Stateful JSONL driver that feeds one recording line at a time into an [`OrderBook`].
///
/// Input order is authoritative; `recv_ts_us` is retained as recording metadata and never used to
/// reorder messages. Blank physical lines are ignored, while their positions still count for
/// diagnostics and line-scoped expectations.
#[derive(Debug, Default)]
pub struct OrderBookReplayer {
    book: OrderBook,
}

impl OrderBookReplayer {
    /// Creates a replayer around an existing, initial, or empty order book.
    #[must_use]
    pub const fn new(book: OrderBook) -> Self {
        Self { book }
    }

    /// Returns the current order book, including partial state after a replay error.
    #[must_use]
    pub const fn book(&self) -> &OrderBook {
        &self.book
    }

    /// Consumes the replayer and returns its order book.
    #[must_use]
    pub fn into_book(self) -> OrderBook {
        self.book
    }

    /// Replays all non-empty JSONL lines without intermediate snapshot assertions.
    pub fn replay<R: BufRead>(&mut self, reader: R) -> Result<ReplayReport, ReplayError> {
        self.replay_inner(reader, &[], true)
    }

    /// Replays a chunk while leaving its final batch pending for a later chunk.
    ///
    /// This is intended for streaming analysis that repeatedly feeds one recording fragment into
    /// the same replayer. Complete replay callers should use [`Self::replay`], which flushes the
    /// final batch at end of input.
    pub fn replay_incremental<R: BufRead>(
        &mut self,
        reader: R,
    ) -> Result<ReplayReport, ReplayError> {
        self.replay_inner(reader, &[], false)
    }

    /// Replays JSONL and asserts requested snapshots after their physical input lines.
    ///
    /// A line carrying a WebSocket event array is applied event by event and then compared once,
    /// after the complete line. If an error occurs, successfully applied earlier lines remain in
    /// this replayer and can be inspected with [`OrderBookReplayer::book`].
    pub fn replay_with_expectations<R: BufRead>(
        &mut self,
        reader: R,
        expectations: &[SnapshotExpectation],
    ) -> Result<ReplayReport, ReplayError> {
        self.replay_inner(reader, expectations, true)
    }

    fn replay_inner<R: BufRead>(
        &mut self,
        reader: R,
        expectations: &[SnapshotExpectation],
        finalize_at_end: bool,
    ) -> Result<ReplayReport, ReplayError> {
        let mut builder = ReplayReportBuilder::default();
        let mut matched_expectations = vec![false; expectations.len()];
        let mut last_line_number = 0;

        for (zero_based_line, line_result) in reader.lines().enumerate() {
            let line_number = zero_based_line + 1;
            last_line_number = line_number;
            let text = line_result.map_err(|source| ReplayError::ReadLine {
                line_number,
                source,
            })?;
            if text.trim().is_empty() {
                continue;
            }

            let line: RecordingLine =
                serde_json::from_str(&text).map_err(|source| ReplayError::DecodeLine {
                    line_number,
                    source,
                })?;
            line.validate_version()
                .map_err(|error| ReplayError::UnsupportedVersion {
                    line_number,
                    found: error.found,
                })?;

            self.apply_line(line, line_number, &mut builder)?;
            builder.lines_processed += 1;

            for (index, expectation) in expectations.iter().enumerate() {
                if expectation.line_number != line_number {
                    continue;
                }
                let actual = ReplaySnapshot::from_book(&self.book);
                if actual != expectation.snapshot {
                    return Err(ReplayError::SnapshotMismatch {
                        line_number,
                        mismatch: SnapshotAssertionError::new(expectation.snapshot.clone(), actual),
                    });
                }
                matched_expectations[index] = true;
            }
        }

        if let Some((_, expectation)) = matched_expectations
            .iter()
            .zip(expectations)
            .find(|(matched, _)| !**matched)
        {
            return Err(ReplayError::ExpectationLineNotReached {
                expected_line_number: expectation.line_number,
                last_line_number,
            });
        }

        if finalize_at_end && self.book.sync_state().kind() == SyncStateKind::Pending {
            let before = self.book.sync_state().kind();
            let _ = self.book.finalize_pending_batch();
            builder.record_transition(before, self.book.sync_state(), last_line_number);
        }

        Ok(builder.finish(&self.book))
    }

    fn apply_line(
        &mut self,
        line: RecordingLine,
        line_number: usize,
        builder: &mut ReplayReportBuilder,
    ) -> Result<(), ReplayError> {
        match line.kind {
            RecordingKind::WsEvent => {
                let frame: MarketEventFrame =
                    serde_json::from_value(line.payload).map_err(|source| {
                        ReplayError::DecodePayload {
                            line_number,
                            kind: RecordingKind::WsEvent,
                            source,
                        }
                    })?;
                match frame {
                    MarketEventFrame::Single(event) => {
                        self.apply_market_event(event, line_number, builder)?;
                    }
                    MarketEventFrame::Batch(events) => {
                        for event in events {
                            self.apply_market_event(event, line_number, builder)?;
                        }
                    }
                }
            }
            RecordingKind::RestBook => {
                let snapshot: OrderBookResponse =
                    serde_json::from_value(line.payload).map_err(|source| {
                        ReplayError::DecodePayload {
                            line_number,
                            kind: RecordingKind::RestBook,
                            source,
                        }
                    })?;
                self.apply_rest_snapshot(&snapshot, line_number, builder)?;
            }
        }
        Ok(())
    }

    fn apply_market_event(
        &mut self,
        event: MarketEvent,
        line_number: usize,
        builder: &mut ReplayReportBuilder,
    ) -> Result<(), ReplayError> {
        match event {
            MarketEvent::Book(snapshot) => {
                let before = self.book.sync_state().kind();
                let outcome = if before == SyncStateKind::Resyncing {
                    self.book.complete_resync(&snapshot).map_err(|source| {
                        ReplayError::StateTransition {
                            line_number,
                            source,
                        }
                    })?
                } else {
                    self.book.apply_book_snapshot_checked(&snapshot)
                };
                builder.record_outcome(&outcome);
                builder.record_transition(before, self.book.sync_state(), line_number);
            }
            MarketEvent::PriceChange(event) => {
                let before = self.book.sync_state().kind();
                let outcome = self.book.apply_price_change_checked(&event);
                builder.record_outcome(&outcome);
                builder.record_transition(before, self.book.sync_state(), line_number);
            }
            MarketEvent::TickSizeChange(event) => {
                if event.asset_id != self.book.asset_id() || event.market != self.book.market() {
                    builder.ignored_updates += 1;
                    return Ok(());
                }

                let before = self.book.sync_state().kind();
                if self.book.apply_tick_size_change(&event) {
                    builder.applied_updates += 1;
                    builder.unverified_updates += 1;
                } else {
                    builder.rejected_updates += 1;
                }
                builder.record_transition(before, self.book.sync_state(), line_number);
            }
            MarketEvent::LastTradePrice(event) => {
                if self.book.observe_last_trade_price(&event) {
                    builder.applied_updates += 1;
                } else {
                    builder.ignored_updates += 1;
                }
            }
            MarketEvent::BestBidAsk(_)
            | MarketEvent::NewMarket(_)
            | MarketEvent::MarketResolved(_) => {
                builder.ignored_updates += 1;
            }
        }
        Ok(())
    }

    fn apply_rest_snapshot(
        &mut self,
        snapshot: &OrderBookResponse,
        line_number: usize,
        builder: &mut ReplayReportBuilder,
    ) -> Result<(), ReplayError> {
        if self.book.sync_state().kind() == SyncStateKind::Pending {
            let before = self.book.sync_state().kind();
            let _ = self.book.finalize_pending_batch();
            builder.record_transition(before, self.book.sync_state(), line_number);
        }

        if self.book.sync_state().kind() == SyncStateKind::Dirty {
            let before = self.book.sync_state().kind();
            self.book
                .begin_resync(snapshot.timestamp.clone())
                .map_err(|source| ReplayError::StateTransition {
                    line_number,
                    source,
                })?;
            builder.record_transition(before, self.book.sync_state(), line_number);
        }

        let before = self.book.sync_state().kind();
        let outcome = if before == SyncStateKind::Resyncing {
            self.book
                .complete_resync(snapshot)
                .map_err(|source| ReplayError::StateTransition {
                    line_number,
                    source,
                })?
        } else {
            self.book.apply_book_snapshot_checked(snapshot)
        };
        builder.record_outcome(&outcome);
        builder.record_transition(before, self.book.sync_state(), line_number);
        Ok(())
    }
}

#[derive(Default)]
struct ReplayReportBuilder {
    lines_processed: usize,
    applied_updates: u64,
    rejected_updates: u64,
    unverified_updates: u64,
    ignored_updates: u64,
    state_transitions: Vec<ReplayStateTransition>,
}

impl ReplayReportBuilder {
    fn record_outcome(&mut self, outcome: &ApplyOutcome) {
        match outcome {
            ApplyOutcome::Applied { verified, .. } => {
                self.applied_updates += 1;
                if !verified {
                    self.unverified_updates += 1;
                }
            }
            ApplyOutcome::Rejected { .. } => self.rejected_updates += 1,
            ApplyOutcome::Ignored => self.ignored_updates += 1,
        }
    }

    fn record_transition(&mut self, from: SyncStateKind, state: &SyncState, line_number: usize) {
        let to = state.kind();
        if from == to {
            return;
        }

        let reason = match state {
            SyncState::Synced { last_verified_hash } => ReplayTransitionReason::HashVerified {
                hash: last_verified_hash.clone(),
            },
            SyncState::Pending {
                timestamp,
                expected_hash,
                ..
            } => ReplayTransitionReason::BatchPending {
                timestamp: timestamp.clone(),
                expected_hash: expected_hash.clone(),
            },
            SyncState::Dirty { reason, .. } => ReplayTransitionReason::BecameDirty {
                reason: reason.clone(),
            },
            SyncState::Resyncing { epoch } => ReplayTransitionReason::ResyncStarted {
                epoch: epoch.clone(),
            },
        };
        self.state_transitions.push(ReplayStateTransition {
            sequence: self.state_transitions.len() + 1,
            line_number,
            from,
            to,
            reason,
        });
    }

    fn finish(self, book: &OrderBook) -> ReplayReport {
        ReplayReport {
            lines_processed: self.lines_processed,
            applied_updates: self.applied_updates,
            rejected_updates: self.rejected_updates,
            unverified_updates: self.unverified_updates,
            ignored_updates: self.ignored_updates,
            final_state: ReplaySyncState::from_sync_state(book.sync_state()),
            state_transitions: self.state_transitions,
            final_snapshot: ReplaySnapshot::from_book(book),
        }
    }
}
