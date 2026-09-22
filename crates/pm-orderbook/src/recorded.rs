//! Versioned descriptions of actual engine calls, without transport or recording ownership.

use serde::{Deserialize, Serialize};

use crate::DirtyReason;

/// A real call made while holding the producer's book lock.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum RecordedBookAction {
    /// Establish only the pristine constructor state, never a verified candidate.
    PristineEmpty,
    /// Apply a normal live full book.
    ApplyBook,
    /// Install a recovery snapshot and replay the engine's existing buffer.
    CompleteResync,
    /// Install the authority snapshot of a newly subscribed session.
    CompleteWsSession,
    /// Apply or buffer one entire price-change event.
    PriceChange,
    /// Apply or observe a tick-size fence.
    TickSize,
    /// Observe or buffer a market-wide last-trade notification, including false outcomes.
    LastTrade,
    /// Settle the currently pending batch at the recorded processing time.
    Finalize,
    /// Start recovery with the exact requested bound.
    BeginResync {
        /// Argument passed to the engine, not inferred from the resulting projection.
        epoch: String,
    },
    /// Mark dirty without adding a verified floor.
    MarkDirty {
        /// Exact typed argument.
        reason: DirtyReason,
    },
    /// Mark dirty while preserving an independently verified floor.
    MarkDirtyPreservingFloor {
        /// Exact typed argument.
        reason: DirtyReason,
    },
    /// Invalidate buffered replay authority.
    InvalidateReplay,
    /// Revoke authority for a newly observed fault, even if replay was already invalidated.
    InvalidateReplayForNewFault,
    /// Freeze the known transport frontier and discard the prior session's buffer.
    TransportDisconnected,
    /// An explicit reference-only boundary which does not call a book mutator.
    Noop,
}

/// Bounded linear dependency description; it never stores events or an in-memory book.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ReferenceReplayDependency {
    /// First independently reconstructible snapshot or pristine constructor record.
    pub origin_causal_seq: u64,
    /// First main-raw dependency, independently checked against the retained journal.
    pub min_raw_record_id: Option<u64>,
}

/// Explicit input address of the visible root, independent of the dependency scan bounds.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ReferenceRootInput {
    /// A frame or response in the unchanged main recording v1 stream.
    MainRaw {
        /// Actual source receipt, never a scan-bound placeholder.
        raw_record_id: u64,
    },
    /// A journal-native target frame or the final deterministic recovery operation.
    JournalCommit {
        /// Containing journal record, in the same run as the lineage.
        causal_seq: u64,
    },
}

/// Exact isolated target input, persisted in journal3 rather than the main WS recording.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TargetFrameContext {
    /// Unique attempt within this producer run.
    pub attempt_id: u64,
    /// Main connection generation whose recovery token authorized the attempt.
    pub connection_generation: u64,
    /// Actual receive time of this frame, before decoding or closing the socket.
    pub recv_ts_us: u64,
    /// Frame position within this isolated attempt.
    pub frame_ordinal: u64,
    /// Selected book position in the original frame.
    pub event_ordinal: u32,
    /// Original complete text frame, including unselected events and unknown fields.
    pub frame_text: String,
}

/// Bound for one isolated journal-native input, before it enters the journal queue.
pub const MAX_TARGET_FRAME_BYTES: usize = 1024 * 1024;
/// Maximum actual calls represented by one existing atomic transition.
pub const MAX_RECORDED_BOOK_ACTIONS: usize = 4;
