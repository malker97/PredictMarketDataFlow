//! Append-only evidence primitives used to prove a narrow upstream reference fork.
//!
//! The raw market-data JSONL remains T1.4 v1. This module adds two independent companions:
//! a writer-generated raw-record index and a causal mutation journal. Neither is a WAL; missing
//! queue entries or lagging writer checkpoints make later reconciliation fail closed.

use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;

pub use pm_orderbook::recorded::{
    RecordedBookAction, ReferenceReplayDependency, ReferenceRootInput, TargetFrameContext,
};
use pm_orderbook::{DirtyReason, OrderBook, SyncState};
use serde::{Deserialize, Serialize};
use thiserror::Error;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncSeekExt, BufReader};
use tokio::sync::{mpsc, Notify};
use tokio::task::JoinHandle;

use crate::recording_retention::{RecordingFileWriter, RecordingWriterReport};

/// Schema version of the main raw-index and per-asset evidence envelopes.
pub const REFERENCE_EVIDENCE_SCHEMA_VERSION: u8 = 1;

/// Journal3 records exact engine calls and linear recovery origins; main raw/index stay v1.
pub const REFERENCE_JOURNAL_SCHEMA_VERSION: u8 = 3;

/// Sample under the book write lock, before the operation whose causal record uses this time.
pub(crate) fn mutation_started_at_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .ok()
        .and_then(|duration| u64::try_from(duration.as_millis()).ok())
        .unwrap_or(0)
}

/// Creates a cryptographically random 128-bit process/run identity.
pub fn new_evidence_run_id() -> io::Result<String> {
    let mut bytes = [0_u8; 16];
    getrandom::getrandom(&mut bytes).map_err(|error| {
        io::Error::other(format!("failed to obtain evidence run entropy: {error}"))
    })?;
    Ok(hex::encode(bytes))
}

/// Join key returned after one raw v1 line is accepted by the bounded recorder queue.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct RawRecordingReceipt {
    /// Unique process/run identity shared by raw, journal, and Redis evidence.
    pub run_id: String,
    /// Strictly increasing within `run_id`.
    pub raw_record_id: u64,
    /// Monotonic recording-gap epoch observed when this line entered the writer queue.
    pub gap_epoch: u64,
}

#[derive(Debug)]
struct RawRecordingStatusInner {
    run_id: String,
    base_path: PathBuf,
    index_path: PathBuf,
    accepted_record_id: AtomicU64,
    persisted_record_id: AtomicU64,
    ingress_started_seq: AtomicU64,
    ingress_completed_seq: AtomicU64,
    gap_epoch: AtomicU64,
    writer_alive: AtomicBool,
    evidence_failure_notify: Arc<Notify>,
}

/// Cloneable raw-writer checkpoint shared with the causal journal and Redis publisher.
#[derive(Clone, Debug)]
pub struct RawRecordingStatus {
    inner: Arc<RawRecordingStatusInner>,
}

/// RAII source-ingress interval held across raw recording, live mutation, and causal journaling.
#[derive(Debug)]
pub struct RawIngressGuard {
    status: Option<RawRecordingStatus>,
}

impl RawIngressGuard {
    #[must_use]
    pub fn noop() -> Self {
        Self { status: None }
    }
}

impl Drop for RawIngressGuard {
    fn drop(&mut self) {
        if let Some(status) = &self.status {
            status.complete_ingress();
        }
    }
}

/// Stable raw-writer checkpoint serialized into per-asset Redis evidence.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct RawRecordingCheckpoint {
    pub run_id: String,
    pub base_path: PathBuf,
    pub index_path: PathBuf,
    pub accepted_record_id: u64,
    pub persisted_record_id: u64,
    pub ingress_started_seq: u64,
    pub ingress_completed_seq: u64,
    pub gap_epoch: u64,
    pub writer_alive: bool,
}

impl RawRecordingStatus {
    pub(crate) fn new(run_id: String, base_path: PathBuf, index_path: PathBuf) -> Self {
        Self {
            inner: Arc::new(RawRecordingStatusInner {
                run_id,
                base_path,
                index_path,
                accepted_record_id: AtomicU64::new(0),
                persisted_record_id: AtomicU64::new(0),
                ingress_started_seq: AtomicU64::new(0),
                ingress_completed_seq: AtomicU64::new(0),
                gap_epoch: AtomicU64::new(0),
                writer_alive: AtomicBool::new(true),
                evidence_failure_notify: Arc::new(Notify::new()),
            }),
        }
    }

    /// Unique process/run identity.
    #[must_use]
    pub fn run_id(&self) -> &str {
        &self.inner.run_id
    }

    pub(crate) fn record_accepted(&self, raw_record_id: u64) {
        self.inner
            .accepted_record_id
            .store(raw_record_id, Ordering::Release);
    }

    pub(crate) fn record_persisted(&self, raw_record_id: u64) {
        self.inner
            .persisted_record_id
            .store(raw_record_id, Ordering::Release);
    }

    pub(crate) fn begin_ingress(&self) {
        self.inner
            .ingress_started_seq
            .fetch_add(1, Ordering::AcqRel);
    }

    #[must_use]
    pub fn ingress_guard(&self) -> RawIngressGuard {
        self.begin_ingress();
        RawIngressGuard {
            status: Some(self.clone()),
        }
    }

    pub(crate) fn complete_ingress(&self) {
        self.inner
            .ingress_completed_seq
            .fetch_add(1, Ordering::AcqRel);
    }

    #[must_use]
    pub(crate) fn ingress_sequences(&self) -> (u64, u64) {
        (
            self.inner.ingress_started_seq.load(Ordering::Acquire),
            self.inner.ingress_completed_seq.load(Ordering::Acquire),
        )
    }

    pub(crate) fn record_gap(&self) {
        self.inner.gap_epoch.fetch_add(1, Ordering::AcqRel);
        self.inner.evidence_failure_notify.notify_one();
    }

    #[must_use]
    pub(crate) fn gap_epoch(&self) -> u64 {
        self.inner.gap_epoch.load(Ordering::Acquire)
    }

    pub(crate) fn mark_writer_stopped(&self) {
        self.inner.writer_alive.store(false, Ordering::Release);
        self.inner.evidence_failure_notify.notify_one();
    }

    pub(crate) fn evidence_failure_notify(&self) -> Arc<Notify> {
        Arc::clone(&self.inner.evidence_failure_notify)
    }

    /// Takes one internally consistent, monotonic checkpoint snapshot.
    #[must_use]
    pub fn checkpoint(&self) -> RawRecordingCheckpoint {
        RawRecordingCheckpoint {
            run_id: self.inner.run_id.clone(),
            base_path: self.inner.base_path.clone(),
            index_path: self.inner.index_path.clone(),
            accepted_record_id: self.inner.accepted_record_id.load(Ordering::Acquire),
            persisted_record_id: self.inner.persisted_record_id.load(Ordering::Acquire),
            ingress_started_seq: self.inner.ingress_started_seq.load(Ordering::Acquire),
            ingress_completed_seq: self.inner.ingress_completed_seq.load(Ordering::Acquire),
            gap_epoch: self.inner.gap_epoch.load(Ordering::Acquire),
            writer_alive: self.inner.writer_alive.load(Ordering::Acquire),
        }
    }
}

/// Stable projection captured immediately before and after a book decision.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct ReferenceBookState {
    pub sync_state: ReferenceSyncState,
    pub timestamp: Option<String>,
    pub calculated_hash: Option<String>,
    pub last_verified_hash: Option<String>,
    pub recovery_incarnation: u64,
    pub recovery_revision: u64,
}

/// Stable synchronization-state projection without process-local `Instant` values.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ReferenceSyncState {
    Synced {
        last_verified_hash: String,
    },
    Pending {
        timestamp: String,
        expected_hash: String,
    },
    Dirty {
        reason: String,
    },
    Resyncing {
        epoch: String,
    },
}

impl ReferenceBookState {
    /// Captures a deterministic state projection while the caller holds the book write lock.
    #[must_use]
    pub fn capture(book: &OrderBook) -> Self {
        let (sync_state, last_verified_hash) = match book.sync_state() {
            SyncState::Synced { last_verified_hash } => (
                ReferenceSyncState::Synced {
                    last_verified_hash: last_verified_hash.clone(),
                },
                Some(last_verified_hash.clone()),
            ),
            SyncState::Pending {
                timestamp,
                expected_hash,
                ..
            } => (
                ReferenceSyncState::Pending {
                    timestamp: timestamp.clone(),
                    expected_hash: expected_hash.clone(),
                },
                None,
            ),
            SyncState::Dirty { reason, .. } => (
                ReferenceSyncState::Dirty {
                    reason: dirty_reason_code(reason).to_owned(),
                },
                None,
            ),
            SyncState::Resyncing { epoch } => (
                ReferenceSyncState::Resyncing {
                    epoch: epoch.clone(),
                },
                None,
            ),
        };
        // A Synced book's invariant already binds its content to `last_verified_hash`; avoid two
        // extra full-depth hashes around every normal WS mutation. Unsafe states retain an
        // independently calculated content fingerprint so chain continuity remains fail-closed.
        let calculated_hash = last_verified_hash
            .clone()
            .or_else(|| book.calculate_hash().ok());
        let recovery = book.recovery_token();
        Self {
            sync_state,
            timestamp: book.timestamp().map(str::to_owned),
            calculated_hash,
            last_verified_hash,
            recovery_incarnation: recovery.incarnation,
            recovery_revision: recovery.revision,
        }
    }

    /// Whether this projection is an independently hash-verified state.
    #[must_use]
    pub fn is_verified(&self) -> bool {
        self.last_verified_hash
            .as_ref()
            .zip(self.calculated_hash.as_ref())
            .is_some_and(|(verified, calculated)| verified == calculated)
    }

    /// Whether two projections describe the same independently verified exchange book.
    /// Process-local recovery counters are intentionally excluded from this content comparison.
    #[must_use]
    pub fn same_verified_view(&self, other: &Self) -> bool {
        self.is_verified()
            && other.is_verified()
            && self.sync_state == other.sync_state
            && self.timestamp == other.timestamp
            && self.calculated_hash == other.calculated_hash
            && self.last_verified_hash == other.last_verified_hash
    }
}

/// Socket-frame identity attached to every causal WS mutation.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct WsCausalContext {
    pub raw: RawRecordingReceipt,
    pub connection_generation: u64,
    pub frame_ordinal: u64,
    pub event_ordinal: u32,
    pub asset_ordinal: u32,
}

/// REST response identity attached to a self-contained recovery root.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct RestCausalContext {
    pub raw: RawRecordingReceipt,
    pub connection_generation: u64,
}

/// Raw source identity for one causal transition.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", content = "value", rename_all = "snake_case")]
pub enum ReferenceCausalContext {
    Ws(WsCausalContext),
    Rest(RestCausalContext),
    TargetFrameV1(TargetFrameContext),
}

impl ReferenceCausalContext {
    #[must_use]
    pub const fn raw(&self) -> Option<&RawRecordingReceipt> {
        match self {
            Self::Ws(context) => Some(&context.raw),
            Self::Rest(context) => Some(&context.raw),
            Self::TargetFrameV1(_) => None,
        }
    }

    #[must_use]
    pub const fn connection_generation(&self) -> u64 {
        match self {
            Self::Ws(context) => context.connection_generation,
            Self::Rest(context) => context.connection_generation,
            Self::TargetFrameV1(context) => context.connection_generation,
        }
    }
}

impl From<WsCausalContext> for ReferenceCausalContext {
    fn from(value: WsCausalContext) -> Self {
        Self::Ws(value)
    }
}

impl From<RestCausalContext> for ReferenceCausalContext {
    fn from(value: RestCausalContext) -> Self {
        Self::Rest(value)
    }
}

/// Whether an asset has an independently replayable visible lineage.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ReferenceLineageStatus {
    Complete,
    Incomplete { reason: String },
}

/// Bounded in-memory descriptor published to Redis; raw and journal files remain authoritative.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct ReferenceLineageDescriptor {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replay_dependency: Option<ReferenceReplayDependency>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub root_input: Option<ReferenceRootInput>,
    pub status: ReferenceLineageStatus,
    pub lineage_truncated: bool,
    pub run_id: String,
    pub connection_generation: Option<u64>,
    pub root_causal_seq: Option<u64>,
    pub tail_causal_seq: Option<u64>,
    pub root_raw_record_id: Option<u64>,
    pub tail_raw_record_id: Option<u64>,
    /// Highest raw id referenced anywhere in the causal lineage, independent of causal order.
    pub max_raw_record_id: Option<u64>,
    pub raw_gap_epoch: Option<u64>,
    pub root_state: Option<ReferenceBookState>,
    pub tail_state: Option<ReferenceBookState>,
}

impl ReferenceLineageDescriptor {
    /// Fail-closed descriptor used until a verified WS full snapshot establishes a root.
    #[must_use]
    pub fn incomplete(run_id: impl Into<String>, reason: impl Into<String>) -> Self {
        Self {
            replay_dependency: None,
            root_input: None,
            status: ReferenceLineageStatus::Incomplete {
                reason: reason.into(),
            },
            lineage_truncated: false,
            run_id: run_id.into(),
            connection_generation: None,
            root_causal_seq: None,
            tail_causal_seq: None,
            root_raw_record_id: None,
            tail_raw_record_id: None,
            max_raw_record_id: None,
            raw_gap_epoch: None,
            root_state: None,
            tail_state: None,
        }
    }

    /// A standalone journal-native root has no main-stream dependency yet.
    #[must_use]
    pub fn is_journal_only(&self) -> bool {
        self.is_complete()
            && self.root_raw_record_id.is_none()
            && self.tail_raw_record_id.is_none()
            && self.max_raw_record_id.is_none()
            && self.replay_dependency.as_ref().is_some_and(|dependency| {
                dependency.min_raw_record_id.is_none()
                    && Some(dependency.origin_causal_seq) == self.root_causal_seq
            })
            && matches!(self.root_input, Some(ReferenceRootInput::JournalCommit { causal_seq }) if Some(causal_seq) == self.root_causal_seq)
    }

    /// Whether every transition since the full WS root is journal-addressable.
    #[must_use]
    pub fn is_complete(&self) -> bool {
        matches!(self.status, ReferenceLineageStatus::Complete) && !self.lineage_truncated
    }
}

/// One atomic publisher snapshot combining an asset lineage with writer checkpoints.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct ReferenceAssetEvidence {
    pub global_invalidation_epoch: u64,
    pub lineage: ReferenceLineageDescriptor,
    pub journal: ReferenceJournalCheckpoint,
    pub ingress_fence: Option<ReferenceIngressFence>,
}

/// Stable source-ingress boundary captured around one publisher snapshot.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct ReferenceIngressFence {
    pub started_at_ms: u64,
    pub ingress_seq: u64,
}

/// Allowlisted source taxonomy for mutation and barrier records.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ReferenceMutationSource {
    WsBook,
    WsPriceChange,
    WsTickSize,
    WsLastTradePrice,
    WsQuietFinalize,
    WsContinuityBarrier,
    SubscriptionChange,
    RestAuditRecovery,
    RestResync,
    TargetRefresh,
    AssetGenesis,
}

/// Stable outcome taxonomy used by the offline proof verifier.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ReferenceDisposition {
    BootstrapOrigin,
    VerifiedRoot,
    VerifiedMutation,
    PendingMutation,
    Rejected,
    Barrier,
}

/// One append-only causal journal record.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct ReferenceJournalRecord {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replay_actions: Option<Vec<RecordedBookAction>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bootstrap_origin: Option<u64>,
    pub schema_version: u8,
    pub run_id: String,
    pub causal_seq: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mutation_started_at_ms: Option<u64>,
    pub asset_id: String,
    pub condition_id: String,
    pub source: ReferenceMutationSource,
    pub disposition: ReferenceDisposition,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub connection_generation: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub context: Option<ReferenceCausalContext>,
    pub before: ReferenceBookState,
    pub after: ReferenceBookState,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub barrier_reason: Option<String>,
}

/// Lock-scoped transition captured before the journal assigns a causal sequence.
#[derive(Clone, Debug)]
pub struct ReferenceTransition {
    pub replay_actions: Vec<RecordedBookAction>,
    pub mutation_started_at_ms: u64,
    pub source: ReferenceMutationSource,
    pub disposition: ReferenceDisposition,
    pub connection_generation: Option<u64>,
    pub context: Option<ReferenceCausalContext>,
    pub before: ReferenceBookState,
    pub after: ReferenceBookState,
    pub barrier_reason: Option<String>,
}

/// Exact documents from an Applied, Ready Redis publication. Their times/revisions never change.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct ReferenceMaterializedAnchor {
    pub top_json: String,
    pub snapshot_json: String,
    pub reference_evidence_json: String,
}

/// New authority for a closed prefix; this is deliberately not a catalog-retirement document.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ReferenceClosedPrefixV1 {
    pub schema_version: u8,
    pub kind: String,
    pub source: String,
    pub producer_instance_id: String,
    pub asset_id: String,
    pub condition_id: String,
    pub root_causal_seq: u64,
    pub anchor: ReferenceMaterializedAnchor,
    pub prefix: ReferenceLineageDescriptor,
    pub closure: ReferenceJournalRecord,
    pub seal: ReferenceClosedPrefixSeal,
}

/// A real post-closure writer/ingress fence and separately allocated archive revision.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct ReferenceClosedPrefixSeal {
    pub archived_at_ms: u64,
    pub archive_revision: u64,
    pub global_invalidation_epoch: u64,
    pub ingress_fence: ReferenceIngressFence,
    pub journal: ReferenceJournalCheckpoint,
}

/// Bounded-journal enqueue failure. Any failure creates a permanent lineage gap.
#[derive(Clone, Copy, Debug, Error, PartialEq, Eq)]
pub enum ReferenceJournalError {
    #[error("reference journal queue is full")]
    QueueFull,
    #[error("reference journal writer is closed")]
    WriterClosed,
}

#[derive(Debug)]
struct ReferenceJournalStatusInner {
    run_id: String,
    path: PathBuf,
    accepted_causal_seq: AtomicU64,
    persisted_causal_seq: AtomicU64,
    writer_alive: AtomicBool,
    raw: RawRecordingStatus,
}

/// Cloneable non-blocking causal-journal producer.
#[derive(Clone, Debug)]
pub struct ReferenceJournalHandle {
    sender: mpsc::Sender<ReferenceJournalMessage>,
    status: Arc<ReferenceJournalStatusInner>,
}

#[derive(Debug)]
enum ReferenceJournalMessage {
    Record(Box<ReferenceJournalRecord>),
    Shutdown,
}

/// Stable journal checkpoint serialized into Redis evidence.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct ReferenceJournalCheckpoint {
    pub run_id: String,
    pub path: PathBuf,
    pub accepted_causal_seq: u64,
    pub persisted_causal_seq: u64,
    pub writer_alive: bool,
    pub raw: RawRecordingCheckpoint,
}

impl ReferenceJournalHandle {
    /// Opens an append-only companion journal and returns a bounded producer plus writer task.
    pub async fn create(
        path: impl AsRef<Path>,
        capacity: usize,
        raw: RawRecordingStatus,
    ) -> io::Result<(Self, JoinHandle<io::Result<RecordingWriterReport>>)> {
        Self::open(path.as_ref(), capacity, raw, false).await
    }

    /// Creates a new epoch journal exclusively and returns durable incremental digest evidence.
    pub async fn create_epoch(
        path: impl AsRef<Path>,
        capacity: usize,
        raw: RawRecordingStatus,
    ) -> io::Result<(Self, JoinHandle<io::Result<RecordingWriterReport>>)> {
        Self::open(path.as_ref(), capacity, raw, true).await
    }

    async fn open(
        path: &Path,
        capacity: usize,
        raw: RawRecordingStatus,
        create_new: bool,
    ) -> io::Result<(Self, JoinHandle<io::Result<RecordingWriterReport>>)> {
        if capacity == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "reference journal capacity must be greater than zero",
            ));
        }
        let path = path.to_path_buf();
        if !create_new {
            ensure_jsonl_append_boundary(&path).await?;
            ensure_run_id_unused(&path, raw.run_id()).await?;
        }
        let file = RecordingFileWriter::open(&path, create_new).await?;
        let status = Arc::new(ReferenceJournalStatusInner {
            run_id: raw.run_id().to_owned(),
            path,
            accepted_causal_seq: AtomicU64::new(0),
            persisted_causal_seq: AtomicU64::new(0),
            writer_alive: AtomicBool::new(true),
            raw,
        });
        let (sender, mut receiver) = mpsc::channel::<ReferenceJournalMessage>(capacity);
        let writer_status = status.clone();
        let writer = tokio::spawn(async move {
            let persisted_status = writer_status.clone();
            let result = async move {
                let mut file = file;
                while let Some(message) = receiver.recv().await {
                    let ReferenceJournalMessage::Record(record) = message else {
                        break;
                    };
                    let record = *record;
                    let encoded = serde_json::to_vec(&record)
                        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
                    file.write_jsonl(&encoded).await?;
                    persisted_status
                        .persisted_causal_seq
                        .store(record.causal_seq, Ordering::Release);
                }
                let mut report = RecordingWriterReport::default();
                file.finish(&mut report).await?;
                Ok(report)
            }
            .await;
            writer_status.writer_alive.store(false, Ordering::Release);
            writer_status.raw.inner.evidence_failure_notify.notify_one();
            result
        });
        Ok((Self { sender, status }, writer))
    }

    /// Unique evidence run shared with raw receipts.
    #[must_use]
    pub fn run_id(&self) -> &str {
        &self.status.run_id
    }

    /// Enqueues one already captured record without awaiting disk I/O.
    pub fn try_record(&self, record: ReferenceJournalRecord) -> Result<(), ReferenceJournalError> {
        let causal_seq = record.causal_seq;
        if let Err(error) = self
            .sender
            .try_send(ReferenceJournalMessage::Record(Box::new(record)))
        {
            self.status.raw.inner.evidence_failure_notify.notify_one();
            return Err(match error {
                mpsc::error::TrySendError::Full(_) => ReferenceJournalError::QueueFull,
                mpsc::error::TrySendError::Closed(_) => ReferenceJournalError::WriterClosed,
            });
        }
        self.status
            .accepted_causal_seq
            .store(causal_seq, Ordering::Release);
        Ok(())
    }

    /// Requests a clean final flush after all data-plane producers have stopped.
    pub async fn shutdown(&self) -> Result<(), ReferenceJournalError> {
        self.sender
            .send(ReferenceJournalMessage::Shutdown)
            .await
            .map_err(|_| ReferenceJournalError::WriterClosed)
    }

    /// Takes a monotonic checkpoint for one atomic Redis publication.
    #[must_use]
    pub fn checkpoint(&self) -> ReferenceJournalCheckpoint {
        ReferenceJournalCheckpoint {
            run_id: self.status.run_id.clone(),
            path: self.status.path.clone(),
            accepted_causal_seq: self.status.accepted_causal_seq.load(Ordering::Acquire),
            persisted_causal_seq: self.status.persisted_causal_seq.load(Ordering::Acquire),
            writer_alive: self.status.writer_alive.load(Ordering::Acquire),
            raw: self.status.raw.checkpoint(),
        }
    }

    #[must_use]
    pub(crate) fn ingress_sequences(&self) -> (u64, u64) {
        self.status.raw.ingress_sequences()
    }

    pub(crate) fn evidence_failure_notify(&self) -> Arc<Notify> {
        self.status.raw.evidence_failure_notify()
    }
}

/// Refuses to append a new JSON object directly after a crash-truncated final record.
///
/// Repair is deliberately not automatic: truncating an evidence file would itself need an
/// operator-audited decision. Empty and absent files remain valid append targets.
pub(crate) async fn ensure_jsonl_append_boundary(path: &Path) -> io::Result<()> {
    let mut file = match tokio::fs::File::open(path).await {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error),
    };
    let length = file.metadata().await?.len();
    if length == 0 {
        return Ok(());
    }
    file.seek(io::SeekFrom::End(-1)).await?;
    let mut tail = [0_u8; 1];
    file.read_exact(&mut tail).await?;
    if tail == [b'\n'] {
        return Ok(());
    }
    Err(io::Error::new(
        io::ErrorKind::InvalidData,
        format!(
            "refusing to append to {} because its final JSONL record is truncated",
            path.display()
        ),
    ))
}

pub(crate) async fn ensure_run_id_unused(path: &Path, run_id: &str) -> io::Result<()> {
    let file = match tokio::fs::File::open(path).await {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error),
    };
    let mut lines = BufReader::new(file).lines();
    while let Some(line) = lines.next_line().await? {
        let value = serde_json::from_str::<serde_json::Value>(&line)
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
        if value.get("run_id").and_then(serde_json::Value::as_str) == Some(run_id) {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                format!(
                    "evidence run_id {run_id} already exists in {}",
                    path.display()
                ),
            ));
        }
    }
    Ok(())
}

fn dirty_reason_code(reason: &DirtyReason) -> &'static str {
    match reason {
        DirtyReason::HashMismatch { .. } => "hash_mismatch",
        DirtyReason::StaleEvent { .. } => "stale_event",
        DirtyReason::Disconnected => "disconnected",
        DirtyReason::SnapshotRollback { .. } => "snapshot_rollback",
        DirtyReason::ExternalMark => "external_mark",
        DirtyReason::PersistentRestMismatch { .. } => "persistent_rest_mismatch",
        DirtyReason::MissingHash => "missing_hash",
        DirtyReason::HashUnavailable { .. } => "hash_unavailable",
        DirtyReason::ConflictingHashes { .. } => "conflicting_hashes",
        DirtyReason::ResyncBufferOverflow { .. } => "resync_buffer_overflow",
        DirtyReason::AmbiguousResyncCutoff { .. } => "ambiguous_resync_cutoff",
        DirtyReason::UncoveredResyncTickSize { .. } => "uncovered_resync_tick_size",
    }
}
