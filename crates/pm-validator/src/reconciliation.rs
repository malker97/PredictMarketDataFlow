//! Fail-closed, retrospective verification of a same-timestamp upstream reference fork.
//!
//! Redis evidence is only a bounded descriptor and a seqlock fence.  The verifier below accepts
//! two Redis reads plus two stable-EOF observations and independently checks every raw/index and
//! causal-journal record needed to replay the published lineage.  It never changes the original
//! validator observation; callers may only append the returned decision.

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;

use pm_core::types::events::{MarketEvent, MarketEventFrame};
use pm_core::types::recording::{RecordingKind, RecordingLine, RECORDING_SCHEMA_VERSION};
use pm_core::types::rest::OrderBookResponse;
pub use pm_orderbook::recorded::{
    RecordedBookAction, ReferenceReplayDependency, ReferenceRootInput, TargetFrameContext,
};
use pm_orderbook::{generate_orderbook_summary_hash, OrderBook, SyncState};
use serde::{Deserialize, Serialize};

use crate::cancellation::ProofCancellation;
use crate::model::{
    ExpiredAuthorizedPrefixWitness, ReferenceForkChainWitness, ReferenceForkClassification,
    ReferenceForkEvidenceManifest, ReferenceForkProof, ReferenceForkReplayCandidateState,
    VerifiedWsHashEntry, ViewSnapshotDocument, ViewSyncState, ViewTopDocument,
};

pub use crate::model::ReferenceForkRangeWitness as StableRangeWitness;

const EVIDENCE_SCHEMA_VERSION: u8 = 1;
const PROOF_MANIFEST_SCHEMA_VERSION: u8 = 3;
const VIEW_SCHEMA_VERSION: u8 = 2;
const VERIFIED_WS_PREFIX_RETENTION: usize = 64;

/// Source-wide evidence-gate state written by `pm-marketdata`.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ReferenceEvidenceGateState {
    /// A full evidence sweep is incomplete or a producer invariant changed.
    Invalid,
    /// A stable full evidence sweep completed.
    Ready,
}

/// Serde-compatible read model for `pm:v2:reference-evidence-health:<source>`.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct ReferenceEvidenceGate {
    pub schema_version: u8,
    pub source: String,
    pub producer_instance_id: String,
    pub published_at_ms: u64,
    pub state: ReferenceEvidenceGateState,
    pub global_invalidation_epoch: u64,
    pub raw_gap_epoch: Option<u64>,
    pub writers_healthy: Option<bool>,
}

/// Process-local recovery authority bound to one materialized view.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct ReferenceRecoveryToken {
    pub incarnation: u64,
    pub revision: u64,
}

/// Publisher seqlock proving no source frame straddled the captured view/checkpoints.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct ReferenceIngressFence {
    pub started_at_ms: u64,
    pub ingress_seq: u64,
}

/// Stable synchronization-state projection recorded by the causal journal.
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

/// Stable before/after book projection recorded under the live mutation lock.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct ReferenceBookState {
    pub sync_state: ReferenceSyncState,
    pub timestamp: Option<String>,
    pub calculated_hash: Option<String>,
    pub last_verified_hash: Option<String>,
    pub recovery_incarnation: u64,
    pub recovery_revision: u64,
}

impl ReferenceBookState {
    fn verified_hash(&self) -> Option<&str> {
        let verified = self.last_verified_hash.as_deref()?;
        (self.calculated_hash.as_deref() == Some(verified)
            && matches!(
                &self.sync_state,
                ReferenceSyncState::Synced { last_verified_hash }
                    if last_verified_hash == verified
            ))
        .then_some(verified)
    }
}

/// Completeness state of one bounded per-asset lineage descriptor.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ReferenceLineageStatus {
    Complete,
    Incomplete { reason: String },
}

/// Bounded descriptor published beside one top/snapshot revision.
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
    pub max_raw_record_id: Option<u64>,
    pub raw_gap_epoch: Option<u64>,
    pub root_state: Option<ReferenceBookState>,
    pub tail_state: Option<ReferenceBookState>,
}

/// Raw-recorder checkpoint embedded in per-asset evidence.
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

/// Causal-journal checkpoint embedded in per-asset evidence.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct ReferenceJournalCheckpoint {
    pub run_id: String,
    pub path: PathBuf,
    pub accepted_causal_seq: u64,
    pub persisted_causal_seq: u64,
    pub writer_alive: bool,
    pub raw: RawRecordingCheckpoint,
}

/// Serde-compatible read model for one per-asset reference-evidence document.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct ReferenceEvidenceDocument {
    pub schema_version: u8,
    pub view_version: u64,
    pub producer_instance_id: String,
    pub asset_id: String,
    pub condition_id: String,
    pub published_at_ms: u64,
    pub timestamp: String,
    pub last_verified_hash: String,
    pub recovery_token: ReferenceRecoveryToken,
    pub global_invalidation_epoch: u64,
    pub ingress_fence: ReferenceIngressFence,
    pub lineage: ReferenceLineageDescriptor,
    pub journal: ReferenceJournalCheckpoint,
}

/// One atomic per-asset Redis read.  Missing members remain explicit and fail closed.
#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq, Serialize)]
pub struct ReferenceAssetRead {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retired_archive: Option<ReferenceRetiredArchiveIdentity>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub closed_prefix: Option<ReferenceClosedPrefixArchive>,
    pub top: Option<ViewTopDocument>,
    pub snapshot: Option<ViewSnapshotDocument>,
    pub evidence: Option<ReferenceEvidenceDocument>,
}

/// Identity envelope for one immutable producer-scoped retired proof bundle.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct ReferenceRetiredArchiveIdentity {
    pub schema_version: u8,
    pub source: String,
    pub producer_instance_id: String,
    pub archived_at_ms: u64,
    pub view_version: u64,
    pub root_causal_seq: u64,
    /// SHA-256 of the exact outer archive JSON returned by Redis.
    pub payload_sha256: String,
}

/// Separately typed closed-prefix authority. Top/snapshot/evidence remain the original anchor S.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct ReferenceClosedPrefixArchive {
    pub schema_version: u8,
    pub kind: String,
    pub source: String,
    pub producer_instance_id: String,
    pub asset_id: String,
    pub condition_id: String,
    pub root_causal_seq: u64,
    pub prefix: ReferenceLineageDescriptor,
    pub closure: ReferenceJournalRecord,
    pub seal: ReferenceClosedPrefixSeal,
    pub payload_sha256: String,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct ReferenceClosedPrefixSeal {
    pub archived_at_ms: u64,
    pub archive_revision: u64,
    pub global_invalidation_epoch: u64,
    pub ingress_fence: ReferenceIngressFence,
    pub journal: ReferenceJournalCheckpoint,
}

/// Sidecar mapping from a run-local raw id to one exact physical raw JSON line.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct RawIndexRecord {
    pub schema_version: u8,
    pub run_id: String,
    pub raw_record_id: u64,
    pub gap_epoch: u64,
    pub segment: u64,
    pub line: u64,
    pub raw_sha1: String,
}

/// Exact raw bytes found at a sidecar `(segment,line)` location (without the trailing newline).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RawPhysicalRecord {
    pub segment: u64,
    pub line: u64,
    pub exact_json: Vec<u8>,
}

/// Join identity attached to a causal record.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct RawRecordingReceipt {
    pub run_id: String,
    pub raw_record_id: u64,
    pub gap_epoch: u64,
}

/// WebSocket-frame position attached to one lock-scoped causal mutation.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct WsCausalContext {
    pub raw: RawRecordingReceipt,
    pub connection_generation: u64,
    pub frame_ordinal: u64,
    pub event_ordinal: u32,
    pub asset_ordinal: u32,
}

/// REST response identity attached to the narrowly allowed self-contained REST root.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct RestCausalContext {
    pub raw: RawRecordingReceipt,
    pub connection_generation: u64,
}

/// Raw source identity carried by one causal transition.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", content = "value", rename_all = "snake_case")]
pub enum ReferenceCausalContext {
    Ws(WsCausalContext),
    Rest(RestCausalContext),
    TargetFrameV1(TargetFrameContext),
}

impl ReferenceCausalContext {
    fn raw(&self) -> Option<&RawRecordingReceipt> {
        match self {
            Self::Ws(context) => Some(&context.raw),
            Self::Rest(context) => Some(&context.raw),
            Self::TargetFrameV1(_) => None,
        }
    }

    fn connection_generation(&self) -> u64 {
        match self {
            Self::Ws(context) => context.connection_generation,
            Self::Rest(context) => context.connection_generation,
            Self::TargetFrameV1(context) => context.connection_generation,
        }
    }
}

/// Allowlisted producer source taxonomy.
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

/// Stable producer disposition taxonomy.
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

/// Serde-compatible causal-journal v1 record.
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub connection_generation: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context: Option<ReferenceCausalContext>,
    pub before: ReferenceBookState,
    pub after: ReferenceBookState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub barrier_reason: Option<String>,
}

pub(crate) fn journal_schema_valid(record: &ReferenceJournalRecord) -> bool {
    match record.schema_version {
        1 => {
            record.mutation_started_at_ms.is_none()
                && record.replay_actions.is_none()
                && record.bootstrap_origin.is_none()
        }
        2 => {
            record.mutation_started_at_ms.is_some_and(|v| v > 0)
                && record.replay_actions.is_none()
                && record.bootstrap_origin.is_none()
        }
        3 => {
            record.mutation_started_at_ms.is_some_and(|v| v > 0)
                && record.replay_actions.as_ref().is_some_and(|a| {
                    !a.is_empty() && a.len() <= pm_orderbook::recorded::MAX_RECORDED_BOOK_ACTIONS
                })
                && record
                    .bootstrap_origin
                    .is_none_or(|origin| origin > 0 && origin < record.causal_seq)
        }
        _ => false,
    }
}

fn journal3_root_action_valid(record: &ReferenceJournalRecord) -> bool {
    use RecordedBookAction as A;
    let Some([action]) = record.replay_actions.as_deref() else {
        return false;
    };
    match (record.source, action, &record.before.sync_state) {
        (
            ReferenceMutationSource::RestResync,
            A::CompleteResync,
            ReferenceSyncState::Resyncing { .. },
        ) => true,
        (
            ReferenceMutationSource::WsBook,
            A::CompleteResync,
            ReferenceSyncState::Resyncing { .. },
        ) => true,
        (
            ReferenceMutationSource::WsBook | ReferenceMutationSource::TargetRefresh,
            A::CompleteWsSession,
            ReferenceSyncState::Dirty { .. } | ReferenceSyncState::Resyncing { .. },
        ) => true,
        (
            ReferenceMutationSource::WsBook,
            A::ApplyBook,
            ReferenceSyncState::Synced { .. } | ReferenceSyncState::Pending { .. },
        ) => true,
        (
            ReferenceMutationSource::WsQuietFinalize,
            A::Finalize,
            ReferenceSyncState::Pending { .. },
        ) => record.bootstrap_origin.is_some(),
        _ => false,
    }
}

/// Streaming-scanner proof that a run-local sequence was checked through a checkpoint.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SequentialScanCoverage {
    pub schema_version: u8,
    pub run_id: String,
    pub scanned_from: u64,
    pub scanned_through: u64,
    pub sequence_complete: bool,
    pub retained_mapping_records: u64,
    pub retained_target_records: u64,
}

/// One target-affecting WS event found while streaming the bounded raw prefix.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct RawTargetEvent {
    pub raw_record_id: u64,
    pub event_ordinal: u32,
}

/// Stable-prefix witnesses plus the bounded proof subset produced by a streaming scanner.
///
/// The scanner validates global id continuity without retaining all historic payloads. Only
/// sidecar/raw rows referenced by the lineage, target-event identities found between root and
/// tail, and target causal records are retained here.
#[derive(Clone, Debug)]
pub struct ReferenceEvidenceScan {
    pub epoch_scoped: bool,
    pub raw_index_range: StableRangeWitness,
    pub journal_range: StableRangeWitness,
    pub raw_segment_ranges: BTreeMap<u64, StableRangeWitness>,
    pub raw_index_coverage: SequentialScanCoverage,
    pub journal_coverage: SequentialScanCoverage,
    pub raw_index: Vec<RawIndexRecord>,
    pub raw_records: Vec<RawPhysicalRecord>,
    pub target_raw_events: Vec<RawTargetEvent>,
    pub journal: Vec<ReferenceJournalRecord>,
}

/// Original fail-closed same-timestamp mismatch retained by the validator.
#[derive(Clone, Debug)]
pub struct ReferenceForkObservation {
    pub asset_id: String,
    pub condition_id: String,
    pub checked_at_ms: u64,
    pub ws_timestamp: String,
    pub ws_hash: String,
    pub view_version: u64,
    /// Exact immutable candidate snapshot publication and chain, never a later Redis read.
    pub candidate_snapshot_published_at_ms: u64,
    pub candidate_verified_ws_hash_chain: Vec<VerifiedWsHashEntry>,
    pub rest_book: OrderBookResponse,
}

/// Later independent REST observation used to prove exact higher-timestamp convergence.
#[derive(Clone, Debug)]
pub struct ReferenceForkConvergence {
    pub validation_event_id: String,
    pub validation_sequence: u64,
    pub validation_round: u64,
    pub checked_at_ms: u64,
    pub view_version: u64,
    pub rest_book: OrderBookResponse,
}

/// Complete input to the pure evidence verifier.
#[derive(Clone, Debug)]
pub struct ReferenceForkVerificationInput {
    pub source: String,
    pub expected_producer_instance_id: String,
    pub expected_root_causal_seq: u64,
    pub gate_first_read_at_ms: u64,
    pub gate_second_read_at_ms: u64,
    pub verified_at_ms: u64,
    pub gate_freshness_ms: u64,
    pub gate_first: Option<ReferenceEvidenceGate>,
    pub asset_first: ReferenceAssetRead,
    pub scan: ReferenceEvidenceScan,
    pub asset_second: ReferenceAssetRead,
    pub gate_second: Option<ReferenceEvidenceGate>,
    pub observation: ReferenceForkObservation,
    pub convergence: ReferenceForkConvergence,
}

/// Cheap, read-only checks that must pass before any immutable-prefix scan begins.
///
/// A successful preflight never authorizes reconciliation: the full verifier repeats these
/// checks after the second Redis reads and validates the independently acquired file evidence.
#[derive(Clone, Copy, Debug)]
pub struct ReferenceForkPreflightInput<'a> {
    pub source: &'a str,
    pub expected_producer_instance_id: &'a str,
    pub expected_root_causal_seq: u64,
    pub gate_first_read_at_ms: u64,
    pub gate_freshness_ms: u64,
    pub gate_first: Option<&'a ReferenceEvidenceGate>,
    pub asset_first: &'a ReferenceAssetRead,
    pub observation: &'a ReferenceForkObservation,
    pub convergence: &'a ReferenceForkConvergence,
}

/// Stable fail-closed reason codes.  A caller may persist `code()` values in append-only JSONL.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum ReconciliationFailureReason {
    ShutdownRequested,
    MissingEvidence,
    AwaitingRetiredEvidence,
    RetiredEvidenceInvalid,
    ClosedPrefixInvalid,
    ConvergenceAfterClosure,
    UnsupportedSchema,
    GateNotReady,
    GateChanged,
    GateStale,
    GateTimeInvalid,
    AssetReadChanged,
    AssetIdentityMismatch,
    ViewNotSynced,
    CheckpointInvalid,
    LineageIncomplete,
    StablePrefixChanged,
    RawIndexInvalid,
    RawDigestMismatch,
    RawMappingMissing,
    JournalInvalid,
    JournalGap,
    JournalBarrier,
    JournalContinuityMismatch,
    RawEventUnjournaled,
    ReplayFailed,
    ReplayRootStateMismatch,
    ReplayTransitionBeforeMismatch,
    ReplayTransitionAfterMismatch,
    ReplayMaterializedTailMismatch,
    ReplayVerifiedChainMismatch,
    ReplayResponseMetadataMismatch,
    ReplayResponseHashMismatch,
    CandidateNotFound,
    CandidateStateAmbiguous,
    CandidateNotSelfVerified,
    RestNotSelfVerified,
    NotSameTimestampMismatch,
    IntraBatchPrefix,
    PrefixClassificationMismatch,
    PrefixMetadataInvalid,
    PrefixStillAuthorized,
    PrefixEvidenceMissing,
    PrefixEvidenceTruncated,
    ConvergenceNotHigher,
    ConvergenceNotExact,
    ConvergenceNotAtTail,
}

impl ReconciliationFailureReason {
    /// Stable snake-case spelling for persisted reason-code arrays.
    #[must_use]
    pub const fn code(self) -> &'static str {
        match self {
            Self::ShutdownRequested => "validator_stopped_before_proof_completed",
            Self::MissingEvidence => "missing_evidence",
            Self::AwaitingRetiredEvidence => "awaiting_retired_evidence",
            Self::RetiredEvidenceInvalid => "retired_evidence_invalid",
            Self::ClosedPrefixInvalid => "closed_prefix_invalid",
            Self::ConvergenceAfterClosure => "convergence_after_closure",
            Self::UnsupportedSchema => "unsupported_schema",
            Self::GateNotReady => "gate_not_ready",
            Self::GateChanged => "gate_changed",
            Self::GateStale => "gate_stale",
            Self::GateTimeInvalid => "gate_time_invalid",
            Self::AssetReadChanged => "asset_read_changed",
            Self::AssetIdentityMismatch => "asset_identity_mismatch",
            Self::ViewNotSynced => "view_not_synced",
            Self::CheckpointInvalid => "checkpoint_invalid",
            Self::LineageIncomplete => "lineage_incomplete",
            Self::StablePrefixChanged => "stable_prefix_changed",
            Self::RawIndexInvalid => "raw_index_invalid",
            Self::RawDigestMismatch => "raw_digest_mismatch",
            Self::RawMappingMissing => "raw_mapping_missing",
            Self::JournalInvalid => "journal_invalid",
            Self::JournalGap => "journal_gap",
            Self::JournalBarrier => "journal_barrier",
            Self::JournalContinuityMismatch => "journal_continuity_mismatch",
            Self::RawEventUnjournaled => "raw_event_unjournaled",
            Self::ReplayFailed => "replay_failed",
            Self::ReplayRootStateMismatch => "replay_root_state_mismatch",
            Self::ReplayTransitionBeforeMismatch => "replay_transition_before_mismatch",
            Self::ReplayTransitionAfterMismatch => "replay_transition_after_mismatch",
            Self::ReplayMaterializedTailMismatch => "replay_materialized_tail_mismatch",
            Self::ReplayVerifiedChainMismatch => "replay_verified_chain_mismatch",
            Self::ReplayResponseMetadataMismatch => "replay_response_metadata_mismatch",
            Self::ReplayResponseHashMismatch => "replay_response_hash_mismatch",
            Self::CandidateNotFound => "candidate_not_found",
            Self::CandidateStateAmbiguous => "candidate_state_ambiguous",
            Self::CandidateNotSelfVerified => "candidate_not_self_verified",
            Self::RestNotSelfVerified => "rest_not_self_verified",
            Self::NotSameTimestampMismatch => "not_same_timestamp_mismatch",
            Self::IntraBatchPrefix => "intra_batch_prefix",
            Self::PrefixClassificationMismatch => "prefix_classification_mismatch",
            Self::PrefixMetadataInvalid => "prefix_metadata_invalid",
            Self::PrefixStillAuthorized => "prefix_still_authorized",
            Self::PrefixEvidenceMissing => "prefix_evidence_missing",
            Self::PrefixEvidenceTruncated => "prefix_evidence_truncated",
            Self::ConvergenceNotHigher => "convergence_not_higher",
            Self::ConvergenceNotExact => "convergence_not_exact",
            Self::ConvergenceNotAtTail => "convergence_not_at_tail",
        }
    }
}

/// Result of the retrospective verifier.  `Unresolved` never alters the raw validator verdict.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReferenceForkVerification {
    Reconciled(Box<ReferenceForkProof>),
    Unresolved {
        reasons: BTreeSet<ReconciliationFailureReason>,
    },
}

impl ReferenceForkVerification {
    pub(crate) fn unresolved(reason: ReconciliationFailureReason) -> Self {
        Self::Unresolved {
            reasons: BTreeSet::from([reason]),
        }
    }
}

#[derive(Clone, Copy)]
struct SemanticGate<'a> {
    producer_instance_id: &'a str,
    global_invalidation_epoch: u64,
    raw_gap_epoch: u64,
}

#[derive(Clone, Copy)]
struct CompleteLineage<'a> {
    root_seq: u64,
    replay_start_seq: u64,
    raw_start_id: u64,
    tail_seq: u64,
    root_raw_id: u64,
    tail_raw_id: u64,
    max_raw_id: u64,
    connection_generation: u64,
    raw_gap_epoch: u64,
    root_state: &'a ReferenceBookState,
    tail_state: &'a ReferenceBookState,
}

#[derive(Clone)]
struct CandidateReplayMatch {
    causal_seq: u64,
    verified_ws_hash_chain: Vec<VerifiedWsHashEntry>,
}

struct ReplayResult {
    commit_book: Option<OrderBookResponse>,
    candidates: Vec<CandidateReplayMatch>,
    convergence_causal_seq: Option<u64>,
    tail_book: OrderBook,
    anchor_book: Option<OrderBook>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ComputedClassification {
    UpstreamReferenceFork,
    ExpiredAuthorizedPrefix {
        candidate_match_index: usize,
        replay_match_index: usize,
    },
}

/// Rejects unusable Redis evidence and impossible candidate windows before filesystem I/O.
///
/// This is deliberately a negative-only gate. Passing it does not weaken or replace any check in
/// [`verify_reference_fork`]. In particular, the second asset/gate/ROLE reads and stable-prefix
/// witnesses remain mandatory for a reconciled proof.
pub fn preflight_reference_fork(
    input: ReferenceForkPreflightInput<'_>,
) -> Result<(), ReconciliationFailureReason> {
    let gate_first = input
        .gate_first
        .ok_or(ReconciliationFailureReason::MissingEvidence)?;
    let proof_end_ms = input.convergence.checked_at_ms;
    let gate_token = validate_gate(
        input.source,
        input.gate_first_read_at_ms,
        input.gate_freshness_ms,
        gate_first,
        proof_end_ms,
    )?;
    validate_archive(
        input.asset_first,
        input.source,
        &input.observation.asset_id,
        &input.observation.condition_id,
        input.expected_producer_instance_id,
        input.expected_root_causal_seq,
        gate_token,
    )?;
    let _ = validate_asset_read(
        input.asset_first,
        &input.observation.asset_id,
        &input.observation.condition_id,
        input.expected_producer_instance_id,
        gate_token,
    )?;
    let authority = proof_evidence(input.asset_first)?;
    let evidence = authority.as_ref();
    let lineage = validate_lineage(evidence, gate_token)?;
    validate_closure_time(input.asset_first, proof_end_ms)?;
    validate_evidence_gate_time(evidence, gate_first, proof_end_ms)?;
    validate_candidate_input(input.observation)?;
    validate_candidate_classification_input(input.observation)?;
    validate_convergence_input(input.observation, input.convergence, evidence.view_version)?;

    if lineage.root_state.timestamp.as_deref().is_some_and(|root| {
        compare_decimal_timestamps(root, &input.observation.ws_timestamp)
            == Some(std::cmp::Ordering::Greater)
    }) {
        return Err(ReconciliationFailureReason::CandidateNotFound);
    }
    Ok(())
}

/// Independently verifies one retrospective upstream-reference-fork candidate.
#[must_use]
pub fn verify_reference_fork(input: &ReferenceForkVerificationInput) -> ReferenceForkVerification {
    verify_reference_fork_cancellable(input, &ProofCancellation::default())
}

/// Cooperatively verifies a proof, returning unresolved if explicit stop is observed.
/// Callers running this on a blocking task must still join that task before exiting.
pub fn verify_reference_fork_cancellable(
    input: &ReferenceForkVerificationInput,
    stop: &ProofCancellation,
) -> ReferenceForkVerification {
    match verify_reference_fork_inner(input, stop) {
        Ok(proof) => ReferenceForkVerification::Reconciled(Box::new(proof)),
        Err(reason) => ReferenceForkVerification::unresolved(reason),
    }
}

fn verify_reference_fork_inner(
    input: &ReferenceForkVerificationInput,
    stop: &ProofCancellation,
) -> Result<ReferenceForkProof, ReconciliationFailureReason> {
    check_verification_stop(stop)?;
    let gate_first = input
        .gate_first
        .as_ref()
        .ok_or(ReconciliationFailureReason::MissingEvidence)?;
    let gate_second = input
        .gate_second
        .as_ref()
        .ok_or(ReconciliationFailureReason::MissingEvidence)?;
    let proof_end_ms = input.convergence.checked_at_ms;
    let gate_token = validate_gates(input, gate_first, gate_second, proof_end_ms)?;

    if input.asset_first != input.asset_second {
        return Err(ReconciliationFailureReason::AssetReadChanged);
    }
    validate_archive(
        &input.asset_first,
        &input.source,
        &input.observation.asset_id,
        &input.observation.condition_id,
        &input.expected_producer_instance_id,
        input.expected_root_causal_seq,
        gate_token,
    )?;
    let (top, snapshot, anchor, anchor_lineage) = validate_asset_read(
        &input.asset_first,
        &input.observation.asset_id,
        &input.observation.condition_id,
        &input.expected_producer_instance_id,
        gate_token,
    )?;
    let authority = proof_evidence(&input.asset_first)?;
    let evidence = authority.as_ref();
    let lineage = validate_lineage(evidence, gate_token)?;
    validate_closure_time(&input.asset_first, proof_end_ms)?;
    validate_evidence_gate_time(evidence, gate_first, proof_end_ms)?;
    validate_evidence_gate_time(evidence, gate_second, proof_end_ms)?;
    validate_stable_prefixes(&input.scan)?;
    let closed = input.asset_first.closed_prefix.as_ref();
    let raw_from = if closed.is_some() {
        input
            .scan
            .journal
            .iter()
            .filter_map(|record| {
                record
                    .context
                    .as_ref()
                    .and_then(ReferenceCausalContext::raw)
                    .map(|raw| raw.raw_record_id)
            })
            .min()
            .unwrap_or(lineage.raw_start_id)
            .min(lineage.raw_start_id)
    } else {
        lineage.raw_start_id
    };
    let raw = validate_raw_evidence(&input.scan, evidence, lineage, raw_from, stop)?;
    let journal = validate_journal(&input.scan, evidence, lineage, closed, stop)?;
    if let Some(closed) = closed {
        validate_closed_raw_completeness(
            &input.scan,
            &raw,
            evidence,
            Some(closed),
            input.convergence.checked_at_ms,
            stop,
        )?;
    } else if evidence.lineage.replay_dependency.is_some() {
        validate_closed_raw_completeness(
            &input.scan,
            &raw,
            evidence,
            None,
            input.convergence.checked_at_ms,
            stop,
        )?;
    } else {
        validate_raw_to_journal_completeness(&input.scan, &journal, evidence, lineage, stop)?;
    }
    validate_candidate_input(&input.observation)?;
    validate_candidate_classification_input(&input.observation)?;
    validate_convergence_input(
        &input.observation,
        &input.convergence,
        evidence.view_version,
    )?;

    let anchor_seq = input
        .asset_first
        .closed_prefix
        .as_ref()
        .map(|_| anchor_lineage.tail_seq);
    let replay = replay_lineage(raw, &journal, evidence, lineage, input, anchor_seq, stop)?;
    if anchor_seq.is_some() && replay.anchor_book.is_none() {
        return Err(ReconciliationFailureReason::ClosedPrefixInvalid);
    }
    if let Some(book) = &replay.anchor_book {
        if replay_chain(book) != snapshot.verified_ws_hash_chain
            || !materialized_chain_valid(
                &snapshot.verified_ws_hash_chain,
                &snapshot.timestamp,
                &snapshot.last_verified_hash,
                snapshot.published_at_ms,
            )
        {
            return Err(ReconciliationFailureReason::ReplayVerifiedChainMismatch);
        }
    }
    let materialized_tail_seq = anchor_seq.unwrap_or(lineage.tail_seq);
    let tail_is_ws_book_mutation = journal
        .iter()
        .find(|record| record.causal_seq == materialized_tail_seq)
        .is_some_and(|record| {
            (record.source == ReferenceMutationSource::WsBook
                && record.disposition == ReferenceDisposition::VerifiedMutation)
                || record.bootstrap_origin.is_some()
        });
    validate_materialized_tail(
        top,
        snapshot,
        anchor,
        anchor_lineage,
        replay.anchor_book.as_ref().unwrap_or(&replay.tail_book),
        tail_is_ws_book_mutation,
    )?;
    let evidence_tail_book = replay_orderbook_response(&replay.tail_book, evidence)?;
    let candidate = match replay.candidates.as_slice() {
        [] => return Err(ReconciliationFailureReason::CandidateNotFound),
        [candidate] => candidate,
        _ => return Err(ReconciliationFailureReason::CandidateStateAmbiguous),
    };
    let classification =
        build_reference_fork_classification(&input.observation, &replay.candidates)?;
    let convergence_causal_seq = replay
        .convergence_causal_seq
        .ok_or(ReconciliationFailureReason::ConvergenceNotAtTail)?;
    let evidence_manifest = ReferenceForkEvidenceManifest {
        recovery_root: if evidence.lineage.replay_dependency.is_some() {
            Some(crate::model::RecoveryRootWitness {
                commit_book: replay
                    .commit_book
                    .clone()
                    .ok_or(ReconciliationFailureReason::ReplayRootStateMismatch)?,
                origin_record: serde_json::to_value(
                    journal
                        .first()
                        .ok_or(ReconciliationFailureReason::ReplayFailed)?,
                )
                .map_err(|_| ReconciliationFailureReason::ReplayFailed)?,
                commit_record: serde_json::to_value(
                    journal
                        .iter()
                        .find(|r| r.causal_seq == lineage.root_seq)
                        .ok_or(ReconciliationFailureReason::ReplayFailed)?,
                )
                .map_err(|_| ReconciliationFailureReason::ReplayFailed)?,
            })
        } else {
            None
        },
        schema_version: if evidence.lineage.replay_dependency.is_some() {
            5
        } else if input.asset_first.closed_prefix.is_some() {
            4
        } else {
            PROOF_MANIFEST_SCHEMA_VERSION
        },
        closed_prefix_anchor: replay
            .anchor_book
            .as_ref()
            .map(|book| {
                Ok::<_, ReconciliationFailureReason>(crate::model::ClosedPrefixAnchorWitness {
                    causal_seq: anchor_lineage.tail_seq,
                    journal_record: serde_json::to_value(
                        journal
                            .iter()
                            .find(|record| record.causal_seq == anchor_lineage.tail_seq)
                            .ok_or(ReconciliationFailureReason::ClosedPrefixInvalid)?,
                    )
                    .map_err(|_| ReconciliationFailureReason::ClosedPrefixInvalid)?,
                    book: replay_orderbook_response(book, anchor)?,
                    verified_ws_hash_chain: replay_chain(book),
                })
            })
            .transpose()?,
        epoch_scoped: input.scan.epoch_scoped,
        source: input.source.clone(),
        verified_at_ms: input.verified_at_ms,
        gate_freshness_ms: input.gate_freshness_ms,
        gate_first_read_at_ms: input.gate_first_read_at_ms,
        gate_second_read_at_ms: input.gate_second_read_at_ms,
        gate_first: serde_json::to_value(gate_first)
            .map_err(|_| ReconciliationFailureReason::ReplayFailed)?,
        gate_second: serde_json::to_value(gate_second)
            .map_err(|_| ReconciliationFailureReason::ReplayFailed)?,
        asset_first: serde_json::to_value(&input.asset_first)
            .map_err(|_| ReconciliationFailureReason::ReplayFailed)?,
        asset_second: serde_json::to_value(&input.asset_second)
            .map_err(|_| ReconciliationFailureReason::ReplayFailed)?,
        raw_index_range: input.scan.raw_index_range.clone(),
        journal_range: input.scan.journal_range.clone(),
        raw_segment_ranges: input.scan.raw_segment_ranges.clone(),
        raw_index_scanned_from: input.scan.raw_index_coverage.scanned_from,
        raw_index_scanned_through: input.scan.raw_index_coverage.scanned_through,
        raw_index_sequence_complete: input.scan.raw_index_coverage.sequence_complete,
        raw_index_retained_mapping_records: input.scan.raw_index_coverage.retained_mapping_records,
        raw_index_retained_target_records: input.scan.raw_index_coverage.retained_target_records,
        journal_scanned_through: input.scan.journal_coverage.scanned_through,
        journal_scanned_from: input.scan.journal_coverage.scanned_from,
        journal_sequence_complete: input.scan.journal_coverage.sequence_complete,
        journal_retained_target_records: input.scan.journal_coverage.retained_target_records,
    };

    check_verification_stop(stop)?;
    Ok(ReferenceForkProof {
        classification,
        producer_instance_id: evidence.producer_instance_id.clone(),
        global_invalidation_epoch: evidence.global_invalidation_epoch,
        raw_gap_epoch: lineage.raw_gap_epoch,
        candidate_view_version: input.observation.view_version,
        convergence_view_version: input.convergence.view_version,
        evidence_view_version: evidence.view_version,
        recovery_incarnation: evidence.recovery_token.incarnation,
        recovery_revision: evidence.recovery_token.revision,
        root_causal_seq: lineage.root_seq,
        candidate_causal_seq: candidate.causal_seq,
        convergence_causal_seq,
        evidence_tail_causal_seq: lineage.tail_seq,
        root_raw_record_id: lineage.root_raw_id,
        max_raw_record_id: lineage.max_raw_id,
        evidence_tail_raw_record_id: lineage.tail_raw_id,
        evidence_tail_timestamp: evidence.timestamp.clone(),
        evidence_tail_hash: evidence.last_verified_hash.clone(),
        evidence_tail_book,
        candidate_timestamp: input.observation.ws_timestamp.clone(),
        ws_hash: input.observation.ws_hash.clone(),
        rest_hash: input.observation.rest_book.hash.clone(),
        convergence_event_id: input.convergence.validation_event_id.clone(),
        convergence_sequence: input.convergence.validation_sequence,
        convergence_round: input.convergence.validation_round,
        convergence_checked_at_ms: input.convergence.checked_at_ms,
        convergence_timestamp: input.convergence.rest_book.timestamp.clone(),
        convergence_hash: input.convergence.rest_book.hash.clone(),
        convergence_rest_book: input.convergence.rest_book.clone(),
        evidence_manifest,
    })
}

fn check_verification_stop(stop: &ProofCancellation) -> Result<(), ReconciliationFailureReason> {
    if stop.is_requested() {
        Err(ReconciliationFailureReason::ShutdownRequested)
    } else {
        Ok(())
    }
}

fn build_reference_fork_classification(
    observation: &ReferenceForkObservation,
    candidates: &[CandidateReplayMatch],
) -> Result<ReferenceForkClassification, ReconciliationFailureReason> {
    let replay_candidate_states = candidates
        .iter()
        .map(|candidate| ReferenceForkReplayCandidateState {
            causal_seq: candidate.causal_seq,
            verified_ws_hash_chain: candidate.verified_ws_hash_chain.clone(),
        })
        .collect::<Vec<_>>();
    let chains = ReferenceForkChainWitness {
        candidate_snapshot_published_at_ms: observation.candidate_snapshot_published_at_ms,
        candidate_verified_ws_hash_chain: observation.candidate_verified_ws_hash_chain.clone(),
        replay_candidate_states,
    };
    let computed = compute_reference_fork_classification(
        &chains,
        observation.checked_at_ms,
        &observation.ws_timestamp,
        &observation.ws_hash,
        &observation.rest_book.hash,
    )?;
    match computed {
        ComputedClassification::UpstreamReferenceFork => {
            Ok(ReferenceForkClassification::UpstreamReferenceFork(chains))
        }
        ComputedClassification::ExpiredAuthorizedPrefix {
            candidate_match_index,
            replay_match_index,
        } => {
            let replay_chain = &chains.replay_candidate_states[0].verified_ws_hash_chain;
            let candidate_match =
                chains.candidate_verified_ws_hash_chain[candidate_match_index].clone();
            let replay_match = replay_chain[replay_match_index].clone();
            Ok(ReferenceForkClassification::ExpiredAuthorizedPrefix(
                ExpiredAuthorizedPrefixWitness {
                    chains,
                    candidate_match_index: u64::try_from(candidate_match_index)
                        .map_err(|_| ReconciliationFailureReason::PrefixMetadataInvalid)?,
                    replay_match_index: u64::try_from(replay_match_index)
                        .map_err(|_| ReconciliationFailureReason::PrefixMetadataInvalid)?,
                    candidate_match,
                    replay_match,
                },
            ))
        }
    }
}

/// Recomputes the exact retrospective classification from immutable candidate data and both
/// complete bounded replay witnesses. Selected indices/entries and the serialized enum are never
/// treated as authority.
pub(crate) struct ReferenceForkClassificationValidation<'a> {
    pub classification: &'a ReferenceForkClassification,
    pub candidate_snapshot_published_at_ms: u64,
    pub candidate_verified_ws_hash_chain: &'a [VerifiedWsHashEntry],
    pub candidate_checked_at_ms: u64,
    pub candidate_timestamp: &'a str,
    pub ws_hash: &'a str,
    pub rest_hash: &'a str,
    pub candidate_causal_seq: u64,
}

pub(crate) fn validate_reference_fork_classification(
    input: &ReferenceForkClassificationValidation<'_>,
) -> Result<(), ReconciliationFailureReason> {
    let chains = match input.classification {
        ReferenceForkClassification::UpstreamReferenceFork(chains) => chains,
        ReferenceForkClassification::ExpiredAuthorizedPrefix(witness) => &witness.chains,
    };
    if chains.candidate_snapshot_published_at_ms != input.candidate_snapshot_published_at_ms
        || chains.candidate_verified_ws_hash_chain != input.candidate_verified_ws_hash_chain
        || chains.replay_candidate_states.len() != 1
        || chains.replay_candidate_states[0].causal_seq != input.candidate_causal_seq
    {
        return Err(ReconciliationFailureReason::PrefixClassificationMismatch);
    }
    let computed = compute_reference_fork_classification(
        chains,
        input.candidate_checked_at_ms,
        input.candidate_timestamp,
        input.ws_hash,
        input.rest_hash,
    )?;
    match (input.classification, computed) {
        (
            ReferenceForkClassification::UpstreamReferenceFork(_),
            ComputedClassification::UpstreamReferenceFork,
        ) => Ok(()),
        (
            ReferenceForkClassification::ExpiredAuthorizedPrefix(witness),
            ComputedClassification::ExpiredAuthorizedPrefix {
                candidate_match_index,
                replay_match_index,
            },
        ) => {
            let serialized_candidate_index = usize::try_from(witness.candidate_match_index)
                .map_err(|_| ReconciliationFailureReason::PrefixClassificationMismatch)?;
            let serialized_replay_index = usize::try_from(witness.replay_match_index)
                .map_err(|_| ReconciliationFailureReason::PrefixClassificationMismatch)?;
            let replay_chain = &witness.chains.replay_candidate_states[0].verified_ws_hash_chain;
            if serialized_candidate_index != candidate_match_index
                || serialized_replay_index != replay_match_index
                || witness.candidate_match
                    != witness.chains.candidate_verified_ws_hash_chain[candidate_match_index]
                || witness.replay_match != replay_chain[replay_match_index]
            {
                return Err(ReconciliationFailureReason::PrefixClassificationMismatch);
            }
            Ok(())
        }
        _ => Err(ReconciliationFailureReason::PrefixClassificationMismatch),
    }
}

fn compute_reference_fork_classification(
    chains: &ReferenceForkChainWitness,
    candidate_checked_at_ms: u64,
    candidate_timestamp: &str,
    ws_hash: &str,
    rest_hash: &str,
) -> Result<ComputedClassification, ReconciliationFailureReason> {
    if chains.replay_candidate_states.len() != 1 {
        return Err(if chains.replay_candidate_states.is_empty() {
            ReconciliationFailureReason::CandidateNotFound
        } else {
            ReconciliationFailureReason::CandidateStateAmbiguous
        });
    }
    let candidate_chain = &chains.candidate_verified_ws_hash_chain;
    let replay_chain = &chains.replay_candidate_states[0].verified_ws_hash_chain;
    validate_classification_chain(
        candidate_chain,
        candidate_timestamp,
        ws_hash,
        Some(chains.candidate_snapshot_published_at_ms),
    )?;
    if let Err(reason) =
        validate_classification_chain(replay_chain, candidate_timestamp, ws_hash, None)
    {
        return Err(match reason {
            ReconciliationFailureReason::PrefixEvidenceTruncated => reason,
            _ => ReconciliationFailureReason::PrefixClassificationMismatch,
        });
    }

    let matching_indices = |chain: &[VerifiedWsHashEntry]| {
        chain
            .iter()
            .enumerate()
            .take(chain.len().saturating_sub(1))
            .filter_map(|(index, entry)| {
                (entry.timestamp == candidate_timestamp && entry.hash == rest_hash).then_some(index)
            })
            .collect::<Vec<_>>()
    };
    let candidate_matches = matching_indices(candidate_chain);
    let replay_matches = matching_indices(replay_chain);
    match (candidate_matches.as_slice(), replay_matches.as_slice()) {
        ([], []) => Ok(ComputedClassification::UpstreamReferenceFork),
        ([candidate_index], [replay_index]) => {
            let candidate_entry = &candidate_chain[*candidate_index];
            let replay_entry = &replay_chain[*replay_index];
            validate_matched_derived_entry(candidate_entry)?;
            validate_matched_derived_entry(replay_entry)
                .map_err(|_| ReconciliationFailureReason::PrefixClassificationMismatch)?;
            let created_at_ms = candidate_entry
                .proof_created_at_ms
                .ok_or(ReconciliationFailureReason::PrefixMetadataInvalid)?;
            let valid_until_ms = candidate_entry
                .valid_until_ms
                .ok_or(ReconciliationFailureReason::PrefixMetadataInvalid)?;
            if created_at_ms > chains.candidate_snapshot_published_at_ms
                || created_at_ms > candidate_checked_at_ms
            {
                return Err(ReconciliationFailureReason::PrefixMetadataInvalid);
            }
            if candidate_checked_at_ms < valid_until_ms {
                return Err(ReconciliationFailureReason::PrefixStillAuthorized);
            }
            Ok(ComputedClassification::ExpiredAuthorizedPrefix {
                candidate_match_index: *candidate_index,
                replay_match_index: *replay_index,
            })
        }
        _ => Err(ReconciliationFailureReason::PrefixClassificationMismatch),
    }
}

fn validate_candidate_classification_input(
    observation: &ReferenceForkObservation,
) -> Result<(), ReconciliationFailureReason> {
    let chain = &observation.candidate_verified_ws_hash_chain;
    validate_classification_chain(
        chain,
        &observation.ws_timestamp,
        &observation.ws_hash,
        Some(observation.candidate_snapshot_published_at_ms),
    )?;
    let matches = chain
        .iter()
        .take(chain.len().saturating_sub(1))
        .filter(|entry| {
            entry.timestamp == observation.ws_timestamp && entry.hash == observation.rest_book.hash
        })
        .collect::<Vec<_>>();
    match matches.as_slice() {
        [] => Ok(()),
        [entry] => {
            validate_matched_derived_entry(entry)?;
            let created_at_ms = entry
                .proof_created_at_ms
                .ok_or(ReconciliationFailureReason::PrefixMetadataInvalid)?;
            let valid_until_ms = entry
                .valid_until_ms
                .ok_or(ReconciliationFailureReason::PrefixMetadataInvalid)?;
            if created_at_ms > observation.candidate_snapshot_published_at_ms
                || created_at_ms > observation.checked_at_ms
            {
                return Err(ReconciliationFailureReason::PrefixMetadataInvalid);
            }
            if observation.checked_at_ms < valid_until_ms {
                return Err(ReconciliationFailureReason::PrefixStillAuthorized);
            }
            Ok(())
        }
        _ => Err(ReconciliationFailureReason::PrefixClassificationMismatch),
    }
}

fn validate_classification_chain(
    chain: &[VerifiedWsHashEntry],
    candidate_timestamp: &str,
    ws_hash: &str,
    published_at_ms: Option<u64>,
) -> Result<(), ReconciliationFailureReason> {
    if chain.len() >= VERIFIED_WS_PREFIX_RETENTION {
        return Err(ReconciliationFailureReason::PrefixEvidenceTruncated);
    }
    let tail = chain
        .last()
        .ok_or(ReconciliationFailureReason::PrefixEvidenceMissing)?;
    for (index, entry) in chain.iter().enumerate() {
        if entry.timestamp != candidate_timestamp
            || !valid_sha1_hex(&entry.hash)
            || (index > 0 && chain[index - 1].hash == entry.hash)
        {
            return Err(ReconciliationFailureReason::PrefixMetadataInvalid);
        }
        match (entry.proof_created_at_ms, entry.valid_until_ms) {
            (None, None) => {}
            (Some(created_at_ms), Some(_)) => {
                validate_derived_entry(entry)?;
                if published_at_ms.is_some_and(|published| created_at_ms > published) {
                    return Err(ReconciliationFailureReason::PrefixMetadataInvalid);
                }
            }
            _ => return Err(ReconciliationFailureReason::PrefixMetadataInvalid),
        }
    }
    if tail.hash != ws_hash || tail.proof_created_at_ms.is_some() || tail.valid_until_ms.is_some() {
        return Err(ReconciliationFailureReason::PrefixMetadataInvalid);
    }
    Ok(())
}

fn validate_derived_entry(entry: &VerifiedWsHashEntry) -> Result<(), ReconciliationFailureReason> {
    let created_at_ms = entry
        .proof_created_at_ms
        .ok_or(ReconciliationFailureReason::PrefixMetadataInvalid)?;
    let valid_until_ms = entry
        .valid_until_ms
        .ok_or(ReconciliationFailureReason::PrefixMetadataInvalid)?;
    if valid_until_ms.checked_sub(created_at_ms) != Some(5_000) {
        return Err(ReconciliationFailureReason::PrefixMetadataInvalid);
    }
    Ok(())
}

fn validate_matched_derived_entry(
    entry: &VerifiedWsHashEntry,
) -> Result<(), ReconciliationFailureReason> {
    if entry.proof_created_at_ms.is_none() && entry.valid_until_ms.is_none() {
        return Err(ReconciliationFailureReason::IntraBatchPrefix);
    }
    validate_derived_entry(entry)
}

fn validate_gates<'a>(
    input: &'a ReferenceForkVerificationInput,
    first: &'a ReferenceEvidenceGate,
    second: &'a ReferenceEvidenceGate,
    proof_end_ms: u64,
) -> Result<SemanticGate<'a>, ReconciliationFailureReason> {
    if input.gate_second_read_at_ms < input.gate_first_read_at_ms
        || input.verified_at_ms < input.gate_second_read_at_ms
    {
        return Err(ReconciliationFailureReason::GateTimeInvalid);
    }
    let first_token = validate_gate(
        &input.source,
        input.gate_first_read_at_ms,
        input.gate_freshness_ms,
        first,
        proof_end_ms,
    )?;
    let second_token = validate_gate(
        &input.source,
        input.gate_second_read_at_ms,
        input.gate_freshness_ms,
        second,
        proof_end_ms,
    )?;
    if second_token.raw_gap_epoch != first_token.raw_gap_epoch
        || second_token.producer_instance_id != first_token.producer_instance_id
        || first.global_invalidation_epoch != second.global_invalidation_epoch
    {
        return Err(ReconciliationFailureReason::GateChanged);
    }
    if second.published_at_ms < first.published_at_ms {
        return Err(ReconciliationFailureReason::GateTimeInvalid);
    }
    Ok(first_token)
}

fn validate_gate<'a>(
    source: &str,
    read_at_ms: u64,
    gate_freshness_ms: u64,
    gate: &'a ReferenceEvidenceGate,
    proof_end_ms: u64,
) -> Result<SemanticGate<'a>, ReconciliationFailureReason> {
    if gate.schema_version != EVIDENCE_SCHEMA_VERSION {
        return Err(ReconciliationFailureReason::UnsupportedSchema);
    }
    if gate.source != source {
        return Err(ReconciliationFailureReason::GateChanged);
    }
    if gate.state != ReferenceEvidenceGateState::Ready || gate.writers_healthy != Some(true) {
        return Err(ReconciliationFailureReason::GateNotReady);
    }
    let raw_gap_epoch = gate
        .raw_gap_epoch
        .ok_or(ReconciliationFailureReason::GateNotReady)?;
    if gate.published_at_ms > read_at_ms || gate.published_at_ms < proof_end_ms {
        return Err(ReconciliationFailureReason::GateTimeInvalid);
    }
    if read_at_ms.saturating_sub(gate.published_at_ms) > gate_freshness_ms {
        return Err(ReconciliationFailureReason::GateStale);
    }
    Ok(SemanticGate {
        producer_instance_id: &gate.producer_instance_id,
        global_invalidation_epoch: gate.global_invalidation_epoch,
        raw_gap_epoch,
    })
}

fn validate_closure_time(
    read: &ReferenceAssetRead,
    proof_end_ms: u64,
) -> Result<(), ReconciliationFailureReason> {
    if read.closed_prefix.as_ref().is_some_and(|closed| {
        closed
            .closure
            .mutation_started_at_ms
            .is_none_or(|started| started <= proof_end_ms)
    }) {
        return Err(ReconciliationFailureReason::ConvergenceAfterClosure);
    }
    Ok(())
}

/// Reject schema5 metadata which does not bind a real origin and a distinct visible commit.
pub(crate) fn recovery_root_witness_valid(proof: &ReferenceForkProof) -> bool {
    fn checked(proof: &ReferenceForkProof) -> Option<()> {
        let manifest = &proof.evidence_manifest;
        if manifest.schema_version != 5 {
            return None;
        }
        let witness = manifest.recovery_root.as_ref()?;
        let asset: ReferenceAssetRead =
            serde_json::from_value(manifest.asset_first.clone()).ok()?;
        let authority = proof_evidence(&asset).ok()?;
        let evidence = authority.as_ref();
        let dependency = evidence.lineage.replay_dependency.as_ref()?;
        let input = evidence.lineage.root_input.as_ref()?;
        let origin: ReferenceJournalRecord =
            serde_json::from_value(witness.origin_record.clone()).ok()?;
        let commit: ReferenceJournalRecord =
            serde_json::from_value(witness.commit_record.clone()).ok()?;
        if !journal_schema_valid(&origin)
            || !journal_schema_valid(&commit)
            || !journal3_root_action_valid(&commit)
            || commit.schema_version != 3
            || origin.causal_seq != dependency.origin_causal_seq
            || origin.causal_seq > commit.causal_seq
            || commit.causal_seq != proof.root_causal_seq
            || commit.disposition != ReferenceDisposition::VerifiedRoot
            || Some(&commit.after) != evidence.lineage.root_state.as_ref()
            || commit.bootstrap_origin
                != (origin.causal_seq < commit.causal_seq).then_some(origin.causal_seq)
            || origin.bootstrap_origin.is_some()
            || [&origin, &commit].iter().any(|r| {
                r.run_id != proof.producer_instance_id
                    || r.asset_id != evidence.asset_id
                    || r.condition_id != evidence.condition_id
            })
            || dependency
                .min_raw_record_id
                .is_none_or(|id| id == 0 || id > proof.max_raw_record_id)
            || manifest.journal_scanned_from > dependency.origin_causal_seq
            || manifest.raw_index_scanned_from > dependency.min_raw_record_id?
        {
            return None;
        }
        let commit_book = &witness.commit_book;
        if commit_book.asset_id != evidence.asset_id
            || commit_book.market != evidence.condition_id
            || Some(commit_book.timestamp.as_str()) != commit.after.timestamp.as_deref()
            || Some(commit_book.hash.as_str()) != commit.after.last_verified_hash.as_deref()
            || generate_orderbook_summary_hash(commit_book).ok().as_deref()
                != Some(commit_book.hash.as_str())
        {
            return None;
        }
        if matches!(
            commit.context,
            Some(ReferenceCausalContext::TargetFrameV1(_))
        ) {
            let frame_book = validate_target_context(&commit, evidence).ok()?;
            let frame = serde_json::to_value(frame_book).ok()?;
            let complete = serde_json::to_value(commit_book).ok()?;
            for field in [
                "asset_id",
                "market",
                "timestamp",
                "hash",
                "bids",
                "asks",
                "min_order_size",
                "tick_size",
                "neg_risk",
                "last_trade_price",
            ] {
                if frame
                    .get(field)
                    .is_some_and(|value| !value.is_null() && Some(value) != complete.get(field))
                {
                    return None;
                }
            }
        }
        match input {
            ReferenceRootInput::MainRaw { raw_record_id } => {
                if *raw_record_id == 0
                    || *raw_record_id != proof.root_raw_record_id
                    || evidence.lineage.root_raw_record_id != Some(*raw_record_id)
                    || commit.context.as_ref()?.raw()?.raw_record_id != *raw_record_id
                {
                    return None;
                }
            }
            ReferenceRootInput::JournalCommit { causal_seq } => {
                if *causal_seq != commit.causal_seq
                    || proof.root_raw_record_id != 0
                    || evidence.lineage.root_raw_record_id.is_some()
                    || commit
                        .context
                        .as_ref()
                        .and_then(ReferenceCausalContext::raw)
                        .is_some()
                {
                    return None;
                }
                if matches!(
                    commit.context,
                    Some(ReferenceCausalContext::TargetFrameV1(_))
                ) {
                    validate_target_context(&commit, evidence).ok()?;
                } else if commit.source != ReferenceMutationSource::WsQuietFinalize
                    || commit.bootstrap_origin.is_none()
                {
                    return None;
                }
            }
        }
        if origin.source == ReferenceMutationSource::AssetGenesis {
            if origin.disposition != ReferenceDisposition::BootstrapOrigin
                || origin.context.is_some()
                || origin.replay_actions.as_deref() != Some(&[RecordedBookAction::PristineEmpty])
                || origin.before != origin.after
                || !state_matches_bootstrap(
                    &origin.after,
                    &OrderBook::new(&evidence.asset_id, &evidence.condition_id),
                )
                || origin.causal_seq == commit.causal_seq
            {
                return None;
            }
        } else if origin.disposition != ReferenceDisposition::VerifiedRoot {
            return None;
        }
        Some(())
    }
    checked(proof).is_some()
}

/// Report projection revalidates the new archive domain; legacy manifest3 never enters this path.
pub(crate) fn closed_manifest_matches(
    candidate: &crate::model::ReferenceForkCandidate,
    proof: &ReferenceForkProof,
    decided_at_ms: u64,
) -> bool {
    fn checked(
        candidate: &crate::model::ReferenceForkCandidate,
        proof: &ReferenceForkProof,
        decided_at_ms: u64,
    ) -> Option<()> {
        let m = &proof.evidence_manifest;
        let first: ReferenceAssetRead = serde_json::from_value(m.asset_first.clone()).ok()?;
        let second: ReferenceAssetRead = serde_json::from_value(m.asset_second.clone()).ok()?;
        let g1: ReferenceEvidenceGate = serde_json::from_value(m.gate_first.clone()).ok()?;
        let g2: ReferenceEvidenceGate = serde_json::from_value(m.gate_second.clone()).ok()?;
        let closed = first.closed_prefix.as_ref()?;
        let anchor_witness = m.closed_prefix_anchor.as_ref()?;
        let anchor_top = first.top.as_ref()?;
        let anchor_snapshot = first.snapshot.as_ref()?;
        let anchor_evidence = first.evidence.as_ref()?;
        let anchor_record: ReferenceJournalRecord =
            serde_json::from_value(anchor_witness.journal_record.clone()).ok()?;
        let classification_chains = match &proof.classification {
            ReferenceForkClassification::UpstreamReferenceFork(chains) => chains,
            ReferenceForkClassification::ExpiredAuthorizedPrefix(witness) => &witness.chains,
        };
        if anchor_witness.causal_seq == proof.candidate_causal_seq
            && !classification_chains
                .replay_candidate_states
                .iter()
                .any(|state| {
                    state.causal_seq == anchor_witness.causal_seq
                        && state.verified_ws_hash_chain == anchor_witness.verified_ws_hash_chain
                })
        {
            return None;
        }
        if !matches!(m.schema_version, 4 | 5)
            || (m.schema_version == 5 && !recovery_root_witness_valid(proof))
            || (m.schema_version == 4 && m.recovery_root.is_some())
            || first != second
            || m.asset_first != m.asset_second
            || m.gate_freshness_ms == 0
            || m.gate_second_read_at_ms < m.gate_first_read_at_ms
            || m.verified_at_ms < m.gate_second_read_at_ms
            || decided_at_ms < m.verified_at_ms
            || g2.published_at_ms < g1.published_at_ms
            || candidate.reference_producer_instance_id.as_deref()
                != Some(&proof.producer_instance_id)
            || candidate.reference_root_causal_seq != Some(proof.root_causal_seq)
            || Some(anchor_witness.causal_seq) != anchor_evidence.lineage.tail_causal_seq
            || anchor_witness.book.asset_id != candidate.asset_id
            || anchor_witness.book.market != candidate.condition_id
            || anchor_witness.book.timestamp != anchor_evidence.timestamp
            || anchor_witness.book.hash != anchor_evidence.last_verified_hash
            || generate_orderbook_summary_hash(&anchor_witness.book)
                .ok()
                .as_deref()
                != Some(anchor_evidence.last_verified_hash.as_str())
            || anchor_snapshot.bids != anchor_witness.book.bids
            || anchor_snapshot.asks != anchor_witness.book.asks
            || anchor_top.best_bid != anchor_witness.book.bids.first().cloned()
            || anchor_top.best_ask != anchor_witness.book.asks.first().cloned()
            || anchor_snapshot.verified_ws_hash_chain != anchor_witness.verified_ws_hash_chain
            || !materialized_chain_valid(
                &anchor_witness.verified_ws_hash_chain,
                &anchor_evidence.timestamp,
                &anchor_evidence.last_verified_hash,
                anchor_evidence.published_at_ms,
            )
            || !journal_schema_valid(&anchor_record)
            || anchor_record.causal_seq != anchor_witness.causal_seq
            || anchor_record.run_id != proof.producer_instance_id
            || anchor_record.asset_id != candidate.asset_id
            || anchor_record.condition_id != candidate.condition_id
            || Some(&anchor_record.after) != anchor_evidence.lineage.tail_state.as_ref()
            || (matches!(
                (anchor_record.source, anchor_record.disposition),
                (
                    ReferenceMutationSource::WsBook,
                    ReferenceDisposition::VerifiedRoot | ReferenceDisposition::VerifiedMutation
                ) | (
                    ReferenceMutationSource::RestResync,
                    ReferenceDisposition::VerifiedRoot
                )
            ) && anchor_record.bootstrap_origin.is_none()
                && !anchor_witness.verified_ws_hash_chain.is_empty())
        {
            return None;
        }
        let token = validate_gate(
            &m.source,
            m.gate_first_read_at_ms,
            m.gate_freshness_ms,
            &g1,
            proof.convergence_checked_at_ms,
        )
        .ok()?;
        let second_token = validate_gate(
            &m.source,
            m.gate_second_read_at_ms,
            m.gate_freshness_ms,
            &g2,
            proof.convergence_checked_at_ms,
        )
        .ok()?;
        if token.producer_instance_id != second_token.producer_instance_id
            || token.global_invalidation_epoch != second_token.global_invalidation_epoch
            || token.raw_gap_epoch != second_token.raw_gap_epoch
        {
            return None;
        }
        validate_archive(
            &first,
            &m.source,
            &candidate.asset_id,
            &candidate.condition_id,
            &proof.producer_instance_id,
            proof.root_causal_seq,
            token,
        )
        .ok()?;
        validate_asset_read(
            &first,
            &candidate.asset_id,
            &candidate.condition_id,
            &proof.producer_instance_id,
            token,
        )
        .ok()?;
        validate_closure_time(&first, proof.convergence_checked_at_ms).ok()?;
        let effective = proof_evidence(&first).ok()?;
        let e = effective.as_ref();
        let lineage = validate_lineage(e, token).ok()?;
        validate_evidence_gate_time(e, &g1, proof.convergence_checked_at_ms).ok()?;
        validate_evidence_gate_time(e, &g2, proof.convergence_checked_at_ms).ok()?;
        let raw = &e.journal.raw;
        let raw_name = format!("{}.jsonl", m.source);
        let index_name = format!("{}.jsonl.index.jsonl", m.source);
        let journal_name = format!("{}.reference-journal-v1.jsonl", m.source);
        if m.source.is_empty()
            || m.source.len() > 64
            || !m
                .source
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
            || !raw.base_path.is_absolute()
            || !raw.index_path.is_absolute()
            || !e.journal.path.is_absolute()
            || raw.base_path.parent() != raw.index_path.parent()
            || raw.base_path.parent() != e.journal.path.parent()
            || raw.base_path.file_name().and_then(|v| v.to_str()) != Some(&raw_name)
            || raw.index_path.file_name().and_then(|v| v.to_str()) != Some(&index_name)
            || e.journal.path.file_name().and_then(|v| v.to_str()) != Some(&journal_name)
            || (m.epoch_scoped && !managed_epoch_path(&raw.base_path, &proof.producer_instance_id))
            || e.view_version != proof.evidence_view_version
            || e.view_version <= proof.convergence_view_version
            || e.global_invalidation_epoch != proof.global_invalidation_epoch
            || e.timestamp != proof.evidence_tail_timestamp
            || e.last_verified_hash != proof.evidence_tail_hash
            || lineage.root_seq != proof.root_causal_seq
            || lineage.tail_seq != proof.evidence_tail_causal_seq
            || lineage.root_raw_id != proof.root_raw_record_id
            || lineage.tail_raw_id != proof.evidence_tail_raw_record_id
            || lineage.max_raw_id != proof.max_raw_record_id
            || lineage.raw_gap_epoch != proof.raw_gap_epoch
            || e.recovery_token.incarnation != proof.recovery_incarnation
            || e.recovery_token.revision != proof.recovery_revision
            || raw.persisted_record_id != m.raw_index_scanned_through
            || e.journal.persisted_causal_seq != m.journal_scanned_through
            || !m.raw_index_sequence_complete
            || !m.journal_sequence_complete
            || m.raw_index_retained_mapping_records == 0
            || m.raw_index_retained_target_records == 0
            || m.journal_retained_target_records < 2
            || m.raw_index_retained_target_records > m.journal_retained_target_records
            || m.raw_index_retained_mapping_records
                > m.raw_index_scanned_through
                    .saturating_sub(m.raw_index_scanned_from)
                    .saturating_add(1)
            || m.journal_retained_target_records
                > m.journal_scanned_through
                    .saturating_sub(m.journal_scanned_from)
                    .saturating_add(1)
            || m.raw_index_scanned_from == 0
            || m.raw_index_scanned_from > lineage.raw_start_id
            || closed.closure.context.as_ref().is_some_and(|context| {
                context
                    .raw()
                    .is_some_and(|raw| m.raw_index_scanned_from > raw.raw_record_id)
            })
            || !m.raw_index_range.covers_sequence(
                m.raw_index_scanned_from,
                m.raw_index_scanned_through,
                m.raw_index_scanned_from,
                m.epoch_scoped,
            )
            || !m.journal_range.covers_sequence(
                m.journal_scanned_from,
                m.journal_scanned_through,
                lineage.replay_start_seq,
                m.epoch_scoped,
            )
            || !crate::model::raw_ranges_valid(&m.raw_segment_ranges, m.epoch_scoped)
        {
            return None;
        }
        Some(())
    }
    checked(candidate, proof, decided_at_ms).is_some()
}

fn validate_archive(
    read: &ReferenceAssetRead,
    source: &str,
    asset: &str,
    condition: &str,
    producer: &str,
    root: u64,
    gate: SemanticGate<'_>,
) -> Result<(), ReconciliationFailureReason> {
    let Some(closed) = &read.closed_prefix else {
        return validate_retired_archive(read, source, asset, condition, producer, root, gate);
    };
    let anchor = read
        .evidence
        .as_ref()
        .ok_or(ReconciliationFailureReason::MissingEvidence)?;
    let prefix = &closed.prefix;
    let closure = &closed.closure;
    let seal = &closed.seal;
    let started = closure
        .mutation_started_at_ms
        .ok_or(ReconciliationFailureReason::GateTimeInvalid)?;
    if read.retired_archive.is_some()
        || closed.schema_version != 1
        || closed.kind != "closed_prefix_v1"
        || closed.source != source
        || closed.producer_instance_id != producer
        || closed.asset_id != asset
        || closed.condition_id != condition
        || root == 0
        || closed.root_causal_seq != root
        || prefix.root_causal_seq != Some(root)
        || anchor.lineage.root_causal_seq != Some(root)
        || prefix.root_state != anchor.lineage.root_state
        || prefix.root_raw_record_id != anchor.lineage.root_raw_record_id
        || prefix.connection_generation != anchor.lineage.connection_generation
        || prefix.raw_gap_epoch != anchor.lineage.raw_gap_epoch
        || anchor
            .lineage
            .tail_causal_seq
            .zip(prefix.tail_causal_seq)
            .is_none_or(|(s, t)| s > t)
        || prefix.tail_state.as_ref() != Some(&closure.before)
        || prefix
            .tail_causal_seq
            .is_none_or(|tail| tail >= closure.causal_seq)
        || !matches!(closure.schema_version, 2 | 3)
        || !journal_schema_valid(closure)
        || closure.run_id != producer
        || closure.asset_id != asset
        || closure.condition_id != condition
        || !(matches!(
            closure.disposition,
            ReferenceDisposition::Barrier | ReferenceDisposition::VerifiedRoot
        ) || closure.barrier_reason.is_some())
        || closure.barrier_reason.as_deref() == Some("asset_retired")
        || anchor.view_version == 0
        || anchor.ingress_fence.started_at_ms == 0
        || anchor.published_at_ms < anchor.ingress_fence.started_at_ms
        || anchor.published_at_ms > seal.archived_at_ms
        || started == 0
        || started < anchor.ingress_fence.started_at_ms
        || seal.ingress_fence.started_at_ms < started
        || seal.archived_at_ms < seal.ingress_fence.started_at_ms
        || seal.archive_revision <= anchor.view_version
        || seal.journal.persisted_causal_seq < closure.causal_seq
        || closure.context.as_ref().is_some_and(|context| {
            context
                .raw()
                .is_some_and(|raw| raw.raw_record_id > seal.journal.raw.persisted_record_id)
        })
        || anchor.global_invalidation_epoch > seal.global_invalidation_epoch
        || seal.global_invalidation_epoch != gate.global_invalidation_epoch
        || seal.journal.raw.gap_epoch != gate.raw_gap_epoch
        || prefix.raw_gap_epoch != Some(gate.raw_gap_epoch)
        || anchor.journal.path != seal.journal.path
        || anchor.journal.raw.base_path != seal.journal.raw.base_path
        || anchor.journal.raw.index_path != seal.journal.raw.index_path
        || anchor.journal.accepted_causal_seq > seal.journal.accepted_causal_seq
        || anchor.journal.raw.accepted_record_id > seal.journal.raw.accepted_record_id
        || !valid_sha256_hex(&closed.payload_sha256)
    {
        return Err(ReconciliationFailureReason::ClosedPrefixInvalid);
    }
    Ok(())
}

/// Derived replay authority, not a rewritten materialized anchor or a Redis view.
pub(crate) fn proof_evidence(
    read: &ReferenceAssetRead,
) -> Result<std::borrow::Cow<'_, ReferenceEvidenceDocument>, ReconciliationFailureReason> {
    let anchor = read
        .evidence
        .as_ref()
        .ok_or(ReconciliationFailureReason::MissingEvidence)?;
    let Some(closed) = &read.closed_prefix else {
        return Ok(std::borrow::Cow::Borrowed(anchor));
    };
    let tail = closed
        .prefix
        .tail_state
        .as_ref()
        .ok_or(ReconciliationFailureReason::LineageIncomplete)?;
    let mut authority = anchor.clone();
    authority.view_version = closed.seal.archive_revision;
    authority.published_at_ms = closed.seal.archived_at_ms;
    authority.ingress_fence = closed.seal.ingress_fence;
    authority.journal = closed.seal.journal.clone();
    authority.lineage = closed.prefix.clone();
    authority.global_invalidation_epoch = closed.seal.global_invalidation_epoch;
    authority.timestamp = tail
        .timestamp
        .clone()
        .ok_or(ReconciliationFailureReason::LineageIncomplete)?;
    authority.last_verified_hash = tail
        .verified_hash()
        .ok_or(ReconciliationFailureReason::LineageIncomplete)?
        .to_owned();
    authority.recovery_token = ReferenceRecoveryToken {
        incarnation: tail.recovery_incarnation,
        revision: tail.recovery_revision,
    };
    Ok(std::borrow::Cow::Owned(authority))
}

fn validate_retired_archive(
    read: &ReferenceAssetRead,
    source: &str,
    expected_asset_id: &str,
    expected_condition_id: &str,
    expected_producer_instance_id: &str,
    expected_root_causal_seq: u64,
    gate: SemanticGate<'_>,
) -> Result<(), ReconciliationFailureReason> {
    if read.closed_prefix.is_some() {
        return Err(ReconciliationFailureReason::ClosedPrefixInvalid);
    }
    let archive = read
        .retired_archive
        .as_ref()
        .ok_or(ReconciliationFailureReason::AwaitingRetiredEvidence)?;
    let (Some(top), Some(snapshot), Some(evidence)) = (&read.top, &read.snapshot, &read.evidence)
    else {
        return Err(ReconciliationFailureReason::RetiredEvidenceInvalid);
    };
    if archive.schema_version != EVIDENCE_SCHEMA_VERSION
        || top.schema_version != VIEW_SCHEMA_VERSION
        || snapshot.schema_version != VIEW_SCHEMA_VERSION
        || evidence.schema_version != EVIDENCE_SCHEMA_VERSION
        || archive.source != source
        || expected_producer_instance_id.is_empty()
        || archive.producer_instance_id != expected_producer_instance_id
        || archive.producer_instance_id != evidence.producer_instance_id
        || top.asset_id != expected_asset_id
        || snapshot.asset_id != expected_asset_id
        || evidence.asset_id != expected_asset_id
        || top.condition_id != expected_condition_id
        || snapshot.condition_id != expected_condition_id
        || evidence.condition_id != expected_condition_id
        || archive.archived_at_ms == 0
        || archive.archived_at_ms != top.published_at_ms
        || archive.archived_at_ms != snapshot.published_at_ms
        || archive.archived_at_ms != evidence.published_at_ms
        || archive.view_version == 0
        || archive.view_version != top.view_version
        || archive.view_version != snapshot.view_version
        || archive.view_version != evidence.view_version
        || expected_root_causal_seq == 0
        || archive.root_causal_seq != expected_root_causal_seq
        || evidence.lineage.root_causal_seq != Some(expected_root_causal_seq)
        || !valid_sha256_hex(&archive.payload_sha256)
    {
        return Err(ReconciliationFailureReason::RetiredEvidenceInvalid);
    }
    if archive.producer_instance_id != gate.producer_instance_id
        || evidence.producer_instance_id != gate.producer_instance_id
    {
        return Err(ReconciliationFailureReason::GateChanged);
    }
    Ok(())
}

fn validate_evidence_gate_time(
    evidence: &ReferenceEvidenceDocument,
    gate: &ReferenceEvidenceGate,
    proof_end_ms: u64,
) -> Result<(), ReconciliationFailureReason> {
    if evidence.ingress_fence.started_at_ms <= proof_end_ms
        || evidence.published_at_ms < evidence.ingress_fence.started_at_ms
        || gate.published_at_ms < evidence.published_at_ms
    {
        return Err(ReconciliationFailureReason::GateTimeInvalid);
    }
    Ok(())
}

fn validate_asset_read<'a>(
    read: &'a ReferenceAssetRead,
    asset_id: &str,
    condition_id: &str,
    expected_producer_instance_id: &str,
    gate: SemanticGate<'_>,
) -> Result<
    (
        &'a ViewTopDocument,
        &'a ViewSnapshotDocument,
        &'a ReferenceEvidenceDocument,
        CompleteLineage<'a>,
    ),
    ReconciliationFailureReason,
> {
    let top = read
        .top
        .as_ref()
        .ok_or(ReconciliationFailureReason::MissingEvidence)?;
    let snapshot = read
        .snapshot
        .as_ref()
        .ok_or(ReconciliationFailureReason::MissingEvidence)?;
    let evidence = read
        .evidence
        .as_ref()
        .ok_or(ReconciliationFailureReason::MissingEvidence)?;
    // The original Applied anchor was captured at S. Its identity/fence is checked as S;
    // the separate closed-prefix seal is the later authority, never substituted into these views.
    let gate = if read.closed_prefix.is_some() {
        SemanticGate {
            producer_instance_id: gate.producer_instance_id,
            global_invalidation_epoch: evidence.global_invalidation_epoch,
            raw_gap_epoch: gate.raw_gap_epoch,
        }
    } else {
        gate
    };
    if top.schema_version != VIEW_SCHEMA_VERSION
        || snapshot.schema_version != VIEW_SCHEMA_VERSION
        || evidence.schema_version != EVIDENCE_SCHEMA_VERSION
    {
        return Err(ReconciliationFailureReason::UnsupportedSchema);
    }
    if top.sync_state != ViewSyncState::Synced
        || snapshot.sync_state != ViewSyncState::Synced
        || top.last_verified_hash.is_none()
    {
        return Err(ReconciliationFailureReason::ViewNotSynced);
    }
    let timestamp = top
        .timestamp
        .as_deref()
        .ok_or(ReconciliationFailureReason::ViewNotSynced)?;
    let top_hash = top
        .last_verified_hash
        .as_deref()
        .ok_or(ReconciliationFailureReason::ViewNotSynced)?;
    let common_identity = top.asset_id == asset_id
        && snapshot.asset_id == asset_id
        && evidence.asset_id == asset_id
        && top.condition_id == condition_id
        && snapshot.condition_id == condition_id
        && evidence.condition_id == condition_id
        && top.view_version == snapshot.view_version
        && top.view_version == evidence.view_version
        && timestamp == snapshot.timestamp
        && timestamp == evidence.timestamp
        && top_hash == snapshot.last_verified_hash
        && top_hash == evidence.last_verified_hash
        && top.published_at_ms == snapshot.published_at_ms
        && top.published_at_ms == evidence.published_at_ms;
    if !common_identity {
        return Err(ReconciliationFailureReason::AssetIdentityMismatch);
    }
    if evidence.producer_instance_id != expected_producer_instance_id
        || evidence.producer_instance_id != gate.producer_instance_id
        || evidence.global_invalidation_epoch != gate.global_invalidation_epoch
    {
        return Err(ReconciliationFailureReason::GateChanged);
    }
    let lineage = validate_lineage(evidence, gate)?;
    Ok((top, snapshot, evidence, lineage))
}

fn validate_lineage<'a>(
    evidence: &'a ReferenceEvidenceDocument,
    gate: SemanticGate<'_>,
) -> Result<CompleteLineage<'a>, ReconciliationFailureReason> {
    let descriptor = &evidence.lineage;
    if !matches!(descriptor.status, ReferenceLineageStatus::Complete)
        || descriptor.lineage_truncated
    {
        return Err(ReconciliationFailureReason::LineageIncomplete);
    }
    let replay_start_seq = descriptor
        .replay_dependency
        .as_ref()
        .map(|v| v.origin_causal_seq)
        .or(descriptor.root_causal_seq)
        .ok_or(ReconciliationFailureReason::LineageIncomplete)?;
    let raw_start_id = descriptor
        .replay_dependency
        .as_ref()
        .and_then(|v| v.min_raw_record_id)
        .or(descriptor.root_raw_record_id)
        .ok_or(ReconciliationFailureReason::LineageIncomplete)?;
    let native_root = matches!(descriptor.root_input, Some(ReferenceRootInput::JournalCommit { causal_seq }) if Some(causal_seq) == descriptor.root_causal_seq);
    if descriptor.replay_dependency.is_some() != descriptor.root_input.is_some()
        || descriptor
            .root_input
            .as_ref()
            .is_some_and(|input| match input {
                ReferenceRootInput::MainRaw { raw_record_id } => {
                    descriptor.root_raw_record_id != Some(*raw_record_id) || *raw_record_id == 0
                }
                ReferenceRootInput::JournalCommit { causal_seq } => {
                    descriptor.root_raw_record_id.is_some()
                        || Some(*causal_seq) != descriptor.root_causal_seq
                }
            })
    {
        return Err(ReconciliationFailureReason::LineageIncomplete);
    }
    let lineage = CompleteLineage {
        replay_start_seq,
        raw_start_id,
        root_seq: descriptor
            .root_causal_seq
            .ok_or(ReconciliationFailureReason::LineageIncomplete)?,
        tail_seq: descriptor
            .tail_causal_seq
            .ok_or(ReconciliationFailureReason::LineageIncomplete)?,
        root_raw_id: if native_root {
            0
        } else {
            descriptor
                .root_raw_record_id
                .ok_or(ReconciliationFailureReason::LineageIncomplete)?
        },
        tail_raw_id: descriptor.tail_raw_record_id.unwrap_or(0),
        max_raw_id: descriptor
            .max_raw_record_id
            .ok_or(ReconciliationFailureReason::LineageIncomplete)?,
        connection_generation: descriptor
            .connection_generation
            .ok_or(ReconciliationFailureReason::LineageIncomplete)?,
        raw_gap_epoch: descriptor
            .raw_gap_epoch
            .ok_or(ReconciliationFailureReason::LineageIncomplete)?,
        root_state: descriptor
            .root_state
            .as_ref()
            .ok_or(ReconciliationFailureReason::LineageIncomplete)?,
        tail_state: descriptor
            .tail_state
            .as_ref()
            .ok_or(ReconciliationFailureReason::LineageIncomplete)?,
    };
    if lineage.root_seq == 0
        || lineage.root_seq > lineage.tail_seq
        || lineage.replay_start_seq == 0
        || lineage.replay_start_seq > lineage.root_seq
        || lineage.raw_start_id == 0
        || lineage.raw_start_id > lineage.max_raw_id
        || (!native_root && lineage.root_raw_id == 0)
        || lineage.root_raw_id > lineage.max_raw_id
        || (descriptor.replay_dependency.is_none() && lineage.tail_raw_id < lineage.root_raw_id)
        || lineage.tail_raw_id > lineage.max_raw_id
        || lineage.raw_gap_epoch != gate.raw_gap_epoch
        || descriptor.run_id != evidence.producer_instance_id
        || evidence.journal.run_id != evidence.producer_instance_id
        || evidence.journal.raw.run_id != evidence.producer_instance_id
        || evidence.journal.raw.gap_epoch != lineage.raw_gap_epoch
        || !evidence.journal.writer_alive
        || !evidence.journal.raw.writer_alive
        || evidence.journal.accepted_causal_seq != evidence.journal.persisted_causal_seq
        || evidence.journal.raw.accepted_record_id != evidence.journal.raw.persisted_record_id
        || evidence.journal.raw.ingress_started_seq != evidence.ingress_fence.ingress_seq
        || evidence.journal.raw.ingress_completed_seq != evidence.ingress_fence.ingress_seq
        || evidence.journal.accepted_causal_seq < lineage.tail_seq
        || evidence.journal.persisted_causal_seq < lineage.tail_seq
        || evidence.journal.raw.accepted_record_id < lineage.max_raw_id
        || evidence.journal.raw.persisted_record_id < lineage.max_raw_id
    {
        return Err(ReconciliationFailureReason::CheckpointInvalid);
    }
    let tail_hash = lineage
        .tail_state
        .verified_hash()
        .ok_or(ReconciliationFailureReason::LineageIncomplete)?;
    if tail_hash != evidence.last_verified_hash
        || lineage.tail_state.timestamp.as_deref() != Some(evidence.timestamp.as_str())
        || lineage.tail_state.recovery_incarnation != evidence.recovery_token.incarnation
        || lineage.tail_state.recovery_revision != evidence.recovery_token.revision
        || lineage.root_state.recovery_incarnation != evidence.recovery_token.incarnation
        || lineage.root_state.recovery_revision != evidence.recovery_token.revision
        || lineage.root_state.verified_hash().is_none()
    {
        return Err(ReconciliationFailureReason::LineageIncomplete);
    }
    Ok(lineage)
}

fn validate_stable_prefixes(
    scan: &ReferenceEvidenceScan,
) -> Result<(), ReconciliationFailureReason> {
    if !scan.raw_index_range.valid()
        || !scan.journal_range.valid()
        || !crate::model::raw_ranges_valid(&scan.raw_segment_ranges, scan.epoch_scoped)
    {
        return Err(ReconciliationFailureReason::StablePrefixChanged);
    }
    Ok(())
}

fn validate_raw_evidence(
    scan: &ReferenceEvidenceScan,
    evidence: &ReferenceEvidenceDocument,
    lineage: CompleteLineage<'_>,
    raw_from: u64,
    stop: &ProofCancellation,
) -> Result<BTreeMap<u64, DecodedRawRecord>, ReconciliationFailureReason> {
    let coverage = &scan.raw_index_coverage;
    if scan.epoch_scoped
        && !managed_epoch_path(
            &evidence.journal.raw.base_path,
            &evidence.producer_instance_id,
        )
    {
        return Err(ReconciliationFailureReason::RawIndexInvalid);
    }
    if coverage.schema_version != EVIDENCE_SCHEMA_VERSION
        || coverage.run_id != evidence.producer_instance_id
        || !coverage.sequence_complete
        || coverage.scanned_through != evidence.journal.raw.persisted_record_id
        || !scan.raw_index_range.covers_sequence(
            coverage.scanned_from,
            coverage.scanned_through,
            raw_from,
            scan.epoch_scoped,
        )
        || coverage.retained_mapping_records
            != u64::try_from(scan.raw_index.len()).unwrap_or(u64::MAX)
        || coverage.retained_target_records
            != u64::try_from(scan.target_raw_events.len()).unwrap_or(u64::MAX)
    {
        return Err(ReconciliationFailureReason::RawIndexInvalid);
    }
    let mut physical = BTreeMap::new();
    for record in &scan.raw_records {
        check_verification_stop(stop)?;
        physical.insert((record.segment, record.line), record);
    }
    if physical.len() != scan.raw_records.len() {
        return Err(ReconciliationFailureReason::RawIndexInvalid);
    }
    let mut result = BTreeMap::new();
    let mut seen_ids = BTreeSet::new();
    for index in &scan.raw_index {
        check_verification_stop(stop)?;
        if index.schema_version != EVIDENCE_SCHEMA_VERSION
            || index.run_id != evidence.producer_instance_id
            || index.raw_record_id == 0
            || index.raw_record_id > evidence.journal.raw.persisted_record_id
            || index.gap_epoch != lineage.raw_gap_epoch
            || !valid_sha1_hex(&index.raw_sha1)
            || !seen_ids.insert(index.raw_record_id)
        {
            return Err(ReconciliationFailureReason::RawIndexInvalid);
        }
        let segment_prefix = scan
            .raw_segment_ranges
            .get(&index.segment)
            .ok_or(ReconciliationFailureReason::RawMappingMissing)?;
        if index.line < segment_prefix.raw_start_line
            || index
                .line
                .checked_sub(segment_prefix.raw_start_line)
                .is_none_or(|offset| offset >= segment_prefix.range_records)
        {
            return Err(ReconciliationFailureReason::RawMappingMissing);
        }
        let record = physical
            .get(&(index.segment, index.line))
            .ok_or(ReconciliationFailureReason::RawMappingMissing)?;
        if reference_raw_sha1(&record.exact_json) != index.raw_sha1 {
            return Err(ReconciliationFailureReason::RawDigestMismatch);
        }
        let line: RecordingLine = serde_json::from_slice(&record.exact_json)
            .map_err(|_| ReconciliationFailureReason::RawIndexInvalid)?;
        if line.v != RECORDING_SCHEMA_VERSION {
            return Err(ReconciliationFailureReason::UnsupportedSchema);
        }
        result.insert(index.raw_record_id, DecodedRawRecord { line });
    }
    if (lineage.root_raw_id > 0 && !result.contains_key(&lineage.root_raw_id))
        || !result.contains_key(&lineage.max_raw_id)
    {
        return Err(ReconciliationFailureReason::RawMappingMissing);
    }
    Ok(result)
}

struct DecodedRawRecord {
    line: RecordingLine,
}

pub(crate) fn managed_epoch_path(path: &std::path::Path, run_id: &str) -> bool {
    use std::path::Component;
    if !path.is_absolute()
        || path
            .components()
            .any(|part| matches!(part, Component::ParentDir | Component::CurDir))
    {
        return false;
    }
    let Some(epoch) = path.parent() else {
        return false;
    };
    let Some(name) = epoch.file_name().and_then(|name| name.to_str()) else {
        return false;
    };
    let Some(number) = name
        .strip_prefix("epoch-")
        .and_then(|name| name.strip_suffix(&format!("-{run_id}")))
    else {
        return false;
    };
    let Some(epochs) = epoch.parent() else {
        return false;
    };
    let Some(source) = epochs.parent() else {
        return false;
    };
    number.len() == 20
        && number.bytes().all(|byte| byte.is_ascii_digit())
        && number.parse::<u64>().is_ok_and(|number| number > 0)
        && epochs.file_name().is_some_and(|name| name == "epochs")
        && source
            .parent()
            .and_then(std::path::Path::file_name)
            .is_some_and(|name| name == ".pm-recording-v1")
        && source
            .file_name()
            .and_then(|name| name.to_str())
            .is_some_and(|source| {
                path.file_name().and_then(|name| name.to_str())
                    == Some(format!("{source}.jsonl").as_str())
            })
}

fn validate_journal<'a>(
    scan: &'a ReferenceEvidenceScan,
    evidence: &ReferenceEvidenceDocument,
    lineage: CompleteLineage<'_>,
    closed: Option<&ReferenceClosedPrefixArchive>,
    stop: &ProofCancellation,
) -> Result<Vec<&'a ReferenceJournalRecord>, ReconciliationFailureReason> {
    let coverage = &scan.journal_coverage;
    if coverage.schema_version != EVIDENCE_SCHEMA_VERSION
        || coverage.run_id != evidence.producer_instance_id
        || !coverage.sequence_complete
        || coverage.scanned_through != evidence.journal.persisted_causal_seq
        || !scan.journal_range.covers_sequence(
            coverage.scanned_from,
            coverage.scanned_through,
            lineage.replay_start_seq,
            scan.epoch_scoped,
        )
        || coverage.retained_target_records != scan.journal.len() as u64
    {
        return Err(ReconciliationFailureReason::JournalGap);
    }
    let mut seen = BTreeSet::new();
    for record in &scan.journal {
        check_verification_stop(stop)?;
        if !journal_schema_valid(record) {
            return Err(ReconciliationFailureReason::UnsupportedSchema);
        }
        if record.run_id != evidence.producer_instance_id
            || record.asset_id != evidence.asset_id
            || record.condition_id != evidence.condition_id
            || record.causal_seq < lineage.replay_start_seq
            || record.causal_seq > evidence.journal.persisted_causal_seq
            || !seen.insert(record.causal_seq)
        {
            return Err(ReconciliationFailureReason::JournalGap);
        }
    }
    if scan
        .journal
        .windows(2)
        .any(|p| p[0].causal_seq >= p[1].causal_seq)
    {
        return Err(ReconciliationFailureReason::JournalInvalid);
    }
    let target = scan
        .journal
        .iter()
        .filter(|record| record.causal_seq <= lineage.tail_seq)
        .collect::<Vec<_>>();
    if target.first().map(|r| r.causal_seq) != Some(lineage.replay_start_seq)
        || target.last().map(|r| r.causal_seq) != Some(lineage.tail_seq)
        || (closed.is_none() && target.len() != scan.journal.len())
    {
        return Err(ReconciliationFailureReason::JournalInvalid);
    }
    if let Some(closed) = closed {
        if scan
            .journal
            .iter()
            .find(|r| r.causal_seq > lineage.tail_seq)
            != Some(&closed.closure)
        {
            return Err(ReconciliationFailureReason::ClosedPrefixInvalid);
        }
    }
    let root = target
        .iter()
        .find(|r| r.causal_seq == lineage.root_seq)
        .ok_or(ReconciliationFailureReason::JournalInvalid)?;
    let modern = evidence.lineage.replay_dependency.is_some();
    if modern {
        if root.schema_version != 3
            || !journal3_root_action_valid(root)
            || root.bootstrap_origin
                != (lineage.replay_start_seq < lineage.root_seq).then_some(lineage.replay_start_seq)
            || evidence
                .lineage
                .root_input
                .as_ref()
                .is_none_or(|input| match input {
                    ReferenceRootInput::MainRaw { raw_record_id } => root
                        .context
                        .as_ref()
                        .and_then(ReferenceCausalContext::raw)
                        .is_none_or(|r| r.raw_record_id != *raw_record_id),
                    ReferenceRootInput::JournalCommit { causal_seq } => {
                        *causal_seq != root.causal_seq
                            || root
                                .context
                                .as_ref()
                                .and_then(ReferenceCausalContext::raw)
                                .is_some()
                    }
                })
        {
            return Err(ReconciliationFailureReason::JournalInvalid);
        }
        let referenced = target
            .iter()
            .filter_map(|r| {
                r.context
                    .as_ref()
                    .and_then(ReferenceCausalContext::raw)
                    .map(|v| v.raw_record_id)
            })
            .collect::<Vec<_>>();
        if referenced.iter().copied().min() != Some(lineage.raw_start_id)
            || referenced.iter().copied().max() != Some(lineage.max_raw_id)
        {
            return Err(ReconciliationFailureReason::RawMappingMissing);
        }
    } else if root.schema_version == 3 {
        return Err(ReconciliationFailureReason::UnsupportedSchema);
    }
    let token = (
        lineage.root_state.recovery_incarnation,
        lineage.root_state.recovery_revision,
    );
    let mut expected_before = None;
    for (ordinal, record) in target.iter().enumerate() {
        let visible = record.causal_seq >= lineage.root_seq;
        if expected_before
            .as_ref()
            .is_some_and(|before| *before != record.before)
        {
            return Err(ReconciliationFailureReason::JournalContinuityMismatch);
        }
        expected_before = Some(record.after.clone());
        if ordinal == 0 {
            let valid_origin = record.disposition == ReferenceDisposition::VerifiedRoot
                && record.bootstrap_origin.is_none()
                || (modern
                    && record.source == ReferenceMutationSource::AssetGenesis
                    && record.disposition == ReferenceDisposition::BootstrapOrigin);
            if !valid_origin {
                return Err(ReconciliationFailureReason::ReplayFailed);
            }
        } else if record.source == ReferenceMutationSource::AssetGenesis
            || record.disposition == ReferenceDisposition::BootstrapOrigin
        {
            return Err(ReconciliationFailureReason::ReplayFailed);
        }
        if !visible {
            if ordinal > 0
                && (record.schema_version != 3
                    || record.replay_actions.as_ref().is_none_or(Vec::is_empty))
            {
                return Err(ReconciliationFailureReason::ReplayFailed);
            }
            if record
                .bootstrap_origin
                .is_some_and(|origin| origin != lineage.replay_start_seq)
            {
                return Err(ReconciliationFailureReason::JournalInvalid);
            }
        } else {
            if record.disposition == ReferenceDisposition::Barrier
                || record.barrier_reason.is_some()
                || matches!(
                    record.source,
                    ReferenceMutationSource::WsContinuityBarrier
                        | ReferenceMutationSource::SubscriptionChange
                        | ReferenceMutationSource::RestAuditRecovery
                )
                || (record.source == ReferenceMutationSource::TargetRefresh
                    && (!modern || record.causal_seq != lineage.root_seq))
            {
                return Err(ReconciliationFailureReason::JournalBarrier);
            }
            if record.causal_seq == lineage.root_seq {
                if record.disposition != ReferenceDisposition::VerifiedRoot
                    || record.after != *lineage.root_state
                {
                    return Err(ReconciliationFailureReason::JournalInvalid);
                }
            } else if record.disposition == ReferenceDisposition::VerifiedRoot
                || record.bootstrap_origin.is_some()
            {
                return Err(ReconciliationFailureReason::JournalInvalid);
            }
            if (
                record.after.recovery_incarnation,
                record.after.recovery_revision,
            ) != token
                || (record.causal_seq > lineage.root_seq
                    && (
                        record.before.recovery_incarnation,
                        record.before.recovery_revision,
                    ) != token)
                || record
                    .connection_generation
                    .is_some_and(|g| g != lineage.connection_generation)
            {
                return Err(ReconciliationFailureReason::JournalContinuityMismatch);
            }
        }
        if record.schema_version == 3
            && record.causal_seq > lineage.root_seq
            && record.replay_actions.as_ref().is_none_or(|actions| {
                actions.len() != 1
                    || !matches!(
                        actions[0],
                        RecordedBookAction::ApplyBook
                            | RecordedBookAction::PriceChange
                            | RecordedBookAction::TickSize
                            | RecordedBookAction::LastTrade
                            | RecordedBookAction::Finalize
                    )
            })
        {
            return Err(ReconciliationFailureReason::JournalBarrier);
        }
        if let Some(context) = &record.context {
            if record
                .connection_generation
                .is_some_and(|g| g != context.connection_generation())
                || (visible && context.connection_generation() != lineage.connection_generation)
            {
                return Err(ReconciliationFailureReason::JournalContinuityMismatch);
            }
            if let Some(raw) = context.raw() {
                if raw.run_id != evidence.producer_instance_id
                    || raw.gap_epoch != lineage.raw_gap_epoch
                    || raw.raw_record_id == 0
                    || raw.raw_record_id > lineage.max_raw_id
                {
                    return Err(ReconciliationFailureReason::JournalContinuityMismatch);
                }
            } else {
                validate_target_context(record, evidence)?;
            }
        } else if visible && record.source != ReferenceMutationSource::WsQuietFinalize {
            return Err(ReconciliationFailureReason::RawMappingMissing);
        }
    }
    if expected_before.as_ref() != Some(lineage.tail_state) {
        return Err(ReconciliationFailureReason::JournalContinuityMismatch);
    }
    Ok(target)
}

fn validate_closed_raw_completeness(
    scan: &ReferenceEvidenceScan,
    raw: &BTreeMap<u64, DecodedRawRecord>,
    evidence: &ReferenceEvidenceDocument,
    closed: Option<&ReferenceClosedPrefixArchive>,
    convergence_checked_at_ms: u64,
    stop: &ProofCancellation,
) -> Result<(), ReconciliationFailureReason> {
    let mut mapped = BTreeMap::new();
    let mut frames = BTreeMap::new();
    let mut frame_ids = BTreeMap::new();
    let mut ws_positions = BTreeMap::new();
    let mut rest_receipts = BTreeSet::new();
    for record in &scan.journal {
        check_verification_stop(stop)?;
        let Some(context) = &record.context else {
            continue;
        };
        let Some(receipt) = context.raw() else {
            validate_target_context(record, evidence)?;
            continue;
        };
        if receipt.run_id != evidence.producer_instance_id
            || receipt.gap_epoch != evidence.journal.raw.gap_epoch
            || receipt.raw_record_id == 0
            || record
                .connection_generation
                .is_some_and(|generation| generation != context.connection_generation())
        {
            return Err(ReconciliationFailureReason::JournalContinuityMismatch);
        }
        let input = raw
            .get(&receipt.raw_record_id)
            .ok_or(ReconciliationFailureReason::RawMappingMissing)?;
        // C is an explicitly timed boundary. A later target input cannot be excluded just because
        // its causal commit followed C if it had already arrived during the observation window.
        if closed.is_some_and(|closed| record.causal_seq > closed.closure.causal_seq)
            && input.line.recv_ts_us <= checked_at_cutoff_us(convergence_checked_at_ms)
        {
            return Err(ReconciliationFailureReason::ConvergenceAfterClosure);
        }
        match context {
            ReferenceCausalContext::Ws(context) => {
                let position = (context.frame_ordinal, context.event_ordinal);
                if context.frame_ordinal == 0
                    || ws_positions
                        .insert(context.connection_generation, position)
                        .is_some_and(|previous| previous >= position)
                {
                    return Err(ReconciliationFailureReason::JournalContinuityMismatch);
                }
                let event = ws_event_at(input, context.event_ordinal)?;
                if !event_requires_target_journal(
                    &event,
                    &evidence.asset_id,
                    &evidence.condition_id,
                ) {
                    return Err(ReconciliationFailureReason::AssetIdentityMismatch);
                }
                if !matches!(
                    (record.source, &event),
                    (ReferenceMutationSource::WsBook, MarketEvent::Book(_))
                        | (
                            ReferenceMutationSource::WsPriceChange,
                            MarketEvent::PriceChange(_)
                        )
                        | (
                            ReferenceMutationSource::WsTickSize,
                            MarketEvent::TickSizeChange(_)
                        )
                        | (
                            ReferenceMutationSource::WsLastTradePrice,
                            MarketEvent::LastTradePrice(_)
                        )
                        | (
                            ReferenceMutationSource::WsContinuityBarrier,
                            MarketEvent::MarketResolved(_)
                        )
                ) {
                    return Err(ReconciliationFailureReason::RawMappingMissing);
                }
                let expected_ordinal = match &event {
                    MarketEvent::PriceChange(change) => Some(
                        change
                            .price_changes
                            .iter()
                            .map(|change| &change.asset_id)
                            .collect::<BTreeSet<_>>()
                            .into_iter()
                            .position(|asset| asset == &evidence.asset_id)
                            .ok_or(ReconciliationFailureReason::AssetIdentityMismatch)?,
                    ),
                    MarketEvent::Book(_) | MarketEvent::TickSizeChange(_) => Some(0),
                    MarketEvent::MarketResolved(event) if !event.assets_ids.is_empty() => Some(
                        event
                            .assets_ids
                            .iter()
                            .collect::<BTreeSet<_>>()
                            .into_iter()
                            .position(|asset| asset == &evidence.asset_id)
                            .ok_or(ReconciliationFailureReason::AssetIdentityMismatch)?,
                    ),
                    MarketEvent::LastTradePrice(_) if context.asset_ordinal > 1 => {
                        return Err(ReconciliationFailureReason::AssetIdentityMismatch);
                    }
                    _ => None,
                };
                if expected_ordinal.is_some_and(|ordinal| {
                    usize::try_from(context.asset_ordinal).ok() != Some(ordinal)
                }) {
                    return Err(ReconciliationFailureReason::AssetIdentityMismatch);
                }
                let frame_key = (context.connection_generation, receipt.raw_record_id);
                if frames
                    .insert(frame_key, context.frame_ordinal)
                    .is_some_and(|previous| previous != context.frame_ordinal)
                    || frame_ids
                        .insert(
                            (context.connection_generation, context.frame_ordinal),
                            receipt.raw_record_id,
                        )
                        .is_some_and(|previous| previous != receipt.raw_record_id)
                    || mapped
                        .insert(
                            RawTargetEvent {
                                raw_record_id: receipt.raw_record_id,
                                event_ordinal: context.event_ordinal,
                            },
                            record.causal_seq,
                        )
                        .is_some()
                {
                    return Err(ReconciliationFailureReason::RawEventUnjournaled);
                }
            }
            ReferenceCausalContext::TargetFrameV1(_) => {
                unreachable!("journal-native inputs handled above")
            }
            ReferenceCausalContext::Rest(_) => {
                if input.line.kind != RecordingKind::RestBook
                    || record.source != ReferenceMutationSource::RestResync
                    || !rest_receipts.insert(receipt.raw_record_id)
                {
                    return Err(ReconciliationFailureReason::RawMappingMissing);
                }
                let snapshot: OrderBookResponse =
                    serde_json::from_value(input.line.payload.clone())
                        .map_err(|_| ReconciliationFailureReason::RawIndexInvalid)?;
                if snapshot.asset_id != evidence.asset_id
                    || snapshot.market != evidence.condition_id
                {
                    return Err(ReconciliationFailureReason::AssetIdentityMismatch);
                }
            }
        }
    }
    let events = scan
        .target_raw_events
        .iter()
        .copied()
        .collect::<BTreeSet<_>>();
    if events.len() != scan.target_raw_events.len() || events != mapped.keys().copied().collect() {
        return Err(ReconciliationFailureReason::RawEventUnjournaled);
    }
    // Re-decode every retained payload; a scanner cannot hide a sibling ordinal inside a frame.
    for (raw_id, input) in raw {
        check_verification_stop(stop)?;
        if input.line.kind != RecordingKind::WsEvent {
            continue;
        }
        let frame: MarketEventFrame = serde_json::from_value(input.line.payload.clone())
            .map_err(|_| ReconciliationFailureReason::RawIndexInvalid)?;
        for (ordinal, event) in frame_events(&frame).into_iter().enumerate() {
            if event_requires_target_journal(event, &evidence.asset_id, &evidence.condition_id)
                && !events.contains(&RawTargetEvent {
                    raw_record_id: *raw_id,
                    event_ordinal: u32::try_from(ordinal).unwrap_or(u32::MAX),
                })
            {
                return Err(ReconciliationFailureReason::RawEventUnjournaled);
            }
        }
    }
    Ok(())
}

fn validate_raw_to_journal_completeness(
    scan: &ReferenceEvidenceScan,
    target_journal: &[&ReferenceJournalRecord],
    evidence: &ReferenceEvidenceDocument,
    lineage: CompleteLineage<'_>,
    stop: &ProofCancellation,
) -> Result<(), ReconciliationFailureReason> {
    let mut mapped = BTreeSet::new();
    for record in target_journal {
        check_verification_stop(stop)?;
        if let Some(ReferenceCausalContext::Ws(context)) = record.context.as_ref() {
            mapped.insert(RawTargetEvent {
                raw_record_id: context.raw.raw_record_id,
                event_ordinal: context.event_ordinal,
            });
        }
    }
    let mut target_events = BTreeSet::new();
    for event in &scan.target_raw_events {
        check_verification_stop(stop)?;
        if event.raw_record_id < lineage.raw_start_id
            || event.raw_record_id > lineage.max_raw_id
            || !target_events.insert(*event)
        {
            return Err(ReconciliationFailureReason::RawEventUnjournaled);
        }
    }
    if target_events != mapped {
        return Err(ReconciliationFailureReason::RawEventUnjournaled);
    }
    // Every retained target raw payload is re-decoded as a defense in depth against an adapter
    // that emitted the wrong target identity. Payloads unrelated to this asset are streamed and
    // discarded by the adapter.
    for raw in &scan.raw_records {
        check_verification_stop(stop)?;
        let Some(index) = scan
            .raw_index
            .iter()
            .find(|index| index.segment == raw.segment && index.line == raw.line)
        else {
            return Err(ReconciliationFailureReason::RawMappingMissing);
        };
        if index.raw_record_id < lineage.raw_start_id || index.raw_record_id > lineage.max_raw_id {
            continue;
        }
        let line: RecordingLine = serde_json::from_slice(&raw.exact_json)
            .map_err(|_| ReconciliationFailureReason::RawIndexInvalid)?;
        if line.kind != RecordingKind::WsEvent {
            continue;
        }
        let frame: MarketEventFrame = serde_json::from_value(line.payload)
            .map_err(|_| ReconciliationFailureReason::RawIndexInvalid)?;
        for (ordinal, event) in frame_events(&frame).into_iter().enumerate() {
            check_verification_stop(stop)?;
            if event_requires_target_journal(event, &evidence.asset_id, &evidence.condition_id)
                && !target_events.contains(&RawTargetEvent {
                    raw_record_id: index.raw_record_id,
                    event_ordinal: u32::try_from(ordinal).unwrap_or(u32::MAX),
                })
            {
                return Err(ReconciliationFailureReason::RawEventUnjournaled);
            }
        }
    }
    Ok(())
}

fn frame_events(frame: &MarketEventFrame) -> Vec<&MarketEvent> {
    match frame {
        MarketEventFrame::Single(event) => vec![event],
        MarketEventFrame::Batch(events) => events.iter().collect(),
    }
}

fn event_requires_target_journal(event: &MarketEvent, asset_id: &str, condition_id: &str) -> bool {
    match event {
        MarketEvent::Book(event) => event.asset_id == asset_id && event.market == condition_id,
        MarketEvent::PriceChange(event) => {
            event.market == condition_id
                && event
                    .price_changes
                    .iter()
                    .any(|change| change.asset_id == asset_id)
        }
        MarketEvent::TickSizeChange(event) => {
            event.asset_id == asset_id && event.market == condition_id
        }
        MarketEvent::LastTradePrice(event) => event.market == condition_id,
        MarketEvent::MarketResolved(event) => {
            if event.assets_ids.is_empty() {
                event.market == condition_id
            } else {
                event.assets_ids.iter().any(|target| target == asset_id)
            }
        }
        MarketEvent::BestBidAsk(_) | MarketEvent::NewMarket(_) => false,
    }
}

fn replay_lineage(
    raw: BTreeMap<u64, DecodedRawRecord>,
    journal: &[&ReferenceJournalRecord],
    evidence: &ReferenceEvidenceDocument,
    lineage: CompleteLineage<'_>,
    input: &ReferenceForkVerificationInput,
    anchor_causal_seq: Option<u64>,
    stop: &ProofCancellation,
) -> Result<ReplayResult, ReconciliationFailureReason> {
    let root = journal
        .first()
        .ok_or(ReconciliationFailureReason::ReplayFailed)?;
    check_verification_stop(stop)?;
    let mut book = replay_root(root, &raw, evidence)?;
    if !(if root.causal_seq < lineage.root_seq {
        state_matches_bootstrap(&root.after, &book)
    } else {
        state_matches_book(&root.after, &book)
    }) {
        return Err(ReconciliationFailureReason::ReplayRootStateMismatch);
    }
    let mut max_raw_recv_ts_us =
        raw_recv_ts(root, &raw).ok_or(ReconciliationFailureReason::RawMappingMissing)?;
    let mut candidates = Vec::new();
    let mut convergence_causal_seq = None;
    if root.causal_seq >= lineage.root_seq {
        observe_replay_state(
            &book,
            root.causal_seq,
            max_raw_recv_ts_us,
            input,
            &mut candidates,
            &mut convergence_causal_seq,
        )?;
    }
    let mut commit_book = if root.causal_seq == lineage.root_seq {
        Some(
            book.reference_snapshot()
                .map_err(|_| ReconciliationFailureReason::ReplayResponseHashMismatch)?,
        )
    } else {
        None
    };
    let mut tail_causal_seq = root.causal_seq;
    let mut anchor_book = (anchor_causal_seq == Some(root.causal_seq)).then(|| book.clone());
    for record in journal.iter().skip(1) {
        check_verification_stop(stop)?;
        if !(if record.causal_seq <= lineage.root_seq && lineage.replay_start_seq < lineage.root_seq
        {
            state_matches_bootstrap(&record.before, &book)
        } else {
            state_matches_book(&record.before, &book)
        }) {
            return Err(ReconciliationFailureReason::ReplayTransitionBeforeMismatch);
        }
        apply_record(&mut book, record, &raw, evidence)?;
        if !(if record.causal_seq < lineage.root_seq {
            state_matches_bootstrap(&record.after, &book)
        } else {
            state_matches_book(&record.after, &book)
        }) {
            return Err(ReconciliationFailureReason::ReplayTransitionAfterMismatch);
        }
        if let Some(received) = raw_recv_ts(record, &raw) {
            max_raw_recv_ts_us = max_raw_recv_ts_us.max(received);
        }
        if record.causal_seq >= lineage.root_seq {
            observe_replay_state(
                &book,
                record.causal_seq,
                max_raw_recv_ts_us,
                input,
                &mut candidates,
                &mut convergence_causal_seq,
            )?;
        }
        if record.causal_seq == lineage.root_seq {
            commit_book = Some(
                book.reference_snapshot()
                    .map_err(|_| ReconciliationFailureReason::ReplayResponseHashMismatch)?,
            );
        }
        tail_causal_seq = record.causal_seq;
        if anchor_causal_seq == Some(record.causal_seq) {
            anchor_book = Some(book.clone());
        }
    }
    if tail_causal_seq != lineage.tail_seq {
        return Err(ReconciliationFailureReason::ReplayFailed);
    }
    Ok(ReplayResult {
        commit_book,
        candidates,
        convergence_causal_seq,
        tail_book: book,
        anchor_book,
    })
}

fn observe_replay_state(
    book: &OrderBook,
    causal_seq: u64,
    max_raw_recv_ts_us: u64,
    input: &ReferenceForkVerificationInput,
    candidates: &mut Vec<CandidateReplayMatch>,
    convergence_causal_seq: &mut Option<u64>,
) -> Result<(), ReconciliationFailureReason> {
    let observation = &input.observation;
    if max_raw_recv_ts_us <= checked_at_cutoff_us(observation.checked_at_ms)
        && book.timestamp() == Some(observation.ws_timestamp.as_str())
        && book
            .verified_view()
            .is_ok_and(|view| view.last_verified_hash() == observation.ws_hash)
    {
        let verified = book
            .verified_view()
            .map_err(|_| ReconciliationFailureReason::CandidateNotSelfVerified)?;
        if book.calculate_hash().ok().as_deref() != Some(verified.last_verified_hash()) {
            return Err(ReconciliationFailureReason::CandidateNotSelfVerified);
        }
        if candidates.len() < 2 {
            let verified_ws_hash_chain = book
                .verified_ws_hash_chain()
                .iter()
                .map(|entry| VerifiedWsHashEntry {
                    timestamp: entry.timestamp.clone(),
                    hash: entry.hash.clone(),
                    proof_created_at_ms: entry.proof_created_at_ms,
                    valid_until_ms: entry.valid_until_ms,
                })
                .collect();
            candidates.push(CandidateReplayMatch {
                causal_seq,
                verified_ws_hash_chain,
            });
        }
        // Any repeated replay state makes the candidate ambiguous. Keep the multiplicity in the
        // witness so independent consumers can recompute this instead of trusting a selected hit.
        *convergence_causal_seq = None;
    }

    if candidates.len() == 1
        && candidates[0].causal_seq < causal_seq
        && max_raw_recv_ts_us <= checked_at_cutoff_us(input.convergence.checked_at_ms)
        && book_exactly_matches_rest(book, &input.convergence.rest_book)
    {
        *convergence_causal_seq = Some(causal_seq);
    }
    Ok(())
}

fn replay_root(
    record: &ReferenceJournalRecord,
    raw: &BTreeMap<u64, DecodedRawRecord>,
    evidence: &ReferenceEvidenceDocument,
) -> Result<OrderBook, ReconciliationFailureReason> {
    if record.source == ReferenceMutationSource::AssetGenesis {
        if record.schema_version != 3
            || record.disposition != ReferenceDisposition::BootstrapOrigin
            || record.context.is_some()
            || record.bootstrap_origin.is_some()
            || record.replay_actions.as_deref() != Some(&[RecordedBookAction::PristineEmpty])
            || record.before != record.after
        {
            return Err(ReconciliationFailureReason::ReplayFailed);
        }
        let book = OrderBook::new(&evidence.asset_id, &evidence.condition_id);
        if !state_matches_bootstrap(&record.after, &book)
            || record.after.recovery_incarnation != 1
            || record.after.recovery_revision != 0
        {
            return Err(ReconciliationFailureReason::ReplayRootStateMismatch);
        }
        return Ok(book);
    }
    if matches!(
        record.context,
        Some(ReferenceCausalContext::TargetFrameV1(_))
    ) {
        if record.bootstrap_origin.is_some() {
            return Err(ReconciliationFailureReason::ReplayFailed);
        }
        let book = OrderBook::from_book_snapshot(&validate_target_context(record, evidence)?);
        book.verified_view()
            .map_err(|_| ReconciliationFailureReason::ReplayFailed)?;
        return Ok(book);
    }
    let context = record
        .context
        .as_ref()
        .ok_or(ReconciliationFailureReason::RawMappingMissing)?;
    let decoded = context
        .raw()
        .and_then(|receipt| raw.get(&receipt.raw_record_id))
        .ok_or(ReconciliationFailureReason::RawMappingMissing)?;
    match (record.source, context) {
        (ReferenceMutationSource::WsBook, ReferenceCausalContext::Ws(context)) => {
            let event = ws_event_at(decoded, context.event_ordinal)?;
            let MarketEvent::Book(snapshot) = event else {
                return Err(ReconciliationFailureReason::ReplayFailed);
            };
            if snapshot.asset_id != evidence.asset_id || snapshot.market != evidence.condition_id {
                return Err(ReconciliationFailureReason::AssetIdentityMismatch);
            }
            let book = OrderBook::from_book_snapshot(&snapshot);
            book.verified_view()
                .map_err(|_| ReconciliationFailureReason::ReplayFailed)?;
            Ok(book)
        }
        (ReferenceMutationSource::RestResync, ReferenceCausalContext::Rest(_)) => {
            if decoded.line.kind != RecordingKind::RestBook {
                return Err(ReconciliationFailureReason::ReplayFailed);
            }
            let snapshot: OrderBookResponse = serde_json::from_value(decoded.line.payload.clone())
                .map_err(|_| ReconciliationFailureReason::ReplayFailed)?;
            if snapshot.asset_id != evidence.asset_id || snapshot.market != evidence.condition_id {
                return Err(ReconciliationFailureReason::AssetIdentityMismatch);
            }
            if generate_orderbook_summary_hash(&snapshot).ok().as_deref()
                != Some(snapshot.hash.as_str())
            {
                return Err(ReconciliationFailureReason::ReplayFailed);
            }
            let book = OrderBook::from_book_snapshot(&snapshot);
            book.verified_view()
                .map_err(|_| ReconciliationFailureReason::ReplayFailed)?;
            Ok(book)
        }
        _ => Err(ReconciliationFailureReason::ReplayFailed),
    }
}

fn validate_target_context(
    record: &ReferenceJournalRecord,
    evidence: &ReferenceEvidenceDocument,
) -> Result<pm_core::types::events::BookEvent, ReconciliationFailureReason> {
    let Some(ReferenceCausalContext::TargetFrameV1(context)) = &record.context else {
        return Err(ReconciliationFailureReason::RawMappingMissing);
    };
    if record.schema_version != 3
        || record.source != ReferenceMutationSource::TargetRefresh
        || context.attempt_id == 0
        || context.recv_ts_us == 0
        || context.frame_ordinal == 0
        || context.frame_ordinal > 64
        || context.frame_text.len() > pm_orderbook::recorded::MAX_TARGET_FRAME_BYTES
        || record.connection_generation != Some(context.connection_generation)
        || record
            .mutation_started_at_ms
            .is_none_or(|time| context.recv_ts_us > time.saturating_add(1).saturating_mul(1000))
    {
        return Err(ReconciliationFailureReason::RawMappingMissing);
    }
    let frame: MarketEventFrame = serde_json::from_str(&context.frame_text)
        .map_err(|_| ReconciliationFailureReason::ReplayFailed)?;
    let events = frame_events(&frame);
    let Some(MarketEvent::Book(snapshot)) = events.get(context.event_ordinal as usize).copied()
    else {
        return Err(ReconciliationFailureReason::RawMappingMissing);
    };
    if snapshot.asset_id != evidence.asset_id || snapshot.market != evidence.condition_id {
        return Err(ReconciliationFailureReason::AssetIdentityMismatch);
    }
    Ok(snapshot.clone())
}

fn apply_journal3_record(
    book: &mut OrderBook,
    record: &ReferenceJournalRecord,
    raw: &BTreeMap<u64, DecodedRawRecord>,
    evidence: &ReferenceEvidenceDocument,
) -> Result<(), ReconciliationFailureReason> {
    use RecordedBookAction as A;
    let actions = record
        .replay_actions
        .as_ref()
        .filter(|a| !a.is_empty())
        .ok_or(ReconciliationFailureReason::ReplayFailed)?;
    let at = record
        .mutation_started_at_ms
        .ok_or(ReconciliationFailureReason::ReplayFailed)?;
    let event = match record.context.as_ref() {
        Some(ReferenceCausalContext::Ws(c)) => Some(ws_event_at(
            raw.get(&c.raw.raw_record_id)
                .ok_or(ReconciliationFailureReason::RawMappingMissing)?,
            c.event_ordinal,
        )?),
        Some(ReferenceCausalContext::TargetFrameV1(_)) => Some(MarketEvent::Book(
            validate_target_context(record, evidence)?,
        )),
        _ => None,
    };
    let rest = if let Some(ReferenceCausalContext::Rest(c)) = &record.context {
        let decoded = raw
            .get(&c.raw.raw_record_id)
            .ok_or(ReconciliationFailureReason::RawMappingMissing)?;
        if decoded.line.kind != RecordingKind::RestBook {
            return Err(ReconciliationFailureReason::RawMappingMissing);
        }
        let snapshot: OrderBookResponse = serde_json::from_value(decoded.line.payload.clone())
            .map_err(|_| ReconciliationFailureReason::ReplayFailed)?;
        if snapshot.asset_id != evidence.asset_id || snapshot.market != evidence.condition_id {
            return Err(ReconciliationFailureReason::AssetIdentityMismatch);
        }
        Some(snapshot)
    } else {
        None
    };
    for action in actions {
        match action {
            A::PriceChange if record.source == ReferenceMutationSource::WsPriceChange => {
                let Some(MarketEvent::PriceChange(e)) = &event else {
                    return Err(ReconciliationFailureReason::ReplayFailed);
                };
                let _ = book.apply_price_change_checked_at(e, at);
            }
            A::TickSize if record.source == ReferenceMutationSource::WsTickSize => {
                let Some(MarketEvent::TickSizeChange(e)) = &event else {
                    return Err(ReconciliationFailureReason::ReplayFailed);
                };
                let _ = book.apply_tick_size_change_at(e, at);
            }
            A::LastTrade if record.source == ReferenceMutationSource::WsLastTradePrice => {
                let Some(MarketEvent::LastTradePrice(e)) = &event else {
                    return Err(ReconciliationFailureReason::ReplayFailed);
                };
                let _ = book.observe_last_trade_price(e);
            }
            A::ApplyBook if record.source == ReferenceMutationSource::WsBook => {
                let Some(MarketEvent::Book(e)) = &event else {
                    return Err(ReconciliationFailureReason::ReplayFailed);
                };
                let _ = book.apply_book_snapshot_checked_at(e, at);
            }
            A::CompleteWsSession
                if matches!(
                    record.source,
                    ReferenceMutationSource::WsBook | ReferenceMutationSource::TargetRefresh
                ) =>
            {
                let Some(MarketEvent::Book(e)) = &event else {
                    return Err(ReconciliationFailureReason::ReplayFailed);
                };
                let _ = book.complete_ws_session_snapshot(e);
            }
            A::CompleteResync
                if matches!(
                    record.source,
                    ReferenceMutationSource::RestResync | ReferenceMutationSource::WsBook
                ) =>
            {
                if let Some(s) = &rest {
                    let _ = book.complete_resync(s);
                } else if let Some(MarketEvent::Book(s)) = &event {
                    let _ = book.complete_resync(s);
                } else {
                    return Err(ReconciliationFailureReason::ReplayFailed);
                }
            }
            A::Finalize if record.source == ReferenceMutationSource::WsQuietFinalize => {
                let _ = book.finalize_pending_batch_at(at);
            }
            A::BeginResync { epoch } if record.source == ReferenceMutationSource::RestResync => {
                let _ = book.begin_resync(epoch.clone());
            }
            A::MarkDirty { reason }
                if matches!(
                    record.source,
                    ReferenceMutationSource::RestResync
                        | ReferenceMutationSource::WsBook
                        | ReferenceMutationSource::SubscriptionChange
                ) =>
            {
                book.mark_dirty(reason.clone())
            }
            A::MarkDirtyPreservingFloor { reason }
                if matches!(
                    record.source,
                    ReferenceMutationSource::WsContinuityBarrier
                        | ReferenceMutationSource::RestAuditRecovery
                ) =>
            {
                book.mark_dirty_preserving_verified_floor(reason.clone())
            }
            A::InvalidateReplay
                if matches!(
                    record.source,
                    ReferenceMutationSource::WsContinuityBarrier | ReferenceMutationSource::WsBook
                ) =>
            {
                book.invalidate_resync_replay_proof()
            }
            A::InvalidateReplayForNewFault
                if record.source == ReferenceMutationSource::WsContinuityBarrier =>
            {
                book.invalidate_resync_replay_proof_for_new_fault()
            }
            A::TransportDisconnected
                if record.source == ReferenceMutationSource::WsContinuityBarrier =>
            {
                book.mark_transport_disconnected()
            }
            A::Noop
                if matches!(
                    record.source,
                    ReferenceMutationSource::WsContinuityBarrier
                        | ReferenceMutationSource::RestResync
                        | ReferenceMutationSource::SubscriptionChange
                ) && record.before == record.after => {}
            _ => return Err(ReconciliationFailureReason::ReplayFailed),
        }
    }
    Ok(())
}

fn apply_record(
    book: &mut OrderBook,
    record: &ReferenceJournalRecord,
    raw: &BTreeMap<u64, DecodedRawRecord>,
    evidence: &ReferenceEvidenceDocument,
) -> Result<(), ReconciliationFailureReason> {
    if record.schema_version == 3 {
        return apply_journal3_record(book, record, raw, evidence);
    }
    if record.source == ReferenceMutationSource::WsQuietFinalize {
        if record.context.is_some() {
            return Err(ReconciliationFailureReason::ReplayFailed);
        }
        let _ = if let Some(started) = record.mutation_started_at_ms {
            book.finalize_pending_batch_at(started)
        } else {
            book.finalize_pending_batch()
        };
        return Ok(());
    }
    let ReferenceCausalContext::Ws(context) = record
        .context
        .as_ref()
        .ok_or(ReconciliationFailureReason::RawMappingMissing)?
    else {
        return Err(ReconciliationFailureReason::ReplayFailed);
    };
    let decoded = raw
        .get(&context.raw.raw_record_id)
        .ok_or(ReconciliationFailureReason::RawMappingMissing)?;
    let event = ws_event_at(decoded, context.event_ordinal)?;
    match (record.source, event) {
        (ReferenceMutationSource::WsBook, MarketEvent::Book(snapshot)) => {
            if snapshot.asset_id != evidence.asset_id || snapshot.market != evidence.condition_id {
                return Err(ReconciliationFailureReason::AssetIdentityMismatch);
            }
            if record.disposition != ReferenceDisposition::VerifiedMutation
                || !matches!(book.sync_state(), SyncState::Synced { .. })
                || !matches!(
                    if let Some(started) = record.mutation_started_at_ms {
                        book.apply_book_snapshot_checked_at(&snapshot, started)
                    } else {
                        book.apply_book_snapshot_checked(&snapshot)
                    },
                    pm_orderbook::ApplyOutcome::Applied { verified: true, .. }
                )
            {
                return Err(ReconciliationFailureReason::ReplayFailed);
            }
        }
        (ReferenceMutationSource::WsPriceChange, MarketEvent::PriceChange(event)) => {
            let _ = if let Some(started) = record.mutation_started_at_ms {
                book.apply_price_change_checked_at(&event, started)
            } else {
                book.apply_price_change_checked(&event)
            };
        }
        (ReferenceMutationSource::WsTickSize, MarketEvent::TickSizeChange(event)) => {
            let _ = if let Some(started) = record.mutation_started_at_ms {
                book.apply_tick_size_change_at(&event, started)
            } else {
                book.apply_tick_size_change(&event)
            };
        }
        (ReferenceMutationSource::WsLastTradePrice, MarketEvent::LastTradePrice(event)) => {
            let _ = book.observe_last_trade_price(&event);
        }
        _ => return Err(ReconciliationFailureReason::ReplayFailed),
    }
    if book.asset_id() != evidence.asset_id || book.market() != evidence.condition_id {
        return Err(ReconciliationFailureReason::AssetIdentityMismatch);
    }
    Ok(())
}

fn ws_event_at(
    raw: &DecodedRawRecord,
    event_ordinal: u32,
) -> Result<MarketEvent, ReconciliationFailureReason> {
    if raw.line.kind != RecordingKind::WsEvent {
        return Err(ReconciliationFailureReason::ReplayFailed);
    }
    let frame: MarketEventFrame = serde_json::from_value(raw.line.payload.clone())
        .map_err(|_| ReconciliationFailureReason::ReplayFailed)?;
    match frame {
        MarketEventFrame::Single(event) if event_ordinal == 0 => Ok(event),
        MarketEventFrame::Batch(events) => events
            .into_iter()
            .nth(usize::try_from(event_ordinal).unwrap_or(usize::MAX))
            .ok_or(ReconciliationFailureReason::ReplayFailed),
        MarketEventFrame::Single(_) => Err(ReconciliationFailureReason::ReplayFailed),
    }
}

fn raw_recv_ts(
    record: &ReferenceJournalRecord,
    raw: &BTreeMap<u64, DecodedRawRecord>,
) -> Option<u64> {
    let received = match record.context.as_ref() {
        Some(ReferenceCausalContext::TargetFrameV1(c)) => Some(c.recv_ts_us),
        Some(context) => context
            .raw()
            .and_then(|receipt| raw.get(&receipt.raw_record_id))
            .map(|v| v.line.recv_ts_us),
        None => None,
    };
    if record.schema_version == 3 {
        Some(
            received
                .unwrap_or(0)
                .max(record.mutation_started_at_ms?.saturating_mul(1000)),
        )
    } else {
        received
    }
}

fn state_matches_bootstrap(state: &ReferenceBookState, book: &OrderBook) -> bool {
    if state_matches_book(state, book) {
        return true;
    }
    if state.timestamp.as_deref() != book.timestamp()
        || state.calculated_hash != book.calculate_hash().ok()
        || state.last_verified_hash.is_some()
    {
        return false;
    }
    match (&state.sync_state, book.sync_state()) {
        (ReferenceSyncState::Dirty { reason }, SyncState::Dirty { reason: actual, .. }) => {
            reason == dirty_reason_code(actual)
        }
        (ReferenceSyncState::Resyncing { epoch }, SyncState::Resyncing { epoch: actual }) => {
            epoch == actual
        }
        _ => false,
    }
}

fn dirty_reason_code(reason: &pm_orderbook::DirtyReason) -> &'static str {
    match reason {
        pm_orderbook::DirtyReason::HashMismatch { .. } => "hash_mismatch",
        pm_orderbook::DirtyReason::StaleEvent { .. } => "stale_event",
        pm_orderbook::DirtyReason::Disconnected => "disconnected",
        pm_orderbook::DirtyReason::SnapshotRollback { .. } => "snapshot_rollback",
        pm_orderbook::DirtyReason::ExternalMark => "external_mark",
        pm_orderbook::DirtyReason::PersistentRestMismatch { .. } => "persistent_rest_mismatch",
        pm_orderbook::DirtyReason::MissingHash => "missing_hash",
        pm_orderbook::DirtyReason::HashUnavailable { .. } => "hash_unavailable",
        pm_orderbook::DirtyReason::ConflictingHashes { .. } => "conflicting_hashes",
        pm_orderbook::DirtyReason::ResyncBufferOverflow { .. } => "resync_buffer_overflow",
        pm_orderbook::DirtyReason::AmbiguousResyncCutoff { .. } => "ambiguous_resync_cutoff",
        pm_orderbook::DirtyReason::UncoveredResyncTickSize { .. } => "uncovered_resync_tick_size",
    }
}

fn state_matches_book(state: &ReferenceBookState, book: &OrderBook) -> bool {
    if state.timestamp.as_deref() != book.timestamp() {
        return false;
    }
    let calculated = book.calculate_hash().ok();
    if state.calculated_hash != calculated {
        return false;
    }
    match (&state.sync_state, book.sync_state()) {
        (
            ReferenceSyncState::Synced {
                last_verified_hash: expected,
            },
            SyncState::Synced {
                last_verified_hash: actual,
            },
        ) => expected == actual && state.last_verified_hash.as_deref() == Some(actual),
        (
            ReferenceSyncState::Pending {
                timestamp: expected_timestamp,
                expected_hash,
            },
            SyncState::Pending {
                timestamp,
                expected_hash: actual_hash,
                ..
            },
        ) => {
            expected_timestamp == timestamp
                && expected_hash == actual_hash
                && state.last_verified_hash.is_none()
        }
        (ReferenceSyncState::Dirty { .. }, SyncState::Dirty { .. })
        | (ReferenceSyncState::Resyncing { .. }, SyncState::Resyncing { .. }) => false,
        _ => false,
    }
}

fn replay_chain(book: &OrderBook) -> Vec<VerifiedWsHashEntry> {
    book.verified_ws_hash_chain()
        .iter()
        .map(|entry| VerifiedWsHashEntry {
            timestamp: entry.timestamp.clone(),
            hash: entry.hash.clone(),
            proof_created_at_ms: entry.proof_created_at_ms,
            valid_until_ms: entry.valid_until_ms,
        })
        .collect()
}

fn materialized_chain_valid(
    chain: &[VerifiedWsHashEntry],
    timestamp: &str,
    hash: &str,
    published: u64,
) -> bool {
    if chain.len() > VERIFIED_WS_PREFIX_RETENTION {
        return false;
    }
    for (index, entry) in chain.iter().enumerate() {
        if entry.timestamp != timestamp
            || !valid_sha1_hex(&entry.hash)
            || (index > 0 && chain[index - 1].hash == entry.hash)
        {
            return false;
        }
        match (entry.proof_created_at_ms, entry.valid_until_ms) {
            (None, None) => {}
            (Some(created), Some(until))
                if created <= published && until.checked_sub(created) == Some(5_000) => {}
            _ => return false,
        }
    }
    chain.last().is_none_or(|tail| {
        tail.hash == hash && tail.proof_created_at_ms.is_none() && tail.valid_until_ms.is_none()
    })
}

fn validate_materialized_tail(
    top: &ViewTopDocument,
    snapshot: &ViewSnapshotDocument,
    evidence: &ReferenceEvidenceDocument,
    lineage: CompleteLineage<'_>,
    book: &OrderBook,
    tail_is_ws_book_mutation: bool,
) -> Result<(), ReconciliationFailureReason> {
    let verified = book
        .verified_view()
        .map_err(|_| ReconciliationFailureReason::ReplayMaterializedTailMismatch)?;
    if verified.last_verified_hash() != evidence.last_verified_hash
        || book.timestamp() != Some(evidence.timestamp.as_str())
        || book.bids_by_depth().collect::<Vec<_>>() != snapshot.bids
        || book.asks_by_depth().collect::<Vec<_>>() != snapshot.asks
        || verified.best_bid() != top.best_bid
        || verified.best_ask() != top.best_ask
        || lineage.tail_state.verified_hash() != Some(verified.last_verified_hash())
    {
        return Err(ReconciliationFailureReason::ReplayMaterializedTailMismatch);
    }
    if tail_is_ws_book_mutation && !snapshot.verified_ws_hash_chain.is_empty() {
        return Err(ReconciliationFailureReason::ReplayVerifiedChainMismatch);
    }
    let Some(chain_tail) = snapshot.verified_ws_hash_chain.last() else {
        // A verified full snapshot clears the online hash chain. Apart from a root-only lineage,
        // allow this only for the full WS snapshot just independently replayed at the tail.
        if !book.verified_ws_hash_chain().is_empty()
            || (lineage.root_seq != lineage.tail_seq && !tail_is_ws_book_mutation)
        {
            return Err(ReconciliationFailureReason::ReplayVerifiedChainMismatch);
        }
        return Ok(());
    };
    if chain_tail.timestamp != snapshot.timestamp
        || chain_tail.hash != snapshot.last_verified_hash
        || chain_tail.proof_created_at_ms.is_some()
        || chain_tail.valid_until_ms.is_some()
    {
        return Err(ReconciliationFailureReason::ReplayVerifiedChainMismatch);
    }
    Ok(())
}

fn validate_candidate_input(
    observation: &ReferenceForkObservation,
) -> Result<(), ReconciliationFailureReason> {
    if observation.rest_book.asset_id != observation.asset_id
        || observation.rest_book.market != observation.condition_id
        || observation.rest_book.timestamp != observation.ws_timestamp
        || observation.rest_book.hash == observation.ws_hash
    {
        return Err(ReconciliationFailureReason::NotSameTimestampMismatch);
    }
    if generate_orderbook_summary_hash(&observation.rest_book)
        .ok()
        .as_deref()
        != Some(observation.rest_book.hash.as_str())
    {
        return Err(ReconciliationFailureReason::RestNotSelfVerified);
    }
    Ok(())
}

fn validate_convergence_input(
    observation: &ReferenceForkObservation,
    convergence: &ReferenceForkConvergence,
    evidence_view_version: u64,
) -> Result<(), ReconciliationFailureReason> {
    if convergence.checked_at_ms <= observation.checked_at_ms
        || convergence.view_version == 0
        || convergence.view_version <= observation.view_version
        || compare_decimal_timestamps(&convergence.rest_book.timestamp, &observation.ws_timestamp)
            != Some(std::cmp::Ordering::Greater)
    {
        return Err(ReconciliationFailureReason::ConvergenceNotHigher);
    }
    if convergence.rest_book.asset_id != observation.asset_id
        || convergence.rest_book.market != observation.condition_id
        || generate_orderbook_summary_hash(&convergence.rest_book)
            .ok()
            .as_deref()
            != Some(convergence.rest_book.hash.as_str())
    {
        return Err(ReconciliationFailureReason::ConvergenceNotExact);
    }
    if evidence_view_version <= convergence.view_version {
        return Err(ReconciliationFailureReason::ConvergenceNotExact);
    }
    Ok(())
}

fn checked_at_cutoff_us(checked_at_ms: u64) -> u64 {
    checked_at_ms
        .saturating_add(1)
        .saturating_mul(1_000)
        .saturating_sub(1)
}

fn book_exactly_matches_rest(book: &OrderBook, rest: &OrderBookResponse) -> bool {
    let rest_book = OrderBook::from_book_snapshot(rest);
    book.asset_id() == rest.asset_id
        && book.market() == rest.market
        && book.timestamp() == Some(rest.timestamp.as_str())
        && book.min_order_size() == Some(rest.min_order_size)
        && book.tick_size() == Some(rest.tick_size)
        && book.neg_risk() == Some(rest.neg_risk)
        && book.last_trade_price_wire() == rest.last_trade_price
        && book.bids_by_depth().eq(rest_book.bids_by_depth())
        && book.asks_by_depth().eq(rest_book.asks_by_depth())
        && book.calculate_hash().ok().as_deref() == Some(rest.hash.as_str())
        && book
            .verified_view()
            .is_ok_and(|view| view.last_verified_hash() == rest.hash)
}

fn replay_orderbook_response(
    book: &OrderBook,
    evidence: &ReferenceEvidenceDocument,
) -> Result<OrderBookResponse, ReconciliationFailureReason> {
    let response = OrderBookResponse {
        market: book.market().to_owned(),
        asset_id: book.asset_id().to_owned(),
        timestamp: evidence.timestamp.clone(),
        hash: evidence.last_verified_hash.clone(),
        bids: book.bids_by_depth().collect(),
        asks: book.asks_by_depth().collect(),
        min_order_size: book
            .min_order_size()
            .ok_or(ReconciliationFailureReason::ReplayResponseMetadataMismatch)?,
        tick_size: book
            .tick_size()
            .ok_or(ReconciliationFailureReason::ReplayResponseMetadataMismatch)?,
        neg_risk: book
            .neg_risk()
            .ok_or(ReconciliationFailureReason::ReplayResponseMetadataMismatch)?,
        last_trade_price: book.last_trade_price_wire(),
    };
    if generate_orderbook_summary_hash(&response).ok().as_deref()
        != Some(evidence.last_verified_hash.as_str())
    {
        return Err(ReconciliationFailureReason::ReplayResponseHashMismatch);
    }
    Ok(response)
}

fn compare_decimal_timestamps(left: &str, right: &str) -> Option<std::cmp::Ordering> {
    let left = left.parse::<u128>().ok()?;
    let right = right.parse::<u128>().ok()?;
    Some(left.cmp(&right))
}

fn valid_sha1_hex(value: &str) -> bool {
    value.len() == 40
        && value
            .as_bytes()
            .iter()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(byte))
}

fn valid_sha256_hex(value: &str) -> bool {
    value.len() == 64
        && value
            .as_bytes()
            .iter()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(byte))
}

// Minimal SHA-1 implementation used only to verify exact raw sidecar bytes.  pm-validator already
// depends on pm-orderbook (which internally uses SHA-1), but Rust correctly does not expose
// transitive dependencies.  Keeping this tiny implementation local avoids a new dependency and
// is covered by the standard empty/abc vectors in the integration tests.
/// Calculates the lowercase SHA-1 spelling used by raw sidecar index rows.
///
/// This is public so a filesystem adapter can build a scan without depending on an otherwise
/// unrelated hashing crate.  It is an integrity checksum, not a cryptographic trust primitive.
#[must_use]
pub fn reference_raw_sha1(input: &[u8]) -> String {
    let bit_len = (input.len() as u64).wrapping_mul(8);
    let mut message = input.to_vec();
    message.push(0x80);
    while message.len() % 64 != 56 {
        message.push(0);
    }
    message.extend_from_slice(&bit_len.to_be_bytes());

    let mut h = [
        0x6745_2301_u32,
        0xefcd_ab89,
        0x98ba_dcfe,
        0x1032_5476,
        0xc3d2_e1f0,
    ];
    for chunk in message.chunks_exact(64) {
        let mut words = [0_u32; 80];
        for (index, bytes) in chunk.chunks_exact(4).enumerate() {
            words[index] = u32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]);
        }
        for index in 16..80 {
            words[index] =
                (words[index - 3] ^ words[index - 8] ^ words[index - 14] ^ words[index - 16])
                    .rotate_left(1);
        }
        let [mut a, mut b, mut c, mut d, mut e] = h;
        for (index, word) in words.into_iter().enumerate() {
            let (function, constant) = match index {
                0..=19 => ((b & c) | ((!b) & d), 0x5a82_7999),
                20..=39 => (b ^ c ^ d, 0x6ed9_eba1),
                40..=59 => ((b & c) | (b & d) | (c & d), 0x8f1b_bcdc),
                _ => (b ^ c ^ d, 0xca62_c1d6),
            };
            let next = a
                .rotate_left(5)
                .wrapping_add(function)
                .wrapping_add(e)
                .wrapping_add(constant)
                .wrapping_add(word);
            e = d;
            d = c;
            c = b.rotate_left(30);
            b = a;
            a = next;
        }
        h[0] = h[0].wrapping_add(a);
        h[1] = h[1].wrapping_add(b);
        h[2] = h[2].wrapping_add(c);
        h[3] = h[3].wrapping_add(d);
        h[4] = h[4].wrapping_add(e);
    }
    h.into_iter().map(|word| format!("{word:08x}")).collect()
}
