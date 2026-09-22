//! Independent, read-only validation of Redis order-book views against CLOB REST.

#![forbid(unsafe_code)]

mod cancellation;
mod clients;
mod evidence_io;
mod model;
mod reconciliation;
mod report;
pub mod retirement;
mod validator;

pub use cancellation::ProofCancellation;
pub use clients::{
    asset_snapshot_key, asset_top_key, ClobBookReader, ClobBookReaderConfig, RedisReadError,
    RedisViewPayload, RedisViewReadFuture, RedisViewReader, RedisViewReaderClient,
    RestBookReadError, RestBookReadFuture, RestBookReader,
};
pub use evidence_io::{
    asset_reference_evidence_key, prove_reference_fork, prove_reference_fork_cancellable,
    retired_reference_evidence_key, source_reference_evidence_health_key, RedisServerRole,
    ReferenceEvidenceRedisReader, ReferenceForkProofAttempt, ReferenceForkProofRequest,
    ReferenceForkProofResult, ReferenceForkRuntimeError, ReferenceForkRuntimeErrorCode,
    ReferenceForkRuntimeStage, ReferenceRedisReadFuture,
};
pub use model::{
    BookDiff, ContentComparison, ExpiredAuthorizedPrefixWitness, HashComparison, LevelDifference,
    ReferenceForkAcceptanceV2, ReferenceForkCandidate, ReferenceForkChainWitness,
    ReferenceForkClassification, ReferenceForkCounts, ReferenceForkEvidenceManifest,
    ReferenceForkProof, ReferenceForkRangeWitness, ReferenceForkReconciliation,
    ReferenceForkReplayCandidateState, ReferenceForkStatus, ReferenceForkSummary, ReportKind,
    RoundCoverage, Severity, Side, SoakAssessment, SourceError, SourceKind, StateContinuity,
    StateTransition, SummaryReport, ValidationEvent, ValidationInspection, ValidationOutcome,
    Verdict, VerdictCounts, VerifiedWsHashEntry, ViewSnapshotDocument, ViewSyncState,
    ViewTopDocument, REFERENCE_FORK_SCHEMA_VERSION, VIEW_SCHEMA_VERSION,
};
pub use reconciliation::{
    preflight_reference_fork, reference_raw_sha1, verify_reference_fork,
    verify_reference_fork_cancellable, RawIndexRecord, RawPhysicalRecord, RawRecordingCheckpoint,
    RawRecordingReceipt, RawTargetEvent, ReconciliationFailureReason, ReferenceAssetRead,
    ReferenceBookState, ReferenceCausalContext, ReferenceDisposition, ReferenceEvidenceDocument,
    ReferenceEvidenceGate, ReferenceEvidenceGateState, ReferenceEvidenceScan,
    ReferenceForkConvergence, ReferenceForkObservation, ReferenceForkPreflightInput,
    ReferenceForkVerification, ReferenceForkVerificationInput, ReferenceIngressFence,
    ReferenceJournalCheckpoint, ReferenceJournalRecord, ReferenceLineageDescriptor,
    ReferenceLineageStatus, ReferenceMutationSource, ReferenceRecoveryToken,
    ReferenceRetiredArchiveIdentity, ReferenceSyncState, RestCausalContext, SequentialScanCoverage,
    StableRangeWitness, WsCausalContext,
};
pub use report::{
    HistoryTracker, JsonlWriteError, JsonlWriter, ReferenceForkTrackError, ReferenceForkTracker,
};
pub use validator::{
    MirrorValidator, ValidatorConfig, ValidatorConfigError, DEFAULT_EXCHANGE_FRESHNESS_MS,
    DEFAULT_PUBLICATION_FRESHNESS_MS, DEFAULT_RACE_TOLERANCE_MS,
};
