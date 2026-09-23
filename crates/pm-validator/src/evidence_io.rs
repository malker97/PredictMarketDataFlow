//! Primary-only Redis fencing and bounded filesystem acquisition for reference-fork proofs.
//!
//! Redis describes *which* lineage interval to inspect.  It never supplies a trusted path: file
//! names are derived from an operator allowlisted root and a validated source name.  The scanner
//! validates run-local global sequences while retaining only the candidate asset's replay inputs.

use std::collections::{BTreeMap, BTreeSet};
use std::fs::{File, Metadata};
use std::future::Future;
use std::io::{self, BufRead, BufReader, Read, Seek, SeekFrom};
use std::path::{Component, Path, PathBuf};
use std::pin::Pin;
use std::time::{SystemTime, UNIX_EPOCH};

use pm_core::types::events::{MarketEvent, MarketEventFrame};
use pm_core::types::recording::{RecordingKind, RecordingLine, RECORDING_SCHEMA_VERSION};
use redis::Value;
use serde::{Deserialize, Serialize};
use sha2::Digest;
use sha2::Sha256;

use crate::cancellation::ProofCancellation;
use crate::clients::{RedisReadError, RedisViewReaderClient};
use crate::reconciliation::{
    journal_schema_valid, preflight_reference_fork, proof_evidence,
    verify_reference_fork_cancellable, RawIndexRecord, RawPhysicalRecord, RawTargetEvent,
    ReferenceAssetRead, ReferenceClosedPrefixArchive, ReferenceClosedPrefixSeal,
    ReferenceEvidenceDocument, ReferenceEvidenceGate, ReferenceEvidenceScan,
    ReferenceForkConvergence, ReferenceForkObservation, ReferenceForkPreflightInput,
    ReferenceForkVerification, ReferenceForkVerificationInput, ReferenceJournalRecord,
    ReferenceLineageDescriptor, ReferenceRetiredArchiveIdentity, SequentialScanCoverage,
    StableRangeWitness,
};

const EVIDENCE_SCHEMA_VERSION: u8 = 1;

/// Redis key for one asset's bounded reference-lineage descriptor.
#[must_use]
pub fn asset_reference_evidence_key(asset_id: &str) -> String {
    format!("pm:v2:{{asset:{asset_id}}}:reference-evidence")
}

/// Redis key for one producer's immutable retired reference-proof bundle.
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

#[must_use]
pub fn closed_reference_evidence_key(
    asset_id: &str,
    producer_instance_id: &str,
    root_causal_seq: u64,
) -> String {
    format!("pm:v2:{{asset:{asset_id}}}:closed-reference-evidence:{producer_instance_id}:{root_causal_seq}")
}

/// Redis source-wide seqlock/freshness gate for reference evidence.
#[must_use]
pub fn source_reference_evidence_health_key(source: &str) -> String {
    format!("pm:v2:reference-evidence-health:{source}")
}

/// Role decoded from the Redis `ROLE` response.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RedisServerRole {
    Primary,
    Replica,
    Other(String),
}

/// Boxed future used by the injectable reference-evidence Redis boundary.
pub type ReferenceRedisReadFuture<'a, T> =
    Pin<Box<dyn Future<Output = Result<T, RedisReadError>> + Send + 'a>>;

/// Read-only Redis operations in the exact order required by the proof protocol.
pub trait ReferenceEvidenceRedisReader: Send + Sync {
    fn read_role(&self) -> ReferenceRedisReadFuture<'_, RedisServerRole>;

    fn read_reference_gate<'a>(
        &'a self,
        source: &'a str,
    ) -> ReferenceRedisReadFuture<'a, Option<ReferenceEvidenceGate>>;

    fn read_retired_reference_asset<'a>(
        &'a self,
        source: &'a str,
        producer_instance_id: &'a str,
        root_causal_seq: u64,
        asset_id: &'a str,
    ) -> ReferenceRedisReadFuture<'a, ReferenceAssetRead>;
}

impl ReferenceEvidenceRedisReader for RedisViewReaderClient {
    fn read_role(&self) -> ReferenceRedisReadFuture<'_, RedisServerRole> {
        Box::pin(async move {
            let value = self.query_read(&mut redis::cmd("ROLE"), "ROLE").await?;
            decode_redis_role(&value)
        })
    }

    fn read_reference_gate<'a>(
        &'a self,
        source: &'a str,
    ) -> ReferenceRedisReadFuture<'a, Option<ReferenceEvidenceGate>> {
        Box::pin(async move {
            let key = source_reference_evidence_health_key(source);
            let json: Option<String> = self
                .query_read(redis::cmd("GET").arg(&key), "GET reference evidence gate")
                .await?;
            json.map(|json| {
                serde_json::from_str(&json).map_err(|error| {
                    RedisReadError(format!("reference evidence gate decode failed: {error}"))
                })
            })
            .transpose()
        })
    }

    fn read_retired_reference_asset<'a>(
        &'a self,
        source: &'a str,
        producer_instance_id: &'a str,
        root_causal_seq: u64,
        asset_id: &'a str,
    ) -> ReferenceRedisReadFuture<'a, ReferenceAssetRead> {
        Box::pin(async move {
            let key =
                retired_reference_evidence_key(asset_id, producer_instance_id, root_causal_seq);
            let json: Option<String> = self
                .query_read(redis::cmd("GET").arg(&key), "GET retired reference asset")
                .await?;
            Ok(match json {
                Some(json) => {
                    decode_retired_reference_asset_or_invalid(&json, source, producer_instance_id)
                }
                None => {
                    let key = closed_reference_evidence_key(
                        asset_id,
                        producer_instance_id,
                        root_causal_seq,
                    );
                    let closed: Option<String> = self
                        .query_read(redis::cmd("GET").arg(&key), "GET closed reference prefix")
                        .await?;
                    match closed {
                        Some(json) => decode_closed_reference_asset(&json).unwrap_or_else(|_| {
                            invalid_retired_reference_asset(&json, source, producer_instance_id)
                        }),
                        None => ReferenceAssetRead::default(),
                    }
                }
            })
        })
    }
}

fn invalid_retired_reference_asset(
    json: &str,
    expected_source: &str,
    expected_producer_instance_id: &str,
) -> ReferenceAssetRead {
    ReferenceAssetRead {
        closed_prefix: None,
        retired_archive: Some(ReferenceRetiredArchiveIdentity {
            schema_version: 0,
            source: expected_source.to_owned(),
            producer_instance_id: expected_producer_instance_id.to_owned(),
            archived_at_ms: 0,
            view_version: 0,
            root_causal_seq: 0,
            payload_sha256: format!("{:x}", Sha256::digest(json.as_bytes())),
        }),
        top: None,
        snapshot: None,
        evidence: None,
    }
}

fn decode_retired_reference_asset_or_invalid(
    json: &str,
    expected_source: &str,
    expected_producer_instance_id: &str,
) -> ReferenceAssetRead {
    decode_retired_reference_asset(json, expected_source, expected_producer_instance_id)
        .unwrap_or_else(|_| {
            invalid_retired_reference_asset(json, expected_source, expected_producer_instance_id)
        })
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RetiredReferenceEvidenceDocument {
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

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ClosedReferenceEvidenceDocument {
    schema_version: u8,
    kind: String,
    source: String,
    producer_instance_id: String,
    asset_id: String,
    condition_id: String,
    root_causal_seq: u64,
    anchor: ClosedMaterializedAnchor,
    prefix: ReferenceLineageDescriptor,
    closure: ReferenceJournalRecord,
    seal: ReferenceClosedPrefixSeal,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ClosedMaterializedAnchor {
    top_json: String,
    snapshot_json: String,
    reference_evidence_json: String,
}

fn decode_closed_reference_asset(json: &str) -> Result<ReferenceAssetRead, RedisReadError> {
    let archive: ClosedReferenceEvidenceDocument = serde_json::from_str(json)
        .map_err(|error| RedisReadError(format!("closed prefix decode failed: {error}")))?;
    Ok(ReferenceAssetRead {
        retired_archive: None,
        closed_prefix: Some(ReferenceClosedPrefixArchive {
            schema_version: archive.schema_version,
            kind: archive.kind,
            source: archive.source,
            producer_instance_id: archive.producer_instance_id,
            asset_id: archive.asset_id,
            condition_id: archive.condition_id,
            root_causal_seq: archive.root_causal_seq,
            prefix: archive.prefix,
            closure: archive.closure,
            seal: archive.seal,
            payload_sha256: format!("{:x}", Sha256::digest(json.as_bytes())),
        }),
        top: decode_optional_json(Some(archive.anchor.top_json), "closed prefix anchor top")?,
        snapshot: decode_optional_json(
            Some(archive.anchor.snapshot_json),
            "closed prefix anchor snapshot",
        )?,
        evidence: decode_optional_json(
            Some(archive.anchor.reference_evidence_json),
            "closed prefix anchor evidence",
        )?,
    })
}

fn decode_retired_reference_asset(
    json: &str,
    _expected_source: &str,
    _expected_producer_instance_id: &str,
) -> Result<ReferenceAssetRead, RedisReadError> {
    let archive: RetiredReferenceEvidenceDocument =
        serde_json::from_str(json).map_err(|error| {
            RedisReadError(format!("retired reference archive decode failed: {error}"))
        })?;
    let identity = ReferenceRetiredArchiveIdentity {
        schema_version: archive.schema_version,
        source: archive.source,
        producer_instance_id: archive.producer_instance_id,
        archived_at_ms: archive.archived_at_ms,
        view_version: archive.view_version,
        root_causal_seq: archive.root_causal_seq,
        payload_sha256: format!("{:x}", Sha256::digest(json.as_bytes())),
    };
    // Keep mismatched identity visible to the pure verifier so it becomes a stable fail-closed
    // reason instead of an unstructured Redis transport retry.
    Ok(ReferenceAssetRead {
        closed_prefix: None,
        retired_archive: Some(identity),
        top: decode_optional_json(Some(archive.top_json), "retired top")?,
        snapshot: decode_optional_json(Some(archive.snapshot_json), "retired snapshot")?,
        evidence: decode_optional_json(
            Some(archive.reference_evidence_json),
            "retired reference evidence",
        )?,
    })
}

fn decode_optional_json<T: for<'de> Deserialize<'de>>(
    value: Option<String>,
    label: &str,
) -> Result<Option<T>, RedisReadError> {
    value
        .map(|json| {
            serde_json::from_str(&json)
                .map_err(|error| RedisReadError(format!("{label} decode failed: {error}")))
        })
        .transpose()
}

fn decode_redis_role(value: &Value) -> Result<RedisServerRole, RedisReadError> {
    let Value::Array(parts) = value else {
        return Err(RedisReadError(
            "ROLE returned a non-array response".to_owned(),
        ));
    };
    let Some(role) = parts.first().and_then(redis_value_text) else {
        return Err(RedisReadError("ROLE omitted its role name".to_owned()));
    };
    Ok(match role.to_ascii_lowercase().as_str() {
        "master" | "primary" => RedisServerRole::Primary,
        "slave" | "replica" => RedisServerRole::Replica,
        _ => RedisServerRole::Other(role),
    })
}

fn redis_value_text(value: &Value) -> Option<String> {
    match value {
        Value::BulkString(bytes) => String::from_utf8(bytes.clone()).ok(),
        Value::SimpleString(value) => Some(value.clone()),
        _ => None,
    }
}

/// One complete retrospective proof request.
#[derive(Clone, Debug)]
pub struct ReferenceForkProofRequest {
    pub source: String,
    /// Producer-scoped archive locator frozen with the candidate or its first convergence.
    pub expected_producer_instance_id: String,
    pub expected_root_causal_seq: u64,
    pub evidence_root: PathBuf,
    pub max_scan_bytes: u64,
    pub gate_freshness_ms: u64,
    pub observation: ReferenceForkObservation,
    pub convergence: ReferenceForkConvergence,
}

/// Stable execution stage for operational diagnostics.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ReferenceForkRuntimeStage {
    RoleFirst,
    GateFirst,
    AssetFirst,
    PathValidation,
    FileScan,
    AssetSecond,
    GateSecond,
    RoleSecond,
    Verification,
}

/// Stable fail-closed I/O/runtime reason independent of free-form system errors.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ReferenceForkRuntimeErrorCode {
    RedisRead,
    RedisNotPrimary,
    InvalidSource,
    InvalidEvidenceRoot,
    MissingEvidence,
    EvidencePathMismatch,
    UnsafeEvidencePath,
    FileRead,
    ScanLimitExceeded,
    InvalidSequence,
    InvalidRecording,
    FilePrefixChanged,
    ScanTaskFailed,
    ClockInvalid,
    ShutdownRequested,
}

impl ReferenceForkRuntimeErrorCode {
    #[must_use]
    pub const fn code(self) -> &'static str {
        match self {
            Self::RedisRead => "redis_read",
            Self::RedisNotPrimary => "redis_not_primary",
            Self::InvalidSource => "invalid_source",
            Self::InvalidEvidenceRoot => "invalid_evidence_root",
            Self::MissingEvidence => "missing_evidence",
            Self::EvidencePathMismatch => "evidence_path_mismatch",
            Self::UnsafeEvidencePath => "unsafe_evidence_path",
            Self::FileRead => "file_read",
            Self::ScanLimitExceeded => "scan_limit_exceeded",
            Self::InvalidSequence => "invalid_sequence",
            Self::InvalidRecording => "invalid_recording",
            Self::FilePrefixChanged => "file_prefix_changed",
            Self::ScanTaskFailed => "scan_task_failed",
            Self::ClockInvalid => "clock_invalid",
            Self::ShutdownRequested => "validator_stopped_before_proof_completed",
        }
    }
}

/// Structured operational failure.  It is always non-authoritative and therefore unresolved.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct ReferenceForkRuntimeError {
    pub stage: ReferenceForkRuntimeStage,
    pub code: ReferenceForkRuntimeErrorCode,
    pub detail: String,
}

impl std::fmt::Display for ReferenceForkRuntimeError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "{} at {:?}: {}",
            self.code.code(),
            self.stage,
            self.detail
        )
    }
}

impl std::error::Error for ReferenceForkRuntimeError {}

/// Runtime result.  Neither variant mutates or replaces the original validator observation.
#[derive(Clone, Debug)]
pub enum ReferenceForkProofResult {
    Verification(ReferenceForkVerification),
    Unresolved(ReferenceForkRuntimeError),
}

/// Result plus an explicit witness of whether this attempt started expensive filesystem I/O.
#[derive(Clone, Debug)]
pub struct ReferenceForkProofAttempt {
    pub result: ReferenceForkProofResult,
    pub file_scan_started: bool,
}

impl ReferenceForkProofAttempt {
    fn before_scan(result: ReferenceForkProofResult) -> Self {
        Self {
            result,
            file_scan_started: false,
        }
    }

    fn after_scan(result: ReferenceForkProofResult) -> Self {
        Self {
            result,
            file_scan_started: true,
        }
    }
}

/// Executes the primary-only `ROLE/G1/A1 -> file scan -> A2/G2/ROLE` proof protocol.
pub async fn prove_reference_fork<R: ReferenceEvidenceRedisReader + ?Sized>(
    redis: &R,
    request: ReferenceForkProofRequest,
) -> ReferenceForkProofAttempt {
    prove_reference_fork_cancellable(redis, request, &ProofCancellation::default()).await
}

/// Like `prove_reference_fork`, but joins blocking work after cooperative cancellation.
pub async fn prove_reference_fork_cancellable<R: ReferenceEvidenceRedisReader + ?Sized>(
    redis: &R,
    request: ReferenceForkProofRequest,
    stop: &ProofCancellation,
) -> ReferenceForkProofAttempt {
    if let Err(error) = read_or_stop(
        stop,
        ReferenceForkRuntimeStage::RoleFirst,
        require_primary(redis, ReferenceForkRuntimeStage::RoleFirst),
    )
    .await
    {
        return ReferenceForkProofAttempt::before_scan(ReferenceForkProofResult::Unresolved(error));
    }
    let gate_first = match read_or_stop(stop, ReferenceForkRuntimeStage::GateFirst, async {
        redis
            .read_reference_gate(&request.source)
            .await
            .map_err(|e| redis_runtime_error(ReferenceForkRuntimeStage::GateFirst, e))
    })
    .await
    {
        Ok(gate) => gate,
        Err(error) => {
            return ReferenceForkProofAttempt::before_scan(ReferenceForkProofResult::Unresolved(
                error,
            ));
        }
    };
    let gate_first_read_at_ms = match unix_timestamp_ms() {
        Ok(read_at_ms) => read_at_ms,
        Err(error) => {
            return ReferenceForkProofAttempt::before_scan(ReferenceForkProofResult::Unresolved(
                error,
            ));
        }
    };
    let archive_producer = request.expected_producer_instance_id.as_str();
    let asset_first = match read_or_stop(stop, ReferenceForkRuntimeStage::AssetFirst, async {
        redis
            .read_retired_reference_asset(
                &request.source,
                archive_producer,
                request.expected_root_causal_seq,
                &request.observation.asset_id,
            )
            .await
            .map_err(|e| redis_runtime_error(ReferenceForkRuntimeStage::AssetFirst, e))
    })
    .await
    {
        Ok(asset) => asset,
        Err(error) => {
            return ReferenceForkProofAttempt::before_scan(ReferenceForkProofResult::Unresolved(
                error,
            ));
        }
    };
    if let Err(reason) = preflight_reference_fork(ReferenceForkPreflightInput {
        source: &request.source,
        expected_producer_instance_id: archive_producer,
        expected_root_causal_seq: request.expected_root_causal_seq,
        gate_first_read_at_ms,
        gate_freshness_ms: request.gate_freshness_ms,
        gate_first: gate_first.as_ref(),
        asset_first: &asset_first,
        observation: &request.observation,
        convergence: &request.convergence,
    }) {
        return ReferenceForkProofAttempt::before_scan(ReferenceForkProofResult::Verification(
            ReferenceForkVerification::unresolved(reason),
        ));
    }
    let scan_request = request.clone();
    let scan_asset = asset_first.clone();
    let scan_stop = stop.clone();
    // Path/manifest acquisition is synchronous too. Always join it; dropping a blocking
    // JoinHandle does not cancel its underlying work.
    let scan_spec = match tokio::task::spawn_blocking(move || {
        ScanSpec::from_request_cancellable(&scan_request, &scan_asset, scan_stop)
    })
    .await
    {
        Ok(Ok(spec)) => spec,
        result => {
            let error = match result {
                Ok(Err(error)) => error,
                Err(error) => scan_task_error(error),
                Ok(Ok(_)) => unreachable!(),
            };
            return ReferenceForkProofAttempt::before_scan(ReferenceForkProofResult::Unresolved(
                error,
            ));
        }
    };

    let lifecycle_paths = scan_spec.paths.clone();
    let scan_task = tokio::task::spawn_blocking(move || scan_reference_evidence(scan_spec)).await;

    // Complete the second half of the seqlock protocol even when the scanner failed. This keeps
    // operational diagnostics explicit and prevents a failed local read from hiding a failover.
    let asset_second = match read_or_stop(stop, ReferenceForkRuntimeStage::AssetSecond, async {
        redis
            .read_retired_reference_asset(
                &request.source,
                archive_producer,
                request.expected_root_causal_seq,
                &request.observation.asset_id,
            )
            .await
            .map_err(|e| redis_runtime_error(ReferenceForkRuntimeStage::AssetSecond, e))
    })
    .await
    {
        Ok(asset) => asset,
        Err(error) => {
            return ReferenceForkProofAttempt::after_scan(ReferenceForkProofResult::Unresolved(
                error,
            ));
        }
    };
    let gate_second = match read_or_stop(stop, ReferenceForkRuntimeStage::GateSecond, async {
        redis
            .read_reference_gate(&request.source)
            .await
            .map_err(|e| redis_runtime_error(ReferenceForkRuntimeStage::GateSecond, e))
    })
    .await
    {
        Ok(gate) => gate,
        Err(error) => {
            return ReferenceForkProofAttempt::after_scan(ReferenceForkProofResult::Unresolved(
                error,
            ));
        }
    };
    let gate_second_read_at_ms = match unix_timestamp_ms() {
        Ok(read_at_ms) => read_at_ms,
        Err(error) => {
            return ReferenceForkProofAttempt::after_scan(ReferenceForkProofResult::Unresolved(
                error,
            ));
        }
    };
    if let Err(error) = read_or_stop(
        stop,
        ReferenceForkRuntimeStage::RoleSecond,
        require_primary(redis, ReferenceForkRuntimeStage::RoleSecond),
    )
    .await
    {
        return ReferenceForkProofAttempt::after_scan(ReferenceForkProofResult::Unresolved(error));
    }

    let scan = match scan_task {
        Ok(Ok(scan)) => scan,
        Ok(Err(error)) => {
            return ReferenceForkProofAttempt::after_scan(ReferenceForkProofResult::Unresolved(
                error,
            ));
        }
        Err(error) => {
            return ReferenceForkProofAttempt::after_scan(ReferenceForkProofResult::Unresolved(
                runtime_error(
                    ReferenceForkRuntimeStage::FileScan,
                    ReferenceForkRuntimeErrorCode::ScanTaskFailed,
                    error.to_string(),
                ),
            ));
        }
    };
    let verify_stop = stop.clone();
    let result = tokio::task::spawn_blocking(move || {
        check_stop(&verify_stop, ReferenceForkRuntimeStage::Verification)?;
        recheck_epoch(&lifecycle_paths)?;
        let verified_at_ms = unix_timestamp_ms()?;
        let result = verify_reference_fork_cancellable(
            &ReferenceForkVerificationInput {
                source: request.source,
                expected_producer_instance_id: request.expected_producer_instance_id,
                expected_root_causal_seq: request.expected_root_causal_seq,
                gate_first_read_at_ms,
                gate_second_read_at_ms,
                verified_at_ms,
                gate_freshness_ms: request.gate_freshness_ms,
                gate_first,
                asset_first,
                scan,
                asset_second,
                gate_second,
                observation: request.observation,
                convergence: request.convergence,
            },
            &verify_stop,
        );
        if matches!(&result, ReferenceForkVerification::Unresolved { reasons }
            if reasons.contains(&crate::ReconciliationFailureReason::ShutdownRequested))
        {
            return Err(shutdown_error(ReferenceForkRuntimeStage::Verification));
        }
        Ok(result)
    })
    .await;
    ReferenceForkProofAttempt::after_scan(match result {
        Ok(Ok(result)) => ReferenceForkProofResult::Verification(result),
        Ok(Err(error)) => ReferenceForkProofResult::Unresolved(error),
        Err(error) => ReferenceForkProofResult::Unresolved(scan_task_error(error)),
    })
}

fn scan_task_error(error: tokio::task::JoinError) -> ReferenceForkRuntimeError {
    runtime_error(
        ReferenceForkRuntimeStage::FileScan,
        ReferenceForkRuntimeErrorCode::ScanTaskFailed,
        error.to_string(),
    )
}

fn shutdown_error(stage: ReferenceForkRuntimeStage) -> ReferenceForkRuntimeError {
    runtime_error(
        stage,
        ReferenceForkRuntimeErrorCode::ShutdownRequested,
        "explicit validator stop requested; proof acquisition is incomplete",
    )
}

fn check_stop(
    stop: &ProofCancellation,
    stage: ReferenceForkRuntimeStage,
) -> Result<(), ReferenceForkRuntimeError> {
    if stop.is_requested() {
        Err(shutdown_error(stage))
    } else {
        Ok(())
    }
}

async fn read_or_stop<T>(
    stop: &ProofCancellation,
    stage: ReferenceForkRuntimeStage,
    read: impl Future<Output = Result<T, ReferenceForkRuntimeError>>,
) -> Result<T, ReferenceForkRuntimeError> {
    stop.run(read)
        .await
        .unwrap_or_else(|| Err(shutdown_error(stage)))
}

fn unix_timestamp_ms() -> Result<u64, ReferenceForkRuntimeError> {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| u64::try_from(duration.as_millis()).unwrap_or(u64::MAX))
        .map_err(|error| {
            runtime_error(
                ReferenceForkRuntimeStage::Verification,
                ReferenceForkRuntimeErrorCode::ClockInvalid,
                error.to_string(),
            )
        })
}

async fn require_primary<R: ReferenceEvidenceRedisReader + ?Sized>(
    redis: &R,
    stage: ReferenceForkRuntimeStage,
) -> Result<(), ReferenceForkRuntimeError> {
    match redis.read_role().await {
        Ok(RedisServerRole::Primary) => Ok(()),
        Ok(role) => Err(runtime_error(
            stage,
            ReferenceForkRuntimeErrorCode::RedisNotPrimary,
            format!("Redis role was {role:?}"),
        )),
        Err(error) => Err(redis_runtime_error(stage, error)),
    }
}

fn redis_runtime_error(
    stage: ReferenceForkRuntimeStage,
    error: RedisReadError,
) -> ReferenceForkRuntimeError {
    runtime_error(
        stage,
        ReferenceForkRuntimeErrorCode::RedisRead,
        error.to_string(),
    )
}

fn runtime_error(
    stage: ReferenceForkRuntimeStage,
    code: ReferenceForkRuntimeErrorCode,
    detail: impl Into<String>,
) -> ReferenceForkRuntimeError {
    ReferenceForkRuntimeError {
        stage,
        code,
        detail: detail.into(),
    }
}

#[derive(Clone, Debug)]
struct EvidencePaths {
    stop: ProofCancellation,
    raw_base: PathBuf,
    raw_index: PathBuf,
    journal: PathBuf,
    closed_files: Option<BTreeMap<PathBuf, ClosedEpochFileExpectation>>,
    epoch: Option<EpochBinding>,
}

#[derive(Clone, Debug)]
struct EpochBinding {
    start_path: PathBuf,
    close_path: PathBuf,
    start_device: u64,
    start_inode: u64,
    start_sha256: String,
    closed_sha256: Option<String>,
    closed_identity: Option<(u64, u64)>,
}

#[derive(Clone, Debug)]
struct ClosedEpochFileExpectation {
    bytes: u64,
    sha256: String,
    fingerprint: ClosedFileFingerprint,
}

/// Private scan fence. Closed evidence may not change even outside the replay range.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct ClosedFileFingerprint {
    device: u64,
    inode: u64,
    len: u64,
    change_times: [i64; 4],
}

impl ClosedFileFingerprint {
    fn capture(metadata: &Metadata) -> Result<Self, ReferenceForkRuntimeError> {
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            Ok(Self {
                device: metadata.dev(),
                inode: metadata.ino(),
                len: metadata.len(),
                change_times: [
                    metadata.mtime(),
                    metadata.mtime_nsec(),
                    metadata.ctime(),
                    metadata.ctime_nsec(),
                ],
            })
        }
        #[cfg(not(unix))]
        {
            let _ = metadata;
            Err(runtime_error(
                ReferenceForkRuntimeStage::FileScan,
                ReferenceForkRuntimeErrorCode::FileRead,
                "closed evidence requires Unix mtime/ctime fences",
            ))
        }
    }

    fn check(&self, metadata: &Metadata, path: &Path) -> Result<(), ReferenceForkRuntimeError> {
        if Self::capture(metadata)? != *self {
            return Err(runtime_error(
                ReferenceForkRuntimeStage::FileScan,
                ReferenceForkRuntimeErrorCode::FilePrefixChanged,
                format!(
                    "closed evidence changed during proof acquisition: {}",
                    path.display()
                ),
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Debug)]
struct ScanSpec {
    paths: EvidencePaths,
    run_id: String,
    raw_gap_epoch: u64,
    raw_checkpoint: u64,
    journal_checkpoint: u64,
    raw_scan_from: u64,
    max_raw_id: u64,
    root_causal_seq: u64,
    tail_causal_seq: u64,
    retain_target_journal_through: u64,
    asset_id: String,
    condition_id: String,
    max_scan_bytes: u64,
}

impl ScanSpec {
    fn from_request_cancellable(
        request: &ReferenceForkProofRequest,
        asset: &ReferenceAssetRead,
        stop: ProofCancellation,
    ) -> Result<Self, ReferenceForkRuntimeError> {
        check_stop(&stop, ReferenceForkRuntimeStage::PathValidation)?;
        validate_source(&request.source)?;
        if request.max_scan_bytes == 0 {
            return Err(runtime_error(
                ReferenceForkRuntimeStage::PathValidation,
                ReferenceForkRuntimeErrorCode::ScanLimitExceeded,
                "max_scan_bytes must be greater than zero",
            ));
        }
        let authority = proof_evidence(asset).map_err(|_| missing_lineage())?;
        let evidence = authority.as_ref();
        let paths =
            evidence_paths_for_document(&request.evidence_root, &request.source, evidence, stop)?;
        validate_redis_paths(evidence, &paths)?;
        let lineage = &evidence.lineage;
        let raw_start = lineage
            .replay_dependency
            .as_ref()
            .and_then(|v| v.min_raw_record_id)
            .or(lineage.root_raw_record_id)
            .ok_or_else(missing_lineage)?;
        let replay_start = lineage
            .replay_dependency
            .as_ref()
            .map(|v| v.origin_causal_seq)
            .or(lineage.root_causal_seq)
            .ok_or_else(missing_lineage)?;
        let max_raw_id = lineage.max_raw_record_id.ok_or_else(missing_lineage)?;
        let root_causal_seq = lineage.root_causal_seq.ok_or_else(missing_lineage)?;
        let tail_causal_seq = lineage.tail_causal_seq.ok_or_else(missing_lineage)?;
        if raw_start == 0
            || replay_start == 0
            || max_raw_id < raw_start
            || root_causal_seq == 0
            || tail_causal_seq < root_causal_seq
            || evidence.journal.raw.persisted_record_id < max_raw_id
            || evidence.journal.persisted_causal_seq < tail_causal_seq
        {
            return Err(runtime_error(
                ReferenceForkRuntimeStage::PathValidation,
                ReferenceForkRuntimeErrorCode::InvalidSequence,
                "A1 contained invalid lineage or persisted checkpoints",
            ));
        }
        Ok(Self {
            paths,
            run_id: evidence.producer_instance_id.clone(),
            raw_gap_epoch: evidence.journal.raw.gap_epoch,
            raw_checkpoint: evidence.journal.raw.persisted_record_id,
            journal_checkpoint: evidence.journal.persisted_causal_seq,
            raw_scan_from: raw_start,
            max_raw_id,
            root_causal_seq: replay_start,
            tail_causal_seq,
            retain_target_journal_through: if asset.closed_prefix.is_some() {
                evidence.journal.persisted_causal_seq
            } else {
                tail_causal_seq
            },
            asset_id: request.observation.asset_id.clone(),
            condition_id: request.observation.condition_id.clone(),
            max_scan_bytes: request.max_scan_bytes,
        })
    }
}

fn missing_lineage() -> ReferenceForkRuntimeError {
    runtime_error(
        ReferenceForkRuntimeStage::PathValidation,
        ReferenceForkRuntimeErrorCode::MissingEvidence,
        "A1 omitted a complete lineage boundary",
    )
}

fn validate_source(source: &str) -> Result<(), ReferenceForkRuntimeError> {
    if source.is_empty()
        || source.len() > 64
        || !source
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
    {
        return Err(runtime_error(
            ReferenceForkRuntimeStage::PathValidation,
            ReferenceForkRuntimeErrorCode::InvalidSource,
            "source must contain only 1-64 ASCII alphanumeric, '-' or '_' bytes",
        ));
    }
    Ok(())
}

#[cfg(test)]
fn evidence_paths(root: &Path, source: &str) -> Result<EvidencePaths, ReferenceForkRuntimeError> {
    validate_evidence_root(root)?;
    Ok(legacy_evidence_paths(root, source))
}

fn validate_evidence_root(root: &Path) -> Result<(), ReferenceForkRuntimeError> {
    if !root.is_absolute()
        || root
            .components()
            .any(|component| matches!(component, Component::CurDir | Component::ParentDir))
    {
        return Err(runtime_error(
            ReferenceForkRuntimeStage::PathValidation,
            ReferenceForkRuntimeErrorCode::InvalidEvidenceRoot,
            "evidence root must be an absolute normalized path",
        ));
    }
    reject_symlink_components(root)?;
    let canonical = root.canonicalize().map_err(|error| {
        path_runtime_error(
            ReferenceForkRuntimeErrorCode::InvalidEvidenceRoot,
            root,
            error,
        )
    })?;
    if canonical != root {
        return Err(runtime_error(
            ReferenceForkRuntimeStage::PathValidation,
            ReferenceForkRuntimeErrorCode::InvalidEvidenceRoot,
            format!("evidence root is not canonical: {}", root.display()),
        ));
    }
    let metadata = std::fs::metadata(root).map_err(|error| {
        path_runtime_error(
            ReferenceForkRuntimeErrorCode::InvalidEvidenceRoot,
            root,
            error,
        )
    })?;
    if !metadata.is_dir() {
        return Err(runtime_error(
            ReferenceForkRuntimeStage::PathValidation,
            ReferenceForkRuntimeErrorCode::InvalidEvidenceRoot,
            format!("evidence root is not a directory: {}", root.display()),
        ));
    }
    Ok(())
}

fn legacy_evidence_paths(root: &Path, source: &str) -> EvidencePaths {
    EvidencePaths {
        stop: ProofCancellation::default(),
        raw_base: root.join(format!("{source}.jsonl")),
        raw_index: root.join(format!("{source}.jsonl.index.jsonl")),
        journal: root.join(format!("{source}.reference-journal-v1.jsonl")),
        closed_files: None,
        epoch: None,
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct EpochStartedManifest {
    schema_version: u8,
    kind: String,
    source: String,
    epoch: u64,
    run_id: String,
    started_at_ms: u64,
    epoch_dir: String,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum ClosedEpochFileKind {
    RawSegment,
    RawIndex,
    ReferenceJournal,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ClosedEpochFileManifest {
    kind: ClosedEpochFileKind,
    relative_path: String,
    segment: Option<u64>,
    bytes: u64,
    sha256: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct EpochClosedManifest {
    schema_version: u8,
    kind: String,
    source: String,
    epoch: u64,
    run_id: String,
    started_at_ms: u64,
    closed_at_ms: u64,
    epoch_dir: String,
    total_bytes: u64,
    files: Vec<ClosedEpochFileManifest>,
}

fn evidence_paths_for_document(
    root: &Path,
    source: &str,
    evidence: &ReferenceEvidenceDocument,
    stop: ProofCancellation,
) -> Result<EvidencePaths, ReferenceForkRuntimeError> {
    evidence_paths_for_hint_cancellable(
        root,
        source,
        &evidence.producer_instance_id,
        &evidence.journal.raw.base_path,
        stop,
    )
}

#[cfg(test)]
fn evidence_paths_for_hint(
    root: &Path,
    source: &str,
    run_id: &str,
    raw_path: &Path,
) -> Result<EvidencePaths, ReferenceForkRuntimeError> {
    evidence_paths_for_hint_cancellable(
        root,
        source,
        run_id,
        raw_path,
        ProofCancellation::default(),
    )
}

fn evidence_paths_for_hint_cancellable(
    root: &Path,
    source: &str,
    run_id: &str,
    raw_path: &Path,
    stop: ProofCancellation,
) -> Result<EvidencePaths, ReferenceForkRuntimeError> {
    validate_evidence_root(root)?;
    let mut legacy = legacy_evidence_paths(root, source);
    legacy.stop = stop.clone();
    if raw_path == legacy.raw_base {
        return Ok(legacy);
    }
    if run_id.is_empty()
        || run_id.len() > 128
        || !run_id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
    {
        return Err(runtime_error(
            ReferenceForkRuntimeStage::PathValidation,
            ReferenceForkRuntimeErrorCode::EvidencePathMismatch,
            "producer_instance_id cannot name an allowlisted epoch",
        ));
    }
    let directory_name = raw_path
        .parent()
        .and_then(Path::file_name)
        .and_then(|name| name.to_str())
        .ok_or_else(|| {
            runtime_error(
                ReferenceForkRuntimeStage::PathValidation,
                ReferenceForkRuntimeErrorCode::EvidencePathMismatch,
                "raw evidence path omitted an epoch directory",
            )
        })?;
    let epoch_text = directory_name
        .strip_prefix("epoch-")
        .and_then(|suffix| suffix.strip_suffix(&format!("-{run_id}")))
        .filter(|value| value.len() == 20 && value.bytes().all(|byte| byte.is_ascii_digit()))
        .ok_or_else(|| {
            runtime_error(
                ReferenceForkRuntimeStage::PathValidation,
                ReferenceForkRuntimeErrorCode::EvidencePathMismatch,
                "raw evidence path did not use the producer epoch name",
            )
        })?;
    let epoch = epoch_text.parse::<u64>().map_err(|error| {
        runtime_error(
            ReferenceForkRuntimeStage::PathValidation,
            ReferenceForkRuntimeErrorCode::EvidencePathMismatch,
            format!("epoch number was invalid: {error}"),
        )
    })?;
    if epoch == 0 {
        return Err(runtime_error(
            ReferenceForkRuntimeStage::PathValidation,
            ReferenceForkRuntimeErrorCode::EvidencePathMismatch,
            "epoch number must be greater than zero",
        ));
    }
    let source_root = root.join(".pm-recording-v1").join(source);
    let epoch_dir = source_root.join("epochs").join(directory_name);
    let mut paths = EvidencePaths {
        stop: stop.clone(),
        raw_base: epoch_dir.join(format!("{source}.jsonl")),
        raw_index: epoch_dir.join(format!("{source}.jsonl.index.jsonl")),
        journal: epoch_dir.join(format!("{source}.reference-journal-v1.jsonl")),
        closed_files: None,
        epoch: None,
    };
    if raw_path != paths.raw_base {
        return Err(runtime_error(
            ReferenceForkRuntimeStage::PathValidation,
            ReferenceForkRuntimeErrorCode::EvidencePathMismatch,
            format!(
                "raw base Redis hint did not exactly match allowlisted epoch path {}",
                paths.raw_base.display()
            ),
        ));
    }
    reject_symlink_components(&epoch_dir)?;
    let start_path = source_root
        .join("manifests")
        .join(format!("epoch-{epoch:020}.started.json"));
    let (bytes, start_file) = read_path_validated_file(&start_path, &source_root, &stop)?;
    let start_sha256 = format!("{:x}", Sha256::digest(&bytes));
    let start_metadata = start_file
        .metadata()
        .map_err(|error| file_error(&start_path, error))?;
    let started: EpochStartedManifest = serde_json::from_slice(&bytes).map_err(|error| {
        runtime_error(
            ReferenceForkRuntimeStage::PathValidation,
            ReferenceForkRuntimeErrorCode::InvalidRecording,
            format!("epoch start manifest decode failed: {error}"),
        )
    })?;
    if started.schema_version != 1
        || started.kind != "epoch_started"
        || started.source != source
        || started.epoch != epoch
        || started.run_id != run_id
        || started.started_at_ms == 0
        || started.epoch_dir != format!("epochs/{directory_name}")
    {
        return Err(runtime_error(
            ReferenceForkRuntimeStage::PathValidation,
            ReferenceForkRuntimeErrorCode::InvalidRecording,
            "epoch start manifest did not match Redis evidence identity",
        ));
    }
    let close_path = source_root
        .join("manifests")
        .join(format!("epoch-{epoch:020}.closed.json"));
    let mut closed_sha256 = None;
    let mut closed_identity = None;
    match std::fs::symlink_metadata(&close_path) {
        Ok(_) => {
            let (bytes, close_file) = read_path_validated_file(&close_path, &source_root, &stop)?;
            closed_sha256 = Some(format!("{:x}", Sha256::digest(&bytes)));
            let metadata = close_file
                .metadata()
                .map_err(|e| file_error(&close_path, e))?;
            closed_identity = Some((metadata_device(&metadata), metadata_inode(&metadata)));
            let closed: EpochClosedManifest = serde_json::from_slice(&bytes).map_err(|error| {
                runtime_error(
                    ReferenceForkRuntimeStage::PathValidation,
                    ReferenceForkRuntimeErrorCode::InvalidRecording,
                    format!("epoch close manifest decode failed: {error}"),
                )
            })?;
            paths.closed_files = Some(validate_closed_epoch_manifest(
                &closed, &started, &paths, &epoch_dir,
            )?);
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            require_active_epoch_lease(&start_file, &start_path)?;
        }
        Err(error) => {
            return Err(path_runtime_error(
                ReferenceForkRuntimeErrorCode::FileRead,
                &close_path,
                error,
            ));
        }
    }
    paths.epoch = Some(EpochBinding {
        start_path,
        close_path,
        start_device: metadata_device(&start_metadata),
        start_inode: metadata_inode(&start_metadata),
        start_sha256,
        closed_sha256,
        closed_identity,
    });
    Ok(paths)
}

fn recheck_epoch(paths: &EvidencePaths) -> Result<(), ReferenceForkRuntimeError> {
    check_stop(&paths.stop, ReferenceForkRuntimeStage::PathValidation)?;
    if let Some(files) = &paths.closed_files {
        for (path, expected) in files {
            check_stop(&paths.stop, ReferenceForkRuntimeStage::PathValidation)?;
            let (_, metadata) = open_evidence_file(path)?;
            expected.fingerprint.check(&metadata, path)?;
        }
    }
    let Some(epoch) = &paths.epoch else {
        return Ok(());
    };
    reject_symlink_components(&paths.raw_base)?;
    let root = epoch
        .start_path
        .parent()
        .and_then(Path::parent)
        .ok_or_else(|| recording_error(&epoch.start_path, "epoch manifest root was absent"))?;
    let (bytes, lease) = read_path_validated_file(&epoch.start_path, root, &paths.stop)?;
    let metadata = lease
        .metadata()
        .map_err(|error| file_error(&epoch.start_path, error))?;
    let changed = || {
        runtime_error(
            ReferenceForkRuntimeStage::FileScan,
            ReferenceForkRuntimeErrorCode::FilePrefixChanged,
            "epoch lifecycle or manifest identity changed during scan",
        )
    };
    if metadata_device(&metadata) != epoch.start_device
        || metadata_inode(&metadata) != epoch.start_inode
        || format!("{:x}", Sha256::digest(&bytes)) != epoch.start_sha256
    {
        return Err(changed());
    }
    match (
        &epoch.closed_sha256,
        std::fs::symlink_metadata(&epoch.close_path),
    ) {
        (Some(expected), Ok(_)) => {
            let (bytes, file) = read_path_validated_file(&epoch.close_path, root, &paths.stop)?;
            let metadata = file
                .metadata()
                .map_err(|e| file_error(&epoch.close_path, e))?;
            if format!("{:x}", Sha256::digest(&bytes)) != *expected
                || epoch.closed_identity
                    != Some((metadata_device(&metadata), metadata_inode(&metadata)))
            {
                return Err(changed());
            }
        }
        (None, Err(error)) if error.kind() == io::ErrorKind::NotFound => {
            require_active_epoch_lease(&lease, &epoch.start_path)?;
        }
        _ => return Err(changed()),
    }
    Ok(())
}

fn read_path_validated_file(
    path: &Path,
    root: &Path,
    stop: &ProofCancellation,
) -> Result<(Vec<u8>, File), ReferenceForkRuntimeError> {
    validate_evidence_file(path, root)?;
    let path_before = std::fs::symlink_metadata(path).map_err(|error| {
        path_runtime_error(ReferenceForkRuntimeErrorCode::FileRead, path, error)
    })?;
    let mut file = File::open(path).map_err(|error| {
        path_runtime_error(ReferenceForkRuntimeErrorCode::FileRead, path, error)
    })?;
    let opened_before = file.metadata().map_err(|error| {
        path_runtime_error(ReferenceForkRuntimeErrorCode::FileRead, path, error)
    })?;
    if !same_file_identity(&path_before, &opened_before) {
        return Err(runtime_error(
            ReferenceForkRuntimeStage::PathValidation,
            ReferenceForkRuntimeErrorCode::UnsafeEvidencePath,
            format!("manifest path changed while opening: {}", path.display()),
        ));
    }
    let mut bytes = Vec::new();
    let mut chunk = [0; 64 * 1024];
    loop {
        check_stop(stop, ReferenceForkRuntimeStage::PathValidation)?;
        let count = file.read(&mut chunk).map_err(|error| {
            path_runtime_error(ReferenceForkRuntimeErrorCode::FileRead, path, error)
        })?;
        if count == 0 {
            break;
        }
        bytes.extend_from_slice(&chunk[..count]);
    }
    let path_after = std::fs::symlink_metadata(path).map_err(|error| {
        path_runtime_error(ReferenceForkRuntimeErrorCode::FileRead, path, error)
    })?;
    let opened_after = file.metadata().map_err(|error| {
        path_runtime_error(ReferenceForkRuntimeErrorCode::FileRead, path, error)
    })?;
    if !same_file_identity(&path_before, &path_after)
        || !same_file_identity(&opened_before, &opened_after)
        || opened_after.len() != u64::try_from(bytes.len()).unwrap_or(u64::MAX)
    {
        return Err(runtime_error(
            ReferenceForkRuntimeStage::PathValidation,
            ReferenceForkRuntimeErrorCode::InvalidRecording,
            format!("manifest changed while reading: {}", path.display()),
        ));
    }
    Ok((bytes, file))
}

fn validate_closed_epoch_manifest(
    closed: &EpochClosedManifest,
    started: &EpochStartedManifest,
    paths: &EvidencePaths,
    epoch_dir: &Path,
) -> Result<BTreeMap<PathBuf, ClosedEpochFileExpectation>, ReferenceForkRuntimeError> {
    if closed.schema_version != 1
        || closed.kind != "epoch_closed"
        || closed.source != started.source
        || closed.epoch != started.epoch
        || closed.run_id != started.run_id
        || closed.started_at_ms != started.started_at_ms
        || closed.closed_at_ms < closed.started_at_ms
        || closed.epoch_dir != started.epoch_dir
        || closed.files.is_empty()
    {
        return Err(invalid_closed_manifest(
            "epoch close manifest did not match its start manifest",
        ));
    }

    let mut total_bytes = 0_u64;
    let mut expectations = BTreeMap::new();
    let mut raw_segments = BTreeSet::new();
    let mut saw_index = false;
    let mut saw_journal = false;
    for file in &closed.files {
        check_stop(&paths.stop, ReferenceForkRuntimeStage::PathValidation)?;
        if !valid_sha256(&file.sha256) || !safe_relative_file_name(&file.relative_path) {
            return Err(invalid_closed_manifest(
                "epoch close manifest contained an invalid file binding",
            ));
        }
        total_bytes = total_bytes
            .checked_add(file.bytes)
            .ok_or_else(|| invalid_closed_manifest("epoch close manifest byte total overflowed"))?;
        let expected_path = match file.kind {
            ClosedEpochFileKind::RawSegment => {
                let segment = file.segment.ok_or_else(|| {
                    invalid_closed_manifest("raw segment binding omitted its segment")
                })?;
                if segment > 999_999 {
                    return Err(invalid_closed_manifest(
                        "raw segment binding exceeded the six-digit file namespace",
                    ));
                }
                if !raw_segments.insert(segment) {
                    return Err(invalid_closed_manifest(
                        "epoch close manifest duplicated a raw segment",
                    ));
                }
                raw_segment_path(&paths.raw_base, segment)?
            }
            ClosedEpochFileKind::RawIndex => {
                if file.segment.is_some() || saw_index {
                    return Err(invalid_closed_manifest(
                        "epoch close manifest duplicated or mis-tagged its raw index",
                    ));
                }
                saw_index = true;
                paths.raw_index.clone()
            }
            ClosedEpochFileKind::ReferenceJournal => {
                if file.segment.is_some() || saw_journal {
                    return Err(invalid_closed_manifest(
                        "epoch close manifest duplicated or mis-tagged its reference journal",
                    ));
                }
                saw_journal = true;
                paths.journal.clone()
            }
        };
        let (_, metadata) = open_evidence_file(&expected_path)?;
        let fingerprint = ClosedFileFingerprint::capture(&metadata)?;
        if expected_path.parent() != Some(epoch_dir)
            || expected_path.file_name().and_then(|name| name.to_str())
                != Some(file.relative_path.as_str())
            || expectations
                .insert(
                    expected_path,
                    ClosedEpochFileExpectation {
                        bytes: file.bytes,
                        sha256: file.sha256.clone(),
                        fingerprint,
                    },
                )
                .is_some()
        {
            return Err(invalid_closed_manifest(
                "epoch close manifest file name did not match its role",
            ));
        }
    }
    if !saw_index || !saw_journal || raw_segments.is_empty() {
        return Err(invalid_closed_manifest(
            "closed epoch omitted raw, index, or journal evidence",
        ));
    }
    for (expected, actual) in (0_u64..).zip(raw_segments.iter().copied()) {
        if expected != actual {
            return Err(invalid_closed_manifest(
                "epoch close manifest raw segment sequence had a gap",
            ));
        }
    }
    if total_bytes != closed.total_bytes {
        return Err(invalid_closed_manifest(
            "epoch close manifest byte total did not match its files",
        ));
    }
    Ok(expectations)
}

fn invalid_closed_manifest(detail: impl Into<String>) -> ReferenceForkRuntimeError {
    runtime_error(
        ReferenceForkRuntimeStage::PathValidation,
        ReferenceForkRuntimeErrorCode::InvalidRecording,
        detail,
    )
}

fn valid_sha256(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

fn safe_relative_file_name(relative: &str) -> bool {
    let mut components = Path::new(relative).components();
    matches!(components.next(), Some(Component::Normal(_))) && components.next().is_none()
}

fn require_active_epoch_lease(file: &File, path: &Path) -> Result<(), ReferenceForkRuntimeError> {
    let opened = file.metadata().map_err(|error| {
        path_runtime_error(ReferenceForkRuntimeErrorCode::FileRead, path, error)
    })?;
    let path_before = std::fs::symlink_metadata(path).map_err(|error| {
        path_runtime_error(ReferenceForkRuntimeErrorCode::FileRead, path, error)
    })?;
    if path_before.file_type().is_symlink()
        || !path_before.is_file()
        || !same_file_identity(&opened, &path_before)
    {
        return Err(runtime_error(
            ReferenceForkRuntimeStage::PathValidation,
            ReferenceForkRuntimeErrorCode::UnsafeEvidencePath,
            format!(
                "epoch lease path changed before lock check: {}",
                path.display()
            ),
        ));
    }
    match try_lock_manifest_shared(file)
        .map_err(|error| path_runtime_error(ReferenceForkRuntimeErrorCode::FileRead, path, error))?
    {
        false => {
            let path_after = std::fs::symlink_metadata(path).map_err(|error| {
                path_runtime_error(ReferenceForkRuntimeErrorCode::FileRead, path, error)
            })?;
            let opened_after = file.metadata().map_err(|error| {
                path_runtime_error(ReferenceForkRuntimeErrorCode::FileRead, path, error)
            })?;
            if path_after.file_type().is_symlink()
                || !path_after.is_file()
                || !same_file_identity(&opened, &opened_after)
                || !same_file_identity(&opened, &path_after)
            {
                return Err(runtime_error(
                    ReferenceForkRuntimeStage::PathValidation,
                    ReferenceForkRuntimeErrorCode::UnsafeEvidencePath,
                    format!(
                        "epoch lease path changed during lock check: {}",
                        path.display()
                    ),
                ));
            }
            Ok(())
        }
        true => {
            unlock_manifest(file).map_err(|error| {
                path_runtime_error(ReferenceForkRuntimeErrorCode::FileRead, path, error)
            })?;
            Err(runtime_error(
                ReferenceForkRuntimeStage::PathValidation,
                ReferenceForkRuntimeErrorCode::InvalidRecording,
                format!(
                    "start-only epoch had no active producer lease: {}",
                    path.display()
                ),
            ))
        }
    }
}

#[cfg(unix)]
fn try_lock_manifest_shared(file: &File) -> io::Result<bool> {
    match file.try_lock_shared() {
        Ok(()) => Ok(true),
        Err(std::fs::TryLockError::WouldBlock) => Ok(false),
        Err(std::fs::TryLockError::Error(error)) => Err(error),
    }
}

#[cfg(not(unix))]
fn try_lock_manifest_shared(_file: &File) -> io::Result<bool> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "recording epoch leases require Unix file locks",
    ))
}

#[cfg(unix)]
fn unlock_manifest(file: &File) -> io::Result<()> {
    file.unlock()
}

#[cfg(not(unix))]
fn unlock_manifest(_file: &File) -> io::Result<()> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "recording epoch leases require Unix file locks",
    ))
}

fn reject_symlink_components(path: &Path) -> Result<(), ReferenceForkRuntimeError> {
    let mut current = PathBuf::new();
    for component in path.components() {
        current.push(component.as_os_str());
        if matches!(component, Component::RootDir | Component::Prefix(_)) {
            continue;
        }
        let metadata = std::fs::symlink_metadata(&current).map_err(|error| {
            path_runtime_error(
                ReferenceForkRuntimeErrorCode::InvalidEvidenceRoot,
                &current,
                error,
            )
        })?;
        if metadata.file_type().is_symlink() {
            return Err(runtime_error(
                ReferenceForkRuntimeStage::PathValidation,
                ReferenceForkRuntimeErrorCode::UnsafeEvidencePath,
                format!("symlink component rejected: {}", current.display()),
            ));
        }
    }
    Ok(())
}

fn validate_redis_paths(
    evidence: &ReferenceEvidenceDocument,
    paths: &EvidencePaths,
) -> Result<(), ReferenceForkRuntimeError> {
    let checkpoint = &evidence.journal;
    let actual = [
        (&checkpoint.raw.base_path, &paths.raw_base, "raw base"),
        (&checkpoint.raw.index_path, &paths.raw_index, "raw index"),
        (&checkpoint.path, &paths.journal, "reference journal"),
    ];
    for (redis_path, expected, label) in actual {
        if !redis_path.is_absolute() || redis_path != expected {
            return Err(runtime_error(
                ReferenceForkRuntimeStage::PathValidation,
                ReferenceForkRuntimeErrorCode::EvidencePathMismatch,
                format!(
                    "{label} Redis hint did not exactly match allowlisted path {}",
                    expected.display()
                ),
            ));
        }
    }
    Ok(())
}

fn path_runtime_error(
    code: ReferenceForkRuntimeErrorCode,
    path: &Path,
    error: io::Error,
) -> ReferenceForkRuntimeError {
    runtime_error(
        ReferenceForkRuntimeStage::PathValidation,
        code,
        format!("{}: {error}", path.display()),
    )
}

#[derive(Debug)]
struct ScanBudget {
    stop: ProofCancellation,
    remaining: u64,
    acquisition_bytes: u64,
    stability_bytes: u64,
    stability: bool,
}

impl ScanBudget {
    fn new(limit: u64) -> Self {
        Self {
            stop: ProofCancellation::default(),
            remaining: limit,
            acquisition_bytes: 0,
            stability_bytes: 0,
            stability: false,
        }
    }

    fn charge(&mut self, bytes: usize) -> Result<(), ReferenceForkRuntimeError> {
        check_stop(&self.stop, ReferenceForkRuntimeStage::FileScan)?;
        let bytes = u64::try_from(bytes).unwrap_or(u64::MAX);
        if bytes > self.remaining {
            return Err(runtime_error(
                ReferenceForkRuntimeStage::FileScan,
                ReferenceForkRuntimeErrorCode::ScanLimitExceeded,
                "evidence scan exceeded max_scan_bytes",
            ));
        }
        self.remaining -= bytes;
        if self.stability {
            self.stability_bytes += bytes;
        } else {
            self.acquisition_bytes += bytes;
        }
        Ok(())
    }
}

#[derive(Debug)]
struct RangeCapture {
    must_end_at_eof: bool,
    closed_fingerprint: Option<ClosedFileFingerprint>,
    range_start: u64,
    raw_start_line: u64,
    path: PathBuf,
    first_device: u64,
    first_inode: u64,
    first_file_len: u64,
    range_end_exclusive: u64,
    range_records: u64,
    first_range_sha256: String,
}

#[derive(Debug)]
struct ClosedFileScan {
    expected: ClosedEpochFileExpectation,
    hasher: Sha256,
    bytes: u64,
    last_byte: Option<u8>,
}

impl ClosedFileScan {
    fn new(expected: ClosedEpochFileExpectation) -> Self {
        Self {
            expected,
            hasher: Sha256::new(),
            bytes: 0,
            last_byte: None,
        }
    }

    fn update(&mut self, path: &Path, bytes: &[u8]) -> Result<(), ReferenceForkRuntimeError> {
        self.bytes = self
            .bytes
            .checked_add(u64::try_from(bytes.len()).unwrap_or(u64::MAX))
            .ok_or_else(|| recording_error(path, "closed evidence byte count overflowed"))?;
        self.hasher.update(bytes);
        self.last_byte = bytes.last().copied().or(self.last_byte);
        Ok(())
    }

    fn finish(
        mut self,
        reader: &mut BufReader<File>,
        budget: &mut ScanBudget,
        path: &Path,
        opened_before: &Metadata,
    ) -> Result<(), ReferenceForkRuntimeError> {
        self.expected.fingerprint.check(opened_before, path)?;
        loop {
            budget.charge(0)?;
            let available = reader.fill_buf().map_err(|error| file_error(path, error))?;
            if available.is_empty() {
                break;
            }
            let take = available.len();
            budget.charge(take)?;
            self.update(path, available)?;
            reader.consume(take);
        }
        let opened_after = reader
            .get_ref()
            .metadata()
            .map_err(|error| file_error(path, error))?;
        let path_after =
            std::fs::symlink_metadata(path).map_err(|error| file_error(path, error))?;
        self.expected.fingerprint.check(&opened_after, path)?;
        self.expected.fingerprint.check(&path_after, path)?;
        if path_after.file_type().is_symlink()
            || !path_after.is_file()
            || !same_file_identity(opened_before, &opened_after)
            || !same_file_identity(opened_before, &path_after)
        {
            return Err(runtime_error(
                ReferenceForkRuntimeStage::FileScan,
                ReferenceForkRuntimeErrorCode::FilePrefixChanged,
                format!(
                    "closed evidence path or open file identity changed: {}",
                    path.display()
                ),
            ));
        }
        if self.bytes != self.expected.bytes
            || opened_after.len() != self.expected.bytes
            || (self.bytes > 0 && self.last_byte != Some(b'\n'))
        {
            return Err(recording_error(
                path,
                "closed evidence byte length or JSONL termination did not match its manifest",
            ));
        }
        let sha256 = format!("{:x}", self.hasher.finalize());
        if sha256 != self.expected.sha256 {
            return Err(recording_error(
                path,
                "closed evidence SHA-256 did not match its manifest",
            ));
        }
        Ok(())
    }
}

fn closed_file_scan(
    spec: &ScanSpec,
    path: &Path,
    opened_before: &Metadata,
) -> Result<Option<ClosedFileScan>, ReferenceForkRuntimeError> {
    let Some(files) = &spec.paths.closed_files else {
        return Ok(None);
    };
    let expected = files.get(path).cloned().ok_or_else(|| {
        recording_error(
            path,
            "closed epoch manifest omitted evidence required by the proof",
        )
    })?;
    expected.fingerprint.check(opened_before, path)?;
    Ok(Some(ClosedFileScan::new(expected)))
}

#[derive(Debug)]
struct JournalScan {
    prefix: RangeCapture,
    retained: Vec<ReferenceJournalRecord>,
    referenced_raw_ids: BTreeSet<u64>,
}

fn scan_reference_evidence(
    spec: ScanSpec,
) -> Result<ReferenceEvidenceScan, ReferenceForkRuntimeError> {
    scan_reference_evidence_measured(spec).map(|(scan, _)| scan)
}

fn scan_reference_evidence_measured(
    mut spec: ScanSpec,
) -> Result<(ReferenceEvidenceScan, ScanBudget), ReferenceForkRuntimeError> {
    recheck_epoch(&spec.paths)?;
    validate_evidence_file(&spec.paths.raw_index, &spec.evidence_root())?;
    validate_evidence_file(&spec.paths.journal, &spec.evidence_root())?;
    let mut budget = ScanBudget::new(spec.max_scan_bytes);
    budget.stop = spec.paths.stop.clone();
    budget.charge(0)?;
    let journal = scan_journal(&spec, &mut budget)?;
    if spec.retain_target_journal_through > spec.tail_causal_seq {
        spec.raw_scan_from = journal
            .referenced_raw_ids
            .first()
            .copied()
            .unwrap_or(spec.raw_scan_from)
            .min(spec.raw_scan_from);
    }
    let index_and_raw = scan_index_and_raw(&spec, &journal.referenced_raw_ids, &mut budget)?;

    budget.stability = true;
    let raw_index_range = stabilize_range(index_and_raw.index_prefix, &mut budget)?;
    let journal_range = stabilize_range(journal.prefix, &mut budget)?;
    let mut raw_segment_ranges = BTreeMap::new();
    for (segment, capture) in index_and_raw.raw.prefixes {
        raw_segment_ranges.insert(segment, stabilize_range(capture, &mut budget)?);
    }

    recheck_epoch(&spec.paths)?;
    Ok((
        ReferenceEvidenceScan {
            epoch_scoped: spec.paths.epoch.is_some(),
            raw_index_range,
            journal_range,
            raw_segment_ranges,
            raw_index_coverage: SequentialScanCoverage {
                schema_version: EVIDENCE_SCHEMA_VERSION,
                run_id: spec.run_id.clone(),
                scanned_from: if spec.paths.epoch.is_some() {
                    spec.raw_scan_from
                } else {
                    1
                },
                scanned_through: spec.raw_checkpoint,
                sequence_complete: true,
                retained_mapping_records: u64::try_from(index_and_raw.raw.index.len())
                    .unwrap_or(u64::MAX),
                retained_target_records: u64::try_from(index_and_raw.raw.target_events.len())
                    .unwrap_or(u64::MAX),
            },
            journal_coverage: SequentialScanCoverage {
                schema_version: EVIDENCE_SCHEMA_VERSION,
                run_id: spec.run_id.clone(),
                scanned_from: if spec.paths.epoch.is_some() {
                    spec.root_causal_seq
                } else {
                    1
                },
                scanned_through: spec.journal_checkpoint,
                sequence_complete: true,
                retained_mapping_records: 0,
                retained_target_records: u64::try_from(journal.retained.len()).unwrap_or(u64::MAX),
            },
            raw_index: index_and_raw.raw.index,
            raw_records: index_and_raw.raw.records,
            target_raw_events: index_and_raw.raw.target_events,
            journal: journal.retained,
        },
        budget,
    ))
}

impl ScanSpec {
    fn evidence_root(&self) -> PathBuf {
        self.paths
            .raw_base
            .parent()
            .expect("derived evidence path has a parent")
            .to_path_buf()
    }
}

fn validate_evidence_file(path: &Path, root: &Path) -> Result<(), ReferenceForkRuntimeError> {
    let metadata = std::fs::symlink_metadata(path).map_err(|error| {
        path_runtime_error(ReferenceForkRuntimeErrorCode::FileRead, path, error)
    })?;
    if metadata.file_type().is_symlink() || !metadata.is_file() {
        return Err(runtime_error(
            ReferenceForkRuntimeStage::PathValidation,
            ReferenceForkRuntimeErrorCode::UnsafeEvidencePath,
            format!(
                "evidence file must be a regular non-symlink: {}",
                path.display()
            ),
        ));
    }
    let canonical = path.canonicalize().map_err(|error| {
        path_runtime_error(ReferenceForkRuntimeErrorCode::FileRead, path, error)
    })?;
    if canonical != path || !canonical.starts_with(root) {
        return Err(runtime_error(
            ReferenceForkRuntimeStage::PathValidation,
            ReferenceForkRuntimeErrorCode::UnsafeEvidencePath,
            format!(
                "evidence path escaped its allowlisted root: {}",
                path.display()
            ),
        ));
    }
    Ok(())
}

#[derive(Debug)]
struct IndexAndRawScan {
    index_prefix: RangeCapture,
    raw: RawScan,
}

fn scan_index_and_raw(
    spec: &ScanSpec,
    referenced_raw_ids: &BTreeSet<u64>,
    budget: &mut ScanBudget,
) -> Result<IndexAndRawScan, ReferenceForkRuntimeError> {
    let path = &spec.paths.raw_index;
    let (file, metadata) = open_evidence_file(path)?;
    let mut reader = BufReader::new(file);
    let mut hasher = Sha256::new();
    let mut closed_scan = closed_file_scan(spec, path, &metadata)?;
    let managed = spec.paths.epoch.is_some();
    let seek = managed && spec.paths.closed_files.is_none();
    let start_offset = if seek {
        seek_exact_root(&mut reader, budget, path, spec.raw_scan_from, |line| {
            let record: RawIndexRecord = decode_json_line(line, path)?;
            if record.schema_version != EVIDENCE_SCHEMA_VERSION || record.run_id != spec.run_id {
                return Err(sequence_error(path, "seek probe schema/run mismatch"));
            }
            Ok(record.raw_record_id)
        })?
    } else {
        0
    };
    let mut range_start = (!managed || seek).then_some(start_offset);
    let mut bytes = start_offset;
    let mut physical_lines = 0_u64;
    let mut expected = if seek { spec.raw_scan_from } else { 1 };
    let mut found_run = false;
    let mut previous_location = None;
    let mut current_segment = None::<RawSegmentScanner>;
    let mut raw = RawScan {
        prefixes: BTreeMap::new(),
        index: Vec::new(),
        records: Vec::new(),
        target_events: Vec::new(),
    };
    loop {
        let line = read_line(&mut reader, budget, path)?;
        if line.is_empty() {
            return Err(sequence_error(
                path,
                "raw index ended before its persisted checkpoint",
            ));
        }
        let line_start = bytes;
        bytes = bytes.saturating_add(u64::try_from(line.len()).unwrap_or(u64::MAX));
        if !managed {
            physical_lines += 1;
            hasher.update(&line);
        }
        if let Some(scan) = &mut closed_scan {
            scan.update(path, &line)?;
        }
        let record: RawIndexRecord = decode_json_line(&line, path)?;
        if record.schema_version != EVIDENCE_SCHEMA_VERSION {
            return Err(recording_error(path, "unsupported raw-index schema"));
        }
        if record.run_id != spec.run_id {
            if managed || found_run {
                return Err(sequence_error(
                    path,
                    "raw run was interrupted before checkpoint",
                ));
            }
            continue;
        }
        found_run = true;
        if managed && record.raw_record_id >= spec.raw_scan_from {
            range_start.get_or_insert(line_start);
            physical_lines += 1;
            hasher.update(&line);
        }
        if record.raw_record_id != expected {
            return Err(sequence_error(path, "raw ids were not globally contiguous"));
        }
        let location = (record.segment, record.line);
        if record.line == 0 || previous_location.is_some_and(|previous| previous >= location) {
            return Err(sequence_error(
                path,
                "raw physical mappings were not increasing",
            ));
        }
        if managed && record.raw_record_id > spec.raw_scan_from {
            if let Some((segment, line)) = previous_location {
                if !(record.segment == segment && line.checked_add(1) == Some(record.line)
                    || segment.checked_add(1) == Some(record.segment) && record.line == 1)
                {
                    return Err(sequence_error(
                        path,
                        "managed raw mappings skipped a physical line or segment",
                    ));
                }
            }
        }
        previous_location = Some(location);
        expected = expected.saturating_add(1);
        let raw_record_id = record.raw_record_id;
        let done = raw_record_id == spec.raw_checkpoint;
        // Decode every persisted raw row after the lineage root, including rows newer than the
        // materialized tail. A target WS frame can be durably recorded before its causal journal
        // entry or live apply; silently stopping at max_raw_id would wrongly treat that frame as
        // nonexistent and could reconcile an incomplete lineage.
        if raw_record_id >= spec.raw_scan_from && raw_record_id <= spec.raw_checkpoint {
            if record.gap_epoch != spec.raw_gap_epoch {
                return Err(sequence_error(
                    path,
                    "lineage crossed a raw recording-gap epoch",
                ));
            }
            if current_segment
                .as_ref()
                .is_none_or(|scanner| scanner.segment != record.segment)
            {
                if let Some(scanner) = current_segment.take() {
                    let (segment, prefix) = scanner.finish(budget, true)?;
                    raw.prefixes.insert(segment, prefix);
                }
                current_segment = Some(RawSegmentScanner::open(spec, record.segment)?);
            }
            let scanner = current_segment
                .as_mut()
                .expect("raw scanner was initialized for current mapping");
            let (exact_json, events) = scanner.read_mapping(spec, &record, budget)?;
            let retain = raw_record_id == spec.raw_scan_from
                || raw_record_id == spec.max_raw_id
                || referenced_raw_ids.contains(&raw_record_id)
                || !events.is_empty();
            if retain {
                raw.records.push(RawPhysicalRecord {
                    segment: record.segment,
                    line: record.line,
                    exact_json,
                });
                raw.index.push(record);
                raw.target_events.extend(events);
            }
        }
        if done {
            break;
        }
        if raw_record_id > spec.raw_checkpoint {
            return Err(sequence_error(
                path,
                "raw index passed its persisted checkpoint",
            ));
        }
    }
    if let Some(scanner) = current_segment {
        let (segment, prefix) = scanner.finish(budget, false)?;
        raw.prefixes.insert(segment, prefix);
    }
    let closed_fingerprint = closed_scan.as_ref().map(|scan| scan.expected.fingerprint);
    if let Some(scan) = closed_scan {
        scan.finish(&mut reader, budget, path, &metadata)?;
    }
    raw.target_events.sort_unstable();
    Ok(IndexAndRawScan {
        index_prefix: RangeCapture {
            closed_fingerprint,
            ..range_capture(
                path,
                &metadata,
                range_start.ok_or_else(|| sequence_error(path, "lineage root was absent"))?,
                bytes,
                physical_lines,
                0,
                hasher,
            )
        },
        raw,
    })
}

fn scan_journal(
    spec: &ScanSpec,
    budget: &mut ScanBudget,
) -> Result<JournalScan, ReferenceForkRuntimeError> {
    let path = &spec.paths.journal;
    let (file, metadata) = open_evidence_file(path)?;
    let mut reader = BufReader::new(file);
    let mut hasher = Sha256::new();
    let mut closed_scan = closed_file_scan(spec, path, &metadata)?;
    let managed = spec.paths.epoch.is_some();
    let seek = managed && spec.paths.closed_files.is_none();
    let start_offset = if seek {
        seek_exact_root(&mut reader, budget, path, spec.root_causal_seq, |line| {
            let record: ReferenceJournalRecord = decode_json_line(line, path)?;
            if !journal_schema_valid(&record) || record.run_id != spec.run_id {
                return Err(sequence_error(path, "seek probe schema/run mismatch"));
            }
            Ok(record.causal_seq)
        })?
    } else {
        0
    };
    let mut range_start = (!managed || seek).then_some(start_offset);
    let mut bytes = start_offset;
    let mut physical_lines = 0_u64;
    let mut expected = if seek { spec.root_causal_seq } else { 1 };
    let mut found_run = false;
    let mut retained: Vec<ReferenceJournalRecord> = Vec::new();
    let mut first_after_tail_seen = false;
    let mut referenced_raw_ids = BTreeSet::new();
    loop {
        let line = read_line(&mut reader, budget, path)?;
        if line.is_empty() {
            return Err(sequence_error(
                path,
                "journal ended before its persisted checkpoint",
            ));
        }
        let line_start = bytes;
        bytes = bytes.saturating_add(u64::try_from(line.len()).unwrap_or(u64::MAX));
        if !managed {
            physical_lines += 1;
            hasher.update(&line);
        }
        if let Some(scan) = &mut closed_scan {
            scan.update(path, &line)?;
        }
        let record: ReferenceJournalRecord = decode_json_line(&line, path)?;
        if !journal_schema_valid(&record) {
            return Err(recording_error(path, "unsupported journal schema"));
        }
        if record.run_id != spec.run_id {
            if managed || found_run {
                return Err(sequence_error(
                    path,
                    "journal run was interrupted before checkpoint",
                ));
            }
            continue;
        }
        found_run = true;
        if managed && record.causal_seq >= spec.root_causal_seq {
            range_start.get_or_insert(line_start);
            physical_lines += 1;
            hasher.update(&line);
        }
        if record.causal_seq != expected {
            return Err(sequence_error(
                path,
                "causal sequences were not globally contiguous",
            ));
        }
        expected = expected.saturating_add(1);
        let causal_seq = record.causal_seq;
        let done = causal_seq == spec.journal_checkpoint;
        if spec.retain_target_journal_through == spec.tail_causal_seq
            && record.asset_id == spec.asset_id
            && causal_seq > spec.tail_causal_seq
            && !first_after_tail_seen
        {
            first_after_tail_seen = true;
            if record.condition_id != spec.condition_id
                || record.source
                    != crate::reconciliation::ReferenceMutationSource::SubscriptionChange
                || record.disposition != crate::reconciliation::ReferenceDisposition::Barrier
                || record.barrier_reason.as_deref() != Some("asset_retired")
                || !retained.last().is_some_and(|tail| {
                    tail.causal_seq == spec.tail_causal_seq && tail.after == record.before
                })
            {
                return Err(sequence_error(
                    path,
                    "retired archive hides a non-retirement root closure",
                ));
            }
        }
        if record.asset_id == spec.asset_id
            && record.causal_seq >= spec.root_causal_seq
            && record.causal_seq <= spec.retain_target_journal_through
        {
            if let Some(context) = &record.context {
                if let Some(id) = context_raw_id(context) {
                    referenced_raw_ids.insert(id);
                }
            }
            retained.push(record);
        }
        if done {
            break;
        }
        if causal_seq > spec.journal_checkpoint {
            return Err(sequence_error(
                path,
                "journal passed its persisted checkpoint",
            ));
        }
    }
    let closed_fingerprint = closed_scan.as_ref().map(|scan| scan.expected.fingerprint);
    if let Some(scan) = closed_scan {
        scan.finish(&mut reader, budget, path, &metadata)?;
    }
    Ok(JournalScan {
        prefix: RangeCapture {
            closed_fingerprint,
            ..range_capture(
                path,
                &metadata,
                range_start.ok_or_else(|| sequence_error(path, "lineage root was absent"))?,
                bytes,
                physical_lines,
                0,
                hasher,
            )
        },
        retained,
        referenced_raw_ids,
    })
}

fn context_raw_id(context: &crate::ReferenceCausalContext) -> Option<u64> {
    match context {
        crate::ReferenceCausalContext::Ws(context) => Some(context.raw.raw_record_id),
        crate::ReferenceCausalContext::Rest(context) => Some(context.raw.raw_record_id),
        crate::ReferenceCausalContext::TargetFrameV1(_) => None,
    }
}

#[derive(Debug)]
struct RawScan {
    prefixes: BTreeMap<u64, RangeCapture>,
    index: Vec<RawIndexRecord>,
    records: Vec<RawPhysicalRecord>,
    target_events: Vec<RawTargetEvent>,
}

struct RawSegmentScanner {
    segment: u64,
    path: PathBuf,
    metadata: Metadata,
    reader: BufReader<File>,
    hasher: Sha256,
    closed_scan: Option<ClosedFileScan>,
    bytes: u64,
    physical_line: u64,
    range_start: Option<u64>,
    raw_start_line: u64,
    range_records: u64,
}

impl RawSegmentScanner {
    fn open(spec: &ScanSpec, segment: u64) -> Result<Self, ReferenceForkRuntimeError> {
        let path = raw_segment_path(&spec.paths.raw_base, segment)?;
        validate_evidence_file(&path, &spec.evidence_root())?;
        let (file, metadata) = open_evidence_file(&path)?;
        let closed_scan = closed_file_scan(spec, &path, &metadata)?;
        Ok(Self {
            segment,
            path,
            metadata,
            reader: BufReader::new(file),
            hasher: Sha256::new(),
            closed_scan,
            bytes: 0,
            physical_line: 0,
            range_start: None,
            raw_start_line: 0,
            range_records: 0,
        })
    }

    fn read_mapping(
        &mut self,
        spec: &ScanSpec,
        mapping: &RawIndexRecord,
        budget: &mut ScanBudget,
    ) -> Result<(Vec<u8>, Vec<RawTargetEvent>), ReferenceForkRuntimeError> {
        if mapping.segment != self.segment || mapping.line <= self.physical_line {
            return Err(sequence_error(
                &spec.paths.raw_index,
                "raw physical mappings were duplicated or out of order",
            ));
        }
        let mut mapped_line = None;
        while self.physical_line < mapping.line {
            let line = read_line(&mut self.reader, budget, &self.path)?;
            if line.is_empty() {
                return Err(sequence_error(
                    &self.path,
                    "raw segment ended before mapped line",
                ));
            }
            self.physical_line = self.physical_line.saturating_add(1);
            if self.range_start.is_none()
                && (spec.paths.epoch.is_none() || self.physical_line == mapping.line)
            {
                self.range_start = Some(self.bytes);
                self.raw_start_line = self.physical_line;
            }
            self.bytes = self
                .bytes
                .saturating_add(u64::try_from(line.len()).unwrap_or(u64::MAX));
            if self.range_start.is_some() {
                self.hasher.update(&line);
                self.range_records += 1;
            }
            if let Some(scan) = &mut self.closed_scan {
                scan.update(&self.path, &line)?;
            }
            if self.physical_line == mapping.line {
                mapped_line = Some(line);
            }
        }
        let line = mapped_line.expect("mapping loop reaches the requested physical line");
        let exact_json = json_line_payload(&line, &self.path)?.to_vec();
        if crate::reference_raw_sha1(&exact_json) != mapping.raw_sha1 {
            return Err(recording_error(
                &self.path,
                "raw payload digest did not match its physical mapping",
            ));
        }
        let recording: RecordingLine = serde_json::from_slice(&exact_json)
            .map_err(|error| recording_error(&self.path, error.to_string()))?;
        if recording.v != RECORDING_SCHEMA_VERSION {
            return Err(recording_error(
                &self.path,
                "unsupported raw recording schema",
            ));
        }
        let mut events = Vec::new();
        if recording.kind == RecordingKind::WsEvent {
            let frame: MarketEventFrame = serde_json::from_value(recording.payload)
                .map_err(|error| recording_error(&self.path, error.to_string()))?;
            for (ordinal, event) in frame_events(&frame).into_iter().enumerate() {
                budget.charge(0)?;
                if event_requires_target_journal(event, &spec.asset_id, &spec.condition_id) {
                    events.push(RawTargetEvent {
                        raw_record_id: mapping.raw_record_id,
                        event_ordinal: u32::try_from(ordinal).unwrap_or(u32::MAX),
                    });
                }
            }
        }
        Ok((exact_json, events))
    }

    fn finish(
        mut self,
        budget: &mut ScanBudget,
        must_end_at_eof: bool,
    ) -> Result<(u64, RangeCapture), ReferenceForkRuntimeError> {
        budget.charge(0)?;
        if must_end_at_eof
            && !self
                .reader
                .fill_buf()
                .map_err(|e| file_error(&self.path, e))?
                .is_empty()
        {
            return Err(sequence_error(
                &self.path,
                "raw segment had unmapped bytes before the next segment",
            ));
        }
        let closed_fingerprint = self
            .closed_scan
            .as_ref()
            .map(|scan| scan.expected.fingerprint);
        if let Some(scan) = self.closed_scan.take() {
            scan.finish(&mut self.reader, budget, &self.path, &self.metadata)?;
        }
        let mut prefix = range_capture(
            &self.path,
            &self.metadata,
            self.range_start
                .ok_or_else(|| sequence_error(&self.path, "raw range was empty"))?,
            self.bytes,
            self.range_records,
            self.raw_start_line,
            self.hasher,
        );
        prefix.must_end_at_eof = must_end_at_eof;
        prefix.closed_fingerprint = closed_fingerprint;
        Ok((self.segment, prefix))
    }
}

fn raw_segment_path(base: &Path, segment: u64) -> Result<PathBuf, ReferenceForkRuntimeError> {
    if segment == 0 {
        return Ok(base.to_path_buf());
    }
    let file_name = base.file_name().ok_or_else(|| {
        runtime_error(
            ReferenceForkRuntimeStage::PathValidation,
            ReferenceForkRuntimeErrorCode::UnsafeEvidencePath,
            "derived raw path did not name a file",
        )
    })?;
    let mut rotated = file_name.to_os_string();
    rotated.push(format!(".{segment:06}"));
    Ok(base.with_file_name(rotated))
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

fn read_line(
    reader: &mut BufReader<File>,
    budget: &mut ScanBudget,
    path: &Path,
) -> Result<Vec<u8>, ReferenceForkRuntimeError> {
    let mut line = Vec::new();
    loop {
        budget.charge(0)?;
        let available = reader.fill_buf().map_err(|error| file_error(path, error))?;
        if available.is_empty() {
            break;
        }
        let take = available
            .iter()
            .position(|byte| *byte == b'\n')
            .map_or(available.len(), |index| index.saturating_add(1));
        let ends_record = available.get(take.saturating_sub(1)) == Some(&b'\n');
        budget.charge(take)?;
        line.extend_from_slice(&available[..take]);
        reader.consume(take);
        if ends_record {
            break;
        }
    }
    if !line.is_empty() && !line.ends_with(b"\n") {
        return Err(recording_error(path, "unterminated JSONL record"));
    }
    Ok(line)
}

/// Byte probes locate a complete record; only an exact, decoded root can authorize a seek.
fn seek_exact_root(
    reader: &mut BufReader<File>,
    budget: &mut ScanBudget,
    path: &Path,
    root: u64,
    decode_id: impl Fn(&[u8]) -> Result<u64, ReferenceForkRuntimeError>,
) -> Result<u64, ReferenceForkRuntimeError> {
    let mut low = 0;
    let mut high = reader
        .get_ref()
        .metadata()
        .map_err(|e| file_error(path, e))?
        .len();
    while low < high {
        let middle = low + (high - low) / 2;
        reader
            .seek(SeekFrom::Start(middle.saturating_sub(1)))
            .map_err(|e| file_error(path, e))?;
        if middle > 0 {
            // Consume the partial record (or its preceding newline), charging every probe byte.
            loop {
                budget.charge(0)?;
                let available = reader.fill_buf().map_err(|e| file_error(path, e))?;
                if available.is_empty() {
                    return Err(recording_error(path, "unterminated seek probe"));
                }
                let newline = available.iter().position(|byte| *byte == b'\n');
                let take = newline.map_or(available.len(), |index| index + 1);
                budget.charge(take)?;
                reader.consume(take);
                if newline.is_some() {
                    break;
                }
            }
        }
        let start = reader.stream_position().map_err(|e| file_error(path, e))?;
        if start >= high {
            high = middle;
            continue;
        }
        let line = read_line(reader, budget, path)?;
        if line.is_empty() {
            high = middle;
            continue;
        }
        let id = decode_id(&line)?;
        if id < root {
            low = reader.stream_position().map_err(|e| file_error(path, e))?;
        } else {
            high = middle;
        }
    }
    reader
        .seek(SeekFrom::Start(low))
        .map_err(|e| file_error(path, e))?;
    let line = read_line(reader, budget, path)?;
    if line.is_empty() || decode_id(&line)? != root {
        return Err(sequence_error(path, "exact lineage root was absent"));
    }
    reader
        .seek(SeekFrom::Start(low))
        .map_err(|e| file_error(path, e))?;
    Ok(low)
}

fn decode_json_line<T: for<'de> Deserialize<'de>>(
    line: &[u8],
    path: &Path,
) -> Result<T, ReferenceForkRuntimeError> {
    serde_json::from_slice(json_line_payload(line, path)?)
        .map_err(|error| recording_error(path, error.to_string()))
}

fn json_line_payload<'a>(
    line: &'a [u8],
    path: &Path,
) -> Result<&'a [u8], ReferenceForkRuntimeError> {
    let payload = line
        .strip_suffix(b"\n")
        .ok_or_else(|| recording_error(path, "JSONL record did not end with a newline"))?;
    Ok(payload.strip_suffix(b"\r").unwrap_or(payload))
}

fn range_capture(
    path: &Path,
    metadata: &Metadata,
    range_start: u64,
    range_end_exclusive: u64,
    range_records: u64,
    raw_start_line: u64,
    hasher: Sha256,
) -> RangeCapture {
    RangeCapture {
        must_end_at_eof: false,
        closed_fingerprint: None,
        range_start,
        raw_start_line,
        path: path.to_path_buf(),
        first_device: metadata_device(metadata),
        first_inode: metadata_inode(metadata),
        first_file_len: metadata.len(),
        range_end_exclusive,
        range_records,
        first_range_sha256: format!("{:x}", hasher.finalize()),
    }
}

fn stabilize_range(
    capture: RangeCapture,
    budget: &mut ScanBudget,
) -> Result<StableRangeWitness, ReferenceForkRuntimeError> {
    reject_symlink_components(&capture.path)?;
    let (mut file, metadata) = open_evidence_file(&capture.path)?;
    if let Some(fingerprint) = capture.closed_fingerprint {
        fingerprint.check(&metadata, &capture.path)?;
    }
    if metadata_device(&metadata) != capture.first_device
        || metadata_inode(&metadata) != capture.first_inode
        || metadata.len() < capture.range_end_exclusive
        || metadata.len() < capture.first_file_len
        || capture.range_start >= capture.range_end_exclusive
        || (capture.must_end_at_eof
            && (metadata.len() != capture.range_end_exclusive
                || capture.first_file_len != capture.range_end_exclusive))
    {
        return Err(runtime_error(
            ReferenceForkRuntimeStage::FileScan,
            ReferenceForkRuntimeErrorCode::FilePrefixChanged,
            format!(
                "evidence file was replaced or truncated: {}",
                capture.path.display()
            ),
        ));
    }
    if capture.range_start > 0 {
        file.seek(SeekFrom::Start(capture.range_start - 1))
            .map_err(|e| file_error(&capture.path, e))?;
        let mut previous = [0];
        file.read_exact(&mut previous)
            .map_err(|e| file_error(&capture.path, e))?;
        budget.charge(1)?;
        if previous != [b'\n'] {
            return Err(sequence_error(
                &capture.path,
                "range start is not a JSONL boundary",
            ));
        }
    }
    file.seek(SeekFrom::Start(capture.range_start))
        .map_err(|e| file_error(&capture.path, e))?;
    let range_len = capture.range_end_exclusive - capture.range_start;
    let mut take = file.take(range_len);
    let mut hasher = Sha256::new();
    let mut buffer = [0_u8; 64 * 1024];
    let mut read_total = 0_u64;
    let mut records = 0_u64;
    let mut last_byte = None;
    loop {
        budget.charge(0)?;
        let read = take
            .read(&mut buffer)
            .map_err(|error| file_error(&capture.path, error))?;
        if read == 0 {
            break;
        }
        budget.charge(read)?;
        read_total = read_total.saturating_add(u64::try_from(read).unwrap_or(u64::MAX));
        hasher.update(&buffer[..read]);
        records += buffer[..read].iter().filter(|byte| **byte == b'\n').count() as u64;
        last_byte = Some(buffer[read - 1]);
    }
    if read_total != range_len || records != capture.range_records || last_byte != Some(b'\n') {
        return Err(runtime_error(
            ReferenceForkRuntimeStage::FileScan,
            ReferenceForkRuntimeErrorCode::FilePrefixChanged,
            format!(
                "evidence range became unreadable: {}",
                capture.path.display()
            ),
        ));
    }
    let second_range_sha256 = format!("{:x}", hasher.finalize());
    if second_range_sha256 != capture.first_range_sha256 {
        return Err(runtime_error(
            ReferenceForkRuntimeStage::FileScan,
            ReferenceForkRuntimeErrorCode::FilePrefixChanged,
            format!("evidence range mutated: {}", capture.path.display()),
        ));
    }
    let after = take
        .get_ref()
        .metadata()
        .map_err(|e| file_error(&capture.path, e))?;
    reject_symlink_components(&capture.path)?;
    let path_after =
        std::fs::symlink_metadata(&capture.path).map_err(|e| file_error(&capture.path, e))?;
    if let Some(fingerprint) = capture.closed_fingerprint {
        fingerprint.check(&after, &capture.path)?;
        fingerprint.check(&path_after, &capture.path)?;
    }
    if !path_after.is_file()
        || path_after.file_type().is_symlink()
        || !same_file_identity(&metadata, &after)
        || !same_file_identity(&metadata, &path_after)
        || after.len() < metadata.len()
        || path_after.len() < metadata.len()
        || (capture.must_end_at_eof
            && (after.len() != capture.range_end_exclusive
                || path_after.len() != capture.range_end_exclusive))
    {
        return Err(runtime_error(
            ReferenceForkRuntimeStage::FileScan,
            ReferenceForkRuntimeErrorCode::FilePrefixChanged,
            "range identity changed during reread",
        ));
    }
    Ok(StableRangeWitness {
        first_device: capture.first_device,
        first_inode: capture.first_inode,
        second_device: metadata_device(&metadata),
        second_inode: metadata_inode(&metadata),
        range_start: capture.range_start,
        raw_start_line: capture.raw_start_line,
        range_end_exclusive: capture.range_end_exclusive,
        first_file_len: capture.first_file_len,
        second_file_len: metadata.len(),
        range_records: capture.range_records,
        first_range_sha256: capture.first_range_sha256,
        second_range_sha256,
    })
}

fn open_evidence_file(path: &Path) -> Result<(File, Metadata), ReferenceForkRuntimeError> {
    reject_symlink_components(path)?;
    let path_metadata = std::fs::symlink_metadata(path).map_err(|error| file_error(path, error))?;
    if path_metadata.file_type().is_symlink() || !path_metadata.is_file() {
        return Err(runtime_error(
            ReferenceForkRuntimeStage::FileScan,
            ReferenceForkRuntimeErrorCode::UnsafeEvidencePath,
            format!(
                "evidence file must remain a regular non-symlink: {}",
                path.display()
            ),
        ));
    }
    let file = File::open(path).map_err(|error| file_error(path, error))?;
    let file_metadata = file.metadata().map_err(|error| file_error(path, error))?;
    if metadata_device(&path_metadata) != metadata_device(&file_metadata)
        || metadata_inode(&path_metadata) != metadata_inode(&file_metadata)
    {
        return Err(runtime_error(
            ReferenceForkRuntimeStage::FileScan,
            ReferenceForkRuntimeErrorCode::UnsafeEvidencePath,
            format!("evidence path changed while opening: {}", path.display()),
        ));
    }
    Ok((file, file_metadata))
}

fn same_file_identity(left: &Metadata, right: &Metadata) -> bool {
    metadata_device(left) == metadata_device(right) && metadata_inode(left) == metadata_inode(right)
}

#[cfg(unix)]
fn metadata_device(metadata: &Metadata) -> u64 {
    use std::os::unix::fs::MetadataExt;
    metadata.dev()
}

#[cfg(unix)]
fn metadata_inode(metadata: &Metadata) -> u64 {
    use std::os::unix::fs::MetadataExt;
    metadata.ino()
}

#[cfg(not(unix))]
fn metadata_device(_metadata: &Metadata) -> u64 {
    0
}

#[cfg(not(unix))]
fn metadata_inode(_metadata: &Metadata) -> u64 {
    0
}

fn file_error(path: &Path, error: io::Error) -> ReferenceForkRuntimeError {
    runtime_error(
        ReferenceForkRuntimeStage::FileScan,
        ReferenceForkRuntimeErrorCode::FileRead,
        format!("{}: {error}", path.display()),
    )
}

fn sequence_error(path: &Path, detail: impl AsRef<str>) -> ReferenceForkRuntimeError {
    runtime_error(
        ReferenceForkRuntimeStage::FileScan,
        ReferenceForkRuntimeErrorCode::InvalidSequence,
        format!("{}: {}", path.display(), detail.as_ref()),
    )
}

fn recording_error(path: &Path, detail: impl AsRef<str>) -> ReferenceForkRuntimeError {
    runtime_error(
        ReferenceForkRuntimeStage::FileScan,
        ReferenceForkRuntimeErrorCode::InvalidRecording,
        format!("{}: {}", path.display(), detail.as_ref()),
    )
}

#[cfg(test)]
mod tests {
    use std::fs::{self, OpenOptions};
    use std::io::Write;
    use std::sync::atomic::{AtomicU64, Ordering};

    use serde_json::json;

    use super::*;

    const SOURCE: &str = "crypto-hourly";
    const RUN_ID: &str = "0123456789abcdef0123456789abcdef";
    const ASSET: &str = "asset-1";
    const CONDITION: &str = "condition-1";

    #[derive(Clone)]
    struct StaticRedis {
        gate: Option<ReferenceEvidenceGate>,
        asset: ReferenceAssetRead,
    }

    impl ReferenceEvidenceRedisReader for StaticRedis {
        fn read_role(&self) -> ReferenceRedisReadFuture<'_, RedisServerRole> {
            Box::pin(async { Ok(RedisServerRole::Primary) })
        }

        fn read_reference_gate<'a>(
            &'a self,
            _source: &'a str,
        ) -> ReferenceRedisReadFuture<'a, Option<ReferenceEvidenceGate>> {
            let gate = self.gate.clone();
            Box::pin(async move { Ok(gate) })
        }

        fn read_retired_reference_asset<'a>(
            &'a self,
            _source: &'a str,
            _producer_instance_id: &'a str,
            _root_causal_seq: u64,
            _asset_id: &'a str,
        ) -> ReferenceRedisReadFuture<'a, ReferenceAssetRead> {
            let asset = self.asset.clone();
            Box::pin(async move { Ok(asset) })
        }
    }

    fn empty_book(timestamp: &str) -> pm_core::types::rest::OrderBookResponse {
        let mut book: pm_core::types::rest::OrderBookResponse = serde_json::from_value(json!({
            "market": CONDITION,
            "asset_id": ASSET,
            "timestamp": timestamp,
            "hash": "",
            "bids": [],
            "asks": [],
            "min_order_size": "1",
            "tick_size": "0.01",
            "neg_risk": false,
            "last_trade_price": "0.50"
        }))
        .expect("REST fixture");
        book.hash = pm_orderbook::generate_orderbook_summary_hash(&book).expect("hashable fixture");
        book
    }

    fn synced_state(timestamp: &str, hash: &str) -> crate::ReferenceBookState {
        crate::ReferenceBookState {
            sync_state: crate::ReferenceSyncState::Synced {
                last_verified_hash: hash.to_owned(),
            },
            timestamp: Some(timestamp.to_owned()),
            calculated_hash: Some(hash.to_owned()),
            last_verified_hash: Some(hash.to_owned()),
            recovery_incarnation: 1,
            recovery_revision: 1,
        }
    }

    #[test]
    fn decodes_primary_and_replica_role_spellings() {
        for spelling in ["master", "primary"] {
            assert_eq!(
                decode_redis_role(&Value::Array(vec![Value::BulkString(
                    spelling.as_bytes().to_vec()
                )]))
                .unwrap(),
                RedisServerRole::Primary
            );
        }
        for spelling in ["slave", "replica"] {
            assert_eq!(
                decode_redis_role(&Value::Array(vec![Value::SimpleString(
                    spelling.to_owned()
                )]))
                .unwrap(),
                RedisServerRole::Replica
            );
        }
        assert!(decode_redis_role(&Value::Nil).is_err());
    }

    #[test]
    fn malformed_retired_archive_is_a_typed_invalid_read_not_an_absent_retry() {
        let absent = ReferenceAssetRead::default();
        assert!(absent.retired_archive.is_none());

        let malformed = decode_retired_reference_asset_or_invalid("{", SOURCE, RUN_ID);
        let identity = malformed
            .retired_archive
            .as_ref()
            .expect("malformed bytes retain a terminal invalid identity");
        assert_eq!(identity.schema_version, 0);
        assert_eq!(identity.source, SOURCE);
        assert_eq!(identity.producer_instance_id, RUN_ID);
        assert_eq!(identity.root_causal_seq, 0);
        assert_eq!(identity.payload_sha256.len(), 64);
        assert!(identity
            .payload_sha256
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase()));
        assert!(malformed.top.is_none());
        assert!(malformed.snapshot.is_none());
        assert!(malformed.evidence.is_none());

        let different = decode_retired_reference_asset_or_invalid("[]", SOURCE, RUN_ID);
        assert_ne!(
            identity.payload_sha256,
            different
                .retired_archive
                .expect("invalid identity")
                .payload_sha256,
            "invalid classification still binds the exact malformed bytes"
        );
    }

    #[tokio::test]
    async fn preflight_failure_does_not_start_a_filesystem_scan() {
        let now_ms = unix_timestamp_ms().expect("clock");
        let gate = ReferenceEvidenceGate {
            schema_version: EVIDENCE_SCHEMA_VERSION,
            source: SOURCE.to_owned(),
            producer_instance_id: RUN_ID.to_owned(),
            published_at_ms: now_ms.saturating_sub(10),
            state: crate::ReferenceEvidenceGateState::Ready,
            global_invalidation_epoch: 0,
            raw_gap_epoch: Some(0),
            writers_healthy: Some(true),
        };
        let redis = StaticRedis {
            gate: Some(gate),
            asset: ReferenceAssetRead::default(),
        };
        let rest_book: pm_core::types::rest::OrderBookResponse = serde_json::from_value(json!({
            "market": CONDITION,
            "asset_id": ASSET,
            "timestamp": "100",
            "hash": "0000000000000000000000000000000000000000",
            "bids": [],
            "asks": [],
            "min_order_size": "1",
            "tick_size": "0.01",
            "neg_risk": false,
            "last_trade_price": null
        }))
        .expect("REST fixture");
        let attempt = prove_reference_fork(
            &redis,
            ReferenceForkProofRequest {
                source: SOURCE.to_owned(),
                expected_producer_instance_id: RUN_ID.to_owned(),
                expected_root_causal_seq: 1,
                evidence_root: PathBuf::from("/this/path/must/not/be-read"),
                max_scan_bytes: 1,
                gate_freshness_ms: 1_000,
                observation: ReferenceForkObservation {
                    asset_id: ASSET.to_owned(),
                    condition_id: CONDITION.to_owned(),
                    checked_at_ms: now_ms.saturating_sub(30),
                    ws_timestamp: "100".to_owned(),
                    ws_hash: "1111111111111111111111111111111111111111".to_owned(),
                    view_version: 1,
                    candidate_snapshot_published_at_ms: now_ms.saturating_sub(40),
                    candidate_verified_ws_hash_chain: vec![crate::VerifiedWsHashEntry {
                        timestamp: "100".to_owned(),
                        hash: "1111111111111111111111111111111111111111".to_owned(),
                        proof_created_at_ms: None,
                        valid_until_ms: None,
                    }],
                    rest_book: rest_book.clone(),
                },
                convergence: ReferenceForkConvergence {
                    validation_event_id: "event-2".to_owned(),
                    validation_sequence: 2,
                    validation_round: 2,
                    checked_at_ms: now_ms.saturating_sub(20),
                    view_version: 2,
                    rest_book,
                },
            },
        )
        .await;
        assert!(!attempt.file_scan_started);
        assert!(matches!(
            attempt.result,
            ReferenceForkProofResult::Verification(
                ReferenceForkVerification::Unresolved { ref reasons }
            ) if reasons.contains(&crate::ReconciliationFailureReason::AwaitingRetiredEvidence)
        ));
    }

    #[tokio::test]
    async fn scan_limit_result_reports_that_filesystem_scan_started() {
        let fixture = Fixture::new();
        let now_ms = unix_timestamp_ms().expect("clock");
        let root = empty_book("100");
        let candidate_rest = empty_book("110");
        let convergence_rest = empty_book("120");
        let root_state = synced_state(&root.timestamp, &root.hash);
        let tail_state = synced_state(&convergence_rest.timestamp, &convergence_rest.hash);
        let published_at_ms = now_ms.saturating_sub(10);
        let evidence = ReferenceEvidenceDocument {
            schema_version: EVIDENCE_SCHEMA_VERSION,
            view_version: 3,
            producer_instance_id: RUN_ID.to_owned(),
            asset_id: ASSET.to_owned(),
            condition_id: CONDITION.to_owned(),
            published_at_ms,
            timestamp: convergence_rest.timestamp.clone(),
            last_verified_hash: convergence_rest.hash.clone(),
            recovery_token: crate::ReferenceRecoveryToken {
                incarnation: 1,
                revision: 1,
            },
            global_invalidation_epoch: 0,
            ingress_fence: crate::ReferenceIngressFence {
                started_at_ms: now_ms.saturating_sub(15),
                ingress_seq: 1,
            },
            lineage: crate::ReferenceLineageDescriptor {
                replay_dependency: None,
                root_input: None,
                status: crate::ReferenceLineageStatus::Complete,
                lineage_truncated: false,
                run_id: RUN_ID.to_owned(),
                connection_generation: Some(1),
                root_causal_seq: Some(1),
                tail_causal_seq: Some(1),
                root_raw_record_id: Some(1),
                tail_raw_record_id: Some(1),
                max_raw_record_id: Some(1),
                raw_gap_epoch: Some(0),
                root_state: Some(root_state),
                tail_state: Some(tail_state),
            },
            journal: crate::ReferenceJournalCheckpoint {
                run_id: RUN_ID.to_owned(),
                path: fixture.paths.journal.clone(),
                accepted_causal_seq: 1,
                persisted_causal_seq: 1,
                writer_alive: true,
                raw: crate::RawRecordingCheckpoint {
                    run_id: RUN_ID.to_owned(),
                    base_path: fixture.paths.raw_base.clone(),
                    index_path: fixture.paths.raw_index.clone(),
                    accepted_record_id: 1,
                    persisted_record_id: 1,
                    ingress_started_seq: 1,
                    ingress_completed_seq: 1,
                    gap_epoch: 0,
                    writer_alive: true,
                },
            },
        };
        let asset = ReferenceAssetRead {
            closed_prefix: None,
            retired_archive: Some(ReferenceRetiredArchiveIdentity {
                schema_version: EVIDENCE_SCHEMA_VERSION,
                source: SOURCE.to_owned(),
                producer_instance_id: RUN_ID.to_owned(),
                archived_at_ms: published_at_ms,
                view_version: 3,
                root_causal_seq: 1,
                payload_sha256: "1".repeat(64),
            }),
            top: Some(crate::ViewTopDocument {
                schema_version: crate::VIEW_SCHEMA_VERSION,
                view_version: 3,
                asset_id: ASSET.to_owned(),
                condition_id: CONDITION.to_owned(),
                timestamp: Some(convergence_rest.timestamp.clone()),
                published_at_ms,
                sync_state: crate::ViewSyncState::Synced,
                sync_reason: None,
                dirty_for_ms: None,
                last_verified_hash: Some(convergence_rest.hash.clone()),
                best_bid: None,
                best_ask: None,
                spread: None,
            }),
            snapshot: Some(crate::ViewSnapshotDocument {
                schema_version: crate::VIEW_SCHEMA_VERSION,
                view_version: 3,
                asset_id: ASSET.to_owned(),
                condition_id: CONDITION.to_owned(),
                timestamp: convergence_rest.timestamp.clone(),
                published_at_ms,
                sync_state: crate::ViewSyncState::Synced,
                last_verified_hash: convergence_rest.hash.clone(),
                verified_ws_hash_chain: Vec::new(),
                bids: Vec::new(),
                asks: Vec::new(),
            }),
            evidence: Some(evidence),
        };
        let gate = ReferenceEvidenceGate {
            schema_version: EVIDENCE_SCHEMA_VERSION,
            source: SOURCE.to_owned(),
            producer_instance_id: RUN_ID.to_owned(),
            published_at_ms: now_ms.saturating_sub(5),
            state: crate::ReferenceEvidenceGateState::Ready,
            global_invalidation_epoch: 0,
            raw_gap_epoch: Some(0),
            writers_healthy: Some(true),
        };
        let redis = StaticRedis {
            gate: Some(gate),
            asset,
        };
        let request = ReferenceForkProofRequest {
            source: SOURCE.to_owned(),
            expected_producer_instance_id: RUN_ID.to_owned(),
            expected_root_causal_seq: 1,
            evidence_root: fixture._directory.path.clone(),
            max_scan_bytes: 1,
            gate_freshness_ms: 1_000,
            observation: ReferenceForkObservation {
                asset_id: ASSET.to_owned(),
                condition_id: CONDITION.to_owned(),
                checked_at_ms: now_ms.saturating_sub(30),
                ws_timestamp: "110".to_owned(),
                ws_hash: "1111111111111111111111111111111111111111".to_owned(),
                view_version: 1,
                candidate_snapshot_published_at_ms: now_ms.saturating_sub(40),
                candidate_verified_ws_hash_chain: vec![crate::VerifiedWsHashEntry {
                    timestamp: "110".to_owned(),
                    hash: "1111111111111111111111111111111111111111".to_owned(),
                    proof_created_at_ms: None,
                    valid_until_ms: None,
                }],
                rest_book: candidate_rest,
            },
            convergence: ReferenceForkConvergence {
                validation_event_id: "event-2".to_owned(),
                validation_sequence: 2,
                validation_round: 2,
                checked_at_ms: now_ms.saturating_sub(20),
                view_version: 2,
                rest_book: convergence_rest,
            },
        };
        let mut empty_candidate_chain = request.clone();
        empty_candidate_chain
            .observation
            .candidate_verified_ws_hash_chain
            .clear();
        let preflight_attempt = prove_reference_fork(&redis, empty_candidate_chain).await;
        assert!(!preflight_attempt.file_scan_started);
        assert!(matches!(
            preflight_attempt.result,
            ReferenceForkProofResult::Verification(
                ReferenceForkVerification::Unresolved { ref reasons }
            ) if reasons.contains(&crate::ReconciliationFailureReason::PrefixEvidenceMissing)
        ));

        let attempt = prove_reference_fork(&redis, request).await;
        assert!(attempt.file_scan_started);
        assert!(matches!(
            attempt.result,
            ReferenceForkProofResult::Unresolved(ReferenceForkRuntimeError {
                code: ReferenceForkRuntimeErrorCode::ScanLimitExceeded,
                ..
            })
        ));
    }

    #[tokio::test]
    async fn explicit_stop_joins_scan_after_acquisition_and_before_stability() {
        for closed in [false, true] {
            for phase in ["index", "stability"] {
                let fixture = Fixture::managed(17, closed);
                let spec = fixture.spec(1024 * 1024);
                let stop = spec.paths.stop.clone();
                let (entered, ready) = tokio::sync::oneshot::channel();
                let (release, hold) = std::sync::mpsc::channel();
                let worker = tokio::task::spawn_blocking(move || {
                    let mut budget = ScanBudget::new(spec.max_scan_bytes);
                    budget.stop = spec.paths.stop.clone();
                    let journal = scan_journal(&spec, &mut budget)?;
                    assert!(budget.acquisition_bytes > 0);
                    if phase == "index" {
                        entered.send(()).unwrap();
                        hold.recv().unwrap();
                        scan_index_and_raw(&spec, &journal.referenced_raw_ids, &mut budget)?;
                    } else {
                        let scan =
                            scan_index_and_raw(&spec, &journal.referenced_raw_ids, &mut budget)?;
                        entered.send(()).unwrap();
                        hold.recv().unwrap();
                        budget.stability = true;
                        stabilize_range(scan.index_prefix, &mut budget)?;
                    }
                    Ok::<(), ReferenceForkRuntimeError>(())
                });
                ready.await.unwrap();
                stop.request_stop();
                release.send(()).unwrap();
                let result = tokio::time::timeout(std::time::Duration::from_secs(3), worker)
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(
                    result.unwrap_err().code,
                    ReferenceForkRuntimeErrorCode::ShutdownRequested
                );
                // The joined task has released all file handles before the fixture is removed.
                drop(fixture);
            }
        }
    }

    #[test]
    fn explicit_stop_cancels_manifest_and_closed_hash_reads() {
        let fixture = Fixture::managed(17, true);
        let spec = fixture.spec(1024 * 1024);
        let mut budget = ScanBudget::new(spec.max_scan_bytes);
        budget.stop = spec.paths.stop.clone();
        let journal = scan_journal(&spec, &mut budget).unwrap();
        spec.paths.stop.request_stop();
        assert_eq!(
            recheck_epoch(&spec.paths).unwrap_err().code,
            ReferenceForkRuntimeErrorCode::ShutdownRequested
        );
        assert_eq!(
            read_path_validated_file(&spec.paths.journal, &spec.evidence_root(), &spec.paths.stop)
                .unwrap_err()
                .code,
            ReferenceForkRuntimeErrorCode::ShutdownRequested
        );
        assert_eq!(
            stabilize_range(journal.prefix, &mut budget)
                .unwrap_err()
                .code,
            ReferenceForkRuntimeErrorCode::ShutdownRequested
        );
    }

    #[test]
    fn rejects_unsafe_source_names() {
        for source in ["", "../crypto", "crypto/hourly", "crypto.hourly", "🔥"] {
            assert_eq!(
                validate_source(source).unwrap_err().code,
                ReferenceForkRuntimeErrorCode::InvalidSource
            );
        }
        validate_source("crypto-hourly_2").unwrap();
    }

    #[test]
    fn scanner_builds_bounded_happy_path_fixture() {
        let fixture = Fixture::new();
        let scan = scan_reference_evidence(fixture.spec(u64::MAX)).unwrap();
        assert_eq!(scan.raw_index_coverage.scanned_through, 1);
        assert_eq!(scan.journal_coverage.scanned_through, 1);
        assert_eq!(scan.raw_index.len(), 1);
        assert_eq!(scan.raw_records.len(), 1);
        assert_eq!(
            scan.target_raw_events,
            vec![RawTargetEvent {
                raw_record_id: 1,
                event_ordinal: 0
            }]
        );
        assert_eq!(scan.journal.len(), 1);
        assert_eq!(scan.raw_segment_ranges.len(), 1);
    }

    #[test]
    fn managed_ranges_match_full_scan_at_exact_roots_and_budget_boundaries() {
        for prefix in [0, 1, 2, 17, 127] {
            let fixture = Fixture::managed(prefix, false);
            let spec = fixture.spec(u64::MAX);
            let (range, budget) = scan_reference_evidence_measured(spec.clone()).unwrap();
            assert_eq!(range.raw_index_coverage.scanned_from, prefix + 1);
            assert_eq!(range.journal_coverage.scanned_from, prefix + 1);
            assert_eq!(range.raw_index_range.range_records, 1);
            assert_eq!(range.journal_range.range_records, 1);
            let raw = range.raw_segment_ranges.values().next().unwrap();
            assert_eq!(raw.raw_start_line, (prefix + 1).min(3));
            assert_eq!(raw.range_records, 1);
            let required = budget.acquisition_bytes + budget.stability_bytes;
            scan_reference_evidence(fixture.spec(required)).unwrap();
            assert_eq!(
                scan_reference_evidence(fixture.spec(required - 1))
                    .unwrap_err()
                    .code,
                ReferenceForkRuntimeErrorCode::ScanLimitExceeded
            );
            let mut baseline = spec;
            baseline.paths.epoch = None;
            let full = scan_reference_evidence(baseline).unwrap();
            assert_eq!(range.raw_index, full.raw_index);
            assert_eq!(range.raw_records, full.raw_records);
            assert_eq!(range.target_raw_events, full.target_raw_events);
            assert_eq!(range.journal, full.journal);
        }
    }

    #[test]
    fn exact_seek_handles_variable_lines_crlf_and_rejects_missing_roots() {
        let directory = TestDirectory::new("seek");
        let path = directory.path.join("index.jsonl");
        for newline in ["\n", "\r\n"] {
            let data = (1..=25)
                .map(|id| {
                    format!(
                        "{}{}",
                        json!({"id":id,"padding":"x".repeat(id * 7)}),
                        newline
                    )
                })
                .collect::<String>();
            fs::write(&path, data).unwrap();
            for root in 1..=25 {
                let mut reader = BufReader::new(File::open(&path).unwrap());
                let offset = seek_exact_root(
                    &mut reader,
                    &mut ScanBudget::new(u64::MAX),
                    &path,
                    root,
                    |line| {
                        let value: serde_json::Value = decode_json_line(line, &path)?;
                        Ok(value["id"].as_u64().unwrap())
                    },
                )
                .unwrap();
                assert!(offset < fs::metadata(&path).unwrap().len());
            }
            let mut reader = BufReader::new(File::open(&path).unwrap());
            assert!(seek_exact_root(
                &mut reader,
                &mut ScanBudget::new(u64::MAX),
                &path,
                26,
                |line| {
                    let value: serde_json::Value = decode_json_line(line, &path)?;
                    Ok(value["id"].as_u64().unwrap())
                }
            )
            .is_err());
        }
    }

    #[test]
    fn managed_sequences_and_raw_mapping_fail_closed() {
        for failure in [
            "missing-root",
            "wrong-run",
            "duplicate",
            "gap",
            "invalid-json",
            "unterminated",
            "mapping",
        ] {
            let fixture = Fixture::managed(17, false);
            let mut spec = fixture.spec(u64::MAX);
            let path = &fixture.paths.raw_index;
            let contents = fs::read_to_string(path).unwrap();
            let mut rows = contents.lines().map(str::to_owned).collect::<Vec<_>>();
            let mut last: serde_json::Value = serde_json::from_str(rows.last().unwrap()).unwrap();
            match failure {
                "missing-root" => {
                    rows.pop();
                }
                "wrong-run" => {
                    last["run_id"] = json!("other-run");
                    *rows.last_mut().unwrap() = last.to_string();
                }
                "mapping" => {
                    last["line"] = json!(2);
                    *rows.last_mut().unwrap() = last.to_string();
                }
                "duplicate" | "gap" => {
                    spec.raw_checkpoint += 1;
                    if failure == "gap" {
                        last["raw_record_id"] = json!(spec.raw_checkpoint + 1);
                    }
                    rows.push(last.to_string());
                }
                "invalid-json" | "unterminated" => {
                    *rows.last_mut().unwrap() = "{".to_owned();
                }
                _ => unreachable!(),
            }
            let ending = if failure == "unterminated" { "" } else { "\n" };
            fs::write(path, rows.join("\n") + ending).unwrap();
            assert!(scan_reference_evidence(spec).is_err(), "{failure}");
        }
    }

    #[test]
    fn managed_closed_and_lifecycle_changes_retain_full_file_protection() {
        let closed = Fixture::managed(127, true);
        let (range, budget) = scan_reference_evidence_measured(closed.spec(u64::MAX)).unwrap();
        assert!(range.raw_index_range.range_start > 0);
        assert!(budget.acquisition_bytes > budget.stability_bytes * 20);
        let bytes = fs::read(&closed.paths.journal).unwrap();
        let mut changed = bytes.clone();
        let at = changed
            .windows(9)
            .position(|part| part == b"unrelated")
            .unwrap();
        changed[at..at + 9].copy_from_slice(b"different");
        fs::write(&closed.paths.journal, changed).unwrap();
        assert!(scan_reference_evidence(closed.spec(u64::MAX)).is_err());
        let mut active = Fixture::managed(17, false);
        let paths = active.paths.clone();
        active._lease.take();
        assert!(recheck_epoch(&paths).is_err());
        let active = Fixture::managed(17, false);
        fs::write(&active.paths.epoch.as_ref().unwrap().close_path, b"{}").unwrap();
        assert_eq!(
            recheck_epoch(&active.paths).unwrap_err().code,
            ReferenceForkRuntimeErrorCode::FilePrefixChanged
        );
    }

    #[test]
    fn managed_raw_scan_crosses_segments_and_retains_unjournaled_checkpoint_tail() {
        for segment in [2, 3] {
            let fixture = Fixture::managed(17, false);
            let mut spec = fixture.spec(u64::MAX);
            spec.raw_checkpoint += 1;
            let previous_raw = raw_segment_path(&fixture.paths.raw_base, 1).unwrap();
            let raw = fs::read_to_string(previous_raw)
                .unwrap()
                .lines()
                .last()
                .unwrap()
                .to_owned();
            let next_raw = raw_segment_path(&fixture.paths.raw_base, segment).unwrap();
            write_json_line(&next_raw, raw.as_bytes());
            let index = RawIndexRecord {
                schema_version: 1,
                run_id: RUN_ID.to_owned(),
                raw_record_id: spec.raw_checkpoint,
                gap_epoch: 0,
                segment,
                line: 1,
                raw_sha1: crate::reference_raw_sha1(raw.as_bytes()),
            };
            append_serialized_line(&fixture.paths.raw_index, &index);
            let scan = scan_reference_evidence(spec);
            if segment == 2 {
                let scan = scan.unwrap();
                assert_eq!(scan.raw_records.len(), 2);
                assert_eq!(scan.target_raw_events.len(), 2);
                assert_eq!(scan.journal.len(), 1);
                assert_eq!(scan.raw_segment_ranges[&2].raw_start_line, 1);
            } else {
                assert!(scan.is_err(), "a missing segment must not hide raw events");
            }
        }
    }

    #[test]
    fn intermediate_raw_segments_cannot_hide_unindexed_tail_even_with_valid_close_hashes() {
        for closed in [false, true] {
            let mut fixture = Fixture::managed(17, closed);
            let root_segment = raw_segment_path(&fixture.paths.raw_base, 1).unwrap();
            let target = fs::read_to_string(&root_segment)
                .unwrap()
                .lines()
                .last()
                .unwrap()
                .to_owned();
            append_json_line(&root_segment, target.as_bytes());
            let mut unrelated: RecordingLine = serde_json::from_str(&target).unwrap();
            unrelated.payload["asset_id"] = json!("unrelated");
            let unrelated = serde_json::to_vec(&unrelated).unwrap();
            let next = raw_segment_path(&fixture.paths.raw_base, 2).unwrap();
            write_json_line(&next, &unrelated);
            fixture.raw_checkpoint += 1;
            append_serialized_line(
                &fixture.paths.raw_index,
                &RawIndexRecord {
                    schema_version: 1,
                    run_id: RUN_ID.to_owned(),
                    raw_record_id: fixture.raw_checkpoint,
                    gap_epoch: 0,
                    segment: 2,
                    line: 1,
                    raw_sha1: crate::reference_raw_sha1(&unrelated),
                },
            );
            if closed {
                let close_path = fixture.paths.epoch.as_ref().unwrap().close_path.clone();
                let mut manifest: serde_json::Value =
                    serde_json::from_slice(&fs::read(&close_path).unwrap()).unwrap();
                let mut files = vec![
                    file_manifest(&fixture.paths.raw_index, "raw_index", None),
                    file_manifest(&fixture.paths.journal, "reference_journal", None),
                ];
                files.extend((0..=2).map(|segment| {
                    file_manifest(
                        &raw_segment_path(&fixture.paths.raw_base, segment as u64).unwrap(),
                        "raw_segment",
                        Some(segment),
                    )
                }));
                manifest["total_bytes"] = json!(files
                    .iter()
                    .map(|file| file["bytes"].as_u64().unwrap())
                    .sum::<u64>());
                manifest["files"] = json!(files);
                fs::write(close_path, serde_json::to_vec(&manifest).unwrap()).unwrap();
                fixture.paths = evidence_paths_for_hint(
                    &fixture._directory.path,
                    SOURCE,
                    RUN_ID,
                    &fixture.paths.raw_base,
                )
                .unwrap();
            }
            let error = scan_reference_evidence(fixture.spec(u64::MAX)).unwrap_err();
            assert_eq!(error.code, ReferenceForkRuntimeErrorCode::InvalidSequence);
            assert!(error.detail.contains("unmapped bytes"));
        }
        let directory = TestDirectory::new("sealed-range");
        let path = directory.path.join("raw.jsonl");
        fs::write(&path, b"proof\n").unwrap();
        let mut capture = capture_entire_file(&path);
        capture.must_end_at_eof = true;
        append_json_line(&path, b"hidden");
        assert_eq!(
            stabilize_range(capture, &mut ScanBudget::new(100))
                .unwrap_err()
                .code,
            ReferenceForkRuntimeErrorCode::FilePrefixChanged
        );
    }

    #[cfg(unix)]
    #[test]
    fn epoch_parent_symlink_swap_cannot_keep_a_same_inode_range_trusted() {
        let fixture = Fixture::managed(17, false);
        let journal =
            scan_journal(&fixture.spec(u64::MAX), &mut ScanBudget::new(u64::MAX)).unwrap();
        let epoch = fixture.paths.raw_base.parent().unwrap();
        let moved = epoch.with_extension("moved");
        fs::rename(epoch, &moved).unwrap();
        std::os::unix::fs::symlink(&moved, epoch).unwrap();
        assert_eq!(
            stabilize_range(journal.prefix, &mut ScanBudget::new(u64::MAX))
                .unwrap_err()
                .code,
            ReferenceForkRuntimeErrorCode::UnsafeEvidencePath
        );
        assert_eq!(
            recheck_epoch(&fixture.paths).unwrap_err().code,
            ReferenceForkRuntimeErrorCode::UnsafeEvidencePath
        );
    }

    #[test]
    fn nonzero_ranges_allow_outside_changes_and_reject_inside_mutation() {
        let directory = TestDirectory::new("range-mutation");
        let path = directory.path.join("range.jsonl");
        for mutation in ["append", "pre-root", "inside", "truncate", "replace"] {
            fs::write(&path, b"old\nproof\n").unwrap();
            let metadata = fs::metadata(&path).unwrap();
            let mut hash = Sha256::new();
            hash.update(b"proof\n");
            let captured = range_capture(&path, &metadata, 4, 10, 1, 2, hash);
            match mutation {
                "append" => {
                    OpenOptions::new()
                        .append(true)
                        .open(&path)
                        .unwrap()
                        .write_all(b"later\n")
                        .unwrap();
                }
                "pre-root" => fs::write(&path, b"new\nproof\n").unwrap(),
                "inside" => fs::write(&path, b"old\nother\n").unwrap(),
                "truncate" => fs::write(&path, b"old\npro").unwrap(),
                "replace" => {
                    fs::rename(&path, directory.path.join("old.jsonl")).unwrap();
                    fs::write(&path, b"old\nproof\n").unwrap();
                }
                _ => unreachable!(),
            }
            assert_eq!(
                stabilize_range(captured, &mut ScanBudget::new(1000)).is_ok(),
                matches!(mutation, "append" | "pre-root"),
                "{mutation}"
            );
        }
    }

    /// Run with `cargo test --release -p pm-validator range_scan_benchmark -- --ignored --nocapture`.
    /// Each mode runs in a fresh process over the same files; fixture generation is outside RSS.
    #[test]
    #[ignore = "explicit filesystem I/O benchmark; uses /usr/bin/time for isolated peak RSS"]
    fn range_scan_benchmark() {
        use std::process::Command;
        use std::time::Instant;
        if let Ok(directory) = std::env::var("PM_RANGE_BENCH_ROOT") {
            let root = PathBuf::from(directory);
            let root_id: u64 = std::env::var("PM_RANGE_BENCH_ROOT_ID")
                .unwrap()
                .parse()
                .unwrap();
            let raw = root
                .join(".pm-recording-v1")
                .join(SOURCE)
                .join("epochs")
                .join(format!("epoch-00000000000000000001-{RUN_ID}"))
                .join(format!("{SOURCE}.jsonl"));
            let mut paths = evidence_paths_for_hint(&root, SOURCE, RUN_ID, &raw).unwrap();
            let mode = std::env::var("PM_RANGE_BENCH_MODE").unwrap();
            if mode == "byte0" {
                paths.epoch = None;
            }
            let spec = ScanSpec {
                paths,
                run_id: RUN_ID.to_owned(),
                raw_gap_epoch: 0,
                raw_checkpoint: root_id,
                journal_checkpoint: root_id,

                raw_scan_from: root_id,
                max_raw_id: root_id,
                root_causal_seq: root_id,
                tail_causal_seq: root_id,
                retain_target_journal_through: root_id,
                asset_id: ASSET.to_owned(),
                condition_id: CONDITION.to_owned(),
                max_scan_bytes: u64::MAX,
            };
            let started = Instant::now();
            let (scan, budget) = scan_reference_evidence_measured(spec).unwrap();
            assert_eq!(scan.raw_records.len(), 1);
            println!(
                "PM_RANGE_BENCH_RESULT={}",
                json!({"mode":mode,
                "acquisition_bytes":budget.acquisition_bytes,"stability_reread_bytes":budget.stability_bytes,
                "total_scan_bytes":budget.acquisition_bytes + budget.stability_bytes,
                "wall_ms":started.elapsed().as_secs_f64() * 1000.0})
            );
            return;
        }
        let prefix = std::env::var("PM_RANGE_BENCH_PREFIX_RECORDS")
            .ok()
            .map(|value| value.parse().unwrap())
            .unwrap_or(50_000);
        for closed in [false, true] {
            let fixture = Fixture::managed(prefix, closed);
            let mut totals = Vec::new();
            for mode in ["byte0", "range"] {
                let output = Command::new("/usr/bin/time")
                    .arg(if cfg!(target_os = "macos") {
                        "-l"
                    } else {
                        "-v"
                    })
                    .arg(std::env::current_exe().unwrap())
                    .args([
                        "--exact",
                        "evidence_io::tests::range_scan_benchmark",
                        "--ignored",
                        "--nocapture",
                    ])
                    .env("LC_ALL", "C")
                    .env("PM_RANGE_BENCH_ROOT", &fixture._directory.path)
                    .env("PM_RANGE_BENCH_ROOT_ID", fixture.root_id.to_string())
                    .env("PM_RANGE_BENCH_MODE", mode)
                    .output()
                    .unwrap();
                assert!(
                    output.status.success(),
                    "{}\n{}",
                    String::from_utf8_lossy(&output.stdout),
                    String::from_utf8_lossy(&output.stderr)
                );
                let stdout = String::from_utf8(output.stdout).unwrap();
                let record = stdout
                    .lines()
                    .find_map(|line| line.strip_prefix("PM_RANGE_BENCH_RESULT="))
                    .unwrap();
                let mut record: serde_json::Value = serde_json::from_str(record).unwrap();
                let stderr = String::from_utf8(output.stderr).unwrap();
                let peak: u64 = if cfg!(target_os = "macos") {
                    stderr
                        .lines()
                        .find(|line| line.contains("maximum resident set size"))
                        .unwrap()
                        .split_whitespace()
                        .next()
                        .unwrap()
                        .parse()
                        .unwrap()
                } else {
                    stderr
                        .lines()
                        .find_map(|line| {
                            line.trim()
                                .strip_prefix("Maximum resident set size (kbytes):")
                        })
                        .unwrap()
                        .trim()
                        .parse::<u64>()
                        .unwrap()
                        * 1024
                };
                record["peak_rss_bytes"] = json!(peak);
                record["lifecycle"] = json!(if closed { "closed" } else { "active" });
                record["prefix_records"] = json!(prefix);
                totals.push(record["total_scan_bytes"].as_u64().unwrap());
                println!("PM_RANGE_BENCH_RESULT={record}");
            }
            assert!(
                totals[1] < totals[0],
                "range scanning must reduce charged I/O"
            );
        }
    }

    #[test]
    fn scanner_retains_target_frame_persisted_after_lineage_max_raw_id() {
        let fixture = Fixture::with_unjournaled_target();
        let scan = scan_reference_evidence(fixture.spec(u64::MAX)).unwrap();
        assert_eq!(scan.raw_index_coverage.scanned_through, 2);
        assert_eq!(scan.raw_index.len(), 2);
        assert_eq!(scan.raw_records.len(), 2);
        assert_eq!(
            scan.target_raw_events,
            vec![
                RawTargetEvent {
                    raw_record_id: 1,
                    event_ordinal: 0
                },
                RawTargetEvent {
                    raw_record_id: 2,
                    event_ordinal: 0
                }
            ]
        );
        assert_eq!(scan.journal.len(), 1);
    }

    #[test]
    fn scanner_retains_unjournaled_market_resolution_after_lineage_tail() {
        let fixture = Fixture::with_unjournaled_market_resolved();
        let scan = scan_reference_evidence(fixture.spec(u64::MAX)).unwrap();
        assert!(scan.target_raw_events.contains(&RawTargetEvent {
            raw_record_id: 2,
            event_ordinal: 0,
        }));
        assert_eq!(scan.journal.len(), 1);
    }

    #[test]
    fn scanner_enforces_hard_byte_limit_before_retaining_a_line() {
        let fixture = Fixture::new();
        let error = scan_reference_evidence(fixture.spec(8)).unwrap_err();
        assert_eq!(error.code, ReferenceForkRuntimeErrorCode::ScanLimitExceeded);
    }

    #[test]
    fn closed_scanner_rejects_same_size_mutation_after_its_checkpoint() {
        let mut fixture = Fixture::new();
        append_json_line(&fixture.paths.raw_base, br#"{"padding":"aaaa"}"#);
        fixture.bind_closed_files();

        let mut mutated = fs::read(&fixture.paths.raw_base).unwrap();
        let marker = mutated
            .windows(4)
            .position(|window| window == b"aaaa")
            .expect("tail marker");
        mutated[marker..marker + 4].copy_from_slice(b"bbbb");
        let original_len = fs::metadata(&fixture.paths.raw_base).unwrap().len();
        fs::write(&fixture.paths.raw_base, &mutated).unwrap();
        assert_eq!(
            fs::metadata(&fixture.paths.raw_base).unwrap().len(),
            original_len
        );
        // Model a corrupt file that already existed when this proof acquired its metadata:
        // the original manifest hash must still force a complete EOF validation.
        fixture
            .paths
            .closed_files
            .as_mut()
            .unwrap()
            .get_mut(&fixture.paths.raw_base)
            .unwrap()
            .fingerprint =
            ClosedFileFingerprint::capture(&fs::metadata(&fixture.paths.raw_base).unwrap())
                .unwrap();

        let error = scan_reference_evidence(fixture.spec(u64::MAX)).unwrap_err();
        assert_eq!(error.code, ReferenceForkRuntimeErrorCode::InvalidRecording);
        assert!(error.detail.contains("SHA-256"));
    }

    #[test]
    fn closed_range_fence_rejects_outside_mutations_between_acquisition_phases() {
        for phase in ["before-reread", "after-reread"] {
            for location in ["pre-root", "after-checkpoint"] {
                let mut fixture = if location == "pre-root" {
                    Fixture::managed(17, true)
                } else {
                    Fixture::new()
                };
                if location == "after-checkpoint" {
                    append_json_line(&fixture.paths.raw_base, br#"{"padding":"aaaa"}"#);
                    fixture.bind_closed_files();
                }
                let spec = fixture.spec(u64::MAX);
                let mut budget = ScanBudget::new(u64::MAX);
                let journal = scan_journal(&spec, &mut budget).unwrap();
                let (path, capture) = if location == "pre-root" {
                    (fixture.paths.journal.clone(), journal.prefix)
                } else {
                    let mut raw =
                        scan_index_and_raw(&spec, &journal.referenced_raw_ids, &mut budget)
                            .unwrap();
                    (
                        fixture.paths.raw_base.clone(),
                        raw.raw.prefixes.remove(&0).unwrap(),
                    )
                };
                let capture = if phase == "after-reread" {
                    stabilize_range(capture, &mut budget).unwrap();
                    None
                } else {
                    Some(capture)
                };
                overwrite_same_length(
                    &path,
                    if location == "pre-root" {
                        b"unrelated"
                    } else {
                        b"aaaa"
                    },
                );
                if let Some(capture) = capture {
                    assert_eq!(
                        stabilize_range(capture, &mut budget).unwrap_err().code,
                        ReferenceForkRuntimeErrorCode::FilePrefixChanged,
                        "{phase}/{location}"
                    );
                }
                assert_eq!(
                    recheck_epoch(&spec.paths).unwrap_err().code,
                    ReferenceForkRuntimeErrorCode::FilePrefixChanged,
                    "{phase}/{location}"
                );
            }
        }
        // The same pre-root change remains outside an active range's proof contract.
        let fixture = Fixture::managed(17, false);
        let mut budget = ScanBudget::new(u64::MAX);
        let journal = scan_journal(&fixture.spec(u64::MAX), &mut budget).unwrap();
        overwrite_same_length(&fixture.paths.journal, b"unrelated");
        stabilize_range(journal.prefix, &mut budget).unwrap();
        recheck_epoch(&fixture.paths).unwrap();
    }

    #[test]
    fn closed_full_hash_fence_cannot_capture_a_mutation_after_consuming_old_bytes() {
        let mut fixture = Fixture::new();
        fixture.bind_closed_files();
        let spec = fixture.spec(u64::MAX);
        let path = &fixture.paths.raw_base;
        let (file, metadata) = open_evidence_file(path).unwrap();
        let mut reader = BufReader::new(file);
        let mut scan = closed_file_scan(&spec, path, &metadata).unwrap().unwrap();
        let bytes = read_line(&mut reader, &mut ScanBudget::new(u64::MAX), path).unwrap();
        scan.update(path, &bytes).unwrap();
        overwrite_same_length(path, ASSET.as_bytes());
        assert_eq!(
            scan.finish(&mut reader, &mut ScanBudget::new(u64::MAX), path, &metadata)
                .unwrap_err()
                .code,
            ReferenceForkRuntimeErrorCode::FilePrefixChanged
        );
        // ctime participates independently, including when an external writer restores mtime.
        let metadata = fs::metadata(path).unwrap();
        let mut fingerprint = ClosedFileFingerprint::capture(&metadata).unwrap();
        fingerprint.change_times[3] ^= 1;
        assert_eq!(
            fingerprint.check(&metadata, path).unwrap_err().code,
            ReferenceForkRuntimeErrorCode::FilePrefixChanged
        );
    }

    fn overwrite_same_length(path: &Path, marker: &[u8]) {
        let bytes = fs::read(path).unwrap();
        let offset = bytes
            .windows(marker.len())
            .position(|bytes| bytes == marker)
            .unwrap();
        let mut file = OpenOptions::new().write(true).open(path).unwrap();
        file.seek(SeekFrom::Start(offset as u64)).unwrap();
        file.write_all(&vec![b'x'; marker.len()]).unwrap();
        // Force a known distinct mtime; no sleep or filesystem-clock-resolution race.
        file.set_times(
            std::fs::FileTimes::new().set_modified(UNIX_EPOCH + std::time::Duration::from_secs(1)),
        )
        .unwrap();
        assert_eq!(file.metadata().unwrap().len(), bytes.len() as u64);
    }

    #[test]
    fn closed_scanner_charges_the_full_file_tail_to_scan_budget() {
        let mut fixture = Fixture::new();
        append_json_line(
            &fixture.paths.raw_base,
            &serde_json::to_vec(&json!({ "padding": "x".repeat(4096) })).unwrap(),
        );
        fixture.bind_closed_files();

        let raw = fs::read(&fixture.paths.raw_base).unwrap();
        let raw_prefix = raw
            .iter()
            .position(|byte| *byte == b'\n')
            .map(|index| index + 1)
            .unwrap();
        let index_len = fs::metadata(&fixture.paths.raw_index).unwrap().len();
        let journal_len = fs::metadata(&fixture.paths.journal).unwrap().len();
        let required = u64::try_from(raw.len() + raw_prefix)
            .unwrap()
            .saturating_add(index_len.saturating_mul(2))
            .saturating_add(journal_len.saturating_mul(2));
        scan_reference_evidence(fixture.spec(required)).unwrap();
        assert_eq!(
            scan_reference_evidence(fixture.spec(required - 1))
                .unwrap_err()
                .code,
            ReferenceForkRuntimeErrorCode::ScanLimitExceeded
        );
    }

    #[test]
    fn stable_prefix_allows_append_and_rejects_truncate_or_replace() {
        let directory = TestDirectory::new("prefix");
        let path = directory.path.join("evidence.jsonl");
        fs::write(&path, b"one\n").unwrap();

        let append_capture = capture_entire_file(&path);
        OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap()
            .write_all(b"two\n")
            .unwrap();
        let witness = stabilize_range(append_capture, &mut ScanBudget::new(1024)).unwrap();
        assert_eq!(witness.range_end_exclusive, 4);
        assert_eq!(witness.second_file_len, 8);

        let truncate_capture = capture_entire_file(&path);
        OpenOptions::new()
            .write(true)
            .truncate(true)
            .open(&path)
            .unwrap()
            .write_all(b"x")
            .unwrap();
        assert_eq!(
            stabilize_range(truncate_capture, &mut ScanBudget::new(1024))
                .unwrap_err()
                .code,
            ReferenceForkRuntimeErrorCode::FilePrefixChanged
        );

        fs::write(&path, b"same\n").unwrap();
        let replace_capture = capture_entire_file(&path);
        fs::rename(&path, directory.path.join("evidence.old")).unwrap();
        fs::write(&path, b"same\n").unwrap();
        assert_eq!(
            stabilize_range(replace_capture, &mut ScanBudget::new(1024))
                .unwrap_err()
                .code,
            ReferenceForkRuntimeErrorCode::FilePrefixChanged
        );
    }

    #[cfg(unix)]
    #[test]
    fn rejects_symlink_root_and_symlink_evidence_file() {
        use std::os::unix::fs::symlink;

        let directory = TestDirectory::new("symlink");
        let real = directory.path.join("real");
        fs::create_dir(&real).unwrap();
        let linked = directory.path.join("linked");
        symlink(&real, &linked).unwrap();
        assert_eq!(
            evidence_paths(&linked, SOURCE).unwrap_err().code,
            ReferenceForkRuntimeErrorCode::UnsafeEvidencePath
        );

        let real_file = real.join("real.jsonl");
        fs::write(&real_file, b"{}\n").unwrap();
        let linked_file = real.join("linked.jsonl");
        symlink(&real_file, &linked_file).unwrap();
        assert_eq!(
            validate_evidence_file(&linked_file, &real)
                .unwrap_err()
                .code,
            ReferenceForkRuntimeErrorCode::UnsafeEvidencePath
        );
    }

    #[cfg(unix)]
    #[test]
    fn epoch_paths_require_matching_immutable_start_manifest() {
        let directory = TestDirectory::new("epoch-path");
        let source_root = directory.path.join(".pm-recording-v1").join(SOURCE);
        let epoch_name = "epoch-00000000000000000001-run-1";
        let epoch_dir = source_root.join("epochs").join(epoch_name);
        let manifests = source_root.join("manifests");
        fs::create_dir_all(&epoch_dir).unwrap();
        fs::create_dir_all(&manifests).unwrap();
        let start_path = manifests.join("epoch-00000000000000000001.started.json");
        fs::write(
            &start_path,
            serde_json::to_vec(&json!({
                "schema_version": 1,
                "kind": "epoch_started",
                "source": SOURCE,
                "epoch": 1,
                "run_id": "run-1",
                "started_at_ms": 1,
                "epoch_dir": format!("epochs/{epoch_name}")
            }))
            .unwrap(),
        )
        .unwrap();
        let lease = File::open(&start_path).unwrap();
        lease.lock().unwrap();
        let raw = epoch_dir.join(format!("{SOURCE}.jsonl"));
        let paths = evidence_paths_for_hint(&directory.path, SOURCE, "run-1", &raw).unwrap();
        assert_eq!(paths.raw_base, raw);
        assert_eq!(
            evidence_paths_for_hint(&directory.path, SOURCE, "other-run", &paths.raw_base)
                .unwrap_err()
                .code,
            ReferenceForkRuntimeErrorCode::EvidencePathMismatch
        );
        lease.unlock().unwrap();
        drop(lease);
        fs::remove_file(&start_path).unwrap();
        assert_eq!(
            evidence_paths_for_hint(&directory.path, SOURCE, "run-1", &paths.raw_base)
                .unwrap_err()
                .code,
            ReferenceForkRuntimeErrorCode::FileRead
        );
    }

    #[test]
    fn epoch_paths_reject_unlocked_incomplete_epoch() {
        let directory = TestDirectory::new("epoch-unlocked");
        let source_root = directory.path.join(".pm-recording-v1").join(SOURCE);
        let epoch_name = "epoch-00000000000000000001-run-1";
        let epoch_dir = source_root.join("epochs").join(epoch_name);
        let manifests = source_root.join("manifests");
        fs::create_dir_all(&epoch_dir).unwrap();
        fs::create_dir_all(&manifests).unwrap();
        fs::write(
            manifests.join("epoch-00000000000000000001.started.json"),
            serde_json::to_vec(&json!({
                "schema_version": 1,
                "kind": "epoch_started",
                "source": SOURCE,
                "epoch": 1,
                "run_id": "run-1",
                "started_at_ms": 1,
                "epoch_dir": format!("epochs/{epoch_name}")
            }))
            .unwrap(),
        )
        .unwrap();
        let raw = epoch_dir.join(format!("{SOURCE}.jsonl"));
        let error = evidence_paths_for_hint(&directory.path, SOURCE, "run-1", &raw).unwrap_err();
        assert_eq!(error.code, ReferenceForkRuntimeErrorCode::InvalidRecording);
        assert!(error.detail.contains("no active producer lease"));
    }

    #[test]
    fn epoch_paths_accept_strict_closed_manifest_and_reject_unknown_fields() {
        let directory = TestDirectory::new("epoch-closed");
        let source_root = directory.path.join(".pm-recording-v1").join(SOURCE);
        let epoch_name = "epoch-00000000000000000001-run-1";
        let epoch_dir = source_root.join("epochs").join(epoch_name);
        let manifests = source_root.join("manifests");
        fs::create_dir_all(&epoch_dir).unwrap();
        fs::create_dir_all(&manifests).unwrap();
        fs::write(
            manifests.join("epoch-00000000000000000001.started.json"),
            serde_json::to_vec(&json!({
                "schema_version": 1,
                "kind": "epoch_started",
                "source": SOURCE,
                "epoch": 1,
                "run_id": "run-1",
                "started_at_ms": 1,
                "epoch_dir": format!("epochs/{epoch_name}")
            }))
            .unwrap(),
        )
        .unwrap();
        let raw = epoch_dir.join(format!("{SOURCE}.jsonl"));
        let index = epoch_dir.join(format!("{SOURCE}.jsonl.index.jsonl"));
        let journal = epoch_dir.join(format!("{SOURCE}.reference-journal-v1.jsonl"));
        for path in [&raw, &index, &journal] {
            fs::write(path, b"{}\n").unwrap();
        }
        let digest = sha256_hex(b"{}\n");
        let mut closed = json!({
            "schema_version": 1,
            "kind": "epoch_closed",
            "source": SOURCE,
            "epoch": 1,
            "run_id": "run-1",
            "started_at_ms": 1,
            "closed_at_ms": 2,
            "epoch_dir": format!("epochs/{epoch_name}"),
            "total_bytes": 9,
            "files": [
                {
                    "kind": "raw_segment",
                    "relative_path": format!("{SOURCE}.jsonl"),
                    "segment": 0,
                    "bytes": 3,
                    "sha256": digest
                },
                {
                    "kind": "raw_index",
                    "relative_path": format!("{SOURCE}.jsonl.index.jsonl"),
                    "bytes": 3,
                    "sha256": digest
                },
                {
                    "kind": "reference_journal",
                    "relative_path": format!("{SOURCE}.reference-journal-v1.jsonl"),
                    "bytes": 3,
                    "sha256": digest
                }
            ]
        });
        let close_path = manifests.join("epoch-00000000000000000001.closed.json");
        fs::write(&close_path, serde_json::to_vec(&closed).unwrap()).unwrap();
        let paths = evidence_paths_for_hint(&directory.path, SOURCE, "run-1", &raw).unwrap();
        assert_eq!(paths.closed_files.as_ref().unwrap().len(), 3);

        closed["unexpected"] = json!(true);
        fs::write(&close_path, serde_json::to_vec(&closed).unwrap()).unwrap();
        assert_eq!(
            evidence_paths_for_hint(&directory.path, SOURCE, "run-1", &raw)
                .unwrap_err()
                .code,
            ReferenceForkRuntimeErrorCode::InvalidRecording
        );
    }

    #[cfg(unix)]
    #[test]
    fn epoch_paths_reject_symlinked_epoch_directory() {
        use std::os::unix::fs::symlink;

        let directory = TestDirectory::new("epoch-symlink");
        let source_root = directory.path.join(".pm-recording-v1").join(SOURCE);
        let epochs = source_root.join("epochs");
        let manifests = source_root.join("manifests");
        fs::create_dir_all(&epochs).unwrap();
        fs::create_dir_all(&manifests).unwrap();
        let real = directory.path.join("real-epoch");
        fs::create_dir(&real).unwrap();
        let epoch_name = "epoch-00000000000000000001-run-1";
        symlink(&real, epochs.join(epoch_name)).unwrap();
        let raw = epochs.join(epoch_name).join(format!("{SOURCE}.jsonl"));
        assert_eq!(
            evidence_paths_for_hint(&directory.path, SOURCE, "run-1", &raw)
                .unwrap_err()
                .code,
            ReferenceForkRuntimeErrorCode::UnsafeEvidencePath
        );
    }

    fn capture_entire_file(path: &Path) -> RangeCapture {
        let bytes = fs::read(path).unwrap();
        let metadata = fs::metadata(path).unwrap();
        let mut hasher = Sha256::new();
        hasher.update(&bytes);
        range_capture(
            path,
            &metadata,
            0,
            bytes.len() as u64,
            bytes.iter().filter(|byte| **byte == b'\n').count() as u64,
            1,
            hasher,
        )
    }

    struct Fixture {
        _directory: TestDirectory,
        paths: EvidencePaths,
        raw_checkpoint: u64,
        root_id: u64,
        _lease: Option<File>,
    }

    impl Fixture {
        fn new() -> Self {
            let directory = TestDirectory::new("fixture");
            let paths = evidence_paths(&directory.path, SOURCE).unwrap();
            let raw_line = RecordingLine::new(
                1_000,
                RecordingKind::WsEvent,
                json!({
                    "event_type": "book",
                    "asset_id": ASSET,
                    "market": CONDITION,
                    "bids": [],
                    "asks": [],
                    "timestamp": "100",
                    "hash": "0000000000000000000000000000000000000000"
                }),
            );
            let raw_json = serde_json::to_vec(&raw_line).unwrap();
            write_json_line(&paths.raw_base, &raw_json);
            let index = RawIndexRecord {
                schema_version: EVIDENCE_SCHEMA_VERSION,
                run_id: RUN_ID.to_owned(),
                raw_record_id: 1,
                gap_epoch: 0,
                segment: 0,
                line: 1,
                raw_sha1: crate::reference_raw_sha1(&raw_json),
            };
            write_serialized_line(&paths.raw_index, &index);

            let state = crate::ReferenceBookState {
                sync_state: crate::ReferenceSyncState::Synced {
                    last_verified_hash: "0000000000000000000000000000000000000000".to_owned(),
                },
                timestamp: Some("100".to_owned()),
                calculated_hash: Some("0000000000000000000000000000000000000000".to_owned()),
                last_verified_hash: Some("0000000000000000000000000000000000000000".to_owned()),
                recovery_incarnation: 1,
                recovery_revision: 1,
            };
            let journal = ReferenceJournalRecord {
                replay_actions: None,
                bootstrap_origin: None,
                mutation_started_at_ms: None,
                schema_version: EVIDENCE_SCHEMA_VERSION,
                run_id: RUN_ID.to_owned(),
                causal_seq: 1,
                asset_id: ASSET.to_owned(),
                condition_id: CONDITION.to_owned(),
                source: crate::ReferenceMutationSource::WsBook,
                disposition: crate::ReferenceDisposition::VerifiedRoot,
                connection_generation: Some(1),
                context: Some(crate::ReferenceCausalContext::Ws(crate::WsCausalContext {
                    raw: crate::RawRecordingReceipt {
                        run_id: RUN_ID.to_owned(),
                        raw_record_id: 1,
                        gap_epoch: 0,
                    },
                    connection_generation: 1,
                    frame_ordinal: 1,
                    event_ordinal: 0,
                    asset_ordinal: 0,
                })),
                before: state.clone(),
                after: state,
                barrier_reason: None,
            };
            write_serialized_line(&paths.journal, &journal);
            Self {
                _directory: directory,
                paths,
                raw_checkpoint: 1,
                root_id: 1,
                _lease: None,
            }
        }

        fn managed(prefix_records: u64, closed: bool) -> Self {
            use std::io::BufWriter;
            let mut fixture = Self::new();
            let root_id = prefix_records + 1;
            let mut raw: RecordingLine =
                serde_json::from_slice(&fs::read(&fixture.paths.raw_base).unwrap()).unwrap();
            let mut index: RawIndexRecord =
                serde_json::from_slice(&fs::read(&fixture.paths.raw_index).unwrap()).unwrap();
            let mut journal: ReferenceJournalRecord =
                serde_json::from_slice(&fs::read(&fixture.paths.journal).unwrap()).unwrap();
            let source_root = fixture
                ._directory
                .path
                .join(".pm-recording-v1")
                .join(SOURCE);
            let epoch_name = format!("epoch-00000000000000000001-{RUN_ID}");
            let epoch_dir = source_root.join("epochs").join(&epoch_name);
            let manifests = source_root.join("manifests");
            fs::create_dir_all(&epoch_dir).unwrap();
            fs::create_dir_all(&manifests).unwrap();
            let start_path = manifests.join("epoch-00000000000000000001.started.json");
            let started = json!({"schema_version":1,"kind":"epoch_started","source":SOURCE,
                "epoch":1,"run_id":RUN_ID,"started_at_ms":1,"epoch_dir":format!("epochs/{epoch_name}")});
            fs::write(&start_path, serde_json::to_vec(&started).unwrap()).unwrap();
            let lease = File::open(&start_path).unwrap();
            lease.lock().unwrap();
            let paths = legacy_evidence_paths(&epoch_dir, SOURCE);
            let mut raw_files = vec![BufWriter::new(File::create(&paths.raw_base).unwrap())];
            if root_id > 3 {
                raw_files.push(BufWriter::new(
                    File::create(raw_segment_path(&paths.raw_base, 1).unwrap()).unwrap(),
                ));
            }
            let mut index_file = BufWriter::new(File::create(&paths.raw_index).unwrap());
            let mut journal_file = BufWriter::new(File::create(&paths.journal).unwrap());
            for id in 1..=root_id {
                let segment = u64::from(root_id > 3 && id >= root_id - 2);
                raw.payload["asset_id"] = json!(if id == root_id { ASSET } else { "unrelated" });
                let raw_json = serde_json::to_vec(&raw).unwrap();
                raw_files[segment as usize].write_all(&raw_json).unwrap();
                raw_files[segment as usize].write_all(b"\n").unwrap();
                index.raw_record_id = id;
                index.segment = segment;
                index.line = if segment == 1 {
                    id - (root_id - 2) + 1
                } else {
                    id
                };
                index.raw_sha1 = crate::reference_raw_sha1(&raw_json);
                serde_json::to_writer(&mut index_file, &index).unwrap();
                index_file.write_all(b"\n").unwrap();
                journal.causal_seq = id;
                journal.asset_id = if id == root_id { ASSET } else { "unrelated" }.to_owned();
                if let Some(crate::ReferenceCausalContext::Ws(context)) = &mut journal.context {
                    context.raw.raw_record_id = id;
                }
                serde_json::to_writer(&mut journal_file, &journal).unwrap();
                journal_file.write_all(b"\n").unwrap();
            }
            for file in &mut raw_files {
                file.flush().unwrap();
            }
            index_file.flush().unwrap();
            journal_file.flush().unwrap();
            fixture.paths = paths;
            fixture.raw_checkpoint = root_id;
            fixture.root_id = root_id;
            fixture._lease = Some(lease);
            if closed {
                let files = std::iter::once((&fixture.paths.raw_index, "raw_index", None))
                    .chain(std::iter::once((
                        &fixture.paths.journal,
                        "reference_journal",
                        None,
                    )))
                    .map(|(path, kind, segment)| file_manifest(path, kind, segment))
                    .chain((0..raw_files.len()).map(|segment| {
                        file_manifest(
                            &raw_segment_path(&fixture.paths.raw_base, segment as u64).unwrap(),
                            "raw_segment",
                            Some(segment),
                        )
                    }))
                    .collect::<Vec<_>>();
                let total: u64 = files
                    .iter()
                    .map(|file| file["bytes"].as_u64().unwrap())
                    .sum();
                let mut manifest = started;
                manifest["kind"] = json!("epoch_closed");
                manifest["closed_at_ms"] = json!(2);
                manifest["total_bytes"] = json!(total);
                manifest["files"] = json!(files);
                fs::write(
                    manifests.join("epoch-00000000000000000001.closed.json"),
                    serde_json::to_vec(&manifest).unwrap(),
                )
                .unwrap();
                fixture._lease.take();
            }
            fixture.paths = evidence_paths_for_hint(
                &fixture._directory.path,
                SOURCE,
                RUN_ID,
                &fixture.paths.raw_base,
            )
            .unwrap();
            fixture
        }

        fn with_unjournaled_target() -> Self {
            Self::with_unjournaled_payload(json!({
                "event_type": "price_change",
                "market": CONDITION,
                "price_changes": [{
                    "asset_id": ASSET,
                    "price": "0.50",
                    "size": "2",
                    "side": "BUY",
                    "hash": "1111111111111111111111111111111111111111"
                }],
                "timestamp": "101"
            }))
        }

        fn with_unjournaled_market_resolved() -> Self {
            Self::with_unjournaled_payload(json!({
                "event_type": "market_resolved",
                "id": "market-event-1",
                "market": CONDITION,
                "assets_ids": [ASSET],
                "winning_asset_id": ASSET,
                "winning_outcome": "Yes",
                "timestamp": "101"
            }))
        }

        fn with_unjournaled_payload(payload: serde_json::Value) -> Self {
            let mut fixture = Self::new();
            let raw_line = RecordingLine::new(2_000, RecordingKind::WsEvent, payload);
            let raw_json = serde_json::to_vec(&raw_line).unwrap();
            append_json_line(&fixture.paths.raw_base, &raw_json);
            let index = RawIndexRecord {
                schema_version: EVIDENCE_SCHEMA_VERSION,
                run_id: RUN_ID.to_owned(),
                raw_record_id: 2,
                gap_epoch: 0,
                segment: 0,
                line: 2,
                raw_sha1: crate::reference_raw_sha1(&raw_json),
            };
            append_serialized_line(&fixture.paths.raw_index, &index);
            fixture.raw_checkpoint = 2;
            fixture
        }

        fn spec(&self, max_scan_bytes: u64) -> ScanSpec {
            ScanSpec {
                paths: self.paths.clone(),
                run_id: RUN_ID.to_owned(),
                raw_gap_epoch: 0,
                raw_checkpoint: self.raw_checkpoint,
                journal_checkpoint: self.root_id,

                raw_scan_from: self.root_id,
                max_raw_id: self.root_id,
                root_causal_seq: self.root_id,
                tail_causal_seq: self.root_id,
                retain_target_journal_through: self.root_id,
                asset_id: ASSET.to_owned(),
                condition_id: CONDITION.to_owned(),
                max_scan_bytes,
            }
        }

        fn bind_closed_files(&mut self) {
            let mut files = BTreeMap::new();
            for path in [
                &self.paths.raw_base,
                &self.paths.raw_index,
                &self.paths.journal,
            ] {
                let bytes = fs::read(path).unwrap();
                files.insert(
                    path.clone(),
                    ClosedEpochFileExpectation {
                        bytes: u64::try_from(bytes.len()).unwrap(),
                        sha256: sha256_hex(&bytes),
                        fingerprint: ClosedFileFingerprint::capture(&fs::metadata(path).unwrap())
                            .unwrap(),
                    },
                );
            }
            self.paths.closed_files = Some(files);
        }
    }

    fn file_manifest(path: &Path, kind: &str, segment: Option<usize>) -> serde_json::Value {
        let mut file = File::open(path).unwrap();
        let mut hasher = Sha256::new();
        let mut buffer = [0; 64 * 1024];
        loop {
            let read = file.read(&mut buffer).unwrap();
            if read == 0 {
                break;
            }
            hasher.update(&buffer[..read]);
        }
        json!({"kind":kind,"relative_path":path.file_name().unwrap().to_str().unwrap(),
            "segment":segment,"bytes":file.metadata().unwrap().len(),"sha256":format!("{:x}",hasher.finalize())})
    }

    fn sha256_hex(bytes: &[u8]) -> String {
        format!("{:x}", Sha256::digest(bytes))
    }

    fn write_serialized_line(path: &Path, value: &impl Serialize) {
        write_json_line(path, &serde_json::to_vec(value).unwrap());
    }

    fn append_serialized_line(path: &Path, value: &impl Serialize) {
        append_json_line(path, &serde_json::to_vec(value).unwrap());
    }

    fn write_json_line(path: &Path, json: &[u8]) {
        let mut file = File::create(path).unwrap();
        file.write_all(json).unwrap();
        file.write_all(b"\n").unwrap();
    }

    fn append_json_line(path: &Path, json: &[u8]) {
        let mut file = OpenOptions::new().append(true).open(path).unwrap();
        file.write_all(json).unwrap();
        file.write_all(b"\n").unwrap();
    }

    struct TestDirectory {
        path: PathBuf,
    }

    impl TestDirectory {
        fn new(label: &str) -> Self {
            static NEXT_DIRECTORY: AtomicU64 = AtomicU64::new(0);
            let nonce = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos();
            let sequence = NEXT_DIRECTORY.fetch_add(1, Ordering::Relaxed);
            let path = std::env::current_dir()
                .unwrap()
                .join("target")
                .join("evidence-io-tests")
                .join(format!("{label}-{}-{nonce}-{sequence}", std::process::id()));
            fs::create_dir_all(&path).unwrap();
            Self { path }
        }
    }

    impl Drop for TestDirectory {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.path);
        }
    }
}
