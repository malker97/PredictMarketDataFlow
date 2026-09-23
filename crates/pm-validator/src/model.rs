use std::collections::BTreeMap;

use pm_core::types::rest::OrderBookResponse;
use pm_core::types::{BookLevel, Price};
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Redis materialized-view schema understood by this validator.
pub const VIEW_SCHEMA_VERSION: u8 = 2;

/// Append-only reference-fork report schema emitted beside strict validation records.
pub const REFERENCE_FORK_SCHEMA_VERSION: u8 = 5;

/// Synchronization state carried by the Redis top document.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub enum ViewSyncState {
    Synced,
    Pending,
    Dirty,
    Resyncing,
}

/// Redis top document consumed independently from `pm-marketdata`.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct ViewTopDocument {
    pub schema_version: u8,
    pub view_version: u64,
    pub asset_id: String,
    pub condition_id: String,
    pub timestamp: Option<String>,
    pub published_at_ms: u64,
    pub sync_state: ViewSyncState,
    pub sync_reason: Option<Value>,
    pub dirty_for_ms: Option<u64>,
    pub last_verified_hash: Option<String>,
    pub best_bid: Option<BookLevel>,
    pub best_ask: Option<BookLevel>,
    pub spread: Option<Price>,
}

/// One arrival-ordered WS state retained after full-summary hash authorization.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct VerifiedWsHashEntry {
    /// Exchange timestamp shared by the retained state and current snapshot.
    pub timestamp: String,
    /// Locally recomputed full-summary hash for the retained state.
    pub hash: String,
    /// Prefix-arrival wall time for derived proof; absent for strong proof.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub proof_created_at_ms: Option<u64>,
    /// Exclusive derived-proof deadline; absent for strong proof.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub valid_until_ms: Option<u64>,
}

/// Redis full snapshot document consumed only after its top passes the Synced gate.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct ViewSnapshotDocument {
    pub schema_version: u8,
    pub view_version: u64,
    pub asset_id: String,
    pub condition_id: String,
    pub timestamp: String,
    pub published_at_ms: u64,
    pub sync_state: ViewSyncState,
    pub last_verified_hash: String,
    /// Current-session, current-timestamp verified WS states, oldest to newest.
    #[serde(default)]
    pub verified_ws_hash_chain: Vec<VerifiedWsHashEntry>,
    pub bids: Vec<BookLevel>,
    pub asks: Vec<BookLevel>,
}

/// One mutually exclusive validator result.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum Verdict {
    Exact,
    ReferenceStale,
    Drift,
    ViewDirty,
    ViewStale,
    Unavailable,
    RaceInconclusive,
}

/// Whether two trustworthy, identity- and timestamp-aligned books have equal content.
///
/// Freshness is intentionally independent: a quiet book may be `VIEW_STALE` while its latest
/// materialized content is still exactly equal to the authoritative REST snapshot.
#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ContentComparison {
    /// One side was unavailable/untrusted, or identity/timestamps did not align.
    #[default]
    NotComparable,
    /// Full depth, top of book, and all trusted hashes agree.
    Exact,
    /// Books differ, but REST exactly matches a strictly prior verified WS state.
    ReferenceStale,
    /// Comparable books differ in depth, top of book, or hash.
    Mismatch,
}

/// Operational severity kept separate from verdict semantics.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum Severity {
    Info,
    Warning,
    Error,
    Critical,
}

/// Side associated with a full-depth difference.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Side {
    Bid,
    Ask,
}

/// One price present with a different size, or missing from one source.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct LevelDifference {
    pub side: Side,
    pub price: String,
    pub view_size: Option<String>,
    pub rest_size: Option<String>,
}

/// Complete cross-source and view-internal top/depth diagnostics.
#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq, Serialize)]
pub struct BookDiff {
    pub levels: Vec<LevelDifference>,
    pub view_top_best_bid: Option<BookLevel>,
    pub view_snapshot_best_bid: Option<BookLevel>,
    pub rest_best_bid: Option<BookLevel>,
    pub view_top_best_ask: Option<BookLevel>,
    pub view_snapshot_best_ask: Option<BookLevel>,
    pub rest_best_ask: Option<BookLevel>,
}

/// Values and pairwise results for the required hash comparison.
#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq, Serialize)]
pub struct HashComparison {
    pub view_top_hash: Option<String>,
    pub view_snapshot_hash: Option<String>,
    pub rest_reported_hash: Option<String>,
    pub rest_calculated_hash: Option<String>,
    pub view_top_snapshot_match: Option<bool>,
    pub rest_reported_calculated_match: Option<bool>,
    pub view_rest_reported_match: Option<bool>,
    pub view_rest_calculated_match: Option<bool>,
    pub all_three_match: Option<bool>,
}

/// External source named in an availability diagnostic.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum SourceKind {
    Redis,
    Rest,
}

/// Structured transport, decoding, or reference-integrity failure.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct SourceError {
    pub source: SourceKind,
    pub stage: String,
    pub message: String,
}

/// Result before append-only history metadata is attached.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct ValidationOutcome {
    pub asset_id: String,
    pub started_at_ms: u64,
    pub checked_at_ms: u64,
    pub elapsed_ms: u64,
    pub verdict: Verdict,
    #[serde(default)]
    pub content_comparison: ContentComparison,
    pub severity: Severity,
    pub reason_codes: Vec<String>,
    pub timestamp_delta_ms: Option<u64>,
    #[serde(default)]
    pub exchange_freshness_limit_ms: u64,
    #[serde(default)]
    pub publication_freshness_limit_ms: u64,
    pub race_tolerance_ms: u64,
    pub view_sync_state: Option<ViewSyncState>,
    pub view_sync_reason: Option<Value>,
    pub view_version: Option<u64>,
    pub view_timestamp: Option<String>,
    pub view_published_at_ms: Option<u64>,
    pub view_snapshot_published_at_ms: Option<u64>,
    pub rest_timestamp: Option<String>,
    pub hashes: HashComparison,
    pub diff: BookDiff,
    pub source_errors: Vec<SourceError>,
    /// Verified catalog retirement racing this round; never authorizes book content.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub catalog_retirement: Option<crate::retirement::CatalogRetirementWitness>,
}

/// One validator result plus the exact successfully decoded source documents used for it.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct ValidationInspection {
    pub outcome: ValidationOutcome,
    /// Ephemeral same-read lifecycle capture; only a verified witness enters serialized reports.
    #[serde(skip)]
    pub view_retirement: Option<crate::retirement::RetirementAssetObservation>,
    /// True only after the decoded top/snapshot pair passes every validator invariant.
    #[serde(default)]
    pub view_snapshot_trusted: bool,
    /// True only after the REST book independently passes identity, time, hash, and level checks.
    #[serde(default)]
    pub rest_book_trusted: bool,
    /// Producer identity from reference evidence atomically MGET with the trusted view pair.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub view_reference_producer_instance_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub view_reference_root_causal_seq: Option<u64>,
    /// Non-authoritative explanation when the same-read reference locator is unavailable.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reference_locator_reason: Option<String>,
    pub view_top: Option<ViewTopDocument>,
    pub view_snapshot: Option<ViewSnapshotDocument>,
    pub rest_book: Option<OrderBookResponse>,
}

/// How the current verdict relates to the preceding verdict for this asset.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum StateTransition {
    Started,
    Continued,
    Changed,
    Recovered,
}

/// Continuous-state metadata carried by every append-only event.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct StateContinuity {
    pub transition: StateTransition,
    pub state_first_seen_at_ms: u64,
    pub state_duration_ms: u64,
    pub consecutive_checks: u64,
    pub previous_verdict: Option<Verdict>,
    pub previous_state_first_seen_at_ms: Option<u64>,
    pub previous_state_duration_ms: Option<u64>,
    pub recovered_from: Option<Verdict>,
    pub recovered_at_ms: Option<u64>,
}

/// One validation JSONL record. Every check receives a unique run-local ID.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct ValidationEvent {
    pub record_type: String,
    pub run_id: String,
    pub event_id: String,
    pub sequence: u64,
    pub round: u64,
    pub continuity: StateContinuity,
    #[serde(flatten)]
    pub outcome: ValidationOutcome,
}

/// State of one append-only retrospective reference-fork decision.
///
/// `PENDING` is the only non-terminal state. Every other state is terminal and a later record may
/// not upgrade or otherwise replace it.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ReferenceForkStatus {
    Reconciled,
    Pending,
    Invalid,
    Unresolved,
}

impl ReferenceForkStatus {
    /// Whether the status permanently closes the candidate.
    #[must_use]
    pub const fn is_terminal(self) -> bool {
        !matches!(self, Self::Pending)
    }
}

/// Immutable observation retained before any retrospective proof is attempted.
///
/// The complete inspection is intentionally duplicated into this append-only record. A later
/// verifier must not reconstruct the original candidate from mutable Redis state or a newer REST
/// response.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct ReferenceForkCandidate {
    pub record_type: String,
    pub schema_version: u8,
    pub run_id: String,
    pub candidate_id: String,
    pub created_at_ms: u64,
    pub original_event_id: String,
    pub original_sequence: u64,
    pub original_round: u64,
    pub asset_id: String,
    pub condition_id: String,
    pub exchange_timestamp: String,
    /// Producer-scoped retired archive locator captured with the candidate when available.
    pub reference_producer_instance_id: Option<String>,
    pub reference_root_causal_seq: Option<u64>,
    pub status: ReferenceForkStatus,
    pub inspection: ValidationInspection,
}

/// Exact JSONL byte range used by a proof. Later appends are outside this witness.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ReferenceForkRangeWitness {
    pub first_device: u64,
    pub first_inode: u64,
    pub second_device: u64,
    pub second_inode: u64,
    pub range_start: u64,
    pub range_end_exclusive: u64,
    pub first_file_len: u64,
    pub second_file_len: u64,
    pub range_records: u64,
    /// First physical line for raw segments; zero for logical index/journal ranges.
    pub raw_start_line: u64,
    pub first_range_sha256: String,
    pub second_range_sha256: String,
}

impl ReferenceForkRangeWitness {
    pub(crate) fn valid_raw(&self) -> bool {
        self.valid()
            && self.raw_start_line > 0
            && (self.range_start == 0) == (self.raw_start_line == 1)
            && self
                .raw_start_line
                .checked_add(self.range_records - 1)
                .is_some()
    }
    pub(crate) fn valid(&self) -> bool {
        self.first_device == self.second_device
            && self.first_inode == self.second_inode
            && self.range_start < self.range_end_exclusive
            && self.range_records > 0
            && self.range_records <= self.range_end_exclusive - self.range_start
            && self.first_file_len >= self.range_end_exclusive
            && self.second_file_len >= self.first_file_len
            && self.first_range_sha256.len() == 64
            && self
                .first_range_sha256
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
            && self.first_range_sha256 == self.second_range_sha256
    }

    pub(crate) fn covers_sequence(
        &self,
        from: u64,
        through: u64,
        root: u64,
        epoch_scoped: bool,
    ) -> bool {
        self.valid()
            && self.raw_start_line == 0
            && from > 0
            && from <= through
            && if epoch_scoped {
                from == root && self.range_records == through - from + 1
            } else {
                from == 1 && self.range_start == 0 && self.range_records >= through
            }
    }
}

pub(crate) fn raw_ranges_valid(
    ranges: &BTreeMap<u64, ReferenceForkRangeWitness>,
    epoch_scoped: bool,
) -> bool {
    !ranges.is_empty()
        && ranges.values().enumerate().all(|(index, range)| {
            range.valid_raw()
                && ((epoch_scoped && index == 0)
                    || (range.range_start == 0 && range.raw_start_line == 1))
                && (index + 1 == ranges.len()
                    || (range.range_end_exclusive == range.first_file_len
                        && range.range_end_exclusive == range.second_file_len))
        })
        && ranges
            .keys()
            .zip(ranges.keys().skip(1))
            .all(|(previous, next)| previous.checked_add(1) == Some(*next))
}

/// Bounded, append-only manifest of the mutable Redis fences and exact file ranges that
/// authorized one proof. Full A1/A2 documents are retained because Redis may later retire them.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct ReferenceForkEvidenceManifest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recovery_root: Option<RecoveryRootWitness>,
    pub schema_version: u8,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub closed_prefix_anchor: Option<ClosedPrefixAnchorWitness>,
    pub epoch_scoped: bool,
    pub source: String,
    pub verified_at_ms: u64,
    pub gate_freshness_ms: u64,
    pub gate_first_read_at_ms: u64,
    pub gate_second_read_at_ms: u64,
    pub gate_first: Value,
    pub gate_second: Value,
    pub asset_first: Value,
    pub asset_second: Value,
    pub raw_index_range: ReferenceForkRangeWitness,
    pub journal_range: ReferenceForkRangeWitness,
    pub raw_segment_ranges: BTreeMap<u64, ReferenceForkRangeWitness>,
    pub raw_index_scanned_from: u64,
    pub raw_index_scanned_through: u64,
    pub raw_index_sequence_complete: bool,
    pub raw_index_retained_mapping_records: u64,
    pub raw_index_retained_target_records: u64,
    pub journal_scanned_through: u64,
    pub journal_scanned_from: u64,
    pub journal_sequence_complete: bool,
    pub journal_retained_target_records: u64,
}

/// Manifest5 binds the linear bootstrap origin and actual visible commit C.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct RecoveryRootWitness {
    pub commit_book: OrderBookResponse,
    pub origin_record: Value,
    pub commit_record: Value,
}

/// Independent replay at S, used to check the immutable materialized anchor in manifest4.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ClosedPrefixAnchorWitness {
    pub causal_seq: u64,
    pub journal_record: Value,
    pub book: OrderBookResponse,
    pub verified_ws_hash_chain: Vec<VerifiedWsHashEntry>,
}

/// One replay state that matched the immutable candidate's timestamp and WS hash.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ReferenceForkReplayCandidateState {
    pub causal_seq: u64,
    pub verified_ws_hash_chain: Vec<VerifiedWsHashEntry>,
}

/// Both independently checkable hash-chain sources used to classify one candidate.
///
/// The candidate chain is copied from the immutable validator inspection. Replay states are
/// rebuilt from raw/journal evidence. Their wall-clock proof timestamps intentionally remain
/// independent: only the candidate chain can establish historical expiry.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ReferenceForkChainWitness {
    pub candidate_snapshot_published_at_ms: u64,
    pub candidate_verified_ws_hash_chain: Vec<VerifiedWsHashEntry>,
    /// All replay states that matched the candidate identity. A valid proof requires exactly one;
    /// retaining the list prevents old `rfind`/last-match behavior from being hidden downstream.
    pub replay_candidate_states: Vec<ReferenceForkReplayCandidateState>,
}

/// Exact coordinates of the one derived REST hash in each bounded chain.
///
/// The selected entries are redundant with the full chains by design. Report and soak consumers
/// must recompute the unique indices and compare the entries instead of trusting these fields.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ExpiredAuthorizedPrefixWitness {
    pub chains: ReferenceForkChainWitness,
    pub candidate_match_index: u64,
    pub replay_match_index: u64,
    pub candidate_match: VerifiedWsHashEntry,
    pub replay_match: VerifiedWsHashEntry,
}

/// Mutually exclusive retrospective explanation for one otherwise unchanged raw DRIFT.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(
    tag = "classification",
    content = "witness",
    rename_all = "SCREAMING_SNAKE_CASE",
    deny_unknown_fields
)]
pub enum ReferenceForkClassification {
    /// REST published an independently self-consistent same-timestamp state absent from both
    /// bounded, hash-authorized WS chains.
    UpstreamReferenceFork(ReferenceForkChainWitness),
    /// REST returned a uniquely hash-authorized derived WS prefix after its exclusive 5s window.
    ExpiredAuthorizedPrefix(ExpiredAuthorizedPrefixWitness),
}

/// Independently replayable proof coordinates for one reconciled reference fork.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct ReferenceForkProof {
    pub classification: ReferenceForkClassification,
    pub producer_instance_id: String,
    pub global_invalidation_epoch: u64,
    pub raw_gap_epoch: u64,
    pub candidate_view_version: u64,
    pub convergence_view_version: u64,
    pub evidence_view_version: u64,
    pub recovery_incarnation: u64,
    pub recovery_revision: u64,
    pub root_causal_seq: u64,
    pub candidate_causal_seq: u64,
    pub convergence_causal_seq: u64,
    pub evidence_tail_causal_seq: u64,
    pub root_raw_record_id: u64,
    pub max_raw_record_id: u64,
    pub evidence_tail_raw_record_id: u64,
    pub evidence_tail_timestamp: String,
    pub evidence_tail_hash: String,
    pub evidence_tail_book: OrderBookResponse,
    pub candidate_timestamp: String,
    pub ws_hash: String,
    pub rest_hash: String,
    /// Immutable identity of the later raw validator event that supplied convergence.
    pub convergence_event_id: String,
    pub convergence_sequence: u64,
    pub convergence_round: u64,
    pub convergence_checked_at_ms: u64,
    pub convergence_timestamp: String,
    pub convergence_hash: String,
    /// Full independently hashable REST observation used by the proof.
    pub convergence_rest_book: OrderBookResponse,
    pub evidence_manifest: ReferenceForkEvidenceManifest,
}

/// One append-only status record referring to an immutable reference-fork candidate.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct ReferenceForkReconciliation {
    pub record_type: String,
    pub schema_version: u8,
    pub run_id: String,
    pub reconciliation_id: String,
    pub candidate_id: String,
    pub original_event_id: String,
    pub original_sequence: u64,
    pub asset_id: String,
    pub decided_at_ms: u64,
    pub status: ReferenceForkStatus,
    pub reason_codes: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub proof: Option<ReferenceForkProof>,
    /// Observability only. It never supplies authority to a reconciliation proof.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub diagnostic: Option<Value>,
}

/// Candidate counts used only by the independent v2 acceptance projection.
#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq, Serialize)]
pub struct ReferenceForkCounts {
    pub candidates: u64,
    pub reconciled: u64,
    pub reconciled_upstream_reference_fork: u64,
    pub reconciled_expired_authorized_prefix: u64,
    pub pending: u64,
    pub invalid: u64,
    pub unresolved: u64,
}

/// Reference-fork-aware acceptance kept separate from the original strict soak assessment.
#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq, Serialize)]
pub struct ReferenceForkAcceptanceV2 {
    pub criterion: String,
    pub raw_non_resync_true_drift_count: u64,
    pub reconciled_reference_fork_count: u64,
    pub reconciled_upstream_reference_fork_count: u64,
    pub reconciled_expired_authorized_prefix_count: u64,
    pub effective_non_resync_true_drift_count: u64,
    pub pending_reference_fork_count: u64,
    pub invalid_reference_fork_count: u64,
    pub unresolved_reference_fork_count: u64,
    /// False unless this projection was built from the same, sufficiently recent raw summary.
    pub raw_summary_bound: bool,
    pub pass: bool,
}

/// Periodic or final append-only v2 projection. Missing `acceptance_v2` is fail-closed.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct ReferenceForkSummary {
    pub record_type: String,
    pub schema_version: u8,
    pub report_kind: ReportKind,
    pub run_id: String,
    pub started_at_ms: u64,
    pub generated_at_ms: u64,
    pub raw_summary_generated_at_ms: u64,
    pub counts: ReferenceForkCounts,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub acceptance_v2: Option<ReferenceForkAcceptanceV2>,
}

/// Explicit counters for every mutually exclusive validator result.
#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq, Serialize)]
pub struct VerdictCounts {
    pub exact: u64,
    #[serde(default)]
    pub reference_stale: u64,
    pub drift: u64,
    pub view_dirty: u64,
    pub view_stale: u64,
    pub unavailable: u64,
    pub race_inconclusive: u64,
}

/// Completeness and content evidence for the most recently finished validation round.
#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq, Serialize)]
pub struct RoundCoverage {
    pub round: u64,
    pub started_at_ms: u64,
    pub completed_at_ms: u64,
    pub catalog_refresh_succeeded: bool,
    pub expected_asset_ids: Vec<String>,
    pub expected_asset_count: usize,
    pub checked_asset_count: usize,
    pub content_comparable_asset_count: usize,
    pub content_exact_asset_count: usize,
    #[serde(default)]
    pub content_reference_stale_asset_count: usize,
    #[serde(default)]
    pub content_resolved_asset_count: usize,
    pub content_mismatch_asset_count: usize,
    pub missing_asset_ids: Vec<String>,
    pub non_comparable_asset_ids: Vec<String>,
    #[serde(default)]
    pub reference_stale_asset_ids: Vec<String>,
    pub mismatch_asset_ids: Vec<String>,
    #[serde(default)]
    pub duplicate_asset_ids: Vec<String>,
    pub complete: bool,
    pub all_catalog_assets_content_comparable: bool,
    pub all_catalog_assets_content_exact: bool,
    #[serde(default)]
    pub all_catalog_assets_content_resolved: bool,
}

impl VerdictCounts {
    pub(crate) fn increment(&mut self, verdict: Verdict) {
        match verdict {
            Verdict::Exact => self.exact = self.exact.saturating_add(1),
            Verdict::ReferenceStale => {
                self.reference_stale = self.reference_stale.saturating_add(1);
            }
            Verdict::Drift => self.drift = self.drift.saturating_add(1),
            Verdict::ViewDirty => self.view_dirty = self.view_dirty.saturating_add(1),
            Verdict::ViewStale => self.view_stale = self.view_stale.saturating_add(1),
            Verdict::Unavailable => self.unavailable = self.unavailable.saturating_add(1),
            Verdict::RaceInconclusive => {
                self.race_inconclusive = self.race_inconclusive.saturating_add(1);
            }
        }
    }
}

/// Machine-readable soak acceptance result.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct SoakAssessment {
    pub criterion: String,
    pub non_resync_true_drift_count: u64,
    #[serde(default)]
    pub drift_free: bool,
    pub pass: bool,
}

/// Periodic or final cumulative report for one process run.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ReportKind {
    Periodic,
    Final,
}

/// Cumulative summary written to JSONL and stdout.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct SummaryReport {
    pub record_type: String,
    pub report_kind: ReportKind,
    pub run_id: String,
    pub started_at_ms: u64,
    pub generated_at_ms: u64,
    pub elapsed_ms: u64,
    pub rounds_completed: u64,
    pub asset_count: usize,
    pub total_checks: u64,
    pub counts: VerdictCounts,
    pub exact_rate: f64,
    pub true_drift_checks: u64,
    pub true_drift_episodes: u64,
    pub longest_true_drift_ms: u64,
    pub first_true_drift_at_ms: Option<u64>,
    pub last_true_drift_at_ms: Option<u64>,
    pub current_true_drift_assets: Vec<String>,
    pub current_verdicts: std::collections::BTreeMap<String, Verdict>,
    #[serde(default)]
    pub latest_round: Option<RoundCoverage>,
    pub soak: SoakAssessment,
}
