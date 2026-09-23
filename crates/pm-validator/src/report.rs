use std::collections::{BTreeMap, BTreeSet};
use std::io::{self, Write};

use pm_orderbook::generate_orderbook_summary_hash;
use serde::Serialize;
use thiserror::Error;

use crate::model::{
    ContentComparison, ReferenceForkAcceptanceV2, ReferenceForkCandidate,
    ReferenceForkClassification, ReferenceForkCounts, ReferenceForkProof,
    ReferenceForkReconciliation, ReferenceForkStatus, ReferenceForkSummary, ReportKind,
    RoundCoverage, SoakAssessment, StateContinuity, StateTransition, SummaryReport,
    ValidationEvent, ValidationInspection, ValidationOutcome, Verdict, VerdictCounts,
    REFERENCE_FORK_SCHEMA_VERSION,
};
use crate::reconciliation::{
    validate_reference_fork_classification, ReferenceAssetRead, ReferenceEvidenceGate,
    ReferenceEvidenceGateState, ReferenceForkClassificationValidation, ReferenceLineageStatus,
    ReferenceSyncState,
};

#[derive(Clone, Copy, Debug)]
struct ActiveState {
    verdict: Verdict,
    first_seen_at_ms: u64,
    consecutive_checks: u64,
}

#[derive(Debug)]
struct ActiveRound {
    round: u64,
    started_at_ms: u64,
    catalog_refresh_succeeded: bool,
    expected_asset_ids: BTreeSet<String>,
    checked: BTreeMap<String, ContentComparison>,
    duplicate_asset_ids: BTreeSet<String>,
}

/// Append-only per-run history and cumulative soak statistics.
#[derive(Debug)]
pub struct HistoryTracker {
    run_id: String,
    started_at_ms: u64,
    next_sequence: u64,
    active: BTreeMap<String, ActiveState>,
    counts: VerdictCounts,
    true_drift_episodes: u64,
    longest_completed_true_drift_ms: u64,
    first_true_drift_at_ms: Option<u64>,
    last_true_drift_at_ms: Option<u64>,
    active_round: Option<ActiveRound>,
    latest_round: Option<RoundCoverage>,
}

impl HistoryTracker {
    /// Starts a new report session. Existing JSONL history remains untouched by the writer.
    #[must_use]
    pub fn new(run_id: impl Into<String>, started_at_ms: u64) -> Self {
        Self {
            run_id: run_id.into(),
            started_at_ms,
            next_sequence: 0,
            active: BTreeMap::new(),
            counts: VerdictCounts::default(),
            true_drift_episodes: 0,
            longest_completed_true_drift_ms: 0,
            first_true_drift_at_ms: None,
            last_true_drift_at_ms: None,
            active_round: None,
            latest_round: None,
        }
    }

    /// Freezes the authoritative asset set and catalog health for one validation round.
    pub fn begin_round(
        &mut self,
        round: u64,
        started_at_ms: u64,
        expected_asset_ids: Vec<String>,
        catalog_refresh_succeeded: bool,
    ) {
        self.active_round = Some(ActiveRound {
            round,
            started_at_ms,
            catalog_refresh_succeeded,
            expected_asset_ids: expected_asset_ids.into_iter().collect(),
            checked: BTreeMap::new(),
            duplicate_asset_ids: BTreeSet::new(),
        });
    }

    /// Attaches transition metadata and permanently advances cumulative counters.
    pub fn record(&mut self, round: u64, outcome: ValidationOutcome) -> ValidationEvent {
        let asset_id = outcome.asset_id.clone();
        let now_ms = outcome.checked_at_ms;
        if let Some(active_round) = self
            .active_round
            .as_mut()
            .filter(|active_round| active_round.round == round)
        {
            if active_round.expected_asset_ids.contains(&asset_id) {
                if active_round.checked.contains_key(&asset_id) {
                    active_round.duplicate_asset_ids.insert(asset_id.clone());
                } else {
                    active_round
                        .checked
                        .insert(asset_id.clone(), outcome.content_comparison);
                }
            }
        }
        let previous = self.active.get(&asset_id).copied();
        let (transition, active, previous_duration_ms, recovered_from, recovered_at_ms) =
            match previous {
                None => (
                    StateTransition::Started,
                    ActiveState {
                        verdict: outcome.verdict,
                        first_seen_at_ms: now_ms,
                        consecutive_checks: 1,
                    },
                    None,
                    None,
                    None,
                ),
                Some(previous) if previous.verdict == outcome.verdict => (
                    StateTransition::Continued,
                    ActiveState {
                        consecutive_checks: previous.consecutive_checks.saturating_add(1),
                        ..previous
                    },
                    None,
                    None,
                    None,
                ),
                Some(previous) => {
                    let previous_duration = now_ms.saturating_sub(previous.first_seen_at_ms);
                    if previous.verdict == Verdict::Drift {
                        self.longest_completed_true_drift_ms =
                            self.longest_completed_true_drift_ms.max(previous_duration);
                    }
                    let recovered = verdict_is_content_resolved(outcome.verdict)
                        .then_some(previous.verdict)
                        .filter(|verdict| !verdict_is_content_resolved(*verdict));
                    (
                        if recovered.is_some() {
                            StateTransition::Recovered
                        } else {
                            StateTransition::Changed
                        },
                        ActiveState {
                            verdict: outcome.verdict,
                            first_seen_at_ms: now_ms,
                            consecutive_checks: 1,
                        },
                        Some(previous_duration),
                        recovered,
                        recovered.map(|_| now_ms),
                    )
                }
            };

        if outcome.verdict == Verdict::Drift {
            if previous.is_none_or(|state| state.verdict != Verdict::Drift) {
                self.true_drift_episodes = self.true_drift_episodes.saturating_add(1);
            }
            self.first_true_drift_at_ms.get_or_insert(now_ms);
            self.last_true_drift_at_ms = Some(now_ms);
        }
        self.counts.increment(outcome.verdict);
        self.active.insert(asset_id.clone(), active);
        self.next_sequence = self.next_sequence.saturating_add(1);

        let continuity = StateContinuity {
            transition,
            state_first_seen_at_ms: active.first_seen_at_ms,
            state_duration_ms: now_ms.saturating_sub(active.first_seen_at_ms),
            consecutive_checks: active.consecutive_checks,
            previous_verdict: previous.map(|state| state.verdict),
            previous_state_first_seen_at_ms: previous.map(|state| state.first_seen_at_ms),
            previous_state_duration_ms: previous_duration_ms,
            recovered_from,
            recovered_at_ms,
        };
        ValidationEvent {
            record_type: "validation".to_owned(),
            run_id: self.run_id.clone(),
            event_id: format!("{}:{}", self.run_id, self.next_sequence),
            sequence: self.next_sequence,
            round,
            continuity,
            outcome,
        }
    }

    /// Completes the current round and retains its strict catalog/content coverage evidence.
    pub fn complete_round(&mut self, round: u64, completed_at_ms: u64) -> Option<RoundCoverage> {
        let active_round = self.active_round.take()?;
        if active_round.round != round {
            self.active_round = Some(active_round);
            return None;
        }

        let expected_asset_ids = active_round
            .expected_asset_ids
            .iter()
            .cloned()
            .collect::<Vec<_>>();
        let missing_asset_ids = active_round
            .expected_asset_ids
            .iter()
            .filter(|asset_id| !active_round.checked.contains_key(*asset_id))
            .cloned()
            .collect::<Vec<_>>();
        let non_comparable_asset_ids = active_round
            .checked
            .iter()
            .filter(|(_, comparison)| **comparison == ContentComparison::NotComparable)
            .map(|(asset_id, _)| asset_id.clone())
            .collect::<Vec<_>>();
        let mismatch_asset_ids = active_round
            .checked
            .iter()
            .filter(|(_, comparison)| **comparison == ContentComparison::Mismatch)
            .map(|(asset_id, _)| asset_id.clone())
            .collect::<Vec<_>>();
        let reference_stale_asset_ids = active_round
            .checked
            .iter()
            .filter(|(_, comparison)| **comparison == ContentComparison::ReferenceStale)
            .map(|(asset_id, _)| asset_id.clone())
            .collect::<Vec<_>>();
        let duplicate_asset_ids = active_round
            .duplicate_asset_ids
            .iter()
            .cloned()
            .collect::<Vec<_>>();
        let content_exact_asset_count = active_round
            .checked
            .values()
            .filter(|comparison| **comparison == ContentComparison::Exact)
            .count();
        let content_reference_stale_asset_count = reference_stale_asset_ids.len();
        let content_resolved_asset_count =
            content_exact_asset_count.saturating_add(content_reference_stale_asset_count);
        let content_mismatch_asset_count = mismatch_asset_ids.len();
        let content_comparable_asset_count =
            content_resolved_asset_count.saturating_add(content_mismatch_asset_count);
        let expected_asset_count = expected_asset_ids.len();
        let checked_asset_count = active_round.checked.len();
        let complete = missing_asset_ids.is_empty()
            && duplicate_asset_ids.is_empty()
            && checked_asset_count == expected_asset_count;
        let all_catalog_assets_content_comparable = active_round.catalog_refresh_succeeded
            && expected_asset_count > 0
            && complete
            && content_comparable_asset_count == expected_asset_count
            && non_comparable_asset_ids.is_empty();
        let all_catalog_assets_content_exact = all_catalog_assets_content_comparable
            && content_exact_asset_count == expected_asset_count
            && content_mismatch_asset_count == 0;
        let all_catalog_assets_content_resolved = all_catalog_assets_content_comparable
            && content_resolved_asset_count == expected_asset_count
            && content_mismatch_asset_count == 0;
        let coverage = RoundCoverage {
            round,
            started_at_ms: active_round.started_at_ms,
            completed_at_ms,
            catalog_refresh_succeeded: active_round.catalog_refresh_succeeded,
            expected_asset_ids,
            expected_asset_count,
            checked_asset_count,
            content_comparable_asset_count,
            content_exact_asset_count,
            content_reference_stale_asset_count,
            content_resolved_asset_count,
            content_mismatch_asset_count,
            missing_asset_ids,
            non_comparable_asset_ids,
            reference_stale_asset_ids,
            mismatch_asset_ids,
            duplicate_asset_ids,
            complete,
            all_catalog_assets_content_comparable,
            all_catalog_assets_content_exact,
            all_catalog_assets_content_resolved,
        };
        self.latest_round = Some(coverage.clone());
        Some(coverage)
    }

    /// Builds a directly consumable periodic or final soak report.
    #[must_use]
    pub fn summary(
        &self,
        generated_at_ms: u64,
        rounds_completed: u64,
        report_kind: ReportKind,
    ) -> SummaryReport {
        let total_checks = self
            .counts
            .exact
            .saturating_add(self.counts.reference_stale)
            .saturating_add(self.counts.drift)
            .saturating_add(self.counts.view_dirty)
            .saturating_add(self.counts.view_stale)
            .saturating_add(self.counts.unavailable)
            .saturating_add(self.counts.race_inconclusive);
        let exact_rate = if total_checks == 0 {
            0.0
        } else {
            self.counts.exact as f64 / total_checks as f64
        };
        let mut current_true_drift_assets = Vec::new();
        let mut current_verdicts = BTreeMap::new();
        let mut longest_true_drift_ms = self.longest_completed_true_drift_ms;
        for (asset_id, state) in &self.active {
            current_verdicts.insert(asset_id.clone(), state.verdict);
            if state.verdict == Verdict::Drift {
                current_true_drift_assets.push(asset_id.clone());
                longest_true_drift_ms = longest_true_drift_ms
                    .max(generated_at_ms.saturating_sub(state.first_seen_at_ms));
            }
        }

        let drift_free = self.counts.drift == 0;
        let strict_latest_round_pass = self
            .latest_round
            .as_ref()
            .is_some_and(|round| round.all_catalog_assets_content_resolved);
        SummaryReport {
            record_type: "summary".to_owned(),
            report_kind,
            run_id: self.run_id.clone(),
            started_at_ms: self.started_at_ms,
            generated_at_ms,
            elapsed_ms: generated_at_ms.saturating_sub(self.started_at_ms),
            rounds_completed,
            asset_count: self.active.len(),
            total_checks,
            counts: self.counts,
            exact_rate,
            true_drift_checks: self.counts.drift,
            true_drift_episodes: self.true_drift_episodes,
            longest_true_drift_ms,
            first_true_drift_at_ms: self.first_true_drift_at_ms,
            last_true_drift_at_ms: self.last_true_drift_at_ms,
            current_true_drift_assets,
            current_verdicts,
            latest_round: self.latest_round.clone(),
            soak: SoakAssessment {
                criterion: "non_resync_true_drift_count == 0 and latest catalog round is complete with every asset content-resolved (EXACT or REFERENCE_STALE)".to_owned(),
                non_resync_true_drift_count: self.counts.drift,
                drift_free,
                pass: drift_free && strict_latest_round_pass,
            },
        }
    }
}

fn verdict_is_content_resolved(verdict: Verdict) -> bool {
    matches!(verdict, Verdict::Exact | Verdict::ReferenceStale)
}

#[derive(Debug)]
struct TrackedReferenceFork {
    candidate: ReferenceForkCandidate,
    terminal_status: Option<ReferenceForkStatus>,
    reconciled_classification: Option<ReconciledClassification>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ReconciledClassification {
    UpstreamReferenceFork,
    ExpiredAuthorizedPrefix,
}

/// Append-only, run-local projection of strict DRIFT observations and later proof decisions.
///
/// This tracker deliberately does not mutate [`HistoryTracker`]. A reconciled candidate only
/// changes the independent v2 projection returned by [`Self::summary`].
#[derive(Debug)]
pub struct ReferenceForkTracker {
    run_id: String,
    started_at_ms: u64,
    next_record_sequence: u64,
    candidates: BTreeMap<String, TrackedReferenceFork>,
    original_event_ids: BTreeSet<String>,
    original_sequences: BTreeSet<u64>,
    reconciliation_ids: BTreeSet<String>,
    latest_decision_at_ms: Option<u64>,
}

impl ReferenceForkTracker {
    /// Starts an independent v2 projection for one validator run.
    #[must_use]
    pub fn new(run_id: impl Into<String>, started_at_ms: u64) -> Self {
        Self {
            run_id: run_id.into(),
            started_at_ms,
            next_record_sequence: 0,
            candidates: BTreeMap::new(),
            original_event_ids: BTreeSet::new(),
            original_sequences: BTreeSet::new(),
            reconciliation_ids: BTreeSet::new(),
            latest_decision_at_ms: None,
        }
    }

    /// Retains an eligible strict DRIFT observation without changing the original event.
    ///
    /// Non-DRIFT and non-mismatch observations return `Ok(None)`. A DRIFT/mismatch that does not
    /// carry the exact trusted source documents is rejected rather than receiving a candidate ID.
    pub fn observe_validation(
        &mut self,
        event: &ValidationEvent,
        inspection: &ValidationInspection,
        created_at_ms: u64,
    ) -> Result<Option<ReferenceForkCandidate>, ReferenceForkTrackError> {
        if event.outcome.verdict != Verdict::Drift
            || event.outcome.content_comparison != ContentComparison::Mismatch
        {
            return Ok(None);
        }
        if event.run_id != self.run_id {
            return Err(ReferenceForkTrackError::RunMismatch);
        }
        if event.record_type != "validation" || event.event_id.is_empty() || event.sequence == 0 {
            return Err(ReferenceForkTrackError::InvalidCandidateRecord);
        }
        if created_at_ms < event.outcome.checked_at_ms {
            return Err(ReferenceForkTrackError::StaleRecord);
        }
        if self.original_event_ids.contains(&event.event_id)
            || self.original_sequences.contains(&event.sequence)
        {
            return Err(ReferenceForkTrackError::DuplicateCandidate);
        }
        let identity = eligible_candidate_identity(event, inspection)?;
        self.next_record_sequence = self.next_record_sequence.saturating_add(1);
        let candidate = ReferenceForkCandidate {
            record_type: "reference_fork_candidate".to_owned(),
            schema_version: REFERENCE_FORK_SCHEMA_VERSION,
            run_id: self.run_id.clone(),
            candidate_id: format!(
                "{}:reference-fork-candidate:{}",
                self.run_id, self.next_record_sequence
            ),
            created_at_ms,
            original_event_id: event.event_id.clone(),
            original_sequence: event.sequence,
            original_round: event.round,
            asset_id: event.outcome.asset_id.clone(),
            condition_id: identity.condition_id,
            exchange_timestamp: identity.exchange_timestamp,
            reference_producer_instance_id: inspection
                .view_reference_producer_instance_id
                .clone()
                .filter(|producer| !producer.is_empty()),
            reference_root_causal_seq: inspection
                .view_reference_root_causal_seq
                .filter(|root| *root > 0),
            status: ReferenceForkStatus::Pending,
            inspection: inspection.clone(),
        };
        self.original_event_ids.insert(event.event_id.clone());
        self.original_sequences.insert(event.sequence);
        self.candidates.insert(
            candidate.candidate_id.clone(),
            TrackedReferenceFork {
                candidate: candidate.clone(),
                terminal_status: None,
                reconciled_classification: None,
            },
        );
        Ok(Some(candidate))
    }

    /// Builds and applies one append-only decision for an existing candidate.
    pub fn record_reconciliation(
        &mut self,
        candidate_id: &str,
        decided_at_ms: u64,
        status: ReferenceForkStatus,
        reason_codes: Vec<String>,
        proof: Option<ReferenceForkProof>,
    ) -> Result<ReferenceForkReconciliation, ReferenceForkTrackError> {
        let candidate = self
            .candidates
            .get(candidate_id)
            .ok_or(ReferenceForkTrackError::UnknownCandidate)?
            .candidate
            .clone();
        let record_sequence = self.next_record_sequence.saturating_add(1);
        let reconciliation = ReferenceForkReconciliation {
            record_type: "reference_fork_reconciliation".to_owned(),
            schema_version: REFERENCE_FORK_SCHEMA_VERSION,
            run_id: self.run_id.clone(),
            reconciliation_id: format!(
                "{}:reference-fork-reconciliation:{record_sequence}",
                self.run_id
            ),
            candidate_id: candidate.candidate_id,
            original_event_id: candidate.original_event_id,
            original_sequence: candidate.original_sequence,
            asset_id: candidate.asset_id,
            decided_at_ms,
            status,
            reason_codes,
            proof,
            diagnostic: None,
        };
        self.apply_reconciliation(&reconciliation)?;
        self.next_record_sequence = record_sequence;
        Ok(reconciliation)
    }

    /// Validates and applies a reconciliation record, including records read during an audit.
    ///
    /// A terminal candidate can never be upgraded or finalized twice. Association fields are all
    /// checked against the immutable candidate before any counter changes.
    pub fn apply_reconciliation(
        &mut self,
        reconciliation: &ReferenceForkReconciliation,
    ) -> Result<(), ReferenceForkTrackError> {
        if reconciliation.record_type != "reference_fork_reconciliation"
            || reconciliation.schema_version != REFERENCE_FORK_SCHEMA_VERSION
            || reconciliation.reconciliation_id.is_empty()
        {
            return Err(ReferenceForkTrackError::InvalidReconciliationRecord);
        }
        if reconciliation.run_id != self.run_id {
            return Err(ReferenceForkTrackError::RunMismatch);
        }
        if self
            .reconciliation_ids
            .contains(&reconciliation.reconciliation_id)
        {
            return Err(ReferenceForkTrackError::DuplicateReconciliation);
        }
        let tracked = self
            .candidates
            .get_mut(&reconciliation.candidate_id)
            .ok_or(ReferenceForkTrackError::UnknownCandidate)?;
        if reconciliation.original_event_id != tracked.candidate.original_event_id
            || reconciliation.original_sequence != tracked.candidate.original_sequence
            || reconciliation.asset_id != tracked.candidate.asset_id
        {
            return Err(ReferenceForkTrackError::CandidateAssociationMismatch);
        }
        if reconciliation.decided_at_ms < tracked.candidate.created_at_ms {
            return Err(ReferenceForkTrackError::StaleRecord);
        }
        if tracked.terminal_status.is_some() {
            return Err(ReferenceForkTrackError::AlreadyFinalized);
        }
        validate_reconciliation_payload(&tracked.candidate, reconciliation)?;

        self.reconciliation_ids
            .insert(reconciliation.reconciliation_id.clone());
        self.latest_decision_at_ms = Some(
            self.latest_decision_at_ms
                .unwrap_or_default()
                .max(reconciliation.decided_at_ms),
        );
        if reconciliation.status.is_terminal() {
            tracked.terminal_status = Some(reconciliation.status);
            tracked.reconciled_classification =
                reconciliation
                    .proof
                    .as_ref()
                    .map(|proof| match &proof.classification {
                        ReferenceForkClassification::UpstreamReferenceFork(_) => {
                            ReconciledClassification::UpstreamReferenceFork
                        }
                        ReferenceForkClassification::ExpiredAuthorizedPrefix(_) => {
                            ReconciledClassification::ExpiredAuthorizedPrefix
                        }
                    });
        }
        Ok(())
    }

    /// Returns run-local candidates that can still receive a terminal decision for one asset.
    ///
    /// Clones avoid holding a tracker borrow across asynchronous evidence reads. The ordering is
    /// stable even when candidate IDs grow past one digit.
    #[must_use]
    pub fn pending_candidates_for_asset(&self, asset_id: &str) -> Vec<ReferenceForkCandidate> {
        let mut candidates = self
            .candidates
            .values()
            .filter(|tracked| {
                tracked.candidate.asset_id == asset_id && tracked.terminal_status.is_none()
            })
            .map(|tracked| tracked.candidate.clone())
            .collect::<Vec<_>>();
        candidates.sort_by(|left, right| {
            left.original_sequence
                .cmp(&right.original_sequence)
                .then_with(|| left.candidate_id.cmp(&right.candidate_id))
        });
        candidates
    }

    /// Produces a separate v2 acceptance record while leaving the raw summary untouched.
    #[must_use]
    pub fn summary(
        &self,
        raw_summary: &SummaryReport,
        generated_at_ms: u64,
    ) -> ReferenceForkSummary {
        let counts = self.counts();
        let latest_candidate_at_ms = self
            .candidates
            .values()
            .map(|tracked| tracked.candidate.created_at_ms)
            .max();
        let maximum_original_sequence = self
            .candidates
            .values()
            .map(|tracked| tracked.candidate.original_sequence)
            .max()
            .unwrap_or_default();
        let raw_drift_count = raw_summary.soak.non_resync_true_drift_count;
        let raw_summary_bound = raw_summary.run_id == self.run_id
            && raw_summary.started_at_ms == self.started_at_ms
            && raw_summary.generated_at_ms <= generated_at_ms
            && latest_candidate_at_ms.is_none_or(|at_ms| raw_summary.generated_at_ms >= at_ms)
            && self
                .latest_decision_at_ms
                .is_none_or(|at_ms| generated_at_ms >= at_ms)
            && raw_summary.total_checks >= maximum_original_sequence
            && raw_summary.counts.drift == raw_drift_count
            && raw_drift_count >= counts.candidates;
        let reconciled_benefit = if raw_summary_bound {
            counts.reconciled
        } else {
            0
        };
        let reconciled_upstream_benefit = if raw_summary_bound {
            counts.reconciled_upstream_reference_fork
        } else {
            0
        };
        let reconciled_expired_prefix_benefit = if raw_summary_bound {
            counts.reconciled_expired_authorized_prefix
        } else {
            0
        };
        let effective_drift_count = raw_drift_count.saturating_sub(reconciled_benefit);
        let strict_latest_round_pass = raw_summary
            .latest_round
            .as_ref()
            .is_some_and(|round| round.all_catalog_assets_content_resolved);
        let pass = raw_summary_bound
            && effective_drift_count == 0
            && counts.pending == 0
            && counts.invalid == 0
            && counts.unresolved == 0
            && strict_latest_round_pass;
        ReferenceForkSummary {
            record_type: "reference_fork_summary".to_owned(),
            schema_version: REFERENCE_FORK_SCHEMA_VERSION,
            report_kind: raw_summary.report_kind,
            run_id: self.run_id.clone(),
            started_at_ms: self.started_at_ms,
            generated_at_ms,
            raw_summary_generated_at_ms: raw_summary.generated_at_ms,
            counts,
            acceptance_v2: Some(ReferenceForkAcceptanceV2 {
                criterion: "effective_non_resync_true_drift_count == 0 after independently proven upstream-reference-fork or expired-authorized-prefix reconciliation, no pending/invalid/unresolved candidate, and latest catalog round is content-resolved".to_owned(),
                raw_non_resync_true_drift_count: raw_drift_count,
                reconciled_reference_fork_count: reconciled_benefit,
                reconciled_upstream_reference_fork_count: reconciled_upstream_benefit,
                reconciled_expired_authorized_prefix_count: reconciled_expired_prefix_benefit,
                effective_non_resync_true_drift_count: effective_drift_count,
                pending_reference_fork_count: counts.pending,
                invalid_reference_fork_count: counts.invalid,
                unresolved_reference_fork_count: counts.unresolved,
                raw_summary_bound,
                pass,
            }),
        }
    }

    fn counts(&self) -> ReferenceForkCounts {
        let mut counts = ReferenceForkCounts {
            candidates: self.candidates.len() as u64,
            ..ReferenceForkCounts::default()
        };
        for tracked in self.candidates.values() {
            match tracked.terminal_status {
                None | Some(ReferenceForkStatus::Pending) => {
                    counts.pending = counts.pending.saturating_add(1);
                }
                Some(ReferenceForkStatus::Reconciled) => {
                    counts.reconciled = counts.reconciled.saturating_add(1);
                    match tracked.reconciled_classification {
                        Some(ReconciledClassification::UpstreamReferenceFork) => {
                            counts.reconciled_upstream_reference_fork =
                                counts.reconciled_upstream_reference_fork.saturating_add(1);
                        }
                        Some(ReconciledClassification::ExpiredAuthorizedPrefix) => {
                            counts.reconciled_expired_authorized_prefix = counts
                                .reconciled_expired_authorized_prefix
                                .saturating_add(1);
                        }
                        None => {
                            // A reconciled payload cannot reach this state through the validator,
                            // but imported malformed state must never earn unexplained benefit.
                            counts.reconciled = counts.reconciled.saturating_sub(1);
                            counts.invalid = counts.invalid.saturating_add(1);
                        }
                    }
                }
                Some(ReferenceForkStatus::Invalid) => {
                    counts.invalid = counts.invalid.saturating_add(1);
                }
                Some(ReferenceForkStatus::Unresolved) => {
                    counts.unresolved = counts.unresolved.saturating_add(1);
                }
            }
        }
        counts
    }
}

struct CandidateIdentity {
    condition_id: String,
    exchange_timestamp: String,
}

fn eligible_candidate_identity(
    event: &ValidationEvent,
    inspection: &ValidationInspection,
) -> Result<CandidateIdentity, ReferenceForkTrackError> {
    if inspection.outcome != event.outcome {
        return Err(ReferenceForkTrackError::InspectionMismatch);
    }
    if !inspection.view_snapshot_trusted || !inspection.rest_book_trusted {
        return Err(ReferenceForkTrackError::UntrustedInspection);
    }
    let top = inspection
        .view_top
        .as_ref()
        .ok_or(ReferenceForkTrackError::IncompleteInspection)?;
    let snapshot = inspection
        .view_snapshot
        .as_ref()
        .ok_or(ReferenceForkTrackError::IncompleteInspection)?;
    let rest = inspection
        .rest_book
        .as_ref()
        .ok_or(ReferenceForkTrackError::IncompleteInspection)?;
    let calculated_rest_hash = generate_orderbook_summary_hash(rest)
        .map_err(|_| ReferenceForkTrackError::UntrustedInspection)?;
    let asset_id = event.outcome.asset_id.as_str();
    if top.asset_id != asset_id || snapshot.asset_id != asset_id || rest.asset_id != asset_id {
        return Err(ReferenceForkTrackError::CandidateAssociationMismatch);
    }
    if top.condition_id != snapshot.condition_id || top.condition_id != rest.market {
        return Err(ReferenceForkTrackError::CandidateAssociationMismatch);
    }
    let top_timestamp = top
        .timestamp
        .as_deref()
        .ok_or(ReferenceForkTrackError::IncompleteInspection)?;
    if top_timestamp != snapshot.timestamp
        || top_timestamp != rest.timestamp
        || event.outcome.view_timestamp.as_deref() != Some(top_timestamp)
        || event.outcome.rest_timestamp.as_deref() != Some(top_timestamp)
    {
        return Err(ReferenceForkTrackError::CandidateAssociationMismatch);
    }
    if top.view_version != snapshot.view_version
        || event.outcome.view_version != Some(top.view_version)
    {
        return Err(ReferenceForkTrackError::CandidateAssociationMismatch);
    }
    let ws_hash = top
        .last_verified_hash
        .as_deref()
        .ok_or(ReferenceForkTrackError::IncompleteInspection)?;
    let hashes = &event.outcome.hashes;
    if snapshot.last_verified_hash != ws_hash
        || hashes.view_top_hash.as_deref() != Some(ws_hash)
        || hashes.view_snapshot_hash.as_deref() != Some(ws_hash)
        || hashes.view_top_snapshot_match != Some(true)
        || hashes.rest_reported_hash.as_deref() != Some(rest.hash.as_str())
        || hashes.rest_calculated_hash.as_deref() != Some(rest.hash.as_str())
        || calculated_rest_hash != rest.hash
        || hashes.rest_reported_calculated_match != Some(true)
        || hashes.all_three_match != Some(false)
        || ws_hash == rest.hash
    {
        return Err(ReferenceForkTrackError::UntrustedInspection);
    }
    Ok(CandidateIdentity {
        condition_id: top.condition_id.clone(),
        exchange_timestamp: top_timestamp.to_owned(),
    })
}

fn validate_reconciliation_payload(
    candidate: &ReferenceForkCandidate,
    reconciliation: &ReferenceForkReconciliation,
) -> Result<(), ReferenceForkTrackError> {
    match reconciliation.status {
        ReferenceForkStatus::Reconciled => {
            let proof = reconciliation
                .proof
                .as_ref()
                .ok_or(ReferenceForkTrackError::MissingProof)?;
            let ws_hash = candidate
                .inspection
                .view_top
                .as_ref()
                .and_then(|top| top.last_verified_hash.as_deref())
                .ok_or(ReferenceForkTrackError::IncompleteInspection)?;
            let candidate_rest = candidate
                .inspection
                .rest_book
                .as_ref()
                .ok_or(ReferenceForkTrackError::IncompleteInspection)?;
            let rest_hash = candidate_rest.hash.as_str();
            let calculated_candidate_rest_hash = generate_orderbook_summary_hash(candidate_rest)
                .map_err(|_| ReferenceForkTrackError::InvalidProof)?;
            let candidate_snapshot = candidate
                .inspection
                .view_snapshot
                .as_ref()
                .ok_or(ReferenceForkTrackError::IncompleteInspection)?;
            validate_reference_fork_classification(&ReferenceForkClassificationValidation {
                classification: &proof.classification,
                candidate_snapshot_published_at_ms: candidate_snapshot.published_at_ms,
                candidate_verified_ws_hash_chain: &candidate_snapshot.verified_ws_hash_chain,
                candidate_checked_at_ms: candidate.inspection.outcome.checked_at_ms,
                candidate_timestamp: &candidate.exchange_timestamp,
                ws_hash,
                rest_hash,
                candidate_causal_seq: proof.candidate_causal_seq,
            })
            .map_err(|_| ReferenceForkTrackError::InvalidProof)?;
            let expected_reason = match &proof.classification {
                ReferenceForkClassification::UpstreamReferenceFork(_) => {
                    "independent_upstream_reference_fork_proof"
                }
                ReferenceForkClassification::ExpiredAuthorizedPrefix(_) => {
                    "independent_expired_authorized_prefix_proof"
                }
            };
            let candidate_timestamp = candidate
                .exchange_timestamp
                .parse::<u64>()
                .map_err(|_| ReferenceForkTrackError::InvalidProof)?;
            let convergence_timestamp = proof
                .convergence_timestamp
                .parse::<u64>()
                .map_err(|_| ReferenceForkTrackError::InvalidProof)?;
            let convergence_rest_hash =
                generate_orderbook_summary_hash(&proof.convergence_rest_book)
                    .map_err(|_| ReferenceForkTrackError::InvalidProof)?;
            let evidence_tail_hash = generate_orderbook_summary_hash(&proof.evidence_tail_book)
                .map_err(|_| ReferenceForkTrackError::InvalidProof)?;
            if reconciliation.reason_codes.len() != 1
                || reconciliation.reason_codes[0] != expected_reason
                || proof.candidate_timestamp != candidate.exchange_timestamp
                || candidate.reference_producer_instance_id.as_deref()
                    != Some(proof.producer_instance_id.as_str())
                || candidate.reference_root_causal_seq != Some(proof.root_causal_seq)
                || proof.ws_hash != ws_hash
                || proof.rest_hash != rest_hash
                || calculated_candidate_rest_hash != rest_hash
                || candidate.inspection.outcome.view_version != Some(proof.candidate_view_version)
                || proof.convergence_view_version <= proof.candidate_view_version
                || proof.ws_hash == proof.rest_hash
                || proof.convergence_event_id.is_empty()
                || proof.candidate_view_version == 0
                || proof.convergence_sequence <= candidate.original_sequence
                || proof.convergence_round <= candidate.original_round
                || proof.convergence_checked_at_ms <= candidate.inspection.outcome.checked_at_ms
                || reconciliation.decided_at_ms < proof.convergence_checked_at_ms
                || proof.convergence_rest_book.asset_id != candidate.asset_id
                || proof.convergence_rest_book.market != candidate.condition_id
                || proof.convergence_rest_book.timestamp != proof.convergence_timestamp
                || proof.convergence_rest_book.hash != proof.convergence_hash
                || convergence_rest_hash != proof.convergence_hash
                || proof.evidence_tail_book.asset_id != candidate.asset_id
                || proof.evidence_tail_book.market != candidate.condition_id
                || proof.evidence_tail_book.timestamp != proof.evidence_tail_timestamp
                || proof.evidence_tail_book.hash != proof.evidence_tail_hash
                || evidence_tail_hash != proof.evidence_tail_hash
                || convergence_timestamp <= candidate_timestamp
                || proof.convergence_hash.is_empty()
                || proof.producer_instance_id.is_empty()
                || proof.root_causal_seq > proof.candidate_causal_seq
                || proof.candidate_causal_seq >= proof.convergence_causal_seq
                || proof.convergence_causal_seq > proof.evidence_tail_causal_seq
                || proof.root_raw_record_id > proof.max_raw_record_id
                || (proof.evidence_manifest.schema_version != 5
                    && proof.evidence_tail_raw_record_id < proof.root_raw_record_id)
                || proof.evidence_tail_raw_record_id > proof.max_raw_record_id
                || proof.evidence_view_version <= proof.convergence_view_version
                || !reference_evidence_manifest_matches(
                    candidate,
                    proof,
                    reconciliation.decided_at_ms,
                )
            {
                return Err(ReferenceForkTrackError::InvalidProof);
            }
        }
        ReferenceForkStatus::Pending
        | ReferenceForkStatus::Invalid
        | ReferenceForkStatus::Unresolved => {
            if reconciliation.proof.is_some() {
                return Err(ReferenceForkTrackError::UnexpectedProof);
            }
        }
    }
    Ok(())
}

fn reference_evidence_manifest_matches(
    candidate: &ReferenceForkCandidate,
    proof: &ReferenceForkProof,
    decided_at_ms: u64,
) -> bool {
    let manifest = &proof.evidence_manifest;
    if manifest.schema_version != 5
        && [
            "/evidence/lineage/replay_dependency",
            "/evidence/lineage/root_input",
            "/closed_prefix/prefix/replay_dependency",
            "/closed_prefix/prefix/root_input",
        ]
        .iter()
        .any(|path| {
            manifest
                .asset_first
                .pointer(path)
                .is_some_and(|value| !value.is_null())
                || manifest
                    .asset_second
                    .pointer(path)
                    .is_some_and(|value| !value.is_null())
        })
    {
        return false;
    }
    if manifest.schema_version == 5 && !crate::reconciliation::recovery_root_witness_valid(proof) {
        return false;
    }
    if manifest.schema_version != 5 && manifest.recovery_root.is_some() {
        return false;
    }
    if manifest.schema_version == 4
        || (manifest.schema_version == 5 && manifest.closed_prefix_anchor.is_some())
    {
        return crate::reconciliation::closed_manifest_matches(candidate, proof, decided_at_ms);
    }
    let Ok(gate_first) =
        serde_json::from_value::<ReferenceEvidenceGate>(manifest.gate_first.clone())
    else {
        return false;
    };
    let Ok(gate_second) =
        serde_json::from_value::<ReferenceEvidenceGate>(manifest.gate_second.clone())
    else {
        return false;
    };
    let Ok(asset_first) =
        serde_json::from_value::<ReferenceAssetRead>(manifest.asset_first.clone())
    else {
        return false;
    };
    let Ok(asset_second) =
        serde_json::from_value::<ReferenceAssetRead>(manifest.asset_second.clone())
    else {
        return false;
    };
    let (Some(top), Some(snapshot), Some(evidence)) = (
        asset_first.top.as_ref(),
        asset_first.snapshot.as_ref(),
        asset_first.evidence.as_ref(),
    ) else {
        return false;
    };
    let Some(archive) = asset_first.retired_archive.as_ref() else {
        return false;
    };
    if asset_first.closed_prefix.is_some()
        || asset_second.closed_prefix.is_some()
        || manifest.closed_prefix_anchor.is_some()
    {
        return false;
    }
    let (Some(root_state), Some(tail_state)) = (
        evidence.lineage.root_state.as_ref(),
        evidence.lineage.tail_state.as_ref(),
    ) else {
        return false;
    };
    let state_verified = |state: &crate::reconciliation::ReferenceBookState,
                          timestamp: Option<&str>,
                          hash: Option<&str>| {
        state.timestamp.as_deref() == timestamp
            && state.calculated_hash.as_deref() == hash
            && state.last_verified_hash.as_deref() == hash
            && matches!(
                (&state.sync_state, hash),
                (
                    ReferenceSyncState::Synced { last_verified_hash },
                    Some(expected)
                ) if last_verified_hash == expected
            )
            && state.recovery_incarnation == proof.recovery_incarnation
            && state.recovery_revision == proof.recovery_revision
    };
    let raw = &evidence.journal.raw;
    let expected_raw_name = format!("{}.jsonl", manifest.source);
    let expected_index_name = format!("{}.jsonl.index.jsonl", manifest.source);
    let expected_journal_name = format!("{}.reference-journal-v1.jsonl", manifest.source);
    let paths_valid = raw.base_path.is_absolute()
        && raw.index_path.is_absolute()
        && evidence.journal.path.is_absolute()
        && raw.base_path.parent() == raw.index_path.parent()
        && raw.base_path.parent() == evidence.journal.path.parent()
        && raw.base_path.file_name().and_then(|name| name.to_str())
            == Some(expected_raw_name.as_str())
        && raw.index_path.file_name().and_then(|name| name.to_str())
            == Some(expected_index_name.as_str())
        && evidence
            .journal
            .path
            .file_name()
            .and_then(|name| name.to_str())
            == Some(expected_journal_name.as_str());
    let source_valid = !manifest.source.is_empty()
        && manifest.source.len() <= 64
        && manifest
            .source
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'));
    matches!(manifest.schema_version, 3 | 5)
        && (!manifest.epoch_scoped
            || crate::reconciliation::managed_epoch_path(
                &raw.base_path,
                &proof.producer_instance_id,
            ))
        && source_valid
        && manifest.gate_freshness_ms > 0
        && manifest.gate_first_read_at_ms >= gate_first.published_at_ms
        && manifest.gate_second_read_at_ms >= gate_second.published_at_ms
        && manifest.gate_second_read_at_ms >= manifest.gate_first_read_at_ms
        && manifest.verified_at_ms >= manifest.gate_second_read_at_ms
        && decided_at_ms >= manifest.verified_at_ms
        && manifest.asset_first == manifest.asset_second
        && asset_first == asset_second
        && gate_first.schema_version == 1
        && gate_second.schema_version == 1
        && gate_first.source == manifest.source
        && gate_second.source == manifest.source
        && gate_first.state == ReferenceEvidenceGateState::Ready
        && gate_second.state == ReferenceEvidenceGateState::Ready
        && gate_first.writers_healthy == Some(true)
        && gate_second.writers_healthy == Some(true)
        && gate_first.producer_instance_id == proof.producer_instance_id
        && gate_second.producer_instance_id == proof.producer_instance_id
        && gate_first.global_invalidation_epoch == proof.global_invalidation_epoch
        && gate_second.global_invalidation_epoch == proof.global_invalidation_epoch
        && gate_first.raw_gap_epoch == Some(proof.raw_gap_epoch)
        && gate_second.raw_gap_epoch == Some(proof.raw_gap_epoch)
        && gate_first.published_at_ms >= proof.convergence_checked_at_ms
        && gate_second.published_at_ms >= gate_first.published_at_ms
        && manifest
            .gate_first_read_at_ms
            .saturating_sub(gate_first.published_at_ms)
            <= manifest.gate_freshness_ms
        && manifest
            .gate_second_read_at_ms
            .saturating_sub(gate_second.published_at_ms)
            <= manifest.gate_freshness_ms
        && archive.schema_version == 1
        && archive.source == manifest.source
        && archive.producer_instance_id == proof.producer_instance_id
        && archive.archived_at_ms > 0
        && archive.archived_at_ms == top.published_at_ms
        && archive.archived_at_ms == snapshot.published_at_ms
        && archive.archived_at_ms == evidence.published_at_ms
        && archive.view_version == proof.evidence_view_version
        && archive.root_causal_seq == proof.root_causal_seq
        && valid_sha256_hex(&archive.payload_sha256)
        && top.schema_version == 2
        && snapshot.schema_version == 2
        && evidence.schema_version == 1
        && top.asset_id == candidate.asset_id
        && snapshot.asset_id == candidate.asset_id
        && evidence.asset_id == candidate.asset_id
        && top.condition_id == candidate.condition_id
        && snapshot.condition_id == candidate.condition_id
        && evidence.condition_id == candidate.condition_id
        && top.view_version == proof.evidence_view_version
        && snapshot.view_version == proof.evidence_view_version
        && evidence.view_version == proof.evidence_view_version
        && top.sync_state == crate::model::ViewSyncState::Synced
        && snapshot.sync_state == crate::model::ViewSyncState::Synced
        && top.timestamp.as_deref() == Some(proof.evidence_tail_timestamp.as_str())
        && snapshot.timestamp == proof.evidence_tail_timestamp
        && evidence.timestamp == proof.evidence_tail_timestamp
        && top.last_verified_hash.as_deref() == Some(proof.evidence_tail_hash.as_str())
        && snapshot.last_verified_hash == proof.evidence_tail_hash
        && evidence.last_verified_hash == proof.evidence_tail_hash
        && snapshot.bids == proof.evidence_tail_book.bids
        && snapshot.asks == proof.evidence_tail_book.asks
        && top.best_bid == proof.evidence_tail_book.bids.first().cloned()
        && top.best_ask == proof.evidence_tail_book.asks.first().cloned()
        && top.published_at_ms == snapshot.published_at_ms
        && top.published_at_ms == evidence.published_at_ms
        && evidence.published_at_ms >= evidence.ingress_fence.started_at_ms
        && evidence.ingress_fence.started_at_ms > proof.convergence_checked_at_ms
        && gate_first.published_at_ms >= evidence.published_at_ms
        && gate_second.published_at_ms >= evidence.published_at_ms
        && evidence.producer_instance_id == proof.producer_instance_id
        && evidence.global_invalidation_epoch == proof.global_invalidation_epoch
        && evidence.recovery_token.incarnation == proof.recovery_incarnation
        && evidence.recovery_token.revision == proof.recovery_revision
        && matches!(evidence.lineage.status, ReferenceLineageStatus::Complete)
        && !evidence.lineage.lineage_truncated
        && evidence.lineage.run_id == proof.producer_instance_id
        && evidence.lineage.connection_generation.is_some()
        && evidence.lineage.root_causal_seq == Some(proof.root_causal_seq)
        && evidence.lineage.tail_causal_seq == Some(proof.evidence_tail_causal_seq)
        && evidence.lineage.root_raw_record_id.unwrap_or(0) == proof.root_raw_record_id
        && evidence.lineage.tail_raw_record_id.unwrap_or(0) == proof.evidence_tail_raw_record_id
        && evidence.lineage.max_raw_record_id == Some(proof.max_raw_record_id)
        && evidence.lineage.raw_gap_epoch == Some(proof.raw_gap_epoch)
        && state_verified(
            root_state,
            root_state.timestamp.as_deref(),
            root_state.last_verified_hash.as_deref(),
        )
        && state_verified(
            tail_state,
            Some(proof.evidence_tail_timestamp.as_str()),
            Some(proof.evidence_tail_hash.as_str()),
        )
        && evidence.journal.run_id == proof.producer_instance_id
        && raw.run_id == proof.producer_instance_id
        && evidence.journal.writer_alive
        && raw.writer_alive
        && evidence.journal.accepted_causal_seq == evidence.journal.persisted_causal_seq
        && raw.accepted_record_id == raw.persisted_record_id
        && raw.ingress_started_seq == evidence.ingress_fence.ingress_seq
        && raw.ingress_completed_seq == evidence.ingress_fence.ingress_seq
        && evidence.journal.persisted_causal_seq >= proof.evidence_tail_causal_seq
        && raw.persisted_record_id >= proof.max_raw_record_id
        && raw.gap_epoch == proof.raw_gap_epoch
        && raw.persisted_record_id == manifest.raw_index_scanned_through
        && evidence.journal.persisted_causal_seq == manifest.journal_scanned_through
        && paths_valid
        && manifest.raw_index_sequence_complete
        && manifest.journal_sequence_complete
        && manifest.raw_index_retained_mapping_records > 0
        && manifest.raw_index_retained_target_records > 0
        && manifest.journal_retained_target_records > 0
        && manifest.raw_index_retained_target_records <= manifest.journal_retained_target_records
        && manifest.raw_index_retained_mapping_records
            <= manifest
                .raw_index_scanned_through
                .saturating_sub(manifest.raw_index_scanned_from)
                .saturating_add(1)
        && manifest.journal_retained_target_records
            <= manifest
                .journal_scanned_through
                .saturating_sub(manifest.journal_scanned_from)
                .saturating_add(1)
        && manifest.raw_index_range.covers_sequence(
            manifest.raw_index_scanned_from,
            manifest.raw_index_scanned_through,
            evidence
                .lineage
                .replay_dependency
                .as_ref()
                .and_then(|v| v.min_raw_record_id)
                .unwrap_or(proof.root_raw_record_id),
            manifest.epoch_scoped,
        )
        && manifest.journal_range.covers_sequence(
            manifest.journal_scanned_from,
            manifest.journal_scanned_through,
            evidence
                .lineage
                .replay_dependency
                .as_ref()
                .map(|v| v.origin_causal_seq)
                .unwrap_or(proof.root_causal_seq),
            manifest.epoch_scoped,
        )
        && crate::model::raw_ranges_valid(&manifest.raw_segment_ranges, manifest.epoch_scoped)
}

fn valid_sha256_hex(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || matches!(byte, b'a'..=b'f'))
}

/// Fail-closed validation error for reference-fork append-only records.
#[derive(Clone, Copy, Debug, Error, PartialEq, Eq)]
pub enum ReferenceForkTrackError {
    #[error("reference-fork record belongs to another run")]
    RunMismatch,
    #[error("reference-fork candidate record is malformed")]
    InvalidCandidateRecord,
    #[error("reference-fork candidate duplicates an observed event")]
    DuplicateCandidate,
    #[error("reference-fork candidate inspection differs from its validation event")]
    InspectionMismatch,
    #[error("reference-fork candidate source documents are incomplete")]
    IncompleteInspection,
    #[error("reference-fork candidate source documents are not independently trusted")]
    UntrustedInspection,
    #[error("reference-fork record does not match its immutable candidate")]
    CandidateAssociationMismatch,
    #[error("reference-fork candidate does not exist")]
    UnknownCandidate,
    #[error("reference-fork reconciliation record is malformed or has an unknown schema")]
    InvalidReconciliationRecord,
    #[error("reference-fork reconciliation ID has already been applied")]
    DuplicateReconciliation,
    #[error("reference-fork candidate has already reached a terminal state")]
    AlreadyFinalized,
    #[error("reference-fork record predates the observation it refers to")]
    StaleRecord,
    #[error("RECONCILED requires a proof payload")]
    MissingProof,
    #[error("only RECONCILED may carry a proof payload")]
    UnexpectedProof,
    #[error("reference-fork proof does not match its immutable candidate")]
    InvalidProof,
}

/// Failure while serializing or appending a JSONL record.
#[derive(Debug, Error)]
pub enum JsonlWriteError {
    #[error("failed to serialize JSONL record: {0}")]
    Serialize(#[from] serde_json::Error),
    #[error("failed to append JSONL record: {0}")]
    Io(#[from] io::Error),
}

/// Flush-on-record JSONL writer. Opening the backing file in append mode preserves old events.
pub struct JsonlWriter<W> {
    writer: W,
}

impl<W> JsonlWriter<W>
where
    W: Write,
{
    #[must_use]
    pub fn new(writer: W) -> Self {
        Self { writer }
    }

    /// Writes one compact JSON value followed by a newline, then flushes it.
    pub fn write_record<T>(&mut self, record: &T) -> Result<(), JsonlWriteError>
    where
        T: Serialize,
    {
        serde_json::to_writer(&mut self.writer, record)?;
        self.writer.write_all(b"\n")?;
        self.writer.flush()?;
        Ok(())
    }

    /// Returns the underlying writer after all owned data has been written.
    #[must_use]
    pub fn into_inner(self) -> W {
        self.writer
    }
}

#[cfg(test)]
mod tests {
    use pm_core::types::rest::OrderBookResponse;
    use serde_json::{json, Value};

    use super::*;
    use crate::model::{
        BookDiff, ExpiredAuthorizedPrefixWitness, HashComparison, ReferenceForkChainWitness,
        ReferenceForkClassification, ReferenceForkEvidenceManifest, ReferenceForkRangeWitness,
        ReferenceForkReplayCandidateState, Severity, SourceError, StateContinuity,
        VerifiedWsHashEntry, ViewSnapshotDocument, ViewSyncState, ViewTopDocument,
    };
    use crate::reconciliation::{
        RawRecordingCheckpoint, ReferenceBookState, ReferenceEvidenceDocument,
        ReferenceIngressFence, ReferenceJournalCheckpoint, ReferenceLineageDescriptor,
        ReferenceLineageStatus, ReferenceRecoveryToken, ReferenceSyncState,
    };

    const RUN_ID: &str = "reference-fork-run";
    const ASSET_ID: &str = "asset-1";
    const CONDITION_ID: &str = "condition-1";
    const CANDIDATE_TIMESTAMP: &str = "1000";
    const WS_HASH: &str = "1111111111111111111111111111111111111111";

    fn candidate_rest_book() -> OrderBookResponse {
        let mut rest_book: OrderBookResponse = serde_json::from_value(json!({
            "market": CONDITION_ID,
            "asset_id": ASSET_ID,
            "timestamp": CANDIDATE_TIMESTAMP,
            "hash": "",
            "bids": [{"price": "0.49", "size": "7"}],
            "asks": [{"price": "0.51", "size": "8"}],
            "min_order_size": "1",
            "tick_size": "0.01",
            "neg_risk": false,
            "last_trade_price": "0.5"
        }))
        .expect("candidate REST book");
        rest_book.hash =
            generate_orderbook_summary_hash(&rest_book).expect("candidate REST hashable");
        rest_book
    }

    fn drift_inspection(checked_at_ms: u64) -> ValidationInspection {
        let rest_book = candidate_rest_book();
        let rest_hash = rest_book.hash.clone();
        let outcome = ValidationOutcome {
            asset_id: ASSET_ID.to_owned(),
            started_at_ms: checked_at_ms,
            checked_at_ms,
            elapsed_ms: 1,
            verdict: Verdict::Drift,
            content_comparison: ContentComparison::Mismatch,
            severity: Severity::Critical,
            reason_codes: vec!["content_mismatch".to_owned()],
            timestamp_delta_ms: Some(0),
            exchange_freshness_limit_ms: 5_000,
            publication_freshness_limit_ms: 5_000,
            race_tolerance_ms: 200,
            view_sync_state: Some(ViewSyncState::Synced),
            view_sync_reason: None,
            view_version: Some(42),
            view_timestamp: Some(CANDIDATE_TIMESTAMP.to_owned()),
            view_published_at_ms: Some(checked_at_ms),
            view_snapshot_published_at_ms: Some(checked_at_ms),
            rest_timestamp: Some(CANDIDATE_TIMESTAMP.to_owned()),
            hashes: HashComparison {
                view_top_hash: Some(WS_HASH.to_owned()),
                view_snapshot_hash: Some(WS_HASH.to_owned()),
                rest_reported_hash: Some(rest_hash.clone()),
                rest_calculated_hash: Some(rest_hash),
                view_top_snapshot_match: Some(true),
                rest_reported_calculated_match: Some(true),
                view_rest_reported_match: Some(false),
                view_rest_calculated_match: Some(false),
                all_three_match: Some(false),
            },
            diff: BookDiff::default(),
            source_errors: Vec::<SourceError>::new(),
            catalog_retirement: None,
        };
        let mut value = json!({
            "outcome": outcome,
            "view_snapshot_trusted": true,
            "rest_book_trusted": true,
            "view_reference_producer_instance_id": "producer-1",
            "view_reference_root_causal_seq": 10,
            "view_top": {
                "schema_version": 2,
                "view_version": 42,
                "asset_id": ASSET_ID,
                "condition_id": CONDITION_ID,
                "timestamp": CANDIDATE_TIMESTAMP,
                "published_at_ms": checked_at_ms,
                "sync_state": "Synced",
                "sync_reason": null,
                "dirty_for_ms": null,
                "last_verified_hash": WS_HASH,
                "best_bid": {"price": "0.49", "size": "9"},
                "best_ask": {"price": "0.51", "size": "8"},
                "spread": "0.02"
            },
            "view_snapshot": {
                "schema_version": 2,
                "view_version": 42,
                "asset_id": ASSET_ID,
                "condition_id": CONDITION_ID,
                "timestamp": CANDIDATE_TIMESTAMP,
                "published_at_ms": checked_at_ms,
                "sync_state": "Synced",
                "last_verified_hash": WS_HASH,
                "verified_ws_hash_chain": [{
                    "timestamp": CANDIDATE_TIMESTAMP,
                    "hash": WS_HASH
                }],
                "bids": [{"price": "0.49", "size": "9"}],
                "asks": [{"price": "0.51", "size": "8"}]
            },
            "rest_book": rest_book
        });
        value["outcome"] = serde_json::to_value(outcome).expect("outcome serializes");
        serde_json::from_value(value).expect("valid reference-fork inspection")
    }

    fn validation_event(inspection: &ValidationInspection) -> ValidationEvent {
        ValidationEvent {
            record_type: "validation".to_owned(),
            run_id: RUN_ID.to_owned(),
            event_id: format!("{RUN_ID}:1"),
            sequence: 1,
            round: 1,
            continuity: StateContinuity {
                transition: StateTransition::Started,
                state_first_seen_at_ms: inspection.outcome.checked_at_ms,
                state_duration_ms: 0,
                consecutive_checks: 1,
                previous_verdict: None,
                previous_state_first_seen_at_ms: None,
                previous_state_duration_ms: None,
                recovered_from: None,
                recovered_at_ms: None,
            },
            outcome: inspection.outcome.clone(),
        }
    }

    fn reference_fork_proof() -> ReferenceForkProof {
        let candidate_rest_hash = candidate_rest_book().hash;
        let mut convergence_rest_book: OrderBookResponse = serde_json::from_value(json!({
            "market": CONDITION_ID,
            "asset_id": ASSET_ID,
            "timestamp": "1001",
            "hash": "",
            "bids": [{"price": "0.49", "size": "9"}],
            "asks": [{"price": "0.51", "size": "8"}],
            "min_order_size": "1",
            "tick_size": "0.01",
            "neg_risk": false,
            "last_trade_price": "0.5"
        }))
        .expect("valid convergence REST book");
        convergence_rest_book.hash = generate_orderbook_summary_hash(&convergence_rest_book)
            .expect("convergence REST book is hashable");
        let convergence_hash = convergence_rest_book.hash.clone();
        let published_at_ms = 3_001;
        let top = ViewTopDocument {
            schema_version: 2,
            view_version: 44,
            asset_id: ASSET_ID.to_owned(),
            condition_id: CONDITION_ID.to_owned(),
            timestamp: Some("1001".to_owned()),
            published_at_ms,
            sync_state: ViewSyncState::Synced,
            sync_reason: None,
            dirty_for_ms: None,
            last_verified_hash: Some(convergence_hash.clone()),
            best_bid: convergence_rest_book.bids.first().cloned(),
            best_ask: convergence_rest_book.asks.first().cloned(),
            spread: Some("0.02".parse().expect("valid spread")),
        };
        let snapshot = ViewSnapshotDocument {
            schema_version: 2,
            view_version: 44,
            asset_id: ASSET_ID.to_owned(),
            condition_id: CONDITION_ID.to_owned(),
            timestamp: "1001".to_owned(),
            published_at_ms,
            sync_state: ViewSyncState::Synced,
            last_verified_hash: convergence_hash.clone(),
            verified_ws_hash_chain: Vec::<VerifiedWsHashEntry>::new(),
            bids: convergence_rest_book.bids.clone(),
            asks: convergence_rest_book.asks.clone(),
        };
        let state = ReferenceBookState {
            sync_state: ReferenceSyncState::Synced {
                last_verified_hash: convergence_hash.clone(),
            },
            timestamp: Some("1001".to_owned()),
            calculated_hash: Some(convergence_hash.clone()),
            last_verified_hash: Some(convergence_hash.clone()),
            recovery_incarnation: 2,
            recovery_revision: 7,
        };
        let evidence = ReferenceEvidenceDocument {
            schema_version: 1,
            view_version: 44,
            producer_instance_id: "producer-1".to_owned(),
            asset_id: ASSET_ID.to_owned(),
            condition_id: CONDITION_ID.to_owned(),
            published_at_ms,
            timestamp: "1001".to_owned(),
            last_verified_hash: convergence_hash.clone(),
            recovery_token: ReferenceRecoveryToken {
                incarnation: 2,
                revision: 7,
            },
            global_invalidation_epoch: 3,
            ingress_fence: ReferenceIngressFence {
                started_at_ms: 3_001,
                ingress_seq: 23,
            },
            lineage: ReferenceLineageDescriptor {
                replay_dependency: None,
                root_input: None,
                status: ReferenceLineageStatus::Complete,
                lineage_truncated: false,
                run_id: "producer-1".to_owned(),
                connection_generation: Some(9),
                root_causal_seq: Some(10),
                tail_causal_seq: Some(12),
                root_raw_record_id: Some(20),
                tail_raw_record_id: Some(22),
                max_raw_record_id: Some(22),
                raw_gap_epoch: Some(0),
                root_state: Some(state.clone()),
                tail_state: Some(state),
            },
            journal: ReferenceJournalCheckpoint {
                run_id: "producer-1".to_owned(),
                path: "/evidence/crypto-hourly.reference-journal-v1.jsonl".into(),
                accepted_causal_seq: 12,
                persisted_causal_seq: 12,
                writer_alive: true,
                raw: RawRecordingCheckpoint {
                    run_id: "producer-1".to_owned(),
                    base_path: "/evidence/crypto-hourly.jsonl".into(),
                    index_path: "/evidence/crypto-hourly.jsonl.index.jsonl".into(),
                    accepted_record_id: 23,
                    persisted_record_id: 23,
                    ingress_started_seq: 23,
                    ingress_completed_seq: 23,
                    gap_epoch: 0,
                    writer_alive: true,
                },
            },
        };
        let asset = ReferenceAssetRead {
            closed_prefix: None,
            retired_archive: Some(crate::reconciliation::ReferenceRetiredArchiveIdentity {
                schema_version: 1,
                source: "crypto-hourly".to_owned(),
                producer_instance_id: "producer-1".to_owned(),
                archived_at_ms: published_at_ms,
                view_version: 44,
                root_causal_seq: 10,
                payload_sha256: "1".repeat(64),
            }),
            top: Some(top),
            snapshot: Some(snapshot),
            evidence: Some(evidence),
        };
        let gate = ReferenceEvidenceGate {
            schema_version: 1,
            source: "crypto-hourly".to_owned(),
            producer_instance_id: "producer-1".to_owned(),
            published_at_ms,
            state: ReferenceEvidenceGateState::Ready,
            global_invalidation_epoch: 3,
            raw_gap_epoch: Some(0),
            writers_healthy: Some(true),
        };
        let prefix = ReferenceForkRangeWitness {
            range_start: 0,
            raw_start_line: 0,
            first_device: 1,
            first_inode: 2,
            second_device: 1,
            second_inode: 2,
            range_end_exclusive: 100,
            first_file_len: 100,
            second_file_len: 100,
            range_records: 23,
            first_range_sha256: "1".repeat(64),
            second_range_sha256: "1".repeat(64),
        };
        let evidence_manifest = ReferenceForkEvidenceManifest {
            recovery_root: None,
            closed_prefix_anchor: None,
            schema_version: 3,
            epoch_scoped: false,
            source: "crypto-hourly".to_owned(),
            verified_at_ms: 3_004,
            gate_freshness_ms: 90_000,
            gate_first_read_at_ms: 3_002,
            gate_second_read_at_ms: 3_003,
            gate_first: serde_json::to_value(&gate).expect("gate serializes"),
            gate_second: serde_json::to_value(&gate).expect("gate serializes"),
            asset_first: serde_json::to_value(&asset).expect("asset serializes"),
            asset_second: serde_json::to_value(&asset).expect("asset serializes"),
            raw_index_range: prefix.clone(),
            journal_range: ReferenceForkRangeWitness {
                range_records: 12,
                ..prefix.clone()
            },
            raw_segment_ranges: BTreeMap::from([(
                0,
                ReferenceForkRangeWitness {
                    raw_start_line: 1,
                    ..prefix
                },
            )]),
            raw_index_scanned_from: 1,
            raw_index_scanned_through: 23,
            raw_index_sequence_complete: true,
            raw_index_retained_mapping_records: 3,
            raw_index_retained_target_records: 2,
            journal_scanned_from: 1,
            journal_scanned_through: 12,
            journal_sequence_complete: true,
            journal_retained_target_records: 3,
        };
        ReferenceForkProof {
            classification: ReferenceForkClassification::UpstreamReferenceFork(
                ReferenceForkChainWitness {
                    candidate_snapshot_published_at_ms: 2_000,
                    candidate_verified_ws_hash_chain: vec![VerifiedWsHashEntry {
                        timestamp: CANDIDATE_TIMESTAMP.to_owned(),
                        hash: WS_HASH.to_owned(),
                        proof_created_at_ms: None,
                        valid_until_ms: None,
                    }],
                    replay_candidate_states: vec![ReferenceForkReplayCandidateState {
                        causal_seq: 11,
                        verified_ws_hash_chain: vec![VerifiedWsHashEntry {
                            timestamp: CANDIDATE_TIMESTAMP.to_owned(),
                            hash: WS_HASH.to_owned(),
                            proof_created_at_ms: None,
                            valid_until_ms: None,
                        }],
                    }],
                },
            ),
            producer_instance_id: "producer-1".to_owned(),
            global_invalidation_epoch: 3,
            raw_gap_epoch: 0,
            candidate_view_version: 42,
            convergence_view_version: 43,
            evidence_view_version: 44,
            recovery_incarnation: 2,
            recovery_revision: 7,
            root_causal_seq: 10,
            candidate_causal_seq: 11,
            convergence_causal_seq: 12,
            evidence_tail_causal_seq: 12,
            root_raw_record_id: 20,
            max_raw_record_id: 22,
            evidence_tail_raw_record_id: 22,
            evidence_tail_timestamp: "1001".to_owned(),
            evidence_tail_hash: convergence_hash.clone(),
            evidence_tail_book: convergence_rest_book.clone(),
            candidate_timestamp: CANDIDATE_TIMESTAMP.to_owned(),
            ws_hash: WS_HASH.to_owned(),
            rest_hash: candidate_rest_hash,
            convergence_event_id: format!("{RUN_ID}:2"),
            convergence_sequence: 2,
            convergence_round: 2,
            convergence_checked_at_ms: 3_000,
            convergence_timestamp: "1001".to_owned(),
            convergence_hash: convergence_rest_book.hash.clone(),
            convergence_rest_book,
            evidence_manifest,
        }
    }

    fn expired_drift_inspection() -> ValidationInspection {
        let candidate_rest_hash = candidate_rest_book().hash;
        let mut inspection = drift_inspection(5_100);
        inspection
            .view_snapshot
            .as_mut()
            .expect("snapshot")
            .verified_ws_hash_chain = vec![
            VerifiedWsHashEntry {
                timestamp: CANDIDATE_TIMESTAMP.to_owned(),
                hash: candidate_rest_hash,
                proof_created_at_ms: Some(100),
                valid_until_ms: Some(5_100),
            },
            VerifiedWsHashEntry {
                timestamp: CANDIDATE_TIMESTAMP.to_owned(),
                hash: WS_HASH.to_owned(),
                proof_created_at_ms: None,
                valid_until_ms: None,
            },
        ];
        inspection
    }

    fn expired_reference_fork_proof() -> ReferenceForkProof {
        let candidate_rest_hash = candidate_rest_book().hash;
        let mut proof = reference_fork_proof();
        let candidate_chain = expired_drift_inspection()
            .view_snapshot
            .expect("snapshot")
            .verified_ws_hash_chain;
        let replay_chain = vec![
            VerifiedWsHashEntry {
                timestamp: CANDIDATE_TIMESTAMP.to_owned(),
                hash: candidate_rest_hash,
                proof_created_at_ms: Some(500),
                valid_until_ms: Some(5_500),
            },
            VerifiedWsHashEntry {
                timestamp: CANDIDATE_TIMESTAMP.to_owned(),
                hash: WS_HASH.to_owned(),
                proof_created_at_ms: None,
                valid_until_ms: None,
            },
        ];
        proof.classification =
            ReferenceForkClassification::ExpiredAuthorizedPrefix(ExpiredAuthorizedPrefixWitness {
                chains: ReferenceForkChainWitness {
                    candidate_snapshot_published_at_ms: 5_100,
                    candidate_verified_ws_hash_chain: candidate_chain.clone(),
                    replay_candidate_states: vec![ReferenceForkReplayCandidateState {
                        causal_seq: proof.candidate_causal_seq,
                        verified_ws_hash_chain: replay_chain.clone(),
                    }],
                },
                candidate_match_index: 0,
                replay_match_index: 0,
                candidate_match: candidate_chain[0].clone(),
                replay_match: replay_chain[0].clone(),
            });
        proof.convergence_checked_at_ms = 6_000;
        proof.evidence_manifest.gate_first_read_at_ms = 6_650;
        proof.evidence_manifest.gate_second_read_at_ms = 6_750;
        proof.evidence_manifest.verified_at_ms = 6_800;
        proof.evidence_manifest.gate_first["published_at_ms"] = json!(6_600);
        proof.evidence_manifest.gate_second["published_at_ms"] = json!(6_700);
        for asset in [
            &mut proof.evidence_manifest.asset_first,
            &mut proof.evidence_manifest.asset_second,
        ] {
            asset["retired_archive"]["archived_at_ms"] = json!(6_500);
            asset["top"]["published_at_ms"] = json!(6_500);
            asset["snapshot"]["published_at_ms"] = json!(6_500);
            asset["evidence"]["published_at_ms"] = json!(6_500);
            asset["evidence"]["ingress_fence"]["started_at_ms"] = json!(6_500);
        }
        proof
    }

    fn raw_summary_with_recovered_latest_round() -> SummaryReport {
        let inspection = drift_inspection(2_000);
        let mut history = HistoryTracker::new(RUN_ID, 1_000);
        history.begin_round(1, 1_900, vec![ASSET_ID.to_owned()], true);
        let _ = history.record(1, inspection.outcome.clone());
        let _ = history.complete_round(1, 2_100);

        let mut exact = inspection.outcome;
        exact.started_at_ms = 3_000;
        exact.checked_at_ms = 3_000;
        exact.verdict = Verdict::Exact;
        exact.content_comparison = ContentComparison::Exact;
        history.begin_round(2, 2_900, vec![ASSET_ID.to_owned()], true);
        let _ = history.record(2, exact);
        let _ = history.complete_round(2, 3_100);
        history.summary(4_000, 2, ReportKind::Final)
    }

    fn assert_reference_proof_rejected(proof: ReferenceForkProof) {
        let inspection = drift_inspection(2_000);
        let event = validation_event(&inspection);
        let mut tracker = ReferenceForkTracker::new(RUN_ID, 1_000);
        let candidate = tracker
            .observe_validation(&event, &inspection, 2_001)
            .expect("eligible observation")
            .expect("candidate created");
        assert_eq!(
            tracker.record_reconciliation(
                &candidate.candidate_id,
                4_002,
                ReferenceForkStatus::Reconciled,
                vec!["independent_upstream_reference_fork_proof".to_owned()],
                Some(proof),
            ),
            Err(ReferenceForkTrackError::InvalidProof)
        );
    }

    #[test]
    fn evidence_manifest_and_tail_tampering_cannot_upgrade_a_candidate() {
        let mut tail = reference_fork_proof();
        tail.evidence_tail_book.asks[0].size = "999".parse().expect("valid size");
        assert_reference_proof_rejected(tail);

        let mut gate = reference_fork_proof();
        gate.evidence_manifest.gate_second["producer_instance_id"] = json!("other-producer");
        assert_reference_proof_rejected(gate);

        let mut fence = reference_fork_proof();
        for asset in [
            &mut fence.evidence_manifest.asset_first,
            &mut fence.evidence_manifest.asset_second,
        ] {
            asset["evidence"]["ingress_fence"]["started_at_ms"] = json!(3_000);
        }
        assert_reference_proof_rejected(fence);

        let mut prefix = reference_fork_proof();
        prefix.evidence_manifest.raw_index_range.first_range_sha256 =
            "2222222222222222222222222222222222222222".to_owned();
        assert_reference_proof_rejected(prefix);

        let mut locator = reference_fork_proof();
        locator.root_causal_seq = 9;
        for asset in [
            &mut locator.evidence_manifest.asset_first,
            &mut locator.evidence_manifest.asset_second,
        ] {
            asset["retired_archive"]["root_causal_seq"] = json!(9);
            asset["evidence"]["lineage"]["root_causal_seq"] = json!(9);
        }
        assert_reference_proof_rejected(locator);

        let mut read_time = reference_fork_proof();
        read_time.evidence_manifest.gate_first_read_at_ms = 0;
        assert_reference_proof_rejected(read_time);
    }

    #[test]
    fn range_manifest_versions_fields_and_coordinates_fail_closed() {
        for mutation in [
            "old-schema",
            "scope",
            "from",
            "empty",
            "records",
            "hash",
            "raw-line",
            "index-line",
            "impossible-record-count",
            "legacy-raw-seek",
            "unsealed-intermediate-segment",
        ] {
            let mut proof = reference_fork_proof();
            let manifest = &mut proof.evidence_manifest;
            match mutation {
                "old-schema" => manifest.schema_version = 2,
                "scope" => manifest.epoch_scoped = true,
                "from" => manifest.raw_index_scanned_from = 2,
                "empty" => {
                    manifest.raw_index_range.range_start =
                        manifest.raw_index_range.range_end_exclusive
                }
                "records" => manifest.journal_range.range_records = 1,
                "hash" => {
                    manifest.raw_index_range.first_range_sha256 = "a".repeat(40);
                    manifest.raw_index_range.second_range_sha256 = "a".repeat(40);
                }
                "raw-line" => {
                    manifest
                        .raw_segment_ranges
                        .get_mut(&0)
                        .unwrap()
                        .raw_start_line = 0
                }
                "index-line" => manifest.raw_index_range.raw_start_line = 1,
                "impossible-record-count" => manifest.raw_index_range.range_end_exclusive = 1,
                "legacy-raw-seek" => {
                    let range = manifest.raw_segment_ranges.get_mut(&0).unwrap();
                    range.range_start = 1;
                    range.raw_start_line = 2;
                }
                "unsealed-intermediate-segment" => {
                    let mut raw = manifest.raw_segment_ranges[&0].clone();
                    manifest.raw_segment_ranges.insert(1, raw.clone());
                    raw.first_file_len += 1;
                    raw.second_file_len += 1;
                    manifest.raw_segment_ranges.insert(0, raw);
                }
                _ => unreachable!(),
            }
            assert_reference_proof_rejected(proof);
        }
        for field in [
            "epoch_scoped",
            "raw_index_scanned_from",
            "journal_scanned_from",
        ] {
            let mut proof = serde_json::to_value(reference_fork_proof()).unwrap();
            proof["evidence_manifest"]
                .as_object_mut()
                .unwrap()
                .remove(field);
            assert!(
                serde_json::from_value::<ReferenceForkProof>(proof).is_err(),
                "{field}"
            );
        }
        for field in [
            "range_start",
            "range_end_exclusive",
            "range_records",
            "raw_start_line",
            "first_range_sha256",
        ] {
            let mut proof = serde_json::to_value(reference_fork_proof()).unwrap();
            proof["evidence_manifest"]["raw_index_range"]
                .as_object_mut()
                .unwrap()
                .remove(field);
            assert!(
                serde_json::from_value::<ReferenceForkProof>(proof).is_err(),
                "{field}"
            );
        }
    }

    #[test]
    fn candidate_and_imported_report_recompute_rest_summary_hash() {
        let mut malformed = drift_inspection(2_000);
        malformed.rest_book.as_mut().expect("REST book").bids[0].size =
            "999".parse().expect("valid size");
        let malformed_event = validation_event(&malformed);
        assert_eq!(
            ReferenceForkTracker::new(RUN_ID, 1_000).observe_validation(
                &malformed_event,
                &malformed,
                2_001,
            ),
            Err(ReferenceForkTrackError::UntrustedInspection)
        );

        let inspection = expired_drift_inspection();
        let event = validation_event(&inspection);
        let mut tracker = ReferenceForkTracker::new(RUN_ID, 1_000);
        let candidate = tracker
            .observe_validation(&event, &inspection, 5_101)
            .expect("eligible observation")
            .expect("candidate created");
        tracker
            .candidates
            .get_mut(&candidate.candidate_id)
            .expect("stored candidate")
            .candidate
            .inspection
            .rest_book
            .as_mut()
            .expect("REST book")
            .bids[0]
            .size = "999".parse().expect("valid size");
        assert_eq!(
            tracker.record_reconciliation(
                &candidate.candidate_id,
                7_000,
                ReferenceForkStatus::Reconciled,
                vec!["independent_expired_authorized_prefix_proof".to_owned()],
                Some(expired_reference_fork_proof()),
            ),
            Err(ReferenceForkTrackError::InvalidProof)
        );
    }

    #[test]
    fn reconciled_projection_never_rewrites_raw_drift_or_strict_acceptance() {
        let inspection = drift_inspection(2_000);
        let event = validation_event(&inspection);
        let raw_summary = raw_summary_with_recovered_latest_round();
        let original_raw_summary = raw_summary.clone();
        let original_event = event.clone();
        let mut tracker = ReferenceForkTracker::new(RUN_ID, 1_000);

        let candidate = tracker
            .observe_validation(&event, &inspection, 2_001)
            .expect("eligible observation")
            .expect("candidate created");
        assert_eq!(candidate.status, ReferenceForkStatus::Pending);
        assert_eq!(candidate.original_event_id, event.event_id);
        assert_eq!(candidate.original_sequence, event.sequence);
        assert_eq!(candidate.inspection, inspection);

        let pending = tracker.summary(&raw_summary, 4_001);
        let pending_acceptance = pending.acceptance_v2.expect("v2 acceptance exists");
        assert_eq!(pending.counts.pending, 1);
        assert_eq!(pending_acceptance.effective_non_resync_true_drift_count, 1);
        assert!(!pending_acceptance.pass);

        let decision = tracker
            .record_reconciliation(
                &candidate.candidate_id,
                4_002,
                ReferenceForkStatus::Reconciled,
                vec!["independent_upstream_reference_fork_proof".to_owned()],
                Some(reference_fork_proof()),
            )
            .expect("proof finalizes candidate");
        assert_eq!(decision.original_event_id, original_event.event_id);
        let reconciled = tracker.summary(&raw_summary, 4_003);
        let acceptance = reconciled.acceptance_v2.expect("v2 acceptance exists");

        assert_eq!(raw_summary, original_raw_summary);
        assert_eq!(event, original_event);
        assert_eq!(raw_summary.counts.drift, 1);
        assert_eq!(raw_summary.true_drift_checks, 1);
        assert_eq!(raw_summary.soak.non_resync_true_drift_count, 1);
        assert!(!raw_summary.soak.pass);
        assert_eq!(reconciled.counts.reconciled, 1);
        assert_eq!(reconciled.counts.reconciled_upstream_reference_fork, 1);
        assert_eq!(reconciled.counts.reconciled_expired_authorized_prefix, 0);
        assert_eq!(reconciled.counts.pending, 0);
        assert_eq!(acceptance.raw_non_resync_true_drift_count, 1);
        assert_eq!(acceptance.reconciled_reference_fork_count, 1);
        assert_eq!(acceptance.reconciled_upstream_reference_fork_count, 1);
        assert_eq!(acceptance.reconciled_expired_authorized_prefix_count, 0);
        assert_eq!(acceptance.effective_non_resync_true_drift_count, 0);
        assert!(acceptance.raw_summary_bound);
        assert!(acceptance.pass);
    }

    #[test]
    fn expired_prefix_projection_revalidates_witness_and_preserves_raw_drift() {
        let inspection = expired_drift_inspection();
        let event = validation_event(&inspection);
        let mut tracker = ReferenceForkTracker::new(RUN_ID, 1_000);
        let candidate = tracker
            .observe_validation(&event, &inspection, 5_101)
            .expect("eligible observation")
            .expect("candidate created");
        tracker
            .record_reconciliation(
                &candidate.candidate_id,
                7_000,
                ReferenceForkStatus::Reconciled,
                vec!["independent_expired_authorized_prefix_proof".to_owned()],
                Some(expired_reference_fork_proof()),
            )
            .expect("expired prefix proof closes candidate");
        let mut raw = raw_summary_with_recovered_latest_round();
        raw.generated_at_ms = 8_000;
        let summary = tracker.summary(&raw, 8_100);
        let acceptance = summary.acceptance_v2.expect("acceptance");
        assert_eq!(raw.soak.non_resync_true_drift_count, 1);
        assert_eq!(summary.counts.reconciled, 1);
        assert_eq!(summary.counts.reconciled_upstream_reference_fork, 0);
        assert_eq!(summary.counts.reconciled_expired_authorized_prefix, 1);
        assert_eq!(acceptance.reconciled_reference_fork_count, 1);
        assert_eq!(acceptance.reconciled_upstream_reference_fork_count, 0);
        assert_eq!(acceptance.reconciled_expired_authorized_prefix_count, 1);
        assert_eq!(acceptance.effective_non_resync_true_drift_count, 0);
        assert!(acceptance.pass);
    }

    fn assert_expired_proof_rejected(proof: ReferenceForkProof, reason_codes: Vec<String>) {
        let inspection = expired_drift_inspection();
        let event = validation_event(&inspection);
        let mut tracker = ReferenceForkTracker::new(RUN_ID, 1_000);
        let candidate = tracker
            .observe_validation(&event, &inspection, 5_101)
            .expect("eligible observation")
            .expect("candidate created");
        assert_eq!(
            tracker.record_reconciliation(
                &candidate.candidate_id,
                7_000,
                ReferenceForkStatus::Reconciled,
                reason_codes,
                Some(proof),
            ),
            Err(ReferenceForkTrackError::InvalidProof)
        );
    }

    #[test]
    fn expired_prefix_witness_multiplicity_indices_entries_and_reason_fail_closed() {
        let reason = || vec!["independent_expired_authorized_prefix_proof".to_owned()];

        let mut duplicate_state = expired_reference_fork_proof();
        let ReferenceForkClassification::ExpiredAuthorizedPrefix(witness) =
            &mut duplicate_state.classification
        else {
            unreachable!()
        };
        witness
            .chains
            .replay_candidate_states
            .push(witness.chains.replay_candidate_states[0].clone());
        assert_expired_proof_rejected(duplicate_state, reason());

        let mut empty_replay_chain = expired_reference_fork_proof();
        let ReferenceForkClassification::ExpiredAuthorizedPrefix(witness) =
            &mut empty_replay_chain.classification
        else {
            unreachable!()
        };
        witness.chains.replay_candidate_states[0]
            .verified_ws_hash_chain
            .clear();
        assert_expired_proof_rejected(empty_replay_chain, reason());

        let mut index = expired_reference_fork_proof();
        let ReferenceForkClassification::ExpiredAuthorizedPrefix(witness) =
            &mut index.classification
        else {
            unreachable!()
        };
        witness.candidate_match_index = 1;
        assert_expired_proof_rejected(index, reason());

        let mut entry = expired_reference_fork_proof();
        let ReferenceForkClassification::ExpiredAuthorizedPrefix(witness) =
            &mut entry.classification
        else {
            unreachable!()
        };
        witness.candidate_match.hash = WS_HASH.to_owned();
        assert_expired_proof_rejected(entry, reason());

        assert_expired_proof_rejected(
            expired_reference_fork_proof(),
            vec!["independent_upstream_reference_fork_proof".to_owned()],
        );
    }

    #[test]
    fn absent_locator_candidate_roundtrips_its_actual_serialized_inspection_shape() {
        let mut inspection = drift_inspection(2_000);
        inspection.view_reference_producer_instance_id = None;
        inspection.view_reference_root_causal_seq = None;
        inspection.reference_locator_reason = Some("reference_evidence_missing".to_owned());
        let event = validation_event(&inspection);
        let candidate = ReferenceForkTracker::new(RUN_ID, 1_000)
            .observe_validation(&event, &inspection, 2_001)
            .unwrap()
            .unwrap();
        let serialized = serde_json::to_value(&candidate).unwrap();
        for field in [
            "reference_producer_instance_id",
            "reference_root_causal_seq",
        ] {
            assert!(serialized.as_object().unwrap().contains_key(field));
            assert!(serialized[field].is_null());
        }
        for field in [
            "view_reference_producer_instance_id",
            "view_reference_root_causal_seq",
        ] {
            assert!(!serialized["inspection"]
                .as_object()
                .unwrap()
                .contains_key(field));
        }
        assert_eq!(
            serialized["inspection"]["reference_locator_reason"],
            "reference_evidence_missing"
        );
        assert_eq!(
            serde_json::from_value::<ReferenceForkCandidate>(serialized).unwrap(),
            candidate
        );
    }

    #[test]
    fn duplicate_wrong_asset_and_stale_records_cannot_upgrade_candidate() {
        let inspection = drift_inspection(2_000);
        let event = validation_event(&inspection);
        let mut tracker = ReferenceForkTracker::new(RUN_ID, 1_000);
        let candidate = tracker
            .observe_validation(&event, &inspection, 2_001)
            .expect("eligible observation")
            .expect("candidate created");
        assert_eq!(
            tracker.observe_validation(&event, &inspection, 2_002),
            Err(ReferenceForkTrackError::DuplicateCandidate)
        );

        let pending = tracker
            .record_reconciliation(
                &candidate.candidate_id,
                2_002,
                ReferenceForkStatus::Pending,
                vec!["awaiting_higher_timestamp_convergence".to_owned()],
                None,
            )
            .expect("pending record is appendable");
        let mut wrong_asset = pending.clone();
        wrong_asset.reconciliation_id.push_str(":wrong-asset");
        wrong_asset.asset_id = "other-asset".to_owned();
        wrong_asset.status = ReferenceForkStatus::Reconciled;
        wrong_asset.proof = Some(reference_fork_proof());
        assert_eq!(
            tracker.apply_reconciliation(&wrong_asset),
            Err(ReferenceForkTrackError::CandidateAssociationMismatch)
        );

        let mut stale = pending;
        stale.reconciliation_id.push_str(":stale");
        stale.decided_at_ms = 2_000;
        stale.status = ReferenceForkStatus::Reconciled;
        stale.proof = Some(reference_fork_proof());
        assert_eq!(
            tracker.apply_reconciliation(&stale),
            Err(ReferenceForkTrackError::StaleRecord)
        );

        let terminal = tracker
            .record_reconciliation(
                &candidate.candidate_id,
                4_002,
                ReferenceForkStatus::Reconciled,
                vec!["independent_upstream_reference_fork_proof".to_owned()],
                Some(reference_fork_proof()),
            )
            .expect("valid proof closes candidate");
        let mut duplicate_terminal = terminal;
        duplicate_terminal.reconciliation_id.push_str(":duplicate");
        duplicate_terminal.decided_at_ms = 4_003;
        assert_eq!(
            tracker.apply_reconciliation(&duplicate_terminal),
            Err(ReferenceForkTrackError::AlreadyFinalized)
        );
    }

    #[test]
    fn pending_query_is_asset_scoped_unfinalized_and_sequence_sorted() {
        let inspection = drift_inspection(2_000);
        let mut sequence_ten = validation_event(&inspection);
        sequence_ten.sequence = 10;
        sequence_ten.event_id = format!("{RUN_ID}:10");
        let mut sequence_two = validation_event(&inspection);
        sequence_two.sequence = 2;
        sequence_two.event_id = format!("{RUN_ID}:2");
        let mut tracker = ReferenceForkTracker::new(RUN_ID, 1_000);
        let candidate_ten = tracker
            .observe_validation(&sequence_ten, &inspection, 2_001)
            .expect("eligible observation")
            .expect("candidate created");
        let candidate_two = tracker
            .observe_validation(&sequence_two, &inspection, 2_002)
            .expect("eligible observation")
            .expect("candidate created");

        assert!(tracker
            .pending_candidates_for_asset("other-asset")
            .is_empty());
        assert_eq!(
            tracker
                .pending_candidates_for_asset(ASSET_ID)
                .iter()
                .map(|candidate| candidate.original_sequence)
                .collect::<Vec<_>>(),
            vec![2, 10]
        );

        tracker
            .record_reconciliation(
                &candidate_two.candidate_id,
                2_003,
                ReferenceForkStatus::Invalid,
                vec!["invalid_fixture".to_owned()],
                None,
            )
            .expect("candidate finalized");
        assert_eq!(
            tracker.pending_candidates_for_asset(ASSET_ID),
            vec![candidate_ten]
        );
    }

    #[test]
    fn invalid_unresolved_and_legacy_summaries_remain_fail_closed() {
        let raw_summary = raw_summary_with_recovered_latest_round();
        for status in [
            ReferenceForkStatus::Invalid,
            ReferenceForkStatus::Unresolved,
        ] {
            let inspection = drift_inspection(2_000);
            let event = validation_event(&inspection);
            let mut tracker = ReferenceForkTracker::new(RUN_ID, 1_000);
            let candidate = tracker
                .observe_validation(&event, &inspection, 2_001)
                .expect("eligible observation")
                .expect("candidate created");
            tracker
                .record_reconciliation(
                    &candidate.candidate_id,
                    2_002,
                    status,
                    vec!["proof_not_complete".to_owned()],
                    None,
                )
                .expect("terminal failure record is appendable");
            let summary = tracker.summary(&raw_summary, 4_001);
            let acceptance = summary.acceptance_v2.expect("v2 acceptance exists");
            assert_eq!(acceptance.reconciled_reference_fork_count, 0);
            assert_eq!(acceptance.effective_non_resync_true_drift_count, 1);
            assert!(!acceptance.pass);
        }

        let inspection = drift_inspection(2_000);
        let event = validation_event(&inspection);
        let mut tracker = ReferenceForkTracker::new(RUN_ID, 1_000);
        let candidate = tracker
            .observe_validation(&event, &inspection, 2_001)
            .expect("eligible observation")
            .expect("candidate created");
        tracker
            .record_reconciliation(
                &candidate.candidate_id,
                4_002,
                ReferenceForkStatus::Reconciled,
                vec!["independent_upstream_reference_fork_proof".to_owned()],
                Some(reference_fork_proof()),
            )
            .expect("valid proof closes candidate");

        let mut old_raw_summary = raw_summary.clone();
        old_raw_summary.generated_at_ms = 2_000;
        old_raw_summary.total_checks = 0;
        let stale_projection = tracker.summary(&old_raw_summary, 4_001);
        let stale_acceptance = stale_projection
            .acceptance_v2
            .as_ref()
            .expect("generated projection has acceptance");
        assert!(!stale_acceptance.raw_summary_bound);
        assert_eq!(stale_acceptance.reconciled_reference_fork_count, 0);
        assert_eq!(stale_acceptance.effective_non_resync_true_drift_count, 1);
        assert!(!stale_acceptance.pass);

        let mut legacy_value =
            serde_json::to_value(tracker.summary(&raw_summary, 4_001)).expect("summary serializes");
        legacy_value
            .as_object_mut()
            .expect("summary object")
            .remove("acceptance_v2");
        let legacy: ReferenceForkSummary =
            serde_json::from_value(legacy_value).expect("legacy projection remains readable");
        assert!(legacy.acceptance_v2.is_none());
        assert!(!legacy
            .acceptance_v2
            .is_some_and(|acceptance| acceptance.pass));
    }

    #[test]
    fn wrong_inspection_asset_is_rejected_without_candidate_or_benefit() {
        let mut inspection = drift_inspection(2_000);
        inspection
            .view_snapshot
            .as_mut()
            .expect("snapshot exists")
            .asset_id = "wrong-asset".to_owned();
        let event = validation_event(&inspection);
        let mut original_inspection = inspection.clone();
        original_inspection.outcome = event.outcome.clone();
        assert_eq!(
            ReferenceForkTracker::new(RUN_ID, 1_000).observe_validation(
                &event,
                &original_inspection,
                2_001,
            ),
            Err(ReferenceForkTrackError::CandidateAssociationMismatch)
        );

        let value: Value = serde_json::to_value(event).expect("raw event remains serializable");
        assert_eq!(value["verdict"], "DRIFT");
        assert_eq!(value["content_comparison"], "MISMATCH");
    }
}
