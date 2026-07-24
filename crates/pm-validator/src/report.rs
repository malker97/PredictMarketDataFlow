use std::collections::{BTreeMap, BTreeSet};
use std::io::{self, Write};

use serde::Serialize;
use thiserror::Error;

use crate::model::{
    ContentComparison, ReportKind, RoundCoverage, SoakAssessment, StateContinuity, StateTransition,
    SummaryReport, ValidationEvent, ValidationOutcome, Verdict, VerdictCounts,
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
