use std::collections::BTreeMap;
use std::io::{self, Write};

use serde::Serialize;
use thiserror::Error;

use crate::model::{
    ReportKind, SoakAssessment, StateContinuity, StateTransition, SummaryReport, ValidationEvent,
    ValidationOutcome, Verdict, VerdictCounts,
};

#[derive(Clone, Copy, Debug)]
struct ActiveState {
    verdict: Verdict,
    first_seen_at_ms: u64,
    consecutive_checks: u64,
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
        }
    }

    /// Attaches transition metadata and permanently advances cumulative counters.
    pub fn record(&mut self, round: u64, outcome: ValidationOutcome) -> ValidationEvent {
        let asset_id = outcome.asset_id.clone();
        let now_ms = outcome.checked_at_ms;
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
                    let recovered = (outcome.verdict == Verdict::Exact)
                        .then_some(previous.verdict)
                        .filter(|verdict| *verdict != Verdict::Exact);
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
            soak: SoakAssessment {
                criterion: "non_resync_true_drift_count == 0".to_owned(),
                non_resync_true_drift_count: self.counts.drift,
                pass: self.counts.drift == 0,
            },
        }
    }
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
