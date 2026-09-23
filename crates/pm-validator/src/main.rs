use std::collections::{BTreeMap, BTreeSet};
use std::env;
use std::error::Error;
use std::fs::OpenOptions;
use std::io::{self, BufWriter, Write};
use std::path::PathBuf;
use std::process::ExitCode;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use pm_validator::retirement::RetirementRoundContext;
use pm_validator::{
    prove_reference_fork_cancellable, ClobBookReader, ClobBookReaderConfig, HistoryTracker,
    JsonlWriter, MirrorValidator, ProofCancellation, ReconciliationFailureReason,
    RedisViewReaderClient, ReferenceForkCandidate, ReferenceForkClassification,
    ReferenceForkConvergence, ReferenceForkObservation, ReferenceForkProofAttempt,
    ReferenceForkProofRequest, ReferenceForkProofResult, ReferenceForkRuntimeErrorCode,
    ReferenceForkStatus, ReferenceForkTracker, ReferenceForkVerification, ReportKind,
    SummaryReport, ValidationEvent, ValidationInspection, ValidatorConfig,
    DEFAULT_EXCHANGE_FRESHNESS_MS, DEFAULT_PUBLICATION_FRESHNESS_MS,
};
#[cfg(test)]
use pm_validator::{retirement::decode_catalog_observation, VIEW_SCHEMA_VERSION};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio::time::{interval, interval_at, Instant, MissedTickBehavior};

const HELP: &str = "\
Independent Redis/CLOB order-book validator

Usage:
  pm-validator --asset TOKEN [--asset TOKEN ...] [options]

Options:
  --asset TOKEN                 Asset to validate; repeatable
  --assets A,B,C                Comma-separated assets
  --catalog-source SOURCE       Load and refresh assets from pm:v2:catalog:SOURCE
  --redis-url URL               Default: redis://127.0.0.1/
  --clob-url URL                Default: https://clob.polymarket.com
  --output PATH                 Append-only JSONL path (default: pm-validator.jsonl)
  --interval-ms N               Validation interval (default: 30000)
  --summary-interval-ms N       Periodic report interval (default: 60000)
  --max-run-secs N             Soft run limit; drain existing proofs before exit (0 disables)
  --exchange-freshness-ms N     Maximum exchange timestamp age (default: 10000)
  --publication-freshness-ms N  Maximum top/snapshot publish age (default: 150000)
  --freshness-ms N              Deprecated compatibility alias; sets both dimensions
  --race-window-ms N            Cross-source timestamp tolerance (default: 5000)
  --redis-timeout-ms N          Per Redis connect/MGET timeout (default: 2000)
  --rest-timeout-ms N           Per REST request timeout (default: 15000)
  --reference-fork-output PATH  Enable append-only v2 reconciliation JSONL
  --reference-evidence-dir PATH Allowlisted marketdata evidence root
  --reference-evidence-freshness-ms N
                                Maximum source-gate age (default: 90000)
  --reference-fork-max-pending N
                                Bounded proof queue capacity (default: 16)
  --reference-fork-max-scan-bytes N
                                Maximum bytes read by one proof (default: 68719476736)
  --reference-fork-retry-base-ms N
                                Initial pending-proof retry delay (default: 1000)
  --reference-fork-retry-max-ms N
                                Maximum pending-proof retry delay (default: 60000)
  --reference-fork-max-pending-age-ms N
                                Maximum candidate pending age (default: 43200000)
  --reference-fork-max-scan-attempts N
                                Maximum filesystem scans per candidate (default: 1)
  --once                        Run exactly one round, then emit the final report
  -h, --help                    Show this help

Environment fallbacks:
  PM_VALIDATOR_ASSETS, PM_VALIDATOR_CATALOG_SOURCE, PM_VALIDATOR_REDIS_URL, PM_VALIDATOR_CLOB_URL,
  PM_VALIDATOR_OUTPUT, PM_VALIDATOR_INTERVAL_MS, PM_VALIDATOR_SUMMARY_INTERVAL_MS,
  PM_VALIDATOR_MAX_RUN_SECS (default: 0),
  PM_VALIDATOR_EXCHANGE_FRESHNESS_MS, PM_VALIDATOR_PUBLICATION_FRESHNESS_MS,
  PM_VALIDATOR_FRESHNESS_MS (deprecated compatibility fallback),
  PM_VALIDATOR_RACE_WINDOW_MS,
  PM_VALIDATOR_REDIS_TIMEOUT_MS, PM_VALIDATOR_REST_TIMEOUT_MS,
  PM_VALIDATOR_REFERENCE_FORK_OUTPUT, PM_VALIDATOR_REFERENCE_EVIDENCE_DIR,
  PM_VALIDATOR_REFERENCE_EVIDENCE_FRESHNESS_MS, PM_VALIDATOR_REFERENCE_FORK_MAX_PENDING,
  PM_VALIDATOR_REFERENCE_FORK_MAX_SCAN_BYTES, PM_VALIDATOR_REFERENCE_FORK_RETRY_BASE_MS,
  PM_VALIDATOR_REFERENCE_FORK_RETRY_MAX_MS, PM_VALIDATOR_REFERENCE_FORK_MAX_PENDING_AGE_MS,
  PM_VALIDATOR_REFERENCE_FORK_MAX_SCAN_ATTEMPTS
";

const DEFAULT_REFERENCE_EVIDENCE_FRESHNESS_MS: u64 = 90_000;
const DEFAULT_REFERENCE_FORK_MAX_PENDING: u64 = 16;
// The scanner is streaming and charges both acquisition and the independent stable-prefix reread.
// A 24h raw run can exceed 2 GiB even though verifier heap use remains bounded.
const DEFAULT_REFERENCE_FORK_MAX_SCAN_BYTES: u64 = 64 * 1024 * 1024 * 1024;
const DEFAULT_REFERENCE_FORK_RETRY_BASE_MS: u64 = 1_000;
const DEFAULT_REFERENCE_FORK_RETRY_MAX_MS: u64 = 60_000;
const DEFAULT_REFERENCE_FORK_MAX_PENDING_AGE_MS: u64 = 12 * 60 * 60 * 1_000;
const DEFAULT_REFERENCE_FORK_MAX_SCAN_ATTEMPTS: u64 = 1;
const REFERENCE_PROOF_RETRY_TICK_MS: u64 = 250;
const MAX_REFERENCE_PROGRESS_RECORDS: u8 = 32;

#[derive(Debug, Default)]
struct ReferenceDiagnosticState {
    records: u8,
    worker_completions: u32,
    last_by_stage: BTreeMap<&'static str, serde_json::Value>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct ReferenceProofRetryPolicy {
    base_ms: u64,
    max_ms: u64,
    max_scan_attempts: u32,
}

#[derive(Debug, Default, PartialEq, Eq)]
struct ReferenceProofAttemptState {
    retry_failures: u32,
    scan_attempts: u32,
    next_retry_at_ms: u64,
    last_reason: Option<String>,
}

#[derive(Debug, PartialEq, Eq)]
enum ProofRetryDecision {
    Backoff { retry_at_ms: u64 },
    ScanAttemptsExhausted,
}

impl ReferenceProofAttemptState {
    fn ready(&self, now_ms: u64) -> bool {
        now_ms >= self.next_retry_at_ms
    }

    fn record_pending(
        &mut self,
        now_ms: u64,
        reason: impl Into<String>,
        file_scan_started: bool,
        policy: ReferenceProofRetryPolicy,
    ) -> ProofRetryDecision {
        self.last_reason = Some(reason.into());
        if file_scan_started {
            self.scan_attempts = self.scan_attempts.saturating_add(1);
            if self.scan_attempts >= policy.max_scan_attempts {
                return ProofRetryDecision::ScanAttemptsExhausted;
            }
        }
        self.retry_failures = self.retry_failures.saturating_add(1);
        let shift = self.retry_failures.saturating_sub(1).min(63);
        let multiplier = 1_u64.checked_shl(shift).unwrap_or(u64::MAX);
        let delay_ms = policy.base_ms.saturating_mul(multiplier).min(policy.max_ms);
        self.next_retry_at_ms = now_ms.saturating_add(delay_ms);
        ProofRetryDecision::Backoff {
            retry_at_ms: self.next_retry_at_ms,
        }
    }
}

#[derive(Debug)]
struct ReferenceForkCli {
    output: PathBuf,
    evidence_dir: PathBuf,
    evidence_freshness: Duration,
    max_pending: usize,
    max_scan_bytes: u64,
    max_pending_age_ms: u64,
    retry_policy: ReferenceProofRetryPolicy,
}

#[derive(Clone, Debug)]
struct ReferenceProofJob {
    candidate: ReferenceForkCandidate,
    convergence: ReferenceForkConvergence,
    expected_producer_instance_id: String,
    expected_root_causal_seq: u64,
}

#[derive(Debug)]
struct ReferenceProofCompletion {
    candidate_id: String,
    result: Result<ReferenceForkProofAttempt, String>,
}

struct ReferenceForkRuntime {
    stop: ProofCancellation,
    writer: JsonlWriter<BufWriter<std::fs::File>>,
    tracker: ReferenceForkTracker,
    job_sender: Option<mpsc::Sender<ReferenceProofJob>>,
    result_receiver: mpsc::UnboundedReceiver<ReferenceProofCompletion>,
    worker: Option<JoinHandle<()>>,
    open_candidates: BTreeSet<String>,
    queued_candidates: BTreeSet<String>,
    retained_candidates: BTreeMap<String, ReferenceForkCandidate>,
    retained_convergences: BTreeMap<String, ReferenceForkConvergence>,
    retained_locators: BTreeMap<String, (String, u64)>,
    candidate_deadlines: BTreeMap<String, u64>,
    attempt_states: BTreeMap<String, ReferenceProofAttemptState>,
    diagnostics: BTreeMap<String, ReferenceDiagnosticState>,
    retry_policy: ReferenceProofRetryPolicy,
    max_pending_age_ms: u64,
    max_pending: usize,
}

fn retain_first_convergence<F>(
    retained: &mut BTreeMap<String, ReferenceForkConvergence>,
    candidate_id: &str,
    build: F,
) -> Option<ReferenceForkConvergence>
where
    F: FnOnce() -> Option<ReferenceForkConvergence>,
{
    if let Some(convergence) = retained.get(candidate_id) {
        return Some(convergence.clone());
    }
    let convergence = build()?;
    retained.insert(candidate_id.to_owned(), convergence.clone());
    Some(convergence)
}

fn proof_job_ready(
    open_candidates: &BTreeSet<String>,
    queued_candidates: &BTreeSet<String>,
    attempt_states: &BTreeMap<String, ReferenceProofAttemptState>,
    candidate_deadlines: &BTreeMap<String, u64>,
    candidate_id: &str,
    now_ms: u64,
) -> bool {
    candidate_completion_allowed(open_candidates, candidate_deadlines, candidate_id, now_ms)
        && !queued_candidates.contains(candidate_id)
        && attempt_states
            .get(candidate_id)
            .is_none_or(|state| state.ready(now_ms))
}

fn candidate_completion_allowed(
    open_candidates: &BTreeSet<String>,
    candidate_deadlines: &BTreeMap<String, u64>,
    candidate_id: &str,
    now_ms: u64,
) -> bool {
    open_candidates.contains(candidate_id)
        && candidate_deadlines
            .get(candidate_id)
            .is_some_and(|deadline_ms| now_ms < *deadline_ms)
}

fn expired_candidate_ids(candidate_deadlines: &BTreeMap<String, u64>, now_ms: u64) -> Vec<String> {
    candidate_deadlines
        .iter()
        .filter_map(|(candidate_id, deadline_ms)| {
            (now_ms >= *deadline_ms).then_some(candidate_id.clone())
        })
        .collect()
}

#[derive(Debug)]
struct Cli {
    assets: Vec<String>,
    catalog_source: Option<String>,
    redis_url: String,
    clob_url: String,
    output: PathBuf,
    interval: Duration,
    summary_interval: Duration,
    max_run: Duration,
    exchange_freshness: Duration,
    publication_freshness: Duration,
    race_window: Duration,
    redis_timeout: Duration,
    rest_timeout: Duration,
    reference_fork: Option<ReferenceForkCli>,
    once: bool,
    legacy_freshness_used: bool,
}

enum CliCommand {
    Run(Box<Cli>),
    Help,
}

struct CatalogAssetReader {
    source: String,
    redis: RedisViewReaderClient,
    publication_freshness_ms: u64,
}

impl CatalogAssetReader {
    fn connect(
        redis_url: &str,
        source: &str,
        operation_timeout: Duration,
        publication_freshness: Duration,
    ) -> Result<Self, Box<dyn Error>> {
        Ok(Self {
            source: source.to_owned(),
            redis: RedisViewReaderClient::new(redis_url, operation_timeout)?,
            publication_freshness_ms: u64::try_from(publication_freshness.as_millis())
                .unwrap_or(u64::MAX),
        })
    }

    async fn read_assets(&self) -> Result<Vec<String>, Box<dyn Error>> {
        Ok(self
            .redis
            .read_catalog_observation(&self.source, self.publication_freshness_ms)
            .await?
            .asset_ids)
    }

    async fn read_round(
        &self,
    ) -> Result<(Vec<String>, Option<RetirementRoundContext>), Box<dyn Error>> {
        // Failure to obtain retirement authority never changes catalog membership or hides errors.
        let identity = self.redis.read_source_identity(&self.source).await.ok();
        let catalog = self
            .redis
            .read_catalog_observation(&self.source, self.publication_freshness_ms)
            .await?;
        let assets = catalog.asset_ids.clone();
        Ok((
            assets,
            identity.map(|identity| RetirementRoundContext { identity, catalog }),
        ))
    }
}

impl ReferenceForkRuntime {
    fn new(
        config: &ReferenceForkCli,
        redis_url: &str,
        redis_timeout: Duration,
        source: &str,
        run_id: &str,
        started_at_ms: u64,
        stop: ProofCancellation,
    ) -> Result<Self, Box<dyn Error>> {
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&config.output)?;
        let redis = RedisViewReaderClient::new(redis_url, redis_timeout)?;
        let (job_sender, mut job_receiver) = mpsc::channel::<ReferenceProofJob>(config.max_pending);
        let (result_sender, result_receiver) = mpsc::unbounded_channel();
        let worker_source = source.to_owned();
        let evidence_root = config.evidence_dir.clone();
        let max_scan_bytes = config.max_scan_bytes;
        let gate_freshness_ms =
            u64::try_from(config.evidence_freshness.as_millis()).unwrap_or(u64::MAX);
        let worker_stop = stop.clone();
        let worker = tokio::spawn(async move {
            while let Some(job) = job_receiver.recv().await {
                let candidate_id = job.candidate.candidate_id.clone();
                let result = match reference_fork_observation(&job.candidate) {
                    Ok(observation) => {
                        let request = ReferenceForkProofRequest {
                            source: worker_source.clone(),
                            expected_producer_instance_id: job.expected_producer_instance_id,
                            expected_root_causal_seq: job.expected_root_causal_seq,
                            evidence_root: evidence_root.clone(),
                            max_scan_bytes,
                            gate_freshness_ms,
                            observation,
                            convergence: job.convergence,
                        };
                        Ok(prove_reference_fork_cancellable(&redis, request, &worker_stop).await)
                    }
                    Err(error) => Err(error),
                };
                if result_sender
                    .send(ReferenceProofCompletion {
                        candidate_id,
                        result,
                    })
                    .is_err()
                {
                    break;
                }
            }
        });
        Ok(Self {
            stop,
            writer: JsonlWriter::new(BufWriter::new(file)),
            tracker: ReferenceForkTracker::new(run_id, started_at_ms),
            job_sender: Some(job_sender),
            result_receiver,
            worker: Some(worker),
            open_candidates: BTreeSet::new(),
            queued_candidates: BTreeSet::new(),
            retained_candidates: BTreeMap::new(),
            retained_convergences: BTreeMap::new(),
            retained_locators: BTreeMap::new(),
            candidate_deadlines: BTreeMap::new(),
            attempt_states: BTreeMap::new(),
            diagnostics: BTreeMap::new(),
            retry_policy: config.retry_policy,
            max_pending_age_ms: config.max_pending_age_ms,
            max_pending: config.max_pending,
        })
    }

    fn observe_validation(
        &mut self,
        event: &ValidationEvent,
        inspection: &ValidationInspection,
    ) -> Result<(), Box<dyn Error>> {
        if self.stop.is_requested() {
            return Ok(());
        }
        let candidate =
            match self
                .tracker
                .observe_validation(event, inspection, unix_timestamp_ms())
            {
                Ok(candidate) => candidate,
                Err(error) => {
                    eprintln!(
                    "pm-validator: raw drift was not eligible for reference-fork proof: {error}"
                );
                    return Ok(());
                }
            };
        let Some(candidate) = candidate else {
            return Ok(());
        };
        self.writer.write_record(&candidate)?;
        if self.open_candidates.len() >= self.max_pending {
            self.record_terminal(
                &candidate.candidate_id,
                ReferenceForkStatus::Unresolved,
                vec!["pending_capacity_exceeded".to_owned()],
                None,
            )?;
        } else {
            self.open_candidates.insert(candidate.candidate_id.clone());
            self.candidate_deadlines.insert(
                candidate.candidate_id.clone(),
                candidate
                    .created_at_ms
                    .saturating_add(self.max_pending_age_ms),
            );
            if let Some(locator) = candidate
                .reference_producer_instance_id
                .clone()
                .zip(candidate.reference_root_causal_seq)
            {
                self.retained_locators
                    .insert(candidate.candidate_id, locator);
            }
        }
        Ok(())
    }

    fn queue_convergences(
        &mut self,
        event: &ValidationEvent,
        inspection: &ValidationInspection,
    ) -> Result<(), Box<dyn Error>> {
        if self.stop.is_requested() {
            return Ok(());
        }
        let candidates = self
            .tracker
            .pending_candidates_for_asset(&inspection.outcome.asset_id);
        let mut first_convergences_without_producer = Vec::new();
        for candidate in candidates {
            if !self.open_candidates.contains(&candidate.candidate_id) {
                continue;
            }
            let had_convergence = self
                .retained_convergences
                .contains_key(&candidate.candidate_id);
            let mut rejection = None;
            let Some(convergence) = retain_first_convergence(
                &mut self.retained_convergences,
                &candidate.candidate_id,
                || match reference_fork_convergence(&candidate, event, inspection) {
                    Ok(convergence) => Some(convergence),
                    Err(reason) => {
                        rejection = Some(reason);
                        None
                    }
                },
            ) else {
                self.write_progress(
                    &candidate.candidate_id,
                    "convergence_admission",
                    vec![rejection.unwrap_or("convergence_unavailable").to_owned()],
                    serde_json::json!({"event_id":event.event_id, "round":event.round,
                        "verdict":inspection.outcome.verdict,
                        "content_comparison":inspection.outcome.content_comparison,
                        "view_timestamp":inspection.outcome.view_timestamp,
                        "view_version":inspection.outcome.view_version}),
                )?;
                continue;
            };
            if !had_convergence {
                self.write_progress(
                    &candidate.candidate_id,
                    "convergence_admission",
                    vec!["convergence_retained".to_owned()],
                    serde_json::json!({"event_id":convergence.validation_event_id,
                        "sequence":convergence.validation_sequence,
                        "round":convergence.validation_round,
                        "checked_at_ms":convergence.checked_at_ms,
                        "view_version":convergence.view_version,
                        "rest_book":convergence.rest_book}),
                )?;
            }
            self.retained_candidates
                .entry(candidate.candidate_id.clone())
                .or_insert(candidate.clone());
            if let Some(locator) = candidate
                .reference_producer_instance_id
                .clone()
                .zip(candidate.reference_root_causal_seq)
            {
                self.retained_locators
                    .entry(candidate.candidate_id.clone())
                    .or_insert(locator);
            } else if !had_convergence
                && !self.retained_locators.contains_key(&candidate.candidate_id)
            {
                first_convergences_without_producer.push(candidate.candidate_id);
            }
        }
        for candidate_id in first_convergences_without_producer {
            self.record_terminal(
                &candidate_id,
                ReferenceForkStatus::Unresolved,
                vec!["producer_locator_unavailable".to_owned()],
                None,
            )?;
        }
        self.queue_ready_retries(unix_timestamp_ms())
    }

    fn queue_ready_retries(&mut self, now_ms: u64) -> Result<(), Box<dyn Error>> {
        if self.stop.is_requested() {
            return Ok(());
        }
        self.expire_pending_candidates(now_ms)?;
        let candidate_ids = self
            .retained_candidates
            .keys()
            .filter(|candidate_id| {
                proof_job_ready(
                    &self.open_candidates,
                    &self.queued_candidates,
                    &self.attempt_states,
                    &self.candidate_deadlines,
                    candidate_id,
                    now_ms,
                )
            })
            .cloned()
            .collect::<Vec<_>>();
        let mut worker_closed = Vec::new();
        for candidate_id in candidate_ids {
            let Some(sender) = self.job_sender.as_ref() else {
                worker_closed.push(candidate_id);
                continue;
            };
            let Some(candidate) = self.retained_candidates.get(&candidate_id).cloned() else {
                continue;
            };
            let Some(convergence) = self.retained_convergences.get(&candidate_id).cloned() else {
                continue;
            };
            let Some((expected_producer_instance_id, expected_root_causal_seq)) =
                self.retained_locators.get(&candidate_id).cloned()
            else {
                continue;
            };
            match sender.try_send(ReferenceProofJob {
                candidate,
                convergence,
                expected_producer_instance_id,
                expected_root_causal_seq,
            }) {
                Ok(()) => {
                    self.queued_candidates.insert(candidate_id.clone());
                    self.write_progress(
                        &candidate_id,
                        "queue",
                        vec!["proof_job_queued".to_owned()],
                        serde_json::json!({"convergence_event_id":self.retained_convergences
                            .get(&candidate_id).map(|value| &value.validation_event_id)}),
                    )?;
                }
                Err(mpsc::error::TrySendError::Full(_)) => {
                    // Keep the immutable job Pending. The independent retry tick will try again.
                    self.write_progress(
                        &candidate_id,
                        "queue",
                        vec!["proof_queue_full".to_owned()],
                        serde_json::json!({}),
                    )?;
                }
                Err(mpsc::error::TrySendError::Closed(_)) => {
                    worker_closed.push(candidate_id);
                }
            }
        }
        for candidate_id in worker_closed {
            self.record_terminal(
                &candidate_id,
                ReferenceForkStatus::Unresolved,
                vec!["proof_worker_closed".to_owned()],
                None,
            )?;
        }
        Ok(())
    }

    fn expire_pending_candidates(&mut self, now_ms: u64) -> Result<(), Box<dyn Error>> {
        for candidate_id in expired_candidate_ids(&self.candidate_deadlines, now_ms) {
            self.record_terminal(
                &candidate_id,
                ReferenceForkStatus::Unresolved,
                vec!["proof_pending_deadline_exceeded".to_owned()],
                None,
            )?;
        }
        Ok(())
    }

    fn drain_results(&mut self) -> Result<(), Box<dyn Error>> {
        while let Ok(completion) = self.result_receiver.try_recv() {
            let now_ms = unix_timestamp_ms();
            self.expire_pending_candidates(now_ms)?;
            self.queued_candidates.remove(&completion.candidate_id);
            if !candidate_completion_allowed(
                &self.open_candidates,
                &self.candidate_deadlines,
                &completion.candidate_id,
                now_ms,
            ) {
                continue;
            }
            let diagnostic = self
                .diagnostics
                .entry(completion.candidate_id.clone())
                .or_default();
            diagnostic.worker_completions = diagnostic.worker_completions.saturating_add(1);
            let failure = match &completion.result {
                Ok(attempt) => match &attempt.result {
                    ReferenceForkProofResult::Verification(
                        ReferenceForkVerification::Unresolved { reasons },
                    ) => Some((
                        reasons
                            .iter()
                            .map(|reason| reason.code().to_owned())
                            .collect(),
                        serde_json::json!({"file_scan_started":attempt.file_scan_started,
                            "failure_kind":"verification"}),
                    )),
                    ReferenceForkProofResult::Unresolved(error) => Some((
                        vec![error.code.code().to_owned()],
                        serde_json::json!({"file_scan_started":attempt.file_scan_started,
                            "failure_kind":"runtime", "stage":error.stage,
                            "detail":error.detail.chars().take(1024).collect::<String>()}),
                    )),
                    ReferenceForkProofResult::Verification(
                        ReferenceForkVerification::Reconciled(_),
                    ) => None,
                },
                Err(error) => Some((
                    vec!["invalid_proof_job".to_owned()],
                    serde_json::json!({"failure_kind":"job", "detail":error.chars().take(1024).collect::<String>()}),
                )),
            };
            if let Some((reasons, diagnostic)) = failure {
                self.write_progress(
                    &completion.candidate_id,
                    "worker_failure",
                    reasons,
                    diagnostic,
                )?;
            }
            match completion.result {
                Ok(attempt) => match attempt.result {
                    ReferenceForkProofResult::Verification(
                        ReferenceForkVerification::Reconciled(proof),
                    ) => {
                        let reason = match &proof.classification {
                            ReferenceForkClassification::UpstreamReferenceFork(_) => {
                                "independent_upstream_reference_fork_proof"
                            }
                            ReferenceForkClassification::ExpiredAuthorizedPrefix(_) => {
                                "independent_expired_authorized_prefix_proof"
                            }
                        };
                        self.record_terminal(
                            &completion.candidate_id,
                            ReferenceForkStatus::Reconciled,
                            vec![reason.to_owned()],
                            Some(*proof),
                        )?;
                    }
                    ReferenceForkProofResult::Verification(
                        ReferenceForkVerification::Unresolved { reasons },
                    ) => {
                        let reason_codes = reasons
                            .iter()
                            .map(|reason| reason.code().to_owned())
                            .collect::<Vec<_>>();
                        if proof_failure_terminal_status(&reasons)
                            == Some(ReferenceForkStatus::Invalid)
                        {
                            self.record_terminal(
                                &completion.candidate_id,
                                ReferenceForkStatus::Invalid,
                                reason_codes,
                                None,
                            )?;
                        } else if proof_failure_terminal_status(&reasons)
                            == Some(ReferenceForkStatus::Unresolved)
                        {
                            self.record_terminal(
                                &completion.candidate_id,
                                ReferenceForkStatus::Unresolved,
                                reason_codes,
                                None,
                            )?;
                        } else {
                            self.defer_or_exhaust(
                                &completion.candidate_id,
                                reason_codes,
                                attempt.file_scan_started,
                            )?;
                        }
                    }
                    ReferenceForkProofResult::Unresolved(error) => {
                        if matches!(
                            error.code,
                            ReferenceForkRuntimeErrorCode::ScanLimitExceeded
                                | ReferenceForkRuntimeErrorCode::ShutdownRequested
                        ) {
                            self.record_terminal(
                                &completion.candidate_id,
                                ReferenceForkStatus::Unresolved,
                                vec![error.code.code().to_owned()],
                                None,
                            )?;
                        } else {
                            self.defer_or_exhaust(
                                &completion.candidate_id,
                                vec![error.code.code().to_owned()],
                                attempt.file_scan_started,
                            )?;
                        }
                    }
                },
                Err(error) => self.record_terminal(
                    &completion.candidate_id,
                    ReferenceForkStatus::Invalid,
                    vec![format!("invalid_proof_job:{error}")],
                    None,
                )?,
            }
        }
        Ok(())
    }

    fn defer_or_exhaust(
        &mut self,
        candidate_id: &str,
        reason_codes: Vec<String>,
        file_scan_started: bool,
    ) -> Result<(), Box<dyn Error>> {
        let reason = reason_codes.join(",");
        let decision = self
            .attempt_states
            .entry(candidate_id.to_owned())
            .or_default()
            .record_pending(
                unix_timestamp_ms(),
                reason.clone(),
                file_scan_started,
                self.retry_policy,
            );
        match decision {
            ProofRetryDecision::Backoff { retry_at_ms } => {
                eprintln!(
                    "pm-validator: reference-fork proof remains pending for {candidate_id}: {reason}; retry_at_ms={retry_at_ms}"
                );
            }
            ProofRetryDecision::ScanAttemptsExhausted => {
                self.record_terminal(
                    candidate_id,
                    ReferenceForkStatus::Unresolved,
                    vec!["scan_attempts_exhausted".to_owned(), reason],
                    None,
                )?;
            }
        }
        Ok(())
    }

    fn record_terminal(
        &mut self,
        candidate_id: &str,
        status: ReferenceForkStatus,
        reason_codes: Vec<String>,
        proof: Option<pm_validator::ReferenceForkProof>,
    ) -> Result<(), Box<dyn Error>> {
        let mut reconciliation = self.tracker.record_reconciliation(
            candidate_id,
            unix_timestamp_ms(),
            status,
            reason_codes,
            proof,
        )?;
        let attempt = self.attempt_states.get(candidate_id);
        let progress = self.diagnostics.get(candidate_id);
        reconciliation.diagnostic = Some(serde_json::json!({
            "stage":"terminal",
            "last_reason":attempt.and_then(|value| value.last_reason.as_deref()),
            "retry_failures":attempt.map_or(0, |value| value.retry_failures),
            "scan_attempts":attempt.map_or(0, |value| value.scan_attempts),
            "worker_completions":progress.map_or(0, |value| value.worker_completions),
            "convergence_event_id":self.retained_convergences.get(candidate_id)
                .map(|value| &value.validation_event_id),
            "queued_or_in_flight":self.queued_candidates.contains(candidate_id),
            "deadline_ms":self.candidate_deadlines.get(candidate_id),
            "last_progress_reasons":progress.map(|value| &value.last_by_stage),
            "progress_records":progress.map_or(0, |value| value.records),
            "progress_record_limit_reached":progress.is_some_and(|value| value.records >= MAX_REFERENCE_PROGRESS_RECORDS),
        }));
        self.writer.write_record(&reconciliation)?;
        self.open_candidates.remove(candidate_id);
        self.queued_candidates.remove(candidate_id);
        self.retained_candidates.remove(candidate_id);
        self.retained_convergences.remove(candidate_id);
        self.retained_locators.remove(candidate_id);
        self.candidate_deadlines.remove(candidate_id);
        self.attempt_states.remove(candidate_id);
        self.diagnostics.remove(candidate_id);
        Ok(())
    }

    fn write_progress(
        &mut self,
        candidate_id: &str,
        stage: &'static str,
        reasons: Vec<String>,
        detail: serde_json::Value,
    ) -> Result<(), Box<dyn Error>> {
        let state = self.diagnostics.entry(candidate_id.to_owned()).or_default();
        let fingerprint = serde_json::json!({"reason_codes":reasons,
            "failure_kind":detail.get("failure_kind"), "failure_stage":detail.get("stage"),
            "file_scan_started":detail.get("file_scan_started")});
        if state.last_by_stage.get(stage) == Some(&fingerprint) {
            return Ok(());
        }
        state.last_by_stage.insert(stage, fingerprint);
        if state.records >= MAX_REFERENCE_PROGRESS_RECORDS {
            return Ok(());
        }
        state.records += 1;
        let mut record = self.tracker.record_reconciliation(
            candidate_id,
            unix_timestamp_ms(),
            ReferenceForkStatus::Pending,
            reasons,
            None,
        )?;
        record.diagnostic = Some(serde_json::json!({"stage":stage, "detail":detail,
            "worker_completions":state.worker_completions}));
        self.writer.write_record(&record)?;
        Ok(())
    }

    fn write_summary(&mut self, raw: &SummaryReport) -> Result<(), Box<dyn Error>> {
        let summary = self.tracker.summary(raw, unix_timestamp_ms());
        self.writer.write_record(&summary)?;
        Ok(())
    }

    async fn stop_worker(&mut self) -> Result<(), Box<dyn Error>> {
        self.job_sender.take();
        let first_drain = self.drain_results();
        if first_drain.is_err() {
            self.stop.request_stop();
        }
        if let Some(worker) = self.worker.take() {
            if let Err(error) = worker.await {
                eprintln!("pm-validator: reference-fork proof worker failed: {error}");
            }
        }
        first_drain?;
        self.drain_results()?;
        for candidate_id in self.open_candidates.iter().cloned().collect::<Vec<_>>() {
            self.record_terminal(
                &candidate_id,
                ReferenceForkStatus::Unresolved,
                vec!["validator_stopped_before_proof_completed".to_owned()],
                None,
            )?;
        }
        Ok(())
    }
}

fn reference_fork_observation(
    candidate: &ReferenceForkCandidate,
) -> Result<ReferenceForkObservation, String> {
    let snapshot = candidate
        .inspection
        .view_snapshot
        .as_ref()
        .ok_or_else(|| "candidate snapshot is absent".to_owned())?;
    let rest_book = candidate
        .inspection
        .rest_book
        .as_ref()
        .ok_or_else(|| "candidate REST book is absent".to_owned())?;
    Ok(ReferenceForkObservation {
        asset_id: candidate.asset_id.clone(),
        condition_id: candidate.condition_id.clone(),
        checked_at_ms: candidate.inspection.outcome.checked_at_ms,
        ws_timestamp: candidate.exchange_timestamp.clone(),
        ws_hash: snapshot.last_verified_hash.clone(),
        view_version: candidate
            .inspection
            .outcome
            .view_version
            .ok_or_else(|| "candidate view version is absent".to_owned())?,
        candidate_snapshot_published_at_ms: snapshot.published_at_ms,
        candidate_verified_ws_hash_chain: snapshot.verified_ws_hash_chain.clone(),
        rest_book: rest_book.clone(),
    })
}

fn reference_fork_convergence(
    candidate: &ReferenceForkCandidate,
    event: &ValidationEvent,
    inspection: &ValidationInspection,
) -> Result<ReferenceForkConvergence, &'static str> {
    if event.record_type != "validation"
        || event.run_id != candidate.run_id
        || event.event_id.is_empty()
        || event.sequence <= candidate.original_sequence
        || event.round <= candidate.original_round
        || event.outcome != inspection.outcome
    {
        return Err("convergence_event_binding_invalid");
    }
    if inspection.outcome.verdict != pm_validator::Verdict::Exact
        || inspection.outcome.content_comparison != pm_validator::ContentComparison::Exact
    {
        return Err("convergence_not_fresh_exact");
    }
    if !inspection.view_snapshot_trusted || !inspection.rest_book_trusted {
        return Err("convergence_sources_untrusted");
    }
    if inspection.outcome.asset_id != candidate.asset_id
        || inspection.outcome.hashes.all_three_match != Some(true)
    {
        return Err("convergence_asset_or_hash_mismatch");
    }
    let top = inspection
        .view_top
        .as_ref()
        .ok_or("convergence_top_missing")?;
    let snapshot = inspection
        .view_snapshot
        .as_ref()
        .ok_or("convergence_snapshot_missing")?;
    let rest = inspection
        .rest_book
        .as_ref()
        .ok_or("convergence_rest_missing")?;
    let timestamp = top
        .timestamp
        .as_deref()
        .ok_or("convergence_timestamp_missing")?;
    if top.asset_id != candidate.asset_id
        || snapshot.asset_id != candidate.asset_id
        || rest.asset_id != candidate.asset_id
        || top.condition_id != candidate.condition_id
        || snapshot.condition_id != candidate.condition_id
        || rest.market != candidate.condition_id
        || timestamp != snapshot.timestamp
        || timestamp != rest.timestamp
        || top.last_verified_hash.as_deref() != Some(snapshot.last_verified_hash.as_str())
        || snapshot.last_verified_hash != rest.hash
    {
        return Err("convergence_document_binding_mismatch");
    }
    if compare_decimal_timestamps(timestamp, &candidate.exchange_timestamp)
        != Some(std::cmp::Ordering::Greater)
    {
        return Err("convergence_timestamp_not_higher");
    }
    Ok(ReferenceForkConvergence {
        validation_event_id: event.event_id.clone(),
        validation_sequence: event.sequence,
        validation_round: event.round,
        checked_at_ms: inspection.outcome.checked_at_ms,
        view_version: inspection
            .outcome
            .view_version
            .ok_or("convergence_view_version_missing")?,
        rest_book: rest.clone(),
    })
}

fn compare_decimal_timestamps(left: &str, right: &str) -> Option<std::cmp::Ordering> {
    Some(left.parse::<u128>().ok()?.cmp(&right.parse::<u128>().ok()?))
}

fn proof_reason_is_invalid(reason: ReconciliationFailureReason) -> bool {
    matches!(
        reason,
        ReconciliationFailureReason::ReplayFailed
            | ReconciliationFailureReason::ReplayRootStateMismatch
            | ReconciliationFailureReason::ReplayTransitionBeforeMismatch
            | ReconciliationFailureReason::ReplayTransitionAfterMismatch
            | ReconciliationFailureReason::ReplayMaterializedTailMismatch
            | ReconciliationFailureReason::ReplayVerifiedChainMismatch
            | ReconciliationFailureReason::ReplayResponseMetadataMismatch
            | ReconciliationFailureReason::ReplayResponseHashMismatch
            | ReconciliationFailureReason::CandidateNotFound
            | ReconciliationFailureReason::CandidateNotSelfVerified
            | ReconciliationFailureReason::RestNotSelfVerified
            | ReconciliationFailureReason::NotSameTimestampMismatch
            | ReconciliationFailureReason::IntraBatchPrefix
            | ReconciliationFailureReason::PrefixMetadataInvalid
            | ReconciliationFailureReason::PrefixStillAuthorized
            | ReconciliationFailureReason::RetiredEvidenceInvalid
    )
}

fn proof_reason_is_irrecoverable(reason: ReconciliationFailureReason) -> bool {
    matches!(
        reason,
        ReconciliationFailureReason::UnsupportedSchema
            | ReconciliationFailureReason::RawIndexInvalid
            | ReconciliationFailureReason::RawDigestMismatch
            | ReconciliationFailureReason::RawMappingMissing
            | ReconciliationFailureReason::JournalInvalid
            | ReconciliationFailureReason::JournalGap
            | ReconciliationFailureReason::JournalBarrier
            | ReconciliationFailureReason::JournalContinuityMismatch
            | ReconciliationFailureReason::CandidateStateAmbiguous
            | ReconciliationFailureReason::PrefixClassificationMismatch
            | ReconciliationFailureReason::PrefixEvidenceMissing
            | ReconciliationFailureReason::PrefixEvidenceTruncated
            | ReconciliationFailureReason::ShutdownRequested
    )
}

fn proof_failure_terminal_status<'a>(
    reasons: impl IntoIterator<Item = &'a ReconciliationFailureReason>,
) -> Option<ReferenceForkStatus> {
    let mut status = None;
    for reason in reasons {
        if proof_reason_is_invalid(*reason) {
            return Some(ReferenceForkStatus::Invalid);
        }
        if proof_reason_is_irrecoverable(*reason) {
            status = Some(ReferenceForkStatus::Unresolved);
        }
    }
    status
}

#[cfg(test)]
fn decode_catalog_assets(
    source: &str,
    publication_freshness_ms: u64,
    checked_at_ms: u64,
    json: &str,
) -> Result<Vec<String>, Box<dyn Error>> {
    Ok(
        decode_catalog_observation(source, publication_freshness_ms, checked_at_ms, json)?
            .asset_ids,
    )
}

impl Cli {
    fn parse() -> Result<CliCommand, String> {
        Self::parse_from(env::args().skip(1), |name| env::var(name))
    }

    fn parse_from<I, F>(arguments: I, mut read_env: F) -> Result<CliCommand, String>
    where
        I: IntoIterator<Item = String>,
        F: FnMut(&str) -> Result<String, env::VarError>,
    {
        let mut assets = env_optional(&mut read_env, "PM_VALIDATOR_ASSETS")?
            .map(|value| split_assets(&value))
            .unwrap_or_default();
        let mut catalog_source = env_optional(&mut read_env, "PM_VALIDATOR_CATALOG_SOURCE")?
            .filter(|value| !value.trim().is_empty());
        let mut redis_url = env_optional(&mut read_env, "PM_VALIDATOR_REDIS_URL")?
            .unwrap_or_else(|| "redis://127.0.0.1/".to_owned());
        let mut clob_url = env_optional(&mut read_env, "PM_VALIDATOR_CLOB_URL")?
            .unwrap_or_else(|| "https://clob.polymarket.com".to_owned());
        let mut output = env_optional(&mut read_env, "PM_VALIDATOR_OUTPUT")?
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from("pm-validator.jsonl"));
        let mut interval_ms = env_millis(&mut read_env, "PM_VALIDATOR_INTERVAL_MS", 30_000)?;
        let mut summary_interval_ms =
            env_millis(&mut read_env, "PM_VALIDATOR_SUMMARY_INTERVAL_MS", 60_000)?;
        let mut max_run_secs = env_u64(&mut read_env, "PM_VALIDATOR_MAX_RUN_SECS", 0)?;
        let legacy_freshness_env = env_optional_millis(&mut read_env, "PM_VALIDATOR_FRESHNESS_MS")?;
        let exchange_freshness_env =
            env_optional_millis(&mut read_env, "PM_VALIDATOR_EXCHANGE_FRESHNESS_MS")?;
        let publication_freshness_env =
            env_optional_millis(&mut read_env, "PM_VALIDATOR_PUBLICATION_FRESHNESS_MS")?;
        let mut race_window_ms = env_u64(
            &mut read_env,
            "PM_VALIDATOR_RACE_WINDOW_MS",
            pm_validator::DEFAULT_RACE_TOLERANCE_MS,
        )?;
        let mut redis_timeout_ms =
            env_millis(&mut read_env, "PM_VALIDATOR_REDIS_TIMEOUT_MS", 2_000)?;
        let mut rest_timeout_ms =
            env_millis(&mut read_env, "PM_VALIDATOR_REST_TIMEOUT_MS", 15_000)?;
        let mut reference_fork_output =
            env_optional(&mut read_env, "PM_VALIDATOR_REFERENCE_FORK_OUTPUT")?
                .filter(|value| !value.trim().is_empty())
                .map(PathBuf::from);
        let mut reference_evidence_dir =
            env_optional(&mut read_env, "PM_VALIDATOR_REFERENCE_EVIDENCE_DIR")?
                .filter(|value| !value.trim().is_empty())
                .map(PathBuf::from);
        let mut reference_evidence_freshness_ms = env_millis(
            &mut read_env,
            "PM_VALIDATOR_REFERENCE_EVIDENCE_FRESHNESS_MS",
            DEFAULT_REFERENCE_EVIDENCE_FRESHNESS_MS,
        )?;
        let mut reference_fork_max_pending = env_u64(
            &mut read_env,
            "PM_VALIDATOR_REFERENCE_FORK_MAX_PENDING",
            DEFAULT_REFERENCE_FORK_MAX_PENDING,
        )?;
        let mut reference_fork_max_scan_bytes = env_u64(
            &mut read_env,
            "PM_VALIDATOR_REFERENCE_FORK_MAX_SCAN_BYTES",
            DEFAULT_REFERENCE_FORK_MAX_SCAN_BYTES,
        )?;
        let mut reference_fork_retry_base_ms = env_millis(
            &mut read_env,
            "PM_VALIDATOR_REFERENCE_FORK_RETRY_BASE_MS",
            DEFAULT_REFERENCE_FORK_RETRY_BASE_MS,
        )?;
        let mut reference_fork_retry_max_ms = env_millis(
            &mut read_env,
            "PM_VALIDATOR_REFERENCE_FORK_RETRY_MAX_MS",
            DEFAULT_REFERENCE_FORK_RETRY_MAX_MS,
        )?;
        let mut reference_fork_max_pending_age_ms = env_millis(
            &mut read_env,
            "PM_VALIDATOR_REFERENCE_FORK_MAX_PENDING_AGE_MS",
            DEFAULT_REFERENCE_FORK_MAX_PENDING_AGE_MS,
        )?;
        let mut reference_fork_max_scan_attempts = env_u64(
            &mut read_env,
            "PM_VALIDATOR_REFERENCE_FORK_MAX_SCAN_ATTEMPTS",
            DEFAULT_REFERENCE_FORK_MAX_SCAN_ATTEMPTS,
        )?;
        let mut legacy_freshness_cli = None;
        let mut exchange_freshness_cli = None;
        let mut publication_freshness_cli = None;
        let mut once = false;

        let mut arguments = arguments.into_iter();
        while let Some(argument) = arguments.next() {
            let (flag, inline_value) = argument
                .split_once('=')
                .map_or((argument.as_str(), None), |(flag, value)| {
                    (flag, Some(value))
                });
            match flag {
                "-h" | "--help" => return Ok(CliCommand::Help),
                "--once" if inline_value.is_none() => once = true,
                "--asset" => {
                    let value = option_value(inline_value, &mut arguments, flag)?;
                    add_asset(&mut assets, &value)?;
                }
                "--assets" => {
                    let value = option_value(inline_value, &mut arguments, flag)?;
                    for asset in split_assets(&value) {
                        add_asset(&mut assets, &asset)?;
                    }
                }
                "--catalog-source" => {
                    catalog_source = Some(option_value(inline_value, &mut arguments, flag)?);
                }
                "--redis-url" => {
                    redis_url = option_value(inline_value, &mut arguments, flag)?;
                }
                "--clob-url" => {
                    clob_url = option_value(inline_value, &mut arguments, flag)?;
                }
                "--output" => {
                    output = PathBuf::from(option_value(inline_value, &mut arguments, flag)?);
                }
                "--interval-ms" => {
                    interval_ms =
                        parse_millis(flag, &option_value(inline_value, &mut arguments, flag)?)?;
                }
                "--summary-interval-ms" => {
                    summary_interval_ms =
                        parse_millis(flag, &option_value(inline_value, &mut arguments, flag)?)?;
                }
                "--max-run-secs" => {
                    max_run_secs =
                        parse_u64(flag, &option_value(inline_value, &mut arguments, flag)?)?;
                }
                "--freshness-ms" => {
                    legacy_freshness_cli = Some(parse_millis(
                        flag,
                        &option_value(inline_value, &mut arguments, flag)?,
                    )?);
                }
                "--exchange-freshness-ms" => {
                    exchange_freshness_cli = Some(parse_millis(
                        flag,
                        &option_value(inline_value, &mut arguments, flag)?,
                    )?);
                }
                "--publication-freshness-ms" => {
                    publication_freshness_cli = Some(parse_millis(
                        flag,
                        &option_value(inline_value, &mut arguments, flag)?,
                    )?);
                }
                "--race-window-ms" => {
                    race_window_ms =
                        parse_u64(flag, &option_value(inline_value, &mut arguments, flag)?)?;
                }
                "--redis-timeout-ms" => {
                    redis_timeout_ms =
                        parse_millis(flag, &option_value(inline_value, &mut arguments, flag)?)?;
                }
                "--rest-timeout-ms" => {
                    rest_timeout_ms =
                        parse_millis(flag, &option_value(inline_value, &mut arguments, flag)?)?;
                }
                "--reference-fork-output" => {
                    reference_fork_output = Some(PathBuf::from(option_value(
                        inline_value,
                        &mut arguments,
                        flag,
                    )?));
                }
                "--reference-evidence-dir" => {
                    reference_evidence_dir = Some(PathBuf::from(option_value(
                        inline_value,
                        &mut arguments,
                        flag,
                    )?));
                }
                "--reference-evidence-freshness-ms" => {
                    reference_evidence_freshness_ms =
                        parse_millis(flag, &option_value(inline_value, &mut arguments, flag)?)?;
                }
                "--reference-fork-max-pending" => {
                    reference_fork_max_pending =
                        parse_u64(flag, &option_value(inline_value, &mut arguments, flag)?)?;
                }
                "--reference-fork-max-scan-bytes" => {
                    reference_fork_max_scan_bytes =
                        parse_u64(flag, &option_value(inline_value, &mut arguments, flag)?)?;
                }
                "--reference-fork-retry-base-ms" => {
                    reference_fork_retry_base_ms =
                        parse_millis(flag, &option_value(inline_value, &mut arguments, flag)?)?;
                }
                "--reference-fork-retry-max-ms" => {
                    reference_fork_retry_max_ms =
                        parse_millis(flag, &option_value(inline_value, &mut arguments, flag)?)?;
                }
                "--reference-fork-max-pending-age-ms" => {
                    reference_fork_max_pending_age_ms =
                        parse_millis(flag, &option_value(inline_value, &mut arguments, flag)?)?;
                }
                "--reference-fork-max-scan-attempts" => {
                    reference_fork_max_scan_attempts =
                        parse_u64(flag, &option_value(inline_value, &mut arguments, flag)?)?;
                }
                _ => return Err(format!("unknown option: {argument}")),
            }
        }

        let assets = assets
            .into_iter()
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect::<Vec<_>>();
        if assets.is_empty() && catalog_source.is_none() {
            return Err(
                "at least one asset or a PM_VALIDATOR_CATALOG_SOURCE is required".to_owned(),
            );
        }
        if !assets.is_empty() && catalog_source.is_some() {
            return Err("static assets and catalog source are mutually exclusive".to_owned());
        }
        if catalog_source.as_ref().is_some_and(|source| {
            source.is_empty()
                || !source
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
        }) {
            return Err("catalog source contains invalid Redis key characters".to_owned());
        }
        if redis_url.trim().is_empty() {
            return Err("--redis-url must not be empty".to_owned());
        }
        if clob_url.trim().is_empty() {
            return Err("--clob-url must not be empty".to_owned());
        }
        if output.as_os_str().is_empty() {
            return Err("--output must not be empty".to_owned());
        }
        let reference_fork = match reference_fork_output {
            Some(reference_output) => {
                if catalog_source.is_none() {
                    return Err(
                        "reference-fork reconciliation requires --catalog-source".to_owned()
                    );
                }
                if reference_output.as_os_str().is_empty() {
                    return Err("--reference-fork-output must not be empty".to_owned());
                }
                if reference_output == output {
                    return Err("--reference-fork-output must differ from --output".to_owned());
                }
                let evidence_dir = reference_evidence_dir.ok_or_else(|| {
                    "--reference-evidence-dir is required when reconciliation is enabled".to_owned()
                })?;
                if !evidence_dir.is_absolute() {
                    return Err("--reference-evidence-dir must be absolute".to_owned());
                }
                if reference_fork_max_pending == 0 {
                    return Err("--reference-fork-max-pending must be greater than zero".to_owned());
                }
                if reference_fork_max_scan_bytes == 0 {
                    return Err(
                        "--reference-fork-max-scan-bytes must be greater than zero".to_owned()
                    );
                }
                if reference_fork_max_scan_attempts == 0 {
                    return Err(
                        "--reference-fork-max-scan-attempts must be greater than zero".to_owned(),
                    );
                }
                if reference_fork_retry_max_ms < reference_fork_retry_base_ms {
                    return Err(
                        "--reference-fork-retry-max-ms must be at least --reference-fork-retry-base-ms"
                            .to_owned(),
                    );
                }
                let max_pending = usize::try_from(reference_fork_max_pending).map_err(|_| {
                    "--reference-fork-max-pending does not fit this platform".to_owned()
                })?;
                let max_scan_attempts = u32::try_from(reference_fork_max_scan_attempts)
                    .map_err(|_| "--reference-fork-max-scan-attempts exceeds u32".to_owned())?;
                Some(ReferenceForkCli {
                    output: reference_output,
                    evidence_dir,
                    evidence_freshness: Duration::from_millis(reference_evidence_freshness_ms),
                    max_pending,
                    max_scan_bytes: reference_fork_max_scan_bytes,
                    max_pending_age_ms: reference_fork_max_pending_age_ms,
                    retry_policy: ReferenceProofRetryPolicy {
                        base_ms: reference_fork_retry_base_ms,
                        max_ms: reference_fork_retry_max_ms,
                        max_scan_attempts,
                    },
                })
            }
            None => None,
        };
        let (exchange_freshness_ms, exchange_used_legacy) = resolve_freshness_dimension(
            exchange_freshness_cli,
            legacy_freshness_cli,
            exchange_freshness_env,
            legacy_freshness_env,
            DEFAULT_EXCHANGE_FRESHNESS_MS,
        );
        let (publication_freshness_ms, publication_used_legacy) = resolve_freshness_dimension(
            publication_freshness_cli,
            legacy_freshness_cli,
            publication_freshness_env,
            legacy_freshness_env,
            DEFAULT_PUBLICATION_FRESHNESS_MS,
        );

        Ok(CliCommand::Run(Box::new(Self {
            assets,
            catalog_source,
            redis_url,
            clob_url,
            output,
            interval: Duration::from_millis(interval_ms),
            summary_interval: Duration::from_millis(summary_interval_ms),
            max_run: Duration::from_secs(max_run_secs),
            exchange_freshness: Duration::from_millis(exchange_freshness_ms),
            publication_freshness: Duration::from_millis(publication_freshness_ms),
            race_window: Duration::from_millis(race_window_ms),
            redis_timeout: Duration::from_millis(redis_timeout_ms),
            rest_timeout: Duration::from_millis(rest_timeout_ms),
            reference_fork,
            once,
            legacy_freshness_used: exchange_used_legacy || publication_used_legacy,
        })))
    }
}

#[tokio::main]
async fn main() -> ExitCode {
    match run().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("pm-validator: {error}");
            ExitCode::FAILURE
        }
    }
}

async fn run() -> Result<(), Box<dyn Error>> {
    let cli = match Cli::parse().map_err(invalid_input)? {
        CliCommand::Run(cli) => cli,
        CliCommand::Help => {
            print!("{HELP}");
            return Ok(());
        }
    };
    run_with_cli(*cli).await
}

fn run_limit_reached(max_run: Duration, elapsed: Duration) -> bool {
    !max_run.is_zero() && elapsed >= max_run
}

fn proofs_drained(reference: Option<&ReferenceForkRuntime>) -> bool {
    reference.is_none_or(|reference| {
        reference.open_candidates.is_empty() && reference.queued_candidates.is_empty()
    })
}

fn record_validation<W: Write>(
    history: &mut HistoryTracker,
    jsonl: &mut JsonlWriter<W>,
    reference: Option<&mut ReferenceForkRuntime>,
    round: u64,
    inspection: &ValidationInspection,
    accept_new_candidates: impl FnOnce() -> bool,
) -> Result<(), Box<dyn Error>> {
    let event = history.record(round, inspection.outcome.clone());
    jsonl.write_record(&event)?;
    if let Some(reference) = reference {
        if accept_new_candidates() {
            reference.observe_validation(&event, inspection)?;
        }
        reference.queue_convergences(&event, inspection)?;
        reference.drain_results()?;
    }
    Ok(())
}

async fn run_with_cli(cli: Cli) -> Result<(), Box<dyn Error>> {
    // Register before any catalog/network work; an async signal function registers too late.
    let signal = shutdown_signal()?;
    let stop = ProofCancellation::default();
    let signal_stop = stop.clone();
    let listener = tokio::spawn(async move {
        let result = signal.await;
        signal_stop.request_stop();
        result
    });
    let result = run_with_cli_until_stopped(cli, stop).await;
    listener.abort();
    if let Ok(signal_result) = listener.await {
        signal_result?;
    }
    result
}

async fn run_with_cli_until_stopped(
    mut cli: Cli,
    stop: ProofCancellation,
) -> Result<(), Box<dyn Error>> {
    if cli.legacy_freshness_used {
        eprintln!(
            "pm-validator: --freshness-ms/PM_VALIDATOR_FRESHNESS_MS is deprecated; migrate to the exchange/publication-specific settings"
        );
    }
    let mut catalog_reader = match cli.catalog_source.as_deref() {
        Some(source) => {
            let reader = CatalogAssetReader::connect(
                &cli.redis_url,
                source,
                cli.redis_timeout,
                cli.publication_freshness,
            )?;
            match stop.run(reader.read_assets()).await {
                Some(Ok(assets)) => cli.assets = assets,
                None => {}
                Some(Err(error)) => {
                    eprintln!(
                        "pm-validator: initial catalog read failed; first round will remain fail-closed until refresh succeeds: {error}"
                    );
                }
            }
            Some(reader)
        }
        None => None,
    };
    let redis = RedisViewReaderClient::new(&cli.redis_url, cli.redis_timeout)?;
    let redis = if cli.catalog_source.is_some() {
        redis.with_retirement_evidence()
    } else {
        redis
    };
    let rest = ClobBookReader::new(ClobBookReaderConfig {
        base_url: cli.clob_url,
        request_timeout: cli.rest_timeout,
        user_agent: "pm-validator/0.1".to_owned(),
    })?;
    let validator = MirrorValidator::new(
        redis,
        rest,
        ValidatorConfig {
            exchange_freshness_limit: cli.exchange_freshness,
            publication_freshness_limit: cli.publication_freshness,
            race_tolerance: cli.race_window,
        },
    )?;
    let file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(&cli.output)?;
    let mut jsonl = JsonlWriter::new(BufWriter::new(file));
    let started_at_ms = unix_timestamp_ms();
    let run_started = Instant::now();
    let run_id = format!("{started_at_ms}-{}", std::process::id());
    let mut history = HistoryTracker::new(run_id.clone(), started_at_ms);
    let mut reference_fork = cli
        .reference_fork
        .as_ref()
        .map(|config| {
            ReferenceForkRuntime::new(
                config,
                &cli.redis_url,
                cli.redis_timeout,
                cli.catalog_source
                    .as_deref()
                    .expect("reference-fork mode requires catalog source"),
                &run_id,
                started_at_ms,
                stop.clone(),
            )
        })
        .transpose()?;
    let mut rounds_completed = 0_u64;

    let mut validation_tick = interval(cli.interval);
    validation_tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut summary_tick = interval_at(Instant::now() + cli.summary_interval, cli.summary_interval);
    summary_tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut reference_retry_tick = interval(Duration::from_millis(REFERENCE_PROOF_RETRY_TICK_MS));
    reference_retry_tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut draining = false;

    let loop_result: Result<(), Box<dyn Error>> = async {
        loop {
            if stop.is_requested() {
                break;
            }
            if !draining && run_limit_reached(cli.max_run, run_started.elapsed()) {
                draining = true;
                eprintln!("pm-validator: soft run limit reached; recording raw validations while draining existing proof candidates");
            }
            // This loop boundary is never inside a partially written validation round.
            if draining && rounds_completed > 0 && proofs_drained(reference_fork.as_ref()) {
                break;
            }
            tokio::select! {
                () = stop.cancelled() => break,
                _ = validation_tick.tick() => {
                    if stop.is_requested() {
                        break;
                    }
                    let mut catalog_refresh_succeeded = catalog_reader.is_none();
                    let mut retirement_context = None;
                    if let Some(reader) = catalog_reader.as_mut() {
                        match stop.run(reader.read_round()).await {
                            None => break,
                            Some(Ok((assets, context))) => {
                                retirement_context = context;
                                cli.assets = assets;
                                catalog_refresh_succeeded = true;
                            }
                            Some(Err(error)) => {
                                eprintln!("pm-validator: catalog refresh failed; retaining last valid asset set: {error}");
                            }
                        }
                    }
                    let round = rounds_completed.saturating_add(1);
                    let expected_assets = cli.assets.clone();
                    history.begin_round(
                        round,
                        unix_timestamp_ms(),
                        expected_assets.clone(),
                        catalog_refresh_succeeded,
                    );
                    for asset_id in &expected_assets {
                        let Some(mut inspection) = stop.run(validator.inspect_asset(asset_id)).await else {
                            break;
                        };
                        if let (Some(reader), Some(context)) = (&catalog_reader, &retirement_context) {
                            if let Some(Err(error)) = stop.run(reader.redis.inspect_catalog_retirement(context, &mut inspection)).await {
                                eprintln!("pm-validator: retirement evidence unavailable for {asset_id}: {error}");
                            }
                        }
                        record_validation(
                            &mut history,
                            &mut jsonl,
                            reference_fork.as_mut(),
                            round,
                            &inspection,
                            || !stop.is_requested() && !run_limit_reached(cli.max_run, run_started.elapsed()),
                        )?;
                        if stop.is_requested() {
                            break;
                        }
                    }
                    // A cancelled round is finalized with its actual missing/non-comparable assets.
                    // FINAL closes the output; it does not make partial coverage complete.
                    let _ = history.complete_round(round, unix_timestamp_ms());
                    rounds_completed = round;
                    if cli.once || stop.is_requested() {
                        break;
                    }
                    let report = history.summary(
                        unix_timestamp_ms(),
                        rounds_completed,
                        ReportKind::Periodic,
                    );
                    jsonl.write_record(&report)?;
                    if let Some(reference) = reference_fork.as_mut() {
                        reference.drain_results()?;
                        reference.write_summary(&report)?;
                    }
                    write_summary_stdout(&report)?;
                }
                _ = summary_tick.tick() => {
                    let report = history.summary(
                        unix_timestamp_ms(),
                        rounds_completed,
                        ReportKind::Periodic,
                    );
                    jsonl.write_record(&report)?;
                    if let Some(reference) = reference_fork.as_mut() {
                        reference.drain_results()?;
                        reference.write_summary(&report)?;
                    }
                    write_summary_stdout(&report)?;
                }
                _ = reference_retry_tick.tick(), if reference_fork.is_some() => {
                    if let Some(reference) = reference_fork.as_mut() {
                        reference.drain_results()?;
                        let now_ms = unix_timestamp_ms();
                        reference.expire_pending_candidates(now_ms)?;
                        reference.queue_ready_retries(now_ms)?;
                    }
                }
            }
        }

        Ok(())
    }.await;
    finish_validation_loop(loop_result, reference_fork.as_mut(), &stop).await?;
    let final_report = history.summary(unix_timestamp_ms(), rounds_completed, ReportKind::Final);
    jsonl.write_record(&final_report)?;
    if let Some(reference) = reference_fork.as_mut() {
        reference.write_summary(&final_report)?;
    }
    write_summary_stdout(&final_report)?;
    Ok(())
}

/// Every loop exit owns the proof worker until it has joined. Preserve the initiating error;
/// a failed write must not detach a scanner or be followed by a misleading FINAL.
async fn finish_validation_loop(
    result: Result<(), Box<dyn Error>>,
    reference: Option<&mut ReferenceForkRuntime>,
    stop: &ProofCancellation,
) -> Result<(), Box<dyn Error>> {
    if result.is_err() {
        stop.request_stop();
    }
    let cleanup = if let Some(reference) = reference {
        reference.stop_worker().await
    } else {
        Ok(())
    };
    result.and(cleanup)
}

fn option_value<I>(
    inline_value: Option<&str>,
    arguments: &mut I,
    flag: &str,
) -> Result<String, String>
where
    I: Iterator<Item = String>,
{
    inline_value
        .map(str::to_owned)
        .or_else(|| arguments.next())
        .ok_or_else(|| format!("{flag} requires a value"))
}

fn add_asset(assets: &mut Vec<String>, value: &str) -> Result<(), String> {
    let asset = value.trim();
    if asset.is_empty() {
        return Err("asset ID must not be empty".to_owned());
    }
    assets.push(asset.to_owned());
    Ok(())
}

fn split_assets(value: &str) -> Vec<String> {
    value
        .split(',')
        .map(str::trim)
        .filter(|asset| !asset.is_empty())
        .map(str::to_owned)
        .collect()
}

fn resolve_freshness_dimension(
    specific_cli: Option<u64>,
    legacy_cli: Option<u64>,
    specific_env: Option<u64>,
    legacy_env: Option<u64>,
    default: u64,
) -> (u64, bool) {
    if let Some(value) = specific_cli {
        (value, false)
    } else if let Some(value) = legacy_cli {
        (value, true)
    } else if let Some(value) = specific_env {
        (value, false)
    } else if let Some(value) = legacy_env {
        (value, true)
    } else {
        (default, false)
    }
}

fn env_optional<F>(read_env: &mut F, name: &str) -> Result<Option<String>, String>
where
    F: FnMut(&str) -> Result<String, env::VarError>,
{
    match read_env(name) {
        Ok(value) => Ok(Some(value)),
        Err(env::VarError::NotPresent) => Ok(None),
        Err(error) => Err(format!("failed to read {name}: {error}")),
    }
}

fn env_optional_millis<F>(read_env: &mut F, name: &str) -> Result<Option<u64>, String>
where
    F: FnMut(&str) -> Result<String, env::VarError>,
{
    env_optional(read_env, name)?
        .map(|value| parse_millis(name, &value))
        .transpose()
}

fn env_millis<F>(read_env: &mut F, name: &str, default: u64) -> Result<u64, String>
where
    F: FnMut(&str) -> Result<String, env::VarError>,
{
    let milliseconds = env_u64(read_env, name, default)?;
    if milliseconds == 0 {
        return Err(format!("{name} must be greater than zero"));
    }
    Ok(milliseconds)
}

fn env_u64<F>(read_env: &mut F, name: &str, default: u64) -> Result<u64, String>
where
    F: FnMut(&str) -> Result<String, env::VarError>,
{
    env_optional(read_env, name)?.map_or(Ok(default), |value| parse_u64(name, &value))
}

fn parse_millis(name: &str, value: &str) -> Result<u64, String> {
    let milliseconds = parse_u64(name, value)?;
    if milliseconds == 0 {
        return Err(format!("{name} must be greater than zero"));
    }
    Ok(milliseconds)
}

fn parse_u64(name: &str, value: &str) -> Result<u64, String> {
    value
        .parse::<u64>()
        .map_err(|error| format!("{name} must be an integer: {error}"))
}

fn invalid_input(message: String) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}

fn unix_timestamp_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|duration| u64::try_from(duration.as_millis()).ok())
        .unwrap_or_default()
}

fn write_summary_stdout(report: &SummaryReport) -> Result<(), Box<dyn Error>> {
    let json = serde_json::to_string(report)?;
    let mut stdout = io::stdout().lock();
    writeln!(stdout, "{json}")?;
    stdout.flush()?;
    Ok(())
}

#[cfg(unix)]
fn shutdown_signal() -> io::Result<impl std::future::Future<Output = io::Result<()>> + Send> {
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    let mut interrupt = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())?;
    Ok(async move {
        tokio::select! {
            _ = interrupt.recv() => Ok(()),
            _ = terminate.recv() => Ok(()),
        }
    })
}

#[cfg(not(unix))]
fn shutdown_signal() -> io::Result<impl std::future::Future<Output = io::Result<()>> + Send> {
    Ok(tokio::signal::ctrl_c())
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    fn parse_cli(arguments: &[&str], environment: &[(&str, &str)]) -> Result<Cli, String> {
        let environment = environment.iter().copied().collect::<BTreeMap<_, _>>();
        match Cli::parse_from(arguments.iter().map(|value| (*value).to_owned()), |name| {
            environment
                .get(name)
                .map(|value| (*value).to_owned())
                .ok_or(env::VarError::NotPresent)
        })? {
            CliCommand::Run(cli) => Ok(*cli),
            CliCommand::Help => Err("unexpected help command".to_owned()),
        }
    }

    fn test_convergence(event_id: &str, checked_at_ms: u64) -> ReferenceForkConvergence {
        ReferenceForkConvergence {
            validation_event_id: event_id.to_owned(),
            validation_sequence: checked_at_ms,
            validation_round: checked_at_ms,
            checked_at_ms,
            view_version: checked_at_ms,
            rest_book: serde_json::from_value(serde_json::json!({
                "market": "condition-a",
                "asset_id": "asset-a",
                "timestamp": checked_at_ms.to_string(),
                "hash": "hash",
                "bids": [],
                "asks": [],
                "min_order_size": "1",
                "tick_size": "0.01",
                "neg_risk": false,
                "last_trade_price": null
            }))
            .expect("test convergence book"),
        }
    }

    fn run_limit_inspection(timestamp: &str, mismatch: bool) -> ValidationInspection {
        let now = unix_timestamp_ms();
        let mut rest: pm_core::types::rest::OrderBookResponse =
            serde_json::from_value(serde_json::json!({
                "market":"condition-a", "asset_id":"asset-a", "timestamp":timestamp, "hash":"",
                "bids":[{"price":"0.49","size":"7"}], "asks":[{"price":"0.51","size":"8"}],
                "min_order_size":"1", "tick_size":"0.01", "neg_risk":false, "last_trade_price":"0.5"
            }))
            .unwrap();
        rest.hash = pm_orderbook::generate_orderbook_summary_hash(&rest).unwrap();
        let mut view = rest.clone();
        if mismatch {
            view.bids[0].size = "9".parse().unwrap();
        }
        let view_hash = pm_orderbook::generate_orderbook_summary_hash(&view).unwrap();
        serde_json::from_value(serde_json::json!({
            "outcome": {
                "asset_id":"asset-a", "started_at_ms":now, "checked_at_ms":now, "elapsed_ms":0,
                "verdict":if mismatch {"DRIFT"} else {"EXACT"},
                "content_comparison":if mismatch {"MISMATCH"} else {"EXACT"},
                "severity":"CRITICAL", "reason_codes":[], "timestamp_delta_ms":0,
                "race_tolerance_ms":0, "view_sync_state":"Synced", "view_version":1,
                "view_timestamp":timestamp, "rest_timestamp":timestamp,
                "view_published_at_ms":now, "view_snapshot_published_at_ms":now,
                "hashes":{"view_top_hash":view_hash,"view_snapshot_hash":view_hash,
                    "rest_reported_hash":rest.hash,"rest_calculated_hash":rest.hash,
                    "view_top_snapshot_match":true,"rest_reported_calculated_match":true,
                    "all_three_match":!mismatch},
                "diff":{"levels":[]}, "source_errors":[]
            },
            "view_snapshot_trusted":true, "rest_book_trusted":true,
            "view_reference_producer_instance_id":"producer-a", "view_reference_root_causal_seq":1,
            "view_top":{"schema_version":2,"view_version":1,"asset_id":"asset-a",
                "condition_id":"condition-a","timestamp":timestamp,"published_at_ms":now,
                "sync_state":"Synced","last_verified_hash":view_hash},
            "view_snapshot":{"schema_version":2,"view_version":1,"asset_id":"asset-a",
                "condition_id":"condition-a","timestamp":timestamp,"published_at_ms":now,
                "sync_state":"Synced","last_verified_hash":view_hash,
                "bids":view.bids,"asks":view.asks},
            "rest_book":rest
        }))
        .unwrap()
    }

    #[test]
    fn convergence_diagnostics_preserve_existing_admission_guards() {
        let mut history = HistoryTracker::new("diagnostic-test", 1);
        let observation = run_limit_inspection("100", true);
        let event = history.record(1, observation.outcome.clone());
        let candidate = ReferenceForkTracker::new("diagnostic-test", 1)
            .observe_validation(&event, &observation, unix_timestamp_ms())
            .unwrap()
            .unwrap();
        let mut inspection = run_limit_inspection("101", false);
        // A later observation does not replace the locator frozen with the candidate.
        inspection.view_reference_producer_instance_id = None;
        inspection.view_reference_root_causal_seq = None;
        let mut event = history.record(2, inspection.outcome.clone());
        assert!(reference_fork_convergence(&candidate, &event, &inspection).is_ok());
        inspection.outcome.verdict = pm_validator::Verdict::ViewStale;
        event.outcome = inspection.outcome.clone();
        assert_eq!(
            reference_fork_convergence(&candidate, &event, &inspection).unwrap_err(),
            "convergence_not_fresh_exact"
        );
        inspection.outcome.verdict = pm_validator::Verdict::Exact;
        event.outcome = inspection.outcome.clone();
        inspection.view_snapshot.as_mut().unwrap().condition_id = "wrong-condition".to_owned();
        assert_eq!(
            reference_fork_convergence(&candidate, &event, &inspection).unwrap_err(),
            "convergence_document_binding_mismatch"
        );
        inspection.view_snapshot.as_mut().unwrap().condition_id = "condition-a".to_owned();
        inspection.rest_book_trusted = false;
        assert_eq!(
            reference_fork_convergence(&candidate, &event, &inspection).unwrap_err(),
            "convergence_sources_untrusted"
        );
    }

    #[test]
    fn soft_run_limit_defaults_overrides_and_boundaries() {
        assert!(parse_cli(&["--asset", "asset-a"], &[])
            .unwrap()
            .max_run
            .is_zero());
        let cli = parse_cli(
            &["--asset", "asset-a"],
            &[("PM_VALIDATOR_MAX_RUN_SECS", "108000")],
        )
        .unwrap();
        assert_eq!(cli.max_run, Duration::from_secs(108000));
        let cli = parse_cli(
            &["--asset", "asset-a", "--max-run-secs", "0"],
            &[("PM_VALIDATOR_MAX_RUN_SECS", "108000")],
        )
        .unwrap();
        assert!(cli.max_run.is_zero());
        assert_eq!(
            parse_cli(&["--asset", "asset-a", "--max-run-secs=2"], &[])
                .unwrap()
                .max_run,
            Duration::from_secs(2)
        );
        for value in ["", "-1", "1.5", "invalid", "18446744073709551616"] {
            assert!(parse_cli(&["--asset", "asset-a", "--max-run-secs", value], &[]).is_err());
            assert!(parse_cli(
                &["--asset", "asset-a"],
                &[("PM_VALIDATOR_MAX_RUN_SECS", value)]
            )
            .is_err());
        }
        assert!(parse_cli(&["--asset", "asset-a", "--max-run-secs"], &[]).is_err());
        assert!(!run_limit_reached(Duration::ZERO, Duration::MAX));
        assert!(!run_limit_reached(
            Duration::from_secs(1),
            Duration::from_millis(999)
        ));
        assert!(run_limit_reached(
            Duration::from_secs(1),
            Duration::from_secs(1)
        ));
    }

    #[tokio::test(start_paused = true)]
    async fn soft_limit_keeps_raw_drift_and_drains_existing_convergence_retry_and_expiry() {
        let path = env::temp_dir().join(format!(
            "pm-validator-limit-proof-{}-{}.jsonl",
            std::process::id(),
            unix_timestamp_ms()
        ));
        let (job_sender, mut jobs) = mpsc::channel(16);
        let (completions, result_receiver) = mpsc::unbounded_channel();
        let run_id = "soft-limit-test";
        let mut reference = ReferenceForkRuntime {
            stop: ProofCancellation::default(),
            writer: JsonlWriter::new(BufWriter::new(
                OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .open(&path)
                    .unwrap(),
            )),
            tracker: ReferenceForkTracker::new(run_id, 1),
            job_sender: Some(job_sender),
            result_receiver,
            worker: None,
            open_candidates: BTreeSet::new(),
            queued_candidates: BTreeSet::new(),
            retained_candidates: BTreeMap::new(),
            retained_convergences: BTreeMap::new(),
            retained_locators: BTreeMap::new(),
            candidate_deadlines: BTreeMap::new(),
            attempt_states: BTreeMap::new(),
            diagnostics: BTreeMap::new(),
            retry_policy: ReferenceProofRetryPolicy {
                base_ms: 1,
                max_ms: 2,
                max_scan_attempts: 1,
            },
            max_pending_age_ms: DEFAULT_REFERENCE_FORK_MAX_PENDING_AGE_MS,
            max_pending: 16,
        };
        let mut history = HistoryTracker::new(run_id, 1);
        let mut raw = JsonlWriter::new(Vec::new());
        let started = Instant::now();
        let limit = Duration::from_secs(1);
        for round in 1..=2 {
            let inspection = run_limit_inspection("100", true);
            history.begin_round(round, unix_timestamp_ms(), vec!["asset-a".to_owned()], true);
            record_validation(
                &mut history,
                &mut raw,
                Some(&mut reference),
                round,
                &inspection,
                || !run_limit_reached(limit, started.elapsed()),
            )
            .unwrap();
            history.complete_round(round, unix_timestamp_ms()).unwrap();
            if round == 1 {
                assert_eq!(reference.open_candidates.len(), 1);
                tokio::time::advance(limit).await;
            }
        }
        let id = reference.open_candidates.first().unwrap().clone();
        assert_eq!(reference.open_candidates.len(), 1);
        assert!(!proofs_drained(Some(&reference)));
        let summary = history.summary(unix_timestamp_ms(), 2, ReportKind::Periodic);
        assert_eq!(summary.counts.drift, 2);
        assert!(!summary.soak.pass);
        assert_eq!(
            reference
                .tracker
                .summary(&summary, unix_timestamp_ms())
                .counts
                .candidates,
            1
        );

        let inspection = run_limit_inspection("101", false);
        history.begin_round(3, unix_timestamp_ms(), vec!["asset-a".to_owned()], true);
        record_validation(
            &mut history,
            &mut raw,
            Some(&mut reference),
            3,
            &inspection,
            || false,
        )
        .unwrap();
        history.complete_round(3, unix_timestamp_ms()).unwrap();
        assert_eq!(jobs.try_recv().unwrap().candidate.candidate_id, id);
        assert!(reference.queued_candidates.contains(&id));
        assert!(!proofs_drained(Some(&reference)));
        let before_stage_changes = reference.diagnostics[&id].records;
        for (index, stage) in ["GateFirst", "GateFirst", "AssetFirst"].iter().enumerate() {
            reference
                .write_progress(
                    &id,
                    "worker_failure",
                    vec!["redis_read_failed".to_owned()],
                    serde_json::json!({"failure_kind":"runtime", "stage":stage,
                    "file_scan_started":false, "detail":index}),
                )
                .unwrap();
        }
        assert_eq!(reference.diagnostics[&id].records, before_stage_changes + 2);
        completions
            .send(ReferenceProofCompletion {
                candidate_id: id.clone(),
                result: Ok(ReferenceForkProofAttempt {
                    result: ReferenceForkProofResult::Verification(
                        ReferenceForkVerification::Unresolved {
                            reasons: BTreeSet::from([ReconciliationFailureReason::GateChanged]),
                        },
                    ),
                    file_scan_started: false,
                }),
            })
            .unwrap();
        reference.drain_results().unwrap();
        assert!(reference.open_candidates.contains(&id));
        let first_failure_records = reference.diagnostics[&id].records;
        for reason in [
            ReconciliationFailureReason::GateChanged,
            ReconciliationFailureReason::GateStale,
        ] {
            completions
                .send(ReferenceProofCompletion {
                    candidate_id: id.clone(),
                    result: Ok(ReferenceForkProofAttempt {
                        result: ReferenceForkProofResult::Verification(
                            ReferenceForkVerification::Unresolved {
                                reasons: BTreeSet::from([reason]),
                            },
                        ),
                        file_scan_started: false,
                    }),
                })
                .unwrap();
            reference.drain_results().unwrap();
        }
        assert_eq!(
            reference.diagnostics[&id].records,
            first_failure_records + 1
        );
        assert_eq!(reference.diagnostics[&id].worker_completions, 3);
        let retry_at = reference.attempt_states[&id].next_retry_at_ms;
        reference.queue_ready_retries(retry_at).unwrap();
        assert_eq!(jobs.try_recv().unwrap().candidate.candidate_id, id);
        for index in 0..100 {
            reference
                .write_progress(
                    &id,
                    "convergence_admission",
                    vec![format!("test_reason_{}", index % 2)],
                    serde_json::json!({}),
                )
                .unwrap();
        }
        assert_eq!(
            reference.diagnostics[&id].records,
            MAX_REFERENCE_PROGRESS_RECORDS
        );
        reference
            .expire_pending_candidates(reference.candidate_deadlines[&id])
            .unwrap();
        assert!(proofs_drained(Some(&reference)));
        reference
            .queued_candidates
            .insert("unfinished-io".to_owned());
        assert!(!proofs_drained(Some(&reference)));
        reference.queued_candidates.clear();
        reference.stop_worker().await.unwrap();

        let events = String::from_utf8(raw.into_inner())
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str::<ValidationEvent>(line).unwrap())
            .collect::<Vec<_>>();
        assert_eq!(events.len(), 3);
        assert_eq!(
            events
                .iter()
                .filter(|event| event.outcome.verdict == pm_validator::Verdict::Drift)
                .count(),
            2
        );
        let proof_records = std::fs::read_to_string(&path)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
            .collect::<Vec<_>>();
        assert_eq!(
            proof_records
                .iter()
                .filter(|record| record["record_type"] == "reference_fork_candidate")
                .count(),
            1
        );
        assert!(proof_records.iter().any(|record| record["reason_codes"]
            == serde_json::json!(["proof_pending_deadline_exceeded"])));
        let deadline = proof_records
            .iter()
            .find(|record| {
                record["reason_codes"] == serde_json::json!(["proof_pending_deadline_exceeded"])
            })
            .unwrap();
        assert_eq!(deadline["diagnostic"]["last_reason"], "gate_stale");
        assert_eq!(deadline["diagnostic"]["worker_completions"], 3);
        assert_eq!(
            deadline["diagnostic"]["progress_record_limit_reached"],
            true
        );
        assert_eq!(
            deadline["diagnostic"]["convergence_event_id"],
            format!("{run_id}:3")
        );
        assert_eq!(
            proof_records
                .iter()
                .filter(
                    |record| record["record_type"] == "reference_fork_reconciliation"
                        && record["status"] == "PENDING"
                )
                .count(),
            usize::from(MAX_REFERENCE_PROGRESS_RECORDS)
        );
        assert!(reference.diagnostics.is_empty());
        assert!(!proof_records.iter().any(|record| record["reason_codes"]
            == serde_json::json!(["validator_stopped_before_proof_completed"])));
        drop(reference);
        std::fs::remove_file(path).unwrap();
    }

    #[tokio::test]
    async fn explicit_stop_joins_worker_and_terminalizes_active_queued_and_waiting_candidates() {
        for writer_error in [false, true] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let path = env::temp_dir().join(format!(
                "pm-validator-stop-worker-{}-{writer_error}.jsonl",
                std::process::id()
            ));
            let cli = parse_cli(
                &[
                    "--catalog-source",
                    "crypto-hourly",
                    "--reference-fork-output",
                    path.to_str().unwrap(),
                    "--reference-evidence-dir",
                    env::temp_dir().to_str().unwrap(),
                ],
                &[],
            )
            .unwrap();
            let stop = ProofCancellation::default();
            let mut reference = ReferenceForkRuntime::new(
                cli.reference_fork.as_ref().unwrap(),
                &format!("redis://{}/", listener.local_addr().unwrap()),
                Duration::from_secs(15),
                "crypto-hourly",
                "explicit-stop",
                unix_timestamp_ms(),
                stop.clone(),
            )
            .unwrap();
            let mut history = HistoryTracker::new("explicit-stop", unix_timestamp_ms());
            let mut raw = JsonlWriter::new(Vec::new());
            for round in 1..=3 {
                let inspection = run_limit_inspection("100", true);
                record_validation(
                    &mut history,
                    &mut raw,
                    Some(&mut reference),
                    round,
                    &inspection,
                    || true,
                )
                .unwrap();
            }
            assert_eq!(reference.open_candidates.len(), 3);
            for candidate in reference
                .tracker
                .pending_candidates_for_asset("asset-a")
                .into_iter()
                .take(2)
            {
                reference.retained_convergences.insert(
                    candidate.candidate_id.clone(),
                    test_convergence("convergence", unix_timestamp_ms()),
                );
                reference
                    .retained_candidates
                    .insert(candidate.candidate_id.clone(), candidate);
            }
            reference.queue_ready_retries(unix_timestamp_ms()).unwrap();
            assert_eq!(reference.queued_candidates.len(), 2);
            let (mut connection, _) =
                tokio::time::timeout(Duration::from_secs(3), listener.accept())
                    .await
                    .unwrap()
                    .unwrap();
            let mut bytes = [0; 1024];
            assert!(connection.read(&mut bytes).await.unwrap() > 0);
            // The first proof is blocked in Redis while the second is queued and the third awaits
            // convergence. None may wait out the 15-second operation timeout after explicit stop.
            let (loop_result, expected_error) = if writer_error {
                struct FailedWriter;
                impl Write for FailedWriter {
                    fn write(&mut self, _: &[u8]) -> io::Result<usize> {
                        Err(io::Error::other("original raw output failure"))
                    }
                    fn flush(&mut self) -> io::Result<()> {
                        Ok(())
                    }
                }
                let mut failed_raw = JsonlWriter::new(FailedWriter);
                let inspection = run_limit_inspection("100", true);
                let error = record_validation(
                    &mut history,
                    &mut failed_raw,
                    Some(&mut reference),
                    4,
                    &inspection,
                    || true,
                )
                .unwrap_err();
                let message = error.to_string();
                assert!(message.contains("original raw output failure"));
                (Err(error), Some(message))
            } else {
                stop.request_stop();
                reference.queue_ready_retries(unix_timestamp_ms()).unwrap();
                let inspection = run_limit_inspection("100", true);
                record_validation(
                    &mut history,
                    &mut raw,
                    Some(&mut reference),
                    4,
                    &inspection,
                    || true,
                )
                .unwrap();
                (Ok(()), None)
            };
            assert_eq!(reference.open_candidates.len(), 3);
            let cleanup = tokio::time::timeout(
                Duration::from_secs(3),
                finish_validation_loop(loop_result, Some(&mut reference), &stop),
            )
            .await
            .unwrap();
            if let Some(message) = expected_error {
                assert_eq!(cleanup.unwrap_err().to_string(), message);
            } else {
                cleanup.unwrap();
            }
            assert!(stop.is_requested());
            assert!(reference.worker.is_none());
            assert!(proofs_drained(Some(&reference)));
            assert!(reference.job_sender.is_none());
            let records = std::fs::read_to_string(&path)
                .unwrap()
                .lines()
                .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
                .collect::<Vec<_>>();
            let terminal = records
                .iter()
                .filter(|r| {
                    r["record_type"] == "reference_fork_reconciliation" && r["status"] != "PENDING"
                })
                .collect::<Vec<_>>();
            assert_eq!(terminal.len(), 3);
            assert!(terminal.iter().all(|r| r["status"] == "UNRESOLVED"
                && r["reason_codes"]
                    == serde_json::json!(["validator_stopped_before_proof_completed"])));
            assert!(
                !records
                    .iter()
                    .any(|r| r["reason_codes"]
                        == serde_json::json!(["proof_scan_attempts_exhausted"]))
            );
            assert_eq!(
                String::from_utf8(raw.into_inner()).unwrap().lines().count(),
                if writer_error { 3 } else { 4 }
            );
            drop(reference);
            std::fs::remove_file(path).unwrap();
        }
    }

    #[tokio::test]
    async fn explicit_stop_cancels_first_asset_and_finalizes_missing_coverage() {
        let rest = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let redis = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let path = env::temp_dir().join(format!(
            "pm-validator-explicit-stop-{}.jsonl",
            std::process::id()
        ));
        let cli = parse_cli(
            &[
                "--assets",
                "a,b,c,d",
                "--redis-url",
                &format!("redis://{}/", redis.local_addr().unwrap()),
                "--clob-url",
                &format!("http://{}", rest.local_addr().unwrap()),
                "--output",
                path.to_str().unwrap(),
                "--rest-timeout-ms",
                "15000",
                "--redis-timeout-ms",
                "15000",
            ],
            &[],
        )
        .unwrap();
        let stop = ProofCancellation::default();
        let trigger = stop.clone();
        let server = tokio::spawn(async move {
            let (mut first, _) = rest.accept().await.unwrap();
            let mut request = [0; 1024];
            assert!(first.read(&mut request).await.unwrap() > 0);
            trigger.request_stop();
            // A later connection would mean the cancelled round continued scheduling assets.
            assert!(
                tokio::time::timeout(Duration::from_millis(100), rest.accept())
                    .await
                    .is_err()
            );
        });
        tokio::time::timeout(
            Duration::from_secs(3),
            run_with_cli_until_stopped(cli, stop),
        )
        .await
        .unwrap()
        .unwrap();
        server.await.unwrap();
        let records = std::fs::read_to_string(&path)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
            .collect::<Vec<_>>();
        assert_eq!(records.len(), 1);
        let final_record = &records[0];
        assert_eq!(final_record["report_kind"], "FINAL");
        assert_eq!(final_record["latest_round"]["complete"], false);
        assert_eq!(final_record["latest_round"]["checked_asset_count"], 0);
        assert_eq!(
            final_record["latest_round"]["missing_asset_ids"],
            serde_json::json!(["a", "b", "c", "d"])
        );
        assert_eq!(final_record["soak"]["pass"], false);
        std::fs::remove_file(path).unwrap();
    }

    #[tokio::test]
    async fn explicit_stop_during_initial_catalog_emits_no_invented_round() {
        let redis = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let path = env::temp_dir().join(format!(
            "pm-validator-stop-catalog-{}.jsonl",
            std::process::id()
        ));
        let reference_path = path.with_extension("reference.jsonl");
        let cli = parse_cli(
            &[
                "--catalog-source",
                "crypto-hourly",
                "--redis-url",
                &format!("redis://{}/", redis.local_addr().unwrap()),
                "--output",
                path.to_str().unwrap(),
                "--redis-timeout-ms",
                "15000",
                "--reference-fork-output",
                reference_path.to_str().unwrap(),
                "--reference-evidence-dir",
                env::temp_dir().to_str().unwrap(),
            ],
            &[],
        )
        .unwrap();
        let stop = ProofCancellation::default();
        let trigger = stop.clone();
        let server = tokio::spawn(async move {
            let (mut stream, _) = redis.accept().await.unwrap();
            let mut request = [0; 1024];
            assert!(stream.read(&mut request).await.unwrap() > 0);
            trigger.request_stop();
        });
        tokio::time::timeout(
            Duration::from_secs(3),
            run_with_cli_until_stopped(cli, stop),
        )
        .await
        .unwrap()
        .unwrap();
        server.await.unwrap();
        for output in [&path, &reference_path] {
            let records = std::fs::read_to_string(output)
                .unwrap()
                .lines()
                .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
                .collect::<Vec<_>>();
            assert_eq!(records.len(), 1);
            assert_eq!(records[0]["report_kind"], "FINAL");
            if output == &path {
                assert_eq!(records[0]["rounds_completed"], 0);
                assert!(records[0]["latest_round"].is_null());
            } else {
                assert_eq!(records[0]["counts"]["candidates"], 0);
            }
            std::fs::remove_file(output).unwrap();
        }
    }

    #[tokio::test(start_paused = true)]
    async fn soft_limit_run_finishes_complete_rounds_with_one_flushed_final() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let path = env::temp_dir().join(format!(
            "pm-validator-limit-final-{}-{}.jsonl",
            std::process::id(),
            unix_timestamp_ms()
        ));
        let cli = parse_cli(
            &[
                "--assets",
                "asset-a,asset-b",
                "--redis-url",
                &format!("redis://{address}/"),
                "--clob-url",
                &format!("http://{address}"),
                "--output",
                path.to_str().unwrap(),
                "--redis-timeout-ms",
                "1",
                "--rest-timeout-ms",
                "1",
                "--max-run-secs",
                "1",
            ],
            &[],
        )
        .unwrap();
        tokio::time::timeout(Duration::from_secs(90), run_with_cli(cli))
            .await
            .unwrap()
            .unwrap();
        let records = std::fs::read_to_string(&path)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
            .collect::<Vec<_>>();
        assert_eq!(
            records
                .iter()
                .filter(|record| record["report_kind"] == "FINAL")
                .count(),
            1
        );
        let final_record = records.last().unwrap();
        assert_eq!(final_record["report_kind"], "FINAL");
        assert_eq!(final_record["latest_round"]["expected_asset_count"], 2);
        assert_eq!(final_record["latest_round"]["checked_asset_count"], 2);
        assert_eq!(final_record["latest_round"]["complete"], true);
        std::fs::remove_file(&path).unwrap();

        let reference_path = path.with_extension("reference.jsonl");
        let cli = parse_cli(
            &[
                "--catalog-source",
                "crypto-hourly",
                "--redis-url",
                &format!("redis://{address}/"),
                "--clob-url",
                &format!("http://{address}"),
                "--output",
                path.to_str().unwrap(),
                "--reference-fork-output",
                reference_path.to_str().unwrap(),
                "--reference-evidence-dir",
                env::temp_dir().to_str().unwrap(),
                "--redis-timeout-ms",
                "1",
                "--rest-timeout-ms",
                "1",
                "--max-run-secs",
                "1",
            ],
            &[],
        )
        .unwrap();
        tokio::time::timeout(Duration::from_secs(90), run_with_cli(cli))
            .await
            .unwrap()
            .unwrap();
        for output in [&path, &reference_path] {
            let records = std::fs::read_to_string(output)
                .unwrap()
                .lines()
                .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
                .collect::<Vec<_>>();
            assert_eq!(
                records
                    .iter()
                    .filter(|record| record["report_kind"] == "FINAL")
                    .count(),
                1
            );
            assert_eq!(records.last().unwrap()["report_kind"], "FINAL");
            std::fs::remove_file(output).unwrap();
        }
    }

    #[test]
    fn validator_deployment_rolls_soft_runs_without_duplicate_stdout_logs() {
        for unit in [
            include_str!("../../../infra/systemd/pm-validator@.service"),
            include_str!("../../../infra/soak/pm-soak-validator.service"),
        ] {
            assert!(unit.lines().any(|line| line == "Restart=always"));
            assert!(unit.lines().any(|line| line == "StandardOutput=null"));
            assert!(unit.lines().any(|line| line == "StandardError=journal"));
        }
        for config in [
            include_str!("../../../infra/aws/host/crypto-hourly-validator.env"),
            include_str!("../../../infra/soak/crypto-hourly-validator.env"),
            include_str!("../../../infra/systemd/pm-validator.env.example"),
        ] {
            assert!(config
                .lines()
                .any(|line| line == "PM_VALIDATOR_MAX_RUN_SECS=108000"));
        }
    }

    #[test]
    fn replay_stage_failures_remain_terminal_invalid() {
        for reason in [
            ReconciliationFailureReason::ReplayFailed,
            ReconciliationFailureReason::ReplayRootStateMismatch,
            ReconciliationFailureReason::ReplayTransitionBeforeMismatch,
            ReconciliationFailureReason::ReplayTransitionAfterMismatch,
            ReconciliationFailureReason::ReplayMaterializedTailMismatch,
            ReconciliationFailureReason::ReplayVerifiedChainMismatch,
            ReconciliationFailureReason::ReplayResponseMetadataMismatch,
            ReconciliationFailureReason::ReplayResponseHashMismatch,
        ] {
            assert!(proof_reason_is_invalid(reason), "reason={}", reason.code());
        }
    }

    #[test]
    fn retired_archive_corruption_is_terminal_invalid_but_dynamic_gate_change_retries() {
        assert_eq!(
            proof_failure_terminal_status(&[ReconciliationFailureReason::RetiredEvidenceInvalid]),
            Some(ReferenceForkStatus::Invalid)
        );
        assert_eq!(
            proof_failure_terminal_status(&[ReconciliationFailureReason::GateChanged]),
            None,
            "a candidate-matching immutable archive may retry after the dynamic gate converges"
        );
    }

    #[test]
    fn incomplete_or_ambiguous_prefix_evidence_is_terminal_unresolved() {
        for reason in [
            ReconciliationFailureReason::CandidateStateAmbiguous,
            ReconciliationFailureReason::PrefixClassificationMismatch,
            ReconciliationFailureReason::PrefixEvidenceMissing,
            ReconciliationFailureReason::PrefixEvidenceTruncated,
        ] {
            assert_eq!(
                proof_failure_terminal_status(&[reason]),
                Some(ReferenceForkStatus::Unresolved),
                "reason={}",
                reason.code()
            );
        }
        for reason in [
            ReconciliationFailureReason::PrefixMetadataInvalid,
            ReconciliationFailureReason::PrefixStillAuthorized,
        ] {
            assert_eq!(
                proof_failure_terminal_status(&[reason]),
                Some(ReferenceForkStatus::Invalid),
                "reason={}",
                reason.code()
            );
        }
    }

    fn take_resp_command(buffer: &mut Vec<u8>) -> Option<Vec<Vec<u8>>> {
        fn line_end(bytes: &[u8], start: usize) -> Option<usize> {
            bytes[start..]
                .windows(2)
                .position(|window| window == b"\r\n")
                .map(|offset| start + offset)
        }

        if buffer.first().copied()? != b'*' {
            return None;
        }
        let count_end = line_end(buffer, 1)?;
        let count = std::str::from_utf8(&buffer[1..count_end])
            .ok()?
            .parse::<usize>()
            .ok()?;
        let mut cursor = count_end + 2;
        let mut parts = Vec::with_capacity(count);
        for _ in 0..count {
            if buffer.get(cursor).copied()? != b'$' {
                return None;
            }
            let length_end = line_end(buffer, cursor + 1)?;
            let length = std::str::from_utf8(&buffer[cursor + 1..length_end])
                .ok()?
                .parse::<usize>()
                .ok()?;
            let value_start = length_end + 2;
            let value_end = value_start.checked_add(length)?;
            if buffer.get(value_end..value_end + 2)? != b"\r\n" {
                return None;
            }
            parts.push(buffer[value_start..value_end].to_vec());
            cursor = value_end + 2;
        }
        buffer.drain(..cursor);
        Some(parts)
    }

    async fn serve_redis_connection(
        mut stream: tokio::net::TcpStream,
        catalog: Option<&str>,
    ) -> io::Result<()> {
        let mut pending = Vec::new();
        let mut chunk = [0_u8; 4096];
        loop {
            let read = stream.read(&mut chunk).await?;
            if read == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "Redis test client closed before GET",
                ));
            }
            pending.extend_from_slice(&chunk[..read]);
            while let Some(command) = take_resp_command(&mut pending) {
                let name = command.first().map(Vec::as_slice).unwrap_or_default();
                if name.eq_ignore_ascii_case(b"CLIENT") {
                    stream.write_all(b"+OK\r\n").await?;
                } else if name.eq_ignore_ascii_case(b"GET") {
                    if let Some(catalog) = catalog {
                        stream
                            .write_all(format!("${}\r\n", catalog.len()).as_bytes())
                            .await?;
                        stream.write_all(catalog.as_bytes()).await?;
                        stream.write_all(b"\r\n").await?;
                        stream.flush().await?;
                    }
                    return Ok(());
                } else {
                    stream
                        .write_all(b"-ERR unsupported test command\r\n")
                        .await?;
                }
            }
        }
    }

    async fn serve_catalog_after_disconnect(
        listener: TcpListener,
        catalog: String,
    ) -> io::Result<usize> {
        let (first, _) = listener.accept().await?;
        serve_redis_connection(first, None).await?;

        let (second, _) = listener.accept().await?;
        serve_redis_connection(second, Some(&catalog)).await?;
        Ok(2)
    }

    #[test]
    fn proof_retries_retain_the_first_exact_convergence() {
        let mut retained = BTreeMap::new();
        let first = test_convergence("first", 10);
        let later = test_convergence("later", 20);

        let selected = retain_first_convergence(&mut retained, "candidate", || Some(first.clone()))
            .expect("first convergence retained");
        assert_eq!(selected.validation_event_id, "first");
        let selected = retain_first_convergence(&mut retained, "candidate", || Some(later))
            .expect("retained convergence reused");
        assert_eq!(selected.validation_event_id, first.validation_event_id);
        assert_eq!(retained.len(), 1);
    }

    #[test]
    fn proof_retry_state_uses_bounded_exponential_backoff() {
        let policy = ReferenceProofRetryPolicy {
            base_ms: 60_000,
            max_ms: 900_000,
            max_scan_attempts: 3,
        };
        let mut state = ReferenceProofAttemptState::default();

        assert_eq!(
            state.record_pending(1_000, "missing_evidence", false, policy),
            ProofRetryDecision::Backoff {
                retry_at_ms: 61_000
            }
        );
        assert!(!state.ready(60_999));
        assert!(state.ready(61_000));
        assert_eq!(state.scan_attempts, 0);

        for _ in 0..8 {
            let _ = state.record_pending(61_000, "gate_stale", false, policy);
        }
        assert_eq!(state.next_retry_at_ms, 961_000);
        assert_eq!(state.last_reason.as_deref(), Some("gate_stale"));
    }

    #[test]
    fn proof_retry_state_bounds_expensive_scans_without_charging_preflight() {
        let policy = ReferenceProofRetryPolicy {
            base_ms: 60_000,
            max_ms: 900_000,
            max_scan_attempts: 1,
        };
        let mut state = ReferenceProofAttemptState::default();

        assert!(matches!(
            state.record_pending(0, "missing_evidence", false, policy),
            ProofRetryDecision::Backoff { .. }
        ));
        assert_eq!(state.scan_attempts, 0);
        assert_eq!(
            state.record_pending(60_000, "asset_read_changed", true, policy),
            ProofRetryDecision::ScanAttemptsExhausted
        );
        assert_eq!(state.scan_attempts, 1);
    }

    #[test]
    fn proof_retry_backoff_is_isolated_per_candidate() {
        let policy = ReferenceProofRetryPolicy {
            base_ms: 60_000,
            max_ms: 900_000,
            max_scan_attempts: 1,
        };
        let mut states = BTreeMap::<String, ReferenceProofAttemptState>::new();
        let _ = states
            .entry("candidate-a".to_owned())
            .or_default()
            .record_pending(1_000, "missing_evidence", false, policy);

        assert!(!states["candidate-a"].ready(1_001));
        assert!(states
            .get("candidate-b")
            .is_none_or(|state| state.ready(1_001)));
    }

    #[test]
    fn autonomous_retry_selects_ready_jobs_without_a_new_validation() {
        let open = BTreeSet::from(["candidate-a".to_owned(), "candidate-b".to_owned()]);
        let mut queued = BTreeSet::from(["candidate-b".to_owned()]);
        let mut states = BTreeMap::<String, ReferenceProofAttemptState>::new();
        let deadlines = BTreeMap::from([
            ("candidate-a".to_owned(), 3_000),
            ("candidate-b".to_owned(), 3_000),
        ]);
        states.insert(
            "candidate-a".to_owned(),
            ReferenceProofAttemptState {
                next_retry_at_ms: 2_000,
                ..ReferenceProofAttemptState::default()
            },
        );

        assert!(!proof_job_ready(
            &open,
            &queued,
            &states,
            &deadlines,
            "candidate-a",
            1_999
        ));
        assert!(proof_job_ready(
            &open,
            &queued,
            &states,
            &deadlines,
            "candidate-a",
            2_000
        ));
        assert!(!proof_job_ready(
            &open,
            &queued,
            &states,
            &deadlines,
            "candidate-b",
            2_000
        ));
        queued.remove("candidate-b");
        assert!(proof_job_ready(
            &open,
            &queued,
            &states,
            &deadlines,
            "candidate-b",
            2_000
        ));
        assert!(!proof_job_ready(
            &open, &queued, &states, &deadlines, "retired", 2_000
        ));
        assert!(proof_job_ready(
            &open,
            &queued,
            &states,
            &deadlines,
            "candidate-a",
            2_999
        ));
        assert!(!proof_job_ready(
            &open,
            &queued,
            &states,
            &deadlines,
            "candidate-a",
            3_000
        ));
    }

    #[test]
    fn pending_candidate_deadline_is_inclusive_and_candidate_scoped() {
        let deadlines = BTreeMap::from([
            ("candidate-a".to_owned(), 2_000),
            ("candidate-b".to_owned(), 3_000),
        ]);

        assert!(expired_candidate_ids(&deadlines, 1_999).is_empty());
        assert_eq!(
            expired_candidate_ids(&deadlines, 2_000),
            vec!["candidate-a".to_owned()]
        );
        assert_eq!(
            expired_candidate_ids(&deadlines, 3_000),
            vec!["candidate-a".to_owned(), "candidate-b".to_owned()]
        );
        let open = BTreeSet::from(["candidate-a".to_owned()]);
        assert!(candidate_completion_allowed(
            &open,
            &deadlines,
            "candidate-a",
            1_999
        ));
        assert!(!candidate_completion_allowed(
            &open,
            &deadlines,
            "candidate-a",
            2_000
        ));
    }

    #[test]
    fn split_freshness_defaults_match_validator_contract() {
        let cli = parse_cli(&["--asset", "asset-1"], &[]).unwrap();

        assert_eq!(
            cli.exchange_freshness,
            Duration::from_millis(DEFAULT_EXCHANGE_FRESHNESS_MS)
        );
        assert_eq!(
            cli.publication_freshness,
            Duration::from_millis(DEFAULT_PUBLICATION_FRESHNESS_MS)
        );
        assert!(!cli.legacy_freshness_used);
    }

    #[test]
    fn specific_environment_values_override_legacy_per_dimension() {
        let legacy = parse_cli(
            &["--asset", "asset-1"],
            &[("PM_VALIDATOR_FRESHNESS_MS", "8000")],
        )
        .unwrap();
        assert_eq!(legacy.exchange_freshness, Duration::from_millis(8_000));
        assert_eq!(legacy.publication_freshness, Duration::from_millis(8_000));
        assert!(legacy.legacy_freshness_used);

        let split = parse_cli(
            &["--asset", "asset-1"],
            &[
                ("PM_VALIDATOR_FRESHNESS_MS", "8000"),
                ("PM_VALIDATOR_EXCHANGE_FRESHNESS_MS", "9000"),
                ("PM_VALIDATOR_PUBLICATION_FRESHNESS_MS", "140000"),
            ],
        )
        .unwrap();
        assert_eq!(split.exchange_freshness, Duration::from_millis(9_000));
        assert_eq!(split.publication_freshness, Duration::from_millis(140_000));
        assert!(!split.legacy_freshness_used);
    }

    #[test]
    fn specific_cli_overrides_legacy_cli_regardless_of_argument_order() {
        let environment = [
            ("PM_VALIDATOR_EXCHANGE_FRESHNESS_MS", "9000"),
            ("PM_VALIDATOR_PUBLICATION_FRESHNESS_MS", "140000"),
        ];
        let forward = parse_cli(
            &[
                "--asset",
                "asset-1",
                "--freshness-ms",
                "7000",
                "--exchange-freshness-ms",
                "6000",
            ],
            &environment,
        )
        .unwrap();
        let reverse = parse_cli(
            &[
                "--asset",
                "asset-1",
                "--exchange-freshness-ms",
                "6000",
                "--freshness-ms",
                "7000",
            ],
            &environment,
        )
        .unwrap();

        for cli in [forward, reverse] {
            assert_eq!(cli.exchange_freshness, Duration::from_millis(6_000));
            assert_eq!(cli.publication_freshness, Duration::from_millis(7_000));
            assert!(cli.legacy_freshness_used);
        }
    }

    #[test]
    fn every_freshness_cli_rejects_zero() {
        for flag in [
            "--exchange-freshness-ms",
            "--publication-freshness-ms",
            "--freshness-ms",
        ] {
            let error = parse_cli(&["--asset", "asset-1", flag, "0"], &[]).unwrap_err();
            assert!(error.contains("must be greater than zero"), "{error}");
        }
    }

    #[test]
    fn catalog_source_is_authoritative_and_static_assets_are_mutually_exclusive() {
        let cli = parse_cli(&[], &[("PM_VALIDATOR_CATALOG_SOURCE", "crypto-hourly")]).unwrap();
        assert!(cli.assets.is_empty());
        assert_eq!(cli.catalog_source.as_deref(), Some("crypto-hourly"));

        let error = parse_cli(
            &["--asset", "asset-1"],
            &[("PM_VALIDATOR_CATALOG_SOURCE", "crypto-hourly")],
        )
        .unwrap_err();
        assert!(error.contains("mutually exclusive"));
    }

    #[test]
    fn reference_fork_mode_is_explicit_bounded_and_catalog_scoped() {
        let cli = parse_cli(
            &[],
            &[
                ("PM_VALIDATOR_CATALOG_SOURCE", "crypto-hourly"),
                (
                    "PM_VALIDATOR_REFERENCE_FORK_OUTPUT",
                    "/tmp/reference-fork.jsonl",
                ),
                (
                    "PM_VALIDATOR_REFERENCE_EVIDENCE_DIR",
                    "/var/lib/pm-reference-evidence",
                ),
                ("PM_VALIDATOR_REFERENCE_EVIDENCE_FRESHNESS_MS", "80000"),
                ("PM_VALIDATOR_REFERENCE_FORK_MAX_PENDING", "7"),
                ("PM_VALIDATOR_REFERENCE_FORK_MAX_SCAN_BYTES", "123456"),
                ("PM_VALIDATOR_REFERENCE_FORK_RETRY_BASE_MS", "70000"),
                ("PM_VALIDATOR_REFERENCE_FORK_RETRY_MAX_MS", "800000"),
                ("PM_VALIDATOR_REFERENCE_FORK_MAX_PENDING_AGE_MS", "900000"),
                ("PM_VALIDATOR_REFERENCE_FORK_MAX_SCAN_ATTEMPTS", "2"),
            ],
        )
        .unwrap();
        let reference = cli.reference_fork.unwrap();
        assert_eq!(reference.output, PathBuf::from("/tmp/reference-fork.jsonl"));
        assert_eq!(
            reference.evidence_dir,
            PathBuf::from("/var/lib/pm-reference-evidence")
        );
        assert_eq!(reference.evidence_freshness, Duration::from_millis(80_000));
        assert_eq!(reference.max_pending, 7);
        assert_eq!(reference.max_scan_bytes, 123_456);
        assert_eq!(reference.max_pending_age_ms, 900_000);
        assert_eq!(
            reference.retry_policy,
            ReferenceProofRetryPolicy {
                base_ms: 70_000,
                max_ms: 800_000,
                max_scan_attempts: 2,
            }
        );
    }

    #[test]
    fn reference_fork_retry_defaults_are_resource_safe() {
        let cli = parse_cli(
            &[],
            &[
                ("PM_VALIDATOR_CATALOG_SOURCE", "crypto-hourly"),
                (
                    "PM_VALIDATOR_REFERENCE_FORK_OUTPUT",
                    "/tmp/reference-fork.jsonl",
                ),
                (
                    "PM_VALIDATOR_REFERENCE_EVIDENCE_DIR",
                    "/var/lib/pm-reference-evidence",
                ),
            ],
        )
        .unwrap();
        assert_eq!(
            cli.reference_fork
                .as_ref()
                .expect("reference mode")
                .retry_policy,
            ReferenceProofRetryPolicy {
                base_ms: 1_000,
                max_ms: 60_000,
                max_scan_attempts: 1,
            }
        );
        assert_eq!(
            cli.reference_fork
                .as_ref()
                .expect("reference mode")
                .max_scan_bytes,
            64 * 1024 * 1024 * 1024
        );
        assert_eq!(
            cli.reference_fork
                .expect("reference mode")
                .max_pending_age_ms,
            12 * 60 * 60 * 1_000
        );
    }

    #[test]
    fn reference_fork_mode_rejects_unsafe_or_ambiguous_configuration() {
        let base = [
            ("PM_VALIDATOR_CATALOG_SOURCE", "crypto-hourly"),
            (
                "PM_VALIDATOR_REFERENCE_FORK_OUTPUT",
                "/tmp/reference-fork.jsonl",
            ),
        ];
        let error = parse_cli(&[], &base).unwrap_err();
        assert!(error.contains("reference-evidence-dir"), "{error}");

        let error = parse_cli(
            &[],
            &[
                base[0],
                base[1],
                ("PM_VALIDATOR_REFERENCE_EVIDENCE_DIR", "relative/path"),
            ],
        )
        .unwrap_err();
        assert!(error.contains("must be absolute"), "{error}");

        let error = parse_cli(
            &["--asset", "asset-1"],
            &[
                base[1],
                (
                    "PM_VALIDATOR_REFERENCE_EVIDENCE_DIR",
                    "/var/lib/pm-reference-evidence",
                ),
            ],
        )
        .unwrap_err();
        assert!(error.contains("requires --catalog-source"), "{error}");

        let error = parse_cli(
            &[],
            &[
                base[0],
                ("PM_VALIDATOR_OUTPUT", "/tmp/reference-fork.jsonl"),
                base[1],
                (
                    "PM_VALIDATOR_REFERENCE_EVIDENCE_DIR",
                    "/var/lib/pm-reference-evidence",
                ),
            ],
        )
        .unwrap_err();
        assert!(error.contains("must differ"), "{error}");

        for (name, value) in [
            ("PM_VALIDATOR_REFERENCE_FORK_MAX_PENDING", "0"),
            ("PM_VALIDATOR_REFERENCE_FORK_MAX_SCAN_BYTES", "0"),
            ("PM_VALIDATOR_REFERENCE_FORK_MAX_PENDING_AGE_MS", "0"),
            ("PM_VALIDATOR_REFERENCE_FORK_MAX_SCAN_ATTEMPTS", "0"),
        ] {
            let error = parse_cli(
                &[],
                &[
                    base[0],
                    base[1],
                    (
                        "PM_VALIDATOR_REFERENCE_EVIDENCE_DIR",
                        "/var/lib/pm-reference-evidence",
                    ),
                    (name, value),
                ],
            )
            .unwrap_err();
            assert!(error.contains("greater than zero"), "{error}");
        }

        let error = parse_cli(
            &[],
            &[
                base[0],
                base[1],
                (
                    "PM_VALIDATOR_REFERENCE_EVIDENCE_DIR",
                    "/var/lib/pm-reference-evidence",
                ),
                ("PM_VALIDATOR_REFERENCE_FORK_RETRY_BASE_MS", "60000"),
                ("PM_VALIDATOR_REFERENCE_FORK_RETRY_MAX_MS", "59999"),
            ],
        )
        .unwrap_err();
        assert!(error.contains("must be at least"), "{error}");
    }

    #[test]
    fn catalog_decode_is_sorted_deduplicated_and_fail_closed() {
        let json = serde_json::json!({
            "schema_version": VIEW_SCHEMA_VERSION,
            "source": "crypto-hourly",
            "published_at_ms": 9_950,
            "markets": [
                {"outcomes": [{"asset_id": "2"}, {"asset_id": "1"}]},
                {"outcomes": [{"asset_id": "3"}, {"asset_id": "2"}]}
            ]
        })
        .to_string();
        assert_eq!(
            decode_catalog_assets("crypto-hourly", 100, 10_000, &json).unwrap(),
            vec!["1", "2", "3"]
        );
        let mut old_schema: serde_json::Value = serde_json::from_str(&json).unwrap();
        old_schema["schema_version"] = serde_json::json!(1);
        assert!(
            decode_catalog_assets("crypto-hourly", 100, 10_000, &old_schema.to_string()).is_err()
        );
        assert!(decode_catalog_assets("daily-temperature", 100, 10_000, &json).is_err());
        assert!(decode_catalog_assets("crypto-hourly", 49, 10_000, &json).is_err());
        assert!(decode_catalog_assets("crypto-hourly", 100, 9_000, &json).is_err());
    }

    #[tokio::test]
    async fn catalog_reader_reconnects_after_redis_disconnect() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let now_ms = unix_timestamp_ms();
        let catalog = serde_json::json!({
            "schema_version": VIEW_SCHEMA_VERSION,
            "source": "crypto-hourly",
            "published_at_ms": now_ms,
            "markets": [
                {"outcomes": [{"asset_id": "asset-b"}, {"asset_id": "asset-a"}]}
            ]
        })
        .to_string();
        let server = tokio::spawn(serve_catalog_after_disconnect(listener, catalog));
        let reader = CatalogAssetReader::connect(
            &format!("redis://{address}/"),
            "crypto-hourly",
            Duration::from_secs(2),
            Duration::from_secs(60),
        )
        .unwrap();

        assert!(reader.read_assets().await.is_err());
        assert_eq!(
            reader.read_assets().await.unwrap(),
            vec!["asset-a".to_owned(), "asset-b".to_owned()]
        );
        assert_eq!(server.await.unwrap().unwrap(), 2);
    }
}
