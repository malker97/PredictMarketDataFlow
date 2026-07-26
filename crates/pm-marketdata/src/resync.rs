//! Bounded REST order-book recovery for T2.2 resync requests.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use futures_util::stream::{FuturesUnordered, StreamExt};
use pm_core::types::recording::{RecordingKind, RecordingLine};
use pm_core::types::rest::OrderBookResponse;
use pm_orderbook::{
    generate_orderbook_summary_hash, ApplyOutcome, ApplyRejection, DirtyReason, OrderBook,
    SyncState, SyncStateKind,
};
use serde_json::Value;
use thiserror::Error;
use tokio::sync::{mpsc, Mutex};
use tokio::time::{sleep, sleep_until, Instant};

use crate::metrics::{Counter, MetricsHandle, MetricsRegistry};
use crate::redis::{RedisPublishChange, RedisPublisherHandle};
use crate::reference_evidence::{
    ReferenceBookState, ReferenceDisposition, ReferenceMutationSource, ReferenceTransition,
    RestCausalContext,
};
use crate::target_refresh::DEFAULT_TARGET_REFRESH_ASSET_COOLDOWN;
use crate::ws::{
    NoopRecordingHook, RecordingHook, ResyncRequest, SharedBookSet, SharedConnectionState,
    TargetRefreshCause, TargetRefreshFloor, TargetRefreshRequest,
    SNAPSHOT_ROLLBACK_STALL_MIN_ELAPSED_MS, SNAPSHOT_ROLLBACK_STALL_MIN_ROUNDS,
};

/// Public CLOB API origin used by [`ClobRestClient`] by default.
pub const DEFAULT_CLOB_REST_BASE_URL: &str = "https://clob.polymarket.com";

const EXHAUSTION_INITIAL_BACKOFF: Duration = Duration::from_secs(5);
const EXHAUSTION_MAX_BACKOFF: Duration = Duration::from_secs(5 * 60);
pub(crate) const MIN_SNAPSHOT_ROLLBACK_RETRY_FLOOR: Duration = Duration::from_millis(500);

/// A decoded `GET /book` response plus its original JSON value for lossless recording.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RestBookPayload {
    /// Typed snapshot passed to the T1.3 state machine.
    pub snapshot: OrderBookResponse,
    /// Original response JSON written to the v1 recording stream.
    pub raw: Value,
}

impl RestBookPayload {
    /// Builds a mock or adapter response from a typed snapshot.
    pub fn from_snapshot(snapshot: OrderBookResponse) -> Result<Self, RestClientError> {
        let raw = serde_json::to_value(&snapshot)
            .map_err(|error| RestClientError::Decode(error.to_string()))?;
        Ok(Self { snapshot, raw })
    }
}

/// Mockable failures at the CLOB REST boundary.
#[derive(Clone, Debug, Error, PartialEq, Eq)]
pub enum RestClientError {
    /// Request construction or transport failed.
    #[error("CLOB REST transport failed: {0}")]
    Transport(String),
    /// The endpoint returned a non-success status.
    #[error("CLOB REST returned HTTP status {0}")]
    HttpStatus(u16),
    /// The response body did not decode as the expected book schema.
    #[error("CLOB REST book response was invalid: {0}")]
    Decode(String),
}

/// Injectable asynchronous boundary for `GET /book?token_id=...`.
pub trait RestBookClient: Send + Sync {
    /// Fetches and decodes one complete book without mutating local state.
    fn get_book<'a>(
        &'a self,
        asset_id: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<RestBookPayload, RestClientError>> + Send + 'a>>;
}

/// HTTP settings for the production [`ClobRestClient`].
#[derive(Clone, Debug)]
pub struct ClobRestClientConfig {
    /// CLOB API origin.
    pub base_url: String,
    /// User-Agent attached to requests.
    pub user_agent: String,
    /// Per-request timeout.
    pub request_timeout: Duration,
}

impl Default for ClobRestClientConfig {
    fn default() -> Self {
        Self {
            base_url: DEFAULT_CLOB_REST_BASE_URL.to_owned(),
            user_agent: "pm-marketdata/0.1".to_owned(),
            request_timeout: Duration::from_secs(15),
        }
    }
}

/// Reqwest-backed implementation of the injectable REST boundary.
#[derive(Clone, Debug)]
pub struct ClobRestClient {
    http: reqwest::Client,
    endpoint: reqwest::Url,
}

impl ClobRestClient {
    /// Builds a client without making a network request.
    pub fn new(config: ClobRestClientConfig) -> Result<Self, RestClientError> {
        if config.request_timeout.is_zero() {
            return Err(RestClientError::Transport(
                "request_timeout must be greater than zero".to_owned(),
            ));
        }
        let base_url = config.base_url.trim().trim_end_matches('/');
        if base_url.is_empty() {
            return Err(RestClientError::Transport(
                "base_url must not be empty".to_owned(),
            ));
        }
        let endpoint = reqwest::Url::parse(&format!("{base_url}/book"))
            .map_err(|error| RestClientError::Transport(error.to_string()))?;
        let http = reqwest::Client::builder()
            .user_agent(config.user_agent)
            .timeout(config.request_timeout)
            .build()
            .map_err(|error| RestClientError::Transport(error.to_string()))?;
        Ok(Self { http, endpoint })
    }
}

impl RestBookClient for ClobRestClient {
    fn get_book<'a>(
        &'a self,
        asset_id: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<RestBookPayload, RestClientError>> + Send + 'a>> {
        Box::pin(async move {
            let response = self
                .http
                .get(self.endpoint.clone())
                .query(&[("token_id", asset_id)])
                .send()
                .await
                .map_err(|error| RestClientError::Transport(error.to_string()))?;
            if !response.status().is_success() {
                return Err(RestClientError::HttpStatus(response.status().as_u16()));
            }
            let body = response
                .bytes()
                .await
                .map_err(|error| RestClientError::Transport(error.to_string()))?;
            let raw = serde_json::from_slice::<Value>(&body)
                .map_err(|error| RestClientError::Decode(error.to_string()))?;
            let snapshot = serde_json::from_value::<OrderBookResponse>(raw.clone())
                .map_err(|error| RestClientError::Decode(error.to_string()))?;
            Ok(RestBookPayload { snapshot, raw })
        })
    }
}

/// A paced global rate limit shared by every worker job.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RestRateLimit {
    /// Maximum evenly paced starts within `period`.
    pub requests: u32,
    /// Time window for `requests`.
    pub period: Duration,
}

impl Default for RestRateLimit {
    fn default() -> Self {
        // The KB documents 1,500 `/book` requests per 10 seconds. Pacing at 100/s consumes at
        // most 1,000/10s, leaving one third of the published endpoint budget for other callers.
        Self {
            requests: 100,
            period: Duration::from_secs(1),
        }
    }
}

impl RestRateLimit {
    fn spacing(self) -> Result<Duration, ResyncConfigError> {
        if self.requests == 0 || self.period.is_zero() {
            return Err(ResyncConfigError::InvalidRateLimit);
        }
        let spacing = self.period / self.requests;
        if spacing.is_zero() {
            return Err(ResyncConfigError::RateLimitTooFine);
        }
        Ok(spacing)
    }
}

/// Retry, concurrency, and global pacing settings for [`ResyncWorker`].
#[derive(Clone, Debug)]
pub struct ResyncWorkerConfig {
    /// Maximum number of distinct assets with active REST attempts.
    pub max_concurrency: usize,
    /// Total attempts per request, including the initial attempt.
    pub max_attempts: u32,
    /// Delay after the first failed attempt.
    pub initial_backoff: Duration,
    /// Upper bound for exponential retry delay.
    pub max_backoff: Duration,
    /// Minimum retry delay after a snapshot older than the local WebSocket watermark.
    pub snapshot_rollback_retry_floor: Duration,
    /// Global paced request-start budget.
    pub rate_limit: RestRateLimit,
}

impl Default for ResyncWorkerConfig {
    fn default() -> Self {
        Self {
            max_concurrency: 8,
            max_attempts: 3,
            initial_backoff: Duration::from_millis(100),
            max_backoff: Duration::from_secs(2),
            snapshot_rollback_retry_floor: MIN_SNAPSHOT_ROLLBACK_RETRY_FLOOR,
            rate_limit: RestRateLimit::default(),
        }
    }
}

/// Invalid worker settings that would remove a safety bound.
#[derive(Clone, Debug, Error, PartialEq, Eq)]
pub enum ResyncConfigError {
    /// No job could make progress.
    #[error("resync max_concurrency must be greater than zero")]
    ZeroConcurrency,
    /// Requests would never reach REST.
    #[error("resync max_attempts must be greater than zero")]
    ZeroAttempts,
    /// Exponential retry would spin without yielding.
    #[error("resync initial_backoff must be greater than zero")]
    ZeroInitialBackoff,
    /// The configured cap is below the first delay.
    #[error("resync max_backoff must be at least initial_backoff")]
    BackoffCapTooSmall,
    /// A shorter floor would preserve the observed REST/WS race.
    #[error("resync snapshot_rollback_retry_floor must be at least 500ms")]
    SnapshotRollbackRetryFloorTooSmall,
    /// The rate limit cannot admit any requests.
    #[error("resync rate-limit requests and period must be greater than zero")]
    InvalidRateLimit,
    /// Even pacing cannot be represented at nanosecond resolution.
    #[error("resync rate-limit spacing is below one nanosecond")]
    RateLimitTooFine,
}

impl ResyncWorkerConfig {
    fn validate(&self) -> Result<Duration, ResyncConfigError> {
        if self.max_concurrency == 0 {
            return Err(ResyncConfigError::ZeroConcurrency);
        }
        if self.max_attempts == 0 {
            return Err(ResyncConfigError::ZeroAttempts);
        }
        if self.initial_backoff.is_zero() {
            return Err(ResyncConfigError::ZeroInitialBackoff);
        }
        if self.max_backoff < self.initial_backoff {
            return Err(ResyncConfigError::BackoffCapTooSmall);
        }
        if self.snapshot_rollback_retry_floor < MIN_SNAPSHOT_ROLLBACK_RETRY_FLOOR {
            return Err(ResyncConfigError::SnapshotRollbackRetryFloorTooSmall);
        }
        self.rate_limit.spacing()
    }
}

/// Result for one bounded resync round or a terminal obsolete request.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ResyncAssetOutcome {
    /// A T1.3 hash check returned the book to `Synced`.
    Synced {
        /// Asset recovered.
        asset_id: String,
        /// Attempts consumed.
        attempts: u32,
    },
    /// Recovery handed control to an incomplete live batch.
    ///
    /// This can follow REST replay or a newer WebSocket recovery that overtook an in-flight REST
    /// response. The book remains fail-closed in `Pending` until the normal WS boundary/quiet
    /// finalizer settles that batch.
    PendingHandoff {
        /// Asset handed back to live batch processing.
        asset_id: String,
        /// REST attempts consumed before the handoff.
        attempts: u32,
    },
    /// The request became obsolete before REST began or while its response was in flight.
    AlreadySynced {
        /// Asset already healthy.
        asset_id: String,
    },
    /// Discovery removed the requested asset.
    MissingAsset {
        /// Asset absent from the live set.
        asset_id: String,
    },
    /// The asset now belongs to different discovery metadata.
    StaleRequest {
        /// Asset whose queued market no longer matched.
        asset_id: String,
    },
    /// One bounded attempt round ended without a verified snapshot and may be requeued.
    Exhausted {
        /// Asset left non-Synced.
        asset_id: String,
        /// Attempts consumed.
        attempts: u32,
        /// Last structured failure rendered for operators.
        last_error: String,
    },
}

impl ResyncAssetOutcome {
    fn asset_id(&self) -> &str {
        match self {
            Self::Synced { asset_id, .. }
            | Self::PendingHandoff { asset_id, .. }
            | Self::AlreadySynced { asset_id }
            | Self::MissingAsset { asset_id }
            | Self::StaleRequest { asset_id }
            | Self::Exhausted { asset_id, .. } => asset_id,
        }
    }
}

/// Aggregate evidence returned after the request channel closes and all jobs drain.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ResyncRunReport {
    /// Items consumed from the T2.2 unbounded channel.
    pub requests_received: u64,
    /// Same-asset items coalesced while an item was queued or active.
    pub requests_deduplicated: u64,
    /// Exhausted bounded rounds placed back into the delayed queue.
    pub resync_requeued_after_exhaustion: u64,
    /// Eligible ambiguous-cutoff rounds that queued a target-scoped fresh snapshot.
    pub ambiguous_target_refresh_requested: u64,
    /// Eligible ambiguous target commands rejected by the bounded target-refresh channel.
    pub ambiguous_target_refresh_delivery_failed: u64,
    /// Verified-snapshot replay hash failures that queued a target-scoped fresh snapshot.
    pub replay_hash_target_refresh_requested: u64,
    /// Eligible replay-hash target commands rejected by the bounded target-refresh channel.
    pub replay_hash_target_refresh_delivery_failed: u64,
    /// Homogeneous rollback stalls that queued a target-scoped fresh snapshot.
    pub snapshot_rollback_target_refresh_requested: u64,
    /// Eligible rollback-stall commands rejected by the bounded target-refresh channel.
    pub snapshot_rollback_target_refresh_delivery_failed: u64,
    /// Actual REST calls, including retries.
    pub rest_attempts: u64,
    /// REST transport, status, or decode failures.
    pub rest_failures: u64,
    /// Snapshots that reached `complete_resync` but did not pass T1.3 verification.
    pub verification_failures: u64,
    /// `rest_book` lines dropped by the non-blocking recording hook.
    pub recording_failures: u64,
    /// One terminal outcome per distinct queued request.
    pub outcomes: Vec<ResyncAssetOutcome>,
}

#[derive(Debug)]
struct AssetRunResult {
    outcome: ResyncAssetOutcome,
    reconnect_candidate: Option<ExhaustionReconnectCandidate>,
    rest_attempts: u64,
    rest_failures: u64,
    verification_failures: u64,
    recording_failures: u64,
}

#[derive(Debug)]
struct PendingRequest {
    request: ResyncRequest,
    exhausted_rounds: u32,
    rollback_stall: Option<RollbackStallEvidence>,
}

#[derive(Clone, Debug)]
struct RollbackStallEvidence {
    candidate: ExhaustionReconnectCandidate,
    first_seen: Instant,
    homogeneous_rounds: u32,
}

#[derive(Debug)]
struct CompletedRound {
    pending: PendingRequest,
    result: AssetRunResult,
}

impl ResyncRunReport {
    fn record(&mut self, result: AssetRunResult) {
        self.rest_attempts = self.rest_attempts.saturating_add(result.rest_attempts);
        self.rest_failures = self.rest_failures.saturating_add(result.rest_failures);
        self.verification_failures = self
            .verification_failures
            .saturating_add(result.verification_failures);
        self.recording_failures = self
            .recording_failures
            .saturating_add(result.recording_failures);
        self.outcomes.push(result.outcome);
    }
}

#[derive(Debug)]
pub struct RestRequestPacer {
    spacing: Duration,
    next_start: Mutex<Instant>,
}

impl RestRequestPacer {
    /// Creates one evenly paced request-start budget shared by every CLOB REST caller.
    pub fn new(rate_limit: RestRateLimit) -> Result<Self, ResyncConfigError> {
        let spacing = rate_limit.spacing()?;
        Ok(Self::from_spacing(spacing))
    }

    fn from_spacing(spacing: Duration) -> Self {
        Self {
            spacing,
            next_start: Mutex::new(Instant::now()),
        }
    }

    /// Waits until the next globally budgeted REST start.
    pub async fn acquire(&self) {
        let now = Instant::now();
        let start = {
            let mut next_start = self.next_start.lock().await;
            let start = (*next_start).max(now);
            *next_start = start.checked_add(self.spacing).unwrap_or(start);
            start
        };
        if start > now {
            sleep_until(start).await;
        }
    }
}

struct WorkerContext<C, R> {
    client: Arc<C>,
    books: SharedBookSet,
    connection_state: SharedConnectionState,
    target_refresh_sender: Option<mpsc::Sender<TargetRefreshRequest>>,
    recording: R,
    config: ResyncWorkerConfig,
    pacer: Arc<RestRequestPacer>,
    redis_publisher: Option<RedisPublisherHandle>,
    metrics: MetricsHandle,
}

impl<C, R> Clone for WorkerContext<C, R>
where
    R: Clone,
{
    fn clone(&self) -> Self {
        Self {
            client: Arc::clone(&self.client),
            books: self.books.clone(),
            connection_state: self.connection_state.clone(),
            target_refresh_sender: self.target_refresh_sender.clone(),
            recording: self.recording.clone(),
            config: self.config.clone(),
            pacer: Arc::clone(&self.pacer),
            redis_publisher: self.redis_publisher.clone(),
            metrics: self.metrics.clone(),
        }
    }
}

/// Concurrent, deduplicating consumer for T2.2 [`ResyncRequest`] items.
pub struct ResyncWorker<C, R = NoopRecordingHook> {
    context: WorkerContext<C, R>,
}

impl<C, R> ResyncWorker<C, R>
where
    C: RestBookClient,
    R: RecordingHook + Clone + Sync,
{
    /// Creates a worker with an already-subscribed synthetic session for deterministic harnesses.
    ///
    /// Production callers must use [`Self::new`] and provide the live WS connection gate.
    pub fn new_assuming_connected(
        client: C,
        books: SharedBookSet,
        recording: R,
        config: ResyncWorkerConfig,
    ) -> Result<Self, ResyncConfigError> {
        let connection_state = SharedConnectionState::new();
        connection_state.on_connected();
        connection_state.on_subscribe_success();
        Self::new(client, books, connection_state, recording, config)
    }

    /// Creates a worker attached to the same live books and recording stream as WebSocket ingest.
    pub fn new(
        client: C,
        books: SharedBookSet,
        connection_state: SharedConnectionState,
        recording: R,
        config: ResyncWorkerConfig,
    ) -> Result<Self, ResyncConfigError> {
        let spacing = config.validate()?;
        Ok(Self {
            context: WorkerContext {
                client: Arc::new(client),
                books,
                connection_state,
                target_refresh_sender: None,
                recording,
                config,
                pacer: Arc::new(RestRequestPacer::from_spacing(spacing)),
                redis_publisher: None,
                metrics: MetricsRegistry::default().handle(),
            },
        })
    }

    /// Installs the isolated target-refresh coordinator's bounded request channel.
    #[must_use]
    pub fn with_target_refresh_sender(
        mut self,
        sender: mpsc::Sender<TargetRefreshRequest>,
    ) -> Self {
        self.context.target_refresh_sender = Some(sender);
        self
    }

    /// Wires the existing run-report events into a shared unified registry.
    #[must_use]
    pub fn with_metrics(mut self, metrics: MetricsHandle) -> Self {
        self.context.metrics = metrics;
        self
    }

    /// Replaces the worker-local pacer with a process-global budget shared with REST audit.
    #[must_use]
    pub fn with_rest_pacer(mut self, pacer: Arc<RestRequestPacer>) -> Self {
        self.context.pacer = pacer;
        self
    }

    /// Installs the non-blocking T2.4 publication hook for resync state transitions.
    #[must_use]
    pub fn with_redis_publisher(mut self, publisher: RedisPublisherHandle) -> Self {
        self.context.redis_publisher = Some(publisher);
        self
    }

    /// Drains a T2.2 unbounded channel with per-asset coalescing and global safety bounds.
    pub async fn run(self, mut requests: mpsc::UnboundedReceiver<ResyncRequest>) -> ResyncRunReport
    where
        C: 'static,
        R: 'static,
    {
        type Job = Pin<Box<dyn Future<Output = CompletedRound> + Send>>;
        type DelayedRequeue = Pin<Box<dyn Future<Output = PendingRequest> + Send>>;

        let mut report = ResyncRunReport::default();
        let mut channel_open = true;
        let mut pending = VecDeque::<PendingRequest>::new();
        let mut tracked_assets = BTreeSet::new();
        let mut jobs = FuturesUnordered::<Job>::new();
        let mut delayed_requeues = FuturesUnordered::<DelayedRequeue>::new();
        let mut target_refresh_started = BTreeMap::<String, (u64, Instant)>::new();

        loop {
            while jobs.len() < self.context.config.max_concurrency {
                let Some(pending_request) = pending.pop_front() else {
                    break;
                };
                let context = self.context.clone();
                jobs.push(Box::pin(async move {
                    let result = context
                        .process_request(pending_request.request.clone())
                        .await;
                    CompletedRound {
                        pending: pending_request,
                        result,
                    }
                }));
            }

            if !channel_open && pending.is_empty() && jobs.is_empty() && delayed_requeues.is_empty()
            {
                break;
            }

            tokio::select! {
                request = requests.recv(), if channel_open => {
                    match request {
                        Some(request) => {
                            report.requests_received =
                                report.requests_received.saturating_add(1);
                            self.context
                                .metrics
                                .increment(Counter::ResyncRequestsReceived);
                            if tracked_assets.insert(request.asset_id.clone()) {
                                pending.push_back(PendingRequest {
                                    request,
                                    exhausted_rounds: 0,
                                    rollback_stall: None,
                                });
                            } else {
                                report.requests_deduplicated =
                                    report.requests_deduplicated.saturating_add(1);
                                self.context
                                    .metrics
                                    .increment(Counter::ResyncRequestsDeduplicated);
                            }
                        }
                        None => {
                            channel_open = false;
                            delayed_requeues = FuturesUnordered::new();
                        }
                    }
                }
                Some(pending_request) = delayed_requeues.next(),
                    if !delayed_requeues.is_empty() =>
                {
                    pending.push_back(pending_request);
                }
                Some(completed) = jobs.next(), if !jobs.is_empty() => {
                    let CompletedRound {
                        pending: mut tracked_request,
                        result,
                    } = completed;
                    let asset_id = result.outcome.asset_id().to_owned();
                    let reconnect_candidate = result.reconnect_candidate.clone();
                    let exhausted_error = match &result.outcome {
                        ResyncAssetOutcome::Exhausted { last_error, .. } => {
                            Some(last_error.clone())
                        }
                        ResyncAssetOutcome::Synced { .. }
                        | ResyncAssetOutcome::PendingHandoff { .. }
                        | ResyncAssetOutcome::AlreadySynced { .. }
                        | ResyncAssetOutcome::MissingAsset { .. }
                        | ResyncAssetOutcome::StaleRequest { .. } => None,
                    };
                    let rerun_for_current_state = exhausted_error.is_none()
                        && self
                            .context
                            .request_still_needs_resync(&tracked_request.request);
                    self.context.metrics.record_resync_outcome(&result.outcome);
                    report.record(result);

                    if let Some(last_error) = exhausted_error {
                        if channel_open {
                            let refresh_candidate = tracked_request
                                .eligible_target_refresh(reconnect_candidate, Instant::now());
                            match self.context.try_escalate_exhaustion(
                                &tracked_request.request,
                                refresh_candidate,
                                &mut target_refresh_started,
                            ) {
                                ReconnectEscalation::NotEligible => {}
                                ReconnectEscalation::Requested { cause } => match cause {
                                    ExhaustionReconnectCause::AmbiguousCutoff => {
                                        report.ambiguous_target_refresh_requested = report
                                            .ambiguous_target_refresh_requested
                                            .saturating_add(1);
                                        self.context.metrics.increment(
                                            Counter::ResyncAmbiguousTargetRefreshRequested,
                                        );
                                    }
                                    ExhaustionReconnectCause::VerifiedReplayHashMismatch => {
                                        report.replay_hash_target_refresh_requested = report
                                            .replay_hash_target_refresh_requested
                                            .saturating_add(1);
                                        self.context.metrics.increment(
                                            Counter::ResyncReplayHashTargetRefreshRequested,
                                        );
                                    }
                                    ExhaustionReconnectCause::SnapshotRollbackStall => {
                                        report.snapshot_rollback_target_refresh_requested = report
                                            .snapshot_rollback_target_refresh_requested
                                            .saturating_add(1);
                                        self.context.metrics.increment(
                                            Counter::ResyncRollbackTargetRefreshRequested,
                                        );
                                    }
                                },
                                ReconnectEscalation::DeliveryFailed { cause } => match cause {
                                    ExhaustionReconnectCause::AmbiguousCutoff => {
                                        report.ambiguous_target_refresh_delivery_failed = report
                                            .ambiguous_target_refresh_delivery_failed
                                            .saturating_add(1);
                                        self.context.metrics.increment(
                                            Counter::ResyncAmbiguousTargetRefreshDeliveryFailed,
                                        );
                                    }
                                    ExhaustionReconnectCause::VerifiedReplayHashMismatch => {
                                        report.replay_hash_target_refresh_delivery_failed = report
                                            .replay_hash_target_refresh_delivery_failed
                                            .saturating_add(1);
                                        self.context.metrics.increment(
                                            Counter::ResyncReplayHashTargetRefreshDeliveryFailed,
                                        );
                                    }
                                    ExhaustionReconnectCause::SnapshotRollbackStall => {
                                        report.snapshot_rollback_target_refresh_delivery_failed =
                                            report
                                                .snapshot_rollback_target_refresh_delivery_failed
                                                .saturating_add(1);
                                        self.context.metrics.increment(
                                            Counter::ResyncRollbackTargetRefreshDeliveryFailed,
                                        );
                                    }
                                },
                            }
                            tracked_request.exhausted_rounds =
                                tracked_request.exhausted_rounds.saturating_add(1);
                            let retry_after =
                                exhaustion_retry_delay(tracked_request.exhausted_rounds);
                            report.resync_requeued_after_exhaustion = report
                                .resync_requeued_after_exhaustion
                                .saturating_add(1);
                            self.context
                                .metrics
                                .increment(Counter::ResyncRequeuedAfterExhaustion);
                            self.context.log_exhaustion_requeue(
                                &tracked_request.request,
                                tracked_request.exhausted_rounds,
                                retry_after,
                                &last_error,
                            );
                            delayed_requeues.push(Box::pin(async move {
                                sleep(retry_after).await;
                                tracked_request
                            }));
                        } else {
                            tracked_assets.remove(&asset_id);
                        }
                    } else if rerun_for_current_state {
                        pending.push_back(tracked_request);
                    } else {
                        tracked_assets.remove(&asset_id);
                    }
                }
            }
        }

        report
    }
}

impl<C, R> WorkerContext<C, R>
where
    C: RestBookClient,
    R: RecordingHook + Clone + Sync,
{
    async fn process_request(&self, request: ResyncRequest) -> AssetRunResult {
        let mut result = AssetRunResult {
            outcome: ResyncAssetOutcome::Exhausted {
                asset_id: request.asset_id.clone(),
                attempts: 0,
                last_error: "no REST attempt completed".to_owned(),
            },
            reconnect_candidate: None,
            rest_attempts: 0,
            rest_failures: 0,
            verification_failures: 0,
            recording_failures: 0,
        };
        let mut last_error = String::new();
        let mut every_attempt_was_reconnect_candidate = true;
        let mut reconnect_candidate = None;

        for attempt in 1..=self.config.max_attempts {
            let connection_generation = match self.begin_attempt(&request) {
                BeginAttempt::Ready {
                    connection_generation,
                } => connection_generation,
                BeginAttempt::AlreadySynced => {
                    result.outcome = ResyncAssetOutcome::AlreadySynced {
                        asset_id: request.asset_id,
                    };
                    return result;
                }
                BeginAttempt::PendingHandoff => {
                    result.outcome = ResyncAssetOutcome::PendingHandoff {
                        asset_id: request.asset_id,
                        attempts: attempt.saturating_sub(1),
                    };
                    return result;
                }
                BeginAttempt::MissingAsset => {
                    result.outcome = ResyncAssetOutcome::MissingAsset {
                        asset_id: request.asset_id,
                    };
                    return result;
                }
                BeginAttempt::StaleRequest => {
                    result.outcome = ResyncAssetOutcome::StaleRequest {
                        asset_id: request.asset_id,
                    };
                    return result;
                }
                BeginAttempt::ConnectionUnavailable { error } => {
                    every_attempt_was_reconnect_candidate = false;
                    last_error = error;
                    let retry_after = self.retry_after(attempt, false);
                    self.log_retry(&request, attempt, retry_after, &last_error);
                    if let Some(retry_after) = retry_after {
                        sleep(retry_after).await;
                    }
                    continue;
                }
            };

            self.pacer.acquire().await;
            let session_after_pacing = self.connection_state.snapshot();
            if !session_after_pacing.permits_recovery()
                || session_after_pacing.generation != connection_generation
            {
                every_attempt_was_reconnect_candidate = false;
                last_error = format!(
                    "REST recovery became obsolete while pacing: started={} current={} connected={} subscribed={}",
                    connection_generation,
                    session_after_pacing.generation,
                    session_after_pacing.connected,
                    session_after_pacing.subscribed
                );
                let retry_after = self.retry_after(attempt, true);
                self.log_retry(&request, attempt, retry_after, &last_error);
                if let Some(retry_after) = retry_after {
                    sleep(retry_after).await;
                }
                continue;
            }
            result.rest_attempts = result.rest_attempts.saturating_add(1);
            self.metrics.increment(Counter::ResyncRestAttempts);
            // A recovery request may change the causal lineage on either transport failure or a
            // returned snapshot, so fence the complete request-to-decision interval.
            let ingress = self.recording.begin_ingress();
            let response = self.client.get_book(&request.asset_id).await;
            let payload = match response {
                Ok(payload) => payload,
                Err(error) => {
                    every_attempt_was_reconnect_candidate = false;
                    result.rest_failures = result.rest_failures.saturating_add(1);
                    self.metrics.increment(Counter::ResyncRestFailures);
                    last_error = error.to_string();
                    if let Some(outcome) =
                        self.terminal_outcome_for_current_state(&request, attempt)
                    {
                        result.outcome = outcome;
                        return result;
                    }
                    self.ensure_dirty(&request);
                    let retry_after = self.retry_after(attempt, false);
                    self.log_retry(&request, attempt, retry_after, &last_error);
                    drop(ingress);
                    if let Some(retry_after) = retry_after {
                        sleep(retry_after).await;
                    }
                    continue;
                }
            };

            let RestBookPayload { snapshot, raw } = payload;
            let mut recording = self.recording.clone();
            let line = RecordingLine::new(receive_timestamp_us(), RecordingKind::RestBook, raw);
            let raw_receipt = match recording.try_record_with_receipt(line) {
                Ok(receipt) => receipt,
                Err(error) => {
                    result.recording_failures = result.recording_failures.saturating_add(1);
                    self.metrics.increment(Counter::ResyncRecordingFailures);
                    self.metrics.record_recording_error(error);
                    self.books.write().record_reference_barriers_for_all(
                        ReferenceMutationSource::RestResync,
                        "rest_resync_recording_gap",
                    );
                    if let Some(publisher) = &self.redis_publisher {
                        let _ = publisher.request_full_resync();
                    }
                    tracing::warn!(
                        component = "recorder",
                        source = "clob_rest",
                        event_type = "recording_hook_failure",
                        asset_id = %request.asset_id,
                        market = %request.market,
                        attempt,
                        error = %error,
                        "REST book recording hook failed"
                    );
                    None
                }
            };

            if snapshot.asset_id != request.asset_id || snapshot.market != request.market {
                every_attempt_was_reconnect_candidate = false;
                result.rest_failures = result.rest_failures.saturating_add(1);
                self.metrics.increment(Counter::ResyncRestFailures);
                last_error = format!(
                    "REST snapshot mapping mismatch: requested asset={} market={}, received asset={} market={}",
                    request.asset_id, request.market, snapshot.asset_id, snapshot.market
                );
                if let Some(outcome) = self.terminal_outcome_for_current_state(&request, attempt) {
                    result.outcome = outcome;
                    return result;
                }
                self.ensure_dirty(&request);
                let retry_after = self.retry_after(attempt, false);
                self.log_retry(&request, attempt, retry_after, &last_error);
                drop(ingress);
                if let Some(retry_after) = retry_after {
                    sleep(retry_after).await;
                }
                continue;
            }

            let context = raw_receipt.map(|raw| RestCausalContext {
                raw,
                connection_generation,
            });
            match self.complete_attempt(&request, &snapshot, connection_generation, context) {
                CompleteAttempt::Synced => {
                    result.outcome = ResyncAssetOutcome::Synced {
                        asset_id: request.asset_id,
                        attempts: attempt,
                    };
                    return result;
                }
                CompleteAttempt::PendingHandoff => {
                    result.outcome = ResyncAssetOutcome::PendingHandoff {
                        asset_id: request.asset_id,
                        attempts: attempt,
                    };
                    return result;
                }
                CompleteAttempt::AlreadySynced => {
                    result.outcome = ResyncAssetOutcome::AlreadySynced {
                        asset_id: request.asset_id,
                    };
                    return result;
                }
                CompleteAttempt::MissingAsset => {
                    result.outcome = ResyncAssetOutcome::MissingAsset {
                        asset_id: request.asset_id,
                    };
                    return result;
                }
                CompleteAttempt::StaleRequest => {
                    result.outcome = ResyncAssetOutcome::StaleRequest {
                        asset_id: request.asset_id,
                    };
                    return result;
                }
                CompleteAttempt::Superseded { error } => {
                    every_attempt_was_reconnect_candidate = false;
                    last_error = error;
                    let retry_after = self.retry_after(attempt, true);
                    self.log_retry(&request, attempt, retry_after, &last_error);
                    drop(ingress);
                    if let Some(retry_after) = retry_after {
                        sleep(retry_after).await;
                    }
                }
                CompleteAttempt::Failed {
                    error,
                    snapshot_rollback,
                    reconnect_candidate: attempt_candidate,
                } => {
                    if let Some(candidate) = attempt_candidate {
                        let candidate = *candidate;
                        match reconnect_candidate.as_ref() {
                            None => reconnect_candidate = Some(candidate),
                            Some(existing) if existing == &candidate => {}
                            Some(_) => every_attempt_was_reconnect_candidate = false,
                        }
                    } else {
                        every_attempt_was_reconnect_candidate = false;
                    }
                    result.verification_failures = result.verification_failures.saturating_add(1);
                    self.metrics.increment(Counter::ResyncVerificationFailures);
                    last_error = error;
                    self.ensure_dirty(&request);
                    let retry_after = self.retry_after(attempt, snapshot_rollback);
                    self.log_retry(&request, attempt, retry_after, &last_error);
                    drop(ingress);
                    if let Some(retry_after) = retry_after {
                        sleep(retry_after).await;
                    }
                }
            }
        }

        if let Some(outcome) = self.finish_exhausted_round(&request, self.config.max_attempts) {
            result.outcome = outcome;
            return result;
        }
        result.reconnect_candidate = every_attempt_was_reconnect_candidate
            .then_some(reconnect_candidate)
            .flatten();
        tracing::warn!(
            component = "resync",
            source = "clob_rest",
            event_type = "resync_round_exhausted",
            asset_id = %request.asset_id,
            market = %request.market,
            attempts = self.config.max_attempts,
            error = %last_error,
            "REST book resync round exhausted; book remains dirty"
        );
        result.outcome = ResyncAssetOutcome::Exhausted {
            asset_id: request.asset_id,
            attempts: self.config.max_attempts,
            last_error,
        };
        result
    }

    fn begin_attempt(&self, request: &ResyncRequest) -> BeginAttempt {
        let connection = self.connection_state.read();
        if !connection.permits_recovery() {
            return BeginAttempt::ConnectionUnavailable {
                error: format!(
                    "REST recovery blocked by WebSocket gate: connected={} subscribed={} generation={}",
                    connection.connected, connection.subscribed, connection.generation
                ),
            };
        }
        let connection_generation = connection.generation;
        let mut books = self.books.write();
        let (result, state_before, state_after) = {
            let Some(book) = books.get_mut(&request.asset_id) else {
                return BeginAttempt::MissingAsset;
            };
            if book.market() != request.market {
                return BeginAttempt::StaleRequest;
            }
            let state_before = ReferenceBookState::capture(book);
            match book.sync_state().kind() {
                SyncStateKind::Synced => return BeginAttempt::AlreadySynced,
                SyncStateKind::Pending => return BeginAttempt::PendingHandoff,
                SyncStateKind::Dirty => {}
                SyncStateKind::Resyncing => {
                    // T2.2 normally emits requests only after marking Dirty. Recover conservatively
                    // from a stale in-progress state so this worker still executes the full loop.
                    book.mark_dirty(DirtyReason::ExternalMark);
                }
            }
            let epoch = book
                .resync_observed_watermark()
                .or_else(|| book.timestamp())
                .unwrap_or_default()
                .to_owned();
            if let Err(error) = book.begin_resync(epoch) {
                book.mark_dirty(DirtyReason::ExternalMark);
                tracing::warn!(
                    component = "resync",
                    source = "clob_rest",
                    event_type = "begin_resync_failed",
                    asset_id = %request.asset_id,
                    market = %request.market,
                    error = %error,
                    "failed to begin REST book resync"
                );
            }
            let result = if book.sync_state().kind() == SyncStateKind::Resyncing {
                BeginAttempt::Ready {
                    connection_generation,
                }
            } else {
                BeginAttempt::StaleRequest
            };
            (result, state_before, ReferenceBookState::capture(book))
        };
        books.record_reference_barrier(
            &request.asset_id,
            ReferenceMutationSource::RestResync,
            state_before,
            state_after,
            "rest_resync_begin",
        );
        if matches!(result, BeginAttempt::Ready { .. }) {
            self.notify_asset(&request.asset_id, RedisPublishChange::StateChanged);
        }
        result
    }

    fn complete_attempt(
        &self,
        request: &ResyncRequest,
        snapshot: &OrderBookResponse,
        connection_generation: u64,
        context: Option<RestCausalContext>,
    ) -> CompleteAttempt {
        let isolated_root = OrderBook::from_book_snapshot(snapshot);
        let isolated_root_verified = isolated_root.verified_view().is_ok();
        let connection = self.connection_state.read();
        if !connection.permits_recovery() || connection.generation != connection_generation {
            return CompleteAttempt::Superseded {
                error: format!(
                    "in-flight REST response crossed WebSocket generation: started={} current={} connected={} subscribed={}",
                    connection_generation,
                    connection.generation,
                    connection.connected,
                    connection.subscribed
                ),
            };
        }
        let mut books = self.books.write();
        let Some(book) = books.get_mut(&request.asset_id) else {
            return CompleteAttempt::MissingAsset;
        };
        if book.market() != request.market {
            return CompleteAttempt::StaleRequest;
        }
        match book.sync_state().kind() {
            SyncStateKind::Synced => return CompleteAttempt::AlreadySynced,
            SyncStateKind::Pending => return CompleteAttempt::PendingHandoff,
            SyncStateKind::Dirty => {
                return CompleteAttempt::Superseded {
                    error: format!(
                        "in-flight REST response was superseded by a newer fault: state={:?}",
                        book.sync_state()
                    ),
                }
            }
            SyncStateKind::Resyncing => {}
        }
        let state_before = ReferenceBookState::capture(book);
        let counters_before = book.counters().clone();
        let result = match book.complete_resync(snapshot) {
            Ok(ApplyOutcome::Applied { verified: true, .. })
                if matches!(book.sync_state(), SyncState::Synced { .. }) =>
            {
                CompleteAttempt::Synced
            }
            Ok(ApplyOutcome::Applied {
                verified: false, ..
            }) if matches!(book.sync_state(), SyncState::Pending { .. }) => {
                CompleteAttempt::PendingHandoff
            }
            Ok(outcome) => {
                let error = format!(
                    "T1.3 complete_resync did not verify snapshot: outcome={outcome:?}, state={:?}",
                    book.sync_state()
                );
                let snapshot_rollback = matches!(
                    outcome,
                    ApplyOutcome::Rejected {
                        reason: ApplyRejection::SnapshotRollback
                    }
                ) || matches!(
                    book.sync_state(),
                    SyncState::Dirty {
                        reason: DirtyReason::AmbiguousResyncCutoff { .. }
                            | DirtyReason::UncoveredResyncTickSize { .. },
                        ..
                    }
                );
                let observed_watermark = book.resync_observed_watermark().map(str::to_owned);
                let reconnect_candidate = match book.sync_state() {
                    SyncState::Dirty {
                        reason:
                            DirtyReason::AmbiguousResyncCutoff {
                                snapshot_timestamp,
                                snapshot_hash,
                            },
                        ..
                    } => observed_watermark.map(|timestamp| ExhaustionReconnectCandidate {
                        cause: ExhaustionReconnectCause::AmbiguousCutoff,
                        generation: connection_generation,
                        refresh_cause: TargetRefreshCause::AmbiguousResyncCutoff {
                            snapshot_timestamp: snapshot_timestamp.clone(),
                            snapshot_hash: snapshot_hash.clone(),
                        },
                        floor: TargetRefreshFloor::ObservedWatermark { timestamp },
                    }),
                    SyncState::Dirty {
                        reason: DirtyReason::HashMismatch { expected, actual },
                        ..
                    } => {
                        let counters_after = book.counters();
                        let success_delta = counters_after
                            .hash_verifications_succeeded
                            .saturating_sub(counters_before.hash_verifications_succeeded);
                        let failure_delta = counters_after
                            .hash_verifications_failed
                            .saturating_sub(counters_before.hash_verifications_failed);
                        (matches!(
                            outcome,
                            ApplyOutcome::Applied {
                                verified: false,
                                ..
                            }
                        ) && success_delta >= 1
                            && failure_delta == 1)
                            .then(|| {
                                observed_watermark.map(|timestamp| ExhaustionReconnectCandidate {
                                    cause: ExhaustionReconnectCause::VerifiedReplayHashMismatch,
                                    generation: connection_generation,
                                    refresh_cause: TargetRefreshCause::VerifiedReplayHashMismatch {
                                        expected: expected.clone(),
                                        actual: actual.clone(),
                                    },
                                    floor: TargetRefreshFloor::ObservedWatermark { timestamp },
                                })
                            })
                            .flatten()
                    }
                    SyncState::Dirty {
                        reason: DirtyReason::SnapshotRollback { .. },
                        ..
                    } if matches!(
                        outcome,
                        ApplyOutcome::Rejected {
                            reason: ApplyRejection::SnapshotRollback
                        }
                    ) && request.connection_generation == connection_generation
                        && generate_orderbook_summary_hash(snapshot)
                            .is_ok_and(|computed| computed == snapshot.hash) =>
                    {
                        request
                            .trigger
                            .same_generation_live_integrity_fault()
                            .cloned()
                            .zip(observed_watermark)
                            .map(
                                |(original_trigger, timestamp)| ExhaustionReconnectCandidate {
                                    cause: ExhaustionReconnectCause::SnapshotRollbackStall,
                                    generation: connection_generation,
                                    refresh_cause: TargetRefreshCause::SnapshotRollbackStall {
                                        original_trigger,
                                        observed_watermark: timestamp.clone(),
                                        rest_timestamp: snapshot.timestamp.clone(),
                                        rest_hash: snapshot.hash.clone(),
                                        homogeneous_rounds: 1,
                                        elapsed_ms: 0,
                                    },
                                    floor: TargetRefreshFloor::ObservedWatermark { timestamp },
                                },
                            )
                    }
                    SyncState::Synced { .. }
                    | SyncState::Pending { .. }
                    | SyncState::Resyncing { .. }
                    | SyncState::Dirty { .. } => None,
                };
                CompleteAttempt::Failed {
                    error,
                    snapshot_rollback,
                    reconnect_candidate: reconnect_candidate.map(Box::new),
                }
            }
            Err(error) => {
                book.mark_dirty(DirtyReason::ExternalMark);
                CompleteAttempt::Failed {
                    error: format!("complete_resync transition failed: {error}"),
                    snapshot_rollback: false,
                    reconnect_candidate: None,
                }
            }
        };
        self.metrics
            .record_orderbook_delta(&counters_before, book.counters());
        let state_after = ReferenceBookState::capture(book);
        let root_replay_equivalent =
            isolated_root_verified && isolated_root.reference_replay_equivalent(book);
        let verified_root = matches!(result, CompleteAttempt::Synced)
            && context.is_some()
            && state_after.is_verified()
            && root_replay_equivalent;
        let missing_raw_context = context.is_none();
        books.record_reference_ws_mutation(
            &request.asset_id,
            ReferenceTransition {
                source: ReferenceMutationSource::RestResync,
                disposition: if verified_root {
                    ReferenceDisposition::VerifiedRoot
                } else {
                    ReferenceDisposition::Barrier
                },
                connection_generation: Some(connection_generation),
                context: context.map(Into::into),
                before: state_before,
                after: state_after,
                barrier_reason: (!verified_root).then(|| {
                    if missing_raw_context {
                        "rest_resync_missing_raw_context".to_owned()
                    } else if !root_replay_equivalent {
                        "rest_resync_not_self_contained".to_owned()
                    } else {
                        "rest_resync_did_not_establish_verified_root".to_owned()
                    }
                }),
            },
        );
        drop(books);
        self.notify_asset(&request.asset_id, RedisPublishChange::BookChanged);
        result
    }

    fn request_still_needs_resync(&self, request: &ResyncRequest) -> bool {
        self.books
            .read()
            .get(&request.asset_id)
            .is_some_and(|book| {
                book.market() == request.market
                    && matches!(
                        book.sync_state().kind(),
                        SyncStateKind::Dirty | SyncStateKind::Resyncing
                    )
            })
    }

    fn terminal_outcome_for_current_state(
        &self,
        request: &ResyncRequest,
        attempts: u32,
    ) -> Option<ResyncAssetOutcome> {
        let books = self.books.read();
        let Some(book) = books.get(&request.asset_id) else {
            return Some(ResyncAssetOutcome::MissingAsset {
                asset_id: request.asset_id.clone(),
            });
        };
        if book.market() != request.market {
            return Some(ResyncAssetOutcome::StaleRequest {
                asset_id: request.asset_id.clone(),
            });
        }
        match book.sync_state().kind() {
            SyncStateKind::Synced => Some(ResyncAssetOutcome::AlreadySynced {
                asset_id: request.asset_id.clone(),
            }),
            SyncStateKind::Pending => Some(ResyncAssetOutcome::PendingHandoff {
                asset_id: request.asset_id.clone(),
                attempts,
            }),
            SyncStateKind::Dirty | SyncStateKind::Resyncing => None,
        }
    }

    fn finish_exhausted_round(
        &self,
        request: &ResyncRequest,
        attempts: u32,
    ) -> Option<ResyncAssetOutcome> {
        let mut books = self.books.write();
        let Some(book) = books.get_mut(&request.asset_id) else {
            return Some(ResyncAssetOutcome::MissingAsset {
                asset_id: request.asset_id.clone(),
            });
        };
        if book.market() != request.market {
            return Some(ResyncAssetOutcome::StaleRequest {
                asset_id: request.asset_id.clone(),
            });
        }
        let mut reference_transition = None;
        let outcome = match book.sync_state().kind() {
            SyncStateKind::Synced => Some(ResyncAssetOutcome::AlreadySynced {
                asset_id: request.asset_id.clone(),
            }),
            SyncStateKind::Pending => Some(ResyncAssetOutcome::PendingHandoff {
                asset_id: request.asset_id.clone(),
                attempts,
            }),
            SyncStateKind::Dirty | SyncStateKind::Resyncing => {
                let before = ReferenceBookState::capture(book);
                book.mark_dirty(DirtyReason::ExternalMark);
                reference_transition = Some((before, ReferenceBookState::capture(book)));
                None
            }
        };
        if let Some((before, after)) = reference_transition {
            books.record_reference_barrier(
                &request.asset_id,
                ReferenceMutationSource::RestResync,
                before,
                after,
                "rest_resync_round_exhausted",
            );
        }
        drop(books);
        if outcome.is_none() {
            self.notify_asset(&request.asset_id, RedisPublishChange::StateChanged);
        }
        outcome
    }

    fn ensure_dirty(&self, request: &ResyncRequest) {
        let mut books = self.books.write();
        let mut publish = false;
        let mut reference_transition = None;
        if let Some(book) = books.get_mut(&request.asset_id) {
            if book.market() == request.market
                && matches!(
                    book.sync_state().kind(),
                    SyncStateKind::Dirty | SyncStateKind::Resyncing
                )
            {
                let before = ReferenceBookState::capture(book);
                book.mark_dirty(DirtyReason::ExternalMark);
                reference_transition = Some((before, ReferenceBookState::capture(book)));
                publish = true;
            }
        }
        if let Some((before, after)) = reference_transition {
            books.record_reference_barrier(
                &request.asset_id,
                ReferenceMutationSource::RestResync,
                before,
                after,
                "rest_resync_ensure_dirty",
            );
        }
        drop(books);
        if publish {
            self.notify_asset(&request.asset_id, RedisPublishChange::StateChanged);
        }
    }

    fn retry_delay(&self, failed_attempt: u32) -> Duration {
        capped_exponential_delay(
            self.config.initial_backoff,
            self.config.max_backoff,
            failed_attempt,
        )
    }

    fn retry_after(&self, failed_attempt: u32, snapshot_rollback: bool) -> Option<Duration> {
        (failed_attempt < self.config.max_attempts).then(|| {
            let retry_after = self.retry_delay(failed_attempt);
            if snapshot_rollback {
                retry_after.max(self.config.snapshot_rollback_retry_floor)
            } else {
                retry_after
            }
        })
    }

    fn log_retry(
        &self,
        request: &ResyncRequest,
        attempt: u32,
        retry_after: Option<Duration>,
        error: &str,
    ) {
        tracing::warn!(
            component = "resync",
            source = "clob_rest",
            event_type = "resync_attempt_failed",
            asset_id = %request.asset_id,
            market = %request.market,
            attempt,
            max_attempts = self.config.max_attempts,
            retry_after_ms = retry_after.unwrap_or_default().as_millis(),
            error,
            "REST book resync attempt failed"
        );
    }

    fn log_exhaustion_requeue(
        &self,
        request: &ResyncRequest,
        exhausted_rounds: u32,
        retry_after: Duration,
        error: &str,
    ) {
        tracing::warn!(
            component = "resync",
            source = "clob_rest",
            event_type = "resync_requeued_after_exhaustion",
            asset_id = %request.asset_id,
            market = %request.market,
            exhausted_rounds,
            attempts_per_round = self.config.max_attempts,
            retry_after_ms = retry_after.as_millis(),
            error,
            "exhausted REST book resync round requeued with long backoff"
        );
    }

    fn try_escalate_exhaustion(
        &self,
        request: &ResyncRequest,
        candidate: Option<ExhaustionReconnectCandidate>,
        target_refresh_started: &mut BTreeMap<String, (u64, Instant)>,
    ) -> ReconnectEscalation {
        let Some(candidate) = candidate else {
            return ReconnectEscalation::NotEligible;
        };
        let Some(target_refresh_sender) = &self.target_refresh_sender else {
            return ReconnectEscalation::NotEligible;
        };
        let connection = self.connection_state.read();
        let now = Instant::now();
        target_refresh_started.retain(|_, (_, started)| {
            now.duration_since(*started) < DEFAULT_TARGET_REFRESH_ASSET_COOLDOWN
        });
        let in_cooldown =
            target_refresh_started
                .get(&request.asset_id)
                .is_some_and(|(generation, started)| {
                    *generation == connection.generation
                        && now.duration_since(*started) < DEFAULT_TARGET_REFRESH_ASSET_COOLDOWN
                });
        if !connection.permits_recovery()
            || connection.generation != candidate.generation
            || in_cooldown
        {
            return ReconnectEscalation::NotEligible;
        }
        let books = self.books.read();
        let Some(book) = books.get(&request.asset_id) else {
            return ReconnectEscalation::NotEligible;
        };
        if book.market() != request.market || !candidate.matches_book(book) {
            return ReconnectEscalation::NotEligible;
        }
        let command = TargetRefreshRequest {
            asset_id: request.asset_id.clone(),
            market: request.market.clone(),
            connection_generation: connection.generation,
            cause: candidate.refresh_cause.clone(),
            floor: candidate.floor.clone(),
            recovery_token: book.recovery_token(),
        };

        match target_refresh_sender.try_send(command) {
            Ok(()) => {
                target_refresh_started
                    .insert(request.asset_id.clone(), (connection.generation, now));
                match candidate.cause {
                    ExhaustionReconnectCause::AmbiguousCutoff => tracing::warn!(
                        component = "resync",
                        source = "clob_rest",
                        event_type = "ambiguous_resync_target_refresh_requested",
                        asset_id = %request.asset_id,
                        market = %request.market,
                        connection_generation = connection.generation,
                        cause_detail = ?candidate.refresh_cause,
                        floor_timestamp = candidate.floor.timestamp(),
                        "ambiguous REST cutoff exhausted a bounded round; requested one target fresh dump"
                    ),
                    ExhaustionReconnectCause::VerifiedReplayHashMismatch => tracing::warn!(
                        component = "resync",
                        source = "clob_rest",
                        event_type = "replay_hash_resync_target_refresh_requested",
                        asset_id = %request.asset_id,
                        market = %request.market,
                        connection_generation = connection.generation,
                        cause_detail = ?candidate.refresh_cause,
                        floor_timestamp = candidate.floor.timestamp(),
                        "verified REST snapshot followed by replay hash mismatch requested one target fresh dump"
                    ),
                    ExhaustionReconnectCause::SnapshotRollbackStall => tracing::warn!(
                        component = "resync",
                        source = "clob_rest",
                        event_type = "snapshot_rollback_stall_target_refresh_requested",
                        asset_id = %request.asset_id,
                        market = %request.market,
                        connection_generation = connection.generation,
                        cause_detail = ?candidate.refresh_cause,
                        floor_timestamp = candidate.floor.timestamp(),
                        "homogeneous same-generation snapshot rollback stall requested one target fresh dump"
                    ),
                }
                ReconnectEscalation::Requested {
                    cause: candidate.cause,
                }
            }
            Err(error) => {
                match candidate.cause {
                    ExhaustionReconnectCause::AmbiguousCutoff => tracing::error!(
                        component = "resync",
                        source = "clob_rest",
                        event_type = "ambiguous_resync_target_refresh_delivery_failed",
                        asset_id = %request.asset_id,
                        market = %request.market,
                        connection_generation = connection.generation,
                        cause_detail = ?candidate.refresh_cause,
                        error = %error,
                        "ambiguous REST cutoff remains dirty and the target refresh command was not delivered"
                    ),
                    ExhaustionReconnectCause::VerifiedReplayHashMismatch => tracing::error!(
                        component = "resync",
                        source = "clob_rest",
                        event_type = "replay_hash_resync_target_refresh_delivery_failed",
                        asset_id = %request.asset_id,
                        market = %request.market,
                        connection_generation = connection.generation,
                        cause_detail = ?candidate.refresh_cause,
                        error = %error,
                        "verified snapshot replay hash mismatch remains dirty and the target refresh command was not delivered"
                    ),
                    ExhaustionReconnectCause::SnapshotRollbackStall => tracing::error!(
                        component = "resync",
                        source = "clob_rest",
                        event_type = "snapshot_rollback_stall_target_refresh_delivery_failed",
                        asset_id = %request.asset_id,
                        market = %request.market,
                        connection_generation = connection.generation,
                        cause_detail = ?candidate.refresh_cause,
                        error = %error,
                        "snapshot rollback stall remains dirty and the target refresh command was not delivered"
                    ),
                }
                ReconnectEscalation::DeliveryFailed {
                    cause: candidate.cause,
                }
            }
        }
    }

    fn notify_asset(&self, asset_id: &str, change: RedisPublishChange) {
        if let Some(publisher) = &self.redis_publisher {
            let _ = publisher.notify_asset(asset_id, change);
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum BeginAttempt {
    Ready { connection_generation: u64 },
    AlreadySynced,
    PendingHandoff,
    MissingAsset,
    StaleRequest,
    ConnectionUnavailable { error: String },
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum CompleteAttempt {
    Synced,
    PendingHandoff,
    AlreadySynced,
    MissingAsset,
    StaleRequest,
    Superseded {
        error: String,
    },
    Failed {
        error: String,
        snapshot_rollback: bool,
        reconnect_candidate: Option<Box<ExhaustionReconnectCandidate>>,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ExhaustionReconnectCause {
    AmbiguousCutoff,
    VerifiedReplayHashMismatch,
    SnapshotRollbackStall,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct ExhaustionReconnectCandidate {
    cause: ExhaustionReconnectCause,
    generation: u64,
    refresh_cause: TargetRefreshCause,
    floor: TargetRefreshFloor,
}

impl ExhaustionReconnectCandidate {
    fn matches_book(&self, book: &pm_orderbook::OrderBook) -> bool {
        let floor_matches = match &self.floor {
            TargetRefreshFloor::ObservedWatermark { timestamp } => {
                book.resync_observed_watermark() == Some(timestamp.as_str())
            }
            TargetRefreshFloor::VerifiedRoot { timestamp, hash } => {
                book.timestamp() == Some(timestamp.as_str())
                    && book.calculate_hash().as_deref() == Ok(hash.as_str())
            }
        };
        floor_matches
            && match (&self.refresh_cause, book.sync_state()) {
                (
                    TargetRefreshCause::AmbiguousResyncCutoff {
                        snapshot_timestamp,
                        snapshot_hash,
                    },
                    SyncState::Dirty {
                        reason:
                            DirtyReason::AmbiguousResyncCutoff {
                                snapshot_timestamp: current_timestamp,
                                snapshot_hash: current_hash,
                            },
                        ..
                    },
                ) => snapshot_timestamp == current_timestamp && snapshot_hash == current_hash,
                (
                    TargetRefreshCause::VerifiedReplayHashMismatch { expected, actual },
                    SyncState::Dirty {
                        reason:
                            DirtyReason::HashMismatch {
                                expected: current_expected,
                                actual: current_actual,
                            },
                        ..
                    },
                ) => expected == current_expected && actual == current_actual,
                (
                    TargetRefreshCause::SnapshotRollbackStall {
                        observed_watermark,
                        homogeneous_rounds,
                        elapsed_ms,
                        ..
                    },
                    SyncState::Dirty {
                        reason: DirtyReason::SnapshotRollback { .. },
                        ..
                    },
                ) => {
                    observed_watermark == self.floor.timestamp()
                        && *homogeneous_rounds >= SNAPSHOT_ROLLBACK_STALL_MIN_ROUNDS
                        && *elapsed_ms >= SNAPSHOT_ROLLBACK_STALL_MIN_ELAPSED_MS
                }
                (TargetRefreshCause::PersistentRestMismatch { .. }, _)
                | (TargetRefreshCause::AmbiguousResyncCutoff { .. }, _)
                | (TargetRefreshCause::VerifiedReplayHashMismatch { .. }, _)
                | (TargetRefreshCause::SnapshotRollbackStall { .. }, _) => false,
            }
    }
}

impl PendingRequest {
    fn eligible_target_refresh(
        &mut self,
        candidate: Option<ExhaustionReconnectCandidate>,
        now: Instant,
    ) -> Option<ExhaustionReconnectCandidate> {
        let Some(mut candidate) = candidate else {
            self.rollback_stall = None;
            return None;
        };
        if candidate.cause != ExhaustionReconnectCause::SnapshotRollbackStall {
            self.rollback_stall = None;
            return Some(candidate);
        }

        let evidence = match self.rollback_stall.as_mut() {
            Some(evidence) if evidence.candidate == candidate => {
                evidence.homogeneous_rounds = evidence.homogeneous_rounds.saturating_add(1);
                evidence
            }
            _ => self.rollback_stall.insert(RollbackStallEvidence {
                candidate: candidate.clone(),
                first_seen: now,
                homogeneous_rounds: 1,
            }),
        };
        let elapsed_ms =
            u64::try_from(now.duration_since(evidence.first_seen).as_millis()).unwrap_or(u64::MAX);
        if evidence.homogeneous_rounds < SNAPSHOT_ROLLBACK_STALL_MIN_ROUNDS
            || elapsed_ms < SNAPSHOT_ROLLBACK_STALL_MIN_ELAPSED_MS
        {
            return None;
        }
        if let TargetRefreshCause::SnapshotRollbackStall {
            homogeneous_rounds,
            elapsed_ms: cause_elapsed_ms,
            ..
        } = &mut candidate.refresh_cause
        {
            *homogeneous_rounds = evidence.homogeneous_rounds;
            *cause_elapsed_ms = elapsed_ms;
        }
        Some(candidate)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ReconnectEscalation {
    NotEligible,
    Requested { cause: ExhaustionReconnectCause },
    DeliveryFailed { cause: ExhaustionReconnectCause },
}

fn exhaustion_retry_delay(exhausted_rounds: u32) -> Duration {
    capped_exponential_delay(
        EXHAUSTION_INITIAL_BACKOFF,
        EXHAUSTION_MAX_BACKOFF,
        exhausted_rounds,
    )
}

fn capped_exponential_delay(initial: Duration, maximum: Duration, failure_number: u32) -> Duration {
    let shift = failure_number.saturating_sub(1).min(31);
    let multiplier = 1_u32.checked_shl(shift).unwrap_or(u32::MAX);
    initial
        .checked_mul(multiplier)
        .unwrap_or(maximum)
        .min(maximum)
}

fn receive_timestamp_us() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_micros()
        .try_into()
        .unwrap_or(u64::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ws::ResyncTrigger;

    fn rollback_pending() -> (PendingRequest, ExhaustionReconnectCandidate) {
        let original_trigger = DirtyReason::HashMismatch {
            expected: "expected".to_owned(),
            actual: "actual".to_owned(),
        };
        let candidate = ExhaustionReconnectCandidate {
            cause: ExhaustionReconnectCause::SnapshotRollbackStall,
            generation: 1,
            refresh_cause: TargetRefreshCause::SnapshotRollbackStall {
                original_trigger: original_trigger.clone(),
                observed_watermark: "1023".to_owned(),
                rest_timestamp: "1022".to_owned(),
                rest_hash: "rest-hash".to_owned(),
                homogeneous_rounds: 1,
                elapsed_ms: 0,
            },
            floor: TargetRefreshFloor::ObservedWatermark {
                timestamp: "1023".to_owned(),
            },
        };
        (
            PendingRequest {
                request: ResyncRequest {
                    asset_id: "asset".to_owned(),
                    market: "market".to_owned(),
                    trigger: ResyncTrigger::IntegrityFault(original_trigger),
                    connection_generation: 1,
                },
                exhausted_rounds: 0,
                rollback_stall: None,
            },
            candidate,
        )
    }

    #[test]
    fn exhausted_round_backoff_starts_at_five_seconds_and_caps_at_five_minutes() {
        assert_eq!(exhaustion_retry_delay(1), Duration::from_secs(5));
        assert_eq!(exhaustion_retry_delay(2), Duration::from_secs(10));
        assert_eq!(exhaustion_retry_delay(6), Duration::from_secs(160));
        assert_eq!(exhaustion_retry_delay(7), Duration::from_secs(5 * 60));
        assert_eq!(
            exhaustion_retry_delay(u32::MAX),
            Duration::from_secs(5 * 60)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn rollback_stall_requires_round_count_and_elapsed_window_independently() {
        let (mut only_two_rounds, candidate) = rollback_pending();
        let first_seen = Instant::now();
        assert!(only_two_rounds
            .eligible_target_refresh(Some(candidate.clone()), first_seen)
            .is_none());
        tokio::time::advance(Duration::from_secs(16)).await;
        assert!(only_two_rounds
            .eligible_target_refresh(Some(candidate.clone()), Instant::now())
            .is_none());

        let (mut only_fourteen_seconds, candidate) = rollback_pending();
        assert!(only_fourteen_seconds
            .eligible_target_refresh(Some(candidate.clone()), Instant::now())
            .is_none());
        tokio::time::advance(Duration::from_secs(7)).await;
        assert!(only_fourteen_seconds
            .eligible_target_refresh(Some(candidate.clone()), Instant::now())
            .is_none());
        tokio::time::advance(Duration::from_secs(7)).await;
        assert!(only_fourteen_seconds
            .eligible_target_refresh(Some(candidate), Instant::now())
            .is_none());
    }
}
