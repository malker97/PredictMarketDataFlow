//! Bounded REST order-book recovery for T2.2 resync requests.

use pm_orderbook::recorded::RecordedBookAction as Action;
use std::collections::{BTreeMap, VecDeque};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use futures_util::stream::{FuturesUnordered, StreamExt};
use pm_core::types::recording::{RecordingKind, RecordingLine};
use pm_core::types::rest::OrderBookResponse;
use pm_orderbook::{
    generate_orderbook_summary_hash, ApplyOutcome, ApplyRejection, DirtyReason, OrderBook,
    RecoveryToken, SyncState, SyncStateKind,
};
use serde_json::Value;
use thiserror::Error;
use tokio::sync::{mpsc, watch, Mutex};
use tokio::time::{sleep_until, Instant};

use crate::metrics::{Counter, MetricsHandle, MetricsRegistry};
use crate::redis::{RedisPublishChange, RedisPublisherHandle};
use crate::reference_evidence::{
    ReferenceBookState, ReferenceDisposition, ReferenceMutationSource, ReferenceTransition,
    RestCausalContext,
};
use crate::target_refresh::DEFAULT_TARGET_REFRESH_ASSET_COOLDOWN;
use crate::ws::{
    NoopRecordingHook, RecordingHook, ResyncRequest, ResyncTrigger, SharedBookSet,
    SharedConnectionState, TargetRefreshCause, TargetRefreshFloor, TargetRefreshRequest,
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

/// Aggregate evidence returned after the request channel closes and all jobs drain.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ResyncRunReport {
    /// Items consumed from the T2.2 unbounded channel.
    pub requests_received: u64,
    /// Same-asset items coalesced while an item was queued or active.
    pub requests_deduplicated: u64,
    /// Queued, active, or delayed requests replaced by an authoritative newer version.
    pub requests_coalesced_newer: u64,
    /// Incoming requests that no longer match the live recovery authority.
    pub requests_stale: u64,
    /// Active bounded rounds stopped because a newer request version arrived.
    pub rounds_superseded: u64,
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
    recovery_token: RecoveryToken,
}

#[derive(Clone, Debug)]
struct PendingRequest {
    request: ResyncRequest,
    exhausted_rounds: u32,
    rollback_stall: Option<RollbackStallEvidence>,
}

impl PendingRequest {
    fn new(request: ResyncRequest) -> Self {
        Self {
            request,
            exhausted_rounds: 0,
            rollback_stall: None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct RequestVersion {
    market: String,
    connection_generation: u64,
    recovery_token: RecoveryToken,
    trigger: ResyncTrigger,
}

impl RequestVersion {
    fn of(request: &ResyncRequest) -> Self {
        Self {
            market: request.market.clone(),
            connection_generation: request.connection_generation,
            recovery_token: request.recovery_token,
            trigger: request.trigger.clone(),
        }
    }

    fn precedes_in_same_lineage(&self, other: &Self) -> bool {
        // Revision is monotonic only inside one incarnation. Cross-incarnation authority must
        // continue to come from the live book instead of numeric token ordering.
        self.market == other.market
            && self.connection_generation == other.connection_generation
            && self.recovery_token.incarnation == other.recovery_token.incarnation
            && self.recovery_token.revision < other.recovery_token.revision
    }
}

#[derive(Debug)]
struct ActiveRequest {
    pending: PendingRequest,
    replacement: Option<PendingRequest>,
    supersession: watch::Sender<Option<RequestVersion>>,
}

#[derive(Debug)]
struct DelayedRequest {
    pending: PendingRequest,
    ready_at: Instant,
}

#[derive(Clone, Debug)]
struct RollbackStallEvidence {
    candidate: ExhaustionReconnectCandidate,
    first_seen: Instant,
    homogeneous_rounds: u32,
}

#[derive(Debug)]
struct CompletedRound {
    asset_id: String,
    version: RequestVersion,
    result: AssetRunResult,
    supersession: RoundSupersession,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RoundSupersession {
    None,
    External,
    Internal { recovery_token: RecoveryToken },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RequestDisposition {
    Queued,
    Duplicate,
    CoalescedNewer,
    Stale,
}

fn coalesce_request(
    request: ResyncRequest,
    current_authority: bool,
    pending: &mut VecDeque<PendingRequest>,
    active: &mut BTreeMap<String, ActiveRequest>,
    delayed: &mut BTreeMap<String, DelayedRequest>,
) -> RequestDisposition {
    let asset_id = request.asset_id.clone();
    let incoming = RequestVersion::of(&request);

    if let Some(queued) = pending
        .iter_mut()
        .find(|queued| queued.request.asset_id == asset_id)
    {
        return if incoming == RequestVersion::of(&queued.request) {
            RequestDisposition::Duplicate
        } else if !current_authority
            || incoming.precedes_in_same_lineage(&RequestVersion::of(&queued.request))
        {
            RequestDisposition::Stale
        } else {
            *queued = PendingRequest::new(request);
            RequestDisposition::CoalescedNewer
        };
    }

    if let Some(active_request) = active.get_mut(&asset_id) {
        let latest = active_request
            .replacement
            .as_ref()
            .unwrap_or(&active_request.pending);
        return if incoming == RequestVersion::of(&latest.request) {
            RequestDisposition::Duplicate
        } else if !current_authority
            || incoming.precedes_in_same_lineage(&RequestVersion::of(&latest.request))
        {
            RequestDisposition::Stale
        } else {
            active_request.replacement = Some(PendingRequest::new(request));
            let _ = active_request.supersession.send(Some(incoming));
            RequestDisposition::CoalescedNewer
        };
    }

    if let Some(delayed_request) = delayed.get(&asset_id) {
        return if incoming == RequestVersion::of(&delayed_request.pending.request) {
            RequestDisposition::Duplicate
        } else if !current_authority
            || incoming
                .precedes_in_same_lineage(&RequestVersion::of(&delayed_request.pending.request))
        {
            RequestDisposition::Stale
        } else {
            delayed.remove(&asset_id);
            pending.push_back(PendingRequest::new(request));
            RequestDisposition::CoalescedNewer
        };
    }

    if !current_authority {
        return RequestDisposition::Stale;
    }
    pending.push_back(PendingRequest::new(request));
    RequestDisposition::Queued
}

fn request_was_superseded(superseded_by: &watch::Receiver<Option<RequestVersion>>) -> bool {
    superseded_by.borrow().is_some()
}

async fn wait_for_retry_or_supersession(
    retry_after: Duration,
    superseded_by: &mut watch::Receiver<Option<RequestVersion>>,
) -> bool {
    if request_was_superseded(superseded_by) {
        return true;
    }
    let deadline = Instant::now() + retry_after;
    loop {
        tokio::select! {
            _ = sleep_until(deadline) => return request_was_superseded(superseded_by),
            changed = superseded_by.changed() => {
                if changed.is_err() {
                    sleep_until(deadline).await;
                    return false;
                }
                if request_was_superseded(superseded_by) {
                    return true;
                }
            }
        }
    }
}

impl ResyncRunReport {
    fn record_work(&mut self, result: &AssetRunResult) {
        self.rest_attempts = self.rest_attempts.saturating_add(result.rest_attempts);
        self.rest_failures = self.rest_failures.saturating_add(result.rest_failures);
        self.verification_failures = self
            .verification_failures
            .saturating_add(result.verification_failures);
        self.recording_failures = self
            .recording_failures
            .saturating_add(result.recording_failures);
    }

    fn record(&mut self, result: AssetRunResult) {
        self.record_work(&result);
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

        let mut report = ResyncRunReport::default();
        let mut channel_open = true;
        let mut pending = VecDeque::<PendingRequest>::new();
        let mut active = BTreeMap::<String, ActiveRequest>::new();
        let mut jobs = FuturesUnordered::<Job>::new();
        let mut delayed = BTreeMap::<String, DelayedRequest>::new();
        let mut target_refresh_started = BTreeMap::<String, (u64, Instant)>::new();

        loop {
            while jobs.len() < self.context.config.max_concurrency {
                let Some(pending_request) = pending.pop_front() else {
                    break;
                };
                let asset_id = pending_request.request.asset_id.clone();
                let version = RequestVersion::of(&pending_request.request);
                let (supersession, superseded_by) = watch::channel(None);
                let context = self.context.clone();
                let request = pending_request.request.clone();
                active.insert(
                    asset_id.clone(),
                    ActiveRequest {
                        pending: pending_request,
                        replacement: None,
                        supersession,
                    },
                );
                jobs.push(Box::pin(async move {
                    let (result, supersession) =
                        context.process_request(request, superseded_by).await;
                    CompletedRound {
                        asset_id,
                        version,
                        result,
                        supersession,
                    }
                }));
            }

            if !channel_open && pending.is_empty() && jobs.is_empty() && delayed.is_empty() {
                break;
            }

            let next_delayed = delayed.values().map(|entry| entry.ready_at).min();

            tokio::select! {
                biased;
                request = requests.recv(), if channel_open => {
                    match request {
                        Some(request) => {
                            report.requests_received =
                                report.requests_received.saturating_add(1);
                            self.context
                                .metrics
                                .increment(Counter::ResyncRequestsReceived);
                            let current_authority =
                                self.context.request_matches_current_authority(&request);
                            match coalesce_request(
                                request,
                                current_authority,
                                &mut pending,
                                &mut active,
                                &mut delayed,
                            ) {
                                RequestDisposition::Queued => {}
                                RequestDisposition::Duplicate => {
                                    report.requests_deduplicated =
                                        report.requests_deduplicated.saturating_add(1);
                                    self.context
                                        .metrics
                                        .increment(Counter::ResyncRequestsDeduplicated);
                                }
                                RequestDisposition::CoalescedNewer => {
                                    report.requests_coalesced_newer =
                                        report.requests_coalesced_newer.saturating_add(1);
                                    self.context
                                        .metrics
                                        .increment(Counter::ResyncRequestsCoalescedNewer);
                                }
                                RequestDisposition::Stale => {
                                    report.requests_stale = report.requests_stale.saturating_add(1);
                                    self.context
                                        .metrics
                                        .increment(Counter::ResyncRequestsStale);
                                }
                            }
                        }
                        None => {
                            channel_open = false;
                            for (_, delayed_request) in std::mem::take(&mut delayed) {
                                pending.push_back(delayed_request.pending);
                            }
                        }
                    }
                }
                _ = async {
                    match next_delayed {
                        Some(deadline) => sleep_until(deadline).await,
                        None => std::future::pending::<()>().await,
                    }
                }, if !delayed.is_empty() => {
                    let now = Instant::now();
                    let ready_assets = delayed
                        .iter()
                        .filter(|(_, entry)| entry.ready_at <= now)
                        .map(|(asset_id, _)| asset_id.clone())
                        .collect::<Vec<_>>();
                    for asset_id in ready_assets {
                        if let Some(delayed_request) = delayed.remove(&asset_id) {
                            pending.push_back(delayed_request.pending);
                        }
                    }
                }
                Some(completed) = jobs.next(), if !jobs.is_empty() => {
                    let CompletedRound {
                        asset_id,
                        version,
                        result,
                        supersession,
                    } = completed;
                    let Some(mut active_request) = active.remove(&asset_id) else {
                        continue;
                    };
                    if RequestVersion::of(&active_request.pending.request) != version {
                        continue;
                    }

                    if let Some(replacement) = active_request.replacement.take() {
                        report.record_work(&result);
                        report.rounds_superseded = report.rounds_superseded.saturating_add(1);
                        self.context
                            .metrics
                            .increment(Counter::ResyncRoundsSuperseded);
                        pending.push_back(replacement);
                        continue;
                    }

                    let mut tracked_request = active_request.pending;
                    tracked_request.request.recovery_token = result.recovery_token;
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
                    match supersession {
                        RoundSupersession::None => {}
                        RoundSupersession::External => {
                            report.record_work(&result);
                            report.rounds_superseded = report.rounds_superseded.saturating_add(1);
                            self.context
                                .metrics
                                .increment(Counter::ResyncRoundsSuperseded);
                            continue;
                        }
                        RoundSupersession::Internal { recovery_token } => {
                            report.record_work(&result);
                            report.rounds_superseded = report.rounds_superseded.saturating_add(1);
                            self.context
                                .metrics
                                .increment(Counter::ResyncRoundsSuperseded);
                            tracked_request.request.recovery_token = recovery_token;
                            pending.push_back(tracked_request);
                            continue;
                        }
                    }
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
                            delayed.insert(
                                asset_id,
                                DelayedRequest {
                                    pending: tracked_request,
                                    ready_at: Instant::now() + retry_after,
                                },
                            );
                        }
                    } else if rerun_for_current_state {
                        pending.push_back(tracked_request);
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
    fn request_matches_current_authority(&self, request: &ResyncRequest) -> bool {
        let connection = self.connection_state.read();
        if !connection.permits_recovery() || connection.generation != request.connection_generation
        {
            return false;
        }
        self.books
            .read()
            .get(&request.asset_id)
            .is_some_and(|book| {
                book.market() == request.market
                    && {
                        let current = book.recovery_token();
                        // The producer captures a request in the same critical section as the
                        // fault, but ordinary Dirty/Resyncing buffer mutations can advance the
                        // live revision before the channel is drained. That request still owns
                        // this incarnation; process_request refreshes it before the first REST.
                        current == request.recovery_token
                            || (current.incarnation == request.recovery_token.incarnation
                                && request.recovery_token.revision <= current.revision)
                    }
                    && matches!(
                        book.sync_state().kind(),
                        SyncStateKind::Dirty | SyncStateKind::Resyncing
                    )
            })
    }

    async fn process_request(
        &self,
        mut request: ResyncRequest,
        mut superseded_by: watch::Receiver<Option<RequestVersion>>,
    ) -> (AssetRunResult, RoundSupersession) {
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
            recovery_token: request.recovery_token,
        };
        let mut last_error = String::new();
        let mut every_attempt_was_reconnect_candidate = true;
        let mut reconnect_candidate = None;

        for attempt in 1..=self.config.max_attempts {
            if request_was_superseded(&superseded_by) {
                return (result, RoundSupersession::External);
            }
            if !self.refresh_same_episode_revision(&mut request) {
                result.outcome = ResyncAssetOutcome::StaleRequest {
                    asset_id: request.asset_id,
                };
                return (result, RoundSupersession::None);
            }
            result.recovery_token = request.recovery_token;
            let (connection_generation, recovery_token) = match self.begin_attempt(&request) {
                BeginAttempt::Ready {
                    connection_generation,
                    recovery_token,
                } => (connection_generation, recovery_token),
                BeginAttempt::AlreadySynced => {
                    result.outcome = ResyncAssetOutcome::AlreadySynced {
                        asset_id: request.asset_id,
                    };
                    return (result, RoundSupersession::None);
                }
                BeginAttempt::PendingHandoff => {
                    result.outcome = ResyncAssetOutcome::PendingHandoff {
                        asset_id: request.asset_id,
                        attempts: attempt.saturating_sub(1),
                    };
                    return (result, RoundSupersession::None);
                }
                BeginAttempt::MissingAsset => {
                    result.outcome = ResyncAssetOutcome::MissingAsset {
                        asset_id: request.asset_id,
                    };
                    return (result, RoundSupersession::None);
                }
                BeginAttempt::StaleRequest => {
                    result.outcome = ResyncAssetOutcome::StaleRequest {
                        asset_id: request.asset_id,
                    };
                    return (result, RoundSupersession::None);
                }
                BeginAttempt::ConnectionUnavailable { error } => {
                    tracing::warn!(
                        component = "resync",
                        source = "clob_rest",
                        event_type = "resync_request_stale",
                        asset_id = %request.asset_id,
                        market = %request.market,
                        error,
                        "REST recovery request lost its connection authority"
                    );
                    result.outcome = ResyncAssetOutcome::StaleRequest {
                        asset_id: request.asset_id,
                    };
                    return (result, RoundSupersession::None);
                }
            };

            self.pacer.acquire().await;
            if request_was_superseded(&superseded_by) {
                return (result, RoundSupersession::External);
            }
            let session_after_pacing = self.connection_state.snapshot();
            if !session_after_pacing.permits_recovery()
                || session_after_pacing.generation != connection_generation
            {
                result.outcome = ResyncAssetOutcome::StaleRequest {
                    asset_id: request.asset_id,
                };
                return (result, RoundSupersession::None);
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
                    if request_was_superseded(&superseded_by) {
                        return (result, RoundSupersession::External);
                    }
                    if let Some(outcome) =
                        self.terminal_outcome_for_current_state(&request, attempt)
                    {
                        result.outcome = outcome;
                        return (result, RoundSupersession::None);
                    }
                    match self.ensure_dirty(&request, attempt) {
                        Ok(recovery_token) => {
                            request.recovery_token = recovery_token;
                            result.recovery_token = recovery_token;
                        }
                        Err(outcome) => {
                            result.outcome = outcome;
                            return (result, RoundSupersession::None);
                        }
                    }
                    let retry_after = self.retry_after(attempt, false);
                    self.log_retry(&request, attempt, retry_after, &last_error);
                    drop(ingress);
                    if let Some(retry_after) = retry_after {
                        if wait_for_retry_or_supersession(retry_after, &mut superseded_by).await {
                            return (result, RoundSupersession::External);
                        }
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

            if request_was_superseded(&superseded_by) {
                return (result, RoundSupersession::External);
            }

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
                    return (result, RoundSupersession::None);
                }
                match self.ensure_dirty(&request, attempt) {
                    Ok(recovery_token) => {
                        request.recovery_token = recovery_token;
                        result.recovery_token = recovery_token;
                    }
                    Err(outcome) => {
                        result.outcome = outcome;
                        return (result, RoundSupersession::None);
                    }
                }
                let retry_after = self.retry_after(attempt, false);
                self.log_retry(&request, attempt, retry_after, &last_error);
                drop(ingress);
                if let Some(retry_after) = retry_after {
                    if wait_for_retry_or_supersession(retry_after, &mut superseded_by).await {
                        return (result, RoundSupersession::External);
                    }
                }
                continue;
            }

            let context = raw_receipt.map(|raw| RestCausalContext {
                raw,
                connection_generation,
            });
            match self.complete_attempt(
                &request,
                &snapshot,
                connection_generation,
                recovery_token,
                context,
            ) {
                CompleteAttempt::Synced => {
                    result.outcome = ResyncAssetOutcome::Synced {
                        asset_id: request.asset_id,
                        attempts: attempt,
                    };
                    return (result, RoundSupersession::None);
                }
                CompleteAttempt::PendingHandoff => {
                    result.outcome = ResyncAssetOutcome::PendingHandoff {
                        asset_id: request.asset_id,
                        attempts: attempt,
                    };
                    return (result, RoundSupersession::None);
                }
                CompleteAttempt::AlreadySynced => {
                    result.outcome = ResyncAssetOutcome::AlreadySynced {
                        asset_id: request.asset_id,
                    };
                    return (result, RoundSupersession::None);
                }
                CompleteAttempt::MissingAsset => {
                    result.outcome = ResyncAssetOutcome::MissingAsset {
                        asset_id: request.asset_id,
                    };
                    return (result, RoundSupersession::None);
                }
                CompleteAttempt::StaleRequest => {
                    result.outcome = ResyncAssetOutcome::StaleRequest {
                        asset_id: request.asset_id,
                    };
                    return (result, RoundSupersession::None);
                }
                CompleteAttempt::Superseded {
                    error,
                    continuation_token,
                } => {
                    every_attempt_was_reconnect_candidate = false;
                    last_error = error;
                    if request_was_superseded(&superseded_by) {
                        return (result, RoundSupersession::External);
                    }
                    let Some(recovery_token) = continuation_token else {
                        result.outcome = self
                            .terminal_outcome_for_current_state(&request, attempt)
                            .unwrap_or(ResyncAssetOutcome::StaleRequest {
                                asset_id: request.asset_id,
                            });
                        return (result, RoundSupersession::None);
                    };
                    if attempt == self.config.max_attempts {
                        return (result, RoundSupersession::Internal { recovery_token });
                    }
                    request.recovery_token = recovery_token;
                    result.recovery_token = recovery_token;
                    let retry_after = self.retry_after(attempt, true);
                    self.log_retry(&request, attempt, retry_after, &last_error);
                    drop(ingress);
                    if let Some(retry_after) = retry_after {
                        if wait_for_retry_or_supersession(retry_after, &mut superseded_by).await {
                            return (result, RoundSupersession::External);
                        }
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
                    match self.ensure_dirty(&request, attempt) {
                        Ok(recovery_token) => {
                            request.recovery_token = recovery_token;
                            result.recovery_token = recovery_token;
                        }
                        Err(outcome) => {
                            result.outcome = outcome;
                            return (result, RoundSupersession::None);
                        }
                    }
                    let retry_after = self.retry_after(attempt, snapshot_rollback);
                    self.log_retry(&request, attempt, retry_after, &last_error);
                    drop(ingress);
                    if let Some(retry_after) = retry_after {
                        if wait_for_retry_or_supersession(retry_after, &mut superseded_by).await {
                            return (result, RoundSupersession::External);
                        }
                    }
                }
            }
        }

        if request_was_superseded(&superseded_by) {
            return (result, RoundSupersession::External);
        }
        match self.finish_exhausted_round(&request, self.config.max_attempts) {
            Ok(recovery_token) => {
                request.recovery_token = recovery_token;
                result.recovery_token = recovery_token;
            }
            Err(outcome) => {
                result.outcome = outcome;
                return (result, RoundSupersession::None);
            }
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
        (result, RoundSupersession::None)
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
        if connection.generation != request.connection_generation {
            return BeginAttempt::StaleRequest;
        }
        let connection_generation = connection.generation;
        let mut books = self.books.write();
        let _mutation_started_at_ms = crate::reference_evidence::mutation_started_at_ms();
        let mut actions = vec![Action::Noop];
        let (result, state_before, state_after) = {
            let Some(book) = books.get_mut(&request.asset_id) else {
                return BeginAttempt::MissingAsset;
            };
            if book.market() != request.market {
                return BeginAttempt::StaleRequest;
            }
            if book.recovery_token() != request.recovery_token {
                return BeginAttempt::StaleRequest;
            }
            let state_before = ReferenceBookState::capture(book);
            match book.sync_state().kind() {
                SyncStateKind::Synced => return BeginAttempt::AlreadySynced,
                SyncStateKind::Pending => return BeginAttempt::PendingHandoff,
                SyncStateKind::Dirty => {}
                SyncStateKind::Resyncing => {}
            }
            if book.sync_state().kind() == SyncStateKind::Dirty {
                let epoch = book
                    .resync_observed_watermark()
                    .or_else(|| book.timestamp())
                    .unwrap_or_default()
                    .to_owned();
                actions = vec![Action::BeginResync {
                    epoch: epoch.clone(),
                }];
                if let Err(error) = book.begin_resync(epoch) {
                    actions.push(Action::MarkDirty {
                        reason: DirtyReason::ExternalMark,
                    });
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
            }
            let result = if book.sync_state().kind() == SyncStateKind::Resyncing {
                BeginAttempt::Ready {
                    connection_generation,
                    recovery_token: book.recovery_token(),
                }
            } else {
                BeginAttempt::StaleRequest
            };
            (result, state_before, ReferenceBookState::capture(book))
        };
        books.record_reference_barrier_actions(
            &request.asset_id,
            ReferenceMutationSource::RestResync,
            state_before,
            state_after,
            "rest_resync_begin",
            _mutation_started_at_ms,
            actions,
        );
        if matches!(result, BeginAttempt::Ready { .. }) {
            self.notify_asset(&request.asset_id, RedisPublishChange::StateChanged);
        }
        result
    }

    fn refresh_same_episode_revision(&self, request: &mut ResyncRequest) -> bool {
        let connection = self.connection_state.read();
        if !connection.permits_recovery() || connection.generation != request.connection_generation
        {
            return false;
        }
        let books = self.books.read();
        let Some(book) = books.get(&request.asset_id) else {
            return false;
        };
        let current = book.recovery_token();
        if book.market() != request.market
            || current.incarnation != request.recovery_token.incarnation
            || !matches!(
                book.sync_state().kind(),
                SyncStateKind::Dirty | SyncStateKind::Resyncing
            )
        {
            return false;
        }
        request.recovery_token = current;
        true
    }

    fn complete_attempt(
        &self,
        request: &ResyncRequest,
        snapshot: &OrderBookResponse,
        connection_generation: u64,
        recovery_token: RecoveryToken,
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
                continuation_token: None,
            };
        }
        let mut books = self.books.write();
        let _mutation_started_at_ms = crate::reference_evidence::mutation_started_at_ms();
        // Raw recording can fail during REST I/O before another WS frame observes its gap epoch.
        // Revoke only the finite-gap exception before the unchanged recovery-token CAS below.
        books.validate_transport_replay_stream(connection_generation);
        let Some(book) = books.get_mut(&request.asset_id) else {
            return CompleteAttempt::MissingAsset;
        };
        if book.market() != request.market {
            return CompleteAttempt::StaleRequest;
        }
        if book.recovery_token() != recovery_token {
            let current = book.recovery_token();
            return CompleteAttempt::Superseded {
                error: format!(
                    "in-flight REST response crossed recovery evidence: started={recovery_token:?} current={:?}",
                    book.recovery_token()
                ),
                continuation_token: (current.incarnation == recovery_token.incarnation
                    && matches!(
                        book.sync_state().kind(),
                        SyncStateKind::Dirty | SyncStateKind::Resyncing
                    ))
                .then_some(current),
            };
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
                    continuation_token: None,
                }
            }
            SyncStateKind::Resyncing => {}
        }
        let state_before = ReferenceBookState::capture(book);
        let counters_before = book.counters().clone();
        let mut replay_actions = vec![Action::CompleteResync];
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
                            .rollback_stall_origin(connection_generation)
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
                replay_actions.push(Action::MarkDirty {
                    reason: DirtyReason::ExternalMark,
                });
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
                replay_actions,
                mutation_started_at_ms: _mutation_started_at_ms,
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
        self.request_matches_current_authority(request)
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
    ) -> Result<RecoveryToken, ResyncAssetOutcome> {
        self.mark_dirty_for_current_episode(request, attempts, "rest_resync_round_exhausted")
    }

    fn ensure_dirty(
        &self,
        request: &ResyncRequest,
        attempts: u32,
    ) -> Result<RecoveryToken, ResyncAssetOutcome> {
        self.mark_dirty_for_current_episode(request, attempts, "rest_resync_ensure_dirty")
    }

    fn mark_dirty_for_current_episode(
        &self,
        request: &ResyncRequest,
        attempts: u32,
        barrier_reason: &'static str,
    ) -> Result<RecoveryToken, ResyncAssetOutcome> {
        let connection = self.connection_state.read();
        if !connection.permits_recovery() || connection.generation != request.connection_generation
        {
            return Err(ResyncAssetOutcome::StaleRequest {
                asset_id: request.asset_id.clone(),
            });
        }
        let mut books = self.books.write();
        let _mutation_started_at_ms = crate::reference_evidence::mutation_started_at_ms();
        let Some(book) = books.get_mut(&request.asset_id) else {
            return Err(ResyncAssetOutcome::MissingAsset {
                asset_id: request.asset_id.clone(),
            });
        };
        if book.market() != request.market {
            return Err(ResyncAssetOutcome::StaleRequest {
                asset_id: request.asset_id.clone(),
            });
        }
        match book.sync_state().kind() {
            SyncStateKind::Synced => {
                return Err(ResyncAssetOutcome::AlreadySynced {
                    asset_id: request.asset_id.clone(),
                });
            }
            SyncStateKind::Pending => {
                return Err(ResyncAssetOutcome::PendingHandoff {
                    asset_id: request.asset_id.clone(),
                    attempts,
                });
            }
            SyncStateKind::Dirty | SyncStateKind::Resyncing => {}
        }
        let current = book.recovery_token();
        if current.incarnation != request.recovery_token.incarnation {
            return Err(ResyncAssetOutcome::StaleRequest {
                asset_id: request.asset_id.clone(),
            });
        }
        let before = ReferenceBookState::capture(book);
        book.mark_dirty(DirtyReason::ExternalMark);
        let recovery_token = book.recovery_token();
        let after = ReferenceBookState::capture(book);
        books.record_reference_barrier_actions(
            &request.asset_id,
            ReferenceMutationSource::RestResync,
            before,
            after,
            barrier_reason,
            _mutation_started_at_ms,
            vec![Action::MarkDirty {
                reason: DirtyReason::ExternalMark,
            }],
        );
        drop(books);
        self.notify_asset(&request.asset_id, RedisPublishChange::StateChanged);
        Ok(recovery_token)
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
    Ready {
        connection_generation: u64,
        recovery_token: RecoveryToken,
    },
    AlreadySynced,
    PendingHandoff,
    MissingAsset,
    StaleRequest,
    ConnectionUnavailable {
        error: String,
    },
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
        continuation_token: Option<RecoveryToken>,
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
                original_trigger: ResyncTrigger::IntegrityFault(original_trigger.clone()),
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
                    recovery_token: RecoveryToken::default(),
                },
                exhausted_rounds: 0,
                rollback_stall: None,
            },
            candidate,
        )
    }

    #[test]
    fn live_authority_replaces_active_trigger_even_when_numeric_token_wraps() {
        let old = ResyncRequest {
            asset_id: "asset".to_owned(),
            market: "market".to_owned(),
            trigger: ResyncTrigger::Disconnected,
            connection_generation: 7,
            recovery_token: RecoveryToken {
                incarnation: u64::MAX,
                revision: u64::MAX,
            },
        };
        let current = ResyncRequest {
            asset_id: "asset".to_owned(),
            market: "market".to_owned(),
            trigger: ResyncTrigger::UnknownEvent("current-trigger".to_owned()),
            connection_generation: 7,
            recovery_token: RecoveryToken::default(),
        };
        let (supersession, mut superseded_by) = watch::channel(None);
        let mut active = BTreeMap::from([(
            "asset".to_owned(),
            ActiveRequest {
                pending: PendingRequest::new(old),
                replacement: None,
                supersession,
            },
        )]);

        assert_eq!(
            coalesce_request(
                current,
                true,
                &mut VecDeque::new(),
                &mut active,
                &mut BTreeMap::new(),
            ),
            RequestDisposition::CoalescedNewer
        );
        assert!(matches!(
            active["asset"].replacement.as_ref().map(|entry| &entry.request.trigger),
            Some(ResyncTrigger::UnknownEvent(label)) if label == "current-trigger"
        ));
        assert!(superseded_by.has_changed().unwrap());
        assert!(superseded_by.borrow_and_update().is_some());
    }

    #[test]
    fn live_authority_replaces_retired_market_even_when_token_collides() {
        let token = RecoveryToken {
            incarnation: 1,
            revision: 0,
        };
        let old = ResyncRequest {
            asset_id: "asset".to_owned(),
            market: "retired-market".to_owned(),
            trigger: ResyncTrigger::Disconnected,
            connection_generation: 7,
            recovery_token: token,
        };
        let current = ResyncRequest {
            asset_id: "asset".to_owned(),
            market: "current-market".to_owned(),
            trigger: ResyncTrigger::UnknownEvent("current-trigger".to_owned()),
            connection_generation: 7,
            recovery_token: token,
        };
        let (supersession, _) = watch::channel(None);
        let mut active = BTreeMap::from([(
            "asset".to_owned(),
            ActiveRequest {
                pending: PendingRequest::new(old),
                replacement: None,
                supersession,
            },
        )]);

        assert_eq!(
            coalesce_request(
                current,
                true,
                &mut VecDeque::new(),
                &mut active,
                &mut BTreeMap::new(),
            ),
            RequestDisposition::CoalescedNewer
        );
        assert_eq!(
            active["asset"]
                .replacement
                .as_ref()
                .map(|entry| entry.request.market.as_str()),
            Some("current-market")
        );
    }

    #[test]
    fn older_same_lineage_request_cannot_replace_newer_tracked_work() {
        let request_at = |revision, label: &str| ResyncRequest {
            asset_id: "asset".to_owned(),
            market: "market".to_owned(),
            trigger: ResyncTrigger::UnknownEvent(label.to_owned()),
            connection_generation: 7,
            recovery_token: RecoveryToken {
                incarnation: 11,
                revision,
            },
        };
        let newer = request_at(9, "newer");
        let older = request_at(8, "older");

        let mut pending = VecDeque::from([PendingRequest::new(newer.clone())]);
        assert_eq!(
            coalesce_request(
                older.clone(),
                true,
                &mut pending,
                &mut BTreeMap::new(),
                &mut BTreeMap::new(),
            ),
            RequestDisposition::Stale
        );
        assert_eq!(pending[0].request.trigger, newer.trigger);

        let (supersession, _) = watch::channel(None);
        let mut active = BTreeMap::from([(
            "asset".to_owned(),
            ActiveRequest {
                pending: PendingRequest::new(newer.clone()),
                replacement: None,
                supersession,
            },
        )]);
        assert_eq!(
            coalesce_request(
                older.clone(),
                true,
                &mut VecDeque::new(),
                &mut active,
                &mut BTreeMap::new(),
            ),
            RequestDisposition::Stale
        );
        assert!(active["asset"].replacement.is_none());

        let mut delayed = BTreeMap::from([(
            "asset".to_owned(),
            DelayedRequest {
                pending: PendingRequest::new(newer.clone()),
                ready_at: Instant::now() + Duration::from_secs(5),
            },
        )]);
        assert_eq!(
            coalesce_request(
                older,
                true,
                &mut VecDeque::new(),
                &mut BTreeMap::new(),
                &mut delayed,
            ),
            RequestDisposition::Stale
        );
        assert_eq!(delayed["asset"].pending.request.trigger, newer.trigger);
    }

    #[test]
    fn exact_duplicate_keeps_delayed_backoff_and_rollback_evidence() {
        let (mut tracked, candidate) = rollback_pending();
        tracked.exhausted_rounds = 7;
        tracked.rollback_stall = Some(RollbackStallEvidence {
            candidate,
            first_seen: Instant::now(),
            homogeneous_rounds: 3,
        });
        let duplicate = tracked.request.clone();
        let ready_at = Instant::now() + Duration::from_secs(300);
        let mut delayed = BTreeMap::from([(
            "asset".to_owned(),
            DelayedRequest {
                pending: tracked,
                ready_at,
            },
        )]);
        let mut pending = VecDeque::new();

        assert_eq!(
            coalesce_request(
                duplicate,
                false,
                &mut pending,
                &mut BTreeMap::new(),
                &mut delayed,
            ),
            RequestDisposition::Duplicate
        );
        assert!(pending.is_empty());
        let retained = &delayed["asset"];
        assert_eq!(retained.ready_at, ready_at);
        assert_eq!(retained.pending.exhausted_rounds, 7);
        assert_eq!(
            retained
                .pending
                .rollback_stall
                .as_ref()
                .map(|evidence| evidence.homogeneous_rounds),
            Some(3)
        );
        assert!(matches!(
            retained.pending.request.trigger,
            ResyncTrigger::IntegrityFault(DirtyReason::HashMismatch { .. })
        ));
    }

    #[test]
    fn same_token_new_fault_supersedes_active_or_delayed_transport_authority() {
        for trigger in [
            ResyncTrigger::UnknownEvent("new".into()),
            ResyncTrigger::MalformedEvent(None),
        ] {
            let (mut tracked, candidate) = rollback_pending();
            tracked.request.trigger = ResyncTrigger::CurrentSubscribedTransportRecovery {
                disconnected_generation: 0,
            };
            tracked.rollback_stall = Some(RollbackStallEvidence {
                candidate,
                first_seen: Instant::now(),
                homogeneous_rounds: 3,
            });
            let mut incoming = tracked.request.clone();
            incoming.trigger = trigger.clone();
            let (signal, watcher) = watch::channel(None);
            let mut active = BTreeMap::from([(
                "asset".to_owned(),
                ActiveRequest {
                    pending: tracked.clone(),
                    replacement: None,
                    supersession: signal,
                },
            )]);
            assert_eq!(
                coalesce_request(
                    incoming.clone(),
                    true,
                    &mut VecDeque::new(),
                    &mut active,
                    &mut BTreeMap::new()
                ),
                RequestDisposition::CoalescedNewer
            );
            let replacement = active["asset"].replacement.as_ref().unwrap();
            assert_eq!(replacement.request.trigger, trigger);
            assert!(replacement.rollback_stall.is_none());
            assert!(watcher.has_changed().unwrap());
            let mut delayed = BTreeMap::from([(
                "asset".to_owned(),
                DelayedRequest {
                    pending: tracked,
                    ready_at: Instant::now() + Duration::from_secs(60),
                },
            )]);
            let mut pending = VecDeque::new();
            assert_eq!(
                coalesce_request(
                    incoming,
                    true,
                    &mut pending,
                    &mut BTreeMap::new(),
                    &mut delayed
                ),
                RequestDisposition::CoalescedNewer
            );
            assert!(delayed.is_empty());
            assert_eq!(pending[0].request.trigger, trigger);
            assert!(pending[0].rollback_stall.is_none());
        }
    }

    #[test]
    fn rollback_stall_changes_restart_the_homogeneous_window() {
        for change in ["generation", "floor", "hash", "origin"] {
            let (mut pending, candidate) = rollback_pending();
            let start = Instant::now();
            assert!(pending
                .eligible_target_refresh(Some(candidate.clone()), start)
                .is_none());
            assert!(pending
                .eligible_target_refresh(Some(candidate.clone()), start + Duration::from_secs(7))
                .is_none());
            assert!(pending
                .eligible_target_refresh(Some(candidate.clone()), start + Duration::from_secs(15))
                .is_some());
            let mut changed = candidate;
            if change == "generation" {
                changed.generation += 1;
            }
            if let TargetRefreshCause::SnapshotRollbackStall {
                observed_watermark,
                rest_hash,
                original_trigger,
                ..
            } = &mut changed.refresh_cause
            {
                match change {
                    "floor" => {
                        *observed_watermark = "1024".into();
                        changed.floor = TargetRefreshFloor::ObservedWatermark {
                            timestamp: "1024".into(),
                        };
                    }
                    "hash" => *rest_hash = "different-rest-hash".into(),
                    "origin" => {
                        *original_trigger = ResyncTrigger::CurrentSubscribedTransportRecovery {
                            disconnected_generation: 0,
                        }
                    }
                    _ => {}
                }
            }
            assert!(
                pending
                    .eligible_target_refresh(Some(changed), start + Duration::from_secs(30))
                    .is_none(),
                "{change}"
            );
            assert_eq!(
                pending.rollback_stall.as_ref().unwrap().homogeneous_rounds,
                1
            );
            assert_eq!(
                pending.rollback_stall.as_ref().unwrap().first_seen,
                start + Duration::from_secs(30)
            );
        }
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
