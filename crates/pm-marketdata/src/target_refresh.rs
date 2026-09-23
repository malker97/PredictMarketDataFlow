//! Isolated, target-scoped fresh-snapshot recovery for fail-closed order books.

use crate::reference_evidence::{
    ReferenceCausalContext, ReferenceDisposition, ReferenceTransition,
};
use pm_orderbook::recorded::{
    RecordedBookAction as Action, TargetFrameContext, MAX_TARGET_FRAME_BYTES,
};
use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};
use std::sync::Arc;
use std::time::Duration;

use futures_util::stream::{FuturesUnordered, StreamExt};
use futures_util::SinkExt;
use pm_core::types::events::{BookEvent, MarketEvent, MarketEventFrame};
use pm_orderbook::{compare_timestamps, ApplyOutcome, SyncStateKind};
use thiserror::Error;
use tokio::sync::{mpsc, Mutex};
use tokio::time::{sleep_until, timeout, Instant};
use tokio_tungstenite::{connect_async, tungstenite::Message};

use crate::metrics::{MetricsHandle, MetricsRegistry};
use crate::redis::{RedisPublishChange, RedisPublisherHandle};
use crate::reference_evidence::{
    RawIngressGuard, RawRecordingStatus, ReferenceBookState, ReferenceMutationSource,
};
use crate::ws::{
    initial_subscription_message, SharedBookSet, SharedConnectionState, SubscriptionOptions,
    TargetRefreshRequest, DEFAULT_MARKET_WS_ENDPOINT,
};

/// Maximum isolated target sessions running at once.
pub const DEFAULT_TARGET_REFRESH_MAX_CONCURRENCY: usize = 2;
/// Minimum spacing between isolated connection starts.
pub const DEFAULT_TARGET_REFRESH_START_SPACING: Duration = Duration::from_millis(500);
/// Maximum wall-clock lifetime of one isolated snapshot attempt.
pub const DEFAULT_TARGET_REFRESH_DEADLINE: Duration = Duration::from_secs(5);
/// Per-asset cooldown after an isolated attempt starts.
pub const DEFAULT_TARGET_REFRESH_ASSET_COOLDOWN: Duration = Duration::from_secs(60);
const MAX_TARGET_REFRESH_FRAMES: usize = 64;

/// Failure at the isolated target-snapshot transport boundary.
#[derive(Clone, Debug, Error, PartialEq, Eq)]
pub enum TargetRefreshError {
    /// WebSocket connect, send, receive, or close failed.
    #[error("target WebSocket transport failed: {0}")]
    Transport(String),
    /// The isolated response was not valid market-channel JSON.
    #[error("target WebSocket payload was invalid: {0}")]
    Decode(String),
    /// The isolated session returned a full book for a different identity.
    #[error(
        "target WebSocket mapping mismatch: expected asset={expected_asset} market={expected_market}, received asset={received_asset} market={received_market}"
    )]
    Mapping {
        /// Requested asset id.
        expected_asset: String,
        /// Requested market id.
        expected_market: String,
        /// Received asset id.
        received_asset: String,
        /// Received market id.
        received_market: String,
    },
    /// The isolated session closed or exceeded its frame budget without a full book.
    #[error("target WebSocket ended without an initial full book")]
    MissingSnapshot,
    /// The worker deadline expired.
    #[error("target WebSocket snapshot deadline expired")]
    Deadline,
}

/// Selected snapshot and optional exact journal-native input. Legacy injectables may omit evidence.
#[derive(Clone, Debug)]
pub struct RecordedTargetSnapshot {
    /// Parsed book selected from the captured frame.
    pub snapshot: BookEvent,
    /// Exact frame provenance; absence permits data recovery but never a new proof root.
    pub context: Option<TargetFrameContext>,
}

static TARGET_ATTEMPT_SEQUENCE: AtomicU64 = AtomicU64::new(1);

/// Injectable one-shot source for exactly one initial full book.
pub trait TargetSnapshotClient: Send + Sync {
    /// Opens an isolated authority session and returns its initial target book.
    fn fetch_snapshot<'a>(
        &'a self,
        asset_id: &'a str,
        market: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<BookEvent, TargetRefreshError>> + Send + 'a>>;

    /// Obtain exact frame provenance when the implementation owns an isolated transport.
    fn fetch_recorded_snapshot<'a>(
        &'a self,
        asset_id: &'a str,
        market: &'a str,
        _generation: u64,
    ) -> Pin<Box<dyn Future<Output = Result<RecordedTargetSnapshot, TargetRefreshError>> + Send + 'a>>
    {
        Box::pin(async move {
            self.fetch_snapshot(asset_id, market)
                .await
                .map(|snapshot| RecordedTargetSnapshot {
                    snapshot,
                    context: None,
                })
        })
    }
}

/// Production isolated market-channel client.
#[derive(Clone, Debug)]
pub struct WsTargetSnapshotClient {
    endpoint: String,
    subscription: SubscriptionOptions,
}

impl Default for WsTargetSnapshotClient {
    fn default() -> Self {
        Self {
            endpoint: DEFAULT_MARKET_WS_ENDPOINT.to_owned(),
            subscription: SubscriptionOptions::default(),
        }
    }
}

impl WsTargetSnapshotClient {
    /// Uses the daemon's configured endpoint and subscription detail settings.
    #[must_use]
    pub fn new(endpoint: impl Into<String>, mut subscription: SubscriptionOptions) -> Self {
        // This client exists only to obtain one authority snapshot; inheriting a disabled main
        // subscription dump would turn every bounded recovery into a guaranteed timeout.
        subscription.initial_dump = true;
        Self {
            endpoint: endpoint.into(),
            subscription,
        }
    }
}

impl TargetSnapshotClient for WsTargetSnapshotClient {
    fn fetch_snapshot<'a>(
        &'a self,
        asset_id: &'a str,
        market: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<BookEvent, TargetRefreshError>> + Send + 'a>> {
        Box::pin(async move {
            self.fetch_recorded_snapshot(asset_id, market, 0)
                .await
                .map(|v| v.snapshot)
        })
    }

    fn fetch_recorded_snapshot<'a>(
        &'a self,
        asset_id: &'a str,
        market: &'a str,
        generation: u64,
    ) -> Pin<Box<dyn Future<Output = Result<RecordedTargetSnapshot, TargetRefreshError>> + Send + 'a>>
    {
        Box::pin(async move {
            let attempt_id = TARGET_ATTEMPT_SEQUENCE.fetch_add(1, AtomicOrdering::Relaxed);

            let (mut stream, _) = connect_async(&self.endpoint)
                .await
                .map_err(|error| TargetRefreshError::Transport(error.to_string()))?;
            let subscription =
                initial_subscription_message([asset_id.to_owned()], self.subscription)
                    .map_err(|error| TargetRefreshError::Decode(error.to_string()))?;
            stream
                .send(Message::Text(subscription))
                .await
                .map_err(|error| TargetRefreshError::Transport(error.to_string()))?;

            for frame_ordinal in 1..=MAX_TARGET_REFRESH_FRAMES {
                let Some(message) = stream.next().await else {
                    break;
                };
                let message =
                    message.map_err(|error| TargetRefreshError::Transport(error.to_string()))?;
                let recv_ts_us = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .ok()
                    .and_then(|v| u64::try_from(v.as_micros()).ok())
                    .unwrap_or(0);
                match message {
                    Message::Text(text) if text.trim() == "PING" => {
                        stream
                            .send(Message::Text("PONG".to_owned()))
                            .await
                            .map_err(|error| TargetRefreshError::Transport(error.to_string()))?;
                    }
                    Message::Text(text) if text.trim() == "PONG" => {}
                    Message::Text(text) => {
                        if text.len() > MAX_TARGET_FRAME_BYTES {
                            return Err(TargetRefreshError::Decode(
                                "target frame exceeds journal input limit".to_owned(),
                            ));
                        }
                        let frame = serde_json::from_str::<MarketEventFrame>(&text)
                            .map_err(|error| TargetRefreshError::Decode(error.to_string()))?;
                        let events = match frame {
                            MarketEventFrame::Single(event) => vec![event],
                            MarketEventFrame::Batch(events) => events,
                        };
                        for (event_ordinal, event) in events.into_iter().enumerate() {
                            if let MarketEvent::Book(snapshot) = event {
                                if snapshot.asset_id != asset_id || snapshot.market != market {
                                    return Err(TargetRefreshError::Mapping {
                                        expected_asset: asset_id.to_owned(),
                                        expected_market: market.to_owned(),
                                        received_asset: snapshot.asset_id,
                                        received_market: snapshot.market,
                                    });
                                }
                                let _ = stream.close(None).await;
                                return Ok(RecordedTargetSnapshot {
                                    snapshot,
                                    context: Some(TargetFrameContext {
                                        attempt_id,
                                        connection_generation: generation,
                                        recv_ts_us,
                                        frame_ordinal: frame_ordinal as u64,
                                        event_ordinal: event_ordinal as u32,
                                        frame_text: text,
                                    }),
                                });
                            }
                        }
                    }
                    Message::Ping(payload) => {
                        stream
                            .send(Message::Pong(payload))
                            .await
                            .map_err(|error| TargetRefreshError::Transport(error.to_string()))?;
                    }
                    Message::Close(_) => break,
                    Message::Binary(_) | Message::Pong(_) | Message::Frame(_) => {}
                }
            }
            let _ = stream.close(None).await;
            Err(TargetRefreshError::MissingSnapshot)
        })
    }
}

/// Lifetime evidence returned when the target-refresh channel closes and drains.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TargetRefreshReport {
    /// Commands consumed from the bounded channel.
    pub requests_received: u64,
    /// Duplicate, cooldown, token, generation, mapping, or snapshot-floor failures.
    pub stale: u64,
    /// Isolated connection or payload failures.
    pub delivery_failed: u64,
    /// Verified single-asset recoveries committed.
    pub succeeded: u64,
}

#[derive(Debug)]
struct StartPacer {
    spacing: Duration,
    next_start: Mutex<Instant>,
}

impl StartPacer {
    fn new(spacing: Duration) -> Self {
        Self {
            spacing,
            next_start: Mutex::new(Instant::now()),
        }
    }

    async fn acquire(&self) {
        let now = Instant::now();
        let start = {
            let mut next = self.next_start.lock().await;
            let start = (*next).max(now);
            *next = start.checked_add(self.spacing).unwrap_or(start);
            start
        };
        if start > now {
            sleep_until(start).await;
        }
    }
}

/// Bounded isolated-session coordinator shared by every automatic recovery producer.
pub struct TargetRefreshWorker<C> {
    client: Arc<C>,
    books: SharedBookSet,
    connection_state: SharedConnectionState,
    metrics: MetricsHandle,
    redis_publisher: Option<RedisPublisherHandle>,
    ingress_status: Option<RawRecordingStatus>,
    pacer: Arc<StartPacer>,
    max_concurrency: usize,
    deadline: Duration,
    asset_cooldown: Duration,
}

impl<C> TargetRefreshWorker<C>
where
    C: TargetSnapshotClient,
{
    /// Creates a coordinator without opening a WebSocket session.
    #[must_use]
    pub fn new(client: C, books: SharedBookSet, connection_state: SharedConnectionState) -> Self {
        Self {
            client: Arc::new(client),
            books,
            connection_state,
            metrics: MetricsRegistry::default().handle(),
            redis_publisher: None,
            ingress_status: None,
            pacer: Arc::new(StartPacer::new(DEFAULT_TARGET_REFRESH_START_SPACING)),
            max_concurrency: DEFAULT_TARGET_REFRESH_MAX_CONCURRENCY,
            deadline: DEFAULT_TARGET_REFRESH_DEADLINE,
            asset_cooldown: DEFAULT_TARGET_REFRESH_ASSET_COOLDOWN,
        }
    }

    /// Wires target outcomes into the daemon's unified metrics registry.
    #[must_use]
    pub fn with_metrics(mut self, metrics: MetricsHandle) -> Self {
        self.metrics = metrics;
        self
    }

    /// Publishes committed target state changes to the existing materialized-view queue.
    #[must_use]
    pub fn with_redis_publisher(mut self, publisher: RedisPublisherHandle) -> Self {
        self.redis_publisher = Some(publisher);
        self
    }

    /// Holds the raw-ingress fence across each isolated authority request and commit decision.
    #[must_use]
    pub fn with_ingress_status(mut self, status: RawRecordingStatus) -> Self {
        self.ingress_status = Some(status);
        self
    }

    /// Overrides time/concurrency bounds for deterministic tests.
    #[must_use]
    pub fn with_limits(
        mut self,
        max_concurrency: usize,
        start_spacing: Duration,
        deadline: Duration,
        asset_cooldown: Duration,
    ) -> Self {
        self.max_concurrency = max_concurrency.max(1);
        self.pacer = Arc::new(StartPacer::new(start_spacing));
        self.deadline = deadline;
        self.asset_cooldown = asset_cooldown;
        self
    }

    /// Drains target requests while enforcing per-asset single-flight and global paced starts.
    pub async fn run(
        self,
        mut requests: mpsc::Receiver<TargetRefreshRequest>,
    ) -> TargetRefreshReport
    where
        C: 'static,
    {
        type Job = Pin<
            Box<
                dyn Future<
                        Output = (
                            TargetRefreshRequest,
                            Result<RecordedTargetSnapshot, TargetRefreshError>,
                            RawIngressGuard,
                        ),
                    > + Send,
            >,
        >;

        let mut report = TargetRefreshReport::default();
        let mut channel_open = true;
        let mut jobs = FuturesUnordered::<Job>::new();
        let mut active_requests = BTreeMap::<String, TargetRefreshRequest>::new();
        let mut deferred_requests = BTreeMap::<String, TargetRefreshRequest>::new();
        let mut last_started = BTreeMap::<String, (u64, Instant)>::new();

        loop {
            if !channel_open && jobs.is_empty() {
                break;
            }
            tokio::select! {
                request = requests.recv(), if channel_open && jobs.len() < self.max_concurrency => {
                    let Some(request) = request else {
                        channel_open = false;
                        continue;
                    };
                    report.requests_received = report.requests_received.saturating_add(1);
                    if let Some(active) = active_requests.get(&request.asset_id) {
                        if active == &request {
                            report.stale = report.stale.saturating_add(1);
                            record_stale(&self.metrics, &request, "single_flight_duplicate");
                        } else if active.connection_generation == request.connection_generation {
                            report.stale = report.stale.saturating_add(1);
                            record_stale(&self.metrics, &request, "single_flight_or_cooldown");
                        } else if let Err(reason) = preflight(
                            &self.books,
                            &self.connection_state,
                            &request,
                        ) {
                            report.stale = report.stale.saturating_add(1);
                            record_stale(&self.metrics, &request, reason);
                        } else {
                            deferred_requests.insert(request.asset_id.clone(), request);
                        }
                        continue;
                    }
                    let now = Instant::now();
                    last_started.retain(|_, (_, started)| {
                        now.duration_since(*started) < self.asset_cooldown
                    });
                    let in_cooldown = last_started.get(&request.asset_id).is_some_and(
                        |(generation, started)| {
                            *generation == request.connection_generation
                                && now.duration_since(*started) < self.asset_cooldown
                        },
                    );
                    if in_cooldown {
                        report.stale = report.stale.saturating_add(1);
                        record_stale(&self.metrics, &request, "single_flight_or_cooldown");
                        continue;
                    }
                    if let Err(reason) = preflight(
                        &self.books,
                        &self.connection_state,
                        &request,
                    ) {
                        report.stale = report.stale.saturating_add(1);
                        record_stale(&self.metrics, &request, reason);
                        continue;
                    }

                    active_requests.insert(request.asset_id.clone(), request.clone());
                    last_started.insert(
                        request.asset_id.clone(),
                        (request.connection_generation, now),
                    );
                    let client = Arc::clone(&self.client);
                    let pacer = Arc::clone(&self.pacer);
                    let deadline = self.deadline;
                    let ingress_status = self.ingress_status.clone();
                    jobs.push(Box::pin(async move {
                        pacer.acquire().await;
                        let ingress = ingress_status
                            .as_ref()
                            .map_or_else(RawIngressGuard::noop, RawRecordingStatus::ingress_guard);
                        let result = timeout(
                            deadline,
                            client.fetch_recorded_snapshot(&request.asset_id, &request.market, request.connection_generation),
                        )
                        .await
                        .map_err(|_| TargetRefreshError::Deadline)
                        .and_then(|result| result);
                        (request, result, ingress)
                    }));
                }
                Some((request, result, ingress)) = jobs.next(), if !jobs.is_empty() => {
                    active_requests.remove(&request.asset_id);
                    match result {
                        Ok(snapshot) => {
                            match commit_snapshot(
                                &self.books,
                                &self.connection_state,
                                &self.metrics,
                                self.redis_publisher.as_ref(),
                                &request,
                                &snapshot,
                            ) {
                                CommitOutcome::Succeeded => {
                                    report.succeeded = report.succeeded.saturating_add(1);
                                }
                                CommitOutcome::Stale => {
                                    report.stale = report.stale.saturating_add(1);
                                }
                            }
                        }
                        Err(error) => {
                            report.delivery_failed = report.delivery_failed.saturating_add(1);
                            record_delivery_failed(&self.metrics, &request, &error.to_string());
                        }
                    }
                    drop(ingress);
                    if let Some(deferred) = deferred_requests.remove(&request.asset_id) {
                        match preflight(
                            &self.books,
                            &self.connection_state,
                            &deferred,
                        ) {
                            Ok(()) => {
                                let now = Instant::now();
                                active_requests
                                    .insert(deferred.asset_id.clone(), deferred.clone());
                                last_started.insert(
                                    deferred.asset_id.clone(),
                                    (deferred.connection_generation, now),
                                );
                                let client = Arc::clone(&self.client);
                                let pacer = Arc::clone(&self.pacer);
                                let deadline = self.deadline;
                                let ingress_status = self.ingress_status.clone();
                                jobs.push(Box::pin(async move {
                                    pacer.acquire().await;
                                    let ingress = ingress_status.as_ref().map_or_else(
                                        RawIngressGuard::noop,
                                        RawRecordingStatus::ingress_guard,
                                    );
                                    let result = timeout(
                                        deadline,
                                        client.fetch_recorded_snapshot(&deferred.asset_id, &deferred.market, deferred.connection_generation),
                                    )
                                    .await
                                    .map_err(|_| TargetRefreshError::Deadline)
                                    .and_then(|result| result);
                                    (deferred, result, ingress)
                                }));
                            }
                            Err(reason) => {
                                report.stale = report.stale.saturating_add(1);
                                record_stale(&self.metrics, &deferred, reason);
                            }
                        }
                    }
                }
            }
        }
        report
    }
}

fn preflight(
    books: &SharedBookSet,
    connection_state: &SharedConnectionState,
    request: &TargetRefreshRequest,
) -> Result<(), &'static str> {
    let connection = connection_state.snapshot();
    if !connection.permits_recovery() {
        return Err("connection_unavailable");
    }
    if connection.generation != request.connection_generation {
        return Err("connection_generation_changed");
    }
    let books = books.read();
    let Some(book) = books.get(&request.asset_id) else {
        return Err("asset_retired");
    };
    request
        .matches_book(book)
        .then_some(())
        .ok_or("recovery_token_changed")
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CommitOutcome {
    Succeeded,
    Stale,
}

fn commit_snapshot(
    books: &SharedBookSet,
    connection_state: &SharedConnectionState,
    metrics: &MetricsHandle,
    redis_publisher: Option<&RedisPublisherHandle>,
    request: &TargetRefreshRequest,
    received: &RecordedTargetSnapshot,
) -> CommitOutcome {
    let snapshot = &received.snapshot;
    let connection = connection_state.read();
    if !connection.permits_recovery() || connection.generation != request.connection_generation {
        record_stale(metrics, request, "connection_generation_changed");
        return CommitOutcome::Stale;
    }
    if snapshot.asset_id != request.asset_id || snapshot.market != request.market {
        record_stale(metrics, request, "snapshot_mapping_mismatch");
        return CommitOutcome::Stale;
    }
    if !timestamp_covers(&snapshot.timestamp, request.floor.timestamp()) {
        record_stale(metrics, request, "snapshot_precedes_recovery_floor");
        return CommitOutcome::Stale;
    }

    if received.context.as_ref().is_some_and(|context| {
        context.connection_generation != request.connection_generation
            || context.attempt_id == 0
            || context.recv_ts_us == 0
            || context.frame_ordinal == 0
            || context.frame_text.len() > MAX_TARGET_FRAME_BYTES
            || serde_json::from_str::<MarketEventFrame>(&context.frame_text)
                .ok()
                .and_then(|frame| {
                    let events = match frame {
                        MarketEventFrame::Single(event) => vec![event],
                        MarketEventFrame::Batch(events) => events,
                    };
                    events.into_iter().nth(context.event_ordinal as usize)
                })
                != Some(MarketEvent::Book(snapshot.clone()))
    }) {
        record_stale(metrics, request, "invalid_target_frame_provenance");
        return CommitOutcome::Stale;
    }
    let mut books = books.write();

    let _mutation_started_at_ms = crate::reference_evidence::mutation_started_at_ms();
    let Some(book) = books.get_mut(&request.asset_id) else {
        record_stale(metrics, request, "asset_retired");
        return CommitOutcome::Stale;
    };
    if !request.matches_book(book) {
        record_stale(metrics, request, "recovery_token_changed");
        return CommitOutcome::Stale;
    }
    if book
        .resync_observed_watermark()
        .is_some_and(|watermark| !timestamp_covers(&snapshot.timestamp, watermark))
    {
        record_stale(metrics, request, "snapshot_precedes_current_watermark");
        return CommitOutcome::Stale;
    }
    let strict_prior = snapshot.hash.as_deref().is_some_and(|snapshot_hash| {
        book.verified_ws_hash_chain().back().is_some_and(|tail| {
            book.rest_hash_is_prior_verified_ws_state(
                &snapshot.timestamp,
                snapshot_hash,
                &tail.hash,
            )
        })
    });
    if strict_prior {
        record_stale(metrics, request, "known_strict_prior_lineage");
        return CommitOutcome::Stale;
    }

    let state_before = ReferenceBookState::capture(book);
    let counters_before = book.counters().clone();
    let result = book.complete_ws_session_snapshot(snapshot);
    metrics.record_orderbook_delta(&counters_before, book.counters());
    let succeeded = matches!(result, Ok(ApplyOutcome::Applied { verified: true, .. }))
        && book.sync_state().kind() == SyncStateKind::Synced;
    let state_after = ReferenceBookState::capture(book);
    let standalone = succeeded
        && received.context.is_some()
        && pm_orderbook::OrderBook::from_book_snapshot(snapshot).reference_replay_equivalent(book);
    books.record_reference_ws_mutation(
        &request.asset_id,
        ReferenceTransition {
            replay_actions: vec![Action::CompleteWsSession],
            mutation_started_at_ms: _mutation_started_at_ms,
            source: ReferenceMutationSource::TargetRefresh,
            disposition: if standalone {
                ReferenceDisposition::VerifiedRoot
            } else {
                ReferenceDisposition::Barrier
            },
            connection_generation: Some(request.connection_generation),
            context: received
                .context
                .clone()
                .map(ReferenceCausalContext::TargetFrameV1),
            before: state_before,
            after: state_after,
            barrier_reason: (!standalone).then(|| "isolated_target_refresh_commit".to_owned()),
        },
    );
    drop(books);
    drop(connection);

    if let Some(publisher) = redis_publisher {
        let _ = publisher.notify_asset(
            &request.asset_id,
            if succeeded {
                RedisPublishChange::BookChanged
            } else {
                RedisPublishChange::StateChanged
            },
        );
    }
    if succeeded {
        metrics.increment(request.cause.kind().succeeded_counter());
        tracing::warn!(
            component = "target_refresh",
            source = "clob_market_isolated",
            event_type = "target_refresh_succeeded",
            asset_id = %request.asset_id,
            market = %request.market,
            connection_generation = request.connection_generation,
            cause = ?request.cause.kind(),
            cause_detail = ?request.cause,
            floor_timestamp = request.floor.timestamp(),
            snapshot_timestamp = %snapshot.timestamp,
            "isolated target snapshot restored one verified book without changing the main WS generation"
        );
        CommitOutcome::Succeeded
    } else {
        record_stale(metrics, request, "snapshot_failed_existing_verification");
        CommitOutcome::Stale
    }
}

fn timestamp_covers(candidate: &str, floor: &str) -> bool {
    matches!(
        compare_timestamps(candidate, floor),
        Some(Ordering::Equal | Ordering::Greater)
    )
}

fn record_delivery_failed(metrics: &MetricsHandle, request: &TargetRefreshRequest, detail: &str) {
    metrics.increment(request.cause.kind().delivery_failed_counter());
    tracing::error!(
        component = "target_refresh",
        source = "clob_market_isolated",
        event_type = "target_refresh_delivery_failed",
        asset_id = %request.asset_id,
        market = %request.market,
        connection_generation = request.connection_generation,
        cause = ?request.cause.kind(),
        cause_detail = ?request.cause,
        floor_timestamp = request.floor.timestamp(),
        detail,
        "isolated target snapshot failed; delayed REST recovery remains authoritative"
    );
}

fn record_stale(metrics: &MetricsHandle, request: &TargetRefreshRequest, detail: &str) {
    metrics.increment(request.cause.kind().stale_counter());
    tracing::warn!(
        component = "target_refresh",
        source = "clob_market_isolated",
        event_type = "target_refresh_stale",
        asset_id = %request.asset_id,
        market = %request.market,
        connection_generation = request.connection_generation,
        cause = ?request.cause.kind(),
        cause_detail = ?request.cause,
        floor_timestamp = request.floor.timestamp(),
        detail,
        "isolated target snapshot token or response was stale; book remains fail closed"
    );
}
