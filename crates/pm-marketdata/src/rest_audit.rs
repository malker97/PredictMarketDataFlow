//! Low-rate REST comparison that proves divergence without entering the WS hot path.

use pm_orderbook::recorded::RecordedBookAction as Action;
use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use pm_core::types::recording::{RecordingKind, RecordingLine};
use pm_core::types::rest::OrderBookResponse;
use pm_core::types::Price;
use pm_orderbook::{compare_timestamps, generate_orderbook_summary_hash, OrderBook};
use thiserror::Error;
use tokio::sync::{mpsc, watch};
use tokio::time::{interval, Instant, MissedTickBehavior};

use crate::metrics::{Counter, MetricsHandle, MetricsRegistry};
use crate::redis::{RedisPublishChange, RedisPublisherHandle};
use crate::reference_evidence::{ReferenceBookState, ReferenceMutationSource};
use crate::resync::{RestBookClient, RestBookPayload, RestRequestPacer};
use crate::ws::{
    ConnectionSession, RecordingHook, ResyncRequest, ResyncTrigger, SharedBookSet,
    SharedConnectionState, TargetRefreshCause, TargetRefreshFloor, TargetRefreshRequest,
};

/// Default delay between globally round-robin audit selections.
pub const DEFAULT_REST_AUDIT_INTERVAL: Duration = Duration::from_secs(1);
/// Minimum separation between two samples used to prove one persistent reference.
pub const DEFAULT_REST_AUDIT_CONFIRMATION_INTERVAL: Duration = Duration::from_secs(5);

/// Timing bounds for one single-threaded periodic REST auditor.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RestAuditConfig {
    /// Delay between asset selections; at most one REST request starts per tick.
    pub interval: Duration,
    /// Minimum age of an identical first sample before it can confirm persistence.
    pub confirmation_interval: Duration,
}

impl Default for RestAuditConfig {
    fn default() -> Self {
        Self {
            interval: DEFAULT_REST_AUDIT_INTERVAL,
            confirmation_interval: DEFAULT_REST_AUDIT_CONFIRMATION_INTERVAL,
        }
    }
}

impl RestAuditConfig {
    fn validate(self) -> Result<Self, RestAuditConfigError> {
        if self.interval.is_zero() {
            return Err(RestAuditConfigError::ZeroInterval);
        }
        if self.confirmation_interval.is_zero() {
            return Err(RestAuditConfigError::ZeroConfirmationInterval);
        }
        Ok(self)
    }
}

/// Invalid audit settings that would spin or remove persistence proof.
#[derive(Clone, Copy, Debug, Error, PartialEq, Eq)]
pub enum RestAuditConfigError {
    /// A zero selection interval would spin and exceed the intended REST budget.
    #[error("REST audit interval must be greater than zero")]
    ZeroInterval,
    /// A zero confirmation interval would let one instant form both samples.
    #[error("REST audit confirmation interval must be greater than zero")]
    ZeroConfirmationInterval,
}

/// Lifetime evidence returned when the audit task shuts down.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RestAuditReport {
    /// Synced assets selected for an audit request.
    pub checked: u64,
    /// First samples exactly matching the mirror.
    pub exact: u64,
    /// REST hashes proved to be earlier states in the current WS hash chain.
    pub reference_stale: u64,
    /// Older, transient, or first-of-two observations.
    pub inconclusive: u64,
    /// Two spaced samples proving a persistent mismatch.
    pub persistent_mismatch: u64,
    /// Persistent mismatches successfully queued for controlled recovery.
    pub repair_requested: u64,
    /// Candidates invalidated by a live-book or connection-session change.
    pub obsolete: u64,
    /// REST, semantic, recorder, or channel failures.
    pub failures: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct AuditCapture {
    asset_id: String,
    market: String,
    local_timestamp: String,
    local_hash: String,
    session: ConnectionSession,
    book: OrderBook,
}

#[derive(Clone, Debug)]
struct AuditCandidate {
    capture: AuditCapture,
    reference: OrderBookResponse,
    first_seen: Instant,
}

/// Recovery commands emitted only after an audit mismatch passes persistence and CAS checks.
#[derive(Clone, Debug)]
pub struct RestAuditRecoveryChannels {
    resync_sender: mpsc::UnboundedSender<ResyncRequest>,
    target_refresh_sender: mpsc::Sender<TargetRefreshRequest>,
}

impl RestAuditRecoveryChannels {
    /// Bundles the daemon's controlled REST resync and WS command channels.
    #[must_use]
    pub fn new(
        resync_sender: mpsc::UnboundedSender<ResyncRequest>,
        target_refresh_sender: mpsc::Sender<TargetRefreshRequest>,
    ) -> Self {
        Self {
            resync_sender,
            target_refresh_sender,
        }
    }
}

/// Single-task, round-robin REST auditor for the current catalog's Synced assets.
pub struct RestAuditWorker<C, R> {
    client: Arc<C>,
    books: SharedBookSet,
    connection_state: SharedConnectionState,
    resync_sender: mpsc::UnboundedSender<ResyncRequest>,
    target_refresh_sender: mpsc::Sender<TargetRefreshRequest>,
    recording: R,
    pacer: Arc<RestRequestPacer>,
    config: RestAuditConfig,
    metrics: MetricsHandle,
    redis_publisher: Option<RedisPublisherHandle>,
    candidates: BTreeMap<String, AuditCandidate>,
    cursor: usize,
}

impl<C, R> RestAuditWorker<C, R>
where
    C: RestBookClient,
    R: RecordingHook + Clone,
{
    /// Creates an auditor without making a REST request or touching book state.
    pub fn new(
        client: C,
        books: SharedBookSet,
        connection_state: SharedConnectionState,
        recovery: RestAuditRecoveryChannels,
        recording: R,
        pacer: Arc<RestRequestPacer>,
        config: RestAuditConfig,
    ) -> Result<Self, RestAuditConfigError> {
        Ok(Self {
            client: Arc::new(client),
            books,
            connection_state,
            resync_sender: recovery.resync_sender,
            target_refresh_sender: recovery.target_refresh_sender,
            recording,
            pacer,
            config: config.validate()?,
            metrics: MetricsRegistry::default().handle(),
            redis_publisher: None,
            candidates: BTreeMap::new(),
            cursor: 0,
        })
    }

    /// Wires audit counters into the process-wide metrics registry.
    #[must_use]
    pub fn with_metrics(mut self, metrics: MetricsHandle) -> Self {
        self.metrics = metrics;
        self
    }

    /// Installs the non-blocking materialized-view state-change hook.
    #[must_use]
    pub fn with_redis_publisher(mut self, publisher: RedisPublisherHandle) -> Self {
        self.redis_publisher = Some(publisher);
        self
    }

    /// Audits until shutdown is requested, starting no more than one REST call per interval tick.
    pub async fn run(mut self, mut shutdown: watch::Receiver<bool>) -> RestAuditReport {
        let mut report = RestAuditReport::default();
        if *shutdown.borrow() {
            return report;
        }
        let mut ticker = interval(self.config.interval);
        ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                _ = ticker.tick() => {
                    self.prune_candidates();
                    let Some(capture) = self.next_capture() else {
                        self.candidates.clear();
                        continue;
                    };
                    tokio::select! {
                        () = self.audit_capture(capture, &mut report) => {}
                        changed = shutdown.changed() => {
                            if changed.is_err() || *shutdown.borrow() {
                                return report;
                            }
                        }
                    }
                }
                changed = shutdown.changed() => {
                    if changed.is_err() || *shutdown.borrow() {
                        return report;
                    }
                }
            }
        }
    }

    fn prune_candidates(&mut self) {
        let current = self
            .books
            .read()
            .asset_ids()
            .into_iter()
            .collect::<BTreeSet<_>>();
        self.candidates
            .retain(|asset_id, _| current.contains(asset_id));
    }

    fn next_capture(&mut self) -> Option<AuditCapture> {
        let connection = self.connection_state.read();
        if !connection.permits_recovery() {
            return None;
        }
        let books = self.books.read();
        let synced = books
            .iter()
            .filter_map(|(asset_id, book)| book.verified_view().ok().map(|_| asset_id))
            .collect::<Vec<_>>();
        if synced.is_empty() {
            return None;
        }
        let index = self.cursor % synced.len();
        self.cursor = self.cursor.wrapping_add(1);
        let book = books.get(synced[index])?.clone();
        let view = book.verified_view().ok()?;
        Some(AuditCapture {
            asset_id: book.asset_id().to_owned(),
            market: book.market().to_owned(),
            local_timestamp: book.timestamp()?.to_owned(),
            local_hash: view.last_verified_hash().to_owned(),
            session: *connection,
            book,
        })
    }

    async fn audit_capture(&mut self, capture: AuditCapture, report: &mut RestAuditReport) {
        report.checked = report.checked.saturating_add(1);
        self.metrics.increment(Counter::RestAuditChecked);
        self.pacer.acquire().await;
        // Fence the full request/response/decision interval. A publisher cannot certify an old
        // view while a REST authority observation that may create a barrier is in flight.
        let _ingress = self.recording.begin_ingress();
        let payload = match self.client.get_book(&capture.asset_id).await {
            Ok(payload) => payload,
            Err(error) => {
                self.record_failure(report);
                tracing::warn!(
                    component = "rest_audit",
                    source = "clob_rest",
                    event_type = "request_failed",
                    asset_id = %capture.asset_id,
                    market = %capture.market,
                    error = %error,
                    "periodic REST book audit failed"
                );
                return;
            }
        };
        self.record_payload(&capture, &payload, report);
        let reference = match trusted_reference(&capture, payload.snapshot) {
            Ok(reference) => reference,
            Err(error) => {
                self.record_failure(report);
                tracing::warn!(
                    component = "rest_audit",
                    source = "clob_rest",
                    event_type = "reference_untrusted",
                    asset_id = %capture.asset_id,
                    market = %capture.market,
                    error,
                    "REST audit reference failed closed"
                );
                return;
            }
        };
        if !self.capture_is_current(&capture) {
            self.candidates.remove(&capture.asset_id);
            self.record_obsolete(
                report,
                &capture,
                "book_or_connection_changed_during_request",
            );
            return;
        }

        let ordering = compare_timestamps(&reference.timestamp, &capture.local_timestamp)
            .expect("trusted_reference rejects incomparable timestamps");
        if ordering == Ordering::Less {
            self.candidates.remove(&capture.asset_id);
            self.record_inconclusive(report);
            tracing::info!(
                component = "rest_audit",
                source = "clob_rest",
                event_type = "reference_older",
                asset_id = %capture.asset_id,
                local_timestamp = %capture.local_timestamp,
                rest_timestamp = %reference.timestamp,
                "older REST reference cannot roll back the mirror"
            );
            return;
        }

        if ordering == Ordering::Equal && reference.hash == capture.local_hash {
            self.candidates.remove(&capture.asset_id);
            report.exact = report.exact.saturating_add(1);
            self.metrics.increment(Counter::RestAuditExact);
            return;
        }

        if ordering == Ordering::Equal
            && capture.book.rest_hash_is_prior_verified_ws_state(
                &reference.timestamp,
                &reference.hash,
                &capture.local_hash,
            )
        {
            self.candidates.remove(&capture.asset_id);
            report.reference_stale = report.reference_stale.saturating_add(1);
            self.metrics.increment(Counter::RestAuditReferenceStale);
            tracing::warn!(
                component = "rest_audit",
                source = "clob_rest",
                event_type = "rest_prefix_stale",
                asset_id = %capture.asset_id,
                market = %capture.market,
                timestamp = %capture.local_timestamp,
                current_hash = %capture.local_hash,
                prior_rest_hash = %reference.hash,
                "REST returned a prior verified state from the current WS hash chain"
            );
            return;
        }

        let now = Instant::now();
        let confirmed = self
            .candidates
            .get(&capture.asset_id)
            .is_some_and(|candidate| {
                candidate.capture == capture
                    && candidate.reference == reference
                    && now.duration_since(candidate.first_seen) >= self.config.confirmation_interval
            });
        if !confirmed {
            if self
                .candidates
                .get(&capture.asset_id)
                .is_some_and(|candidate| {
                    candidate.capture == capture && candidate.reference == reference
                })
            {
                self.record_inconclusive(report);
                return;
            }
            if self
                .candidates
                .get(&capture.asset_id)
                .is_some_and(|candidate| candidate.capture != capture)
            {
                report.obsolete = report.obsolete.saturating_add(1);
                self.metrics.increment(Counter::RestAuditObsolete);
            }
            self.candidates.insert(
                capture.asset_id.clone(),
                AuditCandidate {
                    capture,
                    reference,
                    first_seen: now,
                },
            );
            self.record_inconclusive(report);
            return;
        }

        self.candidates.remove(&capture.asset_id);
        report.persistent_mismatch = report.persistent_mismatch.saturating_add(1);
        self.metrics.increment(Counter::RestAuditPersistentMismatch);
        self.commit_mismatch(capture, reference, ordering, report);
    }

    fn commit_mismatch(
        &mut self,
        capture: AuditCapture,
        reference: OrderBookResponse,
        ordering: Ordering,
        report: &mut RestAuditReport,
    ) {
        let connection = self.connection_state.read();
        if !connection.permits_recovery() || *connection != capture.session {
            self.record_obsolete(report, &capture, "connection_generation_changed");
            return;
        }
        let mut books = self.books.write();
        let _mutation_started_at_ms = crate::reference_evidence::mutation_started_at_ms();
        let (recovery_token, state_before, state_after) = {
            let Some(book) = books.get_mut(&capture.asset_id) else {
                self.record_obsolete(report, &capture, "asset_removed");
                return;
            };
            let state_before = ReferenceBookState::capture(book);
            if book != &capture.book
                || !book.mark_persistent_rest_mismatch(
                    &capture.local_timestamp,
                    &capture.local_hash,
                    reference.timestamp.clone(),
                    reference.hash.clone(),
                )
            {
                self.record_obsolete(report, &capture, "book_changed");
                return;
            }
            (
                book.recovery_token(),
                state_before,
                ReferenceBookState::capture(book),
            )
        };
        books.record_reference_barrier_actions(
            &capture.asset_id,
            ReferenceMutationSource::RestAuditRecovery,
            state_before,
            state_after,
            "persistent_rest_mismatch",
            _mutation_started_at_ms,
            vec![Action::MarkDirtyPreservingFloor {
                reason: pm_orderbook::DirtyReason::PersistentRestMismatch {
                    local_timestamp: capture.local_timestamp.clone(),
                    local_hash: capture.local_hash.clone(),
                    rest_timestamp: reference.timestamp.clone(),
                    rest_hash: reference.hash.clone(),
                },
            }],
        );
        drop(books);
        drop(connection);

        if let Some(publisher) = &self.redis_publisher {
            let _ = publisher.notify_asset(&capture.asset_id, RedisPublishChange::StateChanged);
        }
        let request = ResyncRequest {
            asset_id: capture.asset_id.clone(),
            market: capture.market.clone(),
            trigger: ResyncTrigger::PersistentRestAudit {
                local_timestamp: capture.local_timestamp.clone(),
                local_hash: capture.local_hash.clone(),
                rest_timestamp: reference.timestamp.clone(),
                rest_hash: reference.hash.clone(),
            },
            connection_generation: capture.session.generation,
            recovery_token,
        };
        let target_refresh_required = ordering == Ordering::Equal;
        let target_refresh_requested = if target_refresh_required {
            let target_refresh = TargetRefreshRequest {
                asset_id: capture.asset_id.clone(),
                market: capture.market.clone(),
                connection_generation: capture.session.generation,
                cause: TargetRefreshCause::PersistentRestMismatch {
                    local_timestamp: capture.local_timestamp.clone(),
                    local_hash: capture.local_hash.clone(),
                    rest_timestamp: reference.timestamp.clone(),
                    rest_hash: reference.hash.clone(),
                },
                floor: TargetRefreshFloor::VerifiedRoot {
                    timestamp: capture.local_timestamp.clone(),
                    hash: capture.local_hash.clone(),
                },
                recovery_token,
            };
            match self.target_refresh_sender.try_send(target_refresh) {
                Ok(()) => {
                    self.metrics
                        .increment(Counter::RestAuditTargetRefreshRequested);
                    true
                }
                Err(error) => {
                    self.record_failure(report);
                    self.metrics
                        .increment(Counter::RestAuditTargetRefreshDeliveryFailed);
                    tracing::error!(
                        component = "rest_audit",
                        source = "clob_rest",
                        event_type = "target_refresh_delivery_failed",
                        asset_id = %capture.asset_id,
                        market = %capture.market,
                        error = %error,
                        "unknown same-timestamp conflict could not request a target fresh dump"
                    );
                    false
                }
            }
        } else {
            false
        };
        let resync_requested = if self.resync_sender.send(request).is_err() {
            self.record_failure(report);
            tracing::error!(
                component = "rest_audit",
                source = "clob_rest",
                event_type = "resync_delivery_failed",
                asset_id = %capture.asset_id,
                market = %capture.market,
                "persistent REST mismatch was dirtied but recovery queue is closed"
            );
            false
        } else {
            true
        };

        if resync_requested && (!target_refresh_required || target_refresh_requested) {
            report.repair_requested = report.repair_requested.saturating_add(1);
            self.metrics.increment(Counter::RestAuditRepairRequested);
        }
        tracing::warn!(
            component = "rest_audit",
            source = "clob_rest",
            event_type = if ordering == Ordering::Greater {
                "newer_reference_repair_requested"
            } else {
                "same_timestamp_target_refresh_requested"
            },
            asset_id = %capture.asset_id,
            market = %capture.market,
            local_timestamp = %capture.local_timestamp,
            local_hash = %capture.local_hash,
            rest_timestamp = %reference.timestamp,
            rest_hash = %reference.hash,
            connection_generation = capture.session.generation,
            resync_requested,
            target_refresh_requested,
            "persistent REST mismatch failed closed and attempted controlled recovery delivery"
        );
    }

    fn capture_is_current(&self, capture: &AuditCapture) -> bool {
        let connection = self.connection_state.read();
        if !connection.permits_recovery() || *connection != capture.session {
            return false;
        }
        let books = self.books.read();
        books.get(&capture.asset_id) == Some(&capture.book)
    }

    fn record_payload(
        &mut self,
        capture: &AuditCapture,
        payload: &RestBookPayload,
        report: &mut RestAuditReport,
    ) {
        let line = RecordingLine::new(
            receive_timestamp_us(),
            RecordingKind::RestBook,
            payload.raw.clone(),
        );
        if let Err(error) = self.recording.try_record(line) {
            self.metrics.record_recording_error(error);
            self.record_failure(report);
            self.books.write().record_reference_barriers_for_all(
                ReferenceMutationSource::RestAuditRecovery,
                "rest_audit_recording_gap",
            );
            if let Some(publisher) = &self.redis_publisher {
                let _ = publisher.request_full_resync();
            }
            tracing::warn!(
                component = "recorder",
                source = "rest_audit",
                event_type = "recording_hook_failure",
                asset_id = %capture.asset_id,
                market = %capture.market,
                error = %error,
                "REST audit response could not be recorded"
            );
        }
    }

    fn record_inconclusive(&self, report: &mut RestAuditReport) {
        report.inconclusive = report.inconclusive.saturating_add(1);
        self.metrics.increment(Counter::RestAuditInconclusive);
    }

    fn record_obsolete(&self, report: &mut RestAuditReport, capture: &AuditCapture, reason: &str) {
        report.obsolete = report.obsolete.saturating_add(1);
        self.metrics.increment(Counter::RestAuditObsolete);
        tracing::info!(
            component = "rest_audit",
            source = "clob_rest",
            event_type = "candidate_obsolete",
            asset_id = %capture.asset_id,
            market = %capture.market,
            reason,
            "audit candidate changed before its fail-closed commit"
        );
    }

    fn record_failure(&self, report: &mut RestAuditReport) {
        report.failures = report.failures.saturating_add(1);
        self.metrics.increment(Counter::RestAuditFailures);
    }
}

fn trusted_reference(
    capture: &AuditCapture,
    reference: OrderBookResponse,
) -> Result<OrderBookResponse, String> {
    if reference.asset_id != capture.asset_id || reference.market != capture.market {
        return Err(format!(
            "mapping mismatch: expected asset={} market={}, got asset={} market={}",
            capture.asset_id, capture.market, reference.asset_id, reference.market
        ));
    }
    if reference.hash.is_empty() {
        return Err("reported hash is empty".to_owned());
    }
    let calculated = generate_orderbook_summary_hash(&reference)
        .map_err(|error| format!("hash calculation failed: {error}"))?;
    if calculated != reference.hash {
        return Err(format!(
            "reported hash {} did not match calculated hash {calculated}",
            reference.hash
        ));
    }
    if compare_timestamps(&reference.timestamp, &capture.local_timestamp).is_none() {
        return Err(format!(
            "timestamps are incomparable: local={} rest={}",
            capture.local_timestamp, reference.timestamp
        ));
    }
    if has_duplicate_prices(&reference.bids) || has_duplicate_prices(&reference.asks) {
        return Err("reference contains duplicate numeric price levels".to_owned());
    }
    Ok(reference)
}

fn has_duplicate_prices(levels: &[pm_core::types::BookLevel]) -> bool {
    let mut prices = BTreeSet::<Price>::new();
    levels.iter().any(|level| !prices.insert(level.price))
}

fn receive_timestamp_us() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_micros()
        .try_into()
        .unwrap_or(u64::MAX)
}
