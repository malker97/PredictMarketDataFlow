//! Unified lock-free counters, bounded latency windows, health mapping, and JSON snapshots.
//!
//! Producers receive a cloneable [`MetricsHandle`]. Counter updates and latency writes use only
//! atomics; snapshot sorting and JSON serialization are deliberately confined to the read side.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use pm_orderbook::{OrderBookCounters, SyncState};
use serde::Serialize;
use thiserror::Error;
use tokio::sync::watch;
use tokio::time::{interval, MissedTickBehavior};

use crate::discovery::DiscoveryHealth;
use crate::redis::{
    HealthComponent, PublisherCounters, RedisEnqueueResult, RedisPublisherHandle,
    RedisPublisherMetrics, RedisRuntimeHealth,
};
use crate::resync::ResyncAssetOutcome;
use crate::ws::{
    BookSet, ConnectionHealth, LatencyObservation, LatencyObserver, ProtocolCounters,
    RecordingHookError,
};

/// JSON schema version for [`MetricsSnapshot`].
pub const METRICS_SNAPSHOT_SCHEMA_VERSION: u8 = 1;

/// Four latency segments required by T2.5.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum LatencyStage {
    /// Exchange event timestamp to local socket receipt.
    ExchangeToReceive,
    /// Local socket receipt to completed JSON decode.
    ReceiveToDecode,
    /// Completed decode to completed order-book application.
    DecodeToApply,
    /// Completed application to non-blocking publication-intent enqueue.
    ApplyToPublishIntent,
}

impl LatencyStage {
    const fn index(self) -> usize {
        match self {
            Self::ExchangeToReceive => 0,
            Self::ReceiveToDecode => 1,
            Self::DecodeToApply => 2,
            Self::ApplyToPublishIntent => 3,
        }
    }

    /// Stable tracing and JSON spelling.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ExchangeToReceive => "exchange_to_receive",
            Self::ReceiveToDecode => "receive_to_decode",
            Self::DecodeToApply => "decode_to_apply",
            Self::ApplyToPublishIntent => "apply_to_publish_intent",
        }
    }
}

/// Optional per-stage SLO thresholds.
///
/// A `None` threshold disables warnings for that stage. Exceeding a threshold records a breach
/// and emits a WARN; it has no connection-control return value.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SloThresholds {
    /// Exchange event timestamp to local receive threshold.
    pub exchange_to_receive: Option<Duration>,
    /// Receive to decode threshold.
    pub receive_to_decode: Option<Duration>,
    /// Decode to apply threshold.
    pub decode_to_apply: Option<Duration>,
    /// Apply to publication-intent threshold.
    pub apply_to_publish_intent: Option<Duration>,
}

impl SloThresholds {
    fn for_stage(self, stage: LatencyStage) -> Option<u64> {
        let duration = match stage {
            LatencyStage::ExchangeToReceive => self.exchange_to_receive,
            LatencyStage::ReceiveToDecode => self.receive_to_decode,
            LatencyStage::DecodeToApply => self.decode_to_apply,
            LatencyStage::ApplyToPublishIntent => self.apply_to_publish_intent,
        }?;
        Some(duration.as_micros().try_into().unwrap_or(u64::MAX))
    }
}

/// Unified metrics settings.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MetricsConfig {
    /// Logical source used by structured metric logs.
    pub source: String,
    /// Number of most recent samples retained independently for each latency stage.
    pub latency_window_capacity: usize,
    /// Per-stage warning thresholds.
    pub slo_thresholds: SloThresholds,
    /// Period used by [`run_periodic_metrics_summary`].
    pub summary_interval: Duration,
}

impl Default for MetricsConfig {
    fn default() -> Self {
        Self {
            source: "pm-marketdata".to_owned(),
            latency_window_capacity: 1_024,
            slo_thresholds: SloThresholds::default(),
            summary_interval: Duration::from_secs(30),
        }
    }
}

/// Invalid unified metrics configuration.
#[derive(Clone, Copy, Debug, Error, PartialEq, Eq)]
pub enum MetricsConfigError {
    /// A ring must retain at least one sample.
    #[error("metrics latency_window_capacity must be greater than zero")]
    EmptyLatencyWindow,
    /// A zero interval would spin.
    #[error("metrics summary_interval must be greater than zero")]
    ZeroSummaryInterval,
}

#[repr(usize)]
#[derive(Clone, Copy, Debug)]
pub(crate) enum Counter {
    DiscoveryRefreshAttempts,
    DiscoveryRefreshSucceeded,
    DiscoveryRefreshFailed,
    WsJsonFrames,
    WsEventsSeen,
    WsBookEvents,
    WsPriceChangeEvents,
    WsTickSizeChangeEvents,
    WsBestBidAskIgnored,
    WsLastTradePriceEvents,
    WsNewMarketIgnored,
    WsMarketResolvedEvents,
    WsUnknownEvents,
    WsParseFailures,
    WsMappingMisses,
    WsMappingMismatches,
    WsAppliedBookUpdates,
    WsRejectedBookUpdates,
    WsUnverifiedBookUpdates,
    WsDisconnects,
    WsSubscriptionSuccesses,
    WsSubscriptionUpdates,
    WsControlMessages,
    WsLatencyObservations,
    WsRecordingFailures,
    WsBinaryFrames,
    WsUnsupportedTransportMessages,
    WsResyncDeliveryFailures,
    OrderbookHashVerificationsSucceeded,
    OrderbookHashVerificationsFailed,
    OrderbookRejectedEvents,
    OrderbookUnverifiedEvents,
    OrderbookPendingBatchEvents,
    OrderbookPendingBatchFlushes,
    RecorderQueueFull,
    RecorderWriterClosed,
    ResyncRequestsReceived,
    ResyncRequestsDeduplicated,
    ResyncRequestsCoalescedNewer,
    ResyncRequestsStale,
    ResyncRoundsSuperseded,
    ResyncRestAttempts,
    ResyncRestFailures,
    ResyncVerificationFailures,
    ResyncRecordingFailures,
    ResyncRequeuedAfterExhaustion,
    ResyncAmbiguousReconnectRequested,
    ResyncAmbiguousReconnectDeliveryFailed,
    ResyncAmbiguousTargetRefreshRequested,
    ResyncAmbiguousTargetRefreshDeliveryFailed,
    ResyncAmbiguousTargetRefreshSucceeded,
    ResyncAmbiguousTargetRefreshStale,
    ResyncReplayHashReconnectRequested,
    ResyncReplayHashReconnectDeliveryFailed,
    ResyncReplayHashTargetRefreshRequested,
    ResyncReplayHashTargetRefreshDeliveryFailed,
    ResyncReplayHashTargetRefreshSucceeded,
    ResyncReplayHashTargetRefreshStale,
    RestAuditTargetRefreshRequested,
    RestAuditTargetRefreshDeliveryFailed,
    RestAuditTargetRefreshSucceeded,
    RestAuditTargetRefreshStale,
    ResyncRollbackTargetRefreshRequested,
    ResyncRollbackTargetRefreshDeliveryFailed,
    ResyncRollbackTargetRefreshSucceeded,
    ResyncRollbackTargetRefreshStale,
    ResyncOutcomeSynced,
    ResyncOutcomeAlreadySynced,
    ResyncOutcomeMissingAsset,
    ResyncOutcomeStaleRequest,
    ResyncOutcomeExhausted,
    RestAuditChecked,
    RestAuditExact,
    RestAuditReferenceStale,
    RestAuditInconclusive,
    RestAuditPersistentMismatch,
    RestAuditRepairRequested,
    RestAuditObsolete,
    RestAuditFailures,
    ExchangeTimestampMissing,
    ExchangeClockSkewSamples,
}

const COUNTER_COUNT: usize = Counter::ExchangeClockSkewSamples as usize + 1;

#[derive(Debug)]
struct AtomicCounters {
    values: [AtomicU64; COUNTER_COUNT],
}

impl Default for AtomicCounters {
    fn default() -> Self {
        Self {
            values: std::array::from_fn(|_| AtomicU64::new(0)),
        }
    }
}

impl AtomicCounters {
    fn increment(&self, counter: Counter) -> u64 {
        self.values[counter as usize]
            .fetch_add(1, Ordering::Relaxed)
            .saturating_add(1)
    }

    fn add(&self, counter: Counter, value: u64) {
        self.values[counter as usize].fetch_add(value, Ordering::Relaxed);
    }

    fn load(&self, counter: Counter) -> u64 {
        self.values[counter as usize].load(Ordering::Relaxed)
    }
}

/// Fixed-size, lock-free ring used independently by each latency stage.
#[derive(Debug)]
struct AtomicLatencyRing {
    slots: Box<[AtomicU64]>,
    cursor: AtomicU64,
}

impl AtomicLatencyRing {
    fn new(capacity: usize) -> Self {
        Self {
            slots: (0..capacity)
                .map(|_| AtomicU64::new(0))
                .collect::<Vec<_>>()
                .into_boxed_slice(),
            cursor: AtomicU64::new(0),
        }
    }

    fn record(&self, sample_us: u64) {
        let ticket = self.cursor.fetch_add(1, Ordering::Relaxed);
        let index = usize::try_from(ticket % self.slots.len() as u64).unwrap_or(0);
        self.slots[index].store(sample_us.saturating_add(1), Ordering::Release);
    }

    fn snapshot(&self, threshold_us: Option<u64>, slo_breaches: u64) -> LatencyHistogramSnapshot {
        let samples_seen = self.cursor.load(Ordering::Acquire);
        let mut samples = self
            .slots
            .iter()
            .map(|slot| slot.load(Ordering::Acquire))
            .filter(|sample| *sample != 0)
            .map(|sample| sample.saturating_sub(1))
            .collect::<Vec<_>>();
        samples.sort_unstable();
        LatencyHistogramSnapshot {
            samples_seen,
            window_samples: samples.len() as u64,
            p50_us: percentile(&samples, 50),
            p95_us: percentile(&samples, 95),
            p99_us: percentile(&samples, 99),
            slo_threshold_us: threshold_us,
            slo_breaches,
        }
    }
}

fn percentile(samples: &[u64], percentile: usize) -> Option<u64> {
    if samples.is_empty() {
        return None;
    }
    let rank = percentile.saturating_mul(samples.len()).saturating_add(99) / 100;
    Some(samples[rank.saturating_sub(1).min(samples.len() - 1)])
}

#[derive(Debug)]
struct StageMetrics {
    ring: AtomicLatencyRing,
    slo_breaches: AtomicU64,
}

impl StageMetrics {
    fn new(capacity: usize) -> Self {
        Self {
            ring: AtomicLatencyRing::new(capacity),
            slo_breaches: AtomicU64::new(0),
        }
    }
}

#[derive(Debug)]
struct MetricsInner {
    config: MetricsConfig,
    counters: AtomicCounters,
    latency: [StageMetrics; 4],
    redis: Arc<PublisherCounters>,
}

/// Read-side owner of the unified metrics state.
#[derive(Clone, Debug)]
pub struct MetricsRegistry {
    inner: Arc<MetricsInner>,
}

impl Default for MetricsRegistry {
    fn default() -> Self {
        Self::new(MetricsConfig::default()).expect("default metrics config is valid")
    }
}

impl MetricsRegistry {
    /// Creates a registry. No worker or logging task is spawned implicitly.
    pub fn new(config: MetricsConfig) -> Result<Self, MetricsConfigError> {
        if config.latency_window_capacity == 0 {
            return Err(MetricsConfigError::EmptyLatencyWindow);
        }
        if config.summary_interval.is_zero() {
            return Err(MetricsConfigError::ZeroSummaryInterval);
        }
        Ok(Self {
            inner: Arc::new(MetricsInner {
                latency: std::array::from_fn(|_| StageMetrics::new(config.latency_window_capacity)),
                config,
                counters: AtomicCounters::default(),
                redis: Arc::new(PublisherCounters::default()),
            }),
        })
    }

    /// Returns a cloneable write-only producer handle.
    #[must_use]
    pub fn handle(&self) -> MetricsHandle {
        MetricsHandle {
            inner: Arc::clone(&self.inner),
        }
    }

    /// Creates a weakly consistent, lock-free point-in-time snapshot.
    ///
    /// Concurrent writers may make adjacent counters differ by one event, but every individual
    /// atomic value and latency sample is valid.
    #[must_use]
    pub fn snapshot(&self) -> MetricsSnapshot {
        self.snapshot_inner(None)
    }

    /// Adds an already-computed runtime health view to the exported snapshot.
    #[must_use]
    pub fn snapshot_with_health(&self, health: RuntimeHealthSnapshot) -> MetricsSnapshot {
        self.snapshot_inner(Some(health))
    }

    fn snapshot_inner(&self, health: Option<RuntimeHealthSnapshot>) -> MetricsSnapshot {
        let counters = &self.inner.counters;
        MetricsSnapshot {
            schema_version: METRICS_SNAPSHOT_SCHEMA_VERSION,
            generated_at_ms: unix_time_ms(),
            discovery: DiscoveryMetrics {
                refresh_attempts: counters.load(Counter::DiscoveryRefreshAttempts),
                refresh_succeeded: counters.load(Counter::DiscoveryRefreshSucceeded),
                refresh_failed: counters.load(Counter::DiscoveryRefreshFailed),
            },
            websocket: protocol_snapshot(counters),
            orderbook: OrderBookMetrics {
                hash_verifications_succeeded: counters
                    .load(Counter::OrderbookHashVerificationsSucceeded),
                hash_verifications_failed: counters.load(Counter::OrderbookHashVerificationsFailed),
                rejected_events: counters.load(Counter::OrderbookRejectedEvents),
                unverified_events: counters.load(Counter::OrderbookUnverifiedEvents),
                pending_batch_events: counters.load(Counter::OrderbookPendingBatchEvents),
                pending_batch_flushes: counters.load(Counter::OrderbookPendingBatchFlushes),
            },
            recorder: RecorderMetrics {
                queue_full: counters.load(Counter::RecorderQueueFull),
                writer_closed: counters.load(Counter::RecorderWriterClosed),
            },
            resync: ResyncMetrics {
                requests_received: counters.load(Counter::ResyncRequestsReceived),
                requests_deduplicated: counters.load(Counter::ResyncRequestsDeduplicated),
                requests_coalesced_newer: counters.load(Counter::ResyncRequestsCoalescedNewer),
                requests_stale: counters.load(Counter::ResyncRequestsStale),
                rounds_superseded: counters.load(Counter::ResyncRoundsSuperseded),
                rest_attempts: counters.load(Counter::ResyncRestAttempts),
                rest_failures: counters.load(Counter::ResyncRestFailures),
                verification_failures: counters.load(Counter::ResyncVerificationFailures),
                recording_failures: counters.load(Counter::ResyncRecordingFailures),
                resync_requeued_after_exhaustion: counters
                    .load(Counter::ResyncRequeuedAfterExhaustion),
                ambiguous_reconnect_requested: counters
                    .load(Counter::ResyncAmbiguousReconnectRequested),
                ambiguous_reconnect_delivery_failed: counters
                    .load(Counter::ResyncAmbiguousReconnectDeliveryFailed),
                replay_hash_reconnect_requested: counters
                    .load(Counter::ResyncReplayHashReconnectRequested),
                replay_hash_reconnect_delivery_failed: counters
                    .load(Counter::ResyncReplayHashReconnectDeliveryFailed),
                target_refresh: TargetRefreshMetrics {
                    ambiguous_resync_cutoff: TargetRefreshCauseMetrics {
                        requested: counters.load(Counter::ResyncAmbiguousTargetRefreshRequested),
                        delivery_failed: counters
                            .load(Counter::ResyncAmbiguousTargetRefreshDeliveryFailed),
                        succeeded: counters.load(Counter::ResyncAmbiguousTargetRefreshSucceeded),
                        stale: counters.load(Counter::ResyncAmbiguousTargetRefreshStale),
                    },
                    verified_replay_hash_mismatch: TargetRefreshCauseMetrics {
                        requested: counters.load(Counter::ResyncReplayHashTargetRefreshRequested),
                        delivery_failed: counters
                            .load(Counter::ResyncReplayHashTargetRefreshDeliveryFailed),
                        succeeded: counters.load(Counter::ResyncReplayHashTargetRefreshSucceeded),
                        stale: counters.load(Counter::ResyncReplayHashTargetRefreshStale),
                    },
                    persistent_rest_mismatch: TargetRefreshCauseMetrics {
                        requested: counters.load(Counter::RestAuditTargetRefreshRequested),
                        delivery_failed: counters
                            .load(Counter::RestAuditTargetRefreshDeliveryFailed),
                        succeeded: counters.load(Counter::RestAuditTargetRefreshSucceeded),
                        stale: counters.load(Counter::RestAuditTargetRefreshStale),
                    },
                    snapshot_rollback_stall: TargetRefreshCauseMetrics {
                        requested: counters.load(Counter::ResyncRollbackTargetRefreshRequested),
                        delivery_failed: counters
                            .load(Counter::ResyncRollbackTargetRefreshDeliveryFailed),
                        succeeded: counters.load(Counter::ResyncRollbackTargetRefreshSucceeded),
                        stale: counters.load(Counter::ResyncRollbackTargetRefreshStale),
                    },
                },
                outcome_synced: counters.load(Counter::ResyncOutcomeSynced),
                outcome_already_synced: counters.load(Counter::ResyncOutcomeAlreadySynced),
                outcome_missing_asset: counters.load(Counter::ResyncOutcomeMissingAsset),
                outcome_stale_request: counters.load(Counter::ResyncOutcomeStaleRequest),
                outcome_exhausted: counters.load(Counter::ResyncOutcomeExhausted),
            },
            rest_audit: RestAuditMetrics {
                checked: counters.load(Counter::RestAuditChecked),
                exact: counters.load(Counter::RestAuditExact),
                reference_stale: counters.load(Counter::RestAuditReferenceStale),
                inconclusive: counters.load(Counter::RestAuditInconclusive),
                persistent_mismatch: counters.load(Counter::RestAuditPersistentMismatch),
                repair_requested: counters.load(Counter::RestAuditRepairRequested),
                obsolete: counters.load(Counter::RestAuditObsolete),
                failures: counters.load(Counter::RestAuditFailures),
            },
            redis: self.inner.redis.snapshot(),
            latency: LatencyMetricsSnapshot {
                exchange_to_receive: self.latency_snapshot(LatencyStage::ExchangeToReceive),
                receive_to_decode: self.latency_snapshot(LatencyStage::ReceiveToDecode),
                decode_to_apply: self.latency_snapshot(LatencyStage::DecodeToApply),
                apply_to_publish_intent: self.latency_snapshot(LatencyStage::ApplyToPublishIntent),
                exchange_timestamp_missing: counters.load(Counter::ExchangeTimestampMissing),
                exchange_clock_skew_samples: counters.load(Counter::ExchangeClockSkewSamples),
            },
            health,
        }
    }

    fn latency_snapshot(&self, stage: LatencyStage) -> LatencyHistogramSnapshot {
        let metrics = &self.inner.latency[stage.index()];
        metrics.ring.snapshot(
            self.inner.config.slo_thresholds.for_stage(stage),
            metrics.slo_breaches.load(Ordering::Relaxed),
        )
    }
}

/// Cloneable producer used by discovery, WebSocket, resync, and Redis components.
#[derive(Clone, Debug)]
pub struct MetricsHandle {
    inner: Arc<MetricsInner>,
}

impl MetricsHandle {
    pub(crate) fn increment(&self, counter: Counter) -> u64 {
        self.inner.counters.increment(counter)
    }

    pub(crate) fn redis_counters(&self) -> Arc<PublisherCounters> {
        Arc::clone(&self.inner.redis)
    }

    pub(crate) fn record_orderbook_delta(
        &self,
        before: &OrderBookCounters,
        after: &OrderBookCounters,
    ) {
        let counters = &self.inner.counters;
        counters.add(
            Counter::OrderbookHashVerificationsSucceeded,
            after
                .hash_verifications_succeeded
                .saturating_sub(before.hash_verifications_succeeded),
        );
        counters.add(
            Counter::OrderbookHashVerificationsFailed,
            after
                .hash_verifications_failed
                .saturating_sub(before.hash_verifications_failed),
        );
        counters.add(
            Counter::OrderbookRejectedEvents,
            after.rejected_events.saturating_sub(before.rejected_events),
        );
        counters.add(
            Counter::OrderbookUnverifiedEvents,
            after
                .unverified_events
                .saturating_sub(before.unverified_events),
        );
        counters.add(
            Counter::OrderbookPendingBatchEvents,
            after
                .pending_batch_events
                .saturating_sub(before.pending_batch_events),
        );
        counters.add(
            Counter::OrderbookPendingBatchFlushes,
            after
                .pending_batch_flushes
                .saturating_sub(before.pending_batch_flushes),
        );
    }

    pub(crate) fn record_recording_error(&self, error: RecordingHookError) {
        let counter = match error {
            RecordingHookError::QueueFull => Counter::RecorderQueueFull,
            RecordingHookError::WriterClosed => Counter::RecorderWriterClosed,
        };
        self.increment(counter);
    }

    pub(crate) fn record_resync_outcome(&self, outcome: &ResyncAssetOutcome) {
        let counter = match outcome {
            ResyncAssetOutcome::Synced { .. } | ResyncAssetOutcome::PendingHandoff { .. } => {
                Counter::ResyncOutcomeSynced
            }
            ResyncAssetOutcome::AlreadySynced { .. } => Counter::ResyncOutcomeAlreadySynced,
            ResyncAssetOutcome::MissingAsset { .. } => Counter::ResyncOutcomeMissingAsset,
            ResyncAssetOutcome::StaleRequest { .. } => Counter::ResyncOutcomeStaleRequest,
            ResyncAssetOutcome::Exhausted { .. } => Counter::ResyncOutcomeExhausted,
        };
        self.increment(counter);
    }

    /// Records all available segments from one frame.
    ///
    /// Threshold breaches only increment a counter and emit WARN. This method returns no action,
    /// error, or connection instruction.
    pub fn observe_latency(&self, observation: &LatencyObservation) {
        match observation.exchange_to_receive_us() {
            Some(sample) if sample >= 0 => {
                self.record_latency(
                    LatencyStage::ExchangeToReceive,
                    u64::try_from(sample).unwrap_or(u64::MAX),
                );
            }
            Some(_) => {
                self.increment(Counter::ExchangeClockSkewSamples);
            }
            None => {
                self.increment(Counter::ExchangeTimestampMissing);
            }
        }
        self.record_latency(
            LatencyStage::ReceiveToDecode,
            observation.socket_to_decode_us(),
        );
        self.record_latency(
            LatencyStage::DecodeToApply,
            observation.decode_to_apply_us(),
        );
        self.record_latency(
            LatencyStage::ApplyToPublishIntent,
            observation.apply_to_publish_intent_us(),
        );
    }

    fn record_latency(&self, stage: LatencyStage, sample_us: u64) {
        let stage_metrics = &self.inner.latency[stage.index()];
        stage_metrics.ring.record(sample_us);
        let Some(threshold_us) = self.inner.config.slo_thresholds.for_stage(stage) else {
            return;
        };
        if sample_us <= threshold_us {
            return;
        }
        let breaches = stage_metrics
            .slo_breaches
            .fetch_add(1, Ordering::Relaxed)
            .saturating_add(1);
        tracing::warn!(
            component = "metrics",
            source = %self.inner.config.source,
            event_type = "latency_slo_breach",
            latency_stage = stage.as_str(),
            latency_us = sample_us,
            slo_threshold_us = threshold_us,
            slo_breaches = breaches,
            "market-data latency SLO exceeded; observation only"
        );
    }
}

impl LatencyObserver for MetricsHandle {
    fn observe(&mut self, observation: LatencyObservation) {
        self.observe_latency(&observation);
    }
}

/// Existing T2.1 discovery counters exposed by the unified snapshot.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct DiscoveryMetrics {
    /// Gamma refresh calls started.
    pub refresh_attempts: u64,
    /// Successful complete refreshes.
    pub refresh_succeeded: u64,
    /// Failed complete refreshes.
    pub refresh_failed: u64,
}

/// Existing T1.3 order-book counters aggregated across mutations observed by pm-marketdata.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct OrderBookMetrics {
    /// Successful full-book hash comparisons.
    pub hash_verifications_succeeded: u64,
    /// Failed full-book hash comparisons.
    pub hash_verifications_failed: u64,
    /// Events rejected before mutation.
    pub rejected_events: u64,
    /// Applied events lacking complete verification data.
    pub unverified_events: u64,
    /// Price-change events applied while their batch remained pending.
    pub pending_batch_events: u64,
    /// Pending batches explicitly settled by flush or external events.
    pub pending_batch_flushes: u64,
}

/// Detailed outcomes behind the existing recording-failure totals.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct RecorderMetrics {
    /// Non-blocking writes rejected by a full queue.
    pub queue_full: u64,
    /// Non-blocking writes attempted after the writer stopped.
    pub writer_closed: u64,
}

/// Existing T2.3 report counters plus terminal-outcome totals.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct ResyncMetrics {
    /// Requests consumed.
    pub requests_received: u64,
    /// Same-asset requests coalesced.
    pub requests_deduplicated: u64,
    /// Requests that replaced an older queued, active, or delayed version.
    pub requests_coalesced_newer: u64,
    /// Incoming requests rejected because they no longer match live recovery authority.
    pub requests_stale: u64,
    /// Active bounded rounds stopped before retrying because a newer version arrived.
    pub rounds_superseded: u64,
    /// REST calls including retries.
    pub rest_attempts: u64,
    /// REST transport/status/decode/mapping failures.
    pub rest_failures: u64,
    /// T1.3 verification failures.
    pub verification_failures: u64,
    /// REST recording-hook failures.
    pub recording_failures: u64,
    /// Exhausted bounded rounds placed back into the delayed queue.
    pub resync_requeued_after_exhaustion: u64,
    /// Legacy generation-wide ambiguous-cutoff reconnect requests; retained as a zero-valued field.
    pub ambiguous_reconnect_requested: u64,
    /// Legacy ambiguous-cutoff reconnect delivery failures; retained as a zero-valued field.
    pub ambiguous_reconnect_delivery_failed: u64,
    /// Legacy generation-wide replay-hash reconnect requests; retained as a zero-valued field.
    pub replay_hash_reconnect_requested: u64,
    /// Legacy replay-hash reconnect delivery failures; retained as a zero-valued field.
    pub replay_hash_reconnect_delivery_failed: u64,
    /// Unified target-scoped fresh-snapshot outcomes split by typed recovery cause.
    pub target_refresh: TargetRefreshMetrics,
    /// Successful verified recovery handoffs, including fail-closed Pending batch tails.
    pub outcome_synced: u64,
    /// Obsolete requests for already-synced assets.
    pub outcome_already_synced: u64,
    /// Requests whose asset disappeared.
    pub outcome_missing_asset: u64,
    /// Requests whose condition mapping changed.
    pub outcome_stale_request: u64,
    /// Requests that exhausted bounded retries.
    pub outcome_exhausted: u64,
}

/// Requested/delivery/snapshot outcome counters for one target-refresh cause.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct TargetRefreshCauseMetrics {
    /// Commands accepted by the bounded target-refresh channel.
    pub requested: u64,
    /// Commands rejected by the channel or isolated target transport boundary.
    pub delivery_failed: u64,
    /// Fresh full dumps that covered the exact floor and restored a verified book.
    pub succeeded: u64,
    /// Duplicate, retired, cross-generation, token-mismatched, or non-covering responses.
    pub stale: u64,
}

/// Cause-separated target-scoped fresh-snapshot metrics.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct TargetRefreshMetrics {
    /// T2.3d ambiguous cutoff recovery.
    pub ambiguous_resync_cutoff: TargetRefreshCauseMetrics,
    /// T2.3f verified replay hash mismatch recovery.
    pub verified_replay_hash_mismatch: TargetRefreshCauseMetrics,
    /// Same-timestamp periodic REST audit recovery.
    pub persistent_rest_mismatch: TargetRefreshCauseMetrics,
    /// Same-generation homogeneous snapshot rollback stall recovery.
    pub snapshot_rollback_stall: TargetRefreshCauseMetrics,
}

/// Periodic REST audit classifications and repair-trigger outcomes.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct RestAuditMetrics {
    /// Synced assets selected for one audit request.
    pub checked: u64,
    /// Trusted REST samples exactly matching the captured mirror.
    pub exact: u64,
    /// REST samples proven to be an earlier state in the current WS hash chain.
    pub reference_stale: u64,
    /// Older, incomparable, transient, or not-yet-confirmed observations.
    pub inconclusive: u64,
    /// Two spaced references confirmed one unchanged cross-source mismatch.
    pub persistent_mismatch: u64,
    /// Persistent mismatches that atomically dirtied a book and queued recovery.
    pub repair_requested: u64,
    /// Candidates invalidated by a book or connection-generation change.
    pub obsolete: u64,
    /// REST transport, mapping, hash, semantic, recorder, or channel failures.
    pub failures: u64,
}

/// Read-side percentile result for one bounded latency window.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct LatencyHistogramSnapshot {
    /// Lifetime samples written, including values overwritten by the ring.
    pub samples_seen: u64,
    /// Samples retained in the current window.
    pub window_samples: u64,
    /// Nearest-rank p50 in microseconds.
    pub p50_us: Option<u64>,
    /// Nearest-rank p95 in microseconds.
    pub p95_us: Option<u64>,
    /// Nearest-rank p99 in microseconds.
    pub p99_us: Option<u64>,
    /// Configured warning threshold.
    pub slo_threshold_us: Option<u64>,
    /// Lifetime samples strictly above the threshold.
    pub slo_breaches: u64,
}

/// Four required latency segments and exchange-clock diagnostics.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct LatencyMetricsSnapshot {
    /// Exchange timestamp to local receive.
    pub exchange_to_receive: LatencyHistogramSnapshot,
    /// Receive to decode.
    pub receive_to_decode: LatencyHistogramSnapshot,
    /// Decode to apply.
    pub decode_to_apply: LatencyHistogramSnapshot,
    /// Apply to publication intent.
    pub apply_to_publish_intent: LatencyHistogramSnapshot,
    /// Frames without a usable exchange timestamp.
    pub exchange_timestamp_missing: u64,
    /// Frames whose exchange timestamp was ahead of the local receive clock.
    pub exchange_clock_skew_samples: u64,
}

/// Serializable point-in-time export for dashboards and validators.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct MetricsSnapshot {
    /// Export schema revision.
    pub schema_version: u8,
    /// Local wall-clock export time.
    pub generated_at_ms: u64,
    /// T2.1 discovery activity.
    pub discovery: DiscoveryMetrics,
    /// T2.2 protocol dispositions and transport activity.
    pub websocket: ProtocolCounters,
    /// T1.3 integrity counters observed through pm-marketdata.
    pub orderbook: OrderBookMetrics,
    /// Recording queue failure details.
    pub recorder: RecorderMetrics,
    /// T2.3 recovery activity.
    pub resync: ResyncMetrics,
    /// Periodic REST reference audits.
    pub rest_audit: RestAuditMetrics,
    /// T2.4's existing publisher counters, shared rather than duplicated.
    pub redis: RedisPublisherMetrics,
    /// Four bounded latency windows.
    pub latency: LatencyMetricsSnapshot,
    /// Optional real component-health evaluation.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub health: Option<RuntimeHealthSnapshot>,
}

impl MetricsSnapshot {
    /// Encodes a compact JSON object.
    pub fn to_json(&self) -> serde_json::Result<String> {
        serde_json::to_string(self)
    }
}

fn protocol_snapshot(counters: &AtomicCounters) -> ProtocolCounters {
    ProtocolCounters {
        json_frames: counters.load(Counter::WsJsonFrames),
        events_seen: counters.load(Counter::WsEventsSeen),
        book_events: counters.load(Counter::WsBookEvents),
        price_change_events: counters.load(Counter::WsPriceChangeEvents),
        tick_size_change_events: counters.load(Counter::WsTickSizeChangeEvents),
        best_bid_ask_ignored: counters.load(Counter::WsBestBidAskIgnored),
        last_trade_price_ignored: counters.load(Counter::WsLastTradePriceEvents),
        new_market_ignored: counters.load(Counter::WsNewMarketIgnored),
        market_resolved_events: counters.load(Counter::WsMarketResolvedEvents),
        unknown_events: counters.load(Counter::WsUnknownEvents),
        parse_failures: counters.load(Counter::WsParseFailures),
        mapping_misses: counters.load(Counter::WsMappingMisses),
        mapping_mismatches: counters.load(Counter::WsMappingMismatches),
        applied_book_updates: counters.load(Counter::WsAppliedBookUpdates),
        rejected_book_updates: counters.load(Counter::WsRejectedBookUpdates),
        unverified_book_updates: counters.load(Counter::WsUnverifiedBookUpdates),
        disconnects: counters.load(Counter::WsDisconnects),
        subscription_successes: counters.load(Counter::WsSubscriptionSuccesses),
        subscription_updates: counters.load(Counter::WsSubscriptionUpdates),
        control_messages: counters.load(Counter::WsControlMessages),
        latency_observations: counters.load(Counter::WsLatencyObservations),
        recording_failures: counters.load(Counter::WsRecordingFailures),
        binary_frames: counters.load(Counter::WsBinaryFrames),
        unsupported_transport_messages: counters.load(Counter::WsUnsupportedTransportMessages),
        resync_delivery_failures: counters.load(Counter::WsResyncDeliveryFailures),
    }
}

/// Health state spelling written into T2.4's legacy-compatible `state` field.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ComponentHealthState {
    /// No successful steady-state observation yet.
    Starting,
    /// Fully operational.
    Healthy,
    /// Operational or recovering with a bounded fault.
    Degraded,
    /// A configured failure boundary has been crossed.
    Failed,
}

impl ComponentHealthState {
    /// Stable Redis and JSON spelling.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Starting => "starting",
            Self::Healthy => "healthy",
            Self::Degraded => "degraded",
            Self::Failed => "failed",
        }
    }
}

/// Thresholds used by the explicit component-health transition rules.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HealthPolicy {
    /// Consecutive discovery failures that turn degraded into failed.
    pub discovery_failure_threshold: u32,
    /// Consecutive disconnected WebSocket failures that turn degraded into failed.
    pub market_ws_failure_threshold: u32,
    /// Longest Dirty duration that turns validation degraded into failed.
    pub orderbook_dirty_failure_after: Duration,
}

impl Default for HealthPolicy {
    fn default() -> Self {
        Self {
            discovery_failure_threshold: 3,
            market_ws_failure_threshold: 3,
            orderbook_dirty_failure_after: Duration::from_secs(5 * 60),
        }
    }
}

/// T2.1/T2.2/T2.3 state mapped to T2.4's three health keys.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct RuntimeHealthSnapshot {
    /// Discovery component state.
    pub discovery: DiscoveryComponentHealth,
    /// Market WebSocket component state.
    pub market_ws: MarketWsComponentHealth,
    /// Aggregate T1.3/T2.3 order-book validation state.
    pub orderbook_validation: OrderbookValidationHealth,
}

/// Serializable T2.1 health projection.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct DiscoveryComponentHealth {
    /// Mapped state.
    pub state: ComponentHealthState,
    /// Current consecutive failures.
    pub consecutive_failures: u32,
    /// Last failure text.
    pub last_error: Option<String>,
    /// Last successful refresh time.
    pub last_success_at_ms: Option<u64>,
    /// Scheduled retry delay.
    pub next_retry_ms: Option<u64>,
}

/// Serializable T2.2 connection-health projection.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct MarketWsComponentHealth {
    /// Mapped state.
    pub state: ComponentHealthState,
    /// Transport open.
    pub connected: bool,
    /// Initial subscription sent.
    pub subscribed: bool,
    /// Stable-period boundary crossed.
    pub stable: bool,
    /// Current consecutive failures.
    pub consecutive_failures: u32,
    /// Latest retry delay.
    pub last_retry_delay_ms: Option<u64>,
}

/// Serializable aggregate book-health projection.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct OrderbookValidationHealth {
    /// Mapped state.
    pub state: ComponentHealthState,
    /// Total configured books.
    pub total: u64,
    /// Hash-verified books.
    pub synced: u64,
    /// Books in a normal unverified batch-in-progress state.
    pub pending: u64,
    /// Unsafe books.
    pub dirty: u64,
    /// Books in controlled REST recovery.
    pub resyncing: u64,
    /// Longest currently active Dirty interval.
    pub longest_dirty_ms: u64,
}

impl RuntimeHealthSnapshot {
    /// Evaluates all transition rules from live component snapshots.
    #[must_use]
    pub fn evaluate(
        discovery: &DiscoveryHealth,
        market_ws: ConnectionHealth,
        books: &BookSet,
        policy: HealthPolicy,
    ) -> Self {
        let discovery_state = classify_discovery(discovery, policy);
        let market_ws_state = classify_market_ws(market_ws, policy);
        let orderbook_validation = orderbook_health(books, policy);
        Self {
            discovery: DiscoveryComponentHealth {
                state: discovery_state,
                consecutive_failures: discovery.consecutive_failures(),
                last_error: discovery.last_error().map(str::to_owned),
                last_success_at_ms: discovery.last_success_at().map(system_time_ms),
                next_retry_ms: discovery.next_retry().map(duration_ms),
            },
            market_ws: MarketWsComponentHealth {
                state: market_ws_state,
                connected: market_ws.connected,
                subscribed: market_ws.subscribed,
                stable: market_ws.stable,
                consecutive_failures: market_ws.consecutive_failures,
                last_retry_delay_ms: market_ws.last_retry_delay.map(duration_ms),
            },
            orderbook_validation,
        }
    }

    /// Enqueues all three real component states into T2.4's existing health-key channel.
    ///
    /// Like every T2.4 handle call, this uses `try_send` and never awaits Redis.
    pub fn report_to(&self, publisher: &RedisPublisherHandle) -> [RedisEnqueueResult; 3] {
        let [market_ws, discovery, orderbook_validation] = self.redis_health_updates();
        [
            publisher.report_health(market_ws.0, market_ws.1),
            publisher.report_health(discovery.0, discovery.1),
            publisher.report_health(orderbook_validation.0, orderbook_validation.1),
        ]
    }

    /// Builds the exact state/field payloads accepted by T2.4's three health keys.
    #[must_use]
    pub fn redis_health_updates(&self) -> [(HealthComponent, RedisRuntimeHealth); 3] {
        [
            (
                HealthComponent::MarketWs,
                RedisRuntimeHealth::new(self.market_ws.state.as_str())
                    .with_field("connected", self.market_ws.connected.to_string())
                    .with_field("subscribed", self.market_ws.subscribed.to_string())
                    .with_field("stable", self.market_ws.stable.to_string())
                    .with_field(
                        "consecutive_failures",
                        self.market_ws.consecutive_failures.to_string(),
                    )
                    .with_field(
                        "last_retry_delay_ms",
                        optional_u64(self.market_ws.last_retry_delay_ms),
                    ),
            ),
            (
                HealthComponent::Discovery,
                RedisRuntimeHealth::new(self.discovery.state.as_str())
                    .with_field(
                        "consecutive_failures",
                        self.discovery.consecutive_failures.to_string(),
                    )
                    .with_field(
                        "last_success_at_ms",
                        optional_u64(self.discovery.last_success_at_ms),
                    )
                    .with_field("next_retry_ms", optional_u64(self.discovery.next_retry_ms))
                    .with_field(
                        "last_error",
                        self.discovery.last_error.clone().unwrap_or_default(),
                    ),
            ),
            (
                HealthComponent::OrderbookValidation,
                RedisRuntimeHealth::new(self.orderbook_validation.state.as_str())
                    .with_field("total", self.orderbook_validation.total.to_string())
                    .with_field("synced", self.orderbook_validation.synced.to_string())
                    .with_field("pending", self.orderbook_validation.pending.to_string())
                    .with_field("dirty", self.orderbook_validation.dirty.to_string())
                    .with_field("resyncing", self.orderbook_validation.resyncing.to_string())
                    .with_field(
                        "longest_dirty_ms",
                        self.orderbook_validation.longest_dirty_ms.to_string(),
                    ),
            ),
        ]
    }
}

fn classify_discovery(health: &DiscoveryHealth, policy: HealthPolicy) -> ComponentHealthState {
    let failures = health.consecutive_failures();
    if health.last_success_at().is_none() && failures == 0 {
        ComponentHealthState::Starting
    } else if failures == 0 {
        ComponentHealthState::Healthy
    } else if failures >= policy.discovery_failure_threshold.max(1) {
        ComponentHealthState::Failed
    } else {
        ComponentHealthState::Degraded
    }
}

fn classify_market_ws(health: ConnectionHealth, policy: HealthPolicy) -> ComponentHealthState {
    if health.connected && health.subscribed && health.stable {
        ComponentHealthState::Healthy
    } else if !health.connected
        && health.consecutive_failures >= policy.market_ws_failure_threshold.max(1)
    {
        ComponentHealthState::Failed
    } else if health.consecutive_failures == 0 {
        ComponentHealthState::Starting
    } else {
        ComponentHealthState::Degraded
    }
}

fn orderbook_health(books: &BookSet, policy: HealthPolicy) -> OrderbookValidationHealth {
    let mut synced = 0_u64;
    let mut pending = 0_u64;
    let mut dirty = 0_u64;
    let mut resyncing = 0_u64;
    let mut longest_dirty = Duration::ZERO;
    for (_, book) in books.iter() {
        match book.sync_state() {
            SyncState::Synced { .. } => synced = synced.saturating_add(1),
            SyncState::Pending { .. } => pending = pending.saturating_add(1),
            SyncState::Dirty { .. } => {
                dirty = dirty.saturating_add(1);
                longest_dirty = longest_dirty.max(book.dirty_for().unwrap_or_default());
            }
            SyncState::Resyncing { .. } => resyncing = resyncing.saturating_add(1),
        }
    }
    let total = synced
        .saturating_add(pending)
        .saturating_add(dirty)
        .saturating_add(resyncing);
    let state = if total == 0 || (synced == 0 && pending == 0 && dirty == 0) {
        ComponentHealthState::Starting
    } else if synced.saturating_add(pending) == total {
        ComponentHealthState::Healthy
    } else if dirty == total || (dirty > 0 && longest_dirty >= policy.orderbook_dirty_failure_after)
    {
        ComponentHealthState::Failed
    } else {
        ComponentHealthState::Degraded
    };
    OrderbookValidationHealth {
        state,
        total,
        synced,
        pending,
        dirty,
        resyncing,
        longest_dirty_ms: duration_ms(longest_dirty),
    }
}

/// Logs compact JSON snapshots at the registry's configured interval until shutdown is true.
pub async fn run_periodic_metrics_summary(
    registry: MetricsRegistry,
    mut shutdown: watch::Receiver<bool>,
) {
    if *shutdown.borrow() {
        return;
    }
    let mut ticker = interval(registry.inner.config.summary_interval);
    ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
    ticker.tick().await;
    loop {
        tokio::select! {
            _ = ticker.tick() => {
                let snapshot = registry.snapshot();
                match snapshot.to_json() {
                    Ok(json) => tracing::info!(
                        component = "metrics",
                        source = %registry.inner.config.source,
                        event_type = "metrics_summary",
                        metrics = %json,
                        "periodic market-data metrics summary"
                    ),
                    Err(error) => tracing::warn!(
                        component = "metrics",
                        source = %registry.inner.config.source,
                        event_type = "metrics_summary_serialization_failed",
                        error = %error,
                        "failed to serialize periodic metrics summary"
                    ),
                }
            }
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    return;
                }
            }
        }
    }
}

fn unix_time_ms() -> u64 {
    system_time_ms(SystemTime::now())
}

fn system_time_ms(time: SystemTime) -> u64 {
    time.duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .try_into()
        .unwrap_or(u64::MAX)
}

fn duration_ms(duration: Duration) -> u64 {
    duration.as_millis().try_into().unwrap_or(u64::MAX)
}

fn optional_u64(value: Option<u64>) -> String {
    value.map_or_else(String::new, |value| value.to_string())
}
