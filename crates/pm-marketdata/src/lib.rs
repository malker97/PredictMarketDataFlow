//! Market-data ingestion components.

#![forbid(unsafe_code)]

pub mod config;
pub mod discovery;
pub mod gamma;
pub mod metrics;
pub mod observability;
pub mod recording_retention;
pub mod redis;
pub mod reference_evidence;
pub mod rest_audit;
pub mod resync;
pub mod runner;
pub mod target_refresh;
pub mod ws;

pub use config::{DaemonConfig, DaemonConfigError, CONFIG_PATH_ENV};
pub use discovery::{
    classify_slug, diff_subscriptions, discover_markets, parse_gamma_page, BackoffPolicy,
    ChangedMarket, CryptoSymbol, DiscoveredMarket, DiscoveryHealth, GammaEvent, GammaPage,
    MarketSource, SubscriptionDiff, SubscriptionSet,
};
pub use gamma::{GammaClient, GammaClientConfig, GammaError};
pub use metrics::{
    run_periodic_metrics_summary, ComponentHealthState, DiscoveryMetrics, HealthPolicy,
    LatencyHistogramSnapshot, LatencyMetricsSnapshot, LatencyStage, MetricsConfig,
    MetricsConfigError, MetricsHandle, MetricsRegistry, MetricsSnapshot, OrderBookMetrics,
    RecorderMetrics, RestAuditMetrics, ResyncMetrics, RuntimeHealthSnapshot, SloThresholds,
    TargetRefreshCauseMetrics, TargetRefreshMetrics,
};
pub use observability::{
    init_tracing, init_tracing_from_env, LogFormat, LOG_FORMAT_ENV, TRACING_FIELD_CONVENTIONS,
};
pub use recording_retention::{
    run_retention, run_retention_with_capacity, validate_retention_status_path, write_status_file,
    DiskWatermarkState, DiskWatermarks, EpochClosedManifest, EpochFileKind, EpochFileManifest,
    EpochStartedManifest, FilesystemCapacity, RecordingEpoch, RecordingWriterReport,
    RetentionConfig, RetentionError, RetentionMode, RetentionReport,
    RECORDING_EPOCH_SCHEMA_VERSION,
};
pub use redis::{
    asset_lifecycle_key, asset_reference_evidence_key, asset_snapshot_key, asset_top_key,
    closed_reference_evidence_key, retired_reference_evidence_key, runtime_health_key,
    source_catalog_key, source_reference_evidence_health_key, HealthComponent, RedisAssetDelete,
    RedisAssetWrite, RedisAssetWriteFuture, RedisAssetWriteOutcome, RedisCatalogDocument,
    RedisCatalogMarket, RedisCatalogOutcome, RedisCatalogWrite, RedisEnqueueResult,
    RedisEpochFuture, RedisHealthWrite, RedisMaterializedViewClient, RedisPublishChange,
    RedisPublisher, RedisPublisherConfig, RedisPublisherConfigError, RedisPublisherHandle,
    RedisPublisherMetrics, RedisPublisherReport, RedisRecoveryToken,
    RedisReferenceEvidenceDocument, RedisReferenceEvidenceHealthDocument,
    RedisReferenceEvidenceHealthState, RedisReferenceEvidenceHealthWrite,
    RedisReferenceEvidenceWrite, RedisRetiredReferenceEvidenceWrite, RedisRuntimeHealth,
    RedisSnapshotDocument, RedisSnapshotWrite, RedisSyncReason, RedisSyncState, RedisTopDocument,
    RedisViewClient, RedisViewError, RedisViewFuture,
};
pub use reference_evidence::{
    new_evidence_run_id, RawIngressGuard, RawRecordingCheckpoint, RawRecordingReceipt,
    RawRecordingStatus, ReferenceAssetEvidence, ReferenceBookState, ReferenceCausalContext,
    ReferenceClosedPrefixSeal, ReferenceClosedPrefixV1, ReferenceDisposition,
    ReferenceIngressFence, ReferenceJournalCheckpoint, ReferenceJournalError,
    ReferenceJournalHandle, ReferenceJournalRecord, ReferenceLineageDescriptor,
    ReferenceLineageStatus, ReferenceMaterializedAnchor, ReferenceMutationSource,
    ReferenceSyncState, ReferenceTransition, RestCausalContext, WsCausalContext,
    REFERENCE_EVIDENCE_SCHEMA_VERSION, REFERENCE_JOURNAL_SCHEMA_VERSION,
};
pub use rest_audit::{
    RestAuditConfig, RestAuditConfigError, RestAuditRecoveryChannels, RestAuditReport,
    RestAuditWorker, DEFAULT_REST_AUDIT_CONFIRMATION_INTERVAL, DEFAULT_REST_AUDIT_INTERVAL,
};
pub use resync::{
    ClobRestClient, ClobRestClientConfig, RestBookClient, RestBookPayload, RestClientError,
    RestRateLimit, RestRequestPacer, ResyncAssetOutcome, ResyncConfigError, ResyncRunReport,
    ResyncWorker, ResyncWorkerConfig, DEFAULT_CLOB_REST_BASE_URL,
};
pub use runner::{DiscoveryRunner, DiscoveryUpdate, RunnerError};
pub use target_refresh::{
    RecordedTargetSnapshot, TargetRefreshError, TargetRefreshReport, TargetRefreshWorker,
    TargetSnapshotClient, WsTargetSnapshotClient, DEFAULT_TARGET_REFRESH_ASSET_COOLDOWN,
    DEFAULT_TARGET_REFRESH_DEADLINE, DEFAULT_TARGET_REFRESH_MAX_CONCURRENCY,
    DEFAULT_TARGET_REFRESH_START_SPACING,
};
pub use ws::{
    initial_subscription_message, subscription_update_message, AsyncJsonlRecorder, BookSet,
    BookSetError, BookSetUpdate, ConnectionBackoff, ConnectionHealth, ConnectionSession,
    ControlMessage, EventDisposition, FrameReport, InboundMessage, LatencyObservation,
    LatencyObserver, MarketWsClient, MarketWsConfig, MarketWsProtocol, NoopLatencyObserver,
    NoopRecordingHook, OutboundMessage, ProtocolCounters, RecordingHook, RecordingHookError,
    ResyncRequest, ResyncTrigger, SharedBookSet, SharedConnectionState, SubscriptionMessageError,
    SubscriptionOperation, SubscriptionOptions, TargetRefreshCause, TargetRefreshCauseKind,
    TargetRefreshFloor, TargetRefreshRequest, TransportError, TungsteniteTransport, WsCommand,
    WsRunError, WsTransport, DEFAULT_MARKET_WS_ENDPOINT, DEFAULT_RECORDING_ROTATION_BYTES,
    SNAPSHOT_ROLLBACK_STALL_MIN_ELAPSED_MS, SNAPSHOT_ROLLBACK_STALL_MIN_ROUNDS,
};
