//! Market-data ingestion components.

#![forbid(unsafe_code)]

pub mod discovery;
pub mod gamma;
pub mod redis;
pub mod resync;
pub mod runner;
pub mod ws;

pub use discovery::{
    classify_slug, diff_subscriptions, discover_markets, parse_gamma_page, BackoffPolicy,
    ChangedMarket, DiscoveredMarket, DiscoveryHealth, GammaEvent, GammaPage, MarketSource,
    SubscriptionDiff, SubscriptionSet,
};
pub use gamma::{GammaClient, GammaClientConfig, GammaError};
pub use redis::{
    asset_snapshot_key, asset_top_key, runtime_health_key, HealthComponent, RedisAssetWrite,
    RedisEnqueueResult, RedisHealthWrite, RedisMaterializedViewClient, RedisPublishChange,
    RedisPublisher, RedisPublisherConfig, RedisPublisherConfigError, RedisPublisherHandle,
    RedisPublisherMetrics, RedisPublisherReport, RedisRuntimeHealth, RedisSnapshotDocument,
    RedisSnapshotWrite, RedisSyncReason, RedisSyncState, RedisTopDocument, RedisViewClient,
    RedisViewError, RedisViewFuture,
};
pub use resync::{
    ClobRestClient, ClobRestClientConfig, RestBookClient, RestBookPayload, RestClientError,
    RestRateLimit, ResyncAssetOutcome, ResyncConfigError, ResyncRunReport, ResyncWorker,
    ResyncWorkerConfig, DEFAULT_CLOB_REST_BASE_URL,
};
pub use runner::{DiscoveryRunner, DiscoveryUpdate, RunnerError};
pub use ws::{
    initial_subscription_message, subscription_update_message, AsyncJsonlRecorder, BookSet,
    BookSetError, BookSetUpdate, ConnectionBackoff, ConnectionHealth, ControlMessage,
    EventDisposition, FrameReport, InboundMessage, LatencyObservation, LatencyObserver,
    MarketWsClient, MarketWsConfig, MarketWsProtocol, NoopLatencyObserver, NoopRecordingHook,
    OutboundMessage, ProtocolCounters, RecordingHook, RecordingHookError, ResyncRequest,
    ResyncTrigger, SharedBookSet, SubscriptionMessageError, SubscriptionOperation,
    SubscriptionOptions, TransportError, TungsteniteTransport, WsCommand, WsRunError, WsTransport,
    DEFAULT_MARKET_WS_ENDPOINT, DEFAULT_RECORDING_ROTATION_BYTES,
};
