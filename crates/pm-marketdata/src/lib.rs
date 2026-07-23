//! Market-data ingestion components.

#![forbid(unsafe_code)]

pub mod discovery;
pub mod gamma;
pub mod runner;
pub mod ws;

pub use discovery::{
    classify_slug, diff_subscriptions, discover_markets, parse_gamma_page, BackoffPolicy,
    ChangedMarket, DiscoveredMarket, DiscoveryHealth, GammaEvent, GammaPage, MarketSource,
    SubscriptionDiff, SubscriptionSet,
};
pub use gamma::{GammaClient, GammaClientConfig, GammaError};
pub use runner::{DiscoveryRunner, DiscoveryUpdate, RunnerError};
pub use ws::{
    initial_subscription_message, subscription_update_message, AsyncJsonlRecorder, BookSet,
    BookSetError, BookSetUpdate, ConnectionBackoff, ConnectionHealth, ControlMessage,
    EventDisposition, FrameReport, InboundMessage, LatencyObservation, LatencyObserver,
    MarketWsClient, MarketWsConfig, MarketWsProtocol, NoopLatencyObserver, NoopRecordingHook,
    OutboundMessage, ProtocolCounters, RecordingHook, RecordingHookError, ResyncRequest,
    ResyncTrigger, SubscriptionMessageError, SubscriptionOperation, SubscriptionOptions,
    TransportError, TungsteniteTransport, WsCommand, WsRunError, WsTransport,
    DEFAULT_MARKET_WS_ENDPOINT,
};
