//! Reconnecting Polymarket market-channel client.
//!
//! The pure [`MarketWsProtocol`] and [`BookSet`] own subscription, event-routing, dirty-state, and
//! backoff semantics. [`WsTransport`] is the only WebSocket I/O boundary, allowing every test to
//! use in-memory messages while [`TungsteniteTransport`] supplies the production adapter.

mod book_set;
mod io;
mod protocol;

pub use book_set::{BookSet, BookSetError, BookSetUpdate, SharedBookSet};
pub(crate) use book_set::{ClosedReferencePrefix, RetiredReferenceAsset};
pub use io::{
    AsyncJsonlRecorder, InboundMessage, LatencyObservation, LatencyObserver, MarketWsClient,
    MarketWsConfig, NoopLatencyObserver, NoopRecordingHook, OutboundMessage, RecordingHook,
    RecordingHookError, TransportError, TungsteniteTransport, WsCommand, WsRunError, WsTransport,
    DEFAULT_RECORDING_ROTATION_BYTES,
};
pub use protocol::{
    initial_subscription_message, subscription_update_message, ConnectionBackoff, ConnectionHealth,
    ConnectionSession, ControlMessage, EventDisposition, FrameReport, MarketWsProtocol,
    ProtocolCounters, ResyncRequest, ResyncTrigger, SharedConnectionState,
    SubscriptionMessageError, SubscriptionOperation, SubscriptionOptions, TargetRefreshCause,
    TargetRefreshCauseKind, TargetRefreshFloor, TargetRefreshRequest, DEFAULT_MARKET_WS_ENDPOINT,
    SNAPSHOT_ROLLBACK_STALL_MIN_ELAPSED_MS, SNAPSHOT_ROLLBACK_STALL_MIN_ROUNDS,
};
