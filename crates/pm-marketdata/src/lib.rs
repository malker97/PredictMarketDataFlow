//! Market-data ingestion components.

#![forbid(unsafe_code)]

pub mod discovery;
pub mod gamma;
pub mod runner;

pub use discovery::{
    classify_slug, diff_subscriptions, discover_markets, parse_gamma_page, BackoffPolicy,
    ChangedMarket, DiscoveredMarket, DiscoveryHealth, GammaEvent, GammaPage, MarketSource,
    SubscriptionDiff, SubscriptionSet,
};
pub use gamma::{GammaClient, GammaClientConfig, GammaError};
pub use runner::{DiscoveryRunner, DiscoveryUpdate, RunnerError};
