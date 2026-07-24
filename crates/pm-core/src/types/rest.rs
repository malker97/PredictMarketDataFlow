//! Serde models for public Polymarket CLOB REST responses.

use serde::{Deserialize, Serialize};

use super::{BookLevel, LastTradePrice, Price, Size};

/// Successful response body from CLOB `GET /book`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrderBookResponse {
    /// Market condition identifier.
    pub market: String,
    /// Token identifier whose order book was requested.
    pub asset_id: String,
    /// Server timestamp as encoded by the endpoint.
    pub timestamp: String,
    /// Server-provided hash of the order-book summary.
    pub hash: String,
    /// Aggregated bid levels.
    pub bids: Vec<BookLevel>,
    /// Aggregated ask levels.
    pub asks: Vec<BookLevel>,
    /// Minimum accepted order quantity.
    pub min_order_size: Size,
    /// Minimum price increment.
    pub tick_size: Price,
    /// Whether the market uses Polymarket negative-risk semantics.
    pub neg_risk: bool,
    /// Most recent trade price, an explicit empty string before the market's first trade, or absent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_trade_price: Option<LastTradePrice>,
}
