//! Serde models for the Polymarket CLOB market WebSocket channel.

use serde::{Deserialize, Serialize};

use super::{BookLevel, LastTradePrice, Price, Size};

/// The order side carried by market-channel price and trade events.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum Side {
    /// A buy order or buyer-side trade.
    Buy,
    /// A sell order or seller-side trade.
    Sell,
}

/// A supported event received from the public market WebSocket channel.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "event_type", rename_all = "snake_case")]
pub enum MarketEvent {
    /// A complete order-book snapshot.
    Book(BookEvent),
    /// One or more changed price levels.
    PriceChange(PriceChangeEvent),
    /// A change to a market's minimum price increment.
    TickSizeChange(TickSizeChangeEvent),
    /// A change to the current top of book.
    BestBidAsk(BestBidAskEvent),
    /// The most recently matched trade price.
    LastTradePrice(LastTradePriceEvent),
    /// A newly created market announced by the optional custom feature.
    NewMarket(Box<NewMarketEvent>),
    /// A market resolution announced by the optional custom feature.
    MarketResolved(MarketResolvedEvent),
}

/// One WebSocket data frame, which Polymarket may encode as one event or an event array.
// A single event is the hot path; boxing it solely to match the uncommon Vec variant would add a
// heap allocation to every ordinary frame.
#[allow(clippy::large_enum_variant)]
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum MarketEventFrame {
    /// A frame containing one JSON event object.
    Single(MarketEvent),
    /// A frame containing an array of event objects.
    Batch(Vec<MarketEvent>),
}

/// Full aggregated order-book state for one asset.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BookEvent {
    /// Token identifier whose order book is represented.
    pub asset_id: String,
    /// Market condition identifier.
    pub market: String,
    /// Aggregated bid levels.
    pub bids: Vec<BookLevel>,
    /// Aggregated ask levels.
    pub asks: Vec<BookLevel>,
    /// Server timestamp as encoded on the wire.
    pub timestamp: String,
    /// Server-provided order-book hash when the stream supplies one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hash: Option<String>,
    /// Minimum accepted order quantity when included in the snapshot.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_order_size: Option<Size>,
    /// Minimum price increment when included in the snapshot.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tick_size: Option<Price>,
    /// Whether the market uses negative-risk semantics when included in the snapshot.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub neg_risk: Option<bool>,
    /// Most recent trade price, or an explicit empty string before the first trade, when included.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_trade_price: Option<LastTradePrice>,
}

/// A market-channel update containing one or more changed price levels.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PriceChangeEvent {
    /// Market condition identifier.
    pub market: String,
    /// Changed price levels, potentially for both outcome assets.
    pub price_changes: Vec<PriceChange>,
    /// Server timestamp as encoded on the wire.
    pub timestamp: String,
}

/// One entry inside a [`PriceChangeEvent`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PriceChange {
    /// Token identifier whose price level changed.
    pub asset_id: String,
    /// Price level that changed.
    pub price: Price,
    /// New aggregate quantity at the level; zero removes the level.
    pub size: Size,
    /// Side of the order book that changed.
    pub side: Side,
    /// Server-provided hash after the change, when present.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hash: Option<String>,
    /// Best bid after applying the change, when supplied.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub best_bid: Option<Price>,
    /// Best ask after applying the change, when supplied.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub best_ask: Option<Price>,
}

/// Notification that a market's minimum price increment changed.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TickSizeChangeEvent {
    /// Token identifier affected by the new tick size.
    pub asset_id: String,
    /// Market condition identifier.
    pub market: String,
    /// Previous minimum price increment.
    pub old_tick_size: Price,
    /// New minimum price increment.
    pub new_tick_size: Price,
    /// Server timestamp as encoded on the wire.
    pub timestamp: String,
}

/// Top-of-book update emitted when the custom market-channel feature is enabled.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BestBidAskEvent {
    /// Market condition identifier.
    pub market: String,
    /// Token identifier whose top of book changed.
    pub asset_id: String,
    /// Current best bid.
    pub best_bid: Price,
    /// Current best ask.
    pub best_ask: Price,
    /// Difference between the best ask and best bid.
    pub spread: Price,
    /// Server timestamp as encoded on the wire.
    pub timestamp: String,
}

/// Market-channel notification for the most recently matched trade.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LastTradePriceEvent {
    /// Token identifier that traded.
    pub asset_id: String,
    /// Market condition identifier.
    pub market: String,
    /// Execution price.
    pub price: Price,
    /// Execution quantity.
    pub size: Size,
    /// Fee rate in basis points, preserved in its wire string form when supplied.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fee_rate_bps: Option<String>,
    /// Aggressor side reported by the CLOB.
    pub side: Side,
    /// Server timestamp as encoded on the wire.
    pub timestamp: String,
    /// Settlement transaction hash when supplied by the server.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub transaction_hash: Option<String>,
}

/// Parent event metadata carried by market lifecycle notifications.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct EventMessage {
    /// Parent event identifier.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    /// Parent event ticker.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ticker: Option<String>,
    /// Parent event slug.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub slug: Option<String>,
    /// Parent event display title.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    /// Parent event description.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
}

/// New-market notification emitted when custom market-channel features are enabled.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct NewMarketEvent {
    /// Market identifier.
    pub id: String,
    /// Human-readable market question.
    pub question: String,
    /// Market condition identifier.
    pub market: String,
    /// Market slug.
    pub slug: String,
    /// Optional market description.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// Outcome asset identifiers.
    pub assets_ids: Vec<String>,
    /// Outcome labels corresponding to `assets_ids`.
    pub outcomes: Vec<String>,
    /// Parent event metadata when supplied.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub event_message: Option<EventMessage>,
    /// Server timestamp as encoded on the wire.
    pub timestamp: String,
    /// Market tags.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tags: Vec<String>,
    /// Condition identifier repeated by some server versions.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub condition_id: Option<String>,
    /// Whether the market is active.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active: Option<bool>,
    /// CLOB token identifiers repeated by some server versions.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub clob_token_ids: Vec<String>,
    /// Optional sports-market classification.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sports_market_type: Option<String>,
    /// Optional sports betting line.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub line: Option<String>,
    /// Optional game start time.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub game_start_time: Option<String>,
    /// Minimum order price increment preserved in its wire spelling.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub order_price_min_tick_size: Option<String>,
    /// Optional title of this item within a grouped market.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group_item_title: Option<String>,
}

/// Market-resolution notification emitted when custom market-channel features are enabled.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MarketResolvedEvent {
    /// Market identifier.
    pub id: String,
    /// Market condition identifier.
    pub market: String,
    /// Outcome asset identifiers.
    pub assets_ids: Vec<String>,
    /// Winning outcome asset identifier.
    pub winning_asset_id: String,
    /// Human-readable winning outcome.
    pub winning_outcome: String,
    /// Parent event metadata when supplied.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub event_message: Option<EventMessage>,
    /// Server timestamp as encoded on the wire.
    pub timestamp: String,
    /// Market tags.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tags: Vec<String>,
}
