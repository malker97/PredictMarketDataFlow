//! Polymarket CLOB protocol types.

use serde::{Deserialize, Serialize};

pub mod events;
pub mod price;
pub mod recording;
pub mod rest;

pub use price::{LastTradePrice, ParseFixedPointError, Price, Size};

/// One aggregated price level in a WebSocket or REST order book.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BookLevel {
    /// Price of the level.
    pub price: Price,
    /// Total resting quantity at the level.
    pub size: Size,
}
