//! In-memory order book for one Polymarket outcome asset.

#![deny(missing_docs)]
#![forbid(unsafe_code)]

use std::collections::BTreeMap;

use pm_core::types::events::{BookEvent, PriceChangeEvent, Side, TickSizeChangeEvent};
use pm_core::types::rest::OrderBookResponse;
use pm_core::types::{BookLevel, Price, Size};

/// Common read-only view over a complete WebSocket or REST book snapshot.
///
/// Implementations are provided for [`BookEvent`] and [`OrderBookResponse`] so both sources use
/// the same reset path in [`OrderBook::apply_book_snapshot`].
pub trait BookSnapshot {
    /// Returns the outcome asset identifier represented by the snapshot.
    fn asset_id(&self) -> &str;

    /// Returns the market condition identifier represented by the snapshot.
    fn market(&self) -> &str;

    /// Returns the server timestamp carried by the snapshot.
    fn timestamp(&self) -> &str;

    /// Returns the server-provided book hash.
    fn hash(&self) -> &str;

    /// Returns all bid levels in the snapshot.
    fn bids(&self) -> &[BookLevel];

    /// Returns all ask levels in the snapshot.
    fn asks(&self) -> &[BookLevel];

    /// Returns the tick size when the snapshot source supplies it.
    fn tick_size(&self) -> Option<Price>;
}

impl BookSnapshot for BookEvent {
    fn asset_id(&self) -> &str {
        &self.asset_id
    }

    fn market(&self) -> &str {
        &self.market
    }

    fn timestamp(&self) -> &str {
        &self.timestamp
    }

    fn hash(&self) -> &str {
        &self.hash
    }

    fn bids(&self) -> &[BookLevel] {
        &self.bids
    }

    fn asks(&self) -> &[BookLevel] {
        &self.asks
    }

    fn tick_size(&self) -> Option<Price> {
        None
    }
}

impl BookSnapshot for OrderBookResponse {
    fn asset_id(&self) -> &str {
        &self.asset_id
    }

    fn market(&self) -> &str {
        &self.market
    }

    fn timestamp(&self) -> &str {
        &self.timestamp
    }

    fn hash(&self) -> &str {
        &self.hash
    }

    fn bids(&self) -> &[BookLevel] {
        &self.bids
    }

    fn asks(&self) -> &[BookLevel] {
        &self.asks
    }

    fn tick_size(&self) -> Option<Price> {
        Some(self.tick_size)
    }
}

/// Aggregated bid and ask state for one outcome asset.
///
/// Prices are ordered numerically by [`Price`]. Zero-sized levels are never retained. The type
/// deliberately permits locked and crossed books: [`OrderBook::is_crossed`] reports
/// `best_bid >= best_ask`, and callers decide how to handle that state.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct OrderBook {
    asset_id: String,
    market: String,
    timestamp: Option<String>,
    tick_size: Option<Price>,
    last_event_hash: Option<String>,
    bids: BTreeMap<Price, Size>,
    asks: BTreeMap<Price, Size>,
}

impl OrderBook {
    /// Creates an empty book bound to an outcome asset and market.
    #[must_use]
    pub fn new(asset_id: impl Into<String>, market: impl Into<String>) -> Self {
        Self {
            asset_id: asset_id.into(),
            market: market.into(),
            ..Self::default()
        }
    }

    /// Creates a book and immediately initializes it from a complete snapshot.
    #[must_use]
    pub fn from_book_snapshot(snapshot: &(impl BookSnapshot + ?Sized)) -> Self {
        let mut book = Self::default();
        book.apply_book_snapshot(snapshot);
        book
    }

    /// Replaces all levels and snapshot metadata from a WebSocket or REST snapshot.
    ///
    /// A WebSocket snapshot has no tick-size field, so an already-known tick size is preserved
    /// when the snapshot is for the same asset and market. Rebinding the book to a different
    /// asset or market clears that old tick size. A REST snapshot always installs its tick size.
    pub fn apply_book_snapshot(&mut self, snapshot: &(impl BookSnapshot + ?Sized)) {
        let same_instrument =
            self.asset_id == snapshot.asset_id() && self.market == snapshot.market();
        let retained_tick_size = if same_instrument {
            self.tick_size
        } else {
            None
        };

        let mut bids = BTreeMap::new();
        let mut asks = BTreeMap::new();
        for level in snapshot.bids() {
            Self::set_level(&mut bids, level.price, level.size);
        }
        for level in snapshot.asks() {
            Self::set_level(&mut asks, level.price, level.size);
        }

        self.asset_id = snapshot.asset_id().to_owned();
        self.market = snapshot.market().to_owned();
        self.timestamp = Some(snapshot.timestamp().to_owned());
        self.tick_size = snapshot.tick_size().or(retained_tick_size);
        self.last_event_hash = Some(snapshot.hash().to_owned());
        self.bids = bids;
        self.asks = asks;
    }

    /// Applies all matching levels from one incremental price-change event.
    ///
    /// Entries for other assets are ignored because a market event can contain changes for both
    /// outcome assets. An event for another market is ignored in full. A zero size removes the
    /// level, including when it is already absent. The returned count is the number of matching
    /// entries applied.
    pub fn apply_price_change(&mut self, event: &PriceChangeEvent) -> usize {
        if event.market != self.market {
            return 0;
        }

        let mut applied = 0;
        for change in &event.price_changes {
            if change.asset_id != self.asset_id {
                continue;
            }

            let levels = match change.side {
                Side::Buy => &mut self.bids,
                Side::Sell => &mut self.asks,
            };
            Self::set_level(levels, change.price, change.size);
            self.last_event_hash = Some(change.hash.clone());
            applied += 1;
        }

        if applied != 0 {
            self.timestamp = Some(event.timestamp.clone());
        }
        applied
    }

    /// Applies a matching tick-size event and returns whether it belonged to this book.
    ///
    /// The old tick size in the event is informational at this layer and is not validated.
    pub fn apply_tick_size_change(&mut self, event: &TickSizeChangeEvent) -> bool {
        if event.asset_id != self.asset_id || event.market != self.market {
            return false;
        }

        self.tick_size = Some(event.new_tick_size);
        self.timestamp = Some(event.timestamp.clone());
        true
    }

    /// Returns the outcome asset identifier represented by this book.
    #[must_use]
    pub fn asset_id(&self) -> &str {
        &self.asset_id
    }

    /// Returns the market condition identifier represented by this book.
    #[must_use]
    pub fn market(&self) -> &str {
        &self.market
    }

    /// Returns the timestamp of the last snapshot or matching incremental event.
    #[must_use]
    pub fn timestamp(&self) -> Option<&str> {
        self.timestamp.as_deref()
    }

    /// Returns the currently known minimum price increment.
    #[must_use]
    pub fn tick_size(&self) -> Option<Price> {
        self.tick_size
    }

    /// Returns the most recently observed hash-bearing snapshot or price change.
    ///
    /// Hash validation and dirty-state handling are intentionally left to the next layer.
    #[must_use]
    pub fn last_event_hash(&self) -> Option<&str> {
        self.last_event_hash.as_deref()
    }

    /// Returns the bid map in ascending key order.
    ///
    /// Use [`OrderBook::bids_by_depth`] for best-to-worst traversal.
    #[must_use]
    pub fn bids(&self) -> &BTreeMap<Price, Size> {
        &self.bids
    }

    /// Returns the ask map in ascending key order.
    ///
    /// This is already the best-to-worst ask order; [`OrderBook::asks_by_depth`] provides
    /// `BookLevel` values directly.
    #[must_use]
    pub fn asks(&self) -> &BTreeMap<Price, Size> {
        &self.asks
    }

    /// Iterates bids from highest price to lowest price.
    pub fn bids_by_depth(&self) -> impl Iterator<Item = BookLevel> + '_ {
        self.bids
            .iter()
            .rev()
            .map(|(&price, &size)| BookLevel { price, size })
    }

    /// Iterates asks from lowest price to highest price.
    pub fn asks_by_depth(&self) -> impl Iterator<Item = BookLevel> + '_ {
        self.asks
            .iter()
            .map(|(&price, &size)| BookLevel { price, size })
    }

    /// Returns the highest-priced bid, including its aggregate size.
    #[must_use]
    pub fn best_bid(&self) -> Option<BookLevel> {
        self.bids
            .last_key_value()
            .map(|(&price, &size)| BookLevel { price, size })
    }

    /// Returns the lowest-priced ask, including its aggregate size.
    #[must_use]
    pub fn best_ask(&self) -> Option<BookLevel> {
        self.asks
            .first_key_value()
            .map(|(&price, &size)| BookLevel { price, size })
    }

    /// Returns `best_ask - best_bid` when both sides exist and the result is non-negative.
    ///
    /// An empty or one-sided book returns `None`. A strictly crossed book also returns `None`
    /// because [`Price`] cannot represent a negative value; use [`OrderBook::is_crossed`] to
    /// distinguish that case. A locked book returns a zero spread and is also reported as crossed
    /// by `is_crossed`.
    #[must_use]
    pub fn spread(&self) -> Option<Price> {
        let best_bid = self.best_bid()?.price.as_scaled();
        let best_ask = self.best_ask()?.price.as_scaled();
        let scaled = best_ask.checked_sub(best_bid)?;
        Price::from_scaled(scaled).ok()
    }

    /// Returns whether both sides exist and `best_bid >= best_ask`.
    ///
    /// Locked books are considered crossed by this convention. Crossed state is retained and
    /// queryable; this data structure never rejects or repairs it.
    #[must_use]
    pub fn is_crossed(&self) -> bool {
        match (self.best_bid(), self.best_ask()) {
            (Some(bid), Some(ask)) => bid.price >= ask.price,
            _ => false,
        }
    }

    /// Returns the combined number of bid and ask price levels.
    #[must_use]
    pub fn level_count(&self) -> usize {
        self.bids.len() + self.asks.len()
    }

    /// Returns whether both sides contain no price levels.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.bids.is_empty() && self.asks.is_empty()
    }

    fn set_level(levels: &mut BTreeMap<Price, Size>, price: Price, size: Size) {
        // Remove first so a numerically equal price with different retained decimal spelling uses
        // the representation from the latest snapshot or update.
        levels.remove(&price);
        if size != Size::ZERO {
            levels.insert(price, size);
        }
    }
}

#[cfg(test)]
mod tests {
    use pm_core::types::events::{PriceChange, PriceChangeEvent, TickSizeChangeEvent};

    use super::*;

    fn price(value: &str) -> Price {
        value.parse().expect("test price must be valid")
    }

    fn size(value: &str) -> Size {
        value.parse().expect("test size must be valid")
    }

    fn level(price_value: &str, size_value: &str) -> BookLevel {
        BookLevel {
            price: price(price_value),
            size: size(size_value),
        }
    }

    fn ws_snapshot(
        asset_id: &str,
        market: &str,
        timestamp: &str,
        hash: &str,
        bids: Vec<BookLevel>,
        asks: Vec<BookLevel>,
    ) -> BookEvent {
        BookEvent {
            asset_id: asset_id.to_owned(),
            market: market.to_owned(),
            bids,
            asks,
            timestamp: timestamp.to_owned(),
            hash: hash.to_owned(),
        }
    }

    fn change(
        asset_id: &str,
        price_value: &str,
        size_value: &str,
        side: Side,
        hash: &str,
    ) -> PriceChange {
        PriceChange {
            asset_id: asset_id.to_owned(),
            price: price(price_value),
            size: size(size_value),
            side,
            hash: hash.to_owned(),
            best_bid: price("0"),
            best_ask: price("1"),
        }
    }

    #[test]
    fn websocket_snapshot_replaces_all_levels_and_preserves_known_tick_size() {
        let mut book = OrderBook::new("asset-a", "market-a");
        assert!(book.apply_tick_size_change(&TickSizeChangeEvent {
            asset_id: "asset-a".to_owned(),
            market: "market-a".to_owned(),
            old_tick_size: price("0.1"),
            new_tick_size: price("0.01"),
            timestamp: "tick-time".to_owned(),
        }));

        book.apply_book_snapshot(&ws_snapshot(
            "asset-a",
            "market-a",
            "snapshot-1",
            "hash-1",
            vec![level("0.3", "10"), level("0.4", "20")],
            vec![level("0.6", "30"), level("0.7", "40")],
        ));
        book.apply_book_snapshot(&ws_snapshot(
            "asset-a",
            "market-a",
            "snapshot-2",
            "hash-2",
            vec![level("0.5", "50")],
            vec![level("0.8", "80")],
        ));

        assert_eq!(book.level_count(), 2);
        assert_eq!(book.bids().get(&price("0.3")), None);
        assert_eq!(book.asks().get(&price("0.6")), None);
        assert_eq!(book.bids().get(&price("0.5")), Some(&size("50")));
        assert_eq!(book.asks().get(&price("0.8")), Some(&size("80")));
        assert_eq!(book.timestamp(), Some("snapshot-2"));
        assert_eq!(book.tick_size(), Some(price("0.01")));
        assert_eq!(book.last_event_hash(), Some("hash-2"));
    }

    #[test]
    fn rest_snapshot_uses_the_shared_reset_path_and_sets_metadata() {
        let snapshot = OrderBookResponse {
            market: "market-rest".to_owned(),
            asset_id: "asset-rest".to_owned(),
            timestamp: "rest-time".to_owned(),
            hash: "rest-hash".to_owned(),
            bids: vec![level("0.2", "2")],
            asks: vec![level("0.9", "9")],
            min_order_size: size("1"),
            tick_size: price("0.01"),
            neg_risk: false,
            last_trade_price: price("0.5"),
        };

        let book = OrderBook::from_book_snapshot(&snapshot);

        assert_eq!(book.asset_id(), "asset-rest");
        assert_eq!(book.market(), "market-rest");
        assert_eq!(book.timestamp(), Some("rest-time"));
        assert_eq!(book.tick_size(), Some(price("0.01")));
        assert_eq!(book.last_event_hash(), Some("rest-hash"));
        assert_eq!(book.level_count(), 2);
    }

    #[test]
    fn price_changes_add_modify_remove_and_ignore_other_assets() {
        let mut book = OrderBook::from_book_snapshot(&ws_snapshot(
            "asset-a",
            "market-a",
            "snapshot-time",
            "snapshot-hash",
            vec![level("0.3", "3"), level("0.4", "4")],
            vec![level("0.6", "6")],
        ));
        let event = PriceChangeEvent {
            market: "market-a".to_owned(),
            price_changes: vec![
                change("asset-a", "0.5", "5", Side::Buy, "hash-add"),
                change("asset-a", "0.6", "60", Side::Sell, "hash-modify"),
                change("asset-a", "0.3", "0", Side::Buy, "hash-remove"),
                change("asset-b", "0.9", "99", Side::Sell, "hash-other"),
            ],
            timestamp: "change-time".to_owned(),
        };

        assert_eq!(book.apply_price_change(&event), 3);
        assert_eq!(book.bids().get(&price("0.5")), Some(&size("5")));
        assert_eq!(book.asks().get(&price("0.6")), Some(&size("60")));
        assert_eq!(book.bids().get(&price("0.3")), None);
        assert_eq!(book.asks().get(&price("0.9")), None);
        assert_eq!(book.timestamp(), Some("change-time"));
        assert_eq!(book.last_event_hash(), Some("hash-remove"));
    }

    #[test]
    fn zero_size_removal_of_missing_level_is_idempotent() {
        let mut book = OrderBook::new("asset-a", "market-a");
        let removal = PriceChangeEvent {
            market: "market-a".to_owned(),
            price_changes: vec![change(
                "asset-a",
                "0.42",
                "0.000000",
                Side::Buy,
                "remove-hash",
            )],
            timestamp: "remove-time".to_owned(),
        };

        assert_eq!(book.apply_price_change(&removal), 1);
        assert_eq!(book.apply_price_change(&removal), 1);
        assert!(book.is_empty());
        assert_eq!(book.timestamp(), Some("remove-time"));
        assert_eq!(book.last_event_hash(), Some("remove-hash"));
    }

    #[test]
    fn empty_snapshot_clears_book_and_has_no_top_or_spread() {
        let mut book = OrderBook::from_book_snapshot(&ws_snapshot(
            "asset-a",
            "market-a",
            "full",
            "hash-full",
            vec![level("0.4", "4")],
            vec![level("0.6", "6")],
        ));

        book.apply_book_snapshot(&ws_snapshot(
            "asset-a",
            "market-a",
            "empty",
            "hash-empty",
            vec![],
            vec![],
        ));

        assert!(book.is_empty());
        assert_eq!(book.level_count(), 0);
        assert_eq!(book.best_bid(), None);
        assert_eq!(book.best_ask(), None);
        assert_eq!(book.spread(), None);
        assert!(!book.is_crossed());
    }

    #[test]
    fn one_sided_books_have_no_spread() {
        let mut book = OrderBook::from_book_snapshot(&ws_snapshot(
            "asset-a",
            "market-a",
            "bid-only",
            "hash-bid",
            vec![level("0.4", "4")],
            vec![],
        ));

        assert_eq!(book.best_bid(), Some(level("0.4", "4")));
        assert_eq!(book.best_ask(), None);
        assert_eq!(book.spread(), None);

        book.apply_book_snapshot(&ws_snapshot(
            "asset-a",
            "market-a",
            "ask-only",
            "hash-ask",
            vec![],
            vec![level("0.6", "6")],
        ));
        assert_eq!(book.best_bid(), None);
        assert_eq!(book.best_ask(), Some(level("0.6", "6")));
        assert_eq!(book.spread(), None);
    }

    #[test]
    fn best_prices_spread_and_depth_order_are_numeric() {
        let book = OrderBook::from_book_snapshot(&ws_snapshot(
            "asset-a",
            "market-a",
            "ordered",
            "hash-ordered",
            vec![level("0.2", "2"), level("0.50", "5"), level("0.4", "4")],
            vec![level("0.8", "8"), level("0.60", "6"), level("0.7", "7")],
        ));

        assert_eq!(book.best_bid(), Some(level("0.50", "5")));
        assert_eq!(book.best_ask(), Some(level("0.60", "6")));
        assert_eq!(book.spread(), Some(price("0.1")));

        let bid_prices: Vec<_> = book
            .bids_by_depth()
            .map(|book_level| book_level.price)
            .collect();
        let ask_prices: Vec<_> = book
            .asks_by_depth()
            .map(|book_level| book_level.price)
            .collect();
        assert_eq!(bid_prices, vec![price("0.5"), price("0.4"), price("0.2")]);
        assert_eq!(ask_prices, vec![price("0.6"), price("0.7"), price("0.8")]);
    }

    #[test]
    fn crossed_and_locked_books_remain_queryable() {
        let mut book = OrderBook::from_book_snapshot(&ws_snapshot(
            "asset-a",
            "market-a",
            "crossed",
            "hash-crossed",
            vec![level("0.7", "7")],
            vec![level("0.6", "6")],
        ));

        assert_eq!(book.best_bid(), Some(level("0.7", "7")));
        assert_eq!(book.best_ask(), Some(level("0.6", "6")));
        assert!(book.is_crossed());
        assert_eq!(book.spread(), None);

        book.apply_book_snapshot(&ws_snapshot(
            "asset-a",
            "market-a",
            "locked",
            "hash-locked",
            vec![level("0.6", "7")],
            vec![level("0.60", "6")],
        ));
        assert!(book.is_crossed());
        assert_eq!(book.spread(), Some(Price::ZERO));
    }

    #[test]
    fn tick_updates_are_scoped_and_do_not_discard_the_last_hash() {
        let mut book = OrderBook::from_book_snapshot(&ws_snapshot(
            "asset-a",
            "market-a",
            "snapshot-time",
            "snapshot-hash",
            vec![],
            vec![],
        ));
        let matching = TickSizeChangeEvent {
            asset_id: "asset-a".to_owned(),
            market: "market-a".to_owned(),
            old_tick_size: price("0.01"),
            new_tick_size: price("0.001"),
            timestamp: "tick-time".to_owned(),
        };

        assert!(book.apply_tick_size_change(&matching));
        assert_eq!(book.tick_size(), Some(price("0.001")));
        assert_eq!(book.timestamp(), Some("tick-time"));
        assert_eq!(book.last_event_hash(), Some("snapshot-hash"));

        let other_asset = TickSizeChangeEvent {
            asset_id: "asset-b".to_owned(),
            new_tick_size: price("0.1"),
            ..matching
        };
        assert!(!book.apply_tick_size_change(&other_asset));
        assert_eq!(book.tick_size(), Some(price("0.001")));
        assert_eq!(book.timestamp(), Some("tick-time"));
    }

    #[test]
    fn zero_sized_snapshot_levels_are_not_retained() {
        let book = OrderBook::from_book_snapshot(&ws_snapshot(
            "asset-a",
            "market-a",
            "snapshot-time",
            "snapshot-hash",
            vec![level("0.4", "0"), level("0.5", "5")],
            vec![level("0.6", "0.000000")],
        ));

        assert_eq!(book.level_count(), 1);
        assert_eq!(book.best_bid(), Some(level("0.5", "5")));
        assert_eq!(book.best_ask(), None);
    }
}
