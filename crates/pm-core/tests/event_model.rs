use std::fmt::Debug;

use pm_core::types::events::{MarketEvent, MarketEventFrame, Side};
use pm_core::types::rest::OrderBookResponse;
use pm_core::types::{LastTradePrice, ParseFixedPointError, Price, Size};
use serde::de::DeserializeOwned;
use serde::Serialize;

const BOOK: &str = include_str!("fixtures/book.json");
const PRICE_CHANGE: &str = include_str!("fixtures/price_change.json");
const TICK_SIZE_CHANGE: &str = include_str!("fixtures/tick_size_change.json");
const BEST_BID_ASK: &str = include_str!("fixtures/best_bid_ask.json");
const LAST_TRADE_PRICE: &str = include_str!("fixtures/last_trade_price.json");
const REST_BOOK: &str = include_str!("fixtures/rest_book.json");
const REST_BOOK_EMPTY_LAST_TRADE: &str = include_str!("fixtures/rest_book_empty_last_trade.json");
const MARKET_EVENT_BATCH: &str = include_str!("fixtures/market_event_batch.json");

fn parse_and_assert_lossless_json_roundtrip<T>(fixture: &str) -> T
where
    T: DeserializeOwned + Serialize + PartialEq + Debug,
{
    let parsed: T = serde_json::from_str(fixture).expect("fixture must deserialize");
    let serialized = serde_json::to_string(&parsed).expect("model must serialize");

    let original_json: serde_json::Value =
        serde_json::from_str(fixture).expect("fixture must be valid JSON");
    let serialized_json: serde_json::Value =
        serde_json::from_str(&serialized).expect("serialized model must be valid JSON");
    assert_eq!(original_json, serialized_json);

    let reparsed: T = serde_json::from_str(&serialized).expect("serialized model must deserialize");
    assert_eq!(parsed, reparsed);
    parsed
}

#[test]
fn parses_book_event_fixture_and_roundtrips() {
    let event: MarketEvent = parse_and_assert_lossless_json_roundtrip(BOOK);
    let MarketEvent::Book(book) = event else {
        panic!("expected book event");
    };

    assert_eq!(book.bids.len(), 2);
    assert_eq!(book.asks.len(), 2);
    assert_eq!(book.bids[0].price.to_string(), "0.08");
    assert_eq!(book.bids[0].size.to_string(), "33343.4");

    let frame: MarketEventFrame = parse_and_assert_lossless_json_roundtrip(BOOK);
    assert!(matches!(
        frame,
        MarketEventFrame::Single(MarketEvent::Book(_))
    ));
}

#[test]
fn parses_price_change_fixture_and_roundtrips() {
    let event: MarketEvent = parse_and_assert_lossless_json_roundtrip(PRICE_CHANGE);
    let MarketEvent::PriceChange(change) = event else {
        panic!("expected price_change event");
    };

    assert_eq!(change.price_changes.len(), 2);
    assert_eq!(change.price_changes[0].side, Side::Buy);
    assert_eq!(change.price_changes[1].side, Side::Sell);
    assert_eq!(change.price_changes[1].size, Size::ZERO);
}

#[test]
fn parses_tick_size_change_fixture_and_roundtrips() {
    let event: MarketEvent = parse_and_assert_lossless_json_roundtrip(TICK_SIZE_CHANGE);
    let MarketEvent::TickSizeChange(change) = event else {
        panic!("expected tick_size_change event");
    };

    assert_eq!(change.old_tick_size.to_string(), "0.01");
    assert_eq!(change.new_tick_size.to_string(), "0.001");
}

#[test]
fn parses_best_bid_ask_fixture_and_roundtrips() {
    let event: MarketEvent = parse_and_assert_lossless_json_roundtrip(BEST_BID_ASK);
    let MarketEvent::BestBidAsk(update) = event else {
        panic!("expected best_bid_ask event");
    };

    assert_eq!(update.best_bid.to_string(), "0.73");
    assert_eq!(update.best_ask.to_string(), "0.77");
    assert_eq!(update.spread.to_string(), "0.04");
}

#[test]
fn parses_last_trade_price_fixture_and_roundtrips() {
    let event: MarketEvent = parse_and_assert_lossless_json_roundtrip(LAST_TRADE_PRICE);
    let MarketEvent::LastTradePrice(trade) = event else {
        panic!("expected last_trade_price event");
    };

    assert_eq!(trade.price.to_string(), "0.456");
    assert_eq!(trade.size.to_string(), "219.217767");
    assert_eq!(trade.side, Side::Buy);
    assert!(trade.transaction_hash.is_some());
}

#[test]
fn event_trade_prices_produce_lossless_summary_candidates() {
    let candidates =
        LastTradePrice::candidates_from_event_price("0.79".parse().expect("test price must parse"));
    assert_eq!(serde_json::to_string(&candidates[0]).unwrap(), "\"0.790\"");
    assert_eq!(serde_json::to_string(&candidates[1]).unwrap(), "\"0.210\"");

    let short: LastTradePrice = "0.79".parse::<Price>().unwrap().into();
    assert_eq!(short, candidates[0]);
    assert!(!short.wire_eq(candidates[0]));

    let precise =
        LastTradePrice::from_event_price("0.1234".parse().expect("test price must parse"));
    assert_eq!(serde_json::to_string(&precise).unwrap(), "\"0.1234\"");
}

#[test]
fn parses_rest_book_fixture_and_roundtrips() {
    let book: OrderBookResponse = parse_and_assert_lossless_json_roundtrip(REST_BOOK);

    assert_eq!(book.bids.len(), 2);
    assert_eq!(book.asks.len(), 2);
    assert_eq!(book.min_order_size.to_string(), "1");
    assert_eq!(book.tick_size.to_string(), "0.01");
    assert_eq!(
        book.last_trade_price
            .and_then(LastTradePrice::price)
            .expect("fixture has a last trade price")
            .to_string(),
        "0.45"
    );
    assert!(!book.neg_risk);
}

#[test]
fn parses_empty_rest_last_trade_price_and_preserves_missing_distinction() {
    let book: OrderBookResponse =
        parse_and_assert_lossless_json_roundtrip(REST_BOOK_EMPTY_LAST_TRADE);
    assert_eq!(book.last_trade_price, Some(LastTradePrice::Empty));

    let mut missing_json: serde_json::Value =
        serde_json::from_str(REST_BOOK_EMPTY_LAST_TRADE).expect("fixture must be valid JSON");
    missing_json
        .as_object_mut()
        .expect("fixture must be an object")
        .remove("last_trade_price");
    let missing: OrderBookResponse =
        serde_json::from_value(missing_json).expect("missing optional field must deserialize");
    assert_eq!(missing.last_trade_price, None);
    assert!(!serde_json::to_value(missing)
        .expect("model must serialize")
        .as_object()
        .expect("model must serialize as an object")
        .contains_key("last_trade_price"));
}

#[test]
fn parses_empty_websocket_book_last_trade_price_and_roundtrips() {
    let mut fixture: serde_json::Value =
        serde_json::from_str(REST_BOOK_EMPTY_LAST_TRADE).expect("fixture must be valid JSON");
    fixture
        .as_object_mut()
        .expect("fixture must be an object")
        .insert(
            "event_type".to_owned(),
            serde_json::Value::String("book".to_owned()),
        );
    let fixture = serde_json::to_string(&fixture).expect("fixture must serialize");

    let event: MarketEvent = parse_and_assert_lossless_json_roundtrip(&fixture);
    let MarketEvent::Book(book) = event else {
        panic!("expected book event");
    };
    assert_eq!(book.last_trade_price, Some(LastTradePrice::Empty));
}

#[test]
fn parses_array_websocket_frame_and_roundtrips() {
    let frame: MarketEventFrame = parse_and_assert_lossless_json_roundtrip(MARKET_EVENT_BATCH);
    let MarketEventFrame::Batch(events) = frame else {
        panic!("expected event batch");
    };

    assert_eq!(events.len(), 2);
    assert!(matches!(events[0], MarketEvent::TickSizeChange(_)));
    assert!(matches!(events[1], MarketEvent::BestBidAsk(_)));
}

#[test]
fn price_parses_boundaries_and_preserves_decimal_spelling() {
    for (input, scaled, decimal_places) in [
        ("0", 0, 0),
        ("1", 1_000_000, 0),
        ("0.001", 1_000, 3),
        ("0.5", 500_000, 1),
        ("0.50", 500_000, 2),
        ("0.500000", 500_000, 6),
    ] {
        let price: Price = input.parse().expect("valid price");
        assert_eq!(price.as_scaled(), scaled);
        assert_eq!(price.decimal_places(), decimal_places);
        assert_eq!(price.to_string(), input);

        let json = serde_json::to_string(&price).expect("price must serialize");
        assert_eq!(json, format!("\"{input}\""));
        assert_eq!(serde_json::from_str::<Price>(&json).unwrap(), price);
    }

    assert_eq!(".48".parse::<Price>().unwrap().to_string(), ".48");
    assert_eq!("00.50".parse::<Price>().unwrap().to_string(), "00.50");
    assert_eq!(Price::from_scaled(500_000).unwrap().to_string(), "0.5");
    let short = "0.5".parse::<Price>().unwrap();
    let padded = "0.50".parse::<Price>().unwrap();
    assert_eq!(short, padded);
    assert!(short.wire_eq(short));
    assert!(!short.wire_eq(padded));
    assert!(!padded.wire_eq(".50".parse().unwrap()));
}

#[test]
fn size_parses_boundaries_and_preserves_decimal_spelling() {
    for (input, scaled) in [
        ("0", 0),
        ("1", 1_000_000),
        ("0.001", 1_000),
        ("219.217767", 219_217_767),
        ("18446744073709.551615", u64::MAX),
    ] {
        let size: Size = input.parse().expect("valid size");
        assert_eq!(size.as_scaled(), scaled);
        assert_eq!(size.to_string(), input);
    }

    assert_eq!(Size::from_scaled(219_217_767).to_string(), "219.217767");
}

#[test]
fn invalid_fixed_point_inputs_return_errors() {
    for input in ["", ".", "0.", "abc", "+0.1", "0.1.2", " 0.1", "0.1 "] {
        assert!(input.parse::<Price>().is_err(), "{input:?} must be invalid");
        assert!(input.parse::<Size>().is_err(), "{input:?} must be invalid");
    }

    assert_eq!(
        "-0.1".parse::<Price>().unwrap_err(),
        ParseFixedPointError::Negative
    );
    assert!(matches!(
        "0.0000001".parse::<Price>().unwrap_err(),
        ParseFixedPointError::TooManyFractionalDigits { actual: 7 }
    ));
    assert_eq!(
        "1.000001".parse::<Price>().unwrap_err(),
        ParseFixedPointError::PriceOutOfRange
    );
    assert_eq!(
        "18446744073709.551616".parse::<Size>().unwrap_err(),
        ParseFixedPointError::Overflow
    );
    assert!(serde_json::from_str::<Price>("0.5").is_err());
    assert!(serde_json::from_str::<Size>("1").is_err());
}
