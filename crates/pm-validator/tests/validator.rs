use std::cmp::Reverse;
use std::str::FromStr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use pm_core::types::rest::OrderBookResponse;
use pm_core::types::{BookLevel, Price, Size};
use pm_orderbook::generate_orderbook_summary_hash;
use pm_validator::{
    HistoryTracker, JsonlWriter, MirrorValidator, RedisReadError, RedisViewPayload,
    RedisViewReadFuture, RedisViewReader, ReportKind, RestBookReadError, RestBookReadFuture,
    RestBookReader, StateTransition, ValidatorConfig, Verdict,
};
use serde_json::{json, Value};

const ASSET: &str = "asset-1";
const MARKET: &str = "condition-1";

#[derive(Clone)]
struct StubRedis {
    result: Result<RedisViewPayload, RedisReadError>,
    calls: Arc<AtomicUsize>,
}

impl StubRedis {
    fn returning(result: Result<RedisViewPayload, RedisReadError>) -> Self {
        Self {
            result,
            calls: Arc::new(AtomicUsize::new(0)),
        }
    }
}

impl RedisViewReader for StubRedis {
    fn read_view<'a>(&'a self, _asset_id: &'a str) -> RedisViewReadFuture<'a> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let result = self.result.clone();
        Box::pin(async move { result })
    }
}

#[derive(Clone)]
struct StubRest {
    result: Result<OrderBookResponse, RestBookReadError>,
    calls: Arc<AtomicUsize>,
}

impl StubRest {
    fn returning(result: Result<OrderBookResponse, RestBookReadError>) -> Self {
        Self {
            result,
            calls: Arc::new(AtomicUsize::new(0)),
        }
    }
}

impl RestBookReader for StubRest {
    fn get_book<'a>(&'a self, _asset_id: &'a str) -> RestBookReadFuture<'a> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let result = self.result.clone();
        Box::pin(async move { result })
    }
}

fn validator(
    view: Result<RedisViewPayload, RedisReadError>,
    rest: Result<OrderBookResponse, RestBookReadError>,
    freshness_ms: u64,
    race_ms: u64,
) -> MirrorValidator<StubRedis, StubRest> {
    MirrorValidator::new(
        StubRedis::returning(view),
        StubRest::returning(rest),
        ValidatorConfig {
            freshness_limit: Duration::from_millis(freshness_ms),
            race_tolerance: Duration::from_millis(race_ms),
        },
    )
    .expect("test validator config is valid")
}

fn level(price: &str, size: &str) -> BookLevel {
    BookLevel {
        price: Price::from_str(price).expect("valid test price"),
        size: Size::from_str(size).expect("valid test size"),
    }
}

fn signed_book(timestamp: u64, bid_size: &str) -> OrderBookResponse {
    let mut book = OrderBookResponse {
        market: MARKET.to_owned(),
        asset_id: ASSET.to_owned(),
        timestamp: timestamp.to_string(),
        hash: String::new(),
        bids: vec![level("0.49", bid_size)],
        asks: vec![level("0.51", "8")],
        min_order_size: Size::from_str("1").expect("valid minimum order size"),
        tick_size: Price::from_str("0.01").expect("valid tick size"),
        neg_risk: false,
        last_trade_price: Some(
            Price::from_str("0.5")
                .expect("valid last trade price")
                .into(),
        ),
    };
    book.hash = generate_orderbook_summary_hash(&book).expect("test REST book must be hashable");
    book
}

fn synced_view(book: &OrderBookResponse, published_at_ms: u64) -> RedisViewPayload {
    let mut bids = book.bids.clone();
    bids.sort_by_key(|level| Reverse(level.price));
    let mut asks = book.asks.clone();
    asks.sort_by_key(|level| level.price);
    let best_bid = bids.first().copied();
    let best_ask = asks.first().copied();
    let spread = best_bid.zip(best_ask).and_then(|(bid, ask)| {
        ask.price
            .as_scaled()
            .checked_sub(bid.price.as_scaled())
            .and_then(|value| Price::from_scaled(value).ok())
    });
    RedisViewPayload {
        top_json: Some(
            json!({
                "schema_version": 1,
                "view_version": 42,
                "asset_id": book.asset_id,
                "condition_id": book.market,
                "timestamp": book.timestamp,
                "published_at_ms": published_at_ms,
                "sync_state": "Synced",
                "sync_reason": null,
                "dirty_for_ms": null,
                "last_verified_hash": book.hash,
                "best_bid": best_bid,
                "best_ask": best_ask,
                "spread": spread,
            })
            .to_string(),
        ),
        snapshot_json: Some(
            json!({
                "schema_version": 1,
                "view_version": 42,
                "asset_id": book.asset_id,
                "condition_id": book.market,
                "timestamp": book.timestamp,
                "published_at_ms": published_at_ms,
                "sync_state": "Synced",
                "last_verified_hash": book.hash,
                "bids": bids,
                "asks": asks,
            })
            .to_string(),
        ),
    }
}

fn dirty_view(book: &OrderBookResponse, published_at_ms: u64) -> RedisViewPayload {
    let mut view = synced_view(book, published_at_ms);
    let mut top: Value =
        serde_json::from_str(view.top_json.as_deref().expect("top exists")).expect("valid top");
    top["sync_state"] = json!("Dirty");
    top["sync_reason"] = json!({"kind": "disconnected"});
    top["dirty_for_ms"] = json!(250);
    top["last_verified_hash"] = Value::Null;
    view.top_json = Some(top.to_string());
    view
}

fn pending_view(book: &OrderBookResponse, published_at_ms: u64) -> RedisViewPayload {
    let mut view = synced_view(book, published_at_ms);
    let mut top: Value =
        serde_json::from_str(view.top_json.as_deref().expect("top exists")).expect("valid top");
    top["sync_state"] = json!("Pending");
    top["sync_reason"] = json!({
        "kind": "batch_pending",
        "timestamp": book.timestamp,
        "expected_hash": book.hash,
    });
    top["last_verified_hash"] = Value::Null;
    view.top_json = Some(top.to_string());
    view.snapshot_json = None;
    view
}

fn change_view_bid_size(view: &mut RedisViewPayload, size: &str) {
    let mut top: Value =
        serde_json::from_str(view.top_json.as_deref().expect("top exists")).expect("valid top");
    let mut snapshot: Value =
        serde_json::from_str(view.snapshot_json.as_deref().expect("snapshot exists"))
            .expect("valid snapshot");
    top["best_bid"]["size"] = json!(size);
    snapshot["bids"][0]["size"] = json!(size);
    view.top_json = Some(top.to_string());
    view.snapshot_json = Some(snapshot.to_string());
}

#[tokio::test]
async fn injected_exact_requires_full_depth_top_and_three_way_hash_agreement() {
    let book = signed_book(10_000, "9");
    let outcome = validator(Ok(synced_view(&book, 10_050)), Ok(book.clone()), 1_000, 200)
        .validate_asset_at(ASSET, 10_100)
        .await;

    assert_eq!(outcome.verdict, Verdict::Exact);
    assert!(outcome.reason_codes.is_empty());
    assert!(outcome.diff.levels.is_empty());
    assert_eq!(
        outcome.hashes.view_top_hash.as_deref(),
        Some(book.hash.as_str())
    );
    assert_eq!(
        outcome.hashes.rest_calculated_hash.as_deref(),
        Some(book.hash.as_str())
    );
    assert_eq!(outcome.hashes.all_three_match, Some(true));
}

#[tokio::test]
async fn injected_drift_marks_synced_but_different_view_as_critical() {
    let book = signed_book(10_000, "9");
    let mut view = synced_view(&book, 10_050);
    change_view_bid_size(&mut view, "7");
    let outcome = validator(Ok(view), Ok(book), 1_000, 200)
        .validate_asset_at(ASSET, 10_100)
        .await;

    assert_eq!(outcome.verdict, Verdict::Drift);
    assert!(outcome
        .reason_codes
        .iter()
        .any(|reason| reason == "full_depth_mismatch"));
    assert_eq!(outcome.diff.levels.len(), 1);
    assert_eq!(outcome.diff.levels[0].view_size.as_deref(), Some("7"));
    assert_eq!(outcome.diff.levels[0].rest_size.as_deref(), Some("9"));
}

#[tokio::test]
async fn injected_view_dirty_preserves_daemon_self_knowledge() {
    let book = signed_book(10_000, "9");
    let outcome = validator(Ok(dirty_view(&book, 10_050)), Ok(book), 1_000, 200)
        .validate_asset_at(ASSET, 10_100)
        .await;

    assert_eq!(outcome.verdict, Verdict::ViewDirty);
    assert!(outcome
        .reason_codes
        .iter()
        .any(|reason| reason == "view_reported_dirty"));
}

#[tokio::test]
async fn injected_pending_batch_fails_closed_without_reading_snapshot() {
    let book = signed_book(10_000, "9");
    let outcome = validator(Ok(pending_view(&book, 10_050)), Ok(book), 1_000, 200)
        .validate_asset_at(ASSET, 10_100)
        .await;

    assert_eq!(outcome.verdict, Verdict::ViewDirty);
    assert!(outcome
        .reason_codes
        .iter()
        .any(|reason| reason == "view_batch_pending"));
}

#[tokio::test]
async fn injected_view_stale_is_not_mislabeled_as_drift() {
    let book = signed_book(1_000, "9");
    let outcome = validator(Ok(synced_view(&book, 1_050)), Ok(book), 2_000, 200)
        .validate_asset_at(ASSET, 10_000)
        .await;

    assert_eq!(outcome.verdict, Verdict::ViewStale);
    assert!(outcome
        .reason_codes
        .iter()
        .any(|reason| reason.ends_with("_stale")));
}

#[tokio::test]
async fn injected_unavailable_records_rest_failure_without_retry() {
    let book = signed_book(10_000, "9");
    let redis = StubRedis::returning(Ok(synced_view(&book, 10_050)));
    let rest = StubRest::returning(Err(RestBookReadError::Transport(
        "injected outage".to_owned(),
    )));
    let redis_calls = Arc::clone(&redis.calls);
    let rest_calls = Arc::clone(&rest.calls);
    let validator = MirrorValidator::new(
        redis,
        rest,
        ValidatorConfig {
            freshness_limit: Duration::from_millis(1_000),
            race_tolerance: Duration::from_millis(200),
        },
    )
    .expect("valid config");

    let outcome = validator.validate_asset_at(ASSET, 10_100).await;

    assert_eq!(outcome.verdict, Verdict::Unavailable);
    assert_eq!(redis_calls.load(Ordering::SeqCst), 1);
    assert_eq!(rest_calls.load(Ordering::SeqCst), 1);
    assert_eq!(outcome.source_errors.len(), 1);
}

#[tokio::test]
async fn injected_unavailable_covers_redis_read_failure() {
    let book = signed_book(10_000, "9");
    let outcome = validator(
        Err(RedisReadError("injected Redis outage".to_owned())),
        Ok(book),
        1_000,
        200,
    )
    .validate_asset_at(ASSET, 10_100)
    .await;

    assert_eq!(outcome.verdict, Verdict::Unavailable);
    assert!(outcome
        .reason_codes
        .iter()
        .any(|reason| reason == "redis_read_failed"));
    assert_eq!(
        outcome.source_errors[0].source,
        pm_validator::SourceKind::Redis
    );
}

#[tokio::test]
async fn injected_race_inconclusive_requires_nonzero_timestamp_delta_inside_window() {
    let view_book = signed_book(10_000, "7");
    let rest_book = signed_book(10_100, "9");
    let outcome = validator(
        Ok(synced_view(&view_book, 10_050)),
        Ok(rest_book),
        1_000,
        200,
    )
    .validate_asset_at(ASSET, 10_150)
    .await;

    assert_eq!(outcome.verdict, Verdict::RaceInconclusive);
    assert_eq!(outcome.timestamp_delta_ms, Some(100));
    assert!(outcome
        .reason_codes
        .iter()
        .any(|reason| reason == "within_race_tolerance"));
}

#[tokio::test]
async fn injected_view_lag_between_race_and_freshness_is_view_stale() {
    let view_book = signed_book(10_000, "7");
    let rest_book = signed_book(16_000, "9");
    let outcome = validator(
        Ok(synced_view(&view_book, 16_500)),
        Ok(rest_book),
        8_000,
        5_000,
    )
    .validate_asset_at(ASSET, 17_000)
    .await;

    assert_eq!(outcome.verdict, Verdict::ViewStale);
    assert_eq!(outcome.timestamp_delta_ms, Some(6_000));
    assert!(outcome
        .reason_codes
        .iter()
        .any(|reason| reason == "view_lags_rest_between_race_and_freshness"));
    assert!(outcome
        .reason_codes
        .iter()
        .any(|reason| reason == "full_depth_mismatch"));
}

#[tokio::test]
async fn injected_future_rest_cannot_prove_view_lag() {
    let view_book = signed_book(11_000, "7");
    let rest_book = signed_book(18_000, "9");
    let outcome = validator(
        Ok(synced_view(&view_book, 16_500)),
        Ok(rest_book),
        8_000,
        5_000,
    )
    .validate_asset_at(ASSET, 17_000)
    .await;

    assert_eq!(outcome.verdict, Verdict::Unavailable);
    assert!(outcome
        .reason_codes
        .iter()
        .any(|reason| reason == "rest_timestamp_in_future"));
    assert!(!outcome
        .reason_codes
        .iter()
        .any(|reason| reason == "view_lags_rest_between_race_and_freshness"));
}

#[tokio::test]
async fn injected_newer_view_outside_race_window_remains_drift() {
    let view_book = signed_book(16_000, "7");
    let rest_book = signed_book(10_000, "9");
    let outcome = validator(
        Ok(synced_view(&view_book, 16_500)),
        Ok(rest_book),
        8_000,
        5_000,
    )
    .validate_asset_at(ASSET, 17_000)
    .await;

    assert_eq!(outcome.verdict, Verdict::Drift);
    assert_eq!(outcome.timestamp_delta_ms, Some(6_000));
    assert!(!outcome
        .reason_codes
        .iter()
        .any(|reason| reason == "view_lags_rest_between_race_and_freshness"));
}

#[tokio::test]
async fn race_and_freshness_boundaries_are_both_inclusive() {
    let view_book = signed_book(10_000, "7");
    let at_race = validator(
        Ok(synced_view(&view_book, 17_500)),
        Ok(signed_book(15_000, "9")),
        8_000,
        5_000,
    )
    .validate_asset_at(ASSET, 18_000)
    .await;
    let at_freshness = validator(
        Ok(synced_view(&view_book, 17_500)),
        Ok(signed_book(18_000, "9")),
        8_000,
        5_000,
    )
    .validate_asset_at(ASSET, 18_000)
    .await;

    assert_eq!(at_race.timestamp_delta_ms, Some(5_000));
    assert_eq!(at_race.verdict, Verdict::RaceInconclusive);
    assert_eq!(at_freshness.timestamp_delta_ms, Some(8_000));
    assert_eq!(at_freshness.verdict, Verdict::ViewStale);
}

#[tokio::test]
async fn exchange_age_inside_the_gap_does_not_override_exact_or_same_timestamp_drift() {
    let book = signed_book(10_000, "9");
    let exact = validator(
        Ok(synced_view(&book, 16_500)),
        Ok(book.clone()),
        8_000,
        5_000,
    )
    .validate_asset_at(ASSET, 17_000)
    .await;
    let mut different_view = synced_view(&book, 16_500);
    change_view_bid_size(&mut different_view, "7");
    let drift = validator(Ok(different_view), Ok(book), 8_000, 5_000)
        .validate_asset_at(ASSET, 17_000)
        .await;

    assert_eq!(exact.verdict, Verdict::Exact);
    assert_eq!(drift.timestamp_delta_ms, Some(0));
    assert_eq!(drift.verdict, Verdict::Drift);
}

#[tokio::test]
async fn synced_top_with_missing_snapshot_is_drift_not_self_reported_dirty() {
    let book = signed_book(10_000, "9");
    let mut view = synced_view(&book, 10_050);
    view.snapshot_json = None;
    let outcome = validator(Ok(view), Ok(book), 1_000, 200)
        .validate_asset_at(ASSET, 10_100)
        .await;

    assert_eq!(outcome.verdict, Verdict::Drift);
    assert!(outcome
        .reason_codes
        .iter()
        .any(|reason| reason == "synced_view_snapshot_unusable"));
}

#[tokio::test]
async fn internally_unverifiable_rest_reference_is_unavailable_not_daemon_drift() {
    let valid_book = signed_book(10_000, "9");
    let mut invalid_rest = valid_book.clone();
    invalid_rest.hash = "not-the-calculated-hash".to_owned();
    let outcome = validator(
        Ok(synced_view(&valid_book, 10_050)),
        Ok(invalid_rest),
        1_000,
        200,
    )
    .validate_asset_at(ASSET, 10_100)
    .await;

    assert_eq!(outcome.verdict, Verdict::Unavailable);
    assert_eq!(outcome.hashes.rest_reported_calculated_match, Some(false));
}

#[tokio::test]
async fn append_only_history_keeps_drift_after_later_exact_recovery() {
    let book = signed_book(10_000, "9");
    let mut drift_view = synced_view(&book, 10_000);
    change_view_bid_size(&mut drift_view, "7");
    let drift = validator(Ok(drift_view), Ok(book.clone()), 5_000, 200)
        .validate_asset_at(ASSET, 10_000)
        .await;
    let exact = validator(Ok(synced_view(&book, 11_000)), Ok(book), 5_000, 200)
        .validate_asset_at(ASSET, 11_000)
        .await;

    let mut history = HistoryTracker::new("run-test", 10_000);
    let drift_event = history.record(1, drift);
    let exact_event = history.record(2, exact);
    let summary = history.summary(12_000, 2, ReportKind::Final);

    assert_eq!(drift_event.outcome.verdict, Verdict::Drift);
    assert_eq!(exact_event.outcome.verdict, Verdict::Exact);
    assert_eq!(
        exact_event.continuity.transition,
        StateTransition::Recovered
    );
    assert_eq!(exact_event.continuity.recovered_from, Some(Verdict::Drift));
    assert_eq!(summary.counts.drift, 1);
    assert_eq!(summary.counts.exact, 1);
    assert_eq!(summary.true_drift_episodes, 1);
    assert_eq!(summary.longest_true_drift_ms, 1_000);
    assert!(!summary.soak.pass);

    let mut writer = JsonlWriter::new(Vec::new());
    writer
        .write_record(&drift_event)
        .expect("write drift event");
    writer
        .write_record(&exact_event)
        .expect("write exact event");
    writer.write_record(&summary).expect("write final summary");
    let output = String::from_utf8(writer.into_inner()).expect("JSONL is UTF-8");
    let records = output.lines().collect::<Vec<_>>();
    assert_eq!(records.len(), 3);
    assert_eq!(
        serde_json::from_str::<Value>(records[0]).expect("valid event JSON")["verdict"],
        "DRIFT"
    );
    assert_eq!(
        serde_json::from_str::<Value>(records[1]).expect("valid event JSON")["verdict"],
        "EXACT"
    );
    assert_eq!(
        serde_json::from_str::<Value>(records[2]).expect("valid summary JSON")["counts"]["drift"],
        1
    );
}
