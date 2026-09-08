use std::cmp::Reverse;
use std::str::FromStr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use pm_core::types::rest::OrderBookResponse;
use pm_core::types::{BookLevel, Price, Size};
use pm_orderbook::generate_orderbook_summary_hash;
use pm_validator::{
    ContentComparison, HistoryTracker, JsonlWriter, MirrorValidator, RedisReadError,
    RedisViewPayload, RedisViewReadFuture, RedisViewReader, ReportKind, RestBookReadError,
    RestBookReadFuture, RestBookReader, StateTransition, SummaryReport, ValidationOutcome,
    ValidatorConfig, ValidatorConfigError, Verdict, DEFAULT_EXCHANGE_FRESHNESS_MS,
    DEFAULT_PUBLICATION_FRESHNESS_MS, DEFAULT_RACE_TOLERANCE_MS, VIEW_SCHEMA_VERSION,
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
    validator_with_freshness(view, rest, freshness_ms, freshness_ms, race_ms)
}

fn validator_with_freshness(
    view: Result<RedisViewPayload, RedisReadError>,
    rest: Result<OrderBookResponse, RestBookReadError>,
    exchange_freshness_ms: u64,
    publication_freshness_ms: u64,
    race_ms: u64,
) -> MirrorValidator<StubRedis, StubRest> {
    MirrorValidator::new(
        StubRedis::returning(view),
        StubRest::returning(rest),
        ValidatorConfig {
            exchange_freshness_limit: Duration::from_millis(exchange_freshness_ms),
            publication_freshness_limit: Duration::from_millis(publication_freshness_ms),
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

fn signed_multilevel_book(timestamp: u64) -> OrderBookResponse {
    let mut book = signed_book(timestamp, "9");
    book.bids.push(level("0.48", "4"));
    book.asks.push(level("0.52", "6"));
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
        retirement: None,
        top_json: Some(
            json!({
                "schema_version": VIEW_SCHEMA_VERSION,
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
                "schema_version": VIEW_SCHEMA_VERSION,
                "view_version": 42,
                "asset_id": book.asset_id,
                "condition_id": book.market,
                "timestamp": book.timestamp,
                "published_at_ms": published_at_ms,
                "sync_state": "Synced",
                "last_verified_hash": book.hash,
                "verified_ws_hash_chain": [],
                "bids": bids,
                "asks": asks,
            })
            .to_string(),
        ),
        reference_evidence_json: None,
    }
}

fn attach_reference_evidence(
    view: &mut RedisViewPayload,
    book: &OrderBookResponse,
    published_at_ms: u64,
    producer_instance_id: &str,
    root_causal_seq: u64,
) {
    view.reference_evidence_json = Some(
        json!({
            "schema_version": 1,
            "view_version": 42,
            "producer_instance_id": producer_instance_id,
            "asset_id": book.asset_id,
            "condition_id": book.market,
            "published_at_ms": published_at_ms,
            "timestamp": book.timestamp,
            "last_verified_hash": book.hash,
            "recovery_token": {"incarnation": 1, "revision": 1},
            "global_invalidation_epoch": 0,
            "ingress_fence": {"started_at_ms": published_at_ms, "ingress_seq": 1},
            "lineage": {
                "status": {"kind": "complete"},
                "lineage_truncated": false,
                "run_id": producer_instance_id,
                "connection_generation": 1,
                "root_causal_seq": root_causal_seq,
                "tail_causal_seq": root_causal_seq,
                "root_raw_record_id": 1,
                "tail_raw_record_id": 1,
                "max_raw_record_id": 1,
                "raw_gap_epoch": 0,
                "root_state": null,
                "tail_state": null
            },
            "journal": {
                "run_id": producer_instance_id,
                "path": "/var/lib/pm-reference-evidence/crypto-hourly.reference-journal-v1.jsonl",
                "accepted_causal_seq": root_causal_seq,
                "persisted_causal_seq": root_causal_seq,
                "writer_alive": true,
                "raw": {
                    "run_id": producer_instance_id,
                    "base_path": "/var/lib/pm-reference-evidence/crypto-hourly.jsonl",
                    "index_path": "/var/lib/pm-reference-evidence/crypto-hourly.jsonl.index.jsonl",
                    "accepted_record_id": 1,
                    "persisted_record_id": 1,
                    "ingress_started_seq": 1,
                    "ingress_completed_seq": 1,
                    "gap_epoch": 0,
                    "writer_alive": true
                }
            }
        })
        .to_string(),
    );
}

fn set_verified_ws_hash_chain(view: &mut RedisViewPayload, chain: Value) {
    let mut snapshot: Value =
        serde_json::from_str(view.snapshot_json.as_deref().expect("snapshot exists"))
            .expect("valid snapshot");
    snapshot["verified_ws_hash_chain"] = chain;
    view.snapshot_json = Some(snapshot.to_string());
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

fn change_view_deep_bid_size(view: &mut RedisViewPayload, size: &str) {
    let mut snapshot: Value =
        serde_json::from_str(view.snapshot_json.as_deref().expect("snapshot exists"))
            .expect("valid snapshot");
    snapshot["bids"][1]["size"] = json!(size);
    view.snapshot_json = Some(snapshot.to_string());
}

fn outcome_for_asset(
    template: &ValidationOutcome,
    asset_id: &str,
    checked_at_ms: u64,
    verdict: Verdict,
    content_comparison: ContentComparison,
) -> ValidationOutcome {
    let mut outcome = template.clone();
    outcome.asset_id = asset_id.to_owned();
    outcome.started_at_ms = checked_at_ms;
    outcome.checked_at_ms = checked_at_ms;
    outcome.verdict = verdict;
    outcome.content_comparison = content_comparison;
    outcome
}

fn record_round(
    history: &mut HistoryTracker,
    round: u64,
    expected_assets: &[&str],
    outcomes: Vec<ValidationOutcome>,
    catalog_refresh_succeeded: bool,
) -> u64 {
    let started_at_ms = 20_000 + round * 1_000;
    let completed_at_ms = started_at_ms + 100;
    history.begin_round(
        round,
        started_at_ms,
        expected_assets
            .iter()
            .map(|asset| (*asset).to_owned())
            .collect(),
        catalog_refresh_succeeded,
    );
    for outcome in outcomes {
        history.record(round, outcome);
    }
    let _ = history.complete_round(round, completed_at_ms);
    completed_at_ms
}

#[tokio::test]
async fn injected_exact_requires_full_depth_top_and_three_way_hash_agreement() {
    let book = signed_book(10_000, "9");
    let outcome = validator(Ok(synced_view(&book, 10_050)), Ok(book.clone()), 1_000, 200)
        .validate_asset_at(ASSET, 10_100)
        .await;

    assert_eq!(outcome.verdict, Verdict::Exact);
    assert_eq!(outcome.content_comparison, ContentComparison::Exact);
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
async fn original_atomic_retirement_capture_survives_inspection_but_not_reference_serialization() {
    let book = signed_book(10_000, "9");
    let capture = pm_validator::retirement::RetirementAssetObservation {
        lifecycle_token: Some("1:7:producer".into()),
        lifecycle_pttl_ms: 1_000,
        live_keys_absent: true,
        started_at_ms: 10_100,
        completed_at_ms: 10_100,
    };
    let view = RedisViewPayload {
        top_json: None,
        snapshot_json: None,
        reference_evidence_json: None,
        retirement: Some(capture.clone()),
    };
    let inspection = validator(Ok(view), Ok(book), 1_000, 200)
        .inspect_asset_at(ASSET, 10_100)
        .await;
    assert_eq!(inspection.outcome.verdict, Verdict::Unavailable);
    assert_eq!(inspection.view_retirement, Some(capture));
    let encoded = serde_json::to_value(&inspection).unwrap();
    assert!(encoded.get("view_retirement").is_none());
    assert!(encoded["outcome"].get("catalog_retirement").is_none());
}

#[tokio::test]
async fn inspection_returns_the_exact_documents_used_for_classification() {
    let book = signed_book(10_000, "9");
    let inspection = validator(Ok(synced_view(&book, 10_050)), Ok(book.clone()), 1_000, 200)
        .inspect_asset_at(ASSET, 10_100)
        .await;

    assert_eq!(inspection.outcome.verdict, Verdict::Exact);
    assert!(inspection.view_snapshot_trusted);
    assert!(inspection.rest_book_trusted);
    assert_eq!(
        inspection.view_top.as_ref().expect("decoded top").asset_id,
        ASSET
    );
    assert_eq!(
        inspection
            .view_snapshot
            .as_ref()
            .expect("decoded snapshot")
            .bids,
        book.bids
    );
    assert_eq!(inspection.rest_book, Some(book));
}

#[tokio::test]
async fn atomic_view_reference_locator_is_exposed_only_when_bound_to_the_trusted_pair() {
    let book = signed_book(10_000, "9");
    let mut coherent = synced_view(&book, 10_050);
    attach_reference_evidence(&mut coherent, &book, 10_050, "producer-a", 17);
    let inspection = validator(Ok(coherent), Ok(book.clone()), 1_000, 200)
        .inspect_asset_at(ASSET, 10_100)
        .await;
    assert_eq!(inspection.outcome.verdict, Verdict::Exact);
    assert_eq!(
        inspection.view_reference_producer_instance_id.as_deref(),
        Some("producer-a")
    );
    assert_eq!(inspection.view_reference_root_causal_seq, Some(17));
    assert_eq!(inspection.reference_locator_reason, None);

    let mut raced = synced_view(&book, 10_050);
    attach_reference_evidence(&mut raced, &book, 10_050, "producer-b", 23);
    let mut evidence: Value = serde_json::from_str(
        raced
            .reference_evidence_json
            .as_deref()
            .expect("reference evidence"),
    )
    .unwrap();
    evidence["view_version"] = json!(41);
    raced.reference_evidence_json = Some(evidence.to_string());
    let inspection = validator(Ok(raced), Ok(book.clone()), 1_000, 200)
        .inspect_asset_at(ASSET, 10_100)
        .await;
    assert_eq!(inspection.outcome.verdict, Verdict::Exact);
    assert_eq!(inspection.view_reference_producer_instance_id, None);
    assert_eq!(inspection.view_reference_root_causal_seq, None);
    assert_eq!(
        inspection.reference_locator_reason.as_deref(),
        Some("reference_view_version_mismatch")
    );

    let mut malformed = synced_view(&book, 10_050);
    malformed.reference_evidence_json = Some("{".to_owned());
    let inspection = validator(Ok(malformed), Ok(book), 1_000, 200)
        .inspect_asset_at(ASSET, 10_100)
        .await;
    assert_eq!(inspection.outcome.verdict, Verdict::Exact);
    assert_eq!(inspection.view_reference_producer_instance_id, None);
    assert_eq!(inspection.view_reference_root_causal_seq, None);
    assert_eq!(
        inspection.reference_locator_reason.as_deref(),
        Some("reference_evidence_decode_failed")
    );
}

#[tokio::test]
async fn locator_diagnostics_distinguish_missing_and_binding_failures_without_changing_verdict() {
    let book = signed_book(10_000, "9");
    let missing = validator(Ok(synced_view(&book, 10_050)), Ok(book.clone()), 1_000, 200)
        .inspect_asset_at(ASSET, 10_100)
        .await;
    assert_eq!(
        missing.reference_locator_reason.as_deref(),
        Some("reference_evidence_missing")
    );
    for (field, value, reason) in [
        (
            "producer_instance_id",
            json!(""),
            "reference_producer_missing",
        ),
        ("schema_version", json!(2), "reference_schema_unsupported"),
        ("asset_id", json!("wrong"), "reference_asset_mismatch"),
        (
            "condition_id",
            json!("wrong"),
            "reference_condition_mismatch",
        ),
        ("timestamp", json!("1"), "reference_timestamp_mismatch"),
        (
            "last_verified_hash",
            json!("wrong"),
            "reference_hash_mismatch",
        ),
        (
            "published_at_ms",
            json!(1),
            "reference_publication_mismatch",
        ),
        (
            "lineage.root_causal_seq",
            json!(null),
            "reference_root_missing_or_invalid",
        ),
    ] {
        let mut view = synced_view(&book, 10_050);
        attach_reference_evidence(&mut view, &book, 10_050, "producer-a", 17);
        let mut evidence: Value =
            serde_json::from_str(view.reference_evidence_json.as_ref().unwrap()).unwrap();
        if field == "lineage.root_causal_seq" {
            evidence["lineage"]["root_causal_seq"] = value;
        } else {
            evidence[field] = value;
        }
        view.reference_evidence_json = Some(evidence.to_string());
        let inspected = validator(Ok(view), Ok(book.clone()), 1_000, 200)
            .inspect_asset_at(ASSET, 10_100)
            .await;
        assert_eq!(
            inspected.reference_locator_reason.as_deref(),
            Some(reason),
            "{field}"
        );
        let mut expected = missing.outcome.clone();
        expected.elapsed_ms = inspected.outcome.elapsed_ms;
        assert_eq!(
            inspected.outcome, expected,
            "diagnostic must not change {field} verdict/hash"
        );
        assert_eq!(inspected.view_reference_producer_instance_id, None);
        assert_eq!(inspected.view_reference_root_causal_seq, None);
    }
}

#[tokio::test]
async fn inspection_snapshot_trust_is_proof_carrying_and_fail_closed() {
    let book = signed_book(10_000, "9");
    let exact = validator(Ok(synced_view(&book, 10_050)), Ok(book.clone()), 1_000, 200)
        .inspect_asset_at(ASSET, 10_100)
        .await;

    let mut internally_consistent_drift = synced_view(&book, 10_050);
    change_view_bid_size(&mut internally_consistent_drift, "7");
    let drift = validator(
        Ok(internally_consistent_drift),
        Ok(book.clone()),
        1_000,
        200,
    )
    .inspect_asset_at(ASSET, 10_100)
    .await;

    let dirty = validator(Ok(dirty_view(&book, 10_050)), Ok(book.clone()), 1_000, 200)
        .inspect_asset_at(ASSET, 10_100)
        .await;

    let mut broken_association = synced_view(&book, 10_050);
    let mut snapshot: Value = serde_json::from_str(
        broken_association
            .snapshot_json
            .as_deref()
            .expect("snapshot exists"),
    )
    .expect("valid snapshot");
    snapshot["view_version"] = json!(43);
    broken_association.snapshot_json = Some(snapshot.to_string());
    let broken = validator(Ok(broken_association), Ok(book), 1_000, 200)
        .inspect_asset_at(ASSET, 10_100)
        .await;

    assert_eq!(exact.outcome.verdict, Verdict::Exact);
    assert!(exact.view_snapshot_trusted);
    assert_eq!(drift.outcome.verdict, Verdict::Drift);
    assert!(drift.view_snapshot_trusted);
    assert_eq!(dirty.outcome.verdict, Verdict::ViewDirty);
    assert!(!dirty.view_snapshot_trusted);
    assert!(dirty.rest_book_trusted);
    assert_eq!(broken.outcome.verdict, Verdict::Drift);
    assert!(!broken.view_snapshot_trusted);
    assert!(broken.rest_book_trusted);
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
    assert_eq!(outcome.content_comparison, ContentComparison::Mismatch);
    assert!(outcome
        .reason_codes
        .iter()
        .any(|reason| reason == "full_depth_mismatch"));
    assert_eq!(outcome.diff.levels.len(), 1);
    assert_eq!(outcome.diff.levels[0].view_size.as_deref(), Some("7"));
    assert_eq!(outcome.diff.levels[0].rest_size.as_deref(), Some("9"));
}

#[tokio::test]
async fn same_timestamp_rest_hash_at_strictly_prior_chain_entry_is_reference_stale() {
    let rest = signed_book(10_000, "9");
    let current = signed_book(10_000, "7");
    let mut view = synced_view(&current, 10_050);
    set_verified_ws_hash_chain(
        &mut view,
        json!([
            {"timestamp": rest.timestamp, "hash": rest.hash},
            {"timestamp": current.timestamp, "hash": current.hash},
        ]),
    );

    let inspection = validator(Ok(view), Ok(rest.clone()), 1_000, 200)
        .inspect_asset_at(ASSET, 10_100)
        .await;
    let outcome = &inspection.outcome;

    assert_eq!(outcome.verdict, Verdict::ReferenceStale);
    assert_eq!(
        outcome.content_comparison,
        ContentComparison::ReferenceStale
    );
    assert_eq!(outcome.severity, pm_validator::Severity::Warning);
    assert!(outcome
        .reason_codes
        .iter()
        .any(|reason| reason == "rest_hash_matches_prior_verified_ws_state"));
    assert!(outcome
        .reason_codes
        .iter()
        .any(|reason| reason == "full_depth_mismatch"));
    let chain = &inspection
        .view_snapshot
        .as_ref()
        .expect("decoded snapshot")
        .verified_ws_hash_chain;
    assert_eq!(chain.len(), 2);
    assert_eq!(chain[0].hash, rest.hash);
}

#[tokio::test]
async fn derived_prefix_matches_before_but_not_at_its_exclusive_deadline() {
    let rest = signed_book(10_000, "9");
    let current = signed_book(10_000, "7");
    let mut view = synced_view(&current, 10_050);
    set_verified_ws_hash_chain(
        &mut view,
        json!([
            {
                "timestamp": rest.timestamp,
                "hash": rest.hash,
                "proof_created_at_ms": 10_000,
                "valid_until_ms": 15_000,
            },
            {"timestamp": current.timestamp, "hash": current.hash},
        ]),
    );

    let before = validator(Ok(view.clone()), Ok(rest.clone()), 10_000, 200)
        .validate_asset_at(ASSET, 14_999)
        .await;
    assert_eq!(before.verdict, Verdict::ReferenceStale);
    assert_eq!(before.content_comparison, ContentComparison::ReferenceStale);

    let at_deadline = validator(Ok(view), Ok(rest), 10_000, 200)
        .validate_asset_at(ASSET, 15_000)
        .await;
    assert_eq!(at_deadline.verdict, Verdict::Drift);
    assert_eq!(at_deadline.content_comparison, ContentComparison::Mismatch);
    assert!(!at_deadline
        .reason_codes
        .iter()
        .any(|reason| reason == "rest_hash_matches_prior_verified_ws_state"));
}

#[tokio::test]
async fn stale_view_keeps_view_stale_verdict_when_content_proves_rest_prefix() {
    let rest = signed_book(10_000, "9");
    let current = signed_book(10_000, "7");
    let mut view = synced_view(&current, 10_050);
    set_verified_ws_hash_chain(
        &mut view,
        json!([
            {"timestamp": rest.timestamp, "hash": rest.hash},
            {"timestamp": current.timestamp, "hash": current.hash},
        ]),
    );

    let outcome = validator(Ok(view), Ok(rest), 50, 200)
        .validate_asset_at(ASSET, 10_100)
        .await;

    assert_eq!(outcome.verdict, Verdict::ViewStale);
    assert_eq!(
        outcome.content_comparison,
        ContentComparison::ReferenceStale
    );
    assert!(outcome
        .reason_codes
        .iter()
        .any(|reason| reason == "view_exchange_timestamp_stale"));
    assert!(outcome
        .reason_codes
        .iter()
        .any(|reason| reason == "rest_hash_matches_prior_verified_ws_state"));
}

#[tokio::test]
async fn same_timestamp_unknown_rest_hash_remains_true_drift() {
    let rest = signed_book(10_000, "9");
    let prior = signed_book(10_000, "6");
    let current = signed_book(10_000, "7");
    let mut view = synced_view(&current, 10_050);
    set_verified_ws_hash_chain(
        &mut view,
        json!([
            {"timestamp": prior.timestamp, "hash": prior.hash},
            {"timestamp": current.timestamp, "hash": current.hash},
        ]),
    );

    let outcome = validator(Ok(view), Ok(rest), 1_000, 200)
        .validate_asset_at(ASSET, 10_100)
        .await;

    assert_eq!(outcome.verdict, Verdict::Drift);
    assert_eq!(outcome.content_comparison, ContentComparison::Mismatch);
    assert!(!outcome
        .reason_codes
        .iter()
        .any(|reason| reason == "rest_hash_matches_prior_verified_ws_state"));
}

#[tokio::test]
async fn malformed_verified_ws_hash_chain_fails_closed_before_prefix_classification() {
    let rest = signed_book(10_000, "9");
    let prior = signed_book(10_000, "6");
    let current = signed_book(10_000, "7");
    let mut too_long = (0..64)
        .map(|index| {
            if index % 2 == 0 {
                json!({"timestamp": current.timestamp, "hash": rest.hash})
            } else {
                json!({"timestamp": current.timestamp, "hash": prior.hash})
            }
        })
        .collect::<Vec<_>>();
    too_long.push(json!({"timestamp": current.timestamp, "hash": current.hash}));
    let cases = [
        ("verified_ws_hash_chain_too_long", Value::Array(too_long)),
        (
            "verified_ws_hash_chain_timestamp_mismatch",
            json!([
                {"timestamp": "9999", "hash": rest.hash},
                {"timestamp": current.timestamp, "hash": current.hash},
            ]),
        ),
        (
            "verified_ws_hash_chain_hash_invalid",
            json!([
                {"timestamp": current.timestamp, "hash": "not-a-sha1"},
                {"timestamp": current.timestamp, "hash": current.hash},
            ]),
        ),
        (
            "verified_ws_hash_chain_adjacent_duplicate",
            json!([
                {"timestamp": current.timestamp, "hash": rest.hash},
                {"timestamp": current.timestamp, "hash": rest.hash},
                {"timestamp": current.timestamp, "hash": current.hash},
            ]),
        ),
        (
            "verified_ws_hash_chain_adjacent_duplicate",
            json!([
                {
                    "timestamp": current.timestamp,
                    "hash": rest.hash,
                    "proof_created_at_ms": 10_000,
                    "valid_until_ms": 15_000,
                },
                {
                    "timestamp": current.timestamp,
                    "hash": rest.hash,
                    "proof_created_at_ms": 10_001,
                    "valid_until_ms": 15_001,
                },
                {"timestamp": current.timestamp, "hash": current.hash},
            ]),
        ),
        (
            "verified_ws_hash_chain_tail_mismatch",
            json!([{"timestamp": current.timestamp, "hash": rest.hash}]),
        ),
        (
            "verified_ws_hash_chain_proof_metadata_invalid",
            json!([
                {
                    "timestamp": current.timestamp,
                    "hash": rest.hash,
                    "proof_created_at_ms": 10_000,
                },
                {"timestamp": current.timestamp, "hash": current.hash},
            ]),
        ),
        (
            "verified_ws_hash_chain_proof_metadata_invalid",
            json!([
                {
                    "timestamp": current.timestamp,
                    "hash": rest.hash,
                    "proof_created_at_ms": 10_000,
                    "valid_until_ms": 14_999,
                },
                {"timestamp": current.timestamp, "hash": current.hash},
            ]),
        ),
        (
            "verified_ws_hash_chain_proof_metadata_invalid",
            json!([
                {
                    "timestamp": current.timestamp,
                    "hash": rest.hash,
                    "proof_created_at_ms": 10_051,
                    "valid_until_ms": 15_051,
                },
                {"timestamp": current.timestamp, "hash": current.hash},
            ]),
        ),
        (
            "verified_ws_hash_chain_tail_not_strong",
            json!([{
                "timestamp": current.timestamp,
                "hash": current.hash,
                "proof_created_at_ms": 10_000,
                "valid_until_ms": 15_000,
            }]),
        ),
    ];

    for (expected_reason, chain) in cases {
        let mut view = synced_view(&current, 10_050);
        set_verified_ws_hash_chain(&mut view, chain);
        let outcome = validator(Ok(view), Ok(rest.clone()), 1_000, 200)
            .validate_asset_at(ASSET, 10_100)
            .await;

        assert_eq!(outcome.verdict, Verdict::Drift, "case {expected_reason}");
        assert_eq!(
            outcome.content_comparison,
            ContentComparison::NotComparable,
            "case {expected_reason}"
        );
        assert!(
            outcome
                .reason_codes
                .iter()
                .any(|reason| reason == expected_reason),
            "missing reason {expected_reason}: {:?}",
            outcome.reason_codes
        );
    }
}

#[tokio::test]
async fn injected_view_dirty_preserves_daemon_self_knowledge() {
    let book = signed_book(10_000, "9");
    let outcome = validator(Ok(dirty_view(&book, 10_050)), Ok(book), 1_000, 200)
        .validate_asset_at(ASSET, 10_100)
        .await;

    assert_eq!(outcome.verdict, Verdict::ViewDirty);
    assert_eq!(outcome.content_comparison, ContentComparison::NotComparable);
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
    assert_eq!(outcome.content_comparison, ContentComparison::Exact);
    assert!(outcome
        .reason_codes
        .iter()
        .any(|reason| reason.ends_with("_stale")));
}

#[tokio::test]
async fn stale_same_timestamp_still_performs_an_exact_full_depth_comparison() {
    let book = signed_multilevel_book(1_000);
    let outcome =
        validator_with_freshness(Ok(synced_view(&book, 9_950)), Ok(book), 2_000, 1_000, 200)
            .validate_asset_at(ASSET, 10_000)
            .await;

    assert_eq!(outcome.verdict, Verdict::ViewStale);
    assert_eq!(outcome.content_comparison, ContentComparison::Exact);
    assert!(outcome.diff.levels.is_empty());
    assert_eq!(outcome.hashes.all_three_match, Some(true));
    assert_eq!(
        outcome.diff.view_snapshot_best_bid,
        outcome.diff.rest_best_bid
    );
    assert_eq!(
        outcome.diff.view_snapshot_best_ask,
        outcome.diff.rest_best_ask
    );
}

#[tokio::test]
async fn stale_same_timestamp_deep_level_difference_is_content_mismatch() {
    let book = signed_multilevel_book(1_000);
    let mut view = synced_view(&book, 9_950);
    change_view_deep_bid_size(&mut view, "7");
    let outcome = validator_with_freshness(Ok(view), Ok(book), 2_000, 1_000, 200)
        .validate_asset_at(ASSET, 10_000)
        .await;

    assert_eq!(outcome.verdict, Verdict::Drift);
    assert_eq!(outcome.content_comparison, ContentComparison::Mismatch);
    assert!(outcome
        .reason_codes
        .iter()
        .any(|reason| reason == "full_depth_mismatch"));
    assert_eq!(outcome.diff.levels.len(), 1);
    assert_eq!(outcome.diff.levels[0].price, "0.48");
    assert_eq!(outcome.diff.levels[0].view_size.as_deref(), Some("7"));
    assert_eq!(outcome.diff.levels[0].rest_size.as_deref(), Some("4"));
}

#[tokio::test]
async fn stale_view_cannot_hide_an_unverifiable_rest_hash() {
    let valid_book = signed_multilevel_book(1_000);
    let mut invalid_rest = valid_book.clone();
    invalid_rest.hash = "not-the-calculated-hash".to_owned();
    let outcome = validator_with_freshness(
        Ok(synced_view(&valid_book, 9_950)),
        Ok(invalid_rest),
        2_000,
        1_000,
        200,
    )
    .validate_asset_at(ASSET, 10_000)
    .await;

    assert_eq!(outcome.verdict, Verdict::Unavailable);
    assert_eq!(outcome.content_comparison, ContentComparison::NotComparable);
    assert_eq!(outcome.hashes.rest_reported_calculated_match, Some(false));
    assert!(outcome
        .reason_codes
        .iter()
        .any(|reason| reason == "rest_reported_hash_verification_failed"));
}

#[test]
fn freshness_defaults_and_zero_validation_are_dimension_specific() {
    let defaults = ValidatorConfig::default();
    assert_eq!(
        defaults.exchange_freshness_limit,
        Duration::from_millis(DEFAULT_EXCHANGE_FRESHNESS_MS)
    );
    assert_eq!(
        defaults.publication_freshness_limit,
        Duration::from_millis(DEFAULT_PUBLICATION_FRESHNESS_MS)
    );
    assert_eq!(
        defaults.race_tolerance,
        Duration::from_millis(DEFAULT_RACE_TOLERANCE_MS)
    );

    let source = || {
        (
            StubRedis::returning(Err(RedisReadError("unused".to_owned()))),
            StubRest::returning(Err(RestBookReadError::Transport("unused".to_owned()))),
        )
    };
    let (redis, rest) = source();
    let exchange_error = MirrorValidator::new(
        redis,
        rest,
        ValidatorConfig {
            exchange_freshness_limit: Duration::ZERO,
            ..defaults
        },
    )
    .err();
    assert_eq!(
        exchange_error,
        Some(ValidatorConfigError::ZeroExchangeFreshnessLimit)
    );

    let (redis, rest) = source();
    let publication_error = MirrorValidator::new(
        redis,
        rest,
        ValidatorConfig {
            publication_freshness_limit: Duration::ZERO,
            ..defaults
        },
    )
    .err();
    assert_eq!(
        publication_error,
        Some(ValidatorConfigError::ZeroPublicationFreshnessLimit)
    );
}

#[tokio::test]
async fn quiet_exact_uses_source_appropriate_exchange_and_fresh_publication_limits() {
    let book = signed_book(50_000, "9");
    let outcome = validator_with_freshness(
        Ok(synced_view(&book, 199_000)),
        Ok(book),
        200_000,
        5_000,
        200,
    )
    .validate_asset_at(ASSET, 200_000)
    .await;

    assert_eq!(outcome.verdict, Verdict::Exact);
    assert!(outcome.reason_codes.is_empty());
    assert_eq!(outcome.exchange_freshness_limit_ms, 200_000);
    assert_eq!(outcome.publication_freshness_limit_ms, 5_000);
    assert_eq!(outcome.view_published_at_ms, Some(199_000));
    assert_eq!(outcome.view_snapshot_published_at_ms, Some(199_000));
}

#[tokio::test]
async fn default_publication_contract_accepts_two_heartbeats_plus_margin_boundary() {
    let quiet_book = signed_book(145_000, "9");
    let quiet = MirrorValidator::new(
        StubRedis::returning(Ok(synced_view(&quiet_book, 30_000))),
        StubRest::returning(Ok(quiet_book)),
        ValidatorConfig::default(),
    )
    .unwrap()
    .validate_asset_at(ASSET, 150_000)
    .await;
    assert_eq!(quiet.verdict, Verdict::Exact);

    let current = signed_book(300_000, "9");
    let at_boundary = MirrorValidator::new(
        StubRedis::returning(Ok(synced_view(&current, 150_000))),
        StubRest::returning(Ok(current.clone())),
        ValidatorConfig::default(),
    )
    .unwrap()
    .validate_asset_at(ASSET, 300_000)
    .await;
    assert_eq!(at_boundary.verdict, Verdict::Exact);

    let beyond_boundary = MirrorValidator::new(
        StubRedis::returning(Ok(synced_view(&current, 149_999))),
        StubRest::returning(Ok(current)),
        ValidatorConfig::default(),
    )
    .unwrap()
    .validate_asset_at(ASSET, 300_000)
    .await;
    assert_eq!(beyond_boundary.verdict, Verdict::ViewStale);
    assert!(beyond_boundary
        .reason_codes
        .iter()
        .any(|reason| reason == "view_top_published_at_stale"));
}

#[tokio::test]
async fn exchange_and_publication_staleness_preserve_all_dimension_reasons() {
    let book = signed_book(1_000, "9");
    let outcome =
        validator_with_freshness(Ok(synced_view(&book, 2_000)), Ok(book), 5_000, 5_000, 200)
            .validate_asset_at(ASSET, 10_000)
            .await;

    assert_eq!(outcome.verdict, Verdict::ViewStale);
    for reason in [
        "view_exchange_timestamp_stale",
        "view_top_published_at_stale",
        "view_snapshot_published_at_stale",
    ] {
        assert!(
            outcome.reason_codes.iter().any(|actual| actual == reason),
            "missing {reason:?} from {:?}",
            outcome.reason_codes
        );
    }
}

#[tokio::test]
async fn stopped_publisher_is_stale_even_when_exchange_timestamp_is_fresh() {
    let book = signed_book(99_500, "9");
    let outcome =
        validator_with_freshness(Ok(synced_view(&book, 80_000)), Ok(book), 1_000, 10_000, 200)
            .validate_asset_at(ASSET, 100_000)
            .await;

    assert_eq!(outcome.verdict, Verdict::ViewStale);
    assert!(outcome
        .reason_codes
        .iter()
        .any(|reason| reason == "view_top_published_at_stale"));
    assert!(outcome
        .reason_codes
        .iter()
        .any(|reason| reason == "view_snapshot_published_at_stale"));
    assert!(!outcome
        .reason_codes
        .iter()
        .any(|reason| reason == "view_exchange_timestamp_stale"));
}

#[tokio::test]
async fn future_exchange_and_publication_timestamps_report_their_own_clock_domain() {
    let future_exchange = signed_book(100_001, "9");
    let exchange_outcome = validator_with_freshness(
        Ok(synced_view(&future_exchange, 99_900)),
        Ok(signed_book(100_000, "9")),
        1_000,
        1_000,
        200,
    )
    .validate_asset_at(ASSET, 100_000)
    .await;
    assert_eq!(exchange_outcome.verdict, Verdict::ViewStale);
    assert!(exchange_outcome
        .reason_codes
        .iter()
        .any(|reason| reason == "view_exchange_timestamp_in_future"));
    assert!(!exchange_outcome
        .reason_codes
        .iter()
        .any(|reason| reason.contains("published_at_in_future")));

    let current = signed_book(100_000, "9");
    let publication_outcome = validator_with_freshness(
        Ok(synced_view(&current, 100_001)),
        Ok(current),
        1_000,
        1_000,
        200,
    )
    .validate_asset_at(ASSET, 100_000)
    .await;
    assert_eq!(publication_outcome.verdict, Verdict::ViewStale);
    assert!(publication_outcome
        .reason_codes
        .iter()
        .any(|reason| reason == "view_top_published_at_in_future"));
    assert!(publication_outcome
        .reason_codes
        .iter()
        .any(|reason| reason == "view_snapshot_published_at_in_future"));
    assert!(!publication_outcome
        .reason_codes
        .iter()
        .any(|reason| reason == "view_exchange_timestamp_in_future"));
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
            exchange_freshness_limit: Duration::from_millis(1_000),
            publication_freshness_limit: Duration::from_millis(1_000),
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
    assert_eq!(outcome.content_comparison, ContentComparison::NotComparable);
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
async fn active_lag_gap_uses_exchange_not_publication_freshness() {
    let view_book = signed_book(10_000, "7");
    let rest_book = signed_book(16_000, "9");
    let outcome = validator_with_freshness(
        Ok(synced_view(&view_book, 16_900)),
        Ok(rest_book),
        8_000,
        1_000,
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
    assert!(!outcome
        .reason_codes
        .iter()
        .any(|reason| reason.contains("published_at_stale")));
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
async fn v1_top_and_snapshot_are_rejected_fail_closed() {
    let book = signed_book(10_000, "9");

    let mut old_top_view = synced_view(&book, 10_050);
    let mut old_top: Value =
        serde_json::from_str(old_top_view.top_json.as_deref().expect("top exists"))
            .expect("valid top");
    old_top["schema_version"] = json!(1);
    old_top_view.top_json = Some(old_top.to_string());
    let old_top_outcome = validator(Ok(old_top_view), Ok(book.clone()), 1_000, 200)
        .validate_asset_at(ASSET, 10_100)
        .await;
    assert_eq!(old_top_outcome.verdict, Verdict::Unavailable);
    assert!(old_top_outcome
        .reason_codes
        .iter()
        .any(|reason| reason == "unsupported_top_schema"));

    let mut old_snapshot_view = synced_view(&book, 10_050);
    let mut old_snapshot: Value = serde_json::from_str(
        old_snapshot_view
            .snapshot_json
            .as_deref()
            .expect("snapshot exists"),
    )
    .expect("valid snapshot");
    old_snapshot["schema_version"] = json!(1);
    old_snapshot_view.snapshot_json = Some(old_snapshot.to_string());
    let old_snapshot_outcome = validator(Ok(old_snapshot_view), Ok(book), 1_000, 200)
        .validate_asset_at(ASSET, 10_100)
        .await;
    assert_eq!(old_snapshot_outcome.verdict, Verdict::Unavailable);
    assert!(old_snapshot_outcome
        .reason_codes
        .iter()
        .any(|reason| reason == "unsupported_snapshot_schema"));
}

#[tokio::test]
async fn internally_unverifiable_rest_reference_is_unavailable_not_daemon_drift() {
    let valid_book = signed_book(10_000, "9");
    let mut invalid_rest = valid_book.clone();
    invalid_rest.hash = "not-the-calculated-hash".to_owned();
    let inspection = validator(
        Ok(synced_view(&valid_book, 10_050)),
        Ok(invalid_rest),
        1_000,
        200,
    )
    .inspect_asset_at(ASSET, 10_100)
    .await;
    let outcome = &inspection.outcome;

    assert_eq!(outcome.verdict, Verdict::Unavailable);
    assert_eq!(outcome.content_comparison, ContentComparison::NotComparable);
    assert_eq!(outcome.hashes.rest_reported_calculated_match, Some(false));
    assert!(!inspection.rest_book_trusted);
}

#[tokio::test]
async fn legacy_validation_outcome_without_content_field_defaults_fail_closed() {
    let book = signed_book(10_000, "9");
    let outcome = validator(Ok(synced_view(&book, 10_050)), Ok(book), 1_000, 200)
        .validate_asset_at(ASSET, 10_100)
        .await;
    assert_eq!(outcome.content_comparison, ContentComparison::Exact);

    let mut legacy = serde_json::to_value(outcome).expect("outcome serializes");
    legacy
        .as_object_mut()
        .expect("outcome is an object")
        .remove("content_comparison");
    let decoded: ValidationOutcome =
        serde_json::from_value(legacy).expect("legacy outcome remains readable");

    assert_eq!(decoded.content_comparison, ContentComparison::NotComparable);
}

#[test]
fn legacy_summary_without_round_coverage_cannot_gain_strict_evidence() {
    let history = HistoryTracker::new("legacy-summary", 10_000);
    let summary = history.summary(11_000, 0, ReportKind::Final);
    let mut legacy = serde_json::to_value(summary).expect("summary serializes");
    let object = legacy.as_object_mut().expect("summary is an object");
    object.remove("latest_round");
    object
        .get_mut("counts")
        .and_then(Value::as_object_mut)
        .expect("counts is an object")
        .remove("reference_stale");
    object
        .get_mut("soak")
        .and_then(Value::as_object_mut)
        .expect("soak is an object")
        .remove("drift_free");

    let decoded: SummaryReport =
        serde_json::from_value(legacy).expect("legacy summary remains readable");

    assert!(decoded.latest_round.is_none());
    assert_eq!(decoded.counts.reference_stale, 0);
    assert!(!decoded.soak.drift_free);
    assert!(!decoded.soak.pass);
}

#[tokio::test]
async fn latest_catalog_round_requires_every_asset_to_be_content_exact() {
    let book = signed_book(10_000, "9");
    let exact = validator(Ok(synced_view(&book, 10_050)), Ok(book), 1_000, 200)
        .validate_asset_at(ASSET, 10_100)
        .await;
    let mut history = HistoryTracker::new("complete-round", 10_000);
    let completed_at_ms = record_round(
        &mut history,
        1,
        &["asset-1", "asset-2", "asset-3"],
        vec![
            outcome_for_asset(
                &exact,
                "asset-1",
                21_001,
                Verdict::Exact,
                ContentComparison::Exact,
            ),
            outcome_for_asset(
                &exact,
                "asset-2",
                21_002,
                Verdict::ViewStale,
                ContentComparison::Exact,
            ),
            outcome_for_asset(
                &exact,
                "asset-3",
                21_003,
                Verdict::Exact,
                ContentComparison::Exact,
            ),
        ],
        true,
    );
    let summary = history.summary(completed_at_ms + 1, 1, ReportKind::Periodic);

    let coverage = summary.latest_round.as_ref().expect("latest round exists");
    assert_eq!(
        coverage.expected_asset_ids,
        vec!["asset-1", "asset-2", "asset-3"]
    );
    assert_eq!(coverage.expected_asset_count, 3);
    assert_eq!(coverage.checked_asset_count, 3);
    assert_eq!(coverage.content_comparable_asset_count, 3);
    assert_eq!(coverage.content_exact_asset_count, 3);
    assert_eq!(coverage.content_mismatch_asset_count, 0);
    assert!(coverage.missing_asset_ids.is_empty());
    assert!(coverage.non_comparable_asset_ids.is_empty());
    assert!(coverage.mismatch_asset_ids.is_empty());
    assert!(coverage.complete);
    assert!(coverage.all_catalog_assets_content_comparable);
    assert!(coverage.all_catalog_assets_content_exact);
    assert!(coverage.all_catalog_assets_content_resolved);
    assert!(summary.soak.pass);
}

#[tokio::test]
async fn exact_and_reference_stale_are_both_resolved_without_hiding_mismatch() {
    let book = signed_book(10_000, "9");
    let exact = validator(Ok(synced_view(&book, 10_050)), Ok(book), 1_000, 200)
        .validate_asset_at(ASSET, 10_100)
        .await;
    let mut history = HistoryTracker::new("resolved-round", 10_000);
    let completed_at_ms = record_round(
        &mut history,
        1,
        &["asset-1", "asset-2"],
        vec![
            outcome_for_asset(
                &exact,
                "asset-1",
                21_001,
                Verdict::Exact,
                ContentComparison::Exact,
            ),
            outcome_for_asset(
                &exact,
                "asset-2",
                21_002,
                Verdict::ReferenceStale,
                ContentComparison::ReferenceStale,
            ),
        ],
        true,
    );
    let summary = history.summary(completed_at_ms + 1, 1, ReportKind::Periodic);

    let coverage = summary.latest_round.as_ref().expect("latest round exists");
    assert_eq!(coverage.content_comparable_asset_count, 2);
    assert_eq!(coverage.content_exact_asset_count, 1);
    assert_eq!(coverage.content_reference_stale_asset_count, 1);
    assert_eq!(coverage.content_resolved_asset_count, 2);
    assert_eq!(coverage.content_mismatch_asset_count, 0);
    assert_eq!(coverage.reference_stale_asset_ids, vec!["asset-2"]);
    assert!(coverage.mismatch_asset_ids.is_empty());
    assert!(coverage.all_catalog_assets_content_comparable);
    assert!(!coverage.all_catalog_assets_content_exact);
    assert!(coverage.all_catalog_assets_content_resolved);
    assert_eq!(summary.counts.exact, 1);
    assert_eq!(summary.counts.reference_stale, 1);
    assert_eq!(summary.total_checks, 2);
    assert_eq!(summary.true_drift_checks, 0);
    assert!(summary.soak.drift_free);
    assert!(summary.soak.pass);
}

#[tokio::test]
async fn legacy_round_coverage_without_resolution_fields_defaults_to_unresolved() {
    let book = signed_book(10_000, "9");
    let exact = validator(Ok(synced_view(&book, 10_050)), Ok(book), 1_000, 200)
        .validate_asset_at(ASSET, 10_100)
        .await;
    let mut history = HistoryTracker::new("legacy-round", 10_000);
    let completed_at_ms = record_round(
        &mut history,
        1,
        &["asset-1"],
        vec![outcome_for_asset(
            &exact,
            "asset-1",
            21_001,
            Verdict::Exact,
            ContentComparison::Exact,
        )],
        true,
    );
    let summary = history.summary(completed_at_ms + 1, 1, ReportKind::Periodic);
    let mut legacy = serde_json::to_value(summary).expect("summary serializes");
    let coverage = legacy
        .get_mut("latest_round")
        .and_then(Value::as_object_mut)
        .expect("coverage is an object");
    for field in [
        "content_reference_stale_asset_count",
        "content_resolved_asset_count",
        "reference_stale_asset_ids",
        "all_catalog_assets_content_resolved",
    ] {
        coverage.remove(field);
    }

    let decoded: SummaryReport =
        serde_json::from_value(legacy).expect("legacy coverage remains readable");
    let coverage = decoded.latest_round.expect("coverage remains present");
    assert_eq!(coverage.content_reference_stale_asset_count, 0);
    assert_eq!(coverage.content_resolved_asset_count, 0);
    assert!(coverage.reference_stale_asset_ids.is_empty());
    assert!(!coverage.all_catalog_assets_content_resolved);
}

#[tokio::test]
async fn duplicate_asset_result_permanently_invalidates_round_coverage() {
    let book = signed_book(10_000, "9");
    let exact = validator(Ok(synced_view(&book, 10_050)), Ok(book), 1_000, 200)
        .validate_asset_at(ASSET, 10_100)
        .await;
    let mut history = HistoryTracker::new("duplicate-round", 10_000);
    let completed_at_ms = record_round(
        &mut history,
        1,
        &["asset-1"],
        vec![
            outcome_for_asset(
                &exact,
                "asset-1",
                21_001,
                Verdict::ViewDirty,
                ContentComparison::NotComparable,
            ),
            outcome_for_asset(
                &exact,
                "asset-1",
                21_002,
                Verdict::Exact,
                ContentComparison::Exact,
            ),
        ],
        true,
    );
    let summary = history.summary(completed_at_ms + 1, 1, ReportKind::Periodic);

    let coverage = summary.latest_round.as_ref().expect("latest round exists");
    assert_eq!(coverage.checked_asset_count, 1);
    assert_eq!(coverage.duplicate_asset_ids, vec!["asset-1"]);
    assert_eq!(coverage.non_comparable_asset_ids, vec!["asset-1"]);
    assert!(!coverage.complete);
    assert!(!coverage.all_catalog_assets_content_comparable);
    assert!(!coverage.all_catalog_assets_content_exact);
    assert!(!summary.soak.pass);
}

#[tokio::test]
async fn dirty_assets_make_latest_catalog_round_incomplete_for_proof() {
    let book = signed_book(10_000, "9");
    let exact = validator(Ok(synced_view(&book, 10_050)), Ok(book), 1_000, 200)
        .validate_asset_at(ASSET, 10_100)
        .await;
    let mut history = HistoryTracker::new("dirty-round", 10_000);
    let completed_at_ms = record_round(
        &mut history,
        1,
        &["asset-1", "asset-2", "asset-3"],
        vec![
            outcome_for_asset(
                &exact,
                "asset-1",
                21_001,
                Verdict::Exact,
                ContentComparison::Exact,
            ),
            outcome_for_asset(
                &exact,
                "asset-2",
                21_002,
                Verdict::Exact,
                ContentComparison::Exact,
            ),
            outcome_for_asset(
                &exact,
                "asset-3",
                21_003,
                Verdict::ViewDirty,
                ContentComparison::NotComparable,
            ),
        ],
        true,
    );
    let summary = history.summary(completed_at_ms + 1, 1, ReportKind::Periodic);

    let coverage = summary.latest_round.as_ref().expect("latest round exists");
    assert_eq!(coverage.expected_asset_count, 3);
    assert_eq!(coverage.checked_asset_count, 3);
    assert_eq!(coverage.content_comparable_asset_count, 2);
    assert_eq!(coverage.content_exact_asset_count, 2);
    assert_eq!(coverage.content_mismatch_asset_count, 0);
    assert!(coverage.missing_asset_ids.is_empty());
    assert_eq!(coverage.non_comparable_asset_ids, vec!["asset-3"]);
    assert!(coverage.mismatch_asset_ids.is_empty());
    assert!(coverage.complete);
    assert!(!coverage.all_catalog_assets_content_comparable);
    assert!(!coverage.all_catalog_assets_content_exact);
    assert!(!summary.soak.pass);
}

#[tokio::test]
async fn every_non_comparable_or_mismatched_asset_blocks_latest_round_pass() {
    let book = signed_book(10_000, "9");
    let exact = validator(Ok(synced_view(&book, 10_050)), Ok(book), 1_000, 200)
        .validate_asset_at(ASSET, 10_100)
        .await;
    let cases = [
        (
            "race",
            Verdict::RaceInconclusive,
            ContentComparison::NotComparable,
        ),
        (
            "unavailable",
            Verdict::Unavailable,
            ContentComparison::NotComparable,
        ),
        ("mismatch", Verdict::Drift, ContentComparison::Mismatch),
    ];

    for (name, verdict, comparison) in cases {
        let mut history = HistoryTracker::new(format!("{name}-round"), 10_000);
        let completed_at_ms = record_round(
            &mut history,
            1,
            &["asset-1", "asset-2"],
            vec![
                outcome_for_asset(
                    &exact,
                    "asset-1",
                    21_001,
                    Verdict::Exact,
                    ContentComparison::Exact,
                ),
                outcome_for_asset(&exact, "asset-2", 21_002, verdict, comparison),
            ],
            true,
        );
        let summary = history.summary(completed_at_ms + 1, 1, ReportKind::Periodic);
        let coverage = summary
            .latest_round
            .as_ref()
            .unwrap_or_else(|| panic!("missing round for {name}"));
        assert_eq!(
            coverage.expected_asset_count, 2,
            "wrong expected count for {name}"
        );
        assert_eq!(
            coverage.checked_asset_count, 2,
            "wrong checked count for {name}"
        );
        assert!(
            coverage.missing_asset_ids.is_empty(),
            "unexpected missing asset for {name}"
        );
        assert!(coverage.complete, "round should be complete for {name}");
        match comparison {
            ContentComparison::NotComparable => {
                assert_eq!(coverage.content_comparable_asset_count, 1);
                assert_eq!(coverage.content_exact_asset_count, 1);
                assert_eq!(coverage.content_mismatch_asset_count, 0);
                assert_eq!(coverage.non_comparable_asset_ids, vec!["asset-2"]);
                assert!(coverage.mismatch_asset_ids.is_empty());
            }
            ContentComparison::Mismatch => {
                assert_eq!(coverage.content_comparable_asset_count, 2);
                assert_eq!(coverage.content_exact_asset_count, 1);
                assert_eq!(coverage.content_mismatch_asset_count, 1);
                assert!(coverage.non_comparable_asset_ids.is_empty());
                assert_eq!(coverage.mismatch_asset_ids, vec!["asset-2"]);
            }
            ContentComparison::ReferenceStale => {
                unreachable!("case table only contains failure modes")
            }
            ContentComparison::Exact => unreachable!("case table only contains failure modes"),
        }
        assert!(!coverage.all_catalog_assets_content_exact);
        assert!(!summary.soak.pass, "{name} must block soak pass");
    }
}

#[tokio::test]
async fn failed_catalog_refresh_blocks_an_otherwise_exact_round() {
    let book = signed_book(10_000, "9");
    let exact = validator(Ok(synced_view(&book, 10_050)), Ok(book), 1_000, 200)
        .validate_asset_at(ASSET, 10_100)
        .await;
    let mut history = HistoryTracker::new("stale-catalog", 10_000);
    let completed_at_ms = record_round(
        &mut history,
        1,
        &["asset-1"],
        vec![outcome_for_asset(
            &exact,
            "asset-1",
            21_001,
            Verdict::Exact,
            ContentComparison::Exact,
        )],
        false,
    );
    let summary = history.summary(completed_at_ms + 1, 1, ReportKind::Periodic);

    let coverage = summary.latest_round.as_ref().expect("latest round exists");
    assert!(!coverage.catalog_refresh_succeeded);
    assert_eq!(coverage.expected_asset_count, 1);
    assert_eq!(coverage.checked_asset_count, 1);
    assert_eq!(coverage.content_comparable_asset_count, 1);
    assert_eq!(coverage.content_exact_asset_count, 1);
    assert_eq!(coverage.content_mismatch_asset_count, 0);
    assert!(coverage.complete);
    assert!(!coverage.all_catalog_assets_content_comparable);
    assert!(!coverage.all_catalog_assets_content_exact);
    assert!(!summary.soak.pass);
}

#[tokio::test]
async fn catalog_rotation_coverage_uses_only_the_latest_expected_set() {
    let book = signed_book(10_000, "9");
    let exact = validator(Ok(synced_view(&book, 10_050)), Ok(book), 1_000, 200)
        .validate_asset_at(ASSET, 10_100)
        .await;
    let mut history = HistoryTracker::new("rotation", 10_000);
    record_round(
        &mut history,
        1,
        &["old-1", "old-2"],
        vec![
            outcome_for_asset(
                &exact,
                "old-1",
                21_001,
                Verdict::Exact,
                ContentComparison::Exact,
            ),
            outcome_for_asset(
                &exact,
                "old-2",
                21_002,
                Verdict::Exact,
                ContentComparison::Exact,
            ),
        ],
        true,
    );
    let completed_at_ms = record_round(
        &mut history,
        2,
        &["new-1"],
        vec![outcome_for_asset(
            &exact,
            "new-1",
            22_001,
            Verdict::Exact,
            ContentComparison::Exact,
        )],
        true,
    );
    let summary = history.summary(completed_at_ms + 1, 2, ReportKind::Periodic);

    let coverage = summary.latest_round.as_ref().expect("latest round exists");
    assert_eq!(coverage.round, 2);
    assert_eq!(coverage.expected_asset_ids, vec!["new-1"]);
    assert_eq!(coverage.expected_asset_count, 1);
    assert_eq!(coverage.checked_asset_count, 1);
    assert_eq!(coverage.content_comparable_asset_count, 1);
    assert_eq!(coverage.content_exact_asset_count, 1);
    assert_eq!(coverage.content_mismatch_asset_count, 0);
    assert!(coverage.missing_asset_ids.is_empty());
    assert!(coverage.non_comparable_asset_ids.is_empty());
    assert!(coverage.mismatch_asset_ids.is_empty());
    assert!(coverage.complete);
    assert!(coverage.all_catalog_assets_content_exact);
    assert!(summary.soak.pass);
}

#[tokio::test]
async fn missing_catalog_asset_blocks_round_coverage() {
    let book = signed_book(10_000, "9");
    let exact = validator(Ok(synced_view(&book, 10_050)), Ok(book), 1_000, 200)
        .validate_asset_at(ASSET, 10_100)
        .await;
    let mut history = HistoryTracker::new("missing-asset", 10_000);
    let completed_at_ms = record_round(
        &mut history,
        1,
        &["asset-1", "asset-2"],
        vec![outcome_for_asset(
            &exact,
            "asset-1",
            21_001,
            Verdict::Exact,
            ContentComparison::Exact,
        )],
        true,
    );
    let summary = history.summary(completed_at_ms + 1, 1, ReportKind::Periodic);

    let coverage = summary.latest_round.as_ref().expect("latest round exists");
    assert_eq!(coverage.expected_asset_ids, vec!["asset-1", "asset-2"]);
    assert_eq!(coverage.expected_asset_count, 2);
    assert_eq!(coverage.checked_asset_count, 1);
    assert_eq!(coverage.content_comparable_asset_count, 1);
    assert_eq!(coverage.content_exact_asset_count, 1);
    assert_eq!(coverage.content_mismatch_asset_count, 0);
    assert_eq!(coverage.missing_asset_ids, vec!["asset-2"]);
    assert!(coverage.non_comparable_asset_ids.is_empty());
    assert!(coverage.mismatch_asset_ids.is_empty());
    assert!(!coverage.complete);
    assert!(!coverage.all_catalog_assets_content_comparable);
    assert!(!coverage.all_catalog_assets_content_exact);
    assert!(!summary.soak.pass);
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
