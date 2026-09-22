use std::collections::VecDeque;
use std::future::{pending, Future};
use std::pin::Pin;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use pm_core::types::events::{
    LastTradePriceEvent, MarketEvent, PriceChange, PriceChangeEvent, Side,
};
use pm_core::types::recording::{RecordingKind, RecordingLine, RECORDING_SCHEMA_VERSION};
use pm_core::types::rest::OrderBookResponse;
use pm_core::types::{BookLevel, Price, Size};
use pm_marketdata::{
    initial_subscription_message, subscription_update_message, BackoffPolicy, BookSet,
    ConnectionBackoff, ConnectionHealth, DiscoveredMarket, EventDisposition, InboundMessage,
    LatencyObservation, LatencyObserver, MarketSource, MarketWsClient, MarketWsConfig,
    MarketWsProtocol, NoopLatencyObserver, NoopRecordingHook, OutboundMessage, RawRecordingReceipt,
    RecordingHook, ReferenceBookState, ReferenceDisposition, ReferenceJournalHandle,
    ReferenceLineageStatus, ReferenceMutationSource, ReferenceTransition, ResyncTrigger,
    SubscriptionOperation, SubscriptionOptions, SubscriptionSet, TransportError, WsCausalContext,
    WsCommand, WsTransport,
};
use pm_orderbook::{
    generate_orderbook_summary_hash, ApplyOutcome, ApplyRejection, DirtyReason, OrderBook,
    SyncState, SyncStateKind,
};
use serde_json::{json, Value};
use tokio::sync::{mpsc, watch};

const MARKET_A: &str = "market-a";
const ASSET_A_YES: &str = "100";
const ASSET_A_NO: &str = "101";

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

fn market(condition_id: &str, yes_asset_id: &str, no_asset_id: &str) -> DiscoveredMarket {
    DiscoveredMarket {
        condition_id: condition_id.to_owned(),
        yes_asset_id: yes_asset_id.to_owned(),
        no_asset_id: no_asset_id.to_owned(),
        slug: format!("bitcoin-up-or-down-{condition_id}"),
        event_slug: format!("bitcoin-up-or-down-{condition_id}"),
        source: MarketSource::CryptoHourly,
        question: "Up or down?".to_owned(),
        yes_label: "Up".to_owned(),
        no_label: "Down".to_owned(),
        tick_size: Some("0.01".to_owned()),
        neg_risk: Some(false),
        accepting_orders: true,
        end_time: None,
        settled_at: None,
    }
}

fn signed_snapshot(
    condition_id: &str,
    asset_id: &str,
    timestamp: &str,
    bids: Vec<BookLevel>,
    asks: Vec<BookLevel>,
) -> OrderBookResponse {
    let mut snapshot = OrderBookResponse {
        market: condition_id.to_owned(),
        asset_id: asset_id.to_owned(),
        timestamp: timestamp.to_owned(),
        hash: String::new(),
        bids,
        asks,
        min_order_size: size("100"),
        tick_size: price("0.01"),
        neg_risk: false,
        last_trade_price: Some(price("0.5").into()),
    };
    snapshot.hash =
        generate_orderbook_summary_hash(&snapshot).expect("test snapshot must be hashable");
    snapshot
}

fn book_event_value(snapshot: &OrderBookResponse) -> Value {
    let mut value = serde_json::to_value(snapshot).expect("snapshot must serialize");
    value
        .as_object_mut()
        .expect("snapshot must be an object")
        .insert("event_type".to_owned(), Value::String("book".to_owned()));
    value
}

fn protocol_with_market() -> MarketWsProtocol {
    let books = BookSet::from_markets([market(MARKET_A, ASSET_A_YES, ASSET_A_NO)])
        .expect("market must build");
    MarketWsProtocol::new(
        books,
        BackoffPolicy::new(Duration::from_secs(1), Duration::from_secs(64)),
        Duration::from_secs(30),
    )
}

fn install_initial_books(protocol: &mut MarketWsProtocol) {
    for asset_id in [ASSET_A_YES, ASSET_A_NO] {
        let snapshot = signed_snapshot(
            MARKET_A,
            asset_id,
            "1000",
            vec![level("0.4", "100"), level("0.3", "100")],
            vec![level("0.6", "100"), level("0.7", "100")],
        );
        let report = protocol.handle_json_value(book_event_value(&snapshot));
        assert!(matches!(
            report.dispositions.as_slice(),
            [EventDisposition::Book {
                outcome: ApplyOutcome::Applied { verified: true, .. },
                ..
            }]
        ));
    }
}

#[test]
fn connection_generation_changes_only_at_transport_boundaries() {
    let mut protocol = protocol_with_market();
    let state = protocol.shared_connection_state();
    assert_eq!(state.snapshot().generation, 0);
    assert!(!state.snapshot().permits_recovery());

    protocol.on_connected(Duration::from_secs(1));
    let connected = state.snapshot();
    assert_eq!(connected.generation, 1);
    assert!(connected.connected);
    assert!(!connected.subscribed);

    protocol.on_subscribe_success(Duration::from_secs(2));
    let subscribed = state.snapshot();
    assert_eq!(subscribed.generation, 1);
    assert!(subscribed.permits_recovery());

    protocol.on_disconnected(Duration::from_secs(3));
    let disconnected = state.snapshot();
    assert_eq!(disconnected.generation, 2);
    assert!(!disconnected.permits_recovery());

    protocol.on_connected(Duration::from_secs(4));
    assert_eq!(state.snapshot().generation, 3);
}

#[test]
fn builds_initial_and_dynamic_subscription_messages_from_sorted_assets() {
    let options = SubscriptionOptions::default();
    let initial =
        initial_subscription_message(["200", "100", "100"], options).expect("valid subscribe");
    let initial: Value = serde_json::from_str(&initial).unwrap();
    assert_eq!(initial["assets_ids"], json!(["100", "200"]));
    assert_eq!(initial["type"], "market");
    assert_eq!(initial["initial_dump"], true);
    assert_eq!(initial["level"], 2);
    assert_eq!(initial["custom_feature_enabled"], true);

    let subscribe =
        subscription_update_message(SubscriptionOperation::Subscribe, ["300"], options).unwrap();
    let subscribe: Value = serde_json::from_str(&subscribe).unwrap();
    assert_eq!(subscribe["operation"], "subscribe");
    assert_eq!(subscribe["initial_dump"], true);
    assert_eq!(subscribe["level"], 2);

    let unsubscribe =
        subscription_update_message(SubscriptionOperation::Unsubscribe, ["300"], options).unwrap();
    let unsubscribe: Value = serde_json::from_str(&unsubscribe).unwrap();
    assert_eq!(
        unsubscribe,
        json!({"operation": "unsubscribe", "assets_ids": ["300"]})
    );
}

#[test]
fn book_set_manages_multiple_books_and_consumes_t21_diff() {
    let first = market("condition-1", "10", "11");
    let second = market("condition-2", "20", "21");
    let third = market("condition-3", "30", "31");
    let mut subscriptions = SubscriptionSet::new();
    let initial_diff = subscriptions.replace([first.clone(), second.clone()]);
    assert_eq!(initial_diff.added.len(), 2);

    let mut books = BookSet::from_subscriptions(&subscriptions).unwrap();
    assert_eq!(books.len(), 4);
    assert_eq!(books.asset_ids(), vec!["10", "11", "20", "21"]);

    let diff = subscriptions.replace([second, third]);
    let update = books.apply_subscription_diff(&diff).unwrap();
    assert_eq!(update.removed_assets, vec!["10", "11"]);
    assert_eq!(update.added_assets, vec!["30", "31"]);
    assert_eq!(books.asset_ids(), vec!["20", "21", "30", "31"]);
    assert_eq!(
        books.get("30").unwrap().sync_state().kind(),
        SyncStateKind::Resyncing
    );
}

#[test]
fn hot_reload_consumes_t21_changed_event_and_replaces_asset_ids() {
    let initial = market("condition-1", "10", "11");
    let mut changed = initial.clone();
    changed.yes_asset_id = "12".to_owned();
    changed.no_asset_id = "13".to_owned();
    changed.tick_size = Some("0.001".to_owned());

    let mut subscriptions = SubscriptionSet::new();
    subscriptions.replace([initial]);
    let mut books = BookSet::from_subscriptions(&subscriptions).unwrap();
    let diff = subscriptions.replace([changed.clone()]);
    assert_eq!(diff.changed.len(), 1);

    let update = books.apply_subscription_diff(&diff).unwrap();
    assert_eq!(update.removed_assets, vec!["10", "11"]);
    assert_eq!(update.added_assets, vec!["12", "13"]);
    assert_eq!(books.asset_ids(), vec!["12", "13"]);
    assert_eq!(books.markets()["condition-1"], changed);
}

#[test]
fn incident_994_reconnect_storm_resubscribe_success_does_not_reset_backoff() {
    let mut backoff = ConnectionBackoff::new(
        BackoffPolicy::new(Duration::from_secs(1), Duration::from_secs(64)),
        Duration::from_secs(30),
    );

    for round in 0..994_u64 {
        let connected_at = Duration::from_secs(round * 2);
        backoff.on_connected(connected_at);
        backoff.on_subscribe_success(connected_at);
        let delay = backoff.on_failure(connected_at + Duration::from_secs(1));
        assert_eq!(
            backoff.health().consecutive_failures,
            u32::try_from(round + 1).unwrap()
        );
        assert_eq!(delay, Duration::from_secs((1_u64 << round.min(6)).min(64)));
    }

    assert_eq!(backoff.health().consecutive_failures, 994);
    assert_eq!(
        backoff.health().last_retry_delay,
        Some(Duration::from_secs(64))
    );

    let stable_start = Duration::from_secs(3_000);
    backoff.on_connected(stable_start);
    backoff.on_subscribe_success(stable_start);
    assert!(!backoff.observe_alive(stable_start + Duration::from_secs(29)));
    assert_eq!(backoff.health().consecutive_failures, 994);
    assert!(backoff.observe_alive(stable_start + Duration::from_secs(30)));
    assert_eq!(backoff.health().consecutive_failures, 0);
    assert_eq!(
        backoff.on_failure(stable_start + Duration::from_secs(31)),
        Duration::from_secs(1)
    );
}

#[test]
fn disconnect_marks_all_affected_books_dirty_and_queues_resync() {
    let first = market("condition-1", "10", "11");
    let second = market("condition-2", "20", "21");
    let books = BookSet::from_markets([first, second]).unwrap();
    let mut protocol =
        MarketWsProtocol::new(books, BackoffPolicy::default(), Duration::from_secs(30));
    protocol.on_connected(Duration::ZERO);
    protocol.on_subscribe_success(Duration::ZERO);

    let retry = protocol.on_disconnected(Duration::from_secs(1));
    assert_eq!(retry, Duration::from_secs(1));
    for (_, book) in protocol.books().iter() {
        assert!(matches!(
            book.sync_state(),
            SyncState::Dirty {
                reason: DirtyReason::Disconnected,
                ..
            }
        ));
    }
    let requests = protocol.drain_resync_requests();
    assert_eq!(requests.len(), 4);
    assert_eq!(
        requests
            .iter()
            .map(|request| request.asset_id.as_str())
            .collect::<Vec<_>>(),
        vec!["10", "11", "20", "21"]
    );
}

#[test]
fn first_full_dump_of_new_generation_recovers_dirty_books_and_only_that_dump_arbitrates() {
    let mut protocol = protocol_with_market();
    install_initial_books(&mut protocol);
    let unchanged = signed_snapshot(
        MARKET_A,
        ASSET_A_NO,
        "1000",
        vec![level("0.4", "100"), level("0.3", "100")],
        vec![level("0.6", "100"), level("0.7", "100")],
    );
    let replacement = signed_snapshot(
        MARKET_A,
        ASSET_A_YES,
        "1000",
        vec![level("0.45", "80"), level("0.3", "100")],
        vec![level("0.55", "90"), level("0.7", "100")],
    );

    protocol.on_disconnected(Duration::from_secs(1));
    protocol.on_connected(Duration::from_secs(2));
    protocol.on_subscribe_success(Duration::from_secs(2));

    for snapshot in [&unchanged, &replacement] {
        let report = protocol.handle_json_value(book_event_value(snapshot));
        assert!(matches!(
            report.dispositions.as_slice(),
            [EventDisposition::Book {
                outcome: ApplyOutcome::Applied { verified: true, .. },
                ..
            }]
        ));
    }
    {
        let books = protocol.books();
        assert_eq!(
            books.get(ASSET_A_NO).unwrap().calculate_hash().unwrap(),
            unchanged.hash
        );
        assert_eq!(
            books.get(ASSET_A_YES).unwrap().calculate_hash().unwrap(),
            replacement.hash
        );
    }

    let same_session_conflict = signed_snapshot(
        MARKET_A,
        ASSET_A_YES,
        "1000",
        vec![level("0.46", "81"), level("0.3", "100")],
        vec![level("0.54", "91"), level("0.7", "100")],
    );
    protocol
        .shared_books()
        .write()
        .get_mut(ASSET_A_YES)
        .unwrap()
        .mark_dirty_preserving_verified_floor(DirtyReason::ExternalMark);
    let report = protocol.handle_json_value(book_event_value(&same_session_conflict));
    assert!(matches!(
        report.dispositions.as_slice(),
        [EventDisposition::Book {
            outcome: ApplyOutcome::Rejected { .. },
            ..
        }]
    ));
    let books = protocol.books();
    assert!(!books.get(ASSET_A_YES).unwrap().sync_state().is_synced());
    assert_eq!(
        books.get(ASSET_A_YES).unwrap().calculate_hash().unwrap(),
        replacement.hash
    );
}

#[test]
fn rejected_fresh_session_dump_requeues_only_that_asset_in_current_generation() {
    let mut protocol = protocol_with_market();
    protocol.on_connected(Duration::ZERO);
    protocol.on_subscribe_success(Duration::ZERO);
    install_initial_books(&mut protocol);
    assert!(protocol.drain_resync_requests().is_empty());

    protocol.on_disconnected(Duration::from_secs(1));
    let stale_generation_requests = protocol.drain_resync_requests();
    assert_eq!(stale_generation_requests.len(), 2);
    assert!(stale_generation_requests
        .iter()
        .all(|request| request.connection_generation == 2));

    protocol.on_connected(Duration::from_secs(2));
    protocol.on_subscribe_success(Duration::from_secs(2));
    let current_generation = protocol.shared_connection_state().snapshot().generation;
    assert_eq!(current_generation, 3);
    let reissued = protocol.drain_resync_requests(); // the driver flushes before receiving frames
    assert_eq!(reissued.len(), 2);

    let rollback = signed_snapshot(
        MARKET_A,
        ASSET_A_YES,
        "999",
        vec![level("0.45", "80")],
        vec![level("0.55", "90")],
    );
    let report = protocol.handle_json_value(book_event_value(&rollback));
    assert!(matches!(
        report.dispositions.as_slice(),
        [EventDisposition::Book {
            asset_id,
            outcome: ApplyOutcome::Rejected {
                reason: ApplyRejection::SnapshotRollback
            },
        }] if asset_id == ASSET_A_YES
    ));

    let sibling = signed_snapshot(
        MARKET_A,
        ASSET_A_NO,
        "1000",
        vec![level("0.4", "100"), level("0.3", "100")],
        vec![level("0.6", "100"), level("0.7", "100")],
    );
    let report = protocol.handle_json_value(book_event_value(&sibling));
    assert!(matches!(
        report.dispositions.as_slice(),
        [EventDisposition::Book {
            asset_id,
            outcome: ApplyOutcome::Applied { verified: true, .. },
        }] if asset_id == ASSET_A_NO
    ));

    let request = protocol.drain_resync_requests();
    assert_eq!(request.len(), 1);
    let request = &request[0];
    assert_eq!(request.asset_id, ASSET_A_YES);
    assert_eq!(request.market, MARKET_A);
    assert!(matches!(
        request.trigger,
        ResyncTrigger::IntegrityFault(DirtyReason::SnapshotRollback { .. })
    ));
    assert_eq!(request.connection_generation, current_generation);

    let books = protocol.books();
    let failed = books.get(ASSET_A_YES).unwrap();
    assert_eq!(request.recovery_token, failed.recovery_token());
    assert!(matches!(
        failed.sync_state(),
        SyncState::Dirty {
            reason: DirtyReason::Disconnected,
            ..
        }
    ));
    assert!(books.get(ASSET_A_NO).unwrap().sync_state().is_synced());
}

#[test]
fn fresh_session_failure_preserves_a_new_specific_integrity_fault() {
    let mut protocol = protocol_with_market();
    protocol.on_connected(Duration::ZERO);
    protocol.on_subscribe_success(Duration::ZERO);

    let mut invalid = signed_snapshot(
        MARKET_A,
        ASSET_A_YES,
        "1000",
        vec![level("0.4", "100")],
        vec![level("0.6", "100")],
    );
    invalid.hash = "invalid-summary-hash".to_owned();
    let report = protocol.handle_json_value(book_event_value(&invalid));
    assert!(matches!(
        report.dispositions.as_slice(),
        [EventDisposition::Book {
            outcome: ApplyOutcome::Applied {
                verified: false,
                ..
            },
            ..
        }]
    ));

    let requests = protocol.drain_resync_requests();
    assert_eq!(requests.len(), 1);
    assert!(matches!(
        requests[0].trigger,
        ResyncTrigger::IntegrityFault(DirtyReason::HashMismatch { .. })
    ));
}

#[test]
fn invalid_first_dump_preserves_authority_until_one_verified_recovery() {
    for bad_hash in [false, true] {
        let mut protocol = protocol_with_market();
        protocol.on_connected(Duration::ZERO);
        protocol.on_subscribe_success(Duration::ZERO);
        install_initial_books(&mut protocol);
        protocol.on_disconnected(Duration::from_secs(1));
        let _ = protocol.drain_resync_requests();
        protocol.on_connected(Duration::from_secs(2));
        protocol.on_subscribe_success(Duration::from_secs(2));
        assert_eq!(protocol.drain_resync_requests().len(), 2);

        let mut invalid = signed_snapshot(
            MARKET_A,
            ASSET_A_YES,
            if bad_hash { "1000" } else { "999" },
            vec![level("0.45", "80")],
            vec![level("0.55", "90")],
        );
        if bad_hash {
            invalid.hash = "invalid-summary-hash".to_owned();
        }
        let _ = protocol.handle_json_value(book_event_value(&invalid));
        assert!(!protocol
            .books()
            .get(ASSET_A_YES)
            .unwrap()
            .sync_state()
            .is_synced());
        assert_eq!(protocol.drain_resync_requests().len(), 1);

        let valid = signed_snapshot(
            MARKET_A,
            ASSET_A_YES,
            "1000",
            vec![level("0.45", "80")],
            vec![level("0.55", "90")],
        );
        let report = protocol.handle_json_value(book_event_value(&valid));
        assert!(matches!(
            report.dispositions.as_slice(),
            [EventDisposition::Book {
                outcome: ApplyOutcome::Applied { verified: true, .. },
                ..
            }]
        ));
        assert!(protocol
            .books()
            .get(ASSET_A_YES)
            .unwrap()
            .sync_state()
            .is_synced());
        protocol
            .books_mut()
            .get_mut(ASSET_A_YES)
            .unwrap()
            .mark_dirty_preserving_verified_floor(DirtyReason::ExternalMark);
        let conflicting = signed_snapshot(
            MARKET_A,
            ASSET_A_YES,
            "1000",
            vec![level("0.46", "81")],
            vec![level("0.54", "91")],
        );
        let report = protocol.handle_json_value(book_event_value(&conflicting));
        assert!(matches!(
            report.dispositions.as_slice(),
            [EventDisposition::Book {
                outcome: ApplyOutcome::Rejected { .. },
                ..
            }]
        ));
        assert_eq!(
            protocol
                .books()
                .get(ASSET_A_YES)
                .unwrap()
                .calculate_hash()
                .unwrap(),
            valid.hash
        );
    }
}

#[test]
fn normal_dump_after_rest_recovery_consumes_retained_fresh_authority() {
    let mut protocol = protocol_with_market();
    protocol.on_connected(Duration::ZERO);
    protocol.on_subscribe_success(Duration::ZERO);
    install_initial_books(&mut protocol);
    protocol.on_disconnected(Duration::from_secs(1));
    let _ = protocol.drain_resync_requests();
    protocol.on_connected(Duration::from_secs(2));
    protocol.on_subscribe_success(Duration::from_secs(2));

    let old = signed_snapshot(
        MARKET_A,
        ASSET_A_YES,
        "999",
        vec![level("0.45", "80")],
        vec![level("0.55", "90")],
    );
    let _ = protocol.handle_json_value(book_event_value(&old));
    let recovered = signed_snapshot(
        MARKET_A,
        ASSET_A_YES,
        "1001",
        vec![level("0.45", "80")],
        vec![level("0.55", "90")],
    );
    {
        let mut books = protocol.books_mut();
        let book = books.get_mut(ASSET_A_YES).unwrap();
        book.begin_resync("1001").unwrap();
        assert!(matches!(
            book.complete_resync(&recovered).unwrap(),
            ApplyOutcome::Applied { verified: true, .. }
        ));
    }
    let report = protocol.handle_json_value(book_event_value(&recovered));
    assert!(matches!(
        report.dispositions.as_slice(),
        [EventDisposition::Book {
            outcome: ApplyOutcome::Applied { verified: true, .. },
            ..
        }]
    ));
    protocol
        .books_mut()
        .get_mut(ASSET_A_YES)
        .unwrap()
        .mark_dirty_preserving_verified_floor(DirtyReason::ExternalMark);
    let conflicting = signed_snapshot(
        MARKET_A,
        ASSET_A_YES,
        "1001",
        vec![level("0.46", "81")],
        vec![level("0.54", "91")],
    );
    let report = protocol.handle_json_value(book_event_value(&conflicting));
    assert!(matches!(
        report.dispositions.as_slice(),
        [EventDisposition::Book {
            outcome: ApplyOutcome::Rejected { .. },
            ..
        }]
    ));
    assert_eq!(
        protocol
            .books()
            .get(ASSET_A_YES)
            .unwrap()
            .calculate_hash()
            .unwrap(),
        recovered.hash
    );
}

#[test]
fn every_documented_event_type_has_an_explicit_disposition() {
    let mut protocol = protocol_with_market();
    install_initial_books(&mut protocol);

    let final_snapshot = signed_snapshot(
        MARKET_A,
        ASSET_A_YES,
        "1001",
        vec![level("0.5", "80"), level("0.4", "100"), level("0.3", "100")],
        vec![level("0.6", "100"), level("0.7", "100")],
    );
    let price_change = MarketEvent::PriceChange(PriceChangeEvent {
        market: MARKET_A.to_owned(),
        price_changes: vec![PriceChange {
            asset_id: ASSET_A_YES.to_owned(),
            price: price("0.5"),
            size: size("80"),
            side: Side::Buy,
            hash: Some(final_snapshot.hash),
            best_bid: Some(price("0.5")),
            best_ask: Some(price("0.6")),
        }],
        timestamp: "1001".to_owned(),
    });
    let price_report = protocol.handle_json_value(serde_json::to_value(price_change).unwrap());
    assert!(matches!(
        price_report.dispositions.as_slice(),
        [EventDisposition::PriceChange {
            outcome: ApplyOutcome::Applied { verified: true, .. },
            ..
        }]
    ));

    let tick_report = protocol.handle_json_value(json!({
        "event_type": "tick_size_change",
        "asset_id": ASSET_A_YES,
        "market": MARKET_A,
        "old_tick_size": "0.01",
        "new_tick_size": "0.001",
        "timestamp": "1002"
    }));
    assert!(matches!(
        tick_report.dispositions.as_slice(),
        [EventDisposition::TickSizeChange { applied: true, .. }]
    ));

    let best_report = protocol.handle_json_value(json!({
        "event_type": "best_bid_ask",
        "asset_id": ASSET_A_NO,
        "market": MARKET_A,
        "best_bid": "0.4",
        "best_ask": "0.6",
        "spread": "0.2",
        "timestamp": "1002"
    }));
    assert!(matches!(
        best_report.dispositions.as_slice(),
        [EventDisposition::IgnoredKnown {
            event_type: "best_bid_ask",
            ..
        }]
    ));

    let trade_report = protocol.handle_json_value(json!({
        "event_type": "last_trade_price",
        "asset_id": ASSET_A_NO,
        "market": MARKET_A,
        "price": "0.5",
        "size": "2",
        "fee_rate_bps": "0",
        "side": "BUY",
        "timestamp": "1002"
    }));
    assert!(matches!(
        trade_report.dispositions.as_slice(),
        [EventDisposition::LastTradePrice { affected_assets }]
            if affected_assets
                == &vec![ASSET_A_YES.to_owned(), ASSET_A_NO.to_owned()]
    ));

    let new_market_report = protocol.handle_json_value(json!({
        "event_type": "new_market",
        "id": "new-id",
        "question": "New?",
        "market": "new-condition",
        "slug": "new-market",
        "assets_ids": ["900", "901"],
        "outcomes": ["Yes", "No"],
        "timestamp": "1002"
    }));
    assert!(matches!(
        new_market_report.dispositions.as_slice(),
        [EventDisposition::IgnoredKnown {
            event_type: "new_market",
            ..
        }]
    ));

    let resolved_report = protocol.handle_json_value(json!({
        "event_type": "market_resolved",
        "id": "resolved-id",
        "market": MARKET_A,
        "assets_ids": [ASSET_A_YES, ASSET_A_NO],
        "winning_asset_id": ASSET_A_YES,
        "winning_outcome": "Up",
        "timestamp": "1003"
    }));
    assert!(matches!(
        resolved_report.dispositions.as_slice(),
        [EventDisposition::MarketResolved { affected_assets }]
            if affected_assets == &vec![ASSET_A_YES.to_owned(), ASSET_A_NO.to_owned()]
    ));

    let counters = protocol.counters();
    assert_eq!(counters.book_events, 2);
    assert_eq!(counters.price_change_events, 1);
    assert_eq!(counters.tick_size_change_events, 1);
    assert_eq!(counters.best_bid_ask_ignored, 1);
    assert_eq!(counters.last_trade_price_ignored, 1);
    assert_eq!(counters.new_market_ignored, 1);
    assert_eq!(counters.market_resolved_events, 1);
}

#[test]
fn last_trade_notification_candidates_reach_the_next_market_hash() {
    let mut protocol = protocol_with_market();
    install_initial_books(&mut protocol);

    let trade_report = protocol.handle_json_value(json!({
        "event_type": "last_trade_price",
        "asset_id": ASSET_A_NO,
        "market": MARKET_A,
        "price": "0.82",
        "size": "2",
        "fee_rate_bps": "0",
        "side": "BUY",
        "timestamp": "1001"
    }));
    assert!(matches!(
        trade_report.dispositions.as_slice(),
        [EventDisposition::LastTradePrice { affected_assets }]
            if affected_assets.len() == 2
    ));

    let mut final_snapshot = signed_snapshot(
        MARKET_A,
        ASSET_A_YES,
        "1002",
        vec![level("0.5", "80"), level("0.4", "100"), level("0.3", "100")],
        vec![level("0.6", "100"), level("0.7", "100")],
    );
    final_snapshot.last_trade_price = Some(price("0.180").into());
    final_snapshot.hash = generate_orderbook_summary_hash(&final_snapshot).unwrap();
    let report = protocol.handle_json_value(
        serde_json::to_value(MarketEvent::PriceChange(PriceChangeEvent {
            market: MARKET_A.to_owned(),
            price_changes: vec![PriceChange {
                asset_id: ASSET_A_YES.to_owned(),
                price: price("0.5"),
                size: size("80"),
                side: Side::Buy,
                hash: Some(final_snapshot.hash.clone()),
                best_bid: Some(price("0.5")),
                best_ask: Some(price("0.6")),
            }],
            timestamp: "1002".to_owned(),
        }))
        .unwrap(),
    );

    assert!(matches!(
        report.dispositions.as_slice(),
        [EventDisposition::PriceChange {
            outcome: ApplyOutcome::Applied { verified: true, .. },
            ..
        }]
    ));
    let books = protocol.books();
    let book = books.get(ASSET_A_YES).unwrap();
    assert_eq!(book.calculate_hash().unwrap(), final_snapshot.hash);
    assert_eq!(
        serde_json::to_string(&book.last_trade_price_wire().unwrap()).unwrap(),
        "\"0.180\""
    );
    assert_eq!(book.counters().hash_verifications_failed, 0);
}

#[test]
fn unknown_parse_failure_and_mapping_miss_are_counted_and_never_silent() {
    let mut protocol = protocol_with_market();

    let unknown = protocol.handle_json_value(json!({
        "event_type": "future_increment",
        "asset_id": ASSET_A_YES,
        "market": MARKET_A,
        "price": "0.5"
    }));
    assert!(matches!(
        unknown.dispositions.as_slice(),
        [EventDisposition::Unknown {
            event_type,
            affected_assets,
        }] if event_type == "future_increment" && affected_assets == &vec![ASSET_A_YES.to_owned()]
    ));
    assert_eq!(
        protocol
            .books()
            .get(ASSET_A_YES)
            .unwrap()
            .sync_state()
            .kind(),
        SyncStateKind::Dirty
    );

    let malformed = protocol.handle_json_value(json!({
        "event_type": "price_change",
        "market": MARKET_A,
        "price_changes": [{"asset_id": ASSET_A_NO}]
    }));
    assert!(matches!(
        malformed.dispositions.as_slice(),
        [EventDisposition::ParseFailed {
            event_type: Some(event_type),
            affected_assets,
        }] if event_type == "price_change" && affected_assets == &vec![ASSET_A_NO.to_owned()]
    ));

    let missing = protocol.handle_json_value(json!({
        "event_type": "best_bid_ask",
        "asset_id": "not-subscribed",
        "market": "other",
        "best_bid": "0.4",
        "best_ask": "0.6",
        "spread": "0.2",
        "timestamp": "1000"
    }));
    assert!(matches!(
        missing.dispositions.as_slice(),
        [EventDisposition::MappingMissing {
            event_type,
            asset_id: Some(asset_id),
        }] if event_type == "best_bid_ask" && asset_id == "not-subscribed"
    ));

    assert_eq!(protocol.counters().unknown_events, 1);
    assert_eq!(protocol.counters().parse_failures, 1);
    assert_eq!(protocol.counters().mapping_misses, 1);
}

#[test]
fn targeted_unknown_event_invalidates_buffered_rollback_proof() {
    let baseline = signed_snapshot(
        MARKET_A,
        ASSET_A_YES,
        "1000",
        vec![level("0.3", "10")],
        vec![level("0.7", "30")],
    );
    let mut latest = baseline.clone();
    latest.timestamp = "1001".to_owned();
    latest.bids = vec![level("0.4", "11"), level("0.3", "10")];
    latest.hash = generate_orderbook_summary_hash(&latest).unwrap();
    let mut protocol = protocol_with_market();
    {
        let mut books = protocol.books_mut();
        let book = books.get_mut(ASSET_A_YES).expect("target must be mapped");
        book.mark_dirty(DirtyReason::ExternalMark);
        let event = PriceChangeEvent {
            market: MARKET_A.to_owned(),
            price_changes: vec![PriceChange {
                asset_id: ASSET_A_YES.to_owned(),
                price: price("0.4"),
                size: size("11"),
                side: Side::Buy,
                hash: Some(latest.hash),
                best_bid: Some(price("0.4")),
                best_ask: Some(price("0.7")),
            }],
            timestamp: "1001".to_owned(),
        };
        assert!(matches!(
            book.apply_price_change_checked(&event),
            ApplyOutcome::Rejected {
                reason: ApplyRejection::NotSynced {
                    current: SyncStateKind::Dirty
                }
            }
        ));
    }

    let report = protocol.handle_json_value(json!({
        "event_type": "future_increment",
        "asset_id": ASSET_A_YES,
        "market": MARKET_A,
        "price": "0.5"
    }));
    assert!(matches!(
        report.dispositions.as_slice(),
        [EventDisposition::Unknown { affected_assets, .. }]
            if affected_assets == &vec![ASSET_A_YES.to_owned()]
    ));

    let mut books = protocol.books_mut();
    let book = books.get_mut(ASSET_A_YES).expect("target must be mapped");
    book.begin_resync("1001").unwrap();
    assert_eq!(
        book.complete_resync(&baseline).unwrap(),
        ApplyOutcome::Rejected {
            reason: ApplyRejection::SnapshotRollback
        }
    );
    assert_eq!(book.resync_buffered_delta_count(), 1);
    assert_eq!(book.resync_observed_watermark(), Some("1001"));
}

#[test]
fn extreme_latency_is_observed_but_cannot_disconnect() {
    let mut protocol = protocol_with_market();
    protocol.on_connected(Duration::from_secs(1));
    protocol.on_subscribe_success(Duration::from_secs(1));
    let before = protocol.connection_health();

    protocol.observe_latency(&LatencyObservation {
        recv_ts_us: 10_000_000,
        exchange_ts_us: Some(1),
        socket_receive_mono_us: 1,
        decode_complete_mono_us: 9_000_000,
        apply_complete_mono_us: 10_000_000,
        publish_intent_complete_mono_us: 11_000_000,
        dispositions: 1,
    });

    assert_eq!(protocol.connection_health(), before);
    assert_eq!(protocol.counters().latency_observations, 1);
    assert_eq!(protocol.counters().disconnects, 0);
}

#[derive(Debug, Default)]
struct InMemoryTransport {
    connected: usize,
    sent: Vec<OutboundMessage>,
    incoming: VecDeque<InboundMessage>,
}

impl WsTransport for InMemoryTransport {
    fn connect<'a>(
        &'a mut self,
        _endpoint: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<(), TransportError>> + Send + 'a>> {
        Box::pin(async move {
            self.connected += 1;
            Ok(())
        })
    }

    fn send<'a>(
        &'a mut self,
        message: OutboundMessage,
    ) -> Pin<Box<dyn Future<Output = Result<(), TransportError>> + Send + 'a>> {
        Box::pin(async move {
            self.sent.push(message);
            Ok(())
        })
    }

    fn receive(
        &mut self,
    ) -> Pin<Box<dyn Future<Output = Result<Option<InboundMessage>, TransportError>> + Send + '_>>
    {
        Box::pin(async move {
            if let Some(message) = self.incoming.pop_front() {
                Ok(Some(message))
            } else {
                pending().await
            }
        })
    }
}

#[tokio::test]
async fn unpolled_in_memory_receive_does_not_consume_a_message() {
    let mut transport = InMemoryTransport {
        incoming: VecDeque::from([InboundMessage::Text("exact-message".to_owned())]),
        ..InMemoryTransport::default()
    };
    drop(transport.receive());
    assert_eq!(
        transport.receive().await.unwrap(),
        Some(InboundMessage::Text("exact-message".to_owned()))
    );
    assert!(transport.incoming.is_empty());
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ControlledOperation {
    Connect,
    Subscribe,
    DynamicSubscribe,
    Unsubscribe,
    Ping,
    TextPong,
    ControlPong,
    Close,
    Receive,
}

struct ControlledTransport {
    stalled: Option<ControlledOperation>,
    operations: mpsc::UnboundedSender<ControlledOperation>,
    incoming: mpsc::UnboundedReceiver<InboundMessage>,
}

struct SubscribeFlushProbe {
    inner: ControlledTransport,
    connections: u32,
    checked: bool,
    resync: mpsc::UnboundedReceiver<pm_marketdata::ResyncRequest>,
    observed: mpsc::UnboundedSender<Vec<pm_marketdata::ResyncRequest>>,
}

impl WsTransport for SubscribeFlushProbe {
    fn connect<'a>(
        &'a mut self,
        endpoint: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<(), TransportError>> + Send + 'a>> {
        self.connections += 1;
        self.inner.connect(endpoint)
    }
    fn send<'a>(
        &'a mut self,
        message: OutboundMessage,
    ) -> Pin<Box<dyn Future<Output = Result<(), TransportError>> + Send + 'a>> {
        self.inner.send(message)
    }
    fn receive(
        &mut self,
    ) -> Pin<Box<dyn Future<Output = Result<Option<InboundMessage>, TransportError>> + Send + '_>>
    {
        Box::pin(async move {
            if self.connections == 2 && !self.checked {
                self.checked = true;
                let requests =
                    std::iter::from_fn(|| self.resync.try_recv().ok()).collect::<Vec<_>>();
                assert_eq!(requests.iter().filter(|r| r.connection_generation == 3).count(), 2,
                    "current subscription recovery must be delivered before this first receive poll");
                self.observed.send(requests).unwrap();
            }
            self.inner.receive().await
        })
    }
}

#[tokio::test(start_paused = true)]
async fn reconnect_flushes_current_recovery_before_first_receive() {
    let (inner, incoming, mut operations) = controlled_transport(None);
    let (resync_sender, resync) = mpsc::unbounded_channel();
    let (observed, mut checked) = mpsc::unbounded_channel();
    let transport = SubscribeFlushProbe {
        inner,
        connections: 0,
        checked: false,
        resync,
        observed,
    };
    let mut client = MarketWsClient::new(
        transport,
        synced_test_books(),
        MarketWsConfig::default(),
        NoopRecordingHook,
        NoopLatencyObserver,
    )
    .unwrap()
    .with_resync_sender(resync_sender);
    let books = client.protocol().shared_books();
    let connection = client.protocol().shared_connection_state();
    let (commands, mut receiver) = mpsc::channel(1);
    let run = tokio::spawn(async move { client.run(&mut receiver).await });
    observe_operation(&mut operations, ControlledOperation::Subscribe).await;
    incoming.send(InboundMessage::Close).unwrap();
    let requests = checked
        .recv()
        .await
        .expect("second connection must poll receive");
    let old = requests
        .iter()
        .filter(|r| r.connection_generation == 2)
        .collect::<Vec<_>>();
    let current = requests
        .iter()
        .filter(|r| r.connection_generation == 3)
        .collect::<Vec<_>>();
    assert_eq!(old.len(), 2);
    assert_eq!(connection.snapshot().generation, 3);
    for request in current {
        assert_eq!(
            request.trigger,
            ResyncTrigger::CurrentSubscribedTransportRecovery {
                disconnected_generation: 2
            }
        );
        assert_eq!(
            request.recovery_token,
            old.iter()
                .find(|r| r.asset_id == request.asset_id)
                .unwrap()
                .recovery_token
        );
        assert_eq!(
            request.recovery_token,
            books
                .read()
                .get(&request.asset_id)
                .unwrap()
                .recovery_token()
        );
    }
    // No market message was delivered on the new connection, and no timer is needed to flush.
    commands.send(WsCommand::Shutdown).await.unwrap();
    run.await.unwrap().unwrap();
}

#[test]
fn actual_fresh_snapshot_rollback_keeps_its_origin_when_dirty_or_resyncing() {
    for already_resyncing in [false, true] {
        let mut protocol = protocol_with_market();
        protocol.on_connected(Duration::ZERO);
        protocol.on_subscribe_success(Duration::ZERO);
        install_initial_books(&mut protocol);
        protocol.on_disconnected(Duration::from_secs(1));
        protocol.drain_resync_requests();
        protocol.on_connected(Duration::from_secs(2));
        protocol.on_subscribe_success(Duration::from_secs(2));
        protocol.drain_resync_requests();
        if already_resyncing {
            protocol
                .shared_books()
                .write()
                .get_mut(ASSET_A_YES)
                .unwrap()
                .begin_resync("1000")
                .unwrap();
        }
        let snapshot = signed_snapshot(
            MARKET_A,
            ASSET_A_YES,
            "999",
            vec![level("0.45", "80")],
            vec![level("0.55", "90")],
        );
        protocol.handle_json_value(book_event_value(&snapshot));
        let requests = protocol.drain_resync_requests();
        assert_eq!(requests.len(), 1);
        assert_eq!(
            requests[0].trigger,
            ResyncTrigger::IntegrityFault(DirtyReason::SnapshotRollback {
                current_timestamp: "1000".to_owned(),
                snapshot_timestamp: "999".to_owned(),
            })
        );
    }
}

impl WsTransport for ControlledTransport {
    fn connect<'a>(
        &'a mut self,
        _endpoint: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<(), TransportError>> + Send + 'a>> {
        Box::pin(async move {
            self.operations.send(ControlledOperation::Connect).unwrap();
            if self.stalled == Some(ControlledOperation::Connect) {
                pending().await
            } else {
                Ok(())
            }
        })
    }

    fn send<'a>(
        &'a mut self,
        message: OutboundMessage,
    ) -> Pin<Box<dyn Future<Output = Result<(), TransportError>> + Send + 'a>> {
        Box::pin(async move {
            let operation = match message {
                OutboundMessage::Text(text) if text == "PING" => ControlledOperation::Ping,
                OutboundMessage::Text(text) if text == "PONG" => ControlledOperation::TextPong,
                OutboundMessage::Text(text) => {
                    match serde_json::from_str::<Value>(&text).unwrap()["operation"].as_str() {
                        Some("unsubscribe") => ControlledOperation::Unsubscribe,
                        Some("subscribe") => ControlledOperation::DynamicSubscribe,
                        _ => ControlledOperation::Subscribe,
                    }
                }
                OutboundMessage::Ping(_) => ControlledOperation::Ping,
                OutboundMessage::Pong(_) => ControlledOperation::ControlPong,
                OutboundMessage::Close => ControlledOperation::Close,
            };
            self.operations.send(operation).unwrap();
            if self.stalled == Some(operation) {
                pending().await
            } else {
                Ok(())
            }
        })
    }

    fn receive(
        &mut self,
    ) -> Pin<Box<dyn Future<Output = Result<Option<InboundMessage>, TransportError>> + Send + '_>>
    {
        // recv is cancellation-safe: timer/command selection cannot consume an unseen frame.
        Box::pin(async move {
            let message = self.incoming.recv().await;
            self.operations.send(ControlledOperation::Receive).unwrap();
            Ok(message)
        })
    }
}

fn controlled_transport(
    stalled: Option<ControlledOperation>,
) -> (
    ControlledTransport,
    mpsc::UnboundedSender<InboundMessage>,
    mpsc::UnboundedReceiver<ControlledOperation>,
) {
    let (incoming, receiver) = mpsc::unbounded_channel();
    let (operations, observed) = mpsc::unbounded_channel();
    (
        ControlledTransport {
            stalled,
            operations,
            incoming: receiver,
        },
        incoming,
        observed,
    )
}

async fn observe_operation(
    observed: &mut mpsc::UnboundedReceiver<ControlledOperation>,
    expected: ControlledOperation,
) {
    tokio::time::timeout(Duration::from_secs(60), async {
        while observed.recv().await.expect("transport remains alive") != expected {}
    })
    .await
    .expect("transport operation must occur before the test deadline");
}

async fn next_disconnect(resync: &mut mpsc::UnboundedReceiver<pm_marketdata::ResyncRequest>) {
    tokio::time::timeout(Duration::from_secs(31), async {
        while resync.recv().await.unwrap().trigger != ResyncTrigger::Disconnected {}
    })
    .await
    .expect("silent connection must fail closed within 30 seconds");
}

fn synced_test_books() -> BookSet {
    let mut protocol = protocol_with_market();
    install_initial_books(&mut protocol);
    let books = protocol.books().clone();
    books
}

#[tokio::test(start_paused = true)]
async fn inbound_deadline_dirties_silent_books_and_bounds_a_stalled_ping() {
    for stalled in [None, Some(ControlledOperation::Ping)] {
        let (transport, _incoming, mut observed) = controlled_transport(stalled);
        let config = MarketWsConfig {
            // The send would finish at 40s with only its own 15s deadline; inbound must win at 30s.
            ping_interval: Duration::from_secs(25),
            ..MarketWsConfig::default()
        };
        let mut client = MarketWsClient::new(
            transport,
            synced_test_books(),
            config,
            NoopRecordingHook,
            NoopLatencyObserver,
        )
        .unwrap();
        let books = client.protocol().shared_books();
        let connection = client.protocol().shared_connection_state();
        let (resync_sender, mut resync) = mpsc::unbounded_channel();
        client = client.with_resync_sender(resync_sender);
        let (commands, mut receiver) = mpsc::channel(1);
        let started = tokio::time::Instant::now();
        let task = tokio::spawn(async move { client.run(&mut receiver).await });
        observe_operation(&mut observed, ControlledOperation::Subscribe).await;
        next_disconnect(&mut resync).await;
        assert_eq!(started.elapsed(), Duration::from_secs(30));
        assert!(!connection.snapshot().connected);
        assert!(books.read().iter().all(|(_, book)| matches!(
            book.sync_state(),
            SyncState::Dirty {
                reason: DirtyReason::Disconnected,
                ..
            }
        )));
        commands.send(WsCommand::Shutdown).await.unwrap();
        task.await.unwrap().unwrap();
    }
}

#[tokio::test(start_paused = true)]
async fn quiet_pongs_and_old_valid_market_payloads_keep_the_connection_alive() {
    let (transport, incoming, mut observed) = controlled_transport(None);
    let mut client = MarketWsClient::new(
        transport,
        synced_test_books(),
        MarketWsConfig::default(),
        NoopRecordingHook,
        NoopLatencyObserver,
    )
    .unwrap();
    let connection = client.protocol().shared_connection_state();
    let (resync_sender, mut resync) = mpsc::unbounded_channel();
    client = client.with_resync_sender(resync_sender);
    let (commands, mut receiver) = mpsc::channel(1);
    let task = tokio::spawn(async move { client.run(&mut receiver).await });
    observe_operation(&mut observed, ControlledOperation::Subscribe).await;
    let generation = connection.snapshot().generation;
    for message in [
        InboundMessage::Text("PONG".to_owned()),
        InboundMessage::Pong(vec![]),
        InboundMessage::Text("PING".to_owned()),
        InboundMessage::Ping(vec![]),
        InboundMessage::Text(json!({"event_type":"best_bid_ask","asset_id":ASSET_A_YES,"market":MARKET_A,"best_bid":"0.4","best_ask":"0.6","spread":"0.2","timestamp":"1"}).to_string()),
    ] {
        tokio::time::advance(Duration::from_secs(29)).await;
        incoming.send(message).unwrap();
        observe_operation(&mut observed, ControlledOperation::Receive).await;
        assert!(connection.snapshot().permits_recovery());
        assert_eq!(connection.snapshot().generation, generation);
        assert!(resync.try_recv().is_err());
    }
    commands.send(WsCommand::Shutdown).await.unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test(start_paused = true)]
async fn malformed_inbound_traffic_does_not_reset_liveness() {
    let (transport, incoming, mut observed) = controlled_transport(None);
    let mut client = MarketWsClient::new(
        transport,
        synced_test_books(),
        MarketWsConfig::default(),
        NoopRecordingHook,
        NoopLatencyObserver,
    )
    .unwrap();
    let (resync_sender, mut resync) = mpsc::unbounded_channel();
    client = client.with_resync_sender(resync_sender);
    let (commands, mut receiver) = mpsc::channel(1);
    let started = tokio::time::Instant::now();
    let task = tokio::spawn(async move { client.run(&mut receiver).await });
    observe_operation(&mut observed, ControlledOperation::Subscribe).await;
    for message in [
        InboundMessage::Text("{".to_owned()),
        InboundMessage::Binary(vec![255]),
        InboundMessage::Other("unsupported".to_owned()),
    ] {
        tokio::time::advance(Duration::from_secs(8)).await;
        incoming.send(message).unwrap();
        observe_operation(&mut observed, ControlledOperation::Receive).await;
    }
    next_disconnect(&mut resync).await;
    assert_eq!(started.elapsed(), Duration::from_secs(30));
    commands.send(WsCommand::Shutdown).await.unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test(start_paused = true)]
async fn shutdown_completes_when_any_transport_operation_stalls() {
    for stalled in [
        ControlledOperation::Connect,
        ControlledOperation::Subscribe,
        ControlledOperation::Unsubscribe,
        ControlledOperation::DynamicSubscribe,
        ControlledOperation::Ping,
        ControlledOperation::TextPong,
        ControlledOperation::ControlPong,
        ControlledOperation::Close,
    ] {
        let (transport, incoming, mut observed) = controlled_transport(Some(stalled));
        let mut client = MarketWsClient::new(
            transport,
            synced_test_books(),
            MarketWsConfig::default(),
            NoopRecordingHook,
            NoopLatencyObserver,
        )
        .unwrap();
        let (commands, mut receiver) = mpsc::channel(2);
        let task = tokio::spawn(async move { client.run(&mut receiver).await });
        observe_operation(&mut observed, ControlledOperation::Connect).await;
        if stalled != ControlledOperation::Connect {
            observe_operation(&mut observed, ControlledOperation::Subscribe).await;
            match stalled {
                ControlledOperation::Unsubscribe | ControlledOperation::DynamicSubscribe => {
                    let mut subscriptions = SubscriptionSet::new();
                    subscriptions.replace([market(MARKET_A, ASSET_A_YES, ASSET_A_NO)]);
                    let diff = subscriptions.replace([market("market-b", "200", "201")]);
                    commands
                        .send(WsCommand::ApplySubscriptionDiff(diff))
                        .await
                        .unwrap();
                }
                ControlledOperation::TextPong => incoming
                    .send(InboundMessage::Text("PING".to_owned()))
                    .unwrap(),
                ControlledOperation::ControlPong => {
                    incoming.send(InboundMessage::Ping(vec![])).unwrap()
                }
                ControlledOperation::Close => commands.send(WsCommand::Shutdown).await.unwrap(),
                _ => {}
            }
            if stalled != ControlledOperation::Subscribe {
                observe_operation(&mut observed, stalled).await;
            }
        }
        let started = tokio::time::Instant::now();
        if stalled != ControlledOperation::Close {
            commands.send(WsCommand::Shutdown).await.unwrap();
        }
        let bound = if stalled == ControlledOperation::Close {
            Duration::from_secs(1)
        } else {
            Duration::from_secs(15)
        };
        tokio::time::timeout(bound + Duration::from_millis(1), task)
            .await
            .expect("shutdown must finish after the blocked I/O deadline")
            .unwrap()
            .unwrap();
        assert!(started.elapsed() <= bound, "{stalled:?} exceeded {bound:?}");
    }
}

#[tokio::test]
async fn stalled_send_shutdown_flushes_raw_and_journal_and_closes_epoch() {
    let run_id = pm_marketdata::new_evidence_run_id().unwrap();
    let root = std::env::temp_dir().join(format!("pm-ws-shutdown-{run_id}"));
    tokio::fs::create_dir(&root).await.unwrap();
    let root = root.canonicalize().unwrap();
    let epoch = pm_marketdata::RecordingEpoch::begin(&root, "crypto-hourly", &run_id).unwrap();
    let (recorder, raw_writer) =
        pm_marketdata::AsyncJsonlRecorder::create_epoch(epoch.recording_path(), 16, 4096, run_id)
            .await
            .unwrap();
    let (journal, journal_writer) =
        ReferenceJournalHandle::create_epoch(epoch.reference_journal_path(), 16, recorder.status())
            .await
            .unwrap();
    let (transport, incoming, mut observed) =
        controlled_transport(Some(ControlledOperation::TextPong));
    let books = BookSet::from_markets([market(MARKET_A, ASSET_A_YES, ASSET_A_NO)]).unwrap();
    let mut client = MarketWsClient::new(
        transport,
        books,
        MarketWsConfig {
            operation_timeout: Duration::from_millis(20),
            ..MarketWsConfig::default()
        },
        recorder.clone(),
        NoopLatencyObserver,
    )
    .unwrap();
    client
        .protocol_mut()
        .install_reference_journal(journal.clone());
    let (commands, mut receiver) = mpsc::channel(1);
    let task = tokio::spawn(async move { client.run(&mut receiver).await });
    observe_operation(&mut observed, ControlledOperation::Subscribe).await;
    let snapshot = signed_snapshot(
        MARKET_A,
        ASSET_A_YES,
        "1000",
        vec![level("0.4", "100")],
        vec![level("0.6", "100")],
    );
    incoming
        .send(InboundMessage::Text(
            book_event_value(&snapshot).to_string(),
        ))
        .unwrap();
    observe_operation(&mut observed, ControlledOperation::Receive).await;
    incoming
        .send(InboundMessage::Text("PING".to_owned()))
        .unwrap();
    observe_operation(&mut observed, ControlledOperation::TextPong).await;
    commands.send(WsCommand::Shutdown).await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();

    // The same ordering as daemon shutdown: stop mutation producers, flush journal, then raw.
    journal.shutdown().await.unwrap();
    let journal_report = journal_writer.await.unwrap().unwrap();
    let checkpoint = journal.checkpoint();
    assert!(checkpoint.accepted_causal_seq > 0);
    assert_eq!(
        checkpoint.accepted_causal_seq,
        checkpoint.persisted_causal_seq
    );
    drop(recorder);
    let raw_report = raw_writer.await.unwrap().unwrap();
    let closed = epoch
        .close_with_writer_reports(raw_report, journal_report)
        .unwrap();
    assert_eq!(closed.files.len(), 3);
    let raw = tokio::fs::read_to_string(epoch.recording_path())
        .await
        .unwrap();
    let lines = raw
        .lines()
        .map(|line| serde_json::from_str::<RecordingLine>(line).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(lines.len(), 1);
    assert_eq!(lines[0].payload, book_event_value(&snapshot));
    tokio::fs::remove_dir_all(root).await.unwrap();
}

#[tokio::test]
async fn in_memory_transport_hot_reload_sends_t21_unsubscribe_and_subscribe_diff() {
    let first = market("condition-1", "10", "11");
    let second = market("condition-2", "20", "21");
    let mut subscriptions = SubscriptionSet::new();
    subscriptions.replace([first]);
    let books = BookSet::from_subscriptions(&subscriptions).unwrap();
    let diff = subscriptions.replace([second]);

    let config = MarketWsConfig {
        stable_connection_period: Duration::from_secs(30),
        ping_interval: Duration::from_secs(30),
        ..MarketWsConfig::default()
    };
    let mut client = MarketWsClient::new(
        InMemoryTransport::default(),
        books,
        config,
        NoopRecordingHook,
        NoopLatencyObserver,
    )
    .unwrap();
    let (commands, mut receiver) = mpsc::channel(4);
    commands
        .send(WsCommand::ApplySubscriptionDiff(diff))
        .await
        .unwrap();
    commands.send(WsCommand::Shutdown).await.unwrap();

    client.run(&mut receiver).await.unwrap();
    let (protocol, transport, _, _) = client.into_parts();
    assert_eq!(transport.connected, 1);
    assert_eq!(protocol.books().asset_ids(), vec!["20", "21"]);
    assert_eq!(protocol.counters().subscription_successes, 1);
    assert_eq!(protocol.counters().subscription_updates, 2);

    let text_messages = transport
        .sent
        .iter()
        .filter_map(|message| match message {
            OutboundMessage::Text(text) => serde_json::from_str::<Value>(text).ok(),
            OutboundMessage::Ping(_) | OutboundMessage::Pong(_) | OutboundMessage::Close => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(text_messages.len(), 3);
    assert_eq!(text_messages[0]["assets_ids"], json!(["10", "11"]));
    assert_eq!(text_messages[1]["operation"], "unsubscribe");
    assert_eq!(text_messages[1]["assets_ids"], json!(["10", "11"]));
    assert_eq!(text_messages[2]["operation"], "subscribe");
    assert_eq!(text_messages[2]["assets_ids"], json!(["20", "21"]));
    assert!(matches!(
        transport.sent.last(),
        Some(OutboundMessage::Close)
    ));
}

#[tokio::test]
async fn daemon_health_hook_observes_live_subscription_and_intentional_shutdown() {
    let books = BookSet::from_markets([market(MARKET_A, ASSET_A_YES, ASSET_A_NO)]).unwrap();
    let (health_sender, mut health_receiver) = watch::channel(ConnectionHealth {
        connected: false,
        subscribed: false,
        stable: false,
        consecutive_failures: 0,
        last_retry_delay: None,
    });
    let client = MarketWsClient::new(
        InMemoryTransport::default(),
        books,
        MarketWsConfig::default(),
        NoopRecordingHook,
        NoopLatencyObserver,
    )
    .unwrap()
    .with_health_sender(health_sender);
    let (commands, mut receiver) = mpsc::channel(1);
    let task = tokio::spawn(async move {
        let mut client = client;
        let result = client.run(&mut receiver).await;
        (result, client)
    });

    tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            health_receiver.changed().await.unwrap();
            if health_receiver.borrow().subscribed {
                break;
            }
        }
    })
    .await
    .expect("live subscription health must be published");
    assert!(health_receiver.borrow().connected);

    commands.send(WsCommand::Shutdown).await.unwrap();
    let (result, _client) = task.await.unwrap();
    result.unwrap();
    assert!(!health_receiver.borrow().connected);
    assert!(!health_receiver.borrow().subscribed);
}

#[tokio::test]
async fn in_memory_transport_exports_unknown_event_resync_hook_without_real_websocket() {
    let books = BookSet::from_markets([market(MARKET_A, ASSET_A_YES, ASSET_A_NO)]).unwrap();
    let transport = InMemoryTransport {
        incoming: VecDeque::from([InboundMessage::Text(
            json!({
                "event_type": "future_increment",
                "asset_id": ASSET_A_YES,
                "market": MARKET_A
            })
            .to_string(),
        )]),
        ..InMemoryTransport::default()
    };
    let config = MarketWsConfig {
        stable_connection_period: Duration::from_secs(30),
        ping_interval: Duration::from_secs(30),
        ..MarketWsConfig::default()
    };
    let (resync_sender, mut resync_receiver) = mpsc::unbounded_channel();
    let mut client = MarketWsClient::new(
        transport,
        books,
        config,
        NoopRecordingHook,
        NoopLatencyObserver,
    )
    .unwrap()
    .with_resync_sender(resync_sender);
    let (commands, mut receiver) = mpsc::channel(1);
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(10)).await;
        commands.send(WsCommand::Shutdown).await.unwrap();
    });

    client.run(&mut receiver).await.unwrap();
    let request = resync_receiver.try_recv().unwrap();
    assert_eq!(request.asset_id, ASSET_A_YES);
    assert_eq!(request.market, MARKET_A);
    assert_eq!(
        request.trigger,
        ResyncTrigger::UnknownEvent("future_increment".to_owned())
    );
}

#[tokio::test]
async fn quiet_timer_finalizes_last_multi_event_batch_without_resync() {
    let books = BookSet::from_markets([market(MARKET_A, ASSET_A_YES, ASSET_A_NO)]).unwrap();
    let initial = signed_snapshot(
        MARKET_A,
        ASSET_A_YES,
        "1000",
        vec![level("0.4", "100"), level("0.3", "100")],
        vec![level("0.6", "100"), level("0.7", "100")],
    );
    let final_snapshot = signed_snapshot(
        MARKET_A,
        ASSET_A_YES,
        "1001",
        vec![level("0.5", "80"), level("0.4", "100"), level("0.3", "100")],
        vec![level("0.6", "110"), level("0.7", "100")],
    );
    let first = MarketEvent::PriceChange(PriceChangeEvent {
        market: MARKET_A.to_owned(),
        price_changes: vec![PriceChange {
            asset_id: ASSET_A_YES.to_owned(),
            price: price("0.5"),
            size: size("80"),
            side: Side::Buy,
            hash: Some(final_snapshot.hash.clone()),
            best_bid: Some(price("0.5")),
            best_ask: Some(price("0.6")),
        }],
        timestamp: "1001".to_owned(),
    });
    let second = MarketEvent::PriceChange(PriceChangeEvent {
        market: MARKET_A.to_owned(),
        price_changes: vec![PriceChange {
            asset_id: ASSET_A_YES.to_owned(),
            price: price("0.6"),
            size: size("110"),
            side: Side::Sell,
            hash: Some(final_snapshot.hash),
            best_bid: Some(price("0.5")),
            best_ask: Some(price("0.6")),
        }],
        timestamp: "1001".to_owned(),
    });
    let (transport, incoming, _operations) = controlled_transport(None);
    incoming
        .send(InboundMessage::Text(book_event_value(&initial).to_string()))
        .unwrap();
    // Both mutations belong to this one wire batch. A quiet timer may legitimately run
    // between separate frames; cancelling a receive must not consume an unhandled frame.
    incoming
        .send(InboundMessage::Text(
            serde_json::to_string(&[first, second]).unwrap(),
        ))
        .unwrap();
    let config = MarketWsConfig {
        stable_connection_period: Duration::from_secs(30),
        ping_interval: Duration::from_secs(30),
        batch_finalize_after: Duration::from_millis(2),
        ..MarketWsConfig::default()
    };
    let mut client = MarketWsClient::new(
        transport,
        books,
        config,
        NoopRecordingHook,
        NoopLatencyObserver,
    )
    .unwrap();
    let shared_books = client.protocol().shared_books();
    let (commands, mut receiver) = mpsc::channel(1);
    let completion = tokio::spawn(async move {
        let observed = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let sample = {
                    let books = shared_books.read();
                    let book = books.get(ASSET_A_YES).unwrap();
                    (
                        book.sync_state().kind(),
                        book.counters().pending_batch_flushes,
                    )
                };
                if sample.1 > 0 {
                    break sample;
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await;
        // Always stop the client, including when the observation deadline fails.
        commands.send(WsCommand::Shutdown).await.unwrap();
        observed.expect("the complete pending batch must reach the quiet finalizer")
    });

    client.run(&mut receiver).await.unwrap();
    assert_eq!(completion.await.unwrap(), (SyncStateKind::Synced, 1));
    let (mut protocol, _, _, _) = client.into_parts();
    {
        let books = protocol.books();
        let book = books.get(ASSET_A_YES).unwrap();
        assert_eq!(book.sync_state().kind(), SyncStateKind::Synced);
        assert_eq!(book.counters().pending_batch_events, 2);
        assert_eq!(book.counters().pending_batch_flushes, 1);
        assert_eq!(book.counters().hash_verifications_failed, 0);
    }
    assert!(protocol.drain_resync_requests().is_empty());
}

#[derive(Debug, Default)]
struct MemoryLatencyObserver {
    observations: Vec<LatencyObservation>,
}

impl LatencyObserver for MemoryLatencyObserver {
    fn observe(&mut self, observation: LatencyObservation) {
        self.observations.push(observation);
    }
}

#[derive(Debug, Default)]
struct MemoryRecordingHook {
    lines: Vec<RecordingLine>,
}

impl RecordingHook for MemoryRecordingHook {
    fn try_record(&mut self, line: RecordingLine) -> Result<(), pm_marketdata::RecordingHookError> {
        self.lines.push(line);
        Ok(())
    }
}

#[tokio::test]
async fn in_memory_transport_records_v1_jsonl_payload_and_segmented_latency() {
    let books = BookSet::from_markets([market(MARKET_A, ASSET_A_YES, ASSET_A_NO)]).unwrap();
    let snapshot = signed_snapshot(
        MARKET_A,
        ASSET_A_YES,
        "1000",
        vec![level("0.4", "100")],
        vec![level("0.6", "100")],
    );
    let transport = InMemoryTransport {
        incoming: VecDeque::from([InboundMessage::Text(
            book_event_value(&snapshot).to_string(),
        )]),
        ..InMemoryTransport::default()
    };
    let config = MarketWsConfig {
        backoff: BackoffPolicy::new(Duration::ZERO, Duration::ZERO),
        stable_connection_period: Duration::from_secs(30),
        ping_interval: Duration::from_secs(30),
        ..MarketWsConfig::default()
    };
    let mut client = MarketWsClient::new(
        transport,
        books,
        config,
        MemoryRecordingHook::default(),
        MemoryLatencyObserver::default(),
    )
    .unwrap();
    let (commands, mut receiver) = mpsc::channel(1);
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(10)).await;
        commands.send(WsCommand::Shutdown).await.unwrap();
    });
    client.run(&mut receiver).await.unwrap();
    let (_protocol, _transport, recording, latency) = client.into_parts();

    assert_eq!(recording.lines.len(), 1);
    assert_eq!(recording.lines[0].v, RECORDING_SCHEMA_VERSION);
    assert_eq!(recording.lines[0].kind, RecordingKind::WsEvent);
    assert_eq!(recording.lines[0].payload["event_type"], "book");
    assert_eq!(latency.observations.len(), 1);
    assert!(
        latency.observations[0].apply_complete_mono_us
            >= latency.observations[0].decode_complete_mono_us
    );
    assert!(
        latency.observations[0].publish_intent_complete_mono_us
            >= latency.observations[0].apply_complete_mono_us
    );
}

#[tokio::test]
async fn async_jsonl_recorder_writes_t14_v1_without_blocking_the_caller() {
    let unique = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let path = std::env::temp_dir().join(format!(
        "pm-marketdata-ws-recorder-{}-{unique}.jsonl",
        std::process::id()
    ));
    let (mut recorder, writer) = pm_marketdata::AsyncJsonlRecorder::create(&path, 4)
        .await
        .unwrap();
    let receipt = recorder
        .try_record_with_receipt(RecordingLine::new(
            123,
            RecordingKind::WsEvent,
            json!({"event_type": "best_bid_ask"}),
        ))
        .unwrap()
        .expect("async recorder must return a sidecar receipt");
    drop(recorder);
    writer.await.unwrap().unwrap();

    let contents = tokio::fs::read_to_string(&path).await.unwrap();
    let line: RecordingLine = serde_json::from_str(contents.trim()).unwrap();
    assert_eq!(line.v, RECORDING_SCHEMA_VERSION);
    assert_eq!(line.recv_ts_us, 123);
    assert_eq!(line.kind, RecordingKind::WsEvent);
    let index_path = path.with_file_name(format!(
        "{}.index.jsonl",
        path.file_name().unwrap().to_string_lossy()
    ));
    let index: Value =
        serde_json::from_str(tokio::fs::read_to_string(&index_path).await.unwrap().trim()).unwrap();
    assert_eq!(index["schema_version"], 1);
    assert_eq!(index["run_id"], receipt.run_id);
    assert_eq!(index["raw_record_id"], receipt.raw_record_id);
    assert_eq!(index["gap_epoch"], 0);
    assert_eq!(index["segment"], 0);
    assert_eq!(index["line"], 1);
    assert_eq!(index["raw_sha1"].as_str().unwrap().len(), 40);
    tokio::fs::remove_file(path).await.unwrap();
    tokio::fs::remove_file(index_path).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cloned_raw_receipts_follow_physical_writer_order() {
    let unique = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let path = std::env::temp_dir().join(format!(
        "pm-marketdata-concurrent-receipts-{}-{unique}.jsonl",
        std::process::id()
    ));
    let (recorder, writer) = pm_marketdata::AsyncJsonlRecorder::create(&path, 64)
        .await
        .unwrap();
    let mut tasks = Vec::new();
    for ordinal in 0_u64..32 {
        let mut clone = recorder.clone();
        tasks.push(tokio::spawn(async move {
            clone
                .try_record_with_receipt(RecordingLine::new(
                    ordinal,
                    RecordingKind::WsEvent,
                    json!({"event_type": "best_bid_ask", "ordinal": ordinal}),
                ))
                .unwrap()
                .unwrap()
        }));
    }
    for task in tasks {
        task.await.unwrap();
    }
    drop(recorder);
    writer.await.unwrap().unwrap();

    let index_path = path.with_file_name(format!(
        "{}.index.jsonl",
        path.file_name().unwrap().to_string_lossy()
    ));
    let indexes = tokio::fs::read_to_string(&index_path).await.unwrap();
    let raw_ids = indexes
        .lines()
        .map(|line| {
            serde_json::from_str::<Value>(line).unwrap()["raw_record_id"]
                .as_u64()
                .unwrap()
        })
        .collect::<Vec<_>>();
    assert_eq!(raw_ids, (1_u64..=32).collect::<Vec<_>>());

    tokio::fs::remove_file(path).await.unwrap();
    tokio::fs::remove_file(index_path).await.unwrap();
}

#[tokio::test]
async fn causal_lineage_tracks_max_raw_id_when_lock_order_differs_from_raw_order() {
    let unique = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let base = std::env::temp_dir().join(format!(
        "pm-marketdata-causal-raw-order-{}-{unique}",
        std::process::id()
    ));
    let raw_path = base.with_extension("jsonl");
    let journal_path = base.with_extension("causal.jsonl");
    let (recorder, raw_writer) = pm_marketdata::AsyncJsonlRecorder::create_rotating_with_run_id(
        &raw_path,
        8,
        1024 * 1024,
        "causal-raw-order-run",
    )
    .await
    .unwrap();
    let (journal, journal_writer) =
        ReferenceJournalHandle::create(&journal_path, 8, recorder.status())
            .await
            .unwrap();
    let mut books = BookSet::from_markets([market(MARKET_A, ASSET_A_YES, ASSET_A_NO)]).unwrap();
    books.install_reference_journal(journal.clone());
    let snapshot = signed_snapshot(
        MARKET_A,
        ASSET_A_YES,
        "1000",
        vec![level("0.4", "100")],
        vec![level("0.6", "100")],
    );
    let before = ReferenceBookState::capture(books.get(ASSET_A_YES).unwrap());
    *books.get_mut(ASSET_A_YES).unwrap() = OrderBook::from_book_snapshot(&snapshot);
    let after = ReferenceBookState::capture(books.get(ASSET_A_YES).unwrap());
    let context = |raw_record_id| WsCausalContext {
        raw: RawRecordingReceipt {
            run_id: "causal-raw-order-run".to_owned(),
            raw_record_id,
            gap_epoch: 0,
        },
        connection_generation: 1,
        frame_ordinal: raw_record_id,
        event_ordinal: 0,
        asset_ordinal: 0,
    };
    books.record_reference_ws_mutation(
        ASSET_A_YES,
        ReferenceTransition {
            replay_actions: vec![pm_orderbook::recorded::RecordedBookAction::ApplyBook],
            mutation_started_at_ms: 1,
            source: ReferenceMutationSource::WsBook,
            disposition: ReferenceDisposition::VerifiedRoot,
            connection_generation: None,
            context: Some(context(2).into()),
            before,
            after: after.clone(),
            barrier_reason: None,
        },
    );
    books.record_reference_ws_mutation(
        ASSET_A_YES,
        ReferenceTransition {
            replay_actions: vec![pm_orderbook::recorded::RecordedBookAction::PriceChange],
            mutation_started_at_ms: 1,
            source: ReferenceMutationSource::WsPriceChange,
            disposition: ReferenceDisposition::VerifiedMutation,
            connection_generation: None,
            context: Some(context(1).into()),
            before: after.clone(),
            after,
            barrier_reason: None,
        },
    );
    let lineage = books.reference_evidence(ASSET_A_YES).unwrap().lineage;
    assert_eq!(lineage.root_raw_record_id, Some(2));
    assert_eq!(lineage.tail_raw_record_id, Some(1));
    assert_eq!(lineage.max_raw_record_id, Some(2));

    drop(books);
    journal.shutdown().await.unwrap();
    journal_writer.await.unwrap().unwrap();
    drop(recorder);
    raw_writer.await.unwrap().unwrap();
    let index_path = raw_path.with_file_name(format!(
        "{}.index.jsonl",
        raw_path.file_name().unwrap().to_string_lossy()
    ));
    tokio::fs::remove_file(raw_path).await.unwrap();
    tokio::fs::remove_file(index_path).await.unwrap();
    tokio::fs::remove_file(journal_path).await.unwrap();

    let duplicate_path = base.with_extension("duplicate.jsonl");
    let (mut first_run, first_writer) =
        pm_marketdata::AsyncJsonlRecorder::create_rotating_with_run_id(
            &duplicate_path,
            4,
            1024,
            "duplicate-run-id",
        )
        .await
        .unwrap();
    first_run
        .try_record(RecordingLine::new(
            1,
            RecordingKind::WsEvent,
            json!({"event_type": "book"}),
        ))
        .unwrap();
    drop(first_run);
    first_writer.await.unwrap().unwrap();
    let error = pm_marketdata::AsyncJsonlRecorder::create_rotating_with_run_id(
        &duplicate_path,
        4,
        1024,
        "duplicate-run-id",
    )
    .await
    .unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::AlreadyExists);
    let duplicate_index = duplicate_path.with_file_name(format!(
        "{}.index.jsonl",
        duplicate_path.file_name().unwrap().to_string_lossy()
    ));
    tokio::fs::remove_file(duplicate_path).await.unwrap();
    tokio::fs::remove_file(duplicate_index).await.unwrap();
}

#[tokio::test]
async fn evidence_writers_refuse_crash_truncated_jsonl_tails() {
    let unique = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let base = std::env::temp_dir().join(format!(
        "pm-marketdata-truncated-evidence-{}-{unique}",
        std::process::id()
    ));

    let raw_path = base.with_extension("raw.jsonl");
    tokio::fs::write(&raw_path, b"{\"v\":1}").await.unwrap();
    let error = pm_marketdata::AsyncJsonlRecorder::create(&raw_path, 4)
        .await
        .unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);
    tokio::fs::remove_file(&raw_path).await.unwrap();

    tokio::fs::write(&raw_path, b"{\"v\":1}\n").await.unwrap();
    let index_path = raw_path.with_file_name(format!(
        "{}.index.jsonl",
        raw_path.file_name().unwrap().to_string_lossy()
    ));
    tokio::fs::write(&index_path, b"{\"schema_version\":1}")
        .await
        .unwrap();
    let error = pm_marketdata::AsyncJsonlRecorder::create(&raw_path, 4)
        .await
        .unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);
    tokio::fs::remove_file(&index_path).await.unwrap();

    let (mut recorder, raw_writer) = pm_marketdata::AsyncJsonlRecorder::create(&raw_path, 4)
        .await
        .unwrap();
    let journal_path = base.with_extension("journal.jsonl");
    tokio::fs::write(&journal_path, b"{\"schema_version\":1}")
        .await
        .unwrap();
    let error = ReferenceJournalHandle::create(&journal_path, 4, recorder.status())
        .await
        .unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);

    raw_writer.abort();
    let _ = raw_writer.await;
    assert_eq!(
        recorder
            .try_record_with_receipt(RecordingLine::new(
                1,
                RecordingKind::WsEvent,
                json!({"event_type": "best_bid_ask"}),
            ))
            .unwrap_err(),
        pm_marketdata::RecordingHookError::WriterClosed
    );
    assert_eq!(recorder.status().checkpoint().gap_epoch, 1);
    drop(recorder);
    tokio::fs::remove_file(raw_path).await.unwrap();
    tokio::fs::remove_file(index_path).await.unwrap();
    tokio::fs::remove_file(journal_path).await.unwrap();
}

#[tokio::test]
async fn rest_root_before_fresh_dump_allows_normal_ws_mutation_but_not_a_new_generation() {
    let base = std::env::temp_dir().join(format!(
        "pm-rest-before-ws-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    tokio::fs::create_dir(&base).await.unwrap();
    let raw_path = base.join("source.jsonl");
    let journal_path = base.join("journal.jsonl");
    let (mut recorder, raw_writer) =
        pm_marketdata::AsyncJsonlRecorder::create_rotating_with_run_id(
            &raw_path,
            32,
            1_000_000,
            "rest-first-run",
        )
        .await
        .unwrap();
    let (journal, journal_writer) =
        ReferenceJournalHandle::create(&journal_path, 32, recorder.status())
            .await
            .unwrap();
    let mut protocol = protocol_with_market();
    protocol.install_reference_journal(journal.clone());
    protocol.on_connected(Duration::from_secs(1));
    protocol.on_subscribe_success(Duration::from_secs(2));
    let root = signed_snapshot(
        MARKET_A,
        ASSET_A_YES,
        "1000",
        vec![level("0.4", "100")],
        vec![level("0.6", "100")],
    );
    let receipt = recorder
        .try_record_with_receipt(RecordingLine::new(
            1,
            RecordingKind::RestBook,
            serde_json::to_value(&root).unwrap(),
        ))
        .unwrap()
        .unwrap();
    let generation = protocol.shared_connection_state().snapshot().generation;
    {
        let mut books = protocol.books_mut();
        let book = books.get_mut(ASSET_A_YES).unwrap();
        if matches!(book.sync_state(), SyncState::Dirty { .. }) {
            book.begin_resync("1000").unwrap();
        }
        let before = ReferenceBookState::capture(book);
        book.complete_resync(&root).unwrap();
        let after = ReferenceBookState::capture(book);
        books.record_reference_ws_mutation(
            ASSET_A_YES,
            ReferenceTransition {
                replay_actions: vec![pm_orderbook::recorded::RecordedBookAction::CompleteResync],
                mutation_started_at_ms: 1,
                source: ReferenceMutationSource::RestResync,
                disposition: ReferenceDisposition::VerifiedRoot,
                connection_generation: Some(generation),
                context: Some(pm_marketdata::ReferenceCausalContext::Rest(
                    pm_marketdata::RestCausalContext {
                        raw: receipt,
                        connection_generation: generation,
                    },
                )),
                before,
                after,
                barrier_reason: None,
            },
        );
    }
    let original_root = protocol
        .books()
        .reference_evidence(ASSET_A_YES)
        .unwrap()
        .lineage
        .root_causal_seq;
    let full = signed_snapshot(
        MARKET_A,
        ASSET_A_YES,
        "1001",
        vec![level("0.41", "100")],
        vec![level("0.59", "100")],
    );
    let mut payload = book_event_value(&full);
    for field in [
        "min_order_size",
        "tick_size",
        "neg_risk",
        "last_trade_price",
    ] {
        payload.as_object_mut().unwrap().remove(field);
    }
    let receipt = recorder
        .try_record_with_receipt(RecordingLine::new(
            2,
            RecordingKind::WsEvent,
            payload.clone(),
        ))
        .unwrap()
        .unwrap();
    protocol.handle_recorded_json_value(payload, Some(receipt));
    let lineage = protocol
        .books()
        .reference_evidence(ASSET_A_YES)
        .unwrap()
        .lineage;
    assert_eq!(lineage.status, ReferenceLineageStatus::Complete);
    assert_eq!(lineage.root_causal_seq, original_root);
    assert!(lineage.tail_causal_seq > lineage.root_causal_seq);

    protocol.on_disconnected(Duration::from_secs(3));
    protocol.on_connected(Duration::from_secs(4));
    protocol.on_subscribe_success(Duration::from_secs(5));
    let recovery = signed_snapshot(
        MARKET_A,
        ASSET_A_YES,
        "1002",
        vec![level("0.42", "100")],
        vec![level("0.58", "100")],
    );
    let payload = book_event_value(&recovery);
    let receipt = recorder
        .try_record_with_receipt(RecordingLine::new(
            3,
            RecordingKind::WsEvent,
            payload.clone(),
        ))
        .unwrap()
        .unwrap();
    protocol.handle_recorded_json_value(payload, Some(receipt));
    let lineage = protocol
        .books()
        .reference_evidence(ASSET_A_YES)
        .unwrap()
        .lineage;
    assert_eq!(lineage.status, ReferenceLineageStatus::Complete);
    assert_ne!(lineage.root_causal_seq, original_root);
    assert_ne!(lineage.connection_generation, Some(generation));
    journal.shutdown().await.unwrap();
    journal_writer.await.unwrap().unwrap();
    drop(recorder);
    raw_writer.await.unwrap().unwrap();
    tokio::fs::remove_dir_all(base).await.unwrap();
}

#[tokio::test]
async fn reference_lineage_extends_normal_ws_books_and_journals_real_barriers() {
    let unique = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let base = std::env::temp_dir().join(format!(
        "pm-marketdata-reference-evidence-{}-{unique}",
        std::process::id()
    ));
    let raw_path = base.with_extension("jsonl");
    let journal_path = base.with_extension("causal.jsonl");
    let (mut recorder, raw_writer) =
        pm_marketdata::AsyncJsonlRecorder::create_rotating_with_run_id(
            &raw_path,
            16,
            1024 * 1024,
            "reference-test-run",
        )
        .await
        .unwrap();
    let (journal, journal_writer) =
        ReferenceJournalHandle::create(&journal_path, 16, recorder.status())
            .await
            .unwrap();

    let mut protocol = protocol_with_market();
    protocol.install_reference_journal(journal.clone());
    protocol.on_connected(Duration::from_secs(1));
    protocol.on_subscribe_success(Duration::from_secs(2));
    let root = signed_snapshot(
        MARKET_A,
        ASSET_A_YES,
        "1000",
        vec![level("0.4", "100")],
        vec![level("0.6", "100")],
    );
    let payload = book_event_value(&root);
    let receipt = recorder
        .try_record_with_receipt(RecordingLine::new(
            1,
            RecordingKind::WsEvent,
            payload.clone(),
        ))
        .unwrap()
        .unwrap();
    let report = protocol.handle_recorded_json_value(payload, Some(receipt.clone()));
    assert!(matches!(
        report.dispositions.as_slice(),
        [EventDisposition::Book {
            outcome: ApplyOutcome::Applied { verified: true, .. },
            ..
        }]
    ));
    let evidence = protocol
        .books()
        .reference_evidence(ASSET_A_YES)
        .expect("journal is installed");
    assert!(matches!(
        evidence.lineage.status,
        ReferenceLineageStatus::Complete
    ));
    assert_eq!(
        evidence.lineage.root_raw_record_id,
        Some(receipt.raw_record_id)
    );
    assert!(evidence.lineage.root_causal_seq.is_some_and(|seq| seq > 0));
    assert_eq!(
        evidence.lineage.root_causal_seq,
        evidence.lineage.tail_causal_seq
    );

    protocol.record_recording_failure();
    assert_eq!(
        protocol
            .books()
            .reference_evidence(ASSET_A_YES)
            .unwrap()
            .lineage
            .status,
        ReferenceLineageStatus::Incomplete {
            reason: "raw_recording_gap".to_owned()
        }
    );
    let recovered_root = signed_snapshot(
        MARKET_A,
        ASSET_A_YES,
        "1001",
        vec![level("0.4", "100")],
        vec![level("0.6", "100")],
    );
    let payload = book_event_value(&recovered_root);
    let receipt = recorder
        .try_record_with_receipt(RecordingLine::new(
            2,
            RecordingKind::WsEvent,
            payload.clone(),
        ))
        .unwrap()
        .unwrap();
    let _ = protocol.handle_recorded_json_value(payload, Some(receipt));
    assert!(matches!(
        protocol
            .books()
            .reference_evidence(ASSET_A_YES)
            .unwrap()
            .lineage
            .status,
        ReferenceLineageStatus::Complete
    ));
    let recovered_root_seq = protocol
        .books()
        .reference_evidence(ASSET_A_YES)
        .unwrap()
        .lineage
        .root_causal_seq;

    let last_trade = MarketEvent::LastTradePrice(LastTradePriceEvent {
        asset_id: ASSET_A_YES.to_owned(),
        market: MARKET_A.to_owned(),
        price: price("0.5"),
        size: size("1"),
        fee_rate_bps: Some("0".to_owned()),
        side: Side::Buy,
        timestamp: "1001".to_owned(),
        transaction_hash: None,
    });
    let payload = serde_json::to_value(last_trade).unwrap();
    let receipt = recorder
        .try_record_with_receipt(RecordingLine::new(
            3,
            RecordingKind::WsEvent,
            payload.clone(),
        ))
        .unwrap()
        .unwrap();
    let _ = protocol.handle_recorded_json_value(payload, Some(receipt));

    let inherited_metadata = signed_snapshot(
        MARKET_A,
        ASSET_A_YES,
        "1002",
        vec![level("0.41", "100")],
        vec![level("0.59", "100")],
    );
    let mut payload = book_event_value(&inherited_metadata);
    let object = payload.as_object_mut().unwrap();
    for inherited_field in [
        "min_order_size",
        "tick_size",
        "neg_risk",
        "last_trade_price",
    ] {
        object.remove(inherited_field);
    }
    let isolated = OrderBook::from_book_snapshot(
        &serde_json::from_value::<pm_core::types::events::BookEvent>(payload.clone()).unwrap(),
    );
    let receipt = recorder
        .try_record_with_receipt(RecordingLine::new(
            4,
            RecordingKind::WsEvent,
            payload.clone(),
        ))
        .unwrap()
        .unwrap();
    let report = protocol.handle_recorded_json_value(payload, Some(receipt));
    assert!(matches!(
        report.dispositions.as_slice(),
        [EventDisposition::Book {
            outcome: ApplyOutcome::Applied { verified: true, .. },
            ..
        }]
    ));
    let evidence = protocol
        .books()
        .reference_evidence(ASSET_A_YES)
        .expect("journal is installed");
    assert_eq!(evidence.lineage.status, ReferenceLineageStatus::Complete);
    assert_eq!(evidence.lineage.root_causal_seq, recovered_root_seq);
    assert!(evidence.lineage.tail_causal_seq > evidence.lineage.root_causal_seq);
    assert!(!isolated.reference_replay_equivalent(protocol.books().get(ASSET_A_YES).unwrap()));

    let unreceipted = signed_snapshot(
        MARKET_A,
        ASSET_A_YES,
        "1003",
        vec![level("0.42", "100")],
        vec![level("0.58", "100")],
    );
    let _ = protocol.handle_json_value(book_event_value(&unreceipted));

    protocol.on_disconnected(Duration::from_secs(3));
    journal.shutdown().await.unwrap();
    journal_writer.await.unwrap().unwrap();
    drop(recorder);
    raw_writer.await.unwrap().unwrap();

    let journal_lines = tokio::fs::read_to_string(&journal_path).await.unwrap();
    let records = journal_lines
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .collect::<Vec<_>>();
    assert!(records.len() >= 4);
    assert!(records
        .iter()
        .any(|record| record["disposition"] == "verified_root"));
    assert!(records.iter().any(|record| {
        record["source"] == "ws_last_trade_price" && record["disposition"] == "pending_mutation"
    }));
    assert!(records
        .iter()
        .any(|record| record["barrier_reason"] == "raw_recording_gap"));
    assert!(records.iter().any(|record| record["source"] == "ws_book"
        && record["after"]["timestamp"] == "1002"
        && record["disposition"] == "verified_mutation"));
    assert!(records
        .iter()
        .any(|record| record["barrier_reason"] == "ws_book_missing_raw_context"));
    assert!(records
        .iter()
        .any(|record| record["barrier_reason"] == "main_ws_disconnected"));

    let index_path = raw_path.with_file_name(format!(
        "{}.index.jsonl",
        raw_path.file_name().unwrap().to_string_lossy()
    ));
    tokio::fs::remove_file(raw_path).await.unwrap();
    tokio::fs::remove_file(index_path).await.unwrap();
    tokio::fs::remove_file(journal_path).await.unwrap();
}

#[tokio::test]
async fn reference_lineage_rejects_a_transition_that_skips_an_unjournaled_state() {
    let unique = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let base = std::env::temp_dir().join(format!(
        "pm-marketdata-reference-chain-gap-{}-{unique}",
        std::process::id()
    ));
    let raw_path = base.with_extension("jsonl");
    let journal_path = base.with_extension("causal.jsonl");
    let (mut recorder, raw_writer) =
        pm_marketdata::AsyncJsonlRecorder::create_rotating_with_run_id(
            &raw_path,
            16,
            1024 * 1024,
            "reference-chain-gap-run",
        )
        .await
        .unwrap();
    let (journal, journal_writer) =
        ReferenceJournalHandle::create(&journal_path, 16, recorder.status())
            .await
            .unwrap();
    let mut protocol = protocol_with_market();
    protocol.install_reference_journal(journal.clone());
    protocol.on_connected(Duration::from_secs(1));
    protocol.on_subscribe_success(Duration::from_secs(2));

    let root = signed_snapshot(
        MARKET_A,
        ASSET_A_YES,
        "1000",
        vec![level("0.4", "100")],
        vec![level("0.6", "100")],
    );
    let payload = book_event_value(&root);
    let receipt = recorder
        .try_record_with_receipt(RecordingLine::new(
            1,
            RecordingKind::WsEvent,
            payload.clone(),
        ))
        .unwrap()
        .unwrap();
    let _ = protocol.handle_recorded_json_value(payload, Some(receipt));

    let hidden = signed_snapshot(
        MARKET_A,
        ASSET_A_YES,
        "1001",
        vec![level("0.41", "100")],
        vec![level("0.59", "100")],
    );
    let hidden_outcome = protocol
        .books_mut()
        .get_mut(ASSET_A_YES)
        .unwrap()
        .apply_book_snapshot_checked(&hidden);
    assert!(matches!(
        hidden_outcome,
        ApplyOutcome::Applied { verified: true, .. }
    ));

    let final_snapshot = signed_snapshot(
        MARKET_A,
        ASSET_A_YES,
        "1002",
        vec![level("0.42", "100"), level("0.41", "100")],
        vec![level("0.59", "100")],
    );
    let change = MarketEvent::PriceChange(PriceChangeEvent {
        market: MARKET_A.to_owned(),
        price_changes: vec![PriceChange {
            asset_id: ASSET_A_YES.to_owned(),
            price: price("0.42"),
            size: size("100"),
            side: Side::Buy,
            hash: Some(final_snapshot.hash),
            best_bid: Some(price("0.42")),
            best_ask: Some(price("0.59")),
        }],
        timestamp: "1002".to_owned(),
    });
    let payload = serde_json::to_value(change).unwrap();
    let receipt = recorder
        .try_record_with_receipt(RecordingLine::new(
            2,
            RecordingKind::WsEvent,
            payload.clone(),
        ))
        .unwrap()
        .unwrap();
    let report = protocol.handle_recorded_json_value(payload, Some(receipt));
    assert!(matches!(
        report.dispositions.as_slice(),
        [EventDisposition::PriceChange {
            outcome: ApplyOutcome::Applied { verified: true, .. },
            ..
        }]
    ));
    let evidence = protocol.books().reference_evidence(ASSET_A_YES).unwrap();
    assert_eq!(
        evidence.lineage.status,
        ReferenceLineageStatus::Incomplete {
            reason: "mutation_before_state_did_not_match_lineage_tail".to_owned()
        }
    );

    protocol.on_intentional_disconnect(Duration::from_secs(3));
    journal.shutdown().await.unwrap();
    journal_writer.await.unwrap().unwrap();
    drop(recorder);
    raw_writer.await.unwrap().unwrap();
    let index_path = raw_path.with_file_name(format!(
        "{}.index.jsonl",
        raw_path.file_name().unwrap().to_string_lossy()
    ));
    tokio::fs::remove_file(raw_path).await.unwrap();
    tokio::fs::remove_file(index_path).await.unwrap();
    tokio::fs::remove_file(journal_path).await.unwrap();
}

#[tokio::test]
async fn same_session_resync_replay_cannot_replace_lineage_with_snapshot_only_root() {
    let unique = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let base = std::env::temp_dir().join(format!(
        "pm-marketdata-reference-resync-replay-{}-{unique}",
        std::process::id()
    ));
    let raw_path = base.with_extension("jsonl");
    let journal_path = base.with_extension("causal.jsonl");
    let (mut recorder, raw_writer) =
        pm_marketdata::AsyncJsonlRecorder::create_rotating_with_run_id(
            &raw_path,
            32,
            1024 * 1024,
            "reference-resync-replay-run",
        )
        .await
        .unwrap();
    let (journal, journal_writer) =
        ReferenceJournalHandle::create(&journal_path, 32, recorder.status())
            .await
            .unwrap();
    let mut protocol = protocol_with_market();
    protocol.install_reference_journal(journal.clone());
    protocol.on_connected(Duration::from_secs(1));
    protocol.on_subscribe_success(Duration::from_secs(2));

    let root = signed_snapshot(
        MARKET_A,
        ASSET_A_YES,
        "600",
        vec![level("0.4", "100")],
        vec![level("0.6", "100")],
    );
    let payload = book_event_value(&root);
    let receipt = recorder
        .try_record_with_receipt(RecordingLine::new(
            1,
            RecordingKind::WsEvent,
            payload.clone(),
        ))
        .unwrap()
        .unwrap();
    let _ = protocol.handle_recorded_json_value(payload, Some(receipt));
    {
        let mut books = protocol.books_mut();
        let book = books.get_mut(ASSET_A_YES).unwrap();
        book.mark_dirty(DirtyReason::ExternalMark);
        book.begin_resync("600").unwrap();
    }

    let final_snapshot = signed_snapshot(
        MARKET_A,
        ASSET_A_YES,
        "620",
        vec![level("0.5", "80"), level("0.4", "100")],
        vec![level("0.6", "100")],
    );
    let buffered = MarketEvent::PriceChange(PriceChangeEvent {
        market: MARKET_A.to_owned(),
        price_changes: vec![PriceChange {
            asset_id: ASSET_A_YES.to_owned(),
            price: price("0.5"),
            size: size("80"),
            side: Side::Buy,
            hash: Some(final_snapshot.hash.clone()),
            best_bid: Some(price("0.5")),
            best_ask: Some(price("0.6")),
        }],
        timestamp: "620".to_owned(),
    });
    let payload = serde_json::to_value(buffered).unwrap();
    let receipt = recorder
        .try_record_with_receipt(RecordingLine::new(
            2,
            RecordingKind::WsEvent,
            payload.clone(),
        ))
        .unwrap()
        .unwrap();
    let _ = protocol.handle_recorded_json_value(payload, Some(receipt));

    let base_snapshot = signed_snapshot(
        MARKET_A,
        ASSET_A_YES,
        "610",
        vec![level("0.4", "100")],
        vec![level("0.6", "100")],
    );
    let payload = book_event_value(&base_snapshot);
    let snapshot_receipt = recorder
        .try_record_with_receipt(RecordingLine::new(
            3,
            RecordingKind::WsEvent,
            payload.clone(),
        ))
        .unwrap()
        .unwrap();
    let report = protocol.handle_recorded_json_value(payload, Some(snapshot_receipt.clone()));
    assert!(matches!(
        report.dispositions.as_slice(),
        [EventDisposition::Book {
            outcome: ApplyOutcome::Applied { verified: true, .. },
            ..
        }]
    ));
    {
        let books = protocol.books();
        assert_eq!(books.get(ASSET_A_YES).unwrap().timestamp(), Some("620"));
        assert!(matches!(
            books
                .reference_evidence(ASSET_A_YES)
                .unwrap()
                .lineage
                .status,
            ReferenceLineageStatus::Incomplete { .. }
        ));
    }

    protocol.on_intentional_disconnect(Duration::from_secs(3));
    journal.shutdown().await.unwrap();
    journal_writer.await.unwrap().unwrap();
    drop(recorder);
    raw_writer.await.unwrap().unwrap();
    let records = tokio::fs::read_to_string(&journal_path).await.unwrap();
    assert!(records.lines().any(|line| {
        let record = serde_json::from_str::<Value>(line).unwrap();
        record["context"]["value"]["raw"]["raw_record_id"] == snapshot_receipt.raw_record_id
            && record["disposition"] == "barrier"
            && record["barrier_reason"] == "ws_recovery_snapshot_not_direct_root"
    }));

    let index_path = raw_path.with_file_name(format!(
        "{}.index.jsonl",
        raw_path.file_name().unwrap().to_string_lossy()
    ));
    tokio::fs::remove_file(raw_path).await.unwrap();
    tokio::fs::remove_file(index_path).await.unwrap();
    tokio::fs::remove_file(journal_path).await.unwrap();
}

struct ReplayJournalFixture {
    root: std::path::PathBuf,
    protocol: MarketWsProtocol,
    recorder: pm_marketdata::AsyncJsonlRecorder,
    journal: ReferenceJournalHandle,
    raw_writer: tokio::task::JoinHandle<std::io::Result<pm_marketdata::RecordingWriterReport>>,
    journal_writer: tokio::task::JoinHandle<std::io::Result<pm_marketdata::RecordingWriterReport>>,
}

impl ReplayJournalFixture {
    async fn new(label: &str, capacity: usize) -> Self {
        Self::with_protocol(label, capacity, protocol_with_market()).await
    }

    async fn with_protocol(label: &str, capacity: usize, mut protocol: MarketWsProtocol) -> Self {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let nonce = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let root = std::env::temp_dir().join(format!(
            "pm-replay-journal-{label}-{}-{nonce}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        tokio::fs::create_dir_all(&root).await.unwrap();
        let (recorder, raw_writer) =
            pm_marketdata::AsyncJsonlRecorder::create_rotating_with_run_id(
                root.join("raw.jsonl"),
                capacity,
                1024 * 1024,
                "replay-journal-test",
            )
            .await
            .unwrap();
        let (journal, journal_writer) =
            ReferenceJournalHandle::create(root.join("journal.jsonl"), capacity, recorder.status())
                .await
                .unwrap();
        protocol.install_reference_journal(journal.clone());
        protocol.on_connected(Duration::from_secs(1));
        protocol.on_subscribe_success(Duration::from_secs(2));
        Self {
            root,
            protocol,
            recorder,
            journal,
            raw_writer,
            journal_writer,
        }
    }

    fn record(&mut self, payload: Value) {
        let _ingress = self.recorder.begin_ingress();
        let receipt = self
            .recorder
            .try_record_with_receipt(RecordingLine::new(
                SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap()
                    .as_micros() as u64,
                RecordingKind::WsEvent,
                payload.clone(),
            ))
            .unwrap()
            .unwrap();
        self.protocol
            .handle_recorded_json_value(payload, Some(receipt));
    }

    async fn finish(self) -> Vec<Value> {
        drop(self.protocol);
        self.journal.shutdown().await.unwrap();
        self.journal_writer.await.unwrap().unwrap();
        drop(self.recorder);
        self.raw_writer.await.unwrap().unwrap();
        let records = tokio::fs::read_to_string(self.root.join("journal.jsonl"))
            .await
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        tokio::fs::remove_dir_all(self.root).await.unwrap();
        records
    }
}

#[tokio::test]
async fn last_trade_false_overflow_still_records_the_actual_mutation() {
    let mut f = ReplayJournalFixture::new("last-trade-overflow", 8192).await;
    let root = signed_snapshot(
        MARKET_A,
        ASSET_A_YES,
        "1000",
        vec![level("0.4", "10")],
        vec![level("0.6", "10")],
    );
    let mut missing = book_event_value(&root);
    for key in [
        "min_order_size",
        "tick_size",
        "neg_risk",
        "last_trade_price",
    ] {
        missing.as_object_mut().unwrap().remove(key);
    }
    f.record(missing);
    let delta = json!({"event_type":"price_change","market":MARKET_A,"timestamp":"1001","price_changes":[{"asset_id":ASSET_A_YES,"price":"0.4","size":"11","side":"BUY","hash":"f".repeat(40)}]});
    for _ in 0..pm_orderbook::RESYNC_DELTA_BUFFER_CAPACITY {
        f.record(delta.clone());
    }
    let before = f
        .protocol
        .books()
        .get(ASSET_A_YES)
        .unwrap()
        .recovery_token();
    assert_eq!(
        f.protocol
            .books()
            .get(ASSET_A_YES)
            .unwrap()
            .resync_buffered_delta_count(),
        pm_orderbook::RESYNC_DELTA_BUFFER_CAPACITY
    );
    f.record(json!({"event_type":"last_trade_price","market":MARKET_A,"asset_id":ASSET_A_NO,"price":"0.5","size":"1","side":"BUY","timestamp":"1002"}));
    let after = f
        .protocol
        .books()
        .get(ASSET_A_YES)
        .unwrap()
        .recovery_token();
    assert_ne!(before, after);
    assert_eq!(
        f.protocol
            .books()
            .get(ASSET_A_YES)
            .unwrap()
            .resync_buffered_delta_count(),
        0
    );
    let rows = f.finish().await;
    let event = rows
        .iter()
        .rev()
        .find(|row| row["asset_id"] == ASSET_A_YES && row["source"] == "ws_last_trade_price")
        .unwrap();
    assert_eq!(event["schema_version"], 3);
    assert_eq!(event["replay_actions"], json!([{"kind":"last_trade"}]));
    assert_eq!(event["before"]["recovery_revision"], before.revision);
    assert_eq!(event["after"]["recovery_revision"], after.revision);
}

#[tokio::test]
async fn same_asset_condition_remap_retires_old_identity_and_creates_pristine_origin() {
    for changed in [false, true] {
        let mut f = ReplayJournalFixture::new("condition-remap", 64).await;
        let old = signed_snapshot(
            MARKET_A,
            ASSET_A_YES,
            "1000",
            vec![level("0.4", "10")],
            vec![level("0.6", "10")],
        );
        f.record(book_event_value(&old));
        let old_root = f
            .protocol
            .books()
            .reference_evidence(ASSET_A_YES)
            .unwrap()
            .lineage
            .root_causal_seq
            .unwrap();
        let previous = market(MARKET_A, ASSET_A_YES, ASSET_A_NO);
        let current = market("replacement-market", ASSET_A_YES, ASSET_A_NO);
        let diff = if changed {
            pm_marketdata::SubscriptionDiff {
                changed: vec![pm_marketdata::ChangedMarket {
                    previous,
                    current: current.clone(),
                }],
                ..Default::default()
            }
        } else {
            pm_marketdata::SubscriptionDiff {
                removed: vec![previous],
                added: vec![current.clone()],
                ..Default::default()
            }
        };
        let update = f.protocol.apply_subscription_diff(&diff).unwrap();
        assert!(update.removed_assets.iter().any(|id| id == ASSET_A_YES));
        assert!(update.added_assets.iter().any(|id| id == ASSET_A_YES));
        let evidence = f.protocol.books().reference_evidence(ASSET_A_YES).unwrap();
        assert!(!evidence.lineage.is_complete());
        assert_eq!(
            *f.protocol.books().get(ASSET_A_YES).unwrap(),
            OrderBook::new(ASSET_A_YES, "replacement-market")
        );
        let new = signed_snapshot(
            "replacement-market",
            ASSET_A_YES,
            "1001",
            vec![level("0.4", "12")],
            vec![level("0.6", "10")],
        );
        f.record(book_event_value(&new));
        let new_root = f
            .protocol
            .books()
            .reference_evidence(ASSET_A_YES)
            .unwrap()
            .lineage
            .root_causal_seq
            .unwrap();
        assert!(new_root > old_root);
        let rows = f.finish().await;
        let genesis = rows
            .iter()
            .find(|row| {
                row["asset_id"] == ASSET_A_YES
                    && row["condition_id"] == "replacement-market"
                    && row["disposition"] == "bootstrap_origin"
            })
            .unwrap();
        assert!(genesis["causal_seq"].as_u64().unwrap() > old_root);
        assert!(genesis["causal_seq"].as_u64().unwrap() < new_root);
        assert!(rows.iter().any(|row| row["asset_id"] == ASSET_A_YES
            && row["condition_id"] == MARKET_A
            && row["barrier_reason"] == "asset_retired"));
    }
}

#[tokio::test]
async fn attaching_journal_after_a_mutation_cannot_invent_pristine_genesis() {
    let mut protocol = protocol_with_market();
    let seed = signed_snapshot(
        MARKET_A,
        ASSET_A_YES,
        "1000",
        vec![level("0.4", "10")],
        vec![level("0.6", "10")],
    );
    protocol.handle_json_value(book_event_value(&seed));
    assert!(protocol
        .books()
        .get(ASSET_A_YES)
        .unwrap()
        .sync_state()
        .is_synced());
    let f = ReplayJournalFixture::with_protocol("late-attach", 64, protocol).await;
    assert!(!f
        .protocol
        .books()
        .reference_evidence(ASSET_A_YES)
        .unwrap()
        .lineage
        .is_complete());
    let records = f.finish().await;
    assert!(!records
        .iter()
        .any(|r| r["asset_id"] == ASSET_A_YES && r["source"] == "asset_genesis"));
    assert!(records
        .iter()
        .any(|r| r["asset_id"] == ASSET_A_NO && r["source"] == "asset_genesis"));
}

#[tokio::test]
async fn partial_genesis_enqueue_failure_never_exposes_a_complete_origin() {
    let f = ReplayJournalFixture::new("queue-full", 1).await;
    for asset in [ASSET_A_YES, ASSET_A_NO] {
        let evidence = f.protocol.books().reference_evidence(asset).unwrap();
        assert!(!evidence.lineage.is_complete());
        assert!(evidence.lineage.replay_dependency.is_none());
        assert!(evidence.lineage.root_causal_seq.is_none());
        assert!(evidence.global_invalidation_epoch > 0);
    }
    f.finish().await;
}
