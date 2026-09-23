use std::collections::{BTreeMap, VecDeque};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use pm_core::types::events::{BookEvent, MarketEvent, PriceChange, PriceChangeEvent, Side};
use pm_core::types::rest::OrderBookResponse;
use pm_core::types::{BookLevel, Price, Size};
use pm_marketdata::{
    AsyncJsonlRecorder, BackoffPolicy, BookSet, DiscoveredMarket, EventDisposition, MarketSource,
    MarketWsProtocol, MetricsRegistry, SubscriptionDiff, TargetRefreshCause, TargetRefreshError,
    TargetRefreshFloor, TargetRefreshRequest, TargetRefreshWorker, TargetSnapshotClient,
};
use pm_orderbook::{
    generate_orderbook_summary_hash, ApplyOutcome, ApplyRejection, BatchFinalizeOutcome,
    DirtyReason, SyncState,
};
use tokio::sync::{mpsc, Notify};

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

fn market(index: usize) -> DiscoveredMarket {
    DiscoveredMarket {
        condition_id: format!("market-{index}"),
        yes_asset_id: format!("asset-{index}-yes"),
        no_asset_id: format!("asset-{index}-no"),
        slug: format!("bitcoin-up-or-down-{index}"),
        event_slug: format!("bitcoin-up-or-down-{index}"),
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
    market: &str,
    asset_id: &str,
    timestamp: &str,
    bid_size: &str,
) -> OrderBookResponse {
    signed_snapshot_at(market, asset_id, timestamp, "0.3", bid_size)
}

fn signed_snapshot_at(
    market: &str,
    asset_id: &str,
    timestamp: &str,
    bid_price: &str,
    bid_size: &str,
) -> OrderBookResponse {
    let mut snapshot = OrderBookResponse {
        market: market.to_owned(),
        asset_id: asset_id.to_owned(),
        timestamp: timestamp.to_owned(),
        hash: String::new(),
        bids: vec![level(bid_price, bid_size)],
        asks: vec![level("0.7", "100")],
        min_order_size: size("100"),
        tick_size: price("0.01"),
        neg_risk: false,
        last_trade_price: Some(price("0.5").into()),
    };
    snapshot.hash = generate_orderbook_summary_hash(&snapshot).expect("snapshot must hash");
    snapshot
}

fn websocket_snapshot(snapshot: &OrderBookResponse) -> BookEvent {
    BookEvent {
        asset_id: snapshot.asset_id.clone(),
        market: snapshot.market.clone(),
        bids: snapshot.bids.clone(),
        asks: snapshot.asks.clone(),
        timestamp: snapshot.timestamp.clone(),
        hash: Some(snapshot.hash.clone()),
        min_order_size: Some(snapshot.min_order_size),
        tick_size: Some(snapshot.tick_size),
        neg_risk: Some(snapshot.neg_risk),
        last_trade_price: snapshot.last_trade_price,
    }
}

fn protocol_with_snapshots(snapshots: &[OrderBookResponse]) -> MarketWsProtocol {
    let markets = snapshots
        .iter()
        .map(|snapshot| {
            snapshot
                .market
                .strip_prefix("market-")
                .expect("test market suffix")
                .parse::<usize>()
                .expect("test market index")
        })
        .collect::<std::collections::BTreeSet<_>>()
        .into_iter()
        .map(market)
        .collect::<Vec<_>>();
    let books = BookSet::from_markets(markets).expect("test markets must build");
    let mut protocol = MarketWsProtocol::new(
        books,
        BackoffPolicy::new(Duration::from_secs(1), Duration::from_secs(64)),
        Duration::from_secs(30),
    );
    protocol.on_connected(Duration::ZERO);
    protocol.on_subscribe_success(Duration::from_millis(1));
    for snapshot in snapshots {
        let payload = serde_json::to_value(MarketEvent::Book(websocket_snapshot(snapshot)))
            .expect("book event must serialize");
        let report = protocol.handle_json_value(payload);
        assert!(matches!(
            report.dispositions.as_slice(),
            [EventDisposition::Book {
                outcome: ApplyOutcome::Applied { verified: true, .. },
                ..
            }]
        ));
    }
    protocol
}

fn initial_snapshots(markets: usize, timestamp: &str) -> Vec<OrderBookResponse> {
    (0..markets)
        .flat_map(|index| {
            let market = market(index);
            [
                signed_snapshot(&market.condition_id, &market.yes_asset_id, timestamp, "100"),
                signed_snapshot(&market.condition_id, &market.no_asset_id, timestamp, "100"),
            ]
        })
        .collect()
}

fn persistent_mismatch_request(
    protocol: &MarketWsProtocol,
    rest: &OrderBookResponse,
) -> TargetRefreshRequest {
    let books = protocol.shared_books();
    let (local_timestamp, local_hash) = {
        let books = books.read();
        let book = books.get(&rest.asset_id).expect("target book must exist");
        (
            book.timestamp().expect("verified timestamp").to_owned(),
            book.calculate_hash().expect("verified hash"),
        )
    };
    let recovery_token = {
        let mut books = books.write();
        let book = books
            .get_mut(&rest.asset_id)
            .expect("target book must remain mapped");
        assert!(book.mark_persistent_rest_mismatch(
            &local_timestamp,
            &local_hash,
            rest.timestamp.clone(),
            rest.hash.clone(),
        ));
        book.recovery_token()
    };
    TargetRefreshRequest {
        asset_id: rest.asset_id.clone(),
        market: rest.market.clone(),
        connection_generation: protocol.shared_connection_state().snapshot().generation,
        cause: TargetRefreshCause::PersistentRestMismatch {
            local_timestamp: local_timestamp.clone(),
            local_hash: local_hash.clone(),
            rest_timestamp: rest.timestamp.clone(),
            rest_hash: rest.hash.clone(),
        },
        floor: TargetRefreshFloor::VerifiedRoot {
            timestamp: local_timestamp,
            hash: local_hash,
        },
        recovery_token,
    }
}

fn snapshot_rollback_request(
    protocol: &MarketWsProtocol,
    rest: &OrderBookResponse,
    observed_watermark: &str,
) -> TargetRefreshRequest {
    let original_trigger = DirtyReason::HashMismatch {
        expected: format!("advertised-{observed_watermark}"),
        actual: format!("computed-{observed_watermark}"),
    };
    let books = protocol.shared_books();
    let recovery_token = {
        let mut books = books.write();
        let book = books
            .get_mut(&rest.asset_id)
            .expect("rollback target must exist");
        book.mark_dirty(original_trigger.clone());
        let _ = book.apply_price_change_checked(&PriceChangeEvent {
            market: rest.market.clone(),
            price_changes: vec![PriceChange {
                asset_id: rest.asset_id.clone(),
                price: price("0.3"),
                size: size("100"),
                side: Side::Buy,
                hash: None,
                best_bid: Some(price("0.3")),
                best_ask: Some(price("0.7")),
            }],
            timestamp: observed_watermark.to_owned(),
        });
        assert_eq!(book.resync_observed_watermark(), Some(observed_watermark));
        book.begin_resync(observed_watermark).unwrap();
        assert_eq!(
            book.complete_resync(rest).unwrap(),
            ApplyOutcome::Rejected {
                reason: ApplyRejection::SnapshotRollback
            }
        );
        book.recovery_token()
    };
    TargetRefreshRequest {
        asset_id: rest.asset_id.clone(),
        market: rest.market.clone(),
        connection_generation: protocol.shared_connection_state().snapshot().generation,
        cause: TargetRefreshCause::SnapshotRollbackStall {
            original_trigger: pm_marketdata::ResyncTrigger::IntegrityFault(original_trigger),
            observed_watermark: observed_watermark.to_owned(),
            rest_timestamp: rest.timestamp.clone(),
            rest_hash: rest.hash.clone(),
            homogeneous_rounds: 3,
            elapsed_ms: 15_000,
        },
        floor: TargetRefreshFloor::ObservedWatermark {
            timestamp: observed_watermark.to_owned(),
        },
        recovery_token,
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct BookEvidence {
    state: SyncState,
    timestamp: Option<String>,
    hash: String,
    bids: BTreeMap<Price, Size>,
    asks: BTreeMap<Price, Size>,
}

fn book_evidence(protocol: &MarketWsProtocol, asset_id: &str) -> BookEvidence {
    let books = protocol.books();
    let book = books.get(asset_id).expect("book must exist");
    BookEvidence {
        state: book.sync_state().clone(),
        timestamp: book.timestamp().map(str::to_owned),
        hash: book.calculate_hash().expect("book must remain hashable"),
        bids: book.bids().clone(),
        asks: book.asks().clone(),
    }
}

type MockResponse = Result<BookEvent, TargetRefreshError>;
type MockResponses = BTreeMap<String, VecDeque<MockResponse>>;

#[derive(Clone, Default)]
struct MockTargetClient {
    responses: Arc<Mutex<MockResponses>>,
    calls: Arc<AtomicUsize>,
}

impl MockTargetClient {
    fn with_responses(
        responses: impl IntoIterator<Item = (String, Result<BookEvent, TargetRefreshError>)>,
    ) -> Self {
        let mut by_asset = MockResponses::new();
        for (asset_id, response) in responses {
            by_asset.entry(asset_id).or_default().push_back(response);
        }
        Self {
            responses: Arc::new(Mutex::new(by_asset)),
            calls: Arc::new(AtomicUsize::new(0)),
        }
    }

    fn call_count(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
}

impl TargetSnapshotClient for MockTargetClient {
    fn fetch_snapshot<'a>(
        &'a self,
        asset_id: &'a str,
        _market: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<BookEvent, TargetRefreshError>> + Send + 'a>> {
        Box::pin(async move {
            self.calls.fetch_add(1, Ordering::SeqCst);
            self.responses
                .lock()
                .expect("mock responses lock")
                .get_mut(asset_id)
                .and_then(VecDeque::pop_front)
                .unwrap_or_else(|| {
                    Err(TargetRefreshError::Transport(format!(
                        "no mock response for {asset_id}"
                    )))
                })
        })
    }
}

#[tokio::test]
async fn isolated_equal_timestamp_refresh_recovers_only_target_without_main_ws_churn() {
    let initial = initial_snapshots(2, "1000");
    let protocol = protocol_with_snapshots(&initial);
    let target_asset = "asset-0-yes";
    let rest_conflict = signed_snapshot("market-0", target_asset, "1000", "120");
    let request = persistent_mismatch_request(&protocol, &rest_conflict);
    let peer_assets = ["asset-0-no", "asset-1-yes", "asset-1-no"];
    let peer_before = peer_assets.map(|asset_id| (asset_id, book_evidence(&protocol, asset_id)));
    let session_before = protocol.shared_connection_state().snapshot();
    let counters_before = protocol.counters().clone();
    let fresh = signed_snapshot("market-0", target_asset, "1000", "130");
    let client = MockTargetClient::with_responses([(
        target_asset.to_owned(),
        Ok(websocket_snapshot(&fresh)),
    )]);
    let observer = client.clone();
    let metrics = MetricsRegistry::default();
    let worker = TargetRefreshWorker::new(
        client,
        protocol.shared_books(),
        protocol.shared_connection_state(),
    )
    .with_metrics(metrics.handle())
    .with_limits(1, Duration::ZERO, Duration::from_secs(1), Duration::ZERO);
    let (sender, receiver) = mpsc::channel(4);
    sender.send(request).await.unwrap();
    drop(sender);

    let report = worker.run(receiver).await;

    assert_eq!(report.requests_received, 1);
    assert_eq!(report.succeeded, 1);
    assert_eq!(report.stale, 0);
    assert_eq!(report.delivery_failed, 0);
    assert_eq!(observer.call_count(), 1);
    let recovered = book_evidence(&protocol, target_asset);
    assert!(recovered.state.is_synced());
    assert_eq!(recovered.timestamp.as_deref(), Some("1000"));
    assert_eq!(recovered.hash, fresh.hash);
    assert_eq!(recovered.bids.get(&price("0.3")), Some(&size("130")));
    for (asset_id, evidence) in peer_before {
        assert_eq!(book_evidence(&protocol, asset_id), evidence);
    }
    assert_eq!(
        protocol.shared_connection_state().snapshot(),
        session_before
    );
    assert_eq!(protocol.counters(), &counters_before);
    assert_eq!(
        metrics
            .snapshot()
            .resync
            .target_refresh
            .persistent_rest_mismatch
            .succeeded,
        1
    );
}

#[tokio::test]
async fn incident_older_self_valid_snapshots_preserve_verified_depth_and_stay_dirty() {
    let mut initial = initial_snapshots(2, "1");
    initial.retain(|snapshot| snapshot.asset_id.ends_with("-no"));
    initial.push(signed_snapshot(
        "market-0",
        "asset-0-yes",
        "1784963859081",
        "830",
    ));
    initial.push(signed_snapshot_at(
        "market-1",
        "asset-1-yes",
        "1784963853198",
        "0.11",
        "41",
    ));
    let protocol = protocol_with_snapshots(&initial);
    let old_825 = signed_snapshot("market-0", "asset-0-yes", "1784963859077", "825");
    let old_21 = signed_snapshot_at("market-1", "asset-1-yes", "1784963853192", "0.11", "21");
    let request_825 = persistent_mismatch_request(&protocol, &old_825);
    let request_21 = persistent_mismatch_request(&protocol, &old_21);
    let before_825 = book_evidence(&protocol, "asset-0-yes");
    let before_21 = book_evidence(&protocol, "asset-1-yes");
    let session_before = protocol.shared_connection_state().snapshot();
    let counters_before = protocol.counters().clone();
    let client = MockTargetClient::with_responses([
        ("asset-0-yes".to_owned(), Ok(websocket_snapshot(&old_825))),
        ("asset-1-yes".to_owned(), Ok(websocket_snapshot(&old_21))),
    ]);
    let observer = client.clone();
    let metrics = MetricsRegistry::default();
    let worker = TargetRefreshWorker::new(
        client,
        protocol.shared_books(),
        protocol.shared_connection_state(),
    )
    .with_metrics(metrics.handle())
    .with_limits(2, Duration::ZERO, Duration::from_secs(1), Duration::ZERO);
    let (sender, receiver) = mpsc::channel(4);
    sender.send(request_825).await.unwrap();
    sender.send(request_21).await.unwrap();
    drop(sender);

    let report = worker.run(receiver).await;

    assert_eq!(report.requests_received, 2);
    assert_eq!(report.succeeded, 0);
    assert_eq!(report.stale, 2);
    assert_eq!(report.delivery_failed, 0);
    assert_eq!(observer.call_count(), 2);
    assert_eq!(book_evidence(&protocol, "asset-0-yes"), before_825);
    assert_eq!(book_evidence(&protocol, "asset-1-yes"), before_21);
    assert!(matches!(before_825.state, SyncState::Dirty { .. }));
    assert!(matches!(before_21.state, SyncState::Dirty { .. }));
    assert_eq!(before_825.bids.get(&price("0.3")), Some(&size("830")));
    assert_eq!(before_21.bids.get(&price("0.11")), Some(&size("41")));
    assert_eq!(
        protocol.shared_connection_state().snapshot(),
        session_before
    );
    assert_eq!(protocol.counters(), &counters_before);
    assert_eq!(
        metrics
            .snapshot()
            .resync
            .target_refresh
            .persistent_rest_mismatch
            .stale,
        2
    );
}

#[tokio::test]
async fn rollback_stall_refresh_recovers_only_snapshot_covering_observed_watermark() {
    let initial = initial_snapshots(2, "1022");
    let protocol = protocol_with_snapshots(&initial);
    let baseline_a = initial
        .iter()
        .find(|snapshot| snapshot.asset_id == "asset-0-yes")
        .unwrap()
        .clone();
    let baseline_b = initial
        .iter()
        .find(|snapshot| snapshot.asset_id == "asset-1-yes")
        .unwrap()
        .clone();
    let request_a = snapshot_rollback_request(&protocol, &baseline_a, "1023");
    let request_b = snapshot_rollback_request(&protocol, &baseline_b, "1023");
    let stale_before = book_evidence(&protocol, "asset-1-yes");
    let peer_assets = ["asset-0-no", "asset-1-no"];
    let peer_before = peer_assets.map(|asset_id| (asset_id, book_evidence(&protocol, asset_id)));
    let session_before = protocol.shared_connection_state().snapshot();
    let counters_before = protocol.counters().clone();
    let fresh_a = signed_snapshot("market-0", "asset-0-yes", "1023", "130");
    let client = MockTargetClient::with_responses([
        ("asset-0-yes".to_owned(), Ok(websocket_snapshot(&fresh_a))),
        (
            "asset-1-yes".to_owned(),
            Ok(websocket_snapshot(&baseline_b)),
        ),
    ]);
    let metrics = MetricsRegistry::default();
    let worker = TargetRefreshWorker::new(
        client,
        protocol.shared_books(),
        protocol.shared_connection_state(),
    )
    .with_metrics(metrics.handle())
    .with_limits(2, Duration::ZERO, Duration::from_secs(1), Duration::ZERO);
    let (sender, receiver) = mpsc::channel(4);
    sender.send(request_a).await.unwrap();
    sender.send(request_b).await.unwrap();
    drop(sender);

    let report = worker.run(receiver).await;

    assert_eq!(report.requests_received, 2);
    assert_eq!(report.succeeded, 1);
    assert_eq!(report.stale, 1);
    assert_eq!(report.delivery_failed, 0);
    let recovered = book_evidence(&protocol, "asset-0-yes");
    assert!(recovered.state.is_synced());
    assert_eq!(recovered.timestamp.as_deref(), Some("1023"));
    assert_eq!(recovered.hash, fresh_a.hash);
    assert_eq!(book_evidence(&protocol, "asset-1-yes"), stale_before);
    for (asset_id, evidence) in peer_before {
        assert_eq!(book_evidence(&protocol, asset_id), evidence);
    }
    assert_eq!(
        protocol.shared_connection_state().snapshot(),
        session_before
    );
    assert_eq!(protocol.counters(), &counters_before);
    let target_metrics = metrics
        .snapshot()
        .resync
        .target_refresh
        .snapshot_rollback_stall;
    assert_eq!(target_metrics.succeeded, 1);
    assert_eq!(target_metrics.stale, 1);
}

#[tokio::test]
async fn isolated_session_still_rejects_known_strict_prior_lineage() {
    let initial = initial_snapshots(1, "1000");
    let protocol = protocol_with_snapshots(&initial);
    let prior = signed_snapshot("market-0", "asset-0-yes", "1001", "110");
    let current = signed_snapshot("market-0", "asset-0-yes", "1001", "120");
    {
        let books = protocol.shared_books();
        let mut books = books.write();
        let book = books.get_mut("asset-0-yes").unwrap();
        for (bid_size, expected_hash) in [("110", &prior.hash), ("120", &current.hash)] {
            let outcome = book.apply_price_change_checked(&PriceChangeEvent {
                market: "market-0".to_owned(),
                price_changes: vec![PriceChange {
                    asset_id: "asset-0-yes".to_owned(),
                    price: price("0.3"),
                    size: size(bid_size),
                    side: Side::Buy,
                    hash: Some(expected_hash.clone()),
                    best_bid: Some(price("0.3")),
                    best_ask: Some(price("0.7")),
                }],
                timestamp: "1001".to_owned(),
            });
            match outcome {
                ApplyOutcome::Applied { verified: true, .. } => {}
                ApplyOutcome::Applied {
                    verified: false, ..
                } => assert_eq!(
                    book.finalize_pending_batch(),
                    BatchFinalizeOutcome::Verified {
                        hash: expected_hash.clone()
                    }
                ),
                other => panic!("same-timestamp update must apply: {other:?}"),
            }
        }
        assert_eq!(book.calculate_hash().unwrap(), current.hash);
        assert!(book
            .verified_ws_hash_chain()
            .iter()
            .any(|entry| entry.timestamp == prior.timestamp && entry.hash == prior.hash));
    }
    let request = persistent_mismatch_request(&protocol, &prior);
    let before = book_evidence(&protocol, "asset-0-yes");
    let client = MockTargetClient::with_responses([(
        "asset-0-yes".to_owned(),
        Ok(websocket_snapshot(&prior)),
    )]);
    let metrics = MetricsRegistry::default();
    let worker = TargetRefreshWorker::new(
        client,
        protocol.shared_books(),
        protocol.shared_connection_state(),
    )
    .with_metrics(metrics.handle())
    .with_limits(1, Duration::ZERO, Duration::from_secs(1), Duration::ZERO);
    let (sender, receiver) = mpsc::channel(1);
    sender.send(request).await.unwrap();
    drop(sender);

    let report = worker.run(receiver).await;

    assert_eq!(report.requests_received, 1);
    assert_eq!(report.succeeded, 0);
    assert_eq!(report.stale, 1);
    assert_eq!(book_evidence(&protocol, "asset-0-yes"), before);
    assert_eq!(
        metrics
            .snapshot()
            .resync
            .target_refresh
            .persistent_rest_mismatch
            .stale,
        1
    );
}

#[derive(Clone)]
struct BlockingTargetClient {
    snapshot: BookEvent,
    started: Arc<Notify>,
    release: Arc<Notify>,
    calls: Arc<AtomicUsize>,
}

impl TargetSnapshotClient for BlockingTargetClient {
    fn fetch_snapshot<'a>(
        &'a self,
        _asset_id: &'a str,
        _market: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<BookEvent, TargetRefreshError>> + Send + 'a>> {
        Box::pin(async move {
            self.calls.fetch_add(1, Ordering::SeqCst);
            self.started.notify_one();
            self.release.notified().await;
            Ok(self.snapshot.clone())
        })
    }
}

#[tokio::test]
async fn isolated_request_holds_raw_ingress_fence_through_commit() {
    let initial = initial_snapshots(1, "1000");
    let protocol = protocol_with_snapshots(&initial);
    let rest_conflict = signed_snapshot("market-0", "asset-0-yes", "1000", "120");
    let request = persistent_mismatch_request(&protocol, &rest_conflict);
    let fresh = signed_snapshot("market-0", "asset-0-yes", "1000", "130");
    let started = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let client = BlockingTargetClient {
        snapshot: websocket_snapshot(&fresh),
        started: Arc::clone(&started),
        release: Arc::clone(&release),
        calls: Arc::new(AtomicUsize::new(0)),
    };
    let unique = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let raw_path = std::env::temp_dir().join(format!(
        "pm-target-refresh-ingress-{}-{unique}.jsonl",
        std::process::id()
    ));
    let (recorder, writer) =
        AsyncJsonlRecorder::create_rotating_with_run_id(&raw_path, 4, 1024, "target-run")
            .await
            .unwrap();
    let status = recorder.status();
    let worker = TargetRefreshWorker::new(
        client,
        protocol.shared_books(),
        protocol.shared_connection_state(),
    )
    .with_ingress_status(status.clone())
    .with_limits(1, Duration::ZERO, Duration::from_secs(1), Duration::ZERO);
    let (sender, receiver) = mpsc::channel(1);
    sender.send(request).await.unwrap();
    drop(sender);
    let run = tokio::spawn(worker.run(receiver));

    started.notified().await;
    let active = status.checkpoint();
    assert_eq!(active.ingress_started_seq, 1);
    assert_eq!(active.ingress_completed_seq, 0);

    release.notify_one();
    let report = run.await.unwrap();
    assert_eq!(report.succeeded, 1);
    let completed = status.checkpoint();
    assert_eq!(completed.ingress_started_seq, 1);
    assert_eq!(completed.ingress_completed_seq, 1);

    drop(recorder);
    writer.await.unwrap().unwrap();
    let _ = tokio::fs::remove_file(&raw_path).await;
    let _ = tokio::fs::remove_file(raw_path.with_file_name(format!(
        "{}.index.jsonl",
        raw_path.file_name().unwrap().to_string_lossy()
    )))
    .await;
}

#[tokio::test]
async fn live_buffer_mutation_during_fetch_rejects_stale_snapshot_without_losing_evidence() {
    let initial = initial_snapshots(1, "1000");
    let protocol = protocol_with_snapshots(&initial);
    let rest_conflict = signed_snapshot("market-0", "asset-0-yes", "1000", "120");
    let request = persistent_mismatch_request(&protocol, &rest_conflict);
    let request_token = request.recovery_token;
    let fresh = signed_snapshot("market-0", "asset-0-yes", "1000", "130");
    let started = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let client = BlockingTargetClient {
        snapshot: websocket_snapshot(&fresh),
        started: Arc::clone(&started),
        release: Arc::clone(&release),
        calls: Arc::new(AtomicUsize::new(0)),
    };
    let metrics = MetricsRegistry::default();
    let worker = TargetRefreshWorker::new(
        client,
        protocol.shared_books(),
        protocol.shared_connection_state(),
    )
    .with_metrics(metrics.handle())
    .with_limits(1, Duration::ZERO, Duration::from_secs(1), Duration::ZERO);
    let (sender, receiver) = mpsc::channel(1);
    sender.send(request).await.unwrap();
    drop(sender);
    let run = tokio::spawn(worker.run(receiver));

    started.notified().await;
    {
        let books = protocol.shared_books();
        let mut books = books.write();
        let book = books.get_mut("asset-0-yes").unwrap();
        let _ = book.apply_price_change_checked(&PriceChangeEvent {
            market: "market-0".to_owned(),
            price_changes: vec![PriceChange {
                asset_id: "asset-0-yes".to_owned(),
                price: price("0.3"),
                size: size("140"),
                side: Side::Buy,
                hash: None,
                best_bid: Some(price("0.3")),
                best_ask: Some(price("0.7")),
            }],
            timestamp: "1000".to_owned(),
        });
        assert_ne!(book.recovery_token(), request_token);
        assert_eq!(book.resync_buffered_delta_count(), 1);
    }
    release.notify_one();
    let report = run.await.unwrap();

    assert_eq!(report.succeeded, 0);
    assert_eq!(report.stale, 1);
    let books = protocol.books();
    let book = books.get("asset-0-yes").unwrap();
    assert!(matches!(book.sync_state(), SyncState::Dirty { .. }));
    assert_eq!(book.resync_buffered_delta_count(), 1);
    assert_eq!(book.bids().get(&price("0.3")), Some(&size("100")));
    assert_eq!(
        metrics
            .snapshot()
            .resync
            .target_refresh
            .persistent_rest_mismatch
            .stale,
        1
    );
}

#[tokio::test]
async fn dirty_to_resyncing_transition_during_fetch_preserves_authority_token() {
    let initial = initial_snapshots(1, "1000");
    let protocol = protocol_with_snapshots(&initial);
    let rest_conflict = signed_snapshot("market-0", "asset-0-yes", "1000", "120");
    let request = persistent_mismatch_request(&protocol, &rest_conflict);
    let request_token = request.recovery_token;
    let fresh = signed_snapshot("market-0", "asset-0-yes", "1000", "130");
    let started = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let client = BlockingTargetClient {
        snapshot: websocket_snapshot(&fresh),
        started: Arc::clone(&started),
        release: Arc::clone(&release),
        calls: Arc::new(AtomicUsize::new(0)),
    };
    let worker = TargetRefreshWorker::new(
        client,
        protocol.shared_books(),
        protocol.shared_connection_state(),
    )
    .with_limits(1, Duration::ZERO, Duration::from_secs(1), Duration::ZERO);
    let (sender, receiver) = mpsc::channel(1);
    sender.send(request).await.unwrap();
    drop(sender);
    let run = tokio::spawn(worker.run(receiver));

    started.notified().await;
    {
        let books = protocol.shared_books();
        let mut books = books.write();
        let book = books.get_mut("asset-0-yes").unwrap();
        book.begin_resync("1000").unwrap();
        assert_eq!(book.recovery_token(), request_token);
    }
    release.notify_one();
    let report = run.await.unwrap();

    assert_eq!(report.succeeded, 1);
    assert_eq!(report.stale, 0);
    let recovered = book_evidence(&protocol, "asset-0-yes");
    assert!(recovered.state.is_synced());
    assert_eq!(recovered.hash, fresh.hash);
}

#[tokio::test]
async fn duplicate_same_asset_request_is_single_flight() {
    let initial = initial_snapshots(1, "1000");
    let protocol = protocol_with_snapshots(&initial);
    let rest_conflict = signed_snapshot("market-0", "asset-0-yes", "1000", "120");
    let request = persistent_mismatch_request(&protocol, &rest_conflict);
    let fresh = signed_snapshot("market-0", "asset-0-yes", "1001", "130");
    let started = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let calls = Arc::new(AtomicUsize::new(0));
    let client = BlockingTargetClient {
        snapshot: websocket_snapshot(&fresh),
        started: Arc::clone(&started),
        release: Arc::clone(&release),
        calls: Arc::clone(&calls),
    };
    let worker = TargetRefreshWorker::new(
        client,
        protocol.shared_books(),
        protocol.shared_connection_state(),
    )
    .with_limits(2, Duration::ZERO, Duration::from_secs(1), Duration::ZERO);
    let (sender, receiver) = mpsc::channel(4);
    sender.send(request.clone()).await.unwrap();
    sender.send(request).await.unwrap();
    drop(sender);
    let run = tokio::spawn(worker.run(receiver));

    started.notified().await;
    release.notify_one();
    let report = run.await.unwrap();

    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(report.requests_received, 2);
    assert_eq!(report.succeeded, 1);
    assert_eq!(report.stale, 1);
    assert_eq!(report.delivery_failed, 0);
}

#[tokio::test]
async fn same_generation_non_duplicate_cannot_bypass_asset_cooldown() {
    let initial = initial_snapshots(1, "1000");
    let protocol = protocol_with_snapshots(&initial);
    let rest_conflict = signed_snapshot("market-0", "asset-0-yes", "1000", "120");
    let request = persistent_mismatch_request(&protocol, &rest_conflict);
    let mut different_cause = request.clone();
    let TargetRefreshCause::PersistentRestMismatch { rest_hash, .. } = &mut different_cause.cause
    else {
        panic!("test request must carry persistent mismatch evidence");
    };
    rest_hash.push_str("-different-evidence");

    let stale = signed_snapshot("market-0", "asset-0-yes", "999", "120");
    let started = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let calls = Arc::new(AtomicUsize::new(0));
    let client = BlockingTargetClient {
        snapshot: websocket_snapshot(&stale),
        started: Arc::clone(&started),
        release: Arc::clone(&release),
        calls: Arc::clone(&calls),
    };
    let worker = TargetRefreshWorker::new(
        client,
        protocol.shared_books(),
        protocol.shared_connection_state(),
    )
    .with_limits(
        2,
        Duration::ZERO,
        Duration::from_secs(1),
        Duration::from_secs(60),
    );
    let (sender, receiver) = mpsc::channel(4);
    sender.send(request).await.unwrap();
    let run = tokio::spawn(worker.run(receiver));

    started.notified().await;
    sender.send(different_cause).await.unwrap();
    while sender.capacity() < 4 {
        tokio::task::yield_now().await;
    }
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    release.notify_one();
    drop(sender);
    let report = run.await.unwrap();

    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(report.requests_received, 2);
    assert_eq!(report.succeeded, 0);
    assert_eq!(report.stale, 2);
    assert_eq!(report.delivery_failed, 0);
}

#[tokio::test]
async fn active_old_generation_defers_current_generation_request_without_cooldown_delay() {
    let initial = initial_snapshots(1, "1000");
    let protocol = protocol_with_snapshots(&initial);
    let rest_conflict = signed_snapshot("market-0", "asset-0-yes", "1000", "120");
    let request = persistent_mismatch_request(&protocol, &rest_conflict);
    let fresh = signed_snapshot("market-0", "asset-0-yes", "1001", "130");
    let started = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let calls = Arc::new(AtomicUsize::new(0));
    let client = BlockingTargetClient {
        snapshot: websocket_snapshot(&fresh),
        started: Arc::clone(&started),
        release: Arc::clone(&release),
        calls: Arc::clone(&calls),
    };
    let connection = protocol.shared_connection_state();
    let worker = TargetRefreshWorker::new(client, protocol.shared_books(), connection.clone())
        .with_limits(
            2,
            Duration::ZERO,
            Duration::from_secs(1),
            Duration::from_secs(60),
        );
    let (sender, receiver) = mpsc::channel(4);
    sender.send(request.clone()).await.unwrap();
    let run = tokio::spawn(worker.run(receiver));

    started.notified().await;
    connection.on_disconnected();
    connection.on_connected();
    connection.on_subscribe_success();
    let mut current = request;
    current.connection_generation = connection.snapshot().generation;
    sender.send(current).await.unwrap();
    while sender.capacity() < 4 {
        tokio::task::yield_now().await;
    }
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    release.notify_one();
    while calls.load(Ordering::SeqCst) < 2 {
        tokio::task::yield_now().await;
    }
    release.notify_one();
    drop(sender);
    let report = run.await.unwrap();

    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert_eq!(report.requests_received, 2);
    assert_eq!(report.stale, 1);
    assert_eq!(report.succeeded, 1);
    assert_eq!(report.delivery_failed, 0);
    assert!(book_evidence(&protocol, "asset-0-yes").state.is_synced());
}

#[tokio::test(start_paused = true)]
async fn stale_snapshot_can_retry_after_same_generation_cooldown() {
    let initial = initial_snapshots(1, "1000");
    let protocol = protocol_with_snapshots(&initial);
    let old = signed_snapshot("market-0", "asset-0-yes", "999", "120");
    let fresh = signed_snapshot("market-0", "asset-0-yes", "1001", "130");
    let request = persistent_mismatch_request(&protocol, &old);
    let client = MockTargetClient::with_responses([
        ("asset-0-yes".to_owned(), Ok(websocket_snapshot(&old))),
        ("asset-0-yes".to_owned(), Ok(websocket_snapshot(&fresh))),
    ]);
    let observer = client.clone();
    let metrics = MetricsRegistry::default();
    let worker = TargetRefreshWorker::new(
        client,
        protocol.shared_books(),
        protocol.shared_connection_state(),
    )
    .with_metrics(metrics.handle())
    .with_limits(
        1,
        Duration::ZERO,
        Duration::from_secs(1),
        Duration::from_secs(60),
    );
    let (sender, receiver) = mpsc::channel(4);
    sender.send(request.clone()).await.unwrap();
    let run = tokio::spawn(worker.run(receiver));

    while metrics
        .snapshot()
        .resync
        .target_refresh
        .persistent_rest_mismatch
        .stale
        < 1
    {
        tokio::task::yield_now().await;
    }
    sender.send(request.clone()).await.unwrap();
    while metrics
        .snapshot()
        .resync
        .target_refresh
        .persistent_rest_mismatch
        .stale
        < 2
    {
        tokio::task::yield_now().await;
    }
    assert_eq!(observer.call_count(), 1);

    tokio::time::advance(Duration::from_secs(60)).await;
    sender.send(request).await.unwrap();
    while metrics
        .snapshot()
        .resync
        .target_refresh
        .persistent_rest_mismatch
        .succeeded
        < 1
    {
        tokio::task::yield_now().await;
    }
    drop(sender);
    let report = run.await.unwrap();

    assert_eq!(observer.call_count(), 2);
    assert_eq!(report.requests_received, 3);
    assert_eq!(report.succeeded, 1);
    assert_eq!(report.stale, 2);
    assert_eq!(report.delivery_failed, 0);
    let recovered = book_evidence(&protocol, "asset-0-yes");
    assert!(recovered.state.is_synced());
    assert_eq!(recovered.timestamp.as_deref(), Some("1001"));
    assert_eq!(recovered.hash, fresh.hash);
}

#[tokio::test(start_paused = true)]
async fn new_generation_bypasses_previous_generation_cooldown() {
    let initial = initial_snapshots(1, "1000");
    let protocol = protocol_with_snapshots(&initial);
    let old = signed_snapshot("market-0", "asset-0-yes", "999", "120");
    let fresh = signed_snapshot("market-0", "asset-0-yes", "1001", "130");
    let request = persistent_mismatch_request(&protocol, &old);
    let client = MockTargetClient::with_responses([
        ("asset-0-yes".to_owned(), Ok(websocket_snapshot(&old))),
        ("asset-0-yes".to_owned(), Ok(websocket_snapshot(&fresh))),
    ]);
    let observer = client.clone();
    let metrics = MetricsRegistry::default();
    let connection = protocol.shared_connection_state();
    let worker = TargetRefreshWorker::new(client, protocol.shared_books(), connection.clone())
        .with_metrics(metrics.handle())
        .with_limits(
            1,
            Duration::ZERO,
            Duration::from_secs(1),
            Duration::from_secs(60),
        );
    let (sender, receiver) = mpsc::channel(4);
    sender.send(request.clone()).await.unwrap();
    let run = tokio::spawn(worker.run(receiver));

    while metrics
        .snapshot()
        .resync
        .target_refresh
        .persistent_rest_mismatch
        .stale
        < 1
    {
        tokio::task::yield_now().await;
    }
    connection.on_disconnected();
    connection.on_connected();
    connection.on_subscribe_success();
    let mut next_generation = request;
    next_generation.connection_generation = connection.snapshot().generation;
    sender.send(next_generation).await.unwrap();
    while metrics
        .snapshot()
        .resync
        .target_refresh
        .persistent_rest_mismatch
        .succeeded
        < 1
    {
        tokio::task::yield_now().await;
    }
    drop(sender);
    let report = run.await.unwrap();

    assert_eq!(observer.call_count(), 2);
    assert_eq!(report.requests_received, 2);
    assert_eq!(report.succeeded, 1);
    assert_eq!(report.stale, 1);
    assert_eq!(report.delivery_failed, 0);
}

#[tokio::test]
async fn stale_generation_and_retired_asset_are_rejected_before_transport() {
    let initial = initial_snapshots(2, "1000");
    let protocol = protocol_with_snapshots(&initial);
    let rest_a = signed_snapshot("market-0", "asset-0-yes", "1000", "120");
    let rest_b = signed_snapshot("market-1", "asset-1-yes", "1000", "120");
    let stale_generation = persistent_mismatch_request(&protocol, &rest_a);
    let connection = protocol.shared_connection_state();
    connection.on_disconnected();
    connection.on_connected();
    connection.on_subscribe_success();
    let retired = persistent_mismatch_request(&protocol, &rest_b);
    protocol
        .shared_books()
        .write()
        .apply_subscription_diff(&SubscriptionDiff {
            removed: vec![market(1)],
            ..SubscriptionDiff::default()
        })
        .unwrap();
    let client = MockTargetClient::default();
    let observer = client.clone();
    let metrics = MetricsRegistry::default();
    let worker = TargetRefreshWorker::new(client, protocol.shared_books(), connection)
        .with_metrics(metrics.handle())
        .with_limits(2, Duration::ZERO, Duration::from_secs(1), Duration::ZERO);
    let (sender, receiver) = mpsc::channel(4);
    sender.send(stale_generation).await.unwrap();
    sender.send(retired).await.unwrap();
    drop(sender);

    let report = worker.run(receiver).await;

    assert_eq!(observer.call_count(), 0);
    assert_eq!(report.requests_received, 2);
    assert_eq!(report.stale, 2);
    assert_eq!(report.succeeded, 0);
    assert_eq!(report.delivery_failed, 0);
    assert_eq!(
        metrics
            .snapshot()
            .resync
            .target_refresh
            .persistent_rest_mismatch
            .stale,
        2
    );
}

#[tokio::test]
async fn isolated_transport_failure_keeps_target_dirty_and_is_attributed() {
    let initial = initial_snapshots(1, "1000");
    let protocol = protocol_with_snapshots(&initial);
    let rest_conflict = signed_snapshot("market-0", "asset-0-yes", "1000", "120");
    let request = persistent_mismatch_request(&protocol, &rest_conflict);
    let before = book_evidence(&protocol, "asset-0-yes");
    let client = MockTargetClient::with_responses([(
        "asset-0-yes".to_owned(),
        Err(TargetRefreshError::Transport("injected".to_owned())),
    )]);
    let metrics = MetricsRegistry::default();
    let worker = TargetRefreshWorker::new(
        client,
        protocol.shared_books(),
        protocol.shared_connection_state(),
    )
    .with_metrics(metrics.handle())
    .with_limits(1, Duration::ZERO, Duration::from_secs(1), Duration::ZERO);
    let (sender, receiver) = mpsc::channel(1);
    sender.send(request).await.unwrap();
    drop(sender);

    let report = worker.run(receiver).await;

    assert_eq!(report.requests_received, 1);
    assert_eq!(report.delivery_failed, 1);
    assert_eq!(report.succeeded, 0);
    assert_eq!(report.stale, 0);
    assert_eq!(book_evidence(&protocol, "asset-0-yes"), before);
    assert!(matches!(
        before.state,
        SyncState::Dirty {
            reason: DirtyReason::PersistentRestMismatch { .. },
            ..
        }
    ));
    assert_eq!(
        metrics
            .snapshot()
            .resync
            .target_refresh
            .persistent_rest_mismatch
            .delivery_failed,
        1
    );
}
