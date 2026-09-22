use std::collections::{BTreeMap, VecDeque};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use pm_core::types::events::{BookEvent, MarketEvent, PriceChange, PriceChangeEvent, Side};
use pm_core::types::recording::{RecordingKind, RecordingLine};
use pm_core::types::rest::OrderBookResponse;
use pm_core::types::{BookLevel, Price, Size};
use pm_marketdata::{
    AsyncJsonlRecorder, BackoffPolicy, BookSet, ConnectionBackoff, DiscoveredMarket,
    DiscoveryHealth, EventDisposition, HealthPolicy, MarketSource, MarketWsProtocol,
    MetricsRegistry, RecordingHook, RecordingHookError, ReferenceJournalHandle,
    ReferenceLineageStatus, RestBookClient, RestBookPayload, RestClientError, RestRateLimit,
    ResyncAssetOutcome, ResyncRequest, ResyncTrigger, ResyncWorker, ResyncWorkerConfig,
    RuntimeHealthSnapshot, SharedBookSet, SharedConnectionState, SubscriptionDiff,
    TargetRefreshCause, TargetRefreshFloor, TargetRefreshRequest,
};
use pm_orderbook::{
    generate_orderbook_summary_hash, ApplyOutcome, ApplyRejection, DirtyReason, RecoveryToken,
    SyncState, SyncStateKind,
};
use sha1::Digest;
use tokio::sync::{mpsc, Semaphore};
use tokio::time::Instant;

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

fn shared_books(market_count: usize) -> (SharedBookSet, Vec<(String, String)>) {
    let markets = (0..market_count).map(market).collect::<Vec<_>>();
    let mappings = markets
        .iter()
        .flat_map(|entry| {
            [
                (entry.yes_asset_id.clone(), entry.condition_id.clone()),
                (entry.no_asset_id.clone(), entry.condition_id.clone()),
            ]
        })
        .collect::<Vec<_>>();
    let books = BookSet::from_markets(markets).expect("test markets must build");
    let shared = SharedBookSet::new(books);
    shared.write().mark_all_dirty(DirtyReason::ExternalMark);
    (shared, mappings)
}

fn signed_snapshot(market: &str, asset_id: &str, timestamp: &str, bid: &str) -> OrderBookResponse {
    let mut snapshot = OrderBookResponse {
        market: market.to_owned(),
        asset_id: asset_id.to_owned(),
        timestamp: timestamp.to_owned(),
        hash: String::new(),
        bids: vec![level(bid, "100")],
        asks: vec![level("0.7", "100")],
        min_order_size: size("100"),
        tick_size: price("0.01"),
        neg_risk: false,
        last_trade_price: Some(price("0.5").into()),
    };
    snapshot.hash = generate_orderbook_summary_hash(&snapshot).expect("test snapshot must hash");
    snapshot
}

fn websocket_snapshot(snapshot: &OrderBookResponse) -> MarketEvent {
    MarketEvent::Book(BookEvent {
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
    })
}

fn request(books: &SharedBookSet, asset_id: &str, market: &str) -> ResyncRequest {
    request_for_generation(books, asset_id, market, 1)
}

fn request_for_generation(
    books: &SharedBookSet,
    asset_id: &str,
    market: &str,
    connection_generation: u64,
) -> ResyncRequest {
    let recovery_token = books
        .read()
        .get(asset_id)
        .expect("request asset must remain mapped")
        .recovery_token();
    ResyncRequest {
        asset_id: asset_id.to_owned(),
        market: market.to_owned(),
        trigger: ResyncTrigger::IntegrityFault(DirtyReason::ExternalMark),
        connection_generation,
        recovery_token,
    }
}

fn placeholder_target_request(asset_id: &str, market: &str) -> TargetRefreshRequest {
    TargetRefreshRequest {
        asset_id: asset_id.to_owned(),
        market: market.to_owned(),
        connection_generation: 1,
        cause: TargetRefreshCause::AmbiguousResyncCutoff {
            snapshot_timestamp: "0".to_owned(),
            snapshot_hash: "placeholder".to_owned(),
        },
        floor: TargetRefreshFloor::ObservedWatermark {
            timestamp: "0".to_owned(),
        },
        recovery_token: RecoveryToken::default(),
    }
}

fn worker_config(max_concurrency: usize, max_attempts: u32) -> ResyncWorkerConfig {
    ResyncWorkerConfig {
        max_concurrency,
        max_attempts,
        initial_backoff: Duration::from_millis(10),
        max_backoff: Duration::from_millis(80),
        snapshot_rollback_retry_floor: Duration::from_millis(500),
        rate_limit: RestRateLimit {
            requests: 1_000,
            period: Duration::from_secs(1),
        },
    }
}

type MockResponse = Result<RestBookPayload, RestClientError>;

#[derive(Clone, Debug)]
struct MockRestClient {
    responses: Arc<Mutex<BTreeMap<String, VecDeque<MockResponse>>>>,
    calls: Arc<Mutex<Vec<(String, Instant)>>>,
    active: Arc<AtomicUsize>,
    max_active: Arc<AtomicUsize>,
    gate: Option<Arc<Semaphore>>,
}

impl MockRestClient {
    fn new(responses: BTreeMap<String, VecDeque<MockResponse>>) -> Self {
        Self {
            responses: Arc::new(Mutex::new(responses)),
            calls: Arc::new(Mutex::new(Vec::new())),
            active: Arc::new(AtomicUsize::new(0)),
            max_active: Arc::new(AtomicUsize::new(0)),
            gate: None,
        }
    }

    fn with_gate(mut self, gate: Arc<Semaphore>) -> Self {
        self.gate = Some(gate);
        self
    }

    fn call_times(&self) -> Vec<Instant> {
        self.calls
            .lock()
            .expect("mock calls lock must not be poisoned")
            .iter()
            .map(|(_, at)| *at)
            .collect()
    }

    fn call_count(&self) -> usize {
        self.calls
            .lock()
            .expect("mock calls lock must not be poisoned")
            .len()
    }

    fn push_response(&self, asset_id: &str, response: MockResponse) {
        self.responses
            .lock()
            .expect("mock responses lock must not be poisoned")
            .entry(asset_id.to_owned())
            .or_default()
            .push_back(response);
    }
}

impl RestBookClient for MockRestClient {
    fn get_book<'a>(
        &'a self,
        asset_id: &'a str,
    ) -> Pin<Box<dyn Future<Output = MockResponse> + Send + 'a>> {
        let asset_id = asset_id.to_owned();
        let responses = Arc::clone(&self.responses);
        let calls = Arc::clone(&self.calls);
        let active = Arc::clone(&self.active);
        let max_active = Arc::clone(&self.max_active);
        let gate = self.gate.clone();
        Box::pin(async move {
            calls
                .lock()
                .expect("mock calls lock must not be poisoned")
                .push((asset_id.clone(), Instant::now()));
            let current = active.fetch_add(1, Ordering::SeqCst).saturating_add(1);
            max_active.fetch_max(current, Ordering::SeqCst);
            if let Some(gate) = gate {
                let permit = gate
                    .acquire_owned()
                    .await
                    .expect("test gate must remain open");
                permit.forget();
            }
            let response = responses
                .lock()
                .expect("mock responses lock must not be poisoned")
                .get_mut(&asset_id)
                .and_then(VecDeque::pop_front)
                .unwrap_or_else(|| {
                    Err(RestClientError::Transport(format!(
                        "no mock response for {asset_id}"
                    )))
                });
            active.fetch_sub(1, Ordering::SeqCst);
            response
        })
    }
}

#[derive(Clone, Debug, Default)]
struct MemoryRecorder {
    lines: Arc<Mutex<Vec<RecordingLine>>>,
}

impl MemoryRecorder {
    fn lines(&self) -> Vec<RecordingLine> {
        self.lines
            .lock()
            .expect("recording lock must not be poisoned")
            .clone()
    }
}

impl RecordingHook for MemoryRecorder {
    fn try_record(&mut self, line: RecordingLine) -> Result<(), RecordingHookError> {
        self.lines
            .lock()
            .expect("recording lock must not be poisoned")
            .push(line);
        Ok(())
    }
}

fn connected_session() -> SharedConnectionState {
    let state = SharedConnectionState::new();
    state.on_connected();
    state.on_subscribe_success();
    state
}

fn response_queue(items: impl IntoIterator<Item = MockResponse>) -> VecDeque<MockResponse> {
    items.into_iter().collect()
}

fn buffer_recovery_revision(
    books: &SharedBookSet,
    asset_id: &str,
    market: &str,
    timestamp: &str,
) -> RecoveryToken {
    let mut books = books.write();
    let book = books.get_mut(asset_id).expect("asset must remain mapped");
    let _ = book.apply_price_change_checked(&PriceChangeEvent {
        market: market.to_owned(),
        price_changes: vec![PriceChange {
            asset_id: asset_id.to_owned(),
            price: price("0.4"),
            size: size("101"),
            side: Side::Buy,
            hash: None,
            best_bid: Some(price("0.4")),
            best_ask: Some(price("0.7")),
        }],
        timestamp: timestamp.to_owned(),
    });
    book.recovery_token()
}

fn prepare_stale_advertised_equal_cutoff(
    books: &SharedBookSet,
    asset_id: &str,
    market: &str,
) -> OrderBookResponse {
    let initial = signed_snapshot(market, asset_id, "100", "0.3");
    let stale_advertised_hash = "1111111111111111111111111111111111111111";
    let first = PriceChangeEvent {
        market: market.to_owned(),
        price_changes: vec![PriceChange {
            asset_id: asset_id.to_owned(),
            price: price("0.4"),
            size: size("111"),
            side: Side::Buy,
            hash: Some(stale_advertised_hash.to_owned()),
            best_bid: Some(price("0.4")),
            best_ask: Some(price("0.7")),
        }],
        timestamp: "110".to_owned(),
    };
    let second = PriceChangeEvent {
        market: market.to_owned(),
        price_changes: vec![PriceChange {
            asset_id: asset_id.to_owned(),
            price: price("0.6"),
            size: size("222"),
            side: Side::Sell,
            hash: Some(stale_advertised_hash.to_owned()),
            best_bid: Some(price("0.4")),
            best_ask: Some(price("0.6")),
        }],
        timestamp: "111".to_owned(),
    };

    let mut authoritative = initial.clone();
    authoritative.timestamp = "111".to_owned();
    authoritative.bids = vec![level("0.4", "111"), level("0.3", "100")];
    authoritative.asks = vec![level("0.6", "222"), level("0.7", "100")];
    authoritative.hash = generate_orderbook_summary_hash(&authoritative).unwrap();

    let mut books_guard = books.write();
    let book = books_guard
        .get_mut(asset_id)
        .expect("T2.3d target book must remain mapped");
    book.begin_resync("").unwrap();
    assert!(matches!(
        book.complete_resync(&initial),
        Ok(ApplyOutcome::Applied { verified: true, .. })
    ));
    assert!(matches!(
        book.apply_price_change_checked(&first),
        ApplyOutcome::Applied {
            verified: false,
            ..
        }
    ));
    assert_eq!(book.sync_state().kind(), SyncStateKind::Pending);
    assert!(matches!(
        book.apply_price_change_checked(&second),
        ApplyOutcome::Rejected {
            reason: ApplyRejection::NotSynced {
                current: SyncStateKind::Dirty
            }
        }
    ));
    assert_eq!(book.resync_buffered_delta_count(), 1);
    authoritative
}

fn prepare_verified_replay_hash_mismatch(
    books: &SharedBookSet,
    asset_id: &str,
    market: &str,
) -> OrderBookResponse {
    let initial = signed_snapshot(market, asset_id, "100", "0.3");
    let mut cutoff_snapshot = initial.clone();
    cutoff_snapshot.timestamp = "110".to_owned();
    cutoff_snapshot.bids = vec![level("0.4", "111"), level("0.3", "100")];
    cutoff_snapshot.hash = generate_orderbook_summary_hash(&cutoff_snapshot).unwrap();
    let cutoff = PriceChangeEvent {
        market: market.to_owned(),
        price_changes: vec![PriceChange {
            asset_id: asset_id.to_owned(),
            price: price("0.4"),
            size: size("111"),
            side: Side::Buy,
            hash: Some(cutoff_snapshot.hash.clone()),
            best_bid: Some(price("0.4")),
            best_ask: Some(price("0.7")),
        }],
        timestamp: "110".to_owned(),
    };
    let stale_tail = PriceChangeEvent {
        market: market.to_owned(),
        price_changes: vec![PriceChange {
            asset_id: asset_id.to_owned(),
            price: price("0.6"),
            size: size("222"),
            side: Side::Sell,
            hash: Some(cutoff_snapshot.hash.clone()),
            best_bid: Some(price("0.4")),
            best_ask: Some(price("0.6")),
        }],
        timestamp: "111".to_owned(),
    };
    let mut boundary_snapshot = cutoff_snapshot.clone();
    boundary_snapshot.timestamp = "112".to_owned();
    boundary_snapshot.bids = vec![
        level("0.5", "333"),
        level("0.4", "111"),
        level("0.3", "100"),
    ];
    boundary_snapshot.asks = vec![level("0.6", "222"), level("0.7", "100")];
    boundary_snapshot.hash = generate_orderbook_summary_hash(&boundary_snapshot).unwrap();
    let boundary = PriceChangeEvent {
        market: market.to_owned(),
        price_changes: vec![PriceChange {
            asset_id: asset_id.to_owned(),
            price: price("0.5"),
            size: size("333"),
            side: Side::Buy,
            hash: Some(boundary_snapshot.hash),
            best_bid: Some(price("0.5")),
            best_ask: Some(price("0.6")),
        }],
        timestamp: "112".to_owned(),
    };

    let mut books_guard = books.write();
    let book = books_guard
        .get_mut(asset_id)
        .expect("T2.3f target book must remain mapped");
    book.begin_resync("").unwrap();
    assert!(matches!(
        book.complete_resync(&initial),
        Ok(ApplyOutcome::Applied { verified: true, .. })
    ));
    book.mark_dirty(DirtyReason::ExternalMark);
    book.begin_resync("").unwrap();
    for event in [&cutoff, &stale_tail, &boundary] {
        assert!(matches!(
            book.apply_price_change_checked(event),
            ApplyOutcome::Rejected {
                reason: ApplyRejection::NotSynced {
                    current: SyncStateKind::Resyncing
                }
            }
        ));
    }
    assert_eq!(book.resync_buffered_delta_count(), 3);
    let counters_before = book.counters().clone();
    assert!(matches!(
        book.complete_resync(&cutoff_snapshot),
        Ok(ApplyOutcome::Applied {
            verified: false,
            ..
        })
    ));
    assert_eq!(
        book.counters().hash_verifications_succeeded,
        counters_before.hash_verifications_succeeded + 1
    );
    assert_eq!(
        book.counters().hash_verifications_failed,
        counters_before.hash_verifications_failed + 1
    );
    assert!(matches!(
        book.sync_state(),
        SyncState::Dirty {
            reason: DirtyReason::HashMismatch { .. },
            ..
        }
    ));
    assert_eq!(book.resync_buffered_delta_count(), 3);
    cutoff_snapshot
}

#[tokio::test(start_paused = true)]
async fn successful_resync_uses_t13_hash_path_and_records_rest_book() {
    let (books, mappings) = shared_books(1);
    let (asset_id, market) = &mappings[0];
    let snapshot = signed_snapshot(market, asset_id, "100", "0.4");
    let mut responses = BTreeMap::new();
    responses.insert(
        asset_id.clone(),
        response_queue([RestBookPayload::from_snapshot(snapshot.clone())]),
    );
    let client = MockRestClient::new(responses);
    let recorder = MemoryRecorder::default();
    let worker = ResyncWorker::new_assuming_connected(
        client,
        books.clone(),
        recorder.clone(),
        worker_config(2, 3),
    )
    .expect("worker config must be valid");
    let (sender, receiver) = mpsc::unbounded_channel();
    sender
        .send(request(&books, asset_id, market))
        .expect("worker receiver must be open");
    drop(sender);

    let report = worker.run(receiver).await;

    assert_eq!(
        report.outcomes,
        vec![ResyncAssetOutcome::Synced {
            asset_id: asset_id.clone(),
            attempts: 1,
        }]
    );
    let books = books.read();
    let book = books.get(asset_id).expect("book must remain mapped");
    assert_eq!(book.sync_state().kind(), SyncStateKind::Synced);
    assert_eq!(book.counters().hash_verifications_succeeded, 1);
    drop(books);
    let lines = recorder.lines();
    assert_eq!(lines.len(), 1);
    assert_eq!(lines[0].kind, RecordingKind::RestBook);
    assert_eq!(lines[0].payload["asset_id"], snapshot.asset_id);
}

#[tokio::test(start_paused = true)]
async fn self_contained_recorded_rest_resync_establishes_reference_root() {
    let unique = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let base = std::env::temp_dir().join(format!(
        "pm-marketdata-rest-reference-root-{}-{unique}",
        std::process::id()
    ));
    let raw_path = base.with_extension("jsonl");
    let journal_path = base.with_extension("causal.jsonl");
    let (recorder, raw_writer) = AsyncJsonlRecorder::create_rotating_with_run_id(
        &raw_path,
        16,
        1024 * 1024,
        "rest-reference-root-run",
    )
    .await
    .unwrap();
    let (journal, journal_writer) =
        ReferenceJournalHandle::create(&journal_path, 16, recorder.status())
            .await
            .unwrap();

    let (books, mappings) = shared_books(1);
    books.write().install_reference_journal(journal.clone());
    let (asset_id, market) = &mappings[0];
    let snapshot = signed_snapshot(market, asset_id, "100", "0.4");
    let mut responses = BTreeMap::new();
    responses.insert(
        asset_id.clone(),
        response_queue([RestBookPayload::from_snapshot(snapshot)]),
    );
    let worker = ResyncWorker::new_assuming_connected(
        MockRestClient::new(responses),
        books.clone(),
        recorder.clone(),
        worker_config(1, 1),
    )
    .unwrap();
    let (sender, receiver) = mpsc::unbounded_channel();
    sender.send(request(&books, asset_id, market)).unwrap();
    drop(sender);

    let report = worker.run(receiver).await;
    assert!(matches!(
        report.outcomes.as_slice(),
        [ResyncAssetOutcome::Synced { .. }]
    ));
    let evidence = books
        .read()
        .reference_evidence(asset_id)
        .expect("reference journal is installed");
    assert!(matches!(
        evidence.lineage.status,
        ReferenceLineageStatus::Complete
    ));
    assert_eq!(evidence.lineage.connection_generation, Some(1));
    assert_eq!(evidence.lineage.root_raw_record_id, Some(1));

    journal.shutdown().await.unwrap();
    journal_writer.await.unwrap().unwrap();
    drop(recorder);
    raw_writer.await.unwrap().unwrap();
    let records = tokio::fs::read_to_string(&journal_path).await.unwrap();
    assert!(records.lines().any(|line| {
        let record = serde_json::from_str::<serde_json::Value>(line).unwrap();
        record["source"] == "rest_resync"
            && record["disposition"] == "verified_root"
            && record["context"]["kind"] == "rest"
    }));

    let index_path = raw_path.with_file_name(format!(
        "{}.index.jsonl",
        raw_path.file_name().unwrap().to_string_lossy()
    ));
    tokio::fs::remove_file(raw_path).await.unwrap();
    tokio::fs::remove_file(index_path).await.unwrap();
    tokio::fs::remove_file(journal_path).await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn rest_status_and_decode_failures_retry_then_stop_dirty_at_the_bound() {
    let (books, mappings) = shared_books(1);
    let (asset_id, market) = &mappings[0];
    let mut responses = BTreeMap::new();
    responses.insert(
        asset_id.clone(),
        response_queue([
            Err(RestClientError::HttpStatus(503)),
            Err(RestClientError::Decode("malformed book".to_owned())),
            Err(RestClientError::HttpStatus(429)),
        ]),
    );
    let client = MockRestClient::new(responses);
    let observer = client.clone();
    let worker = ResyncWorker::new_assuming_connected(
        client,
        books.clone(),
        MemoryRecorder::default(),
        worker_config(1, 3),
    )
    .expect("worker config must be valid");
    let (sender, receiver) = mpsc::unbounded_channel();
    sender.send(request(&books, asset_id, market)).unwrap();
    drop(sender);

    let report = worker.run(receiver).await;

    assert_eq!(observer.call_count(), 3);
    assert_eq!(report.rest_attempts, 3);
    assert_eq!(report.rest_failures, 3);
    assert!(matches!(
        report.outcomes.as_slice(),
        [ResyncAssetOutcome::Exhausted { attempts: 3, .. }]
    ));
    assert_eq!(
        books
            .read()
            .get(asset_id)
            .expect("book must remain mapped")
            .sync_state()
            .kind(),
        SyncStateKind::Dirty
    );
}

#[tokio::test(start_paused = true)]
async fn hash_failure_retries_and_never_fakes_a_clean_transition() {
    let (books, mappings) = shared_books(1);
    let (asset_id, market) = &mappings[0];
    let mut invalid = signed_snapshot(market, asset_id, "100", "0.4");
    invalid.hash = "not-the-summary-hash".to_owned();
    let mut responses = BTreeMap::new();
    responses.insert(
        asset_id.clone(),
        response_queue([
            RestBookPayload::from_snapshot(invalid.clone()),
            RestBookPayload::from_snapshot(invalid),
        ]),
    );
    let client = MockRestClient::new(responses);
    let worker = ResyncWorker::new_assuming_connected(
        client,
        books.clone(),
        MemoryRecorder::default(),
        worker_config(1, 2),
    )
    .expect("worker config must be valid");
    let (sender, receiver) = mpsc::unbounded_channel();
    sender.send(request(&books, asset_id, market)).unwrap();
    drop(sender);

    let report = worker.run(receiver).await;

    assert_eq!(report.verification_failures, 2);
    assert!(matches!(
        report.outcomes.as_slice(),
        [ResyncAssetOutcome::Exhausted { attempts: 2, .. }]
    ));
    assert!(matches!(
        books
            .read()
            .get(asset_id)
            .expect("book must remain mapped")
            .sync_state(),
        SyncState::Dirty {
            reason: DirtyReason::HashMismatch { .. },
            ..
        }
    ));
}

#[tokio::test(start_paused = true)]
async fn new_asset_deltas_before_rest_recover_from_proof_carrying_buffer() {
    let (books, mappings) = shared_books(1);
    let (asset_id, market) = &mappings[0];
    let baseline = signed_snapshot(market, asset_id, "1000", "0.3");
    let mut after_same_timestamp = baseline.clone();
    after_same_timestamp.asks = vec![level("0.6", "111"), level("0.7", "100")];
    after_same_timestamp.hash = generate_orderbook_summary_hash(&after_same_timestamp).unwrap();
    let mut latest = after_same_timestamp.clone();
    latest.timestamp = "1001".to_owned();
    latest.bids = vec![level("0.4", "222"), level("0.3", "100")];
    latest.hash = generate_orderbook_summary_hash(&latest).unwrap();
    {
        let mut books_guard = books.write();
        let book = books_guard
            .get_mut(asset_id)
            .expect("book must remain mapped");
        for event in [
            PriceChangeEvent {
                market: market.clone(),
                price_changes: vec![PriceChange {
                    asset_id: asset_id.clone(),
                    price: price("0.6"),
                    size: size("111"),
                    side: Side::Sell,
                    hash: Some(after_same_timestamp.hash.clone()),
                    best_bid: Some(price("0.3")),
                    best_ask: Some(price("0.6")),
                }],
                timestamp: "1000".to_owned(),
            },
            PriceChangeEvent {
                market: market.clone(),
                price_changes: vec![PriceChange {
                    asset_id: asset_id.clone(),
                    price: price("0.4"),
                    size: size("222"),
                    side: Side::Buy,
                    hash: Some(latest.hash.clone()),
                    best_bid: Some(price("0.4")),
                    best_ask: Some(price("0.6")),
                }],
                timestamp: "1001".to_owned(),
            },
        ] {
            assert!(matches!(
                book.apply_price_change_checked(&event),
                ApplyOutcome::Rejected {
                    reason: ApplyRejection::NotSynced {
                        current: SyncStateKind::Dirty
                    }
                }
            ));
        }
        assert_eq!(book.resync_observed_watermark(), Some("1001"));
    }

    let mut responses = BTreeMap::new();
    responses.insert(
        asset_id.clone(),
        response_queue([RestBookPayload::from_snapshot(baseline)]),
    );
    let client = MockRestClient::new(responses);
    let observer = client.clone();
    let worker = ResyncWorker::new_assuming_connected(
        client,
        books.clone(),
        MemoryRecorder::default(),
        worker_config(1, 1),
    )
    .expect("worker config must be valid");
    let (sender, receiver) = mpsc::unbounded_channel();
    sender.send(request(&books, asset_id, market)).unwrap();
    drop(sender);

    let report = worker.run(receiver).await;

    assert_eq!(observer.call_count(), 1);
    assert_eq!(report.verification_failures, 0);
    assert!(matches!(
        report.outcomes.as_slice(),
        [ResyncAssetOutcome::Synced { attempts: 1, .. }]
    ));
    let books_guard = books.read();
    let book = books_guard.get(asset_id).expect("book must remain mapped");
    assert!(book.sync_state().is_synced());
    assert_eq!(book.timestamp(), Some("1001"));
    assert_eq!(book.calculate_hash().unwrap(), latest.hash);
}

#[tokio::test(start_paused = true)]
async fn disconnect_invalidates_buffered_proof_before_rest_worker_recovery() {
    let (books, mappings) = shared_books(1);
    let (asset_id, market) = &mappings[0];
    let baseline = signed_snapshot(market, asset_id, "1000", "0.3");
    let mut latest = baseline.clone();
    latest.timestamp = "1001".to_owned();
    latest.bids = vec![level("0.4", "222"), level("0.3", "100")];
    latest.hash = generate_orderbook_summary_hash(&latest).unwrap();
    {
        let mut books_guard = books.write();
        let book = books_guard
            .get_mut(asset_id)
            .expect("book must remain mapped");
        let event = PriceChangeEvent {
            market: market.clone(),
            price_changes: vec![PriceChange {
                asset_id: asset_id.clone(),
                price: price("0.4"),
                size: size("222"),
                side: Side::Buy,
                hash: Some(latest.hash.clone()),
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

    let mut protocol = MarketWsProtocol::new_shared(
        books.clone(),
        BackoffPolicy::default(),
        Duration::from_secs(30),
    );
    let _ = protocol.on_disconnected(Duration::from_secs(1));
    let resync_request = protocol
        .drain_resync_requests()
        .into_iter()
        .find(|request| request.asset_id == *asset_id)
        .expect("disconnect must enqueue the target asset");

    let mut responses = BTreeMap::new();
    responses.insert(
        asset_id.clone(),
        response_queue([RestBookPayload::from_snapshot(baseline)]),
    );
    let worker = ResyncWorker::new_assuming_connected(
        MockRestClient::new(responses),
        books.clone(),
        MemoryRecorder::default(),
        worker_config(1, 1),
    )
    .expect("worker config must be valid");
    let (sender, receiver) = mpsc::unbounded_channel();
    sender.send(resync_request).unwrap();
    drop(sender);

    let report = worker.run(receiver).await;

    assert_eq!(report.verification_failures, 1);
    assert!(matches!(
        report.outcomes.as_slice(),
        [ResyncAssetOutcome::Exhausted { attempts: 1, .. }]
    ));
    let books_guard = books.read();
    let book = books_guard.get(asset_id).expect("book must remain mapped");
    assert_eq!(book.sync_state().kind(), SyncStateKind::Dirty);
    assert_eq!(book.resync_buffered_delta_count(), 0,
        "a transport disconnect now discards the unusable old-generation queue, retaining its watermark");
    assert_eq!(book.resync_observed_watermark(), Some("1001"));
}

#[tokio::test(start_paused = true)]
async fn failed_higher_snapshot_raises_the_retry_floor() {
    let (books, mappings) = shared_books(1);
    let (asset_id, market) = &mappings[0];
    {
        let mut books_guard = books.write();
        let book = books_guard
            .get_mut(asset_id)
            .expect("book must remain mapped");
        book.begin_resync("").unwrap();
        assert!(matches!(
            book.complete_resync(&signed_snapshot(market, asset_id, "100", "0.3")),
            Ok(ApplyOutcome::Applied { verified: true, .. })
        ));
        book.mark_dirty(DirtyReason::ExternalMark);
    }

    let mut invalid_high = signed_snapshot(market, asset_id, "200", "0.4");
    invalid_high.hash = "not-the-summary-hash".to_owned();
    let stale_middle = signed_snapshot(market, asset_id, "150", "0.45");
    let recovered = signed_snapshot(market, asset_id, "200", "0.5");
    let mut responses = BTreeMap::new();
    responses.insert(
        asset_id.clone(),
        response_queue([
            RestBookPayload::from_snapshot(invalid_high),
            RestBookPayload::from_snapshot(stale_middle),
            RestBookPayload::from_snapshot(recovered.clone()),
        ]),
    );
    let worker = ResyncWorker::new_assuming_connected(
        MockRestClient::new(responses),
        books.clone(),
        MemoryRecorder::default(),
        worker_config(1, 3),
    )
    .expect("worker config must be valid");
    let (sender, receiver) = mpsc::unbounded_channel();
    sender.send(request(&books, asset_id, market)).unwrap();
    drop(sender);

    let report = worker.run(receiver).await;

    assert_eq!(report.verification_failures, 2);
    assert!(matches!(
        report.outcomes.as_slice(),
        [ResyncAssetOutcome::Synced { attempts: 3, .. }]
    ));
    let books_guard = books.read();
    let book = books_guard.get(asset_id).expect("book must remain mapped");
    assert_eq!(book.timestamp(), Some("200"));
    assert_eq!(book.best_bid(), Some(level("0.5", "100")));
    assert_eq!(book.calculate_hash().unwrap(), recovered.hash);
}

#[tokio::test(start_paused = true)]
async fn equal_timestamp_old_snapshot_retries_until_hash_matches() {
    let (books, mappings) = shared_books(1);
    let (asset_id, market) = &mappings[0];
    let initial = signed_snapshot(market, asset_id, "100", "0.3");
    let mut old_same_timestamp = initial.clone();
    old_same_timestamp.timestamp = "110".to_owned();
    old_same_timestamp.hash = generate_orderbook_summary_hash(&old_same_timestamp).unwrap();
    let mut caught_up = old_same_timestamp.clone();
    caught_up.bids = vec![level("0.4", "111"), level("0.3", "100")];
    caught_up.hash = generate_orderbook_summary_hash(&caught_up).unwrap();
    {
        let mut books_guard = books.write();
        let book = books_guard.get_mut(asset_id).unwrap();
        book.begin_resync("").unwrap();
        assert!(matches!(
            book.complete_resync(&initial),
            Ok(ApplyOutcome::Applied { verified: true, .. })
        ));
        book.mark_dirty(DirtyReason::Disconnected);
        let outcome = book.apply_price_change_checked(&PriceChangeEvent {
            market: market.clone(),
            price_changes: vec![PriceChange {
                asset_id: asset_id.clone(),
                price: price("0.4"),
                size: size("111"),
                side: Side::Buy,
                hash: Some(caught_up.hash.clone()),
                best_bid: Some(price("0.4")),
                best_ask: Some(price("0.7")),
            }],
            timestamp: "110".to_owned(),
        });
        assert!(matches!(
            outcome,
            ApplyOutcome::Rejected {
                reason: ApplyRejection::NotSynced {
                    current: SyncStateKind::Dirty
                }
            }
        ));
    }

    let mut responses = BTreeMap::new();
    responses.insert(
        asset_id.clone(),
        response_queue([
            RestBookPayload::from_snapshot(old_same_timestamp.clone()),
            RestBookPayload::from_snapshot(old_same_timestamp),
            RestBookPayload::from_snapshot(caught_up.clone()),
        ]),
    );
    let client = MockRestClient::new(responses);
    let observer = client.clone();
    let worker = ResyncWorker::new_assuming_connected(
        client,
        books.clone(),
        MemoryRecorder::default(),
        worker_config(1, 3),
    )
    .unwrap();
    let (sender, receiver) = mpsc::unbounded_channel();
    sender.send(request(&books, asset_id, market)).unwrap();
    drop(sender);

    let report = worker.run(receiver).await;

    assert_eq!(report.verification_failures, 2);
    assert!(matches!(
        report.outcomes.as_slice(),
        [ResyncAssetOutcome::Synced { attempts: 3, .. }]
    ));
    let calls = observer.call_times();
    assert_eq!(calls.len(), 3);
    assert!(calls
        .windows(2)
        .all(|pair| pair[1].duration_since(pair[0]) >= Duration::from_millis(500)));
    let books_guard = books.read();
    let book = books_guard.get(asset_id).unwrap();
    assert!(book.sync_state().is_synced());
    assert_eq!(book.calculate_hash().unwrap(), caught_up.hash);
}

#[tokio::test(start_paused = true)]
async fn persistent_stale_snapshot_requeues_then_recovers_when_rest_catches_up() {
    let (books, mappings) = shared_books(1);
    {
        let mut books_guard = books.write();
        for (asset_id, market) in &mappings {
            let book = books_guard
                .get_mut(asset_id)
                .expect("book must remain mapped");
            book.begin_resync("")
                .expect("dirty test book must begin initial resync");
            assert!(matches!(
                book.complete_resync(&signed_snapshot(market, asset_id, "100", "0.4")),
                Ok(ApplyOutcome::Applied { verified: true, .. })
            ));
        }
        books_guard
            .get_mut(&mappings[0].0)
            .expect("target book must remain mapped")
            .mark_dirty(DirtyReason::ExternalMark);
    }

    let (asset_id, market) = &mappings[0];
    let stale = RestBookPayload::from_snapshot(signed_snapshot(market, asset_id, "99", "0.3"));
    let mut responses = BTreeMap::new();
    responses.insert(
        asset_id.clone(),
        response_queue([stale.clone(), stale.clone(), stale]),
    );
    let client = MockRestClient::new(responses);
    let observer = client.clone();
    let metrics = MetricsRegistry::default();
    let worker = ResyncWorker::new_assuming_connected(
        client,
        books.clone(),
        MemoryRecorder::default(),
        worker_config(1, 3),
    )
    .expect("worker config must be valid")
    .with_metrics(metrics.handle());
    let (sender, receiver) = mpsc::unbounded_channel();
    sender.send(request(&books, asset_id, market)).unwrap();
    let run = tokio::spawn(worker.run(receiver));

    while observer.call_count() < 1 {
        tokio::task::yield_now().await;
    }
    for expected_calls in 2..=3 {
        tokio::time::advance(Duration::from_millis(500)).await;
        while observer.call_count() < expected_calls {
            tokio::task::yield_now().await;
        }
    }
    while metrics.snapshot().resync.resync_requeued_after_exhaustion == 0 {
        tokio::task::yield_now().await;
    }

    assert_eq!(observer.call_count(), 3);
    assert!(observer
        .call_times()
        .windows(2)
        .all(|pair| pair[1].duration_since(pair[0]) >= Duration::from_millis(500)));
    assert!(!run.is_finished());
    assert!(matches!(
        books
            .read()
            .get(asset_id)
            .expect("book must remain mapped")
            .sync_state(),
        SyncState::Dirty {
            reason: DirtyReason::SnapshotRollback { .. },
            ..
        }
    ));

    std::thread::sleep(Duration::from_millis(5));
    let discovery = DiscoveryHealth::default();
    let ws = ConnectionBackoff::new(BackoffPolicy::default(), Duration::from_secs(30));
    let health = {
        let books_guard = books.read();
        RuntimeHealthSnapshot::evaluate(
            &discovery,
            ws.health(),
            &books_guard,
            HealthPolicy::default(),
        )
    };
    assert_eq!(health.orderbook_validation.synced, 1);
    assert_eq!(health.orderbook_validation.dirty, 1);
    assert!(health.orderbook_validation.longest_dirty_ms >= 1);

    observer.push_response(
        asset_id,
        RestBookPayload::from_snapshot(signed_snapshot(market, asset_id, "101", "0.5")),
    );
    tokio::time::advance(Duration::from_secs(5)).await;
    while books
        .read()
        .get(asset_id)
        .expect("book must remain mapped")
        .sync_state()
        .kind()
        != SyncStateKind::Synced
    {
        tokio::task::yield_now().await;
    }
    drop(sender);
    let report = run.await.expect("worker task must not panic");

    assert_eq!(observer.call_count(), 4);
    assert_eq!(report.resync_requeued_after_exhaustion, 1);
    assert!(matches!(
        report.outcomes.as_slice(),
        [
            ResyncAssetOutcome::Exhausted { attempts: 3, .. },
            ResyncAssetOutcome::Synced { attempts: 1, .. }
        ]
    ));
    let snapshot = metrics.snapshot();
    assert_eq!(snapshot.resync.resync_requeued_after_exhaustion, 1);
    assert_eq!(snapshot.resync.outcome_exhausted, 1);
    assert_eq!(snapshot.resync.outcome_synced, 1);
}

#[tokio::test]
async fn rejected_fresh_session_request_recovers_through_current_generation_rest() {
    let discovered = market(0);
    let target_asset = discovered.yes_asset_id.clone();
    let sibling_asset = discovered.no_asset_id.clone();
    let condition_id = discovered.condition_id.clone();
    let books = SharedBookSet::new(BookSet::from_markets([discovered]).unwrap());
    let mut protocol = MarketWsProtocol::new_shared(
        books.clone(),
        BackoffPolicy::default(),
        Duration::from_secs(30),
    );
    protocol.on_connected(Duration::ZERO);
    protocol.on_subscribe_success(Duration::ZERO);

    for asset_id in [&target_asset, &sibling_asset] {
        let snapshot = signed_snapshot(&condition_id, asset_id, "100", "0.4");
        let report = protocol
            .handle_json_value(serde_json::to_value(websocket_snapshot(&snapshot)).unwrap());
        assert!(matches!(
            report.dispositions.as_slice(),
            [EventDisposition::Book {
                outcome: ApplyOutcome::Applied { verified: true, .. },
                ..
            }]
        ));
    }
    assert!(protocol.drain_resync_requests().is_empty());

    protocol.on_disconnected(Duration::from_secs(1));
    assert_eq!(protocol.drain_resync_requests().len(), 2);
    protocol.on_connected(Duration::from_secs(2));
    protocol.on_subscribe_success(Duration::from_secs(2));

    let reissued = protocol.drain_resync_requests(); // real driver flushes before the first frame
    assert_eq!(reissued.len(), 2);

    let rollback = signed_snapshot(&condition_id, &target_asset, "99", "0.3");
    let report =
        protocol.handle_json_value(serde_json::to_value(websocket_snapshot(&rollback)).unwrap());
    assert!(matches!(
        report.dispositions.as_slice(),
        [EventDisposition::Book {
            outcome: ApplyOutcome::Rejected {
                reason: ApplyRejection::SnapshotRollback
            },
            ..
        }]
    ));
    let sibling = signed_snapshot(&condition_id, &sibling_asset, "100", "0.4");
    let report =
        protocol.handle_json_value(serde_json::to_value(websocket_snapshot(&sibling)).unwrap());
    assert!(matches!(
        report.dispositions.as_slice(),
        [EventDisposition::Book {
            outcome: ApplyOutcome::Applied { verified: true, .. },
            ..
        }]
    ));
    let requests = protocol.drain_resync_requests();
    assert_eq!(requests.len(), 1);
    let request = requests.into_iter().next().unwrap();
    assert!(matches!(
        request.trigger,
        ResyncTrigger::IntegrityFault(DirtyReason::SnapshotRollback { .. })
    ));
    assert_eq!(
        request.connection_generation,
        protocol.shared_connection_state().snapshot().generation
    );

    let recovered = signed_snapshot(&condition_id, &target_asset, "101", "0.5");
    let mut responses = BTreeMap::new();
    responses.insert(
        target_asset.clone(),
        response_queue([RestBookPayload::from_snapshot(recovered.clone())]),
    );
    let client = MockRestClient::new(responses);
    let observer = client.clone();
    let worker = ResyncWorker::new(
        client,
        books.clone(),
        protocol.shared_connection_state(),
        MemoryRecorder::default(),
        worker_config(1, 1),
    )
    .unwrap();
    let (sender, receiver) = mpsc::unbounded_channel();
    sender.send(request).unwrap();
    drop(sender);

    let report = worker.run(receiver).await;

    assert_eq!(observer.call_count(), 1);
    assert_eq!(report.requests_stale, 0);
    assert!(matches!(
        report.outcomes.as_slice(),
        [ResyncAssetOutcome::Synced { attempts: 1, .. }]
    ));
    let books = books.read();
    let target = books.get(&target_asset).unwrap();
    assert!(target.sync_state().is_synced());
    assert_eq!(target.calculate_hash().unwrap(), recovered.hash);
    assert!(books.get(&sibling_asset).unwrap().sync_state().is_synced());
}

#[tokio::test(start_paused = true)]
async fn snapshot_rollback_stall_requires_three_rounds_and_fifteen_seconds() {
    for origin in [
        "integrity",
        "snapshot",
        "transport_success",
        "transport_unknown",
        "transport_malformed",
    ] {
        rollback_stall_case(origin).await;
    }
}

async fn rollback_stall_case(origin: &str) {
    let transport_origin = origin.starts_with("transport_");
    let (books, mappings) = shared_books(1);
    let (asset_id, market) = &mappings[0];
    let mut protocol = MarketWsProtocol::new_shared(
        books.clone(),
        BackoffPolicy::default(),
        Duration::from_secs(30),
    );
    protocol.on_connected(Duration::ZERO);
    protocol.on_subscribe_success(Duration::ZERO);
    let connection = protocol.shared_connection_state();
    let baseline = signed_snapshot(market, asset_id, "1022", "0.4");
    let original_fault = if origin == "snapshot" {
        DirtyReason::SnapshotRollback {
            current_timestamp: "1023".to_owned(),
            snapshot_timestamp: "1022".to_owned(),
        }
    } else {
        DirtyReason::HashMismatch {
            expected: "advertised-1023".to_owned(),
            actual: "computed-1023".to_owned(),
        }
    };
    {
        let mut books_guard = books.write();
        let book = books_guard.get_mut(asset_id).unwrap();
        book.begin_resync("").unwrap();
        assert!(matches!(
            book.complete_resync(&baseline),
            Ok(ApplyOutcome::Applied { verified: true, .. })
        ));
        book.mark_dirty(original_fault.clone());
        let _ = book.apply_price_change_checked(&PriceChangeEvent {
            market: market.clone(),
            price_changes: vec![PriceChange {
                asset_id: asset_id.clone(),
                price: price("0.4"),
                size: size("100"),
                side: Side::Buy,
                hash: None,
                best_bid: Some(price("0.4")),
                best_ask: Some(price("0.7")),
            }],
            timestamp: "1023".to_owned(),
        });
        assert_eq!(book.resync_observed_watermark(), Some("1023"));
        // Make invalidation idempotent before any request is authorized, not by rewriting
        // an issued target's token later in the paused-response regression.
        book.invalidate_resync_replay_proof();
    }

    let mut initial_request = ResyncRequest {
        asset_id: asset_id.clone(),
        market: market.clone(),
        trigger: ResyncTrigger::IntegrityFault(original_fault),
        connection_generation: connection.snapshot().generation,
        recovery_token: books.read().get(asset_id).unwrap().recovery_token(),
    };
    if transport_origin {
        protocol.on_disconnected(Duration::from_secs(1));
        let old = protocol
            .drain_resync_requests()
            .into_iter()
            .find(|r| &r.asset_id == asset_id)
            .unwrap();
        assert_eq!(old.connection_generation, 2);
        let no_calls = MockRestClient::new(BTreeMap::new());
        let observer = no_calls.clone();
        let worker = ResyncWorker::new(
            no_calls,
            books.clone(),
            connection.clone(),
            MemoryRecorder::default(),
            worker_config(1, 1),
        )
        .unwrap();
        let (old_sender, old_receiver) = mpsc::unbounded_channel();
        old_sender.send(old.clone()).unwrap();
        drop(old_sender);
        let stale = worker.run(old_receiver).await;
        assert_eq!(stale.requests_stale, 1);
        assert_eq!(stale.resync_requeued_after_exhaustion, 0);
        assert_eq!(observer.call_count(), 0);
        protocol.on_connected(Duration::from_secs(2));
        protocol.on_subscribe_success(Duration::from_secs(2));
        initial_request = protocol
            .drain_resync_requests()
            .into_iter()
            .find(|r| &r.asset_id == asset_id)
            .unwrap();
        assert_eq!(initial_request.connection_generation, 3);
        assert_eq!(initial_request.recovery_token, old.recovery_token);
        assert_eq!(
            initial_request.trigger,
            ResyncTrigger::CurrentSubscribedTransportRecovery {
                disconnected_generation: 2
            }
        );
        let worker = ResyncWorker::new(
            observer.clone(),
            books.clone(),
            connection.clone(),
            MemoryRecorder::default(),
            worker_config(1, 1),
        )
        .unwrap();
        let (s, r) = mpsc::unbounded_channel();
        s.send(old).unwrap();
        drop(s);
        assert_eq!(worker.run(r).await.requests_stale, 1);
        assert_eq!(
            observer.call_count(),
            0,
            "old D is still stale in subscribed D+1"
        );
    }
    let expected_origin = initial_request.trigger.clone();
    let expected_generation = connection.snapshot().generation;

    let mut responses = BTreeMap::new();
    responses.insert(
        asset_id.clone(),
        response_queue([
            RestBookPayload::from_snapshot(baseline.clone()),
            RestBookPayload::from_snapshot(baseline.clone()),
            RestBookPayload::from_snapshot(baseline.clone()),
            RestBookPayload::from_snapshot(baseline),
        ]),
    );
    let metrics = MetricsRegistry::default();
    let (target_sender, mut target_receiver) = mpsc::channel(4);
    let worker = ResyncWorker::new(
        MockRestClient::new(responses),
        books.clone(),
        connection.clone(),
        MemoryRecorder::default(),
        worker_config(1, 1),
    )
    .unwrap()
    .with_target_refresh_sender(target_sender)
    .with_metrics(metrics.handle());
    let (sender, receiver) = mpsc::unbounded_channel();
    sender.send(initial_request).unwrap();
    let run = tokio::spawn(worker.run(receiver));

    while metrics.snapshot().resync.resync_requeued_after_exhaustion < 1 {
        tokio::task::yield_now().await;
    }
    tokio::time::advance(Duration::from_secs(5)).await;
    while metrics.snapshot().resync.resync_requeued_after_exhaustion < 2 {
        tokio::task::yield_now().await;
    }
    let early_target = target_receiver.try_recv();
    assert!(
        early_target.is_err(),
        "unexpected early target refresh: {early_target:?}"
    );

    tokio::time::advance(Duration::from_secs(10)).await;
    while metrics
        .snapshot()
        .resync
        .target_refresh
        .snapshot_rollback_stall
        .requested
        == 0
    {
        tokio::task::yield_now().await;
    }
    let target = target_receiver.try_recv().expect("rollback target refresh");
    let issued = target.clone();
    assert_eq!(
        target.connection_generation,
        connection.snapshot().generation
    );
    assert!(matches!(
        target.floor,
        TargetRefreshFloor::ObservedWatermark { ref timestamp } if timestamp == "1023"
    ));
    assert!(matches!(
        target.cause,
        TargetRefreshCause::SnapshotRollbackStall {
            ref original_trigger,
            ref observed_watermark,
            ref rest_timestamp,
            homogeneous_rounds: 3,
            elapsed_ms,
            ..
        } if original_trigger == &expected_origin && observed_watermark == "1023" && rest_timestamp == "1022" && elapsed_ms >= 15_000
    ));
    assert!(target_receiver.try_recv().is_err());
    assert_eq!(connection.snapshot().generation, expected_generation);
    assert!(matches!(
        books.read().get(asset_id).unwrap().sync_state(),
        SyncState::Dirty {
            reason: DirtyReason::SnapshotRollback { .. },
            ..
        }
    ));

    if transport_origin || origin == "snapshot" {
        // This target was authorized by the real three-round/15s worker above.
        // A new fault during the fetch must revoke it even when replay is already invalidated.
        use pm_marketdata::{TargetRefreshError, TargetRefreshWorker, TargetSnapshotClient};
        use tokio::sync::Notify;
        struct PausedTarget {
            snapshot: BookEvent,
            started: Arc<Notify>,
            release: Arc<Notify>,
            calls: Arc<AtomicUsize>,
        }
        impl TargetSnapshotClient for PausedTarget {
            fn fetch_snapshot<'a>(
                &'a self,
                _: &'a str,
                _: &'a str,
            ) -> Pin<Box<dyn Future<Output = Result<BookEvent, TargetRefreshError>> + Send + 'a>>
            {
                Box::pin(async move {
                    self.calls.fetch_add(1, Ordering::SeqCst);
                    self.started.notify_one();
                    self.release.notified().await;
                    Ok(self.snapshot.clone())
                })
            }
        }
        {
            let mut guard = books.write();
            let book = guard.get_mut(asset_id).unwrap();
            book.invalidate_resync_replay_proof();
            assert_eq!(book.recovery_token(), issued.recovery_token);
        }
        let before = books.read().get(asset_id).unwrap().sync_state().clone();
        let started = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let calls = Arc::new(AtomicUsize::new(0));
        let MarketEvent::Book(fresh) =
            websocket_snapshot(&signed_snapshot(market, asset_id, "1023", "0.5"))
        else {
            unreachable!()
        };
        let refresh = TargetRefreshWorker::new(
            PausedTarget {
                snapshot: fresh.clone(),
                started: started.clone(),
                release: release.clone(),
                calls: calls.clone(),
            },
            books.clone(),
            connection.clone(),
        )
        .with_limits(1, Duration::ZERO, Duration::from_secs(5), Duration::ZERO);
        let (refresh_sender, refresh_receiver) = mpsc::channel(1);
        refresh_sender.send(issued.clone()).await.unwrap();
        drop(refresh_sender);
        let refresh_run = tokio::spawn(refresh.run(refresh_receiver));
        started.notified().await;
        let new_fault = matches!(origin, "transport_unknown" | "transport_malformed");
        if origin == "transport_unknown" {
            protocol.handle_json_value(serde_json::json!({"event_type":"unknown_new_fault", "asset_id":asset_id, "market":market}));
        } else if origin == "transport_malformed" {
            protocol.handle_json_value(serde_json::json!({"event_type":"price_change", "market":market,
                "price_changes":[{"asset_id":asset_id,"price":"invalid","size":"1","side":"BUY"}],"timestamp":"1023"}));
        }
        if new_fault {
            assert_ne!(
                books.read().get(asset_id).unwrap().recovery_token(),
                issued.recovery_token
            );
            assert_eq!(books.read().get(asset_id).unwrap().sync_state(), &before);
            assert_eq!(
                books
                    .read()
                    .get(asset_id)
                    .unwrap()
                    .resync_observed_watermark(),
                Some("1023")
            );
        }
        release.notify_one();
        let result = refresh_run.await.unwrap();
        assert_eq!(
            (result.succeeded, result.stale),
            if new_fault { (0, 1) } else { (1, 0) }
        );
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(connection.snapshot().generation, expected_generation);
        let queued_calls = Arc::new(AtomicUsize::new(0));
        let queued = TargetRefreshWorker::new(
            PausedTarget {
                snapshot: fresh,
                started: Arc::new(Notify::new()),
                release: Arc::new(Notify::new()),
                calls: queued_calls.clone(),
            },
            books.clone(),
            connection.clone(),
        )
        .with_limits(1, Duration::ZERO, Duration::from_secs(5), Duration::ZERO);
        let (s, r) = mpsc::channel(1);
        s.send(issued).await.unwrap();
        drop(s);
        let result = queued.run(r).await;
        assert_eq!((result.succeeded, result.stale), (0, 1));
        assert_eq!(queued_calls.load(Ordering::SeqCst), 0);
    } else {
        tokio::time::advance(Duration::from_secs(20)).await;
        while metrics.snapshot().resync.resync_requeued_after_exhaustion < 4 {
            tokio::task::yield_now().await;
        }
        assert!(
            target_receiver.try_recv().is_err(),
            "no repeated target inside the existing 60s cooldown"
        );
    }

    drop(sender);
    let report = run.await.unwrap();
    assert_eq!(report.snapshot_rollback_target_refresh_requested, 1);
    assert_eq!(report.snapshot_rollback_target_refresh_delivery_failed, 0);
}

#[tokio::test(start_paused = true)]
async fn live_noop_hash_mismatch_to_rollback_stall_keeps_siblings_and_session_unchanged() {
    let books = SharedBookSet::new(
        BookSet::from_markets([market(0), market(1)]).expect("markets must build"),
    );
    let mut protocol = MarketWsProtocol::new_shared(
        books.clone(),
        BackoffPolicy::default(),
        Duration::from_secs(30),
    );
    protocol.on_connected(Duration::ZERO);
    protocol.on_subscribe_success(Duration::ZERO);
    let target_asset = "asset-0-yes";
    let mut rollback_snapshot = signed_snapshot("market-0", target_asset, "1022", "0.49");
    rollback_snapshot.bids = vec![level("0.49", "50")];
    rollback_snapshot.hash = generate_orderbook_summary_hash(&rollback_snapshot).unwrap();
    let snapshots = [
        rollback_snapshot.clone(),
        signed_snapshot("market-0", "asset-0-no", "1022", "0.4"),
        signed_snapshot("market-1", "asset-1-yes", "1022", "0.4"),
        signed_snapshot("market-1", "asset-1-no", "1022", "0.4"),
    ];
    for snapshot in &snapshots {
        let report =
            protocol.handle_json_value(serde_json::to_value(websocket_snapshot(snapshot)).unwrap());
        assert!(matches!(
            report.dispositions.as_slice(),
            [EventDisposition::Book {
                outcome: ApplyOutcome::Applied { verified: true, .. },
                ..
            }]
        ));
    }
    let session_before = protocol.shared_connection_state().snapshot();
    let bad_advertised_hash = "5445260000000000000000000000000000000000";
    let report = protocol.handle_json_value(
        serde_json::to_value(MarketEvent::PriceChange(PriceChangeEvent {
            market: "market-0".to_owned(),
            price_changes: vec![PriceChange {
                asset_id: target_asset.to_owned(),
                price: price("0.49"),
                size: size("50"),
                side: Side::Buy,
                hash: Some(bad_advertised_hash.to_owned()),
                best_bid: Some(price("0.49")),
                best_ask: Some(price("0.7")),
            }],
            timestamp: "1023".to_owned(),
        }))
        .unwrap(),
    );
    assert!(matches!(
        report.dispositions.as_slice(),
        [EventDisposition::PriceChange {
            outcome: ApplyOutcome::Applied {
                verified: false,
                ..
            },
            ..
        }]
    ));
    assert_eq!(protocol.finalize_quiet_batches(Duration::ZERO), 1);
    let resync_request = protocol
        .drain_resync_requests()
        .into_iter()
        .find(|request| request.asset_id == target_asset)
        .expect("quiet hash mismatch must enqueue target resync");
    assert!(matches!(
        &resync_request.trigger,
        ResyncTrigger::IntegrityFault(DirtyReason::HashMismatch { .. })
    ));
    {
        let books = books.read();
        let target = books.get(target_asset).unwrap();
        assert_eq!(target.resync_observed_watermark(), Some("1023"));
        for peer in ["asset-0-no", "asset-1-yes", "asset-1-no"] {
            assert!(books.get(peer).unwrap().sync_state().is_synced());
        }
    }
    let counters_before = protocol.counters().clone();

    let mut responses = BTreeMap::new();
    responses.insert(
        target_asset.to_owned(),
        response_queue((0..3).map(|_| RestBookPayload::from_snapshot(rollback_snapshot.clone()))),
    );
    let metrics = MetricsRegistry::default();
    let (target_sender, mut target_receiver) = mpsc::channel(2);
    let worker = ResyncWorker::new(
        MockRestClient::new(responses),
        books.clone(),
        protocol.shared_connection_state(),
        MemoryRecorder::default(),
        worker_config(1, 1),
    )
    .unwrap()
    .with_target_refresh_sender(target_sender)
    .with_metrics(metrics.handle());
    let (sender, receiver) = mpsc::unbounded_channel();
    sender.send(resync_request).unwrap();
    let run = tokio::spawn(worker.run(receiver));

    while metrics.snapshot().resync.resync_requeued_after_exhaustion < 1 {
        tokio::task::yield_now().await;
    }
    tokio::time::advance(Duration::from_secs(5)).await;
    while metrics.snapshot().resync.resync_requeued_after_exhaustion < 2 {
        tokio::task::yield_now().await;
    }
    assert!(target_receiver.try_recv().is_err());
    tokio::time::advance(Duration::from_secs(10)).await;
    while metrics
        .snapshot()
        .resync
        .target_refresh
        .snapshot_rollback_stall
        .requested
        == 0
    {
        tokio::task::yield_now().await;
    }
    let target = target_receiver.try_recv().expect("target refresh request");
    assert_eq!(target.asset_id, target_asset);
    assert!(matches!(
        target.cause,
        TargetRefreshCause::SnapshotRollbackStall {
            original_trigger: ResyncTrigger::IntegrityFault(DirtyReason::HashMismatch { .. }),
            ref observed_watermark,
            ref rest_timestamp,
            homogeneous_rounds: 3,
            elapsed_ms,
            ..
        } if observed_watermark == "1023" && rest_timestamp == "1022" && elapsed_ms >= 15_000
    ));
    assert!(target_receiver.try_recv().is_err());
    assert_eq!(
        protocol.shared_connection_state().snapshot(),
        session_before
    );
    assert_eq!(protocol.counters(), &counters_before);
    {
        let books = books.read();
        for peer in ["asset-0-no", "asset-1-yes", "asset-1-no"] {
            assert!(books.get(peer).unwrap().sync_state().is_synced());
        }
    }

    drop(sender);
    let report = run.await.unwrap();
    assert_eq!(report.snapshot_rollback_target_refresh_requested, 1);
}

#[tokio::test(start_paused = true)]
async fn t23d_eligible_ambiguous_rounds_request_each_target_and_keep_requeue() {
    let (books, mappings) = shared_books(1);
    let targets = [&mappings[0], &mappings[1]];
    let mut responses = BTreeMap::new();
    for (asset_id, market) in targets {
        let snapshot = prepare_stale_advertised_equal_cutoff(&books, asset_id, market);
        responses.insert(
            asset_id.clone(),
            response_queue([
                RestBookPayload::from_snapshot(snapshot.clone()),
                RestBookPayload::from_snapshot(snapshot.clone()),
                RestBookPayload::from_snapshot(snapshot),
            ]),
        );
    }
    let client = MockRestClient::new(responses);
    let observer = client.clone();
    let connection = connected_session();
    let (ws_commands, mut ws_command_receiver) = mpsc::channel(8);
    let metrics = MetricsRegistry::default();
    let worker = ResyncWorker::new(
        client,
        books.clone(),
        connection,
        MemoryRecorder::default(),
        worker_config(2, 3),
    )
    .unwrap()
    .with_target_refresh_sender(ws_commands)
    .with_metrics(metrics.handle());
    let (sender, receiver) = mpsc::unbounded_channel();
    for (asset_id, market) in targets {
        sender.send(request(&books, asset_id, market)).unwrap();
    }
    let run = tokio::spawn(worker.run(receiver));

    while observer.call_count() < 2 {
        tokio::time::advance(Duration::from_millis(1)).await;
    }
    for expected_calls in [4, 6] {
        tokio::time::advance(Duration::from_millis(500)).await;
        while observer.call_count() < expected_calls {
            tokio::time::advance(Duration::from_millis(1)).await;
        }
    }
    while metrics.snapshot().resync.resync_requeued_after_exhaustion < 2 {
        tokio::task::yield_now().await;
    }

    assert!(!run.is_finished());
    let first = ws_command_receiver
        .try_recv()
        .expect("first target refresh");
    let second = ws_command_receiver
        .try_recv()
        .expect("second target refresh");
    assert_ne!(first.asset_id, second.asset_id);
    assert!(matches!(
        first.cause,
        TargetRefreshCause::AmbiguousResyncCutoff { .. }
    ));
    assert!(matches!(
        second.cause,
        TargetRefreshCause::AmbiguousResyncCutoff { .. }
    ));
    assert!(ws_command_receiver.try_recv().is_err());
    let snapshot = metrics.snapshot();
    assert_eq!(
        snapshot
            .resync
            .target_refresh
            .ambiguous_resync_cutoff
            .requested,
        2
    );
    assert_eq!(
        snapshot
            .resync
            .target_refresh
            .ambiguous_resync_cutoff
            .delivery_failed,
        0
    );
    for (asset_id, _) in targets {
        assert!(matches!(
            books.read().get(asset_id).unwrap().sync_state(),
            SyncState::Dirty {
                reason: DirtyReason::AmbiguousResyncCutoff { .. },
                ..
            }
        ));
    }

    drop(sender);
    let report = run.await.unwrap();
    assert_eq!(report.resync_requeued_after_exhaustion, 2);
    assert_eq!(report.ambiguous_target_refresh_requested, 2);
    assert_eq!(report.ambiguous_target_refresh_delivery_failed, 0);
}

#[tokio::test(start_paused = true)]
async fn t23d_full_command_channel_does_not_latch_and_next_round_retries() {
    let (books, mappings) = shared_books(1);
    let (asset_id, market) = &mappings[0];
    let snapshot = prepare_stale_advertised_equal_cutoff(&books, asset_id, market);
    let mut responses = BTreeMap::new();
    responses.insert(
        asset_id.clone(),
        response_queue([
            RestBookPayload::from_snapshot(snapshot.clone()),
            RestBookPayload::from_snapshot(snapshot),
        ]),
    );
    let connection = connected_session();
    let metrics = MetricsRegistry::default();
    let (ws_commands, mut ws_command_receiver) = mpsc::channel(1);
    ws_commands
        .try_send(placeholder_target_request(asset_id, market))
        .unwrap();
    let worker = ResyncWorker::new(
        MockRestClient::new(responses),
        books.clone(),
        connection,
        MemoryRecorder::default(),
        worker_config(1, 1),
    )
    .unwrap()
    .with_target_refresh_sender(ws_commands)
    .with_metrics(metrics.handle());
    let (sender, receiver) = mpsc::unbounded_channel();
    sender.send(request(&books, asset_id, market)).unwrap();
    let run = tokio::spawn(worker.run(receiver));

    while metrics
        .snapshot()
        .resync
        .target_refresh
        .ambiguous_resync_cutoff
        .delivery_failed
        == 0
    {
        tokio::task::yield_now().await;
    }
    assert!(matches!(
        ws_command_receiver.try_recv(),
        Ok(TargetRefreshRequest { .. })
    ));
    tokio::time::advance(Duration::from_secs(5)).await;
    while metrics
        .snapshot()
        .resync
        .target_refresh
        .ambiguous_resync_cutoff
        .requested
        == 0
    {
        tokio::task::yield_now().await;
    }

    assert!(matches!(
        ws_command_receiver.try_recv(),
        Ok(TargetRefreshRequest { .. })
    ));
    let snapshot = metrics.snapshot();
    assert_eq!(
        snapshot
            .resync
            .target_refresh
            .ambiguous_resync_cutoff
            .delivery_failed,
        1
    );
    assert_eq!(
        snapshot
            .resync
            .target_refresh
            .ambiguous_resync_cutoff
            .requested,
        1
    );
    assert_eq!(snapshot.resync.resync_requeued_after_exhaustion, 2);
    drop(sender);
    let report = run.await.unwrap();
    assert_eq!(report.ambiguous_target_refresh_delivery_failed, 1);
    assert_eq!(report.ambiguous_target_refresh_requested, 1);
}

#[tokio::test(start_paused = true)]
async fn closed_target_refresh_channel_stays_fail_closed_and_keeps_requeueing() {
    let (books, mappings) = shared_books(1);
    let (asset_id, market) = &mappings[0];
    let snapshot = prepare_stale_advertised_equal_cutoff(&books, asset_id, market);
    let mut responses = BTreeMap::new();
    responses.insert(
        asset_id.clone(),
        response_queue([
            RestBookPayload::from_snapshot(snapshot.clone()),
            RestBookPayload::from_snapshot(snapshot),
        ]),
    );
    let metrics = MetricsRegistry::default();
    let (target_sender, target_receiver) = mpsc::channel(1);
    drop(target_receiver);
    let worker = ResyncWorker::new(
        MockRestClient::new(responses),
        books.clone(),
        connected_session(),
        MemoryRecorder::default(),
        worker_config(1, 1),
    )
    .unwrap()
    .with_target_refresh_sender(target_sender)
    .with_metrics(metrics.handle());
    let (sender, receiver) = mpsc::unbounded_channel();
    sender.send(request(&books, asset_id, market)).unwrap();
    let run = tokio::spawn(worker.run(receiver));

    while metrics
        .snapshot()
        .resync
        .target_refresh
        .ambiguous_resync_cutoff
        .delivery_failed
        < 1
    {
        tokio::task::yield_now().await;
    }
    tokio::time::advance(Duration::from_secs(5)).await;
    while metrics
        .snapshot()
        .resync
        .target_refresh
        .ambiguous_resync_cutoff
        .delivery_failed
        < 2
    {
        tokio::task::yield_now().await;
    }

    let snapshot = metrics.snapshot();
    assert_eq!(
        snapshot
            .resync
            .target_refresh
            .ambiguous_resync_cutoff
            .requested,
        0
    );
    assert_eq!(
        snapshot
            .resync
            .target_refresh
            .ambiguous_resync_cutoff
            .delivery_failed,
        2
    );
    assert_eq!(snapshot.resync.resync_requeued_after_exhaustion, 2);
    assert!(matches!(
        books.read().get(asset_id).unwrap().sync_state(),
        SyncState::Dirty { .. }
    ));
    drop(sender);
    let report = run.await.unwrap();
    assert_eq!(report.ambiguous_target_refresh_requested, 0);
    assert_eq!(report.ambiguous_target_refresh_delivery_failed, 2);
}

#[tokio::test(start_paused = true)]
async fn t23d_new_connection_generation_reenables_target_refresh() {
    let (books, mappings) = shared_books(1);
    let (asset_id, market) = &mappings[0];
    let snapshot = prepare_stale_advertised_equal_cutoff(&books, asset_id, market);
    let mut responses = BTreeMap::new();
    responses.insert(
        asset_id.clone(),
        response_queue([
            RestBookPayload::from_snapshot(snapshot.clone()),
            RestBookPayload::from_snapshot(snapshot.clone()),
            RestBookPayload::from_snapshot(snapshot),
        ]),
    );
    let connection = connected_session();
    let (ws_commands, mut ws_command_receiver) = mpsc::channel(4);
    let metrics = MetricsRegistry::default();
    let worker = ResyncWorker::new(
        MockRestClient::new(responses),
        books.clone(),
        connection.clone(),
        MemoryRecorder::default(),
        worker_config(1, 1),
    )
    .unwrap()
    .with_target_refresh_sender(ws_commands)
    .with_metrics(metrics.handle());
    let (sender, receiver) = mpsc::unbounded_channel();
    sender.send(request(&books, asset_id, market)).unwrap();
    let run = tokio::spawn(worker.run(receiver));

    while metrics
        .snapshot()
        .resync
        .target_refresh
        .ambiguous_resync_cutoff
        .requested
        < 1
    {
        tokio::task::yield_now().await;
    }
    assert!(matches!(
        ws_command_receiver.try_recv(),
        Ok(TargetRefreshRequest { .. })
    ));
    tokio::time::advance(Duration::from_secs(5)).await;
    while metrics.snapshot().resync.resync_requeued_after_exhaustion < 2 {
        tokio::task::yield_now().await;
    }
    assert!(ws_command_receiver.try_recv().is_err());
    assert_eq!(
        metrics
            .snapshot()
            .resync
            .target_refresh
            .ambiguous_resync_cutoff
            .requested,
        1
    );

    connection.on_disconnected();
    connection.on_connected();
    connection.on_subscribe_success();
    sender
        .send(request_for_generation(
            &books,
            asset_id,
            market,
            connection.snapshot().generation,
        ))
        .unwrap();
    tokio::time::advance(Duration::from_millis(1)).await;
    while metrics
        .snapshot()
        .resync
        .target_refresh
        .ambiguous_resync_cutoff
        .requested
        < 2
    {
        tokio::task::yield_now().await;
    }

    assert!(matches!(
        ws_command_receiver.try_recv(),
        Ok(TargetRefreshRequest { .. })
    ));
    assert_eq!(
        metrics
            .snapshot()
            .resync
            .target_refresh
            .ambiguous_resync_cutoff
            .requested,
        2
    );
    drop(sender);
    let report = run.await.unwrap();
    assert_eq!(report.ambiguous_target_refresh_requested, 2);
}

#[tokio::test(start_paused = true)]
async fn t23d_same_generation_target_refresh_retries_after_cooldown() {
    let (books, mappings) = shared_books(1);
    let (asset_id, market) = &mappings[0];
    let snapshot = prepare_stale_advertised_equal_cutoff(&books, asset_id, market);
    let mut responses = BTreeMap::new();
    responses.insert(
        asset_id.clone(),
        response_queue((0..5).map(|_| RestBookPayload::from_snapshot(snapshot.clone()))),
    );
    let (target_sender, mut target_receiver) = mpsc::channel(4);
    let metrics = MetricsRegistry::default();
    let worker = ResyncWorker::new(
        MockRestClient::new(responses),
        books.clone(),
        connected_session(),
        MemoryRecorder::default(),
        worker_config(1, 1),
    )
    .unwrap()
    .with_target_refresh_sender(target_sender)
    .with_metrics(metrics.handle());
    let (sender, receiver) = mpsc::unbounded_channel();
    sender.send(request(&books, asset_id, market)).unwrap();
    let run = tokio::spawn(worker.run(receiver));

    while metrics
        .snapshot()
        .resync
        .target_refresh
        .ambiguous_resync_cutoff
        .requested
        < 1
    {
        tokio::task::yield_now().await;
    }
    assert!(target_receiver.try_recv().is_ok());
    for (advance, exhausted_rounds) in [(5, 2), (10, 3), (20, 4)] {
        tokio::time::advance(Duration::from_secs(advance)).await;
        while metrics.snapshot().resync.resync_requeued_after_exhaustion < exhausted_rounds {
            tokio::task::yield_now().await;
        }
    }
    assert_eq!(
        metrics
            .snapshot()
            .resync
            .target_refresh
            .ambiguous_resync_cutoff
            .requested,
        1
    );
    assert!(target_receiver.try_recv().is_err());

    tokio::time::advance(Duration::from_secs(40)).await;
    while metrics
        .snapshot()
        .resync
        .target_refresh
        .ambiguous_resync_cutoff
        .requested
        < 2
    {
        tokio::task::yield_now().await;
    }
    assert!(target_receiver.try_recv().is_ok());

    drop(sender);
    let report = run.await.unwrap();
    assert_eq!(report.ambiguous_target_refresh_requested, 2);
}

#[tokio::test(start_paused = true)]
async fn t23d_transport_hash_and_rollback_rounds_do_not_target_refresh() {
    let (books, mappings) = shared_books(2);
    let transport = &mappings[0];
    let bad_hash = &mappings[1];
    let rollback = &mappings[2];
    let mut invalid = signed_snapshot(&bad_hash.1, &bad_hash.0, "100", "0.4");
    invalid.hash = "2222222222222222222222222222222222222222".to_owned();
    {
        let mut books_guard = books.write();
        let book = books_guard.get_mut(&rollback.0).unwrap();
        book.begin_resync("").unwrap();
        assert!(matches!(
            book.complete_resync(&signed_snapshot(&rollback.1, &rollback.0, "100", "0.4")),
            Ok(ApplyOutcome::Applied { verified: true, .. })
        ));
        book.mark_dirty(DirtyReason::ExternalMark);
    }
    let mut responses = BTreeMap::new();
    responses.insert(
        transport.0.clone(),
        response_queue([Err(RestClientError::Transport(
            "T2.3d injected transport failure".to_owned(),
        ))]),
    );
    responses.insert(
        bad_hash.0.clone(),
        response_queue([RestBookPayload::from_snapshot(invalid)]),
    );
    responses.insert(
        rollback.0.clone(),
        response_queue([RestBookPayload::from_snapshot(signed_snapshot(
            &rollback.1,
            &rollback.0,
            "99",
            "0.3",
        ))]),
    );
    let connection = connected_session();
    let (ws_commands, mut ws_command_receiver) = mpsc::channel(4);
    let metrics = MetricsRegistry::default();
    let worker = ResyncWorker::new(
        MockRestClient::new(responses),
        books.clone(),
        connection,
        MemoryRecorder::default(),
        worker_config(3, 1),
    )
    .unwrap()
    .with_target_refresh_sender(ws_commands)
    .with_metrics(metrics.handle());
    let (sender, receiver) = mpsc::unbounded_channel();
    for (asset_id, market) in [transport, bad_hash, rollback] {
        sender.send(request(&books, asset_id, market)).unwrap();
    }
    let run = tokio::spawn(worker.run(receiver));

    while metrics.snapshot().resync.resync_requeued_after_exhaustion < 3 {
        tokio::time::advance(Duration::from_millis(1)).await;
    }
    assert!(ws_command_receiver.try_recv().is_err());
    assert_eq!(
        metrics
            .snapshot()
            .resync
            .target_refresh
            .ambiguous_resync_cutoff
            .requested,
        0
    );
    assert_eq!(
        metrics
            .snapshot()
            .resync
            .target_refresh
            .ambiguous_resync_cutoff
            .delivery_failed,
        0
    );
    assert_eq!(
        metrics
            .snapshot()
            .resync
            .target_refresh
            .verified_replay_hash_mismatch
            .requested,
        0
    );
    assert_eq!(
        metrics
            .snapshot()
            .resync
            .target_refresh
            .verified_replay_hash_mismatch
            .delivery_failed,
        0
    );
    drop(sender);
    let report = run.await.unwrap();
    assert_eq!(report.ambiguous_target_refresh_requested, 0);
    assert_eq!(report.ambiguous_target_refresh_delivery_failed, 0);
    assert_eq!(report.replay_hash_target_refresh_requested, 0);
    assert_eq!(report.replay_hash_target_refresh_delivery_failed, 0);
}

#[tokio::test(start_paused = true)]
async fn t23d_round_crossing_connection_generations_is_not_eligible() {
    let (books, mappings) = shared_books(1);
    let (asset_id, market) = &mappings[0];
    let snapshot = prepare_stale_advertised_equal_cutoff(&books, asset_id, market);
    let mut responses = BTreeMap::new();
    responses.insert(
        asset_id.clone(),
        response_queue([
            RestBookPayload::from_snapshot(snapshot.clone()),
            RestBookPayload::from_snapshot(snapshot),
        ]),
    );
    let client = MockRestClient::new(responses);
    let observer = client.clone();
    let connection = connected_session();
    let (ws_commands, mut ws_command_receiver) = mpsc::channel(4);
    let metrics = MetricsRegistry::default();
    let worker = ResyncWorker::new(
        client,
        books.clone(),
        connection.clone(),
        MemoryRecorder::default(),
        worker_config(1, 2),
    )
    .unwrap()
    .with_target_refresh_sender(ws_commands)
    .with_metrics(metrics.handle());
    let (sender, receiver) = mpsc::unbounded_channel();
    sender.send(request(&books, asset_id, market)).unwrap();
    let run = tokio::spawn(worker.run(receiver));

    while observer.call_count() < 1 {
        tokio::task::yield_now().await;
    }
    while !matches!(
        books.read().get(asset_id).unwrap().sync_state(),
        SyncState::Dirty {
            reason: DirtyReason::AmbiguousResyncCutoff { .. },
            ..
        }
    ) {
        tokio::task::yield_now().await;
    }
    connection.on_disconnected();
    connection.on_connected();
    connection.on_subscribe_success();
    drop(sender);
    tokio::time::advance(Duration::from_millis(500)).await;
    let report = run.await.unwrap();

    assert_eq!(observer.call_count(), 1);
    assert!(ws_command_receiver.try_recv().is_err());
    assert_eq!(
        metrics
            .snapshot()
            .resync
            .target_refresh
            .ambiguous_resync_cutoff
            .requested,
        0
    );
    assert_eq!(report.ambiguous_target_refresh_requested, 0);
}

#[tokio::test(start_paused = true)]
async fn t23f_verified_replay_hash_round_targets_once_and_executes_delayed_requeue() {
    let (books, mappings) = shared_books(1);
    let (asset_id, market) = &mappings[0];
    let cutoff = prepare_verified_replay_hash_mismatch(&books, asset_id, market);
    let mut responses = BTreeMap::new();
    responses.insert(
        asset_id.clone(),
        response_queue([
            RestBookPayload::from_snapshot(cutoff.clone()),
            RestBookPayload::from_snapshot(cutoff.clone()),
            RestBookPayload::from_snapshot(cutoff),
        ]),
    );
    let client = MockRestClient::new(responses);
    let observer = client.clone();
    let connection = connected_session();
    let (ws_commands, mut ws_command_receiver) = mpsc::channel(4);
    let metrics = MetricsRegistry::default();
    let worker = ResyncWorker::new(
        client,
        books.clone(),
        connection,
        MemoryRecorder::default(),
        worker_config(1, 3),
    )
    .unwrap()
    .with_target_refresh_sender(ws_commands)
    .with_metrics(metrics.handle());
    let (sender, receiver) = mpsc::unbounded_channel();
    sender.send(request(&books, asset_id, market)).unwrap();
    let run = tokio::spawn(worker.run(receiver));

    while metrics.snapshot().resync.resync_requeued_after_exhaustion == 0 {
        tokio::time::advance(Duration::from_millis(10)).await;
    }

    assert!(!run.is_finished());
    assert!(matches!(
        ws_command_receiver.try_recv(),
        Ok(TargetRefreshRequest { .. })
    ));
    assert!(ws_command_receiver.try_recv().is_err());
    let snapshot = metrics.snapshot();
    assert_eq!(snapshot.resync.rest_attempts, 3);
    assert_eq!(snapshot.resync.verification_failures, 3);
    assert_eq!(
        snapshot
            .resync
            .target_refresh
            .verified_replay_hash_mismatch
            .requested,
        1
    );
    assert_eq!(snapshot.resync.ambiguous_reconnect_requested, 0);
    assert_eq!(snapshot.resync.ambiguous_reconnect_delivery_failed, 0);
    assert_eq!(snapshot.resync.replay_hash_reconnect_requested, 0);
    assert_eq!(snapshot.resync.replay_hash_reconnect_delivery_failed, 0);
    assert_eq!(
        snapshot
            .resync
            .target_refresh
            .verified_replay_hash_mismatch
            .delivery_failed,
        0
    );
    assert_eq!(
        snapshot
            .resync
            .target_refresh
            .ambiguous_resync_cutoff
            .requested,
        0
    );
    assert_eq!(snapshot.orderbook.hash_verifications_succeeded, 3);
    assert_eq!(snapshot.orderbook.hash_verifications_failed, 3);
    {
        let books_guard = books.read();
        let book = books_guard.get(asset_id).unwrap();
        assert!(matches!(
            book.sync_state(),
            SyncState::Dirty {
                reason: DirtyReason::HashMismatch { .. },
                ..
            }
        ));
        assert_eq!(book.resync_buffered_delta_count(), 3);
    }

    observer.push_response(
        asset_id,
        RestBookPayload::from_snapshot(signed_snapshot(market, asset_id, "113", "0.2")),
    );
    tokio::time::advance(Duration::from_secs(5)).await;
    while observer.call_count() < 4 {
        tokio::task::yield_now().await;
    }
    while metrics.snapshot().resync.outcome_synced == 0 {
        tokio::task::yield_now().await;
    }
    assert_eq!(
        books.read().get(asset_id).unwrap().sync_state().kind(),
        SyncStateKind::Synced
    );

    drop(sender);
    let report = run.await.unwrap();
    assert_eq!(report.resync_requeued_after_exhaustion, 1);
    assert_eq!(report.replay_hash_target_refresh_requested, 1);
    assert_eq!(report.replay_hash_target_refresh_delivery_failed, 0);
    assert!(matches!(
        report.outcomes.as_slice(),
        [
            ResyncAssetOutcome::Exhausted { attempts: 3, .. },
            ResyncAssetOutcome::Synced { attempts: 1, .. }
        ]
    ));
}

#[tokio::test(start_paused = true)]
async fn t23f_bad_rest_hash_mixed_into_round_prevents_target_refresh() {
    let (books, mappings) = shared_books(1);
    let (asset_id, market) = &mappings[0];
    let cutoff = prepare_verified_replay_hash_mismatch(&books, asset_id, market);
    let mut bad_cutoff = cutoff.clone();
    bad_cutoff.bids[0].size = size("999");
    let mut responses = BTreeMap::new();
    responses.insert(
        asset_id.clone(),
        response_queue([
            RestBookPayload::from_snapshot(cutoff.clone()),
            RestBookPayload::from_snapshot(bad_cutoff),
            RestBookPayload::from_snapshot(cutoff),
        ]),
    );
    let connection = connected_session();
    let (ws_commands, mut ws_command_receiver) = mpsc::channel(4);
    let metrics = MetricsRegistry::default();
    let worker = ResyncWorker::new(
        MockRestClient::new(responses),
        books.clone(),
        connection,
        MemoryRecorder::default(),
        worker_config(1, 3),
    )
    .unwrap()
    .with_target_refresh_sender(ws_commands)
    .with_metrics(metrics.handle());
    let (sender, receiver) = mpsc::unbounded_channel();
    sender.send(request(&books, asset_id, market)).unwrap();
    let run = tokio::spawn(worker.run(receiver));

    while metrics.snapshot().resync.resync_requeued_after_exhaustion == 0 {
        tokio::time::advance(Duration::from_millis(10)).await;
    }

    assert!(ws_command_receiver.try_recv().is_err());
    let snapshot = metrics.snapshot();
    assert_eq!(snapshot.resync.verification_failures, 3);
    assert_eq!(
        snapshot
            .resync
            .target_refresh
            .verified_replay_hash_mismatch
            .requested,
        0
    );
    assert_eq!(
        snapshot
            .resync
            .target_refresh
            .verified_replay_hash_mismatch
            .delivery_failed,
        0
    );
    assert_eq!(snapshot.orderbook.hash_verifications_succeeded, 2);
    assert_eq!(snapshot.orderbook.hash_verifications_failed, 3);
    drop(sender);
    let report = run.await.unwrap();
    assert_eq!(report.replay_hash_target_refresh_requested, 0);
    assert_eq!(report.replay_hash_target_refresh_delivery_failed, 0);
}

#[tokio::test(start_paused = true)]
async fn t23f_mixed_ambiguous_and_replay_hash_attempts_prevent_target_refresh() {
    let (books, mappings) = shared_books(1);
    let (asset_id, market) = &mappings[0];
    let cutoff = prepare_verified_replay_hash_mismatch(&books, asset_id, market);
    let mut ambiguous = cutoff.clone();
    ambiguous.timestamp = "112".to_owned();
    ambiguous.bids[0].size = size("999");
    ambiguous.hash = generate_orderbook_summary_hash(&ambiguous).unwrap();
    let mut responses = BTreeMap::new();
    responses.insert(
        asset_id.clone(),
        response_queue([
            RestBookPayload::from_snapshot(ambiguous),
            RestBookPayload::from_snapshot(cutoff),
        ]),
    );
    let connection = connected_session();
    let (ws_commands, mut ws_command_receiver) = mpsc::channel(4);
    let metrics = MetricsRegistry::default();
    let worker = ResyncWorker::new(
        MockRestClient::new(responses),
        books.clone(),
        connection,
        MemoryRecorder::default(),
        worker_config(1, 2),
    )
    .unwrap()
    .with_target_refresh_sender(ws_commands)
    .with_metrics(metrics.handle());
    let (sender, receiver) = mpsc::unbounded_channel();
    sender.send(request(&books, asset_id, market)).unwrap();
    let run = tokio::spawn(worker.run(receiver));

    while metrics.snapshot().resync.resync_requeued_after_exhaustion == 0 {
        tokio::time::advance(Duration::from_millis(10)).await;
    }

    assert!(ws_command_receiver.try_recv().is_err());
    let snapshot = metrics.snapshot();
    assert_eq!(snapshot.resync.verification_failures, 2);
    assert_eq!(
        snapshot
            .resync
            .target_refresh
            .ambiguous_resync_cutoff
            .requested,
        0
    );
    assert_eq!(
        snapshot
            .resync
            .target_refresh
            .verified_replay_hash_mismatch
            .requested,
        0
    );
    assert!(matches!(
        books.read().get(asset_id).unwrap().sync_state(),
        SyncState::Dirty {
            reason: DirtyReason::HashMismatch { .. },
            ..
        }
    ));
    drop(sender);
    let report = run.await.unwrap();
    assert_eq!(report.ambiguous_target_refresh_requested, 0);
    assert_eq!(report.replay_hash_target_refresh_requested, 0);
}

#[tokio::test(start_paused = true)]
async fn t23f_full_command_channel_does_not_latch_replay_hash_target_refresh() {
    let (books, mappings) = shared_books(1);
    let (asset_id, market) = &mappings[0];
    let cutoff = prepare_verified_replay_hash_mismatch(&books, asset_id, market);
    let mut responses = BTreeMap::new();
    responses.insert(
        asset_id.clone(),
        response_queue([
            RestBookPayload::from_snapshot(cutoff.clone()),
            RestBookPayload::from_snapshot(cutoff),
        ]),
    );
    let connection = connected_session();
    let metrics = MetricsRegistry::default();
    let (ws_commands, mut ws_command_receiver) = mpsc::channel(1);
    ws_commands
        .try_send(placeholder_target_request(asset_id, market))
        .unwrap();
    let worker = ResyncWorker::new(
        MockRestClient::new(responses),
        books.clone(),
        connection,
        MemoryRecorder::default(),
        worker_config(1, 1),
    )
    .unwrap()
    .with_target_refresh_sender(ws_commands)
    .with_metrics(metrics.handle());
    let (sender, receiver) = mpsc::unbounded_channel();
    sender.send(request(&books, asset_id, market)).unwrap();
    let run = tokio::spawn(worker.run(receiver));

    while metrics
        .snapshot()
        .resync
        .target_refresh
        .verified_replay_hash_mismatch
        .delivery_failed
        == 0
    {
        tokio::task::yield_now().await;
    }
    assert!(matches!(
        ws_command_receiver.try_recv(),
        Ok(TargetRefreshRequest { .. })
    ));
    tokio::time::advance(Duration::from_secs(5)).await;
    while metrics
        .snapshot()
        .resync
        .target_refresh
        .verified_replay_hash_mismatch
        .requested
        == 0
    {
        tokio::task::yield_now().await;
    }

    assert!(matches!(
        ws_command_receiver.try_recv(),
        Ok(TargetRefreshRequest { .. })
    ));
    let snapshot = metrics.snapshot();
    assert_eq!(
        snapshot
            .resync
            .target_refresh
            .verified_replay_hash_mismatch
            .delivery_failed,
        1
    );
    assert_eq!(
        snapshot
            .resync
            .target_refresh
            .verified_replay_hash_mismatch
            .requested,
        1
    );
    assert_eq!(snapshot.resync.resync_requeued_after_exhaustion, 2);
    drop(sender);
    let report = run.await.unwrap();
    assert_eq!(report.replay_hash_target_refresh_delivery_failed, 1);
    assert_eq!(report.replay_hash_target_refresh_requested, 1);
}

#[tokio::test(start_paused = true)]
async fn t23f_different_assets_do_not_share_one_generation_latch() {
    let (books, mappings) = shared_books(1);
    let ambiguous = &mappings[0];
    let replay_hash = &mappings[1];
    let ambiguous_snapshot =
        prepare_stale_advertised_equal_cutoff(&books, &ambiguous.0, &ambiguous.1);
    let replay_snapshot =
        prepare_verified_replay_hash_mismatch(&books, &replay_hash.0, &replay_hash.1);
    let mut responses = BTreeMap::new();
    responses.insert(
        ambiguous.0.clone(),
        response_queue([RestBookPayload::from_snapshot(ambiguous_snapshot)]),
    );
    responses.insert(
        replay_hash.0.clone(),
        response_queue([RestBookPayload::from_snapshot(replay_snapshot)]),
    );
    let connection = connected_session();
    let (ws_commands, mut ws_command_receiver) = mpsc::channel(4);
    let metrics = MetricsRegistry::default();
    let worker = ResyncWorker::new(
        MockRestClient::new(responses),
        books.clone(),
        connection,
        MemoryRecorder::default(),
        worker_config(1, 1),
    )
    .unwrap()
    .with_target_refresh_sender(ws_commands)
    .with_metrics(metrics.handle());
    let (sender, receiver) = mpsc::unbounded_channel();
    sender
        .send(request(&books, &ambiguous.0, &ambiguous.1))
        .unwrap();
    sender
        .send(request(&books, &replay_hash.0, &replay_hash.1))
        .unwrap();
    let run = tokio::spawn(worker.run(receiver));

    while metrics.snapshot().resync.resync_requeued_after_exhaustion < 2 {
        tokio::time::advance(Duration::from_millis(10)).await;
    }

    let first = ws_command_receiver
        .try_recv()
        .expect("first target refresh");
    let second = ws_command_receiver
        .try_recv()
        .expect("second target refresh");
    assert_ne!(first.asset_id, second.asset_id);
    assert!(ws_command_receiver.try_recv().is_err());
    let snapshot = metrics.snapshot();
    assert_eq!(
        snapshot
            .resync
            .target_refresh
            .ambiguous_resync_cutoff
            .requested,
        1
    );
    assert_eq!(
        snapshot
            .resync
            .target_refresh
            .verified_replay_hash_mismatch
            .requested,
        1
    );
    drop(sender);
    let report = run.await.unwrap();
    assert_eq!(report.ambiguous_target_refresh_requested, 1);
    assert_eq!(report.replay_hash_target_refresh_requested, 1);
}

#[tokio::test(start_paused = true)]
async fn t23f_replay_hash_round_crossing_generations_is_not_eligible() {
    let (books, mappings) = shared_books(1);
    let (asset_id, market) = &mappings[0];
    let cutoff = prepare_verified_replay_hash_mismatch(&books, asset_id, market);
    let mut responses = BTreeMap::new();
    responses.insert(
        asset_id.clone(),
        response_queue([
            RestBookPayload::from_snapshot(cutoff.clone()),
            RestBookPayload::from_snapshot(cutoff),
        ]),
    );
    let client = MockRestClient::new(responses);
    let observer = client.clone();
    let connection = connected_session();
    let (ws_commands, mut ws_command_receiver) = mpsc::channel(4);
    let metrics = MetricsRegistry::default();
    let worker = ResyncWorker::new(
        client,
        books.clone(),
        connection.clone(),
        MemoryRecorder::default(),
        worker_config(1, 2),
    )
    .unwrap()
    .with_target_refresh_sender(ws_commands)
    .with_metrics(metrics.handle());
    let (sender, receiver) = mpsc::unbounded_channel();
    sender.send(request(&books, asset_id, market)).unwrap();
    let run = tokio::spawn(worker.run(receiver));

    while metrics.snapshot().resync.verification_failures < 1 {
        tokio::task::yield_now().await;
    }
    connection.on_disconnected();
    connection.on_connected();
    connection.on_subscribe_success();
    drop(sender);
    tokio::time::advance(Duration::from_millis(100)).await;
    let report = run.await.unwrap();

    assert_eq!(observer.call_count(), 1);
    assert!(ws_command_receiver.try_recv().is_err());
    assert_eq!(
        metrics
            .snapshot()
            .resync
            .target_refresh
            .verified_replay_hash_mismatch
            .requested,
        0
    );
    assert_eq!(report.replay_hash_target_refresh_requested, 0);
}

#[tokio::test]
async fn queued_and_inflight_assets_are_deduplicated_under_the_concurrency_cap() {
    let (books, mappings) = shared_books(2);
    let responses = mappings
        .iter()
        .map(|(asset_id, market)| {
            (
                asset_id.clone(),
                response_queue([RestBookPayload::from_snapshot(signed_snapshot(
                    market, asset_id, "100", "0.4",
                ))]),
            )
        })
        .collect::<BTreeMap<_, _>>();
    let gate = Arc::new(Semaphore::new(0));
    let client = MockRestClient::new(responses).with_gate(Arc::clone(&gate));
    let observer = client.clone();
    let max_active = Arc::clone(&client.max_active);
    let worker = ResyncWorker::new_assuming_connected(
        client,
        books.clone(),
        MemoryRecorder::default(),
        worker_config(2, 1),
    )
    .expect("worker config must be valid");
    let (sender, receiver) = mpsc::unbounded_channel();
    for (asset_id, market) in &mappings {
        sender.send(request(&books, asset_id, market)).unwrap();
        sender.send(request(&books, asset_id, market)).unwrap();
    }
    drop(sender);
    let run = tokio::spawn(worker.run(receiver));

    while observer.active.load(Ordering::SeqCst) < 2 {
        tokio::task::yield_now().await;
    }
    gate.add_permits(mappings.len());
    let report = run.await.expect("worker task must not panic");

    assert_eq!(observer.call_count(), mappings.len());
    assert_eq!(
        report.requests_deduplicated,
        u64::try_from(mappings.len()).unwrap()
    );
    assert_eq!(max_active.load(Ordering::SeqCst), 2);
    assert_eq!(report.outcomes.len(), mappings.len());
    assert!(report
        .outcomes
        .iter()
        .all(|outcome| matches!(outcome, ResyncAssetOutcome::Synced { .. })));
}

#[tokio::test]
async fn active_newer_version_stops_old_round_before_retry_and_uses_current_request() {
    let (books, mappings) = shared_books(1);
    let (asset_id, market) = &mappings[0];
    let mut responses = BTreeMap::new();
    responses.insert(
        asset_id.clone(),
        response_queue([
            RestBookPayload::from_snapshot(signed_snapshot(market, asset_id, "100", "0.3")),
            RestBookPayload::from_snapshot(signed_snapshot(market, asset_id, "300", "0.5")),
        ]),
    );
    let gate = Arc::new(Semaphore::new(0));
    let client = MockRestClient::new(responses).with_gate(Arc::clone(&gate));
    let observer = client.clone();
    let worker = ResyncWorker::new_assuming_connected(
        client,
        books.clone(),
        MemoryRecorder::default(),
        worker_config(1, 3),
    )
    .unwrap();
    let (sender, receiver) = mpsc::unbounded_channel();
    sender.send(request(&books, asset_id, market)).unwrap();
    let run = tokio::spawn(worker.run(receiver));

    while observer.active.load(Ordering::SeqCst) == 0 {
        tokio::task::yield_now().await;
    }
    buffer_recovery_revision(&books, asset_id, market, "250");
    let mut newer = request(&books, asset_id, market);
    newer.trigger = ResyncTrigger::IntegrityFault(DirtyReason::HashMismatch {
        expected: "new-episode-expected".to_owned(),
        actual: "new-episode-actual".to_owned(),
    });
    sender.send(newer).unwrap();
    drop(sender);
    gate.add_permits(2);

    let report = run.await.unwrap();
    assert_eq!(observer.call_count(), 2);
    assert_eq!(report.requests_coalesced_newer, 1);
    assert_eq!(report.rounds_superseded, 1);
    assert_eq!(report.outcomes.len(), 1);
    assert!(matches!(
        report.outcomes.as_slice(),
        [ResyncAssetOutcome::Synced { attempts: 1, .. }]
    ));
}

#[tokio::test]
async fn transport_failure_adopts_buffered_same_incarnation_revision_before_retry() {
    let (books, mappings) = shared_books(1);
    let (asset_id, market) = &mappings[0];
    let mut responses = BTreeMap::new();
    responses.insert(
        asset_id.clone(),
        response_queue([
            Err(RestClientError::Transport("first-attempt".to_owned())),
            RestBookPayload::from_snapshot(signed_snapshot(market, asset_id, "300", "0.5")),
        ]),
    );
    let gate = Arc::new(Semaphore::new(0));
    let client = MockRestClient::new(responses).with_gate(Arc::clone(&gate));
    let observer = client.clone();
    let worker = ResyncWorker::new_assuming_connected(
        client,
        books.clone(),
        MemoryRecorder::default(),
        worker_config(1, 2),
    )
    .unwrap();
    let (sender, receiver) = mpsc::unbounded_channel();
    sender.send(request(&books, asset_id, market)).unwrap();
    drop(sender);
    let run = tokio::spawn(worker.run(receiver));

    while observer.active.load(Ordering::SeqCst) == 0 {
        tokio::task::yield_now().await;
    }
    buffer_recovery_revision(&books, asset_id, market, "250");
    gate.add_permits(2);

    let report = run.await.unwrap();
    assert_eq!(observer.call_count(), 2);
    assert!(matches!(
        report.outcomes.as_slice(),
        [ResyncAssetOutcome::Synced { attempts: 2, .. }]
    ));
    assert!(books.read().get(asset_id).unwrap().sync_state().is_synced());
}

#[tokio::test]
async fn queued_request_survives_same_incarnation_buffer_revision() {
    let (books, mappings) = shared_books(1);
    let (asset_id, market) = &mappings[0];
    let request_before_buffer = request(&books, asset_id, market);
    buffer_recovery_revision(&books, asset_id, market, "250");
    let mut responses = BTreeMap::new();
    responses.insert(
        asset_id.clone(),
        response_queue([RestBookPayload::from_snapshot(signed_snapshot(
            market, asset_id, "300", "0.5",
        ))]),
    );
    let client = MockRestClient::new(responses);
    let observer = client.clone();
    let worker = ResyncWorker::new_assuming_connected(
        client,
        books.clone(),
        MemoryRecorder::default(),
        worker_config(1, 1),
    )
    .unwrap();
    let (sender, receiver) = mpsc::unbounded_channel();
    sender.send(request_before_buffer).unwrap();
    drop(sender);

    let report = worker.run(receiver).await;

    assert_eq!(report.requests_stale, 0);
    assert_eq!(observer.call_count(), 1);
    assert!(matches!(
        report.outcomes.as_slice(),
        [ResyncAssetOutcome::Synced { attempts: 1, .. }]
    ));
    assert!(books.read().get(asset_id).unwrap().sync_state().is_synced());
}

#[tokio::test(start_paused = true)]
async fn newer_version_wakes_delayed_five_ten_and_three_hundred_seconds_then_drains_on_close() {
    let delays = [5_u64, 10, 20, 40, 80, 160, 300];
    for target_rounds in [1_usize, 2, 7] {
        let (books, mappings) = shared_books(1);
        let (asset_id, market) = &mappings[0];
        let old_request = request(&books, asset_id, market);
        let mut queue = (0..target_rounds)
            .map(|round| Err(RestClientError::Transport(format!("round-{round}"))))
            .collect::<Vec<_>>();
        queue.push(RestBookPayload::from_snapshot(signed_snapshot(
            market, asset_id, "1000", "0.5",
        )));
        let mut responses = BTreeMap::new();
        responses.insert(asset_id.clone(), response_queue(queue));
        let client = MockRestClient::new(responses);
        let observer = client.clone();
        let metrics = MetricsRegistry::default();
        let worker = ResyncWorker::new_assuming_connected(
            client,
            books.clone(),
            MemoryRecorder::default(),
            worker_config(1, 1),
        )
        .unwrap()
        .with_metrics(metrics.handle());
        let (sender, receiver) = mpsc::unbounded_channel();
        sender.send(old_request.clone()).unwrap();
        let run = tokio::spawn(worker.run(receiver));

        for completed_rounds in 1..=target_rounds {
            while metrics.snapshot().resync.resync_requeued_after_exhaustion
                < completed_rounds as u64
            {
                tokio::task::yield_now().await;
            }
            if completed_rounds < target_rounds {
                tokio::time::advance(Duration::from_secs(delays[completed_rounds - 1])).await;
                while observer.call_count() < completed_rounds + 1 {
                    tokio::task::yield_now().await;
                }
            }
        }

        let before_wake = Instant::now();
        buffer_recovery_revision(
            &books,
            asset_id,
            market,
            &format!("{}", target_rounds + 100),
        );
        let mut newer = request(&books, asset_id, market);
        newer.trigger =
            ResyncTrigger::UnknownEvent(format!("delayed-{}s", delays[target_rounds - 1]));
        sender.send(newer).unwrap();
        sender.send(old_request).unwrap();
        drop(sender);

        let report = run.await.unwrap();
        assert_eq!(observer.call_count(), target_rounds + 1);
        assert!(
            observer
                .call_times()
                .last()
                .unwrap()
                .duration_since(before_wake)
                < Duration::from_secs(1)
        );
        assert_eq!(report.requests_coalesced_newer, 1);
        assert_eq!(report.requests_stale, 1);
        assert!(books.read().get(asset_id).unwrap().sync_state().is_synced());
    }
}

#[tokio::test(start_paused = true)]
async fn exact_duplicate_preserves_five_then_ten_second_exhaustion_cadence() {
    let (books, mappings) = shared_books(1);
    let (asset_id, market) = &mappings[0];
    let mut responses = BTreeMap::new();
    responses.insert(
        asset_id.clone(),
        response_queue([
            Err(RestClientError::Transport("first".to_owned())),
            Err(RestClientError::Transport("second".to_owned())),
            RestBookPayload::from_snapshot(signed_snapshot(market, asset_id, "100", "0.5")),
        ]),
    );
    let client = MockRestClient::new(responses);
    let observer = client.clone();
    let metrics = MetricsRegistry::default();
    let worker = ResyncWorker::new_assuming_connected(
        client,
        books.clone(),
        MemoryRecorder::default(),
        worker_config(1, 1),
    )
    .unwrap()
    .with_metrics(metrics.handle());
    let (sender, receiver) = mpsc::unbounded_channel();
    sender.send(request(&books, asset_id, market)).unwrap();
    let run = tokio::spawn(worker.run(receiver));

    while metrics.snapshot().resync.resync_requeued_after_exhaustion < 1 {
        tokio::task::yield_now().await;
    }
    let duplicate = request(&books, asset_id, market);
    sender.send(duplicate).unwrap();
    tokio::time::advance(Duration::from_millis(4_999)).await;
    assert_eq!(observer.call_count(), 1);
    tokio::time::advance(Duration::from_millis(1)).await;
    while metrics.snapshot().resync.resync_requeued_after_exhaustion < 2 {
        tokio::task::yield_now().await;
    }
    tokio::time::advance(Duration::from_millis(9_999)).await;
    assert_eq!(observer.call_count(), 2);
    tokio::time::advance(Duration::from_millis(1)).await;
    while !books.read().get(asset_id).unwrap().sync_state().is_synced() {
        tokio::task::yield_now().await;
    }
    drop(sender);
    let report = run.await.unwrap();

    assert_eq!(report.requests_deduplicated, 1);
    assert_eq!(report.requests_coalesced_newer, 0);
    let calls = observer.call_times();
    assert_eq!(calls.len(), 3);
    assert!(calls[1].duration_since(calls[0]) >= Duration::from_secs(5));
    assert!(calls[2].duration_since(calls[1]) >= Duration::from_secs(10));
}

#[tokio::test]
async fn retired_and_readded_asset_rejects_old_high_token_before_current_request() {
    let (books, mappings) = shared_books(1);
    let (asset_id, condition_id) = &mappings[0];
    let old_request = request(&books, asset_id, condition_id);
    let original = market(0);
    books
        .write()
        .apply_subscription_diff(&SubscriptionDiff {
            removed: vec![original.clone()],
            ..SubscriptionDiff::default()
        })
        .unwrap();
    books
        .write()
        .apply_subscription_diff(&SubscriptionDiff {
            added: vec![original],
            ..SubscriptionDiff::default()
        })
        .unwrap();
    let current_request = request(&books, asset_id, condition_id);
    assert_ne!(old_request.recovery_token, current_request.recovery_token);

    let mut responses = BTreeMap::new();
    responses.insert(
        asset_id.clone(),
        response_queue([RestBookPayload::from_snapshot(signed_snapshot(
            condition_id,
            asset_id,
            "100",
            "0.5",
        ))]),
    );
    let client = MockRestClient::new(responses);
    let observer = client.clone();
    let worker = ResyncWorker::new_assuming_connected(
        client,
        books.clone(),
        MemoryRecorder::default(),
        worker_config(1, 1),
    )
    .unwrap();
    let (sender, receiver) = mpsc::unbounded_channel();
    sender.send(old_request).unwrap();
    sender.send(current_request).unwrap();
    drop(sender);
    let report = worker.run(receiver).await;

    assert_eq!(report.requests_stale, 1);
    assert_eq!(observer.call_count(), 1);
    assert!(books.read().get(asset_id).unwrap().sync_state().is_synced());
}

#[tokio::test(start_paused = true)]
async fn global_rate_limiter_evenly_paces_request_starts() {
    let (books, mappings) = shared_books(2);
    let responses = mappings
        .iter()
        .map(|(asset_id, market)| {
            (
                asset_id.clone(),
                response_queue([RestBookPayload::from_snapshot(signed_snapshot(
                    market, asset_id, "100", "0.4",
                ))]),
            )
        })
        .collect::<BTreeMap<_, _>>();
    let client = MockRestClient::new(responses);
    let observer = client.clone();
    let config = ResyncWorkerConfig {
        rate_limit: RestRateLimit {
            requests: 2,
            period: Duration::from_millis(100),
        },
        ..worker_config(4, 1)
    };
    let worker = ResyncWorker::new_assuming_connected(
        client,
        books.clone(),
        MemoryRecorder::default(),
        config,
    )
    .expect("worker config must be valid");
    let (sender, receiver) = mpsc::unbounded_channel();
    for (asset_id, market) in &mappings {
        sender.send(request(&books, asset_id, market)).unwrap();
    }
    drop(sender);

    let report = worker.run(receiver).await;

    assert_eq!(report.rest_attempts, 4);
    let mut starts = observer.call_times();
    starts.sort_unstable();
    assert!(starts
        .windows(2)
        .all(|pair| pair[1].duration_since(pair[0]) >= Duration::from_millis(50)));
}

#[tokio::test]
async fn ws_increment_during_inflight_resync_is_buffered_and_replayed() {
    let (books, mappings) = shared_books(1);
    let (asset_id, market) = &mappings[0];
    let initial = signed_snapshot(market, asset_id, "100", "0.3");
    {
        let mut books_guard = books.write();
        let book = books_guard
            .get_mut(asset_id)
            .expect("book must remain mapped");
        assert_eq!(book.begin_resync(""), Ok(()));
        assert!(matches!(
            book.complete_resync(&initial),
            Ok(ApplyOutcome::Applied { verified: true, .. })
        ));
        book.mark_dirty(DirtyReason::Disconnected);
    }
    let mut states = vec![SyncStateKind::Dirty];
    let recovery = signed_snapshot(market, asset_id, "200", "0.4");
    let mut recovered_after_delta = recovery.clone();
    recovered_after_delta.timestamp = "250".to_owned();
    recovered_after_delta.bids = vec![level("0.45", "999"), level("0.4", "100")];
    recovered_after_delta.hash = generate_orderbook_summary_hash(&recovered_after_delta)
        .expect("post-delta snapshot must hash");
    let mut responses = BTreeMap::new();
    responses.insert(
        asset_id.clone(),
        response_queue([
            RestBookPayload::from_snapshot(recovery.clone()),
            RestBookPayload::from_snapshot(recovery.clone()),
        ]),
    );
    let gate = Arc::new(Semaphore::new(0));
    let client = MockRestClient::new(responses).with_gate(Arc::clone(&gate));
    let observer = client.clone();
    let recorder = MemoryRecorder::default();
    let worker =
        ResyncWorker::new_assuming_connected(client, books.clone(), recorder, worker_config(1, 1))
            .expect("worker config must be valid");
    let (sender, receiver) = mpsc::unbounded_channel();
    sender.send(request(&books, asset_id, market)).unwrap();
    let run = tokio::spawn(worker.run(receiver));

    tokio::time::timeout(Duration::from_secs(1), async {
        while observer.active.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("mock REST call must begin");
    states.push(
        books
            .read()
            .get(asset_id)
            .expect("book must remain mapped")
            .sync_state()
            .kind(),
    );

    let mut protocol = MarketWsProtocol::new_shared(
        books.clone(),
        BackoffPolicy::default(),
        Duration::from_secs(30),
    );
    let increment = MarketEvent::PriceChange(PriceChangeEvent {
        market: market.clone(),
        price_changes: vec![PriceChange {
            asset_id: asset_id.clone(),
            price: price("0.45"),
            size: size("999"),
            side: Side::Buy,
            hash: Some(recovered_after_delta.hash.clone()),
            best_bid: Some(price("0.45")),
            best_ask: Some(price("0.7")),
        }],
        timestamp: "250".to_owned(),
    });
    let disposition =
        protocol.handle_json_value(serde_json::to_value(increment).expect("event must serialize"));
    assert!(matches!(
        disposition.dispositions.as_slice(),
        [EventDisposition::PriceChange {
            outcome: ApplyOutcome::Rejected {
                reason: ApplyRejection::NotSynced {
                    current: SyncStateKind::Resyncing
                }
            },
            ..
        }]
    ));
    assert_eq!(
        books
            .read()
            .get(asset_id)
            .expect("book must remain mapped")
            .resync_buffered_delta_count(),
        1
    );

    drop(sender);
    gate.add_permits(2);
    let report = run.await.expect("worker task must not panic");
    assert_eq!(report.rounds_superseded, 1);
    assert_eq!(report.rest_attempts, 2);
    assert!(matches!(
        report.outcomes.as_slice(),
        [ResyncAssetOutcome::Synced { attempts: 1, .. }]
    ));
    let books_guard = books.read();
    let book = books_guard.get(asset_id).expect("book must remain mapped");
    states.push(book.sync_state().kind());
    assert_eq!(
        states,
        vec![
            SyncStateKind::Dirty,
            SyncStateKind::Resyncing,
            SyncStateKind::Synced
        ]
    );
    assert_eq!(book.best_bid(), Some(level("0.45", "999")));
    assert_eq!(book.calculate_hash().unwrap(), recovered_after_delta.hash);
    assert_eq!(book.resync_buffered_delta_count(), 0);
}

#[tokio::test]
async fn ws_snapshot_and_verified_delta_supersede_inflight_rest_response() {
    let (books, mappings) = shared_books(1);
    let (asset_id, market) = &mappings[0];
    let initial = signed_snapshot(market, asset_id, "100", "0.3");
    {
        let mut books_guard = books.write();
        let book = books_guard.get_mut(asset_id).unwrap();
        book.begin_resync("").unwrap();
        assert!(matches!(
            book.complete_resync(&initial),
            Ok(ApplyOutcome::Applied { verified: true, .. })
        ));
        book.mark_dirty(DirtyReason::Disconnected);
    }

    let late_rest = signed_snapshot(market, asset_id, "150", "0.35");
    let mut responses = BTreeMap::new();
    responses.insert(
        asset_id.clone(),
        response_queue([RestBookPayload::from_snapshot(late_rest)]),
    );
    let gate = Arc::new(Semaphore::new(0));
    let client = MockRestClient::new(responses).with_gate(Arc::clone(&gate));
    let observer = client.clone();
    let worker = ResyncWorker::new_assuming_connected(
        client,
        books.clone(),
        MemoryRecorder::default(),
        worker_config(1, 1),
    )
    .unwrap();
    let (sender, receiver) = mpsc::unbounded_channel();
    sender.send(request(&books, asset_id, market)).unwrap();
    drop(sender);
    let run = tokio::spawn(worker.run(receiver));

    while observer.active.load(Ordering::SeqCst) == 0 {
        tokio::task::yield_now().await;
    }
    assert_eq!(
        books.read().get(asset_id).unwrap().sync_state().kind(),
        SyncStateKind::Resyncing
    );

    let ws_base = signed_snapshot(market, asset_id, "200", "0.4");
    let mut final_state = ws_base.clone();
    final_state.timestamp = "250".to_owned();
    final_state.bids = vec![level("0.45", "999"), level("0.4", "100")];
    final_state.hash = generate_orderbook_summary_hash(&final_state).unwrap();
    let delta = MarketEvent::PriceChange(PriceChangeEvent {
        market: market.clone(),
        price_changes: vec![PriceChange {
            asset_id: asset_id.clone(),
            price: price("0.45"),
            size: size("999"),
            side: Side::Buy,
            hash: Some(final_state.hash.clone()),
            best_bid: Some(price("0.45")),
            best_ask: Some(price("0.7")),
        }],
        timestamp: "250".to_owned(),
    });
    let mut protocol = MarketWsProtocol::new_shared(
        books.clone(),
        BackoffPolicy::default(),
        Duration::from_secs(30),
    );
    let snapshot_disposition =
        protocol.handle_json_value(serde_json::to_value(websocket_snapshot(&ws_base)).unwrap());
    assert!(matches!(
        snapshot_disposition.dispositions.as_slice(),
        [EventDisposition::Book {
            outcome: ApplyOutcome::Applied { verified: true, .. },
            ..
        }]
    ));
    let delta_disposition =
        protocol.handle_json_value(serde_json::to_value(delta).expect("delta must serialize"));
    assert!(matches!(
        delta_disposition.dispositions.as_slice(),
        [EventDisposition::PriceChange {
            outcome: ApplyOutcome::Applied { verified: true, .. },
            ..
        }]
    ));

    gate.add_permits(1);
    let report = run.await.unwrap();

    assert_eq!(report.rest_attempts, 1);
    assert_eq!(report.verification_failures, 0);
    assert_eq!(
        report.outcomes,
        vec![ResyncAssetOutcome::AlreadySynced {
            asset_id: asset_id.clone()
        }]
    );
    let books_guard = books.read();
    let book = books_guard.get(asset_id).unwrap();
    assert_eq!(book.sync_state().kind(), SyncStateKind::Synced);
    assert_eq!(book.timestamp(), Some("250"));
    assert_eq!(book.best_bid(), Some(level("0.45", "999")));
    assert_eq!(book.calculate_hash().unwrap(), final_state.hash);
    assert!(matches!(
        book.sync_state(),
        SyncState::Synced { last_verified_hash } if last_verified_hash == &final_state.hash
    ));
}

#[tokio::test]
async fn ws_recovery_makes_inflight_rest_error_obsolete_without_exhaustion() {
    let (books, mappings) = shared_books(1);
    let (asset_id, market) = &mappings[0];
    let initial = signed_snapshot(market, asset_id, "100", "0.3");
    {
        let mut books_guard = books.write();
        let book = books_guard.get_mut(asset_id).unwrap();
        book.begin_resync("").unwrap();
        assert!(matches!(
            book.complete_resync(&initial),
            Ok(ApplyOutcome::Applied { verified: true, .. })
        ));
        book.mark_dirty(DirtyReason::Disconnected);
    }

    let mut responses = BTreeMap::new();
    responses.insert(
        asset_id.clone(),
        response_queue([Err(RestClientError::HttpStatus(503))]),
    );
    let gate = Arc::new(Semaphore::new(0));
    let client = MockRestClient::new(responses).with_gate(Arc::clone(&gate));
    let observer = client.clone();
    let worker = ResyncWorker::new_assuming_connected(
        client,
        books.clone(),
        MemoryRecorder::default(),
        worker_config(1, 1),
    )
    .unwrap();
    let (sender, receiver) = mpsc::unbounded_channel();
    sender.send(request(&books, asset_id, market)).unwrap();
    drop(sender);
    let run = tokio::spawn(worker.run(receiver));

    tokio::time::timeout(Duration::from_secs(1), async {
        while observer.active.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("REST call must reach the gate");

    let ws_base = signed_snapshot(market, asset_id, "200", "0.4");
    let mut protocol = MarketWsProtocol::new_shared(
        books.clone(),
        BackoffPolicy::default(),
        Duration::from_secs(30),
    );
    let disposition =
        protocol.handle_json_value(serde_json::to_value(websocket_snapshot(&ws_base)).unwrap());
    assert!(matches!(
        disposition.dispositions.as_slice(),
        [EventDisposition::Book {
            outcome: ApplyOutcome::Applied { verified: true, .. },
            ..
        }]
    ));

    gate.add_permits(1);
    let report = run.await.unwrap();

    assert_eq!(report.rest_attempts, 1);
    assert_eq!(report.rest_failures, 1);
    assert_eq!(report.verification_failures, 0);
    assert_eq!(report.resync_requeued_after_exhaustion, 0);
    assert_eq!(
        report.outcomes,
        vec![ResyncAssetOutcome::AlreadySynced {
            asset_id: asset_id.clone()
        }]
    );
    let books_guard = books.read();
    let book = books_guard.get(asset_id).unwrap();
    assert!(book.sync_state().is_synced());
    assert_eq!(book.calculate_hash().unwrap(), ws_base.hash);
}

#[tokio::test]
async fn pending_ws_batch_supersedes_inflight_rest_without_being_dirtied() {
    let (books, mappings) = shared_books(1);
    let (asset_id, market) = &mappings[0];
    let initial = signed_snapshot(market, asset_id, "100", "0.3");
    {
        let mut books_guard = books.write();
        let book = books_guard.get_mut(asset_id).unwrap();
        book.begin_resync("").unwrap();
        assert!(matches!(
            book.complete_resync(&initial),
            Ok(ApplyOutcome::Applied { verified: true, .. })
        ));
        book.mark_dirty(DirtyReason::Disconnected);
    }

    let late_rest = signed_snapshot(market, asset_id, "150", "0.35");
    let mut responses = BTreeMap::new();
    responses.insert(
        asset_id.clone(),
        response_queue([RestBookPayload::from_snapshot(late_rest)]),
    );
    let gate = Arc::new(Semaphore::new(0));
    let client = MockRestClient::new(responses).with_gate(Arc::clone(&gate));
    let observer = client.clone();
    let worker = ResyncWorker::new_assuming_connected(
        client,
        books.clone(),
        MemoryRecorder::default(),
        worker_config(1, 1),
    )
    .unwrap();
    let (sender, receiver) = mpsc::unbounded_channel();
    sender.send(request(&books, asset_id, market)).unwrap();
    drop(sender);
    let run = tokio::spawn(worker.run(receiver));

    while observer.active.load(Ordering::SeqCst) == 0 {
        tokio::task::yield_now().await;
    }
    let ws_base = signed_snapshot(market, asset_id, "200", "0.4");
    let mut final_state = ws_base.clone();
    final_state.timestamp = "250".to_owned();
    final_state.bids = vec![
        level("0.45", "999"),
        level("0.44", "888"),
        level("0.4", "100"),
    ];
    final_state.hash = generate_orderbook_summary_hash(&final_state).unwrap();
    let frame = |price_value: &str, size_value: &str| {
        MarketEvent::PriceChange(PriceChangeEvent {
            market: market.clone(),
            price_changes: vec![PriceChange {
                asset_id: asset_id.clone(),
                price: price(price_value),
                size: size(size_value),
                side: Side::Buy,
                hash: Some(final_state.hash.clone()),
                best_bid: Some(price("0.45")),
                best_ask: Some(price("0.7")),
            }],
            timestamp: "250".to_owned(),
        })
    };
    let mut protocol = MarketWsProtocol::new_shared(
        books.clone(),
        BackoffPolicy::default(),
        Duration::from_secs(30),
    );
    let _ = protocol.handle_json_value(serde_json::to_value(websocket_snapshot(&ws_base)).unwrap());
    let _ = protocol.handle_json_value(serde_json::to_value(frame("0.45", "999")).unwrap());
    assert_eq!(
        books.read().get(asset_id).unwrap().sync_state().kind(),
        SyncStateKind::Pending
    );

    gate.add_permits(1);
    let report = run.await.unwrap();
    assert_eq!(report.verification_failures, 0);
    assert!(matches!(
        report.outcomes.as_slice(),
        [ResyncAssetOutcome::PendingHandoff { attempts: 1, .. }]
    ));
    {
        let books_guard = books.read();
        let book = books_guard.get(asset_id).unwrap();
        assert_eq!(book.sync_state().kind(), SyncStateKind::Pending);
        assert_eq!(book.best_bid(), Some(level("0.45", "999")));
        assert!(!book.bids().contains_key(&price("0.44")));
        assert_eq!(book.counters().hash_verifications_failed, 0);
    }

    let _ = protocol.handle_json_value(serde_json::to_value(frame("0.44", "888")).unwrap());
    assert_eq!(protocol.finalize_quiet_batches(Duration::ZERO), 1);
    let books_guard = books.read();
    let book = books_guard.get(asset_id).unwrap();
    assert!(book.sync_state().is_synced());
    assert_eq!(book.calculate_hash().unwrap(), final_state.hash);
}

#[tokio::test(start_paused = true)]
async fn pending_ws_batch_makes_inflight_mapping_failure_obsolete() {
    let (books, mappings) = shared_books(1);
    let (asset_id, market) = &mappings[0];
    let initial = signed_snapshot(market, asset_id, "100", "0.3");
    {
        let mut books_guard = books.write();
        let book = books_guard.get_mut(asset_id).unwrap();
        book.begin_resync("").unwrap();
        assert!(matches!(
            book.complete_resync(&initial),
            Ok(ApplyOutcome::Applied { verified: true, .. })
        ));
        book.mark_dirty(DirtyReason::Disconnected);
    }

    let mismapped = signed_snapshot("wrong-market", "wrong-asset", "150", "0.35");
    let mut responses = BTreeMap::new();
    responses.insert(
        asset_id.clone(),
        response_queue([RestBookPayload::from_snapshot(mismapped)]),
    );
    let gate = Arc::new(Semaphore::new(0));
    let client = MockRestClient::new(responses).with_gate(Arc::clone(&gate));
    let observer = client.clone();
    let worker = ResyncWorker::new_assuming_connected(
        client,
        books.clone(),
        MemoryRecorder::default(),
        worker_config(1, 1),
    )
    .unwrap();
    let (sender, receiver) = mpsc::unbounded_channel();
    sender.send(request(&books, asset_id, market)).unwrap();
    drop(sender);
    let run = tokio::spawn(worker.run(receiver));

    while observer.active.load(Ordering::SeqCst) == 0 {
        tokio::task::yield_now().await;
    }
    let ws_base = signed_snapshot(market, asset_id, "200", "0.4");
    let mut final_state = ws_base.clone();
    final_state.timestamp = "250".to_owned();
    final_state.bids = vec![
        level("0.45", "999"),
        level("0.44", "888"),
        level("0.4", "100"),
    ];
    final_state.hash = generate_orderbook_summary_hash(&final_state).unwrap();
    let frame = |price_value: &str, size_value: &str| {
        MarketEvent::PriceChange(PriceChangeEvent {
            market: market.clone(),
            price_changes: vec![PriceChange {
                asset_id: asset_id.clone(),
                price: price(price_value),
                size: size(size_value),
                side: Side::Buy,
                hash: Some(final_state.hash.clone()),
                best_bid: Some(price("0.45")),
                best_ask: Some(price("0.7")),
            }],
            timestamp: "250".to_owned(),
        })
    };
    let mut protocol = MarketWsProtocol::new_shared(
        books.clone(),
        BackoffPolicy::default(),
        Duration::from_secs(30),
    );
    let _ = protocol.handle_json_value(serde_json::to_value(websocket_snapshot(&ws_base)).unwrap());
    let _ = protocol.handle_json_value(serde_json::to_value(frame("0.45", "999")).unwrap());
    assert_eq!(
        books.read().get(asset_id).unwrap().sync_state().kind(),
        SyncStateKind::Pending
    );

    gate.add_permits(1);
    let report = run.await.unwrap();

    assert_eq!(report.rest_attempts, 1);
    assert_eq!(report.rest_failures, 1);
    assert_eq!(report.verification_failures, 0);
    assert_eq!(report.resync_requeued_after_exhaustion, 0);
    assert!(matches!(
        report.outcomes.as_slice(),
        [ResyncAssetOutcome::PendingHandoff { attempts: 1, .. }]
    ));
    {
        let books_guard = books.read();
        let book = books_guard.get(asset_id).unwrap();
        assert_eq!(book.sync_state().kind(), SyncStateKind::Pending);
        assert_eq!(book.best_bid(), Some(level("0.45", "999")));
        assert!(!book.bids().contains_key(&price("0.44")));
    }

    let _ = protocol.handle_json_value(serde_json::to_value(frame("0.44", "888")).unwrap());
    assert_eq!(protocol.finalize_quiet_batches(Duration::ZERO), 1);
    let books_guard = books.read();
    let book = books_guard.get(asset_id).unwrap();
    assert!(book.sync_state().is_synced());
    assert_eq!(book.calculate_hash().unwrap(), final_state.hash);
}

#[tokio::test]
async fn disconnected_connection_gate_never_starts_rest_or_restores_synced() {
    let (books, mappings) = shared_books(1);
    let (asset_id, market) = &mappings[0];
    let mut responses = BTreeMap::new();
    responses.insert(
        asset_id.clone(),
        response_queue([RestBookPayload::from_snapshot(signed_snapshot(
            market, asset_id, "100", "0.4",
        ))]),
    );
    let client = MockRestClient::new(responses);
    let observer = client.clone();
    let worker = ResyncWorker::new(
        client,
        books.clone(),
        SharedConnectionState::new(),
        MemoryRecorder::default(),
        worker_config(1, 1),
    )
    .unwrap();
    let (sender, receiver) = mpsc::unbounded_channel();
    sender.send(request(&books, asset_id, market)).unwrap();
    drop(sender);

    let report = worker.run(receiver).await;

    assert_eq!(observer.call_count(), 0);
    assert_eq!(report.requests_stale, 1);
    assert!(report.outcomes.is_empty());
    assert_ne!(
        books.read().get(asset_id).unwrap().sync_state().kind(),
        SyncStateKind::Synced
    );
}

#[tokio::test]
async fn stale_generation_request_is_terminal_and_worker_drains_without_spinning() {
    let (books, mappings) = shared_books(1);
    let (asset_id, market) = &mappings[0];
    let mut responses = BTreeMap::new();
    responses.insert(
        asset_id.clone(),
        response_queue([RestBookPayload::from_snapshot(signed_snapshot(
            market, asset_id, "100", "0.4",
        ))]),
    );
    let client = MockRestClient::new(responses);
    let observer = client.clone();
    let connection = connected_session();
    let stale_request =
        request_for_generation(&books, asset_id, market, connection.snapshot().generation);
    connection.on_disconnected();
    connection.on_connected();
    connection.on_subscribe_success();

    let worker = ResyncWorker::new(
        client,
        books.clone(),
        connection,
        MemoryRecorder::default(),
        worker_config(1, 1),
    )
    .unwrap();
    let (sender, receiver) = mpsc::unbounded_channel();
    sender.send(stale_request).unwrap();
    drop(sender);

    let report = tokio::time::timeout(Duration::from_secs(1), worker.run(receiver))
        .await
        .expect("a stale terminal request must not requeue or spin");

    assert_eq!(observer.call_count(), 0);
    assert_eq!(report.requests_stale, 1);
    assert_eq!(report.resync_requeued_after_exhaustion, 0);
    assert!(report.outcomes.is_empty());
}

#[tokio::test]
async fn rest_response_from_an_old_connection_generation_is_never_installed() {
    let (books, mappings) = shared_books(1);
    let (asset_id, market) = &mappings[0];
    let mut responses = BTreeMap::new();
    responses.insert(
        asset_id.clone(),
        response_queue([RestBookPayload::from_snapshot(signed_snapshot(
            market, asset_id, "100", "0.4",
        ))]),
    );
    let gate = Arc::new(Semaphore::new(0));
    let client = MockRestClient::new(responses).with_gate(Arc::clone(&gate));
    let observer = client.clone();
    let connection = connected_session();
    let worker = ResyncWorker::new(
        client,
        books.clone(),
        connection.clone(),
        MemoryRecorder::default(),
        worker_config(1, 1),
    )
    .unwrap();
    let (sender, receiver) = mpsc::unbounded_channel();
    sender.send(request(&books, asset_id, market)).unwrap();
    drop(sender);
    let run = tokio::spawn(worker.run(receiver));

    while observer.active.load(Ordering::SeqCst) == 0 {
        tokio::task::yield_now().await;
    }
    connection.on_disconnected();
    connection.on_connected();
    connection.on_subscribe_success();
    gate.add_permits(1);
    let report = run.await.unwrap();

    assert_eq!(observer.call_count(), 1);
    assert!(matches!(
        report.outcomes.as_slice(),
        [ResyncAssetOutcome::StaleRequest { .. }]
    ));
    assert_eq!(report.resync_requeued_after_exhaustion, 0);
    assert_ne!(
        books.read().get(asset_id).unwrap().sync_state().kind(),
        SyncStateKind::Synced
    );
}

#[tokio::test]
async fn recovery_retries_on_the_new_generation_after_rejecting_old_response() {
    let (books, mappings) = shared_books(1);
    let (asset_id, market) = &mappings[0];
    let recovered = signed_snapshot(market, asset_id, "100", "0.4");
    let mut responses = BTreeMap::new();
    responses.insert(
        asset_id.clone(),
        response_queue([
            RestBookPayload::from_snapshot(recovered.clone()),
            RestBookPayload::from_snapshot(recovered.clone()),
        ]),
    );
    let gate = Arc::new(Semaphore::new(0));
    let client = MockRestClient::new(responses).with_gate(Arc::clone(&gate));
    let observer = client.clone();
    let connection = connected_session();
    let worker = ResyncWorker::new(
        client,
        books.clone(),
        connection.clone(),
        MemoryRecorder::default(),
        worker_config(1, 2),
    )
    .unwrap();
    let (sender, receiver) = mpsc::unbounded_channel();
    sender.send(request(&books, asset_id, market)).unwrap();
    let run = tokio::spawn(worker.run(receiver));

    tokio::time::timeout(Duration::from_secs(1), async {
        while observer.active.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("first REST attempt must start");
    connection.on_disconnected();
    connection.on_connected();
    connection.on_subscribe_success();
    sender
        .send(request_for_generation(
            &books,
            asset_id,
            market,
            connection.snapshot().generation,
        ))
        .unwrap();
    drop(sender);
    gate.add_permits(2);
    let report = run.await.unwrap();

    assert_eq!(observer.call_count(), 2);
    assert_eq!(report.requests_coalesced_newer, 1);
    assert_eq!(report.rounds_superseded, 1);
    assert!(matches!(
        report.outcomes.as_slice(),
        [ResyncAssetOutcome::Synced { attempts: 1, .. }]
    ));
    let guard = books.read();
    let book = guard.get(asset_id).unwrap();
    assert!(book.sync_state().is_synced());
    assert_eq!(book.calculate_hash().unwrap(), recovered.hash);
}

#[tokio::test(start_paused = true)]
async fn new_fault_supersedes_inflight_rest_and_retries_from_current_fence() {
    let (books, mappings) = shared_books(1);
    let (asset_id, market) = &mappings[0];
    let initial = signed_snapshot(market, asset_id, "100", "0.3");
    {
        let mut books_guard = books.write();
        let book = books_guard.get_mut(asset_id).unwrap();
        book.begin_resync("").unwrap();
        assert!(matches!(
            book.complete_resync(&initial),
            Ok(ApplyOutcome::Applied { verified: true, .. })
        ));
        book.mark_dirty(DirtyReason::Disconnected);
    }

    let late_rest = signed_snapshot(market, asset_id, "150", "0.35");
    let mut caught_up = initial.clone();
    caught_up.timestamp = "250".to_owned();
    caught_up.bids = vec![level("0.45", "999"), level("0.3", "100")];
    caught_up.hash = generate_orderbook_summary_hash(&caught_up).unwrap();
    let mut responses = BTreeMap::new();
    responses.insert(
        asset_id.clone(),
        response_queue([
            RestBookPayload::from_snapshot(late_rest),
            RestBookPayload::from_snapshot(caught_up.clone()),
        ]),
    );
    let gate = Arc::new(Semaphore::new(0));
    let client = MockRestClient::new(responses).with_gate(Arc::clone(&gate));
    let observer = client.clone();
    let worker = ResyncWorker::new_assuming_connected(
        client,
        books.clone(),
        MemoryRecorder::default(),
        worker_config(1, 2),
    )
    .unwrap();
    let (sender, receiver) = mpsc::unbounded_channel();
    sender.send(request(&books, asset_id, market)).unwrap();
    drop(sender);
    let run = tokio::spawn(worker.run(receiver));

    while observer.active.load(Ordering::SeqCst) == 0 {
        tokio::task::yield_now().await;
    }
    {
        let mut books_guard = books.write();
        let book = books_guard.get_mut(asset_id).unwrap();
        book.mark_dirty(DirtyReason::Disconnected);
        let buffered = PriceChangeEvent {
            market: market.clone(),
            price_changes: vec![PriceChange {
                asset_id: asset_id.clone(),
                price: price("0.45"),
                size: size("999"),
                side: Side::Buy,
                hash: Some(caught_up.hash.clone()),
                best_bid: Some(price("0.45")),
                best_ask: Some(price("0.7")),
            }],
            timestamp: "250".to_owned(),
        };
        assert!(matches!(
            book.apply_price_change_checked(&buffered),
            ApplyOutcome::Rejected {
                reason: ApplyRejection::NotSynced {
                    current: SyncStateKind::Dirty
                }
            }
        ));
    }

    gate.add_permits(1);
    while observer.active.load(Ordering::SeqCst) != 0 {
        tokio::task::yield_now().await;
    }
    {
        let books_guard = books.read();
        let book = books_guard.get(asset_id).unwrap();
        assert!(matches!(
            book.sync_state(),
            SyncState::Dirty {
                reason: DirtyReason::Disconnected,
                ..
            }
        ));
        assert_eq!(book.resync_buffered_delta_count(), 1);
        assert_eq!(book.resync_observed_watermark(), Some("250"));
    }

    tokio::time::advance(Duration::from_millis(500)).await;
    while observer.call_count() < 2 {
        tokio::task::yield_now().await;
    }
    gate.add_permits(1);
    let report = run.await.unwrap();

    assert_eq!(report.rest_attempts, 2);
    assert_eq!(report.verification_failures, 0);
    assert!(matches!(
        report.outcomes.as_slice(),
        [ResyncAssetOutcome::Synced { attempts: 2, .. }]
    ));
    let books_guard = books.read();
    let book = books_guard.get(asset_id).unwrap();
    assert!(book.sync_state().is_synced());
    assert_eq!(book.calculate_hash().unwrap(), caught_up.hash);
    assert_eq!(book.resync_buffered_delta_count(), 0);
}

#[tokio::test]
async fn incomplete_replay_batch_hands_off_pending_without_false_mismatch() {
    let (books, mappings) = shared_books(1);
    let (asset_id, market) = &mappings[0];
    let initial = signed_snapshot(market, asset_id, "100", "0.3");
    {
        let mut books_guard = books.write();
        let book = books_guard
            .get_mut(asset_id)
            .expect("book must remain mapped");
        book.begin_resync("").unwrap();
        assert!(matches!(
            book.complete_resync(&initial),
            Ok(ApplyOutcome::Applied { verified: true, .. })
        ));
        book.mark_dirty(DirtyReason::Disconnected);
    }

    let recovery = signed_snapshot(market, asset_id, "200", "0.4");
    let mut final_state = recovery.clone();
    final_state.timestamp = "250".to_owned();
    final_state.bids = vec![
        level("0.45", "999"),
        level("0.44", "888"),
        level("0.4", "100"),
    ];
    final_state.hash = generate_orderbook_summary_hash(&final_state).unwrap();
    let frame = |price_value: &str, size_value: &str| {
        MarketEvent::PriceChange(PriceChangeEvent {
            market: market.clone(),
            price_changes: vec![PriceChange {
                asset_id: asset_id.clone(),
                price: price(price_value),
                size: size(size_value),
                side: Side::Buy,
                hash: Some(final_state.hash.clone()),
                best_bid: Some(price("0.45")),
                best_ask: Some(price("0.7")),
            }],
            timestamp: "250".to_owned(),
        })
    };

    let mut responses = BTreeMap::new();
    responses.insert(
        asset_id.clone(),
        response_queue([
            RestBookPayload::from_snapshot(recovery.clone()),
            RestBookPayload::from_snapshot(recovery),
        ]),
    );
    let gate = Arc::new(Semaphore::new(0));
    let client = MockRestClient::new(responses).with_gate(Arc::clone(&gate));
    let observer = client.clone();
    let worker = ResyncWorker::new_assuming_connected(
        client,
        books.clone(),
        MemoryRecorder::default(),
        worker_config(1, 1),
    )
    .unwrap();
    let (sender, receiver) = mpsc::unbounded_channel();
    sender.send(request(&books, asset_id, market)).unwrap();
    drop(sender);
    let run = tokio::spawn(worker.run(receiver));

    while observer.active.load(Ordering::SeqCst) == 0 {
        tokio::task::yield_now().await;
    }
    let mut protocol = MarketWsProtocol::new_shared(
        books.clone(),
        BackoffPolicy::default(),
        Duration::from_secs(30),
    );
    let _ = protocol.handle_json_value(serde_json::to_value(frame("0.45", "999")).unwrap());
    gate.add_permits(2);
    let report = run.await.unwrap();

    assert_eq!(report.rounds_superseded, 1);
    assert_eq!(report.resync_requeued_after_exhaustion, 0);
    assert!(matches!(
        report.outcomes.as_slice(),
        [ResyncAssetOutcome::PendingHandoff { attempts: 1, .. }]
    ));
    assert_eq!(
        books.read().get(asset_id).unwrap().sync_state().kind(),
        SyncStateKind::Pending
    );
    assert_eq!(
        books
            .read()
            .get(asset_id)
            .unwrap()
            .counters()
            .hash_verifications_failed,
        0
    );

    let _ = protocol.handle_json_value(serde_json::to_value(frame("0.44", "888")).unwrap());
    assert_eq!(protocol.finalize_quiet_batches(Duration::ZERO), 1);
    let books_guard = books.read();
    let book = books_guard.get(asset_id).unwrap();
    assert!(book.sync_state().is_synced());
    assert_eq!(book.calculate_hash().unwrap(), final_state.hash);
}

#[tokio::test]
async fn cloned_recorder_unifies_ws_and_rest_lines_and_rotates_whole_records() {
    let unique = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("test clock must be after Unix epoch")
        .as_nanos();
    let path = std::env::temp_dir().join(format!(
        "pm-marketdata-unified-recorder-{}-{unique}.jsonl",
        std::process::id()
    ));
    let (recorder, writer) = AsyncJsonlRecorder::create_rotating(&path, 4, 1)
        .await
        .expect("test recorder must open");
    let mut ws_recorder = recorder.clone();
    let mut rest_recorder = recorder;
    ws_recorder
        .try_record(RecordingLine::new(
            1,
            RecordingKind::WsEvent,
            serde_json::json!({"event_type": "price_change"}),
        ))
        .expect("WS line must enqueue");
    rest_recorder
        .try_record(RecordingLine::new(
            2,
            RecordingKind::RestBook,
            serde_json::json!({"asset_id": "asset-0-yes"}),
        ))
        .expect("REST line must enqueue");
    drop(ws_recorder);
    drop(rest_recorder);
    writer
        .await
        .expect("writer task must not panic")
        .expect("writer must flush");

    let (mut reopened, reopened_writer) =
        AsyncJsonlRecorder::create_rotating_with_run_id(&path, 4, 1, "clean-reopen-run")
            .await
            .expect("clean recorder restart must open");
    reopened
        .try_record(RecordingLine::new(
            3,
            RecordingKind::WsEvent,
            serde_json::json!({"event_type": "book"}),
        ))
        .expect("reopened line must enqueue");
    drop(reopened);
    reopened_writer
        .await
        .expect("reopened writer task must not panic")
        .expect("reopened writer must flush");

    let mut rotated_name = path
        .file_name()
        .expect("test path must name a file")
        .to_os_string();
    rotated_name.push(".000001");
    let rotated_path = path.with_file_name(rotated_name);
    let mut second_rotated_name = path
        .file_name()
        .expect("test path must name a file")
        .to_os_string();
    second_rotated_name.push(".000002");
    let second_rotated_path = path.with_file_name(second_rotated_name);
    let first: RecordingLine = serde_json::from_str(
        tokio::fs::read_to_string(&path)
            .await
            .expect("base segment must exist")
            .trim(),
    )
    .expect("base line must decode");
    let second: RecordingLine = serde_json::from_str(
        tokio::fs::read_to_string(&rotated_path)
            .await
            .expect("rotated segment must exist")
            .trim(),
    )
    .expect("rotated line must decode");
    assert_eq!(first.kind, RecordingKind::WsEvent);
    assert_eq!(second.kind, RecordingKind::RestBook);

    let index_path = path.with_file_name(format!(
        "{}.index.jsonl",
        path.file_name()
            .expect("test path must name a file")
            .to_string_lossy()
    ));
    let indexes = tokio::fs::read_to_string(&index_path)
        .await
        .expect("sidecar index must exist")
        .lines()
        .map(|line| serde_json::from_str::<serde_json::Value>(line).expect("index row must decode"))
        .collect::<Vec<_>>();
    assert_eq!(indexes.len(), 3);
    for (ordinal, index) in indexes.iter().enumerate() {
        let segment = index["segment"].as_u64().unwrap();
        let segment_path = match segment {
            0 => &path,
            1 => &rotated_path,
            2 => &second_rotated_path,
            _ => panic!("unexpected segment {segment}"),
        };
        let physical_line = index["line"].as_u64().unwrap();
        let raw = tokio::fs::read_to_string(segment_path)
            .await
            .expect("indexed segment must exist");
        let raw = raw
            .lines()
            .nth(usize::try_from(physical_line - 1).unwrap())
            .expect("indexed physical line must exist");
        assert_eq!(
            index["raw_sha1"],
            hex::encode(sha1::Sha1::digest(raw.as_bytes()))
        );
        if ordinal < 2 {
            assert_ne!(index["run_id"], "clean-reopen-run");
            assert_eq!(index["raw_record_id"], u64::try_from(ordinal + 1).unwrap());
        } else {
            assert_eq!(index["run_id"], "clean-reopen-run");
            assert_eq!(index["raw_record_id"], 1);
        }
    }
    tokio::fs::remove_file(path)
        .await
        .expect("base test segment must be removable");
    tokio::fs::remove_file(rotated_path)
        .await
        .expect("rotated test segment must be removable");
    tokio::fs::remove_file(second_rotated_path)
        .await
        .expect("second rotated test segment must be removable");
    tokio::fs::remove_file(index_path)
        .await
        .expect("sidecar index must be removable");
}
