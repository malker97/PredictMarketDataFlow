use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use pm_core::types::events::{PriceChange, PriceChangeEvent, Side};
use pm_core::types::rest::OrderBookResponse;
use pm_core::types::{BookLevel, Price, Size};
use pm_marketdata::{
    BookSet, DiscoveredMarket, MarketSource, MetricsRegistry, NoopRecordingHook, RestAuditConfig,
    RestAuditRecoveryChannels, RestAuditWorker, RestBookClient, RestBookPayload, RestClientError,
    RestRateLimit, RestRequestPacer, ResyncTrigger, SharedBookSet, SharedConnectionState,
    TargetRefreshRequest,
};
use pm_orderbook::{
    generate_orderbook_summary_hash, ApplyOutcome, BatchFinalizeOutcome, DirtyReason, SyncState,
    SyncStateKind,
};
use serde::Deserialize;
use tokio::sync::{mpsc, watch, Semaphore};

fn price(value: &str) -> Price {
    value.parse().expect("valid test price")
}

fn size(value: &str) -> Size {
    value.parse().expect("valid test size")
}

fn level(price_value: &str, size_value: &str) -> BookLevel {
    BookLevel {
        price: price(price_value),
        size: size(size_value),
    }
}

fn market_for(condition_id: &str, asset_id: &str) -> DiscoveredMarket {
    DiscoveredMarket {
        condition_id: condition_id.to_owned(),
        yes_asset_id: asset_id.to_owned(),
        no_asset_id: format!("{asset_id}-other"),
        slug: "bitcoin-up-or-down-test".to_owned(),
        event_slug: "bitcoin-up-or-down-test".to_owned(),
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

fn snapshot(timestamp: &str, bid_size: &str, ask_size: &str) -> OrderBookResponse {
    let mut snapshot = OrderBookResponse {
        market: "market-a".to_owned(),
        asset_id: "asset-a".to_owned(),
        timestamp: timestamp.to_owned(),
        hash: String::new(),
        bids: vec![level("0.4", bid_size)],
        asks: vec![level("0.6", ask_size)],
        min_order_size: size("5"),
        tick_size: price("0.01"),
        neg_risk: false,
        last_trade_price: Some(price("0.5").into()),
    };
    snapshot.hash = generate_orderbook_summary_hash(&snapshot).expect("snapshot must hash");
    snapshot
}

fn change(timestamp: &str, side: Side, new_size: &str, hash: &str) -> PriceChangeEvent {
    PriceChangeEvent {
        market: "market-a".to_owned(),
        price_changes: vec![PriceChange {
            asset_id: "asset-a".to_owned(),
            price: match side {
                Side::Buy => price("0.4"),
                Side::Sell => price("0.6"),
            },
            size: size(new_size),
            side,
            hash: Some(hash.to_owned()),
            best_bid: Some(price("0.4")),
            best_ask: Some(price("0.6")),
        }],
        timestamp: timestamp.to_owned(),
    }
}

fn books_with_snapshot(initial: &OrderBookResponse) -> SharedBookSet {
    let books = SharedBookSet::new(
        BookSet::from_markets([market_for(&initial.market, &initial.asset_id)])
            .expect("market must build"),
    );
    let mut guard = books.write();
    let book = guard.get_mut(&initial.asset_id).expect("asset must exist");
    assert!(matches!(
        book.complete_resync(initial),
        Ok(ApplyOutcome::Applied { verified: true, .. })
    ));
    drop(guard);
    books
}

fn connected_state() -> SharedConnectionState {
    let state = SharedConnectionState::new();
    state.on_connected();
    state.on_subscribe_success();
    state
}

async fn wait_until(mut condition: impl FnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(2), async {
        while !condition() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("audit condition must become true");
}

#[derive(Debug, Deserialize)]
struct SameTimestampPrefixFixture {
    rest: OrderBookResponse,
    pre_timestamp: String,
    mirror_hash: String,
    mirror_ask_0_99_size: String,
    verified_ws_hash_chain: Vec<String>,
}

#[derive(Clone, Debug)]
struct RepeatingClient {
    responses: Arc<Mutex<VecDeque<OrderBookResponse>>>,
    last: Arc<Mutex<Option<OrderBookResponse>>>,
    calls: Arc<Mutex<usize>>,
    gate: Option<Arc<Semaphore>>,
}

impl RepeatingClient {
    fn new(responses: impl IntoIterator<Item = OrderBookResponse>) -> Self {
        Self {
            responses: Arc::new(Mutex::new(responses.into_iter().collect())),
            last: Arc::new(Mutex::new(None)),
            calls: Arc::new(Mutex::new(0)),
            gate: None,
        }
    }

    fn with_gate(mut self, gate: Arc<Semaphore>) -> Self {
        self.gate = Some(gate);
        self
    }

    fn calls(&self) -> usize {
        *self.calls.lock().expect("calls lock")
    }
}

impl RestBookClient for RepeatingClient {
    fn get_book<'a>(
        &'a self,
        _asset_id: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<RestBookPayload, RestClientError>> + Send + 'a>> {
        let responses = Arc::clone(&self.responses);
        let last = Arc::clone(&self.last);
        let calls = Arc::clone(&self.calls);
        let gate = self.gate.clone();
        Box::pin(async move {
            *calls.lock().expect("calls lock") += 1;
            if let Some(gate) = gate {
                gate.acquire()
                    .await
                    .expect("test gate remains open")
                    .forget();
            }
            let next = responses.lock().expect("responses lock").pop_front();
            let snapshot = match next {
                Some(snapshot) => {
                    *last.lock().expect("last lock") = Some(snapshot.clone());
                    snapshot
                }
                None => last
                    .lock()
                    .expect("last lock")
                    .clone()
                    .expect("at least one response"),
            };
            RestBookPayload::from_snapshot(snapshot)
        })
    }
}

fn worker(
    client: RepeatingClient,
    books: SharedBookSet,
    connection: SharedConnectionState,
) -> (
    RestAuditWorker<RepeatingClient, NoopRecordingHook>,
    MetricsRegistry,
    mpsc::UnboundedReceiver<pm_marketdata::ResyncRequest>,
    mpsc::Receiver<TargetRefreshRequest>,
) {
    worker_with_config(
        client,
        books,
        connection,
        RestAuditConfig {
            interval: Duration::from_millis(2),
            confirmation_interval: Duration::from_millis(2),
        },
    )
}

fn worker_with_config(
    client: RepeatingClient,
    books: SharedBookSet,
    connection: SharedConnectionState,
    config: RestAuditConfig,
) -> (
    RestAuditWorker<RepeatingClient, NoopRecordingHook>,
    MetricsRegistry,
    mpsc::UnboundedReceiver<pm_marketdata::ResyncRequest>,
    mpsc::Receiver<TargetRefreshRequest>,
) {
    let metrics = MetricsRegistry::default();
    let (resync_sender, resync_receiver) = mpsc::unbounded_channel();
    let (ws_sender, ws_receiver) = mpsc::channel(4);
    let pacer = Arc::new(
        RestRequestPacer::new(RestRateLimit {
            requests: 1_000,
            period: Duration::from_secs(1),
        })
        .expect("pacer config"),
    );
    let worker = RestAuditWorker::new(
        client,
        books,
        connection,
        RestAuditRecoveryChannels::new(resync_sender, ws_sender),
        NoopRecordingHook,
        pacer,
        config,
    )
    .expect("audit config")
    .with_metrics(metrics.handle());
    (worker, metrics, resync_receiver, ws_receiver)
}

#[tokio::test]
async fn prior_same_timestamp_ws_hash_is_reference_stale_not_a_rollback() {
    let initial = snapshot("100", "10", "20");
    let after_first = snapshot("110", "11", "20");
    let final_state = snapshot("110", "11", "21");
    let books = books_with_snapshot(&initial);
    {
        let mut guard = books.write();
        let book = guard.get_mut("asset-a").unwrap();
        assert!(matches!(
            book.apply_price_change_checked(&change("110", Side::Buy, "11", &after_first.hash)),
            ApplyOutcome::Applied { verified: true, .. }
        ));
        assert!(matches!(
            book.apply_price_change_checked(&change("110", Side::Sell, "21", &final_state.hash)),
            ApplyOutcome::Applied { verified: true, .. }
        ));
    }

    let client = RepeatingClient::new([after_first.clone()]);
    let observer = client.clone();
    let (worker, metrics, mut resync, mut commands) =
        worker(client, books.clone(), connected_state());
    let (shutdown_sender, shutdown_receiver) = watch::channel(false);
    let task = tokio::spawn(worker.run(shutdown_receiver));
    wait_until(|| metrics.snapshot().rest_audit.reference_stale > 0).await;
    shutdown_sender.send(true).unwrap();
    let report = task.await.unwrap();

    assert!(observer.calls() >= 1);
    assert!(report.reference_stale >= 1);
    assert!(resync.try_recv().is_err());
    assert!(commands.try_recv().is_err());
    let guard = books.read();
    let book = guard.get("asset-a").unwrap();
    assert_eq!(book.sync_state().kind(), SyncStateKind::Synced);
    assert_eq!(book.calculate_hash().unwrap(), final_state.hash);
}

#[tokio::test]
async fn batch_prefix_is_temporarily_reference_stale_then_expires_and_requests_repair() {
    let initial = snapshot("100", "10", "20");
    let after_first = snapshot("110", "11", "20");
    let after_second = snapshot("110", "11", "21");
    let final_state = snapshot("110", "12", "21");
    let books = books_with_snapshot(&initial);
    let valid_until_ms = {
        let mut guard = books.write();
        let book = guard.get_mut("asset-a").unwrap();
        for event in [
            change("110", Side::Buy, "11", &final_state.hash),
            change("110", Side::Sell, "21", &final_state.hash),
            change("110", Side::Buy, "12", &final_state.hash),
        ] {
            assert!(matches!(
                book.apply_price_change_checked(&event),
                ApplyOutcome::Applied {
                    verified: false,
                    ..
                }
            ));
        }
        assert_eq!(
            book.finalize_pending_batch(),
            BatchFinalizeOutcome::Verified {
                hash: final_state.hash.clone(),
            }
        );
        assert_eq!(
            book.verified_ws_hash_chain()
                .iter()
                .map(|entry| entry.hash.as_str())
                .collect::<Vec<_>>(),
            vec![
                after_first.hash.as_str(),
                after_second.hash.as_str(),
                final_state.hash.as_str(),
            ]
        );
        book.verified_ws_hash_chain()[0]
            .valid_until_ms
            .expect("derived prefix must carry an exclusive deadline")
    };

    let client = RepeatingClient::new([after_first.clone()]);
    let (worker, metrics, mut resync, mut commands) =
        worker(client, books.clone(), connected_state());
    let (shutdown_sender, shutdown_receiver) = watch::channel(false);
    let task = tokio::spawn(worker.run(shutdown_receiver));
    wait_until(|| metrics.snapshot().rest_audit.reference_stale > 0).await;
    assert!(resync.try_recv().is_err());
    assert!(commands.try_recv().is_err());

    let now_ms = u64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis(),
    )
    .unwrap();
    tokio::time::sleep(Duration::from_millis(
        valid_until_ms.saturating_sub(now_ms).saturating_add(10),
    ))
    .await;
    wait_until(|| metrics.snapshot().rest_audit.repair_requested > 0).await;
    shutdown_sender.send(true).unwrap();
    let report = task.await.unwrap();

    assert!(report.reference_stale >= 1);
    assert!(report.persistent_mismatch >= 1);
    assert!(report.repair_requested >= 1);
    assert!(matches!(
        resync.try_recv().expect("expired prefix must request recovery").trigger,
        ResyncTrigger::PersistentRestAudit { rest_hash, .. }
            if rest_hash == after_first.hash
    ));
    assert!(matches!(
        commands.try_recv(),
        Ok(TargetRefreshRequest { .. })
    ));
    assert!(matches!(
        books.read().get("asset-a").unwrap().sync_state(),
        SyncState::Dirty { .. }
    ));
}

#[tokio::test]
async fn captured_equal_cutoff_resync_is_reference_stale_without_repair() {
    let fixture: SameTimestampPrefixFixture =
        serde_json::from_str(include_str!("fixtures/same-timestamp-rest-prefix.json"))
            .expect("captured prefix fixture must decode");
    assert_eq!(
        generate_orderbook_summary_hash(&fixture.rest).unwrap(),
        fixture.rest.hash
    );

    let mut mirror = fixture.rest.clone();
    mirror
        .asks
        .iter_mut()
        .find(|level| level.price == price("0.99"))
        .expect("captured ask 0.99")
        .size = size(&fixture.mirror_ask_0_99_size);
    mirror.hash = fixture.mirror_hash.clone();
    assert_eq!(
        generate_orderbook_summary_hash(&mirror).unwrap(),
        fixture.mirror_hash
    );

    let mut base = fixture.rest.clone();
    base.timestamp = fixture.pre_timestamp.clone();
    base.asks
        .iter_mut()
        .find(|level| level.price == price("0.99"))
        .expect("captured ask 0.99")
        .size = size("92022.49");
    base.hash = generate_orderbook_summary_hash(&base).unwrap();
    let books = books_with_snapshot(&base);
    {
        let mut guard = books.write();
        let book = guard.get_mut(&fixture.rest.asset_id).unwrap();
        let first = PriceChangeEvent {
            market: fixture.rest.market.clone(),
            price_changes: vec![PriceChange {
                asset_id: fixture.rest.asset_id.clone(),
                price: price("0.99"),
                size: size("97022.49"),
                side: Side::Sell,
                hash: Some(fixture.rest.hash.clone()),
                best_bid: Some(price("0.5")),
                best_ask: Some(price("0.51")),
            }],
            timestamp: fixture.rest.timestamp.clone(),
        };
        let second = PriceChangeEvent {
            market: fixture.rest.market.clone(),
            price_changes: vec![PriceChange {
                asset_id: fixture.rest.asset_id.clone(),
                price: price("0.99"),
                size: size(&fixture.mirror_ask_0_99_size),
                side: Side::Sell,
                hash: Some(fixture.mirror_hash.clone()),
                best_bid: Some(price("0.5")),
                best_ask: Some(price("0.51")),
            }],
            timestamp: fixture.rest.timestamp.clone(),
        };
        book.mark_dirty(DirtyReason::ExternalMark);
        book.begin_resync(&fixture.pre_timestamp)
            .expect("same-session recovery must begin");
        let _ = book.apply_price_change_checked(&first);
        let _ = book.apply_price_change_checked(&second);
        assert!(matches!(
            book.complete_resync(&fixture.rest),
            Ok(ApplyOutcome::Applied { verified: true, .. })
        ));
        assert_eq!(book.calculate_hash().unwrap(), fixture.mirror_hash);
        assert_eq!(
            book.verified_ws_hash_chain()
                .iter()
                .map(|entry| entry.hash.as_str())
                .collect::<Vec<_>>(),
            fixture
                .verified_ws_hash_chain
                .iter()
                .map(String::as_str)
                .collect::<Vec<_>>()
        );
    }

    let asset_id = fixture.rest.asset_id.clone();
    let client = RepeatingClient::new([fixture.rest.clone()]);
    let (worker, metrics, mut resync, mut commands) =
        worker(client, books.clone(), connected_state());
    let (shutdown_sender, shutdown_receiver) = watch::channel(false);
    let task = tokio::spawn(worker.run(shutdown_receiver));
    wait_until(|| metrics.snapshot().rest_audit.reference_stale > 0).await;
    shutdown_sender.send(true).unwrap();
    let report = task.await.unwrap();

    assert!(report.reference_stale >= 1);
    assert_eq!(report.persistent_mismatch, 0);
    assert_eq!(report.repair_requested, 0);
    assert!(resync.try_recv().is_err());
    assert!(commands.try_recv().is_err());
    let guard = books.read();
    let book = guard.get(&asset_id).unwrap();
    assert_eq!(book.calculate_hash().unwrap(), fixture.mirror_hash);
    assert_eq!(book.asks().get(&price("0.99")), Some(&size("102022.49")));
}

#[tokio::test]
async fn one_transient_mismatch_followed_by_exact_never_dirties_the_book() {
    let local = snapshot("110", "11", "21");
    let transient = snapshot("110", "999", "21");
    let books = books_with_snapshot(&local);
    let client = RepeatingClient::new([transient, local.clone()]);
    let observer = client.clone();
    let (worker, metrics, mut resync, mut commands) = worker_with_config(
        client,
        books.clone(),
        connected_state(),
        RestAuditConfig {
            interval: Duration::from_millis(2),
            confirmation_interval: Duration::from_secs(1),
        },
    );
    let (shutdown_sender, shutdown_receiver) = watch::channel(false);
    let task = tokio::spawn(worker.run(shutdown_receiver));
    wait_until(|| observer.calls() >= 2 && metrics.snapshot().rest_audit.exact > 0).await;
    shutdown_sender.send(true).unwrap();
    let report = task.await.unwrap();

    assert_eq!(report.persistent_mismatch, 0);
    assert_eq!(report.repair_requested, 0);
    assert!(resync.try_recv().is_err());
    assert!(commands.try_recv().is_err());
    assert!(books
        .read()
        .get("asset-a")
        .unwrap()
        .sync_state()
        .is_synced());
}

#[tokio::test(start_paused = true)]
async fn repeated_samples_preserve_the_default_confirmation_deadline() {
    let local = snapshot("110", "11", "21");
    let mismatch = snapshot("110", "999", "21");
    let books = books_with_snapshot(&local);
    let client = RepeatingClient::new([mismatch]);
    let (worker, metrics, mut resync, mut commands) = worker_with_config(
        client,
        books.clone(),
        connected_state(),
        RestAuditConfig::default(),
    );
    let (shutdown_sender, shutdown_receiver) = watch::channel(false);
    let started = tokio::time::Instant::now();
    let task = tokio::spawn(worker.run(shutdown_receiver));

    // Only asset-a is Synced: audit it each second, faster than the five-second confirmation.
    let request = tokio::time::timeout(Duration::from_secs(6), resync.recv())
        .await
        .expect("identical observations must confirm within six seconds")
        .expect("audit must request recovery");
    assert!(matches!(
        request.trigger,
        ResyncTrigger::PersistentRestAudit { .. }
    ));
    assert_eq!(started.elapsed(), Duration::from_secs(5));
    assert_eq!(metrics.snapshot().rest_audit.persistent_mismatch, 1);
    assert!(matches!(
        books.read().get("asset-a").unwrap().sync_state(),
        SyncState::Dirty { .. }
    ));
    assert!(commands.try_recv().is_ok());
    assert!(resync.try_recv().is_err());
    shutdown_sender.send(true).unwrap();
    let report = task.await.unwrap();
    assert_eq!(report.repair_requested, 1);
}

#[tokio::test]
async fn changing_reference_samples_never_form_persistence_proof() {
    let local = snapshot("110", "11", "21");
    let first = snapshot("110", "999", "21");
    let second = snapshot("110", "998", "21");
    let books = books_with_snapshot(&local);
    let client = RepeatingClient::new([first.clone(), second.clone(), first, second]);
    let observer = client.clone();
    let (worker, _, mut resync, mut commands) = worker_with_config(
        client,
        books.clone(),
        connected_state(),
        RestAuditConfig {
            interval: Duration::from_millis(2),
            confirmation_interval: Duration::from_secs(1),
        },
    );
    let (shutdown_sender, shutdown_receiver) = watch::channel(false);
    let task = tokio::spawn(worker.run(shutdown_receiver));
    wait_until(|| observer.calls() >= 4).await;
    shutdown_sender.send(true).unwrap();
    let report = task.await.unwrap();

    assert_eq!(report.persistent_mismatch, 0);
    assert_eq!(report.repair_requested, 0);
    assert!(resync.try_recv().is_err());
    assert!(commands.try_recv().is_err());
    assert!(books
        .read()
        .get("asset-a")
        .unwrap()
        .sync_state()
        .is_synced());
}

#[tokio::test]
async fn older_rest_reference_is_inconclusive_and_never_rolls_back() {
    let local = snapshot("110", "11", "21");
    let older = snapshot("100", "999", "999");
    let books = books_with_snapshot(&local);
    let client = RepeatingClient::new([older]);
    let observer = client.clone();
    let (worker, _, mut resync, mut commands) = worker(client, books.clone(), connected_state());
    let (shutdown_sender, shutdown_receiver) = watch::channel(false);
    let task = tokio::spawn(worker.run(shutdown_receiver));
    wait_until(|| observer.calls() >= 2).await;
    shutdown_sender.send(true).unwrap();
    let report = task.await.unwrap();

    assert!(report.inconclusive >= 2);
    assert_eq!(report.repair_requested, 0);
    assert!(resync.try_recv().is_err());
    assert!(commands.try_recv().is_err());
    let guard = books.read();
    let book = guard.get("asset-a").unwrap();
    assert_eq!(book.calculate_hash().unwrap(), local.hash);
    assert!(book.sync_state().is_synced());
}

#[tokio::test]
async fn disconnected_gate_starts_no_audit_request() {
    let local = snapshot("110", "11", "21");
    let books = books_with_snapshot(&local);
    let client = RepeatingClient::new([local]);
    let observer = client.clone();
    let (worker, _, mut resync, mut commands) = worker(client, books, SharedConnectionState::new());
    let (shutdown_sender, shutdown_receiver) = watch::channel(false);
    let task = tokio::spawn(worker.run(shutdown_receiver));
    tokio::time::sleep(Duration::from_millis(20)).await;
    shutdown_sender.send(true).unwrap();
    let report = task.await.unwrap();

    assert_eq!(observer.calls(), 0);
    assert_eq!(report.checked, 0);
    assert!(resync.try_recv().is_err());
    assert!(commands.try_recv().is_err());
}

#[tokio::test]
async fn book_change_while_rest_is_in_flight_makes_the_sample_obsolete() {
    let local = snapshot("110", "11", "21");
    let advanced = snapshot("120", "12", "21");
    let books = books_with_snapshot(&local);
    let gate = Arc::new(Semaphore::new(0));
    let client = RepeatingClient::new([local.clone()]).with_gate(Arc::clone(&gate));
    let observer = client.clone();
    let (worker, metrics, mut resync, mut commands) =
        worker(client, books.clone(), connected_state());
    let (shutdown_sender, shutdown_receiver) = watch::channel(false);
    let task = tokio::spawn(worker.run(shutdown_receiver));
    wait_until(|| observer.calls() == 1).await;
    {
        let mut guard = books.write();
        let book = guard.get_mut("asset-a").unwrap();
        assert!(matches!(
            book.apply_price_change_checked(&change("120", Side::Buy, "12", &advanced.hash)),
            ApplyOutcome::Applied { verified: true, .. }
        ));
    }
    gate.add_permits(1);
    wait_until(|| metrics.snapshot().rest_audit.obsolete > 0).await;
    shutdown_sender.send(true).unwrap();
    let report = task.await.unwrap();

    assert!(report.obsolete >= 1);
    assert_eq!(report.exact, 0);
    assert_eq!(report.repair_requested, 0);
    assert!(resync.try_recv().is_err());
    assert!(commands.try_recv().is_err());
    assert_eq!(
        books
            .read()
            .get("asset-a")
            .unwrap()
            .calculate_hash()
            .unwrap(),
        advanced.hash
    );
}

#[tokio::test]
async fn unknown_same_timestamp_conflict_fails_closed_and_requests_typed_target_refresh() {
    let local = snapshot("110", "11", "21");
    let conflicting = snapshot("110", "999", "21");
    let books = books_with_snapshot(&local);
    let client = RepeatingClient::new([conflicting.clone()]);
    let (worker, metrics, mut resync, mut commands) =
        worker(client, books.clone(), connected_state());
    let (shutdown_sender, shutdown_receiver) = watch::channel(false);
    let task = tokio::spawn(worker.run(shutdown_receiver));
    wait_until(|| metrics.snapshot().rest_audit.repair_requested > 0).await;
    shutdown_sender.send(true).unwrap();
    let report = task.await.unwrap();

    assert!(report.persistent_mismatch >= 1);
    let request = resync.try_recv().expect("recovery request");
    assert!(matches!(
        request.trigger,
        ResyncTrigger::PersistentRestAudit { rest_hash, .. } if rest_hash == conflicting.hash
    ));
    let target = commands.try_recv().expect("typed target refresh");
    assert_eq!(target.asset_id, "asset-a");
    assert_eq!(target.market, "market-a");
    assert_eq!(target.connection_generation, 1);
    assert!(matches!(
        target.floor,
        pm_marketdata::TargetRefreshFloor::VerifiedRoot {
            ref timestamp,
            ref hash,
        } if timestamp == "110" && hash == &local.hash
    ));
    assert!(matches!(
        target.cause,
        pm_marketdata::TargetRefreshCause::PersistentRestMismatch {
            ref local_timestamp,
            ref local_hash,
            ref rest_timestamp,
            ref rest_hash,
        } if local_timestamp == "110"
            && local_hash == &local.hash
            && rest_timestamp == "110"
            && rest_hash == &conflicting.hash
    ));
    let guard = books.read();
    let book = guard.get("asset-a").unwrap();
    assert_eq!(book.recovery_token(), target.recovery_token);
    assert!(matches!(book.sync_state(), SyncState::Dirty { .. }));
    assert_eq!(book.calculate_hash().unwrap(), local.hash);
}

#[tokio::test]
async fn newer_persistent_reference_queues_resync_without_forcing_reconnect() {
    let local = snapshot("110", "11", "21");
    let newer = snapshot("120", "12", "22");
    let books = books_with_snapshot(&local);
    let client = RepeatingClient::new([newer.clone()]);
    let (worker, metrics, mut resync, mut commands) =
        worker(client, books.clone(), connected_state());
    let (shutdown_sender, shutdown_receiver) = watch::channel(false);
    let task = tokio::spawn(worker.run(shutdown_receiver));
    wait_until(|| metrics.snapshot().rest_audit.repair_requested > 0).await;
    shutdown_sender.send(true).unwrap();
    let report = task.await.unwrap();

    assert!(report.repair_requested >= 1);
    assert!(resync.try_recv().is_ok());
    assert!(commands.try_recv().is_err());
    assert!(matches!(
        books.read().get("asset-a").unwrap().sync_state(),
        SyncState::Dirty { .. }
    ));
}
