use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use pm_core::types::events::{PriceChange, PriceChangeEvent, Side, TickSizeChangeEvent};
use pm_core::types::recording::{RecordingKind, RecordingLine};
use pm_core::types::rest::OrderBookResponse;
use pm_core::types::{BookLevel, Price, Size};
use pm_marketdata::{
    asset_lifecycle_key, asset_snapshot_key, asset_top_key, redis::REDIS_VIEW_SCHEMA_VERSION,
    retired_reference_evidence_key, source_catalog_key, source_reference_evidence_health_key,
    AsyncJsonlRecorder, BackoffPolicy, BookSet, DiscoveredMarket, HealthComponent, MarketSource,
    MarketWsProtocol, RecordingHook, RedisAssetDelete, RedisAssetWrite, RedisCatalogDocument,
    RedisCatalogWrite, RedisEnqueueResult, RedisEpochFuture, RedisHealthWrite, RedisPublishChange,
    RedisPublisher, RedisPublisherConfig, RedisPublisherConfigError, RedisPublisherHandle,
    RedisReferenceEvidenceHealthWrite, RedisReferenceEvidenceWrite,
    RedisRetiredReferenceEvidenceWrite, RedisRuntimeHealth, RedisSnapshotWrite, RedisViewClient,
    RedisViewError, RedisViewFuture, ReferenceJournalHandle, SharedBookSet, SubscriptionDiff,
};
use pm_orderbook::{
    generate_orderbook_summary_hash, ApplyOutcome, BatchFinalizeOutcome, DirtyReason, SyncState,
    SyncStateKind,
};
use pm_validator::{
    ContentComparison, MirrorValidator, RedisViewPayload, RedisViewReadFuture, RedisViewReader,
    RestBookReadFuture, RestBookReader, ValidatorConfig, Verdict,
};
use serde_json::{json, Value};
use tokio::sync::Notify;
use tokio::task::JoinHandle;
use tokio::time::{sleep, timeout};

const CONDITION: &str = "condition-a";
const YES_ASSET: &str = "asset-yes";
const NO_ASSET: &str = "asset-no";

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

fn market() -> DiscoveredMarket {
    DiscoveredMarket {
        condition_id: CONDITION.to_owned(),
        yes_asset_id: YES_ASSET.to_owned(),
        no_asset_id: NO_ASSET.to_owned(),
        slug: "test-market".to_owned(),
        event_slug: "test-event".to_owned(),
        source: MarketSource::CryptoHourly,
        question: "Test?".to_owned(),
        yes_label: "Yes".to_owned(),
        no_label: "No".to_owned(),
        tick_size: Some("0.01".to_owned()),
        neg_risk: Some(false),
        accepting_orders: true,
        end_time: None,
        settled_at: None,
    }
}

fn shared_books() -> SharedBookSet {
    SharedBookSet::new(BookSet::from_markets([market()]).expect("test market must be valid"))
}

fn signed_snapshot(asset_id: &str, timestamp: &str, bid: &str) -> OrderBookResponse {
    let mut snapshot = OrderBookResponse {
        market: CONDITION.to_owned(),
        asset_id: asset_id.to_owned(),
        timestamp: timestamp.to_owned(),
        hash: String::new(),
        bids: vec![level(bid, "12.5"), level("0.1", "20")],
        asks: vec![level("0.7", "9.5"), level("0.8", "30")],
        min_order_size: size("5"),
        tick_size: price("0.01"),
        neg_risk: false,
        last_trade_price: Some(price("0.5").into()),
    };
    snapshot.hash = generate_orderbook_summary_hash(&snapshot).expect("test snapshot must hash");
    snapshot
}

fn install_verified_snapshot(
    books: &SharedBookSet,
    asset_id: &str,
    timestamp: &str,
    bid: &str,
) -> ApplyOutcome {
    let snapshot = signed_snapshot(asset_id, timestamp, bid);
    let mut books = books.write();
    let book = books
        .get_mut(asset_id)
        .expect("test asset must have a book");
    match book.sync_state().kind() {
        SyncStateKind::Synced => book.apply_book_snapshot_checked(&snapshot),
        SyncStateKind::Pending => {
            let _ = book.finalize_pending_batch();
            if book.sync_state().is_synced() {
                book.apply_book_snapshot_checked(&snapshot)
            } else {
                let epoch = book.timestamp().unwrap_or_default().to_owned();
                book.begin_resync(epoch)
                    .expect("failed pending test book must begin resync");
                book.complete_resync(&snapshot)
                    .expect("resync transition must be valid")
            }
        }
        SyncStateKind::Dirty => {
            let epoch = book.timestamp().unwrap_or_default().to_owned();
            book.begin_resync(epoch)
                .expect("dirty test book must begin resync");
            book.complete_resync(&snapshot)
                .expect("resync transition must be valid")
        }
        SyncStateKind::Resyncing => book
            .complete_resync(&snapshot)
            .expect("initial resync transition must be valid"),
    }
}

fn install_both_books(books: &SharedBookSet) {
    assert!(matches!(
        install_verified_snapshot(books, YES_ASSET, "100", "0.4"),
        ApplyOutcome::Applied { verified: true, .. }
    ));
    assert!(matches!(
        install_verified_snapshot(books, NO_ASSET, "100", "0.3"),
        ApplyOutcome::Applied { verified: true, .. }
    ));
}

fn test_config() -> RedisPublisherConfig {
    RedisPublisherConfig {
        source: "test-source".to_owned(),
        producer_instance_id: "test-marketdata-1".to_owned(),
        channel_capacity: 4,
        coalesce_window: Duration::from_millis(30),
        top_ttl: Duration::from_secs(3),
        snapshot_ttl: Duration::from_secs(3_600),
        retired_reference_evidence_ttl: Duration::from_secs(86_400),
        retired_reference_evidence_settle_delay: Duration::ZERO,
        health_ttl: Duration::from_secs(3),
        heartbeat_interval: Duration::from_secs(10),
        republish_interval: Duration::ZERO,
        operation_timeout: Duration::from_millis(250),
        initial_backoff: Duration::from_millis(20),
        max_backoff: Duration::from_millis(80),
    }
}

#[derive(Clone, Debug)]
struct FakeRedisClient {
    state: Arc<Mutex<FakeRedisState>>,
    changed: Arc<Notify>,
}

#[derive(Debug)]
struct FakeRedisState {
    available: bool,
    fail_retired_reference_evidence: bool,
    asset_attempts: u64,
    health_attempts: u64,
    catalog_attempts: u64,
    reference_evidence_health_attempts: u64,
    retired_reference_evidence_attempts: u64,
    producer_epoch_attempts: u64,
    invalidations: u64,
    asset_writes: Vec<RedisAssetWrite>,
    asset_deletes: Vec<RedisAssetDelete>,
    health_batches: Vec<Vec<RedisHealthWrite>>,
    catalog_writes: Vec<RedisCatalogWrite>,
    reference_evidence_health_writes: Vec<RedisReferenceEvidenceHealthWrite>,
    snapshots: BTreeMap<String, String>,
    retired_reference_evidence: BTreeMap<String, String>,
    retired_reference_evidence_expiries: BTreeMap<String, u64>,
    lifecycle: BTreeMap<String, (u64, u64, String)>,
    producer_epoch_counter: u64,
}

fn fake_lifecycle_allows(
    state: &FakeRedisState,
    key: &str,
    producer_epoch: u64,
    revision: u64,
    producer_instance_id: &str,
    allow_takeover: bool,
) -> Result<bool, RedisViewError> {
    let Some((current_epoch, current_revision, current_producer)) = state.lifecycle.get(key) else {
        return Ok(true);
    };
    if *current_epoch > producer_epoch {
        return Ok(false);
    }
    if *current_epoch == producer_epoch {
        if current_producer != producer_instance_id {
            return Err(RedisViewError::new("fake producer epoch collision"));
        }
        return Ok(*current_revision <= revision);
    }
    Ok(allow_takeover)
}

impl FakeRedisClient {
    fn new(available: bool) -> Self {
        Self {
            state: Arc::new(Mutex::new(FakeRedisState {
                available,
                fail_retired_reference_evidence: false,
                asset_attempts: 0,
                health_attempts: 0,
                catalog_attempts: 0,
                reference_evidence_health_attempts: 0,
                retired_reference_evidence_attempts: 0,
                producer_epoch_attempts: 0,
                invalidations: 0,
                asset_writes: Vec::new(),
                asset_deletes: Vec::new(),
                health_batches: Vec::new(),
                catalog_writes: Vec::new(),
                reference_evidence_health_writes: Vec::new(),
                snapshots: BTreeMap::new(),
                retired_reference_evidence: BTreeMap::new(),
                retired_reference_evidence_expiries: BTreeMap::new(),
                lifecycle: BTreeMap::new(),
                producer_epoch_counter: 0,
            })),
            changed: Arc::new(Notify::new()),
        }
    }

    fn set_available(&self, available: bool) {
        self.lock().available = available;
        self.changed.notify_waiters();
    }

    fn fail_retired_reference_evidence(&self) {
        self.lock().fail_retired_reference_evidence = true;
        self.changed.notify_waiters();
    }

    fn asset_writes_for(&self, key: &str) -> Vec<RedisAssetWrite> {
        self.lock()
            .asset_writes
            .iter()
            .filter(|write| write.top_key == key)
            .cloned()
            .collect()
    }

    fn health_batches(&self) -> Vec<Vec<RedisHealthWrite>> {
        self.lock().health_batches.clone()
    }

    fn stored_snapshot(&self, key: &str) -> Option<String> {
        self.lock().snapshots.get(key).cloned()
    }

    fn successful_asset_keys(&self) -> BTreeSet<String> {
        self.lock()
            .asset_writes
            .iter()
            .map(|write| write.top_key.clone())
            .collect()
    }

    fn catalog_writes(&self) -> Vec<RedisCatalogWrite> {
        self.lock().catalog_writes.clone()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, FakeRedisState> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    async fn wait_until(&self, mut predicate: impl FnMut(&FakeRedisState) -> bool) {
        timeout(Duration::from_secs(2), async {
            loop {
                let notified = self.changed.notified();
                if predicate(&self.lock()) {
                    return;
                }
                notified.await;
            }
        })
        .await
        .expect("fake Redis condition timed out");
    }
}

impl RedisViewClient for FakeRedisClient {
    fn claim_producer_epoch<'a>(
        &'a self,
        _source: &'a str,
        _producer_instance_id: &'a str,
    ) -> RedisEpochFuture<'a> {
        Box::pin(async move {
            let result = {
                let mut state = self.lock();
                state.producer_epoch_attempts = state.producer_epoch_attempts.saturating_add(1);
                if !state.available {
                    Err(RedisViewError::new("fake Redis unavailable"))
                } else {
                    state.producer_epoch_counter = state.producer_epoch_counter.saturating_add(1);
                    Ok(state.producer_epoch_counter)
                }
            };
            self.changed.notify_waiters();
            result
        })
    }

    fn write_asset<'a>(
        &'a self,
        write: &'a RedisAssetWrite,
    ) -> pm_marketdata::RedisAssetWriteFuture<'a> {
        Box::pin(async move {
            let result = {
                let mut state = self.lock();
                state.asset_attempts = state.asset_attempts.saturating_add(1);
                if !state.available {
                    Err(RedisViewError::new("fake Redis unavailable"))
                } else if !fake_lifecycle_allows(
                    &state,
                    &write.lifecycle_key,
                    write.producer_epoch,
                    write.revision,
                    &write.producer_instance_id,
                    write.allow_producer_takeover,
                )? {
                    Ok(pm_marketdata::RedisAssetWriteOutcome::Superseded)
                } else {
                    state.lifecycle.insert(
                        write.lifecycle_key.clone(),
                        (
                            write.producer_epoch,
                            write.revision,
                            write.producer_instance_id.clone(),
                        ),
                    );
                    state.asset_writes.push(write.clone());
                    if let Some(snapshot) = &write.snapshot {
                        state
                            .snapshots
                            .insert(snapshot.key.clone(), snapshot.json.clone());
                    }
                    Ok(pm_marketdata::RedisAssetWriteOutcome::Applied)
                }
            };
            self.changed.notify_waiters();
            result
        })
    }

    fn delete_asset<'a>(&'a self, delete: &'a RedisAssetDelete) -> RedisViewFuture<'a> {
        Box::pin(async move {
            let result = {
                let mut state = self.lock();
                if !state.available {
                    Err(RedisViewError::new("fake Redis unavailable"))
                } else if !fake_lifecycle_allows(
                    &state,
                    &delete.lifecycle_key,
                    delete.producer_epoch,
                    delete.revision,
                    &delete.producer_instance_id,
                    delete.allow_producer_takeover,
                )? {
                    Ok(())
                } else {
                    state.lifecycle.insert(
                        delete.lifecycle_key.clone(),
                        (
                            delete.producer_epoch,
                            delete.revision,
                            delete.producer_instance_id.clone(),
                        ),
                    );
                    state.asset_deletes.push(delete.clone());
                    state.snapshots.remove(&delete.snapshot_key);
                    Ok(())
                }
            };
            self.changed.notify_waiters();
            result
        })
    }

    fn write_retired_reference_evidence<'a>(
        &'a self,
        write: &'a RedisRetiredReferenceEvidenceWrite,
    ) -> RedisViewFuture<'a> {
        Box::pin(async move {
            let result = {
                let mut state = self.lock();
                state.retired_reference_evidence_attempts =
                    state.retired_reference_evidence_attempts.saturating_add(1);
                let now_ms = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .map(|duration| u64::try_from(duration.as_millis()).unwrap_or(u64::MAX))
                    .unwrap_or_default();
                let expired = state
                    .retired_reference_evidence_expiries
                    .iter()
                    .filter_map(|(key, expires_at_ms)| {
                        (*expires_at_ms <= now_ms).then_some(key.clone())
                    })
                    .collect::<Vec<_>>();
                for key in expired {
                    state.retired_reference_evidence.remove(&key);
                    state.retired_reference_evidence_expiries.remove(&key);
                }
                if !state.available {
                    Err(RedisViewError::new("fake Redis unavailable"))
                } else if state.fail_retired_reference_evidence {
                    Err(RedisViewError::new("fake retired archive failure"))
                } else if write.expires_at_ms <= now_ms {
                    Ok(())
                } else if state
                    .retired_reference_evidence
                    .get(&write.key)
                    .is_some_and(|existing| existing != &write.json)
                {
                    Err(RedisViewError::new("fake retired archive collision"))
                } else {
                    state
                        .retired_reference_evidence
                        .entry(write.key.clone())
                        .or_insert_with(|| write.json.clone());
                    state
                        .retired_reference_evidence_expiries
                        .entry(write.key.clone())
                        .or_insert(write.expires_at_ms);
                    Ok(())
                }
            };
            self.changed.notify_waiters();
            result
        })
    }

    fn write_health<'a>(&'a self, writes: &'a [RedisHealthWrite]) -> RedisViewFuture<'a> {
        Box::pin(async move {
            let result = {
                let mut state = self.lock();
                state.health_attempts = state.health_attempts.saturating_add(1);
                if !state.available {
                    Err(RedisViewError::new("fake Redis unavailable"))
                } else {
                    state.health_batches.push(writes.to_vec());
                    Ok(())
                }
            };
            self.changed.notify_waiters();
            result
        })
    }

    fn write_catalog<'a>(&'a self, write: &'a RedisCatalogWrite) -> RedisViewFuture<'a> {
        Box::pin(async move {
            let result = {
                let mut state = self.lock();
                state.catalog_attempts = state.catalog_attempts.saturating_add(1);
                if !state.available {
                    Err(RedisViewError::new("fake Redis unavailable"))
                } else {
                    state.catalog_writes.push(write.clone());
                    Ok(())
                }
            };
            self.changed.notify_waiters();
            result
        })
    }

    fn write_reference_evidence_health<'a>(
        &'a self,
        write: &'a RedisReferenceEvidenceHealthWrite,
    ) -> RedisViewFuture<'a> {
        Box::pin(async move {
            let result = {
                let mut state = self.lock();
                state.reference_evidence_health_attempts =
                    state.reference_evidence_health_attempts.saturating_add(1);
                if !state.available {
                    Err(RedisViewError::new("fake Redis unavailable"))
                } else {
                    state.reference_evidence_health_writes.push(write.clone());
                    Ok(())
                }
            };
            self.changed.notify_waiters();
            result
        })
    }

    fn invalidate(&self) {
        let mut state = self.lock();
        state.invalidations = state.invalidations.saturating_add(1);
    }
}

#[derive(Clone)]
struct StaticValidatorRedis(RedisViewPayload);

impl RedisViewReader for StaticValidatorRedis {
    fn read_view<'a>(&'a self, _asset_id: &'a str) -> RedisViewReadFuture<'a> {
        let payload = self.0.clone();
        Box::pin(async move { Ok(payload) })
    }
}

#[derive(Clone)]
struct StaticValidatorRest(OrderBookResponse);

impl RestBookReader for StaticValidatorRest {
    fn get_book<'a>(&'a self, _asset_id: &'a str) -> RestBookReadFuture<'a> {
        let book = self.0.clone();
        Box::pin(async move { Ok(book) })
    }
}

#[derive(Clone, Debug)]
struct BlockingRedisClient {
    inner: FakeRedisClient,
    block_next_asset_write: Arc<AtomicBool>,
    asset_write_blocked: Arc<Notify>,
    release_asset_write: Arc<Notify>,
    block_next_asset_delete: Arc<AtomicBool>,
    asset_delete_blocked: Arc<Notify>,
    release_asset_delete: Arc<Notify>,
    block_next_retired_archive_after_commit: Arc<AtomicBool>,
    retired_archive_blocked: Arc<Notify>,
}

impl BlockingRedisClient {
    fn new() -> Self {
        Self {
            inner: FakeRedisClient::new(true),
            block_next_asset_write: Arc::new(AtomicBool::new(false)),
            asset_write_blocked: Arc::new(Notify::new()),
            release_asset_write: Arc::new(Notify::new()),
            block_next_asset_delete: Arc::new(AtomicBool::new(false)),
            asset_delete_blocked: Arc::new(Notify::new()),
            release_asset_delete: Arc::new(Notify::new()),
            block_next_retired_archive_after_commit: Arc::new(AtomicBool::new(false)),
            retired_archive_blocked: Arc::new(Notify::new()),
        }
    }

    fn block_next_asset_write(&self) {
        self.block_next_asset_write.store(true, Ordering::Release);
    }

    async fn wait_until_asset_write_is_blocked(&self) {
        timeout(Duration::from_secs(2), self.asset_write_blocked.notified())
            .await
            .expect("publisher did not enter the blocked asset write");
    }

    fn release_asset_write(&self) {
        self.release_asset_write.notify_one();
    }

    fn block_next_asset_delete(&self) {
        self.block_next_asset_delete.store(true, Ordering::Release);
    }

    async fn wait_until_asset_delete_is_blocked(&self) {
        timeout(Duration::from_secs(2), self.asset_delete_blocked.notified())
            .await
            .expect("publisher did not enter the blocked asset delete");
    }

    fn release_asset_delete(&self) {
        self.release_asset_delete.notify_one();
    }

    fn block_next_retired_archive_after_commit(&self) {
        self.block_next_retired_archive_after_commit
            .store(true, Ordering::Release);
    }

    async fn wait_until_retired_archive_is_blocked(&self) {
        timeout(
            Duration::from_secs(2),
            self.retired_archive_blocked.notified(),
        )
        .await
        .expect("publisher did not commit the blocked retired archive");
    }
}

impl RedisViewClient for BlockingRedisClient {
    fn claim_producer_epoch<'a>(
        &'a self,
        source: &'a str,
        producer_instance_id: &'a str,
    ) -> RedisEpochFuture<'a> {
        self.inner
            .claim_producer_epoch(source, producer_instance_id)
    }

    fn write_asset<'a>(
        &'a self,
        write: &'a RedisAssetWrite,
    ) -> pm_marketdata::RedisAssetWriteFuture<'a> {
        Box::pin(async move {
            if self.block_next_asset_write.swap(false, Ordering::AcqRel) {
                self.asset_write_blocked.notify_one();
                self.release_asset_write.notified().await;
            }
            self.inner.write_asset(write).await
        })
    }

    fn write_health<'a>(&'a self, writes: &'a [RedisHealthWrite]) -> RedisViewFuture<'a> {
        self.inner.write_health(writes)
    }

    fn write_retired_reference_evidence<'a>(
        &'a self,
        write: &'a RedisRetiredReferenceEvidenceWrite,
    ) -> RedisViewFuture<'a> {
        Box::pin(async move {
            self.inner.write_retired_reference_evidence(write).await?;
            if self
                .block_next_retired_archive_after_commit
                .swap(false, Ordering::AcqRel)
            {
                self.retired_archive_blocked.notify_one();
                std::future::pending::<()>().await;
            }
            Ok(())
        })
    }

    fn delete_asset<'a>(&'a self, delete: &'a RedisAssetDelete) -> RedisViewFuture<'a> {
        Box::pin(async move {
            if self.block_next_asset_delete.swap(false, Ordering::AcqRel) {
                self.asset_delete_blocked.notify_one();
                self.release_asset_delete.notified().await;
            }
            self.inner.delete_asset(delete).await
        })
    }

    fn write_catalog<'a>(&'a self, write: &'a RedisCatalogWrite) -> RedisViewFuture<'a> {
        self.inner.write_catalog(write)
    }

    fn write_reference_evidence_health<'a>(
        &'a self,
        write: &'a RedisReferenceEvidenceHealthWrite,
    ) -> RedisViewFuture<'a> {
        self.inner.write_reference_evidence_health(write)
    }

    fn invalidate(&self) {
        self.inner.invalidate();
    }
}

async fn wait_for_metric(
    handle: &RedisPublisherHandle,
    predicate: impl Fn(&pm_marketdata::RedisPublisherMetrics) -> bool,
) {
    timeout(Duration::from_secs(2), async {
        loop {
            if predicate(&handle.metrics()) {
                return;
            }
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("publisher metric condition timed out");
}

async fn shutdown(
    handle: RedisPublisherHandle,
    task: JoinHandle<pm_marketdata::RedisPublisherReport>,
) -> pm_marketdata::RedisPublisherReport {
    drop(handle);
    timeout(Duration::from_secs(2), task)
        .await
        .expect("publisher task did not stop")
        .expect("publisher task panicked")
}

fn parse_top(write: &RedisAssetWrite) -> Value {
    serde_json::from_str(&write.top_json).expect("top document must be valid JSON")
}

#[test]
fn publisher_rejects_top_ttl_not_above_republish_interval() {
    for top_ttl_secs in [59, 60] {
        let mut config = test_config();
        config.top_ttl = Duration::from_secs(top_ttl_secs);
        config.republish_interval = Duration::from_secs(60);
        let result = RedisPublisher::spawn(FakeRedisClient::new(true), shared_books(), config);
        assert!(matches!(
            result,
            Err(RedisPublisherConfigError::TopTtlNotAboveRepublishInterval)
        ));
    }
}

#[tokio::test]
async fn source_catalog_is_published_on_startup_and_full_resync() {
    let books = shared_books();
    let fake = FakeRedisClient::new(true);
    let mut config = test_config();
    config.top_ttl = Duration::from_secs(7);
    let (handle, task) = RedisPublisher::spawn(fake.clone(), books, config).unwrap();

    fake.wait_until(|state| !state.catalog_writes.is_empty())
        .await;
    let startup = fake
        .catalog_writes()
        .last()
        .cloned()
        .expect("startup catalog must exist");
    assert_eq!(startup.key, source_catalog_key("test-source"));
    assert_eq!(startup.ttl_seconds, Some(7));
    let document: RedisCatalogDocument =
        serde_json::from_str(&startup.json).expect("catalog must be valid JSON");
    assert_eq!(document.schema_version, REDIS_VIEW_SCHEMA_VERSION);
    assert_eq!(document.source, "test-source");
    assert_eq!(document.markets.len(), 1);
    assert_eq!(document.markets[0].condition_id, CONDITION);
    assert_eq!(document.markets[0].outcomes[0].asset_id, YES_ASSET);
    assert_eq!(document.markets[0].outcomes[1].asset_id, NO_ASSET);

    let baseline = fake.catalog_writes().len();
    let _ = handle.request_full_resync();
    fake.wait_until(|state| state.catalog_writes.len() > baseline)
        .await;
    assert!(handle.metrics().catalog_writes_succeeded >= 2);
    let report = shutdown(handle, task).await;
    assert!(!report.drain_incomplete);
    assert_eq!(report.pending_asset_intents, 0);
    assert_eq!(report.pending_retired_archives, 0);
}

#[tokio::test]
async fn retired_asset_immediately_deletes_top_snapshot_and_reference_evidence() {
    let fake = FakeRedisClient::new(true);
    let (handle, task) =
        RedisPublisher::spawn(fake.clone(), shared_books(), test_config()).unwrap();
    fake.wait_until(|state| !state.asset_writes.is_empty())
        .await;

    let _ = handle.retire_asset(YES_ASSET);
    fake.wait_until(|state| {
        state
            .asset_deletes
            .iter()
            .any(|delete| delete.top_key == asset_top_key(YES_ASSET))
    })
    .await;
    let delete = fake
        .lock()
        .asset_deletes
        .iter()
        .find(|delete| delete.top_key == asset_top_key(YES_ASSET))
        .cloned()
        .unwrap();
    assert_eq!(delete.snapshot_key, asset_snapshot_key(YES_ASSET));
    assert_eq!(
        delete.reference_evidence_key,
        pm_marketdata::asset_reference_evidence_key(YES_ASSET)
    );
    shutdown(handle, task).await;
}

#[tokio::test]
async fn retired_archive_create_exact_retry_collision_and_ttl_are_fail_closed() {
    let fake = FakeRedisClient::new(true);
    let now_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| u64::try_from(duration.as_millis()).unwrap())
        .unwrap();
    let write = RedisRetiredReferenceEvidenceWrite {
        key: retired_reference_evidence_key(YES_ASSET, "producer-a", 17),
        json: "{\"frozen\":true}".to_owned(),
        expires_at_ms: now_ms + 86_400_000,
    };

    fake.write_retired_reference_evidence(&write).await.unwrap();
    fake.write_retired_reference_evidence(&write).await.unwrap();
    {
        let state = fake.lock();
        assert_eq!(state.retired_reference_evidence.len(), 1);
        assert_eq!(state.retired_reference_evidence[&write.key], write.json);
        assert_eq!(
            state.retired_reference_evidence_expiries[&write.key],
            write.expires_at_ms
        );
        assert_eq!(state.retired_reference_evidence_attempts, 2);
    }

    let collision = RedisRetiredReferenceEvidenceWrite {
        json: "{\"frozen\":false}".to_owned(),
        ..write.clone()
    };
    let error = fake
        .write_retired_reference_evidence(&collision)
        .await
        .expect_err("same archive locator with different bytes must fail");
    assert!(error.to_string().contains("collision"));
    {
        let state = fake.lock();
        assert_eq!(state.retired_reference_evidence[&write.key], write.json);
        assert_eq!(
            state.retired_reference_evidence_expiries[&write.key],
            write.expires_at_ms
        );
        assert_eq!(state.retired_reference_evidence_attempts, 3);
    }

    let expired = RedisRetiredReferenceEvidenceWrite {
        key: retired_reference_evidence_key(YES_ASSET, "producer-a", 18),
        json: "{\"expired\":true}".to_owned(),
        expires_at_ms: now_ms,
    };
    fake.write_retired_reference_evidence(&expired)
        .await
        .expect("an expired frozen retry is a successful no-op");
    assert!(!fake
        .lock()
        .retired_reference_evidence
        .contains_key(&expired.key));
}

#[tokio::test]
async fn producer_epoch_and_revision_fence_reject_old_late_write_and_delete() {
    let fake = FakeRedisClient::new(true);
    let lifecycle_key = asset_lifecycle_key(YES_ASSET);
    let snapshot_key = asset_snapshot_key(YES_ASSET);
    let reference_evidence_key = pm_marketdata::asset_reference_evidence_key(YES_ASSET);
    let write = |producer: &str,
                 producer_epoch: u64,
                 revision: u64,
                 allow_producer_takeover: bool,
                 snapshot_json: &str| RedisAssetWrite {
        lifecycle_key: lifecycle_key.clone(),
        producer_instance_id: producer.to_owned(),
        producer_epoch,
        revision,
        allow_producer_takeover,
        top_key: asset_top_key(YES_ASSET),
        top_json: format!("{{\"producer\":\"{producer}\"}}"),
        top_ttl_seconds: Some(180),
        snapshot_key: snapshot_key.clone(),
        snapshot: Some(RedisSnapshotWrite {
            key: snapshot_key.clone(),
            json: snapshot_json.to_owned(),
            ttl_seconds: 3_600,
        }),
        reference_evidence: RedisReferenceEvidenceWrite::Delete {
            key: reference_evidence_key.clone(),
        },
    };

    fake.write_asset(&write("producer-a", 1, 10, true, "snapshot-a"))
        .await
        .unwrap();
    fake.write_asset(&write("producer-b", 2, 1, true, "snapshot-b"))
        .await
        .unwrap();
    fake.write_asset(&write("producer-a", 1, u64::MAX, false, "late-a"))
        .await
        .unwrap();
    fake.delete_asset(&RedisAssetDelete {
        lifecycle_key: lifecycle_key.clone(),
        producer_instance_id: "producer-a".to_owned(),
        producer_epoch: 1,
        revision: u64::MAX,
        allow_producer_takeover: false,
        lifecycle_ttl_seconds: 86_400,
        top_key: asset_top_key(YES_ASSET),
        snapshot_key: snapshot_key.clone(),
        reference_evidence_key,
    })
    .await
    .unwrap();

    let state = fake.lock();
    assert_eq!(state.snapshots[&snapshot_key], "snapshot-b");
    assert_eq!(state.lifecycle[&lifecycle_key].0, 2);
    assert_eq!(state.lifecycle[&lifecycle_key].2, "producer-b");
    assert!(state.asset_deletes.is_empty());
    assert_eq!(state.asset_writes.len(), 2);
}

#[tokio::test]
async fn continuous_ws_book_keeps_durable_locator_until_retirement_and_full_proof() {
    continuous_ws_book_proof(false, None).await;
}

#[tokio::test]
async fn verified_pending_successor_keeps_original_root_and_full_manifest3_proof() {
    continuous_ws_book_proof(true, None).await;
}

#[tokio::test]
async fn closed_prefix_replays_past_applied_anchor_without_rewriting_its_fence() {
    continuous_ws_book_proof(false, Some("disconnect")).await;
}

#[tokio::test]
async fn closed_prefix_records_market_resolved_frame_as_the_closure() {
    continuous_ws_book_proof(false, Some("market_resolved")).await;
}

#[tokio::test]
async fn closed_prefix_preserves_multiple_target_events_in_one_raw_frame() {
    continuous_ws_book_proof(false, Some("batch")).await;
}

#[tokio::test]
async fn closed_prefix_never_anchors_a_superseded_publication() {
    continuous_ws_book_proof(false, Some("superseded")).await;
}

#[tokio::test]
async fn unsettled_closed_prefix_does_not_block_live_publishing() {
    continuous_ws_book_proof(false, Some("unsettled")).await;
}

#[tokio::test]
async fn genesis_compound_rest_root_replays_through_real_publisher_and_scanner() {
    continuous_ws_book_proof(false, Some("genesis")).await;
}

#[tokio::test]
async fn new_fault_authority_is_recorded_and_independently_replayed_before_compound_root() {
    continuous_ws_book_proof(false, Some("genesis_new_fault")).await;
}

#[tokio::test]
async fn recovery_pending_quiet_finalize_creates_a_real_commit_root() {
    continuous_ws_book_proof(false, Some("recovery_quiet")).await;
}

#[tokio::test]
async fn target_journal_native_root_preserves_inherited_history() {
    continuous_ws_book_proof(false, Some("target")).await;
}

#[tokio::test]
async fn repeated_compound_roots_keep_one_linear_genesis_origin() {
    continuous_ws_book_proof(false, Some("repeat")).await;
}

#[tokio::test]
async fn ordinary_pending_quiet_finalize_keeps_the_existing_complete_root() {
    continuous_ws_book_proof(false, Some("normal_quiet")).await;
}

#[tokio::test]
async fn target_missing_metadata_binds_explicit_depth_to_replayed_commit_book() {
    continuous_ws_book_proof(false, Some("target_missing_metadata")).await;
}

#[tokio::test]
async fn standalone_target_publishes_ready_before_main_dependency_then_reconciles() {
    continuous_ws_book_proof(false, Some("target_standalone")).await;
}

#[tokio::test]
async fn standalone_target_without_main_dependency_can_seal_a_closed_prefix() {
    continuous_ws_book_proof(false, Some("target_standalone_seal")).await;
}

async fn continuous_ws_book_proof(pending_successor: bool, closed_mode: Option<&str>) {
    let closed_prefix = closed_mode.is_some();
    let standalone_target = matches!(
        closed_mode,
        Some("target_standalone" | "target_standalone_seal")
    );
    use pm_validator::{
        RedisServerRole, ReferenceAssetRead, ReferenceEvidenceGate, ReferenceEvidenceRedisReader,
        ReferenceRedisReadFuture,
    };
    use sha2::{Digest, Sha256};

    #[derive(Clone)]
    struct Sources {
        view: RedisAssetWrite,
        rest: OrderBookResponse,
    }
    impl pm_validator::RedisViewReader for Sources {
        fn read_view<'a>(&'a self, _: &'a str) -> pm_validator::RedisViewReadFuture<'a> {
            Box::pin(async {
                Ok(pm_validator::RedisViewPayload {
                    top_json: Some(self.view.top_json.clone()),
                    snapshot_json: self.view.snapshot.as_ref().map(|s| s.json.clone()),
                    reference_evidence_json: match &self.view.reference_evidence {
                        RedisReferenceEvidenceWrite::Set { json, .. } => Some(json.clone()),
                        _ => None,
                    },
                    retirement: None,
                })
            })
        }
    }
    impl pm_validator::RestBookReader for Sources {
        fn get_book<'a>(&'a self, _: &'a str) -> pm_validator::RestBookReadFuture<'a> {
            Box::pin(async { Ok(self.rest.clone()) })
        }
    }

    #[derive(Clone)]
    struct FrozenReader {
        gate: ReferenceEvidenceGate,
        asset: ReferenceAssetRead,
    }
    impl ReferenceEvidenceRedisReader for FrozenReader {
        fn read_role(&self) -> ReferenceRedisReadFuture<'_, RedisServerRole> {
            Box::pin(async { Ok(RedisServerRole::Primary) })
        }
        fn read_reference_gate<'a>(
            &'a self,
            _: &'a str,
        ) -> ReferenceRedisReadFuture<'a, Option<ReferenceEvidenceGate>> {
            Box::pin(async { Ok(Some(self.gate.clone())) })
        }
        fn read_retired_reference_asset<'a>(
            &'a self,
            _: &'a str,
            _: &'a str,
            _: u64,
            _: &'a str,
        ) -> ReferenceRedisReadFuture<'a, ReferenceAssetRead> {
            Box::pin(async { Ok(self.asset.clone()) })
        }
    }
    let now = || {
        u64::try_from(
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_millis(),
        )
        .unwrap()
    };
    static CASE_ID: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let case_id = CASE_ID.fetch_add(1, Ordering::Relaxed);
    let fixture_parent = closed_prefix
        .then(|| std::env::var_os("PM_CLOSED_PREFIX_PROOF_DIR"))
        .flatten();
    let base = fixture_parent
        .as_ref()
        .map_or_else(std::env::temp_dir, std::path::PathBuf::from)
        .join(format!(
            "pm-ws-book-proof-{}-{}-{case_id}",
            std::process::id(),
            now()
        ));
    tokio::fs::create_dir_all(&base).await.unwrap();
    let base = tokio::fs::canonicalize(base).await.unwrap();
    let raw_path = base.join("test-source.jsonl");
    let journal_path = base.join("test-source.reference-journal-v1.jsonl");
    let (mut recorder, raw_writer) = AsyncJsonlRecorder::create_rotating_with_run_id(
        &raw_path,
        32,
        1024 * 1024,
        "test-marketdata-1",
    )
    .await
    .unwrap();
    let (journal, journal_writer) =
        ReferenceJournalHandle::create(&journal_path, 32, recorder.status())
            .await
            .unwrap();
    let books = shared_books();
    let mut protocol = MarketWsProtocol::new_shared(
        books.clone(),
        BackoffPolicy::default(),
        Duration::from_secs(30),
    );
    protocol.install_reference_journal(journal.clone());
    protocol.on_connected(Duration::from_secs(1));
    protocol.on_subscribe_success(Duration::from_secs(2));
    let fake = FakeRedisClient::new(true);
    let mut config = test_config();
    config.coalesce_window = Duration::ZERO;
    config.heartbeat_interval = Duration::from_millis(10);
    let (handle, task) = RedisPublisher::spawn(fake.clone(), books.clone(), config).unwrap();
    protocol.set_redis_publisher(handle.clone());

    let timestamp = now() - 1_000;
    let root = signed_snapshot(YES_ASSET, &timestamp.to_string(), "0.4");
    let mut candidate = root.clone();
    candidate.timestamp = (timestamp + if pending_successor { 2 } else { 1 }).to_string();
    candidate.bids[0].size = size("13.5");
    candidate.hash = generate_orderbook_summary_hash(&candidate).unwrap();
    let mut rest_fork = candidate.clone();
    rest_fork.bids[0].size = size("14.5");
    rest_fork.hash = generate_orderbook_summary_hash(&rest_fork).unwrap();
    let mut converged = candidate.clone();
    converged.timestamp = (timestamp + if pending_successor { 3 } else { 2 }).to_string();
    converged.bids[0].size = size("15.5");
    converged.hash = generate_orderbook_summary_hash(&converged).unwrap();
    let mut root_payload = serde_json::to_value(&root).unwrap();
    root_payload["event_type"] = json!("book");
    let change = json!({"event_type":"price_change", "market":CONDITION,
        "timestamp":candidate.timestamp, "price_changes":[{"asset_id":YES_ASSET,
            "price":"0.4", "size":"13.5", "side":"BUY", "hash":candidate.hash}]});
    let mut full = serde_json::to_value(&converged).unwrap();
    full["event_type"] = json!("book");
    for field in [
        "min_order_size",
        "tick_size",
        "neg_risk",
        "last_trade_price",
    ] {
        full.as_object_mut().unwrap().remove(field);
    }
    let isolated = pm_orderbook::OrderBook::from_book_snapshot(
        &serde_json::from_value::<pm_core::types::events::BookEvent>(full.clone()).unwrap(),
    );
    assert!(isolated.verified_view().is_err());
    let timestamps = [&root.timestamp, &candidate.timestamp, &converged.timestamp];
    let mut published = Vec::new();
    let mut checked_times = Vec::new();
    let batched = closed_mode == Some("batch");
    let root_payload = if batched {
        json!([root_payload, change.clone()])
    } else {
        root_payload
    };
    for (index, payload) in [root_payload, change, full].into_iter().enumerate() {
        if pending_successor && index == 1 {
            for quantity in [json!("999"), json!(root.asks[0].size)] {
                let pending = json!({"event_type":"price_change", "market":CONDITION,
                    "timestamp":(timestamp + 1).to_string(), "price_changes":[{"asset_id":YES_ASSET,
                        "price":root.asks[0].price,"size":quantity,"side":"SELL","hash":"0".repeat(40)}]});
                let receipt = recorder
                    .try_record_with_receipt(RecordingLine::new(
                        now() * 1_000,
                        RecordingKind::WsEvent,
                        pending.clone(),
                    ))
                    .unwrap()
                    .unwrap();
                protocol.handle_recorded_json_value(pending, Some(receipt));
                assert!(matches!(
                    books.read().get(YES_ASSET).unwrap().sync_state(),
                    pm_orderbook::SyncState::Pending { .. }
                ));
                assert!(books
                    .read()
                    .get(YES_ASSET)
                    .unwrap()
                    .verified_view()
                    .is_err());
            }
        }
        if index == 0
            && (standalone_target
                || matches!(
                    closed_mode,
                    Some(
                        "genesis"
                            | "genesis_new_fault"
                            | "recovery_quiet"
                            | "target"
                            | "target_missing_metadata"
                            | "repeat"
                    )
                ))
        {
            #[derive(Clone)]
            struct SeedRest(OrderBookResponse);
            impl pm_marketdata::RestBookClient for SeedRest {
                fn get_book<'a>(
                    &'a self,
                    _: &'a str,
                ) -> std::pin::Pin<
                    Box<
                        dyn std::future::Future<
                                Output = Result<
                                    pm_marketdata::RestBookPayload,
                                    pm_marketdata::RestClientError,
                                >,
                            > + Send
                            + 'a,
                    >,
                > {
                    Box::pin(async move {
                        pm_marketdata::RestBookPayload::from_snapshot(self.0.clone())
                    })
                }
            }
            let mut seed = root.clone();
            seed.timestamp = (timestamp
                - if closed_mode == Some("recovery_quiet") {
                    0
                } else {
                    1
                })
            .to_string();
            seed.bids[0].size = size("9.5");
            seed.hash = generate_orderbook_summary_hash(&seed).unwrap();
            if closed_mode == Some("genesis_new_fault") {
                seed = root.clone();
            }
            let mut initial = seed.clone();
            initial.timestamp = (timestamp - 2).to_string();
            initial.hash = generate_orderbook_summary_hash(&initial).unwrap();
            let mut initial = serde_json::to_value(initial).unwrap();
            initial["event_type"] = json!("book");
            for key in [
                "min_order_size",
                "tick_size",
                "neg_risk",
                "last_trade_price",
            ] {
                initial.as_object_mut().unwrap().remove(key);
            }
            let receipt = recorder
                .try_record_with_receipt(RecordingLine::new(
                    now() * 1000,
                    RecordingKind::WsEvent,
                    initial.clone(),
                ))
                .unwrap()
                .unwrap();
            protocol.handle_recorded_json_value(initial, Some(receipt));
            if closed_mode == Some("genesis_new_fault") {
                protocol.handle_unsupported_transport_message("new-fault-fixture");
                let before = books.read().get(YES_ASSET).unwrap().recovery_token();
                protocol.handle_unsupported_transport_message("new-fault-fixture");
                let after = books.read().get(YES_ASSET).unwrap().recovery_token();
                assert_eq!(after.incarnation, before.incarnation);
                assert_eq!(after.revision, before.revision + 1);
            }
            assert!(!books
                .read()
                .reference_evidence(YES_ASSET)
                .unwrap()
                .lineage
                .is_complete());
            if !standalone_target {
                let mut buffered_inputs = Vec::new();
                if matches!(
                    closed_mode,
                    Some("target" | "target_missing_metadata" | "genesis_new_fault")
                ) {
                    buffered_inputs.push(
                    json!({"event_type":"last_trade_price","market":CONDITION,"asset_id":NO_ASSET,
                    "timestamp":(timestamp-1).to_string(),"price":"0.5","size":"1","side":"BUY"}),
                );
                }
                if closed_mode == Some("recovery_quiet") {
                    buffered_inputs.push(json!({"event_type":"price_change","market":CONDITION,"timestamp":root.timestamp,
                    "price_changes":[{"asset_id":YES_ASSET,"price":seed.bids[0].price,"size":seed.bids[0].size,"side":"BUY","hash":seed.hash}]}));
                    buffered_inputs.push(json!({"event_type":"price_change","market":CONDITION,"timestamp":root.timestamp,
                    "price_changes":[{"asset_id":YES_ASSET,"price":root.bids[0].price,"size":root.bids[0].size,"side":"BUY","hash":root.hash},
                        {"asset_id":YES_ASSET,"price":root.asks[0].price,"size":"999","side":"SELL","hash":root.hash}]}));
                    buffered_inputs.push(json!({"event_type":"price_change","market":CONDITION,"timestamp":root.timestamp,
                    "price_changes":[{"asset_id":YES_ASSET,"price":root.asks[0].price,"size":root.asks[0].size,"side":"SELL","hash":root.hash}]}));
                } else if closed_mode != Some("genesis_new_fault") {
                    buffered_inputs.push(json!({"event_type":"price_change", "market":CONDITION,
                    "timestamp":root.timestamp, "price_changes":[{"asset_id":YES_ASSET,"price":root.bids[0].price,
                        "size":root.bids[0].size,"side":"BUY","hash":root.hash}]}));
                }
                for buffered in buffered_inputs {
                    let receipt = recorder
                        .try_record_with_receipt(RecordingLine::new(
                            now() * 1000,
                            RecordingKind::WsEvent,
                            buffered.clone(),
                        ))
                        .unwrap()
                        .unwrap();
                    protocol.handle_recorded_json_value(buffered, Some(receipt));
                }
                protocol.drain_resync_requests();
                let token = books.read().get(YES_ASSET).unwrap().recovery_token();
                let request = pm_marketdata::ResyncRequest {
                    asset_id: YES_ASSET.to_owned(),
                    market: CONDITION.to_owned(),
                    trigger: pm_marketdata::ResyncTrigger::IntegrityFault(DirtyReason::MissingHash),
                    connection_generation: protocol.shared_connection_state().snapshot().generation,
                    recovery_token: token,
                };
                let worker = pm_marketdata::ResyncWorker::new_assuming_connected(
                    SeedRest(seed),
                    books.clone(),
                    recorder.clone(),
                    pm_marketdata::ResyncWorkerConfig {
                        max_attempts: 1,
                        ..Default::default()
                    },
                )
                .unwrap();
                let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
                tx.send(request).unwrap();
                drop(tx);
                let report = worker.run(rx).await;
                if closed_mode == Some("recovery_quiet") {
                    assert!(
                        matches!(
                            report.outcomes.as_slice(),
                            [pm_marketdata::ResyncAssetOutcome::PendingHandoff { .. }]
                        ),
                        "{report:?}"
                    );
                    assert!(!books
                        .read()
                        .reference_evidence(YES_ASSET)
                        .unwrap()
                        .lineage
                        .is_complete());
                    assert_eq!(protocol.finalize_quiet_batches(Duration::ZERO), 1);
                } else {
                    assert!(
                        matches!(
                            report.outcomes.as_slice(),
                            [pm_marketdata::ResyncAssetOutcome::Synced { .. }]
                        ),
                        "{report:?}"
                    );
                }
            }
            let first_recovery = books.read().reference_evidence(YES_ASSET).unwrap().lineage;
            if closed_mode == Some("genesis_new_fault") {
                assert!(
                    first_recovery
                        .replay_dependency
                        .as_ref()
                        .unwrap()
                        .origin_causal_seq
                        < first_recovery.root_causal_seq.unwrap()
                );
            }
            if closed_mode == Some("repeat") {
                for payload in [
                    json!({"event_type":"tick_size_change","market":CONDITION,"asset_id":YES_ASSET,"timestamp":root.timestamp,"old_tick_size":"0.01","new_tick_size":"0.01"}),
                    json!({"event_type":"price_change","market":CONDITION,"timestamp":root.timestamp,"price_changes":[{"asset_id":YES_ASSET,"price":root.bids[0].price,"size":root.bids[0].size,"side":"BUY","hash":root.hash}]}),
                ] {
                    let receipt = recorder
                        .try_record_with_receipt(RecordingLine::new(
                            now() * 1000,
                            RecordingKind::WsEvent,
                            payload.clone(),
                        ))
                        .unwrap()
                        .unwrap();
                    protocol.handle_recorded_json_value(payload, Some(receipt));
                }
                let book = books.read().get(YES_ASSET).unwrap().clone();
                let request = pm_marketdata::ResyncRequest {
                    asset_id: YES_ASSET.to_owned(),
                    market: CONDITION.to_owned(),
                    trigger: pm_marketdata::ResyncTrigger::IntegrityFault(DirtyReason::MissingHash),
                    connection_generation: protocol.shared_connection_state().snapshot().generation,
                    recovery_token: book.recovery_token(),
                };
                let worker = pm_marketdata::ResyncWorker::new_assuming_connected(
                    SeedRest(root.clone()),
                    books.clone(),
                    recorder.clone(),
                    pm_marketdata::ResyncWorkerConfig {
                        max_attempts: 1,
                        ..Default::default()
                    },
                )
                .unwrap();
                let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
                tx.send(request).unwrap();
                drop(tx);
                let report = worker.run(rx).await;
                assert!(
                    matches!(
                        report.outcomes.as_slice(),
                        [pm_marketdata::ResyncAssetOutcome::Synced { .. }]
                    ),
                    "{report:?}"
                );
                let next = books.read().reference_evidence(YES_ASSET).unwrap().lineage;
                assert!(next.root_causal_seq > first_recovery.root_causal_seq);
                assert_eq!(
                    next.replay_dependency.as_ref().unwrap().origin_causal_seq,
                    first_recovery
                        .replay_dependency
                        .as_ref()
                        .unwrap()
                        .origin_causal_seq
                );
            }
            if standalone_target
                || matches!(closed_mode, Some("target" | "target_missing_metadata"))
            {
                #[derive(Clone)]
                struct TargetFrame(String);
                impl pm_marketdata::TargetSnapshotClient for TargetFrame {
                    fn fetch_snapshot<'a>(
                        &'a self,
                        _: &'a str,
                        _: &'a str,
                    ) -> std::pin::Pin<
                        Box<
                            dyn std::future::Future<
                                    Output = Result<
                                        pm_core::types::events::BookEvent,
                                        pm_marketdata::TargetRefreshError,
                                    >,
                                > + Send
                                + 'a,
                        >,
                    > {
                        Box::pin(async { panic!("use recorded source") })
                    }
                    fn fetch_recorded_snapshot<'a>(
                        &'a self,
                        _: &'a str,
                        _: &'a str,
                        generation: u64,
                    ) -> std::pin::Pin<
                        Box<
                            dyn std::future::Future<
                                    Output = Result<
                                        pm_marketdata::target_refresh::RecordedTargetSnapshot,
                                        pm_marketdata::TargetRefreshError,
                                    >,
                                > + Send
                                + 'a,
                        >,
                    > {
                        Box::pin(async move {
                            let value: Value = serde_json::from_str(&self.0).unwrap();
                            Ok(pm_marketdata::target_refresh::RecordedTargetSnapshot {
                                snapshot: serde_json::from_value(value[0].clone()).unwrap(),
                                context: Some(pm_orderbook::recorded::TargetFrameContext {
                                    attempt_id: 1,
                                    connection_generation: generation,
                                    recv_ts_us: SystemTime::now()
                                        .duration_since(UNIX_EPOCH)
                                        .unwrap()
                                        .as_micros()
                                        as u64,
                                    frame_ordinal: 1,
                                    event_ordinal: 0,
                                    frame_text: self.0.clone(),
                                }),
                            })
                        })
                    }
                }
                if !standalone_target {
                    protocol.on_disconnected(Duration::from_secs(4));
                    protocol.on_connected(Duration::from_secs(5));
                    protocol.on_subscribe_success(Duration::from_secs(6));
                }
                let book = books.read().get(YES_ASSET).unwrap().clone();
                let mut value = serde_json::to_value(&root).unwrap();
                value["event_type"] = json!("book");
                if closed_mode == Some("target_missing_metadata") {
                    for field in [
                        "min_order_size",
                        "tick_size",
                        "neg_risk",
                        "last_trade_price",
                    ] {
                        value.as_object_mut().unwrap().remove(field);
                    }
                }
                let request = pm_marketdata::TargetRefreshRequest {
                    asset_id: YES_ASSET.to_owned(),
                    market: CONDITION.to_owned(),
                    connection_generation: protocol.shared_connection_state().snapshot().generation,
                    cause: pm_marketdata::TargetRefreshCause::AmbiguousResyncCutoff {
                        snapshot_timestamp: root.timestamp.clone(),
                        snapshot_hash: root.hash.clone(),
                    },
                    floor: pm_marketdata::TargetRefreshFloor::ObservedWatermark {
                        timestamp: book.resync_observed_watermark().unwrap().to_owned(),
                    },
                    recovery_token: book.recovery_token(),
                };
                let worker = pm_marketdata::TargetRefreshWorker::new(
                    TargetFrame(serde_json::to_string(&json!([value])).unwrap()),
                    books.clone(),
                    protocol.shared_connection_state(),
                )
                .with_ingress_status(recorder.status())
                .with_redis_publisher(handle.clone());
                let (tx, rx) = tokio::sync::mpsc::channel(1);
                tx.send(request).await.unwrap();
                drop(tx);
                assert_eq!(worker.run(rx).await.succeeded, 1);
                let next = books.read().reference_evidence(YES_ASSET).unwrap().lineage;
                assert!(matches!(
                    next.root_input,
                    Some(pm_orderbook::recorded::ReferenceRootInput::JournalCommit { .. })
                ));
                assert_eq!(next.root_raw_record_id, None);
                if standalone_target {
                    assert!(next.is_journal_only());
                    assert_eq!(
                        next.replay_dependency.as_ref().unwrap().origin_causal_seq,
                        next.root_causal_seq.unwrap()
                    );
                    assert_eq!(next.max_raw_record_id, None);
                } else {
                    assert_eq!(
                        next.replay_dependency.as_ref().unwrap().origin_causal_seq,
                        first_recovery
                            .replay_dependency
                            .as_ref()
                            .unwrap()
                            .origin_causal_seq
                    );
                }
            }
            let evidence = books.read().reference_evidence(YES_ASSET).unwrap();
            assert!(evidence.lineage.is_complete(), "{:?}", evidence.lineage);
            if !standalone_target {
                assert!(
                    evidence
                        .lineage
                        .replay_dependency
                        .as_ref()
                        .unwrap()
                        .origin_causal_seq
                        < evidence.lineage.root_causal_seq.unwrap()
                );
            }
            assert_eq!(
                books
                    .read()
                    .get(YES_ASSET)
                    .unwrap()
                    .calculate_hash()
                    .unwrap(),
                root.hash
            );
            let _ = handle.notify_asset(YES_ASSET, RedisPublishChange::BookChanged);
        } else if index == 1 && closed_mode == Some("normal_quiet") {
            let previous_root = books
                .read()
                .reference_evidence(YES_ASSET)
                .unwrap()
                .lineage
                .root_causal_seq;
            for payload in [
                json!({"event_type":"price_change","market":CONDITION,"timestamp":candidate.timestamp,"price_changes":[
                    {"asset_id":YES_ASSET,"price":candidate.bids[0].price,"size":candidate.bids[0].size,"side":"BUY","hash":candidate.hash},
                    {"asset_id":YES_ASSET,"price":candidate.asks[0].price,"size":"999","side":"SELL","hash":candidate.hash}]}),
                json!({"event_type":"price_change","market":CONDITION,"timestamp":candidate.timestamp,"price_changes":[
                    {"asset_id":YES_ASSET,"price":candidate.asks[0].price,"size":candidate.asks[0].size,"side":"SELL","hash":candidate.hash}]}),
            ] {
                let receipt = recorder
                    .try_record_with_receipt(RecordingLine::new(
                        now() * 1000,
                        RecordingKind::WsEvent,
                        payload.clone(),
                    ))
                    .unwrap()
                    .unwrap();
                protocol.handle_recorded_json_value(payload, Some(receipt));
            }
            assert!(matches!(
                books.read().get(YES_ASSET).unwrap().sync_state(),
                SyncState::Pending { .. }
            ));
            assert!(books
                .read()
                .reference_evidence(YES_ASSET)
                .unwrap()
                .lineage
                .is_complete());
            assert_eq!(protocol.finalize_quiet_batches(Duration::ZERO), 1);
            assert_eq!(
                books
                    .read()
                    .reference_evidence(YES_ASSET)
                    .unwrap()
                    .lineage
                    .root_causal_seq,
                previous_root
            );
        } else if !(batched && index == 1) {
            let receipt = recorder
                .try_record_with_receipt(RecordingLine::new(
                    now() * 1_000,
                    RecordingKind::WsEvent,
                    payload.clone(),
                ))
                .unwrap()
                .unwrap();
            protocol.handle_recorded_json_value(payload, Some(receipt));
        }
        if batched && index == 0 {
            continue;
        }
        fake.wait_until(|state| {
            state.asset_writes.iter().any(|write| {
                write.top_key == asset_top_key(YES_ASSET)
                    && parse_top(write)["timestamp"] == *timestamps[index]
                    && match &write.reference_evidence {
                        RedisReferenceEvidenceWrite::Set { json, .. } => {
                            serde_json::from_str::<Value>(json).unwrap()["lineage"]
                                ["root_causal_seq"]
                                .as_u64()
                                == books
                                    .read()
                                    .reference_evidence(YES_ASSET)
                                    .unwrap()
                                    .lineage
                                    .root_causal_seq
                        }
                        _ => false,
                    }
                    && matches!(
                        write.reference_evidence,
                        RedisReferenceEvidenceWrite::Set { .. }
                    )
            })
        })
        .await;
        published.push(
            fake.asset_writes_for(&asset_top_key(YES_ASSET))
                .into_iter()
                .rev()
                .find(|write| {
                    parse_top(write)["timestamp"] == *timestamps[index]
                        && match &write.reference_evidence {
                            RedisReferenceEvidenceWrite::Set { json, .. } => {
                                serde_json::from_str::<Value>(json).unwrap()["lineage"]
                                    ["root_causal_seq"]
                                    .as_u64()
                                    == books
                                        .read()
                                        .reference_evidence(YES_ASSET)
                                        .unwrap()
                                        .lineage
                                        .root_causal_seq
                            }
                            _ => false,
                        }
                        && matches!(
                            write.reference_evidence,
                            RedisReferenceEvidenceWrite::Set { .. }
                        )
                })
                .unwrap(),
        );
        if index == 0 && standalone_target {
            let root_lineage = books.read().reference_evidence(YES_ASSET).unwrap().lineage;
            assert!(root_lineage.is_journal_only());
            assert_eq!(root_lineage.max_raw_record_id, None);
            assert_eq!(root_lineage.root_raw_record_id, None);
            if closed_mode == Some("target_standalone_seal") {
                let root_seq = root_lineage.root_causal_seq.unwrap();
                protocol.on_disconnected(Duration::from_secs(9));
                let key = pm_marketdata::closed_reference_evidence_key(
                    YES_ASSET,
                    "test-marketdata-1",
                    root_seq,
                );
                fake.wait_until(|state| state.retired_reference_evidence.contains_key(&key))
                    .await;
                let archive: Value =
                    serde_json::from_str(&fake.lock().retired_reference_evidence[&key]).unwrap();
                assert!(archive["prefix"]["max_raw_record_id"].is_null());
                assert_eq!(archive["prefix"]["root_input"]["kind"], "journal_commit");
                drop(protocol);
                shutdown(handle, task).await;
                journal.shutdown().await.unwrap();
                journal_writer.await.unwrap().unwrap();
                drop(recorder);
                raw_writer.await.unwrap().unwrap();
                tokio::fs::remove_dir_all(base).await.unwrap();
                return;
            }
        }
        let published_at = parse_top(published.last().unwrap())["published_at_ms"]
            .as_u64()
            .unwrap();
        let ahead_ms = published_at.saturating_sub(now());
        assert!(
            ahead_ms < 1_000,
            "publisher timestamp unexpectedly far in the future"
        );
        sleep(Duration::from_millis(ahead_ms + 1)).await;
        checked_times.push(now());
        sleep(Duration::from_millis(2)).await;
    }
    if batched {
        published.insert(0, published[0].clone());
        checked_times.insert(0, checked_times[0]);
    }
    let lineage = books.read().reference_evidence(YES_ASSET).unwrap().lineage;
    let original_root = lineage.root_causal_seq.unwrap();
    let RedisReferenceEvidenceWrite::Set {
        json: first_evidence,
        ..
    } = &published[0].reference_evidence
    else {
        panic!("root evidence must be published");
    };
    assert_eq!(
        original_root,
        serde_json::from_str::<Value>(first_evidence).unwrap()["lineage"]["root_causal_seq"]
    );
    let candidate_snapshot: pm_validator::ViewSnapshotDocument =
        serde_json::from_str(&published[1].snapshot.as_ref().unwrap().json).unwrap();
    let convergence_version = parse_top(&published[2])["view_version"].as_u64().unwrap();
    let validation_run = if closed_prefix {
        format!("{}-4242", checked_times[1])
    } else {
        "validation-run".to_owned()
    };
    let raw_status = recorder.status();
    let unsettled = (closed_mode == Some("unsettled")).then(|| raw_status.ingress_guard());
    if closed_prefix {
        // Advance the true lineage after the latest Applied anchor, then close synchronously.
        // The publisher cannot cache T in between these two operations on this test runtime.
        let mut tail = converged.clone();
        tail.timestamp = (tail.timestamp.parse::<u64>().unwrap() + 1).to_string();
        tail.bids[0].size = size("16.5");
        tail.hash = generate_orderbook_summary_hash(&tail).unwrap();
        let mut payload = serde_json::to_value(tail).unwrap();
        payload["event_type"] = json!("book");
        let receipt = recorder
            .try_record_with_receipt(RecordingLine::new(
                now() * 1_000,
                RecordingKind::WsEvent,
                payload.clone(),
            ))
            .unwrap()
            .unwrap();
        protocol.handle_recorded_json_value(payload, Some(receipt));
        if closed_mode == Some("superseded") {
            let lifecycle_key = asset_lifecycle_key(YES_ASSET);
            let (previous, attempts, failures) = {
                let mut state = fake.lock();
                let previous = state.lifecycle.insert(
                    lifecycle_key.clone(),
                    (u64::MAX, 1, "newer-producer".to_owned()),
                );
                (
                    previous,
                    state.asset_attempts,
                    handle.metrics().publish_failures,
                )
            };
            fake.wait_until(|state| state.asset_attempts > attempts)
                .await;
            assert_eq!(handle.metrics().publish_failures, failures);
            let mut state = fake.lock();
            state.lifecycle.remove(&lifecycle_key);
            if let Some(previous) = previous {
                state.lifecycle.insert(lifecycle_key, previous);
            }
        }
        if closed_mode == Some("market_resolved") {
            let payload = json!({"event_type":"market_resolved", "id":"resolved-fixture", "market":CONDITION,
                "assets_ids":[YES_ASSET, NO_ASSET], "winning_asset_id":YES_ASSET,
                "winning_outcome":"Yes", "timestamp":now().to_string()});
            let receipt = recorder
                .try_record_with_receipt(RecordingLine::new(
                    now() * 1_000,
                    RecordingKind::WsEvent,
                    payload.clone(),
                ))
                .unwrap()
                .unwrap();
            protocol.handle_recorded_json_value(payload, Some(receipt));
        } else {
            protocol.on_disconnected(Duration::from_secs(3));
        }
        if let Some(ingress) = unsettled {
            // A never-settled seal is evidence work, not a Redis outage. Ordinary
            // materialized state/health must keep progressing while it is pending.
            let failures = handle.metrics().publish_failures;
            let writes = fake.lock().asset_writes.len();
            let health = fake.lock().health_attempts;
            sleep(Duration::from_millis(300)).await; // longer than operation_timeout
            assert!(fake.lock().asset_writes.len() > writes);
            assert!(fake.lock().health_attempts > health);
            assert!(fake.lock().retired_reference_evidence.is_empty());
            assert_eq!(handle.metrics().publish_failures, failures);
            drop(ingress);
        }
    } else {
        protocol
            .apply_subscription_diff(&SubscriptionDiff {
                removed: vec![market()],
                ..SubscriptionDiff::default()
            })
            .unwrap();
    }
    let key = if closed_prefix {
        pm_marketdata::closed_reference_evidence_key(YES_ASSET, "test-marketdata-1", original_root)
    } else {
        retired_reference_evidence_key(YES_ASSET, "test-marketdata-1", original_root)
    };
    fake.wait_until(|state| state.retired_reference_evidence.contains_key(&key))
        .await;
    let archived_json = fake.lock().retired_reference_evidence[&key].clone();
    let archive: Value = serde_json::from_str(&archived_json).unwrap();
    let archived_at_ms = if closed_prefix {
        archive["seal"]["archived_at_ms"].as_u64().unwrap()
    } else {
        archive["archived_at_ms"].as_u64().unwrap()
    };
    let materialized = if closed_prefix {
        &archive["anchor"]
    } else {
        &archive
    };
    let closed_metadata = if closed_prefix {
        let mut value = archive.clone();
        value.as_object_mut().unwrap().remove("anchor");
        value["payload_sha256"] = json!(format!("{:x}", Sha256::digest(archived_json.as_bytes())));
        Some(serde_json::from_value(value).unwrap())
    } else {
        None
    };

    fake.wait_until(|state| {
        state.reference_evidence_health_writes.iter().any(|write| {
            let gate: Value = serde_json::from_str(&write.json).unwrap();
            gate["state"] == "ready"
                && gate["published_at_ms"].as_u64().unwrap_or(0) >= archived_at_ms
        })
    })
    .await;
    let reader = FrozenReader {
        gate: serde_json::from_str(
            &fake
                .lock()
                .reference_evidence_health_writes
                .last()
                .unwrap()
                .json,
        )
        .unwrap(),
        asset: ReferenceAssetRead {
            closed_prefix: closed_metadata,
            top: Some(serde_json::from_str(materialized["top_json"].as_str().unwrap()).unwrap()),
            snapshot: Some(
                serde_json::from_str(materialized["snapshot_json"].as_str().unwrap()).unwrap(),
            ),
            evidence: Some(
                serde_json::from_str(materialized["reference_evidence_json"].as_str().unwrap())
                    .unwrap(),
            ),
            retired_archive: (!closed_prefix).then(|| {
                pm_validator::ReferenceRetiredArchiveIdentity {
                    schema_version: 1,
                    source: "test-source".to_owned(),
                    producer_instance_id: "test-marketdata-1".to_owned(),
                    archived_at_ms: archive["archived_at_ms"].as_u64().unwrap(),
                    view_version: archive["view_version"].as_u64().unwrap(),
                    root_causal_seq: original_root,
                    payload_sha256: format!("{:x}", Sha256::digest(archived_json.as_bytes())),
                }
            }),
        },
    };
    let ahead_ms = reader.gate.published_at_ms.saturating_sub(now());
    assert!(ahead_ms < 1_000);
    sleep(Duration::from_millis(ahead_ms + 1)).await;
    let request = pm_validator::ReferenceForkProofRequest {
        source: "test-source".to_owned(),
        expected_producer_instance_id: "test-marketdata-1".to_owned(),
        expected_root_causal_seq: original_root,
        evidence_root: base.clone(),
        max_scan_bytes: 1_000_000,
        gate_freshness_ms: 90_000,
        observation: pm_validator::ReferenceForkObservation {
            asset_id: YES_ASSET.to_owned(),
            condition_id: CONDITION.to_owned(),
            checked_at_ms: checked_times[1],
            ws_timestamp: candidate.timestamp.clone(),
            ws_hash: candidate.hash.clone(),
            view_version: candidate_snapshot.view_version,
            candidate_snapshot_published_at_ms: candidate_snapshot.published_at_ms,
            candidate_verified_ws_hash_chain: candidate_snapshot.verified_ws_hash_chain.clone(),
            rest_book: rest_fork.clone(),
        },
        convergence: pm_validator::ReferenceForkConvergence {
            validation_event_id: format!("{validation_run}:2"),
            validation_sequence: 2,
            validation_round: 2,
            checked_at_ms: checked_times[2],
            view_version: convergence_version,
            rest_book: converged.clone(),
        },
    };
    let attempt = pm_validator::prove_reference_fork(&reader, request.clone()).await;
    assert!(attempt.file_scan_started, "{attempt:?}");
    let pm_validator::ReferenceForkProofResult::Verification(
        pm_validator::ReferenceForkVerification::Reconciled(proof),
    ) = attempt.result
    else {
        panic!("real publisher/journal/raw retirement proof failed: {attempt:?}");
    };
    assert_eq!(proof.root_causal_seq, original_root);
    assert_eq!(Some(proof.convergence_causal_seq), lineage.tail_causal_seq);
    assert_eq!(proof.evidence_manifest.schema_version, 5);
    if matches!(
        closed_mode,
        Some("genesis" | "target" | "target_missing_metadata" | "target_standalone")
    ) {
        let original_bytes = tokio::fs::read(&journal_path).await.unwrap();
        let original_rows: Vec<Value> = original_bytes
            .split(|b| *b == b'\n')
            .filter(|v| !v.is_empty())
            .map(|line| serde_json::from_slice(line).unwrap())
            .collect();
        let mutations: &[&str] = if closed_mode == Some("genesis") {
            &[
                "empty_actions",
                "wrong_operator",
                "late_commit",
                "self_origin",
                "legacy_downgrade",
                "missing_step",
                "fake_genesis",
            ]
        } else {
            &[
                "empty_actions",
                "wrong_operator",
                "target_depth",
                "target_missing_context",
                "target_wrong_ordinal",
            ]
        };
        for mutation in mutations {
            let mut rows = original_rows.clone();
            let c = rows
                .iter()
                .position(|r| r["causal_seq"].as_u64() == Some(proof.root_causal_seq))
                .unwrap();
            match *mutation {
                "empty_actions" => rows[c]["replay_actions"] = json!([]),
                "wrong_operator" => {
                    rows[c]["replay_actions"] = json!([{"kind":"begin_resync","epoch":"0"}])
                }
                "late_commit" => rows[c]["mutation_started_at_ms"] = json!(checked_times[1] + 1),
                "self_origin" => rows[c]["bootstrap_origin"] = json!(proof.root_causal_seq),
                "legacy_downgrade" => rows[c]["schema_version"] = json!(2),
                "missing_step" => {
                    let i = rows
                        .iter()
                        .position(|r| {
                            r["asset_id"] == YES_ASSET
                                && r["source"] == "ws_price_change"
                                && r["causal_seq"].as_u64().unwrap() < proof.root_causal_seq
                        })
                        .unwrap();
                    rows.remove(i);
                }
                "fake_genesis" => {
                    let i = rows
                        .iter()
                        .position(|r| {
                            r["asset_id"] == YES_ASSET
                                && r["source"] == "ws_continuity_barrier"
                                && r["causal_seq"].as_u64().unwrap() < proof.root_causal_seq
                        })
                        .unwrap();
                    rows[i]["source"] = json!("asset_genesis");
                    rows[i]["disposition"] = json!("bootstrap_origin");
                    rows[i]["replay_actions"] = json!([{"kind":"pristine_empty"}]);
                }
                "target_missing_context" => {
                    rows[c].as_object_mut().unwrap().remove("context");
                }
                "target_wrong_ordinal" => rows[c]["context"]["value"]["event_ordinal"] = json!(999),
                "target_depth" => {
                    let mut frame: Value = serde_json::from_str(
                        rows[c]["context"]["value"]["frame_text"].as_str().unwrap(),
                    )
                    .unwrap();
                    frame[0]["bids"][0]["size"] = json!("999");
                    rows[c]["context"]["value"]["frame_text"] =
                        json!(serde_json::to_string(&frame).unwrap());
                }
                _ => unreachable!(),
            }
            let mut bytes = Vec::new();
            for row in rows {
                serde_json::to_writer(&mut bytes, &row).unwrap();
                bytes.push(b'\n');
            }
            tokio::fs::write(&journal_path, bytes).await.unwrap();
            let rejected = pm_validator::prove_reference_fork(&reader, request.clone()).await;
            tokio::fs::write(&journal_path, &original_bytes)
                .await
                .unwrap();
            assert!(
                !matches!(
                    rejected.result,
                    pm_validator::ReferenceForkProofResult::Verification(
                        pm_validator::ReferenceForkVerification::Reconciled(_)
                    )
                ),
                "accepted actual-journal {mutation}: {rejected:?}"
            );
        }
    }

    if closed_prefix {
        let anchor = reader.asset.evidence.as_ref().unwrap();
        let closed = reader.asset.closed_prefix.as_ref().unwrap();
        assert_eq!(anchor.view_version, convergence_version);
        assert!(anchor.ingress_fence.started_at_ms <= checked_times[2]);
        assert!(anchor.lineage.tail_causal_seq < closed.prefix.tail_causal_seq);
        assert!(closed.closure.mutation_started_at_ms.unwrap() > checked_times[2]);
        assert_ne!(proof.evidence_tail_hash, anchor.last_verified_hash);
        assert_eq!(
            proof.evidence_tail_causal_seq,
            closed.prefix.tail_causal_seq.unwrap()
        );
        assert!(fake.lock().asset_deletes.is_empty());
        if closed_mode == Some("disconnect") {
            for mutation in [
                "missing_clock",
                "equal_clock",
                "wrong_scope",
                "wrong_before",
                "early_anchor",
                "wrong_gate",
            ] {
                let mut invalid = reader.clone();
                let closed = invalid.asset.closed_prefix.as_mut().unwrap();
                match mutation {
                    "missing_clock" => closed.closure.mutation_started_at_ms = None,
                    "equal_clock" => closed.closure.mutation_started_at_ms = Some(checked_times[2]),
                    "wrong_scope" => closed.condition_id = "other-market".to_owned(),
                    "wrong_before" => closed.closure.before.recovery_revision += 1,
                    "early_anchor" => {
                        let before_fence = invalid
                            .asset
                            .evidence
                            .as_ref()
                            .unwrap()
                            .ingress_fence
                            .started_at_ms
                            - 1;
                        invalid.asset.top.as_mut().unwrap().published_at_ms = before_fence;
                        invalid.asset.snapshot.as_mut().unwrap().published_at_ms = before_fence;
                        invalid.asset.evidence.as_mut().unwrap().published_at_ms = before_fence;
                    }
                    "wrong_gate" => invalid.gate.global_invalidation_epoch += 1,
                    _ => unreachable!(),
                }
                let failed = pm_validator::prove_reference_fork(&invalid, request.clone()).await;
                assert!(
                    !matches!(
                        failed.result,
                        pm_validator::ReferenceForkProofResult::Verification(
                            pm_validator::ReferenceForkVerification::Reconciled(_)
                        )
                    ),
                    "accepted {mutation}: {failed:?}"
                );
            }
            let original_journal = tokio::fs::read(&journal_path).await.unwrap();
            let mut rows: Vec<Value> = original_journal
                .split(|byte| *byte == b'\n')
                .filter(|line| !line.is_empty())
                .map(|line| serde_json::from_slice(line).unwrap())
                .collect();
            let root_row = rows
                .iter_mut()
                .find(|row| row["causal_seq"] == original_root)
                .unwrap();
            root_row["context"]["value"]["frame_ordinal"] = json!(0);
            let invalid_journal: Vec<u8> = rows
                .iter()
                .flat_map(|row| {
                    let mut bytes = serde_json::to_vec(row).unwrap();
                    bytes.push(b'\n');
                    bytes
                })
                .collect();
            tokio::fs::write(&journal_path, invalid_journal)
                .await
                .unwrap();
            let failed = pm_validator::prove_reference_fork(&reader, request.clone()).await;
            tokio::fs::write(&journal_path, original_journal)
                .await
                .unwrap();
            assert!(
                !matches!(
                    failed.result,
                    pm_validator::ReferenceForkProofResult::Verification(
                        pm_validator::ReferenceForkVerification::Reconciled(_)
                    )
                ),
                "accepted zero WS frame: {failed:?}"
            );
        }
        let mut history = pm_validator::HistoryTracker::new(&validation_run, checked_times[1]);
        let mut tracker =
            pm_validator::ReferenceForkTracker::new(&validation_run, checked_times[1]);
        let mut raw_sidecar = pm_validator::JsonlWriter::new(Vec::new());
        let mut reference_sidecar = pm_validator::JsonlWriter::new(Vec::new());
        let mut original = None;
        for (offset, rest) in [rest_fork, converged].into_iter().enumerate() {
            let round = offset as u64 + 1;
            let sources = Sources {
                view: published[offset + 1].clone(),
                rest,
            };
            let inspection = pm_validator::MirrorValidator::new(
                sources.clone(),
                sources,
                pm_validator::ValidatorConfig::default(),
            )
            .unwrap()
            .inspect_asset_at(YES_ASSET, checked_times[offset + 1])
            .await;
            history.begin_round(
                round,
                inspection.outcome.checked_at_ms,
                vec![YES_ASSET.to_owned()],
                true,
            );
            let event = history.record(round, inspection.outcome.clone());
            raw_sidecar.write_record(&event).unwrap();
            history.complete_round(round, inspection.outcome.checked_at_ms);
            if offset == 0 {
                let candidate = tracker
                    .observe_validation(&event, &inspection, inspection.outcome.checked_at_ms)
                    .unwrap()
                    .unwrap();
                reference_sidecar.write_record(&candidate).unwrap();
                original = Some(candidate);
            }
        }
        let original = original.unwrap();
        let decided_at_ms = proof.evidence_manifest.verified_at_ms;
        if matches!(
            closed_mode,
            Some("target" | "target_missing_metadata" | "target_standalone")
        ) {
            for mutation in [
                "target_depth",
                "commit_depth",
                "missing_commit_book",
                "legacy_manifest",
            ] {
                let mut bad = (*proof).clone();
                match mutation {
                    "target_depth" => {
                        let c = &mut bad
                            .evidence_manifest
                            .recovery_root
                            .as_mut()
                            .unwrap()
                            .commit_record;
                        let mut frame: Value = serde_json::from_str(
                            c["context"]["value"]["frame_text"].as_str().unwrap(),
                        )
                        .unwrap();
                        frame[0]["bids"][0]["size"] = json!("999");
                        c["context"]["value"]["frame_text"] =
                            json!(serde_json::to_string(&frame).unwrap());
                    }
                    "commit_depth" => {
                        bad.evidence_manifest
                            .recovery_root
                            .as_mut()
                            .unwrap()
                            .commit_book
                            .bids[0]
                            .size = size("999")
                    }
                    "missing_commit_book" => bad.evidence_manifest.recovery_root = None,
                    "legacy_manifest" => {
                        bad.evidence_manifest.schema_version = 4;
                        bad.evidence_manifest.recovery_root = None;
                    }
                    _ => unreachable!(),
                }
                assert!(
                    matches!(
                        tracker.record_reconciliation(
                            &original.candidate_id,
                            decided_at_ms,
                            pm_validator::ReferenceForkStatus::Reconciled,
                            vec!["independent_upstream_reference_fork_proof".to_owned()],
                            Some(bad)
                        ),
                        Err(pm_validator::ReferenceForkTrackError::InvalidProof)
                    ),
                    "pure/report accepted {mutation}"
                );
            }
        }
        let decision = tracker
            .record_reconciliation(
                &original.candidate_id,
                decided_at_ms,
                pm_validator::ReferenceForkStatus::Reconciled,
                vec!["independent_upstream_reference_fork_proof".to_owned()],
                Some((*proof).clone()),
            )
            .unwrap();
        reference_sidecar.write_record(&decision).unwrap();
        let summary = history.summary(decided_at_ms, 2, pm_validator::ReportKind::Final);
        raw_sidecar.write_record(&summary).unwrap();
        let reference_summary = tracker.summary(&summary, decided_at_ms);
        assert!(reference_summary.acceptance_v2.as_ref().unwrap().pass);
        reference_sidecar.write_record(&reference_summary).unwrap();
        if let Some(parent) = &fixture_parent {
            tokio::fs::write(base.join("validation.jsonl"), raw_sidecar.into_inner())
                .await
                .unwrap();
            tokio::fs::write(
                base.join("reference-fork.jsonl"),
                reference_sidecar.into_inner(),
            )
            .await
            .unwrap();
            tokio::fs::write(
                base.join("fixture.json"),
                serde_json::to_vec_pretty(&json!({
                    "case": closed_mode, "candidate": original, "proof": proof, "decided_at_ms": decided_at_ms,
                    "archive": archive,
                }))
                .unwrap(),
            )
            .await
            .unwrap();
            tokio::fs::write(
                std::path::PathBuf::from(parent).join("latest.json"),
                serde_json::to_vec(&json!({"root":base})).unwrap(),
            )
            .await
            .unwrap();
        }
    } else {
        assert!(fake
            .lock()
            .asset_deletes
            .iter()
            .any(|delete| delete.top_key == asset_top_key(YES_ASSET)));
    }
    drop(protocol);
    shutdown(handle, task).await;
    journal.shutdown().await.unwrap();
    journal_writer.await.unwrap().unwrap();
    drop(recorder);
    raw_writer.await.unwrap().unwrap();
    if fixture_parent.is_none() {
        tokio::fs::remove_dir_all(base).await.unwrap();
    }
}

#[tokio::test]
async fn retirement_archive_waits_for_settle_and_raw_drain_then_retries_exact_frozen_bytes() {
    let unique = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let base = std::env::temp_dir().join(format!(
        "pm-redis-retired-archive-{}-{unique}",
        std::process::id()
    ));
    let raw_path = base.with_extension("jsonl");
    let journal_path = base.with_extension("causal.jsonl");
    let (mut recorder, raw_writer) = AsyncJsonlRecorder::create_rotating_with_run_id(
        &raw_path,
        32,
        1024 * 1024,
        "test-marketdata-1",
    )
    .await
    .unwrap();
    let raw_status = recorder.status();
    let (journal, journal_writer) =
        ReferenceJournalHandle::create(&journal_path, 32, raw_status.clone())
            .await
            .unwrap();

    let books = shared_books();
    let mut protocol = MarketWsProtocol::new_shared(
        books.clone(),
        BackoffPolicy::default(),
        Duration::from_secs(30),
    );
    protocol.install_reference_journal(journal.clone());
    protocol.on_connected(Duration::from_secs(1));
    protocol.on_subscribe_success(Duration::from_secs(2));
    let mut payload = serde_json::to_value(signed_snapshot(YES_ASSET, "100", "0.4")).unwrap();
    payload
        .as_object_mut()
        .unwrap()
        .insert("event_type".to_owned(), Value::String("book".to_owned()));
    let receipt = recorder
        .try_record_with_receipt(RecordingLine::new(
            1,
            RecordingKind::WsEvent,
            payload.clone(),
        ))
        .unwrap()
        .unwrap();
    let _ = protocol.handle_recorded_json_value(payload, Some(receipt));

    let blocking = BlockingRedisClient::new();
    let fake = blocking.inner.clone();
    let mut config = test_config();
    config.coalesce_window = Duration::ZERO;
    config.retired_reference_evidence_settle_delay = Duration::from_millis(80);
    config.operation_timeout = Duration::from_millis(60);
    let (handle, task) =
        RedisPublisher::spawn(blocking.clone(), books, config).expect("publisher starts");
    protocol.set_redis_publisher(handle.clone());
    fake.wait_until(|state| {
        state.asset_writes.iter().any(|write| {
            write.top_key == asset_top_key(YES_ASSET)
                && matches!(
                    write.reference_evidence,
                    RedisReferenceEvidenceWrite::Set { .. }
                )
        })
    })
    .await;

    let ingress = raw_status.ingress_guard();
    blocking.block_next_retired_archive_after_commit();
    protocol
        .apply_subscription_diff(&SubscriptionDiff {
            removed: vec![market()],
            ..SubscriptionDiff::default()
        })
        .unwrap();
    fake.wait_until(|state| {
        state
            .asset_deletes
            .iter()
            .any(|delete| delete.top_key == asset_top_key(YES_ASSET))
    })
    .await;
    sleep(Duration::from_millis(100)).await;
    assert!(
        fake.lock().retired_reference_evidence.is_empty(),
        "settle expiration alone cannot archive while raw ingress remains in flight"
    );

    let failure_baseline = handle.metrics().publish_failures;
    drop(ingress);
    blocking.wait_until_retired_archive_is_blocked().await;
    wait_for_metric(&handle, |metrics| {
        metrics.publish_failures > failure_baseline
    })
    .await;
    fake.wait_until(|state| state.retired_reference_evidence_attempts >= 2)
        .await;

    let (archive_key, archive_json, archive_expires_at_ms) = {
        let state = fake.lock();
        assert_eq!(state.retired_reference_evidence.len(), 1);
        let (key, json) = state.retired_reference_evidence.first_key_value().unwrap();
        (
            key.clone(),
            json.clone(),
            state.retired_reference_evidence_expiries[key],
        )
    };
    let archive: Value = serde_json::from_str(&archive_json).unwrap();
    let root_causal_seq = archive["root_causal_seq"].as_u64().unwrap();
    assert_eq!(
        archive_key,
        retired_reference_evidence_key(YES_ASSET, "test-marketdata-1", root_causal_seq)
    );
    assert_eq!(
        archive_expires_at_ms,
        archive["archived_at_ms"].as_u64().unwrap() + 86_400_000
    );
    assert_eq!(archive["source"], "test-source");
    assert_eq!(archive["producer_instance_id"], "test-marketdata-1");
    let evidence: Value = serde_json::from_str(
        archive["reference_evidence_json"]
            .as_str()
            .expect("embedded evidence JSON"),
    )
    .unwrap();
    let boundary_causal_seq = evidence["journal"]["accepted_causal_seq"].as_u64().unwrap();
    assert_eq!(
        evidence["journal"]["persisted_causal_seq"],
        boundary_causal_seq
    );
    assert_eq!(
        evidence["journal"]["raw"]["accepted_record_id"],
        evidence["journal"]["raw"]["persisted_record_id"]
    );
    assert_eq!(
        evidence["journal"]["raw"]["ingress_started_seq"],
        evidence["journal"]["raw"]["ingress_completed_seq"]
    );
    assert_eq!(
        archive["archived_at_ms"], evidence["published_at_ms"],
        "outer archive and frozen evidence share one publication time"
    );

    timeout(Duration::from_secs(2), async {
        loop {
            if journal.checkpoint().persisted_causal_seq > boundary_causal_seq {
                break;
            }
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("retirement barrier must eventually persist after the frozen boundary");

    drop(protocol);
    shutdown(handle, task).await;
    journal.shutdown().await.unwrap();
    journal_writer.await.unwrap().unwrap();
    drop(recorder);
    raw_writer.await.unwrap().unwrap();

    let journal_text = tokio::fs::read_to_string(&journal_path).await.unwrap();
    let retirement_barrier = journal_text
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .find(|record| record["barrier_reason"] == "asset_retired")
        .expect("retirement barrier must be persisted for audit");
    assert!(
        retirement_barrier["causal_seq"].as_u64().unwrap() > boundary_causal_seq,
        "archive journal checkpoint must end immediately before retirement authority is revoked"
    );

    let index_path = raw_path.with_file_name(format!(
        "{}.index.jsonl",
        raw_path.file_name().unwrap().to_string_lossy()
    ));
    tokio::fs::remove_file(raw_path).await.unwrap();
    tokio::fs::remove_file(index_path).await.unwrap();
    tokio::fs::remove_file(journal_path).await.unwrap();
}

#[tokio::test]
async fn publisher_shutdown_drains_nonzero_settle_archive_while_evidence_writers_are_alive() {
    let unique = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let base = std::env::temp_dir().join(format!(
        "pm-redis-shutdown-retired-archive-{}-{unique}",
        std::process::id()
    ));
    let raw_path = base.with_extension("jsonl");
    let journal_path = base.with_extension("causal.jsonl");
    let (mut recorder, raw_writer) = AsyncJsonlRecorder::create_rotating_with_run_id(
        &raw_path,
        32,
        1024 * 1024,
        "test-marketdata-1",
    )
    .await
    .unwrap();
    let raw_status = recorder.status();
    let (journal, journal_writer) =
        ReferenceJournalHandle::create(&journal_path, 32, raw_status.clone())
            .await
            .unwrap();

    let books = shared_books();
    let mut protocol = MarketWsProtocol::new_shared(
        books.clone(),
        BackoffPolicy::default(),
        Duration::from_secs(30),
    );
    protocol.install_reference_journal(journal.clone());
    protocol.on_connected(Duration::from_secs(1));
    protocol.on_subscribe_success(Duration::from_secs(2));
    let mut payload = serde_json::to_value(signed_snapshot(YES_ASSET, "100", "0.4")).unwrap();
    payload
        .as_object_mut()
        .unwrap()
        .insert("event_type".to_owned(), Value::String("book".to_owned()));
    let receipt = recorder
        .try_record_with_receipt(RecordingLine::new(
            1,
            RecordingKind::WsEvent,
            payload.clone(),
        ))
        .unwrap()
        .unwrap();
    let _ = protocol.handle_recorded_json_value(payload, Some(receipt));

    let fake = FakeRedisClient::new(true);
    let mut config = test_config();
    config.coalesce_window = Duration::ZERO;
    config.retired_reference_evidence_settle_delay = Duration::from_millis(120);
    let (handle, task) = RedisPublisher::spawn(fake.clone(), books, config).unwrap();
    protocol.set_redis_publisher(handle.clone());
    fake.wait_until(|state| {
        state.asset_writes.iter().any(|write| {
            write.top_key == asset_top_key(YES_ASSET)
                && matches!(
                    write.reference_evidence,
                    RedisReferenceEvidenceWrite::Set { .. }
                )
        })
    })
    .await;

    protocol
        .apply_subscription_diff(&SubscriptionDiff {
            removed: vec![market()],
            ..SubscriptionDiff::default()
        })
        .unwrap();
    drop(protocol);
    assert!(
        fake.lock().retired_reference_evidence.is_empty(),
        "the nonzero settle interval must still be pending at immediate shutdown"
    );

    let report = shutdown(handle, task).await;
    assert!(!report.drain_incomplete);
    assert_eq!(report.pending_asset_intents, 0);
    assert_eq!(report.pending_retired_archives, 0);
    assert!(
        raw_status.checkpoint().writer_alive,
        "the retained recorder sender must keep the raw writer alive through publisher drain"
    );
    assert!(
        journal.checkpoint().writer_alive,
        "the journal writer must remain alive through publisher drain"
    );
    let archive_json = fake
        .lock()
        .retired_reference_evidence
        .values()
        .next()
        .cloned()
        .expect("shutdown drain must publish the settled retirement archive");
    let archive: Value = serde_json::from_str(&archive_json).unwrap();
    let evidence: Value = serde_json::from_str(
        archive["reference_evidence_json"]
            .as_str()
            .expect("embedded evidence JSON"),
    )
    .unwrap();
    assert_eq!(evidence["journal"]["writer_alive"], true);
    assert_eq!(evidence["journal"]["raw"]["writer_alive"], true);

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
async fn failed_retirement_archive_makes_bounded_shutdown_drain_fail_closed() {
    let unique = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let base = std::env::temp_dir().join(format!(
        "pm-redis-failed-shutdown-archive-{}-{unique}",
        std::process::id()
    ));
    let raw_path = base.with_extension("jsonl");
    let journal_path = base.with_extension("causal.jsonl");
    let (mut recorder, raw_writer) = AsyncJsonlRecorder::create_rotating_with_run_id(
        &raw_path,
        32,
        1024 * 1024,
        "test-marketdata-1",
    )
    .await
    .unwrap();
    let (journal, journal_writer) =
        ReferenceJournalHandle::create(&journal_path, 32, recorder.status())
            .await
            .unwrap();

    let books = shared_books();
    let mut protocol = MarketWsProtocol::new_shared(
        books.clone(),
        BackoffPolicy::default(),
        Duration::from_secs(30),
    );
    protocol.install_reference_journal(journal.clone());
    protocol.on_connected(Duration::from_secs(1));
    protocol.on_subscribe_success(Duration::from_secs(2));
    let mut payload = serde_json::to_value(signed_snapshot(YES_ASSET, "100", "0.4")).unwrap();
    payload
        .as_object_mut()
        .unwrap()
        .insert("event_type".to_owned(), Value::String("book".to_owned()));
    let receipt = recorder
        .try_record_with_receipt(RecordingLine::new(
            1,
            RecordingKind::WsEvent,
            payload.clone(),
        ))
        .unwrap()
        .unwrap();
    let _ = protocol.handle_recorded_json_value(payload, Some(receipt));

    let fake = FakeRedisClient::new(true);
    let mut config = test_config();
    config.coalesce_window = Duration::ZERO;
    config.retired_reference_evidence_settle_delay = Duration::from_millis(120);
    let (handle, task) = RedisPublisher::spawn(fake.clone(), books, config).unwrap();
    protocol.set_redis_publisher(handle.clone());
    fake.wait_until(|state| {
        state.asset_writes.iter().any(|write| {
            write.top_key == asset_top_key(YES_ASSET)
                && matches!(
                    write.reference_evidence,
                    RedisReferenceEvidenceWrite::Set { .. }
                )
        })
    })
    .await;

    protocol
        .apply_subscription_diff(&SubscriptionDiff {
            removed: vec![market()],
            ..SubscriptionDiff::default()
        })
        .unwrap();
    fake.wait_until(|state| {
        state
            .asset_deletes
            .iter()
            .any(|delete| delete.top_key == asset_top_key(YES_ASSET))
    })
    .await;
    fake.fail_retired_reference_evidence();
    drop(protocol);

    let report = shutdown(handle, task).await;
    assert!(report.drain_incomplete);
    assert_eq!(report.pending_retired_archives, 1);
    assert!(report.metrics.publish_failures >= 1);
    assert!(
        fake.lock().retired_reference_evidence.is_empty(),
        "a failed archive cannot be reported as drained"
    );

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
async fn configured_top_ttl_is_written_on_startup_and_incremental_publish() {
    let books = shared_books();
    let fake = FakeRedisClient::new(true);
    let mut config = test_config();
    config.top_ttl = Duration::from_secs(7);
    let (handle, task) = RedisPublisher::spawn(fake.clone(), books.clone(), config).unwrap();
    let top_key = asset_top_key(YES_ASSET);

    fake.wait_until(|state| {
        state
            .asset_writes
            .iter()
            .any(|write| write.top_key == top_key)
    })
    .await;
    let startup_writes = fake.asset_writes_for(&top_key);
    assert_eq!(
        startup_writes
            .last()
            .expect("startup top write must exist")
            .top_ttl_seconds,
        Some(7)
    );

    install_verified_snapshot(&books, YES_ASSET, "100", "0.4");
    let baseline = startup_writes.len();
    let _ = handle.notify_asset(YES_ASSET, RedisPublishChange::BookChanged);
    fake.wait_until(|state| {
        state
            .asset_writes
            .iter()
            .filter(|write| write.top_key == top_key)
            .count()
            > baseline
    })
    .await;
    assert_eq!(
        fake.asset_writes_for(&top_key)
            .last()
            .expect("incremental top write must exist")
            .top_ttl_seconds,
        Some(7)
    );

    shutdown(handle, task).await;
}

#[tokio::test]
async fn zero_top_ttl_preserves_persistent_top_writes() {
    let books = shared_books();
    let fake = FakeRedisClient::new(true);
    let mut config = test_config();
    config.top_ttl = Duration::ZERO;
    let (handle, task) = RedisPublisher::spawn(fake.clone(), books.clone(), config).unwrap();
    let top_key = asset_top_key(YES_ASSET);

    fake.wait_until(|state| {
        state
            .asset_writes
            .iter()
            .any(|write| write.top_key == top_key)
    })
    .await;
    install_verified_snapshot(&books, YES_ASSET, "100", "0.4");
    let baseline = fake.asset_writes_for(&top_key).len();
    let _ = handle.notify_asset(YES_ASSET, RedisPublishChange::BookChanged);
    fake.wait_until(|state| {
        state
            .asset_writes
            .iter()
            .filter(|write| write.top_key == top_key)
            .count()
            > baseline
    })
    .await;

    assert!(fake
        .asset_writes_for(&top_key)
        .iter()
        .all(|write| write.top_ttl_seconds.is_none()));
    assert!(fake
        .catalog_writes()
        .iter()
        .all(|write| write.ttl_seconds.is_none()));
    shutdown(handle, task).await;
}

#[tokio::test]
async fn equal_cutoff_lineage_materializes_and_validates_reference_stale() {
    let exchange_timestamp = u64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis(),
    )
    .unwrap();
    let initial_timestamp = exchange_timestamp.saturating_sub(1).to_string();
    let current_timestamp = exchange_timestamp.to_string();
    let initial = signed_snapshot(YES_ASSET, &initial_timestamp, "0.4");
    let mut after_first = initial.clone();
    after_first.timestamp = current_timestamp.clone();
    after_first.bids[0].size = size("13");
    after_first.hash = generate_orderbook_summary_hash(&after_first).unwrap();
    let mut final_state = after_first.clone();
    final_state.asks[0].size = size("10.5");
    final_state.hash = generate_orderbook_summary_hash(&final_state).unwrap();

    let first = PriceChangeEvent {
        market: CONDITION.to_owned(),
        price_changes: vec![PriceChange {
            asset_id: YES_ASSET.to_owned(),
            price: price("0.4"),
            size: size("13"),
            side: Side::Buy,
            hash: Some(after_first.hash.clone()),
            best_bid: Some(price("0.4")),
            best_ask: Some(price("0.7")),
        }],
        timestamp: current_timestamp.clone(),
    };
    let second = PriceChangeEvent {
        market: CONDITION.to_owned(),
        price_changes: vec![PriceChange {
            asset_id: YES_ASSET.to_owned(),
            price: price("0.7"),
            size: size("10.5"),
            side: Side::Sell,
            hash: Some(final_state.hash.clone()),
            best_bid: Some(price("0.4")),
            best_ask: Some(price("0.7")),
        }],
        timestamp: current_timestamp.clone(),
    };

    let books = shared_books();
    {
        let mut guard = books.write();
        let book = guard.get_mut(YES_ASSET).unwrap();
        assert!(matches!(
            book.complete_resync(&initial),
            Ok(ApplyOutcome::Applied { verified: true, .. })
        ));
        book.mark_dirty(DirtyReason::ExternalMark);
        book.begin_resync(&initial_timestamp).unwrap();
        let _ = book.apply_price_change_checked(&first);
        let _ = book.apply_price_change_checked(&second);
        assert!(matches!(
            book.complete_resync(&after_first),
            Ok(ApplyOutcome::Applied { verified: true, .. })
        ));
        assert_eq!(book.calculate_hash().unwrap(), final_state.hash);
    }

    let fake = FakeRedisClient::new(true);
    let (handle, task) = RedisPublisher::spawn(fake.clone(), books, test_config()).unwrap();
    let snapshot_key = asset_snapshot_key(YES_ASSET);
    fake.wait_until(|state| state.snapshots.contains_key(&snapshot_key))
        .await;
    let write = fake
        .asset_writes_for(&asset_top_key(YES_ASSET))
        .last()
        .cloned()
        .expect("synced asset write must be materialized");
    let snapshot_json = write
        .snapshot
        .expect("synced write must contain a snapshot")
        .json;
    let snapshot: Value = serde_json::from_str(&snapshot_json).unwrap();
    assert_eq!(snapshot["last_verified_hash"], final_state.hash);
    assert_eq!(
        snapshot["verified_ws_hash_chain"],
        json!([
            {"timestamp": current_timestamp, "hash": after_first.hash},
            {"timestamp": current_timestamp, "hash": final_state.hash},
        ])
    );

    let published_at_ms = serde_json::from_str::<Value>(&write.top_json).unwrap()
        ["published_at_ms"]
        .as_u64()
        .unwrap();
    let validator = MirrorValidator::new(
        StaticValidatorRedis(RedisViewPayload {
            retirement: None,
            top_json: Some(write.top_json),
            snapshot_json: Some(snapshot_json),
            reference_evidence_json: None,
        }),
        StaticValidatorRest(after_first.clone()),
        ValidatorConfig {
            exchange_freshness_limit: Duration::from_secs(60),
            publication_freshness_limit: Duration::from_secs(60),
            race_tolerance: Duration::from_millis(200),
        },
    )
    .unwrap();
    let inspection = validator.inspect_asset_at(YES_ASSET, published_at_ms).await;
    assert_eq!(inspection.outcome.verdict, Verdict::ReferenceStale);
    assert_eq!(
        inspection.outcome.content_comparison,
        ContentComparison::ReferenceStale
    );
    assert!(inspection
        .outcome
        .reason_codes
        .iter()
        .any(|reason| reason == "rest_hash_matches_prior_verified_ws_state"));
    assert_eq!(
        inspection
            .view_snapshot
            .expect("validator must decode the materialized snapshot")
            .verified_ws_hash_chain
            .iter()
            .map(|entry| entry.hash.as_str())
            .collect::<Vec<_>>(),
        vec![after_first.hash.as_str(), final_state.hash.as_str()]
    );

    shutdown(handle, task).await;
}

#[tokio::test]
async fn derived_prefix_deadline_survives_heartbeat_and_gates_validator_classification() {
    let exchange_timestamp = u64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis(),
    )
    .unwrap();
    let initial_timestamp = exchange_timestamp.saturating_sub(1).to_string();
    let current_timestamp = exchange_timestamp.to_string();
    let initial = signed_snapshot(YES_ASSET, &initial_timestamp, "0.4");
    let mut after_first = initial.clone();
    after_first.timestamp = current_timestamp.clone();
    after_first.bids[0].size = size("13");
    after_first.hash = generate_orderbook_summary_hash(&after_first).unwrap();
    let mut after_second = after_first.clone();
    after_second.asks[0].size = size("10.5");
    after_second.hash = generate_orderbook_summary_hash(&after_second).unwrap();
    let mut final_state = after_second.clone();
    final_state.bids[0].size = size("14");
    final_state.hash = generate_orderbook_summary_hash(&final_state).unwrap();

    let events = [
        PriceChangeEvent {
            market: CONDITION.to_owned(),
            price_changes: vec![PriceChange {
                asset_id: YES_ASSET.to_owned(),
                price: price("0.4"),
                size: size("13"),
                side: Side::Buy,
                hash: Some(final_state.hash.clone()),
                best_bid: Some(price("0.4")),
                best_ask: Some(price("0.7")),
            }],
            timestamp: current_timestamp.clone(),
        },
        PriceChangeEvent {
            market: CONDITION.to_owned(),
            price_changes: vec![PriceChange {
                asset_id: YES_ASSET.to_owned(),
                price: price("0.7"),
                size: size("10.5"),
                side: Side::Sell,
                hash: Some(final_state.hash.clone()),
                best_bid: Some(price("0.4")),
                best_ask: Some(price("0.7")),
            }],
            timestamp: current_timestamp.clone(),
        },
        PriceChangeEvent {
            market: CONDITION.to_owned(),
            price_changes: vec![PriceChange {
                asset_id: YES_ASSET.to_owned(),
                price: price("0.4"),
                size: size("14"),
                side: Side::Buy,
                hash: Some(final_state.hash.clone()),
                best_bid: Some(price("0.4")),
                best_ask: Some(price("0.7")),
            }],
            timestamp: current_timestamp.clone(),
        },
    ];

    let books = shared_books();
    {
        let mut guard = books.write();
        let book = guard.get_mut(YES_ASSET).unwrap();
        assert!(matches!(
            book.complete_resync(&initial),
            Ok(ApplyOutcome::Applied { verified: true, .. })
        ));
        for event in &events {
            assert!(matches!(
                book.apply_price_change_checked(event),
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
    }

    let fake = FakeRedisClient::new(true);
    let mut config = test_config();
    config.coalesce_window = Duration::from_millis(1);
    config.republish_interval = Duration::from_millis(100);
    let (handle, task) = RedisPublisher::spawn(fake.clone(), books, config).unwrap();
    wait_for_metric(&handle, |metrics| metrics.full_resyncs_completed >= 1).await;
    let top_key = asset_top_key(YES_ASSET);
    let baseline_writes = fake.asset_writes_for(&top_key);
    let baseline_count = baseline_writes.len();
    let baseline = baseline_writes
        .last()
        .cloned()
        .expect("startup must materialize the derived prefix");
    let baseline_snapshot: Value = serde_json::from_str(
        &baseline
            .snapshot
            .as_ref()
            .expect("synced startup write")
            .json,
    )
    .unwrap();
    let baseline_prefix = baseline_snapshot["verified_ws_hash_chain"][0].clone();
    assert_eq!(baseline_prefix["hash"], after_first.hash);
    let valid_until_ms = baseline_prefix["valid_until_ms"].as_u64().unwrap();

    wait_for_metric(&handle, |metrics| metrics.heartbeat_republish_rounds >= 1).await;
    fake.wait_until(|state| {
        state
            .asset_writes
            .iter()
            .filter(|write| write.top_key == top_key)
            .count()
            > baseline_count
    })
    .await;
    let heartbeat = fake
        .asset_writes_for(&top_key)
        .last()
        .cloned()
        .expect("heartbeat must republish the derived lineage");
    let heartbeat_snapshot_json = heartbeat
        .snapshot
        .expect("heartbeat of Synced book must include snapshot")
        .json;
    let heartbeat_snapshot: Value = serde_json::from_str(&heartbeat_snapshot_json).unwrap();
    assert_eq!(
        heartbeat_snapshot["verified_ws_hash_chain"][0], baseline_prefix,
        "heartbeat must not renew derived proof timestamps"
    );

    let validator_config = ValidatorConfig {
        exchange_freshness_limit: Duration::from_secs(60),
        publication_freshness_limit: Duration::from_secs(60),
        race_tolerance: Duration::from_millis(200),
    };
    let before = MirrorValidator::new(
        StaticValidatorRedis(RedisViewPayload {
            retirement: None,
            top_json: Some(heartbeat.top_json.clone()),
            snapshot_json: Some(heartbeat_snapshot_json.clone()),
            reference_evidence_json: None,
        }),
        StaticValidatorRest(after_first.clone()),
        validator_config,
    )
    .unwrap()
    .inspect_asset_at(YES_ASSET, valid_until_ms - 1)
    .await;
    assert_eq!(before.outcome.verdict, Verdict::ReferenceStale);
    assert_eq!(
        before.outcome.content_comparison,
        ContentComparison::ReferenceStale
    );

    let at_deadline = MirrorValidator::new(
        StaticValidatorRedis(RedisViewPayload {
            retirement: None,
            top_json: Some(heartbeat.top_json),
            snapshot_json: Some(heartbeat_snapshot_json),
            reference_evidence_json: None,
        }),
        StaticValidatorRest(after_first),
        validator_config,
    )
    .unwrap()
    .inspect_asset_at(YES_ASSET, valid_until_ms)
    .await;
    assert_eq!(at_deadline.outcome.verdict, Verdict::Drift);
    assert_eq!(
        at_deadline.outcome.content_comparison,
        ContentComparison::Mismatch
    );

    shutdown(handle, task).await;
}

#[tokio::test]
async fn coalesces_same_asset_and_publishes_latest_book_state() {
    let books = shared_books();
    install_both_books(&books);
    let fake = FakeRedisClient::new(true);
    let mut config = test_config();
    config.channel_capacity = 1;
    let (handle, task) = RedisPublisher::spawn(fake.clone(), books.clone(), config).unwrap();

    fake.wait_until(|state| !state.health_batches.is_empty())
        .await;
    let top_key = asset_top_key(YES_ASSET);
    let baseline = fake.asset_writes_for(&top_key).len();

    assert!(matches!(
        install_verified_snapshot(&books, YES_ASSET, "200", "0.45"),
        ApplyOutcome::Applied { verified: true, .. }
    ));
    assert_ne!(
        handle.notify_asset(YES_ASSET, RedisPublishChange::BookChanged),
        RedisEnqueueResult::Closed
    );
    assert!(matches!(
        install_verified_snapshot(&books, YES_ASSET, "300", "0.5"),
        ApplyOutcome::Applied { verified: true, .. }
    ));
    for _ in 0..3 {
        assert_ne!(
            handle.notify_asset(YES_ASSET, RedisPublishChange::BookChanged),
            RedisEnqueueResult::Closed
        );
    }

    fake.wait_until(|state| {
        state
            .asset_writes
            .iter()
            .filter(|write| write.top_key == top_key)
            .count()
            > baseline
    })
    .await;
    sleep(Duration::from_millis(80)).await;

    let writes = fake.asset_writes_for(&top_key);
    assert_eq!(writes.len(), baseline + 1);
    let top = parse_top(writes.last().expect("latest top write must exist"));
    assert_eq!(top["timestamp"], "300");
    assert_eq!(top["sync_state"], "Synced");
    assert!(handle.metrics().channel_full >= 1);
    assert!(handle.metrics().intents_coalesced >= 3);

    let report = shutdown(handle, task).await;
    assert!(report.metrics.full_resyncs_completed >= 1);
}

#[tokio::test]
async fn verified_snapshot_is_written_only_while_book_is_synced() {
    let books = shared_books();
    let fake = FakeRedisClient::new(true);
    let (handle, task) = RedisPublisher::spawn(fake.clone(), books.clone(), test_config()).unwrap();
    let top_key = asset_top_key(YES_ASSET);

    fake.wait_until(|state| {
        state
            .asset_writes
            .iter()
            .any(|write| write.top_key == top_key)
    })
    .await;
    assert!(fake
        .asset_writes_for(&top_key)
        .last()
        .expect("initial top write must exist")
        .snapshot
        .is_none());

    assert!(matches!(
        install_verified_snapshot(&books, YES_ASSET, "100", "0.4"),
        ApplyOutcome::Applied { verified: true, .. }
    ));
    let baseline = fake.asset_writes_for(&top_key).len();
    let _ = handle.notify_asset(YES_ASSET, RedisPublishChange::BookChanged);
    fake.wait_until(|state| {
        state
            .asset_writes
            .iter()
            .filter(|write| write.top_key == top_key)
            .count()
            > baseline
    })
    .await;

    let synced_write = fake
        .asset_writes_for(&top_key)
        .last()
        .cloned()
        .expect("synced top write must exist");
    let snapshot = synced_write
        .snapshot
        .expect("Synced book must publish a snapshot");
    assert_eq!(snapshot.key, asset_snapshot_key(YES_ASSET));
    let stored_before_dirty = fake
        .stored_snapshot(&snapshot.key)
        .expect("fake must retain verified snapshot");

    books
        .write()
        .get_mut(YES_ASSET)
        .expect("test book must exist")
        .mark_dirty(DirtyReason::ExternalMark);
    let baseline = fake.asset_writes_for(&top_key).len();
    let _ = handle.notify_asset(YES_ASSET, RedisPublishChange::StateChanged);
    fake.wait_until(|state| {
        state
            .asset_writes
            .iter()
            .filter(|write| write.top_key == top_key)
            .count()
            > baseline
    })
    .await;

    let dirty_write = fake
        .asset_writes_for(&top_key)
        .last()
        .cloned()
        .expect("dirty top write must exist");
    assert!(dirty_write.snapshot.is_none());
    assert_eq!(
        fake.stored_snapshot(&snapshot.key).as_deref(),
        Some(stored_before_dirty.as_str())
    );
    shutdown(handle, task).await;
}

#[tokio::test]
async fn tick_size_recovery_fence_publishes_fail_closed_top_without_snapshot() {
    let books = shared_books();
    assert!(matches!(
        install_verified_snapshot(&books, YES_ASSET, "100", "0.4"),
        ApplyOutcome::Applied { verified: true, .. }
    ));
    let fake = FakeRedisClient::new(true);
    let (handle, task) = RedisPublisher::spawn(fake.clone(), books.clone(), test_config()).unwrap();
    let top_key = asset_top_key(YES_ASSET);
    let snapshot_key = asset_snapshot_key(YES_ASSET);
    fake.wait_until(|state| state.snapshots.contains_key(&snapshot_key))
        .await;
    let stored_before_tick = fake
        .stored_snapshot(&snapshot_key)
        .expect("verified snapshot must be retained");
    let baseline = fake.asset_writes_for(&top_key).len();
    let stale_metadata = signed_snapshot(YES_ASSET, "150", "0.4");

    {
        let mut books_guard = books.write();
        let book = books_guard.get_mut(YES_ASSET).unwrap();
        book.mark_dirty(DirtyReason::Disconnected);
        book.begin_resync("100").unwrap();
        assert!(!book.apply_tick_size_change(&TickSizeChangeEvent {
            asset_id: YES_ASSET.to_owned(),
            market: CONDITION.to_owned(),
            old_tick_size: price("0.01"),
            new_tick_size: price("0.001"),
            timestamp: "150".to_owned(),
        }));
        assert!(matches!(
            book.complete_resync(&stale_metadata),
            Ok(ApplyOutcome::Applied {
                verified: false,
                ..
            })
        ));
        assert_eq!(book.timestamp(), Some("100"));
        assert!(matches!(
            book.sync_state(),
            SyncState::Dirty {
                reason: DirtyReason::UncoveredResyncTickSize { .. },
                ..
            }
        ));
        assert!(book.verified_view().is_err());
    }
    let _ = handle.notify_asset(YES_ASSET, RedisPublishChange::BookChanged);
    fake.wait_until(|state| {
        state
            .asset_writes
            .iter()
            .filter(|write| write.top_key == top_key)
            .count()
            > baseline
    })
    .await;

    let write = fake
        .asset_writes_for(&top_key)
        .last()
        .cloned()
        .expect("dirty tick-size write must exist");
    let top = parse_top(&write);
    assert_eq!(top["timestamp"], "100");
    assert_eq!(top["sync_state"], "Dirty");
    assert_eq!(top["sync_reason"]["kind"], "external_mark");
    assert!(top["last_verified_hash"].is_null());
    assert!(write.snapshot.is_none());
    assert_eq!(
        fake.stored_snapshot(&snapshot_key).as_deref(),
        Some(stored_before_tick.as_str())
    );

    let mut recovered = stale_metadata;
    recovered.tick_size = price("0.001");
    recovered.hash = generate_orderbook_summary_hash(&recovered).unwrap();
    {
        let mut books_guard = books.write();
        let book = books_guard.get_mut(YES_ASSET).unwrap();
        book.begin_resync("150").unwrap();
        assert!(matches!(
            book.complete_resync(&recovered),
            Ok(ApplyOutcome::Applied { verified: true, .. })
        ));
    }
    let baseline = fake.asset_writes_for(&top_key).len();
    let _ = handle.notify_asset(YES_ASSET, RedisPublishChange::BookChanged);
    fake.wait_until(|state| {
        state
            .asset_writes
            .iter()
            .filter(|write| write.top_key == top_key)
            .count()
            > baseline
    })
    .await;
    let write = fake
        .asset_writes_for(&top_key)
        .last()
        .cloned()
        .expect("recovered tick-size write must exist");
    let top = parse_top(&write);
    assert_eq!(top["timestamp"], "150");
    assert_eq!(top["sync_state"], "Synced");
    assert_eq!(top["last_verified_hash"], recovered.hash);
    assert!(write.snapshot.is_some());

    shutdown(handle, task).await;
}

#[tokio::test]
async fn pending_batch_publishes_fail_closed_top_without_snapshot() {
    let books = shared_books();
    assert!(matches!(
        install_verified_snapshot(&books, YES_ASSET, "100", "0.4"),
        ApplyOutcome::Applied { verified: true, .. }
    ));
    let fake = FakeRedisClient::new(true);
    let (handle, task) = RedisPublisher::spawn(fake.clone(), books.clone(), test_config()).unwrap();
    let top_key = asset_top_key(YES_ASSET);
    fake.wait_until(|state| {
        state
            .asset_writes
            .iter()
            .any(|write| write.top_key == top_key)
    })
    .await;

    let mut final_snapshot = OrderBookResponse {
        market: CONDITION.to_owned(),
        asset_id: YES_ASSET.to_owned(),
        timestamp: "101".to_owned(),
        hash: String::new(),
        bids: vec![level("0.5", "8"), level("0.4", "12.5"), level("0.1", "20")],
        asks: vec![level("0.7", "10"), level("0.8", "30")],
        min_order_size: size("5"),
        tick_size: price("0.01"),
        neg_risk: false,
        last_trade_price: Some(price("0.5").into()),
    };
    final_snapshot.hash =
        generate_orderbook_summary_hash(&final_snapshot).expect("final batch must hash");
    let first = PriceChangeEvent {
        market: CONDITION.to_owned(),
        price_changes: vec![PriceChange {
            asset_id: YES_ASSET.to_owned(),
            price: price("0.5"),
            size: size("8"),
            side: Side::Buy,
            hash: Some(final_snapshot.hash.clone()),
            best_bid: Some(price("0.5")),
            best_ask: Some(price("0.7")),
        }],
        timestamp: "101".to_owned(),
    };
    let second = PriceChangeEvent {
        market: CONDITION.to_owned(),
        price_changes: vec![PriceChange {
            asset_id: YES_ASSET.to_owned(),
            price: price("0.7"),
            size: size("10"),
            side: Side::Sell,
            hash: Some(final_snapshot.hash),
            best_bid: Some(price("0.5")),
            best_ask: Some(price("0.7")),
        }],
        timestamp: "101".to_owned(),
    };
    {
        let mut books = books.write();
        let book = books.get_mut(YES_ASSET).unwrap();
        let _ = book.apply_price_change_checked(&first);
        let _ = book.apply_price_change_checked(&second);
        assert_eq!(book.sync_state().kind(), SyncStateKind::Pending);
        assert!(book.verified_view().is_err());
    }

    let baseline = fake.asset_writes_for(&top_key).len();
    let _ = handle.notify_asset(YES_ASSET, RedisPublishChange::BookChanged);
    fake.wait_until(|state| {
        state
            .asset_writes
            .iter()
            .filter(|write| write.top_key == top_key)
            .count()
            > baseline
    })
    .await;

    let write = fake
        .asset_writes_for(&top_key)
        .last()
        .cloned()
        .expect("pending top write must exist");
    let top = parse_top(&write);
    assert_eq!(top["sync_state"], "Pending");
    assert_eq!(top["sync_reason"]["kind"], "batch_pending");
    assert!(top["last_verified_hash"].is_null());
    assert!(write.snapshot.is_none());

    shutdown(handle, task).await;
}

#[tokio::test]
async fn protocol_dirty_transition_updates_top_sync_state_and_reason() {
    let books = shared_books();
    install_both_books(&books);
    let fake = FakeRedisClient::new(true);
    let (handle, task) = RedisPublisher::spawn(fake.clone(), books.clone(), test_config()).unwrap();
    let mut protocol = MarketWsProtocol::new_shared(
        books,
        BackoffPolicy::new(Duration::from_millis(1), Duration::from_millis(10)),
        Duration::from_secs(30),
    )
    .with_redis_publisher(handle.clone());
    let top_key = asset_top_key(YES_ASSET);

    fake.wait_until(|state| !state.health_batches.is_empty())
        .await;
    let baseline = fake.asset_writes_for(&top_key).len();
    let _ = protocol.on_disconnected(Duration::from_secs(1));
    fake.wait_until(|state| {
        state
            .asset_writes
            .iter()
            .filter(|write| write.top_key == top_key)
            .count()
            > baseline
    })
    .await;

    let write = fake
        .asset_writes_for(&top_key)
        .last()
        .cloned()
        .expect("dirty write must exist");
    let top = parse_top(&write);
    assert_eq!(top["sync_state"], "Dirty");
    assert_eq!(top["sync_reason"]["kind"], "disconnected");
    assert!(top["last_verified_hash"].is_null());
    assert!(write.snapshot.is_none());

    drop(protocol);
    shutdown(handle, task).await;
}

#[tokio::test]
async fn redis_outage_does_not_block_or_change_book_application() {
    let books = shared_books();
    let fake = FakeRedisClient::new(false);
    let (handle, task) = RedisPublisher::spawn(fake.clone(), books.clone(), test_config()).unwrap();

    fake.wait_until(|state| state.producer_epoch_attempts >= 1)
        .await;
    let outcome = install_verified_snapshot(&books, YES_ASSET, "100", "0.4");
    assert!(matches!(
        outcome,
        ApplyOutcome::Applied { verified: true, .. }
    ));
    assert!(matches!(
        books
            .read()
            .get(YES_ASSET)
            .expect("test book must exist")
            .sync_state(),
        SyncState::Synced { .. }
    ));
    assert_ne!(
        handle.notify_asset(YES_ASSET, RedisPublishChange::BookChanged),
        RedisEnqueueResult::Closed
    );
    wait_for_metric(&handle, |metrics| metrics.publish_failures >= 1).await;
    assert!(fake.asset_writes_for(&asset_top_key(YES_ASSET)).is_empty());

    let report = shutdown(handle, task).await;
    assert!(report.metrics.publish_failures >= 1);
}

#[tokio::test]
async fn redis_recovery_republishes_every_asset_before_marking_recovered() {
    let books = shared_books();
    install_both_books(&books);
    let fake = FakeRedisClient::new(false);
    let (handle, task) = RedisPublisher::spawn(fake.clone(), books, test_config()).unwrap();

    fake.wait_until(|state| state.producer_epoch_attempts >= 1)
        .await;
    wait_for_metric(&handle, |metrics| metrics.publish_failures >= 1).await;
    fake.set_available(true);

    let expected = BTreeSet::from([asset_top_key(YES_ASSET), asset_top_key(NO_ASSET)]);
    fake.wait_until(|state| {
        let actual = state
            .asset_writes
            .iter()
            .map(|write| write.top_key.clone())
            .collect::<BTreeSet<_>>();
        expected.is_subset(&actual)
    })
    .await;
    wait_for_metric(&handle, |metrics| metrics.recoveries_completed >= 1).await;

    assert_eq!(fake.successful_asset_keys(), expected);
    for key in &expected {
        let writes = fake.asset_writes_for(key);
        assert!(!writes.is_empty());
        assert!(writes.iter().all(|write| write.top_ttl_seconds == Some(3)));
    }
    assert!(handle.metrics().full_resyncs_completed >= 1);
    assert_eq!(handle.metrics().recoveries_completed, 1);
    shutdown(handle, task).await;
}

#[tokio::test]
async fn redis_recovery_does_not_delete_readded_asset_with_stale_retirement_intent() {
    let unique = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let base = std::env::temp_dir().join(format!(
        "pm-redis-readded-asset-{}-{unique}",
        std::process::id()
    ));
    let raw_path = base.with_extension("jsonl");
    let journal_path = base.with_extension("causal.jsonl");
    let (mut recorder, raw_writer) = AsyncJsonlRecorder::create_rotating_with_run_id(
        &raw_path,
        32,
        1024 * 1024,
        "test-marketdata-1",
    )
    .await
    .unwrap();
    let (journal, journal_writer) =
        ReferenceJournalHandle::create(&journal_path, 32, recorder.status())
            .await
            .unwrap();

    let books = shared_books();
    let mut protocol = MarketWsProtocol::new_shared(
        books.clone(),
        BackoffPolicy::default(),
        Duration::from_secs(30),
    );
    protocol.install_reference_journal(journal.clone());
    protocol.on_connected(Duration::from_secs(1));
    protocol.on_subscribe_success(Duration::from_secs(2));

    let mut old_payload = serde_json::to_value(signed_snapshot(YES_ASSET, "100", "0.4")).unwrap();
    old_payload
        .as_object_mut()
        .unwrap()
        .insert("event_type".to_owned(), Value::String("book".to_owned()));
    let old_receipt = recorder
        .try_record_with_receipt(RecordingLine::new(
            1,
            RecordingKind::WsEvent,
            old_payload.clone(),
        ))
        .unwrap()
        .unwrap();
    let _ = protocol.handle_recorded_json_value(old_payload, Some(old_receipt));

    let fake = FakeRedisClient::new(true);
    let mut config = test_config();
    config.coalesce_window = Duration::ZERO;
    config.initial_backoff = Duration::from_secs(1);
    config.max_backoff = Duration::from_secs(1);
    let (handle, task) = RedisPublisher::spawn(fake.clone(), books, config).unwrap();
    protocol.set_redis_publisher(handle.clone());
    wait_for_metric(&handle, |metrics| metrics.full_resyncs_completed >= 1).await;

    fake.set_available(false);
    let failure_baseline = handle.metrics().publish_failures;
    protocol
        .apply_subscription_diff(&SubscriptionDiff {
            removed: vec![market()],
            ..SubscriptionDiff::default()
        })
        .unwrap();
    wait_for_metric(&handle, |metrics| {
        metrics.publish_failures > failure_baseline
    })
    .await;

    protocol
        .apply_subscription_diff(&SubscriptionDiff {
            added: vec![market()],
            ..SubscriptionDiff::default()
        })
        .unwrap();
    let mut new_payload = serde_json::to_value(signed_snapshot(YES_ASSET, "200", "0.45")).unwrap();
    new_payload
        .as_object_mut()
        .unwrap()
        .insert("event_type".to_owned(), Value::String("book".to_owned()));
    let new_receipt = recorder
        .try_record_with_receipt(RecordingLine::new(
            2,
            RecordingKind::WsEvent,
            new_payload.clone(),
        ))
        .unwrap()
        .unwrap();
    let _ = protocol.handle_recorded_json_value(new_payload, Some(new_receipt));

    fake.set_available(true);
    wait_for_metric(&handle, |metrics| metrics.recoveries_completed >= 1).await;
    let top_key = asset_top_key(YES_ASSET);
    fake.wait_until(|state| {
        state.asset_writes.iter().any(|write| {
            let top = parse_top(write);
            write.top_key == top_key
                && top["timestamp"] == "200"
                && write.snapshot.is_some()
                && matches!(
                    write.reference_evidence,
                    RedisReferenceEvidenceWrite::Set { .. }
                )
        })
    })
    .await;

    {
        let state = fake.lock();
        let readded = state
            .asset_writes
            .iter()
            .rev()
            .find(|write| write.top_key == top_key && parse_top(write)["timestamp"] == "200")
            .expect("re-added incarnation must be materialized");
        let snapshot = readded
            .snapshot
            .as_ref()
            .expect("re-added verified incarnation must retain its snapshot");
        assert!(matches!(
            readded.reference_evidence,
            RedisReferenceEvidenceWrite::Set { .. }
        ));
        assert_eq!(
            state.snapshots.get(&snapshot.key),
            Some(&snapshot.json),
            "stale retirement must not remove the new snapshot"
        );
        assert!(
            state.asset_deletes.is_empty(),
            "stale retirement must not delete the re-added top/snapshot/evidence keys"
        );
    }

    fake.wait_until(|state| state.retired_reference_evidence.len() == 1)
        .await;
    protocol
        .apply_subscription_diff(&SubscriptionDiff {
            removed: vec![market()],
            ..SubscriptionDiff::default()
        })
        .unwrap();
    fake.wait_until(|state| state.retired_reference_evidence.len() == 2)
        .await;
    {
        let state = fake.lock();
        let mut roots = BTreeSet::new();
        for (key, json) in &state.retired_reference_evidence {
            let archive: Value = serde_json::from_str(json).unwrap();
            let root = archive["root_causal_seq"].as_u64().unwrap();
            roots.insert(root);
            assert_eq!(
                key,
                &retired_reference_evidence_key(YES_ASSET, "test-marketdata-1", root)
            );
            assert_eq!(
                state.retired_reference_evidence_expiries[key],
                archive["archived_at_ms"].as_u64().unwrap() + 86_400_000
            );
        }
        assert_eq!(
            roots.len(),
            2,
            "same producer re-add generations must retain distinct root-scoped archives"
        );
    }

    drop(protocol);
    shutdown(handle, task).await;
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
async fn quiet_book_heartbeat_advances_published_at_and_renews_top_ttl() {
    let books = shared_books();
    install_both_books(&books);
    let fake = FakeRedisClient::new(true);
    let mut config = test_config();
    config.coalesce_window = Duration::from_millis(1);
    config.top_ttl = Duration::from_secs(1);
    config.republish_interval = Duration::from_millis(100);
    let (handle, task) = RedisPublisher::spawn(fake.clone(), books, config).unwrap();

    wait_for_metric(&handle, |metrics| metrics.full_resyncs_completed >= 1).await;
    let top_key = asset_top_key(YES_ASSET);
    let baseline_writes = fake.asset_writes_for(&top_key);
    let baseline_count = baseline_writes.len();
    let baseline_write = baseline_writes
        .last()
        .expect("startup full republish must write the quiet book");
    assert_eq!(baseline_write.top_ttl_seconds, Some(1));
    let baseline_published_at = parse_top(baseline_write)["published_at_ms"]
        .as_u64()
        .expect("published_at_ms must be an integer");

    wait_for_metric(&handle, |metrics| metrics.heartbeat_republish_rounds >= 1).await;
    fake.wait_until(|state| {
        state
            .asset_writes
            .iter()
            .filter(|write| write.top_key == top_key)
            .count()
            > baseline_count
    })
    .await;

    let latest = fake
        .asset_writes_for(&top_key)
        .last()
        .cloned()
        .expect("heartbeat must republish the quiet book");
    assert_eq!(latest.top_ttl_seconds, Some(1));
    let latest_top = parse_top(&latest);
    assert_eq!(latest_top["timestamp"], "100");
    assert!(
        latest_top["published_at_ms"]
            .as_u64()
            .expect("published_at_ms must be an integer")
            > baseline_published_at
    );
    assert!(handle.metrics().heartbeat_republish_writes >= 2);

    shutdown(handle, task).await;
}

#[tokio::test]
async fn concurrent_heartbeat_and_incremental_publish_never_regress_published_at() {
    let books = shared_books();
    install_both_books(&books);
    let client = BlockingRedisClient::new();
    let mut config = test_config();
    config.coalesce_window = Duration::from_millis(1);
    config.republish_interval = Duration::from_millis(300);
    let (handle, task) = RedisPublisher::spawn(client.clone(), books.clone(), config).unwrap();

    wait_for_metric(&handle, |metrics| metrics.full_resyncs_completed >= 1).await;
    let yes_key = asset_top_key(YES_ASSET);
    let no_key = asset_top_key(NO_ASSET);
    let yes_baseline = client.inner.asset_writes_for(&yes_key).len();
    let no_baseline = client.inner.asset_writes_for(&no_key).len();

    client.block_next_asset_write();
    client.wait_until_asset_write_is_blocked().await;

    let update_books = books.clone();
    let update_handle = handle.clone();
    tokio::spawn(async move {
        assert!(matches!(
            install_verified_snapshot(&update_books, YES_ASSET, "200", "0.45"),
            ApplyOutcome::Applied { verified: true, .. }
        ));
        assert!(matches!(
            install_verified_snapshot(&update_books, NO_ASSET, "200", "0.35"),
            ApplyOutcome::Applied { verified: true, .. }
        ));
        assert_ne!(
            update_handle.notify_asset(YES_ASSET, RedisPublishChange::BookChanged),
            RedisEnqueueResult::Closed
        );
        assert_ne!(
            update_handle.notify_asset(NO_ASSET, RedisPublishChange::BookChanged),
            RedisEnqueueResult::Closed
        );
    })
    .await
    .expect("concurrent book update task must finish");
    client.release_asset_write();

    wait_for_metric(&handle, |metrics| metrics.heartbeat_republish_rounds >= 1).await;
    client
        .inner
        .wait_until(|state| {
            [YES_ASSET, NO_ASSET].into_iter().all(|asset_id| {
                let key = asset_top_key(asset_id);
                state
                    .asset_writes
                    .iter()
                    .any(|write| write.top_key == key && parse_top(write)["timestamp"] == "200")
            })
        })
        .await;

    let yes_writes = client.inner.asset_writes_for(&yes_key);
    let no_writes = client.inner.asset_writes_for(&no_key);
    assert_eq!(yes_writes.len(), yes_baseline + 1);
    assert_eq!(no_writes.len(), no_baseline + 2);
    for writes in [&yes_writes, &no_writes] {
        let published_at = writes
            .iter()
            .map(|write| {
                parse_top(write)["published_at_ms"]
                    .as_u64()
                    .expect("published_at_ms must be an integer")
            })
            .collect::<Vec<_>>();
        assert!(
            published_at.windows(2).all(|window| window[0] < window[1]),
            "published_at_ms regressed: {published_at:?}"
        );
    }
    assert_eq!(parse_top(yes_writes.last().unwrap())["timestamp"], "200");
    assert_eq!(parse_top(no_writes.last().unwrap())["timestamp"], "200");

    shutdown(handle, task).await;
}

#[tokio::test]
async fn disabling_republish_preserves_event_driven_asset_behavior() {
    let books = shared_books();
    install_both_books(&books);
    let fake = FakeRedisClient::new(true);
    let mut config = test_config();
    config.coalesce_window = Duration::from_millis(1);
    config.heartbeat_interval = Duration::from_millis(30);
    config.republish_interval = Duration::ZERO;
    let (handle, task) = RedisPublisher::spawn(fake.clone(), books, config).unwrap();

    wait_for_metric(&handle, |metrics| metrics.full_resyncs_completed >= 1).await;
    let yes_writes = fake.asset_writes_for(&asset_top_key(YES_ASSET)).len();
    let no_writes = fake.asset_writes_for(&asset_top_key(NO_ASSET)).len();
    fake.wait_until(|state| state.health_batches.len() >= 2)
        .await;

    assert_eq!(
        fake.asset_writes_for(&asset_top_key(YES_ASSET)).len(),
        yes_writes
    );
    assert_eq!(
        fake.asset_writes_for(&asset_top_key(NO_ASSET)).len(),
        no_writes
    );
    assert_eq!(handle.metrics().heartbeat_republish_rounds, 0);
    assert_eq!(handle.metrics().heartbeat_republish_writes, 0);

    shutdown(handle, task).await;
}

#[tokio::test]
async fn health_heartbeats_use_legacy_source_scoped_keys_and_refresh_ttl() {
    let books = SharedBookSet::new(BookSet::new());
    let fake = FakeRedisClient::new(true);
    let mut config = test_config();
    config.heartbeat_interval = Duration::from_millis(40);
    config.coalesce_window = Duration::from_millis(1);
    let (handle, task) = RedisPublisher::spawn(fake.clone(), books, config).unwrap();

    fake.wait_until(|state| !state.health_batches.is_empty())
        .await;
    let expected_keys = BTreeSet::from([
        "pm:v1:runtime:test-source:market_ws".to_owned(),
        "pm:v1:runtime:test-source:discovery".to_owned(),
        "pm:v1:runtime:test-source:orderbook_validation".to_owned(),
    ]);
    let first = fake
        .health_batches()
        .first()
        .cloned()
        .expect("initial heartbeat must exist");
    assert_eq!(
        first
            .iter()
            .map(|write| write.key.clone())
            .collect::<BTreeSet<_>>(),
        expected_keys
    );
    assert!(first.iter().all(|write| write.ttl_seconds == 3));

    let _ = handle.report_health(
        HealthComponent::MarketWs,
        RedisRuntimeHealth::new("connected").with_field("subscribed_asset_count", "2"),
    );
    fake.wait_until(|state| state.health_batches.len() >= 2)
        .await;
    let updated = fake
        .health_batches()
        .last()
        .cloned()
        .expect("updated heartbeat must exist");
    let market_ws = updated
        .iter()
        .find(|write| write.key.ends_with(":market_ws"))
        .expect("market_ws health key must exist");
    assert_eq!(market_ws.fields["state"], "connected");
    assert_eq!(market_ws.fields["subscribed_asset_count"], "2");
    assert_eq!(market_ws.fields["source"], "test-source");

    fake.wait_until(|state| state.health_batches.len() >= 3)
        .await;
    let refreshed = fake
        .health_batches()
        .last()
        .cloned()
        .expect("periodic heartbeat must exist");
    let market_ws = refreshed
        .iter()
        .find(|write| write.key.ends_with(":market_ws"))
        .expect("refreshed market_ws key must exist");
    assert_eq!(market_ws.fields["state"], "connected");
    shutdown(handle, task).await;
}

#[tokio::test]
async fn reference_evidence_is_set_only_for_persisted_lineage_and_deleted_on_barrier() {
    let unique = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let base = std::env::temp_dir().join(format!(
        "pm-redis-reference-evidence-{}-{unique}",
        std::process::id()
    ));
    let raw_path = base.with_extension("jsonl");
    let journal_path = base.with_extension("causal.jsonl");
    let (mut recorder, raw_writer) = AsyncJsonlRecorder::create_rotating_with_run_id(
        &raw_path,
        16,
        1024 * 1024,
        "test-marketdata-1",
    )
    .await
    .unwrap();
    let raw_status = recorder.status();
    let (journal, journal_writer) =
        ReferenceJournalHandle::create(&journal_path, 16, raw_status.clone())
            .await
            .unwrap();

    let books = shared_books();
    let mut protocol = MarketWsProtocol::new_shared(
        books.clone(),
        BackoffPolicy::default(),
        Duration::from_secs(30),
    );
    protocol.install_reference_journal(journal.clone());
    protocol.on_connected(Duration::from_secs(1));
    protocol.on_subscribe_success(Duration::from_secs(2));
    let snapshot = signed_snapshot(YES_ASSET, "100", "0.4");
    let mut payload = serde_json::to_value(&snapshot).unwrap();
    payload
        .as_object_mut()
        .unwrap()
        .insert("event_type".to_owned(), Value::String("book".to_owned()));
    let receipt = recorder
        .try_record_with_receipt(RecordingLine::new(
            1,
            RecordingKind::WsEvent,
            payload.clone(),
        ))
        .unwrap()
        .unwrap();
    let _ = protocol.handle_recorded_json_value(payload, Some(receipt));

    let fake = FakeRedisClient::new(true);
    let (handle, task) = RedisPublisher::spawn(fake.clone(), books.clone(), test_config()).unwrap();
    let top_key = asset_top_key(YES_ASSET);
    fake.wait_until(|state| {
        state.asset_writes.iter().any(|write| {
            write.top_key == top_key
                && matches!(
                    write.reference_evidence,
                    RedisReferenceEvidenceWrite::Set { .. }
                )
        })
    })
    .await;
    let startup = fake.asset_writes_for(&top_key);
    let latest = startup.last().unwrap();
    let evidence_json = match &latest.reference_evidence {
        RedisReferenceEvidenceWrite::Set { json, .. } => json,
        RedisReferenceEvidenceWrite::Delete { .. } => panic!("complete evidence must be set"),
    };
    let evidence: Value = serde_json::from_str(evidence_json).unwrap();
    assert_eq!(evidence["schema_version"], 1);
    assert_eq!(evidence["view_version"], parse_top(latest)["view_version"]);
    assert_eq!(evidence["producer_instance_id"], "test-marketdata-1");
    assert_eq!(evidence["lineage"]["status"]["kind"], "complete");

    let ingress = raw_status.ingress_guard();
    let baseline = startup.len();
    let _ = handle.notify_asset(YES_ASSET, RedisPublishChange::StateChanged);
    fake.wait_until(|state| {
        state
            .asset_writes
            .iter()
            .filter(|write| write.top_key == top_key)
            .count()
            > baseline
    })
    .await;
    let writes = fake.asset_writes_for(&top_key);
    assert!(matches!(
        writes.last().unwrap().reference_evidence,
        RedisReferenceEvidenceWrite::Delete { .. }
    ));

    let pending_baseline = writes.len();
    drop(ingress);
    fake.wait_until(|state| {
        state
            .asset_writes
            .iter()
            .filter(|write| write.top_key == top_key)
            .skip(pending_baseline)
            .any(|write| {
                matches!(
                    write.reference_evidence,
                    RedisReferenceEvidenceWrite::Set { .. }
                )
            })
    })
    .await;

    let baseline = fake.asset_writes_for(&top_key).len();
    drop(recorder);
    raw_writer.await.unwrap().unwrap();
    fake.wait_until(|state| {
        state
            .asset_writes
            .iter()
            .filter(|write| write.top_key == top_key)
            .count()
            > baseline
    })
    .await;
    let writes = fake.asset_writes_for(&top_key);
    assert!(matches!(
        writes.last().unwrap().reference_evidence,
        RedisReferenceEvidenceWrite::Delete { .. }
    ));

    shutdown(handle, task).await;
    journal.shutdown().await.unwrap();
    journal_writer.await.unwrap().unwrap();
    let index_path = raw_path.with_file_name(format!(
        "{}.index.jsonl",
        raw_path.file_name().unwrap().to_string_lossy()
    ));
    tokio::fs::remove_file(raw_path).await.unwrap();
    tokio::fs::remove_file(index_path).await.unwrap();
    tokio::fs::remove_file(journal_path).await.unwrap();
}

#[tokio::test]
async fn global_reference_gate_invalidates_before_per_asset_gap_sweep() {
    let unique = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let base = std::env::temp_dir().join(format!(
        "pm-redis-reference-gate-{}-{unique}",
        std::process::id()
    ));
    let raw_path = base.with_extension("jsonl");
    let journal_path = base.with_extension("causal.jsonl");
    let (mut recorder, raw_writer) = AsyncJsonlRecorder::create_rotating_with_run_id(
        &raw_path,
        32,
        1024 * 1024,
        "test-marketdata-1",
    )
    .await
    .unwrap();
    let (journal, journal_writer) =
        ReferenceJournalHandle::create(&journal_path, 32, recorder.status())
            .await
            .unwrap();

    let books = shared_books();
    let mut protocol = MarketWsProtocol::new_shared(
        books.clone(),
        BackoffPolicy::default(),
        Duration::from_secs(30),
    );
    protocol.install_reference_journal(journal.clone());
    protocol.on_connected(Duration::from_secs(1));
    protocol.on_subscribe_success(Duration::from_secs(2));
    for (ordinal, (asset_id, bid)) in [(YES_ASSET, "0.4"), (NO_ASSET, "0.3")]
        .into_iter()
        .enumerate()
    {
        let mut payload = serde_json::to_value(signed_snapshot(asset_id, "100", bid)).unwrap();
        payload
            .as_object_mut()
            .unwrap()
            .insert("event_type".to_owned(), Value::String("book".to_owned()));
        let receipt = recorder
            .try_record_with_receipt(RecordingLine::new(
                u64::try_from(ordinal + 1).unwrap(),
                RecordingKind::WsEvent,
                payload.clone(),
            ))
            .unwrap()
            .unwrap();
        let _ = protocol.handle_recorded_json_value(payload, Some(receipt));
    }

    let blocking = BlockingRedisClient::new();
    let fake = blocking.inner.clone();
    let mut config = test_config();
    config.health_ttl = Duration::from_secs(1);
    config.heartbeat_interval = Duration::from_millis(20);
    let (handle, task) = RedisPublisher::spawn(blocking.clone(), books, config).unwrap();
    protocol.set_redis_publisher(handle.clone());
    fake.wait_until(|state| {
        let gate_ready = state
            .reference_evidence_health_writes
            .last()
            .is_some_and(|write| {
                serde_json::from_str::<Value>(&write.json)
                    .is_ok_and(|document| document["state"] == "ready")
            });
        let complete_assets = state
            .asset_writes
            .iter()
            .filter(|write| {
                matches!(
                    write.reference_evidence,
                    RedisReferenceEvidenceWrite::Set { .. }
                )
            })
            .map(|write| write.top_key.clone())
            .collect::<BTreeSet<_>>();
        gate_ready
            && complete_assets.contains(&asset_top_key(YES_ASSET))
            && complete_assets.contains(&asset_top_key(NO_ASSET))
    })
    .await;
    let initial_gate = fake
        .lock()
        .reference_evidence_health_writes
        .last()
        .cloned()
        .unwrap();
    assert_eq!(
        initial_gate.key,
        source_reference_evidence_health_key("test-source")
    );
    let initial_gate: Value = serde_json::from_str(&initial_gate.json).unwrap();
    let initial_gate_writes = fake.lock().reference_evidence_health_writes.len();
    fake.wait_until(|state| {
        state.reference_evidence_health_writes.len() > initial_gate_writes
            && state
                .reference_evidence_health_writes
                .last()
                .is_some_and(|write| {
                    write.ttl_seconds == 1
                        && serde_json::from_str::<Value>(&write.json).is_ok_and(|document| {
                            document["state"] == "ready"
                                && document["global_invalidation_epoch"]
                                    == initial_gate["global_invalidation_epoch"]
                        })
                })
    })
    .await;

    blocking.block_next_asset_write();
    protocol.record_recording_failure();
    blocking.wait_until_asset_write_is_blocked().await;
    let invalid_gate = fake
        .lock()
        .reference_evidence_health_writes
        .last()
        .cloned()
        .unwrap();
    let invalid_gate: Value = serde_json::from_str(&invalid_gate.json).unwrap();
    assert_eq!(invalid_gate["state"], "invalid");
    assert!(
        invalid_gate["global_invalidation_epoch"].as_u64()
            > initial_gate["global_invalidation_epoch"].as_u64()
    );

    blocking.release_asset_write();
    fake.wait_until(|state| {
        state
            .reference_evidence_health_writes
            .last()
            .is_some_and(|write| {
                serde_json::from_str::<Value>(&write.json).is_ok_and(|document| {
                    document["state"] == "ready"
                        && document["global_invalidation_epoch"]
                            == invalid_gate["global_invalidation_epoch"]
                })
            })
            && [YES_ASSET, NO_ASSET].into_iter().all(|asset_id| {
                state
                    .asset_writes
                    .iter()
                    .rev()
                    .find(|write| write.top_key == asset_top_key(asset_id))
                    .is_some_and(|write| {
                        matches!(
                            write.reference_evidence,
                            RedisReferenceEvidenceWrite::Delete { .. }
                        )
                    })
            })
    })
    .await;

    drop(protocol);
    shutdown(handle, task).await;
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
async fn dedicated_retirement_survives_normal_backpressure_and_precedes_ready_gate() {
    let unique = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let base = std::env::temp_dir().join(format!(
        "pm-redis-retirement-pressure-{}-{unique}",
        std::process::id()
    ));
    let raw_path = base.with_extension("jsonl");
    let journal_path = base.with_extension("causal.jsonl");
    let (recorder, raw_writer) = AsyncJsonlRecorder::create_rotating_with_run_id(
        &raw_path,
        16,
        1024 * 1024,
        "test-marketdata-1",
    )
    .await
    .unwrap();
    let (journal, journal_writer) =
        ReferenceJournalHandle::create(&journal_path, 16, recorder.status())
            .await
            .unwrap();
    let books = shared_books();
    books.write().install_reference_journal(journal.clone());

    let blocking = BlockingRedisClient::new();
    let fake = blocking.inner.clone();
    let mut config = test_config();
    config.channel_capacity = 1;
    config.coalesce_window = Duration::ZERO;
    config.heartbeat_interval = Duration::from_secs(60);
    let (handle, task) = RedisPublisher::spawn(blocking.clone(), books.clone(), config).unwrap();
    fake.wait_until(|state| {
        state
            .reference_evidence_health_writes
            .last()
            .is_some_and(|write| {
                serde_json::from_str::<Value>(&write.json)
                    .is_ok_and(|document| document["state"] == "ready")
            })
    })
    .await;
    wait_for_metric(&handle, |metrics| metrics.full_resyncs_completed >= 1).await;
    let gate_baseline = fake.lock().reference_evidence_health_writes.len();
    let completed_baseline = handle.metrics().full_resyncs_completed;

    blocking.block_next_asset_write();
    assert_ne!(handle.request_full_resync(), RedisEnqueueResult::Closed);
    blocking.wait_until_asset_write_is_blocked().await;

    books
        .write()
        .apply_subscription_diff(&SubscriptionDiff {
            removed: vec![market()],
            ..SubscriptionDiff::default()
        })
        .unwrap();
    assert_eq!(
        handle.notify_asset(NO_ASSET, RedisPublishChange::StateChanged),
        RedisEnqueueResult::Enqueued,
        "the first stale normal intent must fill the bounded channel"
    );
    assert_eq!(
        handle.report_health(
            HealthComponent::MarketWs,
            RedisRuntimeHealth::new("retirement_pressure"),
        ),
        RedisEnqueueResult::Coalesced,
        "normal overflow must also be occupied while the writer is blocked"
    );
    assert_eq!(
        handle.retire_asset(YES_ASSET),
        RedisEnqueueResult::Enqueued,
        "retirement must remain lossless while the bounded channel is full"
    );
    assert_eq!(
        handle.notify_asset(YES_ASSET, RedisPublishChange::StateChanged),
        RedisEnqueueResult::Coalesced,
        "a newer post-removal normal intent must spill into overflow"
    );
    assert_eq!(
        handle.request_full_resync(),
        RedisEnqueueResult::FullResyncScheduled
    );

    blocking.block_next_asset_delete();
    blocking.release_asset_write();
    blocking.wait_until_asset_delete_is_blocked().await;
    let gates_before_delete = fake.lock().reference_evidence_health_writes[gate_baseline..]
        .iter()
        .map(|write| {
            serde_json::from_str::<Value>(&write.json).unwrap()["state"]
                .as_str()
                .unwrap()
                .to_owned()
        })
        .collect::<Vec<_>>();
    assert_eq!(gates_before_delete, ["invalid", "invalid"]);

    blocking.release_asset_delete();
    fake.wait_until(|state| {
        state
            .reference_evidence_health_writes
            .last()
            .is_some_and(|write| {
                serde_json::from_str::<Value>(&write.json)
                    .is_ok_and(|document| document["state"] == "ready")
            })
            && state
                .asset_deletes
                .iter()
                .any(|delete| delete.top_key == asset_top_key(YES_ASSET))
    })
    .await;

    {
        let state = fake.lock();
        let gate_states = state.reference_evidence_health_writes[gate_baseline..]
            .iter()
            .map(|write| {
                serde_json::from_str::<Value>(&write.json).unwrap()["state"]
                    .as_str()
                    .unwrap()
                    .to_owned()
            })
            .collect::<Vec<_>>();
        assert_eq!(gate_states, ["invalid", "invalid", "ready"]);
        let delete = state
            .asset_deletes
            .iter()
            .find(|delete| delete.top_key == asset_top_key(YES_ASSET))
            .expect("dedicated retirement must reach Redis before Ready");
        assert_eq!(delete.snapshot_key, asset_snapshot_key(YES_ASSET));
        assert_eq!(
            delete.reference_evidence_key,
            pm_marketdata::asset_reference_evidence_key(YES_ASSET)
        );
    }
    assert_eq!(
        handle.metrics().full_resyncs_completed,
        completed_baseline + 1,
        "only the stable replacement sweep may be counted as complete"
    );

    shutdown(handle, task).await;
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
async fn mid_sweep_force_full_resync_never_reopens_old_gate() {
    let unique = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let base = std::env::temp_dir().join(format!(
        "pm-redis-mid-sweep-gate-{}-{unique}",
        std::process::id()
    ));
    let raw_path = base.with_extension("jsonl");
    let journal_path = base.with_extension("causal.jsonl");
    let (recorder, raw_writer) = AsyncJsonlRecorder::create_rotating_with_run_id(
        &raw_path,
        16,
        1024 * 1024,
        "test-marketdata-1",
    )
    .await
    .unwrap();
    let (journal, journal_writer) =
        ReferenceJournalHandle::create(&journal_path, 16, recorder.status())
            .await
            .unwrap();
    let books = shared_books();
    books.write().install_reference_journal(journal.clone());

    let blocking = BlockingRedisClient::new();
    let fake = blocking.inner.clone();
    let mut config = test_config();
    config.heartbeat_interval = Duration::from_secs(60);
    let (handle, task) = RedisPublisher::spawn(blocking.clone(), books, config).unwrap();
    fake.wait_until(|state| {
        state
            .reference_evidence_health_writes
            .last()
            .is_some_and(|write| {
                serde_json::from_str::<Value>(&write.json)
                    .is_ok_and(|document| document["state"] == "ready")
            })
    })
    .await;
    wait_for_metric(&handle, |metrics| metrics.full_resyncs_completed >= 1).await;
    let gate_baseline = fake.lock().reference_evidence_health_writes.len();
    let completed_baseline = handle.metrics().full_resyncs_completed;

    blocking.block_next_asset_write();
    assert_ne!(handle.request_full_resync(), RedisEnqueueResult::Closed);
    blocking.wait_until_asset_write_is_blocked().await;
    assert_ne!(handle.request_full_resync(), RedisEnqueueResult::Closed);
    assert_ne!(
        handle.report_health(
            HealthComponent::MarketWs,
            RedisRuntimeHealth::new("mid_sweep_followup"),
        ),
        RedisEnqueueResult::Closed
    );
    blocking.release_asset_write();

    fake.wait_until(|state| {
        state.health_batches.iter().any(|batch| {
            batch.iter().any(|write| {
                write.key.ends_with(":market_ws")
                    && write.fields.get("state").map(String::as_str) == Some("mid_sweep_followup")
            })
        })
    })
    .await;

    let gate_states = fake.lock().reference_evidence_health_writes[gate_baseline..]
        .iter()
        .map(|write| {
            serde_json::from_str::<Value>(&write.json).unwrap()["state"]
                .as_str()
                .unwrap()
                .to_owned()
        })
        .collect::<Vec<_>>();
    assert_eq!(gate_states, ["invalid", "invalid", "ready"]);
    assert_eq!(
        handle.metrics().full_resyncs_completed,
        completed_baseline + 1,
        "only the stable replacement sweep may be counted as complete"
    );

    shutdown(handle, task).await;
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

#[cfg(feature = "redis-integration")]
#[tokio::test]
#[ignore = "requires PM_TEST_REDIS_URL and an explicitly provisioned Redis"]
async fn optional_real_redis_pipeline_smoke_test() {
    let url = std::env::var("PM_TEST_REDIS_URL")
        .expect("PM_TEST_REDIS_URL must point to the disposable integration Redis");
    let client =
        pm_marketdata::RedisMaterializedViewClient::from_url(&url).expect("Redis URL must parse");
    let unique = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let asset_id = format!("integration-test-{}-{unique}", std::process::id());
    let lifecycle_key = asset_lifecycle_key(&asset_id);
    let top_key = asset_top_key(&asset_id);
    let snapshot_key = asset_snapshot_key(&asset_id);
    let evidence_key = pm_marketdata::asset_reference_evidence_key(&asset_id);
    let producer_a = format!("integration-producer-a-{unique}");
    let producer_b = format!("integration-producer-b-{unique}");
    let epoch_a = client
        .claim_producer_epoch("integration-test", &producer_a)
        .await
        .unwrap();
    let epoch_b = client
        .claim_producer_epoch("integration-test", &producer_b)
        .await
        .unwrap();
    assert!(epoch_b > epoch_a);
    let write = |producer: &str, epoch: u64, revision: u64, json: &str| RedisAssetWrite {
        lifecycle_key: lifecycle_key.clone(),
        producer_instance_id: producer.to_owned(),
        producer_epoch: epoch,
        revision,
        allow_producer_takeover: true,
        top_key: top_key.clone(),
        top_json: json.to_owned(),
        top_ttl_seconds: Some(180),
        snapshot_key: snapshot_key.clone(),
        snapshot: None,
        reference_evidence: RedisReferenceEvidenceWrite::Delete {
            key: evidence_key.clone(),
        },
    };
    client
        .write_asset(&write(&producer_a, epoch_a, 10, r#"{"producer":"a"}"#))
        .await
        .expect("first producer write succeeds");
    client
        .write_asset(&write(&producer_b, epoch_b, 1, r#"{"producer":"b"}"#))
        .await
        .expect("new producer full-resync takeover succeeds");
    client
        .delete_asset(&RedisAssetDelete {
            lifecycle_key: lifecycle_key.clone(),
            producer_instance_id: producer_a,
            producer_epoch: epoch_a,
            revision: u64::MAX,
            allow_producer_takeover: false,
            lifecycle_ttl_seconds: 86_400,
            top_key: top_key.clone(),
            snapshot_key: snapshot_key.clone(),
            reference_evidence_key: evidence_key.clone(),
        })
        .await
        .expect("old late delete is a successful no-op");

    let archive = RedisRetiredReferenceEvidenceWrite {
        key: retired_reference_evidence_key(&asset_id, &producer_b, 17),
        json: r#"{"frozen":"exact"}"#.to_owned(),
        expires_at_ms: SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|duration| u64::try_from(duration.as_millis()).unwrap())
            .unwrap()
            + 60_000,
    };
    client
        .write_retired_reference_evidence(&archive)
        .await
        .unwrap();
    client
        .write_retired_reference_evidence(&archive)
        .await
        .expect("exact retry is idempotent");
    let collision = RedisRetiredReferenceEvidenceWrite {
        json: r#"{"frozen":"different"}"#.to_owned(),
        ..archive.clone()
    };
    assert!(client
        .write_retired_reference_evidence(&collision)
        .await
        .is_err());

    let raw_client = redis::Client::open(url.as_str()).unwrap();
    let mut connection = raw_client.get_multiplexed_async_connection().await.unwrap();
    let retained_top: Option<String> = redis::cmd("GET")
        .arg(&top_key)
        .query_async(&mut connection)
        .await
        .unwrap();
    assert_eq!(retained_top.as_deref(), Some(r#"{"producer":"b"}"#));
    let live_lifecycle_pttl: i64 = redis::cmd("PTTL")
        .arg(&lifecycle_key)
        .query_async(&mut connection)
        .await
        .unwrap();
    assert_eq!(
        live_lifecycle_pttl, -1,
        "a live lifecycle fence must be persistent"
    );

    client
        .delete_asset(&RedisAssetDelete {
            lifecycle_key: lifecycle_key.clone(),
            producer_instance_id: producer_b.clone(),
            producer_epoch: epoch_b,
            revision: 2,
            allow_producer_takeover: false,
            lifecycle_ttl_seconds: 86_400,
            top_key: top_key.clone(),
            snapshot_key: snapshot_key.clone(),
            reference_evidence_key: evidence_key.clone(),
        })
        .await
        .expect("current producer tombstone succeeds");
    let retirement_reader =
        pm_validator::RedisViewReaderClient::new(&url, Duration::from_secs(2)).unwrap();
    let retired_read = retirement_reader
        .read_retirement_asset(&asset_id)
        .await
        .unwrap();
    assert!(retired_read.live_keys_absent);
    assert!(retired_read.lifecycle_pttl_ms > 0);
    assert_eq!(
        retired_read.lifecycle_token,
        Some(format!("{epoch_b}:2:{producer_b}"))
    );
    // Redis 7+ must enforce the reader's command, not merely rely on a read-only Lua body.
    let acl_user = format!("retirement-reader-{unique}");
    let _: () = redis::cmd("ACL")
        .arg("SETUSER")
        .arg(&acl_user)
        .arg("on")
        .arg("nopass")
        .arg("resetkeys")
        .arg("-@all")
        .arg("+get")
        .arg("+mget")
        .arg("+pttl")
        .arg("+eval_ro")
        .arg("+client")
        .arg(format!("~{top_key}"))
        .arg(format!("~{snapshot_key}"))
        .arg(format!("~{evidence_key}"))
        .arg(format!("~{lifecycle_key}"))
        .query_async(&mut connection)
        .await
        .expect("integration Redis must support Redis 7+ EVAL_RO ACL");
    let mut readonly_url = reqwest::Url::parse(&url).unwrap();
    readonly_url.set_username(&acl_user).unwrap();
    readonly_url
        .set_password(Some("disposable-nopass-user"))
        .unwrap();
    let readonly_reader =
        pm_validator::RedisViewReaderClient::new(readonly_url.as_str(), Duration::from_secs(2))
            .unwrap();
    assert!(
        readonly_reader
            .read_retirement_asset(&asset_id)
            .await
            .unwrap()
            .live_keys_absent
    );
    let mut readonly_connection = redis::Client::open(readonly_url.as_str())
        .unwrap()
        .get_multiplexed_tokio_connection()
        .await
        .unwrap();
    let denied_set: redis::RedisResult<()> = redis::cmd("SET")
        .arg(&top_key)
        .arg("must-not-write")
        .query_async(&mut readonly_connection)
        .await;
    assert_eq!(denied_set.unwrap_err().code(), Some("NOPERM"));
    let denied_eval: redis::RedisResult<i64> = redis::cmd("EVAL")
        .arg("return 1")
        .arg(0)
        .query_async(&mut readonly_connection)
        .await;
    assert_eq!(
        denied_eval.unwrap_err().code(),
        Some("NOPERM"),
        "ordinary EVAL must remain forbidden to the reader"
    );
    drop(readonly_connection);
    drop(readonly_reader);
    let removed: u64 = redis::cmd("ACL")
        .arg("DELUSER")
        .arg(&acl_user)
        .query_async(&mut connection)
        .await
        .unwrap();
    assert_eq!(removed, 1);
    let retired_lifecycle_pttl: i64 = redis::cmd("PTTL")
        .arg(&lifecycle_key)
        .query_async(&mut connection)
        .await
        .unwrap();
    assert!(
        retired_lifecycle_pttl > 0 && retired_lifecycle_pttl <= 86_400_000,
        "a retirement lifecycle fence must retain the configured TTL"
    );
    client
        .write_asset(&write(
            &producer_b,
            epoch_b,
            3,
            r#"{"producer":"b-readded"}"#,
        ))
        .await
        .expect("same producer re-add clears the tombstone TTL");
    let readded_read = retirement_reader
        .read_retirement_asset(&asset_id)
        .await
        .unwrap();
    assert!(!readded_read.live_keys_absent);
    assert_eq!(readded_read.lifecycle_pttl_ms, -1);
    assert_ne!(readded_read.lifecycle_token, retired_read.lifecycle_token);
    let readded_lifecycle_pttl: i64 = redis::cmd("PTTL")
        .arg(&lifecycle_key)
        .query_async(&mut connection)
        .await
        .unwrap();
    assert_eq!(
        readded_lifecycle_pttl, -1,
        "a live re-add must replace the expiring tombstone with a persistent fence"
    );
    let archive_ttl: i64 = redis::cmd("TTL")
        .arg(&archive.key)
        .query_async(&mut connection)
        .await
        .unwrap();
    assert!(archive_ttl > 0 && archive_ttl <= 60);
    let short_archive = RedisRetiredReferenceEvidenceWrite {
        key: retired_reference_evidence_key(&asset_id, &producer_b, 18),
        json: r#"{"frozen":"short"}"#.to_owned(),
        expires_at_ms: SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|duration| u64::try_from(duration.as_millis()).unwrap())
            .unwrap()
            + 100,
    };
    client
        .write_retired_reference_evidence(&short_archive)
        .await
        .unwrap();
    sleep(Duration::from_millis(150)).await;
    client
        .write_retired_reference_evidence(&short_archive)
        .await
        .expect("expired retry is refused without transport failure");
    let expired_value: Option<String> = redis::cmd("GET")
        .arg(&short_archive.key)
        .query_async(&mut connection)
        .await
        .unwrap();
    assert_eq!(expired_value, None, "expired archive must not be recreated");
    let _: usize = redis::cmd("DEL")
        .arg(&[
            &lifecycle_key,
            &top_key,
            &snapshot_key,
            &evidence_key,
            &archive.key,
            &short_archive.key,
        ])
        .query_async(&mut connection)
        .await
        .unwrap();
}
