use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use pm_core::types::rest::OrderBookResponse;
use pm_core::types::{BookLevel, Price, Size};
use pm_marketdata::{
    runtime_health_key, BackoffPolicy, BookSet, ComponentHealthState, ConnectionBackoff,
    DiscoveredMarket, DiscoveryHealth, HealthComponent, HealthPolicy, LatencyObservation,
    MarketSource, MarketWsProtocol, MetricsConfig, MetricsRegistry, RedisEpochFuture,
    RedisPublisher, RedisPublisherConfig, RedisRuntimeHealth, RedisViewClient, RedisViewFuture,
    RuntimeHealthSnapshot, SharedBookSet, SloThresholds,
};
use pm_orderbook::{generate_orderbook_summary_hash, ApplyOutcome, DirtyReason};
use serde_json::Value;
use tracing::Level;
use tracing_subscriber::layer::{Context, SubscriberExt};
use tracing_subscriber::{Layer, Registry};

const MARKET: &str = "condition-metrics";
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
        condition_id: MARKET.to_owned(),
        yes_asset_id: YES_ASSET.to_owned(),
        no_asset_id: NO_ASSET.to_owned(),
        slug: "bitcoin-up-or-down-metrics".to_owned(),
        event_slug: "bitcoin-up-or-down-metrics".to_owned(),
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

fn signed_snapshot(asset_id: &str, timestamp: &str) -> OrderBookResponse {
    let mut snapshot = OrderBookResponse {
        market: MARKET.to_owned(),
        asset_id: asset_id.to_owned(),
        timestamp: timestamp.to_owned(),
        hash: String::new(),
        bids: vec![level("0.4", "100")],
        asks: vec![level("0.6", "100")],
        min_order_size: size("100"),
        tick_size: price("0.01"),
        neg_risk: false,
        last_trade_price: Some(price("0.5").into()),
    };
    snapshot.hash = generate_orderbook_summary_hash(&snapshot).expect("snapshot must be hashable");
    snapshot
}

fn latency_sample(sample_us: u64) -> LatencyObservation {
    LatencyObservation {
        recv_ts_us: 10_000_u64.saturating_add(sample_us),
        exchange_ts_us: Some(10_000),
        socket_receive_mono_us: 0,
        decode_complete_mono_us: sample_us,
        apply_complete_mono_us: sample_us.saturating_mul(2),
        publish_intent_complete_mono_us: sample_us.saturating_mul(3),
        dispositions: 1,
    }
}

#[test]
fn lock_free_latency_ring_reports_correct_nearest_rank_percentiles_and_json() {
    let registry = MetricsRegistry::new(MetricsConfig {
        latency_window_capacity: 100,
        ..MetricsConfig::default()
    })
    .expect("metrics config must be valid");
    let handle = registry.handle();

    for sample_us in 1..=100 {
        handle.observe_latency(&latency_sample(sample_us));
    }

    let snapshot = registry.snapshot();
    for histogram in [
        &snapshot.latency.exchange_to_receive,
        &snapshot.latency.receive_to_decode,
        &snapshot.latency.decode_to_apply,
        &snapshot.latency.apply_to_publish_intent,
    ] {
        assert_eq!(histogram.samples_seen, 100);
        assert_eq!(histogram.window_samples, 100);
        assert_eq!(histogram.p50_us, Some(50));
        assert_eq!(histogram.p95_us, Some(95));
        assert_eq!(histogram.p99_us, Some(99));
    }

    let json = snapshot.to_json().expect("metrics snapshot must serialize");
    let value: serde_json::Value =
        serde_json::from_str(&json).expect("metrics snapshot must be valid JSON");
    assert_eq!(value["schema_version"], 1);
    assert_eq!(value["latency"]["decode_to_apply"]["p99_us"], 99);
    assert_eq!(value["websocket"]["last_trade_price_ignored"], 0);
    assert!(value["websocket"].get("last_trade_price_events").is_none());
    assert_eq!(value["resync"]["ambiguous_reconnect_requested"], 0);
    assert_eq!(value["resync"]["ambiguous_reconnect_delivery_failed"], 0);
    assert_eq!(value["resync"]["replay_hash_reconnect_requested"], 0);
    assert_eq!(value["resync"]["replay_hash_reconnect_delivery_failed"], 0);
    assert_eq!(value["resync"]["requests_coalesced_newer"], 0);
    assert_eq!(value["resync"]["requests_stale"], 0);
    assert_eq!(value["resync"]["rounds_superseded"], 0);
    assert_eq!(
        value["resync"]["target_refresh"]["ambiguous_resync_cutoff"]["requested"],
        0
    );
    assert_eq!(
        value["resync"]["target_refresh"]["verified_replay_hash_mismatch"]["succeeded"],
        0
    );
    assert_eq!(
        value["resync"]["target_refresh"]["persistent_rest_mismatch"]["delivery_failed"],
        0
    );
    assert_eq!(
        value["resync"]["target_refresh"]["snapshot_rollback_stall"]["stale"],
        0
    );

    let bounded = MetricsRegistry::new(MetricsConfig {
        latency_window_capacity: 5,
        ..MetricsConfig::default()
    })
    .expect("bounded metrics config must be valid");
    for sample_us in 1..=10 {
        bounded.handle().observe_latency(&latency_sample(sample_us));
    }
    let retained = bounded.snapshot();
    assert_eq!(retained.latency.receive_to_decode.samples_seen, 10);
    assert_eq!(retained.latency.receive_to_decode.window_samples, 5);
    assert_eq!(retained.latency.receive_to_decode.p50_us, Some(8));
}

#[test]
fn existing_ws_and_orderbook_counters_are_wired_into_the_unified_snapshot() {
    let registry = MetricsRegistry::default();
    let books = BookSet::from_markets([market()]).expect("book set must build");
    let mut protocol =
        MarketWsProtocol::new(books, BackoffPolicy::default(), Duration::from_secs(30))
            .with_metrics(registry.handle());
    let mut event =
        serde_json::to_value(signed_snapshot(YES_ASSET, "1000")).expect("snapshot must serialize");
    event
        .as_object_mut()
        .expect("snapshot must serialize as an object")
        .insert("event_type".to_owned(), Value::String("book".to_owned()));

    let report = protocol.handle_json_value(event);
    assert!(matches!(
        report.dispositions.as_slice(),
        [pm_marketdata::EventDisposition::Book {
            outcome: ApplyOutcome::Applied { verified: true, .. },
            ..
        }]
    ));

    let snapshot = registry.snapshot();
    assert_eq!(snapshot.websocket.json_frames, 1);
    assert_eq!(snapshot.websocket.events_seen, 1);
    assert_eq!(snapshot.websocket.book_events, 1);
    assert_eq!(snapshot.websocket.applied_book_updates, 1);
    assert_eq!(snapshot.orderbook.hash_verifications_succeeded, 1);

    let report = protocol.handle_json_value(serde_json::json!({
        "event_type": "price_change",
        "market": MARKET,
        "price_changes": [{
            "asset_id": YES_ASSET,
            "price": "0.5",
            "size": "80",
            "side": "BUY",
            "hash": "not-the-final-hash",
            "best_bid": "0.5",
            "best_ask": "0.6"
        }],
        "timestamp": "1001"
    }));
    assert!(matches!(
        report.dispositions.as_slice(),
        [pm_marketdata::EventDisposition::PriceChange {
            outcome: ApplyOutcome::Applied {
                verified: false,
                ..
            },
            ..
        }]
    ));
    assert_eq!(protocol.finalize_quiet_batches(Duration::ZERO), 1);
    let snapshot = registry.snapshot();
    assert_eq!(snapshot.orderbook.pending_batch_events, 1);
    assert_eq!(snapshot.orderbook.pending_batch_flushes, 1);
    assert_eq!(snapshot.orderbook.hash_verifications_failed, 1);
}

#[test]
fn slo_breach_only_warns_and_never_disconnects_the_market_ws() {
    let registry = MetricsRegistry::new(MetricsConfig {
        slo_thresholds: SloThresholds {
            exchange_to_receive: Some(Duration::from_micros(10)),
            receive_to_decode: Some(Duration::from_micros(10)),
            decode_to_apply: Some(Duration::from_micros(10)),
            apply_to_publish_intent: Some(Duration::from_micros(10)),
        },
        ..MetricsConfig::default()
    })
    .expect("metrics config must be valid");
    let metrics = registry.handle();
    let books = BookSet::from_markets([market()]).expect("book set must build");
    let mut protocol =
        MarketWsProtocol::new(books, BackoffPolicy::default(), Duration::from_secs(30))
            .with_metrics(metrics.clone());
    protocol.on_connected(Duration::from_secs(1));
    protocol.on_subscribe_success(Duration::from_secs(1));
    let before = protocol.connection_health();

    let warning_count = Arc::new(AtomicU64::new(0));
    let subscriber = Registry::default().with(WarnCounter {
        count: Arc::clone(&warning_count),
    });
    let observation = latency_sample(1_000_000);
    tracing::subscriber::with_default(subscriber, || {
        protocol.observe_latency(&observation);
        metrics.observe_latency(&observation);
    });

    let snapshot = registry.snapshot();
    assert_eq!(snapshot.latency.exchange_to_receive.slo_breaches, 1);
    assert_eq!(snapshot.latency.receive_to_decode.slo_breaches, 1);
    assert_eq!(snapshot.latency.decode_to_apply.slo_breaches, 1);
    assert_eq!(snapshot.latency.apply_to_publish_intent.slo_breaches, 1);
    assert_eq!(protocol.connection_health(), before);
    assert_eq!(protocol.counters().disconnects, 0);
    assert_eq!(snapshot.websocket.disconnects, 0);
    assert_eq!(warning_count.load(Ordering::Relaxed), 4);
}

#[derive(Clone, Debug)]
struct WarnCounter {
    count: Arc<AtomicU64>,
}

impl<S> Layer<S> for WarnCounter
where
    S: tracing::Subscriber,
{
    fn on_event(&self, event: &tracing::Event<'_>, _context: Context<'_, S>) {
        if *event.metadata().level() == Level::WARN {
            self.count.fetch_add(1, Ordering::Relaxed);
        }
    }
}

#[test]
fn discovery_health_transitions_starting_healthy_degraded_failed_and_recovers() {
    let policy = HealthPolicy::default();
    let books = BookSet::new();
    let ws = ConnectionBackoff::new(BackoffPolicy::default(), Duration::from_secs(10));
    let mut discovery = DiscoveryHealth::default();

    let health = RuntimeHealthSnapshot::evaluate(&discovery, ws.health(), &books, policy);
    assert_eq!(health.discovery.state, ComponentHealthState::Starting);

    discovery.record_success(SystemTime::UNIX_EPOCH + Duration::from_secs(1));
    let health = RuntimeHealthSnapshot::evaluate(&discovery, ws.health(), &books, policy);
    assert_eq!(health.discovery.state, ComponentHealthState::Healthy);

    discovery.record_failure("one", BackoffPolicy::default());
    let health = RuntimeHealthSnapshot::evaluate(&discovery, ws.health(), &books, policy);
    assert_eq!(health.discovery.state, ComponentHealthState::Degraded);

    discovery.record_failure("two", BackoffPolicy::default());
    discovery.record_failure("three", BackoffPolicy::default());
    let health = RuntimeHealthSnapshot::evaluate(&discovery, ws.health(), &books, policy);
    assert_eq!(health.discovery.state, ComponentHealthState::Failed);

    discovery.record_success(SystemTime::UNIX_EPOCH + Duration::from_secs(2));
    let health = RuntimeHealthSnapshot::evaluate(&discovery, ws.health(), &books, policy);
    assert_eq!(health.discovery.state, ComponentHealthState::Healthy);
}

#[test]
fn market_ws_health_transitions_starting_healthy_degraded_failed_and_recovers() {
    let policy = HealthPolicy::default();
    let discovery = DiscoveryHealth::default();
    let books = BookSet::new();
    let mut ws = ConnectionBackoff::new(BackoffPolicy::default(), Duration::from_secs(10));

    let health = RuntimeHealthSnapshot::evaluate(&discovery, ws.health(), &books, policy);
    assert_eq!(health.market_ws.state, ComponentHealthState::Starting);

    ws.on_connected(Duration::from_secs(1));
    ws.on_subscribe_success(Duration::from_secs(1));
    assert!(ws.observe_alive(Duration::from_secs(11)));
    let health = RuntimeHealthSnapshot::evaluate(&discovery, ws.health(), &books, policy);
    assert_eq!(health.market_ws.state, ComponentHealthState::Healthy);

    ws.on_failure(Duration::from_secs(12));
    let health = RuntimeHealthSnapshot::evaluate(&discovery, ws.health(), &books, policy);
    assert_eq!(health.market_ws.state, ComponentHealthState::Degraded);

    for second in [20_u64, 30] {
        ws.on_connected(Duration::from_secs(second));
        ws.on_subscribe_success(Duration::from_secs(second));
        ws.on_failure(Duration::from_secs(second + 1));
    }
    let health = RuntimeHealthSnapshot::evaluate(&discovery, ws.health(), &books, policy);
    assert_eq!(health.market_ws.state, ComponentHealthState::Failed);

    ws.on_connected(Duration::from_secs(40));
    ws.on_subscribe_success(Duration::from_secs(40));
    assert!(ws.observe_alive(Duration::from_secs(50)));
    let health = RuntimeHealthSnapshot::evaluate(&discovery, ws.health(), &books, policy);
    assert_eq!(health.market_ws.state, ComponentHealthState::Healthy);
}

#[test]
fn orderbook_health_transitions_and_maps_counts_into_t24_health_payload() {
    let policy = HealthPolicy {
        orderbook_dirty_failure_after: Duration::from_secs(60 * 60),
        ..HealthPolicy::default()
    };
    let discovery = DiscoveryHealth::default();
    let ws = ConnectionBackoff::new(BackoffPolicy::default(), Duration::from_secs(10));
    let mut books = BookSet::from_markets([market()]).expect("book set must build");

    let health = RuntimeHealthSnapshot::evaluate(&discovery, ws.health(), &books, policy);
    assert_eq!(
        health.orderbook_validation.state,
        ComponentHealthState::Starting
    );
    assert_eq!(health.orderbook_validation.resyncing, 2);

    for asset_id in [YES_ASSET, NO_ASSET] {
        let outcome = books
            .get_mut(asset_id)
            .expect("book must exist")
            .complete_resync(&signed_snapshot(asset_id, "1000"))
            .expect("initial resync transition must succeed");
        assert!(matches!(
            outcome,
            ApplyOutcome::Applied { verified: true, .. }
        ));
    }
    let health = RuntimeHealthSnapshot::evaluate(&discovery, ws.health(), &books, policy);
    assert_eq!(
        health.orderbook_validation.state,
        ComponentHealthState::Healthy
    );

    books
        .get_mut(YES_ASSET)
        .expect("book must exist")
        .mark_dirty(DirtyReason::ExternalMark);
    let health = RuntimeHealthSnapshot::evaluate(&discovery, ws.health(), &books, policy);
    assert_eq!(
        health.orderbook_validation.state,
        ComponentHealthState::Degraded
    );
    assert_eq!(health.orderbook_validation.synced, 1);
    assert_eq!(health.orderbook_validation.dirty, 1);

    let expired_dirty_policy = HealthPolicy {
        orderbook_dirty_failure_after: Duration::ZERO,
        ..policy
    };
    let expired =
        RuntimeHealthSnapshot::evaluate(&discovery, ws.health(), &books, expired_dirty_policy);
    assert_eq!(
        expired.orderbook_validation.state,
        ComponentHealthState::Failed
    );

    books
        .get_mut(NO_ASSET)
        .expect("book must exist")
        .mark_dirty(DirtyReason::ExternalMark);
    let health = RuntimeHealthSnapshot::evaluate(&discovery, ws.health(), &books, policy);
    assert_eq!(
        health.orderbook_validation.state,
        ComponentHealthState::Failed
    );

    let updates = health.redis_health_updates();
    assert_eq!(updates[2].0, HealthComponent::OrderbookValidation);
    assert_eq!(updates[2].1.state, "failed");
    assert_eq!(updates[2].1.fields["total"], "2");
    assert_eq!(updates[2].1.fields["dirty"], "2");
    assert_eq!(
        runtime_health_key("crypto-hourly", updates[2].0),
        "pm:v1:runtime:crypto-hourly:orderbook_validation"
    );

    for asset_id in [YES_ASSET, NO_ASSET] {
        let book = books.get_mut(asset_id).expect("book must exist");
        book.begin_resync("1000")
            .expect("dirty book must begin resync");
        let outcome = book
            .complete_resync(&signed_snapshot(asset_id, "2000"))
            .expect("recovery transition must succeed");
        assert!(matches!(
            outcome,
            ApplyOutcome::Applied { verified: true, .. }
        ));
    }
    let health = RuntimeHealthSnapshot::evaluate(&discovery, ws.health(), &books, policy);
    assert_eq!(
        health.orderbook_validation.state,
        ComponentHealthState::Healthy
    );
}

#[derive(Clone, Copy, Debug)]
struct AlwaysOkRedis;

impl RedisViewClient for AlwaysOkRedis {
    fn claim_producer_epoch<'a>(
        &'a self,
        _source: &'a str,
        _producer_instance_id: &'a str,
    ) -> RedisEpochFuture<'a> {
        Box::pin(async { Ok(1) })
    }

    fn write_asset<'a>(
        &'a self,
        _write: &'a pm_marketdata::RedisAssetWrite,
    ) -> pm_marketdata::RedisAssetWriteFuture<'a> {
        Box::pin(async { Ok(pm_marketdata::RedisAssetWriteOutcome::Applied) })
    }

    fn write_health<'a>(
        &'a self,
        _writes: &'a [pm_marketdata::RedisHealthWrite],
    ) -> RedisViewFuture<'a> {
        Box::pin(async { Ok(()) })
    }

    fn write_reference_evidence_health<'a>(
        &'a self,
        _write: &'a pm_marketdata::RedisReferenceEvidenceHealthWrite,
    ) -> RedisViewFuture<'a> {
        Box::pin(async { Ok(()) })
    }
}

#[tokio::test]
async fn redis_publisher_reuses_registry_atomic_counters_instead_of_duplicating_them() {
    let registry = MetricsRegistry::default();
    let books = SharedBookSet::new(BookSet::new());
    let (publisher, task) = RedisPublisher::spawn_with_metrics(
        AlwaysOkRedis,
        books,
        RedisPublisherConfig::default(),
        registry.handle(),
    )
    .expect("publisher config must be valid");

    let _ = publisher.report_health(
        HealthComponent::Discovery,
        RedisRuntimeHealth::new("starting"),
    );
    assert_eq!(publisher.metrics().intents_received, 1);
    assert_eq!(registry.snapshot().redis.intents_received, 1);

    drop(publisher);
    task.abort();
    let result: Result<pm_marketdata::RedisPublisherReport, tokio::task::JoinError> = task.await;
    assert!(result
        .expect_err("aborted task must return an error")
        .is_cancelled());
}
