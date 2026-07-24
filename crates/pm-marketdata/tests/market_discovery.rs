use std::collections::BTreeMap;
use std::time::{Duration, SystemTime};

use pm_marketdata::{
    classify_slug, diff_subscriptions, discover_markets, parse_gamma_page, BackoffPolicy,
    CryptoSymbol, DiscoveredMarket, DiscoveryHealth, MarketSource, SubscriptionSet,
};

#[test]
fn crypto_symbol_parses_aliases_and_slug_prefixes() {
    assert_eq!(CryptoSymbol::parse("BTC"), Some(CryptoSymbol::Bitcoin));
    assert_eq!(CryptoSymbol::parse(" eth "), Some(CryptoSymbol::Ethereum));
    assert_eq!(
        CryptoSymbol::from_slug("solana-up-or-down-july-24-1pm-et"),
        Some(CryptoSymbol::Solana)
    );
    assert_eq!(CryptoSymbol::parse("doge"), None);
    assert_eq!(CryptoSymbol::from_slug("highest-temperature-in-nyc"), None);
}

const CRYPTO_HOURLY: &str = include_str!("fixtures/crypto-hourly.json");
const DAILY_TEMPERATURE: &str = include_str!("fixtures/daily-temperature.json");
const REJECTED_MARKETS: &str = include_str!("fixtures/rejected-markets.json");

#[test]
fn classifies_all_six_slug_prefixes_and_rejects_near_misses() {
    for slug in [
        "bitcoin-up-or-down-july-23-2026-1pm-et",
        "ethereum-up-or-down-july-23-2026-1pm-et",
        "solana-up-or-down-july-23-2026-1pm-et",
        "xrp-up-or-down-july-23-2026-1pm-et",
    ] {
        assert_eq!(classify_slug(slug), Some(MarketSource::CryptoHourly));
    }
    for slug in [
        "highest-temperature-in-new-york-city-on-july-23-2026",
        "lowest-temperature-in-chicago-on-july-23-2026",
    ] {
        assert_eq!(classify_slug(slug), Some(MarketSource::DailyTemperature));
    }
    for slug in [
        "dogecoin-up-or-down-july-23-2026-1pm-et",
        "bitcoin-above-on-july-23-2026",
        "temperature-in-new-york-city",
        "",
    ] {
        assert_eq!(classify_slug(slug), None);
    }
}

#[test]
fn parses_and_selects_crypto_fixture_without_network_io() {
    let page = parse_gamma_page(CRYPTO_HOURLY).expect("hand-written fixture must parse");
    assert_eq!(page.next_cursor(), Some("next-page"));

    let markets = discover_markets(page.events());
    assert_eq!(markets.len(), 1);
    let market = &markets[0];
    assert_eq!(market.condition_id, "condition-btc");
    assert_eq!(market.asset_ids(), ["asset-btc-up", "asset-btc-down"]);
    assert_eq!(market.source, MarketSource::CryptoHourly);
    assert_eq!(market.tick_size.as_deref(), Some("0.01"));
    assert_eq!(market.neg_risk, Some(false));
    assert!(market.accepting_orders);
    assert_eq!(market.end_time.as_deref(), Some("2026-07-23T18:00:00Z"));
}

#[test]
fn temperature_fixture_inherits_event_slug_and_accepts_snake_case_fields() {
    let page = parse_gamma_page(DAILY_TEMPERATURE).expect("hand-written fixture must parse");
    assert_eq!(page.next_cursor(), None);

    let markets = discover_markets(page.events());
    assert_eq!(markets.len(), 1);
    let market = &markets[0];
    assert_eq!(market.condition_id, "condition-temp");
    assert_eq!(market.asset_ids(), ["asset-temp-yes", "asset-temp-no"]);
    assert_eq!(market.source, MarketSource::DailyTemperature);
    assert_eq!(
        market.event_slug,
        "highest-temperature-in-new-york-city-on-july-23-2026"
    );
    assert_eq!(market.tick_size.as_deref(), Some("0.001"));
    assert_eq!(market.neg_risk, Some(true));
}

#[test]
fn filters_non_accepting_and_nonmatching_fixture_markets() {
    let page = parse_gamma_page(REJECTED_MARKETS).expect("hand-written fixture must parse");
    assert!(discover_markets(page.events()).is_empty());
}

#[test]
fn computes_added_removed_and_changed_subscription_entries() {
    let unchanged = market("condition-unchanged", "asset-u-yes", "0.01");
    let removed = market("condition-removed", "asset-r-yes", "0.01");
    let previous_changed = market("condition-changed", "asset-old-yes", "0.01");
    let current_changed = market("condition-changed", "asset-new-yes", "0.001");
    let added = market("condition-added", "asset-a-yes", "0.01");

    let current = keyed([unchanged.clone(), removed.clone(), previous_changed.clone()]);
    let next = keyed([unchanged, current_changed.clone(), added.clone()]);
    let diff = diff_subscriptions(&current, &next);

    assert_eq!(diff.added, vec![added]);
    assert_eq!(diff.removed, vec![removed]);
    assert_eq!(diff.changed.len(), 1);
    assert_eq!(diff.changed[0].previous, previous_changed);
    assert_eq!(diff.changed[0].current, current_changed);
}

#[test]
fn subscription_set_replaces_atomically_after_successful_input() {
    let first = market("condition-a", "asset-a-yes", "0.01");
    let second = market("condition-b", "asset-b-yes", "0.01");
    let mut subscriptions = SubscriptionSet::new();

    let initial = subscriptions.replace([first.clone()]);
    assert_eq!(initial.added, vec![first.clone()]);
    assert_eq!(subscriptions.markets().len(), 1);

    let next = subscriptions.replace([second.clone()]);
    assert_eq!(next.added, vec![second]);
    assert_eq!(next.removed, vec![first]);
    assert_eq!(subscriptions.markets().len(), 1);
}

#[test]
fn exponential_backoff_caps_and_health_resets_on_success() {
    let policy = BackoffPolicy::new(Duration::from_secs(2), Duration::from_secs(10));
    assert_eq!(policy.delay_for_failure(0), Duration::ZERO);
    assert_eq!(policy.delay_for_failure(1), Duration::from_secs(2));
    assert_eq!(policy.delay_for_failure(2), Duration::from_secs(4));
    assert_eq!(policy.delay_for_failure(3), Duration::from_secs(8));
    assert_eq!(policy.delay_for_failure(4), Duration::from_secs(10));
    assert_eq!(policy.delay_for_failure(20), Duration::from_secs(10));

    let mut health = DiscoveryHealth::default();
    assert_eq!(
        health.record_failure("temporary Gamma error", policy),
        Duration::from_secs(2)
    );
    assert_eq!(health.consecutive_failures(), 1);
    assert_eq!(health.last_error(), Some("temporary Gamma error"));
    assert_eq!(health.next_retry(), Some(Duration::from_secs(2)));

    let success_at = SystemTime::UNIX_EPOCH + Duration::from_secs(42);
    health.record_success(success_at);
    assert_eq!(health.consecutive_failures(), 0);
    assert_eq!(health.last_error(), None);
    assert_eq!(health.next_retry(), None);
    assert_eq!(health.last_success_at(), Some(success_at));
}

fn keyed<const N: usize>(markets: [DiscoveredMarket; N]) -> BTreeMap<String, DiscoveredMarket> {
    markets
        .into_iter()
        .map(|market| (market.condition_id.clone(), market))
        .collect()
}

fn market(condition_id: &str, yes_asset_id: &str, tick_size: &str) -> DiscoveredMarket {
    DiscoveredMarket {
        condition_id: condition_id.to_owned(),
        yes_asset_id: yes_asset_id.to_owned(),
        no_asset_id: format!("{condition_id}-no"),
        slug: format!("bitcoin-up-or-down-{condition_id}"),
        event_slug: format!("bitcoin-up-or-down-{condition_id}"),
        source: MarketSource::CryptoHourly,
        question: String::new(),
        yes_label: "Up".to_owned(),
        no_label: "Down".to_owned(),
        tick_size: Some(tick_size.to_owned()),
        neg_risk: Some(false),
        accepting_orders: true,
        end_time: None,
        settled_at: None,
    }
}
