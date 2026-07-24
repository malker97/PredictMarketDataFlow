//! Pure Gamma response parsing, market filtering, subscription diffing, and retry calculations.

use std::collections::BTreeMap;
use std::fmt;
use std::time::{Duration, SystemTime};

use serde::Deserialize;
use serde_json::Value;

const CRYPTO_HOURLY_PREFIXES: [&str; 4] = [
    "bitcoin-up-or-down-",
    "ethereum-up-or-down-",
    "solana-up-or-down-",
    "xrp-up-or-down-",
];
const DAILY_TEMPERATURE_PREFIXES: [&str; 2] = ["highest-temperature-", "lowest-temperature-"];

/// Supported crypto families within the `crypto-hourly` discovery source.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum CryptoSymbol {
    /// Bitcoin hourly up-or-down markets.
    Bitcoin,
    /// Ethereum hourly up-or-down markets.
    Ethereum,
    /// Solana hourly up-or-down markets.
    Solana,
    /// XRP hourly up-or-down markets.
    Xrp,
}

impl CryptoSymbol {
    /// All supported symbols in stable operator-facing order.
    pub const ALL: [Self; 4] = [Self::Bitcoin, Self::Ethereum, Self::Solana, Self::Xrp];

    /// Configuration spelling.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Bitcoin => "bitcoin",
            Self::Ethereum => "ethereum",
            Self::Solana => "solana",
            Self::Xrp => "xrp",
        }
    }

    /// Slug prefix selected by this symbol.
    #[must_use]
    pub const fn slug_prefix(self) -> &'static str {
        match self {
            Self::Bitcoin => "bitcoin-up-or-down-",
            Self::Ethereum => "ethereum-up-or-down-",
            Self::Solana => "solana-up-or-down-",
            Self::Xrp => "xrp-up-or-down-",
        }
    }

    /// Parses one normalized configuration token.
    #[must_use]
    pub fn parse(value: &str) -> Option<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "bitcoin" | "btc" => Some(Self::Bitcoin),
            "ethereum" | "eth" => Some(Self::Ethereum),
            "solana" | "sol" => Some(Self::Solana),
            "xrp" => Some(Self::Xrp),
            _ => None,
        }
    }

    /// Infers a symbol from an event or market slug.
    #[must_use]
    pub fn from_slug(slug: &str) -> Option<Self> {
        let slug = slug.trim().to_ascii_lowercase();
        Self::ALL
            .into_iter()
            .find(|symbol| slug.starts_with(symbol.slug_prefix()))
    }
}

/// Signal line that caused a market to be selected.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum MarketSource {
    /// Hourly crypto up-or-down markets.
    CryptoHourly,
    /// Daily highest- or lowest-temperature markets.
    DailyTemperature,
}

impl MarketSource {
    /// Gamma tag used to obtain candidates for this source.
    #[must_use]
    pub const fn tag_slug(self) -> &'static str {
        match self {
            Self::CryptoHourly => "crypto",
            Self::DailyTemperature => "daily-temperature",
        }
    }

    /// Stable source name used by downstream components.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::CryptoHourly => "crypto-hourly",
            Self::DailyTemperature => "daily-temperature",
        }
    }

    /// Slug prefixes selected by this source.
    ///
    /// This is also the single source of truth printed by the daemon's offline configuration
    /// check, so the operator-facing smoke test cannot drift from discovery filtering.
    #[must_use]
    pub const fn slug_prefixes(self) -> &'static [&'static str] {
        match self {
            Self::CryptoHourly => &CRYPTO_HOURLY_PREFIXES,
            Self::DailyTemperature => &DAILY_TEMPERATURE_PREFIXES,
        }
    }
}

impl fmt::Display for MarketSource {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// Classifies one event or market slug using the six configured prefixes.
#[must_use]
pub fn classify_slug(slug: &str) -> Option<MarketSource> {
    let slug = slug.trim().to_ascii_lowercase();
    if CRYPTO_HOURLY_PREFIXES
        .iter()
        .any(|prefix| slug.starts_with(prefix))
    {
        Some(MarketSource::CryptoHourly)
    } else if DAILY_TEMPERATURE_PREFIXES
        .iter()
        .any(|prefix| slug.starts_with(prefix))
    {
        Some(MarketSource::DailyTemperature)
    } else {
        None
    }
}

/// One market retained in the live subscription set.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DiscoveredMarket {
    /// Polymarket condition identifier.
    pub condition_id: String,
    /// Asset id for the Yes or Up outcome.
    pub yes_asset_id: String,
    /// Asset id for the No or Down outcome.
    pub no_asset_id: String,
    /// Market slug, falling back to the event slug when Gamma omits it.
    pub slug: String,
    /// Parent event slug, when present.
    pub event_slug: String,
    /// Discovery signal line.
    pub source: MarketSource,
    /// Human-readable market question, when present.
    pub question: String,
    /// Original positive-outcome label.
    pub yes_label: String,
    /// Original negative-outcome label.
    pub no_label: String,
    /// Minimum order price increment, preserving Gamma's decimal spelling.
    pub tick_size: Option<String>,
    /// Whether the market uses negative-risk semantics.
    pub neg_risk: Option<bool>,
    /// True for every retained market; kept explicitly for downstream state snapshots.
    pub accepting_orders: bool,
    /// Market or event end time, when Gamma supplies one.
    pub end_time: Option<String>,
    /// Gamma close or settlement time, when supplied.
    pub settled_at: Option<String>,
}

impl DiscoveredMarket {
    /// The two CLOB asset ids needed by the market WebSocket.
    #[must_use]
    pub fn asset_ids(&self) -> [&str; 2] {
        [&self.yes_asset_id, &self.no_asset_id]
    }

    /// Crypto family inferred from the parent event or market slug.
    #[must_use]
    pub fn crypto_symbol(&self) -> Option<CryptoSymbol> {
        CryptoSymbol::from_slug(&self.event_slug).or_else(|| CryptoSymbol::from_slug(&self.slug))
    }
}

/// Parsed response from one Gamma events page.
#[derive(Clone, Debug)]
pub struct GammaPage {
    events: Vec<GammaEvent>,
    next_cursor: Option<String>,
}

impl GammaPage {
    /// Events carried by this response page.
    #[must_use]
    pub fn events(&self) -> &[GammaEvent] {
        &self.events
    }

    /// Cursor to request the next keyset page, if any.
    #[must_use]
    pub fn next_cursor(&self) -> Option<&str> {
        self.next_cursor.as_deref()
    }

    pub(crate) fn into_parts(self) -> (Vec<GammaEvent>, Option<String>) {
        (self.events, self.next_cursor)
    }
}

/// A Gamma event and its nested markets.
///
/// Fields remain private so all selection goes through [`discover_markets`].
#[derive(Clone, Debug, Deserialize)]
pub struct GammaEvent {
    #[serde(default)]
    slug: String,
    #[serde(
        default,
        rename = "endDate",
        alias = "end_date",
        deserialize_with = "deserialize_optional_scalar_string"
    )]
    end_time: Option<String>,
    #[serde(
        default,
        rename = "closedTime",
        alias = "closed_time",
        deserialize_with = "deserialize_optional_scalar_string"
    )]
    settled_at: Option<String>,
    #[serde(default, deserialize_with = "deserialize_optional_bool")]
    active: Option<bool>,
    #[serde(default, deserialize_with = "deserialize_optional_bool")]
    closed: Option<bool>,
    #[serde(
        default,
        rename = "enableOrderBook",
        alias = "enable_order_book",
        deserialize_with = "deserialize_optional_bool"
    )]
    enable_order_book: Option<bool>,
    #[serde(
        default,
        rename = "negRisk",
        alias = "neg_risk",
        deserialize_with = "deserialize_optional_bool"
    )]
    neg_risk: Option<bool>,
    #[serde(default, deserialize_with = "deserialize_markets")]
    markets: Vec<GammaMarket>,
}

#[derive(Clone, Debug, Deserialize)]
struct GammaMarket {
    #[serde(
        default,
        rename = "conditionId",
        alias = "condition_id",
        deserialize_with = "deserialize_optional_scalar_string"
    )]
    condition_id: Option<String>,
    #[serde(default)]
    slug: String,
    #[serde(default)]
    question: String,
    #[serde(default, deserialize_with = "deserialize_string_list")]
    outcomes: Vec<String>,
    #[serde(
        default,
        rename = "clobTokenIds",
        alias = "clob_token_ids",
        deserialize_with = "deserialize_string_list"
    )]
    token_ids: Vec<String>,
    #[serde(
        default,
        rename = "orderPriceMinTickSize",
        alias = "order_price_min_tick_size",
        alias = "minimum_tick_size",
        deserialize_with = "deserialize_optional_scalar_string"
    )]
    tick_size: Option<String>,
    #[serde(
        default,
        rename = "negRisk",
        alias = "neg_risk",
        deserialize_with = "deserialize_optional_bool"
    )]
    neg_risk: Option<bool>,
    #[serde(
        default,
        rename = "acceptingOrders",
        alias = "accepting_orders",
        deserialize_with = "deserialize_optional_bool"
    )]
    accepting_orders: Option<bool>,
    #[serde(default, deserialize_with = "deserialize_optional_bool")]
    active: Option<bool>,
    #[serde(default, deserialize_with = "deserialize_optional_bool")]
    closed: Option<bool>,
    #[serde(
        default,
        rename = "enableOrderBook",
        alias = "enable_order_book",
        deserialize_with = "deserialize_optional_bool"
    )]
    enable_order_book: Option<bool>,
    #[serde(
        default,
        rename = "endDate",
        alias = "end_date",
        deserialize_with = "deserialize_optional_scalar_string"
    )]
    end_time: Option<String>,
    #[serde(
        default,
        rename = "closedTime",
        alias = "closed_time",
        deserialize_with = "deserialize_optional_scalar_string"
    )]
    settled_at: Option<String>,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum GammaWirePage {
    Keyset {
        events: Vec<GammaEvent>,
        #[serde(default, alias = "nextCursor")]
        next_cursor: Option<String>,
    },
    Array(Vec<GammaEvent>),
}

/// Parses either the legacy keyset object or a bare events array without performing I/O.
pub fn parse_gamma_page(body: &str) -> Result<GammaPage, serde_json::Error> {
    let page: GammaWirePage = serde_json::from_str(body)?;
    let (events, next_cursor) = match page {
        GammaWirePage::Keyset {
            events,
            next_cursor,
        } => (events, normalize_optional_string(next_cursor)),
        GammaWirePage::Array(events) => (events, None),
    };
    Ok(GammaPage {
        events,
        next_cursor,
    })
}

/// Filters parsed Gamma events into binary, active, accepting-order subscription entries.
#[must_use]
pub fn discover_markets(events: &[GammaEvent]) -> Vec<DiscoveredMarket> {
    let mut discovered = BTreeMap::new();

    for event in events {
        for market in &event.markets {
            let Some(selected) = select_market(event, market) else {
                continue;
            };
            discovered
                .entry(selected.condition_id.clone())
                .or_insert(selected);
        }
    }

    discovered.into_values().collect()
}

fn select_market(event: &GammaEvent, market: &GammaMarket) -> Option<DiscoveredMarket> {
    if event.closed == Some(true)
        || market.closed == Some(true)
        || event.active == Some(false)
        || market.active == Some(false)
        || event.enable_order_book == Some(false)
        || market.enable_order_book == Some(false)
        || market.accepting_orders != Some(true)
    {
        return None;
    }

    let source = classify_slug(&event.slug).or_else(|| classify_slug(&market.slug))?;
    let condition_id = nonempty(market.condition_id.as_deref())?.to_owned();
    if market.outcomes.len() != 2 || market.token_ids.len() != 2 {
        return None;
    }
    let (yes_index, no_index) = outcome_role_indexes(&market.outcomes)?;
    let slug = nonempty(Some(&market.slug))
        .or_else(|| nonempty(Some(&event.slug)))?
        .to_owned();

    Some(DiscoveredMarket {
        condition_id,
        yes_asset_id: market.token_ids[yes_index].clone(),
        no_asset_id: market.token_ids[no_index].clone(),
        slug,
        event_slug: event.slug.clone(),
        source,
        question: market.question.clone(),
        yes_label: market.outcomes[yes_index].clone(),
        no_label: market.outcomes[no_index].clone(),
        tick_size: market.tick_size.clone(),
        neg_risk: market.neg_risk.or(event.neg_risk),
        accepting_orders: true,
        end_time: market.end_time.clone().or_else(|| event.end_time.clone()),
        settled_at: market
            .settled_at
            .clone()
            .or_else(|| event.settled_at.clone()),
    })
}

fn outcome_role_indexes(outcomes: &[String]) -> Option<(usize, usize)> {
    let yes = outcomes
        .iter()
        .position(|outcome| matches!(outcome.trim().to_ascii_lowercase().as_str(), "yes" | "up"))?;
    let no = outcomes.iter().position(|outcome| {
        matches!(outcome.trim().to_ascii_lowercase().as_str(), "no" | "down")
    })?;
    (yes != no).then_some((yes, no))
}

fn nonempty(value: Option<&str>) -> Option<&str> {
    value.map(str::trim).filter(|value| !value.is_empty())
}

fn normalize_optional_string(value: Option<String>) -> Option<String> {
    value.and_then(|value| {
        let value = value.trim();
        (!value.is_empty()).then(|| value.to_owned())
    })
}

fn deserialize_optional_bool<'de, D>(deserializer: D) -> Result<Option<bool>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let value = Value::deserialize(deserializer)?;
    Ok(match value {
        Value::Bool(value) => Some(value),
        Value::Number(value) if value.as_i64() == Some(1) => Some(true),
        Value::Number(value) if value.as_i64() == Some(0) => Some(false),
        Value::String(value) => match value.trim().to_ascii_lowercase().as_str() {
            "true" | "1" | "yes" => Some(true),
            "false" | "0" | "no" => Some(false),
            _ => None,
        },
        _ => None,
    })
}

fn deserialize_optional_scalar_string<'de, D>(deserializer: D) -> Result<Option<String>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let value = Value::deserialize(deserializer)?;
    Ok(scalar_string(&value).and_then(|value| {
        let value = value.trim();
        (!value.is_empty()).then(|| value.to_owned())
    }))
}

fn deserialize_string_list<'de, D>(deserializer: D) -> Result<Vec<String>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let value = Value::deserialize(deserializer)?;
    Ok(string_list(value))
}

fn deserialize_markets<'de, D>(deserializer: D) -> Result<Vec<GammaMarket>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let value = Value::deserialize(deserializer)?;
    let value = match value {
        Value::String(raw) => serde_json::from_str(&raw).unwrap_or(Value::Null),
        value => value,
    };
    let Value::Array(markets) = value else {
        return Ok(Vec::new());
    };
    Ok(markets
        .into_iter()
        .filter_map(|market| serde_json::from_value(market).ok())
        .collect())
}

fn string_list(value: Value) -> Vec<String> {
    let value = match value {
        Value::String(raw) => serde_json::from_str(&raw).unwrap_or(Value::Null),
        value => value,
    };
    let Value::Array(values) = value else {
        return Vec::new();
    };
    values
        .iter()
        .filter_map(scalar_string)
        .map(str::to_owned)
        .collect()
}

fn scalar_string(value: &Value) -> Option<&str> {
    match value {
        Value::String(value) => Some(value),
        _ => None,
    }
}

/// A market whose identity is stable but whose subscription metadata changed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ChangedMarket {
    /// Entry present before the refresh.
    pub previous: DiscoveredMarket,
    /// Replacement entry from the latest refresh.
    pub current: DiscoveredMarket,
}

/// Deterministic difference between the old and new subscription sets.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SubscriptionDiff {
    /// Newly discovered conditions.
    pub added: Vec<DiscoveredMarket>,
    /// Conditions that disappeared from the successful refresh.
    pub removed: Vec<DiscoveredMarket>,
    /// Existing conditions whose metadata changed.
    pub changed: Vec<ChangedMarket>,
}

impl SubscriptionDiff {
    /// Whether the refresh produced no subscription change.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.added.is_empty() && self.removed.is_empty() && self.changed.is_empty()
    }
}

/// Computes added, removed, and changed entries without mutating either set.
#[must_use]
pub fn diff_subscriptions(
    current: &BTreeMap<String, DiscoveredMarket>,
    next: &BTreeMap<String, DiscoveredMarket>,
) -> SubscriptionDiff {
    let added = next
        .iter()
        .filter(|(condition_id, _)| !current.contains_key(*condition_id))
        .map(|(_, market)| market.clone())
        .collect();
    let removed = current
        .iter()
        .filter(|(condition_id, _)| !next.contains_key(*condition_id))
        .map(|(_, market)| market.clone())
        .collect();
    let changed = next
        .iter()
        .filter_map(|(condition_id, current_market)| {
            let previous = current.get(condition_id)?;
            (previous != current_market).then(|| ChangedMarket {
                previous: previous.clone(),
                current: current_market.clone(),
            })
        })
        .collect();

    SubscriptionDiff {
        added,
        removed,
        changed,
    }
}

/// Mutable holder for the last successfully discovered subscription set.
#[derive(Clone, Debug, Default)]
pub struct SubscriptionSet {
    markets: BTreeMap<String, DiscoveredMarket>,
}

impl SubscriptionSet {
    /// Creates an empty subscription set.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            markets: BTreeMap::new(),
        }
    }

    /// Current entries keyed by condition id.
    #[must_use]
    pub const fn markets(&self) -> &BTreeMap<String, DiscoveredMarket> {
        &self.markets
    }

    /// Atomically replaces the set after a successful refresh and returns its diff.
    pub fn replace<I>(&mut self, markets: I) -> SubscriptionDiff
    where
        I: IntoIterator<Item = DiscoveredMarket>,
    {
        let next = markets
            .into_iter()
            .map(|market| (market.condition_id.clone(), market))
            .collect();
        let diff = diff_subscriptions(&self.markets, &next);
        self.markets = next;
        diff
    }
}

/// Deterministic exponential retry policy.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BackoffPolicy {
    initial: Duration,
    maximum: Duration,
}

impl BackoffPolicy {
    /// Creates a doubling policy. If `initial` exceeds `maximum`, it is clamped.
    #[must_use]
    pub fn new(initial: Duration, maximum: Duration) -> Self {
        Self {
            initial: initial.min(maximum),
            maximum,
        }
    }

    /// Retry delay for a one-based consecutive failure count.
    ///
    /// A count of zero means no retry is pending and returns zero.
    #[must_use]
    pub fn delay_for_failure(self, consecutive_failures: u32) -> Duration {
        if consecutive_failures == 0 {
            return Duration::ZERO;
        }

        let mut delay = self.initial;
        for _ in 1..consecutive_failures.min(128) {
            if delay >= self.maximum {
                return self.maximum;
            }
            delay = delay.checked_mul(2).unwrap_or(self.maximum);
        }
        delay.min(self.maximum)
    }
}

impl Default for BackoffPolicy {
    fn default() -> Self {
        Self::new(Duration::from_secs(1), Duration::from_secs(60))
    }
}

/// Health state exposed by the discovery loop for later T2.5 reporting.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DiscoveryHealth {
    consecutive_failures: u32,
    last_error: Option<String>,
    last_success_at: Option<SystemTime>,
    next_retry: Option<Duration>,
}

impl DiscoveryHealth {
    /// Number of failures since the last successful refresh.
    #[must_use]
    pub const fn consecutive_failures(&self) -> u32 {
        self.consecutive_failures
    }

    /// Most recent failure message.
    #[must_use]
    pub fn last_error(&self) -> Option<&str> {
        self.last_error.as_deref()
    }

    /// Time supplied for the most recent successful refresh.
    #[must_use]
    pub const fn last_success_at(&self) -> Option<SystemTime> {
        self.last_success_at
    }

    /// Backoff delay scheduled after the latest failure.
    #[must_use]
    pub const fn next_retry(&self) -> Option<Duration> {
        self.next_retry
    }

    /// Records a successful refresh and clears failure state.
    pub fn record_success(&mut self, at: SystemTime) {
        self.consecutive_failures = 0;
        self.last_error = None;
        self.last_success_at = Some(at);
        self.next_retry = None;
    }

    /// Records a failure and returns the newly calculated retry delay.
    pub fn record_failure(&mut self, error: impl Into<String>, policy: BackoffPolicy) -> Duration {
        self.consecutive_failures = self.consecutive_failures.saturating_add(1);
        self.last_error = Some(error.into());
        let delay = policy.delay_for_failure(self.consecutive_failures);
        self.next_retry = Some(delay);
        delay
    }
}
