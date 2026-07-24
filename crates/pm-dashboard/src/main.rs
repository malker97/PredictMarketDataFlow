#![forbid(unsafe_code)]

use std::collections::{BTreeMap, HashMap, HashSet};
use std::env;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use pm_marketdata::{source_catalog_key, RedisCatalogDocument};
use pm_validator::{
    ClobBookReader, ClobBookReaderConfig, MirrorValidator, RedisViewReaderClient, ValidatorConfig,
};
use redis::AsyncCommands;
use serde::Serialize;
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::{Mutex, Semaphore};
use tokio::time::timeout;

const INDEX_HTML: &str = include_str!("../static/index.html");
const APP_JS: &str = include_str!("../static/app.js");
const STYLES_CSS: &str = include_str!("../static/styles.css");

type Validator = MirrorValidator<RedisViewReaderClient, ClobBookReader>;
type BoxError = Box<dyn std::error::Error + Send + Sync>;

#[derive(Clone, Debug)]
struct Config {
    bind: SocketAddr,
    redis_url: String,
    source: String,
    clob_endpoint: String,
    request_timeout: Duration,
    exchange_freshness: Duration,
    publication_freshness: Duration,
    race_window: Duration,
    catalog_cache: Duration,
    comparison_cache: Duration,
    max_comparisons: usize,
}

impl Config {
    fn load() -> Result<Self, BoxError> {
        let bind = env_value("PM_DASHBOARD_BIND", "127.0.0.1:8080").parse()?;
        let request_timeout = duration_env("PM_DASHBOARD_REQUEST_TIMEOUT_MS", 15_000)?;
        let exchange_freshness = duration_env("PM_DASHBOARD_EXCHANGE_FRESHNESS_MS", 8_000)?;
        let publication_freshness = duration_env("PM_DASHBOARD_PUBLICATION_FRESHNESS_MS", 150_000)?;
        let race_window = duration_env("PM_DASHBOARD_RACE_WINDOW_MS", 5_000)?;
        let catalog_cache = duration_env("PM_DASHBOARD_CATALOG_CACHE_MS", 30_000)?;
        let comparison_cache = duration_env("PM_DASHBOARD_COMPARISON_CACHE_MS", 2_000)?;
        let max_comparisons = env_value("PM_DASHBOARD_MAX_COMPARISONS", "8").parse()?;
        if max_comparisons == 0 {
            return Err("PM_DASHBOARD_MAX_COMPARISONS must be greater than zero".into());
        }
        let source = env_value("PM_DASHBOARD_SOURCE", "crypto-hourly");
        if source.is_empty()
            || !source
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
        {
            return Err("PM_DASHBOARD_SOURCE contains invalid key characters".into());
        }
        Ok(Self {
            bind,
            redis_url: env_value("PM_DASHBOARD_REDIS_URL", "redis://127.0.0.1:6379/"),
            source,
            clob_endpoint: env_value("PM_DASHBOARD_CLOB_ENDPOINT", "https://clob.polymarket.com"),
            request_timeout,
            exchange_freshness,
            publication_freshness,
            race_window,
            catalog_cache,
            comparison_cache,
            max_comparisons,
        })
    }
}

struct Cached<T> {
    loaded_at: Instant,
    value: T,
}

struct AppState {
    config: Config,
    validator: Validator,
    redis_client: redis::Client,
    redis_connection: Mutex<Option<redis::aio::MultiplexedConnection>>,
    catalog: Mutex<Option<Cached<RedisCatalogDocument>>>,
    comparisons: Mutex<HashMap<String, Cached<Value>>>,
    comparison_slots: Semaphore,
}

impl AppState {
    fn new(config: Config) -> Result<Self, BoxError> {
        let redis_reader = RedisViewReaderClient::new(&config.redis_url, config.request_timeout)?;
        let rest = ClobBookReader::new(ClobBookReaderConfig {
            base_url: config.clob_endpoint.clone(),
            request_timeout: config.request_timeout,
            user_agent: "pm-dashboard/0.1".to_owned(),
        })?;
        let validator = MirrorValidator::new(
            redis_reader,
            rest,
            ValidatorConfig {
                exchange_freshness_limit: config.exchange_freshness,
                publication_freshness_limit: config.publication_freshness,
                race_tolerance: config.race_window,
            },
        )?;
        Ok(Self {
            redis_client: redis::Client::open(config.redis_url.clone())?,
            comparison_slots: Semaphore::new(config.max_comparisons),
            config,
            validator,
            redis_connection: Mutex::new(None),
            catalog: Mutex::new(None),
            comparisons: Mutex::new(HashMap::new()),
        })
    }

    async fn connection(&self) -> Result<redis::aio::MultiplexedConnection, String> {
        let mut cached = self.redis_connection.lock().await;
        if let Some(connection) = cached.as_ref() {
            return Ok(connection.clone());
        }
        let connection = timeout(
            self.config.request_timeout,
            self.redis_client.get_multiplexed_async_connection(),
        )
        .await
        .map_err(|_| "Redis connection timed out".to_owned())?
        .map_err(|error| error.to_string())?;
        *cached = Some(connection.clone());
        Ok(connection)
    }

    async fn invalidate_redis(&self) {
        *self.redis_connection.lock().await = None;
    }

    async fn catalog(&self) -> Result<RedisCatalogDocument, String> {
        {
            let cache = self.catalog.lock().await;
            if let Some(cached) = cache.as_ref() {
                if cached.loaded_at.elapsed() <= self.config.catalog_cache {
                    return validate_catalog(&self.config, cached.value.clone());
                }
            }
        }
        let mut connection = self.connection().await?;
        let key = source_catalog_key(&self.config.source);
        let result = timeout(
            self.config.request_timeout,
            connection.get::<_, Option<String>>(&key),
        )
        .await
        .map_err(|_| "catalog GET timed out".to_owned())?;
        let json = match result {
            Ok(Some(json)) => json,
            Ok(None) => return Err(format!("catalog key {key} is absent")),
            Err(error) => {
                self.invalidate_redis().await;
                return Err(error.to_string());
            }
        };
        let catalog: RedisCatalogDocument = serde_json::from_str(&json)
            .map_err(|error| format!("catalog decode failed: {error}"))?;
        let candidate = validate_catalog(&self.config, catalog)?;
        let mut cache = self.catalog.lock().await;
        if let Some(current) = cache.as_ref() {
            if !catalog_candidate_can_replace(&current.value, &candidate) {
                return Ok(current.value.clone());
            }
        }
        *cache = Some(Cached {
            loaded_at: Instant::now(),
            value: candidate.clone(),
        });
        let mut comparisons = self.comparisons.lock().await;
        retain_catalog_comparisons(&mut comparisons, &candidate);
        Ok(candidate)
    }

    async fn comparison(&self, asset_id: &str) -> Result<Value, ApiError> {
        let catalog = self.catalog().await.map_err(ApiError::unavailable)?;
        if !catalog_contains_asset(&catalog, asset_id) {
            return Err(ApiError::not_found(
                "asset is not present in the current catalog",
            ));
        }
        {
            let catalog = self.catalog.lock().await;
            if !catalog
                .as_ref()
                .is_some_and(|cached| catalog_contains_asset(&cached.value, asset_id))
            {
                return Err(ApiError::not_found(
                    "asset is not present in the current catalog",
                ));
            }
            let comparisons = self.comparisons.lock().await;
            if let Some(cached) = comparisons.get(asset_id) {
                if cached.loaded_at.elapsed() <= self.config.comparison_cache {
                    return Ok(cached.value.clone());
                }
            }
        }
        let _permit = self
            .comparison_slots
            .acquire()
            .await
            .map_err(|_| ApiError::unavailable("comparison worker is shutting down"))?;
        let inspection = self.validator.inspect_asset(asset_id).await;
        let value = serde_json::to_value(inspection)
            .map_err(|error| ApiError::internal(error.to_string()))?;
        let catalog = self.catalog.lock().await;
        let asset_is_current = catalog
            .as_ref()
            .is_some_and(|cached| catalog_contains_asset(&cached.value, asset_id));
        if !asset_is_current {
            return Err(ApiError::not_found(
                "asset left the catalog while comparison was running",
            ));
        }
        self.comparisons.lock().await.insert(
            asset_id.to_owned(),
            Cached {
                loaded_at: Instant::now(),
                value: value.clone(),
            },
        );
        Ok(value)
    }

    async fn health(&self) -> Result<Value, String> {
        let catalog = self.catalog().await?;
        let mut connection = self.connection().await?;
        let mut components = BTreeMap::new();
        for component in ["market_ws", "discovery", "orderbook_validation"] {
            let key = format!("pm:v1:runtime:{}:{component}", self.config.source);
            let result = timeout(
                self.config.request_timeout,
                connection.hgetall::<_, BTreeMap<String, String>>(&key),
            )
            .await
            .map_err(|_| format!("health HGETALL timed out for {component}"))?;
            match result {
                Ok(fields) => {
                    components.insert(component, fields);
                }
                Err(error) => {
                    self.invalidate_redis().await;
                    return Err(error.to_string());
                }
            }
        }
        Ok(json!({
            "source": self.config.source,
            "checked_at_ms": unix_timestamp_ms(),
            "catalog_published_at_ms": catalog.published_at_ms,
            "market_count": catalog.markets.len(),
            "asset_count": catalog_asset_count(&catalog),
            "components": components,
        }))
    }
}

#[derive(Debug, Serialize)]
struct ErrorBody<'a> {
    error: &'a str,
}

struct ApiError {
    status: u16,
    message: String,
}

impl ApiError {
    fn not_found(message: impl Into<String>) -> Self {
        Self {
            status: 404,
            message: message.into(),
        }
    }

    fn unavailable(message: impl Into<String>) -> Self {
        Self {
            status: 503,
            message: message.into(),
        }
    }

    fn internal(message: impl Into<String>) -> Self {
        Self {
            status: 500,
            message: message.into(),
        }
    }
}

#[tokio::main]
async fn main() -> Result<(), BoxError> {
    let config = Config::load()?;
    let bind = config.bind;
    let state = Arc::new(AppState::new(config)?);
    let listener = TcpListener::bind(bind).await?;
    eprintln!("pm-dashboard listening on http://{bind}");
    loop {
        let (stream, peer) = listener.accept().await?;
        let state = Arc::clone(&state);
        tokio::spawn(async move {
            if let Err(error) = handle_connection(stream, state).await {
                eprintln!("dashboard connection {peer} failed: {error}");
            }
        });
    }
}

async fn handle_connection(
    mut stream: tokio::net::TcpStream,
    state: Arc<AppState>,
) -> Result<(), BoxError> {
    let mut request = Vec::with_capacity(1024);
    loop {
        if request.len() >= 16 * 1024 {
            let response = api_error(ApiError {
                status: 431,
                message: "request headers too large".to_owned(),
            });
            stream.write_all(&response.encode()).await?;
            return Ok(());
        }
        let mut chunk = [0_u8; 1024];
        let count = timeout(Duration::from_secs(5), stream.read(&mut chunk)).await??;
        if count == 0 {
            return Ok(());
        }
        request.extend_from_slice(&chunk[..count]);
        if request.windows(4).any(|window| window == b"\r\n\r\n") {
            break;
        }
    }
    let request = String::from_utf8(request)?;
    let line = request.lines().next().ok_or("missing HTTP request line")?;
    let mut parts = line.split_whitespace();
    let method = parts.next().unwrap_or_default();
    let path = parts
        .next()
        .unwrap_or_default()
        .split('?')
        .next()
        .unwrap_or_default();
    let response = route(method, path, state).await;
    stream.write_all(&response.encode()).await?;
    stream.shutdown().await?;
    Ok(())
}

async fn route(method: &str, path: &str, state: Arc<AppState>) -> HttpResponse {
    match (method, path) {
        ("GET", "/") => static_response("text/html; charset=utf-8", INDEX_HTML),
        ("GET", "/app.js") => static_response("text/javascript; charset=utf-8", APP_JS),
        ("GET", "/styles.css") => static_response("text/css; charset=utf-8", STYLES_CSS),
        ("GET", "/api/v1/catalog") => match state.catalog().await {
            Ok(catalog) => json_response(200, &catalog),
            Err(error) => api_error(ApiError::unavailable(error)),
        },
        ("GET", "/api/v1/health") => match state.health().await {
            Ok(health) => json_response(200, &health),
            Err(error) => api_error(ApiError::unavailable(error)),
        },
        ("GET", path) if path.starts_with("/api/v1/assets/") && path.ends_with("/comparison") => {
            let asset_id = &path[15..path.len().saturating_sub(11)];
            if asset_id.is_empty() || !asset_id.bytes().all(|byte| byte.is_ascii_digit()) {
                api_error(ApiError::not_found("invalid asset id"))
            } else {
                match state.comparison(asset_id).await {
                    Ok(comparison) => json_response(200, &comparison),
                    Err(error) => api_error(error),
                }
            }
        }
        ("GET", _) => api_error(ApiError::not_found("route not found")),
        _ => api_error(ApiError {
            status: 405,
            message: "method not allowed".to_owned(),
        }),
    }
}

fn validate_catalog(
    config: &Config,
    catalog: RedisCatalogDocument,
) -> Result<RedisCatalogDocument, String> {
    if catalog.schema_version != 1 {
        return Err(format!(
            "unsupported catalog schema {}",
            catalog.schema_version
        ));
    }
    if catalog.source != config.source {
        return Err(format!(
            "catalog source {} does not match {}",
            catalog.source, config.source
        ));
    }
    let age = unix_timestamp_ms().saturating_sub(catalog.published_at_ms);
    if age > duration_ms(config.publication_freshness) {
        return Err(format!("catalog is stale by {age} ms"));
    }
    Ok(catalog)
}

fn catalog_asset_count(catalog: &RedisCatalogDocument) -> usize {
    catalog
        .markets
        .iter()
        .map(|market| market.outcomes.len())
        .sum()
}

fn catalog_candidate_can_replace(
    current: &RedisCatalogDocument,
    candidate: &RedisCatalogDocument,
) -> bool {
    candidate.published_at_ms > current.published_at_ms || candidate == current
}

fn catalog_contains_asset(catalog: &RedisCatalogDocument, asset_id: &str) -> bool {
    catalog
        .markets
        .iter()
        .flat_map(|market| market.outcomes.iter())
        .any(|outcome| outcome.asset_id == asset_id)
}

fn retain_catalog_comparisons<T>(
    comparisons: &mut HashMap<String, T>,
    catalog: &RedisCatalogDocument,
) {
    let active_assets: HashSet<&str> = catalog
        .markets
        .iter()
        .flat_map(|market| market.outcomes.iter())
        .map(|outcome| outcome.asset_id.as_str())
        .collect();
    comparisons.retain(|asset_id, _| active_assets.contains(asset_id.as_str()));
}

struct HttpResponse {
    status: u16,
    content_type: &'static str,
    cache_control: &'static str,
    body: Vec<u8>,
}

impl HttpResponse {
    fn encode(&self) -> Vec<u8> {
        let reason = match self.status {
            200 => "OK",
            404 => "Not Found",
            405 => "Method Not Allowed",
            431 => "Request Header Fields Too Large",
            500 => "Internal Server Error",
            503 => "Service Unavailable",
            _ => "Error",
        };
        let header = format!(
            "HTTP/1.1 {} {}\r\nContent-Type: {}\r\nContent-Length: {}\r\nCache-Control: {}\r\nX-Content-Type-Options: nosniff\r\nContent-Security-Policy: default-src 'self'; style-src 'self'; script-src 'self'\r\nConnection: close\r\n\r\n",
            self.status,
            reason,
            self.content_type,
            self.body.len(),
            self.cache_control,
        );
        let mut encoded = header.into_bytes();
        encoded.extend_from_slice(&self.body);
        encoded
    }
}

fn static_response(content_type: &'static str, body: &'static str) -> HttpResponse {
    HttpResponse {
        status: 200,
        content_type,
        cache_control: "no-cache",
        body: body.as_bytes().to_vec(),
    }
}

fn json_response<T: Serialize>(status: u16, value: &T) -> HttpResponse {
    match serde_json::to_vec(value) {
        Ok(body) => HttpResponse {
            status,
            content_type: "application/json; charset=utf-8",
            cache_control: "no-store",
            body,
        },
        Err(error) => api_error(ApiError::internal(error.to_string())),
    }
}

fn api_error(error: ApiError) -> HttpResponse {
    json_response(
        error.status,
        &ErrorBody {
            error: &error.message,
        },
    )
}

fn env_value(name: &str, default: &str) -> String {
    env::var(name)
        .unwrap_or_else(|_| default.to_owned())
        .trim()
        .to_owned()
}

fn duration_env(name: &str, default_ms: u64) -> Result<Duration, BoxError> {
    let milliseconds: u64 = env_value(name, &default_ms.to_string()).parse()?;
    if milliseconds == 0 {
        return Err(format!("{name} must be greater than zero").into());
    }
    Ok(Duration::from_millis(milliseconds))
}

fn duration_ms(duration: Duration) -> u64 {
    duration.as_millis().try_into().unwrap_or(u64::MAX)
}

fn unix_timestamp_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(duration_ms)
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn catalog_market(
        condition_id: &str,
        first_asset: &str,
        second_asset: &str,
    ) -> pm_marketdata::RedisCatalogMarket {
        pm_marketdata::RedisCatalogMarket {
            condition_id: condition_id.to_owned(),
            event_slug: "event".to_owned(),
            slug: format!("market-{condition_id}"),
            question: "question".to_owned(),
            end_time: None,
            outcomes: [
                pm_marketdata::RedisCatalogOutcome {
                    label: "Yes".to_owned(),
                    asset_id: first_asset.to_owned(),
                },
                pm_marketdata::RedisCatalogOutcome {
                    label: "No".to_owned(),
                    asset_id: second_asset.to_owned(),
                },
            ],
            tick_size: Some("0.01".to_owned()),
            neg_risk: Some(false),
        }
    }

    #[test]
    fn catalog_validation_is_source_schema_and_freshness_fail_closed() {
        let mut config = Config::load().expect("defaults are valid");
        config.publication_freshness = Duration::from_millis(100);
        let current = RedisCatalogDocument {
            schema_version: 1,
            source: config.source.clone(),
            published_at_ms: unix_timestamp_ms(),
            markets: Vec::new(),
        };
        assert!(validate_catalog(&config, current.clone()).is_ok());
        let mut wrong = current.clone();
        wrong.source = "daily-temperature".to_owned();
        assert!(validate_catalog(&config, wrong).is_err());
        let mut stale = current;
        stale.published_at_ms = unix_timestamp_ms().saturating_sub(101);
        assert!(validate_catalog(&config, stale).is_err());
    }

    #[test]
    fn catalog_counts_outcomes_and_prunes_retired_comparisons() {
        let catalog = RedisCatalogDocument {
            schema_version: 1,
            source: "crypto-hourly".to_owned(),
            published_at_ms: unix_timestamp_ms(),
            markets: vec![
                catalog_market("one", "active-a", "active-b"),
                catalog_market("two", "active-c", "active-d"),
            ],
        };
        let mut comparisons = HashMap::from([
            ("active-a".to_owned(), 1),
            ("active-d".to_owned(), 2),
            ("retired".to_owned(), 3),
        ]);

        assert_eq!(catalog_asset_count(&catalog), 4);
        assert!(catalog_contains_asset(&catalog, "active-c"));
        assert!(!catalog_contains_asset(&catalog, "retired"));
        retain_catalog_comparisons(&mut comparisons, &catalog);

        assert_eq!(comparisons.len(), 2);
        assert_eq!(comparisons.get("active-a"), Some(&1));
        assert_eq!(comparisons.get("active-d"), Some(&2));
        assert!(!comparisons.contains_key("retired"));
    }

    #[test]
    fn catalog_cache_rejects_late_older_or_ambiguous_same_timestamp_values() {
        let current = RedisCatalogDocument {
            schema_version: 1,
            source: "crypto-hourly".to_owned(),
            published_at_ms: 200,
            markets: vec![catalog_market("current", "active-a", "active-b")],
        };
        let mut older = current.clone();
        older.published_at_ms = 199;
        older.markets = vec![catalog_market("retired", "retired-a", "retired-b")];
        let mut same_timestamp_conflict = current.clone();
        same_timestamp_conflict.markets = older.markets.clone();
        let mut newer = current.clone();
        newer.published_at_ms = 201;

        assert!(!catalog_candidate_can_replace(&current, &older));
        assert!(!catalog_candidate_can_replace(
            &current,
            &same_timestamp_conflict
        ));
        assert!(catalog_candidate_can_replace(&current, &current));
        assert!(catalog_candidate_can_replace(&current, &newer));
    }
}
