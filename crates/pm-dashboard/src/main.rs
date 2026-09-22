#![forbid(unsafe_code)]

use std::collections::{BTreeMap, HashMap, HashSet};
use std::env;
use std::future::Future;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use pm_marketdata::{redis::REDIS_VIEW_SCHEMA_VERSION, source_catalog_key, RedisCatalogDocument};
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
        let comparison_cache = duration_env("PM_DASHBOARD_COMPARISON_CACHE_MS", 500)?;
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

#[derive(Default)]
struct ComparisonState {
    cache: HashMap<String, Cached<Value>>,
    gates: HashMap<String, Arc<Mutex<()>>>,
}

type ComparisonFuture<'a> = Pin<Box<dyn Future<Output = Result<Value, ApiError>> + Send + 'a>>;

trait ComparisonInspector: Send + Sync {
    fn inspect<'a>(&'a self, asset_id: &'a str) -> ComparisonFuture<'a>;
}

impl ComparisonInspector for Validator {
    fn inspect<'a>(&'a self, asset_id: &'a str) -> ComparisonFuture<'a> {
        Box::pin(async move {
            serde_json::to_value(self.inspect_asset(asset_id).await)
                .map_err(|error| ApiError::internal(error.to_string()))
        })
    }
}

struct AppState {
    config: Config,
    validator: Box<dyn ComparisonInspector>,
    redis_client: redis::Client,
    redis_connection: Mutex<Option<redis::aio::MultiplexedConnection>>,
    catalog: Mutex<Option<Cached<RedisCatalogDocument>>>,
    comparisons: Mutex<ComparisonState>,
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
        Self::with_inspector(config, Box::new(validator))
    }

    fn with_inspector(
        config: Config,
        validator: Box<dyn ComparisonInspector>,
    ) -> Result<Self, BoxError> {
        Ok(Self {
            redis_client: redis::Client::open(config.redis_url.clone())?,
            comparison_slots: Semaphore::new(config.max_comparisons),
            config,
            validator,
            redis_connection: Mutex::new(None),
            catalog: Mutex::new(None),
            comparisons: Mutex::new(ComparisonState::default()),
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
        Ok(self.store_catalog(candidate).await)
    }

    async fn store_catalog(&self, candidate: RedisCatalogDocument) -> RedisCatalogDocument {
        // Every nested acquisition uses catalog -> comparisons; neither lock crosses I/O.
        let mut cache = self.catalog.lock().await;
        if let Some(current) = cache.as_ref() {
            if !catalog_candidate_can_replace(&current.value, &candidate) {
                return current.value.clone();
            }
        }
        *cache = Some(Cached {
            loaded_at: Instant::now(),
            value: candidate.clone(),
        });
        let mut comparisons = self.comparisons.lock().await;
        retain_catalog_comparisons(&mut comparisons.cache, &candidate);
        retain_catalog_gates(&mut comparisons.gates, &candidate);
        candidate
    }

    async fn comparison(&self, asset_id: &str) -> Result<Value, ApiError> {
        let catalog = self.catalog().await.map_err(ApiError::unavailable)?;
        if !catalog_contains_asset(&catalog, asset_id) {
            return Err(ApiError::not_found(
                "asset is not present in the current catalog",
            ));
        }
        let gate = {
            let catalog = self.catalog.lock().await;
            ensure_current_asset(catalog.as_ref(), asset_id)?;
            let mut comparisons = self.comparisons.lock().await;
            if let Some(value) =
                fresh_comparison(&comparisons.cache, asset_id, self.config.comparison_cache)
            {
                return Ok(value);
            }
            Arc::clone(
                comparisons
                    .gates
                    .entry(asset_id.to_owned())
                    .or_insert_with(|| Arc::new(Mutex::new(()))),
            )
        };

        let result = {
            let _asset_guard = gate.lock().await;
            self.comparison_under_gate(asset_id).await
        };
        self.prune_retired_gate(asset_id, &gate).await;
        result
    }

    async fn comparison_under_gate(&self, asset_id: &str) -> Result<Value, ApiError> {
        {
            let catalog = self.catalog.lock().await;
            ensure_current_asset(catalog.as_ref(), asset_id)?;
            let comparisons = self.comparisons.lock().await;
            if let Some(value) =
                fresh_comparison(&comparisons.cache, asset_id, self.config.comparison_cache)
            {
                return Ok(value);
            }
        }

        let permit = self
            .comparison_slots
            .acquire()
            .await
            .map_err(|_| ApiError::unavailable("comparison worker is shutting down"))?;
        let value = self.validator.inspect(asset_id).await?;
        drop(permit);

        let catalog = self.catalog.lock().await;
        if !catalog
            .as_ref()
            .is_some_and(|cached| catalog_contains_asset(&cached.value, asset_id))
        {
            return Err(ApiError::not_found(
                "asset left the catalog while comparison was running",
            ));
        }
        self.comparisons.lock().await.cache.insert(
            asset_id.to_owned(),
            Cached {
                loaded_at: Instant::now(),
                value: value.clone(),
            },
        );
        Ok(value)
    }

    async fn prune_retired_gate(&self, asset_id: &str, gate: &Arc<Mutex<()>>) {
        let catalog = self.catalog.lock().await;
        if catalog
            .as_ref()
            .is_some_and(|cached| catalog_contains_asset(&cached.value, asset_id))
        {
            return;
        }
        let mut comparisons = self.comparisons.lock().await;
        // The map and this caller are the final two owners when no waiter can still use the gate.
        let remove = comparisons
            .gates
            .get(asset_id)
            .is_some_and(|current| Arc::ptr_eq(current, gate))
            && Arc::strong_count(gate) == 2;
        if remove {
            comparisons.gates.remove(asset_id);
        }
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

#[derive(Debug)]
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
            if let Some(asset_id) = path
                .strip_prefix("/api/v1/assets/")
                .and_then(|tail| tail.strip_suffix("/comparison"))
                .filter(|asset| {
                    !asset.is_empty() && asset.bytes().all(|byte| byte.is_ascii_digit())
                })
            {
                match state.comparison(asset_id).await {
                    Ok(comparison) => json_response(200, &comparison),
                    Err(error) => api_error(error),
                }
            } else {
                api_error(ApiError::not_found("invalid asset id"))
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
    if catalog.schema_version != REDIS_VIEW_SCHEMA_VERSION {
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

fn ensure_current_asset(
    catalog: Option<&Cached<RedisCatalogDocument>>,
    asset_id: &str,
) -> Result<(), ApiError> {
    if catalog.is_some_and(|cached| catalog_contains_asset(&cached.value, asset_id)) {
        Ok(())
    } else {
        Err(ApiError::not_found(
            "asset is not present in the current catalog",
        ))
    }
}

fn fresh_comparison(
    comparisons: &HashMap<String, Cached<Value>>,
    asset_id: &str,
    max_age: Duration,
) -> Option<Value> {
    comparisons
        .get(asset_id)
        .filter(|cached| cached.loaded_at.elapsed() <= max_age)
        .map(|cached| cached.value.clone())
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

fn retain_catalog_gates(
    gates: &mut HashMap<String, Arc<Mutex<()>>>,
    catalog: &RedisCatalogDocument,
) {
    let active_assets: HashSet<&str> = catalog
        .markets
        .iter()
        .flat_map(|market| market.outcomes.iter())
        .map(|outcome| outcome.asset_id.as_str())
        .collect();
    // Active retired gates remain shared until their last request performs final cleanup.
    gates.retain(|asset_id, gate| {
        active_assets.contains(asset_id.as_str()) || Arc::strong_count(gate) > 1
    });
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
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    #[derive(Clone)]
    struct StubInspector {
        calls: Arc<AtomicUsize>,
        active: Arc<AtomicUsize>,
        max_active: Arc<AtomicUsize>,
        failures_remaining: Arc<AtomicUsize>,
        release: Option<Arc<Semaphore>>,
    }

    impl StubInspector {
        fn immediate(failures: usize) -> Self {
            Self {
                calls: Arc::new(AtomicUsize::new(0)),
                active: Arc::new(AtomicUsize::new(0)),
                max_active: Arc::new(AtomicUsize::new(0)),
                failures_remaining: Arc::new(AtomicUsize::new(failures)),
                release: None,
            }
        }

        fn blocked() -> Self {
            Self {
                release: Some(Arc::new(Semaphore::new(0))),
                ..Self::immediate(0)
            }
        }

        fn calls(&self) -> usize {
            self.calls.load(Ordering::SeqCst)
        }

        fn release(&self, permits: usize) {
            self.release
                .as_ref()
                .expect("blocked inspector has a release semaphore")
                .add_permits(permits);
        }
    }

    impl ComparisonInspector for StubInspector {
        fn inspect<'a>(&'a self, asset_id: &'a str) -> ComparisonFuture<'a> {
            let call = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
            let active = self.active.fetch_add(1, Ordering::SeqCst) + 1;
            self.max_active.fetch_max(active, Ordering::SeqCst);
            let should_fail = self
                .failures_remaining
                .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |remaining| {
                    remaining.checked_sub(1)
                })
                .is_ok();
            let active_counter = Arc::clone(&self.active);
            let release = self.release.clone();
            let asset_id = asset_id.to_owned();
            Box::pin(async move {
                if let Some(release) = release {
                    let permit = release.acquire_owned().await.map_err(|_| {
                        ApiError::unavailable("test inspection release semaphore closed")
                    })?;
                    permit.forget();
                }
                active_counter.fetch_sub(1, Ordering::SeqCst);
                if should_fail {
                    Err(ApiError::unavailable("injected inspection failure"))
                } else {
                    Ok(json!({"asset_id": asset_id, "call": call}))
                }
            })
        }
    }

    fn test_config() -> Config {
        Config {
            bind: "127.0.0.1:0".parse().expect("valid test bind"),
            redis_url: "redis://127.0.0.1:6379/".to_owned(),
            source: "crypto-hourly".to_owned(),
            clob_endpoint: "https://clob.polymarket.com".to_owned(),
            request_timeout: Duration::from_secs(1),
            exchange_freshness: Duration::from_secs(8),
            publication_freshness: Duration::from_secs(150),
            race_window: Duration::from_secs(5),
            catalog_cache: Duration::from_secs(30),
            comparison_cache: Duration::from_secs(5),
            max_comparisons: 8,
        }
    }

    fn test_state(inspector: StubInspector) -> Arc<AppState> {
        Arc::new(
            AppState::with_inspector(test_config(), Box::new(inspector))
                .expect("test state is valid"),
        )
    }

    async fn wait_for_calls(inspector: &StubInspector, expected: usize) {
        timeout(Duration::from_secs(1), async {
            while inspector.calls() < expected {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("inspection calls reached expected count");
    }

    async fn wait_for_gate_owners(state: &AppState, asset_id: &str, expected: usize) {
        timeout(Duration::from_secs(1), async {
            loop {
                let owner_count = state
                    .comparisons
                    .lock()
                    .await
                    .gates
                    .get(asset_id)
                    .map(Arc::strong_count)
                    .unwrap_or_default();
                if owner_count >= expected {
                    return;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("gate reached expected owner count");
    }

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

    fn catalog_with_market(
        published_at_ms: u64,
        condition_id: &str,
        first_asset: &str,
        second_asset: &str,
    ) -> RedisCatalogDocument {
        RedisCatalogDocument {
            schema_version: REDIS_VIEW_SCHEMA_VERSION,
            source: "crypto-hourly".to_owned(),
            published_at_ms,
            markets: vec![catalog_market(condition_id, first_asset, second_asset)],
        }
    }

    async fn install_test_catalog(state: &AppState) {
        state
            .store_catalog(catalog_with_market(
                unix_timestamp_ms(),
                "one",
                "active-a",
                "active-b",
            ))
            .await;
    }

    #[tokio::test]
    async fn comparison_routes_reject_overlapping_or_invalid_asset_paths() {
        let inspector = StubInspector::immediate(0);
        let state = test_state(inspector.clone());
        state
            .store_catalog(catalog_with_market(
                unix_timestamp_ms(),
                "one",
                "123",
                "456",
            ))
            .await;
        for path in [
            "/api/v1/assets/comparison",
            "/api/v1/assets//comparison",
            "/api/v1/assets/abc/comparison",
            "/api/v1/assets/123/extra/comparison",
        ] {
            assert_eq!(route("GET", path, Arc::clone(&state)).await.status, 404);
        }
        assert_eq!(inspector.calls(), 0);
        assert_eq!(
            route("GET", "/api/v1/assets/123/comparison", state)
                .await
                .status,
            200
        );
        assert_eq!(inspector.calls(), 1);
    }

    #[test]
    fn catalog_validation_is_source_schema_and_freshness_fail_closed() {
        let mut config = Config::load().expect("defaults are valid");
        config.publication_freshness = Duration::from_millis(100);
        let current = RedisCatalogDocument {
            schema_version: REDIS_VIEW_SCHEMA_VERSION,
            source: config.source.clone(),
            published_at_ms: unix_timestamp_ms(),
            markets: Vec::new(),
        };
        assert!(validate_catalog(&config, current.clone()).is_ok());
        let mut old_schema = current.clone();
        old_schema.schema_version = 1;
        assert!(validate_catalog(&config, old_schema).is_err());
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
            schema_version: REDIS_VIEW_SCHEMA_VERSION,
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
            schema_version: REDIS_VIEW_SCHEMA_VERSION,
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

    #[tokio::test]
    async fn same_asset_concurrent_misses_share_one_inspection() {
        let inspector = StubInspector::blocked();
        let state = test_state(inspector.clone());
        install_test_catalog(&state).await;

        let first = tokio::spawn({
            let state = Arc::clone(&state);
            async move { state.comparison("active-a").await }
        });
        wait_for_calls(&inspector, 1).await;
        let second = tokio::spawn({
            let state = Arc::clone(&state);
            async move { state.comparison("active-a").await }
        });
        wait_for_gate_owners(&state, "active-a", 3).await;
        assert_eq!(inspector.calls(), 1);

        inspector.release(1);
        let first = first.await.expect("first task completes").expect("success");
        let second = second
            .await
            .expect("second task completes")
            .expect("success");
        assert_eq!(first, second);
        assert_eq!(inspector.calls(), 1);
    }

    #[tokio::test]
    async fn different_assets_can_inspect_concurrently() {
        let inspector = StubInspector::blocked();
        let state = test_state(inspector.clone());
        install_test_catalog(&state).await;

        let first = tokio::spawn({
            let state = Arc::clone(&state);
            async move { state.comparison("active-a").await }
        });
        let second = tokio::spawn({
            let state = Arc::clone(&state);
            async move { state.comparison("active-b").await }
        });
        wait_for_calls(&inspector, 2).await;
        assert_eq!(inspector.max_active.load(Ordering::SeqCst), 2);

        inspector.release(2);
        first.await.expect("first task completes").expect("success");
        second
            .await
            .expect("second task completes")
            .expect("success");
        assert_eq!(inspector.calls(), 2);
    }

    #[tokio::test]
    async fn fresh_comparison_cache_skips_inspection() {
        let inspector = StubInspector::immediate(0);
        let state = test_state(inspector.clone());
        install_test_catalog(&state).await;

        let first = state.comparison("active-a").await.expect("first success");
        let second = state.comparison("active-a").await.expect("cache success");

        assert_eq!(first, second);
        assert_eq!(inspector.calls(), 1);
    }

    #[tokio::test]
    async fn failed_inspection_is_not_cached_and_next_request_retries() {
        let inspector = StubInspector::immediate(1);
        let state = test_state(inspector.clone());
        install_test_catalog(&state).await;

        let error = state
            .comparison("active-a")
            .await
            .expect_err("first inspection fails");
        assert_eq!(error.status, 503);
        let success = state
            .comparison("active-a")
            .await
            .expect("second inspection retries successfully");
        let cached = state
            .comparison("active-a")
            .await
            .expect("successful retry is cached");

        assert_eq!(success, cached);
        assert_eq!(inspector.calls(), 2);
    }

    #[tokio::test]
    async fn catalog_retirement_prunes_cached_value_and_idle_gate() {
        let inspector = StubInspector::immediate(0);
        let state = test_state(inspector.clone());
        install_test_catalog(&state).await;
        state
            .comparison("active-a")
            .await
            .expect("comparison populates cache and gate");
        let next_timestamp = state
            .catalog
            .lock()
            .await
            .as_ref()
            .expect("catalog installed")
            .value
            .published_at_ms
            .saturating_add(1);

        state
            .store_catalog(catalog_with_market(
                next_timestamp,
                "two",
                "active-c",
                "active-d",
            ))
            .await;

        let comparisons = state.comparisons.lock().await;
        assert!(!comparisons.cache.contains_key("active-a"));
        assert!(!comparisons.gates.contains_key("active-a"));
        drop(comparisons);
        let error = state
            .comparison("active-a")
            .await
            .expect_err("retired asset is rejected");
        assert_eq!(error.status, 404);
        assert_eq!(inspector.calls(), 1);
    }

    #[tokio::test]
    async fn active_gate_is_removed_after_asset_retires() {
        let inspector = StubInspector::blocked();
        let state = test_state(inspector.clone());
        install_test_catalog(&state).await;
        let request = tokio::spawn({
            let state = Arc::clone(&state);
            async move { state.comparison("active-a").await }
        });
        wait_for_calls(&inspector, 1).await;
        let next_timestamp = state
            .catalog
            .lock()
            .await
            .as_ref()
            .expect("catalog installed")
            .value
            .published_at_ms
            .saturating_add(1);

        state
            .store_catalog(catalog_with_market(
                next_timestamp,
                "two",
                "active-c",
                "active-d",
            ))
            .await;
        assert!(state
            .comparisons
            .lock()
            .await
            .gates
            .contains_key("active-a"));

        inspector.release(1);
        let error = request
            .await
            .expect("request task completes")
            .expect_err("retired result is rejected");
        assert_eq!(error.status, 404);
        assert!(!state
            .comparisons
            .lock()
            .await
            .gates
            .contains_key("active-a"));
    }
}
