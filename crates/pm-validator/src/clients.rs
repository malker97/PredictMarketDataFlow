use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use pm_core::types::rest::OrderBookResponse;
use thiserror::Error;
use tokio::sync::Mutex;
use tokio::time::timeout;

/// Redis key for one asset's top document.
#[must_use]
pub fn asset_top_key(asset_id: &str) -> String {
    format!("pm:v2:{{asset:{asset_id}}}:top")
}

/// Redis key for one asset's full snapshot document.
#[must_use]
pub fn asset_snapshot_key(asset_id: &str) -> String {
    format!("pm:v2:{{asset:{asset_id}}}:snapshot")
}

/// Raw result of one atomic per-asset Redis read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RedisViewPayload {
    pub top_json: Option<String>,
    pub snapshot_json: Option<String>,
    /// Reference evidence read in the same Redis MGET/hash slot as top and snapshot.
    pub reference_evidence_json: Option<String>,
    /// Process-local same-read lifecycle observation, used only by catalog-mode retirement checks.
    pub retirement: Option<crate::retirement::RetirementAssetObservation>,
}

/// Error isolated from redis-rs so fakes do not depend on its error type.
#[derive(Clone, Debug, Error, PartialEq, Eq)]
#[error("Redis materialized-view read failed: {0}")]
pub struct RedisReadError(pub String);

/// Boxed future returned by an injectable Redis reader.
pub type RedisViewReadFuture<'a> =
    Pin<Box<dyn Future<Output = Result<RedisViewPayload, RedisReadError>> + Send + 'a>>;

/// Injectable, read-only Redis boundary.
pub trait RedisViewReader: Send + Sync {
    /// Reads the live keys atomically. Implementations must not mutate Redis.
    fn read_view<'a>(&'a self, asset_id: &'a str) -> RedisViewReadFuture<'a>;
}

/// Production Redis reader with a lazily cached multiplexed connection.
pub struct RedisViewReaderClient {
    client: redis::Client,
    connection: Arc<Mutex<Option<redis::aio::MultiplexedConnection>>>,
    operation_timeout: Duration,
    capture_retirement: bool,
}

impl RedisViewReaderClient {
    /// Constructs the client without connecting or issuing a Redis command.
    pub fn new(url: &str, operation_timeout: Duration) -> Result<Self, RedisReadError> {
        if operation_timeout.is_zero() {
            return Err(RedisReadError(
                "operation timeout must be greater than zero".to_owned(),
            ));
        }
        let client = redis::Client::open(url).map_err(|error| RedisReadError(error.to_string()))?;
        Ok(Self {
            client,
            connection: Arc::new(Mutex::new(None)),
            operation_timeout,
            capture_retirement: false,
        })
    }

    /// Capture a lifecycle fence in the same read as the view, only for catalog validation.
    #[must_use]
    pub fn with_retirement_evidence(mut self) -> Self {
        self.capture_retirement = true;
        self
    }

    async fn connection(&self) -> Result<redis::aio::MultiplexedConnection, RedisReadError> {
        let mut connection = self.connection.lock().await;
        if let Some(existing) = connection.as_ref() {
            return Ok(existing.clone());
        }
        let connected = timeout(
            self.operation_timeout,
            self.client.get_multiplexed_async_connection(),
        )
        .await
        .map_err(|_| RedisReadError("connection attempt timed out".to_owned()))?
        .map_err(|error| RedisReadError(error.to_string()))?;
        *connection = Some(connected.clone());
        Ok(connected)
    }

    async fn invalidate(&self) {
        *self.connection.lock().await = None;
    }

    /// Runs one read-only Redis command through the same timeout and connection-invalidation
    /// boundary used by ordinary view reads.
    pub(crate) async fn query_read<T>(
        &self,
        command: &mut redis::Cmd,
        operation: &str,
    ) -> Result<T, RedisReadError>
    where
        T: redis::FromRedisValue,
    {
        let mut connection = self.connection().await?;
        let query = command.query_async(&mut connection);
        let result = match timeout(self.operation_timeout, query).await {
            Ok(result) => result,
            Err(_) => {
                self.invalidate().await;
                return Err(RedisReadError(format!("{operation} timed out")));
            }
        };
        match result {
            Ok(value) => Ok(value),
            Err(error) => {
                self.invalidate().await;
                Err(RedisReadError(format!("{operation} failed: {error}")))
            }
        }
    }

    /// Reads one optional string key through the reconnecting read-only boundary.
    ///
    /// Transport failures invalidate the cached connection so a later call reconnects. A
    /// successful nil response is returned as `None` and does not churn the connection.
    pub async fn read_optional_string(
        &self,
        key: &str,
        operation: &str,
    ) -> Result<Option<String>, RedisReadError> {
        self.query_read(redis::cmd("GET").arg(key), operation).await
    }

    async fn read_view_inner(&self, asset_id: &str) -> Result<RedisViewPayload, RedisReadError> {
        if self.capture_retirement {
            return self.read_view_with_lifecycle(asset_id).await;
        }
        let top_key = asset_top_key(asset_id);
        let snapshot_key = asset_snapshot_key(asset_id);
        let reference_evidence_key = crate::evidence_io::asset_reference_evidence_key(asset_id);
        let mut command = redis::cmd("MGET");
        command.arg(&[
            top_key.as_str(),
            snapshot_key.as_str(),
            reference_evidence_key.as_str(),
        ]);
        let (top_json, snapshot_json, reference_evidence_json) =
            self.query_read(&mut command, "MGET view").await?;
        Ok(RedisViewPayload {
            top_json,
            snapshot_json,
            reference_evidence_json,
            retirement: None,
        })
    }
    pub(crate) async fn read_view_with_lifecycle(
        &self,
        asset: &str,
    ) -> Result<RedisViewPayload, RedisReadError> {
        // All keys share one hash slot; Redis 7+ enforces read-only execution of this Lua program.
        const SCRIPT: &str = "local v=redis.call('MGET',KEYS[1],KEYS[2],KEYS[3],KEYS[4]); return {v[1],v[2],v[3],v[4],redis.call('PTTL',KEYS[4])}";
        let started_at_ms = crate::retirement::now_ms();
        let (top_json, snapshot_json, reference_evidence_json, lifecycle_token, lifecycle_pttl_ms):
            (Option<String>, Option<String>, Option<String>, Option<String>, i64) = self.query_read(
            redis::cmd("EVAL_RO").arg(SCRIPT).arg(4).arg(asset_top_key(asset))
                .arg(asset_snapshot_key(asset)).arg(crate::asset_reference_evidence_key(asset))
                .arg(format!("pm:v2:{{asset:{asset}}}:lifecycle-revision")), "read view and lifecycle").await?;
        let retirement = Some(crate::retirement::RetirementAssetObservation {
            lifecycle_token,
            lifecycle_pttl_ms,
            live_keys_absent: top_json.is_none()
                && snapshot_json.is_none()
                && reference_evidence_json.is_none(),
            started_at_ms,
            completed_at_ms: crate::retirement::now_ms(),
        });
        Ok(RedisViewPayload {
            top_json,
            snapshot_json,
            reference_evidence_json,
            retirement,
        })
    }
}

impl RedisViewReader for RedisViewReaderClient {
    fn read_view<'a>(&'a self, asset_id: &'a str) -> RedisViewReadFuture<'a> {
        Box::pin(self.read_view_inner(asset_id))
    }
}

/// REST transport or decode error returned through the injectable boundary.
#[derive(Clone, Debug, Error, PartialEq, Eq)]
pub enum RestBookReadError {
    #[error("CLOB REST transport failed: {0}")]
    Transport(String),
    #[error("CLOB REST returned HTTP status {0}")]
    HttpStatus(u16),
    #[error("CLOB REST response was invalid: {0}")]
    Decode(String),
}

/// Boxed future returned by an injectable REST reader.
pub type RestBookReadFuture<'a> =
    Pin<Box<dyn Future<Output = Result<OrderBookResponse, RestBookReadError>> + Send + 'a>>;

/// Injectable, read-only CLOB `GET /book` boundary.
pub trait RestBookReader: Send + Sync {
    /// Performs exactly one logical book fetch for the supplied asset.
    fn get_book<'a>(&'a self, asset_id: &'a str) -> RestBookReadFuture<'a>;
}

/// Settings for the production CLOB client.
#[derive(Clone, Debug)]
pub struct ClobBookReaderConfig {
    pub base_url: String,
    pub request_timeout: Duration,
    pub user_agent: String,
}

impl Default for ClobBookReaderConfig {
    fn default() -> Self {
        Self {
            base_url: "https://clob.polymarket.com".to_owned(),
            request_timeout: Duration::from_secs(15),
            user_agent: "pm-validator/0.1".to_owned(),
        }
    }
}

/// Reqwest-backed implementation of the independent REST boundary.
#[derive(Clone, Debug)]
pub struct ClobBookReader {
    http: reqwest::Client,
    endpoint: reqwest::Url,
}

impl ClobBookReader {
    /// Constructs the client without making a network request.
    pub fn new(config: ClobBookReaderConfig) -> Result<Self, RestBookReadError> {
        if config.request_timeout.is_zero() {
            return Err(RestBookReadError::Transport(
                "request timeout must be greater than zero".to_owned(),
            ));
        }
        let base_url = config.base_url.trim().trim_end_matches('/');
        if base_url.is_empty() {
            return Err(RestBookReadError::Transport(
                "base URL must not be empty".to_owned(),
            ));
        }
        let endpoint = reqwest::Url::parse(&format!("{base_url}/book"))
            .map_err(|error| RestBookReadError::Transport(error.to_string()))?;
        let http = reqwest::Client::builder()
            .user_agent(config.user_agent)
            .timeout(config.request_timeout)
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|error| RestBookReadError::Transport(error.to_string()))?;
        Ok(Self { http, endpoint })
    }

    async fn get_book_inner(&self, asset_id: &str) -> Result<OrderBookResponse, RestBookReadError> {
        let response = self
            .http
            .get(self.endpoint.clone())
            .query(&[("token_id", asset_id)])
            .send()
            .await
            .map_err(|error| RestBookReadError::Transport(error.to_string()))?;
        if !response.status().is_success() {
            return Err(RestBookReadError::HttpStatus(response.status().as_u16()));
        }
        response
            .json::<OrderBookResponse>()
            .await
            .map_err(|error| RestBookReadError::Decode(error.to_string()))
    }
}

impl RestBookReader for ClobBookReader {
    fn get_book<'a>(&'a self, asset_id: &'a str) -> RestBookReadFuture<'a> {
        Box::pin(self.get_book_inner(asset_id))
    }
}
