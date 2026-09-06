//! Central daemon configuration loaded from a flat TOML file and `PM_MD_*` variables.

use std::collections::BTreeMap;
use std::env;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde_json::{json, Value};
use thiserror::Error;

use crate::discovery::{BackoffPolicy, CryptoSymbol, MarketSource};
use crate::gamma::{default_end_window, GammaClientConfig};
use crate::metrics::{HealthPolicy, MetricsConfig, SloThresholds};
use crate::observability::LogFormat;
use crate::redis::RedisPublisherConfig;
use crate::rest_audit::RestAuditConfig;
use crate::resync::{
    ClobRestClientConfig, RestRateLimit, ResyncWorkerConfig, MIN_SNAPSHOT_ROLLBACK_RETRY_FLOOR,
};
use crate::ws::{MarketWsConfig, SubscriptionOptions, DEFAULT_RECORDING_ROTATION_BYTES};

/// Optional TOML configuration path. A CLI `--config` path takes precedence over this variable.
pub const CONFIG_PATH_ENV: &str = "PM_MD_CONFIG";

const FIELD_ENV: [(&str, &str); 60] = [
    ("source", "PM_MD_SOURCE"),
    ("crypto_symbols", "PM_MD_CRYPTO_SYMBOLS"),
    ("gamma_endpoint", "PM_MD_GAMMA_ENDPOINT"),
    ("gamma_page_limit", "PM_MD_GAMMA_PAGE_LIMIT"),
    ("gamma_max_pages", "PM_MD_GAMMA_MAX_PAGES"),
    ("gamma_timeout_ms", "PM_MD_GAMMA_TIMEOUT_MS"),
    ("ws_endpoint", "PM_MD_WS_ENDPOINT"),
    ("ws_stable_period_secs", "PM_MD_WS_STABLE_PERIOD_SECS"),
    ("ws_ping_interval_secs", "PM_MD_WS_PING_INTERVAL_SECS"),
    ("ws_inbound_timeout_ms", "PM_MD_WS_INBOUND_TIMEOUT_MS"),
    ("ws_operation_timeout_ms", "PM_MD_WS_OPERATION_TIMEOUT_MS"),
    ("ws_close_timeout_ms", "PM_MD_WS_CLOSE_TIMEOUT_MS"),
    ("batch_finalize_after_ms", "PM_MD_BATCH_FINALIZE_AFTER_MS"),
    ("ws_initial_dump", "PM_MD_WS_INITIAL_DUMP"),
    ("ws_level", "PM_MD_WS_LEVEL"),
    (
        "ws_custom_feature_enabled",
        "PM_MD_WS_CUSTOM_FEATURE_ENABLED",
    ),
    ("clob_endpoint", "PM_MD_CLOB_ENDPOINT"),
    ("clob_timeout_ms", "PM_MD_CLOB_TIMEOUT_MS"),
    ("redis_url", "PM_MD_REDIS_URL"),
    ("recording_dir", "PM_MD_RECORDING_DIR"),
    ("recording_rotation_bytes", "PM_MD_RECORDING_ROTATION_BYTES"),
    ("recording_queue_capacity", "PM_MD_RECORDING_QUEUE_CAPACITY"),
    (
        "discovery_end_window_secs",
        "PM_MD_DISCOVERY_END_WINDOW_SECS",
    ),
    ("discovery_interval_secs", "PM_MD_DISCOVERY_INTERVAL_SECS"),
    (
        "discovery_backoff_initial_ms",
        "PM_MD_DISCOVERY_BACKOFF_INITIAL_MS",
    ),
    ("discovery_backoff_max_ms", "PM_MD_DISCOVERY_BACKOFF_MAX_MS"),
    ("ws_backoff_initial_ms", "PM_MD_WS_BACKOFF_INITIAL_MS"),
    ("ws_backoff_max_ms", "PM_MD_WS_BACKOFF_MAX_MS"),
    ("resync_max_concurrency", "PM_MD_RESYNC_MAX_CONCURRENCY"),
    ("resync_max_attempts", "PM_MD_RESYNC_MAX_ATTEMPTS"),
    (
        "resync_initial_backoff_ms",
        "PM_MD_RESYNC_INITIAL_BACKOFF_MS",
    ),
    ("resync_max_backoff_ms", "PM_MD_RESYNC_MAX_BACKOFF_MS"),
    (
        "resync_snapshot_rollback_retry_floor_ms",
        "PM_MD_RESYNC_SNAPSHOT_ROLLBACK_RETRY_FLOOR_MS",
    ),
    ("resync_rate_requests", "PM_MD_RESYNC_RATE_REQUESTS"),
    ("resync_rate_period_ms", "PM_MD_RESYNC_RATE_PERIOD_MS"),
    ("rest_audit_interval_ms", "PM_MD_REST_AUDIT_INTERVAL_MS"),
    (
        "rest_audit_confirmation_ms",
        "PM_MD_REST_AUDIT_CONFIRMATION_MS",
    ),
    ("redis_channel_capacity", "PM_MD_REDIS_CHANNEL_CAPACITY"),
    ("redis_coalesce_ms", "PM_MD_REDIS_COALESCE_MS"),
    ("redis_top_ttl_secs", "PM_MD_REDIS_TOP_TTL_SECS"),
    ("redis_snapshot_ttl_secs", "PM_MD_REDIS_SNAPSHOT_TTL_SECS"),
    (
        "redis_retired_evidence_ttl_secs",
        "PM_MD_REDIS_RETIRED_EVIDENCE_TTL_SECS",
    ),
    (
        "redis_retired_evidence_settle_ms",
        "PM_MD_REDIS_RETIRED_EVIDENCE_SETTLE_MS",
    ),
    ("redis_health_ttl_secs", "PM_MD_REDIS_HEALTH_TTL_SECS"),
    ("redis_heartbeat_secs", "PM_MD_REDIS_HEARTBEAT_SECS"),
    ("redis_republish_secs", "PM_MD_REDIS_REPUBLISH_SECS"),
    ("redis_timeout_ms", "PM_MD_REDIS_TIMEOUT_MS"),
    ("redis_initial_backoff_ms", "PM_MD_REDIS_INITIAL_BACKOFF_MS"),
    ("redis_max_backoff_ms", "PM_MD_REDIS_MAX_BACKOFF_MS"),
    (
        "metrics_latency_window_capacity",
        "PM_MD_METRICS_LATENCY_WINDOW_CAPACITY",
    ),
    (
        "metrics_summary_interval_secs",
        "PM_MD_METRICS_SUMMARY_INTERVAL_SECS",
    ),
    (
        "slo_exchange_to_receive_us",
        "PM_MD_SLO_EXCHANGE_TO_RECEIVE_US",
    ),
    ("slo_receive_to_decode_us", "PM_MD_SLO_RECEIVE_TO_DECODE_US"),
    ("slo_decode_to_apply_us", "PM_MD_SLO_DECODE_TO_APPLY_US"),
    ("slo_apply_to_publish_us", "PM_MD_SLO_APPLY_TO_PUBLISH_US"),
    (
        "health_discovery_failures",
        "PM_MD_HEALTH_DISCOVERY_FAILURES",
    ),
    ("health_ws_failures", "PM_MD_HEALTH_WS_FAILURES"),
    ("health_dirty_after_secs", "PM_MD_HEALTH_DIRTY_AFTER_SECS"),
    (
        "health_report_interval_secs",
        "PM_MD_HEALTH_REPORT_INTERVAL_SECS",
    ),
    ("log_format", "PM_MD_LOG_FORMAT"),
];

/// Configuration loading or validation failure.
#[derive(Debug, Error)]
#[error("{message}")]
pub struct DaemonConfigError {
    message: String,
}

impl DaemonConfigError {
    fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}

/// Fully typed configuration for one `pm-marketdata` process.
#[derive(Clone, Debug)]
pub struct DaemonConfig {
    /// Exactly one discovery source handled by this process.
    pub source: MarketSource,
    /// Crypto families retained when `source` is `crypto-hourly`.
    pub crypto_symbols: Vec<CryptoSymbol>,
    /// Gamma API origin.
    pub gamma_endpoint: String,
    /// Gamma events requested per page.
    pub gamma_page_limit: u16,
    /// Gamma page-count safety cap; Gamma controls the actual page size.
    pub gamma_max_pages: usize,
    /// Gamma HTTP timeout.
    pub gamma_timeout: Duration,
    /// Optional common override for the source-specific discovery end-time window.
    pub discovery_end_window: Option<Duration>,
    /// Market WebSocket endpoint.
    pub ws_endpoint: String,
    /// Continuous subscribed lifetime needed to reset WS backoff.
    pub ws_stable_period: Duration,
    /// Market-channel text heartbeat interval.
    pub ws_ping_interval: Duration,
    /// Maximum subscribed interval without a valid inbound payload or heartbeat.
    pub ws_inbound_timeout: Duration,
    /// Maximum duration of one WebSocket connection attempt or non-close send.
    pub ws_operation_timeout: Duration,
    /// Maximum duration of a best-effort WebSocket close.
    pub ws_close_timeout: Duration,
    /// Price-change batch quiet period before timeout finalization.
    pub batch_finalize_after: Duration,
    /// Request an initial order-book dump.
    pub ws_initial_dump: bool,
    /// Market-channel detail level.
    pub ws_level: u8,
    /// Request custom market-channel lifecycle events.
    pub ws_custom_feature_enabled: bool,
    /// CLOB REST API origin.
    pub clob_endpoint: String,
    /// CLOB REST request timeout.
    pub clob_timeout: Duration,
    /// Optional Redis URL; `None` disables materialized-view publishing.
    pub redis_url: Option<String>,
    /// Directory containing the source-specific JSONL recording.
    pub recording_dir: PathBuf,
    /// Maximum bytes in one complete JSONL segment.
    pub recording_rotation_bytes: u64,
    /// Bounded recorder channel capacity.
    pub recording_queue_capacity: usize,
    /// Delay between successful discovery refreshes.
    pub discovery_interval: Duration,
    /// Discovery exponential-backoff initial delay.
    pub discovery_backoff_initial: Duration,
    /// Discovery exponential-backoff cap.
    pub discovery_backoff_max: Duration,
    /// WebSocket reconnect initial delay.
    pub ws_backoff_initial: Duration,
    /// WebSocket reconnect cap.
    pub ws_backoff_max: Duration,
    /// REST resync concurrency cap.
    pub resync_max_concurrency: usize,
    /// REST attempts per resync request.
    pub resync_max_attempts: u32,
    /// REST retry initial delay.
    pub resync_initial_backoff: Duration,
    /// REST retry delay cap.
    pub resync_max_backoff: Duration,
    /// Minimum retry delay after REST returns a snapshot older than the WebSocket watermark.
    pub resync_snapshot_rollback_retry_floor: Duration,
    /// Evenly paced REST requests per configured period.
    pub resync_rate_requests: u32,
    /// REST pacing period.
    pub resync_rate_period: Duration,
    /// Delay between round-robin periodic REST audit requests.
    pub rest_audit_interval: Duration,
    /// Minimum delay between identical references used to prove persistence.
    pub rest_audit_confirmation_interval: Duration,
    /// Redis publisher channel capacity.
    pub redis_channel_capacity: usize,
    /// Redis intent coalescing window.
    pub redis_coalesce_window: Duration,
    /// Top-document TTL; zero preserves persistent keys.
    pub redis_top_ttl: Duration,
    /// Verified snapshot TTL.
    pub redis_snapshot_ttl: Duration,
    /// Immutable retired reference-proof bundle TTL.
    pub redis_retired_evidence_ttl: Duration,
    /// Delay before freezing a retired asset's post-convergence evidence.
    pub redis_retired_evidence_settle_delay: Duration,
    /// Runtime health-key TTL.
    pub redis_health_ttl: Duration,
    /// Runtime health heartbeat interval.
    pub redis_heartbeat_interval: Duration,
    /// All-asset freshness republish interval; zero disables periodic republishing.
    pub redis_republish_interval: Duration,
    /// Redis operation timeout.
    pub redis_operation_timeout: Duration,
    /// Redis retry initial delay.
    pub redis_initial_backoff: Duration,
    /// Redis retry delay cap.
    pub redis_max_backoff: Duration,
    /// Recent latency samples retained per stage.
    pub metrics_latency_window_capacity: usize,
    /// Periodic metrics log interval.
    pub metrics_summary_interval: Duration,
    /// Optional exchange-to-receive warning threshold.
    pub slo_exchange_to_receive: Option<Duration>,
    /// Optional receive-to-decode warning threshold.
    pub slo_receive_to_decode: Option<Duration>,
    /// Optional decode-to-apply warning threshold.
    pub slo_decode_to_apply: Option<Duration>,
    /// Optional apply-to-publish-intent warning threshold.
    pub slo_apply_to_publish: Option<Duration>,
    /// Discovery failures required for failed health.
    pub health_discovery_failures: u32,
    /// Disconnected WS failures required for failed health.
    pub health_ws_failures: u32,
    /// Dirty-book duration required for failed health.
    pub health_dirty_after: Duration,
    /// Runtime health evaluation and reporting interval.
    pub health_report_interval: Duration,
    /// Process tracing format.
    pub log_format: LogFormat,
}

impl Default for DaemonConfig {
    fn default() -> Self {
        let gamma = GammaClientConfig::default();
        let ws = MarketWsConfig::default();
        let clob = ClobRestClientConfig::default();
        let resync = ResyncWorkerConfig::default();
        let rest_audit = RestAuditConfig::default();
        let redis = RedisPublisherConfig::default();
        let metrics = MetricsConfig::default();
        let health = HealthPolicy::default();
        Self {
            source: MarketSource::CryptoHourly,
            crypto_symbols: CryptoSymbol::ALL.to_vec(),
            gamma_endpoint: gamma.base_url,
            gamma_page_limit: gamma.page_limit,
            gamma_max_pages: gamma.max_pages,
            gamma_timeout: gamma.request_timeout,
            discovery_end_window: None,
            ws_endpoint: ws.endpoint,
            ws_stable_period: ws.stable_connection_period,
            ws_ping_interval: ws.ping_interval,
            ws_inbound_timeout: ws.inbound_timeout,
            ws_operation_timeout: ws.operation_timeout,
            ws_close_timeout: ws.close_timeout,
            batch_finalize_after: ws.batch_finalize_after,
            ws_initial_dump: ws.subscription.initial_dump,
            ws_level: ws.subscription.level,
            ws_custom_feature_enabled: ws.subscription.custom_feature_enabled,
            clob_endpoint: clob.base_url,
            clob_timeout: clob.request_timeout,
            redis_url: None,
            recording_dir: PathBuf::from("recordings"),
            recording_rotation_bytes: DEFAULT_RECORDING_ROTATION_BYTES,
            recording_queue_capacity: 8_192,
            discovery_interval: Duration::from_secs(60),
            discovery_backoff_initial: Duration::from_secs(1),
            discovery_backoff_max: Duration::from_secs(60),
            ws_backoff_initial: Duration::from_secs(1),
            ws_backoff_max: Duration::from_secs(60),
            resync_max_concurrency: resync.max_concurrency,
            resync_max_attempts: resync.max_attempts,
            resync_initial_backoff: resync.initial_backoff,
            resync_max_backoff: resync.max_backoff,
            resync_snapshot_rollback_retry_floor: resync.snapshot_rollback_retry_floor,
            resync_rate_requests: resync.rate_limit.requests,
            resync_rate_period: resync.rate_limit.period,
            rest_audit_interval: rest_audit.interval,
            rest_audit_confirmation_interval: rest_audit.confirmation_interval,
            redis_channel_capacity: redis.channel_capacity,
            redis_coalesce_window: redis.coalesce_window,
            redis_top_ttl: redis.top_ttl,
            redis_snapshot_ttl: redis.snapshot_ttl,
            redis_retired_evidence_ttl: redis.retired_reference_evidence_ttl,
            redis_retired_evidence_settle_delay: redis.retired_reference_evidence_settle_delay,
            redis_health_ttl: redis.health_ttl,
            redis_heartbeat_interval: redis.heartbeat_interval,
            redis_republish_interval: redis.republish_interval,
            redis_operation_timeout: redis.operation_timeout,
            redis_initial_backoff: redis.initial_backoff,
            redis_max_backoff: redis.max_backoff,
            metrics_latency_window_capacity: metrics.latency_window_capacity,
            metrics_summary_interval: metrics.summary_interval,
            slo_exchange_to_receive: metrics.slo_thresholds.exchange_to_receive,
            slo_receive_to_decode: metrics.slo_thresholds.receive_to_decode,
            slo_decode_to_apply: metrics.slo_thresholds.decode_to_apply,
            slo_apply_to_publish: metrics.slo_thresholds.apply_to_publish_intent,
            health_discovery_failures: health.discovery_failure_threshold,
            health_ws_failures: health.market_ws_failure_threshold,
            health_dirty_after: health.orderbook_dirty_failure_after,
            health_report_interval: Duration::from_secs(30),
            log_format: LogFormat::Compact,
        }
    }
}

impl DaemonConfig {
    /// Loads defaults, then an optional TOML file, then environment variables.
    ///
    /// The CLI path takes precedence over `PM_MD_CONFIG`; values from `PM_MD_*` always take
    /// precedence over the selected file.
    pub fn load(cli_config_path: Option<&Path>) -> Result<Self, DaemonConfigError> {
        let env_config_path = env::var_os(CONFIG_PATH_ENV)
            .filter(|value| !value.is_empty())
            .map(PathBuf::from);
        let config_path = cli_config_path.map(Path::to_path_buf).or(env_config_path);
        let file = match config_path {
            Some(path) => Some((
                path.clone(),
                fs::read_to_string(&path).map_err(|error| {
                    DaemonConfigError::new(format!(
                        "failed to read config file {}: {error}",
                        path.display()
                    ))
                })?,
            )),
            None => None,
        };

        let mut config = Self::default();
        if let Some((path, contents)) = file {
            for (field, value) in parse_flat_toml(&contents)
                .map_err(|error| DaemonConfigError::new(format!("{}: {error}", path.display())))?
            {
                config.apply(&field, &value)?;
            }
        }

        for (field, variable) in FIELD_ENV {
            let Some(value) = env::var_os(variable) else {
                continue;
            };
            let value = value.into_string().map_err(|_| {
                DaemonConfigError::new(format!("{variable} contains non-UTF-8 data"))
            })?;
            config.apply(field, &value)?;
        }
        config.validate()?;
        Ok(config)
    }

    /// Gamma settings used by the source-specific discovery client.
    #[must_use]
    pub fn gamma_client_config(&self) -> GammaClientConfig {
        GammaClientConfig {
            base_url: self.gamma_endpoint.clone(),
            page_limit: self.gamma_page_limit,
            max_pages: self.gamma_max_pages,
            end_window: Some(self.effective_discovery_end_window()),
            request_timeout: self.gamma_timeout,
            ..GammaClientConfig::default()
        }
    }

    /// Effective discovery end-time window after applying the source-specific default.
    #[must_use]
    pub fn effective_discovery_end_window(&self) -> Duration {
        self.discovery_end_window
            .unwrap_or_else(|| default_end_window(self.source))
    }

    /// WebSocket transport, backoff, heartbeat, and subscription settings.
    #[must_use]
    pub fn market_ws_config(&self) -> MarketWsConfig {
        MarketWsConfig {
            endpoint: self.ws_endpoint.clone(),
            backoff: BackoffPolicy::new(self.ws_backoff_initial, self.ws_backoff_max),
            stable_connection_period: self.ws_stable_period,
            ping_interval: self.ws_ping_interval,
            inbound_timeout: self.ws_inbound_timeout,
            operation_timeout: self.ws_operation_timeout,
            close_timeout: self.ws_close_timeout,
            batch_finalize_after: self.batch_finalize_after,
            subscription: SubscriptionOptions {
                initial_dump: self.ws_initial_dump,
                level: self.ws_level,
                custom_feature_enabled: self.ws_custom_feature_enabled,
            },
        }
    }

    /// CLOB REST settings used by the resync worker.
    #[must_use]
    pub fn clob_rest_client_config(&self) -> ClobRestClientConfig {
        ClobRestClientConfig {
            base_url: self.clob_endpoint.clone(),
            request_timeout: self.clob_timeout,
            ..ClobRestClientConfig::default()
        }
    }

    /// Bounded REST worker settings.
    #[must_use]
    pub fn resync_worker_config(&self) -> ResyncWorkerConfig {
        ResyncWorkerConfig {
            max_concurrency: self.resync_max_concurrency,
            max_attempts: self.resync_max_attempts,
            initial_backoff: self.resync_initial_backoff,
            max_backoff: self.resync_max_backoff,
            snapshot_rollback_retry_floor: self.resync_snapshot_rollback_retry_floor,
            rate_limit: RestRateLimit {
                requests: self.resync_rate_requests,
                period: self.resync_rate_period,
            },
        }
    }

    /// Low-rate periodic REST audit timing.
    #[must_use]
    pub const fn rest_audit_config(&self) -> RestAuditConfig {
        RestAuditConfig {
            interval: self.rest_audit_interval,
            confirmation_interval: self.rest_audit_confirmation_interval,
        }
    }

    /// Source-scoped Redis publisher settings.
    #[must_use]
    pub fn redis_publisher_config(&self) -> RedisPublisherConfig {
        RedisPublisherConfig {
            source: self.source.as_str().to_owned(),
            producer_instance_id: "unbound".to_owned(),
            channel_capacity: self.redis_channel_capacity,
            coalesce_window: self.redis_coalesce_window,
            top_ttl: self.redis_top_ttl,
            snapshot_ttl: self.redis_snapshot_ttl,
            retired_reference_evidence_ttl: self.redis_retired_evidence_ttl,
            retired_reference_evidence_settle_delay: self.redis_retired_evidence_settle_delay,
            health_ttl: self.redis_health_ttl,
            heartbeat_interval: self.redis_heartbeat_interval,
            republish_interval: self.redis_republish_interval,
            operation_timeout: self.redis_operation_timeout,
            initial_backoff: self.redis_initial_backoff,
            max_backoff: self.redis_max_backoff,
        }
    }

    /// Unified metrics settings shared by every component.
    #[must_use]
    pub fn metrics_config(&self) -> MetricsConfig {
        MetricsConfig {
            source: self.source.as_str().to_owned(),
            latency_window_capacity: self.metrics_latency_window_capacity,
            slo_thresholds: SloThresholds {
                exchange_to_receive: self.slo_exchange_to_receive,
                receive_to_decode: self.slo_receive_to_decode,
                decode_to_apply: self.slo_decode_to_apply,
                apply_to_publish_intent: self.slo_apply_to_publish,
            },
            summary_interval: self.metrics_summary_interval,
        }
    }

    /// Runtime component-health failure thresholds.
    #[must_use]
    pub const fn health_policy(&self) -> HealthPolicy {
        HealthPolicy {
            discovery_failure_threshold: self.health_discovery_failures,
            market_ws_failure_threshold: self.health_ws_failures,
            orderbook_dirty_failure_after: self.health_dirty_after,
        }
    }

    /// JSON-safe effective configuration with credentials and URL query strings removed.
    #[must_use]
    pub fn redacted_json(&self) -> Value {
        let mut fields = serde_json::Map::new();
        macro_rules! insert {
            ($key:literal, $value:expr) => {
                fields.insert($key.to_owned(), json!($value));
            };
        }
        insert!("source", self.source.as_str());
        insert!(
            "crypto_symbols",
            self.crypto_symbols
                .iter()
                .map(|symbol| symbol.as_str())
                .collect::<Vec<_>>()
        );
        insert!("gamma_endpoint", redact_endpoint(&self.gamma_endpoint));
        insert!("gamma_page_limit", self.gamma_page_limit);
        insert!("gamma_max_pages", self.gamma_max_pages);
        insert!("gamma_timeout_ms", duration_ms(self.gamma_timeout));
        insert!(
            "discovery_end_window_secs",
            self.effective_discovery_end_window().as_secs()
        );
        insert!("ws_endpoint", redact_endpoint(&self.ws_endpoint));
        insert!("ws_stable_period_secs", self.ws_stable_period.as_secs());
        insert!("ws_ping_interval_secs", self.ws_ping_interval.as_secs());
        insert!(
            "ws_inbound_timeout_ms",
            duration_ms(self.ws_inbound_timeout)
        );
        insert!(
            "ws_operation_timeout_ms",
            duration_ms(self.ws_operation_timeout)
        );
        insert!("ws_close_timeout_ms", duration_ms(self.ws_close_timeout));
        insert!(
            "batch_finalize_after_ms",
            duration_ms(self.batch_finalize_after)
        );
        insert!("ws_initial_dump", self.ws_initial_dump);
        insert!("ws_level", self.ws_level);
        insert!("ws_custom_feature_enabled", self.ws_custom_feature_enabled);
        insert!("clob_endpoint", redact_endpoint(&self.clob_endpoint));
        insert!("clob_timeout_ms", duration_ms(self.clob_timeout));
        insert!("redis_url", self.redis_url.as_ref().map(|_| "<redacted>"));
        insert!("recording_dir", self.recording_dir.display().to_string());
        insert!("recording_rotation_bytes", self.recording_rotation_bytes);
        insert!("recording_queue_capacity", self.recording_queue_capacity);
        insert!("discovery_interval_secs", self.discovery_interval.as_secs());
        insert!(
            "discovery_backoff_initial_ms",
            duration_ms(self.discovery_backoff_initial)
        );
        insert!(
            "discovery_backoff_max_ms",
            duration_ms(self.discovery_backoff_max)
        );
        insert!(
            "ws_backoff_initial_ms",
            duration_ms(self.ws_backoff_initial)
        );
        insert!("ws_backoff_max_ms", duration_ms(self.ws_backoff_max));
        insert!("resync_max_concurrency", self.resync_max_concurrency);
        insert!("resync_max_attempts", self.resync_max_attempts);
        insert!(
            "resync_initial_backoff_ms",
            duration_ms(self.resync_initial_backoff)
        );
        insert!(
            "resync_max_backoff_ms",
            duration_ms(self.resync_max_backoff)
        );
        insert!(
            "resync_snapshot_rollback_retry_floor_ms",
            duration_ms(self.resync_snapshot_rollback_retry_floor)
        );
        insert!("resync_rate_requests", self.resync_rate_requests);
        insert!(
            "resync_rate_period_ms",
            duration_ms(self.resync_rate_period)
        );
        insert!(
            "rest_audit_interval_ms",
            duration_ms(self.rest_audit_interval)
        );
        insert!(
            "rest_audit_confirmation_ms",
            duration_ms(self.rest_audit_confirmation_interval)
        );
        insert!("redis_channel_capacity", self.redis_channel_capacity);
        insert!("redis_coalesce_ms", duration_ms(self.redis_coalesce_window));
        insert!("redis_top_ttl_secs", self.redis_top_ttl.as_secs());
        insert!("redis_snapshot_ttl_secs", self.redis_snapshot_ttl.as_secs());
        insert!(
            "redis_retired_evidence_ttl_secs",
            self.redis_retired_evidence_ttl.as_secs()
        );
        insert!(
            "redis_retired_evidence_settle_ms",
            duration_ms(self.redis_retired_evidence_settle_delay)
        );
        insert!("redis_health_ttl_secs", self.redis_health_ttl.as_secs());
        insert!(
            "redis_heartbeat_secs",
            self.redis_heartbeat_interval.as_secs()
        );
        insert!(
            "redis_republish_secs",
            self.redis_republish_interval.as_secs()
        );
        insert!(
            "redis_timeout_ms",
            duration_ms(self.redis_operation_timeout)
        );
        insert!(
            "redis_initial_backoff_ms",
            duration_ms(self.redis_initial_backoff)
        );
        insert!("redis_max_backoff_ms", duration_ms(self.redis_max_backoff));
        insert!(
            "metrics_latency_window_capacity",
            self.metrics_latency_window_capacity
        );
        insert!(
            "metrics_summary_interval_secs",
            self.metrics_summary_interval.as_secs()
        );
        insert!(
            "slo_exchange_to_receive_us",
            optional_duration_us(self.slo_exchange_to_receive)
        );
        insert!(
            "slo_receive_to_decode_us",
            optional_duration_us(self.slo_receive_to_decode)
        );
        insert!(
            "slo_decode_to_apply_us",
            optional_duration_us(self.slo_decode_to_apply)
        );
        insert!(
            "slo_apply_to_publish_us",
            optional_duration_us(self.slo_apply_to_publish)
        );
        insert!("health_discovery_failures", self.health_discovery_failures);
        insert!("health_ws_failures", self.health_ws_failures);
        insert!("health_dirty_after_secs", self.health_dirty_after.as_secs());
        insert!(
            "health_report_interval_secs",
            self.health_report_interval.as_secs()
        );
        insert!("log_format", log_format_name(self.log_format));
        Value::Object(fields)
    }

    fn apply(&mut self, field: &str, value: &str) -> Result<(), DaemonConfigError> {
        match field {
            "source" => self.source = parse_source(field, value)?,
            "crypto_symbols" => self.crypto_symbols = parse_crypto_symbols(field, value)?,
            "gamma_endpoint" => self.gamma_endpoint = parse_string(field, value)?,
            "gamma_page_limit" => self.gamma_page_limit = parse_number(field, value)?,
            "gamma_max_pages" => self.gamma_max_pages = parse_number(field, value)?,
            "gamma_timeout_ms" => self.gamma_timeout = parse_millis(field, value)?,
            "discovery_end_window_secs" => {
                self.discovery_end_window = Some(parse_seconds(field, value)?);
            }
            "ws_endpoint" => self.ws_endpoint = parse_string(field, value)?,
            "ws_stable_period_secs" => self.ws_stable_period = parse_seconds(field, value)?,
            "ws_ping_interval_secs" => self.ws_ping_interval = parse_seconds(field, value)?,
            "ws_inbound_timeout_ms" => self.ws_inbound_timeout = parse_millis(field, value)?,
            "ws_operation_timeout_ms" => self.ws_operation_timeout = parse_millis(field, value)?,
            "ws_close_timeout_ms" => self.ws_close_timeout = parse_millis(field, value)?,
            "batch_finalize_after_ms" => {
                self.batch_finalize_after = parse_millis(field, value)?;
            }
            "ws_initial_dump" => self.ws_initial_dump = parse_bool(field, value)?,
            "ws_level" => self.ws_level = parse_number(field, value)?,
            "ws_custom_feature_enabled" => {
                self.ws_custom_feature_enabled = parse_bool(field, value)?;
            }
            "clob_endpoint" => self.clob_endpoint = parse_string(field, value)?,
            "clob_timeout_ms" => self.clob_timeout = parse_millis(field, value)?,
            "redis_url" => {
                let value = value.trim();
                self.redis_url = (!value.is_empty()).then(|| value.to_owned());
            }
            "recording_dir" => {
                self.recording_dir = PathBuf::from(parse_string(field, value)?);
            }
            "recording_rotation_bytes" => {
                self.recording_rotation_bytes = parse_number(field, value)?;
            }
            "recording_queue_capacity" => {
                self.recording_queue_capacity = parse_number(field, value)?;
            }
            "discovery_interval_secs" => {
                self.discovery_interval = parse_seconds(field, value)?;
            }
            "discovery_backoff_initial_ms" => {
                self.discovery_backoff_initial = parse_millis(field, value)?;
            }
            "discovery_backoff_max_ms" => {
                self.discovery_backoff_max = parse_millis(field, value)?;
            }
            "ws_backoff_initial_ms" => {
                self.ws_backoff_initial = parse_millis(field, value)?;
            }
            "ws_backoff_max_ms" => self.ws_backoff_max = parse_millis(field, value)?,
            "resync_max_concurrency" => {
                self.resync_max_concurrency = parse_number(field, value)?;
            }
            "resync_max_attempts" => {
                self.resync_max_attempts = parse_number(field, value)?;
            }
            "resync_initial_backoff_ms" => {
                self.resync_initial_backoff = parse_millis(field, value)?;
            }
            "resync_max_backoff_ms" => {
                self.resync_max_backoff = parse_millis(field, value)?;
            }
            "resync_snapshot_rollback_retry_floor_ms" => {
                self.resync_snapshot_rollback_retry_floor = parse_millis(field, value)?;
            }
            "resync_rate_requests" => {
                self.resync_rate_requests = parse_number(field, value)?;
            }
            "resync_rate_period_ms" => {
                self.resync_rate_period = parse_millis(field, value)?;
            }
            "rest_audit_interval_ms" => {
                self.rest_audit_interval = parse_millis(field, value)?;
            }
            "rest_audit_confirmation_ms" => {
                self.rest_audit_confirmation_interval = parse_millis(field, value)?;
            }
            "redis_channel_capacity" => {
                self.redis_channel_capacity = parse_number(field, value)?;
            }
            "redis_coalesce_ms" => {
                self.redis_coalesce_window = parse_millis(field, value)?;
            }
            "redis_top_ttl_secs" => {
                self.redis_top_ttl = parse_seconds(field, value)?;
            }
            "redis_snapshot_ttl_secs" => {
                self.redis_snapshot_ttl = parse_seconds(field, value)?;
            }
            "redis_retired_evidence_ttl_secs" => {
                self.redis_retired_evidence_ttl = parse_seconds(field, value)?;
            }
            "redis_retired_evidence_settle_ms" => {
                self.redis_retired_evidence_settle_delay = parse_millis(field, value)?;
            }
            "redis_health_ttl_secs" => {
                self.redis_health_ttl = parse_seconds(field, value)?;
            }
            "redis_heartbeat_secs" => {
                self.redis_heartbeat_interval = parse_seconds(field, value)?;
            }
            "redis_republish_secs" => {
                self.redis_republish_interval = parse_seconds(field, value)?;
            }
            "redis_timeout_ms" => {
                self.redis_operation_timeout = parse_millis(field, value)?;
            }
            "redis_initial_backoff_ms" => {
                self.redis_initial_backoff = parse_millis(field, value)?;
            }
            "redis_max_backoff_ms" => {
                self.redis_max_backoff = parse_millis(field, value)?;
            }
            "metrics_latency_window_capacity" => {
                self.metrics_latency_window_capacity = parse_number(field, value)?;
            }
            "metrics_summary_interval_secs" => {
                self.metrics_summary_interval = parse_seconds(field, value)?;
            }
            "slo_exchange_to_receive_us" => {
                self.slo_exchange_to_receive = parse_optional_micros(field, value)?;
            }
            "slo_receive_to_decode_us" => {
                self.slo_receive_to_decode = parse_optional_micros(field, value)?;
            }
            "slo_decode_to_apply_us" => {
                self.slo_decode_to_apply = parse_optional_micros(field, value)?;
            }
            "slo_apply_to_publish_us" => {
                self.slo_apply_to_publish = parse_optional_micros(field, value)?;
            }
            "health_discovery_failures" => {
                self.health_discovery_failures = parse_number(field, value)?;
            }
            "health_ws_failures" => {
                self.health_ws_failures = parse_number(field, value)?;
            }
            "health_dirty_after_secs" => {
                self.health_dirty_after = parse_seconds(field, value)?;
            }
            "health_report_interval_secs" => {
                self.health_report_interval = parse_seconds(field, value)?;
            }
            "log_format" => self.log_format = parse_log_format(field, value)?,
            _ => {
                return Err(DaemonConfigError::new(format!(
                    "unknown daemon config field {field:?}"
                )));
            }
        }
        Ok(())
    }

    fn validate(&self) -> Result<(), DaemonConfigError> {
        require_nonempty_path("recording_dir", &self.recording_dir)?;
        require_nonzero("gamma_page_limit", u64::from(self.gamma_page_limit))?;
        require_nonzero("gamma_max_pages", usize_u64(self.gamma_max_pages))?;
        require_duration("gamma_timeout_ms", self.gamma_timeout)?;
        require_duration(
            "discovery_end_window_secs",
            self.effective_discovery_end_window(),
        )?;
        require_duration("ws_stable_period_secs", self.ws_stable_period)?;
        require_duration("ws_ping_interval_secs", self.ws_ping_interval)?;
        require_duration("ws_inbound_timeout_ms", self.ws_inbound_timeout)?;
        require_duration("ws_operation_timeout_ms", self.ws_operation_timeout)?;
        require_duration("ws_close_timeout_ms", self.ws_close_timeout)?;
        require_duration("batch_finalize_after_ms", self.batch_finalize_after)?;
        if !matches!(self.ws_level, 1..=3) {
            return Err(DaemonConfigError::new("ws_level must be one of 1, 2, or 3"));
        }
        require_duration("clob_timeout_ms", self.clob_timeout)?;
        require_nonzero("recording_rotation_bytes", self.recording_rotation_bytes)?;
        require_nonzero(
            "recording_queue_capacity",
            usize_u64(self.recording_queue_capacity),
        )?;
        require_duration("discovery_interval_secs", self.discovery_interval)?;
        require_backoff(
            "discovery",
            self.discovery_backoff_initial,
            self.discovery_backoff_max,
        )?;
        require_backoff("ws", self.ws_backoff_initial, self.ws_backoff_max)?;
        require_nonzero(
            "resync_max_concurrency",
            usize_u64(self.resync_max_concurrency),
        )?;
        require_nonzero("resync_max_attempts", u64::from(self.resync_max_attempts))?;
        require_backoff(
            "resync",
            self.resync_initial_backoff,
            self.resync_max_backoff,
        )?;
        if self.resync_snapshot_rollback_retry_floor < MIN_SNAPSHOT_ROLLBACK_RETRY_FLOOR {
            return Err(DaemonConfigError::new(
                "resync snapshot rollback retry floor must be at least 500ms",
            ));
        }
        require_nonzero("resync_rate_requests", u64::from(self.resync_rate_requests))?;
        require_duration("resync_rate_period_ms", self.resync_rate_period)?;
        if self.resync_rate_period / self.resync_rate_requests == Duration::ZERO {
            return Err(DaemonConfigError::new(
                "resync rate-limit spacing must be at least one nanosecond",
            ));
        }
        require_duration("rest_audit_interval_ms", self.rest_audit_interval)?;
        require_duration(
            "rest_audit_confirmation_ms",
            self.rest_audit_confirmation_interval,
        )?;
        require_nonzero(
            "redis_channel_capacity",
            usize_u64(self.redis_channel_capacity),
        )?;
        if self.redis_snapshot_ttl.as_secs() == 0
            || self.redis_retired_evidence_ttl.as_secs() == 0
            || self.redis_health_ttl.as_secs() == 0
            || (!self.redis_top_ttl.is_zero() && self.redis_top_ttl.as_secs() == 0)
        {
            return Err(DaemonConfigError::new(
                "non-zero redis top TTL and redis snapshot/retired-evidence/health TTLs must be at least one second",
            ));
        }
        if !self.redis_top_ttl.is_zero() && self.redis_top_ttl <= self.redis_republish_interval {
            return Err(DaemonConfigError::new(
                "redis_top_ttl_secs must be 0 or strictly greater than redis_republish_secs",
            ));
        }
        require_duration("redis_heartbeat_secs", self.redis_heartbeat_interval)?;
        require_duration("redis_timeout_ms", self.redis_operation_timeout)?;
        require_backoff("redis", self.redis_initial_backoff, self.redis_max_backoff)?;
        require_nonzero(
            "metrics_latency_window_capacity",
            usize_u64(self.metrics_latency_window_capacity),
        )?;
        require_duration(
            "metrics_summary_interval_secs",
            self.metrics_summary_interval,
        )?;
        require_nonzero(
            "health_discovery_failures",
            u64::from(self.health_discovery_failures),
        )?;
        require_nonzero("health_ws_failures", u64::from(self.health_ws_failures))?;
        require_duration("health_dirty_after_secs", self.health_dirty_after)?;
        require_duration("health_report_interval_secs", self.health_report_interval)?;
        validate_url("gamma_endpoint", &self.gamma_endpoint, &["http", "https"])?;
        validate_url("ws_endpoint", &self.ws_endpoint, &["ws", "wss"])?;
        validate_url("clob_endpoint", &self.clob_endpoint, &["http", "https"])?;
        if let Some(redis_url) = &self.redis_url {
            crate::redis::RedisMaterializedViewClient::from_url(redis_url)
                .map_err(|error| DaemonConfigError::new(format!("invalid redis_url: {error}")))?;
        }
        Ok(())
    }

    #[cfg(test)]
    fn from_layers(
        file: Option<&str>,
        environment: &[(&str, &str)],
    ) -> Result<Self, DaemonConfigError> {
        let mut config = Self::default();
        if let Some(file) = file {
            for (field, value) in parse_flat_toml(file)? {
                config.apply(&field, &value)?;
            }
        }
        for (field, value) in environment {
            config.apply(field, value)?;
        }
        config.validate()?;
        Ok(config)
    }
}

fn parse_flat_toml(input: &str) -> Result<BTreeMap<String, String>, DaemonConfigError> {
    let mut values = BTreeMap::new();
    for (index, raw_line) in input.lines().enumerate() {
        let line_number = index.saturating_add(1);
        let line = strip_toml_comment(raw_line).map_err(|message| {
            DaemonConfigError::new(format!("TOML line {line_number}: {message}"))
        })?;
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        if line.starts_with('[') {
            return Err(DaemonConfigError::new(format!(
                "TOML line {line_number}: only flat top-level fields are supported"
            )));
        }
        let Some((raw_key, raw_value)) = line.split_once('=') else {
            return Err(DaemonConfigError::new(format!(
                "TOML line {line_number}: expected key = value"
            )));
        };
        let key = raw_key.trim();
        if key.is_empty()
            || !key
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
        {
            return Err(DaemonConfigError::new(format!(
                "TOML line {line_number}: invalid bare key {key:?}"
            )));
        }
        let value = parse_toml_scalar(raw_value.trim()).map_err(|message| {
            DaemonConfigError::new(format!("TOML line {line_number}: {message}"))
        })?;
        if values.insert(key.to_owned(), value).is_some() {
            return Err(DaemonConfigError::new(format!(
                "TOML line {line_number}: duplicate field {key:?}"
            )));
        }
    }
    Ok(values)
}

fn strip_toml_comment(line: &str) -> Result<&str, &'static str> {
    let mut quote = None;
    let mut escaped = false;
    for (index, character) in line.char_indices() {
        match quote {
            Some('"') if escaped => escaped = false,
            Some('"') if character == '\\' => escaped = true,
            Some(active) if character == active => quote = None,
            Some(_) => {}
            None if matches!(character, '"' | '\'') => quote = Some(character),
            None if character == '#' => return Ok(&line[..index]),
            None => {}
        }
    }
    if quote.is_some() {
        Err("unterminated quoted string")
    } else {
        Ok(line)
    }
}

fn parse_toml_scalar(value: &str) -> Result<String, &'static str> {
    if value.is_empty() {
        return Err("value is empty");
    }
    if value.starts_with('"') {
        if !value.ends_with('"') {
            return Err("unterminated basic string");
        }
        return serde_json::from_str::<String>(value).map_err(|_| "invalid basic string escape");
    }
    if value.starts_with('\'') {
        if !value.ends_with('\'') || value.len() < 2 {
            return Err("unterminated literal string");
        }
        return Ok(value[1..value.len().saturating_sub(1)].to_owned());
    }
    if value.contains(['"', '\'']) {
        return Err("unexpected quote in bare scalar");
    }
    Ok(value.to_owned())
}

fn parse_source(field: &str, value: &str) -> Result<MarketSource, DaemonConfigError> {
    match value.trim() {
        "crypto-hourly" => Ok(MarketSource::CryptoHourly),
        "daily-temperature" => Ok(MarketSource::DailyTemperature),
        _ => Err(invalid_value(
            field,
            value,
            "expected crypto-hourly or daily-temperature",
        )),
    }
}

fn parse_crypto_symbols(field: &str, value: &str) -> Result<Vec<CryptoSymbol>, DaemonConfigError> {
    let value = parse_string(field, value)?;
    let mut symbols = Vec::new();
    for token in value.split(',') {
        let token = token.trim();
        if token.is_empty() {
            continue;
        }
        let symbol = CryptoSymbol::parse(token).ok_or_else(|| {
            DaemonConfigError::new(format!(
                "invalid {field}: unknown symbol {token:?}; expected bitcoin, ethereum, solana, or xrp"
            ))
        })?;
        if !symbols.contains(&symbol) {
            symbols.push(symbol);
        }
    }
    if symbols.is_empty() {
        return Err(DaemonConfigError::new(format!(
            "invalid {field}: at least one crypto symbol is required"
        )));
    }
    Ok(symbols)
}

fn parse_log_format(field: &str, value: &str) -> Result<LogFormat, DaemonConfigError> {
    match value.trim().to_ascii_lowercase().as_str() {
        "compact" => Ok(LogFormat::Compact),
        "json" => Ok(LogFormat::Json),
        _ => Err(invalid_value(field, value, "expected compact or json")),
    }
}

fn parse_bool(field: &str, value: &str) -> Result<bool, DaemonConfigError> {
    match value.trim().to_ascii_lowercase().as_str() {
        "true" | "1" | "yes" | "on" => Ok(true),
        "false" | "0" | "no" | "off" => Ok(false),
        _ => Err(invalid_value(field, value, "expected a boolean")),
    }
}

fn parse_string(field: &str, value: &str) -> Result<String, DaemonConfigError> {
    let value = value.trim();
    if value.is_empty() {
        Err(invalid_value(field, value, "must not be empty"))
    } else {
        Ok(value.to_owned())
    }
}

fn parse_number<T>(field: &str, value: &str) -> Result<T, DaemonConfigError>
where
    T: std::str::FromStr,
{
    value
        .trim()
        .replace('_', "")
        .parse()
        .map_err(|_| invalid_value(field, value, "expected an unsigned integer"))
}

fn parse_millis(field: &str, value: &str) -> Result<Duration, DaemonConfigError> {
    parse_number(field, value).map(Duration::from_millis)
}

fn parse_seconds(field: &str, value: &str) -> Result<Duration, DaemonConfigError> {
    parse_number(field, value).map(Duration::from_secs)
}

fn parse_optional_micros(field: &str, value: &str) -> Result<Option<Duration>, DaemonConfigError> {
    let value = value.trim();
    if value.is_empty() || value.eq_ignore_ascii_case("none") {
        return Ok(None);
    }
    parse_number(field, value).map(|micros| Some(Duration::from_micros(micros)))
}

fn invalid_value(field: &str, value: &str, reason: &str) -> DaemonConfigError {
    DaemonConfigError::new(format!("invalid {field} value {value:?}: {reason}"))
}

fn require_nonzero(field: &str, value: u64) -> Result<(), DaemonConfigError> {
    if value == 0 {
        Err(DaemonConfigError::new(format!(
            "{field} must be greater than zero"
        )))
    } else {
        Ok(())
    }
}

fn require_duration(field: &str, value: Duration) -> Result<(), DaemonConfigError> {
    if value.is_zero() {
        Err(DaemonConfigError::new(format!(
            "{field} must be greater than zero"
        )))
    } else {
        Ok(())
    }
}

fn require_backoff(
    label: &str,
    initial: Duration,
    maximum: Duration,
) -> Result<(), DaemonConfigError> {
    require_duration(&format!("{label}_backoff_initial"), initial)?;
    if maximum < initial {
        return Err(DaemonConfigError::new(format!(
            "{label} backoff maximum must be at least its initial delay"
        )));
    }
    Ok(())
}

fn require_nonempty_path(field: &str, path: &Path) -> Result<(), DaemonConfigError> {
    if path.as_os_str().is_empty() {
        Err(DaemonConfigError::new(format!("{field} must not be empty")))
    } else {
        Ok(())
    }
}

fn validate_url(
    field: &str,
    value: &str,
    allowed_schemes: &[&str],
) -> Result<(), DaemonConfigError> {
    let parsed = reqwest::Url::parse(value)
        .map_err(|error| DaemonConfigError::new(format!("invalid {field}: {error}")))?;
    if !allowed_schemes.contains(&parsed.scheme()) {
        return Err(DaemonConfigError::new(format!(
            "invalid {field}: scheme must be one of {}",
            allowed_schemes.join(", ")
        )));
    }
    if parsed.host_str().is_none() {
        return Err(DaemonConfigError::new(format!(
            "invalid {field}: URL must include a host"
        )));
    }
    Ok(())
}

fn redact_endpoint(value: &str) -> String {
    let Ok(mut parsed) = reqwest::Url::parse(value) else {
        return "<invalid>".to_owned();
    };
    let _ = parsed.set_username("");
    let _ = parsed.set_password(None);
    parsed.set_query(None);
    parsed.set_fragment(None);
    parsed.to_string()
}

fn log_format_name(format: LogFormat) -> &'static str {
    match format {
        LogFormat::Compact => "compact",
        LogFormat::Json => "json",
    }
}

fn duration_ms(duration: Duration) -> u64 {
    duration.as_millis().try_into().unwrap_or(u64::MAX)
}

fn optional_duration_us(duration: Option<Duration>) -> Option<u64> {
    duration.map(|value| value.as_micros().try_into().unwrap_or(u64::MAX))
}

fn usize_u64(value: usize) -> u64 {
    value.try_into().unwrap_or(u64::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn environment_layer_overrides_flat_toml() {
        let config = DaemonConfig::from_layers(
            Some(
                r#"
                source = "daily-temperature"
                discovery_interval_secs = 120
                redis_url = "redis://file-secret@localhost/"
                log_format = "json" # inline comment
                "#,
            ),
            &[
                ("source", "crypto-hourly"),
                ("discovery_interval_secs", "15"),
                ("redis_url", ""),
            ],
        )
        .expect("valid layered config");

        assert_eq!(config.source, MarketSource::CryptoHourly);
        assert_eq!(config.discovery_interval, Duration::from_secs(15));
        assert_eq!(config.redis_url, None);
        assert_eq!(config.log_format, LogFormat::Json);
    }

    #[test]
    fn crypto_symbols_default_filter_and_reject_invalid_values() {
        let defaults = DaemonConfig::from_layers(None, &[]).expect("valid defaults");
        assert_eq!(defaults.crypto_symbols, CryptoSymbol::ALL);

        let filtered = DaemonConfig::from_layers(
            Some(r#"crypto_symbols = "bitcoin, ethereum""#),
            &[("crypto_symbols", "btc,eth,btc")],
        )
        .expect("valid filtered symbols");
        assert_eq!(
            filtered.crypto_symbols,
            vec![CryptoSymbol::Bitcoin, CryptoSymbol::Ethereum]
        );

        for invalid in ["", ",,", "bitcoin,dogecoin"] {
            let error = DaemonConfig::from_layers(None, &[("crypto_symbols", invalid)])
                .expect_err("invalid crypto symbol selection must fail");
            assert!(error.to_string().contains("crypto_symbols"));
        }
    }

    #[test]
    fn discovery_end_window_defaults_by_source_and_accepts_common_override() {
        let crypto = DaemonConfig::from_layers(None, &[]).expect("valid crypto defaults");
        assert_eq!(
            crypto.effective_discovery_end_window(),
            Duration::from_secs(6 * 60 * 60)
        );

        let temperature = DaemonConfig::from_layers(Some(r#"source = "daily-temperature""#), &[])
            .expect("valid temperature defaults");
        assert_eq!(
            temperature.effective_discovery_end_window(),
            Duration::from_secs(72 * 60 * 60)
        );

        let overridden = DaemonConfig::from_layers(
            Some(
                r#"
                source = "daily-temperature"
                discovery_end_window_secs = 86_400
                "#,
            ),
            &[("discovery_end_window_secs", "12345")],
        )
        .expect("valid common override");
        assert_eq!(
            overridden.effective_discovery_end_window(),
            Duration::from_secs(12_345)
        );
    }

    #[test]
    fn parser_preserves_hash_inside_quoted_string() {
        let values =
            parse_flat_toml("recording_dir = '/tmp/recordings#blue' # comment").expect("parse");
        assert_eq!(
            values.get("recording_dir").map(String::as_str),
            Some("/tmp/recordings#blue")
        );
    }

    #[test]
    fn unknown_toml_field_is_rejected() {
        let error = DaemonConfig::from_layers(Some("typo_field = 1"), &[])
            .expect_err("unknown field must fail");
        assert!(error.to_string().contains("unknown daemon config field"));
    }

    #[test]
    fn invalid_backoff_relationship_is_rejected() {
        let error = DaemonConfig::from_layers(
            Some(
                r#"
                ws_backoff_initial_ms = 2000
                ws_backoff_max_ms = 1000
                "#,
            ),
            &[],
        )
        .expect_err("invalid cap must fail");
        assert!(error
            .to_string()
            .contains("ws backoff maximum must be at least"));
    }

    #[test]
    fn snapshot_rollback_retry_floor_is_configurable_and_bounded() {
        let config =
            DaemonConfig::from_layers(Some("resync_snapshot_rollback_retry_floor_ms = 750"), &[])
                .expect("valid rollback retry floor");
        assert_eq!(
            config.resync_worker_config().snapshot_rollback_retry_floor,
            Duration::from_millis(750)
        );

        let error =
            DaemonConfig::from_layers(Some("resync_snapshot_rollback_retry_floor_ms = 499"), &[])
                .expect_err("rollback retry floor below 500ms must fail");
        assert!(error
            .to_string()
            .contains("snapshot rollback retry floor must be at least 500ms"));
    }

    #[test]
    fn ws_deadlines_default_override_and_reject_zero() {
        let defaults = DaemonConfig::from_layers(None, &[]).unwrap();
        let ws = defaults.market_ws_config();
        assert_eq!(ws.inbound_timeout, Duration::from_secs(30));
        assert_eq!(ws.operation_timeout, Duration::from_secs(15));
        assert_eq!(ws.close_timeout, Duration::from_secs(1));

        let config = DaemonConfig::from_layers(
            Some("ws_inbound_timeout_ms = 45000\nws_operation_timeout_ms = 9000\nws_close_timeout_ms = 800"),
            &[("ws_operation_timeout_ms", "12000")],
        )
        .unwrap();
        let ws = config.market_ws_config();
        assert_eq!(ws.inbound_timeout, Duration::from_secs(45));
        assert_eq!(ws.operation_timeout, Duration::from_secs(12));
        assert_eq!(ws.close_timeout, Duration::from_millis(800));
        let json = config.redacted_json();
        for (field, variable, expected) in [
            (
                "ws_inbound_timeout_ms",
                "PM_MD_WS_INBOUND_TIMEOUT_MS",
                45000,
            ),
            (
                "ws_operation_timeout_ms",
                "PM_MD_WS_OPERATION_TIMEOUT_MS",
                12000,
            ),
            ("ws_close_timeout_ms", "PM_MD_WS_CLOSE_TIMEOUT_MS", 800),
        ] {
            assert!(FIELD_ENV.contains(&(field, variable)));
            assert_eq!(json[field], expected);
            assert!(DaemonConfig::from_layers(None, &[(field, "0")]).is_err());
        }
    }

    #[test]
    fn batch_finalize_quiet_period_defaults_configures_and_rejects_zero() {
        let defaults = DaemonConfig::from_layers(None, &[]).expect("valid defaults");
        assert_eq!(defaults.batch_finalize_after, Duration::from_millis(50));
        assert_eq!(
            defaults.market_ws_config().batch_finalize_after,
            Duration::from_millis(50)
        );

        let configured = DaemonConfig::from_layers(Some("batch_finalize_after_ms = 75"), &[])
            .expect("valid batch quiet period");
        assert_eq!(configured.batch_finalize_after, Duration::from_millis(75));
        assert_eq!(
            configured.redacted_json()["batch_finalize_after_ms"],
            json!(75)
        );

        let error = DaemonConfig::from_layers(Some("batch_finalize_after_ms = 0"), &[])
            .expect_err("zero quiet period must fail");
        assert!(error
            .to_string()
            .contains("batch_finalize_after_ms must be greater than zero"));
    }

    #[test]
    fn rest_audit_timing_defaults_configures_and_rejects_zero() {
        let defaults = DaemonConfig::from_layers(None, &[]).expect("valid defaults");
        assert_eq!(defaults.rest_audit_interval, Duration::from_secs(1));
        assert_eq!(
            defaults.rest_audit_confirmation_interval,
            Duration::from_secs(5)
        );
        assert_eq!(
            defaults.rest_audit_config(),
            RestAuditConfig {
                interval: Duration::from_secs(1),
                confirmation_interval: Duration::from_secs(5),
            }
        );

        let configured = DaemonConfig::from_layers(
            Some(
                r#"
                rest_audit_interval_ms = 1250
                rest_audit_confirmation_ms = 7500
                "#,
            ),
            &[("rest_audit_interval_ms", "1500")],
        )
        .expect("valid REST audit timing");
        assert_eq!(configured.rest_audit_interval, Duration::from_millis(1500));
        assert_eq!(
            configured.rest_audit_confirmation_interval,
            Duration::from_millis(7500)
        );
        assert_eq!(configured.redacted_json()["rest_audit_interval_ms"], 1500);
        assert_eq!(
            configured.redacted_json()["rest_audit_confirmation_ms"],
            7500
        );

        for field in ["rest_audit_interval_ms", "rest_audit_confirmation_ms"] {
            let input = format!("{field} = 0");
            let error = DaemonConfig::from_layers(Some(&input), &[])
                .expect_err("zero REST audit timing must fail");
            assert!(error
                .to_string()
                .contains(&format!("{field} must be greater than zero")));
        }
    }

    #[test]
    fn effective_config_redacts_redis_credentials() {
        let config = DaemonConfig::from_layers(
            Some(r#"redis_url = "redis://user:secret@localhost/0""#),
            &[],
        )
        .expect("valid Redis URL");
        let rendered = config.redacted_json().to_string();
        assert!(!rendered.contains("secret"));
        assert!(rendered.contains("<redacted>"));
    }

    #[test]
    fn redis_republish_interval_defaults_configures_and_disables() {
        let defaults = DaemonConfig::from_layers(None, &[]).expect("valid defaults");
        assert_eq!(defaults.redis_republish_interval, Duration::from_secs(60));
        assert_eq!(
            defaults.redis_publisher_config().republish_interval,
            Duration::from_secs(60)
        );

        let configured = DaemonConfig::from_layers(
            Some("redis_republish_secs = 15"),
            &[("redis_republish_secs", "0")],
        )
        .expect("zero must disable periodic republishing");
        assert_eq!(configured.redis_republish_interval, Duration::ZERO);
        assert_eq!(
            configured.redis_publisher_config().republish_interval,
            Duration::ZERO
        );
        assert_eq!(configured.redacted_json()["redis_republish_secs"], 0);
    }

    #[test]
    fn redis_top_ttl_defaults_configures_disables_and_rejects_unsafe_values() {
        let defaults = DaemonConfig::from_layers(None, &[]).expect("valid defaults");
        assert_eq!(defaults.redis_top_ttl, Duration::from_secs(180));
        assert_eq!(
            defaults.redis_publisher_config().top_ttl,
            Duration::from_secs(180)
        );
        assert_eq!(defaults.redacted_json()["redis_top_ttl_secs"], 180);

        let configured = DaemonConfig::from_layers(
            Some("redis_top_ttl_secs = 240"),
            &[("redis_top_ttl_secs", "0")],
        )
        .expect("zero must disable the top TTL");
        assert_eq!(configured.redis_top_ttl, Duration::ZERO);
        assert_eq!(configured.redis_publisher_config().top_ttl, Duration::ZERO);
        assert_eq!(configured.redacted_json()["redis_top_ttl_secs"], 0);

        for top_ttl_secs in [59, 60] {
            let input = format!("redis_top_ttl_secs = {top_ttl_secs}");
            let error = DaemonConfig::from_layers(Some(&input), &[])
                .expect_err("top TTL must exceed the 60-second republish interval");
            assert!(error
                .to_string()
                .contains("strictly greater than redis_republish_secs"));
        }
    }
}
