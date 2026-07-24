//! Thin asynchronous HTTP client for Gamma event discovery.

use std::collections::BTreeSet;
use std::time::Duration;

use thiserror::Error;

use crate::discovery::{
    discover_markets, parse_gamma_page, DiscoveredMarket, GammaEvent, MarketSource,
};

/// Default public Gamma API origin.
pub const DEFAULT_GAMMA_BASE_URL: &str = "https://gamma-api.polymarket.com";
const EVENTS_KEYSET_PATH: &str = "/events/keyset";

/// HTTP and pagination settings for [`GammaClient`].
#[derive(Clone, Debug)]
pub struct GammaClientConfig {
    /// Gamma API origin.
    pub base_url: String,
    /// User-Agent attached to requests.
    pub user_agent: String,
    /// Maximum event count requested per page.
    pub page_limit: u16,
    /// Safety cap for pages fetched per source.
    pub max_pages: usize,
    /// Per-request timeout.
    pub request_timeout: Duration,
}

impl Default for GammaClientConfig {
    fn default() -> Self {
        Self {
            base_url: DEFAULT_GAMMA_BASE_URL.to_owned(),
            user_agent: "pm-marketdata/0.1".to_owned(),
            page_limit: 500,
            max_pages: 20,
            request_timeout: Duration::from_secs(20),
        }
    }
}

/// Errors produced by Gamma configuration, HTTP, parsing, or pagination.
#[derive(Debug, Error)]
pub enum GammaError {
    /// Client configuration cannot produce a bounded request sequence.
    #[error("invalid Gamma client configuration: {0}")]
    InvalidConfig(&'static str),
    /// Reqwest failed to build or complete a request.
    #[error("Gamma HTTP request failed: {0}")]
    Http(#[from] reqwest::Error),
    /// A successful HTTP response did not match a supported Gamma JSON shape.
    #[error("Gamma response JSON is invalid: {0}")]
    Json(#[from] serde_json::Error),
    /// A server repeated a cursor, which would otherwise create an endless loop.
    #[error("Gamma repeated pagination cursor {cursor:?} for {market_source}")]
    RepeatedCursor {
        /// Source being paged.
        market_source: MarketSource,
        /// Repeated cursor.
        cursor: String,
    },
    /// More pages remained after the configured safety cap.
    #[error("Gamma pagination for {market_source} exceeded the {max_pages}-page limit")]
    PageLimitExceeded {
        /// Source being paged.
        market_source: MarketSource,
        /// Configured page cap.
        max_pages: usize,
    },
}

/// Reqwest-backed Gamma client.
#[derive(Clone, Debug)]
pub struct GammaClient {
    http: reqwest::Client,
    base_url: String,
    page_limit: u16,
    max_pages: usize,
    source: Option<MarketSource>,
}

impl GammaClient {
    /// Builds a client without making a network request.
    pub fn new(config: GammaClientConfig) -> Result<Self, GammaError> {
        let base_url = config.base_url.trim().trim_end_matches('/').to_owned();
        if base_url.is_empty() {
            return Err(GammaError::InvalidConfig("base_url must not be empty"));
        }
        if config.page_limit == 0 {
            return Err(GammaError::InvalidConfig(
                "page_limit must be greater than zero",
            ));
        }
        if config.max_pages == 0 {
            return Err(GammaError::InvalidConfig(
                "max_pages must be greater than zero",
            ));
        }

        let http = reqwest::Client::builder()
            .user_agent(config.user_agent)
            .timeout(config.request_timeout)
            .build()?;
        Ok(Self {
            http,
            base_url,
            page_limit: config.page_limit,
            max_pages: config.max_pages,
            source: None,
        })
    }

    /// Builds a client restricted to one daemon source without making a network request.
    ///
    /// [`Self::new`] retains the original two-source behavior for existing library callers.
    pub fn new_for_source(
        config: GammaClientConfig,
        source: MarketSource,
    ) -> Result<Self, GammaError> {
        let mut client = Self::new(config)?;
        client.source = Some(source);
        Ok(client)
    }

    /// Fetches one raw keyset page. Parsing deliberately remains in the pure discovery layer.
    pub async fn fetch_page(
        &self,
        source: MarketSource,
        after_cursor: Option<&str>,
    ) -> Result<String, GammaError> {
        let mut query = vec![
            ("active", "true".to_owned()),
            ("closed", "false".to_owned()),
            ("tag_slug", source.tag_slug().to_owned()),
            ("limit", self.page_limit.to_string()),
        ];
        if let Some(cursor) = after_cursor {
            query.push(("after_cursor", cursor.to_owned()));
        }

        let response = self
            .http
            .get(format!("{}{EVENTS_KEYSET_PATH}", self.base_url))
            .query(&query)
            .send()
            .await?
            .error_for_status()?;
        Ok(response.text().await?)
    }

    /// Retrieves all bounded event pages for one source.
    pub async fn fetch_source_events(
        &self,
        source: MarketSource,
    ) -> Result<Vec<GammaEvent>, GammaError> {
        let mut events = Vec::new();
        let mut cursor = None;
        let mut seen_cursors = BTreeSet::new();

        for _ in 0..self.max_pages {
            let body = self.fetch_page(source, cursor.as_deref()).await?;
            let page = parse_gamma_page(&body)?;
            let (page_events, next_cursor) = page.into_parts();
            events.extend(page_events);

            let Some(next_cursor) = next_cursor else {
                return Ok(events);
            };
            if !seen_cursors.insert(next_cursor.clone()) {
                return Err(GammaError::RepeatedCursor {
                    market_source: source,
                    cursor: next_cursor,
                });
            }
            cursor = Some(next_cursor);
        }

        Err(GammaError::PageLimitExceeded {
            market_source: source,
            max_pages: self.max_pages,
        })
    }

    /// Fetches the selected daemon source, or both tags concurrently for the legacy constructor,
    /// then applies the pure selection rules.
    pub async fn discover_all(&self) -> Result<Vec<DiscoveredMarket>, GammaError> {
        if let Some(source) = self.source {
            let events = self.fetch_source_events(source).await?;
            return Ok(discover_markets(&events));
        }
        let (mut crypto, temperature) = tokio::try_join!(
            self.fetch_source_events(MarketSource::CryptoHourly),
            self.fetch_source_events(MarketSource::DailyTemperature)
        )?;
        crypto.extend(temperature);
        Ok(discover_markets(&crypto))
    }
}
