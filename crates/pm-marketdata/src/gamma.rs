//! Thin asynchronous HTTP client for Gamma event discovery.

use std::collections::BTreeSet;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use thiserror::Error;

use crate::discovery::{
    discover_markets, parse_gamma_page, DiscoveredMarket, GammaEvent, MarketSource,
};

/// Default public Gamma API origin.
pub const DEFAULT_GAMMA_BASE_URL: &str = "https://gamma-api.polymarket.com";
const EVENTS_KEYSET_PATH: &str = "/events/keyset";
const CRYPTO_HOURLY_END_WINDOW: Duration = Duration::from_secs(6 * 60 * 60);
const DAILY_TEMPERATURE_END_WINDOW: Duration = Duration::from_secs(72 * 60 * 60);

pub(crate) const fn default_end_window(source: MarketSource) -> Duration {
    match source {
        MarketSource::CryptoHourly => CRYPTO_HOURLY_END_WINDOW,
        MarketSource::DailyTemperature => DAILY_TEMPERATURE_END_WINDOW,
    }
}

/// HTTP and pagination settings for [`GammaClient`].
#[derive(Clone, Debug)]
pub struct GammaClientConfig {
    /// Gamma API origin.
    pub base_url: String,
    /// User-Agent attached to requests.
    pub user_agent: String,
    /// Maximum event count requested per page; Gamma may return fewer.
    pub page_limit: u16,
    /// Safety cap for pages fetched per source; Gamma decides the actual page size.
    pub max_pages: usize,
    /// End-time window override; `None` uses the source-specific 6h/72h default.
    pub end_window: Option<Duration>,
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
            end_window: None,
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
    #[error(
        "Gamma pagination for {market_source} exceeded the {max_pages}-page limit after seeing \
         {events_seen} events; adjust discovery_end_window_secs or increase gamma_max_pages"
    )]
    PageLimitExceeded {
        /// Source being paged.
        market_source: MarketSource,
        /// Configured page-count cap; the server controls each page's actual size.
        max_pages: usize,
        /// Actual number of events returned before the cap was reached.
        events_seen: usize,
    },
}

/// Reqwest-backed Gamma client.
#[derive(Clone, Debug)]
pub struct GammaClient {
    http: reqwest::Client,
    base_url: String,
    page_limit: u16,
    max_pages: usize,
    end_window: Option<Duration>,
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
        if config.end_window.is_some_and(|window| window.is_zero()) {
            return Err(GammaError::InvalidConfig(
                "end_window must be greater than zero",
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
            end_window: config.end_window,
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
        self.fetch_page_at(source, after_cursor, SystemTime::now())
            .await
    }

    async fn fetch_page_at(
        &self,
        source: MarketSource,
        after_cursor: Option<&str>,
        now: SystemTime,
    ) -> Result<String, GammaError> {
        let response = self
            .page_request(source, after_cursor, now)?
            .send()
            .await?
            .error_for_status()?;
        Ok(response.text().await?)
    }

    fn page_request(
        &self,
        source: MarketSource,
        after_cursor: Option<&str>,
        now: SystemTime,
    ) -> Result<reqwest::RequestBuilder, GammaError> {
        let end_window = self
            .end_window
            .unwrap_or_else(|| default_end_window(source));
        let end_date_max = now
            .checked_add(end_window)
            .ok_or(GammaError::InvalidConfig(
                "end_window exceeds the supported time range",
            ))?;
        let mut query = vec![
            ("active", "true".to_owned()),
            ("closed", "false".to_owned()),
            ("tag_slug", source.tag_slug().to_owned()),
            ("limit", self.page_limit.to_string()),
            ("end_date_min", format_rfc3339(now)),
            ("end_date_max", format_rfc3339(end_date_max)),
        ];
        if let Some(cursor) = after_cursor {
            query.push(("after_cursor", cursor.to_owned()));
        }

        Ok(self
            .http
            .get(format!("{}{EVENTS_KEYSET_PATH}", self.base_url))
            .query(&query))
    }

    /// Retrieves all bounded event pages for one source.
    pub async fn fetch_source_events(
        &self,
        source: MarketSource,
    ) -> Result<Vec<GammaEvent>, GammaError> {
        let mut events = Vec::new();
        let mut cursor = None;
        let mut seen_cursors = BTreeSet::new();
        let window_start = SystemTime::now();

        for _ in 0..self.max_pages {
            let body = self
                .fetch_page_at(source, cursor.as_deref(), window_start)
                .await?;
            if append_page(&body, source, &mut events, &mut cursor, &mut seen_cursors)? {
                return Ok(events);
            }
        }

        Err(GammaError::PageLimitExceeded {
            market_source: source,
            max_pages: self.max_pages,
            events_seen: events.len(),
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

fn append_page(
    body: &str,
    source: MarketSource,
    events: &mut Vec<GammaEvent>,
    cursor: &mut Option<String>,
    seen_cursors: &mut BTreeSet<String>,
) -> Result<bool, GammaError> {
    let page = parse_gamma_page(body)?;
    let (page_events, next_cursor) = page.into_parts();
    events.extend(page_events);

    let Some(next_cursor) = next_cursor else {
        return Ok(true);
    };
    if !seen_cursors.insert(next_cursor.clone()) {
        return Err(GammaError::RepeatedCursor {
            market_source: source,
            cursor: next_cursor,
        });
    }
    *cursor = Some(next_cursor);
    Ok(false)
}

fn format_rfc3339(time: SystemTime) -> String {
    let unix_seconds = time
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    let days = (unix_seconds / 86_400) as i64;
    let seconds = unix_seconds % 86_400;

    // Gregorian civil date conversion from days since 1970-01-01.
    let zero_day = days + 719_468;
    let era = zero_day.div_euclid(146_097);
    let day_of_era = zero_day - era * 146_097;
    let year_of_era =
        (day_of_era - day_of_era / 1_460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let mut year = year_of_era + era * 400;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let month_index = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * month_index + 2) / 5 + 1;
    let month = month_index + if month_index < 10 { 3 } else { -9 };
    if month <= 2 {
        year += 1;
    }

    let hour = seconds / 3_600;
    let minute = seconds % 3_600 / 60;
    let second = seconds % 60;
    format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}Z")
}

#[cfg(test)]
mod tests {
    use super::*;

    const CRYPTO_HOURLY_PAGE_1: &str = include_str!("../tests/fixtures/crypto-hourly.json");
    const CRYPTO_HOURLY_PAGE_2: &str = include_str!("../tests/fixtures/crypto-hourly-page-2.json");

    #[test]
    fn page_request_includes_source_end_window() {
        let client = GammaClient::new(GammaClientConfig {
            base_url: "http://localhost".to_owned(),
            end_window: Some(Duration::from_secs(6 * 60 * 60)),
            ..GammaClientConfig::default()
        })
        .expect("valid client");

        let request = client
            .page_request(MarketSource::CryptoHourly, Some("page-two"), UNIX_EPOCH)
            .expect("valid time window")
            .build()
            .expect("valid request");
        let query = request
            .url()
            .query_pairs()
            .into_owned()
            .collect::<std::collections::BTreeMap<_, _>>();

        assert_eq!(
            query.get("end_date_min").map(String::as_str),
            Some("1970-01-01T00:00:00Z")
        );
        assert_eq!(
            query.get("end_date_max").map(String::as_str),
            Some("1970-01-01T06:00:00Z")
        );
        assert_eq!(
            query.get("after_cursor").map(String::as_str),
            Some("page-two")
        );
    }

    #[test]
    fn source_defaults_use_six_and_seventy_two_hour_windows() {
        assert_eq!(
            default_end_window(MarketSource::CryptoHourly),
            Duration::from_secs(6 * 60 * 60)
        );
        assert_eq!(
            default_end_window(MarketSource::DailyTemperature),
            Duration::from_secs(72 * 60 * 60)
        );
    }

    #[test]
    fn short_page_with_cursor_advances_using_actual_response() {
        let mut events = Vec::new();
        let mut cursor = None;
        let mut seen_cursors = BTreeSet::new();

        let exhausted = append_page(
            CRYPTO_HOURLY_PAGE_1,
            MarketSource::CryptoHourly,
            &mut events,
            &mut cursor,
            &mut seen_cursors,
        )
        .expect("first fixture page");
        assert!(!exhausted);
        assert_eq!(events.len(), 1);
        assert_eq!(cursor.as_deref(), Some("next-page"));

        let exhausted = append_page(
            CRYPTO_HOURLY_PAGE_2,
            MarketSource::CryptoHourly,
            &mut events,
            &mut cursor,
            &mut seen_cursors,
        )
        .expect("second fixture page");
        assert!(exhausted);
        assert_eq!(events.len(), 2);
    }

    #[test]
    fn page_limit_error_reports_actual_events_seen() {
        let error = GammaError::PageLimitExceeded {
            market_source: MarketSource::CryptoHourly,
            max_pages: 1,
            events_seen: 1,
        };

        assert!(error.to_string().contains("after seeing 1 events"));
        assert!(error.to_string().contains("discovery_end_window_secs"));
        assert!(error.to_string().contains("gamma_max_pages"));
    }
}
