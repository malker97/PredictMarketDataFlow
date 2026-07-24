//! Periodic market discovery orchestration.

use std::time::{Duration, SystemTime};

use thiserror::Error;
use tokio::sync::mpsc;
use tokio::time::sleep;

use crate::discovery::{
    BackoffPolicy, CryptoSymbol, DiscoveryHealth, MarketSource, SubscriptionDiff, SubscriptionSet,
};
use crate::gamma::{GammaClient, GammaError};
use crate::metrics::{Counter, MetricsHandle, MetricsRegistry};

/// Update emitted after each discovery attempt.
#[derive(Clone, Debug)]
pub enum DiscoveryUpdate {
    /// A successful refresh, including an empty diff when nothing changed.
    Refreshed {
        /// Added, removed, and changed subscriptions.
        diff: SubscriptionDiff,
        /// Reset health snapshot.
        health: DiscoveryHealth,
    },
    /// A failed refresh. The previous subscription set remains intact.
    Failed {
        /// Degraded health snapshot including the retry delay.
        health: DiscoveryHealth,
    },
}

/// Terminal errors from [`DiscoveryRunner::run`].
#[derive(Clone, Copy, Debug, Error, PartialEq, Eq)]
pub enum RunnerError {
    /// The update consumer was dropped, so the loop has no remaining observer.
    #[error("discovery update receiver was dropped")]
    UpdateReceiverDropped,
}

/// Owns the current subscriptions and drives periodic Gamma refreshes.
#[derive(Debug)]
pub struct DiscoveryRunner {
    client: GammaClient,
    subscriptions: SubscriptionSet,
    health: DiscoveryHealth,
    refresh_interval: Duration,
    backoff: BackoffPolicy,
    metrics: MetricsHandle,
    crypto_symbols: Vec<CryptoSymbol>,
}

impl DiscoveryRunner {
    /// Creates a runner. No request occurs until [`refresh_once`](Self::refresh_once) or
    /// [`run`](Self::run) is called.
    #[must_use]
    pub fn new(client: GammaClient, refresh_interval: Duration, backoff: BackoffPolicy) -> Self {
        Self {
            client,
            subscriptions: SubscriptionSet::new(),
            health: DiscoveryHealth::default(),
            refresh_interval,
            backoff,
            metrics: MetricsRegistry::default().handle(),
            crypto_symbols: CryptoSymbol::ALL.to_vec(),
        }
    }

    /// Wires refresh attempt/success/failure totals into a shared unified registry.
    #[must_use]
    pub fn with_metrics(mut self, metrics: MetricsHandle) -> Self {
        self.metrics = metrics;
        self
    }

    /// Restricts crypto-hourly results to the configured symbol families.
    #[must_use]
    pub fn with_crypto_symbols(mut self, crypto_symbols: Vec<CryptoSymbol>) -> Self {
        self.crypto_symbols = crypto_symbols;
        self
    }

    /// Last successfully installed subscription set.
    #[must_use]
    pub const fn subscriptions(&self) -> &SubscriptionSet {
        &self.subscriptions
    }

    /// Current discovery health snapshot.
    #[must_use]
    pub const fn health(&self) -> &DiscoveryHealth {
        &self.health
    }

    /// Performs one refresh.
    ///
    /// Failures update health but deliberately leave subscriptions unchanged.
    pub async fn refresh_once(&mut self) -> Result<SubscriptionDiff, GammaError> {
        self.metrics.increment(Counter::DiscoveryRefreshAttempts);
        match self.client.discover_all().await {
            Ok(mut markets) => {
                markets.retain(|market| {
                    market.source != MarketSource::CryptoHourly
                        || market
                            .crypto_symbol()
                            .is_some_and(|symbol| self.crypto_symbols.contains(&symbol))
                });
                let diff = self.subscriptions.replace(markets);
                self.health.record_success(SystemTime::now());
                self.metrics.increment(Counter::DiscoveryRefreshSucceeded);
                Ok(diff)
            }
            Err(error) => {
                self.health.record_failure(error.to_string(), self.backoff);
                self.metrics.increment(Counter::DiscoveryRefreshFailed);
                Err(error)
            }
        }
    }

    /// Refreshes forever, sleeping for the configured interval after success and exponential
    /// backoff after failure. Dropping the receiver terminates the loop cleanly.
    pub async fn run(&mut self, updates: mpsc::Sender<DiscoveryUpdate>) -> Result<(), RunnerError> {
        loop {
            let (update, delay) = match self.refresh_once().await {
                Ok(diff) => {
                    tracing::debug!(
                        component = "discovery",
                        source = "gamma",
                        event_type = "refresh_succeeded",
                        added = diff.added.len(),
                        removed = diff.removed.len(),
                        changed = diff.changed.len(),
                        "Gamma discovery refresh succeeded"
                    );
                    (
                        DiscoveryUpdate::Refreshed {
                            diff,
                            health: self.health.clone(),
                        },
                        self.refresh_interval,
                    )
                }
                Err(error) => {
                    let delay = self.health.next_retry().unwrap_or_default();
                    tracing::warn!(
                        component = "discovery",
                        source = "gamma",
                        event_type = "refresh_failed",
                        consecutive_failures = self.health.consecutive_failures(),
                        retry_after_ms = delay.as_millis(),
                        error = %error,
                        "Gamma discovery refresh failed; retaining subscriptions"
                    );
                    (
                        DiscoveryUpdate::Failed {
                            health: self.health.clone(),
                        },
                        delay,
                    )
                }
            };

            updates
                .send(update)
                .await
                .map_err(|_| RunnerError::UpdateReceiverDropped)?;
            tokio::select! {
                _ = sleep(delay) => {}
                _ = updates.closed() => return Err(RunnerError::UpdateReceiverDropped),
            }
        }
    }
}
