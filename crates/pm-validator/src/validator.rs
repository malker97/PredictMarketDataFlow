use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use pm_core::types::rest::OrderBookResponse;
use pm_core::types::{BookLevel, Price, Size};
use pm_orderbook::{
    generate_orderbook_summary_hash, INTRA_BATCH_PREFIX_PROOF_TTL_MS,
    VERIFIED_WS_HASH_CHAIN_CAPACITY,
};
use thiserror::Error;

use crate::clients::{RedisViewPayload, RedisViewReader, RestBookReader};
use crate::model::{
    BookDiff, ContentComparison, HashComparison, LevelDifference, Severity, Side, SourceError,
    SourceKind, ValidationInspection, ValidationOutcome, Verdict, ViewSnapshotDocument,
    ViewSyncState, ViewTopDocument, VIEW_SCHEMA_VERSION,
};
use crate::reconciliation::ReferenceEvidenceDocument;

/// Default maximum age for the view's exchange timestamp.
pub const DEFAULT_EXCHANGE_FRESHNESS_MS: u64 = 10_000;
/// Default maximum age for top/snapshot publication timestamps.
pub const DEFAULT_PUBLICATION_FRESHNESS_MS: u64 = 150_000;
/// Default cross-source timestamp tolerance.
pub const DEFAULT_RACE_TOLERANCE_MS: u64 = 5_000;

/// Fail-closed exchange, publication, and race thresholds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ValidatorConfig {
    pub exchange_freshness_limit: Duration,
    pub publication_freshness_limit: Duration,
    pub race_tolerance: Duration,
}

impl Default for ValidatorConfig {
    fn default() -> Self {
        Self {
            exchange_freshness_limit: Duration::from_millis(DEFAULT_EXCHANGE_FRESHNESS_MS),
            publication_freshness_limit: Duration::from_millis(DEFAULT_PUBLICATION_FRESHNESS_MS),
            race_tolerance: Duration::from_millis(DEFAULT_RACE_TOLERANCE_MS),
        }
    }
}

/// Invalid validator settings.
#[derive(Clone, Debug, Error, PartialEq, Eq)]
pub enum ValidatorConfigError {
    #[error("exchange freshness limit must be greater than zero")]
    ZeroExchangeFreshnessLimit,
    #[error("publication freshness limit must be greater than zero")]
    ZeroPublicationFreshnessLimit,
    #[error("{field} exceeds the supported millisecond range")]
    DurationTooLarge { field: &'static str },
}

/// One-shot validator with independently injectable Redis and REST sources.
pub struct MirrorValidator<R, C> {
    redis: R,
    rest: C,
    exchange_freshness_limit_ms: u64,
    publication_freshness_limit_ms: u64,
    race_tolerance_ms: u64,
}

#[derive(Clone)]
struct InspectionSources {
    retirement: Option<crate::retirement::RetirementAssetObservation>,
    view_top: Option<ViewTopDocument>,
    view_snapshot: Option<ViewSnapshotDocument>,
    view_reference_evidence: Option<ReferenceEvidenceDocument>,
    reference_evidence_decode_failed: bool,
    rest_book: Option<OrderBookResponse>,
}

impl<R, C> MirrorValidator<R, C>
where
    R: RedisViewReader,
    C: RestBookReader,
{
    /// Constructs a validator. A call performs one Redis MGET and one REST request with no retry.
    pub fn new(redis: R, rest: C, config: ValidatorConfig) -> Result<Self, ValidatorConfigError> {
        if config.exchange_freshness_limit.is_zero() {
            return Err(ValidatorConfigError::ZeroExchangeFreshnessLimit);
        }
        if config.publication_freshness_limit.is_zero() {
            return Err(ValidatorConfigError::ZeroPublicationFreshnessLimit);
        }
        let exchange_freshness_limit_ms =
            duration_ms(config.exchange_freshness_limit, "exchange_freshness_limit")?;
        let publication_freshness_limit_ms = duration_ms(
            config.publication_freshness_limit,
            "publication_freshness_limit",
        )?;
        let race_tolerance_ms = duration_ms(config.race_tolerance, "race_tolerance")?;
        Ok(Self {
            redis,
            rest,
            exchange_freshness_limit_ms,
            publication_freshness_limit_ms,
            race_tolerance_ms,
        })
    }

    /// Validates one asset, evaluating freshness at the time both source calls finish.
    pub async fn validate_asset(&self, asset_id: &str) -> ValidationOutcome {
        self.inspect_asset_inner(asset_id, None).await.outcome
    }

    /// Deterministic-clock variant for injected tests.
    pub async fn validate_asset_at(&self, asset_id: &str, checked_at_ms: u64) -> ValidationOutcome {
        self.inspect_asset_inner(asset_id, Some(checked_at_ms))
            .await
            .outcome
    }

    /// Validates one asset and returns the exact decoded Redis and REST documents used.
    pub async fn inspect_asset(&self, asset_id: &str) -> ValidationInspection {
        self.inspect_asset_inner(asset_id, None).await
    }

    /// Deterministic-clock inspection variant for injected tests.
    pub async fn inspect_asset_at(
        &self,
        asset_id: &str,
        checked_at_ms: u64,
    ) -> ValidationInspection {
        self.inspect_asset_inner(asset_id, Some(checked_at_ms))
            .await
    }

    async fn inspect_asset_inner(
        &self,
        asset_id: &str,
        fixed_checked_at_ms: Option<u64>,
    ) -> ValidationInspection {
        let monotonic_start = Instant::now();
        let started_at_ms = fixed_checked_at_ms.unwrap_or_else(unix_timestamp_ms);
        let (view_result, rest_result) =
            tokio::join!(self.redis.read_view(asset_id), self.rest.get_book(asset_id));
        let checked_at_ms = fixed_checked_at_ms.unwrap_or_else(unix_timestamp_ms);
        let reference_evidence = view_result
            .as_ref()
            .ok()
            .and_then(|view| view.reference_evidence_json.as_deref())
            .map(serde_json::from_str)
            .transpose();
        let inspection = InspectionSources {
            retirement: view_result
                .as_ref()
                .ok()
                .and_then(|view| view.retirement.clone()),
            view_top: view_result
                .as_ref()
                .ok()
                .and_then(|view| view.top_json.as_deref())
                .and_then(|json| serde_json::from_str(json).ok()),
            view_snapshot: view_result
                .as_ref()
                .ok()
                .and_then(|view| view.snapshot_json.as_deref())
                .and_then(|json| serde_json::from_str(json).ok()),
            reference_evidence_decode_failed: reference_evidence.is_err(),
            view_reference_evidence: reference_evidence.ok().flatten(),
            rest_book: rest_result.as_ref().ok().cloned(),
        };
        let rest_book_trusted = rest_result
            .as_ref()
            .ok()
            .is_some_and(|book| rest_book_is_trusted(book, asset_id, checked_at_ms));
        let mut view_snapshot_trusted = false;
        macro_rules! completed {
            ($outcome:expr, $verdict:expr, $elapsed:expr $(,)?) => {
                finish_inspection(
                    $outcome,
                    $verdict,
                    $elapsed,
                    view_snapshot_trusted,
                    rest_book_trusted,
                    &inspection,
                )
            };
        }
        let mut outcome = ValidationOutcome {
            asset_id: asset_id.to_owned(),
            started_at_ms,
            checked_at_ms,
            elapsed_ms: 0,
            verdict: Verdict::Unavailable,
            content_comparison: ContentComparison::NotComparable,
            severity: Severity::Error,
            reason_codes: Vec::new(),
            timestamp_delta_ms: None,
            exchange_freshness_limit_ms: self.exchange_freshness_limit_ms,
            publication_freshness_limit_ms: self.publication_freshness_limit_ms,
            race_tolerance_ms: self.race_tolerance_ms,
            view_sync_state: None,
            view_sync_reason: None,
            view_version: None,
            view_timestamp: None,
            view_published_at_ms: None,
            view_snapshot_published_at_ms: None,
            rest_timestamp: None,
            hashes: HashComparison::default(),
            diff: BookDiff::default(),
            source_errors: Vec::new(),
            catalog_retirement: None,
        };

        let rest_book = match rest_result {
            Ok(book) => {
                outcome.rest_timestamp = Some(book.timestamp.clone());
                outcome.hashes.rest_reported_hash = Some(book.hash.clone());
                match generate_orderbook_summary_hash(&book) {
                    Ok(hash) => outcome.hashes.rest_calculated_hash = Some(hash),
                    Err(error) => outcome.source_errors.push(SourceError {
                        source: SourceKind::Rest,
                        stage: "hash_calculation".to_owned(),
                        message: error.to_string(),
                    }),
                }
                Some(book)
            }
            Err(error) => {
                outcome.source_errors.push(SourceError {
                    source: SourceKind::Rest,
                    stage: "get_book".to_owned(),
                    message: error.to_string(),
                });
                None
            }
        };
        update_hash_relations(&mut outcome.hashes);

        let raw_view = match view_result {
            Ok(view) => view,
            Err(error) => {
                outcome.source_errors.push(SourceError {
                    source: SourceKind::Redis,
                    stage: "mget".to_owned(),
                    message: error.to_string(),
                });
                push_reason(&mut outcome.reason_codes, "redis_read_failed");
                return finish_inspection(
                    outcome,
                    Verdict::Unavailable,
                    monotonic_start.elapsed(),
                    view_snapshot_trusted,
                    rest_book_trusted,
                    &inspection,
                );
            }
        };

        let top = match decode_top(&raw_view, &mut outcome) {
            Some(top) => top,
            None => {
                return completed!(outcome, Verdict::Unavailable, monotonic_start.elapsed());
            }
        };
        outcome.view_sync_state = Some(top.sync_state);
        outcome.view_sync_reason = top.sync_reason.clone();
        outcome.view_version = Some(top.view_version);
        outcome.view_timestamp = top.timestamp.clone();
        outcome.view_published_at_ms = Some(top.published_at_ms);
        outcome.hashes.view_top_hash = top.last_verified_hash.clone();
        outcome.diff.view_top_best_bid = top.best_bid;
        outcome.diff.view_top_best_ask = top.best_ask;
        update_hash_relations(&mut outcome.hashes);

        if top.schema_version != VIEW_SCHEMA_VERSION {
            push_reason(&mut outcome.reason_codes, "unsupported_top_schema");
            outcome.source_errors.push(SourceError {
                source: SourceKind::Redis,
                stage: "top_schema".to_owned(),
                message: format!(
                    "expected schema {}, received {}",
                    VIEW_SCHEMA_VERSION, top.schema_version
                ),
            });
            return completed!(outcome, Verdict::Unavailable, monotonic_start.elapsed());
        }

        if matches!(
            top.sync_state,
            ViewSyncState::Pending | ViewSyncState::Dirty | ViewSyncState::Resyncing
        ) {
            match top.sync_state {
                ViewSyncState::Pending => {
                    push_reason(&mut outcome.reason_codes, "view_batch_pending");
                }
                ViewSyncState::Dirty => {
                    push_reason(&mut outcome.reason_codes, "view_reported_dirty");
                }
                ViewSyncState::Resyncing => {
                    push_reason(&mut outcome.reason_codes, "view_reported_resyncing");
                }
                ViewSyncState::Synced => {}
            }
            return completed!(outcome, Verdict::ViewDirty, monotonic_start.elapsed());
        }

        let snapshot = match decode_snapshot(&raw_view, &mut outcome) {
            Some(snapshot) => snapshot,
            None => {
                push_reason(&mut outcome.reason_codes, "synced_view_snapshot_unusable");
                return completed!(outcome, Verdict::Drift, monotonic_start.elapsed());
            }
        };
        outcome.hashes.view_snapshot_hash = Some(snapshot.last_verified_hash.clone());
        outcome.view_snapshot_published_at_ms = Some(snapshot.published_at_ms);
        update_hash_relations(&mut outcome.hashes);

        if snapshot.schema_version != VIEW_SCHEMA_VERSION {
            push_reason(&mut outcome.reason_codes, "unsupported_snapshot_schema");
            outcome.source_errors.push(SourceError {
                source: SourceKind::Redis,
                stage: "snapshot_schema".to_owned(),
                message: format!(
                    "expected schema {}, received {}",
                    VIEW_SCHEMA_VERSION, snapshot.schema_version
                ),
            });
            return completed!(outcome, Verdict::Unavailable, monotonic_start.elapsed());
        }

        let (view_bids, duplicate_view_bids) = level_map(&snapshot.bids);
        let (view_asks, duplicate_view_asks) = level_map(&snapshot.asks);
        let view_best_bid = best_bid(&view_bids);
        let view_best_ask = best_ask(&view_asks);
        outcome.diff.view_snapshot_best_bid = view_best_bid;
        outcome.diff.view_snapshot_best_ask = view_best_ask;

        let verified_chain_within_capacity =
            snapshot.verified_ws_hash_chain.len() <= VERIFIED_WS_HASH_CHAIN_CAPACITY;
        let verified_chain_timestamps_match = snapshot
            .verified_ws_hash_chain
            .iter()
            .all(|entry| entry.timestamp == snapshot.timestamp);
        let verified_chain_hashes_valid = snapshot
            .verified_ws_hash_chain
            .iter()
            .all(|entry| is_lowercase_sha1(&entry.hash));
        let verified_chain_has_no_adjacent_duplicates = snapshot
            .verified_ws_hash_chain
            .windows(2)
            .all(|pair| pair[0].timestamp != pair[1].timestamp || pair[0].hash != pair[1].hash);
        let verified_chain_tail_matches_current = snapshot
            .verified_ws_hash_chain
            .last()
            .is_none_or(|entry| entry.hash == snapshot.last_verified_hash);
        let verified_chain_proof_metadata_valid = snapshot
            .verified_ws_hash_chain
            .iter()
            .all(|entry| ws_hash_proof_metadata_is_valid(entry, snapshot.published_at_ms));
        let verified_chain_tail_is_strong =
            snapshot.verified_ws_hash_chain.last().is_none_or(|entry| {
                entry.proof_created_at_ms.is_none() && entry.valid_until_ms.is_none()
            });

        let mut view_invariant_failed = false;
        let mut invariant = |condition: bool, reason: &'static str| {
            if !condition {
                view_invariant_failed = true;
                push_reason(&mut outcome.reason_codes, reason);
            }
        };
        invariant(top.asset_id == asset_id, "top_asset_id_mismatch");
        invariant(snapshot.asset_id == asset_id, "snapshot_asset_id_mismatch");
        invariant(top.asset_id == snapshot.asset_id, "view_asset_id_mismatch");
        invariant(
            top.condition_id == snapshot.condition_id,
            "view_condition_id_mismatch",
        );
        invariant(
            top.view_version == snapshot.view_version,
            "view_version_mismatch",
        );
        invariant(
            snapshot.sync_state == ViewSyncState::Synced,
            "snapshot_not_synced",
        );
        invariant(top.sync_reason.is_none(), "synced_top_has_sync_reason");
        invariant(top.dirty_for_ms.is_none(), "synced_top_has_dirty_duration");
        invariant(
            top.timestamp.as_deref() == Some(snapshot.timestamp.as_str()),
            "view_timestamp_mismatch",
        );
        invariant(
            top.last_verified_hash
                .as_deref()
                .is_some_and(|hash| !hash.is_empty()),
            "view_top_hash_missing",
        );
        invariant(
            !snapshot.last_verified_hash.is_empty(),
            "view_snapshot_hash_missing",
        );
        invariant(
            top.last_verified_hash.as_deref() == Some(snapshot.last_verified_hash.as_str()),
            "view_hash_association_mismatch",
        );
        invariant(
            verified_chain_within_capacity,
            "verified_ws_hash_chain_too_long",
        );
        invariant(
            verified_chain_timestamps_match,
            "verified_ws_hash_chain_timestamp_mismatch",
        );
        invariant(
            verified_chain_hashes_valid,
            "verified_ws_hash_chain_hash_invalid",
        );
        invariant(
            verified_chain_has_no_adjacent_duplicates,
            "verified_ws_hash_chain_adjacent_duplicate",
        );
        invariant(
            verified_chain_tail_matches_current,
            "verified_ws_hash_chain_tail_mismatch",
        );
        invariant(
            verified_chain_proof_metadata_valid,
            "verified_ws_hash_chain_proof_metadata_invalid",
        );
        invariant(
            verified_chain_tail_is_strong,
            "verified_ws_hash_chain_tail_not_strong",
        );
        invariant(duplicate_view_bids.is_empty(), "view_duplicate_bid_price");
        invariant(duplicate_view_asks.is_empty(), "view_duplicate_ask_price");
        invariant(
            levels_are_ordered(&snapshot.bids, Side::Bid),
            "view_bid_order_invalid",
        );
        invariant(
            levels_are_ordered(&snapshot.asks, Side::Ask),
            "view_ask_order_invalid",
        );
        invariant(
            top.best_bid == view_best_bid,
            "view_top_snapshot_best_bid_mismatch",
        );
        invariant(
            top.best_ask == view_best_ask,
            "view_top_snapshot_best_ask_mismatch",
        );
        invariant(
            top.spread == spread(view_best_bid, view_best_ask),
            "view_top_snapshot_spread_mismatch",
        );
        let view_timestamp_ms = top
            .timestamp
            .as_deref()
            .and_then(|timestamp| timestamp.parse::<u64>().ok())
            .filter(|_| top.timestamp.as_deref() == Some(snapshot.timestamp.as_str()));
        if view_timestamp_ms.is_none() {
            invariant(false, "view_timestamp_invalid");
        }

        if view_invariant_failed {
            return completed!(outcome, Verdict::Drift, monotonic_start.elapsed());
        }
        view_snapshot_trusted = true;

        let Some(view_timestamp_ms) = view_timestamp_ms else {
            return completed!(outcome, Verdict::Drift, monotonic_start.elapsed());
        };
        let exchange_stale = check_freshness(
            &mut outcome.reason_codes,
            checked_at_ms,
            self.exchange_freshness_limit_ms,
            &[("view_exchange_timestamp", view_timestamp_ms)],
        );
        let publication_stale = check_freshness(
            &mut outcome.reason_codes,
            checked_at_ms,
            self.publication_freshness_limit_ms,
            &[
                ("view_top_published_at", top.published_at_ms),
                ("view_snapshot_published_at", snapshot.published_at_ms),
            ],
        );
        let view_stale = exchange_stale || publication_stale;

        let rest = match rest_book {
            Some(rest) => rest,
            None => {
                push_reason(&mut outcome.reason_codes, "rest_unavailable");
                return completed!(outcome, Verdict::Unavailable, monotonic_start.elapsed());
            }
        };

        if rest.asset_id != asset_id {
            push_reason(&mut outcome.reason_codes, "rest_asset_id_mismatch");
            outcome.source_errors.push(SourceError {
                source: SourceKind::Rest,
                stage: "response_identity".to_owned(),
                message: format!(
                    "requested asset {asset_id}, response contained {}",
                    rest.asset_id
                ),
            });
            return completed!(outcome, Verdict::Unavailable, monotonic_start.elapsed());
        }
        let rest_timestamp_ms = match rest.timestamp.parse::<u64>() {
            Ok(timestamp) => timestamp,
            Err(error) => {
                push_reason(&mut outcome.reason_codes, "rest_timestamp_invalid");
                outcome.source_errors.push(SourceError {
                    source: SourceKind::Rest,
                    stage: "response_timestamp".to_owned(),
                    message: error.to_string(),
                });
                return completed!(outcome, Verdict::Unavailable, monotonic_start.elapsed());
            }
        };
        if rest_timestamp_ms > checked_at_ms {
            push_reason(&mut outcome.reason_codes, "rest_timestamp_in_future");
            outcome.source_errors.push(SourceError {
                source: SourceKind::Rest,
                stage: "response_timestamp".to_owned(),
                message: format!(
                    "REST timestamp {rest_timestamp_ms} is later than validation time {checked_at_ms}"
                ),
            });
            return completed!(outcome, Verdict::Unavailable, monotonic_start.elapsed());
        }
        let rest_hash_valid = outcome
            .hashes
            .rest_reported_calculated_match
            .unwrap_or(false)
            && !rest.hash.is_empty();
        if !rest_hash_valid {
            push_reason(
                &mut outcome.reason_codes,
                "rest_reported_hash_verification_failed",
            );
            outcome.source_errors.push(SourceError {
                source: SourceKind::Rest,
                stage: "hash_verification".to_owned(),
                message: "reported REST hash did not equal the independently calculated hash"
                    .to_owned(),
            });
            return completed!(outcome, Verdict::Unavailable, monotonic_start.elapsed());
        }

        let (rest_bids, duplicate_rest_bids) = level_map(&rest.bids);
        let (rest_asks, duplicate_rest_asks) = level_map(&rest.asks);
        if !duplicate_rest_bids.is_empty() || !duplicate_rest_asks.is_empty() {
            push_reason(&mut outcome.reason_codes, "rest_duplicate_price");
            outcome.source_errors.push(SourceError {
                source: SourceKind::Rest,
                stage: "book_semantics".to_owned(),
                message: "REST response contained duplicate price levels".to_owned(),
            });
            return completed!(outcome, Verdict::Unavailable, monotonic_start.elapsed());
        }
        let rest_best_bid = best_bid(&rest_bids);
        let rest_best_ask = best_ask(&rest_asks);
        outcome.diff.rest_best_bid = rest_best_bid;
        outcome.diff.rest_best_ask = rest_best_ask;
        outcome
            .diff
            .levels
            .extend(diff_levels(Side::Bid, &view_bids, &rest_bids));
        outcome
            .diff
            .levels
            .extend(diff_levels(Side::Ask, &view_asks, &rest_asks));

        let identity_mismatch = top.condition_id != rest.market;
        if identity_mismatch {
            push_reason(&mut outcome.reason_codes, "condition_id_mismatch");
        }
        let timestamps_match = snapshot.timestamp == rest.timestamp;
        if !timestamps_match {
            push_reason(&mut outcome.reason_codes, "timestamp_mismatch");
        }
        if !outcome.diff.levels.is_empty() {
            push_reason(&mut outcome.reason_codes, "full_depth_mismatch");
        }
        if view_best_bid != rest_best_bid {
            push_reason(&mut outcome.reason_codes, "best_bid_mismatch");
        }
        if view_best_ask != rest_best_ask {
            push_reason(&mut outcome.reason_codes, "best_ask_mismatch");
        }
        update_hash_relations(&mut outcome.hashes);
        if outcome.hashes.all_three_match != Some(true) {
            push_reason(&mut outcome.reason_codes, "view_rest_hash_mismatch");
        }

        let timestamp_delta_ms = view_timestamp_ms.abs_diff(rest_timestamp_ms);
        outcome.timestamp_delta_ms = Some(timestamp_delta_ms);

        if identity_mismatch {
            return completed!(outcome, Verdict::Drift, monotonic_start.elapsed());
        }

        if timestamps_match {
            let content_mismatch = !outcome.diff.levels.is_empty()
                || view_best_bid != rest_best_bid
                || view_best_ask != rest_best_ask
                || outcome.hashes.all_three_match != Some(true);
            if content_mismatch {
                if rest_hash_is_strict_prior_verified_ws_state(&snapshot, &rest.hash, checked_at_ms)
                {
                    outcome.content_comparison = ContentComparison::ReferenceStale;
                    push_reason(
                        &mut outcome.reason_codes,
                        "rest_hash_matches_prior_verified_ws_state",
                    );
                    return completed!(
                        outcome,
                        if view_stale {
                            Verdict::ViewStale
                        } else {
                            Verdict::ReferenceStale
                        },
                        monotonic_start.elapsed(),
                    );
                }
                outcome.content_comparison = ContentComparison::Mismatch;
                return completed!(outcome, Verdict::Drift, monotonic_start.elapsed());
            }
            outcome.content_comparison = ContentComparison::Exact;
            return completed!(
                outcome,
                if view_stale {
                    Verdict::ViewStale
                } else {
                    Verdict::Exact
                },
                monotonic_start.elapsed(),
            );
        }

        // Different exchange timestamps are not content-comparable. Preserve the established
        // fail-closed freshness verdict (including future clock domains) before applying the
        // narrower cross-source race classification.
        if view_stale {
            return completed!(outcome, Verdict::ViewStale, monotonic_start.elapsed());
        }

        let race_eligible = timestamp_delta_ms > 0 && timestamp_delta_ms <= self.race_tolerance_ms;
        if race_eligible {
            push_reason(&mut outcome.reason_codes, "within_race_tolerance");
            return completed!(
                outcome,
                Verdict::RaceInconclusive,
                monotonic_start.elapsed(),
            );
        }
        let view_lags_within_exchange_freshness_gap = view_timestamp_ms < rest_timestamp_ms
            && timestamp_delta_ms > self.race_tolerance_ms
            && timestamp_delta_ms <= self.exchange_freshness_limit_ms;
        if view_lags_within_exchange_freshness_gap {
            push_reason(
                &mut outcome.reason_codes,
                "view_lags_rest_between_race_and_freshness",
            );
            return completed!(outcome, Verdict::ViewStale, monotonic_start.elapsed());
        }
        completed!(outcome, Verdict::Drift, monotonic_start.elapsed())
    }
}

fn decode_top(
    raw_view: &RedisViewPayload,
    outcome: &mut ValidationOutcome,
) -> Option<ViewTopDocument> {
    let json = match raw_view.top_json.as_deref() {
        Some(json) => json,
        None => {
            push_reason(&mut outcome.reason_codes, "redis_top_missing");
            outcome.source_errors.push(SourceError {
                source: SourceKind::Redis,
                stage: "top_lookup".to_owned(),
                message: "top key was absent".to_owned(),
            });
            return None;
        }
    };
    match serde_json::from_str(json) {
        Ok(top) => Some(top),
        Err(error) => {
            push_reason(&mut outcome.reason_codes, "redis_top_decode_failed");
            outcome.source_errors.push(SourceError {
                source: SourceKind::Redis,
                stage: "top_decode".to_owned(),
                message: error.to_string(),
            });
            None
        }
    }
}

fn decode_snapshot(
    raw_view: &RedisViewPayload,
    outcome: &mut ValidationOutcome,
) -> Option<ViewSnapshotDocument> {
    let json = match raw_view.snapshot_json.as_deref() {
        Some(json) => json,
        None => {
            push_reason(&mut outcome.reason_codes, "redis_snapshot_missing");
            outcome.source_errors.push(SourceError {
                source: SourceKind::Redis,
                stage: "snapshot_lookup".to_owned(),
                message: "Synced top had no snapshot".to_owned(),
            });
            return None;
        }
    };
    match serde_json::from_str(json) {
        Ok(snapshot) => Some(snapshot),
        Err(error) => {
            push_reason(&mut outcome.reason_codes, "redis_snapshot_decode_failed");
            outcome.source_errors.push(SourceError {
                source: SourceKind::Redis,
                stage: "snapshot_decode".to_owned(),
                message: error.to_string(),
            });
            None
        }
    }
}

fn duration_ms(duration: Duration, field: &'static str) -> Result<u64, ValidatorConfigError> {
    u64::try_from(duration.as_millis())
        .map_err(|_| ValidatorConfigError::DurationTooLarge { field })
}

fn unix_timestamp_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|duration| u64::try_from(duration.as_millis()).ok())
        .unwrap_or_default()
}

fn finish(
    mut outcome: ValidationOutcome,
    verdict: Verdict,
    elapsed: Duration,
) -> ValidationOutcome {
    outcome.verdict = verdict;
    outcome.severity = match verdict {
        Verdict::Exact => Severity::Info,
        Verdict::ReferenceStale | Verdict::ViewDirty | Verdict::RaceInconclusive => {
            Severity::Warning
        }
        Verdict::ViewStale | Verdict::Unavailable => Severity::Error,
        Verdict::Drift => Severity::Critical,
    };
    outcome.elapsed_ms = u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX);
    outcome
}

fn finish_inspection(
    outcome: ValidationOutcome,
    verdict: Verdict,
    elapsed: Duration,
    view_snapshot_trusted: bool,
    rest_book_trusted: bool,
    sources: &InspectionSources,
) -> ValidationInspection {
    let reference_locator = if view_snapshot_trusted {
        trusted_reference_producer(sources)
    } else {
        Err("view_snapshot_untrusted")
    };
    let reference_locator_reason = reference_locator
        .as_ref()
        .err()
        .map(|reason| (*reason).to_owned());
    let reference_locator = reference_locator.ok();
    ValidationInspection {
        outcome: finish(outcome, verdict, elapsed),
        view_retirement: sources.retirement.clone(),
        view_snapshot_trusted,
        rest_book_trusted,
        view_reference_producer_instance_id: reference_locator
            .as_ref()
            .map(|(producer, _)| producer.clone()),
        view_reference_root_causal_seq: reference_locator.map(|(_, root)| root),
        reference_locator_reason,
        view_top: sources.view_top.clone(),
        view_snapshot: sources.view_snapshot.clone(),
        rest_book: sources.rest_book.clone(),
    }
}

fn trusted_reference_producer(sources: &InspectionSources) -> Result<(String, u64), &'static str> {
    let top = sources.view_top.as_ref().ok_or("view_top_missing")?;
    let snapshot = sources
        .view_snapshot
        .as_ref()
        .ok_or("view_snapshot_missing")?;
    if sources.reference_evidence_decode_failed {
        return Err("reference_evidence_decode_failed");
    }
    let evidence = sources
        .view_reference_evidence
        .as_ref()
        .ok_or("reference_evidence_missing")?;
    let root = evidence
        .lineage
        .root_causal_seq
        .filter(|root| *root > 0)
        .ok_or("reference_root_missing_or_invalid")?;
    for (valid, reason) in [
        (evidence.schema_version == 1, "reference_schema_unsupported"),
        (
            !evidence.producer_instance_id.is_empty(),
            "reference_producer_missing",
        ),
        (
            evidence.asset_id == top.asset_id && evidence.asset_id == snapshot.asset_id,
            "reference_asset_mismatch",
        ),
        (
            evidence.condition_id == top.condition_id
                && evidence.condition_id == snapshot.condition_id,
            "reference_condition_mismatch",
        ),
        (
            evidence.view_version == top.view_version
                && evidence.view_version == snapshot.view_version,
            "reference_view_version_mismatch",
        ),
        (
            top.timestamp.as_deref() == Some(evidence.timestamp.as_str())
                && snapshot.timestamp == evidence.timestamp,
            "reference_timestamp_mismatch",
        ),
        (
            top.last_verified_hash.as_deref() == Some(evidence.last_verified_hash.as_str())
                && snapshot.last_verified_hash == evidence.last_verified_hash,
            "reference_hash_mismatch",
        ),
        (
            top.published_at_ms == evidence.published_at_ms
                && snapshot.published_at_ms == evidence.published_at_ms,
            "reference_publication_mismatch",
        ),
    ] {
        if !valid {
            return Err(reason);
        }
    }
    Ok((evidence.producer_instance_id.clone(), root))
}

fn rest_book_is_trusted(book: &OrderBookResponse, asset_id: &str, checked_at_ms: u64) -> bool {
    if book.asset_id != asset_id || book.market.is_empty() || book.hash.is_empty() {
        return false;
    }
    let timestamp_is_valid = book
        .timestamp
        .parse::<u64>()
        .is_ok_and(|timestamp| timestamp <= checked_at_ms);
    if !timestamp_is_valid {
        return false;
    }
    if generate_orderbook_summary_hash(book).ok().as_deref() != Some(book.hash.as_str()) {
        return false;
    }
    let (_, duplicate_bids) = level_map(&book.bids);
    let (_, duplicate_asks) = level_map(&book.asks);
    duplicate_bids.is_empty() && duplicate_asks.is_empty()
}

fn update_hash_relations(hashes: &mut HashComparison) {
    hashes.view_top_snapshot_match = pair_equal(&hashes.view_top_hash, &hashes.view_snapshot_hash);
    hashes.rest_reported_calculated_match =
        pair_equal(&hashes.rest_reported_hash, &hashes.rest_calculated_hash);
    hashes.view_rest_reported_match = pair_equal(&hashes.view_top_hash, &hashes.rest_reported_hash);
    hashes.view_rest_calculated_match =
        pair_equal(&hashes.view_top_hash, &hashes.rest_calculated_hash);
    hashes.all_three_match = match (
        hashes.view_top_hash.as_deref(),
        hashes.rest_reported_hash.as_deref(),
        hashes.rest_calculated_hash.as_deref(),
    ) {
        (Some(view), Some(reported), Some(calculated)) => {
            Some(view == reported && reported == calculated)
        }
        _ => None,
    };
}

fn pair_equal(left: &Option<String>, right: &Option<String>) -> Option<bool> {
    match (left, right) {
        (Some(left), Some(right)) => Some(left == right),
        _ => None,
    }
}

fn is_lowercase_sha1(hash: &str) -> bool {
    hash.len() == 40
        && hash
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

fn rest_hash_is_strict_prior_verified_ws_state(
    snapshot: &ViewSnapshotDocument,
    rest_hash: &str,
    checked_at_ms: u64,
) -> bool {
    rest_hash != snapshot.last_verified_hash
        && snapshot
            .verified_ws_hash_chain
            .iter()
            .take(snapshot.verified_ws_hash_chain.len().saturating_sub(1))
            .any(|entry| entry.hash == rest_hash && ws_hash_proof_is_valid_at(entry, checked_at_ms))
}

fn ws_hash_proof_metadata_is_valid(
    entry: &crate::model::VerifiedWsHashEntry,
    published_at_ms: u64,
) -> bool {
    match (entry.proof_created_at_ms, entry.valid_until_ms) {
        (None, None) => true,
        (Some(created_at_ms), Some(valid_until_ms)) => {
            created_at_ms <= published_at_ms
                && valid_until_ms.checked_sub(created_at_ms)
                    == Some(INTRA_BATCH_PREFIX_PROOF_TTL_MS)
        }
        (None, Some(_)) | (Some(_), None) => false,
    }
}

fn ws_hash_proof_is_valid_at(
    entry: &crate::model::VerifiedWsHashEntry,
    checked_at_ms: u64,
) -> bool {
    match (entry.proof_created_at_ms, entry.valid_until_ms) {
        (None, None) => true,
        (Some(created_at_ms), Some(valid_until_ms)) => {
            created_at_ms <= checked_at_ms && checked_at_ms < valid_until_ms
        }
        (None, Some(_)) | (Some(_), None) => false,
    }
}

fn push_reason(reasons: &mut Vec<String>, reason: &str) {
    if !reasons.iter().any(|existing| existing == reason) {
        reasons.push(reason.to_owned());
    }
}

fn level_map(levels: &[BookLevel]) -> (BTreeMap<Price, Size>, Vec<Price>) {
    let mut map = BTreeMap::new();
    let mut duplicates = Vec::new();
    for level in levels {
        if map.insert(level.price, level.size).is_some() {
            duplicates.push(level.price);
        }
    }
    (map, duplicates)
}

fn levels_are_ordered(levels: &[BookLevel], side: Side) -> bool {
    levels.windows(2).all(|pair| match side {
        Side::Bid => pair[0].price > pair[1].price,
        Side::Ask => pair[0].price < pair[1].price,
    })
}

fn best_bid(levels: &BTreeMap<Price, Size>) -> Option<BookLevel> {
    levels
        .last_key_value()
        .map(|(&price, &size)| BookLevel { price, size })
}

fn best_ask(levels: &BTreeMap<Price, Size>) -> Option<BookLevel> {
    levels
        .first_key_value()
        .map(|(&price, &size)| BookLevel { price, size })
}

fn spread(bid: Option<BookLevel>, ask: Option<BookLevel>) -> Option<Price> {
    let bid = bid?.price.as_scaled();
    let ask = ask?.price.as_scaled();
    Price::from_scaled(ask.checked_sub(bid)?).ok()
}

fn diff_levels(
    side: Side,
    view: &BTreeMap<Price, Size>,
    rest: &BTreeMap<Price, Size>,
) -> Vec<LevelDifference> {
    let prices = view
        .keys()
        .chain(rest.keys())
        .copied()
        .collect::<BTreeSet<_>>();
    prices
        .into_iter()
        .filter_map(|price| {
            let view_size = view.get(&price);
            let rest_size = rest.get(&price);
            (view_size != rest_size).then(|| LevelDifference {
                side,
                price: price.to_string(),
                view_size: view_size.map(ToString::to_string),
                rest_size: rest_size.map(ToString::to_string),
            })
        })
        .collect()
}

fn check_freshness(
    reasons: &mut Vec<String>,
    checked_at_ms: u64,
    limit_ms: u64,
    values: &[(&str, u64)],
) -> bool {
    let mut stale = false;
    for &(name, timestamp) in values {
        let suffix = if timestamp > checked_at_ms {
            Some("in_future")
        } else if checked_at_ms - timestamp > limit_ms {
            Some("stale")
        } else {
            None
        };
        if let Some(suffix) = suffix {
            stale = true;
            push_reason(reasons, &format!("{name}_{suffix}"));
        }
    }
    stale
}
