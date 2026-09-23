//! Read-only evidence for a catalog retirement racing one already-started validation round.

use std::collections::BTreeSet;
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};

use crate::{
    ContentComparison, RedisReadError, RedisViewReaderClient, ReferenceEvidenceGate,
    ReferenceEvidenceGateState, Severity, SourceError, SourceKind, ValidationInspection,
    ValidationOutcome, Verdict, VIEW_SCHEMA_VERSION,
};

pub const CATALOG_RETIREMENT_REASON: &str = "catalog_retired_during_round";

#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct CatalogObservation {
    pub schema_version: u8,
    pub source: String,
    pub published_at_ms: u64,
    pub asset_ids: Vec<String>,
    pub read_at_ms: u64,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SourceIdentityObservation {
    pub epoch_before: u64,
    pub epoch_after: u64,
    pub gate: ReferenceEvidenceGate,
    pub started_at_ms: u64,
    pub completed_at_ms: u64,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct RetirementAssetObservation {
    pub lifecycle_token: Option<String>,
    pub lifecycle_pttl_ms: i64,
    pub live_keys_absent: bool,
    pub started_at_ms: u64,
    pub completed_at_ms: u64,
}

#[derive(Clone, Debug)]
pub struct RetirementRoundContext {
    pub identity: SourceIdentityObservation,
    pub catalog: CatalogObservation,
}

/// Captured source and same-slot reads; no field asserts book content or successful proof.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct CatalogRetirementWitness {
    pub schema_version: u8,
    pub round_catalog: CatalogObservation,
    pub identity_before: SourceIdentityObservation,
    pub first: RetirementAssetObservation,
    pub catalog_after: CatalogObservation,
    pub second: RetirementAssetObservation,
    pub identity_after: SourceIdentityObservation,
    pub original_checked_at_ms: u64,
    pub original_source_errors: Vec<SourceError>,
}

pub(crate) fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|d| u64::try_from(d.as_millis()).ok())
        .unwrap_or_default()
}

fn fresh(published: u64, read_at: u64, limit: u64) -> bool {
    published > 0 && limit > 0 && published <= read_at && read_at - published <= limit
}

fn catalog_valid(c: &CatalogObservation, source: &str, limit: u64) -> bool {
    c.schema_version == VIEW_SCHEMA_VERSION
        && !source.is_empty()
        && c.source == source
        && fresh(c.published_at_ms, c.read_at_ms, limit)
        && !c.asset_ids.is_empty()
        && c.asset_ids.iter().all(|a| !a.is_empty())
        && c.asset_ids.windows(2).all(|a| a[0] < a[1])
}

fn identity_valid(i: &SourceIdentityObservation, source: &str, limit: u64) -> bool {
    i.epoch_before > 0
        && i.epoch_before == i.epoch_after
        && i.started_at_ms <= i.completed_at_ms
        && i.gate.schema_version == 1
        && i.gate.source == source
        && !i.gate.producer_instance_id.is_empty()
        && i.gate.state == ReferenceEvidenceGateState::Ready
        && i.gate.writers_healthy == Some(true)
        && i.gate.raw_gap_epoch.is_some()
        && fresh(i.gate.published_at_ms, i.completed_at_ms, limit)
}

fn token_valid(token: Option<&str>, identity: &SourceIdentityObservation) -> bool {
    let Some(token) = token else { return false };
    let mut fields = token.splitn(3, ':');
    let Some(epoch) = fields.next() else {
        return false;
    };
    let Some(revision) = fields.next() else {
        return false;
    };
    let Some(producer) = fields.next() else {
        return false;
    };
    let canonical_positive = |v: &str| {
        v.parse::<u64>()
            .ok()
            .filter(|n| *n > 0 && n.to_string() == v)
    };
    canonical_positive(epoch) == Some(identity.epoch_before)
        && canonical_positive(revision).is_some()
        && producer == identity.gate.producer_instance_id
}

fn only_top_missing(errors: &[SourceError]) -> bool {
    matches!(errors, [e] if e.source == SourceKind::Redis && e.stage == "top_lookup"
        && e.message == "top key was absent")
}

/// Independently checks the entire retirement claim before changing any output classification.
#[must_use]
pub fn valid_catalog_retirement(outcome: &ValidationOutcome, expected_assets: &[String]) -> bool {
    let Some(w) = &outcome.catalog_retirement else {
        return false;
    };
    let source = &w.round_catalog.source;
    let limit = outcome.publication_freshness_limit_ms;
    w.schema_version == 1
        && outcome.verdict == Verdict::RaceInconclusive
        && outcome.content_comparison == ContentComparison::NotComparable
        && outcome.severity == Severity::Warning
        && outcome.hashes.rest_reported_calculated_match == Some(true)
        && outcome
            .hashes
            .rest_reported_hash
            .as_ref()
            .is_some_and(|hash| {
                !hash.is_empty() && Some(hash) == outcome.hashes.rest_calculated_hash.as_ref()
            })
        && outcome
            .rest_timestamp
            .as_ref()
            .and_then(|t| t.parse::<u64>().ok())
            .is_some_and(|t| t > 0 && t <= w.original_checked_at_ms)
        && outcome.reason_codes == [CATALOG_RETIREMENT_REASON]
        && outcome.source_errors.is_empty()
        && outcome.view_sync_state.is_none()
        && outcome.view_version.is_none()
        && outcome.view_timestamp.is_none()
        && outcome.view_published_at_ms.is_none()
        && outcome.view_snapshot_published_at_ms.is_none()
        && outcome.timestamp_delta_ms.is_none()
        && only_top_missing(&w.original_source_errors)
        && expected_assets == w.round_catalog.asset_ids
        && expected_assets.contains(&outcome.asset_id)
        && catalog_valid(&w.round_catalog, source, limit)
        && catalog_valid(&w.catalog_after, source, limit)
        && w.catalog_after.published_at_ms > w.round_catalog.published_at_ms
        && !w.catalog_after.asset_ids.contains(&outcome.asset_id)
        && identity_valid(&w.identity_before, source, limit)
        && identity_valid(&w.identity_after, source, limit)
        && w.identity_before.epoch_before == w.identity_after.epoch_before
        && w.identity_before.gate.producer_instance_id == w.identity_after.gate.producer_instance_id
        && w.identity_before.gate.global_invalidation_epoch
            == w.identity_after.gate.global_invalidation_epoch
        && w.identity_before.gate.raw_gap_epoch == w.identity_after.gate.raw_gap_epoch
        && w.first.live_keys_absent
        && w.second.live_keys_absent
        && w.first.lifecycle_pttl_ms > 0
        && w.second.lifecycle_pttl_ms > 0
        && w.second.lifecycle_pttl_ms <= w.first.lifecycle_pttl_ms
        && token_valid(w.first.lifecycle_token.as_deref(), &w.identity_before)
        && w.first.lifecycle_token == w.second.lifecycle_token
        && w.identity_before.completed_at_ms <= w.round_catalog.read_at_ms
        && w.round_catalog.read_at_ms <= outcome.started_at_ms
        && outcome.started_at_ms <= w.first.started_at_ms
        && w.first.started_at_ms <= w.first.completed_at_ms
        && w.first.completed_at_ms <= w.original_checked_at_ms
        && w.original_checked_at_ms <= w.catalog_after.read_at_ms
        && w.catalog_after.read_at_ms <= w.second.started_at_ms
        && w.second.started_at_ms <= w.second.completed_at_ms
        && w.second.completed_at_ms <= w.identity_after.started_at_ms
        && w.identity_after.completed_at_ms == outcome.checked_at_ms
}

pub fn decode_catalog_observation(
    source: &str,
    limit: u64,
    read_at_ms: u64,
    json: &str,
) -> Result<CatalogObservation, RedisReadError> {
    #[derive(Deserialize)]
    struct Catalog {
        schema_version: u8,
        source: String,
        published_at_ms: u64,
        markets: Vec<Market>,
    }
    #[derive(Deserialize)]
    struct Market {
        outcomes: [Outcome; 2],
    }
    #[derive(Deserialize)]
    struct Outcome {
        asset_id: String,
    }
    let c: Catalog = serde_json::from_str(json).map_err(|e| RedisReadError(e.to_string()))?;
    let observation = CatalogObservation {
        schema_version: c.schema_version,
        source: c.source,
        published_at_ms: c.published_at_ms,
        asset_ids: c
            .markets
            .into_iter()
            .flat_map(|m| m.outcomes)
            .map(|o| o.asset_id)
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect(),
        read_at_ms,
    };
    if !catalog_valid(&observation, source, limit) {
        return Err(RedisReadError(
            "catalog identity, assets or publication is unusable".into(),
        ));
    }
    Ok(observation)
}

impl RedisViewReaderClient {
    pub async fn read_catalog_observation(
        &self,
        source: &str,
        limit: u64,
    ) -> Result<CatalogObservation, RedisReadError> {
        let json = self
            .read_optional_string(&format!("pm:v2:catalog:{source}"), "GET catalog")
            .await?
            .ok_or_else(|| RedisReadError("catalog is absent".into()))?;
        decode_catalog_observation(source, limit, now_ms(), &json)
    }

    pub async fn read_source_identity(
        &self,
        source: &str,
    ) -> Result<SourceIdentityObservation, RedisReadError> {
        let started_at_ms = now_ms();
        let key = format!("pm:v2:producer-epoch:{source}");
        let epoch_before = self
            .query_read(redis::cmd("GET").arg(&key), "GET source epoch")
            .await?;
        let json = self
            .read_optional_string(
                &crate::source_reference_evidence_health_key(source),
                "GET source identity",
            )
            .await?
            .ok_or_else(|| RedisReadError("source identity is absent".into()))?;
        let gate = serde_json::from_str(&json)
            .map_err(|e| RedisReadError(format!("source identity: {e}")))?;
        let epoch_after = self
            .query_read(redis::cmd("GET").arg(&key), "GET source epoch")
            .await?;
        Ok(SourceIdentityObservation {
            epoch_before,
            epoch_after,
            gate,
            started_at_ms,
            completed_at_ms: now_ms(),
        })
    }

    pub async fn read_retirement_asset(
        &self,
        asset: &str,
    ) -> Result<RetirementAssetObservation, RedisReadError> {
        Ok(self
            .read_view_with_lifecycle(asset)
            .await?
            .retirement
            .expect("lifecycle read always captures its observation"))
    }

    /// Attempts this classification once; any absent/changed evidence preserves UNAVAILABLE.
    pub async fn inspect_catalog_retirement(
        &self,
        context: &RetirementRoundContext,
        inspection: &mut ValidationInspection,
    ) -> Result<(), RedisReadError> {
        if inspection.outcome.verdict != Verdict::Unavailable
            || !inspection.rest_book_trusted
            || !only_top_missing(&inspection.outcome.source_errors)
        {
            return Ok(());
        }
        let original = &inspection.outcome;
        let Some(first) = inspection.view_retirement.clone() else {
            return Ok(());
        };
        if !first.live_keys_absent
            || first.lifecycle_pttl_ms <= 0
            || !token_valid(first.lifecycle_token.as_deref(), &context.identity)
            || !identity_valid(
                &context.identity,
                &context.catalog.source,
                original.publication_freshness_limit_ms,
            )
        {
            return Ok(());
        }
        let catalog_after = self
            .read_catalog_observation(
                &context.catalog.source,
                original.publication_freshness_limit_ms,
            )
            .await?;
        let second = self.read_retirement_asset(&original.asset_id).await?;
        let identity_after = self.read_source_identity(&context.catalog.source).await?;
        let mut candidate = original.clone();
        candidate.verdict = Verdict::RaceInconclusive;
        candidate.content_comparison = ContentComparison::NotComparable;
        candidate.severity = Severity::Warning;
        candidate.reason_codes = vec![CATALOG_RETIREMENT_REASON.to_owned()];
        candidate.source_errors.clear();
        candidate.checked_at_ms = identity_after.completed_at_ms;
        candidate.elapsed_ms = candidate.elapsed_ms.saturating_add(
            candidate
                .checked_at_ms
                .saturating_sub(original.checked_at_ms),
        );
        candidate.catalog_retirement = Some(CatalogRetirementWitness {
            schema_version: 1,
            round_catalog: context.catalog.clone(),
            identity_before: context.identity.clone(),
            first,
            catalog_after,
            second,
            identity_after,
            original_checked_at_ms: original.checked_at_ms,
            original_source_errors: original.source_errors.clone(),
        });
        if valid_catalog_retirement(&candidate, &context.catalog.asset_ids) {
            inspection.outcome = candidate;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{HistoryTracker, ReportKind};
    use serde_json::json;

    fn fixture() -> ValidationOutcome {
        serde_json::from_str(include_str!("../tests/fixtures/catalog-retirement-v1.json")).unwrap()
    }

    #[tokio::test]
    async fn explicit_stop_during_retirement_enrichment_keeps_original_unavailable() {
        use std::time::Duration;
        use tokio::io::AsyncReadExt;
        use tokio::net::TcpListener;
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let redis = RedisViewReaderClient::new(
            &format!("redis://{}/", listener.local_addr().unwrap()),
            Duration::from_secs(15),
        )
        .unwrap();
        let mut outcome = fixture();
        let witness = outcome.catalog_retirement.take().unwrap();
        let context = RetirementRoundContext {
            identity: witness.identity_before,
            catalog: witness.round_catalog,
        };
        outcome.verdict = Verdict::Unavailable;
        outcome.reason_codes = vec!["redis_top_missing".into()];
        outcome.source_errors = witness.original_source_errors;
        let original = outcome.clone();
        let mut inspection = ValidationInspection {
            outcome,
            view_retirement: Some(witness.first),
            rest_book_trusted: true,
            view_snapshot_trusted: false,
            view_reference_producer_instance_id: None,
            view_reference_root_causal_seq: None,
            reference_locator_reason: None,
            view_top: None,
            view_snapshot: None,
            rest_book: None,
        };
        let stop = crate::ProofCancellation::default();
        let trigger = stop.clone();
        let (release, hold) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = [0; 1024];
            assert!(stream.read(&mut request).await.unwrap() > 0);
            trigger.request_stop();
            let _ = hold.await;
        });
        let result = tokio::time::timeout(
            Duration::from_secs(3),
            stop.run(redis.inspect_catalog_retirement(&context, &mut inspection)),
        )
        .await
        .unwrap();
        assert!(result.is_none());
        release.send(()).unwrap();
        server.await.unwrap();
        assert_eq!(inspection.outcome, original);
        let mut history = HistoryTracker::new("stopped-enrichment", original.started_at_ms);
        history.begin_round(
            1,
            original.started_at_ms,
            vec![original.asset_id.clone(), "unchecked".into()],
            true,
        );
        let event = history.record(1, inspection.outcome);
        let mut writer = crate::JsonlWriter::new(Vec::new());
        writer.write_record(&event).unwrap();
        let coverage = history.complete_round(1, original.checked_at_ms).unwrap();
        assert!(!coverage.complete);
        assert_eq!(coverage.missing_asset_ids, ["unchecked"]);
        let report = history.summary(original.checked_at_ms, 1, ReportKind::Final);
        assert_eq!(report.counts.unavailable, 1);
        assert!(!report.soak.pass);
        assert!(String::from_utf8(writer.into_inner())
            .unwrap()
            .contains("redis_top_missing"));
    }

    #[test]
    fn retirement_preserves_expected_rows_and_is_never_content_recovery() {
        let race = fixture();
        let assets = vec!["a".to_owned(), "b".to_owned()];
        assert!(valid_catalog_retirement(&race, &assets));
        assert!(!valid_catalog_retirement(&race, &["b".to_owned()]));
        let mut history = HistoryTracker::new("retirement", 99_900);
        let mut dirty = race.clone();
        dirty.verdict = Verdict::ViewDirty;
        dirty.catalog_retirement = None;
        history.begin_round(1, 100_000, assets.clone(), true);
        history.record(1, dirty);
        history.complete_round(1, 100_000);
        history.begin_round(2, 100_004, assets, true);
        let event = history.record(2, race);
        assert!(event.continuity.recovered_from.is_none());
        let mut other = fixture();
        other.asset_id = "b".into();
        other.verdict = Verdict::Exact;
        other.content_comparison = ContentComparison::Exact;
        other.catalog_retirement = None;
        history.record(2, other);
        let coverage = history.complete_round(2, 100_014).unwrap();
        assert!(coverage.complete);
        assert_eq!(coverage.expected_asset_ids, ["a", "b"]);
        assert_eq!(coverage.content_resolved_asset_count, 1);
        assert!(!coverage.all_catalog_assets_content_resolved);
        let summary = history.summary(100_014, 2, ReportKind::Final);
        assert_eq!(summary.counts.view_dirty, 1);
        assert_eq!(summary.counts.race_inconclusive, 1);
        assert_eq!(summary.total_checks, 3);
    }

    #[test]
    fn malformed_stale_readded_or_wrong_producer_retirement_is_rejected() {
        let original = serde_json::to_value(fixture()).unwrap();
        let mutations = [
            ("/catalog_retirement/schema_version", json!(2)),
            ("/catalog_retirement/first/lifecycle_pttl_ms", json!(-1)),
            ("/catalog_retirement/second/lifecycle_pttl_ms", json!(-2)),
            (
                "/catalog_retirement/second/lifecycle_token",
                json!("3:8:producer-1"),
            ),
            ("/catalog_retirement/first/lifecycle_token", json!(null)),
            ("/catalog_retirement/second/live_keys_absent", json!(false)),
            ("/catalog_retirement/identity_after/epoch_after", json!(4)),
            (
                "/catalog_retirement/identity_after/gate/producer_instance_id",
                json!("other"),
            ),
            (
                "/catalog_retirement/identity_after/gate/state",
                json!("invalid"),
            ),
            ("/catalog_retirement/catalog_after/source", json!("other")),
            (
                "/catalog_retirement/catalog_after/asset_ids",
                json!(["a", "b"]),
            ),
            (
                "/catalog_retirement/catalog_after/published_at_ms",
                json!(100_009),
            ),
            (
                "/catalog_retirement/catalog_after/read_at_ms",
                json!(100_011),
            ),
            (
                "/catalog_retirement/original_source_errors/0/stage",
                json!("mget"),
            ),
            ("/checked_at_ms", json!(100_005)),
            ("/publication_freshness_limit_ms", json!(1)),
            ("/verdict", json!("EXACT")),
            ("/content_comparison", json!("EXACT")),
            ("/reason_codes", json!([])),
            ("/catalog_retirement", json!(null)),
        ];
        for (path, value) in mutations {
            let mut altered = original.clone();
            *altered.pointer_mut(path).unwrap() = value;
            let outcome: ValidationOutcome = serde_json::from_value(altered).unwrap();
            assert!(
                !valid_catalog_retirement(&outcome, &["a".into(), "b".into()]),
                "{path}"
            );
        }
    }

    #[test]
    fn shared_overflow_fixtures_are_rejected_by_rust_wire_types() {
        let cases: serde_json::Value = serde_json::from_str(include_str!(
            "../tests/fixtures/catalog-retirement-invalid-integers.json"
        ))
        .unwrap();
        for case in cases.as_array().unwrap() {
            let mut record = serde_json::to_value(fixture()).unwrap();
            for (pointer, value) in case["changes"].as_object().unwrap() {
                *record.pointer_mut(pointer).unwrap() = value.clone();
            }
            assert!(
                serde_json::from_value::<ValidationOutcome>(record).is_err(),
                "{}",
                case["name"]
            );
        }
    }

    #[tokio::test]
    async fn extra_source_errors_and_untrusted_rest_never_attempt_retirement_reads() {
        let redis =
            RedisViewReaderClient::new("redis://127.0.0.1:1", std::time::Duration::from_millis(1))
                .unwrap();
        let witness = fixture().catalog_retirement.unwrap();
        let context = RetirementRoundContext {
            identity: witness.identity_before,
            catalog: witness.round_catalog,
        };
        let mut original = fixture();
        original.verdict = Verdict::Unavailable;
        original.reason_codes = vec!["redis_top_missing".into()];
        original.source_errors = witness.original_source_errors;
        original.catalog_retirement = None;
        let mut inspection = ValidationInspection {
            view_retirement: None,
            outcome: original.clone(),
            view_snapshot_trusted: false,
            rest_book_trusted: false,
            view_reference_producer_instance_id: None,
            view_reference_root_causal_seq: None,
            reference_locator_reason: None,
            view_top: None,
            view_snapshot: None,
            rest_book: None,
        };
        redis
            .inspect_catalog_retirement(&context, &mut inspection)
            .await
            .unwrap();
        assert_eq!(inspection.outcome, original);
        inspection.rest_book_trusted = true;
        inspection.view_retirement = Some(RetirementAssetObservation {
            lifecycle_token: Some("3:7:producer-1".into()),
            lifecycle_pttl_ms: -1,
            live_keys_absent: true,
            started_at_ms: 100_004,
            completed_at_ms: 100_005,
        });
        redis
            .inspect_catalog_retirement(&context, &mut inspection)
            .await
            .unwrap();
        assert_eq!(
            inspection.outcome, original,
            "active expiry must not be explained by a later retirement"
        );
        inspection.outcome.source_errors.push(SourceError {
            source: SourceKind::Rest,
            stage: "get_book".into(),
            message: "failed".into(),
        });
        let original = inspection.outcome.clone();
        redis
            .inspect_catalog_retirement(&context, &mut inspection)
            .await
            .unwrap();
        assert_eq!(inspection.outcome, original);
    }

    #[tokio::test]
    async fn complete_read_protocol_records_retirement_once_and_readd_stays_unavailable() {
        use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
        use tokio::net::TcpListener;
        for readd in [false, true] {
            let time = now_ms();
            let mut outcome = fixture();
            let mut witness = outcome.catalog_retirement.take().unwrap();
            witness.identity_before.started_at_ms = time - 9;
            witness.identity_before.completed_at_ms = time - 8;
            witness.identity_before.gate.published_at_ms = time - 12;
            witness.round_catalog.published_at_ms = time - 10;
            witness.round_catalog.read_at_ms = time - 7;
            let context = RetirementRoundContext {
                identity: witness.identity_before.clone(),
                catalog: witness.round_catalog.clone(),
            };
            outcome.started_at_ms = time - 6;
            outcome.checked_at_ms = time - 5;
            outcome.elapsed_ms = 1;
            outcome.verdict = Verdict::Unavailable;
            outcome.reason_codes = vec!["redis_top_missing".into()];
            outcome.source_errors = witness.original_source_errors;
            let original = outcome.clone();
            let first = RetirementAssetObservation {
                lifecycle_token: Some("3:7:producer-1".into()),
                lifecycle_pttl_ms: 86_400_000,
                live_keys_absent: true,
                started_at_ms: time - 6,
                completed_at_ms: time - 5,
            };
            let mut inspection = ValidationInspection {
                view_retirement: Some(first),
                outcome,
                rest_book_trusted: true,
                view_snapshot_trusted: false,
                view_reference_producer_instance_id: None,
                view_reference_root_causal_seq: None,
                reference_locator_reason: None,
                view_top: None,
                view_snapshot: None,
                rest_book: None,
            };
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let mut gate = witness.identity_before.gate;
            gate.published_at_ms = time - 3;
            let gate_json = serde_json::to_string(&gate).unwrap();
            let catalog_json =
                json!({"schema_version":2,"source":"crypto-hourly","published_at_ms":time - 3,
                "markets":[{"outcomes":[{"asset_id":"b"},{"asset_id":"c"}]}]})
                .to_string();
            let server = tokio::spawn(async move {
                let (stream, _) = listener.accept().await.unwrap();
                let mut reader = BufReader::new(stream);
                let mut epochs = 0;
                let mut commands = Vec::new();
                loop {
                    let mut line = String::new();
                    if reader.read_line(&mut line).await.unwrap() == 0 {
                        break;
                    }
                    let count: usize = line.trim().strip_prefix('*').unwrap().parse().unwrap();
                    let mut args = Vec::new();
                    for _ in 0..count {
                        line.clear();
                        reader.read_line(&mut line).await.unwrap();
                        let length: usize = line.trim().strip_prefix('$').unwrap().parse().unwrap();
                        let mut bytes = vec![0; length + 2];
                        reader.read_exact(&mut bytes).await.unwrap();
                        args.push(String::from_utf8(bytes[..length].to_vec()).unwrap());
                    }
                    let response = match args[0].as_str() {
                        "CLIENT" => "+OK\r\n".to_owned(),
                        "EVAL_RO" => {
                            assert_eq!(args[2], "4");
                            assert!(args[3..].iter().all(|key| key.contains("{asset:a}")));
                            commands.push("asset");
                            let token = if readd {
                                "3:8:producer-1"
                            } else {
                                "3:7:producer-1"
                            };
                            format!(
                                "*5\r\n$-1\r\n$-1\r\n$-1\r\n${}\r\n{token}\r\n:86400000\r\n",
                                token.len()
                            )
                        }
                        "GET" => {
                            let value = if args[1] == "pm:v2:catalog:crypto-hourly" {
                                commands.push("catalog");
                                &catalog_json
                            } else if args[1] == "pm:v2:reference-evidence-health:crypto-hourly" {
                                commands.push("gate");
                                &gate_json
                            } else {
                                assert_eq!(args[1], "pm:v2:producer-epoch:crypto-hourly");
                                epochs += 1;
                                commands.push("epoch");
                                "3"
                            };
                            format!("${}\r\n{value}\r\n", value.len())
                        }
                        other => panic!("unexpected Redis mutation/command: {other}"),
                    };
                    reader
                        .get_mut()
                        .write_all(response.as_bytes())
                        .await
                        .unwrap();
                    if epochs == 2 {
                        break;
                    }
                }
                commands
            });
            let client = RedisViewReaderClient::new(
                &format!("redis://{address}"),
                std::time::Duration::from_secs(2),
            )
            .unwrap();
            client
                .inspect_catalog_retirement(&context, &mut inspection)
                .await
                .unwrap();
            assert_eq!(
                server.await.unwrap(),
                ["catalog", "asset", "epoch", "gate", "epoch"]
            );
            if readd {
                assert_eq!(inspection.outcome, original);
            } else {
                assert!(valid_catalog_retirement(
                    &inspection.outcome,
                    &context.catalog.asset_ids
                ));
                assert!(inspection.outcome.checked_at_ms >= original.checked_at_ms);
                assert_eq!(
                    inspection.outcome.elapsed_ms,
                    1 + inspection.outcome.checked_at_ms - original.checked_at_ms
                );
                assert_eq!(
                    inspection
                        .outcome
                        .catalog_retirement
                        .unwrap()
                        .original_source_errors,
                    original.source_errors
                );
            }
        }
    }
}
