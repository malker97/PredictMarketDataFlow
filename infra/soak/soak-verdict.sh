#!/bin/bash
set -eu

F=${SOAK_VALIDATION_FILE:-/home/zhengmao/soak/validation.jsonl}
OUT=${SOAK_VERDICT_FILE:-/home/zhengmao/soak/SOAK-VERDICT.txt}
START_FILE=${SOAK_START_FILE:-/home/zhengmao/soak/SOAK-START.txt}
RUN_FILE=${SOAK_RUN_ID_FILE:-/home/zhengmao/soak/SOAK-RUN-ID.txt}
START=${SOAK_START_OVERRIDE:-$(head -1 "$START_FILE" 2>/dev/null || echo NOT_STARTED)}
EXPECTED_RUN_ID=${SOAK_EXPECTED_RUN_ID:-$(head -1 "$RUN_FILE" 2>/dev/null || true)}
N=$(wc -l < "$F" 2>/dev/null || echo 0)
CH=${SOAK_CRYPTO_STATUS:-$(systemctl is-active pm-marketdata@crypto-hourly 2>/dev/null || true)}
TH=${SOAK_TEMPERATURE_STATUS:-$(systemctl is-active pm-marketdata@daily-temperature 2>/dev/null || true)}
VD=${SOAK_VALIDATOR_STATUS:-$(systemctl is-active pm-soak-validator 2>/dev/null || true)}
DB=${SOAK_DASHBOARD_STATUS:-$(systemctl is-active pm-dashboard 2>/dev/null || true)}
VPID=${SOAK_VALIDATOR_MAIN_PID:-$(systemctl show -p MainPID --value pm-soak-validator 2>/dev/null || true)}
TMP="${OUT}.tmp.$$"

if python3 - "$F" "$START" "$EXPECTED_RUN_ID" "$N" "$CH" "$TH" "$VD" "$DB" "$VPID" > "$TMP" <<'PY'
import collections
import datetime
import json
import sys
import time

VALID_VERDICTS = {
    "EXACT",
    "REFERENCE_STALE",
    "DRIFT",
    "VIEW_DIRTY",
    "VIEW_STALE",
    "UNAVAILABLE",
    "RACE_INCONCLUSIVE",
}
VALID_CONTENT = {"EXACT", "REFERENCE_STALE", "MISMATCH", "NOT_COMPARABLE"}

(
    path,
    start,
    expected_run_id,
    record_count,
    crypto,
    temperature,
    validator,
    dashboard,
    validator_pid,
) = sys.argv[1:]
verdict_counts = collections.Counter()
content_counts = collections.Counter()
latest_summary = None
latest_summary_index = None
last_validation_index = None
window_record_count = 0
window_validation_count = 0
window_run_ids = set()
malformed_record_count = 0
read_failed = False
window_validations = []
window_sequences = []

start_ms = None
if start != "NOT_STARTED":
    try:
        parsed_start = datetime.datetime.strptime(start, "%Y-%m-%dT%H:%M:%SZ")
        start_ms = int(parsed_start.replace(tzinfo=datetime.timezone.utc).timestamp() * 1000)
    except ValueError:
        pass

try:
    with open(path, "r", encoding="utf-8") as source:
        for index, raw in enumerate(source, start=1):
            if not raw.strip():
                continue
            try:
                record = json.loads(raw)
            except (TypeError, ValueError):
                malformed_record_count += 1
                continue
            if not isinstance(record, dict):
                malformed_record_count += 1
                continue
            record_type = record.get("record_type")
            if record_type == "validation":
                timestamp_ms = record.get("checked_at_ms")
            elif record_type == "summary":
                timestamp_ms = record.get("generated_at_ms")
            else:
                malformed_record_count += 1
                continue
            if type(timestamp_ms) is not int:
                malformed_record_count += 1
                continue
            if start_ms is None or timestamp_ms < start_ms:
                continue
            window_record_count += 1
            run_id = record.get("run_id")
            if isinstance(run_id, str) and run_id:
                window_run_ids.add(run_id)
            else:
                malformed_record_count += 1
            if record_type == "validation":
                window_validation_count += 1
                last_validation_index = index
                verdict = record.get("verdict")
                content = record.get("content_comparison")
                asset_id = record.get("asset_id")
                round_number = record.get("round")
                sequence = record.get("sequence")
                event_id = record.get("event_id")
                if verdict not in VALID_VERDICTS:
                    malformed_record_count += 1
                else:
                    verdict_counts[verdict] += 1
                if content not in VALID_CONTENT:
                    malformed_record_count += 1
                else:
                    content_counts[content] += 1
                validation_schema_valid = (
                    isinstance(run_id, str)
                    and bool(run_id)
                    and isinstance(asset_id, str)
                    and bool(asset_id)
                    and type(round_number) is int
                    and round_number > 0
                    and type(sequence) is int
                    and sequence > 0
                    and event_id == f"{run_id}:{sequence}"
                    and verdict in VALID_VERDICTS
                    and content in VALID_CONTENT
                    and (verdict != "REFERENCE_STALE" or content == "REFERENCE_STALE")
                    and (
                        content != "REFERENCE_STALE"
                        or verdict in {"REFERENCE_STALE", "VIEW_STALE"}
                    )
                )
                if validation_schema_valid:
                    window_validations.append(
                        {
                            "asset_id": asset_id,
                            "round": round_number,
                            "sequence": sequence,
                            "content": content,
                        }
                    )
                    window_sequences.append(sequence)
                else:
                    malformed_record_count += 1
            else:
                latest_summary = record
                latest_summary_index = index
except (OSError, UnicodeError):
    read_failed = True

now_ms = int(time.time() * 1000)
now = datetime.datetime.fromtimestamp(now_ms / 1000, datetime.timezone.utc)
print(f"SOAK VERDICT  (generated {now.strftime('%Y-%m-%dT%H:%M:%SZ')})")
print(f"clean start:  {start}")
print(f"bound run:   {expected_run_id or 'NOT_BOUND'}")
print(
    "services:     "
    f"crypto-hourly={crypto}  daily-temperature={temperature}  "
    f"validator={validator}(pid={validator_pid or 'NA'})  dashboard={dashboard}"
)
print(f"records:      {record_count}")
print(
    f"window records: {window_record_count}  validations={window_validation_count}  "
    f"run_ids={len(window_run_ids)}  malformed={malformed_record_count}"
)
print(
    "EXACT={exact}  REFERENCE_STALE={reference_stale}  VIEW_DIRTY={dirty}  VIEW_STALE={stale}  "
    "RACE_INCONCLUSIVE={race}  UNAVAILABLE={unavailable}".format(
        exact=verdict_counts["EXACT"],
        reference_stale=verdict_counts["REFERENCE_STALE"],
        dirty=verdict_counts["VIEW_DIRTY"],
        stale=verdict_counts["VIEW_STALE"],
        race=verdict_counts["RACE_INCONCLUSIVE"],
        unavailable=verdict_counts["UNAVAILABLE"],
    )
)
print(f"DRIFT={verdict_counts['DRIFT']}")
print(
    "CONTENT_EXACT={exact}  CONTENT_REFERENCE_STALE={reference_stale}  "
    "CONTENT_MISMATCH={mismatch}  "
    "NOT_COMPARABLE={not_comparable}".format(
        exact=content_counts["EXACT"],
        reference_stale=content_counts["REFERENCE_STALE"],
        mismatch=content_counts["MISMATCH"],
        not_comparable=content_counts["NOT_COMPARABLE"],
    )
)

reasons = []
if start != "NOT_STARTED" and start_ms is None:
    reasons.append("soak_start_invalid")
if not expected_run_id:
    reasons.append("soak_run_id_not_bound")
if malformed_record_count > 0:
    reasons.append("malformed_or_unknown_jsonl_record")
if read_failed:
    reasons.append("validation_jsonl_read_failed")
if window_validation_count == 0:
    reasons.append("window_has_no_validations")
if len(window_run_ids) != 1:
    reasons.append("window_does_not_have_exactly_one_validator_run")
if verdict_counts["DRIFT"] != 0:
    reasons.append("window_contains_raw_drift")
if content_counts["MISMATCH"] != 0:
    reasons.append("window_contains_content_mismatch")
if latest_summary is None:
    print("latest summary: unavailable")
    reasons.append("latest_summary_missing")
else:
    generated_at_ms = latest_summary.get("generated_at_ms")
    summary_age_ms = (
        now_ms - generated_at_ms if type(generated_at_ms) is int else None
    )
    summary_fresh = summary_age_ms is not None and 0 <= summary_age_ms <= 120_000
    soak_value = latest_summary.get("soak")
    coverage_value = latest_summary.get("latest_round")
    summary_schema_valid = isinstance(soak_value, dict) and isinstance(
        coverage_value, dict
    )
    soak = soak_value if isinstance(soak_value, dict) else {}
    coverage = coverage_value if isinstance(coverage_value, dict) else {}
    summary_started_at_ms = latest_summary.get("started_at_ms")
    summary_run_id = latest_summary.get("run_id")
    summary_total_checks = latest_summary.get("total_checks")
    summary_rounds_completed = latest_summary.get("rounds_completed")
    summary_counts = latest_summary.get("counts")
    coverage_round = coverage.get("round")
    round_started_at_ms = coverage.get("started_at_ms")
    round_completed_at_ms = coverage.get("completed_at_ms")
    expected_asset_ids = coverage.get("expected_asset_ids")
    expected = coverage.get("expected_asset_count", 0)
    checked = coverage.get("checked_asset_count", 0)
    comparable = coverage.get("content_comparable_asset_count", 0)
    exact = coverage.get("content_exact_asset_count", 0)
    reference_stale = coverage.get("content_reference_stale_asset_count")
    resolved = coverage.get("content_resolved_asset_count")
    mismatch = coverage.get("content_mismatch_asset_count", 0)
    missing_value = coverage.get("missing_asset_ids")
    non_comparable_value = coverage.get("non_comparable_asset_ids")
    reference_stale_assets_value = coverage.get("reference_stale_asset_ids")
    mismatched_assets_value = coverage.get("mismatch_asset_ids")
    duplicate_assets_value = coverage.get("duplicate_asset_ids")
    asset_lists_valid = all(
        isinstance(value, list) and all(isinstance(item, str) for item in value)
        for value in (
            missing_value,
            non_comparable_value,
            reference_stale_assets_value,
            mismatched_assets_value,
            duplicate_assets_value,
        )
    )
    coverage_counts_valid = all(
        type(value) is int and value >= 0
        for value in (
            expected,
            checked,
            comparable,
            exact,
            reference_stale,
            resolved,
            mismatch,
        )
    )
    expected_asset_ids_valid = (
        isinstance(expected_asset_ids, list)
        and all(isinstance(item, str) and item for item in expected_asset_ids)
        and len(set(expected_asset_ids)) == len(expected_asset_ids)
    )
    missing = missing_value if asset_lists_valid else []
    non_comparable = (
        non_comparable_value if asset_lists_valid else []
    )
    reference_stale_assets = (
        reference_stale_assets_value if asset_lists_valid else []
    )
    mismatched_assets = (
        mismatched_assets_value if asset_lists_valid else []
    )
    duplicate_assets = duplicate_assets_value if asset_lists_valid else []
    coverage_ok = (
        summary_schema_valid
        and asset_lists_valid
        and coverage_counts_valid
        and expected_asset_ids_valid
        and coverage.get("catalog_refresh_succeeded") is True
        and coverage.get("complete") is True
        and coverage.get("all_catalog_assets_content_comparable") is True
        and coverage.get("all_catalog_assets_content_resolved") is True
        and expected > 0
        and len(expected_asset_ids) == expected
        and checked == expected
        and comparable == expected
        and resolved == expected
        and resolved == exact + reference_stale
        and comparable == resolved + mismatch
        and reference_stale == len(reference_stale_assets)
        and mismatch == 0
        and not missing
        and not non_comparable
        and not mismatched_assets
        and not duplicate_assets
        and len(set(reference_stale_assets)) == len(reference_stale_assets)
        and set(reference_stale_assets).issubset(set(expected_asset_ids))
    )
    summary_covers_tail = (
        latest_summary_index is not None
        and last_validation_index is not None
        and latest_summary_index > last_validation_index
    )
    summary_belongs_to_window = (
        start_ms is not None
        and type(summary_started_at_ms) is int
        and summary_started_at_ms >= start_ms
        and summary_started_at_ms - start_ms <= 120_000
        and type(round_completed_at_ms) is int
        and round_completed_at_ms >= start_ms
        and isinstance(summary_run_id, str)
        and summary_run_id == expected_run_id
        and window_run_ids == {summary_run_id}
    )
    round_is_fresh_and_ordered = (
        type(coverage_round) is int
        and coverage_round > 0
        and type(round_started_at_ms) is int
        and type(round_completed_at_ms) is int
        and type(generated_at_ms) is int
        and type(summary_started_at_ms) is int
        and summary_started_at_ms <= round_started_at_ms
        and round_started_at_ms <= round_completed_at_ms
        and round_completed_at_ms <= generated_at_ms
        and generated_at_ms <= now_ms
        and now_ms - round_completed_at_ms <= 120_000
    )
    latest_round_validations = [
        validation
        for validation in window_validations
        if validation["round"] == coverage_round
    ]
    latest_round_raw_assets = [
        validation["asset_id"] for validation in latest_round_validations
    ]
    latest_round_raw_exact = [
        validation["asset_id"]
        for validation in latest_round_validations
        if validation["content"] == "EXACT"
    ]
    latest_round_raw_reference_stale = [
        validation["asset_id"]
        for validation in latest_round_validations
        if validation["content"] == "REFERENCE_STALE"
    ]
    raw_round_reconciled = (
        expected_asset_ids_valid
        and type(coverage_round) is int
        and bool(window_validations)
        and max(validation["round"] for validation in window_validations)
        == coverage_round
        and collections.Counter(latest_round_raw_assets)
        == collections.Counter(expected_asset_ids)
        and all(
            validation["content"] in {"EXACT", "REFERENCE_STALE"}
            for validation in latest_round_validations
        )
        and len(latest_round_raw_exact) == exact
        and len(latest_round_raw_reference_stale) == reference_stale
        and collections.Counter(latest_round_raw_reference_stale)
        == collections.Counter(reference_stale_assets)
        and len(latest_round_validations) == resolved
    )
    expected_summary_counts = {
        "exact": verdict_counts["EXACT"],
        "reference_stale": verdict_counts["REFERENCE_STALE"],
        "drift": verdict_counts["DRIFT"],
        "view_dirty": verdict_counts["VIEW_DIRTY"],
        "view_stale": verdict_counts["VIEW_STALE"],
        "unavailable": verdict_counts["UNAVAILABLE"],
        "race_inconclusive": verdict_counts["RACE_INCONCLUSIVE"],
    }
    summary_counts_reconciled = (
        isinstance(summary_counts, dict)
        and all(
            type(summary_counts.get(key)) is int
            and summary_counts.get(key) == value
            for key, value in expected_summary_counts.items()
        )
        and type(summary_total_checks) is int
        and summary_total_checks == window_validation_count
        and len(window_validations) == window_validation_count
        and window_sequences == list(range(1, window_validation_count + 1))
        and type(summary_rounds_completed) is int
        and summary_rounds_completed == coverage_round
    )
    try:
        current_validator_pid = int(validator_pid)
    except ValueError:
        current_validator_pid = 0
    summary_matches_current_process = (
        current_validator_pid > 0
        and type(summary_started_at_ms) is int
        and summary_run_id == f"{summary_started_at_ms}-{current_validator_pid}"
    )
    strict_soak_valid = (
        type(soak.get("non_resync_true_drift_count")) is int
        and soak.get("non_resync_true_drift_count") == 0
        and soak.get("drift_free") is True
        and soak.get("pass") is True
    )
    print(
        "latest summary: age_ms={age}  non_resync_true_drift_count={drift}  "
        "drift_free={drift_free}  soak.pass={soak_pass}".format(
            age=summary_age_ms if summary_age_ms is not None else "NA",
            drift=soak.get("non_resync_true_drift_count", "NA"),
            drift_free=soak.get("drift_free", False),
            soak_pass=soak.get("pass", False),
        )
    )
    print(
        "latest round: round={round}  catalog_ok={catalog}  expected={expected}  "
        "checked={checked}  comparable={comparable}  exact={exact}  "
        "reference_stale={reference_stale}  resolved={resolved}  mismatch={mismatch}".format(
            round=coverage.get("round", "NA"),
            catalog=coverage.get("catalog_refresh_succeeded", False),
            expected=expected,
            checked=checked,
            comparable=comparable,
            exact=exact,
            reference_stale=reference_stale,
            resolved=resolved,
            mismatch=mismatch,
        )
    )
    print("missing assets: " + (",".join(missing) if missing else "-"))
    print(
        "non-comparable assets: "
        + (",".join(non_comparable) if non_comparable else "-")
    )
    print(
        "reference-stale assets: "
        + (",".join(reference_stale_assets) if reference_stale_assets else "-")
    )
    print(
        "mismatched assets: "
        + (",".join(mismatched_assets) if mismatched_assets else "-")
    )
    print(
        "duplicate assets: "
        + (",".join(duplicate_assets) if duplicate_assets else "-")
    )
    print(
        "raw reconciliation: round_events={events}  sequence_contiguous={sequence}  "
        "summary_counts_match={counts}".format(
            events=len(latest_round_validations),
            sequence=window_sequences
            == list(range(1, window_validation_count + 1)),
            counts=summary_counts_reconciled,
        )
    )
    if not summary_fresh:
        reasons.append("latest_summary_stale_or_future")
    if not summary_covers_tail:
        reasons.append("latest_summary_does_not_cover_jsonl_tail")
    if not summary_belongs_to_window:
        reasons.append("latest_summary_not_bound_to_current_window")
    if not round_is_fresh_and_ordered:
        reasons.append("latest_catalog_round_stale_or_temporally_invalid")
    if not raw_round_reconciled:
        reasons.append("latest_catalog_round_not_reconciled_to_raw_events")
    if not summary_counts_reconciled:
        reasons.append("summary_not_reconciled_to_raw_history")
    if not summary_matches_current_process:
        reasons.append("latest_summary_not_from_current_validator_process")
    if not coverage_ok:
        reasons.append("latest_catalog_round_not_all_content_resolved")
    if not strict_soak_valid:
        reasons.append("strict_soak_assessment_failed")

if crypto != "active":
    reasons.append("crypto_hourly_not_active")
if temperature != "inactive":
    reasons.append("daily_temperature_not_inactive")
if validator != "active":
    reasons.append("validator_not_active")
if dashboard != "active":
    reasons.append("dashboard_not_active")

if start == "NOT_STARTED":
    print("RESULT: STABILIZING (24h clock not started)")
elif reasons:
    print("review reasons: " + ",".join(reasons))
    print("RESULT: REVIEW")
else:
    print("RESULT: PASS-SO-FAR (latest catalog round is complete and content-resolved)")
PY
then
    :
else
    GENERATED_AT=$(date -u +%Y-%m-%dT%H:%M:%SZ)
    {
        printf 'SOAK VERDICT  (generated %s)\n' "$GENERATED_AT"
        printf 'clean start:  %s\n' "$START"
        printf 'bound run:   %s\n' "${EXPECTED_RUN_ID:-NOT_BOUND}"
        printf 'review reasons: verdict_generation_failed\n'
        printf 'RESULT: REVIEW\n'
    } > "$TMP"
fi

mv "$TMP" "$OUT"
