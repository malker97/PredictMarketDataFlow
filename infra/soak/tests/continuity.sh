#!/bin/bash
set -eu

REPO_ROOT=$(cd "$(dirname "$0")/../../.." && pwd)
TEST_TMP=$(mktemp -d "${TMPDIR:-/tmp}/pm-soak-continuity.XXXXXX")
TEST_TMP=$(cd "$TEST_TMP" && pwd -P)
trap 'rm -rf "$TEST_TMP"' EXIT
export SOAK_TEST_ROOT="$TEST_TMP"

START=2026-07-24T13:52:41Z
START_MS=1784901161000
MARKETDATA_START_MS=1784900705000
MARKETDATA_PID=31965
MARKETDATA_MONOTONIC=123456789
MARKETDATA_INVOCATION=0123456789abcdef0123456789abcdef
HOST_BOOT_ID=a4603a04-eed6-4b45-bede-89b5a995e7f4
MARKETDATA_SHA=aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa
RELEASE_MANIFEST_SHA=bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb
JOURNAL_ANCHOR_CURSOR='s=test;i=1;b=test;m=1;t=1;x=test'
JOURNAL_ANCHOR_REALTIME_US=1784901160990000
BOUND_AT_MS=1784901600000
PROOF_FILE="$TEST_TMP/proof.json"
BREACH_FILE="$TEST_TMP/breach.json"
VALIDATION_FILE="$TEST_TMP/validation.jsonl"
REFERENCE_FILE="$TEST_TMP/reference-fork.jsonl"
VERDICT_FILE="$TEST_TMP/verdict.txt"
HEALTH_FILE="$TEST_TMP/health.jsonl"
NOW_MS=$(($(date +%s) * 1000))
jq -cn \
    --arg run_id "1784901161061-33098" \
    --argjson checked_at_ms "$((NOW_MS - 1000))" \
    '{record_type: "validation", checked_at_ms: $checked_at_ms, run_id: $run_id,
      asset_id: "asset-a", round: 1, sequence: 1, event_id: ($run_id + ":1"),
      verdict: "EXACT", content_comparison: "EXACT"}' > "$VALIDATION_FILE"
jq -cn \
    --arg run_id "1784901161061-33098" \
    --argjson generated_at_ms "$NOW_MS" \
    --argjson round_started_at_ms "$((NOW_MS - 2000))" \
    --argjson round_completed_at_ms "$((NOW_MS - 500))" \
    '{record_type: "summary", report_kind: "PERIODIC",
      generated_at_ms: $generated_at_ms,
      started_at_ms: 1784901161061, run_id: $run_id, total_checks: 1,
      rounds_completed: 1,
      counts: {exact: 1, reference_stale: 0, drift: 0, view_dirty: 0,
               view_stale: 0, unavailable: 0, race_inconclusive: 0},
      soak: {non_resync_true_drift_count: 0, drift_free: true, pass: true},
      latest_round: {
        round: 1, started_at_ms: $round_started_at_ms,
        completed_at_ms: $round_completed_at_ms,
        catalog_refresh_succeeded: true, complete: true,
        all_catalog_assets_content_comparable: true,
        all_catalog_assets_content_resolved: true,
        expected_asset_ids: ["asset-a"], expected_asset_count: 1,
        checked_asset_count: 1, content_comparable_asset_count: 1,
        content_exact_asset_count: 1, content_reference_stale_asset_count: 0,
        content_resolved_asset_count: 1, content_mismatch_asset_count: 0,
        missing_asset_ids: [], non_comparable_asset_ids: [],
        reference_stale_asset_ids: [], mismatch_asset_ids: [],
        duplicate_asset_ids: []
      }}' >> "$VALIDATION_FILE"
jq -cn \
    --arg run_id "1784901161061-33098" \
    --argjson generated_at_ms "$NOW_MS" \
    '{record_type: "reference_fork_summary", schema_version: 5,
      report_kind: "PERIODIC", run_id: $run_id,
      started_at_ms: 1784901161061,
      generated_at_ms: $generated_at_ms,
      raw_summary_generated_at_ms: $generated_at_ms,
      counts: {candidates: 0, reconciled: 0,
               reconciled_upstream_reference_fork: 0,
               reconciled_expired_authorized_prefix: 0, pending: 0,
               invalid: 0, unresolved: 0},
      acceptance_v2: {
        criterion: "effective_non_resync_true_drift_count == 0 after independently proven upstream-reference-fork or expired-authorized-prefix reconciliation, no pending/invalid/unresolved candidate, and latest catalog round is content-resolved",
        raw_non_resync_true_drift_count: 0,
        reconciled_reference_fork_count: 0,
        reconciled_upstream_reference_fork_count: 0,
        reconciled_expired_authorized_prefix_count: 0,
        effective_non_resync_true_drift_count: 0,
        pending_reference_fork_count: 0,
        invalid_reference_fork_count: 0,
        unresolved_reference_fork_count: 0,
        raw_summary_bound: true,
        pass: true
      }}' > "$REFERENCE_FILE"

write_proof() {
    jq -n \
        --arg soak_start "$START" \
        --arg host_boot_id "$HOST_BOOT_ID" \
        --arg validator_run_id "1784901161061-33098" \
        --arg invocation_id "$MARKETDATA_INVOCATION" \
        --arg binary_sha256 "$MARKETDATA_SHA" \
        --arg release_manifest_sha256 "$RELEASE_MANIFEST_SHA" \
        --arg journal_anchor_cursor "$JOURNAL_ANCHOR_CURSOR" \
        --argjson main_pid "$MARKETDATA_PID" \
        --argjson active_enter_epoch_ms "$MARKETDATA_START_MS" \
        --argjson active_enter_monotonic "$MARKETDATA_MONOTONIC" \
        '{
            schema_version: 1,
            host_boot_id: $host_boot_id,
            unit: "pm-marketdata@crypto-hourly.service",
            soak_start: $soak_start,
            validator_run_id: $validator_run_id,
            bound_at: "2026-07-24T14:00:00Z",
            bound_at_epoch_ms: 1784901600000,
            capture_mode: "backfill",
            release: "/home/zhengmao/releases/test",
            main_pid: $main_pid,
            invocation_id: $invocation_id,
            active_enter_timestamp: "Fri 2026-07-24 13:45:05 UTC",
            active_enter_epoch_ms: $active_enter_epoch_ms,
            active_enter_monotonic: $active_enter_monotonic,
            n_restarts: 0,
            binary_path: "/usr/local/bin/pm-marketdata",
            binary_sha256: $binary_sha256,
            release_manifest_path: "/home/zhengmao/releases/test/MANIFEST.txt",
            release_manifest_sha256: $release_manifest_sha256,
            release_binary_path: "/home/zhengmao/releases/test/bin/pm-marketdata",
            release_binary_sha256: $binary_sha256,
            journal_anchor_cursor: $journal_anchor_cursor,
            journal_anchor_realtime_us: 1784901160990000,
            journal_audited_from: $soak_start,
            journal_audited_through: "2026-07-24T14:00:00Z",
            journal_audited_through_epoch_ms: 1784901600000,
            journal_visibility_witness: true,
            daily_temperature_journal_entries_at_bind: 0
        }' > "$PROOF_FILE"
}

run_verdict() {
    env \
        SOAK_TEST_MODE=1 \
        SOAK_VALIDATION_FILE="$VALIDATION_FILE" \
        SOAK_REFERENCE_FORK_FILE="$REFERENCE_FILE" \
        SOAK_VERDICT_FILE="$VERDICT_FILE" \
        SOAK_START_OVERRIDE="$START" \
        SOAK_EXPECTED_RUN_ID="1784901161061-33098" \
        SOAK_MARKETDATA_PROOF_FILE="$PROOF_FILE" \
        SOAK_CONTINUITY_BREACH_FILE="$BREACH_FILE" \
        SOAK_CRYPTO_STATUS=active \
        SOAK_HOST_BOOT_ID="$HOST_BOOT_ID" \
        SOAK_TEMPERATURE_STATUS=inactive \
        SOAK_VALIDATOR_STATUS=active \
        SOAK_DASHBOARD_STATUS=active \
        SOAK_VALIDATOR_MAIN_PID=33098 \
        SOAK_MARKETDATA_MAIN_PID="$MARKETDATA_PID" \
        SOAK_MARKETDATA_INVOCATION_ID="$MARKETDATA_INVOCATION" \
        SOAK_MARKETDATA_ACTIVE_ENTER_EPOCH_MS="$MARKETDATA_START_MS" \
        SOAK_MARKETDATA_ACTIVE_ENTER_MONOTONIC="$MARKETDATA_MONOTONIC" \
        SOAK_MARKETDATA_NRESTARTS=0 \
        SOAK_MARKETDATA_BINARY_SHA256="$MARKETDATA_SHA" \
        SOAK_RELEASE_MANIFEST_SHA256="$RELEASE_MANIFEST_SHA" \
        SOAK_RELEASE_BINARY_SHA256="$MARKETDATA_SHA" \
        SOAK_DAILY_TEMPERATURE_JOURNAL_COUNT=0 \
        SOAK_JOURNAL_VISIBILITY_OK=1 \
        "$@" \
        "$REPO_ROOT/infra/soak/soak-verdict.sh"
}

run_verdict_with_failed_journal() {
    env \
        SOAK_TEST_MODE=1 \
        SOAK_VALIDATION_FILE="$VALIDATION_FILE" \
        SOAK_REFERENCE_FORK_FILE="$REFERENCE_FILE" \
        SOAK_VERDICT_FILE="$VERDICT_FILE" \
        SOAK_START_OVERRIDE="$START" \
        SOAK_EXPECTED_RUN_ID="1784901161061-33098" \
        SOAK_MARKETDATA_PROOF_FILE="$PROOF_FILE" \
        SOAK_CONTINUITY_BREACH_FILE="$BREACH_FILE" \
        SOAK_CRYPTO_STATUS=active \
        SOAK_HOST_BOOT_ID="$HOST_BOOT_ID" \
        SOAK_TEMPERATURE_STATUS=inactive \
        SOAK_VALIDATOR_STATUS=active \
        SOAK_DASHBOARD_STATUS=active \
        SOAK_VALIDATOR_MAIN_PID=33098 \
        SOAK_MARKETDATA_MAIN_PID="$MARKETDATA_PID" \
        SOAK_MARKETDATA_INVOCATION_ID="$MARKETDATA_INVOCATION" \
        SOAK_MARKETDATA_ACTIVE_ENTER_EPOCH_MS="$MARKETDATA_START_MS" \
        SOAK_MARKETDATA_ACTIVE_ENTER_MONOTONIC="$MARKETDATA_MONOTONIC" \
        SOAK_MARKETDATA_NRESTARTS=0 \
        SOAK_MARKETDATA_BINARY_SHA256="$MARKETDATA_SHA" \
        SOAK_RELEASE_MANIFEST_SHA256="$RELEASE_MANIFEST_SHA" \
        SOAK_RELEASE_BINARY_SHA256="$MARKETDATA_SHA" \
        SOAK_JOURNALCTL_BIN=/usr/bin/false \
        "$REPO_ROOT/infra/soak/soak-verdict.sh"
}

run_health() {
    health_output=$1
    health_proof=$2
    health_breach=$3
    shift 3
    env \
        SOAK_TEST_MODE=1 \
        SOAK_HEALTH_LOG_FILE="$health_output" \
        SOAK_START_OVERRIDE="$START" \
        SOAK_MARKETDATA_PROOF_FILE="$health_proof" \
        SOAK_CONTINUITY_BREACH_FILE="$health_breach" \
        SOAK_EXPECTED_RUN_ID=1784901161061-33098 \
        SOAK_HEALTH_JSON_OVERRIDE='{"source":"crypto-hourly","asset_count":28}' \
        SOAK_TS_OVERRIDE=2026-07-24T14:00:00Z \
        SOAK_CRYPTO_STATUS=active \
        SOAK_HOST_BOOT_ID="$HOST_BOOT_ID" \
        SOAK_TEMPERATURE_STATUS=inactive \
        SOAK_MARKETDATA_MAIN_PID="$MARKETDATA_PID" \
        SOAK_MARKETDATA_INVOCATION_ID="$MARKETDATA_INVOCATION" \
        SOAK_MARKETDATA_ACTIVE_ENTER_MONOTONIC="$MARKETDATA_MONOTONIC" \
        SOAK_MARKETDATA_NRESTARTS=0 \
        SOAK_MARKETDATA_BINARY_SHA256="$MARKETDATA_SHA" \
        SOAK_RELEASE_MANIFEST_SHA256="$RELEASE_MANIFEST_SHA" \
        SOAK_RELEASE_BINARY_SHA256="$MARKETDATA_SHA" \
        SOAK_DAILY_TEMPERATURE_JOURNAL_COUNT=0 \
        SOAK_JOURNAL_VISIBILITY_OK=1 \
        "$@" \
        "$REPO_ROOT/infra/soak/health-snapshot.sh"
}

assert_has_reason() {
    if ! grep -q "$1" "$VERDICT_FILE"; then
        printf 'expected verdict reason: %s\n' "$1" >&2
        cat "$VERDICT_FILE" >&2
        exit 1
    fi
}

assert_lacks_reason() {
    if grep -q "$1" "$VERDICT_FILE"; then
        printf 'unexpected verdict reason: %s\n' "$1" >&2
        cat "$VERDICT_FILE" >&2
        exit 1
    fi
}

write_proof
run_verdict
grep -q '^RESULT: PASS-SO-FAR' "$VERDICT_FILE"
assert_lacks_reason marketdata_continuity_proof
assert_lacks_reason marketdata_main_pid_changed
assert_lacks_reason marketdata_invocation_changed
assert_lacks_reason marketdata_active_enter_changed
assert_lacks_reason marketdata_restart_count_changed
assert_lacks_reason marketdata_binary_hash_changed
assert_lacks_reason daily_temperature_ran_during_window

BASE_VALIDATION_FILE="$TEST_TMP/base-validation.jsonl"
BASE_REFERENCE_FILE="$TEST_TMP/base-reference-fork.jsonl"
cp "$VALIDATION_FILE" "$BASE_VALIDATION_FILE"
cp "$REFERENCE_FILE" "$BASE_REFERENCE_FILE"

# A retirement race keeps its original expected row and cannot make coverage pass.
RETIREMENT_FILE="$TEST_TMP/retirement-validation.jsonl"
python3 - "$REPO_ROOT" "$BASE_VALIDATION_FILE" "$RETIREMENT_FILE" <<'PYRETIRE'
import json
import pathlib
import sys
root, source, target = map(pathlib.Path, sys.argv[1:])
rows = [json.loads(line) for line in source.read_text().splitlines()]
record = json.loads((root / "crates/pm-validator/tests/fixtures/catalog-retirement-v1.json").read_text())
offset = rows[0]["checked_at_ms"] - record["checked_at_ms"]
def adjust(value):
    if isinstance(value, dict):
        return {k: v + offset if k.endswith("_at_ms") and type(v) is int else adjust(v) for k, v in value.items()}
    if isinstance(value, list):
        return [adjust(v) for v in value]
    return value
record = adjust(record)
record["rest_timestamp"] = str(int(record["rest_timestamp"]) + offset)
record["asset_id"] = "asset-a"
record["catalog_retirement"]["round_catalog"]["asset_ids"] = ["asset-a"]
rows[0].update(record)
rows[1]["counts"].update(exact=0, race_inconclusive=1)
rows[1]["latest_round"].update(all_catalog_assets_content_comparable=False,
    all_catalog_assets_content_resolved=False, content_comparable_asset_count=0,
    content_exact_asset_count=0, content_resolved_asset_count=0,
    non_comparable_asset_ids=["asset-a"])
rows[1]["soak"]["pass"] = False
target.write_text("".join(json.dumps(row) + "\n" for row in rows))
PYRETIRE
run_verdict SOAK_VALIDATION_FILE="$RETIREMENT_FILE"
assert_lacks_reason malformed_or_unknown_jsonl_record
grep -q '^RESULT: REVIEW' "$VERDICT_FILE"
grep -q 'RACE_INCONCLUSIVE=1  UNAVAILABLE=0' "$VERDICT_FILE"
INVALID_RETIREMENT_FILE="$TEST_TMP/invalid-retirement-validation.jsonl"
jq -c 'if .record_type == "validation" then
    .catalog_retirement.second.lifecycle_token = "3:8:producer-1" else . end' \
    "$RETIREMENT_FILE" > "$INVALID_RETIREMENT_FILE"
run_verdict SOAK_VALIDATION_FILE="$INVALID_RETIREMENT_FILE"
assert_has_reason malformed_or_unknown_jsonl_record
jq -c 'if .record_type == "summary" then
    .latest_round.expected_asset_ids = ["other"] else . end' \
    "$RETIREMENT_FILE" > "$INVALID_RETIREMENT_FILE"
run_verdict SOAK_VALIDATION_FILE="$INVALID_RETIREMENT_FILE"
assert_has_reason malformed_or_unknown_jsonl_record

REFERENCE_EVIDENCE_DIR="$TEST_TMP/reference-evidence"
REFERENCE_RAW_FILE="$REFERENCE_EVIDENCE_DIR/crypto-hourly.jsonl"
REFERENCE_INDEX_FILE="$REFERENCE_EVIDENCE_DIR/crypto-hourly.jsonl.index.jsonl"
REFERENCE_JOURNAL_FILE="$REFERENCE_EVIDENCE_DIR/crypto-hourly.reference-journal-v1.jsonl"

write_reference_evidence_files() {
    mkdir -p "$REFERENCE_EVIDENCE_DIR"
    printf '{"raw":1}\n{"raw":2}\n{"raw":3}\n' > "$REFERENCE_RAW_FILE"
    printf '{"index":1}\n{"index":2}\n{"index":3}\n' > "$REFERENCE_INDEX_FILE"
    jq -cn 'range(1;4) | {schema_version:1, run_id:"producer-a", causal_seq:.,
        asset_id:"asset-a", condition_id:"condition-a"}' > "$REFERENCE_JOURNAL_FILE"
}

prefix_witness_json() {
    python3 - "$1" "${2:-1}" <<'PY'
import hashlib
import json
import os
import sys

path = sys.argv[1]
with open(path, "rb") as source:
    data = source.read()
metadata = os.stat(path)
start_line = int(sys.argv[2])
start = sum(len(line) for line in data.splitlines(keepends=True)[:start_line - 1])
digest = hashlib.sha256(data[start:]).hexdigest()
print(json.dumps({
    "first_device": metadata.st_dev,
    "first_inode": metadata.st_ino,
    "second_device": metadata.st_dev,
    "second_inode": metadata.st_ino,
    "range_start": start,
    "raw_start_line": start_line if os.path.basename(path).startswith("crypto-hourly.jsonl") and ".index." not in path else 0,
    "range_end_exclusive": len(data),
    "first_file_len": len(data),
    "second_file_len": len(data),
    "range_records": data[start:].count(b"\n"),
    "first_range_sha256": digest,
    "second_range_sha256": digest,
}, separators=(",", ":")))
PY
}

write_reconciled_reference_fork_fixture() {
    drift_checked_at_ms=$((NOW_MS - 4000))
    candidate_snapshot_published_at_ms=$((drift_checked_at_ms - 100))
    exact_checked_at_ms=$((NOW_MS - 2000))
    fence_started_at_ms=$((NOW_MS - 1900))
    evidence_published_at_ms=$((NOW_MS - 1800))
    gate_first_published_at_ms=$((NOW_MS - 1700))
    gate_second_published_at_ms=$((NOW_MS - 1600))
    evidence_verified_at_ms=$((NOW_MS - 1550))
    write_reference_evidence_files
    raw_prefix=$(prefix_witness_json "$REFERENCE_RAW_FILE")
    index_prefix=$(prefix_witness_json "$REFERENCE_INDEX_FILE")
    journal_range=$(prefix_witness_json "$REFERENCE_JOURNAL_FILE")
    jq -cn \
        --arg run_id "1784901161061-33098" \
        --argjson checked_at_ms "$drift_checked_at_ms" \
        --argjson candidate_snapshot_published_at_ms "$candidate_snapshot_published_at_ms" \
        '{record_type: "validation", checked_at_ms: $checked_at_ms,
          run_id: $run_id, asset_id: "asset-a", round: 1, sequence: 1,
          event_id: ($run_id + ":1"), verdict: "DRIFT",
          content_comparison: "MISMATCH", view_timestamp: "100",
          rest_timestamp: "100", view_version: 7,
          view_snapshot_published_at_ms: $candidate_snapshot_published_at_ms,
          hashes: {view_top_hash: "2222222222222222222222222222222222222222",
                   view_snapshot_hash: "2222222222222222222222222222222222222222",
                   rest_reported_hash: "52c574b0ac1d1c9f2d7ddd89cc4dd43480aab163",
                   rest_calculated_hash: "52c574b0ac1d1c9f2d7ddd89cc4dd43480aab163",
                   view_top_snapshot_match: true,
                   rest_reported_calculated_match: true,
                   all_three_match: false}}' > "$VALIDATION_FILE"
    jq -cn \
        --arg run_id "1784901161061-33098" \
        --argjson checked_at_ms "$exact_checked_at_ms" \
        '{record_type: "validation", checked_at_ms: $checked_at_ms,
          run_id: $run_id, asset_id: "asset-a", round: 2, sequence: 2,
          event_id: ($run_id + ":2"), verdict: "EXACT",
          content_comparison: "EXACT", view_timestamp: "101",
          rest_timestamp: "101", view_version: 8,
          hashes: {view_top_hash: "e3826e3c16c0aa0ac1fb042caf0d2dd59faf682d",
                   view_snapshot_hash: "e3826e3c16c0aa0ac1fb042caf0d2dd59faf682d",
                   rest_reported_hash: "e3826e3c16c0aa0ac1fb042caf0d2dd59faf682d",
                   rest_calculated_hash: "e3826e3c16c0aa0ac1fb042caf0d2dd59faf682d",
                   view_top_snapshot_match: true,
                   rest_reported_calculated_match: true,
                   all_three_match: true}}' >> "$VALIDATION_FILE"
    jq -cn \
        --arg run_id "1784901161061-33098" \
        --argjson generated_at_ms "$NOW_MS" \
        --argjson round_started_at_ms "$((NOW_MS - 2500))" \
        --argjson round_completed_at_ms "$((NOW_MS - 1000))" \
        '{record_type: "summary", report_kind: "PERIODIC",
          generated_at_ms: $generated_at_ms, started_at_ms: 1784901161061,
          run_id: $run_id, total_checks: 2, rounds_completed: 2,
          counts: {exact: 1, reference_stale: 0, drift: 1, view_dirty: 0,
                   view_stale: 0, unavailable: 0, race_inconclusive: 0},
          soak: {non_resync_true_drift_count: 1, drift_free: false, pass: false},
          latest_round: {
            round: 2, started_at_ms: $round_started_at_ms,
            completed_at_ms: $round_completed_at_ms,
            catalog_refresh_succeeded: true, complete: true,
            all_catalog_assets_content_comparable: true,
            all_catalog_assets_content_resolved: true,
            expected_asset_ids: ["asset-a"], expected_asset_count: 1,
            checked_asset_count: 1, content_comparable_asset_count: 1,
            content_exact_asset_count: 1,
            content_reference_stale_asset_count: 0,
            content_resolved_asset_count: 1, content_mismatch_asset_count: 0,
            missing_asset_ids: [], non_comparable_asset_ids: [],
            reference_stale_asset_ids: [], mismatch_asset_ids: [],
            duplicate_asset_ids: []
          }}' >> "$VALIDATION_FILE"
    jq -cn \
        --arg run_id "1784901161061-33098" \
        --argjson checked_at_ms "$drift_checked_at_ms" \
        --argjson candidate_snapshot_published_at_ms "$candidate_snapshot_published_at_ms" \
        --argjson created_at_ms "$((NOW_MS - 3500))" \
        '{record_type: "reference_fork_candidate", schema_version: 5,
          run_id: $run_id, candidate_id: ($run_id + ":reference-fork-candidate:1"),
          created_at_ms: $created_at_ms, original_event_id: ($run_id + ":1"),
          original_sequence: 1, original_round: 1, asset_id: "asset-a",
          condition_id: "condition-a", exchange_timestamp: "100",
          reference_producer_instance_id: "producer-a",
          reference_root_causal_seq: 1,
          status: "PENDING", inspection: {
            outcome: {asset_id: "asset-a", checked_at_ms: $checked_at_ms,
                      verdict: "DRIFT", content_comparison: "MISMATCH",
                      view_timestamp: "100", rest_timestamp: "100",
                      view_version: 7,
                      view_snapshot_published_at_ms: $candidate_snapshot_published_at_ms,
                      hashes: {view_top_hash: "2222222222222222222222222222222222222222",
                               view_snapshot_hash: "2222222222222222222222222222222222222222",
                               rest_reported_hash: "52c574b0ac1d1c9f2d7ddd89cc4dd43480aab163",
                               rest_calculated_hash: "52c574b0ac1d1c9f2d7ddd89cc4dd43480aab163",
                               view_top_snapshot_match: true,
                               rest_reported_calculated_match: true,
                               all_three_match: false}},
            view_snapshot_trusted: true, rest_book_trusted: true,
            view_reference_producer_instance_id: "producer-a",
            view_reference_root_causal_seq: 1,
            view_top: {asset_id: "asset-a", condition_id: "condition-a",
                       timestamp: "100", view_version: 7,
                       last_verified_hash: "2222222222222222222222222222222222222222"},
            view_snapshot: {asset_id: "asset-a", condition_id: "condition-a",
                            timestamp: "100", view_version: 7,
                            published_at_ms: $candidate_snapshot_published_at_ms,
                            last_verified_hash: "2222222222222222222222222222222222222222",
                            verified_ws_hash_chain: [
                              {timestamp: "100", hash: "2222222222222222222222222222222222222222"}
                            ]},
            rest_book: {asset_id: "asset-a", market: "condition-a",
                        timestamp: "100",
                        hash: "52c574b0ac1d1c9f2d7ddd89cc4dd43480aab163",
                        bids: [{price: "0.49", size: "7"}],
                        asks: [{price: "0.51", size: "8"}],
                        min_order_size: "1", tick_size: "0.01", neg_risk: false,
                        last_trade_price: "0.5"}
          }}' > "$REFERENCE_FILE"
    jq -cn \
        --arg run_id "1784901161061-33098" \
        --arg raw_file "$REFERENCE_RAW_FILE" \
        --arg index_file "$REFERENCE_INDEX_FILE" \
        --arg journal_file "$REFERENCE_JOURNAL_FILE" \
        --argjson decided_at_ms "$((NOW_MS - 1500))" \
        --argjson convergence_checked_at_ms "$exact_checked_at_ms" \
        --argjson fence_started_at_ms "$fence_started_at_ms" \
        --argjson evidence_published_at_ms "$evidence_published_at_ms" \
        --argjson gate_first_published_at_ms "$gate_first_published_at_ms" \
        --argjson gate_second_published_at_ms "$gate_second_published_at_ms" \
        --argjson evidence_verified_at_ms "$evidence_verified_at_ms" \
        --argjson raw_prefix "$raw_prefix" \
        --argjson index_prefix "$index_prefix" \
        --argjson journal_range "$journal_range" \
        --argjson candidate_snapshot_published_at_ms "$candidate_snapshot_published_at_ms" \
        '{record_type: "reference_fork_reconciliation", schema_version: 5,
          run_id: $run_id,
          reconciliation_id: ($run_id + ":reference-fork-reconciliation:2"),
          candidate_id: ($run_id + ":reference-fork-candidate:1"),
          original_event_id: ($run_id + ":1"), original_sequence: 1,
          asset_id: "asset-a", decided_at_ms: $decided_at_ms,
          status: "RECONCILED",
          reason_codes: ["independent_upstream_reference_fork_proof"],
          proof: {
                  classification: {
                    classification: "UPSTREAM_REFERENCE_FORK",
                    witness: {
                      candidate_snapshot_published_at_ms: $candidate_snapshot_published_at_ms,
                      candidate_verified_ws_hash_chain: [
                        {timestamp: "100", hash: "2222222222222222222222222222222222222222"}
                      ],
                      replay_candidate_states: [{
                        causal_seq: 2,
                        verified_ws_hash_chain: [
                          {timestamp: "100", hash: "2222222222222222222222222222222222222222"}
                        ]
                      }]
                    }
                  },
                  producer_instance_id: "producer-a",
                  global_invalidation_epoch: 0, raw_gap_epoch: 0,
                  candidate_view_version: 7, convergence_view_version: 8,
                  evidence_view_version: 9,
                  recovery_incarnation: 1,
                  recovery_revision: 2, root_causal_seq: 1,
                  candidate_causal_seq: 2, convergence_causal_seq: 3,
                  evidence_tail_causal_seq: 3,
                  root_raw_record_id: 1, max_raw_record_id: 3,
                  evidence_tail_raw_record_id: 3,
                  evidence_tail_timestamp: "101",
                  evidence_tail_hash: "e3826e3c16c0aa0ac1fb042caf0d2dd59faf682d",
                  evidence_tail_book: {
                    market: "condition-a", asset_id: "asset-a", timestamp: "101",
                    hash: "e3826e3c16c0aa0ac1fb042caf0d2dd59faf682d",
                    bids: [{price: "0.49", size: "9"}],
                    asks: [{price: "0.51", size: "8"}],
                    min_order_size: "1", tick_size: "0.01", neg_risk: false,
                    last_trade_price: "0.5"
                  },
                  candidate_timestamp: "100",
                  ws_hash: "2222222222222222222222222222222222222222",
                  rest_hash: "52c574b0ac1d1c9f2d7ddd89cc4dd43480aab163",
                  convergence_event_id: ($run_id + ":2"),
                  convergence_sequence: 2, convergence_round: 2,
                  convergence_checked_at_ms: $convergence_checked_at_ms,
                  convergence_timestamp: "101",
                  convergence_hash: "e3826e3c16c0aa0ac1fb042caf0d2dd59faf682d",
                  convergence_rest_book: {
                    market: "condition-a", asset_id: "asset-a", timestamp: "101",
                    hash: "e3826e3c16c0aa0ac1fb042caf0d2dd59faf682d",
                    bids: [{price: "0.49", size: "9"}],
                    asks: [{price: "0.51", size: "8"}],
                    min_order_size: "1", tick_size: "0.01", neg_risk: false,
                    last_trade_price: "0.5"
                  },
                  evidence_manifest: {
                    schema_version: 3, epoch_scoped: false, source: "crypto-hourly",
                    verified_at_ms: $evidence_verified_at_ms,
                    gate_freshness_ms: 90000,
                    gate_first_read_at_ms: ($gate_first_published_at_ms + 50),
                    gate_second_read_at_ms: ($gate_second_published_at_ms + 50),
                    gate_first: {
                      schema_version: 1, source: "crypto-hourly",
                      producer_instance_id: "producer-a",
                      published_at_ms: $gate_first_published_at_ms,
                      state: "ready", global_invalidation_epoch: 0,
                      raw_gap_epoch: 0, writers_healthy: true
                    },
                    gate_second: {
                      schema_version: 1, source: "crypto-hourly",
                      producer_instance_id: "producer-a",
                      published_at_ms: $gate_second_published_at_ms,
                      state: "ready", global_invalidation_epoch: 0,
                      raw_gap_epoch: 0, writers_healthy: true
                    },
                    asset_first: {
                      retired_archive: {
                        schema_version: 1, source: "crypto-hourly",
                        producer_instance_id: "producer-a",
                        archived_at_ms: $evidence_published_at_ms,
                        view_version: 9, root_causal_seq: 1,
                        payload_sha256: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
                      },
                      top: {
                        schema_version: 2, view_version: 9,
                        asset_id: "asset-a", condition_id: "condition-a",
                        timestamp: "101", published_at_ms: $evidence_published_at_ms,
                        sync_state: "Synced", sync_reason: null, dirty_for_ms: null,
                        last_verified_hash: "e3826e3c16c0aa0ac1fb042caf0d2dd59faf682d",
                        best_bid: {price: "0.49", size: "9"},
                        best_ask: {price: "0.51", size: "8"}, spread: "0.02"
                      },
                      snapshot: {
                        schema_version: 2, view_version: 9,
                        asset_id: "asset-a", condition_id: "condition-a",
                        timestamp: "101", published_at_ms: $evidence_published_at_ms,
                        sync_state: "Synced",
                        last_verified_hash: "e3826e3c16c0aa0ac1fb042caf0d2dd59faf682d",
                        verified_ws_hash_chain: [],
                        bids: [{price: "0.49", size: "9"}],
                        asks: [{price: "0.51", size: "8"}]
                      },
                      evidence: {
                        schema_version: 1, view_version: 9,
                        producer_instance_id: "producer-a",
                        asset_id: "asset-a", condition_id: "condition-a",
                        published_at_ms: $evidence_published_at_ms,
                        timestamp: "101",
                        last_verified_hash: "e3826e3c16c0aa0ac1fb042caf0d2dd59faf682d",
                        recovery_token: {incarnation: 1, revision: 2},
                        global_invalidation_epoch: 0,
                        ingress_fence: {started_at_ms: $fence_started_at_ms,
                                        ingress_seq: 5},
                        lineage: {
                          status: {kind: "complete"}, lineage_truncated: false,
                          run_id: "producer-a", connection_generation: 1,
                          root_causal_seq: 1, tail_causal_seq: 3,
                          root_raw_record_id: 1, tail_raw_record_id: 3,
                          max_raw_record_id: 3, raw_gap_epoch: 0,
                          root_state: {
                            sync_state: {kind: "synced",
                                         last_verified_hash: "1111111111111111111111111111111111111111"},
                            timestamp: "99",
                            calculated_hash: "1111111111111111111111111111111111111111",
                            last_verified_hash: "1111111111111111111111111111111111111111",
                            recovery_incarnation: 1, recovery_revision: 2
                          },
                          tail_state: {
                            sync_state: {kind: "synced",
                                         last_verified_hash: "e3826e3c16c0aa0ac1fb042caf0d2dd59faf682d"},
                            timestamp: "101",
                            calculated_hash: "e3826e3c16c0aa0ac1fb042caf0d2dd59faf682d",
                            last_verified_hash: "e3826e3c16c0aa0ac1fb042caf0d2dd59faf682d",
                            recovery_incarnation: 1, recovery_revision: 2
                          }
                        },
                        journal: {
                          run_id: "producer-a", path: $journal_file,
                          accepted_causal_seq: 3, persisted_causal_seq: 3,
                          writer_alive: true,
                          raw: {
                            run_id: "producer-a", base_path: $raw_file,
                            index_path: $index_file, accepted_record_id: 3,
                            persisted_record_id: 3, ingress_started_seq: 5,
                            ingress_completed_seq: 5, gap_epoch: 0,
                            writer_alive: true
                          }
                        }
                      }
                    },
                    asset_second: null,
                    raw_index_range: $index_prefix,
                    journal_range: $journal_range,
                    raw_segment_ranges: {"0": $raw_prefix},
                    raw_index_scanned_from: 1,
                    raw_index_scanned_through: 3,
                    raw_index_sequence_complete: true,
                    raw_index_retained_mapping_records: 3,
                    raw_index_retained_target_records: 3,
                    journal_scanned_from: 1,
                    journal_scanned_through: 3,
                    journal_sequence_complete: true,
                    journal_retained_target_records: 3
                  }}}
          | .proof.evidence_manifest.asset_second =
              .proof.evidence_manifest.asset_first' >> "$REFERENCE_FILE"
    jq -cn \
        --arg run_id "1784901161061-33098" \
        --argjson generated_at_ms "$NOW_MS" \
        '{record_type: "reference_fork_summary", schema_version: 5,
          report_kind: "PERIODIC", run_id: $run_id,
          started_at_ms: 1784901161061, generated_at_ms: $generated_at_ms,
          raw_summary_generated_at_ms: $generated_at_ms,
          counts: {candidates: 1, reconciled: 1,
                   reconciled_upstream_reference_fork: 1,
                   reconciled_expired_authorized_prefix: 0, pending: 0,
                   invalid: 0, unresolved: 0},
          acceptance_v2: {
            criterion: "effective_non_resync_true_drift_count == 0 after independently proven upstream-reference-fork or expired-authorized-prefix reconciliation, no pending/invalid/unresolved candidate, and latest catalog round is content-resolved",
            raw_non_resync_true_drift_count: 1,
            reconciled_reference_fork_count: 1,
            reconciled_upstream_reference_fork_count: 1,
            reconciled_expired_authorized_prefix_count: 0,
            effective_non_resync_true_drift_count: 0,
            pending_reference_fork_count: 0,
            invalid_reference_fork_count: 0,
            unresolved_reference_fork_count: 0,
            raw_summary_bound: true, pass: true
          }}' >> "$REFERENCE_FILE"
}

write_reconciled_reference_fork_fixture
run_verdict
grep -q '^DRIFT=1$' "$VERDICT_FILE"
grep -q 'CONTENT_MISMATCH=1' "$VERDICT_FILE"
grep -q 'effective_drift=0' "$VERDICT_FILE"
grep -q '^RESULT: PASS-SO-FAR' "$VERDICT_FILE"


# Several diagnostic PENDING records remain nonterminal and cannot supply proof authority.
python3 - "$REFERENCE_FILE" <<'PYPROGRESS'
import copy, json, sys
path = sys.argv[1]
with open(path) as source:
    rows = [json.loads(line) for line in source]
candidate, terminal, summary = rows
pending = []
for index, reason in enumerate(("convergence_retained", "gate_time_invalid"), 2):
    record = copy.deepcopy(terminal)
    record.pop("proof")
    record.update(status="PENDING", reason_codes=[reason],
                  decided_at_ms=candidate["created_at_ms"] + index,
                  reconciliation_id=candidate["run_id"] + ":reference-fork-reconciliation:" + str(index),
                  diagnostic={"stage": "worker_failure", "detail": {"file_scan_started": False}})
    pending.append(record)
terminal["reconciliation_id"] = candidate["run_id"] + ":reference-fork-reconciliation:4"
with open(path, "w") as output:
    for record in [candidate, *pending, terminal, summary]:
        output.write(json.dumps(record) + "\n")
PYPROGRESS
run_verdict
grep -q '^RESULT: PASS-SO-FAR' "$VERDICT_FILE"
grep -q 'candidates=1.*reconciled=1' "$VERDICT_FILE"
PROGRESS_REFERENCE_FILE="$TEST_TMP/progress-reference.jsonl"
cp "$REFERENCE_FILE" "$PROGRESS_REFERENCE_FILE"
python3 - "$REFERENCE_FILE" <<'PYPROGRESS'
import json, sys
path = sys.argv[1]
with open(path) as source:
    rows = [json.loads(line) for line in source]
pending = dict(rows[1])
pending["reconciliation_id"] += "-after-terminal"
pending["decided_at_ms"] = rows[-2]["decided_at_ms"] + 1
rows.insert(-1, pending)
with open(path, "w") as output:
    for row in rows:
        output.write(json.dumps(row) + "\n")
PYPROGRESS
run_verdict
grep -q '^RESULT: REVIEW' "$VERDICT_FILE"
grep -q 'reference_fork_jsonl_malformed_or_unknown_record' "$VERDICT_FILE"
jq -c 'if .status == "PENDING" then .proof = {} else . end' \
    "$PROGRESS_REFERENCE_FILE" > "$REFERENCE_FILE"
run_verdict
grep -q '^RESULT: REVIEW' "$VERDICT_FILE"
write_reconciled_reference_fork_fixture

# Range schema must never infer omitted coordinates or silently accept the v4 prefix contract.
RANGE_BASE_REFERENCE_FILE="$TEST_TMP/range-base-reference.jsonl"
cp "$REFERENCE_FILE" "$RANGE_BASE_REFERENCE_FILE"
for mutation in \
    '.schema_version = 4' \
    'if .proof then .proof.evidence_manifest.raw_index_range.range_end_exclusive = 1 else . end' \
    'if .proof then .proof.evidence_manifest.raw_segment_ranges["0"].range_start = 1 | .proof.evidence_manifest.raw_segment_ranges["0"].raw_start_line = 2 else . end' \
    'if .proof then .proof.evidence_manifest.schema_version = 2 else . end' \
    'if .proof then del(.proof.evidence_manifest.epoch_scoped) else . end' \
    'if .proof then del(.proof.evidence_manifest.raw_index_scanned_from) else . end' \
    'if .proof then .proof.evidence_manifest.journal_scanned_from = 0 else . end' \
    'if .proof then .proof.evidence_manifest.raw_index_range.range_start = .proof.evidence_manifest.raw_index_range.range_end_exclusive else . end' \
    'if .proof then .proof.evidence_manifest.raw_segment_ranges["0"].raw_start_line = 0 else . end'; do
    jq -c "$mutation" "$RANGE_BASE_REFERENCE_FILE" > "$REFERENCE_FILE"
    run_verdict
    grep -q '^RESULT: REVIEW' "$VERDICT_FILE"
done

# A managed range beginning at the second physical line is independently rehashed by both
# input_witness and the proof parser. The complete legacy fixture is restored afterward.
LEGACY_REFERENCE_EVIDENCE_DIR=$REFERENCE_EVIDENCE_DIR
REFERENCE_EVIDENCE_DIR="$TEST_TMP/range-evidence/.pm-recording-v1/crypto-hourly/epochs/epoch-00000000000000000001-producer-a"
REFERENCE_EVIDENCE_DIR=$(python3 -c 'import os, sys; print(os.path.normpath(sys.argv[1]))' "$REFERENCE_EVIDENCE_DIR")
REFERENCE_RAW_FILE="$REFERENCE_EVIDENCE_DIR/crypto-hourly.jsonl"
REFERENCE_INDEX_FILE="$REFERENCE_EVIDENCE_DIR/crypto-hourly.jsonl.index.jsonl"
REFERENCE_JOURNAL_FILE="$REFERENCE_EVIDENCE_DIR/crypto-hourly.reference-journal-v1.jsonl"
write_reconciled_reference_fork_fixture
raw_range=$(prefix_witness_json "$REFERENCE_RAW_FILE" 2)
index_range=$(prefix_witness_json "$REFERENCE_INDEX_FILE" 2)
journal_range=$(prefix_witness_json "$REFERENCE_JOURNAL_FILE" 2)
jq -c --argjson raw "$raw_range" --argjson index "$index_range" --argjson journal "$journal_range" '
    if .record_type == "reference_fork_candidate" then
        .reference_root_causal_seq = 2 | .inspection.view_reference_root_causal_seq = 2
    elif .proof then
        .proof.root_causal_seq = 2 | .proof.root_raw_record_id = 2 |
        .proof.evidence_manifest |= (
            .epoch_scoped = true | .raw_index_scanned_from = 2 | .journal_scanned_from = 2 |
            .raw_index_range = $index | .journal_range = $journal | .raw_segment_ranges = {"0": $raw} |
            .raw_index_retained_mapping_records = 2 | .raw_index_retained_target_records = 2 |
            .journal_retained_target_records = 2 |
            .asset_first.retired_archive.root_causal_seq = 2 |
            .asset_first.evidence.lineage.root_causal_seq = 2 |
            .asset_first.evidence.lineage.root_raw_record_id = 2 |
            .asset_second = .asset_first)
    else . end' "$REFERENCE_FILE" > "$RANGE_BASE_REFERENCE_FILE"
cp "$RANGE_BASE_REFERENCE_FILE" "$REFERENCE_FILE"
run_verdict
grep -q '^RESULT: PASS-SO-FAR' "$VERDICT_FILE"
printf '{"appended":true}\n' >> "$REFERENCE_RAW_FILE"
run_verdict
grep -q '^RESULT: PASS-SO-FAR' "$VERDICT_FILE"
python3 - "$REFERENCE_RAW_FILE" <<'PYRANGE'
import sys
with open(sys.argv[1], "r+b") as source:
    data = source.read()
    source.seek(0)
    source.write(data.replace(b'"raw":2', b'"raw":9'))
PYRANGE
run_verdict
grep -q '^RESULT: REVIEW' "$VERDICT_FILE"
# Earlier raw segments are sealed at EOF once a following segment is part of the proof.
write_reference_evidence_files
printf '{"next":1}\n' > "$REFERENCE_RAW_FILE.000001"
next_range=$(prefix_witness_json "$REFERENCE_RAW_FILE.000001")
jq -c --argjson next "$next_range" 'if .proof then .proof.evidence_manifest.raw_segment_ranges["1"] = $next else . end' \
    "$RANGE_BASE_REFERENCE_FILE" > "$REFERENCE_FILE"
run_verdict
grep -q '^RESULT: PASS-SO-FAR' "$VERDICT_FILE"
printf '{"unjournaled":true}\n' >> "$REFERENCE_RAW_FILE"
run_verdict
grep -q '^RESULT: REVIEW' "$VERDICT_FILE"
write_reference_evidence_files
mv "$REFERENCE_EVIDENCE_DIR" "$REFERENCE_EVIDENCE_DIR.moved"
ln -s "$REFERENCE_EVIDENCE_DIR.moved" "$REFERENCE_EVIDENCE_DIR"
run_verdict
grep -q '^RESULT: REVIEW' "$VERDICT_FILE"
rm "$REFERENCE_EVIDENCE_DIR"
mv "$REFERENCE_EVIDENCE_DIR.moved" "$REFERENCE_EVIDENCE_DIR"
REFERENCE_EVIDENCE_DIR=$LEGACY_REFERENCE_EVIDENCE_DIR
REFERENCE_RAW_FILE="$REFERENCE_EVIDENCE_DIR/crypto-hourly.jsonl"
REFERENCE_INDEX_FILE="$REFERENCE_EVIDENCE_DIR/crypto-hourly.jsonl.index.jsonl"
REFERENCE_JOURNAL_FILE="$REFERENCE_EVIDENCE_DIR/crypto-hourly.reference-journal-v1.jsonl"
write_reconciled_reference_fork_fixture

write_expired_reference_fixture() {
    source_file=$1
    output_file=$2
    candidate_checked_at_ms=$(jq -r \
        'select(.record_type == "reference_fork_candidate")
         | .inspection.outcome.checked_at_ms' "$source_file")
    candidate_published_at_ms=$(jq -r \
        'select(.record_type == "reference_fork_candidate")
         | .inspection.view_snapshot.published_at_ms' "$source_file")
    prefix_created_at_ms=$((candidate_checked_at_ms - 5000))
    jq -c \
        --argjson candidate_published_at_ms "$candidate_published_at_ms" \
        --argjson prefix_created_at_ms "$prefix_created_at_ms" \
        --argjson prefix_valid_until_ms "$candidate_checked_at_ms" \
        '
        def derived:
          {timestamp: "100",
           hash: "52c574b0ac1d1c9f2d7ddd89cc4dd43480aab163",
           proof_created_at_ms: $prefix_created_at_ms,
           valid_until_ms: $prefix_valid_until_ms};
        def replay_derived:
          {timestamp: "100",
           hash: "52c574b0ac1d1c9f2d7ddd89cc4dd43480aab163",
           proof_created_at_ms: 1000,
           valid_until_ms: 6000};
        def tail:
          {timestamp: "100",
           hash: "2222222222222222222222222222222222222222"};
        if .record_type == "reference_fork_candidate" then
          .inspection.view_snapshot.verified_ws_hash_chain = [derived, tail]
        elif .record_type == "reference_fork_reconciliation" then
          .reason_codes = ["independent_expired_authorized_prefix_proof"]
          | .proof.classification = {
              classification: "EXPIRED_AUTHORIZED_PREFIX",
              witness: {
                chains: {
                  candidate_snapshot_published_at_ms: $candidate_published_at_ms,
                  candidate_verified_ws_hash_chain: [derived, tail],
                  replay_candidate_states: [{
                    causal_seq: .proof.candidate_causal_seq,
                    verified_ws_hash_chain: [replay_derived, tail]
                  }]
                },
                candidate_match_index: 0,
                replay_match_index: 0,
                candidate_match: derived,
                replay_match: replay_derived
              }
            }
        elif .record_type == "reference_fork_summary" then
          .counts.reconciled_upstream_reference_fork = 0
          | .counts.reconciled_expired_authorized_prefix = 1
          | .acceptance_v2.reconciled_upstream_reference_fork_count = 0
          | .acceptance_v2.reconciled_expired_authorized_prefix_count = 1
        else . end' "$source_file" > "$output_file"
}

EXPIRED_REFERENCE_FILE="$TEST_TMP/expired-reference-fork.jsonl"
write_expired_reference_fixture "$REFERENCE_FILE" "$EXPIRED_REFERENCE_FILE"
run_verdict SOAK_REFERENCE_FORK_FILE="$EXPIRED_REFERENCE_FILE"
grep -q 'reconciled=1  upstream=0  expired_prefix=1' "$VERDICT_FILE"
grep -q '^RESULT: PASS-SO-FAR' "$VERDICT_FILE"

# The exclusive deadline is accepted at equality but rejected one millisecond early.
UNEXPIRED_REFERENCE_FILE="$TEST_TMP/unexpired-reference-fork.jsonl"
jq -c '
    if .record_type == "reference_fork_candidate" then
      .inspection.view_snapshot.verified_ws_hash_chain[0].proof_created_at_ms += 1
      | .inspection.view_snapshot.verified_ws_hash_chain[0].valid_until_ms += 1
    elif .record_type == "reference_fork_reconciliation" then
      .proof.classification.witness.chains.candidate_verified_ws_hash_chain[0].proof_created_at_ms += 1
      | .proof.classification.witness.chains.candidate_verified_ws_hash_chain[0].valid_until_ms += 1
      | .proof.classification.witness.candidate_match =
          .proof.classification.witness.chains.candidate_verified_ws_hash_chain[0]
    else . end' "$EXPIRED_REFERENCE_FILE" > "$UNEXPIRED_REFERENCE_FILE"
run_verdict SOAK_REFERENCE_FORK_FILE="$UNEXPIRED_REFERENCE_FILE"
assert_has_reason reference_fork_jsonl_malformed_or_unknown_record

BAD_TTL_REFERENCE_FILE="$TEST_TMP/bad-ttl-reference-fork.jsonl"
jq -c '
    if .record_type == "reference_fork_candidate" then
      .inspection.view_snapshot.verified_ws_hash_chain[0].valid_until_ms += 1
    elif .record_type == "reference_fork_reconciliation" then
      .proof.classification.witness.chains.candidate_verified_ws_hash_chain[0].valid_until_ms += 1
      | .proof.classification.witness.candidate_match =
          .proof.classification.witness.chains.candidate_verified_ws_hash_chain[0]
    else . end' "$EXPIRED_REFERENCE_FILE" > "$BAD_TTL_REFERENCE_FILE"
run_verdict SOAK_REFERENCE_FORK_FILE="$BAD_TTL_REFERENCE_FILE"
assert_has_reason reference_fork_jsonl_malformed_or_unknown_record

CREATED_AFTER_CHECK_REFERENCE_FILE="$TEST_TMP/created-after-check-reference-fork.jsonl"
candidate_checked_at_ms=$(jq -r \
    'select(.record_type == "reference_fork_candidate")
     | .inspection.outcome.checked_at_ms' "$EXPIRED_REFERENCE_FILE")
jq -c --argjson checked "$candidate_checked_at_ms" '
    if .record_type == "reference_fork_candidate" then
      .inspection.view_snapshot.verified_ws_hash_chain[0].proof_created_at_ms = ($checked + 1)
      | .inspection.view_snapshot.verified_ws_hash_chain[0].valid_until_ms = ($checked + 5001)
    elif .record_type == "reference_fork_reconciliation" then
      .proof.classification.witness.chains.candidate_verified_ws_hash_chain[0].proof_created_at_ms = ($checked + 1)
      | .proof.classification.witness.chains.candidate_verified_ws_hash_chain[0].valid_until_ms = ($checked + 5001)
      | .proof.classification.witness.candidate_match =
          .proof.classification.witness.chains.candidate_verified_ws_hash_chain[0]
    else . end' "$EXPIRED_REFERENCE_FILE" > "$CREATED_AFTER_CHECK_REFERENCE_FILE"
run_verdict SOAK_REFERENCE_FORK_FILE="$CREATED_AFTER_CHECK_REFERENCE_FILE"
assert_has_reason reference_fork_jsonl_malformed_or_unknown_record

REPEATED_REPLAY_CANDIDATE_FILE="$TEST_TMP/repeated-replay-candidate.jsonl"
jq -c '
    if .record_type == "reference_fork_reconciliation" then
      .proof.classification.witness.chains.replay_candidate_states +=
        [.proof.classification.witness.chains.replay_candidate_states[0]]
    else . end' "$EXPIRED_REFERENCE_FILE" > "$REPEATED_REPLAY_CANDIDATE_FILE"
run_verdict SOAK_REFERENCE_FORK_FILE="$REPEATED_REPLAY_CANDIDATE_FILE"
assert_has_reason reference_fork_jsonl_malformed_or_unknown_record

CANDIDATE_ONLY_PREFIX_FILE="$TEST_TMP/candidate-only-prefix.jsonl"
jq -c '
    if .record_type == "reference_fork_reconciliation" then
      .proof.classification.witness.chains.replay_candidate_states[0].verified_ws_hash_chain |= .[1:]
    else . end' "$EXPIRED_REFERENCE_FILE" > "$CANDIDATE_ONLY_PREFIX_FILE"
run_verdict SOAK_REFERENCE_FORK_FILE="$CANDIDATE_ONLY_PREFIX_FILE"
assert_has_reason reference_fork_jsonl_malformed_or_unknown_record

REPLAY_ONLY_PREFIX_FILE="$TEST_TMP/replay-only-prefix.jsonl"
jq -c '
    if .record_type == "reference_fork_candidate" then
      .inspection.view_snapshot.verified_ws_hash_chain |= .[1:]
    elif .record_type == "reference_fork_reconciliation" then
      .proof.classification.witness.chains.candidate_verified_ws_hash_chain |= .[1:]
    else . end' "$EXPIRED_REFERENCE_FILE" > "$REPLAY_ONLY_PREFIX_FILE"
run_verdict SOAK_REFERENCE_FORK_FILE="$REPLAY_ONLY_PREFIX_FILE"
assert_has_reason reference_fork_jsonl_malformed_or_unknown_record

STRONG_PREFIX_SUBSTITUTION_FILE="$TEST_TMP/strong-prefix-substitution.jsonl"
jq -c '
    if .record_type == "reference_fork_candidate" then
      del(.inspection.view_snapshot.verified_ws_hash_chain[0].proof_created_at_ms,
          .inspection.view_snapshot.verified_ws_hash_chain[0].valid_until_ms)
    elif .record_type == "reference_fork_reconciliation" then
      del(.proof.classification.witness.chains.candidate_verified_ws_hash_chain[0].proof_created_at_ms,
          .proof.classification.witness.chains.candidate_verified_ws_hash_chain[0].valid_until_ms)
      | .proof.classification.witness.candidate_match =
          .proof.classification.witness.chains.candidate_verified_ws_hash_chain[0]
    else . end' "$EXPIRED_REFERENCE_FILE" > "$STRONG_PREFIX_SUBSTITUTION_FILE"
run_verdict SOAK_REFERENCE_FORK_FILE="$STRONG_PREFIX_SUBSTITUTION_FILE"
assert_has_reason reference_fork_jsonl_malformed_or_unknown_record

AMBIGUOUS_PREFIX_FILE="$TEST_TMP/ambiguous-prefix.jsonl"
jq -c '
    if .record_type == "reference_fork_candidate" then
      .inspection.view_snapshot.verified_ws_hash_chain as $chain
      | .inspection.view_snapshot.verified_ws_hash_chain =
          [$chain[0], {timestamp: "100", hash: "3333333333333333333333333333333333333333"},
           $chain[0], $chain[1]]
    elif .record_type == "reference_fork_reconciliation" then
      .proof.classification.witness.chains.candidate_verified_ws_hash_chain as $chain
      | .proof.classification.witness.chains.candidate_verified_ws_hash_chain =
          [$chain[0], {timestamp: "100", hash: "3333333333333333333333333333333333333333"},
           $chain[0], $chain[1]]
    else . end' "$EXPIRED_REFERENCE_FILE" > "$AMBIGUOUS_PREFIX_FILE"
run_verdict SOAK_REFERENCE_FORK_FILE="$AMBIGUOUS_PREFIX_FILE"
assert_has_reason reference_fork_jsonl_malformed_or_unknown_record

CANDIDATE_CAPACITY_FILE="$TEST_TMP/candidate-capacity-reference-fork.jsonl"
jq -c '
    def chain64:
      ([range(0; 63) |
        {timestamp: "100", hash: (("a" * 39) + ((. % 10) | tostring))}]
       + [{timestamp: "100", hash: "2222222222222222222222222222222222222222"}]);
    if .record_type == "reference_fork_candidate" then
      .inspection.view_snapshot.verified_ws_hash_chain = chain64
    elif .record_type == "reference_fork_reconciliation" then
      .proof.classification.witness.candidate_verified_ws_hash_chain = chain64
    else . end' "$REFERENCE_FILE" > "$CANDIDATE_CAPACITY_FILE"
run_verdict SOAK_REFERENCE_FORK_FILE="$CANDIDATE_CAPACITY_FILE"
assert_has_reason reference_fork_jsonl_malformed_or_unknown_record

REPLAY_CAPACITY_FILE="$TEST_TMP/replay-capacity-reference-fork.jsonl"
jq -c '
    def chain64:
      ([range(0; 63) |
        {timestamp: "100", hash: (("a" * 39) + ((. % 10) | tostring))}]
       + [{timestamp: "100", hash: "2222222222222222222222222222222222222222"}]);
    if .record_type == "reference_fork_reconciliation" then
      .proof.classification.witness.replay_candidate_states[0].verified_ws_hash_chain = chain64
    else . end' "$REFERENCE_FILE" > "$REPLAY_CAPACITY_FILE"
run_verdict SOAK_REFERENCE_FORK_FILE="$REPLAY_CAPACITY_FILE"
assert_has_reason reference_fork_jsonl_malformed_or_unknown_record

EMPTY_CANDIDATE_CHAIN_FILE="$TEST_TMP/empty-candidate-chain-reference-fork.jsonl"
jq -c '
    if .record_type == "reference_fork_candidate" then
      .inspection.view_snapshot.verified_ws_hash_chain = []
    elif .record_type == "reference_fork_reconciliation" then
      .proof.classification.witness.candidate_verified_ws_hash_chain = []
    else . end' "$REFERENCE_FILE" > "$EMPTY_CANDIDATE_CHAIN_FILE"
run_verdict SOAK_REFERENCE_FORK_FILE="$EMPTY_CANDIDATE_CHAIN_FILE"
assert_has_reason reference_fork_jsonl_malformed_or_unknown_record

EMPTY_REPLAY_CHAIN_FILE="$TEST_TMP/empty-replay-chain-reference-fork.jsonl"
jq -c '
    if .record_type == "reference_fork_reconciliation" then
      .proof.classification.witness.replay_candidate_states[0].verified_ws_hash_chain = []
    else . end' "$REFERENCE_FILE" > "$EMPTY_REPLAY_CHAIN_FILE"
run_verdict SOAK_REFERENCE_FORK_FILE="$EMPTY_REPLAY_CHAIN_FILE"
assert_has_reason reference_fork_jsonl_malformed_or_unknown_record

BOOL_INDEX_FILE="$TEST_TMP/bool-index-reference-fork.jsonl"
jq -c '
    if .record_type == "reference_fork_reconciliation" then
      .proof.classification.witness.candidate_match_index = false
    else . end' "$EXPIRED_REFERENCE_FILE" > "$BOOL_INDEX_FILE"
run_verdict SOAK_REFERENCE_FORK_FILE="$BOOL_INDEX_FILE"
assert_has_reason reference_fork_jsonl_malformed_or_unknown_record

BOOL_CAUSAL_FILE="$TEST_TMP/bool-causal-reference-fork.jsonl"
jq -c '
    if .record_type == "reference_fork_reconciliation" then
      .proof.classification.witness.chains.replay_candidate_states[0].causal_seq = true
    else . end' "$EXPIRED_REFERENCE_FILE" > "$BOOL_CAUSAL_FILE"
run_verdict SOAK_REFERENCE_FORK_FILE="$BOOL_CAUSAL_FILE"
assert_has_reason reference_fork_jsonl_malformed_or_unknown_record

BOOL_PUBLISHED_AT_FILE="$TEST_TMP/bool-published-at-reference-fork.jsonl"
jq -c '
    if .record_type == "reference_fork_candidate" then
      .inspection.outcome.view_snapshot_published_at_ms = true
      | .inspection.view_snapshot.published_at_ms = true
    elif .record_type == "reference_fork_reconciliation" then
      .proof.classification.witness.chains.candidate_snapshot_published_at_ms = true
    else . end' "$EXPIRED_REFERENCE_FILE" > "$BOOL_PUBLISHED_AT_FILE"
run_verdict SOAK_REFERENCE_FORK_FILE="$BOOL_PUBLISHED_AT_FILE"
assert_has_reason reference_fork_jsonl_malformed_or_unknown_record

NEW_ROOT_SUBSTITUTION_FILE="$TEST_TMP/new-root-substitution.jsonl"
jq -c '
    if .record_type == "reference_fork_reconciliation" then
      .proof.root_causal_seq += 1
    else . end' "$EXPIRED_REFERENCE_FILE" > "$NEW_ROOT_SUBSTITUTION_FILE"
run_verdict SOAK_REFERENCE_FORK_FILE="$NEW_ROOT_SUBSTITUTION_FILE"
assert_has_reason reference_fork_jsonl_malformed_or_unknown_record

RECOVERY_SUBSTITUTION_FILE="$TEST_TMP/recovery-substitution.jsonl"
jq -c '
    if .record_type == "reference_fork_reconciliation" then
      .proof.recovery_revision += 1
    else . end' "$EXPIRED_REFERENCE_FILE" > "$RECOVERY_SUBSTITUTION_FILE"
run_verdict SOAK_REFERENCE_FORK_FILE="$RECOVERY_SUBSTITUTION_FILE"
assert_has_reason reference_fork_jsonl_malformed_or_unknown_record

GENERATION_TYPE_TAMPER_FILE="$TEST_TMP/generation-type-tamper.jsonl"
jq -c '
    if .record_type == "reference_fork_reconciliation" then
      .proof.evidence_manifest.asset_first.evidence.lineage.connection_generation = true
      | .proof.evidence_manifest.asset_second =
          .proof.evidence_manifest.asset_first
    else . end' "$EXPIRED_REFERENCE_FILE" > "$GENERATION_TYPE_TAMPER_FILE"
run_verdict SOAK_REFERENCE_FORK_FILE="$GENERATION_TYPE_TAMPER_FILE"
assert_has_reason reference_fork_jsonl_malformed_or_unknown_record

WRONG_CLASSIFICATION_KIND_FILE="$TEST_TMP/wrong-classification-kind.jsonl"
jq -c '
    if .record_type == "reference_fork_reconciliation" then
      .proof.classification.classification = "EXPIRED_AUTHORIZED_PREFIX"
    else . end' "$REFERENCE_FILE" > "$WRONG_CLASSIFICATION_KIND_FILE"
run_verdict SOAK_REFERENCE_FORK_FILE="$WRONG_CLASSIFICATION_KIND_FILE"
assert_has_reason reference_fork_jsonl_malformed_or_unknown_record

WRONG_CLASSIFICATION_REASON_FILE="$TEST_TMP/wrong-classification-reason.jsonl"
jq -c '
    if .record_type == "reference_fork_reconciliation" then
      .reason_codes = ["independent_expired_authorized_prefix_proof"]
    else . end' "$REFERENCE_FILE" > "$WRONG_CLASSIFICATION_REASON_FILE"
run_verdict SOAK_REFERENCE_FORK_FILE="$WRONG_CLASSIFICATION_REASON_FILE"
assert_has_reason reference_fork_jsonl_malformed_or_unknown_record

SCHEMA_V3_REFERENCE_FILE="$TEST_TMP/schema-v3-reference-fork.jsonl"
jq -c '.schema_version = 3' "$REFERENCE_FILE" > "$SCHEMA_V3_REFERENCE_FILE"
run_verdict SOAK_REFERENCE_FORK_FILE="$SCHEMA_V3_REFERENCE_FILE"
assert_has_reason reference_fork_jsonl_malformed_or_unknown_record

FLOAT_SCHEMA_REFERENCE_FILE="$TEST_TMP/float-schema-reference-fork.jsonl"
sed 's/"schema_version":5/"schema_version":5.0/g' \
  "$REFERENCE_FILE" > "$FLOAT_SCHEMA_REFERENCE_FILE"
run_verdict SOAK_REFERENCE_FORK_FILE="$FLOAT_SCHEMA_REFERENCE_FILE"
assert_has_reason reference_fork_jsonl_malformed_or_unknown_record

TAMPERED_SUBTYPE_COUNT_FILE="$TEST_TMP/tampered-subtype-count.jsonl"
jq -c '
    if .record_type == "reference_fork_summary" then
      .counts.reconciled_upstream_reference_fork = 0
      | .acceptance_v2.reconciled_upstream_reference_fork_count = 0
    else . end' "$REFERENCE_FILE" > "$TAMPERED_SUBTYPE_COUNT_FILE"
run_verdict SOAK_REFERENCE_FORK_FILE="$TAMPERED_SUBTYPE_COUNT_FILE"
assert_has_reason reference_fork_acceptance_v2_invalid_or_unbound

BOOL_COUNT_FILE="$TEST_TMP/bool-count-reference-fork.jsonl"
jq -c '
    if .record_type == "reference_fork_summary" then
      .counts.reconciled = true
      | .acceptance_v2.reconciled_reference_fork_count = true
    else . end' "$REFERENCE_FILE" > "$BOOL_COUNT_FILE"
run_verdict SOAK_REFERENCE_FORK_FILE="$BOOL_COUNT_FILE"
assert_has_reason reference_fork_acceptance_v2_invalid_or_unbound

printf '{"raw":4}\n' >> "$REFERENCE_RAW_FILE"
run_verdict
grep -q '^RESULT: PASS-SO-FAR' "$VERDICT_FILE"
write_reference_evidence_files

(
    sleep 0.2
    printf '{"raw":4}\n' >> "$REFERENCE_RAW_FILE"
) &
APPENDING_REFERENCE_PID=$!
run_verdict SOAK_BEFORE_FINAL_PROBE_DELAY_SECONDS=0.5
wait "$APPENDING_REFERENCE_PID"
grep -q '^RESULT: PASS-SO-FAR' "$VERDICT_FILE"
assert_lacks_reason validation_or_binding_inputs_changed_during_generation
write_reference_evidence_files

OLD_PROOF_REFERENCE_FILE="$TEST_TMP/old-proof-reference-fork.jsonl"
jq -c \
    'if .record_type == "reference_fork_reconciliation" then
       del(.proof.evidence_view_version,
           .proof.evidence_tail_causal_seq,
           .proof.evidence_tail_raw_record_id,
           .proof.evidence_tail_timestamp,
           .proof.evidence_tail_hash,
           .proof.evidence_tail_book,
           .proof.evidence_manifest)
     else . end' "$REFERENCE_FILE" > "$OLD_PROOF_REFERENCE_FILE"
run_verdict SOAK_REFERENCE_FORK_FILE="$OLD_PROOF_REFERENCE_FILE"
assert_has_reason reference_fork_jsonl_malformed_or_unknown_record

MISSING_MANIFEST_REFERENCE_FILE="$TEST_TMP/missing-manifest-reference-fork.jsonl"
jq -c \
    'if .record_type == "reference_fork_reconciliation" then
       del(.proof.evidence_manifest)
     else . end' "$REFERENCE_FILE" > "$MISSING_MANIFEST_REFERENCE_FILE"
run_verdict SOAK_REFERENCE_FORK_FILE="$MISSING_MANIFEST_REFERENCE_FILE"
assert_has_reason reference_fork_jsonl_malformed_or_unknown_record

TAMPERED_TAIL_BOOK_FILE="$TEST_TMP/tampered-tail-book-reference-fork.jsonl"
jq -c \
    'if .record_type == "reference_fork_reconciliation" then
       .proof.evidence_tail_book.bids[0].size = "999"
     else . end' "$REFERENCE_FILE" > "$TAMPERED_TAIL_BOOK_FILE"
run_verdict SOAK_REFERENCE_FORK_FILE="$TAMPERED_TAIL_BOOK_FILE"
assert_has_reason reference_fork_jsonl_malformed_or_unknown_record

TAMPERED_FENCE_FILE="$TEST_TMP/tampered-fence-reference-fork.jsonl"
jq -c \
    'if .record_type == "reference_fork_reconciliation" then
       .proof.evidence_manifest.asset_first.evidence.ingress_fence.ingress_seq += 1
       | .proof.evidence_manifest.asset_second =
           .proof.evidence_manifest.asset_first
     else . end' "$REFERENCE_FILE" > "$TAMPERED_FENCE_FILE"
run_verdict SOAK_REFERENCE_FORK_FILE="$TAMPERED_FENCE_FILE"
assert_has_reason reference_fork_jsonl_malformed_or_unknown_record

TAMPERED_LOCATOR_FILE="$TEST_TMP/tampered-locator-reference-fork.jsonl"
jq -c \
    'if .record_type == "reference_fork_candidate" then
       .reference_root_causal_seq = 2
       | .inspection.view_reference_root_causal_seq = 2
     else . end' "$REFERENCE_FILE" > "$TAMPERED_LOCATOR_FILE"
run_verdict SOAK_REFERENCE_FORK_FILE="$TAMPERED_LOCATOR_FILE"
assert_has_reason reference_fork_jsonl_malformed_or_unknown_record

TAMPERED_READ_TIME_FILE="$TEST_TMP/tampered-read-time-reference-fork.jsonl"
jq -c \
    'if .record_type == "reference_fork_reconciliation" then
       .proof.evidence_manifest.gate_first_read_at_ms = 0
     else . end' "$REFERENCE_FILE" > "$TAMPERED_READ_TIME_FILE"
run_verdict SOAK_REFERENCE_FORK_FILE="$TAMPERED_READ_TIME_FILE"
assert_has_reason reference_fork_jsonl_malformed_or_unknown_record

TAMPERED_PREFIX_HASH_FILE="$TEST_TMP/tampered-prefix-hash-reference-fork.jsonl"
jq -c \
    'if .record_type == "reference_fork_reconciliation" then
       .proof.evidence_manifest.raw_index_range.first_range_sha256 =
         "0000000000000000000000000000000000000000"
       | .proof.evidence_manifest.raw_index_range.second_range_sha256 =
         "0000000000000000000000000000000000000000"
     else . end' "$REFERENCE_FILE" > "$TAMPERED_PREFIX_HASH_FILE"
run_verdict SOAK_REFERENCE_FORK_FILE="$TAMPERED_PREFIX_HASH_FILE"
assert_has_reason reference_fork_jsonl_malformed_or_unknown_record

cp "$REFERENCE_RAW_FILE" "$TEST_TMP/reference-raw-prefix.backup"
printf 'X' | dd of="$REFERENCE_RAW_FILE" bs=1 seek=0 conv=notrunc 2>/dev/null
run_verdict
assert_has_reason reference_fork_jsonl_malformed_or_unknown_record
cp "$TEST_TMP/reference-raw-prefix.backup" "$REFERENCE_RAW_FILE"

MISSING_REFERENCE_FILE="$TEST_TMP/missing-reference-fork.jsonl"
run_verdict SOAK_REFERENCE_FORK_FILE="$MISSING_REFERENCE_FILE"
assert_has_reason reference_fork_jsonl_read_failed

BROKEN_REFERENCE_FILE="$TEST_TMP/broken-reference-fork.jsonl"
jq '.schema_version = 1' "$REFERENCE_FILE" > "$BROKEN_REFERENCE_FILE"
run_verdict SOAK_REFERENCE_FORK_FILE="$BROKEN_REFERENCE_FILE"
assert_has_reason reference_fork_jsonl_malformed_or_unknown_record

UNBOUND_REFERENCE_FILE="$TEST_TMP/unbound-reference-fork.jsonl"
sed 's/1784901161061-33098/1784901161061-99999/g' "$REFERENCE_FILE" \
    > "$UNBOUND_REFERENCE_FILE"
run_verdict SOAK_REFERENCE_FORK_FILE="$UNBOUND_REFERENCE_FILE"
assert_has_reason reference_fork_run_binding_invalid

WRONG_ORIGINAL_FILE="$TEST_TMP/wrong-original-reference-fork.jsonl"
jq -c \
    'if .record_type == "reference_fork_candidate" then
       .original_event_id = (.run_id + ":2")
       | .original_sequence = 2
       | .original_round = 2
     else . end' "$REFERENCE_FILE" > "$WRONG_ORIGINAL_FILE"
run_verdict SOAK_REFERENCE_FORK_FILE="$WRONG_ORIGINAL_FILE"
assert_has_reason reference_fork_jsonl_malformed_or_unknown_record

DUPLICATE_ORIGINAL_FILE="$TEST_TMP/duplicate-original-reference-fork.jsonl"
head -1 "$REFERENCE_FILE" > "$DUPLICATE_ORIGINAL_FILE"
head -1 "$REFERENCE_FILE" | sed \
    's/reference-fork-candidate:1/reference-fork-candidate:9/' \
    >> "$DUPLICATE_ORIGINAL_FILE"
tail -1 "$REFERENCE_FILE" >> "$DUPLICATE_ORIGINAL_FILE"
run_verdict SOAK_REFERENCE_FORK_FILE="$DUPLICATE_ORIGINAL_FILE"
assert_has_reason reference_fork_jsonl_malformed_or_unknown_record

NO_PROOF_REFERENCE_FILE="$TEST_TMP/no-proof-reference-fork.jsonl"
jq -c 'if .record_type == "reference_fork_reconciliation" then del(.proof) else . end' \
    "$REFERENCE_FILE" > "$NO_PROOF_REFERENCE_FILE"
run_verdict SOAK_REFERENCE_FORK_FILE="$NO_PROOF_REFERENCE_FILE"
assert_has_reason reference_fork_jsonl_malformed_or_unknown_record

TAMPERED_CONVERGENCE_BOOK_FILE="$TEST_TMP/tampered-convergence-book.jsonl"
jq -c \
    'if .record_type == "reference_fork_reconciliation" then
       .proof.convergence_rest_book.asks[0].size = "999"
     else . end' "$REFERENCE_FILE" > "$TAMPERED_CONVERGENCE_BOOK_FILE"
run_verdict SOAK_REFERENCE_FORK_FILE="$TAMPERED_CONVERGENCE_BOOK_FILE"
assert_has_reason reference_fork_jsonl_malformed_or_unknown_record

WRONG_CONVERGENCE_EVENT_FILE="$TEST_TMP/wrong-convergence-event.jsonl"
jq -c \
    'if .record_type == "reference_fork_reconciliation" then
       .proof.convergence_event_id = (.run_id + ":1")
     else . end' "$REFERENCE_FILE" > "$WRONG_CONVERGENCE_EVENT_FILE"
run_verdict SOAK_REFERENCE_FORK_FILE="$WRONG_CONVERGENCE_EVENT_FILE"
assert_has_reason reference_fork_jsonl_malformed_or_unknown_record

WRONG_CONVERGENCE_VERSION_FILE="$TEST_TMP/wrong-convergence-version.jsonl"
jq -c \
    'if .record_type == "reference_fork_reconciliation" then
       .proof.convergence_view_version = .proof.candidate_view_version
     else . end' "$REFERENCE_FILE" > "$WRONG_CONVERGENCE_VERSION_FILE"
run_verdict SOAK_REFERENCE_FORK_FILE="$WRONG_CONVERGENCE_VERSION_FILE"
assert_has_reason reference_fork_jsonl_malformed_or_unknown_record

DUPLICATE_TERMINAL_FILE="$TEST_TMP/duplicate-terminal-reference-fork.jsonl"
head -2 "$REFERENCE_FILE" > "$DUPLICATE_TERMINAL_FILE"
sed '2s/reference-fork-reconciliation:2/reference-fork-reconciliation:3/' \
    "$REFERENCE_FILE" | sed -n '2p' >> "$DUPLICATE_TERMINAL_FILE"
tail -1 "$REFERENCE_FILE" >> "$DUPLICATE_TERMINAL_FILE"
run_verdict SOAK_REFERENCE_FORK_FILE="$DUPLICATE_TERMINAL_FILE"
assert_has_reason reference_fork_jsonl_malformed_or_unknown_record

UNCOVERED_TAIL_FILE="$TEST_TMP/uncovered-tail-reference-fork.jsonl"
head -1 "$REFERENCE_FILE" > "$UNCOVERED_TAIL_FILE"
tail -1 "$REFERENCE_FILE" >> "$UNCOVERED_TAIL_FILE"
sed -n '2p' "$REFERENCE_FILE" >> "$UNCOVERED_TAIL_FILE"
run_verdict SOAK_REFERENCE_FORK_FILE="$UNCOVERED_TAIL_FILE"
assert_has_reason reference_fork_summary_does_not_cover_tail

UNBOUND_SUMMARY_FILE="$TEST_TMP/unbound-summary-reference-fork.jsonl"
jq -c \
    'if .record_type == "reference_fork_summary" then .raw_summary_generated_at_ms += 1 else . end' \
    "$REFERENCE_FILE" > "$UNBOUND_SUMMARY_FILE"
run_verdict SOAK_REFERENCE_FORK_FILE="$UNBOUND_SUMMARY_FILE"
assert_has_reason reference_fork_acceptance_v2_invalid_or_unbound

PENDING_REFERENCE_FILE="$TEST_TMP/pending-reference-fork.jsonl"
head -1 "$REFERENCE_FILE" > "$PENDING_REFERENCE_FILE"
tail -1 "$REFERENCE_FILE" | jq -c \
    '.counts.reconciled = 0
     | .counts.reconciled_upstream_reference_fork = 0
     | .counts.pending = 1
     | .acceptance_v2.reconciled_reference_fork_count = 0
     | .acceptance_v2.reconciled_upstream_reference_fork_count = 0
     | .acceptance_v2.effective_non_resync_true_drift_count = 1
     | .acceptance_v2.pending_reference_fork_count = 1
     | .acceptance_v2.pass = false' >> "$PENDING_REFERENCE_FILE"
run_verdict SOAK_REFERENCE_FORK_FILE="$PENDING_REFERENCE_FILE"
assert_has_reason reference_fork_acceptance_v2_failed

# Missing producer evidence is a real candidate, not malformed JSON or a successful proof.
NULL_LOCATOR_PENDING_FILE="$TEST_TMP/null-locator-pending.jsonl"
jq -c 'if .record_type == "reference_fork_candidate" then
         .reference_producer_instance_id = null | .reference_root_causal_seq = null
         | .inspection.view_reference_producer_instance_id = null
         | .inspection.view_reference_root_causal_seq = null
       else . end' "$PENDING_REFERENCE_FILE" > "$NULL_LOCATOR_PENDING_FILE"
run_verdict SOAK_REFERENCE_FORK_FILE="$NULL_LOCATOR_PENDING_FILE"
grep -q 'candidates=1.*pending=1' "$VERDICT_FILE"
assert_has_reason reference_fork_acceptance_v2_failed
assert_lacks_reason reference_fork_jsonl_malformed_or_unknown_record
assert_lacks_reason reference_fork_acceptance_v2_invalid_or_unbound

NULL_LOCATOR_UNRESOLVED_FILE="$TEST_TMP/null-locator-unresolved.jsonl"
head -1 "$NULL_LOCATOR_PENDING_FILE" > "$NULL_LOCATOR_UNRESOLVED_FILE"
sed -n '2p' "$REFERENCE_FILE" | jq -c '
    .status = "UNRESOLVED" | .reason_codes = ["producer_locator_unavailable"]
    | del(.proof)' >> "$NULL_LOCATOR_UNRESOLVED_FILE"
tail -1 "$NULL_LOCATOR_PENDING_FILE" | jq -c '
    .counts.pending = 0 | .counts.unresolved = 1
    | .acceptance_v2.pending_reference_fork_count = 0
    | .acceptance_v2.unresolved_reference_fork_count = 1' >> "$NULL_LOCATOR_UNRESOLVED_FILE"
run_verdict SOAK_REFERENCE_FORK_FILE="$NULL_LOCATOR_UNRESOLVED_FILE"
grep -q 'candidates=1.*pending=0.*unresolved=1' "$VERDICT_FILE"
grep -q '^RESULT: REVIEW' "$VERDICT_FILE"
assert_has_reason reference_fork_acceptance_v2_failed
assert_lacks_reason reference_fork_jsonl_malformed_or_unknown_record
assert_lacks_reason reference_fork_acceptance_v2_invalid_or_unbound

INVALID_LOCATOR_FILE="$TEST_TMP/invalid-locator.jsonl"
# Rust's actual candidate serializer emits top-level null but omits both None inspection fields.
# report.rs verifies that serialization/roundtrip; consume that wire shape, including PENDING.
OMITTED_INSPECTION_LOCATOR_FILE="$TEST_TMP/omitted-inspection-locator.jsonl"
for source_file in "$NULL_LOCATOR_PENDING_FILE" "$NULL_LOCATOR_UNRESOLVED_FILE"; do
    jq -c 'if .record_type == "reference_fork_candidate" then
             del(.inspection.view_reference_producer_instance_id,
                 .inspection.view_reference_root_causal_seq)
           else . end' "$source_file" > "$OMITTED_INSPECTION_LOCATOR_FILE"
    run_verdict SOAK_REFERENCE_FORK_FILE="$OMITTED_INSPECTION_LOCATOR_FILE"
    grep -q 'candidates=1' "$VERDICT_FILE"
    assert_has_reason reference_fork_acceptance_v2_failed
    assert_lacks_reason reference_fork_jsonl_malformed_or_unknown_record
    assert_lacks_reason reference_fork_acceptance_v2_invalid_or_unbound
done
for mutation in \
    'del(.reference_producer_instance_id)' \
    'del(.reference_root_causal_seq)' \
    '.reference_root_causal_seq = 1 | .inspection.view_reference_root_causal_seq = 1' \
    '.reference_producer_instance_id = "producer-a" | .inspection.view_reference_producer_instance_id = "producer-a"' \
    'del(.inspection.view_reference_producer_instance_id)' \
    'del(.inspection.view_reference_root_causal_seq)' \
    '.reference_producer_instance_id = "" | .inspection.view_reference_producer_instance_id = "" | .reference_root_causal_seq = 1 | .inspection.view_reference_root_causal_seq = 1' \
    '.reference_producer_instance_id = "producer-a" | .inspection.view_reference_producer_instance_id = "producer-a" | .reference_root_causal_seq = true | .inspection.view_reference_root_causal_seq = true'; do
    jq -c "if .record_type == \"reference_fork_candidate\" then $mutation else . end" \
        "$NULL_LOCATOR_UNRESOLVED_FILE" > "$INVALID_LOCATOR_FILE"
    run_verdict SOAK_REFERENCE_FORK_FILE="$INVALID_LOCATOR_FILE"
    assert_has_reason reference_fork_jsonl_malformed_or_unknown_record
done

for mutation in \
    '.inspection.view_reference_producer_instance_id = null' \
    '.inspection.view_reference_root_causal_seq = null'; do
    jq -c "if .record_type == \"reference_fork_candidate\" then $mutation else . end" \
        "$OMITTED_INSPECTION_LOCATOR_FILE" > "$INVALID_LOCATOR_FILE"
    run_verdict SOAK_REFERENCE_FORK_FILE="$INVALID_LOCATOR_FILE"
    assert_has_reason reference_fork_jsonl_malformed_or_unknown_record
done

# Even an otherwise valid proof cannot reconcile a candidate whose locator was absent.
jq -c 'if .record_type == "reference_fork_candidate" then
         .reference_producer_instance_id = null | .reference_root_causal_seq = null
         | .inspection.view_reference_producer_instance_id = null
         | .inspection.view_reference_root_causal_seq = null
       else . end' "$REFERENCE_FILE" > "$INVALID_LOCATOR_FILE"
run_verdict SOAK_REFERENCE_FORK_FILE="$INVALID_LOCATOR_FILE"
assert_has_reason reference_fork_jsonl_malformed_or_unknown_record
grep -q '^RESULT: REVIEW' "$VERDICT_FILE"

cp "$BASE_VALIDATION_FILE" "$VALIDATION_FILE"
cp "$BASE_REFERENCE_FILE" "$REFERENCE_FILE"

MUTATING_VALIDATION_FILE="$TEST_TMP/mutating-validation.jsonl"
cp "$VALIDATION_FILE" "$MUTATING_VALIDATION_FILE"
(
    sleep 0.2
    printf '{}\n' >> "$MUTATING_VALIDATION_FILE"
) &
MUTATING_VALIDATION_PID=$!
run_verdict \
    SOAK_VALIDATION_FILE="$MUTATING_VALIDATION_FILE" \
    SOAK_BEFORE_FINAL_PROBE_DELAY_SECONDS=0.5
wait "$MUTATING_VALIDATION_PID"
assert_has_reason validation_or_binding_inputs_changed_during_generation

MUTATING_REFERENCE_FILE="$TEST_TMP/mutating-reference-fork.jsonl"
cp "$REFERENCE_FILE" "$MUTATING_REFERENCE_FILE"
(
    sleep 0.2
    touch "$MUTATING_REFERENCE_FILE"
) &
MUTATING_REFERENCE_PID=$!
run_verdict \
    SOAK_REFERENCE_FORK_FILE="$MUTATING_REFERENCE_FILE" \
    SOAK_BEFORE_FINAL_PROBE_DELAY_SECONDS=0.5
wait "$MUTATING_REFERENCE_PID"
assert_has_reason validation_or_binding_inputs_changed_during_generation

MUTATING_PROOF_FILE="$TEST_TMP/mutating-proof.json"
cp "$PROOF_FILE" "$MUTATING_PROOF_FILE"
(
    sleep 0.2
    touch "$MUTATING_PROOF_FILE"
) &
MUTATING_PROOF_PID=$!
run_verdict \
    SOAK_MARKETDATA_PROOF_FILE="$MUTATING_PROOF_FILE" \
    SOAK_BEFORE_FINAL_PROBE_DELAY_SECONDS=0.5
wait "$MUTATING_PROOF_PID"
assert_has_reason validation_or_binding_inputs_changed_during_generation

UNSTABLE_VALIDATION_FILE="$TEST_TMP/unstable-validation.jsonl"
printf '%s' "$(head -1 "$VALIDATION_FILE")" > "$UNSTABLE_VALIDATION_FILE"
run_verdict SOAK_VALIDATION_FILE="$UNSTABLE_VALIDATION_FILE"
assert_has_reason validation_jsonl_snapshot_unstable

UNSTABLE_REFERENCE_FILE="$TEST_TMP/unstable-reference-fork.jsonl"
printf '%s' "$(head -1 "$REFERENCE_FILE")" > "$UNSTABLE_REFERENCE_FILE"
run_verdict SOAK_REFERENCE_FORK_FILE="$UNSTABLE_REFERENCE_FILE"
assert_has_reason reference_fork_jsonl_snapshot_unstable

run_verdict SOAK_MARKETDATA_PROOF_FILE="$TEST_TMP/missing.json"
assert_has_reason marketdata_continuity_proof_missing_or_invalid

EQUAL_ANCHOR_PROOF="$TEST_TMP/equal-anchor-proof.json"
jq '.journal_anchor_realtime_us = 1784901161000000' "$PROOF_FILE" \
    > "$EQUAL_ANCHOR_PROOF"
run_verdict SOAK_MARKETDATA_PROOF_FILE="$EQUAL_ANCHOR_PROOF"
assert_has_reason marketdata_continuity_backfill_range_invalid

INVALID_BOUND_TIMESTAMP_PROOF="$TEST_TMP/invalid-bound-timestamp-proof.json"
jq '.bound_at_epoch_ms += 1' "$PROOF_FILE" > "$INVALID_BOUND_TIMESTAMP_PROOF"
run_verdict SOAK_MARKETDATA_PROOF_FILE="$INVALID_BOUND_TIMESTAMP_PROOF"
assert_has_reason marketdata_continuity_proof_missing_or_invalid

INCOMPLETE_BACKFILL_PROOF="$TEST_TMP/incomplete-backfill-proof.json"
jq '.journal_audited_through_epoch_ms -= 1' "$PROOF_FILE" \
    > "$INCOMPLETE_BACKFILL_PROOF"
run_verdict SOAK_MARKETDATA_PROOF_FILE="$INCOMPLETE_BACKFILL_PROOF"
assert_has_reason marketdata_continuity_proof_missing_or_invalid

run_verdict SOAK_MARKETDATA_MAIN_PID=999
assert_has_reason marketdata_main_pid_changed
test -e "$BREACH_FILE"
run_verdict
assert_has_reason continuity_breach_latched
rm -f "$BREACH_FILE"

run_verdict SOAK_MARKETDATA_INVOCATION_ID=changed
assert_has_reason marketdata_invocation_changed
rm -f "$BREACH_FILE"

run_verdict SOAK_HOST_BOOT_ID=changed-boot
assert_has_reason host_boot_id_changed
rm -f "$BREACH_FILE"

run_verdict SOAK_MARKETDATA_ACTIVE_ENTER_MONOTONIC=999
assert_has_reason marketdata_active_enter_changed
rm -f "$BREACH_FILE"

run_verdict SOAK_MARKETDATA_NRESTARTS=1
assert_has_reason marketdata_restart_count_changed
rm -f "$BREACH_FILE"

run_verdict SOAK_MARKETDATA_BINARY_SHA256=bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb
assert_has_reason marketdata_binary_hash_changed
rm -f "$BREACH_FILE"

run_verdict SOAK_RELEASE_MANIFEST_SHA256=cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc
assert_has_reason release_manifest_hash_changed
rm -f "$BREACH_FILE"

run_verdict SOAK_EXPECTED_RUN_ID=1784901161061-99999
assert_has_reason marketdata_continuity_proof_run_mismatch

run_verdict SOAK_MARKETDATA_PROOF_JSON_OVERRIDE='{"schema_version":1,"schema_version":1}'
assert_has_reason marketdata_continuity_proof_missing_or_invalid

run_verdict SOAK_DAILY_TEMPERATURE_JOURNAL_COUNT=1
assert_has_reason daily_temperature_ran_during_window
test -e "$BREACH_FILE"
run_verdict
assert_has_reason continuity_breach_latched
rm -f "$BREACH_FILE"

run_verdict_with_failed_journal
assert_has_reason daily_temperature_journal_check_failed
grep -q '^RESULT: REVIEW' "$VERDICT_FILE"

run_verdict SOAK_POST_VALIDATOR_MAIN_PID=999
assert_has_reason continuity_changed_during_verdict_generation
test -e "$BREACH_FILE"
rm -f "$BREACH_FILE"

run_bind_case() {
    bind_proof=$1
    shift
    env \
        SOAK_TEST_MODE=1 \
        SOAK_MARKETDATA_PROOF_FILE="$bind_proof" \
        SOAK_CONTINUITY_BREACH_FILE="$TEST_TMP/bind-breach.json" \
        SOAK_START_OVERRIDE="$START" \
        SOAK_START_EPOCH_MS="$START_MS" \
        SOAK_EXPECTED_RUN_ID=1784901161061-33098 \
        SOAK_RELEASE_ID=/home/zhengmao/releases/test \
        SOAK_CRYPTO_STATUS=active \
        SOAK_HOST_BOOT_ID="$HOST_BOOT_ID" \
        SOAK_TEMPERATURE_STATUS=inactive \
        SOAK_MARKETDATA_MAIN_PID="$MARKETDATA_PID" \
        SOAK_MARKETDATA_INVOCATION_ID="$MARKETDATA_INVOCATION" \
        SOAK_MARKETDATA_ACTIVE_ENTER_TIMESTAMP="Fri 2026-07-24 13:45:05 UTC" \
        SOAK_MARKETDATA_ACTIVE_ENTER_EPOCH_MS="$MARKETDATA_START_MS" \
        SOAK_MARKETDATA_ACTIVE_ENTER_MONOTONIC="$MARKETDATA_MONOTONIC" \
        SOAK_MARKETDATA_NRESTARTS=0 \
        SOAK_MARKETDATA_BINARY_SHA256="$MARKETDATA_SHA" \
        SOAK_RELEASE_MANIFEST_SHA256="$RELEASE_MANIFEST_SHA" \
        SOAK_RELEASE_BINARY_SHA256="$MARKETDATA_SHA" \
        SOAK_JOURNAL_ANCHOR_CURSOR="$JOURNAL_ANCHOR_CURSOR" \
        SOAK_JOURNAL_ANCHOR_REALTIME_US="$JOURNAL_ANCHOR_REALTIME_US" \
        SOAK_JOURNAL_VISIBILITY_OK=1 \
        SOAK_BOUND_AT_OVERRIDE=2026-07-24T14:00:00Z \
        SOAK_BOUND_AT_EPOCH_MS="$BOUND_AT_MS" \
        SOAK_JOURNAL_AUDITED_THROUGH_OVERRIDE=2026-07-24T14:00:00Z \
        SOAK_JOURNAL_AUDITED_THROUGH_EPOCH_MS="$BOUND_AT_MS" \
        "$@" \
        "$REPO_ROOT/infra/soak/bind-marketdata-continuity.sh"
}

if run_bind_case "$TEST_TMP/bind-journal-failure.json" \
    SOAK_JOURNALCTL_BIN=/usr/bin/false >/dev/null 2>&1; then
    printf 'binding unexpectedly accepted a failed journal query\n' >&2
    exit 1
fi
if run_bind_case "$TEST_TMP/bind-daily-journal.json" \
    SOAK_DAILY_TEMPERATURE_JOURNAL_COUNT=1 >/dev/null 2>&1; then
    printf 'binding unexpectedly accepted daily-temperature journal activity\n' >&2
    exit 1
fi
jq -e '.reason == "daily_temperature_journal_activity"' \
    "$TEST_TMP/bind-breach.json" >/dev/null
rm -f "$TEST_TMP/bind-breach.json"
if run_bind_case "$TEST_TMP/bind-post-daily-journal.json" \
    SOAK_DAILY_TEMPERATURE_JOURNAL_COUNT=0 \
    SOAK_POST_DAILY_TEMPERATURE_JOURNAL_COUNT=1 >/dev/null 2>&1; then
    printf 'binding unexpectedly missed post-probe daily journal activity\n' >&2
    exit 1
fi
jq -e '.reason == "daily_temperature_journal_activity"' \
    "$TEST_TMP/bind-breach.json" >/dev/null
rm -f "$TEST_TMP/bind-breach.json"
if run_bind_case "$TEST_TMP/bind-daily-active.json" \
    SOAK_DAILY_TEMPERATURE_JOURNAL_COUNT=0 \
    SOAK_JOURNAL_VISIBILITY_OK=1 \
    SOAK_TEMPERATURE_STATUS=active >/dev/null 2>&1; then
    printf 'binding unexpectedly accepted active daily-temperature\n' >&2
    exit 1
fi
test -e "$TEST_TMP/bind-breach.json"
rm -f "$TEST_TMP/bind-breach.json"
if run_bind_case "$TEST_TMP/bind-late-marketdata.json" \
    SOAK_DAILY_TEMPERATURE_JOURNAL_COUNT=0 \
    SOAK_JOURNAL_VISIBILITY_OK=1 \
    SOAK_MARKETDATA_ACTIVE_ENTER_EPOCH_MS="$((START_MS + 1))" >/dev/null 2>&1; then
    printf 'binding unexpectedly accepted marketdata started after soak\n' >&2
    exit 1
fi
if run_bind_case "$TEST_TMP/bind-late-anchor.json" \
    SOAK_DAILY_TEMPERATURE_JOURNAL_COUNT=0 \
    SOAK_JOURNAL_ANCHOR_REALTIME_US="$((START_MS * 1000 + 1))" >/dev/null 2>&1; then
    printf 'binding unexpectedly accepted a late journal anchor\n' >&2
    exit 1
fi
if run_bind_case "$TEST_TMP/bind-incomplete-range.json" \
    SOAK_DAILY_TEMPERATURE_JOURNAL_COUNT=0 \
    SOAK_JOURNAL_AUDITED_THROUGH_EPOCH_MS="$((BOUND_AT_MS - 1))" >/dev/null 2>&1; then
    printf 'binding unexpectedly accepted an incomplete journal range\n' >&2
    exit 1
fi
if run_bind_case "$TEST_TMP/bind-unstable-identity.json" \
    SOAK_DAILY_TEMPERATURE_JOURNAL_COUNT=0 \
    SOAK_POST_MARKETDATA_MAIN_PID=999 >/dev/null 2>&1; then
    printf 'binding unexpectedly accepted a changing marketdata identity\n' >&2
    exit 1
fi
jq -e '.reason == "continuity_changed_during_binding"' \
    "$TEST_TMP/bind-breach.json" >/dev/null
rm -f "$TEST_TMP/bind-breach.json"

BIND_PROOF="$TEST_TMP/bound.json"
env \
    SOAK_TEST_MODE=1 \
    SOAK_MARKETDATA_PROOF_FILE="$BIND_PROOF" \
    SOAK_CONTINUITY_BREACH_FILE="$TEST_TMP/bind-breach.json" \
    SOAK_START_OVERRIDE="$START" \
    SOAK_START_EPOCH_MS="$START_MS" \
    SOAK_EXPECTED_RUN_ID=1784901161061-33098 \
    SOAK_RELEASE_ID=/home/zhengmao/releases/test \
    SOAK_CRYPTO_STATUS=active \
    SOAK_HOST_BOOT_ID="$HOST_BOOT_ID" \
    SOAK_TEMPERATURE_STATUS=inactive \
    SOAK_MARKETDATA_MAIN_PID="$MARKETDATA_PID" \
    SOAK_MARKETDATA_INVOCATION_ID="$MARKETDATA_INVOCATION" \
    SOAK_MARKETDATA_ACTIVE_ENTER_TIMESTAMP="Fri 2026-07-24 13:45:05 UTC" \
    SOAK_MARKETDATA_ACTIVE_ENTER_EPOCH_MS="$MARKETDATA_START_MS" \
    SOAK_MARKETDATA_ACTIVE_ENTER_MONOTONIC="$MARKETDATA_MONOTONIC" \
    SOAK_MARKETDATA_NRESTARTS=0 \
    SOAK_MARKETDATA_BINARY_SHA256="$MARKETDATA_SHA" \
    SOAK_RELEASE_MANIFEST_SHA256="$RELEASE_MANIFEST_SHA" \
    SOAK_RELEASE_BINARY_SHA256="$MARKETDATA_SHA" \
    SOAK_JOURNAL_ANCHOR_CURSOR="$JOURNAL_ANCHOR_CURSOR" \
    SOAK_JOURNAL_ANCHOR_REALTIME_US="$JOURNAL_ANCHOR_REALTIME_US" \
    SOAK_JOURNAL_VISIBILITY_OK=1 \
    SOAK_DAILY_TEMPERATURE_JOURNAL_COUNT=0 \
    SOAK_BOUND_AT_OVERRIDE=2026-07-24T14:00:00Z \
    SOAK_BOUND_AT_EPOCH_MS="$BOUND_AT_MS" \
    SOAK_JOURNAL_AUDITED_THROUGH_OVERRIDE=2026-07-24T14:00:00Z \
    SOAK_JOURNAL_AUDITED_THROUGH_EPOCH_MS="$BOUND_AT_MS" \
    "$REPO_ROOT/infra/soak/bind-marketdata-continuity.sh" >/dev/null
jq -e \
    --arg invocation "$MARKETDATA_INVOCATION" \
    --arg sha "$MARKETDATA_SHA" \
    --arg manifest_sha "$RELEASE_MANIFEST_SHA" \
    '.schema_version == 1
     and .capture_mode == "backfill"
     and .validator_run_id == "1784901161061-33098"
     and .main_pid == 31965
     and .invocation_id == $invocation
     and .binary_sha256 == $sha
     and .release_binary_sha256 == $sha
     and .release_manifest_sha256 == $manifest_sha
     and .journal_audited_from == .soak_start
     and .journal_audited_through_epoch_ms == .bound_at_epoch_ms' \
    "$BIND_PROOF" >/dev/null
if BIND_PROOF_MODE=$(stat -c %a "$BIND_PROOF" 2>/dev/null); then
    :
else
    BIND_PROOF_MODE=$(stat -f %Lp "$BIND_PROOF")
fi
test "$BIND_PROOF_MODE" = 444

if env \
    SOAK_TEST_MODE=1 \
    SOAK_MARKETDATA_PROOF_FILE="$BIND_PROOF" \
    SOAK_CONTINUITY_BREACH_FILE="$TEST_TMP/bind-breach.json" \
    SOAK_START_OVERRIDE="$START" \
    SOAK_START_EPOCH_MS="$START_MS" \
    SOAK_EXPECTED_RUN_ID=1784901161061-33098 \
    SOAK_RELEASE_ID=/home/zhengmao/releases/test \
    SOAK_CRYPTO_STATUS=active \
    SOAK_HOST_BOOT_ID="$HOST_BOOT_ID" \
    SOAK_TEMPERATURE_STATUS=inactive \
    SOAK_MARKETDATA_MAIN_PID="$MARKETDATA_PID" \
    SOAK_MARKETDATA_INVOCATION_ID="$MARKETDATA_INVOCATION" \
    SOAK_MARKETDATA_ACTIVE_ENTER_TIMESTAMP="Fri 2026-07-24 13:45:05 UTC" \
    SOAK_MARKETDATA_ACTIVE_ENTER_EPOCH_MS="$MARKETDATA_START_MS" \
    SOAK_MARKETDATA_ACTIVE_ENTER_MONOTONIC="$MARKETDATA_MONOTONIC" \
    SOAK_MARKETDATA_NRESTARTS=0 \
    SOAK_MARKETDATA_BINARY_SHA256="$MARKETDATA_SHA" \
    SOAK_RELEASE_MANIFEST_SHA256="$RELEASE_MANIFEST_SHA" \
    SOAK_RELEASE_BINARY_SHA256="$MARKETDATA_SHA" \
    SOAK_JOURNAL_ANCHOR_CURSOR="$JOURNAL_ANCHOR_CURSOR" \
    SOAK_JOURNAL_ANCHOR_REALTIME_US="$JOURNAL_ANCHOR_REALTIME_US" \
    SOAK_DAILY_TEMPERATURE_JOURNAL_COUNT=0 \
    "$REPO_ROOT/infra/soak/bind-marketdata-continuity.sh" >/dev/null 2>&1; then
    printf 'binding unexpectedly overwrote an existing proof\n' >&2
    exit 1
fi

if env -u SOAK_TEST_ROOT \
    SOAK_TEST_MODE=1 \
    SOAK_VALIDATION_FILE="$VALIDATION_FILE" \
    SOAK_REFERENCE_FORK_FILE="$REFERENCE_FILE" \
    SOAK_VERDICT_FILE="$TEST_TMP/guard-verdict.txt" \
    SOAK_MARKETDATA_PROOF_FILE="$PROOF_FILE" \
    SOAK_CONTINUITY_BREACH_FILE="$BREACH_FILE" \
    "$REPO_ROOT/infra/soak/soak-verdict.sh" >/dev/null 2>&1; then
    printf 'test mode unexpectedly accepted a missing SOAK_TEST_ROOT\n' >&2
    exit 1
fi

ESCAPE_PATH="$(dirname "$TEST_TMP")/pm-soak-continuity-escape"
if env \
    SOAK_TEST_MODE=1 \
    SOAK_VALIDATION_FILE="$VALIDATION_FILE" \
    SOAK_REFERENCE_FORK_FILE="$REFERENCE_FILE" \
    SOAK_VERDICT_FILE="$ESCAPE_PATH" \
    SOAK_MARKETDATA_PROOF_FILE="$PROOF_FILE" \
    SOAK_CONTINUITY_BREACH_FILE="$BREACH_FILE" \
    "$REPO_ROOT/infra/soak/soak-verdict.sh" >/dev/null 2>&1; then
    printf 'verdict test mode unexpectedly accepted an escaping output path\n' >&2
    exit 1
fi
if env \
    SOAK_TEST_MODE=1 \
    SOAK_VALIDATION_FILE="$VALIDATION_FILE" \
    SOAK_REFERENCE_FORK_FILE="$ESCAPE_PATH" \
    SOAK_VERDICT_FILE="$TEST_TMP/reference-guard-verdict.txt" \
    SOAK_MARKETDATA_PROOF_FILE="$PROOF_FILE" \
    SOAK_CONTINUITY_BREACH_FILE="$BREACH_FILE" \
    "$REPO_ROOT/infra/soak/soak-verdict.sh" >/dev/null 2>&1; then
    printf 'verdict test mode unexpectedly accepted an escaping reference path\n' >&2
    exit 1
fi
if env \
    SOAK_TEST_MODE=1 \
    SOAK_MARKETDATA_PROOF_FILE="$ESCAPE_PATH" \
    SOAK_CONTINUITY_BREACH_FILE="$BREACH_FILE" \
    SOAK_RELEASE_ID=/home/zhengmao/releases/test \
    "$REPO_ROOT/infra/soak/bind-marketdata-continuity.sh" >/dev/null 2>&1; then
    printf 'binder test mode unexpectedly accepted an escaping output path\n' >&2
    exit 1
fi
if env \
    SOAK_TEST_MODE=1 \
    SOAK_HEALTH_LOG_FILE="$ESCAPE_PATH" \
    SOAK_MARKETDATA_PROOF_FILE="$PROOF_FILE" \
    SOAK_CONTINUITY_BREACH_FILE="$BREACH_FILE" \
    "$REPO_ROOT/infra/soak/health-snapshot.sh" >/dev/null 2>&1; then
    printf 'health test mode unexpectedly accepted an escaping output path\n' >&2
    exit 1
fi
test ! -e "$ESCAPE_PATH"

LOCKED_VERDICT="$TEST_TMP/locked-verdict.txt"
LOCKED_DIR="$TEST_TMP/locked-verdict.lock"
printf 'RESULT: PASS-SO-FAR\n' > "$LOCKED_VERDICT"
mkdir "$LOCKED_DIR"
env \
    SOAK_TEST_MODE=1 \
    SOAK_VALIDATION_FILE="$VALIDATION_FILE" \
    SOAK_REFERENCE_FORK_FILE="$REFERENCE_FILE" \
    SOAK_VERDICT_FILE="$LOCKED_VERDICT" \
    SOAK_MARKETDATA_PROOF_FILE="$PROOF_FILE" \
    SOAK_CONTINUITY_BREACH_FILE="$BREACH_FILE" \
    SOAK_VERDICT_LOCK_DIR="$LOCKED_DIR" \
    "$REPO_ROOT/infra/soak/soak-verdict.sh"
grep -q verdict_generation_locked "$LOCKED_VERDICT"
grep -q '^RESULT: REVIEW' "$LOCKED_VERDICT"
rmdir "$LOCKED_DIR"

env \
    SOAK_TEST_MODE=1 \
    SOAK_HEALTH_LOG_FILE="$HEALTH_FILE" \
    SOAK_START_OVERRIDE="$START" \
    SOAK_MARKETDATA_PROOF_FILE="$PROOF_FILE" \
    SOAK_CONTINUITY_BREACH_FILE="$BREACH_FILE" \
    SOAK_EXPECTED_RUN_ID=1784901161061-33098 \
    SOAK_HEALTH_JSON_OVERRIDE='{"source":"crypto-hourly","asset_count":28}' \
    SOAK_TS_OVERRIDE=2026-07-24T14:00:00Z \
    SOAK_CRYPTO_STATUS=active \
    SOAK_HOST_BOOT_ID="$HOST_BOOT_ID" \
    SOAK_TEMPERATURE_STATUS=inactive \
    SOAK_MARKETDATA_MAIN_PID="$MARKETDATA_PID" \
    SOAK_MARKETDATA_INVOCATION_ID="$MARKETDATA_INVOCATION" \
    SOAK_MARKETDATA_ACTIVE_ENTER_MONOTONIC="$MARKETDATA_MONOTONIC" \
    SOAK_MARKETDATA_NRESTARTS=0 \
    SOAK_MARKETDATA_BINARY_SHA256="$MARKETDATA_SHA" \
    SOAK_RELEASE_MANIFEST_SHA256="$RELEASE_MANIFEST_SHA" \
    SOAK_RELEASE_BINARY_SHA256="$MARKETDATA_SHA" \
    SOAK_DAILY_TEMPERATURE_JOURNAL_COUNT=0 \
    SOAK_JOURNAL_VISIBILITY_OK=1 \
    "$REPO_ROOT/infra/soak/health-snapshot.sh"
jq -e \
    '.asset_count == 28
     and .continuity.marketdata_matches_expected == true
     and .continuity.current_marketdata.main_pid == 31965
     and .continuity.continuity_ok == true
     and .continuity.daily_temperature.status == "inactive"
     and .continuity.daily_temperature.journal_entries_since_start == 0' \
    "$HEALTH_FILE" >/dev/null

# Python preserves literal floats; jq 1.6 rewrites 31965.0 into integer JSON before the test.
INVALID_HEALTH_CASES="$TEST_TMP/invalid-health-proof-cases.txt"
python3 - "$PROOF_FILE" "$TEST_TMP" > "$INVALID_HEALTH_CASES" <<'PY'
import json
from pathlib import Path
import sys

proof = json.loads(Path(sys.argv[1]).read_text())
integer_fields = (
    "schema_version", "main_pid", "active_enter_epoch_ms", "active_enter_monotonic",
    "n_restarts", "bound_at_epoch_ms", "journal_anchor_realtime_us",
    "journal_audited_through_epoch_ms", "daily_temperature_journal_entries_at_bind",
)
cases = [
    ("float-" + field, json.dumps({**proof, field: float(proof[field])}))
    for field in integer_fields
]
cases.extend(
    (kind + "-main_pid", json.dumps({**proof, "main_pid": value}))
    for kind, value in [("boolean", True), ("string", str(proof["main_pid"])), ("null", None)]
)
cases.append(("missing-main_pid", json.dumps({key: value for key, value in proof.items() if key != "main_pid"})))
# Keep the complete valid proof so missing fields cannot mask removal of unique_object.
cases.append(("duplicate-schema_version", '{"schema_version":1,' + json.dumps(proof)[1:]))
for name, raw in cases:
    Path(sys.argv[2], name + "-proof.json").write_text(raw + "\n")
    print(name)
PY
while IFS= read -r health_case; do
    INVALID_HEALTH_FILE="$TEST_TMP/$health_case-health.jsonl"
    run_health "$INVALID_HEALTH_FILE" "$TEST_TMP/$health_case-proof.json" "$BREACH_FILE"
    if ! jq -e \
        '.continuity.proof_valid == false
         and .continuity.continuity_ok == false
         and .continuity.expected_marketdata == {}' \
        "$INVALID_HEALTH_FILE" >/dev/null; then
        printf 'invalid health proof was not rejected before jq: %s\n' "$health_case" >&2
        cat "$INVALID_HEALTH_FILE" >&2
        exit 1
    fi
done < "$INVALID_HEALTH_CASES"

LATCH_HEALTH_FILE="$TEST_TMP/latch-health.jsonl"
LATCH_HEALTH_BREACH="$TEST_TMP/health-breach.json"
env \
    SOAK_TEST_MODE=1 \
    SOAK_HEALTH_LOG_FILE="$LATCH_HEALTH_FILE" \
    SOAK_START_OVERRIDE="$START" \
    SOAK_MARKETDATA_PROOF_FILE="$PROOF_FILE" \
    SOAK_CONTINUITY_BREACH_FILE="$LATCH_HEALTH_BREACH" \
    SOAK_EXPECTED_RUN_ID=1784901161061-33098 \
    SOAK_HEALTH_JSON_OVERRIDE='{"source":"crypto-hourly","asset_count":28}' \
    SOAK_TS_OVERRIDE=2026-07-24T14:00:00Z \
    SOAK_CRYPTO_STATUS=active \
    SOAK_HOST_BOOT_ID="$HOST_BOOT_ID" \
    SOAK_TEMPERATURE_STATUS=inactive \
    SOAK_MARKETDATA_MAIN_PID="$MARKETDATA_PID" \
    SOAK_MARKETDATA_INVOCATION_ID="$MARKETDATA_INVOCATION" \
    SOAK_MARKETDATA_ACTIVE_ENTER_MONOTONIC="$MARKETDATA_MONOTONIC" \
    SOAK_MARKETDATA_NRESTARTS=0 \
    SOAK_MARKETDATA_BINARY_SHA256="$MARKETDATA_SHA" \
    SOAK_RELEASE_MANIFEST_SHA256="$RELEASE_MANIFEST_SHA" \
    SOAK_RELEASE_BINARY_SHA256="$MARKETDATA_SHA" \
    SOAK_DAILY_TEMPERATURE_JOURNAL_COUNT=1 \
    SOAK_JOURNAL_VISIBILITY_OK=1 \
    "$REPO_ROOT/infra/soak/health-snapshot.sh"
jq -e \
    '.continuity.continuity_ok == false
     and .continuity.continuity_breach_latched == true
     and .continuity.daily_temperature.journal_entries_since_start == 1' \
    "$LATCH_HEALTH_FILE" >/dev/null
jq -e '.reason == "daily_temperature_journal_activity"' \
    "$LATCH_HEALTH_BREACH" >/dev/null

FAILED_HEALTH_FILE="$TEST_TMP/failed-health.jsonl"
env \
    SOAK_TEST_MODE=1 \
    SOAK_HEALTH_LOG_FILE="$FAILED_HEALTH_FILE" \
    SOAK_START_OVERRIDE="$START" \
    SOAK_MARKETDATA_PROOF_FILE="$PROOF_FILE" \
    SOAK_CONTINUITY_BREACH_FILE="$BREACH_FILE" \
    SOAK_EXPECTED_RUN_ID=1784901161061-33098 \
    SOAK_HEALTH_JSON_OVERRIDE=not-json \
    SOAK_TS_OVERRIDE=2026-07-24T14:00:00Z \
    SOAK_CRYPTO_STATUS=active \
    SOAK_HOST_BOOT_ID="$HOST_BOOT_ID" \
    SOAK_TEMPERATURE_STATUS=inactive \
    SOAK_MARKETDATA_MAIN_PID="$MARKETDATA_PID" \
    SOAK_MARKETDATA_INVOCATION_ID="$MARKETDATA_INVOCATION" \
    SOAK_MARKETDATA_ACTIVE_ENTER_MONOTONIC="$MARKETDATA_MONOTONIC" \
    SOAK_MARKETDATA_NRESTARTS=0 \
    SOAK_MARKETDATA_BINARY_SHA256="$MARKETDATA_SHA" \
    SOAK_RELEASE_MANIFEST_SHA256="$RELEASE_MANIFEST_SHA" \
    SOAK_RELEASE_BINARY_SHA256="$MARKETDATA_SHA" \
    SOAK_JOURNALCTL_BIN=/usr/bin/false \
    "$REPO_ROOT/infra/soak/health-snapshot.sh"
jq -e \
    '.error == "dashboard_health_invalid_json"
     and .continuity.continuity_ok == false
     and .continuity.daily_temperature.journal_entries_since_start == null' \
    "$FAILED_HEALTH_FILE" >/dev/null

grep -Fxq \
    'PM_VALIDATOR_REFERENCE_FORK_OUTPUT=/home/zhengmao/soak/reference-fork.jsonl' \
    "$REPO_ROOT/infra/soak/crypto-hourly-validator.env"
grep -Fxq \
    'PM_MD_RECORDING_DIR=/var/lib/pm-reference-evidence' \
    "$REPO_ROOT/infra/soak/crypto-hourly-marketdata.env"
grep -Fxq \
    'PM_VALIDATOR_REFERENCE_EVIDENCE_DIR=/var/lib/pm-reference-evidence' \
    "$REPO_ROOT/infra/soak/crypto-hourly-validator.env"
grep -Fxq 'PM_VALIDATOR_REFERENCE_EVIDENCE_FRESHNESS_MS=90000' \
    "$REPO_ROOT/infra/soak/crypto-hourly-validator.env"
grep -Fxq 'PM_VALIDATOR_REFERENCE_FORK_MAX_PENDING=16' \
    "$REPO_ROOT/infra/soak/crypto-hourly-validator.env"
grep -Fxq 'PM_VALIDATOR_REFERENCE_FORK_MAX_SCAN_BYTES=68719476736' \
    "$REPO_ROOT/infra/soak/crypto-hourly-validator.env"
grep -Fxq 'PM_VALIDATOR_REFERENCE_FORK_RETRY_BASE_MS=1000' \
    "$REPO_ROOT/infra/soak/crypto-hourly-validator.env"
grep -Fxq 'PM_VALIDATOR_REFERENCE_FORK_RETRY_MAX_MS=60000' \
    "$REPO_ROOT/infra/soak/crypto-hourly-validator.env"
grep -Fxq 'PM_VALIDATOR_REFERENCE_FORK_MAX_PENDING_AGE_MS=43200000' \
    "$REPO_ROOT/infra/soak/crypto-hourly-validator.env"
grep -Fxq 'PM_MD_REDIS_RETIRED_EVIDENCE_TTL_SECS=86400' \
    "$REPO_ROOT/infra/soak/crypto-hourly-marketdata.env"
grep -Fxq 'PM_MD_REDIS_RETIRED_EVIDENCE_SETTLE_MS=30000' \
    "$REPO_ROOT/infra/soak/crypto-hourly-marketdata.env"
SOAK_VALIDATOR_UNIT="$REPO_ROOT/infra/soak/pm-soak-validator.service"
grep -Fxq 'Wants=pm-marketdata@crypto-hourly.service' "$SOAK_VALIDATOR_UNIT"
grep -Fxq \
    'After=redis-server.service pm-marketdata@crypto-hourly.service' \
    "$SOAK_VALIDATOR_UNIT"
if grep -Eq '^(Requires|BindsTo|PartOf)=' "$SOAK_VALIDATOR_UNIT"; then
    printf 'soak validator unit must not propagate marketdata stops\n' >&2
    grep -En '^(Requires|BindsTo|PartOf)=' "$SOAK_VALIDATOR_UNIT" >&2
    exit 1
fi
for unit in \
    "$SOAK_VALIDATOR_UNIT" \
    "$REPO_ROOT/infra/systemd/pm-validator@.service"; do
    grep -Fxq 'SupplementaryGroups=pm-reference-audit' "$unit"
    grep -Fxq 'ReadOnlyPaths=/var/lib/pm-reference-evidence' "$unit"
done
grep -Fxq 'SupplementaryGroups=pm-reference-audit' \
    "$REPO_ROOT/infra/systemd/pm-marketdata@.service"
grep -Fxq 'ReadWritePaths=/var/lib/pm-reference-evidence' \
    "$REPO_ROOT/infra/systemd/pm-marketdata@.service"
grep -Fxq 'UMask=0007' "$REPO_ROOT/infra/systemd/pm-marketdata@.service"

printf 'continuity tests passed\n'
