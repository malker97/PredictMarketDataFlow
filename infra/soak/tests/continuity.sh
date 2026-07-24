#!/bin/bash
set -eu

REPO_ROOT=$(cd "$(dirname "$0")/../../.." && pwd)
TEST_TMP=$(mktemp -d "${TMPDIR:-/tmp}/pm-soak-continuity.XXXXXX")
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
    '{record_type: "summary", generated_at_ms: $generated_at_ms,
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
    SOAK_VERDICT_FILE="$ESCAPE_PATH" \
    SOAK_MARKETDATA_PROOF_FILE="$PROOF_FILE" \
    SOAK_CONTINUITY_BREACH_FILE="$BREACH_FILE" \
    "$REPO_ROOT/infra/soak/soak-verdict.sh" >/dev/null 2>&1; then
    printf 'verdict test mode unexpectedly accepted an escaping output path\n' >&2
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

FLOAT_PROOF_FILE="$TEST_TMP/float-proof.json"
jq '.main_pid = 31965.0' "$PROOF_FILE" > "$FLOAT_PROOF_FILE"
FLOAT_HEALTH_FILE="$TEST_TMP/float-health.jsonl"
run_health "$FLOAT_HEALTH_FILE" "$FLOAT_PROOF_FILE" "$BREACH_FILE"
jq -e \
    '.continuity.proof_valid == false
     and .continuity.continuity_ok == false' \
    "$FLOAT_HEALTH_FILE" >/dev/null

DUPLICATE_HEALTH_FILE="$TEST_TMP/duplicate-health.jsonl"
run_health "$DUPLICATE_HEALTH_FILE" "$PROOF_FILE" "$BREACH_FILE" \
    SOAK_MARKETDATA_PROOF_JSON_OVERRIDE='{"schema_version":1,"schema_version":1}'
jq -e \
    '.continuity.proof_valid == false
     and .continuity.continuity_ok == false' \
    "$DUPLICATE_HEALTH_FILE" >/dev/null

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

printf 'continuity tests passed\n'
