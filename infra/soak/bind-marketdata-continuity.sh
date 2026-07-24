#!/bin/bash
set -eu

TEST_MODE=${SOAK_TEST_MODE:-0}
if [ "$TEST_MODE" = 1 ]; then
    PROOF_FILE=${SOAK_MARKETDATA_PROOF_FILE:-}
    START_FILE=${SOAK_START_FILE:-/home/zhengmao/soak/SOAK-START.txt}
    RUN_FILE=${SOAK_RUN_ID_FILE:-/home/zhengmao/soak/SOAK-RUN-ID.txt}
    BREACH_FILE=${SOAK_CONTINUITY_BREACH_FILE:-}
    MARKETDATA_UNIT=${SOAK_MARKETDATA_UNIT:-pm-marketdata@crypto-hourly.service}
    MARKETDATA_BINARY=${SOAK_MARKETDATA_BINARY:-/usr/local/bin/pm-marketdata}
    TEST_ROOT=${SOAK_TEST_ROOT:-}
    if ! python3 - "$TEST_ROOT" "$PROOF_FILE" "$BREACH_FILE" <<'PY'
import os
import sys

root = os.path.realpath(sys.argv[1])
live = os.path.realpath("/home/zhengmao/soak")
if not sys.argv[1] or not os.path.isdir(root):
    raise SystemExit(1)
shared = os.path.commonpath([root, live])
if shared in {root, live}:
    raise SystemExit(1)
for raw in sys.argv[2:]:
    target = os.path.realpath(raw)
    if os.path.commonpath([root, target]) != root:
        raise SystemExit(1)
PY
    then
        printf 'test paths must stay inside an isolated SOAK_TEST_ROOT\n' >&2
        exit 1
    fi
else
    PROOF_FILE=/home/zhengmao/soak/SOAK-MARKETDATA-PROOF.json
    START_FILE=/home/zhengmao/soak/SOAK-START.txt
    RUN_FILE=/home/zhengmao/soak/SOAK-RUN-ID.txt
    BREACH_FILE=/home/zhengmao/soak/SOAK-CONTINUITY-BREACH.json
    MARKETDATA_UNIT=pm-marketdata@crypto-hourly.service
    MARKETDATA_BINARY=/usr/local/bin/pm-marketdata
fi
RELEASE=${SOAK_RELEASE_ID:-}
JOURNALCTL=${SOAK_JOURNALCTL_BIN:-journalctl}

if [ "$TEST_MODE" != 1 ] && env | grep -Eq \
    '^(SOAK_(TEST_ROOT|MARKETDATA_PROOF_FILE|START_FILE|RUN_ID_FILE|CONTINUITY_BREACH_FILE|MARKETDATA_UNIT|MARKETDATA_BINARY|START_OVERRIDE|START_EPOCH_MS|EXPECTED_RUN_ID|BOUND_AT_OVERRIDE|BOUND_AT_EPOCH_MS|HOST_BOOT_ID|CRYPTO_STATUS|TEMPERATURE_STATUS|MARKETDATA_(MAIN_PID|INVOCATION_ID|ACTIVE_ENTER_TIMESTAMP|ACTIVE_ENTER_EPOCH_MS|ACTIVE_ENTER_MONOTONIC|NRESTARTS|BINARY_SHA256)|RELEASE_(MANIFEST|BINARY)(_SHA256)?|POST_(HOST_BOOT_ID|CRYPTO_STATUS|TEMPERATURE_STATUS|MARKETDATA_(MAIN_PID|INVOCATION_ID|ACTIVE_ENTER_TIMESTAMP|ACTIVE_ENTER_EPOCH_MS|ACTIVE_ENTER_MONOTONIC|NRESTARTS|BINARY_SHA256)|RELEASE_(MANIFEST|BINARY)_SHA256|DAILY_TEMPERATURE_JOURNAL_COUNT)|JOURNAL_(ANCHOR_(CURSOR|REALTIME_US)|AUDITED_THROUGH(_EPOCH_MS|_OVERRIDE)?|VISIBILITY_OK)|DAILY_TEMPERATURE_JOURNAL_COUNT|JOURNALCTL_BIN))='; then
    printf 'test-only continuity override rejected outside SOAK_TEST_MODE=1\n' >&2
    exit 1
fi

if [ -z "$RELEASE" ]; then
    printf 'SOAK_RELEASE_ID is required\n' >&2
    exit 1
fi
if [ -e "$PROOF_FILE" ]; then
    printf 'continuity proof already exists: %s\n' "$PROOF_FILE" >&2
    exit 1
fi
if [ -e "$BREACH_FILE" ]; then
    printf 'continuity breach is already latched: %s\n' "$BREACH_FILE" >&2
    exit 1
fi

START=${SOAK_START_OVERRIDE:-$(head -1 "$START_FILE" 2>/dev/null || true)}
RUN_ID=${SOAK_EXPECTED_RUN_ID:-$(head -1 "$RUN_FILE" 2>/dev/null || true)}
if [ -z "$START" ]; then
    printf 'soak start is missing\n' >&2
    exit 1
fi
if [ -z "$RUN_ID" ]; then
    printf 'validator run id is missing\n' >&2
    exit 1
fi

latch_breach() {
    reason=$1
    details=$2
    if [ -e "$BREACH_FILE" ]; then
        return 0
    fi
    breach_tmp=$(mktemp "${BREACH_FILE}.tmp.XXXXXX")
    jq -n \
        --arg detected_at "$(date -u +%Y-%m-%dT%H:%M:%SZ)" \
        --arg soak_start "$START" \
        --arg validator_run_id "$RUN_ID" \
        --arg reason "$reason" \
        --arg details "$details" \
        '{schema_version: 1, detected_at: $detected_at, soak_start: $soak_start,
          validator_run_id: $validator_run_id, reason: $reason, details: $details}' \
        > "$breach_tmp"
    chmod 0444 "$breach_tmp"
    if ! ln "$breach_tmp" "$BREACH_FILE" 2>/dev/null && [ ! -e "$BREACH_FILE" ]; then
        rm -f "$breach_tmp"
        return 1
    fi
    rm -f "$breach_tmp"
}

if [ "${SOAK_START_EPOCH_MS+x}" = x ]; then
    START_MS=$SOAK_START_EPOCH_MS
else
    START_SECONDS=$(date -d "$START" +%s 2>/dev/null || echo 0)
    START_MS=$((START_SECONDS * 1000))
fi

MARKETDATA_STATUS=${SOAK_CRYPTO_STATUS:-$(systemctl is-active "$MARKETDATA_UNIT" 2>/dev/null || true)}
DAILY_STATUS=${SOAK_TEMPERATURE_STATUS:-$(systemctl is-active pm-marketdata@daily-temperature.service 2>/dev/null || true)}
HOST_BOOT_ID=${SOAK_HOST_BOOT_ID:-$(cat /proc/sys/kernel/random/boot_id 2>/dev/null || true)}
MARKETDATA_PID=${SOAK_MARKETDATA_MAIN_PID:-$(systemctl show -p MainPID --value "$MARKETDATA_UNIT" 2>/dev/null || true)}
MARKETDATA_INVOCATION=${SOAK_MARKETDATA_INVOCATION_ID:-$(systemctl show -p InvocationID --value "$MARKETDATA_UNIT" 2>/dev/null || true)}
MARKETDATA_START_TEXT=${SOAK_MARKETDATA_ACTIVE_ENTER_TIMESTAMP:-$(systemctl show -p ActiveEnterTimestamp --value "$MARKETDATA_UNIT" 2>/dev/null || true)}
MARKETDATA_START_MONOTONIC=${SOAK_MARKETDATA_ACTIVE_ENTER_MONOTONIC:-$(systemctl show -p ActiveEnterTimestampMonotonic --value "$MARKETDATA_UNIT" 2>/dev/null || true)}
MARKETDATA_RESTARTS=${SOAK_MARKETDATA_NRESTARTS:-$(systemctl show -p NRestarts --value "$MARKETDATA_UNIT" 2>/dev/null || true)}
MARKETDATA_BINARY_SHA256=${SOAK_MARKETDATA_BINARY_SHA256:-$(sha256sum "$MARKETDATA_BINARY" 2>/dev/null | awk 'NR == 1 {print $1}')}
RELEASE_MANIFEST=${SOAK_RELEASE_MANIFEST:-$RELEASE/MANIFEST.txt}
RELEASE_BINARY=${SOAK_RELEASE_BINARY:-$RELEASE/bin/pm-marketdata}
RELEASE_MANIFEST_SHA256=${SOAK_RELEASE_MANIFEST_SHA256:-$(sha256sum "$RELEASE_MANIFEST" 2>/dev/null | awk 'NR == 1 {print $1}')}
RELEASE_BINARY_SHA256=${SOAK_RELEASE_BINARY_SHA256:-$(sha256sum "$RELEASE_BINARY" 2>/dev/null | awk 'NR == 1 {print $1}')}
if [ "${SOAK_MARKETDATA_ACTIVE_ENTER_EPOCH_MS+x}" = x ]; then
    MARKETDATA_START_MS=$SOAK_MARKETDATA_ACTIVE_ENTER_EPOCH_MS
else
    MARKETDATA_START_SECONDS=$(date -d "$MARKETDATA_START_TEXT" +%s 2>/dev/null || echo 0)
    MARKETDATA_START_MS=$((MARKETDATA_START_SECONDS * 1000))
fi
JOURNAL_ANCHOR_CURSOR=${SOAK_JOURNAL_ANCHOR_CURSOR:-}
JOURNAL_ANCHOR_REALTIME_US=${SOAK_JOURNAL_ANCHOR_REALTIME_US:-}
if [ -z "$JOURNAL_ANCHOR_CURSOR" ] || [ -z "$JOURNAL_ANCHOR_REALTIME_US" ]; then
    if ! JOURNAL_ANCHOR_JSON=$("$JOURNALCTL" --system --no-pager -o json --until "$START" -n 1 2>/dev/null); then
        printf 'failed to establish journal coverage anchor\n' >&2
        exit 1
    fi
    JOURNAL_ANCHOR_CURSOR=$(jq -r '.__CURSOR // empty' <<< "$JOURNAL_ANCHOR_JSON")
    JOURNAL_ANCHOR_REALTIME_US=$(jq -r '.__REALTIME_TIMESTAMP // empty' <<< "$JOURNAL_ANCHOR_JSON")
fi

# Freeze the backfill boundary before querying journald.  The proof therefore
# describes an exact interval rather than claiming coverage through a timestamp
# sampled after the query completed.
BOUND_AT=${SOAK_BOUND_AT_OVERRIDE:-$(date -u +%Y-%m-%dT%H:%M:%SZ)}
if [ "${SOAK_BOUND_AT_EPOCH_MS+x}" = x ]; then
    BOUND_AT_MS=$SOAK_BOUND_AT_EPOCH_MS
else
    BOUND_AT_SECONDS=$(date -d "$BOUND_AT" +%s 2>/dev/null || echo 0)
    BOUND_AT_MS=$((BOUND_AT_SECONDS * 1000))
fi
JOURNAL_AUDITED_THROUGH=${SOAK_JOURNAL_AUDITED_THROUGH_OVERRIDE:-$BOUND_AT}
if [ "${SOAK_JOURNAL_AUDITED_THROUGH_EPOCH_MS+x}" = x ]; then
    JOURNAL_AUDITED_THROUGH_MS=$SOAK_JOURNAL_AUDITED_THROUGH_EPOCH_MS
else
    JOURNAL_AUDITED_THROUGH_SECONDS=$(date -d "$JOURNAL_AUDITED_THROUGH" +%s 2>/dev/null || echo 0)
    JOURNAL_AUDITED_THROUGH_MS=$((JOURNAL_AUDITED_THROUGH_SECONDS * 1000))
fi

if [ "${SOAK_DAILY_TEMPERATURE_JOURNAL_COUNT+x}" = x ]; then
    DAILY_JOURNAL_COUNT=$SOAK_DAILY_TEMPERATURE_JOURNAL_COUNT
else
    if ! DAILY_JOURNAL_JSON=$("$JOURNALCTL" --system -u pm-marketdata@daily-temperature.service --after-cursor "$JOURNAL_ANCHOR_CURSOR" --until "$JOURNAL_AUDITED_THROUGH" --no-pager -o json 2>/dev/null); then
        printf 'failed to audit daily-temperature journal\n' >&2
        exit 1
    fi
    if [ -z "$DAILY_JOURNAL_JSON" ]; then
        DAILY_JOURNAL_COUNT=0
    else
        DAILY_JOURNAL_COUNT=$(printf '%s\n' "$DAILY_JOURNAL_JSON" | wc -l | tr -d ' ')
    fi
fi

if [ "${SOAK_POST_DAILY_TEMPERATURE_JOURNAL_COUNT+x}" = x ]; then
    POST_DAILY_JOURNAL_COUNT=$SOAK_POST_DAILY_TEMPERATURE_JOURNAL_COUNT
elif [ "${SOAK_DAILY_TEMPERATURE_JOURNAL_COUNT+x}" = x ]; then
    POST_DAILY_JOURNAL_COUNT=$SOAK_DAILY_TEMPERATURE_JOURNAL_COUNT
else
    if ! POST_DAILY_JOURNAL_JSON=$("$JOURNALCTL" --system -u pm-marketdata@daily-temperature.service --after-cursor "$JOURNAL_ANCHOR_CURSOR" --no-pager -o json 2>/dev/null); then
        printf 'failed to repeat daily-temperature journal audit\n' >&2
        exit 1
    fi
    if [ -z "$POST_DAILY_JOURNAL_JSON" ]; then
        POST_DAILY_JOURNAL_COUNT=0
    else
        POST_DAILY_JOURNAL_COUNT=$(printf '%s\n' "$POST_DAILY_JOURNAL_JSON" | wc -l | tr -d ' ')
    fi
fi

POST_MARKETDATA_STATUS=${SOAK_POST_CRYPTO_STATUS:-${SOAK_CRYPTO_STATUS:-$(systemctl is-active "$MARKETDATA_UNIT" 2>/dev/null || true)}}
POST_DAILY_STATUS=${SOAK_POST_TEMPERATURE_STATUS:-${SOAK_TEMPERATURE_STATUS:-$(systemctl is-active pm-marketdata@daily-temperature.service 2>/dev/null || true)}}
POST_HOST_BOOT_ID=${SOAK_POST_HOST_BOOT_ID:-${SOAK_HOST_BOOT_ID:-$(cat /proc/sys/kernel/random/boot_id 2>/dev/null || true)}}
POST_MARKETDATA_PID=${SOAK_POST_MARKETDATA_MAIN_PID:-${SOAK_MARKETDATA_MAIN_PID:-$(systemctl show -p MainPID --value "$MARKETDATA_UNIT" 2>/dev/null || true)}}
POST_MARKETDATA_INVOCATION=${SOAK_POST_MARKETDATA_INVOCATION_ID:-${SOAK_MARKETDATA_INVOCATION_ID:-$(systemctl show -p InvocationID --value "$MARKETDATA_UNIT" 2>/dev/null || true)}}
POST_MARKETDATA_START_TEXT=${SOAK_POST_MARKETDATA_ACTIVE_ENTER_TIMESTAMP:-${SOAK_MARKETDATA_ACTIVE_ENTER_TIMESTAMP:-$(systemctl show -p ActiveEnterTimestamp --value "$MARKETDATA_UNIT" 2>/dev/null || true)}}
POST_MARKETDATA_START_MONOTONIC=${SOAK_POST_MARKETDATA_ACTIVE_ENTER_MONOTONIC:-${SOAK_MARKETDATA_ACTIVE_ENTER_MONOTONIC:-$(systemctl show -p ActiveEnterTimestampMonotonic --value "$MARKETDATA_UNIT" 2>/dev/null || true)}}
POST_MARKETDATA_RESTARTS=${SOAK_POST_MARKETDATA_NRESTARTS:-${SOAK_MARKETDATA_NRESTARTS:-$(systemctl show -p NRestarts --value "$MARKETDATA_UNIT" 2>/dev/null || true)}}
POST_MARKETDATA_BINARY_SHA256=${SOAK_POST_MARKETDATA_BINARY_SHA256:-${SOAK_MARKETDATA_BINARY_SHA256:-$(sha256sum "$MARKETDATA_BINARY" 2>/dev/null | awk 'NR == 1 {print $1}')}}
POST_RELEASE_MANIFEST_SHA256=${SOAK_POST_RELEASE_MANIFEST_SHA256:-${SOAK_RELEASE_MANIFEST_SHA256:-$(sha256sum "$RELEASE_MANIFEST" 2>/dev/null | awk 'NR == 1 {print $1}')}}
POST_RELEASE_BINARY_SHA256=${SOAK_POST_RELEASE_BINARY_SHA256:-${SOAK_RELEASE_BINARY_SHA256:-$(sha256sum "$RELEASE_BINARY" 2>/dev/null | awk 'NR == 1 {print $1}')}}
if [ "${SOAK_POST_MARKETDATA_ACTIVE_ENTER_EPOCH_MS+x}" = x ]; then
    POST_MARKETDATA_START_MS=$SOAK_POST_MARKETDATA_ACTIVE_ENTER_EPOCH_MS
elif [ "${SOAK_MARKETDATA_ACTIVE_ENTER_EPOCH_MS+x}" = x ]; then
    POST_MARKETDATA_START_MS=$SOAK_MARKETDATA_ACTIVE_ENTER_EPOCH_MS
else
    POST_MARKETDATA_START_SECONDS=$(date -d "$POST_MARKETDATA_START_TEXT" +%s 2>/dev/null || echo 0)
    POST_MARKETDATA_START_MS=$((POST_MARKETDATA_START_SECONDS * 1000))
fi
if [ "${SOAK_JOURNAL_VISIBILITY_OK+x}" = x ]; then
    JOURNAL_VISIBILITY_OK=$SOAK_JOURNAL_VISIBILITY_OK
elif JOURNAL_WITNESS_JSON=$("$JOURNALCTL" --system --cursor "$JOURNAL_ANCHOR_CURSOR" --no-pager -o json -n 1 2>/dev/null) \
    && jq -e --arg cursor "$JOURNAL_ANCHOR_CURSOR" \
        --arg boot_id "${POST_HOST_BOOT_ID//-/}" \
        '.__CURSOR == $cursor and ._BOOT_ID == $boot_id' >/dev/null 2>&1 \
        <<< "$JOURNAL_WITNESS_JSON"; then
    JOURNAL_VISIBILITY_OK=1
else
    JOURNAL_VISIBILITY_OK=0
fi

CAPTURE_MODE=${SOAK_CONTINUITY_CAPTURE_MODE:-backfill}

case "$MARKETDATA_STATUS" in
    active) ;;
    *) printf 'crypto marketdata is not active\n' >&2; exit 1 ;;
esac
case "$DAILY_STATUS" in
    inactive) ;;
    active)
        latch_breach daily_temperature_active_at_bind initial_probe
        printf 'daily-temperature is not inactive\n' >&2
        exit 1
        ;;
    *) printf 'daily-temperature is not inactive\n' >&2; exit 1 ;;
esac
case "$POST_MARKETDATA_STATUS:$POST_DAILY_STATUS" in
    active:inactive) ;;
    *:active)
        latch_breach daily_temperature_active_at_bind post_journal_probe
        printf 'daily-temperature became active during continuity binding\n' >&2
        exit 1
        ;;
    *) printf 'service state probe changed or failed during continuity binding\n' >&2; exit 1 ;;
esac
case "$CAPTURE_MODE" in
    at_start | backfill) ;;
    *) printf 'continuity capture mode is invalid\n' >&2; exit 1 ;;
esac
case "$START_MS:$BOUND_AT_MS:$JOURNAL_AUDITED_THROUGH_MS:$MARKETDATA_PID:$MARKETDATA_START_MS:$MARKETDATA_START_MONOTONIC:$MARKETDATA_RESTARTS:$DAILY_JOURNAL_COUNT:$POST_MARKETDATA_PID:$POST_MARKETDATA_START_MS:$POST_MARKETDATA_START_MONOTONIC:$POST_MARKETDATA_RESTARTS:$POST_DAILY_JOURNAL_COUNT:$JOURNAL_ANCHOR_REALTIME_US" in
    *[!0-9:]* | *::* | :* | *:) printf 'continuity inputs must be non-negative integers\n' >&2; exit 1 ;;
esac
if [ "$START_MS" -le 0 ] || [ "$JOURNAL_AUDITED_THROUGH_MS" -lt "$START_MS" ] || [ "$BOUND_AT_MS" -ne "$JOURNAL_AUDITED_THROUGH_MS" ] || [ "$BOUND_AT" != "$JOURNAL_AUDITED_THROUGH" ] || [ "$MARKETDATA_PID" -le 0 ] || [ "$MARKETDATA_START_MS" -le 0 ] || [ "$MARKETDATA_START_MONOTONIC" -le 0 ]; then
    printf 'continuity timestamps and pid must be positive\n' >&2
    exit 1
fi
if [ "$JOURNAL_ANCHOR_REALTIME_US" -ge "$((START_MS * 1000))" ] || [ -z "$JOURNAL_ANCHOR_CURSOR" ]; then
    printf 'journal coverage anchor is not strictly earlier than the soak start\n' >&2
    exit 1
fi
if [ "$JOURNAL_VISIBILITY_OK" != 1 ]; then
    printf 'journal visibility witness for crypto marketdata is missing\n' >&2
    exit 1
fi
if [ "$MARKETDATA_START_MS" -gt "$START_MS" ]; then
    printf 'marketdata process started after the soak window\n' >&2
    exit 1
fi
if [ "$POST_MARKETDATA_STATUS:$POST_DAILY_STATUS:$POST_HOST_BOOT_ID:$POST_MARKETDATA_PID:$POST_MARKETDATA_INVOCATION:$POST_MARKETDATA_START_TEXT:$POST_MARKETDATA_START_MS:$POST_MARKETDATA_START_MONOTONIC:$POST_MARKETDATA_RESTARTS:$POST_MARKETDATA_BINARY_SHA256:$POST_RELEASE_MANIFEST_SHA256:$POST_RELEASE_BINARY_SHA256" != "$MARKETDATA_STATUS:$DAILY_STATUS:$HOST_BOOT_ID:$MARKETDATA_PID:$MARKETDATA_INVOCATION:$MARKETDATA_START_TEXT:$MARKETDATA_START_MS:$MARKETDATA_START_MONOTONIC:$MARKETDATA_RESTARTS:$MARKETDATA_BINARY_SHA256:$RELEASE_MANIFEST_SHA256:$RELEASE_BINARY_SHA256" ]; then
    latch_breach continuity_changed_during_binding pre_and_post_probe_mismatch
    printf 'marketdata continuity changed during proof binding\n' >&2
    exit 1
fi
if [ -z "$MARKETDATA_INVOCATION" ]; then
    printf 'marketdata invocation id is missing\n' >&2
    exit 1
fi
if [ -z "$HOST_BOOT_ID" ]; then
    printf 'host boot id is missing\n' >&2
    exit 1
fi
case "$MARKETDATA_BINARY_SHA256" in
    *[!0-9a-f]*) printf 'marketdata binary sha256 is invalid\n' >&2; exit 1 ;;
esac
if [ "${#MARKETDATA_BINARY_SHA256}" -ne 64 ]; then
    printf 'marketdata binary sha256 is invalid\n' >&2
    exit 1
fi
case "$RELEASE_MANIFEST_SHA256:$RELEASE_BINARY_SHA256" in
    *[!0-9a-f:]*) printf 'release provenance sha256 is invalid\n' >&2; exit 1 ;;
esac
if [ "${#RELEASE_MANIFEST_SHA256}" -ne 64 ] || [ "${#RELEASE_BINARY_SHA256}" -ne 64 ]; then
    printf 'release provenance sha256 is invalid\n' >&2
    exit 1
fi
if [ "$RELEASE_BINARY_SHA256" != "$MARKETDATA_BINARY_SHA256" ]; then
    printf 'release marketdata binary does not match the live binary\n' >&2
    exit 1
fi
if [ "$DAILY_JOURNAL_COUNT" -ne 0 ] || [ "$POST_DAILY_JOURNAL_COUNT" -ne 0 ]; then
    latch_breach daily_temperature_journal_activity "first=$DAILY_JOURNAL_COUNT,second=$POST_DAILY_JOURNAL_COUNT"
    printf 'daily-temperature has journal activity inside the soak window\n' >&2
    exit 1
fi

PROOF_TMP=$(mktemp "${PROOF_FILE}.tmp.XXXXXX")
trap 'rm -f "$PROOF_TMP"' EXIT
jq -n \
    --arg unit "$MARKETDATA_UNIT" \
    --arg host_boot_id "$HOST_BOOT_ID" \
    --arg soak_start "$START" \
    --arg validator_run_id "$RUN_ID" \
    --arg bound_at "$BOUND_AT" \
    --arg capture_mode "$CAPTURE_MODE" \
    --arg release "$RELEASE" \
    --arg invocation_id "$MARKETDATA_INVOCATION" \
    --arg active_enter_timestamp "$MARKETDATA_START_TEXT" \
    --arg binary_path "$MARKETDATA_BINARY" \
    --arg binary_sha256 "$MARKETDATA_BINARY_SHA256" \
    --arg release_manifest_path "$RELEASE_MANIFEST" \
    --arg release_manifest_sha256 "$RELEASE_MANIFEST_SHA256" \
    --arg release_binary_path "$RELEASE_BINARY" \
    --arg release_binary_sha256 "$RELEASE_BINARY_SHA256" \
    --arg journal_anchor_cursor "$JOURNAL_ANCHOR_CURSOR" \
    --arg journal_audited_through "$JOURNAL_AUDITED_THROUGH" \
    --argjson main_pid "$MARKETDATA_PID" \
    --argjson bound_at_epoch_ms "$BOUND_AT_MS" \
    --argjson active_enter_epoch_ms "$MARKETDATA_START_MS" \
    --argjson active_enter_monotonic "$MARKETDATA_START_MONOTONIC" \
    --argjson n_restarts "$MARKETDATA_RESTARTS" \
    --argjson journal_anchor_realtime_us "$JOURNAL_ANCHOR_REALTIME_US" \
    --argjson journal_audited_through_epoch_ms "$JOURNAL_AUDITED_THROUGH_MS" \
    '{
        schema_version: 1,
        host_boot_id: $host_boot_id,
        unit: $unit,
        soak_start: $soak_start,
        validator_run_id: $validator_run_id,
        bound_at: $bound_at,
        bound_at_epoch_ms: $bound_at_epoch_ms,
        capture_mode: $capture_mode,
        release: $release,
        main_pid: $main_pid,
        invocation_id: $invocation_id,
        active_enter_timestamp: $active_enter_timestamp,
        active_enter_epoch_ms: $active_enter_epoch_ms,
        active_enter_monotonic: $active_enter_monotonic,
        n_restarts: $n_restarts,
        binary_path: $binary_path,
        binary_sha256: $binary_sha256,
        release_manifest_path: $release_manifest_path,
        release_manifest_sha256: $release_manifest_sha256,
        release_binary_path: $release_binary_path,
        release_binary_sha256: $release_binary_sha256,
        journal_anchor_cursor: $journal_anchor_cursor,
        journal_anchor_realtime_us: $journal_anchor_realtime_us,
        journal_audited_from: $soak_start,
        journal_audited_through: $journal_audited_through,
        journal_audited_through_epoch_ms: $journal_audited_through_epoch_ms,
        journal_visibility_witness: true,
        daily_temperature_journal_entries_at_bind: 0
    }' > "$PROOF_TMP"
chmod 0444 "$PROOF_TMP"
if ! ln "$PROOF_TMP" "$PROOF_FILE"; then
    printf 'continuity proof appeared concurrently: %s\n' "$PROOF_FILE" >&2
    exit 1
fi
rm -f "$PROOF_TMP"
trap - EXIT

printf 'bound marketdata continuity: %s\n' "$PROOF_FILE"
jq -c . "$PROOF_FILE"
