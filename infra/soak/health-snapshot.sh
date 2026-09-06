#!/bin/bash
set -u

TEST_MODE=${SOAK_TEST_MODE:-0}
if [ "$TEST_MODE" = 1 ]; then
    OUTPUT=${SOAK_HEALTH_LOG_FILE:-}
    START_FILE=${SOAK_START_FILE:-/home/zhengmao/soak/SOAK-START.txt}
    RUN_FILE=${SOAK_RUN_ID_FILE:-/home/zhengmao/soak/SOAK-RUN-ID.txt}
    PROOF_FILE=${SOAK_MARKETDATA_PROOF_FILE:-}
    BREACH_FILE=${SOAK_CONTINUITY_BREACH_FILE:-}
    MARKETDATA_UNIT=${SOAK_MARKETDATA_UNIT:-pm-marketdata@crypto-hourly.service}
    MARKETDATA_BINARY=${SOAK_MARKETDATA_BINARY:-/usr/local/bin/pm-marketdata}
    HEALTH_URL=${SOAK_HEALTH_URL:-http://192.168.50.110:8080/api/v1/health}
    JOURNALCTL=${SOAK_JOURNALCTL_BIN:-journalctl}
    TEST_ROOT=${SOAK_TEST_ROOT:-}
    if ! python3 - "$TEST_ROOT" "$OUTPUT" "$PROOF_FILE" "$BREACH_FILE" <<'PY'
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
    TS=${SOAK_TS_OVERRIDE:-$(date -u +%Y-%m-%dT%H:%M:%SZ)}
    START=${SOAK_START_OVERRIDE:-$(head -1 "$START_FILE" 2>/dev/null || echo NOT_STARTED)}
    RUN_ID=${SOAK_EXPECTED_RUN_ID:-$(head -1 "$RUN_FILE" 2>/dev/null || true)}
else
    OUTPUT=/home/zhengmao/soak/health-log.jsonl
    START_FILE=/home/zhengmao/soak/SOAK-START.txt
    RUN_FILE=/home/zhengmao/soak/SOAK-RUN-ID.txt
    PROOF_FILE=/home/zhengmao/soak/SOAK-MARKETDATA-PROOF.json
    BREACH_FILE=/home/zhengmao/soak/SOAK-CONTINUITY-BREACH.json
    MARKETDATA_UNIT=pm-marketdata@crypto-hourly.service
    MARKETDATA_BINARY=/usr/local/bin/pm-marketdata
    HEALTH_URL=http://192.168.50.110:8080/api/v1/health
    JOURNALCTL=journalctl
    TS=$(date -u +%Y-%m-%dT%H:%M:%SZ)
    START=$(head -1 "$START_FILE" 2>/dev/null || echo NOT_STARTED)
    RUN_ID=$(head -1 "$RUN_FILE" 2>/dev/null || true)
fi

if [ "$TEST_MODE" != 1 ] && env | grep -Eq \
    '^(SOAK_(TEST_ROOT|HEALTH_LOG_FILE|START_FILE|RUN_ID_FILE|MARKETDATA_PROOF_FILE|CONTINUITY_BREACH_FILE|MARKETDATA_UNIT|MARKETDATA_BINARY|HEALTH_URL|TS_OVERRIDE|START_OVERRIDE|EXPECTED_RUN_ID|MARKETDATA_PROOF_JSON_OVERRIDE|HEALTH_JSON_OVERRIDE|HOST_BOOT_ID|CRYPTO_STATUS|TEMPERATURE_STATUS|MARKETDATA_(MAIN_PID|INVOCATION_ID|ACTIVE_ENTER_TIMESTAMP|ACTIVE_ENTER_MONOTONIC|NRESTARTS|BINARY_SHA256)|RELEASE_(MANIFEST|BINARY)_SHA256|DAILY_TEMPERATURE_JOURNAL_COUNT|JOURNAL_VISIBILITY_OK|JOURNALCTL_BIN))='; then
    jq -cn --arg ts "$TS" \
        '{ts: $ts, source: "crypto-hourly", error: "test_override_rejected"}' >> "$OUTPUT"
    exit 1
fi

latch_breach() {
    reason=$1
    details=$2
    if [ -e "$BREACH_FILE" ]; then
        return 0
    fi
    breach_tmp=$(mktemp "${BREACH_FILE}.tmp.XXXXXX") || return 1
    if ! jq -n \
        --arg detected_at "$(date -u +%Y-%m-%dT%H:%M:%SZ)" \
        --arg soak_start "$START" \
        --arg validator_run_id "$RUN_ID" \
        --arg reason "$reason" \
        --arg details "$details" \
        '{schema_version: 1, detected_at: $detected_at, soak_start: $soak_start,
          validator_run_id: $validator_run_id, reason: $reason, details: $details}' \
        > "$breach_tmp"; then
        rm -f "$breach_tmp"
        return 1
    fi
    if ! chmod 0444 "$breach_tmp"; then
        rm -f "$breach_tmp"
        return 1
    fi
    if ! ln "$breach_tmp" "$BREACH_FILE" 2>/dev/null && [ ! -e "$BREACH_FILE" ]; then
        rm -f "$breach_tmp"
        return 1
    fi
    rm -f "$breach_tmp"
}

RAW_PROOF_JSON=${SOAK_MARKETDATA_PROOF_JSON_OVERRIDE:-$(cat "$PROOF_FILE" 2>/dev/null || true)}
if PROOF_JSON=$(python3 -c '
import json
import sys

def unique_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate key")
        result[key] = value
    return result

value = json.load(sys.stdin, object_pairs_hook=unique_object)
if not isinstance(value, dict):
    raise SystemExit(1)
integer_fields = (
    "schema_version", "main_pid", "active_enter_epoch_ms", "active_enter_monotonic",
    "n_restarts", "bound_at_epoch_ms", "journal_anchor_realtime_us",
    "journal_audited_through_epoch_ms", "daily_temperature_journal_entries_at_bind",
)
if any(type(value.get(field)) is not int for field in integer_fields):
    raise SystemExit(1)
print(json.dumps(value, separators=(",", ":")))
' 2>/dev/null <<< "$RAW_PROOF_JSON"); then
    :
else
    PROOF_JSON='{}'
fi
MDSTATUS=${SOAK_CRYPTO_STATUS:-$(systemctl is-active "$MARKETDATA_UNIT" 2>/dev/null || true)}
MDBOOTID=${SOAK_HOST_BOOT_ID:-$(cat /proc/sys/kernel/random/boot_id 2>/dev/null || true)}
MDPID=${SOAK_MARKETDATA_MAIN_PID:-$(systemctl show -p MainPID --value "$MARKETDATA_UNIT" 2>/dev/null || true)}
MDINVOCATION=${SOAK_MARKETDATA_INVOCATION_ID:-$(systemctl show -p InvocationID --value "$MARKETDATA_UNIT" 2>/dev/null || true)}
MDSTARTTEXT=${SOAK_MARKETDATA_ACTIVE_ENTER_TIMESTAMP:-$(systemctl show -p ActiveEnterTimestamp --value "$MARKETDATA_UNIT" 2>/dev/null || true)}
MDSTARTMONO=${SOAK_MARKETDATA_ACTIVE_ENTER_MONOTONIC:-$(systemctl show -p ActiveEnterTimestampMonotonic --value "$MARKETDATA_UNIT" 2>/dev/null || true)}
MDRESTARTS=${SOAK_MARKETDATA_NRESTARTS:-$(systemctl show -p NRestarts --value "$MARKETDATA_UNIT" 2>/dev/null || true)}
MDBINSHA=${SOAK_MARKETDATA_BINARY_SHA256:-$(sha256sum "$MARKETDATA_BINARY" 2>/dev/null | awk 'NR == 1 {print $1}')}
RELEASEMANIFESTPATH=$(jq -r '.release_manifest_path // empty' <<< "$PROOF_JSON" 2>/dev/null || true)
RELEASEBINARYPATH=$(jq -r '.release_binary_path // empty' <<< "$PROOF_JSON" 2>/dev/null || true)
RELEASEMANIFESTSHA=${SOAK_RELEASE_MANIFEST_SHA256:-$(sha256sum "$RELEASEMANIFESTPATH" 2>/dev/null | awk 'NR == 1 {print $1}')}
RELEASEBINSHA=${SOAK_RELEASE_BINARY_SHA256:-$(sha256sum "$RELEASEBINARYPATH" 2>/dev/null | awk 'NR == 1 {print $1}')}
DAILYSTATUS=${SOAK_TEMPERATURE_STATUS:-$(systemctl is-active pm-marketdata@daily-temperature 2>/dev/null || true)}
JOURNALANCHOR=$(jq -r '.journal_anchor_cursor // empty' <<< "$PROOF_JSON" 2>/dev/null || true)
if [ "${SOAK_DAILY_TEMPERATURE_JOURNAL_COUNT+x}" = x ]; then
    DAILYJOURNALCOUNT=$SOAK_DAILY_TEMPERATURE_JOURNAL_COUNT
elif [ "$START" = "NOT_STARTED" ]; then
    DAILYJOURNALCOUNT=-1
elif [ -z "$JOURNALANCHOR" ]; then
    DAILYJOURNALCOUNT=-1
else
    if DAILYJOURNALJSON=$("$JOURNALCTL" --system -u pm-marketdata@daily-temperature.service --after-cursor "$JOURNALANCHOR" --no-pager -o json 2>/dev/null); then
        if [ -z "$DAILYJOURNALJSON" ]; then
            DAILYJOURNALCOUNT=0
        else
            DAILYJOURNALCOUNT=$(printf '%s\n' "$DAILYJOURNALJSON" | wc -l | tr -d ' ')
        fi
    else
        DAILYJOURNALCOUNT=-1
    fi
fi
if [ "${SOAK_JOURNAL_VISIBILITY_OK+x}" = x ]; then
    JOURNALVISIBILITYOK=$SOAK_JOURNAL_VISIBILITY_OK
elif [ -z "$JOURNALANCHOR" ]; then
    JOURNALVISIBILITYOK=0
elif JOURNALWITNESSJSON=$("$JOURNALCTL" --system --cursor "$JOURNALANCHOR" --no-pager -o json -n 1 2>/dev/null) \
    && jq -e --arg cursor "$JOURNALANCHOR" --arg boot_id "${MDBOOTID//-/}" \
        '.__CURSOR == $cursor and ._BOOT_ID == $boot_id' >/dev/null 2>&1 \
        <<< "$JOURNALWITNESSJSON"; then
    JOURNALVISIBILITYOK=1
else
    JOURNALVISIBILITYOK=0
fi
if [ "$JOURNALVISIBILITYOK" != 1 ]; then
    DAILYJOURNALCOUNT=-1
fi
LATCHFAILED=false
if [ ! -e "$BREACH_FILE" ]; then
    if case "$DAILYJOURNALCOUNT" in *[!0-9]* | '') false ;; *) [ "$DAILYJOURNALCOUNT" -gt 0 ] ;; esac; then
        latch_breach daily_temperature_journal_activity "health_snapshot_entries=$DAILYJOURNALCOUNT" || LATCHFAILED=true
    elif [ "$MDSTATUS" = inactive ] || [ "$DAILYSTATUS" = active ]; then
        latch_breach marketdata_service_state_changed "crypto=$MDSTATUS,daily_temperature=$DAILYSTATUS" || LATCHFAILED=true
    elif jq -e \
        '.schema_version == 1
         and (.host_boot_id | type) == "string"
         and (.main_pid | type) == "number"
         and (.invocation_id | type) == "string"
         and (.active_enter_monotonic | type) == "number"
         and (.n_restarts | type) == "number"
         and (.binary_sha256 | type) == "string"
         and (.release_manifest_sha256 | type) == "string"
         and (.release_binary_sha256 | type) == "string"' \
        >/dev/null 2>&1 <<< "$PROOF_JSON"; then
        EXPECTED_IDENTITY=$(jq -r '[.host_boot_id, (.main_pid|tostring), .invocation_id,
            (.active_enter_monotonic|tostring), (.n_restarts|tostring), .binary_sha256,
            .release_manifest_sha256, .release_binary_sha256] | join(":")' <<< "$PROOF_JSON")
        CURRENT_IDENTITY="$MDBOOTID:$MDPID:$MDINVOCATION:$MDSTARTMONO:$MDRESTARTS:$MDBINSHA:$RELEASEMANIFESTSHA:$RELEASEBINSHA"
        case "$MDPID:$MDSTARTMONO:$MDRESTARTS:$MDBINSHA:$RELEASEMANIFESTSHA:$RELEASEBINSHA" in
            *[!0-9a-f:]* | *::* | :* | *:) ;;
            *)
                if [ -n "$MDBOOTID" ] && [ -n "$MDINVOCATION" ] && [ "$CURRENT_IDENTITY" != "$EXPECTED_IDENTITY" ]; then
                    latch_breach continuity_baseline_mismatch health_snapshot || LATCHFAILED=true
                fi
                ;;
        esac
    fi
fi
if [ -e "$BREACH_FILE" ]; then
    BREACHLATCHED=true
else
    BREACHLATCHED=false
fi

if [ "${SOAK_HEALTH_JSON_OVERRIDE+x}" = x ]; then
    HEALTH=$SOAK_HEALTH_JSON_OVERRIDE
elif ! HEALTH=$(curl -fsS --connect-timeout 3 --max-time 10 "$HEALTH_URL" 2>/dev/null); then
    HEALTH='{"source":"crypto-hourly","error":"dashboard_health_unavailable"}'
fi
if ! jq -e 'type == "object"' >/dev/null 2>&1 <<< "$HEALTH"; then
    HEALTH='{"source":"crypto-hourly","error":"dashboard_health_invalid_json"}'
fi

jq -c \
    --arg ts "$TS" \
    --arg soak_start "$START" \
    --arg validator_run_id "$RUN_ID" \
    --argjson expected "$PROOF_JSON" \
    --arg status "$MDSTATUS" \
    --arg host_boot_id "$MDBOOTID" \
    --arg main_pid "$MDPID" \
    --arg invocation_id "$MDINVOCATION" \
    --arg active_enter_timestamp "$MDSTARTTEXT" \
    --arg active_enter_monotonic "$MDSTARTMONO" \
    --arg n_restarts "$MDRESTARTS" \
    --arg binary_sha256 "$MDBINSHA" \
    --arg release_manifest_sha256 "$RELEASEMANIFESTSHA" \
    --arg release_binary_sha256 "$RELEASEBINSHA" \
    --arg daily_status "$DAILYSTATUS" \
    --arg daily_journal_count "$DAILYJOURNALCOUNT" \
    --arg breach_latched "$BREACHLATCHED" \
    --arg latch_failed "$LATCHFAILED" \
    --arg journal_visibility_ok "$JOURNALVISIBILITYOK" \
    --arg marketdata_unit "$MARKETDATA_UNIT" \
    --arg marketdata_binary "$MARKETDATA_BINARY" \
    '(try ($daily_journal_count | tonumber) catch null) as $raw_daily_count
    | (if ($raw_daily_count != null and $raw_daily_count >= 0)
       then $raw_daily_count else null end) as $daily_count
    | (try ($soak_start | fromdateiso8601) catch null) as $start_seconds
    | (try ($expected.bound_at | fromdateiso8601) catch null) as $bound_seconds
    | (try ($expected.journal_audited_through | fromdateiso8601) catch null) as $journal_through_seconds
    | (
        ($expected.schema_version == 1)
        and (($expected.host_boot_id | type) == "string")
        and (($expected.host_boot_id | length) > 0)
        and ($expected.unit == $marketdata_unit)
        and ($expected.soak_start == $soak_start)
        and ($expected.validator_run_id == $validator_run_id)
        and (($expected.bound_at | type) == "string")
        and (($expected.bound_at | length) > 0)
        and ($expected.capture_mode == "at_start" or $expected.capture_mode == "backfill")
        and (($expected.release | type) == "string")
        and (($expected.release | length) > 0)
        and (($expected.main_pid | type) == "number")
        and ($expected.main_pid | tostring | test("^(0|[1-9][0-9]*)$"))
        and ($expected.main_pid > 0)
        and (($expected.invocation_id | type) == "string")
        and (($expected.invocation_id | length) > 0)
        and (($expected.active_enter_timestamp | type) == "string")
        and (($expected.active_enter_timestamp | length) > 0)
        and (($expected.active_enter_epoch_ms | type) == "number")
        and ($expected.active_enter_epoch_ms | tostring | test("^(0|[1-9][0-9]*)$"))
        and (($expected.active_enter_monotonic | type) == "number")
        and ($expected.active_enter_monotonic | tostring | test("^(0|[1-9][0-9]*)$"))
        and ($expected.active_enter_monotonic > 0)
        and (($expected.n_restarts | type) == "number")
        and ($expected.n_restarts | tostring | test("^(0|[1-9][0-9]*)$"))
        and ($expected.n_restarts >= 0)
        and ($expected.binary_path == $marketdata_binary)
        and (($expected.binary_sha256 | type) == "string")
        and ($expected.binary_sha256 | test("^[0-9a-f]{64}$"))
        and (($expected.release_manifest_path | type) == "string")
        and (($expected.release_manifest_path | length) > 0)
        and (($expected.release_manifest_sha256 | type) == "string")
        and ($expected.release_manifest_sha256 | test("^[0-9a-f]{64}$"))
        and (($expected.release_binary_path | type) == "string")
        and (($expected.release_binary_path | length) > 0)
        and ($expected.release_binary_sha256 == $expected.binary_sha256)
        and (($expected.journal_anchor_cursor | type) == "string")
        and (($expected.journal_anchor_cursor | length) > 0)
        and ($expected.journal_visibility_witness == true)
        and ($expected.daily_temperature_journal_entries_at_bind == 0)
        and ($expected.journal_audited_from == $soak_start)
        and (($expected.journal_audited_through | type) == "string")
        and (($expected.journal_audited_through | length) > 0)
        and ($start_seconds != null)
        and ($expected.active_enter_epoch_ms > 0)
        and ($expected.active_enter_epoch_ms <= ($start_seconds * 1000))
        and (($expected.bound_at_epoch_ms | type) == "number")
        and ($expected.bound_at_epoch_ms | tostring | test("^(0|[1-9][0-9]*)$"))
        and ($expected.bound_at_epoch_ms >= ($start_seconds * 1000))
        and ($bound_seconds != null)
        and ($expected.bound_at_epoch_ms == ($bound_seconds * 1000))
        and (($expected.journal_anchor_realtime_us | type) == "number")
        and ($expected.journal_anchor_realtime_us | tostring | test("^(0|[1-9][0-9]*)$"))
        and ($expected.journal_anchor_realtime_us > 0)
        and ($expected.journal_anchor_realtime_us < ($start_seconds * 1000000))
        and (($expected.journal_audited_through_epoch_ms | type) == "number")
        and ($expected.journal_audited_through_epoch_ms | tostring | test("^(0|[1-9][0-9]*)$"))
        and ($expected.journal_audited_through_epoch_ms >= ($start_seconds * 1000))
        and ($journal_through_seconds != null)
        and ($expected.journal_audited_through_epoch_ms == ($journal_through_seconds * 1000))
        and ($expected.journal_audited_through_epoch_ms == $expected.bound_at_epoch_ms)
        and ($expected.journal_audited_through == $expected.bound_at)
      ) as $proof_valid
    | . + {
        ts: $ts,
        continuity: {
            schema_version: 1,
            soak_start: $soak_start,
            validator_run_id: $validator_run_id,
            proof_valid: $proof_valid,
            expected_marketdata: $expected,
            current_marketdata: {
                status: $status,
                host_boot_id: $host_boot_id,
                main_pid: (try ($main_pid | tonumber) catch null),
                invocation_id: $invocation_id,
                active_enter_timestamp: $active_enter_timestamp,
                active_enter_monotonic: (try ($active_enter_monotonic | tonumber) catch null),
                n_restarts: (try ($n_restarts | tonumber) catch null),
                binary_sha256: $binary_sha256,
                release_manifest_sha256: $release_manifest_sha256,
                release_binary_sha256: $release_binary_sha256
            },
            marketdata_matches_expected: (
                $proof_valid
                and ($status == "active")
                and ($host_boot_id == $expected.host_boot_id)
                and ((try ($main_pid | tonumber) catch null) == $expected.main_pid)
                and ($invocation_id == $expected.invocation_id)
                and ((try ($active_enter_monotonic | tonumber) catch null) == $expected.active_enter_monotonic)
                and ((try ($n_restarts | tonumber) catch null) == $expected.n_restarts)
                and ($binary_sha256 == $expected.binary_sha256)
                and ($release_manifest_sha256 == $expected.release_manifest_sha256)
                and ($release_binary_sha256 == $expected.release_binary_sha256)
            ),
            daily_temperature: {
                status: $daily_status,
                journal_entries_since_start: $daily_count,
                visibility_witness_ok: ($journal_visibility_ok == "1")
            },
            continuity_breach_latched: ($breach_latched == "true"),
            continuity_breach_latch_failed: ($latch_failed == "true"),
            continuity_ok: (
                $proof_valid
                and ($status == "active")
                and ($host_boot_id == $expected.host_boot_id)
                and ($daily_status == "inactive")
                and ($daily_count == 0)
                and ($journal_visibility_ok == "1")
                and ($breach_latched == "false")
                and ($latch_failed == "false")
                and ((try ($main_pid | tonumber) catch null) == $expected.main_pid)
                and ($invocation_id == $expected.invocation_id)
                and ((try ($active_enter_monotonic | tonumber) catch null) == $expected.active_enter_monotonic)
                and ((try ($n_restarts | tonumber) catch null) == $expected.n_restarts)
                and ($binary_sha256 == $expected.binary_sha256)
                and ($release_manifest_sha256 == $expected.release_manifest_sha256)
                and ($release_binary_sha256 == $expected.release_binary_sha256)
            )
        }
    }' <<< "$HEALTH" >> "$OUTPUT"
