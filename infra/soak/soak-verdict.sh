#!/bin/bash
set -eu

TEST_MODE=${SOAK_TEST_MODE:-0}
if [ "$TEST_MODE" = 1 ]; then
    F=${SOAK_VALIDATION_FILE:-}
    OUT=${SOAK_VERDICT_FILE:-}
    START_FILE=${SOAK_START_FILE:-/home/zhengmao/soak/SOAK-START.txt}
    RUN_FILE=${SOAK_RUN_ID_FILE:-/home/zhengmao/soak/SOAK-RUN-ID.txt}
    MARKETDATA_PROOF_FILE=${SOAK_MARKETDATA_PROOF_FILE:-}
    BREACH_FILE=${SOAK_CONTINUITY_BREACH_FILE:-}
    MARKETDATA_UNIT=${SOAK_MARKETDATA_UNIT:-pm-marketdata@crypto-hourly.service}
    MARKETDATA_BINARY=${SOAK_MARKETDATA_BINARY:-/usr/local/bin/pm-marketdata}
    JOURNALCTL=${SOAK_JOURNALCTL_BIN:-journalctl}
    LOCK_DIR=${SOAK_VERDICT_LOCK_DIR:-${OUT}.lock}
    TEST_ROOT=${SOAK_TEST_ROOT:-}
    if ! python3 - "$TEST_ROOT" "$F" "$OUT" "$MARKETDATA_PROOF_FILE" "$BREACH_FILE" "$LOCK_DIR" <<'PY'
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
    F=/home/zhengmao/soak/validation.jsonl
    OUT=/home/zhengmao/soak/SOAK-VERDICT.txt
    START_FILE=/home/zhengmao/soak/SOAK-START.txt
    RUN_FILE=/home/zhengmao/soak/SOAK-RUN-ID.txt
    MARKETDATA_PROOF_FILE=/home/zhengmao/soak/SOAK-MARKETDATA-PROOF.json
    BREACH_FILE=/home/zhengmao/soak/SOAK-CONTINUITY-BREACH.json
    MARKETDATA_UNIT=pm-marketdata@crypto-hourly.service
    MARKETDATA_BINARY=/usr/local/bin/pm-marketdata
    JOURNALCTL=journalctl
    LOCK_DIR=${OUT}.lock
fi

OVERRIDE_REJECTED=false
if [ "$TEST_MODE" != 1 ] && env | grep -Eq \
    '^(SOAK_(TEST_ROOT|VALIDATION_FILE|VERDICT_FILE|START_FILE|RUN_ID_FILE|MARKETDATA_PROOF_FILE|CONTINUITY_BREACH_FILE|MARKETDATA_UNIT|MARKETDATA_BINARY|VERDICT_LOCK_DIR|START_OVERRIDE|EXPECTED_RUN_ID|MARKETDATA_PROOF_JSON_OVERRIDE|BEFORE_FINAL_PROBE_DELAY_SECONDS|HOST_BOOT_ID|CRYPTO_STATUS|TEMPERATURE_STATUS|VALIDATOR_STATUS|DASHBOARD_STATUS|VALIDATOR_MAIN_PID|MARKETDATA_(MAIN_PID|INVOCATION_ID|ACTIVE_ENTER_EPOCH_MS|ACTIVE_ENTER_MONOTONIC|NRESTARTS|BINARY_SHA256)|RELEASE_(MANIFEST|BINARY)_SHA256|POST_(HOST_BOOT_ID|CRYPTO_STATUS|TEMPERATURE_STATUS|VALIDATOR_STATUS|DASHBOARD_STATUS|VALIDATOR_MAIN_PID|MARKETDATA_(MAIN_PID|INVOCATION_ID|ACTIVE_ENTER_EPOCH_MS|ACTIVE_ENTER_MONOTONIC|NRESTARTS|BINARY_SHA256)|RELEASE_(MANIFEST|BINARY)_SHA256|DAILY_TEMPERATURE_JOURNAL_COUNT|JOURNAL_VISIBILITY_OK)|DAILY_TEMPERATURE_JOURNAL_COUNT|JOURNAL_VISIBILITY_OK|JOURNALCTL_BIN))='; then
    OVERRIDE_REJECTED=true
fi

if ! mkdir "$LOCK_DIR" 2>/dev/null; then
    LOCKED_TMP=$(mktemp "${OUT}.locked.XXXXXX")
    {
        printf 'SOAK VERDICT  (generated %s)\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)"
        printf 'review reasons: verdict_generation_locked\n'
        printf 'RESULT: REVIEW\n'
    } > "$LOCKED_TMP"
    chmod 0644 "$LOCKED_TMP"
    mv "$LOCKED_TMP" "$OUT"
    exit 0
fi
TMP=
cleanup() {
    if [ -n "$TMP" ]; then
        rm -f "$TMP"
    fi
    rmdir "$LOCK_DIR" 2>/dev/null || true
}
trap cleanup EXIT
trap 'exit 1' HUP INT TERM

IN_PROGRESS_TMP=$(mktemp "${OUT}.in-progress.XXXXXX")
{
    printf 'SOAK VERDICT  (generated %s)\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)"
    if [ "$OVERRIDE_REJECTED" = true ]; then
        printf 'review reasons: test_override_rejected\n'
    else
        printf 'review reasons: verdict_generation_in_progress\n'
    fi
    printf 'RESULT: REVIEW\n'
} > "$IN_PROGRESS_TMP"
chmod 0644 "$IN_PROGRESS_TMP"
mv "$IN_PROGRESS_TMP" "$OUT"

if [ "$OVERRIDE_REJECTED" = true ]; then
    printf 'test-only continuity override rejected outside SOAK_TEST_MODE=1\n' >&2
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
        --arg validator_run_id "$EXPECTED_RUN_ID" \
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

START=${SOAK_START_OVERRIDE:-$(head -1 "$START_FILE" 2>/dev/null || echo NOT_STARTED)}
EXPECTED_RUN_ID=${SOAK_EXPECTED_RUN_ID:-$(head -1 "$RUN_FILE" 2>/dev/null || true)}
MARKETDATA_PROOF_JSON=${SOAK_MARKETDATA_PROOF_JSON_OVERRIDE:-$(cat "$MARKETDATA_PROOF_FILE" 2>/dev/null || true)}

input_witness() {
    python3 - "$F" "$START_FILE" "$RUN_FILE" "$MARKETDATA_PROOF_FILE" "$1" "$2" "$3" <<'PY'
import hashlib
import json
import os
import sys

validation_path, start_path, run_path, proof_path, start, run_id, proof = sys.argv[1:]

def path_identity(path):
    try:
        stat = os.stat(path)
    except OSError:
        return ["missing"]
    return [
        stat.st_dev,
        stat.st_ino,
        stat.st_size,
        stat.st_mtime_ns,
        stat.st_ctime_ns,
    ]


payload = json.dumps(
    [
        [path_identity(path) for path in (validation_path, start_path, run_path, proof_path)],
        start,
        run_id,
        proof,
    ],
    ensure_ascii=True,
    separators=(",", ":"),
).encode()
print(hashlib.sha256(payload).hexdigest())
PY
}

INPUT_WITNESS_BEFORE=$(input_witness "$START" "$EXPECTED_RUN_ID" "$MARKETDATA_PROOF_JSON")
N=$(wc -l < "$F" 2>/dev/null || echo 0)
CH=${SOAK_CRYPTO_STATUS:-$(systemctl is-active pm-marketdata@crypto-hourly 2>/dev/null || true)}
TH=${SOAK_TEMPERATURE_STATUS:-$(systemctl is-active pm-marketdata@daily-temperature 2>/dev/null || true)}
VD=${SOAK_VALIDATOR_STATUS:-$(systemctl is-active pm-soak-validator 2>/dev/null || true)}
DB=${SOAK_DASHBOARD_STATUS:-$(systemctl is-active pm-dashboard 2>/dev/null || true)}
VPID=${SOAK_VALIDATOR_MAIN_PID:-$(systemctl show -p MainPID --value pm-soak-validator 2>/dev/null || true)}
MDPID=${SOAK_MARKETDATA_MAIN_PID:-$(systemctl show -p MainPID --value "$MARKETDATA_UNIT" 2>/dev/null || true)}
MDBOOTID=${SOAK_HOST_BOOT_ID:-$(cat /proc/sys/kernel/random/boot_id 2>/dev/null || true)}
MDINVOCATION=${SOAK_MARKETDATA_INVOCATION_ID:-$(systemctl show -p InvocationID --value "$MARKETDATA_UNIT" 2>/dev/null || true)}
MDSTARTMONO=${SOAK_MARKETDATA_ACTIVE_ENTER_MONOTONIC:-$(systemctl show -p ActiveEnterTimestampMonotonic --value "$MARKETDATA_UNIT" 2>/dev/null || true)}
MDRESTARTS=${SOAK_MARKETDATA_NRESTARTS:-$(systemctl show -p NRestarts --value "$MARKETDATA_UNIT" 2>/dev/null || true)}
MDBINSHA=${SOAK_MARKETDATA_BINARY_SHA256:-$(sha256sum "$MARKETDATA_BINARY" 2>/dev/null | awk 'NR == 1 {print $1}')}
RELEASE_MANIFEST_PATH=$(jq -r '.release_manifest_path // empty' <<< "$MARKETDATA_PROOF_JSON" 2>/dev/null || true)
RELEASE_BINARY_PATH=$(jq -r '.release_binary_path // empty' <<< "$MARKETDATA_PROOF_JSON" 2>/dev/null || true)
RELEASEMANIFESTSHA=${SOAK_RELEASE_MANIFEST_SHA256:-$(sha256sum "$RELEASE_MANIFEST_PATH" 2>/dev/null | awk 'NR == 1 {print $1}')}
RELEASEBINSHA=${SOAK_RELEASE_BINARY_SHA256:-$(sha256sum "$RELEASE_BINARY_PATH" 2>/dev/null | awk 'NR == 1 {print $1}')}
if [ "${SOAK_MARKETDATA_ACTIVE_ENTER_EPOCH_MS+x}" = x ]; then
    MDSTARTMS=$SOAK_MARKETDATA_ACTIVE_ENTER_EPOCH_MS
else
    MDSTARTTEXT=$(systemctl show -p ActiveEnterTimestamp --value "$MARKETDATA_UNIT" 2>/dev/null || true)
    MDSTARTSECONDS=$(date -d "$MDSTARTTEXT" +%s 2>/dev/null || echo 0)
    MDSTARTMS=$((MDSTARTSECONDS * 1000))
fi
JOURNALANCHOR=$(jq -r '.journal_anchor_cursor // empty' <<< "$MARKETDATA_PROOF_JSON" 2>/dev/null || true)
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
BREACHLATCHED=false
if [ -e "$BREACH_FILE" ]; then
    BREACHLATCHED=true
elif case "$DAILYJOURNALCOUNT" in *[!0-9]* | '') false ;; *) [ "$DAILYJOURNALCOUNT" -gt 0 ] ;; esac; then
    latch_breach daily_temperature_journal_activity "journal_entries=$DAILYJOURNALCOUNT"
    BREACHLATCHED=true
fi

PROOF_BASELINE_READY=false
if jq -e \
    '.schema_version == 1
     and (.host_boot_id | type) == "string"
     and (.main_pid | type) == "number"
     and (.invocation_id | type) == "string"
     and (.active_enter_epoch_ms | type) == "number"
     and (.active_enter_monotonic | type) == "number"
     and (.n_restarts | type) == "number"
     and (.binary_sha256 | type) == "string"
     and (.release_manifest_sha256 | type) == "string"
     and (.release_binary_sha256 | type) == "string"' \
    >/dev/null 2>&1 <<< "$MARKETDATA_PROOF_JSON"; then
    PROOF_BASELINE_READY=true
    EXPECTEDMDBOOTID=$(jq -r .host_boot_id <<< "$MARKETDATA_PROOF_JSON")
    EXPECTEDMDPID=$(jq -r .main_pid <<< "$MARKETDATA_PROOF_JSON")
    EXPECTEDMDINVOCATION=$(jq -r .invocation_id <<< "$MARKETDATA_PROOF_JSON")
    EXPECTEDMDSTARTMS=$(jq -r .active_enter_epoch_ms <<< "$MARKETDATA_PROOF_JSON")
    EXPECTEDMDSTARTMONO=$(jq -r .active_enter_monotonic <<< "$MARKETDATA_PROOF_JSON")
    EXPECTEDMDRESTARTS=$(jq -r .n_restarts <<< "$MARKETDATA_PROOF_JSON")
    EXPECTEDMDBINSHA=$(jq -r .binary_sha256 <<< "$MARKETDATA_PROOF_JSON")
    EXPECTEDRELEASEMANIFESTSHA=$(jq -r .release_manifest_sha256 <<< "$MARKETDATA_PROOF_JSON")
    EXPECTEDRELEASEBINSHA=$(jq -r .release_binary_sha256 <<< "$MARKETDATA_PROOF_JSON")
    if [ -n "$MDBOOTID" ] && [ "$MDBOOTID" != "$EXPECTEDMDBOOTID" ]; then
        latch_breach host_boot_id_changed pre_generation_probe
        BREACHLATCHED=true
    fi
    case "$MDPID:$MDSTARTMS:$MDSTARTMONO:$MDRESTARTS" in
        *[!0-9:]* | *::* | :* | *:) ;;
        *)
            if [ "$MDPID:$MDSTARTMS:$MDSTARTMONO:$MDRESTARTS" != "$EXPECTEDMDPID:$EXPECTEDMDSTARTMS:$EXPECTEDMDSTARTMONO:$EXPECTEDMDRESTARTS" ]; then
                latch_breach marketdata_runtime_identity_changed "pre_generation_probe"
                BREACHLATCHED=true
            fi
            ;;
    esac
    if [ -n "$MDINVOCATION" ] && [ "$MDINVOCATION" != "$EXPECTEDMDINVOCATION" ]; then
        latch_breach marketdata_invocation_changed "pre_generation_probe"
        BREACHLATCHED=true
    fi
    case "$MDBINSHA:$RELEASEMANIFESTSHA:$RELEASEBINSHA" in
        *[!0-9a-f:]* | *::* | :* | *:) ;;
        *)
            if [ "$MDBINSHA:$RELEASEMANIFESTSHA:$RELEASEBINSHA" != "$EXPECTEDMDBINSHA:$EXPECTEDRELEASEMANIFESTSHA:$EXPECTEDRELEASEBINSHA" ]; then
                latch_breach marketdata_release_hash_changed "pre_generation_probe"
                BREACHLATCHED=true
            fi
            ;;
    esac
    if [ "$CH" = inactive ] || [ "$TH" = active ]; then
        latch_breach marketdata_service_state_changed "crypto=$CH,daily_temperature=$TH"
        BREACHLATCHED=true
    fi
fi
TMP=$(mktemp "${OUT}.tmp.XXXXXX")

if python3 - "$F" "$START" "$EXPECTED_RUN_ID" "$N" "$CH" "$TH" "$VD" "$DB" "$VPID" \
    "$MARKETDATA_PROOF_JSON" "$MDBOOTID" "$MDPID" "$MDINVOCATION" "$MDSTARTMS" "$MDSTARTMONO" \
    "$MDRESTARTS" "$MDBINSHA" "$DAILYJOURNALCOUNT" "$RELEASEMANIFESTSHA" \
    "$RELEASEBINSHA" "$BREACHLATCHED" "$JOURNALVISIBILITYOK" > "$TMP" <<'PY'
import collections
import datetime
import json
import os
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
    marketdata_proof_json,
    host_boot_id,
    marketdata_pid,
    marketdata_invocation,
    marketdata_start_ms_raw,
    marketdata_start_monotonic_raw,
    marketdata_restarts_raw,
    marketdata_binary_sha256,
    daily_temperature_journal_count_raw,
    release_manifest_sha256,
    release_binary_sha256,
    continuity_breach_latched_raw,
    journal_visibility_ok_raw,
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
validation_snapshot_stable = False
snapshot_size_bytes = 0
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
    with open(path, "rb") as source:
        snapshot_stat = os.fstat(source.fileno())
        snapshot_size_bytes = snapshot_stat.st_size
        snapshot_bytes = source.read(snapshot_size_bytes)
    path_stat = os.stat(path)
    validation_snapshot_stable = (
        len(snapshot_bytes) == snapshot_size_bytes
        and path_stat.st_dev == snapshot_stat.st_dev
        and path_stat.st_ino == snapshot_stat.st_ino
        and path_stat.st_size == snapshot_size_bytes
        and (not snapshot_bytes or snapshot_bytes.endswith(b"\n"))
    )
    snapshot_text = snapshot_bytes.decode("utf-8")
    snapshot_lines = snapshot_text.splitlines()
    record_count = str(sum(1 for raw in snapshot_lines if raw.strip()))
    for index, raw in enumerate(snapshot_lines, start=1):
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
    f"validation snapshot: bytes={snapshot_size_bytes}  "
    f"stable_boundary={validation_snapshot_stable}"
)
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
if not validation_snapshot_stable:
    reasons.append("validation_jsonl_snapshot_unstable")
if window_validation_count == 0:
    reasons.append("window_has_no_validations")
if len(window_run_ids) != 1:
    reasons.append("window_does_not_have_exactly_one_validator_run")
if verdict_counts["DRIFT"] != 0:
    reasons.append("window_contains_raw_drift")
if content_counts["MISMATCH"] != 0:
    reasons.append("window_contains_content_mismatch")

marketdata_proof = None
def unique_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"duplicate JSON key: {key}")
        result[key] = value
    return result


try:
    decoded_proof = json.loads(marketdata_proof_json, object_pairs_hook=unique_object)
    if isinstance(decoded_proof, dict):
        marketdata_proof = decoded_proof
except (TypeError, ValueError):
    pass

def parse_utc_ms(value):
    if not isinstance(value, str):
        return None
    try:
        parsed = datetime.datetime.strptime(value, "%Y-%m-%dT%H:%M:%SZ")
    except ValueError:
        return None
    return int(parsed.replace(tzinfo=datetime.timezone.utc).timestamp() * 1000)


proof_bound_ms = parse_utc_ms(
    marketdata_proof.get("bound_at") if isinstance(marketdata_proof, dict) else None
)
proof_journal_through_ms = parse_utc_ms(
    marketdata_proof.get("journal_audited_through")
    if isinstance(marketdata_proof, dict)
    else None
)
proof_valid = (
    isinstance(marketdata_proof, dict)
    and marketdata_proof.get("schema_version") == 1
    and isinstance(marketdata_proof.get("host_boot_id"), str)
    and bool(marketdata_proof.get("host_boot_id"))
    and marketdata_proof.get("unit") == "pm-marketdata@crypto-hourly.service"
    and isinstance(marketdata_proof.get("soak_start"), str)
    and isinstance(marketdata_proof.get("validator_run_id"), str)
    and bool(marketdata_proof.get("validator_run_id"))
    and isinstance(marketdata_proof.get("bound_at"), str)
    and type(marketdata_proof.get("bound_at_epoch_ms")) is int
    and marketdata_proof.get("bound_at_epoch_ms") > 0
    and proof_bound_ms == marketdata_proof.get("bound_at_epoch_ms")
    and marketdata_proof.get("capture_mode") in {"at_start", "backfill"}
    and isinstance(marketdata_proof.get("release"), str)
    and bool(marketdata_proof.get("release"))
    and type(marketdata_proof.get("main_pid")) is int
    and marketdata_proof.get("main_pid") > 0
    and isinstance(marketdata_proof.get("invocation_id"), str)
    and bool(marketdata_proof.get("invocation_id"))
    and isinstance(marketdata_proof.get("active_enter_timestamp"), str)
    and bool(marketdata_proof.get("active_enter_timestamp"))
    and type(marketdata_proof.get("active_enter_epoch_ms")) is int
    and marketdata_proof.get("active_enter_epoch_ms") > 0
    and type(marketdata_proof.get("active_enter_monotonic")) is int
    and marketdata_proof.get("active_enter_monotonic") > 0
    and type(marketdata_proof.get("n_restarts")) is int
    and marketdata_proof.get("n_restarts") >= 0
    and marketdata_proof.get("binary_path") == "/usr/local/bin/pm-marketdata"
    and isinstance(marketdata_proof.get("binary_sha256"), str)
    and len(marketdata_proof.get("binary_sha256")) == 64
    and all(character in "0123456789abcdef" for character in marketdata_proof.get("binary_sha256"))
    and isinstance(marketdata_proof.get("release_manifest_path"), str)
    and bool(marketdata_proof.get("release_manifest_path"))
    and isinstance(marketdata_proof.get("release_manifest_sha256"), str)
    and len(marketdata_proof.get("release_manifest_sha256")) == 64
    and all(
        character in "0123456789abcdef"
        for character in marketdata_proof.get("release_manifest_sha256")
    )
    and isinstance(marketdata_proof.get("release_binary_path"), str)
    and bool(marketdata_proof.get("release_binary_path"))
    and isinstance(marketdata_proof.get("release_binary_sha256"), str)
    and marketdata_proof.get("release_binary_sha256")
    == marketdata_proof.get("binary_sha256")
    and isinstance(marketdata_proof.get("journal_anchor_cursor"), str)
    and bool(marketdata_proof.get("journal_anchor_cursor"))
    and type(marketdata_proof.get("journal_anchor_realtime_us")) is int
    and marketdata_proof.get("journal_anchor_realtime_us") > 0
    and marketdata_proof.get("journal_audited_from")
    == marketdata_proof.get("soak_start")
    and isinstance(marketdata_proof.get("journal_audited_through"), str)
    and bool(marketdata_proof.get("journal_audited_through"))
    and type(marketdata_proof.get("journal_audited_through_epoch_ms")) is int
    and marketdata_proof.get("journal_audited_through_epoch_ms") > 0
    and proof_journal_through_ms
    == marketdata_proof.get("journal_audited_through_epoch_ms")
    and marketdata_proof.get("journal_audited_through_epoch_ms")
    == marketdata_proof.get("bound_at_epoch_ms")
    and marketdata_proof.get("journal_audited_through")
    == marketdata_proof.get("bound_at")
    and marketdata_proof.get("journal_visibility_witness") is True
    and marketdata_proof.get("daily_temperature_journal_entries_at_bind") == 0
)

def parse_nonnegative_integer(value):
    try:
        parsed = int(value)
    except (TypeError, ValueError):
        return None
    return parsed if parsed >= 0 else None


current_marketdata_pid = parse_nonnegative_integer(marketdata_pid)
current_marketdata_start_ms = parse_nonnegative_integer(marketdata_start_ms_raw)
current_marketdata_start_monotonic = parse_nonnegative_integer(
    marketdata_start_monotonic_raw
)
current_marketdata_restarts = parse_nonnegative_integer(marketdata_restarts_raw)
daily_temperature_journal_count = parse_nonnegative_integer(
    daily_temperature_journal_count_raw
)

if not proof_valid:
    reasons.append("marketdata_continuity_proof_missing_or_invalid")
else:
    if marketdata_proof["soak_start"] != start:
        reasons.append("marketdata_continuity_proof_start_mismatch")
    if marketdata_proof["validator_run_id"] != expected_run_id:
        reasons.append("marketdata_continuity_proof_run_mismatch")
    if host_boot_id != marketdata_proof["host_boot_id"]:
        reasons.append("host_boot_id_changed")
    if start_ms is None or marketdata_proof["active_enter_epoch_ms"] > start_ms:
        reasons.append("marketdata_process_started_after_soak_start")
    if (
        start_ms is None
        or marketdata_proof["bound_at_epoch_ms"] < start_ms
        or marketdata_proof["journal_anchor_realtime_us"] >= start_ms * 1000
        or marketdata_proof["journal_audited_through_epoch_ms"] < start_ms
        or marketdata_proof["journal_audited_through_epoch_ms"]
        > marketdata_proof["bound_at_epoch_ms"]
    ):
        reasons.append("marketdata_continuity_backfill_range_invalid")
    if current_marketdata_pid != marketdata_proof["main_pid"]:
        reasons.append("marketdata_main_pid_changed")
    if marketdata_invocation != marketdata_proof["invocation_id"]:
        reasons.append("marketdata_invocation_changed")
    if (
        current_marketdata_start_ms != marketdata_proof["active_enter_epoch_ms"]
        or current_marketdata_start_monotonic
        != marketdata_proof["active_enter_monotonic"]
    ):
        reasons.append("marketdata_active_enter_changed")
    if current_marketdata_restarts != marketdata_proof["n_restarts"]:
        reasons.append("marketdata_restart_count_changed")
    if marketdata_binary_sha256 != marketdata_proof["binary_sha256"]:
        reasons.append("marketdata_binary_hash_changed")
    if release_manifest_sha256 != marketdata_proof["release_manifest_sha256"]:
        reasons.append("release_manifest_hash_changed")
    if (
        release_binary_sha256 != marketdata_proof["release_binary_sha256"]
        or release_binary_sha256 != marketdata_binary_sha256
    ):
        reasons.append("release_binary_hash_changed")

if daily_temperature_journal_count is None:
    reasons.append("daily_temperature_journal_check_failed")
elif daily_temperature_journal_count != 0:
    reasons.append("daily_temperature_ran_during_window")
if continuity_breach_latched_raw == "true":
    reasons.append("continuity_breach_latched")
if journal_visibility_ok_raw != "1":
    reasons.append("journal_visibility_witness_failed")

print(
    "marketdata continuity: expected_pid={expected_pid}  current_pid={current_pid}  "
    "boot_match={boot_match}  invocation_match={invocation_match}  binary_match={binary_match}  "
    "n_restarts={restarts}  daily_journal_entries={daily_entries}".format(
        expected_pid=(marketdata_proof or {}).get("main_pid", "NA"),
        current_pid=current_marketdata_pid if current_marketdata_pid is not None else "NA",
        boot_match=(proof_valid and host_boot_id == marketdata_proof["host_boot_id"]),
        invocation_match=(
            proof_valid and marketdata_invocation == marketdata_proof["invocation_id"]
        ),
        binary_match=(
            proof_valid
            and marketdata_binary_sha256 == marketdata_proof["binary_sha256"]
        ),
        restarts=(
            current_marketdata_restarts
            if current_marketdata_restarts is not None
            else "NA"
        ),
        daily_entries=(
            daily_temperature_journal_count
            if daily_temperature_journal_count is not None
            else "NA"
        ),
    )
)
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

force_review() {
    review_reason=$1
    review_tmp=$(mktemp "${OUT}.review.XXXXXX")
    sed '/^RESULT:/d' "$TMP" > "$review_tmp"
    printf 'additional review reason: %s\n' "$review_reason" >> "$review_tmp"
    printf 'RESULT: REVIEW\n' >> "$review_tmp"
    mv "$review_tmp" "$TMP"
}

POSTCH=${SOAK_POST_CRYPTO_STATUS:-${SOAK_CRYPTO_STATUS:-$(systemctl is-active pm-marketdata@crypto-hourly 2>/dev/null || true)}}
POSTTH=${SOAK_POST_TEMPERATURE_STATUS:-${SOAK_TEMPERATURE_STATUS:-$(systemctl is-active pm-marketdata@daily-temperature 2>/dev/null || true)}}
POSTVD=${SOAK_POST_VALIDATOR_STATUS:-${SOAK_VALIDATOR_STATUS:-$(systemctl is-active pm-soak-validator 2>/dev/null || true)}}
POSTDB=${SOAK_POST_DASHBOARD_STATUS:-${SOAK_DASHBOARD_STATUS:-$(systemctl is-active pm-dashboard 2>/dev/null || true)}}
POSTVPID=${SOAK_POST_VALIDATOR_MAIN_PID:-${SOAK_VALIDATOR_MAIN_PID:-$(systemctl show -p MainPID --value pm-soak-validator 2>/dev/null || true)}}
POSTMDBOOTID=${SOAK_POST_HOST_BOOT_ID:-${SOAK_HOST_BOOT_ID:-$(cat /proc/sys/kernel/random/boot_id 2>/dev/null || true)}}
POSTMDPID=${SOAK_POST_MARKETDATA_MAIN_PID:-${SOAK_MARKETDATA_MAIN_PID:-$(systemctl show -p MainPID --value "$MARKETDATA_UNIT" 2>/dev/null || true)}}
POSTMDINVOCATION=${SOAK_POST_MARKETDATA_INVOCATION_ID:-${SOAK_MARKETDATA_INVOCATION_ID:-$(systemctl show -p InvocationID --value "$MARKETDATA_UNIT" 2>/dev/null || true)}}
POSTMDSTARTMONO=${SOAK_POST_MARKETDATA_ACTIVE_ENTER_MONOTONIC:-${SOAK_MARKETDATA_ACTIVE_ENTER_MONOTONIC:-$(systemctl show -p ActiveEnterTimestampMonotonic --value "$MARKETDATA_UNIT" 2>/dev/null || true)}}
POSTMDRESTARTS=${SOAK_POST_MARKETDATA_NRESTARTS:-${SOAK_MARKETDATA_NRESTARTS:-$(systemctl show -p NRestarts --value "$MARKETDATA_UNIT" 2>/dev/null || true)}}
POSTMDBINSHA=${SOAK_POST_MARKETDATA_BINARY_SHA256:-${SOAK_MARKETDATA_BINARY_SHA256:-$(sha256sum "$MARKETDATA_BINARY" 2>/dev/null | awk 'NR == 1 {print $1}')}}
POSTRELEASEMANIFESTSHA=${SOAK_POST_RELEASE_MANIFEST_SHA256:-${SOAK_RELEASE_MANIFEST_SHA256:-$(sha256sum "$RELEASE_MANIFEST_PATH" 2>/dev/null | awk 'NR == 1 {print $1}')}}
POSTRELEASEBINSHA=${SOAK_POST_RELEASE_BINARY_SHA256:-${SOAK_RELEASE_BINARY_SHA256:-$(sha256sum "$RELEASE_BINARY_PATH" 2>/dev/null | awk 'NR == 1 {print $1}')}}
if [ "${SOAK_POST_MARKETDATA_ACTIVE_ENTER_EPOCH_MS+x}" = x ]; then
    POSTMDSTARTMS=$SOAK_POST_MARKETDATA_ACTIVE_ENTER_EPOCH_MS
elif [ "${SOAK_MARKETDATA_ACTIVE_ENTER_EPOCH_MS+x}" = x ]; then
    POSTMDSTARTMS=$SOAK_MARKETDATA_ACTIVE_ENTER_EPOCH_MS
else
    POSTMDSTARTTEXT=$(systemctl show -p ActiveEnterTimestamp --value "$MARKETDATA_UNIT" 2>/dev/null || true)
    POSTMDSTARTSECONDS=$(date -d "$POSTMDSTARTTEXT" +%s 2>/dev/null || echo 0)
    POSTMDSTARTMS=$((POSTMDSTARTSECONDS * 1000))
fi
if [ "${SOAK_POST_DAILY_TEMPERATURE_JOURNAL_COUNT+x}" = x ]; then
    POSTDAILYJOURNALCOUNT=$SOAK_POST_DAILY_TEMPERATURE_JOURNAL_COUNT
elif [ "${SOAK_DAILY_TEMPERATURE_JOURNAL_COUNT+x}" = x ]; then
    POSTDAILYJOURNALCOUNT=$SOAK_DAILY_TEMPERATURE_JOURNAL_COUNT
elif [ -z "$JOURNALANCHOR" ]; then
    POSTDAILYJOURNALCOUNT=-1
elif POSTDAILYJOURNALJSON=$("$JOURNALCTL" --system -u pm-marketdata@daily-temperature.service --after-cursor "$JOURNALANCHOR" --no-pager -o json 2>/dev/null); then
    if [ -z "$POSTDAILYJOURNALJSON" ]; then
        POSTDAILYJOURNALCOUNT=0
    else
        POSTDAILYJOURNALCOUNT=$(printf '%s\n' "$POSTDAILYJOURNALJSON" | wc -l | tr -d ' ')
    fi
else
    POSTDAILYJOURNALCOUNT=-1
fi
if [ "${SOAK_POST_JOURNAL_VISIBILITY_OK+x}" = x ]; then
    POSTJOURNALVISIBILITYOK=$SOAK_POST_JOURNAL_VISIBILITY_OK
elif [ "${SOAK_JOURNAL_VISIBILITY_OK+x}" = x ]; then
    POSTJOURNALVISIBILITYOK=$SOAK_JOURNAL_VISIBILITY_OK
elif [ -z "$JOURNALANCHOR" ]; then
    POSTJOURNALVISIBILITYOK=0
elif POSTJOURNALWITNESSJSON=$("$JOURNALCTL" --system --cursor "$JOURNALANCHOR" --no-pager -o json -n 1 2>/dev/null) \
    && jq -e --arg cursor "$JOURNALANCHOR" --arg boot_id "${POSTMDBOOTID//-/}" \
        '.__CURSOR == $cursor and ._BOOT_ID == $boot_id' >/dev/null 2>&1 \
        <<< "$POSTJOURNALWITNESSJSON"; then
    POSTJOURNALVISIBILITYOK=1
else
    POSTJOURNALVISIBILITYOK=0
fi
if [ "$POSTJOURNALVISIBILITYOK" != 1 ]; then
    POSTDAILYJOURNALCOUNT=-1
fi

POST_PROBE_VALID=true
case "$POSTVPID:$POSTMDPID:$POSTMDSTARTMS:$POSTMDSTARTMONO:$POSTMDRESTARTS:$POSTDAILYJOURNALCOUNT" in
    *[!0-9:]* | *::* | :* | *:) POST_PROBE_VALID=false ;;
esac
case "$POSTMDBINSHA:$POSTRELEASEMANIFESTSHA:$POSTRELEASEBINSHA" in
    *[!0-9a-f:]* | *::* | :* | *:) POST_PROBE_VALID=false ;;
esac
if [ "$POST_PROBE_VALID" = true ] && [ "$POSTVPID" -le 0 ]; then
    POST_PROBE_VALID=false
fi
if [ -z "$POSTMDBOOTID" ] || [ -z "$POSTMDINVOCATION" ] || [ "$POSTCH" != active ] || [ "$POSTTH" != inactive ] || [ "$POSTVD" != active ] || [ "$POSTDB" != active ]; then
    POST_PROBE_VALID=false
fi
if [ "$POST_PROBE_VALID" != true ]; then
    force_review continuity_post_generation_probe_failed
elif [ "$POSTMDBOOTID:$POSTMDPID:$POSTMDINVOCATION:$POSTMDSTARTMS:$POSTMDSTARTMONO:$POSTMDRESTARTS:$POSTMDBINSHA:$POSTRELEASEMANIFESTSHA:$POSTRELEASEBINSHA:$POSTCH:$POSTTH:$POSTVD:$POSTDB:$POSTVPID:$POSTDAILYJOURNALCOUNT" != "$MDBOOTID:$MDPID:$MDINVOCATION:$MDSTARTMS:$MDSTARTMONO:$MDRESTARTS:$MDBINSHA:$RELEASEMANIFESTSHA:$RELEASEBINSHA:$CH:$TH:$VD:$DB:$VPID:$DAILYJOURNALCOUNT" ]; then
    latch_breach continuity_changed_during_verdict_generation post_generation_probe
    force_review continuity_changed_during_verdict_generation
elif [ "$PROOF_BASELINE_READY" = true ] && [ "$POSTMDBOOTID:$POSTMDPID:$POSTMDINVOCATION:$POSTMDSTARTMS:$POSTMDSTARTMONO:$POSTMDRESTARTS:$POSTMDBINSHA:$POSTRELEASEMANIFESTSHA:$POSTRELEASEBINSHA" != "$EXPECTEDMDBOOTID:$EXPECTEDMDPID:$EXPECTEDMDINVOCATION:$EXPECTEDMDSTARTMS:$EXPECTEDMDSTARTMONO:$EXPECTEDMDRESTARTS:$EXPECTEDMDBINSHA:$EXPECTEDRELEASEMANIFESTSHA:$EXPECTEDRELEASEBINSHA" ]; then
    latch_breach continuity_baseline_mismatch post_generation_probe
    force_review continuity_baseline_mismatch
elif [ "$POSTDAILYJOURNALCOUNT" -gt 0 ]; then
    latch_breach daily_temperature_journal_activity "journal_entries=$POSTDAILYJOURNALCOUNT"
    force_review daily_temperature_ran_during_window
elif [ -e "$BREACH_FILE" ] && [ "$BREACHLATCHED" != true ]; then
    force_review continuity_breach_latched_after_generation
fi

if [ "$TEST_MODE" = 1 ] && [ -n "${SOAK_BEFORE_FINAL_PROBE_DELAY_SECONDS:-}" ]; then
    sleep "$SOAK_BEFORE_FINAL_PROBE_DELAY_SECONDS"
fi
FINAL_START=${SOAK_START_OVERRIDE:-$(head -1 "$START_FILE" 2>/dev/null || echo NOT_STARTED)}
FINAL_EXPECTED_RUN_ID=${SOAK_EXPECTED_RUN_ID:-$(head -1 "$RUN_FILE" 2>/dev/null || true)}
FINAL_MARKETDATA_PROOF_JSON=${SOAK_MARKETDATA_PROOF_JSON_OVERRIDE:-$(cat "$MARKETDATA_PROOF_FILE" 2>/dev/null || true)}
INPUT_WITNESS_AFTER=$(input_witness "$FINAL_START" "$FINAL_EXPECTED_RUN_ID" "$FINAL_MARKETDATA_PROOF_JSON")
if [ "$INPUT_WITNESS_AFTER" != "$INPUT_WITNESS_BEFORE" ]; then
    force_review validation_or_binding_inputs_changed_during_generation
fi

chmod 0644 "$TMP"
mv "$TMP" "$OUT"
TMP=
