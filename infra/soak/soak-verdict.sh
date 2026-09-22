#!/bin/bash
set -eu

source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/profile.sh" || exit 1
if [ "$TEST_MODE" = 1 ]; then
    F=${SOAK_VALIDATION_FILE:-}
    REFERENCE_FORK_FILE=${SOAK_REFERENCE_FORK_FILE:-}
    OUT=${SOAK_VERDICT_FILE:-}
    START_FILE=${SOAK_START_FILE:-${SOAK_TEST_ROOT:-}/SOAK-START.txt}
    RUN_FILE=${SOAK_RUN_ID_FILE:-${SOAK_TEST_ROOT:-}/SOAK-RUN-ID.txt}
    MARKETDATA_PROOF_FILE=${SOAK_MARKETDATA_PROOF_FILE:-}
    BREACH_FILE=${SOAK_CONTINUITY_BREACH_FILE:-}
    MARKETDATA_UNIT=${SOAK_MARKETDATA_UNIT:-pm-marketdata@crypto-hourly.service}
    MARKETDATA_BINARY=${SOAK_MARKETDATA_BINARY:-/usr/local/bin/pm-marketdata}
    JOURNALCTL=${SOAK_JOURNALCTL_BIN:-journalctl}
    LOCK_DIR=${SOAK_VERDICT_LOCK_DIR:-${OUT}.lock}
    soak_check_test_paths "$F" "$REFERENCE_FORK_FILE" "$OUT" "$MARKETDATA_PROOF_FILE" "$BREACH_FILE" "$LOCK_DIR" "$START_FILE" "$RUN_FILE" || exit 1
else
    F="$SOAK_RUN_ROOT/validation.jsonl"
    REFERENCE_FORK_FILE="$SOAK_RUN_ROOT/reference-fork.jsonl"
    OUT="$SOAK_RUN_ROOT/SOAK-VERDICT.txt"
    START_FILE="$SOAK_RUN_ROOT/SOAK-START.txt"
    RUN_FILE="$SOAK_RUN_ROOT/SOAK-RUN-ID.txt"
    MARKETDATA_PROOF_FILE="$SOAK_RUN_ROOT/SOAK-MARKETDATA-PROOF.json"
    BREACH_FILE="$SOAK_RUN_ROOT/SOAK-CONTINUITY-BREACH.json"
    MARKETDATA_UNIT=pm-marketdata@crypto-hourly.service
    MARKETDATA_BINARY=/usr/local/bin/pm-marketdata
    JOURNALCTL=journalctl
    LOCK_DIR=${OUT}.lock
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
    printf 'review reasons: verdict_generation_in_progress\n'
    printf 'RESULT: REVIEW\n'
} > "$IN_PROGRESS_TMP"
chmod 0644 "$IN_PROGRESS_TMP"
mv "$IN_PROGRESS_TMP" "$OUT"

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
    python3 - "$F" "$REFERENCE_FORK_FILE" "$START_FILE" "$RUN_FILE" "$MARKETDATA_PROOF_FILE" "$1" "$2" "$3" <<'PY'
import hashlib
import json
import os
import stat
import sys

validation_path, reference_path, start_path, run_path, proof_path, start, run_id, proof = sys.argv[1:]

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


def no_symlink_components(path):
    current = os.path.sep
    try:
        for component in path.split(os.path.sep):
            if component in {".", ".."}:
                return False
            if component:
                current = os.path.join(current, component)
                if stat.S_ISLNK(os.lstat(current).st_mode):
                    return False
        return True
    except (OSError, TypeError):
        return False


def range_identity(path, witness, require_eof=False):
    if not isinstance(witness, dict) or not no_symlink_components(path):
        return ["invalid_witness"]
    start = witness.get("range_start")
    end = witness.get("range_end_exclusive")
    records = witness.get("range_records")
    if type(start) is not int or type(end) is not int or type(records) is not int or not (0 <= start < end and 0 < records <= end - start):
        return ["invalid_witness"]
    try:
        flags = os.O_RDONLY | getattr(os, "O_CLOEXEC", 0) | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0)
        with os.fdopen(os.open(path, flags), "rb") as source:
            opened = os.fstat(source.fileno())
            if not stat.S_ISREG(opened.st_mode):
                return ["not_regular"]
            if require_eof and opened.st_size != end:
                return ["range_not_eof"]
            source.seek(start)
            remaining = end - start
            digest = hashlib.sha256()
            while remaining:
                chunk = source.read(min(remaining, 1024 * 1024))
                if not chunk:
                    return ["short_prefix"]
                digest.update(chunk)
                remaining -= len(chunk)
        current = os.stat(path)
        if not no_symlink_components(path):
            return ["unsafe_path"]
        if require_eof and current.st_size != end:
            return ["range_not_eof"]
    except (OSError, TypeError, ValueError, OverflowError):
        return ["missing"]
    return [
        opened.st_dev,
        opened.st_ino,
        current.st_dev,
        current.st_ino,
        digest.hexdigest(),
    ]


def reference_evidence_ranges(path):
    evidence_prefixes = {}
    try:
        with open(path, "r", encoding="utf-8") as source:
            for line in source:
                if not line.strip():
                    continue
                record = json.loads(line)
                if not isinstance(record, dict) or record.get("status") != "RECONCILED":
                    continue
                proof = record.get("proof")
                manifest = proof.get("evidence_manifest") if isinstance(proof, dict) else None
                asset = manifest.get("asset_first") if isinstance(manifest, dict) else None
                evidence = asset.get("evidence") if isinstance(asset, dict) else None
                closed = asset.get("closed_prefix") if isinstance(asset, dict) else None
                seal = closed.get("seal") if isinstance(closed, dict) else None
                journal = (seal.get("journal") if isinstance(seal, dict)
                           else evidence.get("journal") if isinstance(evidence, dict) else None)
                raw = journal.get("raw") if isinstance(journal, dict) else None
                if not isinstance(raw, dict):
                    continue
                raw_base = raw.get("base_path")
                raw_index = raw.get("index_path")
                journal_path = journal.get("path")
                for evidence_path, witness in (
                    (raw_index, manifest.get("raw_index_range")),
                    (journal_path, manifest.get("journal_range")),
                ):
                    if isinstance(evidence_path, str) and os.path.isabs(evidence_path):
                        witness_json = json.dumps(witness, sort_keys=True, separators=(",", ":"))
                        evidence_prefixes[(evidence_path, witness_json)] = (witness, False)
                segments = manifest.get("raw_segment_ranges")
                if isinstance(raw_base, str) and isinstance(segments, dict):
                    for segment_key, witness in segments.items():
                        if not isinstance(segment_key, str) or not segment_key.isdigit():
                            continue
                        segment = int(segment_key)
                        evidence_path = (
                            raw_base if segment == 0 else f"{raw_base}.{segment:06d}"
                        )
                        witness_json = json.dumps(witness, sort_keys=True, separators=(",", ":"))
                        last_segment = max(int(key) for key in segments if isinstance(key, str) and key.isdigit())
                        evidence_prefixes[(evidence_path, witness_json)] = (witness, segment != last_segment)
    except (OSError, UnicodeError, TypeError, ValueError):
        return []
    return [
        (evidence_path, witness_json, *evidence_prefixes[(evidence_path, witness_json)])
        for evidence_path, witness_json in sorted(evidence_prefixes)
    ]


payload = json.dumps(
    [
        [
            path_identity(path)
            for path in (
                validation_path,
                reference_path,
                start_path,
                run_path,
                proof_path,
            )
        ],
        [
            [evidence_path, witness_json, range_identity(evidence_path, witness, require_eof)]
            for evidence_path, witness_json, witness, require_eof in reference_evidence_ranges(reference_path)
        ],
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
if [ -r "$REFERENCE_FORK_FILE" ]; then
    REFERENCE_N=$(wc -l < "$REFERENCE_FORK_FILE")
else
    REFERENCE_N=0
fi
CH=${SOAK_CRYPTO_STATUS:-$(systemctl is-active pm-marketdata@crypto-hourly 2>/dev/null || true)}
TH=${SOAK_TEMPERATURE_STATUS:-$(systemctl is-active pm-marketdata@daily-temperature 2>/dev/null || true)}
VD=${SOAK_VALIDATOR_STATUS:-$(systemctl is-active "$VALIDATOR_UNIT" 2>/dev/null || true)}
DB=${SOAK_DASHBOARD_STATUS:-$(systemctl is-active pm-dashboard 2>/dev/null || true)}
VPID=${SOAK_VALIDATOR_MAIN_PID:-$(systemctl show -p MainPID --value "$VALIDATOR_UNIT" 2>/dev/null || true)}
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

if python3 - "$F" "$REFERENCE_FORK_FILE" "$START" "$EXPECTED_RUN_ID" "$N" "$REFERENCE_N" "$CH" "$TH" "$VD" "$DB" "$VPID" \
    "$MARKETDATA_PROOF_JSON" "$MDBOOTID" "$MDPID" "$MDINVOCATION" "$MDSTARTMS" "$MDSTARTMONO" \
    "$MDRESTARTS" "$MDBINSHA" "$DAILYJOURNALCOUNT" "$RELEASEMANIFESTSHA" \
    "$RELEASEBINSHA" "$BREACHLATCHED" "$JOURNALVISIBILITYOK" > "$TMP" <<'PY'
import collections
import datetime
import hashlib
import json
import os
import stat
import sys
import time

# BEGIN CATALOG RETIREMENT V1 -- keep standalone consumers identical.
def valid_catalog_retirement(record, expected_assets=None):
    """Accept only the captured retirement race; never count it as content-resolved."""
    reason = "catalog_retired_during_round"
    witness = record.get("catalog_retirement")
    reasons = record.get("reason_codes", [])
    if not isinstance(reasons, list):
        return False
    if witness is None and reason not in reasons:
        return True
    try:
        def keys(value, names):
            return isinstance(value, dict) and set(value) == set(names.split())

        def integer(value, minimum=0, maximum=2**64 - 1):
            return type(value) is int and minimum <= value <= maximum

        def fresh(published, read_at, limit):
            return integer(published, 1) and integer(read_at, published) and read_at - published <= limit

        def catalog(value, source, limit):
            assets = value["asset_ids"]
            return (keys(value, "schema_version source published_at_ms asset_ids read_at_ms")
                    and type(value["schema_version"]) is int and value["schema_version"] == 2
                    and value["source"] == source and isinstance(assets, list) and bool(assets)
                    and all(isinstance(a, str) and a for a in assets)
                    and assets == sorted(set(assets))
                    and fresh(value["published_at_ms"], value["read_at_ms"], limit))

        def identity(value, source, limit):
            gate = value["gate"]
            return (keys(value, "epoch_before epoch_after gate started_at_ms completed_at_ms")
                    and integer(value["epoch_before"], 1)
                    and type(value["epoch_after"]) is int and value["epoch_after"] == value["epoch_before"]
                    and integer(value["started_at_ms"]) and integer(value["completed_at_ms"], value["started_at_ms"])
                    and keys(gate, "schema_version source producer_instance_id published_at_ms state global_invalidation_epoch raw_gap_epoch writers_healthy")
                    and type(gate["schema_version"]) is int and gate["schema_version"] == 1
                    and gate["source"] == source and isinstance(gate["producer_instance_id"], str)
                    and bool(gate["producer_instance_id"]) and gate["state"] == "ready"
                    and gate["writers_healthy"] is True and integer(gate["raw_gap_epoch"])
                    and integer(gate["global_invalidation_epoch"])
                    and fresh(gate["published_at_ms"], value["completed_at_ms"], limit))

        def asset(value):
            return (keys(value, "lifecycle_token lifecycle_pttl_ms live_keys_absent started_at_ms completed_at_ms")
                    and isinstance(value["lifecycle_token"], str)
                    and integer(value["lifecycle_pttl_ms"], 1, 2**63 - 1) and value["live_keys_absent"] is True
                    and integer(value["started_at_ms"]) and integer(value["completed_at_ms"], value["started_at_ms"]))

        if not keys(witness, "schema_version round_catalog identity_before first catalog_after second identity_after original_checked_at_ms original_source_errors"):
            return False
        before, after = witness["round_catalog"], witness["catalog_after"]
        first, second = witness["first"], witness["second"]
        i0, i1 = witness["identity_before"], witness["identity_after"]
        source, limit = before["source"], record["publication_freshness_limit_ms"]
        if not (isinstance(source, str) and source and integer(limit, 1)
                and type(witness["schema_version"]) is int and witness["schema_version"] == 1
                and record["verdict"] == "RACE_INCONCLUSIVE" and record["content_comparison"] == "NOT_COMPARABLE"
                and reasons == [reason] and record["source_errors"] == [] and record["severity"] == "WARNING"
                and all(integer(record[k]) for k in ("elapsed_ms", "exchange_freshness_limit_ms", "race_tolerance_ms"))
                and record["hashes"]["rest_reported_calculated_match"] is True
                and isinstance(record["hashes"]["rest_reported_hash"], str) and bool(record["hashes"]["rest_reported_hash"])
                and record["hashes"]["rest_reported_hash"] == record["hashes"]["rest_calculated_hash"]
                and isinstance(record["rest_timestamp"], str) and record["rest_timestamp"].isascii()
                and record["rest_timestamp"].isdecimal() and 0 < int(record["rest_timestamp"]) <= witness["original_checked_at_ms"]
                and all(record.get(k) is None for k in ("view_sync_state", "view_version", "view_timestamp", "view_published_at_ms", "view_snapshot_published_at_ms", "timestamp_delta_ms"))
                and witness["original_source_errors"] == [{"source": "REDIS", "stage": "top_lookup", "message": "top key was absent"}]
                and catalog(before, source, limit) and catalog(after, source, limit)
                and (expected_assets is None or before["asset_ids"] == sorted(expected_assets))
                and record["asset_id"] in before["asset_ids"] and record["asset_id"] not in after["asset_ids"]
                and after["published_at_ms"] > before["published_at_ms"]
                and identity(i0, source, limit) and identity(i1, source, limit)
                and i0["epoch_before"] == i1["epoch_before"]
                and all(i0["gate"][k] == i1["gate"][k] for k in ("producer_instance_id", "global_invalidation_epoch", "raw_gap_epoch"))
                and asset(first) and asset(second) and first["lifecycle_token"] == second["lifecycle_token"]
                and second["lifecycle_pttl_ms"] <= first["lifecycle_pttl_ms"]):
            return False
        epoch, revision, producer = first["lifecycle_token"].split(":", 2)
        if epoch != str(i0["epoch_before"]) or not revision.isascii() or not revision.isdecimal() or str(int(revision)) != revision or not 0 < int(revision) <= 2**64 - 1 or producer != i0["gate"]["producer_instance_id"]:
            return False
        times = [i0["completed_at_ms"], before["read_at_ms"], record["started_at_ms"], first["started_at_ms"], first["completed_at_ms"], witness["original_checked_at_ms"], after["read_at_ms"], second["started_at_ms"], second["completed_at_ms"], i1["started_at_ms"], i1["completed_at_ms"]]
        return (all(integer(t) for t in times) and times == sorted(times)
                and type(record["checked_at_ms"]) is int and record["checked_at_ms"] == times[-1])
    except (KeyError, TypeError, ValueError, AttributeError):
        return False
# END CATALOG RETIREMENT V1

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
    reference_path,
    start,
    expected_run_id,
    record_count,
    reference_record_count,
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
valid_validation_count = 0
sequence_contiguous = True
max_validation_round = 0
latest_round_validations = []
retirement_validations = []
validation_by_event_id = {}
window_round_catalogs = {}
reference_snapshot_stable = False
reference_snapshot_size_bytes = 0
reference_read_failed = False
reference_malformed_record_count = 0
reference_run_ids = set()
reference_candidates = {}
reference_original_event_ids = set()
reference_reconciliation_ids = set()
reference_terminal_statuses = {}
reference_terminal_classifications = {}
latest_reference_summary = None
latest_reference_summary_index = None
last_reference_data_index = None


def unique_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"duplicate JSON key: {key}")
        result[key] = value
    return result


def orderbook_summary_hash(book):
    if not isinstance(book, dict):
        return None
    scalar_strings = (
        "market",
        "asset_id",
        "timestamp",
        "hash",
        "min_order_size",
        "tick_size",
        "last_trade_price",
    )
    if not all(isinstance(book.get(field), str) for field in scalar_strings):
        return None
    if type(book.get("neg_risk")) is not bool:
        return None
    for side in ("bids", "asks"):
        levels = book.get(side)
        if not isinstance(levels, list) or not all(
            isinstance(level, dict)
            and set(level) == {"price", "size"}
            and isinstance(level.get("price"), str)
            and isinstance(level.get("size"), str)
            for level in levels
        ):
            return None
    payload = {
        "market": book["market"],
        "asset_id": book["asset_id"],
        "timestamp": book["timestamp"],
        "hash": "",
        "bids": book["bids"],
        "asks": book["asks"],
        "min_order_size": book["min_order_size"],
        "tick_size": book["tick_size"],
        "neg_risk": book["neg_risk"],
        "last_trade_price": book["last_trade_price"],
    }
    encoded = json.dumps(
        payload, ensure_ascii=False, separators=(",", ":")
    ).encode("utf-8")
    return hashlib.sha1(encoded).hexdigest()


def is_uint(value, minimum=0):
    return type(value) is int and value >= minimum


def valid_sha1_hex(value):
    return (
        isinstance(value, str)
        and len(value) == 40
        and all(character in "0123456789abcdef" for character in value)
    )


def valid_sha256_hex(value):
    return (
        isinstance(value, str)
        and len(value) == 64
        and all(character in "0123456789abcdef" for character in value)
    )


def reference_chain_valid(chain, candidate_timestamp, ws_hash, published_at_ms=None):
    """Validate one complete, non-truncated candidate-state authorization chain."""
    if (
        not isinstance(chain, list)
        or not 0 < len(chain) < 64
        or not isinstance(candidate_timestamp, str)
        or not valid_sha1_hex(ws_hash)
        or (published_at_ms is not None and not is_uint(published_at_ms))
    ):
        return False
    previous_hash = None
    for entry in chain:
        if not isinstance(entry, dict):
            return False
        keys = set(entry)
        if not {"timestamp", "hash"}.issubset(keys) or not keys.issubset(
            {"timestamp", "hash", "proof_created_at_ms", "valid_until_ms"}
        ):
            return False
        if (
            entry.get("timestamp") != candidate_timestamp
            or not valid_sha1_hex(entry.get("hash"))
            or entry.get("hash") == previous_hash
        ):
            return False
        previous_hash = entry["hash"]
        has_created = "proof_created_at_ms" in entry
        has_valid_until = "valid_until_ms" in entry
        if has_created != has_valid_until:
            return False
        if has_created:
            created_at_ms = entry.get("proof_created_at_ms")
            valid_until_ms = entry.get("valid_until_ms")
            if (
                not is_uint(created_at_ms)
                or not is_uint(valid_until_ms)
                or valid_until_ms - created_at_ms != 5_000
                or (
                    published_at_ms is not None
                    and created_at_ms > published_at_ms
                )
            ):
                return False
    tail = chain[-1]
    return (
        tail.get("hash") == ws_hash
        and "proof_created_at_ms" not in tail
        and "valid_until_ms" not in tail
    )


def reference_classification_kind(candidate, proof):
    """Recompute the exact v4 classification; return its kind or None."""
    if not isinstance(candidate, dict) or not isinstance(proof, dict):
        return None
    classification = proof.get("classification")
    if (
        not isinstance(classification, dict)
        or set(classification) != {"classification", "witness"}
    ):
        return None
    kind = classification.get("classification")
    witness = classification.get("witness")
    if kind == "UPSTREAM_REFERENCE_FORK":
        chains = witness
        if not isinstance(chains, dict) or set(chains) != {
            "candidate_snapshot_published_at_ms",
            "candidate_verified_ws_hash_chain",
            "replay_candidate_states",
        }:
            return None
    elif kind == "EXPIRED_AUTHORIZED_PREFIX":
        if not isinstance(witness, dict) or set(witness) != {
            "chains",
            "candidate_match_index",
            "replay_match_index",
            "candidate_match",
            "replay_match",
        }:
            return None
        chains = witness.get("chains")
        if not isinstance(chains, dict) or set(chains) != {
            "candidate_snapshot_published_at_ms",
            "candidate_verified_ws_hash_chain",
            "replay_candidate_states",
        }:
            return None
    else:
        return None

    inspection = candidate.get("inspection")
    snapshot = (
        inspection.get("view_snapshot") if isinstance(inspection, dict) else None
    )
    outcome = inspection.get("outcome") if isinstance(inspection, dict) else None
    if not isinstance(snapshot, dict) or not isinstance(outcome, dict):
        return None
    snapshot_published_at_ms = snapshot.get("published_at_ms")
    candidate_chain = snapshot.get("verified_ws_hash_chain")
    candidate_timestamp = candidate.get("exchange_timestamp")
    candidate_checked_at_ms = outcome.get("checked_at_ms")
    ws_hash = proof.get("ws_hash")
    rest_hash = proof.get("rest_hash")
    if (
        not is_uint(snapshot_published_at_ms)
        or outcome.get("view_snapshot_published_at_ms")
        != snapshot_published_at_ms
        or not is_uint(candidate_checked_at_ms)
        or not valid_sha1_hex(rest_hash)
        or not is_uint(chains.get("candidate_snapshot_published_at_ms"))
        or chains.get("candidate_snapshot_published_at_ms")
        != snapshot_published_at_ms
        or chains.get("candidate_verified_ws_hash_chain") != candidate_chain
        or not reference_chain_valid(
            candidate_chain,
            candidate_timestamp,
            ws_hash,
            snapshot_published_at_ms,
        )
    ):
        return None

    replay_states = chains.get("replay_candidate_states")
    if not isinstance(replay_states, list) or len(replay_states) != 1:
        return None
    replay_state = replay_states[0]
    if (
        not isinstance(replay_state, dict)
        or set(replay_state) != {"causal_seq", "verified_ws_hash_chain"}
        or not is_uint(replay_state.get("causal_seq"))
        or replay_state.get("causal_seq") != proof.get("candidate_causal_seq")
    ):
        return None
    replay_chain = replay_state.get("verified_ws_hash_chain")
    if not reference_chain_valid(
        replay_chain, candidate_timestamp, ws_hash
    ):
        return None

    def matching_indices(chain):
        return [
            index
            for index, entry in enumerate(chain[:-1])
            if entry.get("timestamp") == candidate_timestamp
            and entry.get("hash") == rest_hash
        ]

    candidate_matches = matching_indices(candidate_chain)
    replay_matches = matching_indices(replay_chain)
    if kind == "UPSTREAM_REFERENCE_FORK":
        return kind if not candidate_matches and not replay_matches else None
    if len(candidate_matches) != 1 or len(replay_matches) != 1:
        return None
    candidate_index = candidate_matches[0]
    replay_index = replay_matches[0]
    candidate_entry = candidate_chain[candidate_index]
    replay_entry = replay_chain[replay_index]
    if (
        not is_uint(witness.get("candidate_match_index"))
        or not is_uint(witness.get("replay_match_index"))
        or witness.get("candidate_match_index") != candidate_index
        or witness.get("replay_match_index") != replay_index
        or witness.get("candidate_match") != candidate_entry
        or witness.get("replay_match") != replay_entry
    ):
        return None
    created_at_ms = candidate_entry.get("proof_created_at_ms")
    valid_until_ms = candidate_entry.get("valid_until_ms")
    if (
        not is_uint(created_at_ms)
        or not is_uint(valid_until_ms)
        or created_at_ms > snapshot_published_at_ms
        or created_at_ms > candidate_checked_at_ms
        or candidate_checked_at_ms < valid_until_ms
        or "proof_created_at_ms" not in replay_entry
        or "valid_until_ms" not in replay_entry
    ):
        return None
    return kind


def prefix_witness_valid(witness):
    if not isinstance(witness, dict):
        return False
    integer_fields = (
        "first_device",
        "first_inode",
        "second_device",
        "second_inode",
        "range_start",
        "range_end_exclusive",
        "raw_start_line",
        "first_file_len",
        "second_file_len",
        "range_records",
    )
    if not all(is_uint(witness.get(field)) for field in integer_fields):
        return False
    captured_len = witness["range_end_exclusive"]
    return (
        witness["first_device"] == witness["second_device"]
        and witness["first_inode"] == witness["second_inode"]
        and 0 <= witness["range_start"] < captured_len
        and 0 < witness["range_records"] <= captured_len - witness["range_start"]
        and witness["first_file_len"] >= captured_len
        and witness["second_file_len"] >= witness["first_file_len"]
        and valid_sha256_hex(witness.get("first_range_sha256"))
        and witness.get("first_range_sha256") == witness.get("second_range_sha256")
    )


def sequence_range_valid(witness, first, last, root, epoch_scoped):
    if not (prefix_witness_valid(witness) and witness.get("raw_start_line") == 0
            and is_uint(first, 1) and is_uint(last, first)):
        return False
    if epoch_scoped:
        return first == root and witness["range_records"] == last - first + 1
    return first == 1 and witness["range_start"] == 0 and witness["range_records"] >= last


def no_symlink_components(path):
    current = os.path.sep
    try:
        for component in path.split(os.path.sep):
            if component in {".", ".."}:
                return False
            if component:
                current = os.path.join(current, component)
                if stat.S_ISLNK(os.lstat(current).st_mode):
                    return False
        return True
    except (OSError, TypeError):
        return False


def stable_prefix_matches(path, witness, require_eof=False):
    """Re-hash one exact JSONL range; only a terminal raw segment permits later appends."""
    if not isinstance(path, str) or not os.path.isabs(path):
        return False
    if not prefix_witness_valid(witness) or not no_symlink_components(path):
        return False
    flags = os.O_RDONLY | getattr(os, "O_CLOEXEC", 0) | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0)
    descriptor = None
    try:
        descriptor = os.open(path, flags)
        opened = os.fstat(descriptor)
        captured_len = witness["range_end_exclusive"]
        if (
            not stat.S_ISREG(opened.st_mode)
            or opened.st_dev != witness["first_device"]
            or opened.st_dev != witness["second_device"]
            or opened.st_ino != witness["first_inode"]
            or opened.st_ino != witness["second_inode"]
            or opened.st_size < captured_len
            or opened.st_size < witness["first_file_len"]
            or opened.st_size < witness["second_file_len"]
            or (require_eof and opened.st_size != captured_len)
        ):
            return False
        start = witness["range_start"]
        if start:
            os.lseek(descriptor, start - 1, os.SEEK_SET)
            if os.read(descriptor, 1) != b"\n":
                return False
        os.lseek(descriptor, start, os.SEEK_SET)
        remaining = captured_len - start
        digest = hashlib.sha256()
        record_count = 0
        final_byte = None
        while remaining:
            chunk = os.read(descriptor, min(remaining, 1024 * 1024))
            if not chunk:
                return False
            digest.update(chunk)
            record_count += chunk.count(b"\n")
            final_byte = chunk[-1]
            remaining -= len(chunk)
        closed_over = os.fstat(descriptor)
        current = os.stat(path, follow_symlinks=False)
        return (
            stat.S_ISREG(current.st_mode)
            and closed_over.st_dev == opened.st_dev == current.st_dev
            and closed_over.st_ino == opened.st_ino == current.st_ino
            and closed_over.st_size >= witness["first_file_len"]
            and closed_over.st_size >= witness["second_file_len"]
            and current.st_size >= witness["first_file_len"]
            and current.st_size >= witness["second_file_len"]
            and no_symlink_components(path)
            and (not require_eof or closed_over.st_size == current.st_size == captured_len)
            and final_byte == ord("\n")
            and record_count == witness["range_records"]
            and digest.hexdigest() == witness["first_range_sha256"]
            and digest.hexdigest() == witness["second_range_sha256"]
        )
    except (OSError, TypeError, ValueError, OverflowError):
        return False
    finally:
        if descriptor is not None:
            os.close(descriptor)


def reference_state_valid(state, timestamp, expected_hash, incarnation, revision):
    if not isinstance(state, dict) or not isinstance(timestamp, str):
        return False
    sync_state = state.get("sync_state")
    return (
        isinstance(sync_state, dict)
        and sync_state.get("kind") == "synced"
        and sync_state.get("last_verified_hash") == expected_hash
        and state.get("timestamp") == timestamp
        and state.get("calculated_hash") == expected_hash
        and state.get("last_verified_hash") == expected_hash
        and state.get("recovery_incarnation") == incarnation
        and state.get("recovery_revision") == revision
    )


def recovery_input_before_observations(seq, received_us, candidate, proof):
    return ((seq > proof["candidate_causal_seq"] or received_us <= candidate["inspection"]["outcome"]["checked_at_ms"] * 1000 + 999)
            and (seq > proof["convergence_causal_seq"] or received_us <= proof["convergence_checked_at_ms"] * 1000 + 999))


def recorded_price_valid(value):
    if not isinstance(value, str) or not value or value.strip() != value:
        return False
    parts = value.split(".")
    if len(parts) > 2 or (len(parts) == 2 and (not parts[1] or len(parts[1]) > 6)):
        return False
    integer, fraction = parts[0], parts[1] if len(parts) == 2 else ""
    if not integer and not fraction or any(part and (not part.isascii() or not part.isdigit()) for part in parts):
        return False
    integer = integer.lstrip("0") or "0"
    return len(integer) == 1 and int(integer) * 1000000 + int((fraction or "0").ljust(6, "0")) <= 1000000


def recorded_dirty_reason_valid(reason):
    if isinstance(reason, str):
        return reason in {"Disconnected", "ExternalMark", "MissingHash"}
    fields = {
        "HashMismatch": {"expected", "actual"}, "StaleEvent": {"current_timestamp", "event_timestamp"},
        "SnapshotRollback": {"current_timestamp", "snapshot_timestamp"},
        "PersistentRestMismatch": {"local_timestamp", "local_hash", "rest_timestamp", "rest_hash"},
        "HashUnavailable": {"detail"}, "ConflictingHashes": {"first", "second"},
        "ResyncBufferOverflow": {"capacity", "observed_timestamp"},
        "AmbiguousResyncCutoff": {"snapshot_timestamp", "snapshot_hash"},
        "UncoveredResyncTickSize": {"fence_timestamp", "expected", "snapshot_timestamp", "snapshot"},
    }
    if not isinstance(reason, dict) or len(reason) != 1:
        return False
    name, value = next(iter(reason.items()))
    if name not in fields or not isinstance(value, dict) or set(value) != fields[name]:
        return False
    for key, item in value.items():
        if name == "ResyncBufferOverflow" and key == "capacity":
            if not closed_uint(item):
                return False
        elif name == "UncoveredResyncTickSize" and key in {"expected", "snapshot"}:
            if not recorded_price_valid(item):
                return False
        elif not isinstance(item, str):
            return False
    return True


def recovery_action_record_valid(row):
    actions = row.get("replay_actions")
    if (type(row.get("schema_version")) is not int or row["schema_version"] != 3
            or not closed_uint(row.get("mutation_started_at_ms"), 1)
            or not isinstance(actions, list) or not actions or len(actions) > 4
            or (row.get("bootstrap_origin") is not None and not closed_uint(row["bootstrap_origin"], 1, row["causal_seq"] - 1))):
        return False
    allowed = {
        "asset_genesis": {"pristine_empty"}, "ws_book": {"apply_book", "complete_resync", "complete_ws_session", "invalidate_replay", "mark_dirty"},
        "ws_price_change": {"price_change"}, "ws_tick_size": {"tick_size"}, "ws_last_trade_price": {"last_trade"},
        "ws_quiet_finalize": {"finalize"}, "target_refresh": {"complete_ws_session"},
        "rest_resync": {"complete_resync", "begin_resync", "mark_dirty", "noop"},
        "rest_audit_recovery": {"mark_dirty_preserving_floor"},
        "subscription_change": {"mark_dirty", "noop"},
        "ws_continuity_barrier": {"invalidate_replay", "invalidate_replay_for_new_fault", "transport_disconnected", "mark_dirty_preserving_floor", "noop"},
    }
    for action in actions:
        if not isinstance(action, dict) or action.get("kind") not in allowed.get(row.get("source"), set()):
            return False
        kind = action["kind"]
        fields = {"kind", "epoch"} if kind == "begin_resync" else {"kind", "reason"} if kind in ("mark_dirty", "mark_dirty_preserving_floor") else {"kind"}
        if (set(action) != fields or (kind == "begin_resync" and not isinstance(action["epoch"], str))
                or kind in ("mark_dirty", "mark_dirty_preserving_floor") and not recorded_dirty_reason_valid(action["reason"])):
            return False
        before_kind = row.get("before", {}).get("sync_state", {}).get("kind")
        after_kind = row.get("after", {}).get("sync_state", {}).get("kind")
        if kind == "noop" and not strict_json_equal(row.get("before"), row.get("after")):
            return False
        if kind == "apply_book" and before_kind not in ("synced", "pending") and not (row.get("disposition") == "rejected" and strict_json_equal(row.get("before"), row.get("after"))):
            return False
        if kind == "begin_resync" and before_kind != "dirty":
            return False
        if kind == "complete_resync" and before_kind != "resyncing":
            return False
        if kind == "complete_ws_session" and before_kind not in ("dirty", "resyncing"):
            return False
        if kind == "finalize" and before_kind != "pending" and not strict_json_equal(row.get("before"), row.get("after")):
            return False
    if row.get("disposition") == "verified_root":
        root_actions = {"ws_book": {"apply_book", "complete_resync", "complete_ws_session"}, "rest_resync": {"complete_resync"}, "target_refresh": {"complete_ws_session"}, "ws_quiet_finalize": {"finalize"}}
        if len(actions) != 1 or actions[0]["kind"] not in root_actions.get(row.get("source"), set()) or after_kind != "synced":
            return False
    return True


def target_journal_context_valid(row, candidate):
    try:
        context = row["context"]
        v = context["value"]
        if (context["kind"] != "target_frame_v1" or row.get("source") != "target_refresh"
                or row.get("schema_version") != 3
                or set(v) != {"attempt_id", "connection_generation", "recv_ts_us", "frame_ordinal", "event_ordinal", "frame_text"}
                or not closed_uint(v["attempt_id"], 1) or not closed_uint(v["connection_generation"])
                or not closed_uint(v["recv_ts_us"], 1) or not closed_uint(v["frame_ordinal"], 1, 64)
                or not closed_uint(v["event_ordinal"], 0, 2**32-1)
                or v["connection_generation"] != row.get("connection_generation")
                or not isinstance(v["frame_text"], str) or len(v["frame_text"].encode()) > 1024 * 1024
                or v["recv_ts_us"] > (row["mutation_started_at_ms"] + 1) * 1000):
            return False
        frame = json.loads(v["frame_text"], object_pairs_hook=unique_object)
        events = frame if isinstance(frame, list) else [frame]
        event = events[v["event_ordinal"]]
        if all(event.get(field) is not None for field in ("min_order_size", "tick_size", "neg_risk", "last_trade_price")) and row["after"]["sync_state"]["kind"] == "synced":
            complete_input = dict(event)
            for side in ("bids", "asks"):
                complete_input[side] = [{"price": level["price"], "size": level["size"]} for level in event[side]]
            if orderbook_summary_hash(complete_input) != event.get("hash"):
                return False
        return (isinstance(event, dict) and event.get("event_type") == "book"
                and event.get("asset_id") == candidate["asset_id"] and event.get("market") == candidate["condition_id"]
                and (row["after"]["sync_state"]["kind"] != "synced" or event.get("hash") == row["after"]["last_verified_hash"]))
    except (KeyError, TypeError, ValueError, IndexError, OverflowError):
        return False


def recovery_root_witness_valid(candidate, proof):
    try:
        m = proof["evidence_manifest"]
        witness = m["recovery_root"]
        a = m["asset_first"]
        lineage = a["closed_prefix"]["prefix"] if a.get("closed_prefix") else a["evidence"]["lineage"]
        dep, root_input = lineage["replay_dependency"], lineage["root_input"]
        origin, commit = witness["origin_record"], witness["commit_record"]
        if (set(witness) != {"origin_record", "commit_record", "commit_book"} or set(dep) != {"origin_causal_seq", "min_raw_record_id"}
                or not closed_uint(dep["origin_causal_seq"], 1, proof["root_causal_seq"])
                or not closed_uint(dep["min_raw_record_id"], 1, proof["max_raw_record_id"])
                or origin["causal_seq"] != dep["origin_causal_seq"] or commit["causal_seq"] != proof["root_causal_seq"]
                or not recovery_action_record_valid(commit) or commit["disposition"] != "verified_root"
                or not strict_json_equal(commit["after"], lineage["root_state"])
                or commit.get("bootstrap_origin") != (origin["causal_seq"] if origin["causal_seq"] < commit["causal_seq"] else None)
                or origin.get("bootstrap_origin") is not None
                or any(r["run_id"] != proof["producer_instance_id"] or r["asset_id"] != candidate["asset_id"] or r["condition_id"] != candidate["condition_id"] for r in (origin, commit))
                or m["journal_scanned_from"] > dep["origin_causal_seq"] or m["raw_index_scanned_from"] > dep["min_raw_record_id"]):
            return False
        if origin["source"] == "asset_genesis":
            if (not recovery_action_record_valid(origin) or origin["disposition"] != "bootstrap_origin"
                    or origin.get("context") is not None or origin["replay_actions"] != [{"kind": "pristine_empty"}]
                    or not strict_json_equal(origin["before"], origin["after"]) or origin["causal_seq"] == commit["causal_seq"]
                    or not strict_json_equal(origin["after"], {"sync_state": {"kind": "resyncing", "epoch": ""}, "timestamp": None,
                        "calculated_hash": None, "last_verified_hash": None, "recovery_incarnation": 1, "recovery_revision": 0})):
                return False
        elif origin["disposition"] != "verified_root":
            return False
        complete = witness["commit_book"]
        if (not isinstance(complete, dict) or complete.get("asset_id") != candidate["asset_id"] or complete.get("market") != candidate["condition_id"]
                or complete.get("timestamp") != commit["after"]["timestamp"] or complete.get("hash") != commit["after"]["last_verified_hash"]
                or orderbook_summary_hash(complete) != complete.get("hash")):
            return False
        if (commit.get("context") or {}).get("kind") == "target_frame_v1":
            if not target_journal_context_valid(commit, candidate):
                return False
            context = commit["context"]["value"]
            frame = json.loads(context["frame_text"], object_pairs_hook=unique_object)
            events = frame if isinstance(frame, list) else [frame]
            event = events[context["event_ordinal"]]
            for field in ("asset_id", "market", "timestamp", "hash", "min_order_size", "tick_size", "neg_risk", "last_trade_price"):
                if event.get(field) is not None and not strict_json_equal(event[field], complete.get(field)):
                    return False
            for field in ("bids", "asks"):
                levels = [{"price": level["price"], "size": level["size"]} for level in event[field]]
                if not strict_json_equal(levels, complete.get(field)):
                    return False
        if root_input.get("kind") == "main_raw":
            return (set(root_input) == {"kind", "raw_record_id"} and closed_uint(root_input["raw_record_id"], 1)
                    and root_input["raw_record_id"] == proof["root_raw_record_id"] == lineage["root_raw_record_id"]
                    and commit["context"]["value"]["raw"]["raw_record_id"] == proof["root_raw_record_id"])
        if root_input.get("kind") != "journal_commit" or set(root_input) != {"kind", "causal_seq"}:
            return False
        if (root_input["causal_seq"] != commit["causal_seq"] or proof["root_raw_record_id"] != 0
                or lineage.get("root_raw_record_id") is not None or "raw" in commit.get("context", {}).get("value", {})):
            return False
        return (target_journal_context_valid(commit, candidate) if commit.get("context") else
                commit["source"] == "ws_quiet_finalize" and commit.get("bootstrap_origin") is not None)
    except (KeyError, TypeError, ValueError, IndexError, AttributeError, OverflowError):
        return False


def reference_evidence_manifest_valid(candidate, proof, decided_at_ms):
    """Validate and independently bind the proof's G1/A1/A2/G2 evidence."""
    manifest = proof.get("evidence_manifest")
    if not isinstance(manifest, dict):
        return False
    epoch_scoped = manifest.get("epoch_scoped")
    if type(epoch_scoped) is not bool:
        return False
    if manifest.get("schema_version") != 5:
        for asset in (manifest.get("asset_first"), manifest.get("asset_second")):
            if not isinstance(asset, dict):
                return False
            lineage = asset.get("evidence", {}).get("lineage", {})
            prefix = (asset.get("closed_prefix") or {}).get("prefix", {})
            if any(value.get(field) is not None for value in (lineage, prefix) for field in ("replay_dependency", "root_input")):
                return False
    source = manifest.get("source")
    source_valid = (
        isinstance(source, str)
        and 0 < len(source) <= 64
        and all(character.isascii() and (character.isalnum() or character in "-_") for character in source)
    )
    if manifest.get("schema_version") == 5 and not recovery_root_witness_valid(candidate, proof):
        return False
    if manifest.get("schema_version") != 5 and manifest.get("recovery_root") is not None:
        return False
    if type(manifest.get("schema_version")) is int and (manifest["schema_version"] == 4 or manifest["schema_version"] == 5 and manifest["asset_first"].get("closed_prefix")):
        return closed_reference_evidence_manifest_valid(candidate, proof, decided_at_ms)
    if not source_valid or type(manifest.get("schema_version")) is not int or manifest["schema_version"] not in (3, 5):
        return False
    verified_at_ms = manifest.get("verified_at_ms")
    gate_freshness_ms = manifest.get("gate_freshness_ms")
    gate_first_read_at_ms = manifest.get("gate_first_read_at_ms")
    gate_second_read_at_ms = manifest.get("gate_second_read_at_ms")
    if (
        not is_uint(verified_at_ms)
        or not is_uint(gate_freshness_ms, 1)
        or not is_uint(gate_first_read_at_ms)
        or not is_uint(gate_second_read_at_ms)
        or gate_second_read_at_ms < gate_first_read_at_ms
        or verified_at_ms < gate_second_read_at_ms
        or verified_at_ms < proof.get("convergence_checked_at_ms", verified_at_ms + 1)
        or decided_at_ms < verified_at_ms
    ):
        return False

    gate_first = manifest.get("gate_first")
    gate_second = manifest.get("gate_second")
    if not isinstance(gate_first, dict) or not isinstance(gate_second, dict):
        return False
    for gate, read_at_ms in (
        (gate_first, gate_first_read_at_ms),
        (gate_second, gate_second_read_at_ms),
    ):
        if not (
            gate.get("schema_version") == 1
            and gate.get("source") == source
            and gate.get("state") == "ready"
            and gate.get("writers_healthy") is True
            and gate.get("producer_instance_id") == proof.get("producer_instance_id")
            and gate.get("global_invalidation_epoch")
            == proof.get("global_invalidation_epoch")
            and gate.get("raw_gap_epoch") == proof.get("raw_gap_epoch")
            and is_uint(gate.get("published_at_ms"))
            and gate.get("published_at_ms") >= proof.get("convergence_checked_at_ms")
            and gate.get("published_at_ms") <= read_at_ms
            and read_at_ms - gate.get("published_at_ms") <= gate_freshness_ms
        ):
            return False
    if gate_second["published_at_ms"] < gate_first["published_at_ms"]:
        return False

    asset_first = manifest.get("asset_first")
    asset_second = manifest.get("asset_second")
    if not isinstance(asset_first, dict) or asset_first != asset_second:
        return False
    top = asset_first.get("top")
    snapshot = asset_first.get("snapshot")
    evidence = asset_first.get("evidence")
    archive = asset_first.get("retired_archive")
    if asset_first.get("closed_prefix") is not None:
        return False
    if not all(
        isinstance(value, dict) for value in (archive, top, snapshot, evidence)
    ):
        return False

    asset_id = candidate.get("asset_id")
    condition_id = candidate.get("condition_id")
    evidence_version = proof.get("evidence_view_version")
    tail_timestamp = proof.get("evidence_tail_timestamp")
    tail_hash = proof.get("evidence_tail_hash")
    tail_book = proof.get("evidence_tail_book")
    candidate_producer = candidate.get("reference_producer_instance_id")
    candidate_root = candidate.get("reference_root_causal_seq")
    if not (
        is_uint(evidence_version, 1)
        and evidence_version > proof.get("convergence_view_version", evidence_version)
        and isinstance(tail_timestamp, str)
        and tail_timestamp.isdigit()
        and valid_sha1_hex(tail_hash)
        and isinstance(tail_book, dict)
        and tail_book.get("asset_id") == asset_id
        and tail_book.get("market") == condition_id
        and tail_book.get("timestamp") == tail_timestamp
        and tail_book.get("hash") == tail_hash
        and orderbook_summary_hash(tail_book) == tail_hash
        and candidate_producer == proof.get("producer_instance_id")
        and candidate_root == proof.get("root_causal_seq")
        and candidate.get("inspection", {}).get(
            "view_reference_producer_instance_id"
        )
        == candidate_producer
        and candidate.get("inspection", {}).get("view_reference_root_causal_seq")
        == candidate_root
    ):
        return False
    if not (
        archive.get("schema_version") == 1
        and archive.get("source") == source
        and archive.get("producer_instance_id") == candidate_producer
        and archive.get("producer_instance_id") == proof.get("producer_instance_id")
        and is_uint(archive.get("archived_at_ms"), 1)
        and archive.get("view_version") == evidence_version
        and archive.get("root_causal_seq") == candidate_root
        and valid_sha256_hex(archive.get("payload_sha256"))
    ):
        return False
    if not (
        top.get("schema_version") == 2
        and snapshot.get("schema_version") == 2
        and evidence.get("schema_version") == 1
        and all(document.get("asset_id") == asset_id for document in (top, snapshot, evidence))
        and all(
            document.get("condition_id") == condition_id
            for document in (top, snapshot, evidence)
        )
        and all(
            document.get("view_version") == evidence_version
            for document in (top, snapshot, evidence)
        )
        and top.get("sync_state") == "Synced"
        and snapshot.get("sync_state") == "Synced"
        and top.get("timestamp") == tail_timestamp
        and snapshot.get("timestamp") == tail_timestamp
        and evidence.get("timestamp") == tail_timestamp
        and top.get("last_verified_hash") == tail_hash
        and snapshot.get("last_verified_hash") == tail_hash
        and evidence.get("last_verified_hash") == tail_hash
        and snapshot.get("bids") == tail_book.get("bids")
        and snapshot.get("asks") == tail_book.get("asks")
        and top.get("best_bid") == (tail_book.get("bids") or [None])[0]
        and top.get("best_ask") == (tail_book.get("asks") or [None])[0]
        and is_uint(top.get("published_at_ms"))
        and top.get("published_at_ms") == snapshot.get("published_at_ms")
        and top.get("published_at_ms") == evidence.get("published_at_ms")
        and top.get("published_at_ms") == archive.get("archived_at_ms")
    ):
        return False

    ingress_fence = evidence.get("ingress_fence")
    recovery_token = evidence.get("recovery_token")
    lineage = evidence.get("lineage")
    if manifest["schema_version"] == 5:
        dependency_scan = journal_closure_range_valid(manifest, proof, candidate, lineage, None)
        if dependency_scan is None or not closed_raw_partition_valid(manifest, proof, candidate, None, dependency_scan["contexts"]):
            return False
    journal = evidence.get("journal")
    if not all(
        isinstance(value, dict)
        for value in (ingress_fence, recovery_token, lineage, journal)
    ):
        return False
    raw = journal.get("raw")
    root_state = lineage.get("root_state")
    tail_state = lineage.get("tail_state")
    if not all(isinstance(value, dict) for value in (raw, root_state, tail_state)):
        return False
    fence_started_at_ms = ingress_fence.get("started_at_ms")
    fence_sequence = ingress_fence.get("ingress_seq")
    published_at_ms = evidence.get("published_at_ms")
    if not (
        is_uint(fence_started_at_ms)
        and is_uint(fence_sequence)
        and is_uint(published_at_ms)
        and fence_started_at_ms > proof.get("convergence_checked_at_ms")
        and published_at_ms >= fence_started_at_ms
        and gate_first["published_at_ms"] >= published_at_ms
        and gate_second["published_at_ms"] >= published_at_ms
        and evidence.get("producer_instance_id") == proof.get("producer_instance_id")
        and evidence.get("global_invalidation_epoch")
        == proof.get("global_invalidation_epoch")
        and recovery_token.get("incarnation") == proof.get("recovery_incarnation")
        and recovery_token.get("revision") == proof.get("recovery_revision")
    ):
        return False

    producer_instance_id = proof.get("producer_instance_id")
    if not (
        isinstance(lineage.get("status"), dict)
        and lineage["status"].get("kind") == "complete"
        and lineage.get("lineage_truncated") is False
        and lineage.get("run_id") == producer_instance_id
        and is_uint(lineage.get("connection_generation"))
        and lineage.get("root_causal_seq") == proof.get("root_causal_seq")
        and lineage.get("tail_causal_seq") == proof.get("evidence_tail_causal_seq")
        and (lineage.get("root_raw_record_id") or 0) == proof.get("root_raw_record_id")
        and (lineage.get("tail_raw_record_id") or 0) == proof.get("evidence_tail_raw_record_id")
        and lineage.get("max_raw_record_id") == proof.get("max_raw_record_id")
        and lineage.get("raw_gap_epoch") == proof.get("raw_gap_epoch")
        and reference_state_valid(
            root_state,
            root_state.get("timestamp"),
            root_state.get("last_verified_hash"),
            proof.get("recovery_incarnation"),
            proof.get("recovery_revision"),
        )
        and reference_state_valid(
            tail_state,
            tail_timestamp,
            tail_hash,
            proof.get("recovery_incarnation"),
            proof.get("recovery_revision"),
        )
    ):
        return False

    if not (
        journal.get("run_id") == producer_instance_id
        and journal.get("writer_alive") is True
        and is_uint(journal.get("accepted_causal_seq"))
        and journal.get("accepted_causal_seq") == journal.get("persisted_causal_seq")
        and journal.get("persisted_causal_seq") >= proof.get("evidence_tail_causal_seq")
        and raw.get("run_id") == producer_instance_id
        and raw.get("writer_alive") is True
        and is_uint(raw.get("accepted_record_id"))
        and raw.get("accepted_record_id") == raw.get("persisted_record_id")
        and raw.get("persisted_record_id") >= proof.get("max_raw_record_id")
        and raw.get("ingress_started_seq") == fence_sequence
        and raw.get("ingress_completed_seq") == fence_sequence
        and raw.get("gap_epoch") == proof.get("raw_gap_epoch")
    ):
        return False

    return (manifest.get("closed_prefix_anchor") is None
            and evidence_manifest_ranges_valid(manifest, proof, journal, lineage.get("replay_dependency", {}).get("min_raw_record_id", proof.get("root_raw_record_id")))
            and journal_closure_range_valid(manifest, proof, candidate, evidence["lineage"], None) is not None)


def closed_uint(value, minimum=0, maximum=18446744073709551615):
    return type(value) is int and minimum <= value <= maximum


def strict_json_equal(left, right):
    if type(left) is not type(right):
        return False
    if isinstance(left, dict):
        return left.keys() == right.keys() and all(strict_json_equal(value, right[key]) for key, value in left.items())
    if isinstance(left, list):
        return len(left) == len(right) and all(strict_json_equal(a, b) for a, b in zip(left, right))
    return left == right


def closed_chain_valid(chain, timestamp, final_hash, published_at_ms):
    if not isinstance(chain, list) or len(chain) > 64:
        return False
    previous = None
    for entry in chain:
        if not isinstance(entry, dict) or entry.get("timestamp") != timestamp or not valid_sha1_hex(entry.get("hash")) or entry["hash"] == previous:
            return False
        created, until = entry.get("proof_created_at_ms"), entry.get("valid_until_ms")
        if (created, until) != (None, None) and not (
            closed_uint(created) and closed_uint(until) and created <= published_at_ms and until - created == 5000
        ):
            return False
        previous = entry["hash"]
    return not chain or (chain[-1]["hash"] == final_hash and chain[-1].get("proof_created_at_ms") is None and chain[-1].get("valid_until_ms") is None)


def witnessed_lines(path, witness):
    """Re-read the declared range, checking its bytes and identity while decoding no full file."""
    remaining = witness["range_end_exclusive"] - witness["range_start"]
    digest = hashlib.sha256()
    count = 0
    if not isinstance(path, str) or not os.path.isabs(path) or not no_symlink_components(path):
        raise OSError("unsafe evidence range path")
    flags = os.O_RDONLY | getattr(os, "O_CLOEXEC", 0) | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0)
    with os.fdopen(os.open(path, flags), "rb") as stream:
        opened = os.fstat(stream.fileno())
        if (not stat.S_ISREG(opened.st_mode)
                or (opened.st_dev, opened.st_ino) != (witness["first_device"], witness["first_inode"])
                or opened.st_size < max(witness["range_end_exclusive"], witness["first_file_len"], witness["second_file_len"])):
            raise OSError("evidence range identity changed")
        if witness["range_start"]:
            stream.seek(witness["range_start"] - 1)
            if stream.read(1) != b"\n":
                raise OSError("evidence range starts inside a line")
        stream.seek(witness["range_start"])
        while remaining:
            line = stream.readline(remaining)
            if not line or not line.endswith(b"\n"):
                raise OSError("evidence range is truncated")
            digest.update(line)
            remaining -= len(line)
            count += 1
            yield line
    current = os.stat(path)
    if ((current.st_dev, current.st_ino) != (opened.st_dev, opened.st_ino)
            or not no_symlink_components(path)
            or current.st_size < witness["range_end_exclusive"]
            or count != witness["range_records"]
            or digest.hexdigest() != witness["first_range_sha256"]
            or digest.hexdigest() != witness["second_range_sha256"]):
        raise OSError("evidence range bytes changed")


def journal_closure_range_valid(manifest, proof, candidate, lineage, closed):
    try:
        journal = closed["seal"]["journal"] if closed else manifest["asset_first"]["evidence"]["journal"]
        expected = manifest["journal_scanned_from"]
        producer = proof["producer_instance_id"]
        root, tail = proof["root_causal_seq"], proof["evidence_tail_causal_seq"]
        modern = manifest["schema_version"] == 5
        origin = manifest["recovery_root"]["origin_record"]["causal_seq"] if modern else root
        origin_seen, commit_seen = False, False
        target_attempts = set()
        found = False
        target_count = 0
        first_after = None
        previous = None
        contexts = []
        anchor_seen = False
        anchor = manifest["asset_first"]["evidence"]
        for line in witnessed_lines(journal["path"], manifest["journal_range"]):
            row = json.loads(line, object_pairs_hook=unique_object)
            if (not isinstance(row, dict) or type(row.get("schema_version")) is not int
                    or row["schema_version"] not in (1, 2, 3)
                    or not closed_uint(row.get("causal_seq"), 1)
                    or not isinstance(row.get("run_id"), str)):
                return None
            if row["schema_version"] == 3 and not recovery_action_record_valid(row):
                return None
            if row["schema_version"] < 3 and (row.get("replay_actions") is not None or row.get("bootstrap_origin") is not None):
                return None
            if row["schema_version"] == 2 and not closed_uint(row.get("mutation_started_at_ms"), 1):
                return None
            if row["schema_version"] == 1 and row.get("mutation_started_at_ms") is not None:
                return None
            if row["run_id"] != producer:
                if found or manifest["epoch_scoped"]:
                    return None
                continue
            found = True
            if row["causal_seq"] != expected:
                return None
            expected += 1
            if row.get("asset_id") != candidate["asset_id"] or row["causal_seq"] < origin:
                continue
            if row.get("condition_id") != candidate["condition_id"]:
                return None
            if not modern and row["causal_seq"] <= tail and row["schema_version"] == 3:
                return None
            if modern and not recovery_input_before_observations(row["causal_seq"], row.get("mutation_started_at_ms", 0) * 1000, candidate, proof):
                return None
            if row["causal_seq"] > tail and first_after is None:
                first_after = row
            if row["causal_seq"] <= tail or closed:
                target_count += 1
            if closed or modern:
                for state in (row["before"], row["after"]):
                    if not isinstance(state, dict) or not all(closed_uint(state.get(key)) for key in ("recovery_incarnation", "recovery_revision")):
                        return None
                context = row.get("context")
                if context is not None:
                    value = context["value"]
                    if context.get("kind") == "target_frame_v1":
                        if not target_journal_context_valid(row, candidate) or not recovery_input_before_observations(row["causal_seq"], value["recv_ts_us"], candidate, proof):
                            return None
                        attempt = (value["connection_generation"], value["attempt_id"])
                        if attempt in target_attempts:
                            return None
                        target_attempts.add(attempt)
                        contexts.append((row["causal_seq"], row["source"], context))
                        value = None
                    receipt = value["raw"] if value is not None else None
                    if value is not None and (context.get("kind") not in ("ws", "rest")
                            or receipt.get("run_id") != producer
                            or not closed_uint(receipt.get("raw_record_id"), 1)
                            or not closed_uint(receipt.get("gap_epoch"))
                            or receipt["gap_epoch"] != proof["raw_gap_epoch"]
                            or not closed_uint(value.get("connection_generation"))
                            or (row.get("connection_generation") is not None and not closed_uint(row["connection_generation"]))
                            or row.get("connection_generation") not in (None, value["connection_generation"])):
                        return None
                    if value is not None and context["kind"] == "ws" and not all(
                        closed_uint(value.get(key), 0, maximum)
                        for key, maximum in (("frame_ordinal", 2**64-1), ("event_ordinal", 2**32-1), ("asset_ordinal", 2**32-1))
                    ):
                        return None
                    if value is not None and context["kind"] == "ws" and value["frame_ordinal"] == 0:
                        return None
                    if value is not None:
                        contexts.append((row["causal_seq"], row["source"], context))
                if modern:
                    if row["causal_seq"] == origin:
                        if not strict_json_equal(row, manifest["recovery_root"]["origin_record"]):
                            return None
                        origin_seen = True
                    if row["causal_seq"] == root:
                        if not strict_json_equal(row, manifest["recovery_root"]["commit_record"]):
                            return None
                        commit_seen = True
                    if origin < row["causal_seq"] <= tail and not strict_json_equal(row.get("before"), previous):
                        return None
                    if row["causal_seq"] > origin and row.get("source") == "asset_genesis":
                        return None
                    if row["causal_seq"] < root:
                        if (row["causal_seq"] != origin and (row["schema_version"] != 3 or not row["replay_actions"])
                                or row.get("bootstrap_origin") not in (None, origin)):
                            return None
                        previous = row["after"]
                        continue
                    if row["causal_seq"] > origin and row.get("source") == "asset_genesis":
                        return None
                if modern and root < row["causal_seq"] <= tail and (len(row.get("replay_actions", [])) != 1 or row["replay_actions"][0]["kind"] not in {"apply_book", "price_change", "tick_size", "last_trade", "finalize"}):
                    return None
                if row["causal_seq"] <= tail:
                    if row["causal_seq"] == root:
                        if row.get("disposition") != "verified_root" or not strict_json_equal(row.get("after"), lineage["root_state"]):
                            return None
                    elif (row.get("disposition") in ("verified_root", "barrier")
                          or row.get("barrier_reason") is not None or not strict_json_equal(row.get("before"), previous)):
                        return None
                    for state in (row["before"], row["after"]):
                        if not all(closed_uint(state.get(key)) for key in ("recovery_incarnation", "recovery_revision")):
                            return None
                    if (row["after"]["recovery_incarnation"] != proof["recovery_incarnation"]
                            or row["after"]["recovery_revision"] != proof["recovery_revision"]):
                        return None
                    previous = row["after"]
                    if closed and row["causal_seq"] == anchor["lineage"]["tail_causal_seq"]:
                        if not strict_json_equal(row["after"], anchor["lineage"]["tail_state"]):
                            return None
                        if not strict_json_equal(row, manifest["closed_prefix_anchor"]["journal_record"]):
                            return None
                        if row.get("bootstrap_origin") is None and (row.get("source") == "ws_book" and row.get("disposition") in ("verified_root", "verified_mutation")
                                or row.get("source") == "rest_resync" and row.get("disposition") == "verified_root"):
                            if manifest["closed_prefix_anchor"]["verified_ws_hash_chain"]:
                                return None
                        anchor_seen = True
        if (not found or expected - 1 != manifest["journal_scanned_through"]
                or target_count != manifest["journal_retained_target_records"]):
            return None
        if modern and (not origin_seen or not commit_seen):
            return None
        if closed:
            if not strict_json_equal(first_after, closed["closure"]) or not strict_json_equal(previous, lineage["tail_state"]) or not anchor_seen:
                return None
        elif first_after is not None and not (
            first_after.get("source") == "subscription_change"
            and first_after.get("disposition") == "barrier"
            and first_after.get("barrier_reason") == "asset_retired"
            and strict_json_equal(first_after.get("before"), lineage["tail_state"])
        ):
            return None
        return {"contexts": contexts}
    except (OSError, UnicodeError, TypeError, ValueError, KeyError, OverflowError):
        return None


def closed_raw_partition_valid(manifest, proof, candidate, closed, contexts):
    """Check the whole declared target stream, including C and the safely excluded suffix."""
    try:
        producer, asset, condition = proof["producer_instance_id"], candidate["asset_id"], candidate["condition_id"]
        closure_seq = closed["closure"]["causal_seq"] if closed else None
        raw_checkpoint = (closed["seal"]["journal"] if closed else manifest["asset_first"]["evidence"]["journal"])["raw"]
        expected_ws, expected_rest, positions, frames, frame_ids = {}, {}, {}, {}, {}
        evidence_lineage = closed["prefix"] if closed else manifest["asset_first"]["evidence"]["lineage"]
        minimum = evidence_lineage.get("replay_dependency", {}).get("min_raw_record_id", proof["root_raw_record_id"])
        for seq, source, context in contexts:
            value, kind = context["value"], context["kind"]
            if kind == "target_frame_v1":
                if closure_seq is not None and closure_seq is not None and seq > closure_seq and value["recv_ts_us"] <= proof["convergence_checked_at_ms"] * 1000 + 999:
                    return False
                continue
            raw_id = value["raw"]["raw_record_id"]
            minimum = min(minimum, raw_id)
            if kind == "rest":
                if source != "rest_resync" or raw_id in expected_rest:
                    return False
                expected_rest[raw_id] = seq
            else:
                generation = value["connection_generation"]
                position = (value["frame_ordinal"], value["event_ordinal"])
                if position <= positions.get(generation, (-1, -1)):
                    return False
                positions[generation] = position
                frame_key = (generation, raw_id)
                frame_id = (generation, value["frame_ordinal"])
                if frames.get(frame_key, value["frame_ordinal"]) != value["frame_ordinal"] or frame_ids.get(frame_id, raw_id) != raw_id:
                    return False
                frames[frame_key], frame_ids[frame_id] = value["frame_ordinal"], raw_id
                key = (raw_id, value["event_ordinal"])
                if key in expected_ws:
                    return False
                expected_ws[key] = (seq, source, value["asset_ordinal"])
        if (not closed_uint(minimum, 1)
                or (manifest["epoch_scoped"] and manifest["raw_index_scanned_from"] != minimum)):
            return False
        ranges = manifest["raw_segment_ranges"]
        referenced_raw_ids = {key[0] for key in expected_ws} | set(expected_rest)
        readers = {}
        seen_ws, seen_rest, retained = set(), set(), set()
        expected_id = manifest["raw_index_scanned_from"]
        found = False
        previous_location = None
        cutoff = min(min(proof["convergence_checked_at_ms"] + 1, 2**64-1) * 1000, 2**64-1) - 1
        for line in witnessed_lines(raw_checkpoint["index_path"], manifest["raw_index_range"]):
            index = json.loads(line, object_pairs_hook=unique_object)
            if (not isinstance(index, dict) or type(index.get("schema_version")) is not int or index["schema_version"] != 1
                    or not isinstance(index.get("run_id"), str)
                    or not all(closed_uint(index.get(key), low) for key, low in (("raw_record_id", 1), ("gap_epoch", 0), ("segment", 0), ("line", 1)))
                    or not valid_sha1_hex(index.get("raw_sha1"))):
                return False
            if index["run_id"] != producer:
                if found or manifest["epoch_scoped"]:
                    return False
                continue
            found = True
            raw_id = index["raw_record_id"]
            if raw_id != expected_id or index["gap_epoch"] != proof["raw_gap_epoch"]:
                return False
            expected_id += 1
            location = (index["segment"], index["line"])
            if previous_location is not None and location <= previous_location:
                return False
            previous_location = location
            if raw_id < minimum:
                continue
            segment = index["segment"]
            if segment not in readers:
                witness = ranges[str(segment)]
                path = raw_checkpoint["base_path"] if segment == 0 else f'{raw_checkpoint["base_path"]}.{segment:06d}'
                readers[segment] = enumerate(witnessed_lines(path, witness), start=witness["raw_start_line"])
            for physical_line, payload_line in readers[segment]:
                if physical_line >= index["line"]:
                    break
            else:
                return False
            exact_payload = payload_line.removesuffix(b"\n").removesuffix(b"\r")
            if physical_line != index["line"] or hashlib.sha1(exact_payload).hexdigest() != index["raw_sha1"]:
                return False
            record = json.loads(payload_line, object_pairs_hook=unique_object)
            if (type(record.get("v")) is not int or record["v"] != 1
                    or not closed_uint(record.get("recv_ts_us")) or record.get("kind") not in ("ws_event", "rest_book")):
                return False
            if raw_id in expected_rest:
                payload = record["payload"]
                if (record["kind"] != "rest_book" or not isinstance(payload, dict)
                        or payload.get("asset_id") != asset or payload.get("market") != condition
                        or (closure_seq is not None and expected_rest[raw_id] > closure_seq and record["recv_ts_us"] <= cutoff)
                        or not recovery_input_before_observations(expected_rest[raw_id], record["recv_ts_us"], candidate, proof)):
                    return False
                seen_rest.add(raw_id)
            targeted = False
            if record["kind"] == "ws_event":
                payload = record["payload"]
                events = payload if isinstance(payload, list) else [payload]
                for ordinal, event in enumerate(events):
                    if not isinstance(event, dict):
                        return False
                    kind = event.get("event_type")
                    if kind not in ("book", "price_change", "tick_size_change", "last_trade_price", "market_resolved", "best_bid_ask", "new_market"):
                        return False
                    belongs = False
                    expected_ordinal = None
                    if kind in ("book", "tick_size_change"):
                        belongs = event.get("asset_id") == asset and event.get("market") == condition
                        expected_ordinal = 0
                    elif kind == "price_change":
                        assets = sorted(set(change["asset_id"] for change in event["price_changes"]))
                        belongs = asset in assets and event.get("market") == condition
                        if belongs:
                            expected_ordinal = assets.index(asset)
                    elif kind == "last_trade_price":
                        belongs = event.get("market") == condition
                    elif kind == "market_resolved":
                        assets = sorted(set(event["assets_ids"]))
                        belongs = asset in assets if assets else event.get("market") == condition
                        if belongs and assets:
                            expected_ordinal = assets.index(asset)
                    if not belongs:
                        continue
                    targeted = True
                    key = (raw_id, ordinal)
                    if key not in expected_ws:
                        return False
                    seq, source, asset_ordinal = expected_ws[key]
                    expected_source = {"book":"ws_book", "price_change":"ws_price_change", "tick_size_change":"ws_tick_size",
                                       "last_trade_price":"ws_last_trade_price", "market_resolved":"ws_continuity_barrier"}[kind]
                    if (source != expected_source or (expected_ordinal is not None and asset_ordinal != expected_ordinal)
                            or (kind == "last_trade_price" and asset_ordinal > 1)
                            or (closure_seq is not None and seq > closure_seq and record["recv_ts_us"] <= cutoff)
                            or not recovery_input_before_observations(seq, record["recv_ts_us"], candidate, proof)):
                        return False
                    seen_ws.add(key)
            if targeted or raw_id in referenced_raw_ids or raw_id in (minimum, proof["max_raw_record_id"]):
                retained.add(raw_id)
        if (not found or expected_id - 1 != manifest["raw_index_scanned_through"]
                or seen_ws != set(expected_ws) or seen_rest != set(expected_rest)
                or len(seen_ws) != manifest["raw_index_retained_target_records"]
                or len(retained) != manifest["raw_index_retained_mapping_records"]
                or set(readers) != {int(key) for key in ranges}):
            return False
        for reader in readers.values():
            if next(reader, None) is not None:
                return False
        return True
    except (OSError, UnicodeError, TypeError, ValueError, KeyError, OverflowError):
        return False


def closed_reference_evidence_manifest_valid(candidate, proof, decided_at_ms):
    try:
        m = proof["evidence_manifest"]
        a = m["asset_first"]
        c = a["closed_prefix"]
        seal, prefix, closure = c["seal"], c["prefix"], c["closure"]
        top, snapshot, anchor = a["top"], a["snapshot"], a["evidence"]
        witness = m["closed_prefix_anchor"]
        anchor_book = witness["book"]
        if witness.get("causal_seq") == proof.get("candidate_causal_seq"):
            classification = proof["classification"]
            chains = classification["witness"]
            if classification["classification"] == "EXPIRED_AUTHORIZED_PREFIX":
                chains = chains["chains"]
            if not any(state.get("causal_seq") == witness["causal_seq"]
                       and strict_json_equal(state.get("verified_ws_hash_chain"), witness.get("verified_ws_hash_chain"))
                       for state in chains["replay_candidate_states"]):
                return False
        source, producer = m["source"], proof["producer_instance_id"]
        asset, condition = candidate["asset_id"], candidate["condition_id"]
        g1, g2 = m["gate_first"], m["gate_second"]
        root, tail = proof["root_causal_seq"], proof["evidence_tail_causal_seq"]
        if (type(m.get("schema_version")) is not int or m["schema_version"] not in (4, 5)
                or type(c.get("schema_version")) is not int or c["schema_version"] != 1
                or c.get("kind") != "closed_prefix_v1" or a.get("retired_archive") is not None
                or not strict_json_equal(a, m["asset_second"]) or type(m.get("epoch_scoped")) is not bool
                or not isinstance(source, str) or not 0 < len(source) <= 64
                or not all(ch.isascii() and (ch.isalnum() or ch in "-_") for ch in source)):
            return False
        if not all(closed_uint(proof.get(key)) for key in (
            "root_causal_seq", "candidate_causal_seq", "convergence_causal_seq", "evidence_tail_causal_seq",
            "root_raw_record_id", "max_raw_record_id", "evidence_tail_raw_record_id", "raw_gap_epoch",
            "global_invalidation_epoch", "recovery_incarnation", "recovery_revision", "convergence_checked_at_ms",
            "candidate_view_version", "convergence_view_version", "evidence_view_version")):
            return False
        if not (closed_uint(root, 1) and root <= proof["candidate_causal_seq"] < proof["convergence_causal_seq"] <= tail
                and candidate.get("reference_producer_instance_id") == producer
                and candidate.get("reference_root_causal_seq") == root
                and candidate.get("inspection", {}).get("view_reference_producer_instance_id") == producer
                and candidate.get("inspection", {}).get("view_reference_root_causal_seq") == root
                and c.get("source") == source and c.get("producer_instance_id") == producer
                and c.get("asset_id") == asset and c.get("condition_id") == condition
                and closed_uint(c.get("root_causal_seq"), 1) and c["root_causal_seq"] == root
                and valid_sha256_hex(c.get("payload_sha256"))):
            return False
        for doc, schema in ((top, 2), (snapshot, 2), (anchor, 1)):
            if (type(doc.get("schema_version")) is not int or doc["schema_version"] != schema
                    or doc.get("asset_id") != asset or doc.get("condition_id") != condition
                    or not closed_uint(doc.get("view_version"), 1) or not closed_uint(doc.get("published_at_ms"), 1)
                    or doc["view_version"] != anchor["view_version"] or doc["published_at_ms"] != anchor["published_at_ms"]):
                return False
        anchor_hash = anchor["last_verified_hash"]
        if not (top.get("sync_state") == snapshot.get("sync_state") == "Synced"
                and top.get("timestamp") == snapshot.get("timestamp") == anchor["timestamp"]
                and top.get("last_verified_hash") == snapshot.get("last_verified_hash") == anchor_hash
                and valid_sha1_hex(anchor_hash) and anchor.get("producer_instance_id") == producer
                and closed_uint(witness.get("causal_seq"), 1)
                and witness["causal_seq"] == anchor["lineage"]["tail_causal_seq"]
                and anchor_book.get("asset_id") == asset and anchor_book.get("market") == condition
                and anchor_book.get("timestamp") == anchor["timestamp"] and anchor_book.get("hash") == anchor_hash
                and orderbook_summary_hash(anchor_book) == anchor_hash
                and snapshot.get("bids") == anchor_book.get("bids") and snapshot.get("asks") == anchor_book.get("asks")
                and top.get("best_bid") == (anchor_book["bids"] or [None])[0]
                and top.get("best_ask") == (anchor_book["asks"] or [None])[0]
                and isinstance(witness.get("verified_ws_hash_chain"), list)
                and strict_json_equal(snapshot.get("verified_ws_hash_chain"), witness["verified_ws_hash_chain"])
                and closed_chain_valid(witness["verified_ws_hash_chain"], anchor["timestamp"], anchor_hash, anchor["published_at_ms"])):
            return False
        for lineage in (anchor["lineage"], prefix):
            if (lineage.get("status") != {"kind": "complete"} or lineage.get("lineage_truncated") is not False
                    or lineage.get("run_id") != producer
                    or not all(closed_uint(lineage.get(key)) for key in ("connection_generation", "root_causal_seq",
                        "tail_causal_seq", "max_raw_record_id", "raw_gap_epoch"))
                    or lineage["root_causal_seq"] != root or (lineage.get("root_raw_record_id") or 0) != proof["root_raw_record_id"]
                    or lineage["raw_gap_epoch"] != proof["raw_gap_epoch"]):
                return False
        if not (strict_json_equal(prefix["root_state"], anchor["lineage"]["root_state"])
                and prefix["connection_generation"] == anchor["lineage"]["connection_generation"]
                and root <= witness["causal_seq"] <= tail == prefix["tail_causal_seq"]
                and (prefix.get("tail_raw_record_id") or 0) == proof["evidence_tail_raw_record_id"]
                and prefix["max_raw_record_id"] == proof["max_raw_record_id"]
                and reference_state_valid(prefix["root_state"], prefix["root_state"].get("timestamp"),
                    prefix["root_state"].get("last_verified_hash"), proof["recovery_incarnation"], proof["recovery_revision"])
                and reference_state_valid(prefix["tail_state"], proof["evidence_tail_timestamp"], proof["evidence_tail_hash"],
                    proof["recovery_incarnation"], proof["recovery_revision"])
                and reference_state_valid(anchor["lineage"]["tail_state"], anchor["timestamp"], anchor_hash,
                    proof["recovery_incarnation"], proof["recovery_revision"])):
            return False
        if not (type(closure.get("schema_version")) is int and closure["schema_version"] in (2, 3)
                and closure.get("run_id") == producer and closure.get("asset_id") == asset
                and closure.get("condition_id") == condition and strict_json_equal(closure.get("before"), prefix["tail_state"])
                and closed_uint(closure.get("causal_seq"), tail + 1)
                and closed_uint(closure.get("mutation_started_at_ms"), proof["convergence_checked_at_ms"] + 1)
                and (closure.get("disposition") in ("barrier", "verified_root") or closure.get("barrier_reason") is not None)
                and closure.get("barrier_reason") != "asset_retired"):
            return False
        for evidence_fence, checkpoint in ((anchor["ingress_fence"], anchor["journal"]), (seal["ingress_fence"], seal["journal"])):
            raw = checkpoint["raw"]
            if (not closed_uint(evidence_fence.get("started_at_ms"), 1) or not closed_uint(evidence_fence.get("ingress_seq"))
                    or checkpoint.get("run_id") != producer or raw.get("run_id") != producer
                    or checkpoint.get("writer_alive") is not True or raw.get("writer_alive") is not True
                    or not all(closed_uint(checkpoint.get(key)) for key in ("accepted_causal_seq", "persisted_causal_seq"))
                    or not all(closed_uint(raw.get(key)) for key in ("accepted_record_id", "persisted_record_id", "ingress_started_seq", "ingress_completed_seq", "gap_epoch"))
                    or checkpoint["accepted_causal_seq"] != checkpoint["persisted_causal_seq"]
                    or raw["accepted_record_id"] != raw["persisted_record_id"]
                    or raw["ingress_started_seq"] != raw["ingress_completed_seq"] or raw["ingress_started_seq"] != evidence_fence["ingress_seq"]
                    or raw["gap_epoch"] != proof["raw_gap_epoch"]):
                return False
        journal, raw = seal["journal"], seal["journal"]["raw"]
        if not (closed_uint(seal.get("archived_at_ms"), 1) and closed_uint(seal.get("archive_revision"), 1)
                and closed_uint(seal.get("global_invalidation_epoch")) and closed_uint(anchor.get("global_invalidation_epoch"))
                and anchor["global_invalidation_epoch"] <= seal["global_invalidation_epoch"] == proof["global_invalidation_epoch"]
                and seal["archive_revision"] == proof["evidence_view_version"] > max(proof["convergence_view_version"], anchor["view_version"])
                and anchor["ingress_fence"]["started_at_ms"] <= anchor["published_at_ms"] <= seal["archived_at_ms"]
                and anchor["ingress_fence"]["started_at_ms"] <= closure["mutation_started_at_ms"] <= seal["ingress_fence"]["started_at_ms"] <= seal["archived_at_ms"]
                and anchor["journal"]["path"] == journal["path"]
                and anchor["journal"]["raw"]["base_path"] == raw["base_path"]
                and anchor["journal"]["raw"]["index_path"] == raw["index_path"]
                and anchor["journal"]["accepted_causal_seq"] <= journal["persisted_causal_seq"]
                and anchor["journal"]["raw"]["accepted_record_id"] <= raw["persisted_record_id"]
                and journal["persisted_causal_seq"] >= closure["causal_seq"] and raw["persisted_record_id"] >= proof["max_raw_record_id"]):
            return False
        if not all(closed_uint(m.get(key)) for key in ("verified_at_ms", "gate_freshness_ms", "gate_first_read_at_ms", "gate_second_read_at_ms")):
            return False
        if not (m["gate_freshness_ms"] > 0 and closed_uint(decided_at_ms)
                and m["gate_first_read_at_ms"] <= m["gate_second_read_at_ms"] <= m["verified_at_ms"] <= decided_at_ms):
            return False
        for gate, read_at in ((g1, m["gate_first_read_at_ms"]), (g2, m["gate_second_read_at_ms"])):
            if not (type(gate.get("schema_version")) is int and gate["schema_version"] == 1
                    and gate.get("source") == source and gate.get("producer_instance_id") == producer
                    and gate.get("state") == "ready" and gate.get("writers_healthy") is True
                    and closed_uint(gate.get("global_invalidation_epoch")) and gate["global_invalidation_epoch"] == proof["global_invalidation_epoch"]
                    and closed_uint(gate.get("raw_gap_epoch")) and gate["raw_gap_epoch"] == proof["raw_gap_epoch"]
                    and closed_uint(gate.get("published_at_ms"), seal["archived_at_ms"])
                    and gate["published_at_ms"] <= read_at and read_at - gate["published_at_ms"] <= m["gate_freshness_ms"]):
                return False
        if g2["published_at_ms"] < g1["published_at_ms"]:
            return False
        tail_book = proof["evidence_tail_book"]
        if not (tail_book.get("asset_id") == asset and tail_book.get("market") == condition
                and tail_book.get("timestamp") == proof["evidence_tail_timestamp"] and tail_book.get("hash") == proof["evidence_tail_hash"]
                and orderbook_summary_hash(tail_book) == proof["evidence_tail_hash"]):
            return False
        if not evidence_manifest_ranges_valid(m, proof, journal, m.get("raw_index_scanned_from")):
            return False
        closure_range = journal_closure_range_valid(m, proof, candidate, prefix, c)
        return closure_range is not None and closed_raw_partition_valid(m, proof, candidate, c, closure_range["contexts"])
    except (OSError, UnicodeError, TypeError, ValueError, KeyError, OverflowError):
        return False


def evidence_manifest_ranges_valid(manifest, proof, journal, raw_root):
    source = manifest.get("source")
    producer_instance_id = proof.get("producer_instance_id")
    epoch_scoped = manifest.get("epoch_scoped")
    raw = journal.get("raw")
    if not isinstance(raw, dict):
        return False
    raw_base = raw.get("base_path")
    raw_index = raw.get("index_path")
    journal_path = journal.get("path")
    expected_raw_name = f"{source}.jsonl"
    expected_index_name = f"{source}.jsonl.index.jsonl"
    expected_journal_name = f"{source}.reference-journal-v1.jsonl"
    if not (
        all(isinstance(path, str) and os.path.isabs(path) for path in (raw_base, raw_index, journal_path))
        and os.path.dirname(raw_base) == os.path.dirname(raw_index) == os.path.dirname(journal_path)
        and os.path.basename(raw_base) == expected_raw_name
        and os.path.basename(raw_index) == expected_index_name
        and os.path.basename(journal_path) == expected_journal_name
    ):
        return False

    if epoch_scoped:
        epoch = os.path.basename(os.path.dirname(raw_base))
        suffix = "-" + producer_instance_id
        number = epoch[6:-len(suffix)] if epoch.startswith("epoch-") and epoch.endswith(suffix) else ""
        parent = os.path.dirname(os.path.dirname(raw_base))
        source_parent = os.path.dirname(parent)
        if not (len(number) == 20 and number.isascii() and number.isdigit() and 0 < int(number) <= 18446744073709551615
                and os.path.basename(parent) == "epochs" and os.path.basename(source_parent) == source
                and os.path.basename(os.path.dirname(source_parent)) == ".pm-recording-v1"
                and os.path.normpath(raw_base) == raw_base):
            return False

    raw_index_range = manifest.get("raw_index_range")
    journal_range = manifest.get("journal_range")
    segment_prefixes = manifest.get("raw_segment_ranges")
    retained_mapping_records = manifest.get("raw_index_retained_mapping_records")
    retained_raw_records = manifest.get("raw_index_retained_target_records")
    retained_journal_records = manifest.get("journal_retained_target_records")
    raw_from = manifest.get("raw_index_scanned_from")
    journal_from = manifest.get("journal_scanned_from")
    raw_scanned = manifest.get("raw_index_scanned_through")
    journal_scanned = manifest.get("journal_scanned_through")
    if not (
        manifest.get("raw_index_sequence_complete") is True
        and manifest.get("journal_sequence_complete") is True
        and is_uint(raw_from, 1)
        and is_uint(journal_from, 1)
        and is_uint(raw_scanned, 1)
        and is_uint(journal_scanned, 1)
        and raw_scanned == raw.get("persisted_record_id")
        and journal_scanned == journal.get("persisted_causal_seq")
        and is_uint(retained_mapping_records, 1)
        and is_uint(retained_raw_records, 1)
        and is_uint(retained_journal_records, 1)
        and retained_mapping_records <= raw_scanned - raw_from + 1
        and retained_raw_records <= retained_journal_records
        and retained_journal_records <= journal_scanned - journal_from + 1
        and prefix_witness_valid(raw_index_range)
        and prefix_witness_valid(journal_range)
        and sequence_range_valid(raw_index_range, raw_from, raw_scanned, raw_root, epoch_scoped)
        and sequence_range_valid(journal_range, journal_from, journal_scanned, manifest.get("recovery_root", {}).get("origin_record", {}).get("causal_seq", proof.get("root_causal_seq")), epoch_scoped)
        and isinstance(segment_prefixes, dict)
        and bool(segment_prefixes)
        and stable_prefix_matches(raw_index, raw_index_range)
        and stable_prefix_matches(journal_path, journal_range)
    ):
        return False
    if not all(isinstance(key, str) and key.isascii() and key.isdigit() and str(int(key)) == key for key in segment_prefixes):
        return False
    previous_segment = None
    last_segment = max(int(key) for key in segment_prefixes)
    for segment_key in sorted(segment_prefixes, key=int):
        witness = segment_prefixes[segment_key]
        if (
            not isinstance(segment_key, str)
            or not segment_key.isdigit()
            or str(int(segment_key)) != segment_key
            or not prefix_witness_valid(witness)
            or not is_uint(witness.get("raw_start_line"), 1)
            or (witness["range_start"] == 0) != (witness["raw_start_line"] == 1)
            or witness["raw_start_line"] + witness["range_records"] - 1 > 18446744073709551615
        ):
            return False
        segment = int(segment_key)
        if ((not epoch_scoped or previous_segment is not None)
                and (witness["range_start"] != 0 or witness["raw_start_line"] != 1)):
            return False
        if previous_segment is not None and segment != previous_segment + 1:
            return False
        previous_segment = segment
        segment_path = raw_base if segment == 0 else f"{raw_base}.{segment:06d}"
        require_eof = segment != last_segment
        if require_eof and not (witness["range_end_exclusive"] == witness["first_file_len"] == witness["second_file_len"]):
            return False
        if not stable_prefix_matches(segment_path, witness, require_eof):
            return False
    return True


def snapshot_boundary(snapshot_path):
    current = os.stat(snapshot_path)
    if not stat.S_ISREG(current.st_mode):
        raise OSError("JSONL snapshot is not a regular file")
    return {
        "identity": (current.st_dev, current.st_ino, current.st_size,
                     current.st_mtime_ns, current.st_ctime_ns),
        "size_bytes": current.st_size,
        "sha256": None,
    }


def stable_snapshot(snapshot_path, boundary):
    """Stream the same complete JSONL prefix twice without retaining its text."""
    def identity(current):
        return (current.st_dev, current.st_ino, current.st_size,
                current.st_mtime_ns, current.st_ctime_ns)

    digest = hashlib.sha256()
    remaining = boundary["size_bytes"]
    complete_line = remaining == 0
    with open(snapshot_path, "rb") as source:
        if identity(os.fstat(source.fileno())) != boundary["identity"]:
            raise OSError("JSONL snapshot changed before reading")
        while remaining:
            raw = source.readline(remaining)
            if not raw:
                raise OSError("JSONL snapshot was truncated")
            remaining -= len(raw)
            digest.update(raw)
            complete_line = raw.endswith(b"\n")
            yield raw.decode("utf-8")
        if identity(os.fstat(source.fileno())) != boundary["identity"]:
            raise OSError("JSONL snapshot changed during reading")
    if not complete_line or identity(os.stat(snapshot_path)) != boundary["identity"]:
        raise OSError("JSONL snapshot has an incomplete or changed boundary")
    checksum = digest.hexdigest()
    if boundary["sha256"] is not None and boundary["sha256"] != checksum:
        raise OSError("JSONL snapshot bytes changed between passes")
    boundary["sha256"] = checksum

start_ms = None
if start != "NOT_STARTED":
    try:
        parsed_start = datetime.datetime.strptime(start, "%Y-%m-%dT%H:%M:%SZ")
        start_ms = int(parsed_start.replace(tzinfo=datetime.timezone.utc).timestamp() * 1000)
    except ValueError:
        pass

# The first pass discovers only records needed by later proof/catalog checks. The second
# pass still validates every input row, including rows not retained in memory.
validation_boundary = None
reference_boundary = None
selected_coverage_round = None
retirement_rounds = set()
referenced_event_ids = set()
try:
    validation_boundary = snapshot_boundary(path)
    snapshot_size_bytes = validation_boundary["size_bytes"]
    for raw in stable_snapshot(path, validation_boundary):
        try:
            metadata = json.loads(raw, object_pairs_hook=unique_object)
        except (TypeError, ValueError):
            continue
        if not isinstance(metadata, dict):
            continue
        record_type = metadata.get("record_type")
        timestamp_ms = metadata.get("generated_at_ms" if record_type == "summary" else "checked_at_ms")
        if type(timestamp_ms) is not int or start_ms is None or timestamp_ms < start_ms:
            continue
        if record_type == "summary":
            coverage = metadata.get("latest_round")
            selected_coverage_round = coverage.get("round") if isinstance(coverage, dict) else None
        elif record_type == "validation" and metadata.get("catalog_retirement") is not None:
            if type(metadata.get("round")) is int:
                retirement_rounds.add(metadata["round"])
except (OSError, UnicodeError):
    read_failed = True

try:
    reference_boundary = snapshot_boundary(reference_path)
    reference_snapshot_size_bytes = reference_boundary["size_bytes"]
    for raw in stable_snapshot(reference_path, reference_boundary):
        try:
            metadata = json.loads(raw, object_pairs_hook=unique_object)
        except (TypeError, ValueError):
            continue
        if not isinstance(metadata, dict):
            continue
        record_type = metadata.get("record_type")
        timestamp_ms = metadata.get("created_at_ms" if record_type == "reference_fork_candidate" else "decided_at_ms")
        if type(timestamp_ms) is not int or start_ms is None or timestamp_ms < start_ms:
            continue
        event_id = None
        if record_type == "reference_fork_candidate":
            event_id = metadata.get("original_event_id")
        elif record_type == "reference_fork_reconciliation" and metadata.get("status") == "RECONCILED":
            proof = metadata.get("proof")
            if isinstance(proof, dict):
                event_id = proof.get("convergence_event_id")
        if isinstance(event_id, str) and event_id:
            referenced_event_ids.add(event_id)
except (OSError, UnicodeError):
    reference_read_failed = True

try:
    if read_failed or validation_boundary is None:
        raise OSError("validation discovery pass failed")
    record_count = 0
    for index, raw in enumerate(stable_snapshot(path, validation_boundary), start=1):
            if not raw.strip():
                continue
            record_count += 1
            try:
                record = json.loads(raw, object_pairs_hook=unique_object)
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
                    valid_catalog_retirement(record)
                    and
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
                    valid_validation_count += 1
                    sequence_contiguous = sequence_contiguous and sequence == valid_validation_count
                    max_validation_round = max(max_validation_round, round_number)
                    validation = {
                        "asset_id": asset_id,
                        "round": round_number,
                        "sequence": sequence,
                        "event_id": event_id,
                        "checked_at_ms": timestamp_ms,
                        "verdict": verdict,
                        "content": content,
                    }
                    if round_number == selected_coverage_round:
                        latest_round_validations.append(validation)
                    if event_id in referenced_event_ids:
                        if event_id in validation_by_event_id:
                            malformed_record_count += 1
                        validation_by_event_id[event_id] = dict(validation, record=record)
                    if record.get("catalog_retirement") is not None:
                        retirement_validations.append(record)
                else:
                    malformed_record_count += 1
            else:
                coverage = record.get("latest_round")
                if (isinstance(coverage, dict) and type(coverage.get("round")) is int
                        and coverage["round"] in retirement_rounds):
                    window_round_catalogs[coverage["round"]] = coverage.get("expected_asset_ids")
                latest_summary = record
                latest_summary_index = index
    validation_snapshot_stable = True
except (OSError, UnicodeError):
    read_failed = True

for record in retirement_validations:
    expected = window_round_catalogs.get(record["round"])
    if not isinstance(expected, list) or not valid_catalog_retirement(record, expected):
        malformed_record_count += 1

try:
    if reference_read_failed or reference_boundary is None:
        raise OSError("reference discovery pass failed")
    reference_record_count = 0
    for index, raw in enumerate(stable_snapshot(reference_path, reference_boundary), start=1):
        if not raw.strip():
            continue
        reference_record_count += 1
        try:
            record = json.loads(raw, object_pairs_hook=unique_object)
        except (TypeError, ValueError):
            reference_malformed_record_count += 1
            continue
        if not isinstance(record, dict):
            reference_malformed_record_count += 1
            continue
        record_type = record.get("record_type")
        if record_type == "reference_fork_candidate":
            record_timestamp_ms = record.get("created_at_ms")
        elif record_type == "reference_fork_reconciliation":
            record_timestamp_ms = record.get("decided_at_ms")
        elif record_type == "reference_fork_summary":
            record_timestamp_ms = record.get("generated_at_ms")
        else:
            reference_malformed_record_count += 1
            continue
        if type(record_timestamp_ms) is not int:
            reference_malformed_record_count += 1
            continue
        if start_ms is None or record_timestamp_ms < start_ms:
            continue
        run_id = record.get("run_id")
        schema_valid = (
            type(record.get("schema_version")) is int
            and record.get("schema_version") == 5
            and isinstance(run_id, str)
            and bool(run_id)
        )
        if schema_valid:
            reference_run_ids.add(run_id)
        if record_type == "reference_fork_candidate":
            created_at_ms = record.get("created_at_ms")
            candidate_id = record.get("candidate_id")
            original_event_id = record.get("original_event_id")
            original_sequence = record.get("original_sequence")
            original_round = record.get("original_round")
            asset_id = record.get("asset_id")
            condition_id = record.get("condition_id")
            exchange_timestamp = record.get("exchange_timestamp")
            reference_producer_instance_id = record.get(
                "reference_producer_instance_id"
            )
            reference_root_causal_seq = record.get("reference_root_causal_seq")
            # A missing locator is a valid negative observation, never a successful proof.
            locator_valid = (
                "reference_producer_instance_id" in record
                and "reference_root_causal_seq" in record
                and (
                    (reference_producer_instance_id is None and reference_root_causal_seq is None)
                    or (
                        isinstance(reference_producer_instance_id, str)
                        and bool(reference_producer_instance_id)
                        and is_uint(reference_root_causal_seq, 1)
                    )
                )
            )
            inspection = record.get("inspection")
            validation = validation_by_event_id.get(original_event_id)
            outcome = inspection.get("outcome") if isinstance(inspection, dict) else None
            raw_outcome = (
                {
                    key: value
                    for key, value in validation["record"].items()
                    if key
                    not in {
                        "record_type",
                        "run_id",
                        "event_id",
                        "sequence",
                        "round",
                        "continuity",
                    }
                }
                if isinstance(validation, dict)
                else None
            )
            view_top = inspection.get("view_top") if isinstance(inspection, dict) else None
            view_snapshot = (
                inspection.get("view_snapshot") if isinstance(inspection, dict) else None
            )
            rest_book = inspection.get("rest_book") if isinstance(inspection, dict) else None
            hashes = outcome.get("hashes") if isinstance(outcome, dict) else None
            candidate_valid = (
                schema_valid
                and isinstance(candidate_id, str)
                and bool(candidate_id)
                and candidate_id not in reference_candidates
                and isinstance(original_event_id, str)
                and bool(original_event_id)
                and original_event_id not in reference_original_event_ids
                and type(original_sequence) is int
                and original_sequence > 0
                and type(original_round) is int
                and original_round > 0
                and isinstance(asset_id, str)
                and bool(asset_id)
                and isinstance(condition_id, str)
                and bool(condition_id)
                and isinstance(exchange_timestamp, str)
                and exchange_timestamp.isdigit()
                and locator_valid
                and type(created_at_ms) is int
                and start_ms is not None
                and created_at_ms >= start_ms
                and record.get("status") == "PENDING"
                and isinstance(inspection, dict)
                and isinstance(outcome, dict)
                and outcome == raw_outcome
                and isinstance(validation, dict)
                and validation["sequence"] == original_sequence
                and validation["round"] == original_round
                and validation["asset_id"] == asset_id
                and validation["verdict"] == "DRIFT"
                and validation["content"] == "MISMATCH"
                and created_at_ms >= validation["checked_at_ms"]
                and outcome.get("asset_id") == asset_id
                and outcome.get("checked_at_ms") == validation["checked_at_ms"]
                and outcome.get("verdict") == "DRIFT"
                and outcome.get("content_comparison") == "MISMATCH"
                and outcome.get("view_timestamp") == exchange_timestamp
                and outcome.get("rest_timestamp") == exchange_timestamp
                and outcome.get("view_version")
                == validation["record"].get("view_version")
                and outcome.get("hashes") == validation["record"].get("hashes")
                and isinstance(view_top, dict)
                and isinstance(view_snapshot, dict)
                and isinstance(rest_book, dict)
                and view_top.get("asset_id") == asset_id
                and view_snapshot.get("asset_id") == asset_id
                and rest_book.get("asset_id") == asset_id
                and view_top.get("condition_id") == condition_id
                and view_snapshot.get("condition_id") == condition_id
                and rest_book.get("market") == condition_id
                and view_top.get("timestamp") == exchange_timestamp
                and view_snapshot.get("timestamp") == exchange_timestamp
                and rest_book.get("timestamp") == exchange_timestamp
                and is_uint(view_snapshot.get("published_at_ms"))
                and outcome.get("view_snapshot_published_at_ms")
                == view_snapshot.get("published_at_ms")
                and isinstance(view_snapshot.get("verified_ws_hash_chain"), list)
                and orderbook_summary_hash(rest_book) == rest_book.get("hash")
                and view_top.get("view_version") == outcome.get("view_version")
                and view_snapshot.get("view_version") == outcome.get("view_version")
                and isinstance(hashes, dict)
                and hashes.get("view_top_hash")
                == view_top.get("last_verified_hash")
                and hashes.get("view_snapshot_hash")
                == view_snapshot.get("last_verified_hash")
                and hashes.get("rest_reported_hash") == rest_book.get("hash")
                and hashes.get("rest_calculated_hash") == rest_book.get("hash")
                and hashes.get("view_top_snapshot_match") is True
                and hashes.get("rest_reported_calculated_match") is True
                and hashes.get("all_three_match") is False
                and view_top.get("last_verified_hash")
                == view_snapshot.get("last_verified_hash")
                and view_top.get("last_verified_hash") != rest_book.get("hash")
                and inspection.get("view_snapshot_trusted") is True
                and inspection.get("rest_book_trusted") is True
                and ("view_reference_producer_instance_id" in inspection)
                == ("view_reference_root_causal_seq" in inspection)
                and inspection.get("view_reference_producer_instance_id")
                == reference_producer_instance_id
                and inspection.get("view_reference_root_causal_seq")
                == reference_root_causal_seq
            )
            if not candidate_valid:
                reference_malformed_record_count += 1
                continue
            reference_candidates[candidate_id] = record
            reference_original_event_ids.add(original_event_id)
            last_reference_data_index = index
        elif record_type == "reference_fork_reconciliation":
            reconciliation_id = record.get("reconciliation_id")
            candidate_id = record.get("candidate_id")
            candidate = reference_candidates.get(candidate_id)
            status = record.get("status")
            decided_at_ms = record.get("decided_at_ms")
            proof = record.get("proof")
            reason_codes = record.get("reason_codes")
            classification_kind = None
            association_valid = (
                isinstance(candidate, dict)
                and record.get("original_event_id") == candidate.get("original_event_id")
                and record.get("original_sequence") == candidate.get("original_sequence")
                and record.get("asset_id") == candidate.get("asset_id")
            )
            payload_valid = (
                proof is None
                if status in {"PENDING", "INVALID", "UNRESOLVED"}
                else isinstance(proof, dict)
            )
            reconciliation_valid = (
                schema_valid
                and isinstance(reconciliation_id, str)
                and bool(reconciliation_id)
                and reconciliation_id not in reference_reconciliation_ids
                and association_valid
                and type(decided_at_ms) is int
                and decided_at_ms >= candidate.get("created_at_ms", decided_at_ms + 1)
                and status in {"PENDING", "RECONCILED", "INVALID", "UNRESOLVED"}
                and isinstance(reason_codes, list)
                and all(isinstance(reason, str) and reason for reason in reason_codes)
                and payload_valid
                and candidate_id not in reference_terminal_statuses
            )
            if reconciliation_valid and status == "RECONCILED":
                view_top = candidate["inspection"]["view_top"]
                rest_book = candidate["inspection"]["rest_book"]
                candidate_outcome = candidate["inspection"]["outcome"]
                convergence_event_id = proof.get("convergence_event_id")
                convergence_validation = validation_by_event_id.get(
                    convergence_event_id
                )
                convergence_record = (
                    convergence_validation.get("record")
                    if isinstance(convergence_validation, dict)
                    else None
                )
                convergence_hashes = (
                    convergence_record.get("hashes")
                    if isinstance(convergence_record, dict)
                    else None
                )
                convergence_rest_book = proof.get("convergence_rest_book")
                computed_convergence_hash = orderbook_summary_hash(
                    convergence_rest_book
                )
                evidence_tail_book = proof.get("evidence_tail_book")
                computed_evidence_tail_hash = orderbook_summary_hash(
                    evidence_tail_book
                )
                classification_kind = reference_classification_kind(
                    candidate, proof
                )
                expected_reconciled_reason = {
                    "UPSTREAM_REFERENCE_FORK": [
                        "independent_upstream_reference_fork_proof"
                    ],
                    "EXPIRED_AUTHORIZED_PREFIX": [
                        "independent_expired_authorized_prefix_proof"
                    ],
                }.get(classification_kind)
                proof_valid = (
                    isinstance(proof.get("producer_instance_id"), str)
                    and bool(proof.get("producer_instance_id"))
                    and all(
                        type(proof.get(field)) is int and proof.get(field) >= 0
                        for field in (
                            "global_invalidation_epoch",
                            "raw_gap_epoch",
                            "candidate_view_version",
                            "convergence_view_version",
                            "evidence_view_version",
                            "convergence_sequence",
                            "convergence_round",
                            "convergence_checked_at_ms",
                            "recovery_incarnation",
                            "recovery_revision",
                            "root_causal_seq",
                            "candidate_causal_seq",
                            "convergence_causal_seq",
                            "evidence_tail_causal_seq",
                            "root_raw_record_id",
                            "max_raw_record_id",
                            "evidence_tail_raw_record_id",
                        )
                    )
                    and proof.get("candidate_timestamp")
                    == candidate.get("exchange_timestamp")
                    and proof.get("candidate_view_version")
                    == candidate_outcome.get("view_version")
                    and proof.get("candidate_view_version")
                    == view_top.get("view_version")
                    and proof.get("ws_hash") == view_top.get("last_verified_hash")
                    and proof.get("rest_hash") == rest_book.get("hash")
                    and isinstance(convergence_event_id, str)
                    and bool(convergence_event_id)
                    and isinstance(convergence_validation, dict)
                    and isinstance(convergence_record, dict)
                    and proof.get("convergence_sequence")
                    == convergence_validation.get("sequence")
                    and proof.get("convergence_sequence")
                    > candidate.get("original_sequence")
                    and proof.get("convergence_round")
                    == convergence_validation.get("round")
                    and proof.get("convergence_round")
                    > candidate.get("original_round")
                    and proof.get("convergence_checked_at_ms")
                    == convergence_validation.get("checked_at_ms")
                    and proof.get("convergence_checked_at_ms")
                    > candidate_outcome.get("checked_at_ms")
                    and decided_at_ms >= proof.get("convergence_checked_at_ms")
                    and convergence_validation.get("asset_id")
                    == candidate.get("asset_id")
                    and convergence_validation.get("verdict") == "EXACT"
                    and convergence_validation.get("content") == "EXACT"
                    and proof.get("convergence_view_version")
                    == convergence_record.get("view_version")
                    and proof.get("convergence_view_version")
                    > proof.get("candidate_view_version")
                    and isinstance(proof.get("convergence_timestamp"), str)
                    and proof.get("convergence_timestamp", "").isdigit()
                    and int(proof["convergence_timestamp"])
                    > int(candidate["exchange_timestamp"])
                    and isinstance(proof.get("convergence_hash"), str)
                    and bool(proof.get("convergence_hash"))
                    and isinstance(convergence_hashes, dict)
                    and convergence_record.get("view_timestamp")
                    == proof.get("convergence_timestamp")
                    and convergence_record.get("rest_timestamp")
                    == proof.get("convergence_timestamp")
                    and convergence_hashes.get("view_top_hash")
                    == proof.get("convergence_hash")
                    and convergence_hashes.get("view_snapshot_hash")
                    == proof.get("convergence_hash")
                    and convergence_hashes.get("rest_reported_hash")
                    == proof.get("convergence_hash")
                    and convergence_hashes.get("rest_calculated_hash")
                    == proof.get("convergence_hash")
                    and convergence_hashes.get("view_top_snapshot_match") is True
                    and convergence_hashes.get("rest_reported_calculated_match")
                    is True
                    and convergence_hashes.get("all_three_match") is True
                    and isinstance(convergence_rest_book, dict)
                    and convergence_rest_book.get("asset_id")
                    == candidate.get("asset_id")
                    and convergence_rest_book.get("market")
                    == candidate.get("condition_id")
                    and convergence_rest_book.get("timestamp")
                    == proof.get("convergence_timestamp")
                    and convergence_rest_book.get("hash")
                    == proof.get("convergence_hash")
                    and computed_convergence_hash == proof.get("convergence_hash")
                    and isinstance(proof.get("evidence_tail_timestamp"), str)
                    and proof.get("evidence_tail_timestamp", "").isdigit()
                    and isinstance(proof.get("evidence_tail_hash"), str)
                    and bool(proof.get("evidence_tail_hash"))
                    and isinstance(evidence_tail_book, dict)
                    and evidence_tail_book.get("asset_id")
                    == candidate.get("asset_id")
                    and evidence_tail_book.get("market")
                    == candidate.get("condition_id")
                    and evidence_tail_book.get("timestamp")
                    == proof.get("evidence_tail_timestamp")
                    and evidence_tail_book.get("hash")
                    == proof.get("evidence_tail_hash")
                    and computed_evidence_tail_hash
                    == proof.get("evidence_tail_hash")
                    and expected_reconciled_reason is not None
                    and reason_codes == expected_reconciled_reason
                    and proof.get("root_causal_seq")
                    <= proof.get("candidate_causal_seq")
                    < proof.get("convergence_causal_seq")
                    <= proof.get("evidence_tail_causal_seq")
                    and proof.get("root_raw_record_id")
                    <= proof.get("max_raw_record_id")
                    and proof.get("root_raw_record_id")
                    <= proof.get("evidence_tail_raw_record_id")
                    <= proof.get("max_raw_record_id")
                    and proof.get("evidence_view_version")
                    > proof.get("convergence_view_version")
                    and reference_evidence_manifest_valid(
                        candidate, proof, decided_at_ms
                    )
                )
                reconciliation_valid = reconciliation_valid and proof_valid
            if not reconciliation_valid:
                reference_malformed_record_count += 1
                continue
            reference_reconciliation_ids.add(reconciliation_id)
            if status != "PENDING":
                reference_terminal_statuses[candidate_id] = status
                if status == "RECONCILED":
                    reference_terminal_classifications[candidate_id] = (
                        classification_kind
                    )
            last_reference_data_index = index
        elif record_type == "reference_fork_summary":
            generated_at_ms = record.get("generated_at_ms")
            summary_valid = (
                schema_valid
                and type(generated_at_ms) is int
                and start_ms is not None
                and generated_at_ms >= start_ms
                and type(record.get("started_at_ms")) is int
                and type(record.get("raw_summary_generated_at_ms")) is int
                and record.get("report_kind") in {"PERIODIC", "FINAL"}
                and isinstance(record.get("counts"), dict)
                and isinstance(record.get("acceptance_v2"), dict)
            )
            if not summary_valid:
                reference_malformed_record_count += 1
                continue
            latest_reference_summary = record
            latest_reference_summary_index = index
    reference_snapshot_stable = True
except (OSError, UnicodeError):
    reference_read_failed = True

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
    f"reference-fork records: {reference_record_count}  "
    f"bytes={reference_snapshot_size_bytes}  "
    f"stable_boundary={reference_snapshot_stable}"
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
if reference_read_failed:
    reasons.append("reference_fork_jsonl_read_failed")
if not reference_snapshot_stable:
    reasons.append("reference_fork_jsonl_snapshot_unstable")
if reference_malformed_record_count > 0:
    reasons.append("reference_fork_jsonl_malformed_or_unknown_record")
if len(reference_run_ids) != 1 or reference_run_ids != {expected_run_id}:
    reasons.append("reference_fork_run_binding_invalid")
if window_validation_count == 0:
    reasons.append("window_has_no_validations")
if len(window_run_ids) != 1:
    reasons.append("window_does_not_have_exactly_one_validator_run")

marketdata_proof = None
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
        and valid_validation_count > 0
        and max_validation_round == coverage_round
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
        and valid_validation_count == window_validation_count
        and sequence_contiguous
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
    raw_drift_count = soak.get("non_resync_true_drift_count")
    raw_soak_assessment_consistent = (
        type(raw_drift_count) is int
        and raw_drift_count >= 0
        and raw_drift_count == verdict_counts["DRIFT"]
        and soak.get("drift_free") is (raw_drift_count == 0)
        and soak.get("pass") is ((raw_drift_count == 0) and coverage_ok)
    )
    reference_counts = {
        "candidates": len(reference_candidates),
        "reconciled": sum(
            status == "RECONCILED"
            for status in reference_terminal_statuses.values()
        ),
        "reconciled_upstream_reference_fork": sum(
            classification == "UPSTREAM_REFERENCE_FORK"
            for classification in reference_terminal_classifications.values()
        ),
        "reconciled_expired_authorized_prefix": sum(
            classification == "EXPIRED_AUTHORIZED_PREFIX"
            for classification in reference_terminal_classifications.values()
        ),
        "invalid": sum(
            status == "INVALID"
            for status in reference_terminal_statuses.values()
        ),
        "unresolved": sum(
            status == "UNRESOLVED"
            for status in reference_terminal_statuses.values()
        ),
    }
    reference_counts["pending"] = (
        reference_counts["candidates"]
        - reference_counts["reconciled"]
        - reference_counts["invalid"]
        - reference_counts["unresolved"]
    )
    reference_summary_covers_tail = (
        latest_reference_summary_index is not None
        and (
            last_reference_data_index is None
            or latest_reference_summary_index > last_reference_data_index
        )
    )
    acceptance_v2_valid = False
    acceptance_v2_pass = False
    acceptance_v2 = {}
    if latest_reference_summary is not None:
        reference_generated_at_ms = latest_reference_summary.get("generated_at_ms")
        reference_summary_age_ms = (
            now_ms - reference_generated_at_ms
            if type(reference_generated_at_ms) is int
            else None
        )
        reference_summary_fresh = (
            reference_summary_age_ms is not None
            and 0 <= reference_summary_age_ms <= 120_000
        )
        serialized_counts = latest_reference_summary.get("counts")
        acceptance_v2 = latest_reference_summary.get("acceptance_v2")
        expected_effective_drift = max(
            raw_drift_count - reference_counts["reconciled"], 0
        ) if type(raw_drift_count) is int else None
        expected_v2_pass = (
            expected_effective_drift == 0
            and reference_counts["pending"] == 0
            and reference_counts["invalid"] == 0
            and reference_counts["unresolved"] == 0
            and coverage_ok
        )
        reference_summary_bound = (
            latest_reference_summary.get("run_id") == expected_run_id
            and latest_reference_summary.get("run_id") == summary_run_id
            and latest_reference_summary.get("started_at_ms")
            == summary_started_at_ms
            and latest_reference_summary.get("raw_summary_generated_at_ms")
            == generated_at_ms
            and type(reference_generated_at_ms) is int
            and type(generated_at_ms) is int
            and reference_generated_at_ms >= generated_at_ms
            and latest_reference_summary.get("report_kind")
            == latest_summary.get("report_kind")
        )
        reference_counts_reconciled = (
            isinstance(serialized_counts, dict)
            and all(
                type(serialized_counts.get(key)) is int
                and serialized_counts.get(key) == value
                for key, value in reference_counts.items()
            )
        )
        acceptance_v2_valid = (
            isinstance(acceptance_v2, dict)
            and all(
                type(acceptance_v2.get(field)) is int
                for field in (
                    "raw_non_resync_true_drift_count",
                    "reconciled_reference_fork_count",
                    "reconciled_upstream_reference_fork_count",
                    "reconciled_expired_authorized_prefix_count",
                    "effective_non_resync_true_drift_count",
                    "pending_reference_fork_count",
                    "invalid_reference_fork_count",
                    "unresolved_reference_fork_count",
                )
            )
            and acceptance_v2.get("criterion")
            == "effective_non_resync_true_drift_count == 0 after independently proven upstream-reference-fork or expired-authorized-prefix reconciliation, no pending/invalid/unresolved candidate, and latest catalog round is content-resolved"
            and acceptance_v2.get("raw_non_resync_true_drift_count")
            == raw_drift_count
            and acceptance_v2.get("reconciled_reference_fork_count")
            == reference_counts["reconciled"]
            and acceptance_v2.get(
                "reconciled_upstream_reference_fork_count"
            )
            == reference_counts["reconciled_upstream_reference_fork"]
            and acceptance_v2.get(
                "reconciled_expired_authorized_prefix_count"
            )
            == reference_counts["reconciled_expired_authorized_prefix"]
            and reference_counts["reconciled"]
            == reference_counts["reconciled_upstream_reference_fork"]
            + reference_counts["reconciled_expired_authorized_prefix"]
            and acceptance_v2.get("effective_non_resync_true_drift_count")
            == expected_effective_drift
            and acceptance_v2.get("pending_reference_fork_count")
            == reference_counts["pending"]
            and acceptance_v2.get("invalid_reference_fork_count")
            == reference_counts["invalid"]
            and acceptance_v2.get("unresolved_reference_fork_count")
            == reference_counts["unresolved"]
            and acceptance_v2.get("raw_summary_bound") is True
            and acceptance_v2.get("pass") is expected_v2_pass
            and reference_summary_bound
            and reference_counts_reconciled
            and reference_summary_fresh
            and reference_summary_covers_tail
        )
        acceptance_v2_pass = acceptance_v2_valid and expected_v2_pass
    else:
        reference_summary_age_ms = None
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
            sequence=(sequence_contiguous and valid_validation_count == window_validation_count),
            counts=summary_counts_reconciled,
        )
    )
    print(
        "reference-fork v2: age_ms={age}  raw_drift={raw}  candidates={candidates}  "
        "reconciled={reconciled}  upstream={upstream}  expired_prefix={expired}  "
        "pending={pending}  invalid={invalid}  "
        "unresolved={unresolved}  effective_drift={effective}  "
        "acceptance.pass={acceptance_pass}".format(
            age=(
                reference_summary_age_ms
                if reference_summary_age_ms is not None
                else "NA"
            ),
            raw=raw_drift_count if type(raw_drift_count) is int else "NA",
            candidates=reference_counts["candidates"],
            reconciled=reference_counts["reconciled"],
            upstream=reference_counts["reconciled_upstream_reference_fork"],
            expired=reference_counts[
                "reconciled_expired_authorized_prefix"
            ],
            pending=reference_counts["pending"],
            invalid=reference_counts["invalid"],
            unresolved=reference_counts["unresolved"],
            effective=acceptance_v2.get(
                "effective_non_resync_true_drift_count", "NA"
            ),
            acceptance_pass=acceptance_v2.get("pass", False),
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
    if not raw_soak_assessment_consistent:
        reasons.append("raw_soak_assessment_inconsistent")
    if latest_reference_summary is None:
        reasons.append("reference_fork_summary_missing")
    elif not reference_summary_covers_tail:
        reasons.append("reference_fork_summary_does_not_cover_tail")
    if not acceptance_v2_valid:
        reasons.append("reference_fork_acceptance_v2_invalid_or_unbound")
    elif not acceptance_v2_pass:
        reasons.append("reference_fork_acceptance_v2_failed")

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
    print("RESULT: PASS-SO-FAR (reference-fork v2 accepted; raw counters retained)")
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
POSTVD=${SOAK_POST_VALIDATOR_STATUS:-${SOAK_VALIDATOR_STATUS:-$(systemctl is-active "$VALIDATOR_UNIT" 2>/dev/null || true)}}
POSTDB=${SOAK_POST_DASHBOARD_STATUS:-${SOAK_DASHBOARD_STATUS:-$(systemctl is-active pm-dashboard 2>/dev/null || true)}}
POSTVPID=${SOAK_POST_VALIDATOR_MAIN_PID:-${SOAK_VALIDATOR_MAIN_PID:-$(systemctl show -p MainPID --value "$VALIDATOR_UNIT" 2>/dev/null || true)}}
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
