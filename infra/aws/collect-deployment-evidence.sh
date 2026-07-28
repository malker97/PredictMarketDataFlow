#!/usr/bin/env bash
set -euo pipefail

comparison_passes() {
    local requested_asset_id=$1
    jq -e --arg requested_asset_id "$requested_asset_id" '
        .outcome.asset_id == $requested_asset_id and
        (.outcome.verdict != "DRIFT" and
         .outcome.verdict != "VIEW_DIRTY" and
         .outcome.verdict != "UNAVAILABLE") and
        .outcome.content_comparison != "MISMATCH" and
        (.outcome.source_errors | length) == 0 and
        .rest_book_trusted == true and
        .view_snapshot_trusted == true and
        .outcome.hashes.rest_reported_calculated_match == true and
        .outcome.view_sync_state == "Synced"
    '
}

validator_run_id_matches_process() {
    local run_id=$1
    local pid=$2
    local process_started_at_ms=$3
    local run_started_at_ms run_pid

    [[ $pid =~ ^[1-9][0-9]*$ ]] || return 1
    [[ $process_started_at_ms =~ ^[1-9][0-9]*$ ]] || return 1
    [[ $run_id =~ ^([1-9][0-9]*)-([1-9][0-9]*)$ ]] || return 1
    run_started_at_ms=${BASH_REMATCH[1]}
    run_pid=${BASH_REMATCH[2]}
    [[ $run_pid == "$pid" ]] || return 1
    ((run_started_at_ms >= process_started_at_ms)) || return 1
    ((run_started_at_ms - process_started_at_ms <= 60000)) || return 1
}

if [[ ${1:-} == --validate-comparison ]]; then
    [[ $# -eq 2 ]] || {
        echo "usage: collect-deployment-evidence.sh --validate-comparison ASSET_ID" >&2
        exit 2
    }
    comparison_passes "$2" >/dev/null
    exit
fi

if [[ ${1:-} == --validate-run-id ]]; then
    [[ $# -eq 4 ]] || {
        echo "usage: collect-deployment-evidence.sh --validate-run-id RUN_ID PID PROCESS_STARTED_AT_MS" >&2
        exit 2
    }
    validator_run_id_matches_process "$2" "$3" "$4"
    exit
fi

if [[ ${EUID} -ne 0 ]]; then
    echo "collect-deployment-evidence.sh must run as root" >&2
    exit 1
fi

name=${1:?usage: collect-deployment-evidence.sh NAME}
if [[ ! $name =~ ^[A-Za-z0-9][A-Za-z0-9._-]*$ ]]; then
    echo "evidence name may contain only letters, digits, dot, underscore, and dash" >&2
    exit 1
fi
output=/data/polymarket/deployments/$name
if [[ -e $output ]]; then
    echo "refusing to overwrite existing evidence directory: $output" >&2
    exit 1
fi

validator_unit=pm-validator@crypto-hourly.service
validator_pid_before=$(systemctl show "$validator_unit" -p MainPID --value)
validator_invocation_before=$(systemctl show "$validator_unit" -p InvocationID --value)
validator_restarts_before=$(systemctl show "$validator_unit" -p NRestarts --value)
validator_started_before=$(systemctl show "$validator_unit" -p ExecMainStartTimestamp --value)
validator_started_epoch_ms=$(date --date="$validator_started_before" +%s%3N)
[[ $validator_pid_before =~ ^[1-9][0-9]*$ ]]
[[ $validator_invocation_before =~ ^[0-9a-f]{32}$ ]]
[[ $validator_restarts_before == 0 ]]
[[ $(systemctl show "$validator_unit" -p ActiveState --value) == active ]]

install -d -o root -g root -m 0750 "$output"
cp /var/lib/pm-validator-crypto-hourly/validation.jsonl "$output/validation.jsonl"
mapfile -t validator_run_ids < <(
    jq -r --arg suffix "-$validator_pid_before" '
        select(
            (.record_type == "validation" or .record_type == "summary")
            and (.run_id | type == "string")
            and (.run_id | endswith($suffix))
        )
        | .run_id
    ' "$output/validation.jsonl" | sort -u
)
[[ ${#validator_run_ids[@]} -eq 1 ]] || {
    echo "expected exactly one run_id for validator PID $validator_pid_before" >&2
    exit 1
}
validator_run_id=${validator_run_ids[0]}
validator_run_id_matches_process \
    "$validator_run_id" "$validator_pid_before" "$validator_started_epoch_ms"
printf '%s\n' "$validator_run_id" >"$output/validator-run-id.txt"
/usr/local/libexec/pm-audit-validator-rounds \
    "$output/validation.jsonl" --run-id "$validator_run_id" \
    >"$output/validator-run-audit.json"

curl -fsS http://127.0.0.1:8765/api/v1/health >"$output/dashboard-health.json"
jq -e '
    .source == "crypto-hourly" and
    .asset_count > 0 and
    .components.discovery.state == "healthy" and
    .components.market_ws.connected == "true" and
    .components.market_ws.subscribed == "true" and
    .components.market_ws.stable == "true" and
    .components.orderbook_validation.state == "healthy" and
    .components.orderbook_validation.dirty == "0" and
    .components.orderbook_validation.pending == "0" and
    .components.orderbook_validation.resyncing == "0" and
    .components.orderbook_validation.synced == (.asset_count | tostring)
' "$output/dashboard-health.json" >/dev/null

curl -fsS http://127.0.0.1:8765/api/v1/catalog >"$output/catalog.json"
jq -e '
    .schema_version == 2 and .source == "crypto-hourly" and
    ([.markets[].outcomes[].asset_id] as $assets |
        ($assets | length) > 0 and
        ($assets | length) == ($assets | unique | length))
' "$output/catalog.json" >/dev/null

comparison_count=0
bad_comparison_count=0
: >"$output/comparisons.jsonl"
while IFS= read -r asset_id; do
    response=$(curl -fsS --max-time 20 \
        "http://127.0.0.1:8765/api/v1/assets/${asset_id}/comparison")
    jq -c --arg requested_asset_id "$asset_id" '{
        requested_asset_id: $requested_asset_id,
        returned_asset_id: .outcome.asset_id,
        checked_at_ms: .outcome.checked_at_ms,
        verdict: .outcome.verdict,
        content_comparison: .outcome.content_comparison,
        source_errors: .outcome.source_errors,
        rest_book_trusted,
        view_snapshot_trusted,
        rest_reported_calculated_match: .outcome.hashes.rest_reported_calculated_match,
        view_sync_state: .outcome.view_sync_state
    }' <<<"$response" >>"$output/comparisons.jsonl"
    comparison_count=$((comparison_count + 1))
    if ! comparison_passes "$asset_id" <<<"$response" >/dev/null; then
        bad_comparison_count=$((bad_comparison_count + 1))
    fi
done < <(jq -r '.markets[].outcomes[].asset_id' "$output/catalog.json")
jq -n \
    --argjson total "$comparison_count" \
    --argjson bad "$bad_comparison_count" \
    '{total: $total, bad: $bad, result: (if $bad == 0 then "PASS" else "FAIL" end)}' \
    >"$output/comparison-audit.json"
[[ $comparison_count -gt 0 && $bad_comparison_count -eq 0 ]]

systemctl show \
    pm-marketdata@crypto-hourly.service \
    pm-validator@crypto-hourly.service \
    pm-dashboard.service \
    -p Id -p ActiveState -p SubState -p MainPID -p InvocationID -p NRestarts \
    -p MemoryCurrent -p MemoryPeak -p CPUUsageNSec -p TasksCurrent \
    >"$output/services.txt"
chronyc tracking >"$output/chrony-tracking.txt"
chronyc sources -v >"$output/chrony-sources.txt"
findmnt -T /data >"$output/data-mount.txt"
findmnt -T /var/lib/pm-reference-evidence >"$output/evidence-mount.txt"
findmnt --verify --verbose >"$output/fstab-verify.txt"
lsblk -o NAME,SERIAL,SIZE,TYPE,FSTYPE,LABEL,UUID,MOUNTPOINTS >"$output/block-devices.txt"
df -B1 / /data >"$output/disk-usage.txt"
redis-cli CONFIG GET bind protected-mode port appendonly >"$output/redis-config.txt"
redis-cli INFO memory stats commandstats >"$output/redis-info.txt"
ss -lntp >"$output/listening-sockets.txt"

marketdata_pid=$(systemctl show pm-marketdata@crypto-hourly.service -p MainPID --value)
validator_pid=$validator_pid_before
dashboard_pid=$(systemctl show pm-dashboard.service -p MainPID --value)
sha256sum \
    /usr/local/bin/pm-marketdata "/proc/${marketdata_pid}/exe" \
    /usr/local/bin/pm-validator "/proc/${validator_pid}/exe" \
    /usr/local/bin/pm-dashboard "/proc/${dashboard_pid}/exe" \
    /opt/polymarket/current/MANIFEST.sha256 \
    /etc/pm-marketdata/crypto-hourly.env \
    /etc/pm-validator/crypto-hourly.env \
    /etc/pm-dashboard/dashboard.env \
    >"$output/installed-hashes.txt"

journalctl \
    -u pm-marketdata@crypto-hourly.service \
    -u pm-validator@crypto-hourly.service \
    -u pm-dashboard.service \
    --since "20 minutes ago" --no-pager \
    | grep -E 'ERROR|WARN|HTTP 429|transport failure|CONTENT_MISMATCH|DRIFT' \
    >"$output/log-alerts.txt" || true
journalctl -u pm-marketdata@crypto-hourly.service --no-pager \
    | grep 'event_type="metrics_summary"' \
    | tail -n 1 >"$output/latest-metrics-summary.log"

[[ $(systemctl show "$validator_unit" -p MainPID --value) == "$validator_pid_before" ]]
[[ $(systemctl show "$validator_unit" -p InvocationID --value) == "$validator_invocation_before" ]]
[[ $(systemctl show "$validator_unit" -p NRestarts --value) == "$validator_restarts_before" ]]
[[ $(systemctl show "$validator_unit" -p ExecMainStartTimestamp --value) == "$validator_started_before" ]]
[[ $(systemctl show "$validator_unit" -p ActiveState --value) == active ]]

(
    cd "$output"
    find . -type f ! -name MANIFEST.sha256 -print0 \
        | sort -z \
        | xargs -0 sha256sum >MANIFEST.sha256
    sha256sum -c MANIFEST.sha256
)
chmod 0440 "$output"/*
chmod 0550 "$output"
