#!/usr/bin/env bash
set -euo pipefail

comparison_passes() {
    local requested_asset_id=$1
    jq -e --arg requested_asset_id "$requested_asset_id" '
        .outcome.asset_id == $requested_asset_id and
        (.outcome.verdict == "EXACT" or
         .outcome.verdict == "REFERENCE_STALE" or
         .outcome.verdict == "VIEW_STALE" or
         .outcome.verdict == "RACE_INCONCLUSIVE") and
        (.outcome.content_comparison == "EXACT" or
         .outcome.content_comparison == "REFERENCE_STALE" or
         .outcome.content_comparison == "NOT_COMPARABLE") and
        (.outcome.source_errors | type == "array" and length == 0) and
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

apply_profile() {
    case $1 in
        aws)
            profile=aws
            validator_unit=pm-validator@crypto-hourly.service
            validation_file=/var/lib/pm-validator-crypto-hourly/validation.jsonl
            dashboard_origin=http://127.0.0.1:8765
            ;;
        vm)
            profile=vm
            validator_unit=pm-soak-validator.service
            validation_file=/home/zhengmao/soak/validation.jsonl
            dashboard_origin=http://192.168.50.110:8080
            ;;
        *)
            echo "unsupported evidence profile: $1" >&2
            echo "allowed evidence profiles: aws, vm" >&2
            return 2
            ;;
    esac
}

show_profile() {
    printf 'profile=%s\n' "$profile"
    printf 'validator_unit=%s\n' "$validator_unit"
    printf 'validation_file=%s\n' "$validation_file"
    printf 'dashboard_origin=%s\n' "$dashboard_origin"
}

vm_proof_matches() {
    local expected_run_id=$1
    local expected_start=$2

    jq -e --arg expected_run_id "$expected_run_id" --arg expected_start "$expected_start" '
        .schema_version == 1 and
        .unit == "pm-marketdata@crypto-hourly.service" and
        .soak_start == $expected_start and
        .validator_run_id == $expected_run_id and
        (.release | type == "string") and
        (.release | test("^/home/zhengmao/releases/polymarket-[A-Za-z0-9._-]+$")) and
        .release_manifest_path == (.release + "/MANIFEST.txt") and
        .release_binary_path == (.release + "/bin/pm-marketdata") and
        (.release_manifest_sha256 | test("^[0-9a-f]{64}$")) and
        (.release_binary_sha256 | test("^[0-9a-f]{64}$")) and
        (.binary_sha256 | test("^[0-9a-f]{64}$"))
    ' >/dev/null
}

vm_proof_matches_runtime() {
    local expected_pid=$1
    local expected_invocation_id=$2
    local expected_restarts=$3
    local expected_started_at=$4
    local expected_started_monotonic=$5
    local expected_binary_sha=$6
    local expected_manifest_sha=$7

    [[ $expected_pid =~ ^[1-9][0-9]*$ ]] || return 1
    [[ $expected_invocation_id =~ ^[0-9a-f]{32}$ ]] || return 1
    [[ $expected_restarts =~ ^[0-9]+$ ]] || return 1
    [[ $expected_started_monotonic =~ ^[1-9][0-9]*$ ]] || return 1
    [[ $expected_binary_sha =~ ^[0-9a-f]{64}$ ]] || return 1
    [[ $expected_manifest_sha =~ ^[0-9a-f]{64}$ ]] || return 1
    jq -e \
        --argjson main_pid "$expected_pid" \
        --arg invocation_id "$expected_invocation_id" \
        --argjson n_restarts "$expected_restarts" \
        --arg active_enter_timestamp "$expected_started_at" \
        --argjson active_enter_monotonic "$expected_started_monotonic" \
        --arg binary_sha256 "$expected_binary_sha" \
        --arg release_manifest_sha256 "$expected_manifest_sha" '
        .main_pid == $main_pid and
        .invocation_id == $invocation_id and
        .n_restarts == $n_restarts and
        .active_enter_timestamp == $active_enter_timestamp and
        .active_enter_monotonic == $active_enter_monotonic and
        .binary_sha256 == $binary_sha256 and
        .release_binary_sha256 == $binary_sha256 and
        .release_manifest_sha256 == $release_manifest_sha256
    ' >/dev/null
}

capture_clock_status() {
    local destination=$1
    if command -v chronyc >/dev/null 2>&1; then
        printf 'chrony\n' >"$destination/clock-source.txt"
        chronyc tracking >"$destination/chrony-tracking.txt" || return
        chronyc sources -v >"$destination/chrony-sources.txt"
    else
        printf 'systemd-timedated\n' >"$destination/clock-source.txt"
        timedatectl status >"$destination/timedatectl-status.txt"
    fi
}

# Keep the evidence helpers sourceable, as with the sibling maintenance-status script.
if [[ ${BASH_SOURCE[0]} != "$0" ]]; then
    return
fi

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

if [[ ${1:-} == --validate-vm-proof ]]; then
    [[ $# -eq 3 ]] || {
        echo "usage: collect-deployment-evidence.sh --validate-vm-proof RUN_ID START" >&2
        exit 2
    }
    vm_proof_matches "$2" "$3"
    exit
fi

if [[ ${1:-} == --validate-vm-runtime ]]; then
    [[ $# -eq 8 ]] || {
        echo "usage: collect-deployment-evidence.sh --validate-vm-runtime PID INVOCATION RESTARTS STARTED_AT STARTED_MONOTONIC BINARY_SHA MANIFEST_SHA" >&2
        exit 2
    }
    vm_proof_matches_runtime "$2" "$3" "$4" "$5" "$6" "$7" "$8"
    exit
fi

if [[ ${1:-} == --show-profile ]]; then
    [[ $# -eq 2 ]] || {
        echo "usage: collect-deployment-evidence.sh --show-profile aws|vm" >&2
        exit 2
    }
    apply_profile "$2"
    show_profile
    exit
fi

if [[ ${EUID} -ne 0 ]]; then
    echo "collect-deployment-evidence.sh must run as root" >&2
    exit 1
fi

profile=aws
if [[ ${1:-} == --profile ]]; then
    [[ $# -eq 3 ]] || {
        echo "usage: collect-deployment-evidence.sh [--profile aws|vm] NAME" >&2
        exit 2
    }
    profile=$2
    shift 2
fi
[[ $# -eq 1 ]] || {
    echo "usage: collect-deployment-evidence.sh [--profile aws|vm] NAME" >&2
    exit 2
}
apply_profile "$profile"
MARKETDATA_UNIT=pm-marketdata@crypto-hourly.service
name=$1
if [[ ! $name =~ ^[A-Za-z0-9][A-Za-z0-9._-]*$ ]]; then
    echo "evidence name may contain only letters, digits, dot, underscore, and dash" >&2
    exit 1
fi
output=/data/polymarket/deployments/$name
if [[ -e $output ]]; then
    echo "refusing to overwrite existing evidence directory: $output" >&2
    exit 1
fi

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
cp "$validation_file" "$output/validation.jsonl"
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

marketdata_pid_before=
marketdata_invocation_before=
marketdata_restarts_before=
marketdata_started_before=
marketdata_started_monotonic_before=
vm_run_file=
vm_proof_file=
vm_breach_file=
vm_release=
vm_release_manifest=
vm_release_marketdata_binary=
vm_release_validator_binary=
vm_start_sha_before=
vm_run_sha_before=
vm_proof_sha_before=
if [[ $profile == vm ]]; then
    vm_soak_root=/home/zhengmao/soak
    vm_start_file=$vm_soak_root/SOAK-START.txt
    vm_run_file=$vm_soak_root/SOAK-RUN-ID.txt
    vm_proof_file=$vm_soak_root/SOAK-MARKETDATA-PROOF.json
    vm_breach_file=$vm_soak_root/SOAK-CONTINUITY-BREACH.json

    for required_sidecar in "$vm_start_file" "$vm_run_file" "$vm_proof_file"; do
        [[ -f $required_sidecar && ! -L $required_sidecar ]]
    done

    mapfile -t vm_start_lines <"$vm_start_file"
    mapfile -t vm_run_lines <"$vm_run_file"
    [[ ${#vm_start_lines[@]} -eq 1 && -n ${vm_start_lines[0]} ]]
    [[ ${#vm_run_lines[@]} -eq 1 && ${vm_run_lines[0]} == "$validator_run_id" ]]
    [[ ! -e $vm_breach_file ]]

    cp "$vm_start_file" "$output/SOAK-START.txt"
    cp "$vm_run_file" "$output/SOAK-RUN-ID.txt"
    cp "$vm_proof_file" "$output/SOAK-MARKETDATA-PROOF.json"
    vm_proof_matches "$validator_run_id" "${vm_start_lines[0]}" \
        <"$output/SOAK-MARKETDATA-PROOF.json"

    vm_release=$(jq -er '.release' "$output/SOAK-MARKETDATA-PROOF.json")
    vm_release_real=$(realpath -e -- "$vm_release")
    [[ $vm_release == "$vm_release_real" ]]
    case $vm_release in
        /home/zhengmao/releases/polymarket-*) ;;
        *)
            echo "VM proof release is outside the trusted release root: $vm_release" >&2
            exit 1
            ;;
    esac
    vm_release_manifest=$vm_release/MANIFEST.txt
    vm_release_marketdata_binary=$vm_release/bin/pm-marketdata
    vm_release_validator_binary=$vm_release/bin/pm-validator
    for required_release_file in \
        "$vm_release_manifest" \
        "$vm_release_marketdata_binary" \
        "$vm_release_validator_binary"; do
        [[ -f $required_release_file && ! -L $required_release_file ]]
    done

    marketdata_pid_before=$(systemctl show "$MARKETDATA_UNIT" -p MainPID --value)
    marketdata_invocation_before=$(systemctl show "$MARKETDATA_UNIT" -p InvocationID --value)
    marketdata_restarts_before=$(systemctl show "$MARKETDATA_UNIT" -p NRestarts --value)
    marketdata_started_before=$(systemctl show "$MARKETDATA_UNIT" -p ActiveEnterTimestamp --value)
    marketdata_started_monotonic_before=$(
        systemctl show "$MARKETDATA_UNIT" -p ActiveEnterTimestampMonotonic --value
    )
    [[ $marketdata_pid_before =~ ^[1-9][0-9]*$ ]]
    [[ $marketdata_invocation_before =~ ^[0-9a-f]{32}$ ]]
    [[ $marketdata_restarts_before =~ ^[0-9]+$ ]]
    [[ $marketdata_started_monotonic_before =~ ^[1-9][0-9]*$ ]]
    [[ $(systemctl show "$MARKETDATA_UNIT" -p ActiveState --value) == active ]]

    live_marketdata_sha=$(sha256sum /usr/local/bin/pm-marketdata | awk '{print $1}')
    proc_marketdata_sha=$(sha256sum "/proc/${marketdata_pid_before}/exe" | awk '{print $1}')
    release_marketdata_sha=$(sha256sum "$vm_release_marketdata_binary" | awk '{print $1}')
    release_manifest_sha=$(sha256sum "$vm_release_manifest" | awk '{print $1}')
    [[ $live_marketdata_sha == "$proc_marketdata_sha" ]]
    [[ $live_marketdata_sha == "$release_marketdata_sha" ]]
    vm_proof_matches_runtime \
        "$marketdata_pid_before" \
        "$marketdata_invocation_before" \
        "$marketdata_restarts_before" \
        "$marketdata_started_before" \
        "$marketdata_started_monotonic_before" \
        "$live_marketdata_sha" \
        "$release_manifest_sha" \
        <"$output/SOAK-MARKETDATA-PROOF.json"

    live_validator_sha=$(sha256sum /usr/local/bin/pm-validator | awk '{print $1}')
    proc_validator_sha=$(sha256sum "/proc/${validator_pid_before}/exe" | awk '{print $1}')
    release_validator_sha=$(sha256sum "$vm_release_validator_binary" | awk '{print $1}')
    [[ $live_validator_sha == "$proc_validator_sha" ]]
    [[ $live_validator_sha == "$release_validator_sha" ]]
    vm_start_sha_before=$(sha256sum "$vm_start_file" | awk '{print $1}')
    vm_run_sha_before=$(sha256sum "$vm_run_file" | awk '{print $1}')
    vm_proof_sha_before=$(sha256sum "$vm_proof_file" | awk '{print $1}')
    [[ $vm_start_sha_before == "$(sha256sum "$output/SOAK-START.txt" | awk '{print $1}')" ]]
    [[ $vm_run_sha_before == "$(sha256sum "$output/SOAK-RUN-ID.txt" | awk '{print $1}')" ]]
    [[ $vm_proof_sha_before == "$(sha256sum "$output/SOAK-MARKETDATA-PROOF.json" | awk '{print $1}')" ]]

    for optional_sidecar in \
        SOAK-EARLIEST-COMPLETION.txt \
        SOAK-METRICS-BASELINE.json \
        SOAK-VERDICT.txt; do
        if [[ -f $vm_soak_root/$optional_sidecar ]]; then
            cp "$vm_soak_root/$optional_sidecar" "$output/$optional_sidecar"
        fi
    done
fi

curl -fsS "$dashboard_origin/api/v1/health" >"$output/dashboard-health.json"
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

curl -fsS "$dashboard_origin/api/v1/catalog" >"$output/catalog.json"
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
        "$dashboard_origin/api/v1/assets/${asset_id}/comparison")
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
    "$MARKETDATA_UNIT" \
    "$validator_unit" \
    pm-dashboard.service \
    -p Id -p ActiveState -p SubState -p MainPID -p InvocationID -p NRestarts \
    -p MemoryCurrent -p MemoryPeak -p CPUUsageNSec -p TasksCurrent \
    >"$output/services.txt"
capture_clock_status "$output"
sha256sum "$0" >"$output/collector-script-sha256.txt"
findmnt -T /data >"$output/data-mount.txt"
findmnt -T /var/lib/pm-reference-evidence >"$output/evidence-mount.txt"
findmnt --verify --verbose >"$output/fstab-verify.txt"
lsblk -o NAME,SERIAL,SIZE,TYPE,FSTYPE,LABEL,UUID,MOUNTPOINTS >"$output/block-devices.txt"
df -B1 / /data >"$output/disk-usage.txt"
redis-cli CONFIG GET bind protected-mode port appendonly >"$output/redis-config.txt"
redis-cli INFO memory stats commandstats >"$output/redis-info.txt"
ss -lntp >"$output/listening-sockets.txt"

marketdata_pid=$(systemctl show "$MARKETDATA_UNIT" -p MainPID --value)
validator_pid=$validator_pid_before
dashboard_pid=$(systemctl show pm-dashboard.service -p MainPID --value)
if [[ $profile == aws ]]; then
    sha256sum \
        /usr/local/bin/pm-marketdata "/proc/${marketdata_pid}/exe" \
        /usr/local/bin/pm-validator "/proc/${validator_pid}/exe" \
        /usr/local/bin/pm-dashboard "/proc/${dashboard_pid}/exe" \
        /opt/polymarket/current/MANIFEST.sha256 \
        /etc/pm-marketdata/crypto-hourly.env \
        /etc/pm-validator/crypto-hourly.env \
        /etc/pm-dashboard/dashboard.env \
        >"$output/installed-hashes.txt"
else
    sha256sum \
        /usr/local/bin/pm-marketdata "/proc/${marketdata_pid}/exe" \
        "$vm_release_marketdata_binary" \
        /usr/local/bin/pm-validator "/proc/${validator_pid}/exe" \
        "$vm_release_validator_binary" \
        /usr/local/bin/pm-dashboard "/proc/${dashboard_pid}/exe" \
        "$vm_release_manifest" \
        /etc/pm-marketdata/crypto-hourly.env \
        /etc/pm-validator/crypto-hourly.env \
        /etc/pm-dashboard/dashboard.env \
        >"$output/installed-hashes.txt"
fi

journalctl \
    -u "$MARKETDATA_UNIT" \
    -u "$validator_unit" \
    -u pm-dashboard.service \
    --since "20 minutes ago" --no-pager \
    | grep -E 'ERROR|WARN|HTTP 429|transport failure|CONTENT_MISMATCH|DRIFT' \
    >"$output/log-alerts.txt" || true
journalctl -u "$MARKETDATA_UNIT" --no-pager \
    | grep 'event_type="metrics_summary"' \
    | tail -n 1 >"$output/latest-metrics-summary.log"

[[ $(systemctl show "$validator_unit" -p MainPID --value) == "$validator_pid_before" ]]
[[ $(systemctl show "$validator_unit" -p InvocationID --value) == "$validator_invocation_before" ]]
[[ $(systemctl show "$validator_unit" -p NRestarts --value) == "$validator_restarts_before" ]]
[[ $(systemctl show "$validator_unit" -p ExecMainStartTimestamp --value) == "$validator_started_before" ]]
[[ $(systemctl show "$validator_unit" -p ActiveState --value) == active ]]
if [[ $profile == vm ]]; then
    [[ $(systemctl show "$MARKETDATA_UNIT" -p MainPID --value) == "$marketdata_pid_before" ]]
    [[ $(systemctl show "$MARKETDATA_UNIT" -p InvocationID --value) == "$marketdata_invocation_before" ]]
    [[ $(systemctl show "$MARKETDATA_UNIT" -p NRestarts --value) == "$marketdata_restarts_before" ]]
    [[ $(systemctl show "$MARKETDATA_UNIT" -p ActiveEnterTimestamp --value) == "$marketdata_started_before" ]]
    [[ $(systemctl show "$MARKETDATA_UNIT" -p ActiveEnterTimestampMonotonic --value) == "$marketdata_started_monotonic_before" ]]
    [[ $(systemctl show "$MARKETDATA_UNIT" -p ActiveState --value) == active ]]
    [[ ! -e $vm_breach_file ]]
    [[ $vm_start_sha_before == "$(sha256sum "$vm_start_file" | awk '{print $1}')" ]]
    [[ $vm_run_sha_before == "$(sha256sum "$vm_run_file" | awk '{print $1}')" ]]
    [[ $vm_proof_sha_before == "$(sha256sum "$vm_proof_file" | awk '{print $1}')" ]]
fi

(
    cd "$output"
    find . -type f ! -name MANIFEST.sha256 -print0 \
        | sort -z \
        | xargs -0 sha256sum >MANIFEST.sha256
    sha256sum -c MANIFEST.sha256
)
chmod 0440 "$output"/*
chmod 0550 "$output"
