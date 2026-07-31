#!/usr/bin/env bash
set -euo pipefail

PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin
export PATH

PROFILE=aws
VALIDATOR_SERVICE=pm-validator@crypto-hourly.service
DASHBOARD_SERVICE=pm-dashboard.service
MARKETDATA_SERVICE=pm-marketdata@crypto-hourly.service
REDIS_SERVICE=redis-server.service
COLLECTOR=/usr/local/libexec/pm-collect-deployment-evidence
STATUS_REPORTER=/usr/local/libexec/pm-maintenance-status
HEALTH_URL=http://127.0.0.1:8765/api/v1/health
HEALTH_ATTEMPTS=60
HEALTH_SLEEP_SECONDS=2

systemctl_cmd() {
    systemctl "$@"
}

findmnt_cmd() {
    findmnt "$@"
}

collector_cmd() {
    "$COLLECTOR" --profile "$PROFILE" "$@"
}

status_cmd() {
    "$STATUS_REPORTER"
}

curl_cmd() {
    curl "$@"
}

sleep_cmd() {
    sleep "$@"
}

usage() {
    echo "usage: polymarket-maintenance [--profile aws|vm] [--dry-run|--execute]" >&2
}

apply_profile() {
    case $1 in
        aws)
            PROFILE=aws
            VALIDATOR_SERVICE=pm-validator@crypto-hourly.service
            HEALTH_URL=http://127.0.0.1:8765/api/v1/health
            ;;
        vm)
            PROFILE=vm
            VALIDATOR_SERVICE=pm-soak-validator.service
            HEALTH_URL=http://192.168.50.110:8080/api/v1/health
            ;;
        *)
            echo "unsupported maintenance profile: $1" >&2
            echo "allowed maintenance profiles: aws, vm" >&2
            return 2
            ;;
    esac
}

require_root() {
    if [[ $EUID -ne 0 ]]; then
        echo "--execute must run as root" >&2
        return 1
    fi
}

acquire_lock() {
    exec 9>/run/lock/polymarket-maintenance.lock
    if ! flock -n 9; then
        echo "another Polymarket maintenance operation holds the lock" >&2
        return 1
    fi
}

show_reboot_status() {
    if [[ -f /run/reboot-required ]]; then
        echo "pending_reboot=true"
        if [[ -f /run/reboot-required.pkgs ]]; then
            sed 's/^/pending_reboot_package=/' /run/reboot-required.pkgs
        fi
    else
        echo "pending_reboot=false"
    fi
}

show_runtime() {
    systemctl_cmd show \
        "$MARKETDATA_SERVICE" \
        "$VALIDATOR_SERVICE" \
        "$DASHBOARD_SERVICE" \
        "$REDIS_SERVICE" \
        -p Id -p ActiveState -p SubState -p MainPID -p InvocationID -p NRestarts \
        --no-pager
    findmnt_cmd -T /data
    findmnt_cmd -T /var/lib/pm-reference-evidence
    show_reboot_status
}

print_plan() {
    local execute_args=--execute
    if [[ $PROFILE == vm ]]; then
        execute_args="--profile vm --execute"
    fi

    cat <<EOF
dry_run=true
No service, package, or reboot action was executed.

Execution requires: sudo /usr/local/sbin/polymarket-maintenance $execute_args
Precondition: all four protected services active, both data mounts present, and the deployment
evidence collector passes. Evidence is sealed before the first stop.

Stop order:
  1. $VALIDATOR_SERVICE
  2. $DASHBOARD_SERVICE
  3. $MARKETDATA_SERVICE
  4. $REDIS_SERVICE

Start order:
  1. $REDIS_SERVICE
  2. $MARKETDATA_SERVICE
  3. $DASHBOARD_SERVICE
  4. wait for healthy/stable/all-Synced dashboard health
  5. $VALIDATOR_SERVICE

This workflow never invokes apt, unattended-upgrade, shutdown, or reboot. A pending OS reboot is
reported separately and remains an explicit operator decision.
EOF
}

assert_active() {
    local service
    for service in "$MARKETDATA_SERVICE" "$VALIDATOR_SERVICE" "$DASHBOARD_SERVICE" "$REDIS_SERVICE"; do
        if ! systemctl_cmd is-active --quiet "$service"; then
            echo "required service is not active: $service" >&2
            return 1
        fi
    done
}

assert_mounts() {
    findmnt_cmd -rn -T /data >/dev/null
    findmnt_cmd -rn -T /var/lib/pm-reference-evidence >/dev/null
}

health_is_ready() {
    curl_cmd -fsS --max-time 5 "$HEALTH_URL" | jq -e '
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
    ' >/dev/null
}

wait_for_health() {
    local attempt
    for ((attempt = 1; attempt <= HEALTH_ATTEMPTS; attempt++)); do
        if health_is_ready; then
            return 0
        fi
        sleep_cmd "$HEALTH_SLEEP_SECONDS"
    done
    echo "marketdata/dashboard did not become healthy within the bounded wait" >&2
    return 1
}

emergency_restore() {
    local service
    echo "maintenance failed; attempting deterministic service restoration" >&2
    for service in "$REDIS_SERVICE" "$MARKETDATA_SERVICE" "$DASHBOARD_SERVICE" "$VALIDATOR_SERVICE"; do
        systemctl_cmd start "$service" || true
    done
}

stop_protected_services() {
    local service
    for service in "$VALIDATOR_SERVICE" "$DASHBOARD_SERVICE" "$MARKETDATA_SERVICE" "$REDIS_SERVICE"; do
        if ! systemctl_cmd stop "$service"; then
            emergency_restore
            return 1
        fi
    done
}

start_protected_services() {
    local service
    for service in "$REDIS_SERVICE" "$MARKETDATA_SERVICE" "$DASHBOARD_SERVICE"; do
        if ! systemctl_cmd start "$service"; then
            emergency_restore
            return 1
        fi
    done
    if ! wait_for_health; then
        emergency_restore
        return 1
    fi
    if ! systemctl_cmd start "$VALIDATOR_SERVICE"; then
        emergency_restore
        return 1
    fi
}

execute_maintenance() {
    local evidence_name

    apply_profile "$PROFILE"
    require_root
    acquire_lock
    assert_active
    assert_mounts
    if [[ ! -x $COLLECTOR ]]; then
        echo "missing executable evidence collector: $COLLECTOR" >&2
        return 1
    fi
    if [[ ! -x $STATUS_REPORTER ]]; then
        echo "missing executable maintenance status reporter: $STATUS_REPORTER" >&2
        return 1
    fi

    evidence_name="maintenance-pre-$(date -u +%Y%m%dT%H%M%SZ)"
    collector_cmd "$evidence_name"
    echo "pre_maintenance_evidence=/data/polymarket/deployments/$evidence_name"

    stop_protected_services
    start_protected_services
    assert_active
    status_cmd
    show_reboot_status
    echo "maintenance_result=PASS"
}

main() {
    local mode=--dry-run
    local mode_seen=false
    local profile_seen=false

    local requested_profile=aws
    while [[ $# -gt 0 ]]; do
        case $1 in
            --profile)
                [[ $# -ge 2 && $profile_seen == false ]] || {
                    usage
                    return 2
                }
                requested_profile=$2
                profile_seen=true
                shift 2
                ;;
            --dry-run | --execute)
                [[ $mode_seen == false ]] || {
                    usage
                    return 2
                }
                mode=$1
                mode_seen=true
                shift
                ;;
            *)
                usage
                return 2
                ;;
        esac
    done
    apply_profile "$requested_profile" || return

    case $mode in
        --dry-run)
            show_runtime
            print_plan
            ;;
        --execute)
            execute_maintenance
            ;;
    esac
}

if [[ ${BASH_SOURCE[0]} == "$0" ]]; then
    main "$@"
fi
