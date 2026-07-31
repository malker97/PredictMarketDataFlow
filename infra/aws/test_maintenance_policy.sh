#!/usr/bin/env bash
set -euo pipefail

repo_root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
policy="$repo_root/infra/aws/host/polymarket-policy-rc.d"
needrestart_config="$repo_root/infra/aws/host/polymarket-needrestart.conf"
unattended_config="$repo_root/infra/aws/host/99-polymarket-unattended-upgrades"
maintenance_script="$repo_root/infra/aws/polymarket-maintenance.sh"
status_script="$repo_root/infra/aws/maintenance-status.sh"
status_unit="$repo_root/infra/systemd/pm-maintenance-status.service"
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT

fail() {
    echo "FAIL: $*" >&2
    exit 1
}

assert_policy_denies() {
    local action=$1 service=$2 rc
    set +e
    "$policy" "$service" "$action" >/dev/null 2>&1
    rc=$?
    set -e
    [[ $rc -eq 101 ]] || fail "policy allowed $action for $service (rc=$rc)"
}

for protected_service in \
    redis-server \
    redis-server.service \
    redis.service \
    pm-marketdata@crypto-hourly.service \
    pm-validator@crypto-hourly.service \
    pm-soak-validator \
    pm-soak-validator.service \
    pm-dashboard.service; do
    for protected_action in start stop force-stop restart try-restart reload force-reload; do
        assert_policy_denies "$protected_action" "$protected_service"
    done
done

"$policy" ssh.service restart
"$policy" redis-server status

grep -F 'Unattended-Upgrade::Automatic-Reboot "false";' "$unattended_config" >/dev/null
grep -F 'Unattended-Upgrade::Automatic-Reboot-WithUsers "false";' "$unattended_config" >/dev/null
if grep -Eq 'Package-Blacklist|APT::Periodic|Update-Package-Lists' "$unattended_config"; then
    fail "maintenance drop-in disables or blacklists unattended security updates"
fi

grep -Fx 'RuntimeDirectory=polymarket-maintenance' "$status_unit" >/dev/null
[[ $(grep -Ec '^RuntimeDirectoryPreserve=' "$status_unit") -eq 1 ]] \
    || fail "maintenance status runtime preservation must have one authoritative value"
grep -Fx 'RuntimeDirectoryPreserve=yes' "$status_unit" >/dev/null \
    || fail "maintenance status runtime directory is removed after the oneshot exits"

perl - "$needrestart_config" <<'PERL'
use strict;
use warnings;

my ($config) = @ARGV;
our %nrconf;
do $config or die($@ || $!);

sub denied {
    my ($unit) = @_;
    for my $pattern (keys %{ $nrconf{override_rc} }) {
        return 1 if $unit =~ $pattern && $nrconf{override_rc}{$pattern} == 0;
    }
    return 0;
}

for my $unit (
    'redis-server.service',
    'redis.service',
    'pm-marketdata@crypto-hourly.service',
    'pm-validator@crypto-hourly.service',
    'pm-soak-validator.service',
    'pm-dashboard.service',
) {
    die "needrestart does not deny $unit\n" unless denied($unit);
}
die "needrestart unexpectedly denies ssh.service\n" if denied('ssh.service');
PERL

status_root="$scratch/run/polymarket-maintenance"
reboot_required="$scratch/reboot-required"
reboot_packages="$scratch/reboot-required.pkgs"
touch "$reboot_required"
printf 'linux-image-aws\nlibc6\n' >"$reboot_packages"
(
    STATUS_DIR=$status_root
    REBOOT_REQUIRED_FILE=$reboot_required
    REBOOT_PACKAGES_FILE=$reboot_packages
    export STATUS_DIR REBOOT_REQUIRED_FILE REBOOT_PACKAGES_FILE
    # shellcheck source=maintenance-status.sh
    source "$status_script"
    write_status
) >"$scratch/status-output"
grep -F 'reboot_required=true' "$status_root/status" >/dev/null
grep -F 'reboot_required_packages=linux-image-aws libc6' "$status_root/status" >/dev/null
[[ -f $reboot_required ]] || fail "status reporting consumed the canonical reboot marker"

rm "$reboot_required" "$reboot_packages"
(
    STATUS_DIR=$status_root
    REBOOT_REQUIRED_FILE=$reboot_required
    REBOOT_PACKAGES_FILE=$reboot_packages
    export STATUS_DIR REBOOT_REQUIRED_FILE REBOOT_PACKAGES_FILE
    # shellcheck source=maintenance-status.sh
    source "$status_script"
    write_status
) >/dev/null
grep -F 'reboot_required=false' "$status_root/status" >/dev/null

touch "$scratch/collector" "$scratch/status-reporter"
chmod +x "$scratch/collector" "$scratch/status-reporter"

run_execution() {
    local profile=$1 orchestration_log=$2

    (
        # shellcheck source=polymarket-maintenance.sh
        source "$maintenance_script"
        apply_profile "$profile"
        COLLECTOR=$scratch/collector
        STATUS_REPORTER=$scratch/status-reporter

        systemctl_cmd() {
            case $1 in
                is-active)
                    return 0
                    ;;
                start | stop)
                    printf '%s %s\n' "$1" "$2" >>"$orchestration_log"
                    ;;
                show)
                    return 0
                    ;;
                *)
                    fail "unexpected systemctl action: $*"
                    ;;
            esac
        }
        findmnt_cmd() { return 0; }
        collector_cmd() { printf 'collect %s %s\n' "$PROFILE" "$1" >>"$orchestration_log"; }
        status_cmd() { printf 'status\n' >>"$orchestration_log"; }
        health_is_ready() { printf 'health\n' >>"$orchestration_log"; return 0; }
        require_root() { return 0; }
        acquire_lock() { return 0; }
        show_reboot_status() { printf 'reboot-status\n' >>"$orchestration_log"; }

        execute_maintenance
    ) >/dev/null
}

run_execution aws "$scratch/aws-orchestration.log"
run_execution vm "$scratch/vm-orchestration.log"

sed -E 's/^collect aws maintenance-pre-[0-9]{8}T[0-9]{6}Z$/collect aws maintenance-pre-TIMESTAMP/' \
    "$scratch/aws-orchestration.log" >"$scratch/aws-orchestration.normalized"
cat >"$scratch/aws-orchestration.expected" <<'EOF'
collect aws maintenance-pre-TIMESTAMP
stop pm-validator@crypto-hourly.service
stop pm-dashboard.service
stop pm-marketdata@crypto-hourly.service
stop redis-server.service
start redis-server.service
start pm-marketdata@crypto-hourly.service
start pm-dashboard.service
health
start pm-validator@crypto-hourly.service
status
reboot-status
EOF
cmp "$scratch/aws-orchestration.expected" "$scratch/aws-orchestration.normalized" \
    || fail "AWS maintenance stop/start order changed"

sed -E 's/^collect vm maintenance-pre-[0-9]{8}T[0-9]{6}Z$/collect vm maintenance-pre-TIMESTAMP/' \
    "$scratch/vm-orchestration.log" >"$scratch/vm-orchestration.normalized"
sed -e 's/collect aws /collect vm /' \
    -e 's/pm-validator@crypto-hourly\.service/pm-soak-validator.service/g' \
    "$scratch/aws-orchestration.expected" >"$scratch/vm-orchestration.expected"
cmp "$scratch/vm-orchestration.expected" "$scratch/vm-orchestration.normalized" \
    || fail "VM maintenance stop/start order changed"

(
    # shellcheck source=polymarket-maintenance.sh
    source "$maintenance_script"
    systemctl_cmd() {
        printf '%s\n' "$*" >>"$scratch/dry-run-systemctl.log"
        return 0
    }
    findmnt_cmd() { return 0; }
    main
) >"$scratch/aws-dry-run-plan"
if grep -Eq '(^| )(start|stop|restart|reboot|poweroff)( |$)' "$scratch/dry-run-systemctl.log"; then
    fail "dry-run attempted a mutating systemctl action"
fi
grep -F 'sudo /usr/local/sbin/polymarket-maintenance --execute' \
    "$scratch/aws-dry-run-plan" >/dev/null
if grep -F -- '--profile aws' "$scratch/aws-dry-run-plan" >/dev/null; then
    fail "AWS default dry-run output lost its existing CLI compatibility"
fi

(
    # shellcheck source=polymarket-maintenance.sh
    source "$maintenance_script"
    systemctl_cmd() { return 0; }
    findmnt_cmd() { return 0; }
    main --profile vm --dry-run
) >"$scratch/vm-dry-run-plan"
grep -F 'sudo /usr/local/sbin/polymarket-maintenance --profile vm --execute' \
    "$scratch/vm-dry-run-plan" >/dev/null
grep -F '1. pm-soak-validator.service' "$scratch/vm-dry-run-plan" >/dev/null

set +e
"$maintenance_script" --profile arbitrary --dry-run \
    >"$scratch/invalid-profile.out" 2>&1
invalid_profile_rc=$?
set -e
[[ $invalid_profile_rc -eq 2 ]] || fail "invalid maintenance profile was not rejected"
grep -F 'unsupported maintenance profile: arbitrary' "$scratch/invalid-profile.out" >/dev/null

set +e
"$maintenance_script" --profile aws --profile vm --dry-run \
    >"$scratch/duplicate-profile.out" 2>&1
duplicate_profile_rc=$?
set -e
[[ $duplicate_profile_rc -eq 2 ]] || fail "duplicate maintenance profile was not rejected"

(
    # shellcheck source=polymarket-maintenance.sh
    source "$maintenance_script"
    apply_profile vm
    printf '%s\n%s\n%s\n' "$PROFILE" "$VALIDATOR_SERVICE" "$HEALTH_URL"
) >"$scratch/vm-profile"
cat >"$scratch/vm-profile.expected" <<'EOF'
vm
pm-soak-validator.service
http://192.168.50.110:8080/api/v1/health
EOF
cmp "$scratch/vm-profile.expected" "$scratch/vm-profile" \
    || fail "VM maintenance profile does not bind exact unit and health endpoint"

cat >"$scratch/capture-collector" <<EOF
#!/bin/sh
printf '%s\n' "\$*" >>"$scratch/collector-args"
EOF
chmod +x "$scratch/capture-collector"
(
    # shellcheck source=polymarket-maintenance.sh
    source "$maintenance_script"
    apply_profile aws
    COLLECTOR=$scratch/capture-collector
    collector_cmd aws-fixture
)
(
    # shellcheck source=polymarket-maintenance.sh
    source "$maintenance_script"
    apply_profile vm
    COLLECTOR=$scratch/capture-collector
    collector_cmd vm-fixture
)
cat >"$scratch/collector-args.expected" <<'EOF'
--profile aws aws-fixture
--profile vm vm-fixture
EOF
cmp "$scratch/collector-args.expected" "$scratch/collector-args" \
    || fail "maintenance did not bind the exact AWS/VM evidence collector profile"

if grep -Eq '(^|[[:space:]])(apt|apt-get|unattended-upgrade|shutdown|reboot)([[:space:]]|$)' \
    "$scratch/aws-orchestration.log" "$scratch/vm-orchestration.log"; then
    fail "maintenance execution invoked package or reboot automation"
fi

echo "maintenance policy tests: PASS"
