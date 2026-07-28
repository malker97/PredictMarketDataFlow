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
(
    # shellcheck source=polymarket-maintenance.sh
    source "$maintenance_script"
    COLLECTOR=$scratch/collector
    STATUS_REPORTER=$scratch/status-reporter

    systemctl_cmd() {
        case $1 in
            is-active)
                return 0
                ;;
            start|stop)
                printf '%s %s\n' "$1" "$2" >>"$scratch/orchestration.log"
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
    collector_cmd() { printf 'collect %s\n' "$1" >>"$scratch/orchestration.log"; }
    status_cmd() { printf 'status\n' >>"$scratch/orchestration.log"; }
    health_is_ready() { printf 'health\n' >>"$scratch/orchestration.log"; return 0; }
    require_root() { return 0; }
    acquire_lock() { return 0; }
    show_reboot_status() { printf 'reboot-status\n' >>"$scratch/orchestration.log"; }

    execute_maintenance
) >/dev/null

sed -E 's/^collect maintenance-pre-[0-9]{8}T[0-9]{6}Z$/collect maintenance-pre-TIMESTAMP/' \
    "$scratch/orchestration.log" >"$scratch/orchestration.normalized"
cat >"$scratch/orchestration.expected" <<'EOF'
collect maintenance-pre-TIMESTAMP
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
cmp "$scratch/orchestration.expected" "$scratch/orchestration.normalized" \
    || fail "maintenance stop/start order changed"

(
    # shellcheck source=polymarket-maintenance.sh
    source "$maintenance_script"
    systemctl_cmd() {
        printf '%s\n' "$*" >>"$scratch/dry-run-systemctl.log"
        return 0
    }
    findmnt_cmd() { return 0; }
    main
) >/dev/null
if grep -Eq '(^| )(start|stop|restart|reboot|poweroff)( |$)' "$scratch/dry-run-systemctl.log"; then
    fail "dry-run attempted a mutating systemctl action"
fi

if grep -Eq '(^|[[:space:]])(apt|apt-get|unattended-upgrade|shutdown|reboot)([[:space:]]|$)' \
    "$scratch/orchestration.log"; then
    fail "maintenance execution invoked package or reboot automation"
fi

echo "maintenance policy tests: PASS"
