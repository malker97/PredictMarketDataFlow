#!/bin/bash
set -euo pipefail
# Install only. Binding a new START/RUN and enabling timers are separate actions.
if [ "$#" != 1 ]; then printf 'usage: install.sh vm|aws\n' >&2; exit 2; fi
case "$1" in
    vm) units=(pm-soak-health pm-soak-verdict); validator=pm-soak-validator.service ;;
    aws) units=(pm-aws-soak-health pm-aws-soak-verdict); validator=pm-validator@crypto-hourly.service ;;
    *) printf 'profile must be vm or aws\n' >&2; exit 2 ;;
esac
[ "$(id -u)" = 0 ]
[ "$(uname -s)" = Linux ]
mountpoint -q /data
mountpoint -q /var/lib/pm-reference-evidence
require_stopped() {
    state=$(systemctl show "$1" -p LoadState -p ActiveState -p MainPID 2>/dev/null || true)
    # A first install has no AWS checker units yet. Unknown command failures do
    # not count as stopped: systemd must explicitly report loaded or not-found.
    load=$(printf '%s\n' "$state" | sed -n 's/^LoadState=//p')
    active=$(printf '%s\n' "$state" | sed -n 's/^ActiveState=//p')
    pid=$(printf '%s\n' "$state" | sed -n 's/^MainPID=//p')
    case "$load" in loaded|not-found) ;; *) return 1 ;; esac
    case "$active" in inactive|failed) ;; *) return 1 ;; esac
    case "$1" in *.service) [ "$pid" = 0 ] ;; esac
}
for unit in "${units[@]}"; do
    # Do not replace code underneath an active check or arm an unbound window.
    require_stopped "$unit.timer"
    require_stopped "$unit.service"
done
require_stopped "pm-validator-archive@$1.service"
require_stopped "$validator"
require_stopped pm-storage.timer
require_stopped pm-storage.service
source_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
install -d -m 0755 /usr/local/libexec/pm-soak /etc/sysusers.d
install -m 0644 "$source_dir/../systemd/pm-reference-audit.sysusers.conf" /etc/sysusers.d/pm-reference-audit.conf
systemd-sysusers /etc/sysusers.d/pm-reference-audit.conf
# The retirement checker is embedded in soak-verdict.sh and ships with it.
for helper in profile.sh bind-marketdata-continuity.sh health-snapshot.sh soak-verdict.sh; do
    install -m 0755 "$source_dir/$helper" "/usr/local/libexec/pm-soak/$helper"
done
install -m 0755 "$source_dir/../storage/pm-storage.py" /usr/local/libexec/pm-storage.py
for unit in "${units[@]}"; do
    if [ "$1" = aws ]; then
        install -m 0644 "$source_dir/$unit.service" "/etc/systemd/system/$unit.service"
        install -m 0644 "$source_dir/$unit.timer" "/etc/systemd/system/$unit.timer"
    else
        # Preserve the existing VM unit's user, sandbox, cadence and storage guards.
        install -d -m 0755 "/etc/systemd/system/$unit.service.d"
        script=health-snapshot.sh
        if [ "$unit" = pm-soak-verdict ]; then script=soak-verdict.sh; fi
        cat > "/etc/systemd/system/$unit.service.d/native-profile.conf" <<UNIT
[Service]
Environment=SOAK_PROFILE=vm
ExecStart=
ExecStart=/usr/local/libexec/pm-soak/$script
UNIT
    fi
done
systemctl daemon-reload
systemd-analyze verify "${units[0]}.service" "${units[0]}.timer" "${units[1]}.service" "${units[1]}.timer"
printf 'Installed %s native soak checks; no service or timer was started or enabled.\n' "$1"
