#!/usr/bin/env bash
set -euo pipefail
profile=${1:?usage: install.sh vm|aws}
case "$profile" in
  vm) validator=pm-soak-validator.service; target=/home/zhengmao/soak ;;
  aws) validator=pm-validator@crypto-hourly.service; target=/var/lib/private/pm-validator-crypto-hourly ;;
  *) exit 2 ;;
esac
[[ $(id -u) == 0 ]]
[[ $(uname -s) == Linux ]]
mountpoint -q /data
mountpoint -q /var/lib/pm-reference-evidence
mountpoint -q "$target"
[[ $(stat -c '%d:%i' "$target") == "$(stat -c '%d:%i' "/data/polymarket/validator-$profile")" ]]
[[ $(systemctl show "$validator" -p MainPID --value) == 0 ]]
[[ $(systemctl show pm-recording-retention@crypto-hourly.service -p MainPID --value) == 0 ]]
source_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
backup=/data/polymarket/host-config-backup-$(date -u +%Y%m%dT%H%M%SZ)
install -d -m 0700 "$backup" /data/polymarket/storage-archives
for config in /etc/logrotate.d/rsyslog /etc/systemd/journald.conf /etc/systemd/journald.conf.d/pm-storage.conf; do
  if [[ -f "$config" ]]; then cp --parents -p "$config" "$backup/"; fi
done
install -d -m 0755 /usr/local/libexec /var/lib/pm-storage /etc/systemd/journald.conf.d
install -m 0755 "$source_dir/pm-storage.py" /usr/local/libexec/pm-storage.py
cat > /etc/systemd/system/pm-storage.service <<'UNIT'
[Unit]
Description=Polymarket 75 percent disk-pressure retention
After=local-fs.target
RequiresMountsFor=/data /var/lib/pm-reference-evidence
AssertPathIsMountPoint=/data
AssertPathIsMountPoint=/var/lib/pm-reference-evidence
[Service]
Type=oneshot
ExecStart=/usr/local/libexec/pm-storage.py prune
TimeoutStartSec=0
StandardOutput=journal
StandardError=journal
UNIT
cat > /etc/systemd/system/pm-storage.timer <<'UNIT'
[Unit]
Description=Check Polymarket storage every five minutes
[Timer]
OnCalendar=*-*-* *:00/5:00
Persistent=yes
RandomizedDelaySec=30s
AccuracySec=30s
Unit=pm-storage.service
[Install]
WantedBy=timers.target
UNIT
cat > /etc/systemd/system/pm-validator-archive@.service <<'UNIT'
[Unit]
Description=Archive stopped Polymarket validator run (%i)
After=local-fs.target
RequiresMountsFor=/data
AssertPathIsMountPoint=/data
[Service]
Type=oneshot
# Keep both rename endpoints in the host mount namespace. The main validator's
# ReadWritePaths creates a nested bind mount, even for its privileged ExecStartPre.
ExecStart=/usr/local/libexec/pm-storage.py prepare-run --profile %i
TimeoutStartSec=0
StandardOutput=journal
StandardError=journal
UNIT
install -d -m 0755 "/etc/systemd/system/$validator.d"
cat > "/etc/systemd/system/$validator.d/rolling-storage.conf" <<UNIT
[Unit]
RequiresMountsFor=/data $target
AssertPathIsMountPoint=/data
AssertPathIsMountPoint=$target
[Service]
ExecStartPre=+/bin/systemctl start pm-validator-archive@$profile.service
ReadWritePaths=/data/polymarket/validator-$profile
ReadOnlyPaths=/data/polymarket/reference-evidence
UNIT
if [[ "$profile" == vm ]]; then
  for unit in pm-soak-health.service pm-soak-verdict.service; do
    install -d -m 0755 "/etc/systemd/system/$unit.d"
    cat > "/etc/systemd/system/$unit.d/rolling-storage.conf" <<UNIT
[Unit]
RequiresMountsFor=/data $target
AssertPathIsMountPoint=/data
AssertPathIsMountPoint=$target
UNIT
  done
fi
install -d -m 0755 /etc/systemd/system/pm-recording-retention@crypto-hourly.service.d
cat > /etc/systemd/system/pm-recording-retention@crypto-hourly.service.d/rolling-pressure.conf <<'UNIT'
[Service]
EnvironmentFile=-/run/pm-storage-retention.env
UNIT
cat > /etc/systemd/journald.conf.d/pm-storage.conf <<'CONF'
[Journal]
SystemMaxUse=512M
SystemKeepFree=25%
RuntimeMaxUse=128M
CONF
# Keep existing rsyslog file names, retention count, ownership and reload hook.
python3 - <<'PY'
from pathlib import Path
path = Path('/etc/logrotate.d/rsyslog')
if path.exists():
    text = path.read_text()
    if 'maxsize' not in text:
        path.write_text(text.replace('{\n', '{\n    maxsize 64M\n'))
PY
install -d -m 0755 /etc/systemd/system/logrotate.timer.d
cat > /etc/systemd/system/logrotate.timer.d/pm-storage.conf <<'UNIT'
[Timer]
OnCalendar=
OnCalendar=hourly
UNIT
logrotate --debug /etc/logrotate.conf >"$backup/logrotate-check.txt" 2>&1
systemctl disable --now pm-recording-retention@crypto-hourly.timer
systemctl daemon-reload
systemd-analyze verify pm-storage.service pm-storage.timer "pm-validator-archive@$profile.service" "$validator"
systemctl restart systemd-journald.service logrotate.timer
printf 'Installed rolling storage for %s. Enable pm-storage.timer after manual dry-run/apply verification.\n' "$profile"
