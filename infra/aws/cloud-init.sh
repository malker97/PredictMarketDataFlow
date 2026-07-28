#!/bin/bash
set -eu

install -d -m 700 -o ubuntu -g ubuntu /home/ubuntu/.ssh
grep -qF "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIOZI/2cQ+wTLWLL2wEUukXo1UfW4W5WpFrDq5Cvhb+zd polymarket-dev-20260723" /home/ubuntu/.ssh/authorized_keys 2>/dev/null || echo "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIOZI/2cQ+wTLWLL2wEUukXo1UfW4W5WpFrDq5Cvhb+zd polymarket-dev-20260723" >> /home/ubuntu/.ssh/authorized_keys
chown ubuntu:ubuntu /home/ubuntu/.ssh/authorized_keys
chmod 600 /home/ubuntu/.ssh/authorized_keys

install -d -m 0755 /etc/needrestart/conf.d /usr/local/libexec

cat >/etc/apt/apt.conf.d/99-polymarket-unattended-upgrades <<'PM_UNATTENDED_UPGRADES'
${unattended_upgrades_config}
PM_UNATTENDED_UPGRADES
chmod 0644 /etc/apt/apt.conf.d/99-polymarket-unattended-upgrades

cat >/etc/needrestart/conf.d/polymarket.conf <<'PM_NEEDRESTART'
${needrestart_config}
PM_NEEDRESTART
chmod 0644 /etc/needrestart/conf.d/polymarket.conf

cat >/usr/local/libexec/polymarket-policy-rc.d <<'PM_POLICY_RC_D'
${package_service_policy}
PM_POLICY_RC_D
chmod 0755 /usr/local/libexec/polymarket-policy-rc.d

if [ -e /usr/sbin/policy-rc.d ] || [ -L /usr/sbin/policy-rc.d ]; then
    cmp -s /usr/local/libexec/polymarket-policy-rc.d /usr/sbin/policy-rc.d || {
        echo "refusing to replace an existing non-Polymarket /usr/sbin/policy-rc.d" >&2
        exit 1
    }
else
    ln -s /usr/local/libexec/polymarket-policy-rc.d /usr/sbin/policy-rc.d
fi

cat >/usr/local/libexec/pm-maintenance-status <<'PM_MAINTENANCE_STATUS'
${maintenance_status_script}
PM_MAINTENANCE_STATUS
chmod 0755 /usr/local/libexec/pm-maintenance-status

cat >/usr/local/sbin/polymarket-maintenance <<'PM_MAINTENANCE'
${maintenance_script}
PM_MAINTENANCE
chmod 0755 /usr/local/sbin/polymarket-maintenance

cat >/etc/systemd/system/pm-maintenance-status.service <<'PM_STATUS_SERVICE'
${maintenance_status_service}
PM_STATUS_SERVICE
chmod 0644 /etc/systemd/system/pm-maintenance-status.service

cat >/etc/systemd/system/pm-maintenance-status.timer <<'PM_STATUS_TIMER'
${maintenance_status_timer}
PM_STATUS_TIMER
chmod 0644 /etc/systemd/system/pm-maintenance-status.timer

systemctl daemon-reload
systemctl enable --now pm-maintenance-status.timer
systemctl start pm-maintenance-status.service
