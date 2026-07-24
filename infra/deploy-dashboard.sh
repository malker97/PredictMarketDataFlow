#!/usr/bin/env bash
set -euo pipefail

if [[ "${1:-}" != "--host" || -z "${2:-}" || "$#" -ne 2 ]]; then
  printf 'usage: %s --host USER@HOST\n' "$0" >&2
  exit 2
fi

ssh_host="$2"
repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
remote_stage=".cache/pm-dashboard-deploy"

(
  cd "${repo_root}"
  cargo build --release --offline -p pm-dashboard
)
ssh -- "${ssh_host}" "install -d -m 0755 ${remote_stage}"
rsync --archive --chmod=F755 -- "${repo_root}/target/release/pm-dashboard" "${ssh_host}:${remote_stage}/pm-dashboard"
rsync --archive --chmod=F644 -- "${repo_root}/infra/systemd/pm-dashboard.service" "${ssh_host}:${remote_stage}/pm-dashboard.service"
rsync --archive --chmod=F644 -- "${repo_root}/infra/systemd/pm-dashboard.env.example" "${ssh_host}:${remote_stage}/pm-dashboard.env.example"

ssh -- "${ssh_host}" "sudo install -d -m 0755 /etc/pm-dashboard && \
sudo install -m 0755 ${remote_stage}/pm-dashboard /usr/local/bin/pm-dashboard && \
sudo install -m 0644 ${remote_stage}/pm-dashboard.service /etc/systemd/system/pm-dashboard.service && \
sudo install -m 0644 ${remote_stage}/pm-dashboard.env.example /etc/pm-dashboard/dashboard.env.example && \
sudo systemctl daemon-reload"

printf 'Dashboard installed but not started. Review /etc/pm-dashboard/dashboard.env first.\n'
