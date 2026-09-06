#!/usr/bin/env bash
set -euo pipefail

usage() {
  printf 'usage: %s --host USER@HOST [--dry-run]\n' "$0"
  printf 'Install only from native Linux x86_64/aarch64 to matching Linux; never start or enable.\n'
}

ssh_host=""
dry_run=0
while [[ "$#" -gt 0 ]]; do
  case "$1" in
    --host)
      [[ "$#" -ge 2 && -n "$2" ]] || { usage >&2; exit 2; }
      ssh_host=$2
      shift 2
      ;;
    --dry-run) dry_run=1; shift ;;
    -h|--help) usage; exit 0 ;;
    *) usage >&2; exit 2 ;;
  esac
done
if [[ -z "$ssh_host" ]]; then
  usage >&2
  exit 2
fi

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
# shellcheck source=deploy-preflight.sh
source "${repo_root}/infra/deploy-preflight.sh"
remote_stage=".cache/pm-dashboard-deploy"

prepare_native_binary pm-dashboard
run ssh -- "${ssh_host}" "install -d -m 0755 ${remote_stage}"
run rsync --archive --chmod=F755 -- "$binary" "${ssh_host}:${remote_stage}/pm-dashboard"
run rsync --archive --chmod=F644 -- "${repo_root}/infra/systemd/pm-dashboard.service" "${ssh_host}:${remote_stage}/pm-dashboard.service"
run rsync --archive --chmod=F644 -- "${repo_root}/infra/systemd/pm-dashboard.env.example" "${ssh_host}:${remote_stage}/pm-dashboard.env.example"

run ssh -- "${ssh_host}" "sudo install -d -m 0755 /etc/pm-dashboard && \
sudo install -m 0755 ${remote_stage}/pm-dashboard /usr/local/bin/pm-dashboard && \
sudo install -m 0644 ${remote_stage}/pm-dashboard.service /etc/systemd/system/pm-dashboard.service && \
sudo install -m 0644 ${remote_stage}/pm-dashboard.env.example /etc/pm-dashboard/dashboard.env.example && \
sudo systemctl daemon-reload"

if [[ "$dry_run" == 1 ]]; then
  printf 'Dry run only. No build, target validation, upload, installation or service action was performed.\n'
else
  printf 'Dashboard installed but not started. Review /etc/pm-dashboard/dashboard.env first.\n'
fi
