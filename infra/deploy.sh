#!/usr/bin/env bash
set -euo pipefail

usage() {
  cat <<'EOF'
Usage:
  infra/deploy.sh --host SSH_HOST [--dry-run]
  infra/deploy.sh --host SSH_HOST --restart --source SOURCE [--dry-run]

Options:
  --host SSH_HOST  Required SSH destination, for example ubuntu@marketdata-dev.
  --dry-run        Print every command; do not build, connect, copy, install, or restart.
  --restart        Explicitly restart one instance after deployment.
  --source SOURCE  crypto-hourly or daily-temperature; required with --restart.
  -h, --help       Show this help.

Only a native Linux x86_64/aarch64 builder targeting the same Linux architecture is supported.
The default deploy initializes the evidence group/directory, installs artifacts and runs
daemon-reload. It never starts, restarts or enables an instance.
EOF
}

ssh_host=""
dry_run=0
restart=0
source_name=""

while [[ "$#" -gt 0 ]]; do
  case "$1" in
    --host)
      [[ "$#" -ge 2 ]] || {
        printf 'error: --host requires a value\n' >&2
        exit 2
      }
      ssh_host="$2"
      shift 2
      ;;
    --dry-run)
      dry_run=1
      shift
      ;;
    --restart)
      restart=1
      shift
      ;;
    --source)
      [[ "$#" -ge 2 ]] || {
        printf 'error: --source requires a value\n' >&2
        exit 2
      }
      source_name="$2"
      shift 2
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      printf 'error: unknown argument %q\n' "$1" >&2
      usage >&2
      exit 2
      ;;
  esac
done

if [[ -z "${ssh_host}" ]]; then
  printf 'error: --host is required\n' >&2
  usage >&2
  exit 2
fi

if [[ "${restart}" == "1" ]]; then
  case "${source_name}" in
    crypto-hourly|daily-temperature) ;;
    *)
      printf 'error: --restart requires --source crypto-hourly or daily-temperature\n' >&2
      exit 2
      ;;
  esac
elif [[ -n "${source_name}" ]]; then
  printf 'error: --source is only valid together with --restart\n' >&2
  exit 2
fi

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
# shellcheck source=deploy-preflight.sh
source "${repo_root}/infra/deploy-preflight.sh"
unit="${repo_root}/infra/systemd/pm-marketdata@.service"
env_example="${repo_root}/infra/systemd/pm-marketdata.env.example"
remote_stage=".cache/pm-marketdata-deploy"

prepare_native_binary pm-marketdata
run ssh -- "${ssh_host}" "install -d -m 0755 ${remote_stage}"
run rsync --archive --chmod=F755 -- "${binary}" "${ssh_host}:${remote_stage}/pm-marketdata"
run rsync --archive --chmod=F644 -- "${unit}" "${ssh_host}:${remote_stage}/pm-marketdata@.service"
run rsync --archive --chmod=F644 -- "${env_example}" "${ssh_host}:${remote_stage}/pm-marketdata.env.example"
run rsync --archive --chmod=F644 -- "${repo_root}/infra/systemd/pm-reference-audit.sysusers.conf" "${ssh_host}:${remote_stage}/pm-reference-audit.sysusers.conf"
run rsync --archive --chmod=F644 -- "${repo_root}/infra/systemd/pm-reference-evidence.tmpfiles.conf" "${ssh_host}:${remote_stage}/pm-reference-evidence.tmpfiles.conf"

remote_install="sudo install -d -m 0755 /etc/pm-marketdata /etc/sysusers.d /etc/tmpfiles.d && \
sudo install -m 0644 ${remote_stage}/pm-reference-audit.sysusers.conf /etc/sysusers.d/pm-reference-audit.conf && \
sudo install -m 0644 ${remote_stage}/pm-reference-evidence.tmpfiles.conf /etc/tmpfiles.d/pm-reference-evidence.conf && \
sudo systemd-sysusers /etc/sysusers.d/pm-reference-audit.conf && \
sudo systemd-tmpfiles --create /etc/tmpfiles.d/pm-reference-evidence.conf && \
sudo install -m 0755 ${remote_stage}/pm-marketdata /usr/local/bin/pm-marketdata && \
sudo install -m 0644 ${remote_stage}/pm-marketdata@.service /etc/systemd/system/pm-marketdata@.service && \
sudo install -m 0644 ${remote_stage}/pm-marketdata.env.example /etc/pm-marketdata/pm-marketdata.env.example && \
sudo systemctl daemon-reload"
run ssh -- "${ssh_host}" "${remote_install}"

if [[ "${restart}" == "1" ]]; then
  run ssh -- "${ssh_host}" \
    "sudo systemctl restart pm-marketdata@${source_name}.service"
elif [[ "$dry_run" == 0 ]]; then
  printf 'Deployment complete. No service was restarted or enabled.\n'
  printf 'Review /etc/pm-marketdata/pm-marketdata.env.example, create <source>.env, then start explicitly:\n'
  printf '  sudo systemctl start pm-marketdata@crypto-hourly.service\n'
  printf '  sudo systemctl start pm-marketdata@daily-temperature.service\n'
fi
if [[ "$dry_run" == 1 ]]; then
  printf 'Dry run only. No build, target validation, upload, installation or service action was performed.\n'
fi
