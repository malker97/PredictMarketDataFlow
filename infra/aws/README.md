# AWS Ireland mirror

This directory owns only the replacement EC2 instance and its dedicated data volume. The existing
VPC, subnet, security group, key pair, KMS key, and SSM profile remain external inputs because the
original Terraform state is unavailable.

The instance intentionally retains the legacy compute/network shape (`t3.small`, pinned Ubuntu
24.04 AMI, private IP, IMDSv2, standard CPU credits, 10 GiB encrypted root). A separate encrypted
200 GiB gp3 volume is added for recordings and reference evidence; the accepted data plane cannot
safely run on the legacy 10 GiB root alone. Terraform protects that data volume with
`prevent_destroy`; removing or replacing it requires an explicit reviewed configuration change.

Run with the configured non-secret AWS profile:

```sh
AWS_PROFILE=terraform AWS_REGION=eu-west-1 terraform init
AWS_PROFILE=terraform AWS_REGION=eu-west-1 terraform plan -out=rebuild.tfplan
AWS_PROFILE=terraform AWS_REGION=eu-west-1 terraform apply rebuild.tfplan
```

Local state, plans, and variable files are gitignored. Never put wallet keys, API credentials,
executor environment files, or other secrets in Terraform configuration, variables, user data, or
state. The pre-rebuild root snapshot is a separately tracked recovery artifact and is not managed by
this configuration.

The backend is intentionally local because no reviewed remote-state bucket exists yet. Keep local
state mode `0600` and, after every successful apply, place a checksum-verified root-only copy on an
encrypted off-root backup target. The initial rebuild copy lives below
`/data/polymarket/terraform/aws-ireland/`; it is a backup, not an active Terraform backend.

Host-side configuration is installed explicitly; Terraform user data does not deploy application
binaries or runtime configuration:

- `host/crypto-hourly-marketdata.env` -> `/etc/pm-marketdata/crypto-hourly.env` (`0640 root:pm-marketdata`)
- `host/crypto-hourly-validator.env` -> `/etc/pm-validator/crypto-hourly.env` (`0640 root:pm-validator`)
- `host/dashboard.env` -> `/etc/pm-dashboard/dashboard.env` (`0640 root:pm-dashboard`)
- `host/storage.conf` -> the marketdata and validator instance-unit drop-in directories as
  `storage.conf` (`0644 root:root`)
- `audit-validator-rounds.py` -> `/usr/local/libexec/pm-audit-validator-rounds` (`0755 root:root`)
- `collect-deployment-evidence.sh` -> `/usr/local/libexec/pm-collect-deployment-evidence`
  (`0755 root:root`)

## Controlled package maintenance

Ubuntu 24.04 may run `needrestart` non-interactively after `unattended-upgrade`. The AWS host keeps
daily security installation enabled, but package maintenance must not restart the live mirror,
validator, dashboard, or Redis and must never reboot the host automatically. New instances install
these controls through `cloud-init.sh`:

- `host/99-polymarket-unattended-upgrades` ->
  `/etc/apt/apt.conf.d/99-polymarket-unattended-upgrades` (`0644 root:root`): explicitly disables
  automatic reboot without changing allowed origins, cadence, or package selection.
- `host/polymarket-needrestart.conf` -> `/etc/needrestart/conf.d/polymarket.conf`
  (`0644 root:root`): excludes `pm-marketdata@*`, `pm-validator@*`, `pm-soak-validator`,
  `pm-dashboard`, and Redis from Ubuntu 24.04's automatic `needrestart` action.
- `host/polymarket-policy-rc.d` -> `/usr/local/libexec/polymarket-policy-rc.d`, linked from
  `/usr/sbin/policy-rc.d`: returns Debian policy code 101 for package-script start/stop/restart of
  the protected units. Unrelated services and non-mutating status checks remain allowed. Cloud-init
  refuses to overwrite a different pre-existing `policy-rc.d`; merge an existing host policy under
  review instead of silently replacing it.
- `maintenance-status.sh` plus `pm-maintenance-status.{service,timer}` -> an hourly journal event and
  `/run/polymarket-maintenance/status`. This surfaces the canonical `/run/reboot-required` marker and
  `/run/reboot-required.pkgs` without consuming either one.
- `polymarket-maintenance.sh` -> `/usr/local/sbin/polymarket-maintenance` (`0755 root:root`): the
  explicit service maintenance workflow.

Because `user_data_replace_on_change = true`, a Terraform apply of this cloud-init change would
replace an existing EC2 instance. Do not apply it merely to retrofit a running host. Install the
reviewed files through a separately authorized host deployment, then verify the effective policy:

```sh
apt-config dump | grep -E 'Unattended-Upgrade::Automatic-Reboot'
sudo perl -c /etc/needrestart/conf.d/polymarket.conf
systemctl status pm-maintenance-status.timer --no-pager
cat /run/polymarket-maintenance/status
```

The operator workflow is deliberately two-step. With no argument it is read-only and prints current
PIDs/InvocationIDs/restart counts, mount state, reboot debt, and the exact plan:

```sh
sudo /usr/local/sbin/polymarket-maintenance
```

Only the explicit flag executes maintenance:

```sh
sudo /usr/local/sbin/polymarket-maintenance --execute
```

The AWS profile remains the default, including its validator unit, loopback dashboard endpoint, and
evidence paths. The Proxmox soak must select its closed VM profile explicitly on both the read-only
review and execute commands:

```sh
sudo /usr/local/sbin/polymarket-maintenance --profile vm --dry-run
sudo /usr/local/sbin/polymarket-maintenance --profile vm --execute
```

Only the exact `aws` and `vm` profiles are accepted; there is no arbitrary unit, URL, or path
override. The VM profile binds `pm-soak-validator.service`, the LAN health endpoint on port 8080,
`~/soak/validation.jsonl`, and the current immutable START/RUN/continuity-proof release paths. It
fails before the first stop if the run does not match the live validator PID, a continuity breach is
latched, the proof does not match the live marketdata identity and release hashes, or the current
release is outside `/home/zhengmao/releases/polymarket-*`. The package lifecycle and needrestart
guards protect both validator unit spellings regardless of which host runs the controlled
maintenance script.

Execution requires all protected services and both evidence mounts to be healthy. It first seals a
normal deployment-evidence bundle, then stops validator -> dashboard -> marketdata -> Redis and
starts Redis -> marketdata -> dashboard -> health gate -> validator. Any failure triggers a
best-effort restore in the same dependency order. The script does not run APT and never invokes
shutdown or reboot. If `reboot_required=true` remains afterward, schedule a separate approved reboot
window; do not clear the marker by hand. It has no wallet, key, credential, or order-execution path.
On the VM, the collector seals the current window before the first stop, and the deliberate
marketdata/validator restart then ends that strict soak continuity window. After maintenance, use
the approved soak archive/reset procedure to create a fresh START/RUN/proof/baseline; never carry the
previous 24-hour verdict window across `--profile vm --execute`.

This policy trades immediate activation of protected-daemon library fixes for process continuity:
packages still install automatically, while the old mapped code remains live until the explicit
maintenance restart. Treat a pending restart/reboot as maintenance debt and clear it promptly in an
approved window. Ubuntu documents the Noble `needrestart` behavior in the
[24.04 release notes](https://documentation.ubuntu.com/release-notes/24.04/) and unattended reboot
controls in [Automatic updates](https://documentation.ubuntu.com/server/how-to/software/automatic-updates/).

The evidence collector accepts an optional closed profile plus a single directory name, not a path,
and always writes below `/data/polymarket/deployments/`. Omitting `--profile` preserves the AWS
default. Validator JSONL is append-only across process restarts, so the collector binds the snapshot
to the unique run whose suffix matches the profile's current validator PID and whose timestamp
matches the current systemd process start, then checks the process identity again before sealing.
For VM evidence it additionally binds the immutable soak START/RUN/proof, absence of the continuity
breach latch, current marketdata PID/InvocationID/restart count, and live/proc/release hashes. The
auditor requires an explicit `--run-id`, requires that run to be the terminal append segment, and
checks every complete round in it (at least ten); it never searches older runs for one that passes.
Unknown verdict/content values fail closed. Short `VIEW_DIRTY` episodes must resolve after at most
two consecutive rounds and before the audit boundary, while any DRIFT/MISMATCH/source/non-resync
fault still fails immediately. The live health and per-asset comparison gates remain strictly
all-Synced and Dirty-free.

Run the local fail-closed gate regression with:

```sh
python3 -m unittest infra/aws/test_audit_validator_rounds.py
infra/aws/test_collect_deployment_evidence.sh
infra/aws/test_maintenance_policy.sh
```
