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

The evidence collector accepts a single directory name, not a path, and always writes below
`/data/polymarket/deployments/`. Run the local fail-closed gate regression with:

```sh
python3 -m unittest infra/aws/test_audit_validator_rounds.py
infra/aws/test_collect_deployment_evidence.sh
```
