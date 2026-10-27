# Polymarket Millisecond Arbitrage

This repository is a millisecond-level Polymarket arbitrage rewrite. Rust owns
the hot-path mirror orderbook, while Redis is used only to distribute
materialized views.

## 中文源码阅读指南

[项目结构与文件级文档](docs/file-guide/README.md)按原目录逐文件解释源码、测试、配置和脚本，并说明每个具名函数的职责、输入输出与边界。
另见[全文件索引](docs/file-guide/file-index.md)及[覆盖与验证结果](docs/file-guide/coverage.md)。

## Directory conventions

| Path | Role |
| --- | --- |
| `crates/pm-core/` | Shared types and primitives used across the workspace. |
| `crates/pm-orderbook/` | Rust hot-path mirror-orderbook library. |
| `crates/pm-marketdata/` | Market-data ingestion executable. |
| `crates/pm-validator/` | Read-only Redis materialized-view versus CLOB REST validator. |
| `infra/` | Infrastructure definitions, including future Terraform configuration. |
| `docs/` | Project documentation. |
| `docs/tasks/` | Task cards and their execution records. |
| `reference/` | Read-only legacy reference material for local use; its contents must not be committed. |

## Validation and deployment

[GitHub Actions Validation](.github/workflows/validation.yml) runs on pushes and pull requests:
Rust build/test/clippy/fmt, frontend and operational regressions, and an explicitly enabled
integration test against a disposable Redis 7 service (including read-only ACL checks).

CI does not deploy or restart production services. Deployment remains an explicit operator action;
installing the systemd units does not enable them automatically. A green workflow is not evidence
of production health or a completed 24-hour soak.

## Security constraints

Never commit secrets, Terraform state (`*.tfstate*`), Terraform variable files
(`*.tfvars`), private keys, or trading credentials. Real environment files are
local only and must not be committed; tracked `.env.example` files contain no secrets.

## Mirror validator freshness

`pm-validator` treats exchange-data age and Redis publication age as separate fail-closed
dimensions. Its defaults are 10 seconds for the exchange timestamp, 150 seconds for top/snapshot
publication (`2 ×` the default 60-second publisher heartbeat plus 30 seconds of margin), and 5
seconds for the cross-source race window.

```bash
cargo run --offline -p pm-validator -- \
  --asset TOKEN_ID --once \
  --exchange-freshness-ms 10000 \
  --publication-freshness-ms 150000
```

The exchange threshold is a business/source policy: quiet sources need an explicitly reviewed
wider value. The deprecated `--freshness-ms` / `PM_VALIDATOR_FRESHNESS_MS` compatibility setting
fills both dimensions; migrate service wrappers to the split flags or environment variables.
Example deployment files are in `infra/systemd/pm-validator@.service` and
`infra/systemd/pm-validator.env.example`; neither unit is enabled automatically.
