# Polymarket Millisecond Arbitrage

This repository is a millisecond-level Polymarket arbitrage rewrite. Rust owns
the hot-path mirror orderbook, while Redis is used only to distribute
materialized views.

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
