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
| `infra/` | Infrastructure definitions, including future Terraform configuration. |
| `docs/` | Project documentation. |
| `docs/tasks/` | Task cards and their execution records. |
| `reference/` | Read-only legacy reference material for local use; its contents must not be committed. |

## Security constraints

Never commit secrets, Terraform state (`*.tfstate*`), Terraform variable files
(`*.tfvars`), private keys, or trading credentials. Environment files are local
only and must not be committed.
