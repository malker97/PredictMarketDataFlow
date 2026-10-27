# 文件级讲解索引

阅读基线：`c676e9e`。147 个非 `docs/` 跟踪文件各有一份中文讲解，保留原路径并追加 `.md`。

函数说明位于每个源码讲解页中；同名函数按类型/模块区分，行号指向阅读基线。测试、私有 helper、examples 和脚本嵌入函数也在范围内。

原有 `docs/` 的 118 份 Markdown 已经是文档，不再递归复制；其逐文件主题见[已有文档索引](existing-docs.md)。未跟踪/忽略的 `target/`、录制数据、秘密和本地旧参考代码不在范围内。

[返回总览](README.md) · [覆盖与验证](coverage.md)

## 根配置与入口（4 个文件）

| 原文件 | 中文讲解 |
| --- | --- |
| [`.gitignore`](../../.gitignore) | [逐文件阅读](.gitignore.md) |
| [`Cargo.lock`](../../Cargo.lock) | [逐文件阅读](Cargo.lock.md) |
| [`Cargo.toml`](../../Cargo.toml) | [逐文件阅读](Cargo.toml.md) |
| [`README.md`](../../README.md) | [逐文件阅读](README.md.md) |

## crates/pm-core（19 个文件）

| 原文件 | 中文讲解 |
| --- | --- |
| [`crates/pm-core/Cargo.toml`](../../crates/pm-core/Cargo.toml) | [逐文件阅读](crates/pm-core/Cargo.toml.md) |
| [`crates/pm-core/src/lib.rs`](../../crates/pm-core/src/lib.rs) | [逐文件阅读](crates/pm-core/src/lib.rs.md) |
| [`crates/pm-core/src/shared_types.rs`](../../crates/pm-core/src/shared_types.rs) | [逐文件阅读](crates/pm-core/src/shared_types.rs.md) |
| [`crates/pm-core/src/types/events.rs`](../../crates/pm-core/src/types/events.rs) | [逐文件阅读](crates/pm-core/src/types/events.rs.md) |
| [`crates/pm-core/src/types/mod.rs`](../../crates/pm-core/src/types/mod.rs) | [逐文件阅读](crates/pm-core/src/types/mod.rs.md) |
| [`crates/pm-core/src/types/price.rs`](../../crates/pm-core/src/types/price.rs) | [逐文件阅读](crates/pm-core/src/types/price.rs.md) |
| [`crates/pm-core/src/types/recording.rs`](../../crates/pm-core/src/types/recording.rs) | [逐文件阅读](crates/pm-core/src/types/recording.rs.md) |
| [`crates/pm-core/src/types/rest.rs`](../../crates/pm-core/src/types/rest.rs) | [逐文件阅读](crates/pm-core/src/types/rest.rs.md) |
| [`crates/pm-core/tests/event_model.rs`](../../crates/pm-core/tests/event_model.rs) | [逐文件阅读](crates/pm-core/tests/event_model.rs.md) |
| [`crates/pm-core/tests/fixtures/README.md`](../../crates/pm-core/tests/fixtures/README.md) | [逐文件阅读](crates/pm-core/tests/fixtures/README.md.md) |
| [`crates/pm-core/tests/fixtures/best_bid_ask.json`](../../crates/pm-core/tests/fixtures/best_bid_ask.json) | [逐文件阅读](crates/pm-core/tests/fixtures/best_bid_ask.json.md) |
| [`crates/pm-core/tests/fixtures/book.json`](../../crates/pm-core/tests/fixtures/book.json) | [逐文件阅读](crates/pm-core/tests/fixtures/book.json.md) |
| [`crates/pm-core/tests/fixtures/last_trade_price.json`](../../crates/pm-core/tests/fixtures/last_trade_price.json) | [逐文件阅读](crates/pm-core/tests/fixtures/last_trade_price.json.md) |
| [`crates/pm-core/tests/fixtures/market_event_batch.json`](../../crates/pm-core/tests/fixtures/market_event_batch.json) | [逐文件阅读](crates/pm-core/tests/fixtures/market_event_batch.json.md) |
| [`crates/pm-core/tests/fixtures/price_change.json`](../../crates/pm-core/tests/fixtures/price_change.json) | [逐文件阅读](crates/pm-core/tests/fixtures/price_change.json.md) |
| [`crates/pm-core/tests/fixtures/rest_book.json`](../../crates/pm-core/tests/fixtures/rest_book.json) | [逐文件阅读](crates/pm-core/tests/fixtures/rest_book.json.md) |
| [`crates/pm-core/tests/fixtures/rest_book_empty_last_trade.json`](../../crates/pm-core/tests/fixtures/rest_book_empty_last_trade.json) | [逐文件阅读](crates/pm-core/tests/fixtures/rest_book_empty_last_trade.json.md) |
| [`crates/pm-core/tests/fixtures/tick_size_change.json`](../../crates/pm-core/tests/fixtures/tick_size_change.json) | [逐文件阅读](crates/pm-core/tests/fixtures/tick_size_change.json.md) |
| [`crates/pm-core/tests/recording_format.rs`](../../crates/pm-core/tests/recording_format.rs) | [逐文件阅读](crates/pm-core/tests/recording_format.rs.md) |

## crates/pm-orderbook（8 个文件）

| 原文件 | 中文讲解 |
| --- | --- |
| [`crates/pm-orderbook/Cargo.toml`](../../crates/pm-orderbook/Cargo.toml) | [逐文件阅读](crates/pm-orderbook/Cargo.toml.md) |
| [`crates/pm-orderbook/examples/analyze_binary_ask_efficiency.rs`](../../crates/pm-orderbook/examples/analyze_binary_ask_efficiency.rs) | [逐文件阅读](crates/pm-orderbook/examples/analyze_binary_ask_efficiency.rs.md) |
| [`crates/pm-orderbook/examples/analyze_hash_failures.rs`](../../crates/pm-orderbook/examples/analyze_hash_failures.rs) | [逐文件阅读](crates/pm-orderbook/examples/analyze_hash_failures.rs.md) |
| [`crates/pm-orderbook/src/lib.rs`](../../crates/pm-orderbook/src/lib.rs) | [逐文件阅读](crates/pm-orderbook/src/lib.rs.md) |
| [`crates/pm-orderbook/src/replay.rs`](../../crates/pm-orderbook/src/replay.rs) | [逐文件阅读](crates/pm-orderbook/src/replay.rs.md) |
| [`crates/pm-orderbook/tests/fixtures/transport-gap-rest-delta.json`](../../crates/pm-orderbook/tests/fixtures/transport-gap-rest-delta.json) | [逐文件阅读](crates/pm-orderbook/tests/fixtures/transport-gap-rest-delta.json.md) |
| [`crates/pm-orderbook/tests/fixtures/verified-pending-successor.jsonl`](../../crates/pm-orderbook/tests/fixtures/verified-pending-successor.jsonl) | [逐文件阅读](crates/pm-orderbook/tests/fixtures/verified-pending-successor.jsonl.md) |
| [`crates/pm-orderbook/tests/replay.rs`](../../crates/pm-orderbook/tests/replay.rs) | [逐文件阅读](crates/pm-orderbook/tests/replay.rs.md) |

## crates/pm-marketdata（35 个文件）

| 原文件 | 中文讲解 |
| --- | --- |
| [`crates/pm-marketdata/Cargo.toml`](../../crates/pm-marketdata/Cargo.toml) | [逐文件阅读](crates/pm-marketdata/Cargo.toml.md) |
| [`crates/pm-marketdata/examples/benchmark_recording_epoch_close.rs`](../../crates/pm-marketdata/examples/benchmark_recording_epoch_close.rs) | [逐文件阅读](crates/pm-marketdata/examples/benchmark_recording_epoch_close.rs.md) |
| [`crates/pm-marketdata/src/bin/pm-recording-retention.rs`](../../crates/pm-marketdata/src/bin/pm-recording-retention.rs) | [逐文件阅读](crates/pm-marketdata/src/bin/pm-recording-retention.rs.md) |
| [`crates/pm-marketdata/src/config.rs`](../../crates/pm-marketdata/src/config.rs) | [逐文件阅读](crates/pm-marketdata/src/config.rs.md) |
| [`crates/pm-marketdata/src/discovery.rs`](../../crates/pm-marketdata/src/discovery.rs) | [逐文件阅读](crates/pm-marketdata/src/discovery.rs.md) |
| [`crates/pm-marketdata/src/gamma.rs`](../../crates/pm-marketdata/src/gamma.rs) | [逐文件阅读](crates/pm-marketdata/src/gamma.rs.md) |
| [`crates/pm-marketdata/src/lib.rs`](../../crates/pm-marketdata/src/lib.rs) | [逐文件阅读](crates/pm-marketdata/src/lib.rs.md) |
| [`crates/pm-marketdata/src/main.rs`](../../crates/pm-marketdata/src/main.rs) | [逐文件阅读](crates/pm-marketdata/src/main.rs.md) |
| [`crates/pm-marketdata/src/metrics.rs`](../../crates/pm-marketdata/src/metrics.rs) | [逐文件阅读](crates/pm-marketdata/src/metrics.rs.md) |
| [`crates/pm-marketdata/src/observability.rs`](../../crates/pm-marketdata/src/observability.rs) | [逐文件阅读](crates/pm-marketdata/src/observability.rs.md) |
| [`crates/pm-marketdata/src/recording_retention.rs`](../../crates/pm-marketdata/src/recording_retention.rs) | [逐文件阅读](crates/pm-marketdata/src/recording_retention.rs.md) |
| [`crates/pm-marketdata/src/redis.rs`](../../crates/pm-marketdata/src/redis.rs) | [逐文件阅读](crates/pm-marketdata/src/redis.rs.md) |
| [`crates/pm-marketdata/src/reference_evidence.rs`](../../crates/pm-marketdata/src/reference_evidence.rs) | [逐文件阅读](crates/pm-marketdata/src/reference_evidence.rs.md) |
| [`crates/pm-marketdata/src/rest_audit.rs`](../../crates/pm-marketdata/src/rest_audit.rs) | [逐文件阅读](crates/pm-marketdata/src/rest_audit.rs.md) |
| [`crates/pm-marketdata/src/resync.rs`](../../crates/pm-marketdata/src/resync.rs) | [逐文件阅读](crates/pm-marketdata/src/resync.rs.md) |
| [`crates/pm-marketdata/src/runner.rs`](../../crates/pm-marketdata/src/runner.rs) | [逐文件阅读](crates/pm-marketdata/src/runner.rs.md) |
| [`crates/pm-marketdata/src/target_refresh.rs`](../../crates/pm-marketdata/src/target_refresh.rs) | [逐文件阅读](crates/pm-marketdata/src/target_refresh.rs.md) |
| [`crates/pm-marketdata/src/ws/book_set.rs`](../../crates/pm-marketdata/src/ws/book_set.rs) | [逐文件阅读](crates/pm-marketdata/src/ws/book_set.rs.md) |
| [`crates/pm-marketdata/src/ws/io.rs`](../../crates/pm-marketdata/src/ws/io.rs) | [逐文件阅读](crates/pm-marketdata/src/ws/io.rs.md) |
| [`crates/pm-marketdata/src/ws/mod.rs`](../../crates/pm-marketdata/src/ws/mod.rs) | [逐文件阅读](crates/pm-marketdata/src/ws/mod.rs.md) |
| [`crates/pm-marketdata/src/ws/protocol.rs`](../../crates/pm-marketdata/src/ws/protocol.rs) | [逐文件阅读](crates/pm-marketdata/src/ws/protocol.rs.md) |
| [`crates/pm-marketdata/tests/fixtures/README.md`](../../crates/pm-marketdata/tests/fixtures/README.md) | [逐文件阅读](crates/pm-marketdata/tests/fixtures/README.md.md) |
| [`crates/pm-marketdata/tests/fixtures/crypto-hourly-page-2.json`](../../crates/pm-marketdata/tests/fixtures/crypto-hourly-page-2.json) | [逐文件阅读](crates/pm-marketdata/tests/fixtures/crypto-hourly-page-2.json.md) |
| [`crates/pm-marketdata/tests/fixtures/crypto-hourly.json`](../../crates/pm-marketdata/tests/fixtures/crypto-hourly.json) | [逐文件阅读](crates/pm-marketdata/tests/fixtures/crypto-hourly.json.md) |
| [`crates/pm-marketdata/tests/fixtures/daily-temperature.json`](../../crates/pm-marketdata/tests/fixtures/daily-temperature.json) | [逐文件阅读](crates/pm-marketdata/tests/fixtures/daily-temperature.json.md) |
| [`crates/pm-marketdata/tests/fixtures/rejected-markets.json`](../../crates/pm-marketdata/tests/fixtures/rejected-markets.json) | [逐文件阅读](crates/pm-marketdata/tests/fixtures/rejected-markets.json.md) |
| [`crates/pm-marketdata/tests/fixtures/same-timestamp-rest-prefix.json`](../../crates/pm-marketdata/tests/fixtures/same-timestamp-rest-prefix.json) | [逐文件阅读](crates/pm-marketdata/tests/fixtures/same-timestamp-rest-prefix.json.md) |
| [`crates/pm-marketdata/tests/market_discovery.rs`](../../crates/pm-marketdata/tests/market_discovery.rs) | [逐文件阅读](crates/pm-marketdata/tests/market_discovery.rs.md) |
| [`crates/pm-marketdata/tests/metrics_health.rs`](../../crates/pm-marketdata/tests/metrics_health.rs) | [逐文件阅读](crates/pm-marketdata/tests/metrics_health.rs.md) |
| [`crates/pm-marketdata/tests/recording_retention_cli.rs`](../../crates/pm-marketdata/tests/recording_retention_cli.rs) | [逐文件阅读](crates/pm-marketdata/tests/recording_retention_cli.rs.md) |
| [`crates/pm-marketdata/tests/redis_materialized_view.rs`](../../crates/pm-marketdata/tests/redis_materialized_view.rs) | [逐文件阅读](crates/pm-marketdata/tests/redis_materialized_view.rs.md) |
| [`crates/pm-marketdata/tests/rest_audit.rs`](../../crates/pm-marketdata/tests/rest_audit.rs) | [逐文件阅读](crates/pm-marketdata/tests/rest_audit.rs.md) |
| [`crates/pm-marketdata/tests/resync_worker.rs`](../../crates/pm-marketdata/tests/resync_worker.rs) | [逐文件阅读](crates/pm-marketdata/tests/resync_worker.rs.md) |
| [`crates/pm-marketdata/tests/target_refresh.rs`](../../crates/pm-marketdata/tests/target_refresh.rs) | [逐文件阅读](crates/pm-marketdata/tests/target_refresh.rs.md) |
| [`crates/pm-marketdata/tests/ws_client.rs`](../../crates/pm-marketdata/tests/ws_client.rs) | [逐文件阅读](crates/pm-marketdata/tests/ws_client.rs.md) |

## crates/pm-validator（14 个文件）

| 原文件 | 中文讲解 |
| --- | --- |
| [`crates/pm-validator/Cargo.toml`](../../crates/pm-validator/Cargo.toml) | [逐文件阅读](crates/pm-validator/Cargo.toml.md) |
| [`crates/pm-validator/src/clients.rs`](../../crates/pm-validator/src/clients.rs) | [逐文件阅读](crates/pm-validator/src/clients.rs.md) |
| [`crates/pm-validator/src/evidence_io.rs`](../../crates/pm-validator/src/evidence_io.rs) | [逐文件阅读](crates/pm-validator/src/evidence_io.rs.md) |
| [`crates/pm-validator/src/lib.rs`](../../crates/pm-validator/src/lib.rs) | [逐文件阅读](crates/pm-validator/src/lib.rs.md) |
| [`crates/pm-validator/src/main.rs`](../../crates/pm-validator/src/main.rs) | [逐文件阅读](crates/pm-validator/src/main.rs.md) |
| [`crates/pm-validator/src/model.rs`](../../crates/pm-validator/src/model.rs) | [逐文件阅读](crates/pm-validator/src/model.rs.md) |
| [`crates/pm-validator/src/reconciliation.rs`](../../crates/pm-validator/src/reconciliation.rs) | [逐文件阅读](crates/pm-validator/src/reconciliation.rs.md) |
| [`crates/pm-validator/src/report.rs`](../../crates/pm-validator/src/report.rs) | [逐文件阅读](crates/pm-validator/src/report.rs.md) |
| [`crates/pm-validator/src/retirement.rs`](../../crates/pm-validator/src/retirement.rs) | [逐文件阅读](crates/pm-validator/src/retirement.rs.md) |
| [`crates/pm-validator/src/validator.rs`](../../crates/pm-validator/src/validator.rs) | [逐文件阅读](crates/pm-validator/src/validator.rs.md) |
| [`crates/pm-validator/tests/fixtures/catalog-retirement-invalid-integers.json`](../../crates/pm-validator/tests/fixtures/catalog-retirement-invalid-integers.json) | [逐文件阅读](crates/pm-validator/tests/fixtures/catalog-retirement-invalid-integers.json.md) |
| [`crates/pm-validator/tests/fixtures/catalog-retirement-v1.json`](../../crates/pm-validator/tests/fixtures/catalog-retirement-v1.json) | [逐文件阅读](crates/pm-validator/tests/fixtures/catalog-retirement-v1.json.md) |
| [`crates/pm-validator/tests/reconciliation.rs`](../../crates/pm-validator/tests/reconciliation.rs) | [逐文件阅读](crates/pm-validator/tests/reconciliation.rs.md) |
| [`crates/pm-validator/tests/validator.rs`](../../crates/pm-validator/tests/validator.rs) | [逐文件阅读](crates/pm-validator/tests/validator.rs.md) |

## crates/pm-dashboard（6 个文件）

| 原文件 | 中文讲解 |
| --- | --- |
| [`crates/pm-dashboard/Cargo.toml`](../../crates/pm-dashboard/Cargo.toml) | [逐文件阅读](crates/pm-dashboard/Cargo.toml.md) |
| [`crates/pm-dashboard/src/main.rs`](../../crates/pm-dashboard/src/main.rs) | [逐文件阅读](crates/pm-dashboard/src/main.rs.md) |
| [`crates/pm-dashboard/static/app.js`](../../crates/pm-dashboard/static/app.js) | [逐文件阅读](crates/pm-dashboard/static/app.js.md) |
| [`crates/pm-dashboard/static/index.html`](../../crates/pm-dashboard/static/index.html) | [逐文件阅读](crates/pm-dashboard/static/index.html.md) |
| [`crates/pm-dashboard/static/styles.css`](../../crates/pm-dashboard/static/styles.css) | [逐文件阅读](crates/pm-dashboard/static/styles.css.md) |
| [`crates/pm-dashboard/tests/app.test.cjs`](../../crates/pm-dashboard/tests/app.test.cjs) | [逐文件阅读](crates/pm-dashboard/tests/app.test.cjs.md) |

## infra（60 个文件）

| 原文件 | 中文讲解 |
| --- | --- |
| [`infra/.gitkeep`](../../infra/.gitkeep) | [逐文件阅读](infra/.gitkeep.md) |
| [`infra/aws/.terraform.lock.hcl`](../../infra/aws/.terraform.lock.hcl) | [逐文件阅读](infra/aws/.terraform.lock.hcl.md) |
| [`infra/aws/README.md`](../../infra/aws/README.md) | [逐文件阅读](infra/aws/README.md.md) |
| [`infra/aws/audit-validator-rounds.py`](../../infra/aws/audit-validator-rounds.py) | [逐文件阅读](infra/aws/audit-validator-rounds.py.md) |
| [`infra/aws/cloud-init.sh`](../../infra/aws/cloud-init.sh) | [逐文件阅读](infra/aws/cloud-init.sh.md) |
| [`infra/aws/collect-deployment-evidence.sh`](../../infra/aws/collect-deployment-evidence.sh) | [逐文件阅读](infra/aws/collect-deployment-evidence.sh.md) |
| [`infra/aws/host/99-polymarket-unattended-upgrades`](../../infra/aws/host/99-polymarket-unattended-upgrades) | [逐文件阅读](infra/aws/host/99-polymarket-unattended-upgrades.md) |
| [`infra/aws/host/crypto-hourly-marketdata.env`](../../infra/aws/host/crypto-hourly-marketdata.env) | [逐文件阅读](infra/aws/host/crypto-hourly-marketdata.env.md) |
| [`infra/aws/host/crypto-hourly-validator.env`](../../infra/aws/host/crypto-hourly-validator.env) | [逐文件阅读](infra/aws/host/crypto-hourly-validator.env.md) |
| [`infra/aws/host/dashboard.env`](../../infra/aws/host/dashboard.env) | [逐文件阅读](infra/aws/host/dashboard.env.md) |
| [`infra/aws/host/polymarket-needrestart.conf`](../../infra/aws/host/polymarket-needrestart.conf) | [逐文件阅读](infra/aws/host/polymarket-needrestart.conf.md) |
| [`infra/aws/host/polymarket-policy-rc.d`](../../infra/aws/host/polymarket-policy-rc.d) | [逐文件阅读](infra/aws/host/polymarket-policy-rc.d.md) |
| [`infra/aws/host/storage.conf`](../../infra/aws/host/storage.conf) | [逐文件阅读](infra/aws/host/storage.conf.md) |
| [`infra/aws/main.tf`](../../infra/aws/main.tf) | [逐文件阅读](infra/aws/main.tf.md) |
| [`infra/aws/maintenance-status.sh`](../../infra/aws/maintenance-status.sh) | [逐文件阅读](infra/aws/maintenance-status.sh.md) |
| [`infra/aws/outputs.tf`](../../infra/aws/outputs.tf) | [逐文件阅读](infra/aws/outputs.tf.md) |
| [`infra/aws/polymarket-maintenance.sh`](../../infra/aws/polymarket-maintenance.sh) | [逐文件阅读](infra/aws/polymarket-maintenance.sh.md) |
| [`infra/aws/provider.tf`](../../infra/aws/provider.tf) | [逐文件阅读](infra/aws/provider.tf.md) |
| [`infra/aws/test_audit_validator_rounds.py`](../../infra/aws/test_audit_validator_rounds.py) | [逐文件阅读](infra/aws/test_audit_validator_rounds.py.md) |
| [`infra/aws/test_collect_deployment_evidence.sh`](../../infra/aws/test_collect_deployment_evidence.sh) | [逐文件阅读](infra/aws/test_collect_deployment_evidence.sh.md) |
| [`infra/aws/test_maintenance_policy.sh`](../../infra/aws/test_maintenance_policy.sh) | [逐文件阅读](infra/aws/test_maintenance_policy.sh.md) |
| [`infra/aws/test_retirement_witness.py`](../../infra/aws/test_retirement_witness.py) | [逐文件阅读](infra/aws/test_retirement_witness.py.md) |
| [`infra/aws/variables.tf`](../../infra/aws/variables.tf) | [逐文件阅读](infra/aws/variables.tf.md) |
| [`infra/aws/versions.tf`](../../infra/aws/versions.tf) | [逐文件阅读](infra/aws/versions.tf.md) |
| [`infra/deploy-dashboard.sh`](../../infra/deploy-dashboard.sh) | [逐文件阅读](infra/deploy-dashboard.sh.md) |
| [`infra/deploy-preflight.sh`](../../infra/deploy-preflight.sh) | [逐文件阅读](infra/deploy-preflight.sh.md) |
| [`infra/deploy.sh`](../../infra/deploy.sh) | [逐文件阅读](infra/deploy.sh.md) |
| [`infra/soak/bind-marketdata-continuity.sh`](../../infra/soak/bind-marketdata-continuity.sh) | [逐文件阅读](infra/soak/bind-marketdata-continuity.sh.md) |
| [`infra/soak/crypto-hourly-marketdata.env`](../../infra/soak/crypto-hourly-marketdata.env) | [逐文件阅读](infra/soak/crypto-hourly-marketdata.env.md) |
| [`infra/soak/crypto-hourly-validator.env`](../../infra/soak/crypto-hourly-validator.env) | [逐文件阅读](infra/soak/crypto-hourly-validator.env.md) |
| [`infra/soak/dashboard.env`](../../infra/soak/dashboard.env) | [逐文件阅读](infra/soak/dashboard.env.md) |
| [`infra/soak/health-snapshot.sh`](../../infra/soak/health-snapshot.sh) | [逐文件阅读](infra/soak/health-snapshot.sh.md) |
| [`infra/soak/install.sh`](../../infra/soak/install.sh) | [逐文件阅读](infra/soak/install.sh.md) |
| [`infra/soak/pm-aws-soak-health.service`](../../infra/soak/pm-aws-soak-health.service) | [逐文件阅读](infra/soak/pm-aws-soak-health.service.md) |
| [`infra/soak/pm-aws-soak-health.timer`](../../infra/soak/pm-aws-soak-health.timer) | [逐文件阅读](infra/soak/pm-aws-soak-health.timer.md) |
| [`infra/soak/pm-aws-soak-verdict.service`](../../infra/soak/pm-aws-soak-verdict.service) | [逐文件阅读](infra/soak/pm-aws-soak-verdict.service.md) |
| [`infra/soak/pm-aws-soak-verdict.timer`](../../infra/soak/pm-aws-soak-verdict.timer) | [逐文件阅读](infra/soak/pm-aws-soak-verdict.timer.md) |
| [`infra/soak/pm-soak-validator.service`](../../infra/soak/pm-soak-validator.service) | [逐文件阅读](infra/soak/pm-soak-validator.service.md) |
| [`infra/soak/profile.sh`](../../infra/soak/profile.sh) | [逐文件阅读](infra/soak/profile.sh.md) |
| [`infra/soak/soak-verdict.sh`](../../infra/soak/soak-verdict.sh) | [逐文件阅读](infra/soak/soak-verdict.sh.md) |
| [`infra/soak/tests/continuity.sh`](../../infra/soak/tests/continuity.sh) | [逐文件阅读](infra/soak/tests/continuity.sh.md) |
| [`infra/soak/tests/profiles.py`](../../infra/soak/tests/profiles.py) | [逐文件阅读](infra/soak/tests/profiles.py.md) |
| [`infra/storage/install.sh`](../../infra/storage/install.sh) | [逐文件阅读](infra/storage/install.sh.md) |
| [`infra/storage/pm-storage.py`](../../infra/storage/pm-storage.py) | [逐文件阅读](infra/storage/pm-storage.py.md) |
| [`infra/storage/test_pm_storage.py`](../../infra/storage/test_pm_storage.py) | [逐文件阅读](infra/storage/test_pm_storage.py.md) |
| [`infra/systemd/pm-dashboard.env.example`](../../infra/systemd/pm-dashboard.env.example) | [逐文件阅读](infra/systemd/pm-dashboard.env.example.md) |
| [`infra/systemd/pm-dashboard.service`](../../infra/systemd/pm-dashboard.service) | [逐文件阅读](infra/systemd/pm-dashboard.service.md) |
| [`infra/systemd/pm-maintenance-status.service`](../../infra/systemd/pm-maintenance-status.service) | [逐文件阅读](infra/systemd/pm-maintenance-status.service.md) |
| [`infra/systemd/pm-maintenance-status.timer`](../../infra/systemd/pm-maintenance-status.timer) | [逐文件阅读](infra/systemd/pm-maintenance-status.timer.md) |
| [`infra/systemd/pm-marketdata.env.example`](../../infra/systemd/pm-marketdata.env.example) | [逐文件阅读](infra/systemd/pm-marketdata.env.example.md) |
| [`infra/systemd/pm-marketdata@.service`](../../infra/systemd/pm-marketdata@.service) | [逐文件阅读](infra/systemd/pm-marketdata@.service.md) |
| [`infra/systemd/pm-marketdata@crypto-hourly.service.d/recording-epoch-rollover.conf`](../../infra/systemd/pm-marketdata@crypto-hourly.service.d/recording-epoch-rollover.conf) | [逐文件阅读](infra/systemd/pm-marketdata@crypto-hourly.service.d/recording-epoch-rollover.conf.md) |
| [`infra/systemd/pm-recording-retention.env.example`](../../infra/systemd/pm-recording-retention.env.example) | [逐文件阅读](infra/systemd/pm-recording-retention.env.example.md) |
| [`infra/systemd/pm-recording-retention@.service`](../../infra/systemd/pm-recording-retention@.service) | [逐文件阅读](infra/systemd/pm-recording-retention@.service.md) |
| [`infra/systemd/pm-recording-retention@.timer`](../../infra/systemd/pm-recording-retention@.timer) | [逐文件阅读](infra/systemd/pm-recording-retention@.timer.md) |
| [`infra/systemd/pm-reference-audit.sysusers.conf`](../../infra/systemd/pm-reference-audit.sysusers.conf) | [逐文件阅读](infra/systemd/pm-reference-audit.sysusers.conf.md) |
| [`infra/systemd/pm-reference-evidence.tmpfiles.conf`](../../infra/systemd/pm-reference-evidence.tmpfiles.conf) | [逐文件阅读](infra/systemd/pm-reference-evidence.tmpfiles.conf.md) |
| [`infra/systemd/pm-validator.env.example`](../../infra/systemd/pm-validator.env.example) | [逐文件阅读](infra/systemd/pm-validator.env.example.md) |
| [`infra/systemd/pm-validator@.service`](../../infra/systemd/pm-validator@.service) | [逐文件阅读](infra/systemd/pm-validator@.service.md) |
| [`infra/test_deploy.sh`](../../infra/test_deploy.sh) | [逐文件阅读](infra/test_deploy.sh.md) |

## reference（1 个文件）

| 原文件 | 中文讲解 |
| --- | --- |
| [`reference/.gitkeep`](../../reference/.gitkeep) | [逐文件阅读](reference/.gitkeep.md) |
