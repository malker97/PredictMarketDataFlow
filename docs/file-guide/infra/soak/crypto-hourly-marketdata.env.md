# `infra/soak/crypto-hourly-marketdata.env`

源码：[crypto-hourly-marketdata.env](../../../../infra/soak/crypto-hourly-marketdata.env)，基线 `c676e9e`。

## 职责与关联

crypto-hourly producer 的 soak 参数集，供 marketdata 配置入口消费；它不是私密运行时 `.env`，也不是已加载配置的证明。与 validator 的 canonical evidence 根及 retirement 证明策略配套。

## 主要类型与约束

| 字段 | 作用与边界 |
|---|---|
| `PM_MD_REDIS_URL` | 指向本机 Redis，发布 catalog/top/snapshot/evidence；不是持久 raw 存储。 |
| `PM_MD_RECORDING_DIR` | `/var/lib/pm-reference-evidence`，raw/index/journal 专属根；该精确 canonical 拼写进入 evidence hints，须与 validator 一致，不能任意改成 symlink alias。 |
| `PM_MD_LOG_FORMAT` | compact 日志格式。 |
| `PM_MD_METRICS_SUMMARY_INTERVAL_SECS` | 300秒汇总 metrics。 |
| `PM_MD_REDIS_TOP_TTL_SECS` | 180秒 top 存活期，不等于 archive TTL。 |
| `PM_MD_REDIS_RETIRED_EVIDENCE_TTL_SECS` | 86400秒（24h）保留 retired evidence，支撑资产退役后独立核验；不是 storage archive GC 的保护时间配置。 |
| `PM_MD_REDIS_RETIRED_EVIDENCE_SETTLE_MS` | 30000ms退役证据 settle 窗口，给后续证据发布/读取留出稳定时间。 |
| `PM_MD_CRYPTO_SYMBOLS` | bitcoin,ethereum 两类币种；具体资产由 catalog 产生，非固定 asset ID。 |

## 函数逐项说明

本文件无具名函数，只有环境赋值及 canonical 路径注释；本身不创建文件或启动 producer。

## 阅读与验证提示

关联：[validator env](crypto-hourly-validator.env.md)、[continuity tests](tests/continuity.sh.md)，后者静态断言 evidence 根、24h TTL与30s settle。可用 `git diff --check` 检查编辑；未启动 marketdata 或连接 Redis，不推断在线资产数量。
