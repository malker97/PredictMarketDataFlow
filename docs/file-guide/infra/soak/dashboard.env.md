# `infra/soak/dashboard.env`

源码：[dashboard.env](../../../../infra/soak/dashboard.env)，基线 `c676e9e`。

## 职责与关联

soak dashboard 的服务绑定、数据源、比较 freshness 与缓存/并发参数；health-snapshot 使用 profile 指定的 dashboard health endpoint，不直接 source 此文件。这里只讲仓库配置，不复制具体内网地址或声称当前监听。

## 主要类型与约束

| 字段 | 行为 |
|---|---|
| `PM_DASHBOARD_BIND` | 固定 VM 网络接口及端口；不是通用 localhost-only 安全保证，实际暴露面取决于主机防火墙/部署。 |
| `PM_DASHBOARD_SOURCE` | crypto-hourly catalog。 |
| `PM_DASHBOARD_REDIS_URL` | 本机 Redis 视图。 |
| `PM_DASHBOARD_CLOB_ENDPOINT` | 公共 CLOB REST 参考源。 |
| `PM_DASHBOARD_REQUEST_TIMEOUT_MS` | 15000ms请求超时。 |
| `PM_DASHBOARD_EXCHANGE_FRESHNESS_MS` | 8000ms交易所 freshness。 |
| `PM_DASHBOARD_PUBLICATION_FRESHNESS_MS` | 150000ms视图发布 freshness。 |
| `PM_DASHBOARD_RACE_WINDOW_MS` | 5000ms竞态窗口。 |
| `PM_DASHBOARD_CATALOG_CACHE_MS` | 30000ms catalog 缓存。 |
| `PM_DASHBOARD_COMPARISON_CACHE_MS` | 500ms比较缓存，非原始验收日志。 |
| `PM_DASHBOARD_MAX_COMPARISONS` | 最大并发比较8。 |

## 函数逐项说明

本文件无具名函数，仅环境赋值。字段由 dashboard 二进制消费，缓存不会替代 verdict 对 raw history 的独立核验。

## 阅读与验证提示

关联：[health-snapshot](health-snapshot.sh.md)、[profile](profile.sh.md)、[validator env](crypto-hourly-validator.env.md)，实现入口在 `crates/pm-dashboard/src`。可静态对照 freshness 单位及 `git diff --check`；本次未 curl、未连接 Redis、未启动 dashboard。
