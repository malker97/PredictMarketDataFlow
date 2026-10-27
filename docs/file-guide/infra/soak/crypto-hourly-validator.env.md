# `infra/soak/crypto-hourly-validator.env`

源码：[crypto-hourly-validator.env](../../../../infra/soak/crypto-hourly-validator.env)，基线 `c676e9e`。

## 职责与关联

soak validator 的参数集，控制 catalog 轮询、Redis/REST 比较、raw validation 与 reference-fork 输出和独立证据工作预算。VM service 的 EnvironmentFile 在系统配置目录，仓库此文件是否已复制加载必须另行确认；不等同线上状态。

## 主要类型与约束

| 字段 | 含义 |
|---|---|
| `PM_VALIDATOR_CATALOG_SOURCE` | crypto-hourly catalog；不是静态资产名单。 |
| `PM_VALIDATOR_REDIS_URL` / `PM_VALIDATOR_CLOB_URL` | 本机 Redis 视图与公共 CLOB REST 参考，两个数据源独立比较。 |
| `PM_VALIDATOR_OUTPUT` / `PM_VALIDATOR_REFERENCE_FORK_OUTPUT` | VM soak 根内 validation/reference-fork 两个 JSONL；文档不复制用户身份，verdict 要求它们与同一 RUN 绑定。 |
| `PM_VALIDATOR_REFERENCE_EVIDENCE_DIR` | canonical `/var/lib/pm-reference-evidence`，必须与 producer hint 完全一致且预先配置读权限。 |
| `PM_VALIDATOR_REFERENCE_EVIDENCE_FRESHNESS_MS` | 90000ms gate/evidence freshness 预算。 |
| `PM_VALIDATOR_REFERENCE_FORK_MAX_PENDING` | 16个待处理 candidate 上限。 |
| `PM_VALIDATOR_REFERENCE_FORK_MAX_SCAN_BYTES` | 68719476736字节（64GiB）扫描预算，非无界读取许可。 |
| `PM_VALIDATOR_REFERENCE_FORK_RETRY_BASE_MS` / `...RETRY_MAX_MS` | 重试基准1000ms、上限60000ms。 |
| `PM_VALIDATOR_REFERENCE_FORK_MAX_PENDING_AGE_MS` | 43200000ms（12h）待处理最长年龄，不能与24h证据TTL混淆。 |
| `PM_VALIDATOR_REFERENCE_FORK_MAX_SCAN_ATTEMPTS` | 1次扫描尝试预算；诊断 PENDING 与终态判决需看实际 worker，不可凭配置声称必然成功。 |
| `PM_VALIDATOR_INTERVAL_MS` / `...SUMMARY_INTERVAL_MS` | 30000ms轮询、60000ms summary。 |
| `PM_VALIDATOR_MAX_RUN_SECS` | 108000秒（30h）运行上限，不是本脚本的24h通过门槛。 |
| `PM_VALIDATOR_EXCHANGE_FRESHNESS_MS` / `...PUBLICATION_FRESHNESS_MS` | 交易所时间8000ms、视图发布150000ms，两个时钟分别审查。 |
| `PM_VALIDATOR_RACE_WINDOW_MS` | 5000ms竞态容忍窗口。 |
| `PM_VALIDATOR_REDIS_TIMEOUT_MS` / `...REST_TIMEOUT_MS` | Redis 2000ms、REST 15000ms超时。 |

## 函数逐项说明

本文件无具名函数。解析/默认值/范围检查由 validator 二进制执行，配置本身不会写日志或请求服务。

## 阅读与验证提示

关联：[marketdata env](crypto-hourly-marketdata.env.md)、[validator unit](pm-soak-validator.service.md)、[verdict](soak-verdict.sh.md)、[continuity tests](tests/continuity.sh.md)。阅读二进制配置入口 `crates/pm-validator/src` 可追实际预算语义；本次未加载系统 EnvironmentFile、运行 validator 或连接服务。静态可核对两个 evidence 根、单位及 `git diff --check`。
