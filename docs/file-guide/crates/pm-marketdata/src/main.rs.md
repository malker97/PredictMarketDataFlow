# `crates/pm-marketdata/src/main.rs`

源码：[main.rs](../../../../../crates/pm-marketdata/src/main.rs)，基线 `c676e9e`。

## 职责与关联

`pm-marketdata` 二进制入口：解析 CLI、加载脱敏配置、离线/在线配置检查，或组装发现、主 WS、REST 恢复、隔离 target refresh、审计、Redis、指标和证据 writer。这里负责进程任务生命周期与退出错误聚合，不实现盘口验证算法。

## 主要类型与约束

- `BoxError` 统一跨任务可发送错误；`MainError` 包装文本。`Cli` 保存 config_path/check_config/offline/help；`StopReason` 区分信号、注册失败和各关键组件提前结束。
- CLI 只有 `--config PATH`/`--config=PATH`、`--check-config`、`--offline`、`-h/--help`；config 不可重复，offline 仅配 check-config。值优先级由 `DaemonConfig::load` 决定。
- 无参数即 daemon；检查模式构造组件但不开主 WS、不运行 recorder/publisher。offline 连 Gamma 也不请求；非 offline **只请求并解析第一页**，不证明全分页、币种白名单或 Redis 可连通。
- resync 使用无界请求通道；主 WS command 和 target-refresh 通道各容量 32，发现更新容量 8；健康和停止通知用 watch。REST 审计与 resync 共用 `RestRequestPacer`。

### 启动与录制 epoch

先构造指标/Gamma/CLOB/可选 Redis 客户端，生成 producer run id，`RecordingEpoch::begin` 建立来源 epoch，再启动带字节轮转参数的 raw recorder 和 reference journal。run id 同时用于证据与 Redis producer 身份。构建 WS 共享簿/连接状态后，挂 journal、resync、健康和可选 publisher；随后构建 target/resync/audit/发现。

启动 metrics logger、resync、target refresh、REST audit、主 WS、发现任务。监督循环转发成功发现 diff；失败发现只更新健康。发现/WS/audit/target 提前完成可立即触发停机，resync/publisher 在健康 tick 检查，metrics logger 不在主监督分支中。主 raw recorder 句柄刻意保留为 liveness guard。

一个 `run_daemon` 生命周期只有一个 `RecordingEpoch::begin`，**没有按市场到期、发现周期或时钟在运行中创建新 epoch**。raw 文件按 `recording_rotation_bytes` 分段的实现位于 WS 录制模块；重启下一次调用才建立下一 epoch。不要混淆录制 epoch、主 WS connection generation 和市场集合更新。

### 有序停机与持久化边界

1. 丢发现接收端并 join；该关闭导致 runner 的预期终止错误不算失败。
2. 通知审计停止并 join，防止继续投递恢复请求。
3. 给主 WS 发 Shutdown，等待 best-effort close 后 join。
4. 丢最后 resync sender，等待队列及 in-flight 恢复排空。
5. 丢 target-refresh sender，排空隔离会话。
6. 停 metrics logger，发送最终真实健康快照；丢 publisher handle 并等待发布/退休归档 drain。此时 raw/journal writer **仍活着**，归档可等待 settle 并建立 durable fence。
7. 关闭并 join journal，然后丢 raw recorder guard 并 join raw writer。
8. 两个 writer 均成功 flush 后才用 writer reports 关闭 epoch manifest；任一证据 flush 失败不关闭 epoch。其他组件曾报错但证据 flush 成功时仍会尝试关 epoch，最后统一返回聚合错误。

正常配置检查或成功信号停机退出 0；配置、构建、提前退出、join、drain、flush、epoch close 等错误退出 1。这里没有强制退出计时器；停机可能等待组件已有请求/队列完成。

## 函数逐项说明

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
|---|---:|---|---|
| `MainError::fmt` <!-- source-fn: fmt@31 --> | 31 | 错误、formatter → 格式结果 | 写出保存文本并传播格式化错误。 |
| `main` <!-- source-fn: main@59 --> | 59 | 进程环境 → ExitCode | Tokio 入口运行 `try_main`；失败向 stderr 输出错误并返回 FAILURE，不直接 panic。 |
| `try_main` <!-- source-fn: try_main@69 --> | 69 | 无显式参数 → `Result<()>` | 解析进程参数，help 提前返回；加载配置、初始化 tracing、记录脱敏有效配置，然后选择检查或 daemon。任一步失败向上返回。 |
| `parse_cli` <!-- source-fn: parse_cli@92 --> | 92 | OsString 迭代器 → Cli 或错误 | 跳过程序名，消费选项和值；选项非 UTF-8、未知参数、缺值、重复 config 或错误 offline 组合均失败。独立 `--config` 的路径值直接保留 OsString，不同于 `--config=` 的 UTF-8 文本路径。 |
| `print_help` <!-- source-fn: print_help@142 --> | 142 | 无 → `()` | 向 stdout 打印用法、配置覆盖说明及退出码，无业务 IO。 |
| `check_config` <!-- source-fn: check_config@163 --> | 163 | 配置、offline → `Result<()>` | 构造并校验各组件与共享 REST pacer，输出配置及来源 slug 规则；在线模式仅发 Gamma 首页面请求，统计纯筛选结果，offline 不尝试网络。不会验证 Redis 网络连通或录制目录写权限。 |
| `run_daemon` <!-- source-fn: run_daemon@256 --> | 256 | 配置 → `Result<()>` | 按上述启动、监督、停机顺序组织全部任务与证据；发现成功转 WS diff，定期评估健康，聚合异常后统一失败。原始/因果 writer 成功关闭是 epoch close 的必要条件。 |
| `fail_after_evidence_setup` <!-- source-fn: fail_after_evidence_setup@763 --> | 763 | journal/raw 句柄及任务、主错误 → 泛型错误结果 | 启动失败时先关闭/join journal，再丢 raw 句柄并 join writer；将补充 flush/join 错误拼入主错误，不伪造成功关闭 epoch。 |
| `fail_after_recorder_setup` <!-- source-fn: fail_after_recorder_setup@794 --> | 794 | raw 句柄/任务、主错误 → 泛型错误结果 | journal 尚未建成时释放 recorder 并等待最终 flush，保留主失败并附带 writer 错误。 |
| `report_runtime_health` <!-- source-fn: report_runtime_health@810 --> | 810 | 发现/WS 状态、共享簿、策略、来源、可选发布器 → `()` | 短暂读锁计算健康，有 publisher 则排队报告，关闭通道发 warning；JSON 序列化成功记 info，失败只 warning，不直接终止 daemon。 |
| `collect_discovery_outcome` <!-- source-fn: collect_discovery_outcome@851 --> | 851 | 可选嵌套 join 结果、提前标记、错误列表 → `()` | 正常停机的 UpdateReceiverDropped 被接受；提前结束、业务错误、join 错误或缺结果追加到聚合列表。 |
| `collect_ws_outcome` <!-- source-fn: collect_ws_outcome@868 --> | 868 | 可选 WS join 结果、提前标记、错误列表 → `()` | 仅非提前的成功完成是正常；其他路径追加具体错误，不中断后续 flush。 |
| `log_resync_report` <!-- source-fn: log_resync_report@886 --> | 886 | resync 报告、来源 → `()` | 记录接收、去重、REST 尝试/失败、恢复与 target 升级等排空统计，不更改报告。 |
| `log_target_refresh_report` <!-- source-fn: log_target_refresh_report@915 --> | 915 | target 报告、来源 → `()` | 记录请求、成功、stale、delivery_failed 的停机总计。 |
| `log_rest_audit_report` <!-- source-fn: log_rest_audit_report@928 --> | 928 | 审计报告、来源 → `()` | 输出检查、exact、stale、持续分歧、修复、obsolete 和失败数量。 |
| `log_publisher_report` <!-- source-fn: log_publisher_report@945 --> | 945 | 发布报告、来源 → `()` | 输出发布成功/失败及待排空意图/归档数量和 drain_incomplete；是否作为退出错误由调用者判断。 |
| `initial_ws_health` <!-- source-fn: initial_ws_health@961 --> | 961 | 无 → ConnectionHealth | 返回未连接、未订阅、不稳定、零失败且无重试延迟的初始 watch 值。 |
| `shutdown_signal`（Unix） <!-- source-fn: shutdown_signal@972 --> | 972 | 无 → 信号名称或 IO 错误 | 注册 SIGTERM 并与 ctrl_c 竞争，返回 SIGINT/SIGTERM；注册或 ctrl_c 错误传播。 |
| `shutdown_signal`（非 Unix） <!-- source-fn: shutdown_signal@984 --> | 984 | 无 → 信号名称或 IO 错误 | 只等待 ctrl_c，成功返回 SIGINT；与 Unix 实现互斥编译。 |
| `boxed_error` <!-- source-fn: boxed_error@989 --> | 989 | 可转字符串 → BoxError | 包装为 MainError，使文本错误适配统一返回类型。 |

### 内嵌测试

测试均无参数、返回 `()`，断言不符时 panic，不运行 daemon 或连服务。

| 函数 | 行号 | 具体验证 |
|---|---:|---|
| `cli_accepts_offline_config_check` <!-- source-fn: cli_accepts_offline_config_check@998 --> | 998 | 参数数组解析后 config/check/offline/help 四字段与期望一致。 |
| `cli_rejects_offline_daemon_mode` <!-- source-fn: cli_rejects_offline_daemon_mode@1019 --> | 1019 | 单独 offline 被拒绝，错误包含组合限制。 |
| `graceful_shutdown_drains_publisher_before_closing_evidence_writers` <!-- source-fn: graceful_shutdown_drains_publisher_before_closing_evidence_writers@1028 --> | 1028 | `include_str!` 检查源码阶段注释和 `drop(recorder)` 的相对位置，保护 publisher→journal→raw 的顺序；这是文本顺序测试，不是端到端 drain 证明。 |

## 阅读与验证提示

优先阅读 `config.rs`、`runner.rs`、`ws`、`recording_retention.rs`、`reference_evidence.rs` 与 Redis 归档实现。可列出 `cargo test -p pm-marketdata --bin pm-marketdata`；配置检查可用 `cargo run -p pm-marketdata --bin pm-marketdata -- --check-config --offline`。本页不将历史事故、部署状态或测试通过等同于当前在线服务健康；本次文档任务未运行 daemon。
