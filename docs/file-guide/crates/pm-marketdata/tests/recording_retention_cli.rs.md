# `crates/pm-marketdata/tests/recording_retention_cli.rs`

源码：[recording_retention_cli.rs](../../../../../crates/pm-marketdata/tests/recording_retention_cli.rs)，基线 `c676e9e`。

## 职责与关联

从进程边界验证 `pm-recording-retention` 的 dry-run 计划、外部 status 原子输出、危险 status 预验和 apply 未解决压力的失败退出码。与库内注入容量测试不同，这里经 `CARGO_BIN_EXE_pm-recording-retention` 启动真正构建出的 CLI，fixture 在测试专属目录内；本文件是集成测试而非服务代码。本次文档工作不执行这些测试，以免间接执行 retention。

## 主要类型与约束

- `TestRoot {base,path,status}`：base 在当前 checkout 的 target/retention-cli-tests 下，path=evidence、status=status，确保 status 在 evidence root 外但仍由同一 fixture 清理。PID、纳秒和 AtomicU64 序号组合避免并发冲突。
- `write_epoch_files` 写基础 raw、raw index、reference journal 三个换行 JSON 文件。它们可供文件封存测试，不包含实际 raw offset/因果 lineage 的完整语义证据，测试不证明离线业务重放正确。
- 首测试依赖宿主真实 df 与默认 hard 水位：它并非完全注入磁盘环境的确定性测试。Unix pressure 测试则创建一个本地 fake df 并仅对该子进程修改 PATH，使容量固定 75%；不会安装系统 df 或修改全局 PATH。
- apply 场景设置 min_closed_age=86400，最新 closed 在高压下也不可删除；pressure_target_reached=false 是应失败退出的健康信号，不是放松安全保护的授权。no_progress=false，因为根本没有尝试删除。

## 函数逐项说明

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
|---|---:|---|---|
| `dry_run_cli_reports_plan_without_touching_active_or_legacy_files` <!-- source-fn: dry_run_cli_reports_plan_without_touching_active_or_legacy_files@10 --> | 10 | 无 → () | 创建一个 closed、一个租约 active 和根级 legacy，以 1-byte budget 运行 CLI dry-run 并写外部 status。要求退出成功、stdout 与落盘报告相同、计划一个但删除零，active/legacy 计数及三类文件保留；失败断言或 fixture I/O unwrap 会 panic。 |
| `cli_rejects_status_target_inside_evidence_root_before_scanning` <!-- source-fn: cli_rejects_status_target_inside_evidence_root_before_scanning@56 --> | 56 | 无 → () | 把 root marker 当 status 目标启动 dry-run；断言非零退出和 unsafe status 文案，marker 字节逐一不变，验证预验发生在保留流程前而不是事后覆盖。 |
| `cli_apply_reports_unmet_pressure_and_protects_the_minimum_closed_age`（Unix） <!-- source-fn: cli_apply_reports_unmet_pressure_and_protects_the_minimum_closed_age@83 --> | 83 | 无 → () | 封存 recent epoch，写并 chmod fixture 的 fake df 输出 75% 用量，经子进程 PATH 注入后 apply+最小年龄一天。断言退出失败、pressure 触发未达 low、protected_recent=1、eligible/deleted=0、原 raw 仍在；该测试实际不应删该 epoch。 |
| `write_epoch_files` <!-- source-fn: write_epoch_files@125 --> | 125 | &RecordingEpoch → () | 根据公开路径 API 写 raw、`raw.index.jsonl` 和 journal 的 `{}`+换行，满足封存所需角色与尾部边界；创建/写入失败直接 unwrap panic。 |
| `TestRoot::new` <!-- source-fn: new@146 --> | 146 | 无 → TestRoot | 用 cwd/target/retention-cli-tests 和唯一后缀建立 base，create_dir_all evidence 后 create_dir status，返回三个路径。它写本地测试目录，不读取生产 data 或配置。 |
| `Drop for TestRoot::drop` <!-- source-fn: drop@170 --> | 170 | mutable self → () | 尽力 remove_dir_all 自己的 base，包括 fake df、evidence、status；忽略清理错误，不波及其他 fixture 根。 |

## 阅读与验证提示

- 对照 [CLI 源码](../../../../../crates/pm-marketdata/src/bin/pm-recording-retention.rs) 的预验/退出码和 [库实现](../../../../../crates/pm-marketdata/src/recording_retention.rs) 的 min_closed_age、root marker 及 status 边界。
- 可由父代理在隔离开发环境选择 `cargo test -p pm-marketdata --test recording_retention_cli`；它会执行 CLI，本文档任务只列命令不运行。没有覆盖全部 CLI parse 错误、跨 source status 身份或所有恢复崩溃点，不能把三项测试说成完整保留安全证明。
