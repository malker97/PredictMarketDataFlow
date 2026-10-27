# `crates/pm-marketdata/examples/benchmark_recording_epoch_close.rs`

源码：[benchmark_recording_epoch_close.rs](../../../../../crates/pm-marketdata/examples/benchmark_recording_epoch_close.rs)，基线 `c676e9e`。

## 职责与关联

对比同一 raw/index/journal 工作负载的增量摘要封存与整读封存。每次进程只跑一种模式，使用独立临时 root，以 release 构建分别运行才有比较意义；它不是生产服务或 retention worker，不删除 closed 历史集合，但成功末尾会递归清理自己创建的临时根。本任务只解释，不运行 benchmark。

`incremental` 使用 raw/journal 的 create_epoch 独占新文件 API；`full` 使用可追加打开 API，使完成报告缺增量摘要，`close_with_writer_reports` 自然回退整读。两者最终都走 RecordingEpoch 生命周期和同一 close API，差异不靠另造“跳过校验”的 benchmark 分支。

## 主要类型与约束

- 输入位置参数 `[incremental|full] [raw-MiB]`，默认 incremental/64；超过两个参数或非法模式报错，大小 parse 为 u64，rows=MiB×128 checked 防溢出。每行 payload 8192 个 x，实际文件大小还包含 JSON 字段、index 和 journal，raw-MiB 不是精确磁盘字节预算。
- raw/journal 队列容量都是 64，raw 分段阈值 8 MiB。入队前等待 accepted-persisted<32，而不是 QueueFull 后重试，避免人为增加 raw gap_epoch 导致 index 字节不同。
- 随机 ID 用于临时 root 唯一性，证据 run 字符串固定 benchmark-recording-close，让清单 files 序列化摘要具可比性。before/after 都捕获默认 OrderBook，写的是 benchmark barrier，不代表真实盘口吞吐。
- 输出 JSON 包括 mode/rows/bytes/files/files_digest、close_ms、drain_and_close_ms、total_ms、CPU 秒、peak RSS、close_bulk_read_bytes 和 scope。files_digest 是对序列化文件清单再做 SHA-256，不是单一 raw 文件摘要。
- close_ms 只计 close_with_writer_reports，drain_and_close 含 journal/raw drain 与 close，总时长从 begin 前到 close；CPU/RSS 覆盖写入+关闭，cleanup 不计入。close_bulk_read_bytes 是按模式声明的逻辑整读量，不是 OS I/O 计数器。
- 文件刚写完，范围明确是 warm-cache 本地文件系统，不可推广为冷盘、生产磁盘压力或长期吞吐结果。resources 仅 cfg(unix) 实现，但 main 无非 Unix 替代，当前示例不具完整跨平台编译支持。

## 函数逐项说明

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
|---|---:|---|---|
| `resources`（Unix） <!-- source-fn: resources@15 --> | 15 | 无 → Result<(CPU秒,RSS字节),boxed Error> | getrusage(RUSAGE_SELF) 成功才 assume_init，失败返回 last_os_error；合计 user/system 秒和微秒，ru_maxrss 在 macOS 直接为字节、其他 Unix 乘 1024。u64 转换失败返回错，表示进程累计 CPU 和峰值 RSS，不是仅 close 阶段。 |
| `main` <!-- source-fn: main@38 --> | 38 | argv → async Result<()> | 两 worker Tokio runtime 中解析模式/规模，创建随机临时目录与 epoch，按模式打开 raw/journal；逐行节流写入 raw 和 barrier，先 shutdown/await journal，再 drop/await raw，传两个完成报告关闭。打印度量 JSON 后 remove_dir_all 自建 root；任一步 `?` 出错提前返回，临时根可能留存，没有 Drop 清理卫兵。 |

## 阅读与验证提示

- 关联：[封存与报告实现](../../../../../crates/pm-marketdata/src/recording_retention.rs)、[journal 写入](../../../../../crates/pm-marketdata/src/reference_evidence.rs)、[raw recorder](../../../../../crates/pm-marketdata/src/ws/io.rs)。本文件无测试/helper 之外的额外具名函数；循环中的匿名 map/闭包已在 main 行为内解释。
- 仅编译可用 `cargo check -p pm-marketdata --example benchmark_recording_epoch_close`（未执行）；实际运行会写相当数量文件并清理目录，本文不运行，也不将测量结果虚构成已取得的性能数字。
- 0 MiB 语法可通过并产生零行 workload；真实比较需明确工作量、构建 profile、宿主与缓存条件，不能把近零 workload 作为大录制封存优化证据。
