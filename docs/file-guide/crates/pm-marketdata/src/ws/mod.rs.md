# `crates/pm-marketdata/src/ws/mod.rs`

源码：[mod.rs](../../../../../../crates/pm-marketdata/src/ws/mod.rs)，基线 `c676e9e`。

## 职责与关联

market-channel WebSocket 子系统的模块边界。`pm-marketdata/src/lib.rs` 再导出这里的公共接口；实际状态转换在 `protocol.rs`、多资产账本及证据在 `book_set.rs`、异步网络驱动和 raw recording 在 `io.rs`。本文件不是启动入口，不会建连、启动 writer 或执行测试。

## 主要类型与约束

- 三个私有子模块 `book_set`、`io`、`protocol` 通过选择性 `pub use` 对外暴露，不公开内部实现模块。
- `BookSet`/`SharedBookSet` 对应一组资产账本及共享锁；`MarketWsProtocol` 负责订阅、事件分流、dirty/resync、backoff 和证据意图。
- `WsTransport` 是可替换网络边界，`TungsteniteTransport` 是生产适配器；`MarketWsClient` 在其上驱动连接和定时器。测试可替换 transport，不依赖真实 WebSocket。
- recording、latency 的 trait 与 noop 实现一并导出；`AsyncJsonlRecorder` 提供有界后台写入。`DEFAULT_RECORDING_ROTATION_BYTES` 只规定默认分段大小。
- connection session、target refresh cause/floor/request、resync trigger/request、frame report/disposition 都从协议层导出；generation gate 与共享 book 供 REST 恢复使用。
- `RetiredReferenceAsset` 仅 `pub(crate)`：只供 crate 内发布退休前冻结证据，不让外部调用者复活退休账本。
- endpoint 与 rollback-stall 阈值是实现常量，不代表部署或当前在线连接状态。

## 函数逐项说明

本文件无具名函数，无 trait impl、内嵌测试或顶层可执行逻辑；全部 26 行为模块声明、说明和再导出。

## 阅读与验证提示

按 `io.rs` → `protocol.rs` → `book_set.rs` 阅读接收链路；反向阅读可追踪 dirty 状态如何生成 resync 请求。重点结合 `crates/pm-marketdata/tests/ws_client.rs` 与 `crates/pm-marketdata/src/resync.rs`，不要把 Redis publication intent 当已经完成的 Redis I/O。

可用本地命令：`cargo test -p pm-marketdata --test ws_client`。本页为静态源码讲解，不声称已运行测试或访问生产服务。
