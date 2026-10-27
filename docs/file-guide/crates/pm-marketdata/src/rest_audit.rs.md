# `crates/pm-marketdata/src/rest_audit.rs`

源码：[rest_audit.rs](../../../../../crates/pm-marketdata/src/rest_audit.rs)；基线：`c676e9e`。

## 职责与关联

本文件实现低速、单任务、轮询当前已验证订单簿的 REST 审计器，不把网络比较塞进 WS 热路径。它不是直接用 REST 覆盖本地簿，而是验证参考响应、判断旧参考/精确一致/已知 WS 前缀，最后用两个分隔开的相同样本证明持续差异，CAS 标脏并交给受控恢复器。

`src/main.rs` 使用与 WS/ResyncWorker 相同的 books、connection、录制流、metrics 和可选 Redis hook，并注入共享 `RestRequestPacer`。确认差异后，较新的 REST 参考只投递 `ResyncRequest`；未知的同时间戳冲突额外投递带类型原因及 verified-root floor 的 `TargetRefreshRequest`，由目标刷新协调器获取 fresh snapshot，而非强制整个 WS 重连。

## 主要类型与约束

- `RestAuditConfig` 默认全局每 1 秒选择一个资产，确认间隔 5 秒；两者不能为零。单任务在一个 tick 最多启动一个 REST，请求处理慢时采用 `MissedTickBehavior::Delay`，不追赶补发一串过期 tick。
- `AuditCapture` 保留 asset、market、本地时间戳/verified hash、完整 `ConnectionSession` 和整个 `OrderBook` 克隆。有效性判断不是仅比较 hash：要求连接 session 与完整 book 都未变化。
- `AuditCandidate` 保存 capture、完整类型化 REST reference 与首样本通过检查的 Tokio `Instant`。同一资产只有一个候选，不同资产独立确认。
- **confirmation clock** 从第一个可信且仍当前的差异响应处理时开始，后续相同 capture/reference 但尚未满间隔，只记 inconclusive，**不得重写 first_seen**。capture 或 reference 变化会重建候选；无可选健康资产清空全部候选，移出目录的资产按 tick 剔除。
- `trusted_reference` 要求 asset/market 匹配、非空且可重算相等的 summary hash、可比较时间戳、每侧无重复数值价格；响应 JSON 能解码不等于可信参考。
- 旧时间戳 REST 不能回滚；相同 timestamp/hash 为 exact；相同 timestamp、但 hash 已证明是当前 WS hash 链先前状态时为 reference_stale。衍生批次前缀证明有有效期，过期后不再豁免持续冲突。
- `RestAuditReport` 累计 checked/exact/reference_stale/inconclusive/persistent_mismatch/repair_requested/obsolete/failures。persistent_mismatch 在最终 CAS 前增加，不意味着命令一定送达；repair_requested 仅在必需通道全部投递成功时增加。
- fail-closed 提交先把当前健康簿标为持续 REST 差异并建立 reference barrier，再发恢复命令；队列满/关闭不撤销 Dirty。同时间戳冲突需要 resync 与 target 两条通道都成功，较新参考只需 resync。
- 原始录制失败增加 failures、为全部参考证据加 barrier 并请求 Redis full resync，但仍继续业务审计判断；本实现不因一次录制失败立即退出，也不会因网络失败自行恢复健康状态。

## 函数逐项说明

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
| --- | --- | --- | --- |
| `RestAuditConfig::default` <!-- source-fn: default@40 --> | 40 | 无 → 配置 | 设置 1 秒选择间隔与 5 秒确认间隔；前者为全局选样节拍而非每资产一秒，资产多时同资产自然采样更稀疏。 |
| `RestAuditConfig::validate` <!-- source-fn: validate@49 --> | 49 | self → `Result<Self, RestAuditConfigError>` | 拒绝零 interval 和零 confirmation_interval，分别返回 ZeroInterval/ZeroConfirmationInterval；成功原样返回配置，不约束两者大小关系。 |
| `RestAuditRecoveryChannels::new` <!-- source-fn: new@119 --> | 119 | 无界 resync sender、bounded target sender → bundle | 将两种受控恢复入口打包供构造器使用；仅保存 handle，不发送、不创建新网络任务。 |
| `RestAuditWorker::new` <!-- source-fn: new@152 --> | 152 | client、共享簿/连接、通道、录制器、pacer、配置 → 构造结果 | 验证配置后保存共享依赖，建立默认指标、空候选表与零 cursor；不调用 REST、不标脏，也不自行构建另一个速率预算。 |
| `RestAuditWorker::with_metrics` <!-- source-fn: with_metrics@179 --> | 179 | self、metrics → self | 替换默认指标句柄，让审计计数接入进程统一 registry；不更改 report 或候选历史。 |
| `RestAuditWorker::with_redis_publisher` <!-- source-fn: with_redis_publisher@186 --> | 186 | self、publisher → self | 装入可选非阻塞物化视图通知器；后续标脏和录制断档可触发通知，安装本身无 I/O。 |
| `RestAuditWorker::run` <!-- source-fn: run@192 --> | 192 | self、shutdown watch → 异步 `RestAuditReport` | 若初始已 shutdown 立即返回空报告，否则用 Delay ticker 逐次 prune/round-robin/audit，首 tick 可立即就绪；无可捕获簿时清空候选。内外两层 select 均响应 shutdown=true 或发送端关闭，可取消在途 audit future 并返回已累计报告；false 通知也会结束本次内层等待而进入下一轮。 |
| `RestAuditWorker::prune_candidates` <!-- source-fn: prune_candidates@225 --> | 225 | 可变 worker → 无 | 读取当前资产目录并保留仍存在的候选，使用 BTreeSet 做成员检查；只因资产消失剔除，不在此比较 book/session 或增加 obsolete。 |
| `RestAuditWorker::next_capture` <!-- source-fn: next_capture@236 --> | 236 | 可变 worker → `Option<AuditCapture>` | 要求连接已连接且订阅，筛选 verified_view 可读资产，以 cursor 对当前列表取模轮询并 wrapping_add；克隆选定 book，读取 verified hash 和 timestamp，任一步缺失即 None，不写簿。 |
| `RestAuditWorker::audit_capture` <!-- source-fn: audit_capture@263 --> | 263 | capture、可变报告 → 异步 `()` | checked 后等待共享 pacer，在 ingress fence 内取 REST、录制并校验可信度；过期 capture 清候选记 obsolete，旧参考/精确一致/可证明前缀分别分类并清候选。其余差异以完整 capture/reference 比较，首样本建候选，相同早期重复只记 inconclusive 保持原 first_seen，达到确认间隔才移除候选、记 persistent 并尝试 commit；网络/语义错误记 failure 返回，不在该分支清除既有候选。 |
| `RestAuditWorker::commit_mismatch` <!-- source-fn: commit_mismatch@407 --> | 407 | capture、reference、时间序、可变报告 → `()` | 连接锁内复核完整 session，簿写锁内要求整个 book 未变且 mark_persistent_rest_mismatch 成功，取得新 token 并写 reference barrier；失配只记 obsolete。解锁后通知 Redis、构造 PersistentRestAudit resync；同时间戳再 try_send 带 VerifiedRoot floor 的目标刷新，分别处理投递失败，只有全部必需发送成功才记 repair_requested，失败仍保持 Dirty 和本地原档位。 |
| `RestAuditWorker::capture_is_current` <!-- source-fn: capture_is_current@551 --> | 551 | capture 引用 → bool | 先检查恢复许可和完整 session 相等，再比较当前映射中的完整 OrderBook 与捕获副本；只读，不用 timestamp/hash 相同替代完整 CAS。 |
| `RestAuditWorker::record_payload` <!-- source-fn: record_payload@560 --> | 560 | capture、payload、可变报告 → `()` | 以本地接收微秒和 RestBook kind 录制 raw JSON；hook 失败时记录制错误及 failure、全簿 reference barrier，并可请求 Redis full resync，记录 warn 后继续调用方判断。 |
| `RestAuditWorker::record_inconclusive` <!-- source-fn: record_inconclusive@593 --> | 593 | 可变报告 → `()` | 饱和增加 inconclusive 并同步 RestAuditInconclusive 指标；不增删候选、不推进确认时钟。 |
| `RestAuditWorker::record_obsolete` <!-- source-fn: record_obsolete@598 --> | 598 | 报告、capture、静态/借用原因 → `()` | 饱和增加 obsolete、更新指标，并输出资产/market 和失效原因日志；本身不从 candidates 删除，清理由具体调用点决定。 |
| `RestAuditWorker::record_failure` <!-- source-fn: record_failure@612 --> | 612 | 可变报告 → `()` | 饱和增加 failures 和统一指标；运输、语义、录制及通道错误共用此总计，因此一轮可能贡献多个 failure。 |
| `trusted_reference` <!-- source-fn: trusted_reference@618 --> | 618 | capture 引用、拥有 REST snapshot → `Result<OrderBookResponse, String>` | 顺序检查映射、hash 非空、summary hash 计算及相等、时间可比、各侧重复数值价格，失败给具体字符串；通过则原样返回参考，不改本地簿，也不把更旧参考认作可安装。 |
| `has_duplicate_prices` <!-- source-fn: has_duplicate_prices@651 --> | 651 | 一侧档位切片 → bool | 将 Price 放进 BTreeSet，任一数值价格重复即 true；只比较 price，不因 size 不同容许同价重复，也不跨 bid/ask 两侧混合判重。 |
| `receive_timestamp_us` <!-- source-fn: receive_timestamp_us@656 --> | 656 | 系统时钟 → u64 微秒 | 将 Unix epoch 后墙钟转换为录制接收时间，时钟在 epoch 前回退零，u64 转换溢出饱和；与候选使用的 Tokio 单调确认时钟严格分开。 |

## 阅读与验证提示

- 先读 `tests/rest_audit.rs` 的默认确认截止时间、前缀过期和 same-timestamp target refresh 回归，再看 `resync.rs` 的 token/generation 应用边界、`target_refresh.rs` 的 fresh snapshot 仲裁及 `ws/protocol.rs` 的请求类型。
- `src/main.rs` 负责共享 REST pacer 与关闭 watch 的接线；此文件没有自带内嵌测试，共 19 个具名函数，测试在独立 integration 文件。
- 可本地验证（此文档任务未运行）：`cargo test -p pm-marketdata --test rest_audit`、`cargo test -p pm-marketdata --test resync_worker`、`git diff --check`。
- 确认要求两个相同观察，不要求中间每个 tick 都成功；REST/语义失败分支保留既有候选。审计在 pacer 等待后未再次检查连接便发请求，但应用决策前完整 CAS 会拒绝旧 session；“不安装旧证据”不等于“任何断线竞争都不会发出网络请求”。
