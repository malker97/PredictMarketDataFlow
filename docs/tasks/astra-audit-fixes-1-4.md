# Astra 审计项 1–4：恢复约束、WS 入站校验与 Redis 调度

修复基线：`8e6c0589e90676ef9696571633813b4c01944d10`。本记录只覆盖审计 1–4；不代表审计其余发现已解决，也不改变历史线上验收结论。

## 修复内容

| 审计项 | 变更 | 保留的约束 |
| --- | --- | --- |
| 1：fresh-session snapshot 清掉 tick fence | fresh depth root 不再清除已观察的 tick fence；验证成功后才完成恢复。 | `S<T` 拒绝；`S==T` 必须 wire-exact；更晚且 hash 验证通过的 snapshot 可覆盖旧 tick。 |
| 2：Pending 失败后丢失新 full-book 下界 | Pending 失败、Dirty、Resyncing 拒绝 live book 时，记录匹配且可排序的 timestamp/hash 下界；最终恢复结果也必须覆盖它。 | foreign/旧时间/不可比较输入不污染下界；保留可证明的 buffer；RecoveryToken CAS 和失败候选事务边界不变。 |
| 3：无效结构保留可信簿并续 WS 活性 | known malformed event 按完整 asset scope、market、全局的顺序建立 barrier；活性由 typed decode 判定。 | 明确未订阅目标不扩大故障；PONG/empty batch、合法但语义拒绝或 mapping miss 保留活性；mixed batch 全部处理。 |
| 4：持续 overflow 饿死 Redis 维护 | 每轮有界消费普通 channel、检查全部到期 timer；成功发布后继续 archive/health 工作，而非直接跳过。 | epoch/revision CAS、Ready gate、冻结归档字节、失败退避与有界关闭不变。 |

生产文件：

- `crates/pm-orderbook/src/lib.rs`
- `crates/pm-marketdata/src/ws/{io.rs,protocol.rs}`
- `crates/pm-marketdata/src/redis.rs`

没有新增依赖。`Synced`、source `Ready`、archive `SEALED`、reference proof 有效、正式 soak 通过仍是不同结论。

## 回归与复核

实现组先验证原始反例失败，再验证修复通过。额外入口回归也在缺少订单簿修复的 `46da665` 树上确认失败、在整合树上通过：

- `audit_recovery_fresh_dump_must_cover_current_session_tick_fence`：重连后的 tick 与 full dump 时间/精度冲突，恢复请求携带当前 generation/token，后续正确 dump 仍可使用保留的 fresh authority。
- `audit_recovery_pending_ws_book_floor_survives_rest_worker_retry`：Pending310 收到 full book400 后，REST310 即使自身 hash 正确也不能恢复；worker 重试到400，兄弟资产不受影响。
- WS 回归覆盖无目标/部分目标 malformed 消息、30秒 deadline、mixed batch、mapping miss、合法控制消息及语义拒绝。
- Redis 回归在噪声仍运行时检查普通 channel、静默资产续期、health、checkpoint retry 和 settled archive/frozen retry 的进展，而不是等噪声停止。

三个只读复核分别检查订单簿、WS、Redis，未发现已确认阻塞问题。实现与复核均使用 Astra；复核是同模型独立上下文，不是跨模型独立验证。

## 推送前验证结果

| 检查 | 结果 |
| --- | --- |
| macOS 与隔离 Linux：`cargo build/test --workspace --all-targets --locked --offline` | 各 512 passed、0 failed、1 ignored；24组。 |
| 两环境 strict Clippy 与 fmt | 通过。 |
| 显式启用真实 Redis integration | 一次性、仅 loopback 暴露的 Redis7 容器：1 passed、0 failed、0 ignored，含只读 ACL 检查。 |
| 前端 | 两环境各11项通过。 |
| Python | 两环境各14项 AWS、5项 soak-profile 及 storage fixtures 通过。 |
| Shell | 两环境的 maintenance、evidence collection、deploy、continuity（VM/AWS）通过。 |

首次并行检查遇到两项验证环境问题：只读 Linux 源码挂载不允许 fixture 创建临时目录；原有 continuity 测试的定时修改未落入预期窗口。保留失败日志后，改用可写隔离副本并串行重跑通过；未改动这些测试或放宽证据断言。

## CI、部署与未完成事项

新增 [Validation workflow](../../.github/workflows/validation.yml)，在 push/PR 上执行上述构建、测试、质量门禁和 Redis7 service 集成测试。Redis 测试日志必须明确包含 `1 passed; 0 failed; 0 ignored`，避免默认忽略或零测试造成假绿。

本节记录的是推送前本地结果。远端 CI 结论必须绑定实际推送 SHA 的 Actions run，不能由本地通过推断。

工作流仅有只读仓库权限，不部署或重启生产服务。本次未做生产部署、正式24小时 soak，也未把短时 overflow fake 当作真实 TTL 删除/长期负载验证。

审计其余发现，以及 [T3.5o](T3.5o-formal-window-readiness.md) 中的 composite recovery root / 旧 root 精确归档限制仍留待后续处理；不得通过弱化 proof gate 宣称解决。
