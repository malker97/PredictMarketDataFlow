# 2026-09-08 — 候选契约、证明定位与恢复维护

本轮执行用户明确授权的修复、双机发布与新严格24h。应用源码为 `4d1ec60`；旧2026-09-06窗口已在30h关闭，最终15 UNRESOLVED、0成功reconciliation，仍然失败。旧归档和本地首次24h/最终30h审计保留。

| 任务 | 修复 | 主分支提交 |
|---|---|---|
| T3.1m | 缺定位候选纳入原生consumer，合法null仍REVIEW，非法配对拒绝 | 67eca44 |
| T3.1n | 定位失败原因、PENDING诊断及终态最后失败原因；真实serializer省略字段契约 | 2d44c1b |
| T2.3q | 正常已验证WS全快照沿用完整lineage，独立manifest3端到端回归 | 98555c2 |
| T2.3e | fresh-session一次性权限仅在锁内验证应用成功后消费 | 0bcd308 |
| T3.1o | 原始原子读、有效退休墓碑、catalog/producer多读验证退市交接 | c4148f9 |
| T3.1o follow-up | Rust/Python整数边界一致，实际EVAL_RO及只读ACL smoke | b0e91ce |
| T2.3r | 新受控epoch用已持久化writer摘要收尾；legacy和独立proof保留全读 | 1e6bd41 |
| T3.4j | VM/AWS显式profile，AWS原生检查器及资源限额，归档前停checker | 4d1ec60 |

Mac和隔离Linux各四Cargo门禁通过，491 passed/0 failed/1既有ignored。真实Redis7、双profile native契约、外围脚本与Node11/11通过；同一录制回放39912/34/3822/0。Linux amd64四程序已构建、ELF及入口验证，最高GLIBC需求2.34，VM现场2.39。

发布包 `data/maintenance-20260908/polymarket-20260908T070742Z-4d1ec60.tar.gz`，69个payload文件，SHA256 `b6a0096cfec7c0dd286f1c4b372628cfbd11f68fc2ae9b8d897073e98ecd5a32`。安装脚本经独立复核，保留既有env与retention --apply；不重跑会重写journald/logrotate的storage初始化。部署卡见 [T3.5l](tasks/T3.5l-recovery-contract-dual-host-rollout.md)。

2026-09-08 07:44 UTC：两机均已安装4d1ec60。VM短canary12round/288checks通过；随后独立正式run1788852241742-1221662在主WS断线后出现4资产snapshot rollback持续Dirty，严格窗口已失败。AWS未绑定warmup36round/864checks、DRIFT/UNAVAILABLE0，但latest16/24，未启动正式24h。运行身份与下一步见HANDOFF及T3.5l。

原始causal journal已证明：07:35:21先全24资产main_ws_disconnected，再新generation初始24book，恢复17/24；不是普通Synced旧snapshot触发。两只ETH随后有新session增量Y以及只落后1ms的新REST seedS，S远高于断线前floorZ，独立重建完整SHA匹配但线上仍Dirty；正在对既有resync invalidation/floor边界做native Rust复现，尚未实施或宣称新的恢复修复。没有新增自动heartbeat，也不能继续等待把已有失败窗口变成合格。

## 验收边界

不降低snapshot rollback floor、recovery token CAS或RECONCILED证明条件。正常WS快照lineage修复不等于恢复了所有真实barrier前的旧root。新退休竞态只在完整witness成立时记录RACE_INCONCLUSIVE/NOT_COMPARABLE，仍占expected row且不算content-resolved；旧UNAVAILABLE不回写。writer摘要优化只用于新建受控epoch，旧epoch及独立proof/retention仍验证文件。

短canary只证明发布初期可用；满86400秒后仍要完整raw/reference、连续性、原生schema/proof、最新catalog全量content-resolved。没有真实成功reconciliation，不能关闭真实manifest3证明路径验收。重启或30h rollover造成MD invocation变化即结束原连续窗口，不拼接后继run。

## 09:16Z 第二次发布复测

T2.3s aacc69f与T3.4k 540dec7已合并；494项Mac/Linux测试、真实Redis及双回放均通过。VM已发布aacc69f，但canary又暴露不同的live Pending跨timestamp结算缺陷（不是transport gap）。AWS尚未随之发布。继续T2.3t真实3δ验证；本次不以多次重启/最新恢复冲掉历史失败，也尚未建立新24h自动任务。详见T3.5m与当前HANDOFF。

## 最新结果与待完成项

T2.3t（8ab18cf）已通过498项Mac/Linux测试、真实Redis、完整manifest3 fixture和两个录制回放，修复真实live Pending跨timestamp提前结算。VM已部署，干净canary38round但latest21/28未满足strict门槛；AWS仍4d，正式24h尚未启动。已建立polymarket-24h heartbeat每15min继续授权执行，达到门槛后自动完成AWS/新窗口，并保留所有旧失败。当前状态与后续义务以HANDOFF/T3.5n/STATUS.json为准。
