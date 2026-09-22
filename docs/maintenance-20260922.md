# 2026-09-22 review修复与VM四小时canary

用户授权逐项修复2026-09-22 review的全部问题，并将本轮完整VM canary观察时长定为4小时（14400秒）。保持严格内容、身份连续性、raw/summary及真实proof要求；不能将4h canary称为24h验收，也不重置失败求PASS。

## 顺序与范围

1. T3.3c：Dashboard错误路由返回404。
2. T3.2f：native verdict流式读取与有界保留。
3. T3.1p：validator显式停止响应及proof收尾预算。
4. T2.3u：有界旧root持久化前缀保存。
5. T1.4d：REST复合恢复与target snapshot的可重放proof根。
6. T2.3v：断线后持续SnapshotRollback的有界恢复升级。
7. T3.4l：发布/绑定/回滚流程纳入infra，补clean-clone/CI验证。
8. T3.5q：Linux完整验证、受控VM发布，新的14400秒canary及最终完整证据审计。

一次一个代码任务、每卡通过四项Cargo门禁再提交。可并行只读设计/复核，代码修改保持单writer。原始recording格式、Redis view兼容性、价格定点和官方hash语义保持；proof能力需producer/verifier同时验证，不能删除Barrier/floor/CAS。保留失败归档及75%清理策略，不重启/清空Redis、不APT/reboot或启动交易与daily-temperature。

当前：T3.3c与T3.2f完成。真实338MB原始日志的完整native审计峰值RSS降至20.45MiB，保持REVIEW；499项Rust测试通过。T3.1p停止响应也已完成，507项Rust测试通过；接下来实施T2.3u旧root关闭前缀证明，其余尚未实施。旧批次收尾已完成，但两项P1并未在旧版本修复。本轮以VM完整4h canary为结束点，最终结果必须区分通过、失败及proof路径未覆盖。
