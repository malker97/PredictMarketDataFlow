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

当前：T3.3c、T3.2f、T3.1p、T2.3u 已完成。独立全仓四 Cargo 门禁通过，513 项 Rust 测试通过；真实 Redis 集成实际执行 1 项并通过。旧 root 关闭前缀具备 producer→replay→tracker→native 的完整回归，原始录制回放保持 39912/34/3822/0。下一步实施 T1.4d（含首次启动 genesis、复合 REST 恢复和 journal-native target 来源），随后 T2.3v、发布工具/CI及 VM 完整 4h canary。T1.4d 与 T2.3v 已有只读原型/设计，尚未修改生产代码；VM 仍运行旧版，4h 尚未开始计时。最终结果必须区分通过、失败及真实 proof 路径未覆盖。
