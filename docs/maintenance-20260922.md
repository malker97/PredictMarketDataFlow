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

当前：六项代码修复 T3.3c、T3.2f、T3.1p、T2.3u、T1.4d、T2.3v 均完成。最终 T2.3v 在隔离 Linux 执行完整四 Cargo 门禁通过，536 项 Rust 测试通过；另修复真实发现的测试 checkpoint 等待和假 transport 取消吞帧/quiet 定时竞态，原失败日志保留。新旧 native 证明回归通过，固定回放保持 39912/34/3822/0。T3.4l 发布/绑定/回滚/取证工具与 CI 已纳入仓库并通过干净源导出的四 Cargo、39 项工具及外围门禁，真实 Redis 1/1、固定回放通过。下一步为 GitHub CI 与 VM 原生构建、受控发布及新的完整 4h canary。VM 仍运行旧版，4h 尚未开始计时。最终结果必须区分严格历史数据、native reference-v2、实际 reconciliation 覆盖和完整时长。

发布阶段追加 T3.4m / T3.4n：隔离 retention CLI 测试的宿主磁盘水位（保留 hard threshold 非零退出），避免 Python helper 生成缓存破坏不可变发布清单。两卡分别通过完整 Linux 四 Cargo 门禁；最终 537 项 Rust / 40 项工具回归通过。原 GitHub CI 失败与首个未安装 VM 构建保留，最终提交将重新验证。
