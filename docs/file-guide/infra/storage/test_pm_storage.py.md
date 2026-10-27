# `infra/storage/test_pm_storage.py`

源码：[test_pm_storage.py](../../../../infra/storage/test_pm_storage.py)，基线 `c676e9e`。

## 职责与关联

直接运行的 assert 回归脚本，动态 import 相邻 `pm-storage.py`，把 BASE/POOL 改成临时目录，并用 mock 隔离 systemctl、mount/root、真实容量等。不是线上清理入口，无 unittest 测试类；多个测试在模块顶层执行，import 本测试也会触发它们。

## 主要类型与约束

`now` 固定本次测试时间；fixture 用 mtime 模拟历史年龄。大部分文件清理测试替换 `assert_no_open_files` 为无操作，另用抛错 stub 测“open FD 阻止删除”的传播路径，**没有**实际完整扫描 `/proc` 的集成覆盖。`original_open_check` 保存原引用但本文件没有恢复它。容量样本决定 75→72→70，不能解读为实时磁盘数据。

## 函数逐项说明

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
|---|---:|---|---|
| `group` <!-- source-fn: group@17 --> | 17 | name/age 秒 → group Path | 建 payload/raw.jsonl、设置历史 mtime，并调用 seal 登记 historical_recording/incomplete；写入均落当前临时 POOL。 |
| `fails` <!-- source-fn: fails@27 --> | 27 | callable → None/AssertionError | 要求操作抛 ValueError 或 FileNotFoundError；未失败则报 unsafe operation succeeded，其他异常不会被吞掉。 |
| 第二组测试 helper `capacity` <!-- source-fn: capacity@113 --> | 113 | path → 模拟百分比/可用字节 | 根据轮次和归档是否存在返回 data 的 75/72/70，非 BASE 返回低 root 用量，使真实 prune 走跨轮压力分支。 |
| 第二组测试 helper `mapped_path` <!-- source-fn: mapped_path@119 --> | 119 | value → Path | 将系统 status 与 runtime env 两个绝对路径映射入临时根，其余委托原 Path，防止 main 写真实系统文件。 |

匿名 lambda 是 mock/容量序列/预期失败调用适配器，不声明额外具名函数。

## 顶层测试逐项说明

1. 第一临时根构造三个旧组、recent 和 PIN；74% 不删，75% 按年龄删两个至70%，最近/固定/剩余组保留。
2. 修改 sealed payload 后 prune 必须拒绝；把 payload 换成链接也拒绝且不伤目标。已有 receipt 的 `.deleting-` 即使 payload 已删完仍可收尾，无 receipt 的 orphan 不能续删。
3. 遗留 control `.tmp` 可安全回收并原子更新；完整双 FINAL/RUN 的 run 归档为 complete、SOAK sidecar 一并移动、helper.sh 留原位，再次无日志调用不重复造组；截断 validation 诚实标 interrupted。
4. open-check stub 抛错时删除保留归档；该分支测的是错误传播而非真实 FD 发现。
5. 第二临时根 patch Path/usage/root/subprocess，第一轮从75降至72后 main 必须退出1、data_pressure_armed=true、写 high=71；下一轮仅72仍继续清理至70、清 latch、恢复 high=75。
6. 第三组构造 PENDING 指向 symlink payload 与 symlink receipts 目录，分别要求归档/删除在越界写前拒绝；outside 临时目录保持空、原材料完整。
7. 最后一组对 vm/aws 两 profile 检查 prepare-run 先以 check=True 停对应 health/verdict timers/services 再 archive；systemctl stop 抛 CalledProcessError 时 archive 不得发生。

## 阅读与验证提示

关联：[控制器](pm-storage.py.md)、[安装器](install.sh.md)。候选命令 `python3 infra/storage/test_pm_storage.py`，本次未运行；无需在线 systemd，但涉及临时文件删除和模块全局 monkeypatch，应独立进程执行。此测试不覆盖真实 mount namespace、fsync 断电或真实 open FD 竞态。
