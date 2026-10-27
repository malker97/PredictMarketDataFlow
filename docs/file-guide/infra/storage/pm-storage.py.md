# `infra/storage/pm-storage.py`

源码：[pm-storage.py](../../../../infra/storage/pm-storage.py)，基线 `c676e9e`。

## 职责与关联

Linux root 存储控制器：新 validator run 前归档停止的上一轮，磁盘压力时只回收显式 sealed 项目归档，并串行调用 native recording retention；由 `infra/storage/install.sh` 安装的 service/timer 和 archive oneshot 调用。不是业务行情处理，也不是任意目录垃圾清理器。

## 主要类型与约束

- `BASE=/data/polymarket`，`POOL=BASE/storage-archives`。validator 活动根为 `validator-vm`/`validator-aws`；POOL 必须当前用户所有、0700、同一设备且无路径 symlink。`FIELDS` 以设备/inode/大小/mtime 纳秒记录文件身份，不是内容 hash。
- 命名空间隔离：归档组是 POOL 直接子目录，`payload` 装历史材料，`SEALED.json` 登记身份、kind/outcome、封存时间及最后 payload 写入时间；未封存 staging **不会**被 GC。原 epoch manifest 不重写，native `.pm-recording-v1` 托管 epoch 的回收由另一 worker 管理。
- `PENDING-<profile>.json` 是可恢复 rename 事务；`receipts/<group>.json` 是删除前持久化凭据；`.deleting-<group>` 表示已决定且可续删的归档。`PIN` 阻止候选选择。
- 保护窗口按**最后 payload mtime**计算 24h，不按 seal 时间。已进入 `.deleting-` 的事务允许续删而不重新等保护期。75% 触发压力，70% 为目标，未达到时跨定时轮次锁存压力；不是“跌到 74% 就恢复正常”。

## 函数逐项说明

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
|---|---:|---|---|
| `safe_directory` <!-- source-fn: safe_directory@18 --> | 18 | Path/create → None | 要求词法位于 BASE、无 `..` 和任一祖先 symlink，必要时 mkdir 0700；检查目录、设备及 POOL 所有者，不安全则 ValueError。 |
| `identity` <!-- source-fn: identity@34 --> | 34 | Path → 四字段 dict | lstat 要求普通文件且硬链接数 1；拒绝链接/特殊文件，返回设备/inode/大小/mtime 身份。 |
| `files` <!-- source-fn: files@41 --> | 41 | root → 相对路径到身份映射 | 安全检查根并不跟随链接遍历；子目录别名、非私有普通文件抛错，供封存与删除核对。 |
| `write_json` <!-- source-fn: write_json@55 --> | 55 | path/value → None | 排序 JSON 加换行后交 `write_text` 原子持久写入；序列化/IO 错误传播。 |
| `write_text` <!-- source-fn: write_text@59 --> | 59 | path/text → None | 清理遗留 `.tmp` 前确认普通单链接、归当前用户且未打开；独占创建临时文件，flush/fsync 后 replace，再 fsync 父目录。 |
| `sync_directory` <!-- source-fn: sync_directory@75 --> | 75 | directory → None | 以 O_DIRECTORY 打开并 fsync，finally 关闭 FD；IO 异常传播。 |
| `assert_no_open_files` <!-- source-fn: assert_no_open_files@83 --> | 83 | 身份映射 → None | 扫 `/proc/<pid>/fd`，按 dev/inode 检查任何进程是否仍打开目标；命中 ValueError，进程/FD 消失可跳过，其他权限错误不静默放行。 |
| `seal` <!-- source-fn: seal@101 --> | 101 | group/kind/outcome → None | 要求真实 POOL 直接子目录、非空同设备 payload、无 open FD；fsync 每文件及目录，group chmod 0700，写 SEALED 身份清单，不改原 epoch manifests。 |
| `last_record` <!-- source-fn: last_record@127 --> | 127 | path → JSON 值/空 dict | 最多读尾部 8MiB 并解析最后一行；空文件、IO/JSON 错误返回空 dict，用于归档完成性分类而非证明内容正确。 |
| `archive_run` <!-- source-fn: archive_run@137 --> | 137 | vm/aws profile → None | 只选三个日志名及 SOAK-* sidecar，创建/恢复 PENDING 事务；逐文件核对身份和无打开 FD，再同设备 rename 到 payload；匹配非空 RUN 的双 FINAL 标 complete，否则 interrupted，seal 后删除事务并打印组名。 |
| `usage` <!-- source-fn: usage@187 --> | 187 | filesystem path → (百分比, 可用字节) | statvfs 用 used/(used+bavail) 向上取整，包含保留块影响；分母无效抛 ValueError。 |
| `remove_group` <!-- source-fn: remove_group@196 --> | 196 | group/manifest → None | 全新删除要求文件集合精确匹配；续删只允许原集合未变子集且已有相符 receipt。写 receipt 后改名 `.deleting-`，逐文件再验身份并 unlink，删除空目录/marker/group 并同步 POOL。 |
| `prune_archives` <!-- source-fn: prune_archives@237 --> | 237 | capacity/now/armed → report dict | 跳过链接、PIN、未 sealed 组，严格校验清单与额外内容；只选过 24h 或 deleting 的组，按最旧写入排序，压力期间删至 <=70%，每次核对可用空间确有进展，否则抛错停止。打印前后用量、删除列表及目标状态。 |
| `require_root_mount` <!-- source-fn: require_root_mount@276 --> | 276 | 系统状态 → None | 非 root 或 `/data` 不是挂载点即 ValueError，防止误清根盘回退目录。 |
| `main` <!-- source-fn: main@281 --> | 281 | CLI → 正常返回/退出 | 解析 prune/prepare-run/seal，建立 POOL 后 flock 串行执行；prepare-run 先 check=True 停 profile 的 health/verdict timers/services，再归档，seal 注册历史组，prune 协调归档/native/root 日志清理和压力状态持久化。 |

## 顶层流程、retention 与退出码

模块被直接执行时调用 main；import 不会启动控制器。所有命令先 root/mount 校验并拿 POOL `.lock`，锁文件本身不进入 payload。

`prepare-run` 仅停止对应 profile 的两个检查器及触发器，不在这里停止 validator 本体；安装/调用顺序须保证旧 run writer 已停止，open-FD 检查是额外安全门。独立 archive oneshot 使用 host mount namespace，避免 validator sandbox 的嵌套 bind mount 使跨端点 rename 失败。归档不是压缩或上传，只有同设备 rename。

`prune` 先检查上一 native retention 是否仍在 activating/deactivating 或持有 MainPID，必要时 `systemctl start` 等待该 oneshot；读 `/var/lib/pm-storage/status.json` 恢复 data/root 压力锁存，先持久写 running 状态，再删 sealed archive。root 压力触发 `journalctl --rotate --vacuum-size=256M` 与 logrotate；data 未达 70% 则向 `/run/pm-storage-retention.env` 写 high=71，以便 native high/low 机制继续推进，否则 high=75。调用 native service 后仅接受 source/root 正确且 checked_at 不早于本次启动的 status；收集 root/data 百分比、retention_exit 并写 finished 状态。压力解除才清 latch。

正常动作返回 0；prune 在 native 非零、root/data >=75% 或任一压力 latch 尚未降到 70% 时显式退出 1。解析参数错误通常退出 2；ValueError、CalledProcessError、权限/IO 等未捕获错误非零。清理无可用空间增长会停止，不继续盲删。持久 receipt 支持中断续删，但并非通用事务数据库，也不对恶意并发文件改写提供完整内核级冻结；应保持 root-only namespace 与 stopped writers。

## 阅读与验证提示

关联：[installer](install.sh.md)、[测试](test_pm_storage.py.md)；native 实现为 `crates/pm-marketdata/src/recording_retention.rs`，unit 为 `infra/systemd/pm-recording-retention@.service`。测试可用 `python3 infra/storage/test_pm_storage.py`（临时目录与 mock，不是运行控制器 prune），本次未执行。禁止把 `seal`/`prune` 当只读 dry-run；本脚本没有 dry-run 参数。
