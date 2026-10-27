# `infra/storage/install.sh`

源码：[install.sh](../../../../infra/storage/install.sh)，基线 `c676e9e`。

## 职责与关联

一次性 Linux root 存储控制器安装器，参数为 `vm|aws`，生成 systemd units/drop-ins、journald/logrotate 配置并安装 `pm-storage.py`。有真实系统写入、停止 timer 和重启日志服务的副作用，**本次未执行**；与 soak installer 不同，它不只是复制只读文件。

## 主要类型与约束

本文件无具名函数，heredoc Python 也无 def。VM 映射专属 soak validator/既有 soak 根，AWS 映射模板 validator/private StateDirectory；不在文档复制用户身份。入口先要求 root、Linux、`/data`、证据根、profile 活动根都是挂载点，活动根与 `/data/polymarket/validator-<profile>` dev:inode 一致，validator 与 native retention MainPID=0。

生成配置关键行为：

- `pm-storage.service`：root 默认身份 oneshot，`ExecStart=...pm-storage.py prune`，挂载断言 `/data` 与证据根，`TimeoutStartSec=0`，输出到 journal。
- `pm-storage.timer`：每5分钟、Persistent、随机延迟30秒/精度30秒，指定 storage service；安装不自动启用此 timer。
- `pm-validator-archive@.service`：oneshot `prepare-run --profile %i`，要求 /data，独立 host mount namespace，避免在 validator 的 ReadWritePaths 嵌套 bind 内执行 rename。
- validator rolling-storage drop-in：要求 data/活动根挂载，特权 ExecStartPre 调 archive oneshot，活动根可写，reference-evidence 只读；VM 的 health/verdict 也补挂载守卫。
- native retention drop-in：可选读取 `/run/pm-storage-retention.env`，供控制器在75%触发且70%未达目标时改 high 为71。
- journald：SystemMaxUse=512M、SystemKeepFree=25%、RuntimeMaxUse=128M；logrotate 的 rsyslog stanza 若全文不含 maxsize 则在 `{` 后注入64M，保留原文件名/数量/所有权/reload hook。该文本替换不是通用配置语法分析。
- logrotate.timer 清空旧 OnCalendar 后改 hourly。

## 函数逐项说明

本文件无具名函数。顶层先校验 profile/权限/挂载/停止状态，再备份现存日志配置至 data 下时间戳目录，创建 archive pool，安装控制器并写上述配置。嵌入 Python 仅在 rsyslog 配置存在且没有 maxsize 时改写文件。随后 logrotate --debug 保存检查输出，disable --now 独立 native retention timer，daemon-reload、verify units，重启 journald/logrotate.timer，最后提示 storage timer 需人工验证后启用。

缺参数由必填展开失败；非法 profile 显式退出2，其他 `set -euo pipefail` 检查失败非零；成功退出0不表示 timer 已启用或磁盘已回收到70%。安装会部分更新系统配置，不提供自动回滚或 dry-run；备份不等于事务撤销。

## 阅读与验证提示

关联：[控制器](pm-storage.py.md)、[测试](test_pm_storage.py.md)。仅语法检查 `bash -n infra/storage/install.sh`；不得为了“验证文档”运行 installer 或生成的 prune。需要人工检查既有挂载、服务停机顺序及 root-only archive namespace，文档不声称任一主机已安装此策略。
