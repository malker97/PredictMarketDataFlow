# `infra/soak/pm-soak-validator.service`

源码：[pm-soak-validator.service](../../../../infra/soak/pm-soak-validator.service)，基线 `c676e9e`。

## 职责与关联

VM crypto-only soak validator 常驻 unit，运行 `pm-validator` 产生 validation/reference-fork 日志，供严格 verdict 读取。不是 AWS 模板 validator，也不包含 health/verdict timer。

## 主要类型与约束

- `After=redis-server.service pm-marketdata@crypto-hourly.service` 做启动排序；`Wants=pm-marketdata@crypto-hourly.service` 弱依赖拉起 producer，不含 Requires/BindsTo/PartOf，避免 producer stop 自动传播到 validator、使负面证据丢失。
- `Type=simple`，使用既有普通运行用户与其 soak 工作目录（不复制真实身份）；`SupplementaryGroups=pm-reference-audit` 授予证据审计读权限，`ReadOnlyPaths=/var/lib/pm-reference-evidence` 禁止 validator 写 producer raw 材料。
- `EnvironmentFile=/etc/pm-validator/crypto-hourly.env` 是实际系统读取位置，仓库 env 需另行安装；`ExecStart=/usr/local/bin/pm-validator`。
- `Restart=always`、RestartSec=30：进程退出后重启会产生新 RUN，不能假装延续原 START/RUN baseline；verdict 会检查绑定和当前 PID。TimeoutStopSec=30、KillSignal=SIGTERM 给程序结束/FINAL 输出机会，但不保证一定有完整 FINAL。
- stdout=null、stderr=journal；验收数据依赖 JSONL 输出配置，不是从 stdout 收集。

## 函数逐项说明

本文件无具名函数。unit 只定义启动/重启/停止行为，不完成 proof 绑定、storage mount 迁移或压力回收；安装时的 rolling-storage drop-in 可另外补 ExecStartPre 和路径守卫，不能混作本文件已包含字段。

## 阅读与验证提示

关联：[validator env](crypto-hourly-validator.env.md)、[continuity tests](tests/continuity.sh.md)、[storage installer](../storage/install.sh.md)、[verdict](soak-verdict.sh.md)。可列 `systemd-analyze verify infra/soak/pm-soak-validator.service`（Linux环境）；本次未查询/启动服务，不将源码中的重启策略解释为当前在线状态。
