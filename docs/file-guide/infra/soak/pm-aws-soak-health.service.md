# `infra/soak/pm-aws-soak-health.service`

源码：[pm-aws-soak-health.service](../../../../infra/soak/pm-aws-soak-health.service)，基线 `c676e9e`。

## 职责与关联

AWS 原生 soak continuity snapshot oneshot，配套 hourly timer，执行安装后的 `health-snapshot.sh`，写 health JSONL/必要的 breach。不证明任一主机当前启用或健康。

## 主要类型与约束

- `After` 排在 local-fs、crypto marketdata、validator、dashboard 之后，仅排序不保证这些服务 healthy，也不是随其停止的绑定。
- `RequiresMountsFor=/data /var/lib/pm-reference-evidence` 加两个 AssertPathIsMountPoint，避免在未挂载回退目录取样。
- `Type=oneshot`、root 身份、`SupplementaryGroups=pm-reference-audit`，`SOAK_PROFILE=aws`；ExecStart 是 `/usr/local/libexec/pm-soak/health-snapshot.sh`，TimeoutStartSec=5min，stdout/stderr journal。
- `UMask=0027`、NoNewPrivileges、PrivateTmp、ProtectHome、ProtectSystem=strict；只放开 `/data/polymarket/validator-aws` 写，canonical evidence 根与 data backing evidence 只读。root 仍受 sandbox 边界约束，不意味着脚本无副作用。

## 函数逐项说明

本文件无具名函数。systemd 在 timer/显式启动时调用一次脚本，退出反映执行成功与否，而 health JSON 的 continuity_ok 才反映采样结果；正常写入失败诊断也可能退出0。

## 阅读与验证提示

关联：[health 脚本](health-snapshot.sh.md)、[timer](pm-aws-soak-health.timer.md)、[installer](install.sh.md)、[profile tests](tests/profiles.py.md)。可列 `systemd-analyze verify infra/soak/pm-aws-soak-health.service`（需合适 Linux 环境），本次未运行 systemd 或启动 unit。
