# `infra/soak/pm-aws-soak-verdict.service`

源码：[pm-aws-soak-verdict.service](../../../../infra/soak/pm-aws-soak-verdict.service)，基线 `c676e9e`。

## 职责与关联

AWS 严格 soak verdict oneshot，定时调用安装后的大文件审计脚本，消费 validation/reference evidence、绑定及 runtime 探针。不是常驻采集器，仓库 unit 不代表当前启用或 PASS。

## 主要类型与约束

- `After` 排 local-fs、crypto marketdata、validator 后；RequiresMountsFor 与 AssertPathIsMountPoint 双重保护 `/data` 和 canonical evidence 根。
- root + `pm-reference-audit` 补充组，`SOAK_PROFILE=aws`，ExecStart=`/usr/local/libexec/pm-soak/soak-verdict.sh`，oneshot。
- `MemoryMax=1280M`、`OOMPolicy=stop`、`TimeoutStartSec=10min`、`Nice=10`：审计 raw history 有内存/耗时风险。脚本在重工作前先发布 REVIEW，资源失败不能继续显示旧 PASS；unit 限制不是通过验收的证据。
- stdout/stderr journal；UMask0027、NoNewPrivileges、PrivateTmp、ProtectHome、ProtectSystem=strict。仅 AWS validator canonical root 可写，两个证据根只读，避免 StateDirectory private symlink alias 破坏 witness 路径约束。

## 函数逐项说明

本文件无具名函数。unit 执行脚本并按退出状态记录 systemd 成败；脚本业务 REVIEW 与 PASS-SO-FAR 都可能退出0，必须阅读 verdict 文本，不能只看 service succeeded。

## 阅读与验证提示

关联：[verdict 脚本](soak-verdict.sh.md)、[timer](pm-aws-soak-verdict.timer.md)、[installer](install.sh.md)、[profile tests](tests/profiles.py.md)。Linux 静态可列 `systemd-analyze verify infra/soak/pm-aws-soak-verdict.service`；本次未执行 systemd/验收脚本或请求在线服务。
