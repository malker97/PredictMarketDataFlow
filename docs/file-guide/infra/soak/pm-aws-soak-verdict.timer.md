# `infra/soak/pm-aws-soak-verdict.timer`

源码：[pm-aws-soak-verdict.timer](../../../../infra/soak/pm-aws-soak-verdict.timer)，基线 `c676e9e`。

## 职责与关联

每10分钟请求一次 AWS 严格 soak verdict oneshot，和 hourly health timer 分工：一个审计验收、一个记录健康历史。不证明线上已启用或当前验收通过。

## 主要类型与约束

`OnCalendar=*-*-* *:00/10:00` 为每小时00/10/20/30/40/50分，`AccuracySec=1s`；`Persistent=yes` 允许补错过的日历激活，不重建过去每个验收结果。显式 `Unit=pm-aws-soak-verdict.service`；WantedBy=timers.target 仅用于 enable。

## 函数逐项说明

本文件无具名函数。systemd 定时启动 oneshot，资源上限、超时和退出状态由 service 管；锁与生成前先写 REVIEW 由脚本管。timer 本身既不绑定新 RUN，也不把24h计时完成作为 gate，更不能从“timer启动成功”推出 PASS。

## 阅读与验证提示

关联：[service](pm-aws-soak-verdict.service.md)、[verdict](soak-verdict.sh.md)、[installer](install.sh.md)。静态可列 `systemd-analyze verify infra/soak/pm-aws-soak-verdict.timer`；本次未执行 systemd、启用 timer 或运行 soak 脚本。
