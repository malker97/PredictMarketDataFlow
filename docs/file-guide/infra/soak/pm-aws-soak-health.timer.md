# `infra/soak/pm-aws-soak-health.timer`

源码：[pm-aws-soak-health.timer](../../../../infra/soak/pm-aws-soak-health.timer)，基线 `c676e9e`。

## 职责与关联

按小时触发 AWS health oneshot，形成 continuity 历史样本；不承担 verdict 的逐条 raw evidence 验收。

## 主要类型与约束

`OnCalendar=hourly` 按 systemd 日历每小时调度，`AccuracySec=1s` 是调度精度窗口而非健康响应时限；`Persistent=yes` 在 timer 未运行期间错过日历点时可补触发，不会补造每小时历史样本。`Unit=pm-aws-soak-health.service` 显式绑定目标，`WantedBy=timers.target` 只提供 enable 挂接关系，不表示已启用。

## 函数逐项说明

本文件无具名函数，仅 Unit/Timer/Install 配置。计时器激活后请求对应 oneshot；失败处理和5分钟超时在 service，实际 continuity 状态在 JSONL。installer 复制此文件但不 start/enable，START/RUN/proof 应另行绑定。

## 阅读与验证提示

关联：[service](pm-aws-soak-health.service.md)、[installer](install.sh.md)、[verdict timer](pm-aws-soak-verdict.timer.md)。可列 `systemd-analyze verify infra/soak/pm-aws-soak-health.timer`；本次未启用或查询线上 timer，也不把历史快照当当前在线状态。
