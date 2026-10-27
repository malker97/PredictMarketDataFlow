# `infra/systemd/pm-recording-retention@.timer`

源码：[infra/systemd/pm-recording-retention@.timer](../../../../infra/systemd/pm-recording-retention@.timer) · 基线 `c676e9e`。

## 职责与关联

每个source的retention调度参考模板，绑定同实例worker。

## 主要类型与约束

OnCalendar每5分钟，Persistent=yes允许日历遗漏后补触发，RandomizedDelaySec/AccuracySec均30秒；Unit=pm-recording-retention@%i.service，WantedBy=timers.target。

## 函数逐项说明

本文件无具名函数；配置、模板或顶层流程说明如下。

### 顶层流程与边界

timer本身不决定dry-run或删除，读取worker和env决定MODE；WantedBy并不代表已经enable，安装流程不自动选择应用或启用该timer。

## 阅读与验证提示

对照retention service/env，确认source与允许写入根一致；本次不执行或启用timer。

本页仅描述仓库基线，不证明当前部署、挂载或单元启用状态；未执行部署、维护、云 CLI 或网络请求。
