# `infra/aws/maintenance-status.sh`

源码：[infra/aws/maintenance-status.sh](../../../../infra/aws/maintenance-status.sh) · 基线 `c676e9e`。

## 职责与关联

状态 oneshot 的可 source 实现，报告待重启债务而不清除系统标记。

## 主要类型与约束

STATUS_DIR、REBOOT_REQUIRED_FILE、REBOOT_PACKAGES_FILE 可由环境覆盖，默认分别为 /run/polymarket-maintenance、系统 reboot-required 及包列表。schema_version=1，输出键值状态和journal事件。

## 函数逐项说明

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
| --- | --- | --- | --- |
| `write_status` <!-- source-fn: write_status@8 --> | 8 | 环境指定文件 → status文件和事件 | 读取系统标记生成UTC时间、布尔重启需求及规整的包名列表，临时文件chmod0644后mv替换；RETURN trap清理临时文件。不会消费或删除canonical reboot标记，IO失败由严格模式传播。 |

### 顶层流程与边界

直接执行才调用 write_status；source 只定义。会写状态目录/临时文件并原子替换status，但不操作服务、包管理或重启；严格模式传播IO错误。

## 阅读与验证提示

对照 pm-maintenance-status.service/timer 与 test_maintenance_policy.sh 的临时路径测试。

本页仅描述仓库基线，不证明当前部署、挂载或单元启用状态；未执行部署、维护、云 CLI 或网络请求。
