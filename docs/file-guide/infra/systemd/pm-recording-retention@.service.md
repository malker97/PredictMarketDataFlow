# `infra/systemd/pm-recording-retention@.service`

源码：[infra/systemd/pm-recording-retention@.service](../../../../infra/systemd/pm-recording-retention@.service) · 基线 `c676e9e`。

## 职责与关联

closed-epoch录制保留worker的参考oneshot unit；默认只审计，不因安装自动运行。

## 主要类型与约束

挂载依赖及Assert要求/data和证据根，Condition要求证据目录存在；DynamicUser加入audit组，独立StateDirectory/WorkingDirectory按%i。Environment默认7天/50GiB/24h保护/70-75-90阈值/dry-run，前缀-的EnvironmentFile为可选覆盖。

## 函数逐项说明

本文件无具名函数；配置、模板或顶层流程说明如下。

### 顶层流程与边界

ExecStart向pm-recording-retention传root/source/各限制/MODE和status.json；可写范围仅该source的.pm-recording-v1与状态目录，同挂载epoch→trash保证rename原子性；只允许AF_UNIX，无业务网络。journal、UMask0027及严格系统/内核/控制组保护。Install无WantedBy；apply可能删除数据，须先手动审查dry-run再明确启用匹配timer。

## 阅读与验证提示

对照env示例、timer、sysusers/tmpfiles；此unit并不创建原始epoch目录或完成磁盘挂载，本次不执行worker。

本页仅描述仓库基线，不证明当前部署、挂载或单元启用状态；未执行部署、维护、云 CLI 或网络请求。
