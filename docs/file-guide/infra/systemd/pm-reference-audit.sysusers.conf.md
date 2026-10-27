# `infra/systemd/pm-reference-audit.sysusers.conf`

源码：[infra/systemd/pm-reference-audit.sysusers.conf](../../../../infra/systemd/pm-reference-audit.sysusers.conf) · 基线 `c676e9e`。

## 职责与关联

为writer与validator共享证据访问声明静态组，部署marketdata入口在写入binary前运行systemd-sysusers。

## 主要类型与约束

g行定义pm-reference-audit组，GID与描述使用-自动/缺省，不声明用户。

## 函数逐项说明

本文件无具名函数；配置、模板或顶层流程说明如下。

### 顶层流程与边界

共享组让DynamicUser每次分配不同UID仍可访问证据；组本身不是只读限制，读写差异依靠unit的ReadOnlyPaths/ReadWritePaths和文件权限。仓库配置不等于组已创建。

## 阅读与验证提示

对照tmpfiles、marketdata/validator unit和test_deploy.sh的初始化顺序断言。

本页仅描述仓库基线，不证明当前部署、挂载或单元启用状态；未执行部署、维护、云 CLI 或网络请求。
