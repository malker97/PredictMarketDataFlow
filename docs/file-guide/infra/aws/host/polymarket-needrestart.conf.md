# `infra/aws/host/polymarket-needrestart.conf`

源码：[infra/aws/host/polymarket-needrestart.conf](../../../../../infra/aws/host/polymarket-needrestart.conf) · 基线 `c676e9e`。

## 职责与关联

Ubuntu needrestart 的 Perl 配置，避免安全包升级自动切换受保护进程映像。

## 主要类型与约束

override_rc 正则分别覆盖 marketdata/validator 实例、soak validator、dashboard 和 Redis 两种 unit 名，值0表示不自动重启；末尾1让加载成功。

## 函数逐项说明

本文件无具名函数；配置、模板或顶层流程说明如下。

### 顶层流程与边界

不影响其他服务，不停用安全更新；旧库映像持续运行直到显式维护，因此仍有需及时处理的重启债务。此文件自身没有 Perl sub。

## 阅读与验证提示

对照 test_maintenance_policy.sh 的 Perl 加载和匹配测试；安装入口为 cloud-init.sh。

本页仅描述仓库基线，不证明当前部署、挂载或单元启用状态；未执行部署、维护、云 CLI 或网络请求。
