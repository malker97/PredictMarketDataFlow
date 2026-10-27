# `infra/aws/host/dashboard.env`

源码：[infra/aws/host/dashboard.env](../../../../../infra/aws/host/dashboard.env) · 基线 `c676e9e`。

## 职责与关联

AWS 只读巡检 dashboard 的配置，不包含下单凭证。

## 主要类型与约束

BIND 监听所有 IPv4 接口的8765端口；这不是认证边界，需由外部安全组/防火墙控制访问。source=crypto-hourly，本机 Redis，公用 CLOB；request15秒、exchange8秒、publication150秒、race5秒。

## 函数逐项说明

本文件无具名函数；配置、模板或顶层流程说明如下。

### 顶层流程与边界

catalog cache30秒、comparison cache500毫秒、并发 comparisons8；不会因配置文件存在就监听端口。与通用示例 loopback8080 不同，勿误复制到未审查网络。

## 阅读与验证提示

对照 pm-dashboard.service、pm-dashboard.env.example 以及 collector 的 AWS loopback8765 访问。

本页仅描述仓库基线，不证明当前部署、挂载或单元启用状态；未执行部署、维护、云 CLI 或网络请求。
