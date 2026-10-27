# `infra/systemd/pm-dashboard.env.example`

源码：[infra/systemd/pm-dashboard.env.example](../../../../infra/systemd/pm-dashboard.env.example) · 基线 `c676e9e`。

## 职责与关联

dashboard 通用env样例，部署入口只复制为.example，操作者另建真正dashboard.env。

## 主要类型与约束

BIND默认loopback8080，不是AWS host版本的全接口8765；source为crypto-hourly，本机Redis和公共CLOB。request timeout15秒、exchange freshness8秒、publication150秒、race5秒；catalog cache30秒、comparison cache500毫秒、最大比较并发8。

## 函数逐项说明

本文件无具名函数；配置、模板或顶层流程说明如下。

### 顶层流程与边界

要求审查LAN暴露并设0600，不提交真实Redis密码。只读巡检角色不代表自带认证/防火墙；env文件本身不启动HTTP服务。

## 阅读与验证提示

对照 pm-dashboard.service、deploy-dashboard.sh 与AWS host/dashboard.env；检查配置差异，不读实际/etc配置。

本页仅描述仓库基线，不证明当前部署、挂载或单元启用状态；未执行部署、维护、云 CLI 或网络请求。
