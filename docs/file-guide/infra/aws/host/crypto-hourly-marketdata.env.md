# `infra/aws/host/crypto-hourly-marketdata.env`

源码：[infra/aws/host/crypto-hourly-marketdata.env](../../../../../infra/aws/host/crypto-hourly-marketdata.env) · 基线 `c676e9e`。

## 职责与关联

AWS crypto-hourly marketdata 的非秘密环境配置；应显式安装成实例 env。

## 主要类型与约束

Redis 使用本机6379；RECORDING_DIR 为 /var/lib/pm-reference-evidence，须与 validator 逐字相符。compact 日志、300秒指标摘要；TOP TTL180秒、退役证据保留86400秒并等待30000毫秒 settle；CRYPTO_SYMBOLS 限 bitcoin,ethereum。

## 函数逐项说明

本文件无具名函数；配置、模板或顶层流程说明如下。

### 顶层流程与边界

未设置 PM_MD_SOURCE，来源由 marketdata systemd 实例权威提供。文件不创建 Redis、不挂载数据卷、不启动服务；部署权限见 AWS README，而模板建议0600，不能混为一份已生效策略。

## 阅读与验证提示

对照 pm-marketdata.env.example、pm-marketdata@.service 与 host/storage.conf；不读取实际 /etc env。

本页仅描述仓库基线，不证明当前部署、挂载或单元启用状态；未执行部署、维护、云 CLI 或网络请求。
