# `infra/aws/versions.tf`

源码：[infra/aws/versions.tf](../../../../infra/aws/versions.tf) · 基线 `c676e9e`。

## 职责与关联

声明 Terraform 与 AWS provider 的兼容区间。

## 主要类型与约束

required_version >=1.10.0；provider 来源 hashicorp/aws，版本 >=5.0 且 <7.0。实际选定版本见隐藏锁文件。

## 函数逐项说明

本文件无具名函数；配置、模板或顶层流程说明如下。

### 顶层流程与边界

无 backend 块；结合 README，当前采用本地 state，并非已配置远端备份服务。

## 阅读与验证提示

对照 .terraform.lock.hcl；不执行 init 或升级依赖。

本页仅描述仓库基线，不证明当前部署、挂载或单元启用状态；未执行部署、维护、云 CLI 或网络请求。
