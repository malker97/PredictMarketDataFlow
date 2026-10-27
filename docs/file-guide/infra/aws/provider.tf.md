# `infra/aws/provider.tf`

源码：[infra/aws/provider.tf](../../../../infra/aws/provider.tf) · 基线 `c676e9e`。

## 职责与关联

选择 AWS provider 的区域；由同目录 Terraform 模块消费。

## 主要类型与约束

唯一 provider 块将 region 绑定 var.aws_region；不内嵌访问密钥，也不指定 profile。认证依赖操作者外部环境。

## 函数逐项说明

本文件无具名函数；配置、模板或顶层流程说明如下。

### 顶层流程与边界

本文件不创建资源，不定义网络或授权边界；区域变更必须结合资源/state 评审。

## 阅读与验证提示

静态对照 variables.tf、versions.tf；不运行云 CLI。

本页仅描述仓库基线，不证明当前部署、挂载或单元启用状态；未执行部署、维护、云 CLI 或网络请求。
