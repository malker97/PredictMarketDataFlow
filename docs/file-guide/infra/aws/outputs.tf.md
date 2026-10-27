# `infra/aws/outputs.tf`

源码：[infra/aws/outputs.tf](../../../../infra/aws/outputs.tf) · 基线 `c676e9e`。

## 职责与关联

向 Terraform 调用者暴露替代实例与数据卷标识。

## 主要类型与约束

instance_id/public_ip/private_ip 引用 aws_instance.polymarket；data_volume_id 引用 aws_ebs_volume.data。没有 sensitive 标记，输出会暴露基础设施身份，应限制 state 和计划的分发。

## 函数逐项说明

本文件无具名函数；配置、模板或顶层流程说明如下。

### 顶层流程与边界

输出取决于实际 apply/state，并非这里保存了当前主机地址；不复制具体地址或资源身份。

## 阅读与验证提示

静态检查 main.tf 中引用资源名称；本次不读取 state。

本页仅描述仓库基线，不证明当前部署、挂载或单元启用状态；未执行部署、维护、云 CLI 或网络请求。
