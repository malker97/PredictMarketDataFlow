# `infra/aws/variables.tf`

源码：[infra/aws/variables.tf](../../../../infra/aws/variables.tf) · 基线 `c676e9e`。

## 职责与关联

声明基础设施输入以及保留旧形态的默认值，供 provider.tf/main.tf 使用。

## 主要类型与约束

aws_region/availability_zone 选区域和同 AZ 部署；ami_id 固定 Ubuntu 24.04 amd64 镜像；instance_type 默认 t3.small。subnet_id/security_group_id/key_name/iam_instance_profile/private_ip/ebs_kms_key_id 指向已有网络和身份资源，具体值不在本页复述。data_volume_size_gib 默认 200，number 类型且验证 >=100；其余均 string。

## 函数逐项说明

本文件无具名函数；配置、模板或顶层流程说明如下。

### 顶层流程与边界

这些输入不代表模块管理外部 VPC、SG、KMS 或 IAM；容量校验不能替代数据增长/费用审查，且没有对全部字符串做业务验证。

## 阅读与验证提示

对照 main.tf；不要把秘密放入 tfvars 或提交实际环境标识。

本页仅描述仓库基线，不证明当前部署、挂载或单元启用状态；未执行部署、维护、云 CLI 或网络请求。
