# `infra/aws/main.tf`

源码：[infra/aws/main.tf](../../../../infra/aws/main.tf) · 基线 `c676e9e`。

## 职责与关联

创建替代 EC2、独立加密数据卷及卷挂载关系。云网络与身份来自变量，不由此模块创建。

## 主要类型与约束

common_tags 标识项目、环境和管理方式。实例采用输入 AMI/形态/子网/地址/安全组/SSH key/SSM profile，分配公网地址；不开放安全组规则。IMDSv2 必需、hop limit=1，metadata tags 关闭；标准 CPU credits、1核2线程，不开详细 monitoring。根 gp3 10 GiB、加密、3000 IOPS/125吞吐，随实例删除；数据 gp3 默认 200 GiB、同 AZ、加密且 prevent_destroy。

## 函数逐项说明

本文件无具名函数；配置、模板或顶层流程说明如下。

### 顶层流程与边界

user_data 用 templatefile 注入维护脚本和配置；user_data_replace_on_change=true 会导致实例替换。数据卷经 /dev/sdf attachment 接上，但这里没有格式化、fstab 或证据 bind mount 配置；设备名也不等同来宾实际 NVMe 名称。实例允许 API termination，保护卷不等于保护实例。

## 阅读与验证提示

对照 cloud-init.sh、variables.tf、host/storage.conf；不执行 plan/apply 或读取实际 state。

本页仅描述仓库基线，不证明当前部署、挂载或单元启用状态；未执行部署、维护、云 CLI 或网络请求。
