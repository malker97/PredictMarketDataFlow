# `infra/aws/test_collect_deployment_evidence.sh`

源码：[infra/aws/test_collect_deployment_evidence.sh](../../../../infra/aws/test_collect_deployment_evidence.sh) · 基线 `c676e9e`。

## 职责与关联

证据collector辅助门禁的shell回归，不执行完整root收集路径。

## 主要类型与约束

构造可信comparison JSON后用jq做字段缺失/null/类型/未知值变异；辅助CLI在root检查前退出，profile与VM proof测试无服务查询。source collector后用临时PATH假chronyc/timedatectl验证时钟分支。

## 函数逐项说明

本文件无具名函数；配置、模板或顶层流程说明如下。

### 顶层流程与边界

校验资产ID绑定、枚举组合、无source error、run起始时间0到60秒及PID、闭合profile精确映射、VM release/proof/runtime哈希身份；grep检查主流程绑定代码仍在。clock失败必须传播。EXIT trap后设置会替换早先trap，故不能声称所有临时目录都总被清理。脚本本身没有具名函数，source导入函数由原文件页面解释。

## 阅读与验证提示

只列 `bash infra/aws/test_collect_deployment_evidence.sh`；需jq与bash，测试用硬编码VM身份本页不复制。未运行，不能以静态grep替代真实collector集成验收。

本页仅描述仓库基线，不证明当前部署、挂载或单元启用状态；未执行部署、维护、云 CLI 或网络请求。
