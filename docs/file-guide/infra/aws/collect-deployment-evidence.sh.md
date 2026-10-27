# `infra/aws/collect-deployment-evidence.sh`

源码：[infra/aws/collect-deployment-evidence.sh](../../../../infra/aws/collect-deployment-evidence.sh) · 基线 `c676e9e`。

## 职责与关联

部署/维护前证据收集与封存入口；由 polymarket-maintenance.sh 调用，验证器轮次审计委托 audit-validator-rounds.py。

## 主要类型与约束

闭合 profile 仅 aws/vm，无任意 URL/unit/path override；单一NAME仅字母数字点下划线连字符且首字符字母数字，输出固定 /data/polymarket/deployments/NAME，拒绝覆盖。校验辅助选项可无root运行；实际收集要求root。set -euo pipefail，参数数量错误退出2，其余不变量/IO失败非零。

## 函数逐项说明

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
| --- | --- | --- | --- |
| `comparison_passes` <!-- source-fn: comparison_passes@4 --> | 4 | 请求asset ID及stdin JSON → jq状态 | 要求返回资产一致、verdict/content在允许集合、source_errors为空数组、REST/view可信、REST自校验通过且view为Synced；缺失/类型错误/不匹配均不通过。 |
| `validator_run_id_matches_process` <!-- source-fn: validator_run_id_matches_process@23 --> | 23 | run_id、PID、进程起始毫秒 → 0/1 | 验证正整数格式，解析时间-PID；PID必须相等且run时间在进程启动后0至60000毫秒，防止把旧追加run冒充当前进程。 |
| `apply_profile` <!-- source-fn: apply_profile@39 --> | 39 | aws或vm → 全局profile/unit/path/origin | 固定映射validator unit、JSONL与dashboard位置；未知值打印错误返回2。VM采用既定主机路径与LAN端点，本页不复制身份/地址。 |
| `show_profile` <!-- source-fn: show_profile@61 --> | 61 | 当前profile变量 → 键值文本 | 打印四个映射字段供操作审查和测试；不访问systemd或网络，实际输出可能包含主机路径，应谨慎分享。 |
| `vm_proof_matches` <!-- source-fn: vm_proof_matches@68 --> | 68 | 期望run/start与stdin proof → jq状态 | 检查schema、marketdata unit、START/RUN一致、受信release路径形状及manifest/binary派生路径和64位小写哈希；仅元数据门禁，运行时/realpath检查由主流程补足。 |
| `vm_proof_matches_runtime` <!-- source-fn: vm_proof_matches_runtime@87 --> | 87 | PID、InvocationID、重启数、启动双时钟、二进制与manifest哈希及stdin → 状态 | 先校验数值/十六进制格式，再要求proof所有字段等于当前运行值，live与release二进制哈希同时相等；不匹配即失败。 |
| `capture_clock_status` <!-- source-fn: capture_clock_status@121 --> | 121 | 证据目录 → 时钟证据文件/状态 | 有chronyc则写provider标记并收集tracking/sources，否则用timedatectl；保留工具失败状态，不安装或启用时钟服务。会覆盖目标同名输出文件。 |

### 顶层流程与边界

source 时只定义helper。直接运行先处理校验选项/profile，再校验root/name与validator身份，创建0750证据目录、复制JSONL并绑定当前PID唯一run，执行显式run审计；VM额外校验START/RUN/proof、无breach、规范release根及live/proc/release哈希。随后获取health/catalog/逐资产comparison，收集systemd、时钟、挂载、磁盘、Redis、socket、日志、安装哈希，重查进程与VM sidecar不变，生成并核验MANIFEST，再chmod文件0440/目录0550。不修改服务但会联网HTTP/本机Redis并写证据；失败会留未封存目录，不可当PASS。

## 阅读与验证提示

对照 test_collect_deployment_evidence.sh、test_audit_validator_rounds.py；本次不运行collector或请求端点。通用逐资产门禁允许指定暂态verdict，但仍要求可信REST/view、Synced和无source_errors，不等价于仅EXACT。

本页仅描述仓库基线，不证明当前部署、挂载或单元启用状态；未执行部署、维护、云 CLI 或网络请求。
