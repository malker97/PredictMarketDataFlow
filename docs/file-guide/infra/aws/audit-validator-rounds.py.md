# `infra/aws/audit-validator-rounds.py`

源码：[infra/aws/audit-validator-rounds.py](../../../../infra/aws/audit-validator-rounds.py) · 基线 `c676e9e`。

## 职责与关联

显式validator run的fail-closed离线JSONL审计器，由证据collector作为部署门禁调用。

## 主要类型与约束

AuditFailure 是门禁异常；require不用Python assert，优化模式也有效。允许记录validation/summary与固定verdict/content枚举；退役见证必须按独立V1结构严审，非退役记录由其他门禁继续判断。

## 函数逐项说明

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
| --- | --- | --- | --- |
| `require` <!-- source-fn: require@33 --> | 33 | 布尔条件、消息对象 → None或异常 | 条件假时把消息转字符串并抛AuditFailure；显式检查不受PYTHONOPTIMIZE关闭assert影响。 |
| `valid_catalog_retirement` <!-- source-fn: valid_catalog_retirement@39 --> | 39 | 记录、可选expected资产 → bool | 无退役见证且无退役reason则不干预普通记录；有退役声明则检查唯一reason、WARNING/NOT_COMPARABLE、原始Redis缺key错误、可信REST、前后catalog退役、同producer/epoch/gap与两次lifecycle证据及有序时间。字段/类型/解析异常返回False，不将退役算为内容已解决。 |
| `valid_catalog_retirement.keys` <!-- source-fn: keys@49 --> | 49 | 值、空格分隔字段名 → bool | 嵌套helper要求值为dict且键集合精确一致，拒绝缺字段及额外字段。 |
| `valid_catalog_retirement.integer` <!-- source-fn: integer@52 --> | 52 | 值、最小/最大值 → bool | 嵌套helper用type is int排除bool，并限制范围，缺省为u64非负区间。 |
| `valid_catalog_retirement.fresh` <!-- source-fn: fresh@55 --> | 55 | 发布时间、读取时间、上限 → bool | 嵌套helper要求正发布时间、读取不早于发布且差值不超过limit，约束见证的新鲜度。 |
| `valid_catalog_retirement.catalog` <!-- source-fn: catalog@58 --> | 58 | catalog、source、limit → bool | 嵌套helper核对V2精确字段、同源、非空字符串资产及排序去重和新鲜度；外层捕获字段访问异常。 |
| `valid_catalog_retirement.identity` <!-- source-fn: identity@67 --> | 67 | 身份快照、source、limit → bool | 嵌套helper要求前后epoch相等且正、时段不逆序，gate精确V1字段、ready且writer healthy，producer非空、gap/invalidation合法、新鲜；用于排除换进程或失效期间的假退役。 |
| `valid_catalog_retirement.asset` <!-- source-fn: asset@81 --> | 81 | 资产见证 → bool | 嵌套helper核对lifecycle token、正i64 PTTL、live_keys_absent=true和合法时段；两次token相等及TTL递减由外层检查。 |
| `parse_args` <!-- source-fn: parse_args@126 --> | 126 | 进程参数 → Namespace | 解析必填JSONL Path和必填--run-id，缺少/非法CLI由argparse打印帮助并非零退出。 |
| `main` <!-- source-fn: main@135 --> | 135 | CLI指定文件/run → stdout统计或异常 | 加载所有记录、验证末段run/完整连续轮次及每轮资产覆盖，逐行做枚举/退役/无错误校验并累计dirty恢复和解决资产。最终零漂移/不匹配/不可用且全部资产内容解决才输出PASS，任何require失败中止，无业务写入。 |

### 顶层流程与边界

读完整JSONL，选定run必须是末尾追加段，至少10轮且round/validation sequence从1连续；每轮摘要complete、catalog成功，expected资产多重集/count匹配，缺失/重复/mismatch为空，non-resync drift为0。所有行检查source errors及枚举；VIEW_DIRTY最多连续两轮且审计边界前必须内容恢复，退役不算恢复。拒绝DRIFT/UNAVAILABLE/MISMATCH，所有曾expected资产至少内容解决一次，最后打印PASS统计JSON；AuditFailure转非零退出，畸形JSON/IO等也会非零而非伪PASS。

## 阅读与验证提示

对照 test_audit_validator_rounds.py、test_retirement_witness.py；只列 `python3 -m unittest infra/aws/test_audit_validator_rounds.py infra/aws/test_retirement_witness.py`，本次不运行。

本页仅描述仓库基线，不证明当前部署、挂载或单元启用状态；未执行部署、维护、云 CLI 或网络请求。
