# `crates/pm-validator/tests/fixtures/catalog-retirement-v1.json`

源码：[catalog-retirement-v1.json](../../../../../../crates/pm-validator/tests/fixtures/catalog-retirement-v1.json)；基线：`c676e9e`。

## 职责与关联

这是 catalog retirement race 的正向 `ValidationOutcome` wire fixture，不是在线日志、配置或完整 reference replay proof。Rust `retirement.rs::tests::fixture` 用 include_str 编译进测试；`infra/aws/test_retirement_witness.py`、`infra/aws/test_audit_validator_rounds.py` 和 `infra/soak/tests/continuity.sh` 也读取它，保持运行时、离线审计与连续性测试对“退休不等于内容恢复”的解释一致。

## 主要类型与约束

### 输出分类和 REST 自校验

- 目标资产 `a`，本轮 started=100004，最终 checked=100013，elapsed=9；verdict 为 `RACE_INCONCLUSIVE`，content 为 `NOT_COMPARABLE`，severity 为 `WARNING`，reason_codes 只有 `catalog_retired_during_round`。
- exchange freshness=10000、publication freshness=150000、race tolerance=5000 毫秒；退休谓词主要使用 publication freshness，不能说三个上限都参加了同一个退休 freshness 判断。
- 当前 source_errors 为空，但原始缺 key 错误保存在 witness 内，不是抹去审计记录。view_sync_state/reason/version/timestamp/两种发布时间、timestamp_delta 都为 null，没有伪造可比较 view。
- REST timestamp 字符串 `99999` 正且不晚于 original checked。REST reported/calculated hash 都是同一个 40 位 a 字符串，match=true；所有 view 相关 hash 比较为空。这里仅给类型/分类契约输入，没有附完整 REST order book，不可据此独立计算或认证真实订单簿。
- diff 的 levels 为空，各方 best bid/ask 为 null；这些字段表达缺少可比较 view，并非说明实际市场盘口为空。JSON 没显式携带的可选字段由 Rust 输出模型的解码规则处理。

### retirement witness

| 区域 | 关键值 | 契约意义 |
|---|---|---|
| witness schema | 1 | witness 的版本与 catalog schema=2、gate schema=1 分开解释。 |
| round_catalog | source=`crypto-hourly`、publish=99995、read=100003、assets=[a,b] | 冻结本轮 expected assets，a 即使退休也保留本轮结果行。列表已严格排序且唯一。 |
| identity_before | epoch 双读均 3、start=100000、complete=100002 | catalog 读取前取得一致 source identity。 |
| before gate | producer=`producer-1`、publish=99990、Ready、global invalidation=0、raw gap=0、writers healthy=true | 初始 source 健康且 publication 未过期，gap=0 是 Some(0) 而非缺失。 |
| first | token=`3:7:producer-1`、PTTL=86400000、live_keys_absent=true、100004..100005 | 原 validation 的同槽读：三种 live key 都缺失，但 lifecycle token 仍存在且有正 TTL。 |
| original_checked_at_ms | 100005 | 原 Unavailable 完成时间，后续读取不能回溯冒充原观察。 |
| catalog_after | publish=100006、read=100008、assets=[b,c] | 比旧 catalog 更新且排除 a；不是把 expected assets 改为 b/c。 |
| second | 同 token、PTTL=86399997、absence=true、100009..100010 | 没有 revision 改变或 TTL 续长，排除重加资产一类不稳定证据。 |
| identity_after | epoch 双读均 3、100011..100013 | 后 source 身份与前者保持同 epoch/producer/失效 epoch/gap，完成时间即最终 checked。 |
| after gate | publish=100006，其余身份/健康字段与前一致 | gate 内容不必逐字相同；发布时间可以前进，但身份与失效边界不可变化。 |
| original_source_errors | 单个 REDIS/top_lookup/`top key was absent` | 只有这一种原始错误可解释为退休竞态，REST 失败等额外错误不能覆盖。 |

token 的 epoch=3、revision=7 是规范正 u64 文本，producer 精确匹配 gate；PTTL 是 i64。所有毫秒/epoch 的 JSON 数字必须落在 Rust u64 范围，schema 落在 u8；还要通过正值、freshness、时序等语义校验。此正向样例的小整数不会暴露浮点精度问题，须结合反例阅读。

完整时序为：identity_before 完成 100002 ≤ catalog read 100003 ≤ outcome start/first start 100004 ≤ first complete/original checked 100005 ≤ catalog_after read 100008 ≤ second start 100009 ≤ second complete 100010 ≤ identity_after start 100011 ≤ identity_after complete/最终 checked 100013。catalog_after 发布在 first 之后是本 fixture 的安排；谓词要求它比旧 catalog 发布时间严格更新，不应扩大为额外未实现条件。

## 函数逐项说明

本文件无具名函数，因此没有 source-fn 标记；它是一个 JSON 对象，不含可执行逻辑。具体行为由 `retirement.rs` 的解码、`valid_catalog_retirement` 和使用该 outcome 的 history/audit 逻辑定义。

## 阅读与验证提示

- 对照 [retirement.rs 讲解](../../src/retirement.rs.md) 的总谓词和全部测试。正向验证不仅看 verdict，还须独立校验 witness；改变 token、source、catalog、TTL、错误列表或时序应 fail closed。
- 对照 [整数越界反例](catalog-retirement-invalid-integers.json.md)，不要将合法 fixture 的成功推广成任何大小整数都可接受。
- 可本地运行（本任务未执行）：`cargo test -p pm-validator retirement::tests`、`python3 -m unittest discover -s infra/aws -p 'test_retirement_witness.py'`。不需部署或连接真实服务。
- 此记录的 race 可以计入完整 expected-row coverage，但不能计入 content resolved，也不能触发从历史 dirty 的内容恢复；这些差别有 Rust history 测试覆盖。
