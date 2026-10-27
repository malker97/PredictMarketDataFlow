# `crates/pm-validator/src/retirement.rs`

源码：[retirement.rs](../../../../../crates/pm-validator/src/retirement.rs)；基线：`c676e9e`。

## 职责与关联

为“本轮 catalog 已列入资产，但检查时资产恰好退休、live top 消失”的竞态提供只读见证。`main.rs` 先取得 source identity 和本轮 catalog，冻结 expected assets，再在一次普通 validation 得到 `UNAVAILABLE` 时调用 `inspect_catalog_retirement`。仅证据完全吻合才改成 `RACE_INCONCLUSIVE / NOT_COMPARABLE / WARNING`，原因固定为 `catalog_retired_during_round`；不把缺 view 解释成内容一致或恢复，不删除本轮预期资产行。

source 读取为 `epoch → gate → epoch`；单资产通过 `clients.rs::read_view_with_lifecycle` 的 Redis 7+ `EVAL_RO` 同槽读取 top/snapshot/reference-evidence/lifecycle-token 和 token PTTL。首次资产读来自原 validation，后续顺序是 `catalog_after → second asset → epoch/gate/epoch`。本文件不执行退休删除、不写 Redis、不补抓成功 view 替换原缺失读。

`CatalogRetirementWitness` 同时写入原 checked_at 和原始 source_errors，使离线读者可以重新检查分类，不仅信任输出 verdict。内嵌测试包括共享 JSON 夹具、畸形变体、history coverage 行为及本地 RESP 假服务器验证；假服务器是测试设施，不是线上连接状态说明。

## 主要类型与约束

- `CatalogObservation`：schema/source/published_at_ms、排序唯一 asset_ids、read_at_ms。schema 必须为 `VIEW_SCHEMA_VERSION`（当前 2）；资产集合必须非空、元素非空且严格递增。JSON catalog 解码时以 BTreeSet 排序去重，每个 market 必须有恰好两个 outcomes；原 catalog 的局部解码类型不设置 deny_unknown_fields，不要求整个业务 catalog 拒绝额外字段。
- `SourceIdentityObservation`：epoch_before/after、gate、开始/完成时间；epoch 正且一致，gate schema=1、source 一致、producer 非空、Ready、writers_healthy=Some(true)、raw_gap_epoch 存在，gate 发布必须不晚于 completed 且在 publication freshness 内。前后观察还须 producer、epoch、global invalidation epoch、raw gap epoch 相同。
- `RetirementAssetObservation`：可选 lifecycle token、i64 PTTL、live_keys_absent、起止时间。absence 是 top/snapshot/reference-evidence 三者都无值，不是仅 top 不存在；两次 token 必须相同、TTL 都正且第二次不增加，因此过期、永久 key、重加资产或 token 修订均不能解释竞态。
- token 是 `epoch:revision:producer`；前两项解析为 u64，必须正数且十进制回写与原串相同，拒绝前导零、加号等非规范文本。epoch 匹配 source identity，revision 只检查规范正数，不在本文件与其他 revision 字段比较；producer 为第三段剩余文本并须精确匹配 gate。
- `RetirementRoundContext` 携带冻结 identity/catalog，不序列化；`CatalogRetirementWitness`（schema=1）序列化所有前后证据。四个公开 wire struct 使用 deny_unknown_fields；内嵌 gate/SourceError 的约束由各自类型决定，不扩大为整个输出所有字段都拒绝未知项。
- 时间/epoch 为 u64，schema 为 u8，PTTL 为 i64；serde 类型边界拒绝越界整数而非截断/饱和，正数、时序、freshness 属于第二层语义校验。REST timestamp 是字符串，独立 parse::<u64> 要求正且不晚于 original_checked_at，但不套用 token 的规范十进制回写检查。
- 完整时序：identity_before 完成 ≤ round catalog 读取 ≤ outcome 开始 ≤ first 开始 ≤ first 完成 ≤ original_checked_at ≤ catalog_after 读取 ≤ second 开始 ≤ second 完成 ≤ identity_after 开始，后 identity 自身有合法起止，完成时间必须等于新 outcome.checked_at。新 catalog 发布严格晚于旧 catalog，且排除当前 asset。
- 结果必须有可信 REST 自 hash（报告/计算 hash 非空且相等、match=true），仅原始一个精确的 Redis top missing 错误；当前 source_errors 清空，view 状态/version/timestamp/发布时间和 timestamp_delta 全 None。`valid_catalog_retirement` 未单独检查 view_sync_reason、diff、elapsed 等所有输出字段，不应声称它验证整个结果的所有可能字段。

## 函数逐项说明

### 生产函数与方法

| 函数 | 行号 | 输入 → 输出；行为、失败与副作用 |
|---|---:|---|
| `now_ms` | 67 | 无 → Unix 毫秒 u64；早于 epoch 或转换失败返回 0，不 panic、不返回 error；后续 freshness/时序可据此拒绝材料，但不是独立时钟健康证明。<!-- source-fn: now_ms@67 --> |
| `fresh` | 75 | 发布、读取时间与上限 → bool；要求发布/上限正、发布不晚于读取且年龄不超限，先比较再相减避免下溢。<!-- source-fn: fresh@75 --> |
| `catalog_valid` | 79 | catalog、预期 source、freshness limit → bool；检查 schema/source、新鲜度及非空严格升序资产列表，重复/乱序/空 ID 都不通过。<!-- source-fn: catalog_valid@79 --> |
| `identity_valid` | 89 | source identity、source、limit → bool；epoch 正且双读相等、观察时间有序，gate 的版本/身份/Ready/健康/gap 存在性与 freshness 全部满足才接受。只检查单次 identity，跨观察一致性由总验证器补充。<!-- source-fn: identity_valid@89 --> |
| `token_valid` | 102 | 可选 token 与 identity → bool；splitn(3) 拆 epoch/revision/producer，以匿名闭包校验两个规范正 u64 并匹配 epoch 与 producer，缺失或格式/范围错误均 false，无 I/O。<!-- source-fn: token_valid@102 --> |
| `only_top_missing` | 124 | SourceError 切片 → bool；必须恰有一个 REDIS、stage=`top_lookup`、message=`top key was absent` 的错误，其他错误或额外错误不可借退休抹除。<!-- source-fn: only_top_missing@124 --> |
| `valid_catalog_retirement` | 131 | outcome 与冻结 expected_assets → bool；独立验证输出分类、REST 自 hash、原错误、两次 catalog/identity/absence/token/TTL 和完整时间关系。要求 expected_assets 与原 catalog 列表精确相等且包含当前资产，后 catalog 删除资产并更新发布；任何缺失/改变都 false，不修改 outcome 或给出内容恢复结论。<!-- source-fn: valid_catalog_retirement@131 --> |
| `decode_catalog_observation` | 195 | source/limit/read_at/JSON → `Result<CatalogObservation>`；反序列化 catalog，每个 market 两个 outcome，收集 BTreeSet 得排序去重资产后调用 catalog_valid。格式或身份/freshness/空集合错误为 RedisReadError，未知 catalog 字段可忽略。<!-- source-fn: decode_catalog_observation@195 --> |
| `RedisViewReaderClient::read_catalog_observation` | 240 | source/limit → 异步 catalog observation；GET source catalog，缺 key 返回 catalog is absent，成功后记录 now_ms 并调用解码校验，不写目录数据。<!-- source-fn: read_catalog_observation@240 --> |
| `RedisViewReaderClient::read_source_identity` | 252 | source → 异步 identity；记录开始，GET producer epoch、GET 并解码 gate、再 GET epoch，结束记录完成时间。这里只采集，两个 epoch 的一致性和 gate freshness 在 identity_valid 中判断；命令/缺 gate/JSON 错误向上传播。<!-- source-fn: read_source_identity@252 --> |
| `RedisViewReaderClient::read_retirement_asset` | 282 | asset → 异步 RetirementAssetObservation；调用同槽 lifecycle 只读脚本并取 retirement 字段，依赖该方法总设置字段的不变式，违反则 expect panic。<!-- source-fn: read_retirement_asset@282 --> |
| `RedisViewReaderClient::inspect_catalog_retirement` | 294 | round context 与可变 inspection → 异步 `Result<()>`；仅原 Unavailable、REST trusted、唯一 top missing 且首次 absence/token/TTL/identity 可用才发起后续三组读。克隆候选并附 witness、延长 checked_at/elapsed、设置 race 分类，只在总验证器通过时替换 inspection.outcome；证据不合格保留原值，读取异常返回 Err，绝不部分提交候选。<!-- source-fn: inspect_catalog_retirement@294 --> |

### 内嵌测试与 helper

| 函数 | 行号 | 输入 → 输出；断言及副作用 |
|---|---:|---|
| `tests::fixture` | 364 | 无 → ValidationOutcome；编译期 include 正向 JSON 再严格类型解码，夹具不兼容会 unwrap panic，不进行运行时服务访问。<!-- source-fn: fixture@364 --> |
| `tests::retirement_preserves_expected_rows_and_is_never_content_recovery` | 369 | 无 → 单元；正向 witness 对冻结 a/b 合法、错 expected list 不合法。通过 HistoryTracker 先写 dirty 再写 race，断言不产生 recovered_from、本轮保留 a/b 两行而只有 b 的 Exact 算 content resolved，历史计数保留 dirty/race。<!-- source-fn: retirement_preserves_expected_rows_and_is_never_content_recovery@369 --> |
| `tests::malformed_stale_readded_or_wrong_producer_retirement_is_rejected` | 402 | 无 → 单元；逐个 JSON pointer 篡改 schema、TTL/token、absence、producer/epoch/gate、catalog source/重加/时间、错误来源、freshness、verdict/content/reason/witness，能反序列化的变体也须被总验证器拒绝。<!-- source-fn: malformed_stale_readded_or_wrong_producer_retirement_is_rejected@402 --> |
| `tests::shared_overflow_fixtures_are_rejected_by_rust_wire_types` | 459 | 无 → 单元；读取 13 组共享 changes，在正常 fixture 的相应 pointer 替换，断言转 ValidationOutcome 必须报错；验证整数 wire 范围，不是仅依赖谓词判断次序。<!-- source-fn: shared_overflow_fixtures_are_rejected_by_rust_wire_types@459 --> |
| `tests::extra_source_errors_and_untrusted_rest_never_attempt_retirement_reads` | 478 | 无 → 异步测试；使用不可用本地端点分别验证 REST 不可信、首次 token TTL 失效、附加 REST 错误时直接返回并保留原 outcome，因此无需网络读也能通过测试。<!-- source-fn: extra_source_errors_and_untrusted_rest_never_attempt_retirement_reads@478 --> |
| `tests::complete_read_protocol_records_retirement_once_and_readd_stays_unavailable` | 539 | 无 → 异步测试；启动本地 TCP RESP 假服务器，仅接受预期只读命令，断言后续顺序 catalog/asset/epoch/gate/epoch 且资产四 key 同槽。同 token 时验证 witness 和 elapsed 延长、保留原错误；第二 token revision 改变模拟 readd，必须保持原 Unavailable。<!-- source-fn: complete_read_protocol_records_retirement_once_and_readd_stays_unavailable@539 --> |

## 阅读与验证提示

- 关联 [clients.rs](../../../../../crates/pm-validator/src/clients.rs) 的 `read_view_with_lifecycle` 与 [main.rs](../../../../../crates/pm-validator/src/main.rs) 的轮次 context/expected assets 冻结；[正向 fixture](../tests/fixtures/catalog-retirement-v1.json.md) 和 [整数反例](../tests/fixtures/catalog-retirement-invalid-integers.json.md) 提供跨语言契约样例。
- 可本地运行（本任务未运行）：`cargo test -p pm-validator retirement::tests`；共享 Python 契约测试入口为 `python3 -m unittest discover -s infra/aws -p 'test_retirement_witness.py'`。这些是测试命令，不是服务运维/部署脚本。
- 此见证只解释 catalog retirement 与一轮已启动检查交错的读竞态，不证明订单簿内容一致、reference lineage replay 成功、历史故障已恢复或系统全局健康。证据不完整就保留原 Unavailable；expected rows 不随新 catalog 悄悄缩小。
- 不要使用浮点或 JavaScript Number 精确性假设来处理共享超大整数反例；token 数字也不能通过浮点转换。有限几个样例不等于穷举所有非法 wire 形式；Serde 类型和完整语义检查共同构成边界。
