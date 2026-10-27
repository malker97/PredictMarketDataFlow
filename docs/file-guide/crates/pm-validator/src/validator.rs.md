# `crates/pm-validator/src/validator.rs`

源码：[validator.rs](../../../../../crates/pm-validator/src/validator.rs)，基线 `c676e9e`。

## 职责与关联

`MirrorValidator<R,C>` 以独立 reader 同时读取 Redis 视图和 REST book，产生一份 outcome 或带原始解码文档的 inspection。它不修复、不发布、不重试、不改 Redis，也不写报告；`main.rs` 调度检查，`report.rs` 负责追加历史，`tests/validator.rs` 用固定时钟与 stub 验证语义。

## 主要类型与约束

- `ValidatorConfig` 三个 Duration 独立：exchange freshness 默认 **10,000ms**，publication freshness 默认 **150,000ms**，race tolerance 默认 **5,000ms**。前两者拒绝零；race 可为零。Duration 转毫秒必须可放进 u64，非零亚毫秒值会截断为 0ms，构造并不额外拒绝这种情况。
- exchange 检查视图订单簿交易所时间；publication 同时检查 top/snapshot 本地发布时间。年龄 **大于**阈值才 stale，未来时间也 fail-closed。REST 时间不要求落在 exchange age 阈值内，但必须可解析且不晚于检查时刻。
- `InspectionSources` 暂存所有可成功解码的输入及 reference evidence 解码错误；可解码不等于可信。`view_snapshot_trusted` 在视图所有内部不变式通过后置 true，`rest_book_trusted` 独立检查 REST 身份/时间/hash/重复价格，不由最终 verdict 决定。
- Redis 视图 schema 必须 2，reference evidence schema 必须 1。只有 Synced top 才进入 snapshot gate；Pending/Dirty/Resyncing 都是 ViewDirty。Synced 却缺失/坏 snapshot 是 Drift，不伪装为生产者自报 dirty。
- 视图不变式包括资产/condition/view version/timestamp/hash 关联、同步状态与原因、链容量/格式/相邻去重/强尾/派生证明元数据、价格去重和买降卖升、top 最佳价及 spread。这里并不独立重算 view 完整 summary hash，而是把生产者 verified hash 与结构约束、REST 独立重算 hash 对照。

### 判定优先级与内容维度

1. 即便 Redis 失败也保留 REST hash/错误诊断；top 缺失/解码/schema 错为 Unavailable，非 Synced 为 ViewDirty。
2. snapshot schema 错为 Unavailable；内部视图不变式失败为 Drift/NotComparable。通过后累计两维新鲜度原因，不立刻返回 stale。
3. REST 缺失、资产错误、时间坏/未来、reported 与 calculated hash 不符或重复档位 → Unavailable；stale 不得掩盖坏 REST。
4. 对可信双方构建完整深度差异及 hash 关系；condition 不同为 Drift/NotComparable。同 timestamp 才比较内容：完全一致为 Exact comparison，若 view stale 则 verdict ViewStale；不一致且 REST 匹配有效严格先前 WS 链条目为 ReferenceStale comparison，verdict 也受 view stale 覆盖；其他 mismatch 即使 view 旧也为 Drift。
5. 不同 timestamp 保持 NotComparable：view stale 优先；否则非零差值 ≤ race 阈值为 RaceInconclusive；仅 view 落后 REST 且 race < gap ≤ exchange freshness 为 ViewStale；其余为 Drift。这不是给任意同时间戳差异设置宽限期。

## 函数逐项说明

| 函数 | 行号 | 输入 → 输出；行为、失败与副作用 |
| --- | --- | --- |
| `ValidatorConfig::default` <!-- source-fn: default@36 --> | 36 | 无输入 → 三维默认 Duration；无 IO，不把 publication 阈值复用于 exchange。 |
| `MirrorValidator::new` <!-- source-fn: new@81 --> | 81 | 两 reader、config → validator 或配置错误；分别拒绝 exchange/publication 零值并做毫秒溢出检查，保存 reader 不连接服务。 |
| `MirrorValidator::validate_asset` <!-- source-fn: validate_asset@105 --> | 105 | asset → outcome；调用内部 inspection 并丢弃文档，在两个源读取完成后用真实系统时间判断新鲜度。 |
| `MirrorValidator::validate_asset_at` <!-- source-fn: validate_asset_at@110 --> | 110 | asset、固定 checked_at → outcome；开始/完成墙钟均固定用于确定性测试，但耗时仍以 Instant 计量。 |
| `MirrorValidator::inspect_asset` <!-- source-fn: inspect_asset@117 --> | 117 | asset → inspection；保留本次成功解码的完整输入、可信位及 locator 诊断，以真实墙钟评估。 |
| `MirrorValidator::inspect_asset_at` <!-- source-fn: inspect_asset_at@122 --> | 122 | asset、固定时间 → inspection；固定时钟版本不省略任何校验或源请求。 |
| `MirrorValidator::inspect_asset_inner` <!-- source-fn: inspect_asset_inner@131 --> | 131 | asset、可选固定时钟 → inspection；`tokio::join!` 各调用一次 reader，初始化诊断并按上面的 gate/判定优先级短路返回。局部 `completed!` 宏统一完成输出，匿名 invariant 闭包累计内部不变式错误；保留原解码文档而不改源状态，失败编码在 verdict/reasons/source_errors 中。 |
| `decode_top` <!-- source-fn: decode_top@669 --> | 669 | payload、可变 outcome → 可选 top；缺键或 JSON 错追加 Redis lookup/decode 错误及去重原因并返回 None，schema 由主流程检查。 |
| `decode_snapshot` <!-- source-fn: decode_snapshot@699 --> | 699 | payload、outcome → 可选 snapshot；缺失或坏 JSON 记录结构化错误，调用者将 Synced top 下的 None 判为 Drift，不自行检查 schema。 |
| `duration_ms` <!-- source-fn: duration_ms@729 --> | 729 | Duration、字段名 → u64 毫秒或 `DurationTooLarge`；as_millis 截断亚毫秒并以字段名定位溢出。 |
| `unix_timestamp_ms` <!-- source-fn: unix_timestamp_ms@734 --> | 734 | 无输入 → Unix 毫秒；系统时间早于 epoch 或转换溢出则回落 0，不 panic。 |
| `finish` <!-- source-fn: finish@742 --> | 742 | outcome、verdict、耗时 → 完成 outcome；设置 Exact=Info，ReferenceStale/ViewDirty/Race=Warning，ViewStale/Unavailable=Error，Drift=Critical，耗时溢出饱和至 u64::MAX。 |
| `finish_inspection` <!-- source-fn: finish_inspection@760 --> | 760 | outcome/结论/耗时、两可信位、sources → inspection；调用 finish，克隆原输入与 retirement。仅可信 snapshot 才尝试绑定 locator，失败转可选诊断，不改严格 verdict。 |
| `trusted_reference_producer` <!-- source-fn: trusted_reference_producer@794 --> | 794 | sources → `(producer ID, root seq)` 或静态原因码；要求 top/snapshot/evidence 存在、schema 1、非空 producer、正 root，并逐项绑定 asset/condition/version/timestamp/hash/publication。它只定位同读归档，不证明完整 reference fork。 |
| `rest_book_is_trusted` <!-- source-fn: rest_book_is_trusted@855 --> | 855 | book、目标 asset、checked_at → bool；拒绝错误资产、空 market/hash、坏/未来时间、重算 hash 不同及任侧重复价格，不要求输入档位已排序。 |
| `update_hash_relations` <!-- source-fn: update_hash_relations@874 --> | 874 | 可变 hashes → `()`；更新 top/snapshot、REST reported/calculated 和跨源成对关系；all_three 指 top、REST reported、REST calculated，snapshot 一致性单独记录/校验。 |
| `pair_equal` <!-- source-fn: pair_equal@893 --> | 893 | 两可选字符串 → 可选 bool；双方齐全才比较，任缺一侧返回 None，避免将未知当相等或不等。 |
| `is_lowercase_sha1` <!-- source-fn: is_lowercase_sha1@900 --> | 900 | 字符串 → bool；严格 40 字节数字或小写 a-f，只做格式检查不重算摘要。 |
| `rest_hash_is_strict_prior_verified_ws_state` <!-- source-fn: rest_hash_is_strict_prior_verified_ws_state@907 --> | 907 | snapshot、REST hash、检查时间 → bool；排除当前 hash 和链尾，仅先前条目同 hash 且证明在检查时有效才授权 ReferenceStale。 |
| `ws_hash_proof_metadata_is_valid` <!-- source-fn: ws_hash_proof_metadata_is_valid@920 --> | 920 | entry、publication 时间 → bool；两个 proof 字段均无是强证明；均有则创建不能晚于发布、截止减创建必须恰为共享 TTL（5 秒），单边缺失或减法失败拒绝。 |
| `ws_hash_proof_is_valid_at` <!-- source-fn: ws_hash_proof_is_valid_at@935 --> | 935 | entry、checked_at → bool；强证明总有效，派生证明要求 created ≤ checked < deadline，恰到截止即无效，字段不成对拒绝。 |
| `push_reason` <!-- source-fn: push_reason@948 --> | 948 | 可变 reason 列表、reason → `()`；只在尚不存在时追加，保持首次发现顺序，无 IO。 |
| `level_map` <!-- source-fn: level_map@954 --> | 954 | 档位切片 → 按价格排序的 map 与重复价列表；重复时 map 保留后值并记录重复，调用者据此拒绝不可信簿。 |
| `levels_are_ordered` <!-- source-fn: levels_are_ordered@965 --> | 965 | 档位、side → bool；相邻 bid 必须严格降价、ask 严格升价，空/单档自然成立，相等价格不通过。 |
| `best_bid` <!-- source-fn: best_bid@972 --> | 972 | 价格 map → 可选档位；取最大价格及其数量，空簿为 None，不依赖原输入顺序。 |
| `best_ask` <!-- source-fn: best_ask@978 --> | 978 | 价格 map → 可选档位；取最小价格，空簿为 None。 |
| `spread` <!-- source-fn: spread@984 --> | 984 | 可选最佳买卖档 → 可选 Price；用 scaled ask-bid 检查减法及价格合法性，缺边或非法差值返回 None，不 panic。 |
| `diff_levels` <!-- source-fn: diff_levels@990 --> | 990 | side、view/REST map → 差档列表；对双方价格并集排序，仅输出数量不同或单边缺失的价格，保留可选数量的字符串形式。 |
| `check_freshness` <!-- source-fn: check_freshness@1015 --> | 1015 | reason 列表、checked_at、阈值、具名时间组 → 是否任项 stale；未来与 age > limit 分别追加 `_in_future`/`_stale`，遍历所有项以保留各时钟域诊断，等于阈值仍有效。 |

## 阅读与验证提示

`clients.rs` 决定网络错误边界；`model.rs` 定义序列化默认值；`report.rs` 按 comparison 而不是仅 verdict 生成 coverage。可运行 `cargo test -p pm-validator --test validator`（文档任务不执行）。普通引擎的 ReferenceStale 与回顾性 ReferenceFork Reconciled 不同：前者是当前有效链授权，后者必须独立证据证明且保留原 DRIFT；reference locator 缺失本身不改变普通检查结论。
