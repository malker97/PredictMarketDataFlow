# `crates/pm-validator/tests/validator.rs`

源码：[validator.rs](../../../../../crates/pm-validator/tests/validator.rs)，基线 `c676e9e`。

## 职责与关联

这是 validator 引擎与严格报告的集成测试，不是业务入口。通过公共 re-export API 注入 Redis/REST stub、使用固定检查时间，验证三方 hash、全深度、可信 inspection、reference locator、两维新鲜度、race 和 append-only 历史/目录覆盖。无需真实 Redis、HTTP 或证据目录；reference-fork 回顾性投影的专项测试另在 `src/report.rs`。

## 主要类型与约束

- `StubRedis` / `StubRest` 保存固定 Result 和共享原子调用计数，trait impl 返回结果克隆，不连接服务。计数可用于断言每轮各读一次且无 retry。
- `ASSET`、`MARKET` 是测试身份；`signed_book` 的 signed 指独立计算 summary hash，**不是数字签名**。全部价格/数量经业务类型解析，错误测试夹具会 `expect/unwrap` panic。
- `synced_view` 构造 schema 2、view version 42 的 top/snapshot，买档降序卖档升序、spread 由 scaled 差值得出；附加 reference evidence 为独立 schema 1。测试 JSON 中的路径仅作为模型字段，不在本文件打开。
- 时间全部为毫秒。派生 prefix 窗口排他截止，age/race 阈值边界则包含等号。exchange 与 publication 不可混用，旧 timestamp 同步簿仍可内容 Exact。
- comparison 与 verdict 独立：coverage 用 comparison，恢复 continuity 用 verdict。resolved=Exact+ReferenceStale；complete 只表示检查覆盖，不表示内容可比。

## 函数逐项说明

### Stub 与 helper

| 函数 | 行号 | 输入 → 输出；行为、失败与副作用 |
| --- | --- | --- |
| `StubRedis::returning` <!-- source-fn: returning@29 --> | 29 | 固定 Redis Result → stub；调用计数初始化为 0，无 IO。 |
| `RedisViewReader for StubRedis::read_view` <!-- source-fn: read_view@38 --> | 38 | reader、asset（忽略）→ boxed future；先以 SeqCst 增调用数，再异步返回保存结果克隆，不能用于验证请求身份是否被正确传递。 |
| `StubRest::returning` <!-- source-fn: returning@52 --> | 52 | 固定 REST Result → stub；建立共享 0 计数，不发 HTTP 请求。 |
| `RestBookReader for StubRest::get_book` <!-- source-fn: get_book@61 --> | 61 | reader、asset（忽略）→ future；递增计数并返回固定 book/error 克隆，不重算 hash。 |
| `validator` <!-- source-fn: validator@68 --> | 68 | 两 source Result、统一 freshness、race → 注入 validator；把同一 freshness 同时传给 exchange/publication，仅为简化测试调用。 |
| `validator_with_freshness` <!-- source-fn: validator_with_freshness@77 --> | 77 | 两 Result、独立 exchange/publication/race 毫秒 → validator；构造 stub 和 Duration，配置错误会 expect panic，实际验证由引擎执行。 |
| `level` <!-- source-fn: level@96 --> | 96 | price/size 字符串 → BookLevel；用 FromStr 解析强类型，非法夹具 panic。 |
| `signed_book` <!-- source-fn: signed_book@103 --> | 103 | timestamp、bid size → book；填固定 market/asset、最佳买卖、tick/min size/last trade 等元数据后重算 summary hash，失败 panic。 |
| `signed_multilevel_book` <!-- source-fn: signed_multilevel_book@124 --> | 124 | timestamp → 双侧各两档 book；增加 0.48 买档与 0.52 卖档并重算 hash，支持“最佳价相同但深档不同”的测试。 |
| `synced_view` <!-- source-fn: synced_view@132 --> | 132 | book、publication 时间 → Redis payload；复制排序档位、计算最佳价和可选 spread，再序列化一致 top/snapshot，初始授权链为空，retirement/evidence 均无。 |
| `attach_reference_evidence` <!-- source-fn: attach_reference_evidence@185 --> | 185 | 可变 payload、book、publication、producer/root → `()`；注入 schema 1 同版本/身份/hash 的 evidence JSON，包含 recovery、lineage 和 writer checkpoint 测试字段，只修改内存字符串。 |
| `set_verified_ws_hash_chain` <!-- source-fn: set_verified_ws_hash_chain@242 --> | 242 | 可变 payload、chain JSON → `()`；解码 snapshot 后替换授权链再序列化，缺 snapshot/坏 JSON panic。 |
| `dirty_view` <!-- source-fn: dirty_view@250 --> | 250 | book、publication → payload；从 Synced view 改 top 为 Dirty，保留 disconnected 原因/250ms dirty duration，清 last verified hash，供自报不可信 gate 测试。 |
| `pending_view` <!-- source-fn: pending_view@262 --> | 262 | book、publication → payload；top 改 Pending 和 batch_pending 原因，清 hash 并去掉 snapshot，验证不能将未提交批次当 Synced 内容。 |
| `change_view_bid_size` <!-- source-fn: change_view_bid_size@278 --> | 278 | 可变 view、size → `()`；同时改 top best bid 与 snapshot 首买档数量，保持 top/depth 内部对应而不重算原 hash，制造跨源内容差异。 |
| `change_view_deep_bid_size` <!-- source-fn: change_view_deep_bid_size@290 --> | 290 | 可变多档 view、size → `()`；只改第二买档，保持最佳价不变，JSON 或档位假设不成立会 panic。 |
| `outcome_for_asset` <!-- source-fn: outcome_for_asset@298 --> | 298 | template、asset、时间、verdict/comparison → 克隆 outcome；只替换覆盖测试所需字段，不重新验证其他诊断字段，故不是生产判定入口。 |
| `record_round` <!-- source-fn: record_round@314 --> | 314 | history、round、预期资产、outcomes、目录健康 → 完成时间；用合成时间 begin，逐条 record，再 complete，不写 JSONL 文件。 |

### 单次检查、inspection 与前缀授权测试

以下每个测试均无参数并返回 `()`；异步测试由 Tokio 执行，断言不符或夹具解析失败会 panic。

| 函数 | 行号 | 输入场景 → 断言及关键边界 |
| --- | --- | --- |
| `injected_exact_requires_full_depth_top_and_three_way_hash_agreement` <!-- source-fn: injected_exact_requires_full_depth_top_and_three_way_hash_agreement@340 --> | 340 | 注入同簿、新鲜 publication；断言 Exact/Exact、空 reason/diff，view hash 与 REST reported/calculated 三者一致。 |
| `original_atomic_retirement_capture_survives_inspection_but_not_reference_serialization` <!-- source-fn: original_atomic_retirement_capture_survives_inspection_but_not_reference_serialization@362 --> | 362 | 无 live 文档但有同读 retirement 观察；判定 Unavailable，内存 inspection 保留观察，而 JSON 不含 view_retirement、未验证 catalog_retirement 也不输出。 |
| `inspection_returns_the_exact_documents_used_for_classification` <!-- source-fn: inspection_returns_the_exact_documents_used_for_classification@388 --> | 388 | 可信同簿；断言 Exact、双方 trusted、保留正确 top asset/snapshot bids 与完整 REST book，确保不是事后重读文档。 |
| `atomic_view_reference_locator_is_exposed_only_when_bound_to_the_trusted_pair` <!-- source-fn: atomic_view_reference_locator_is_exposed_only_when_bound_to_the_trusted_pair@413 --> | 413 | coherent evidence 暴露 producer/root；将 evidence version 改旧或 JSON 改坏则 locator 消失并给对应诊断，但普通 Exact verdict 不变。 |
| `locator_diagnostics_distinguish_missing_and_binding_failures_without_changing_verdict` <!-- source-fn: locator_diagnostics_distinguish_missing_and_binding_failures_without_changing_verdict@465 --> | 465 | 先验缺 evidence 原因，再逐项变更 producer/schema/asset/condition/timestamp/hash/publication/root；断言精确 locator reason、无 locator，忽略真实 elapsed 差异后整个 outcome 与缺 evidence 场景相同。 |
| `inspection_snapshot_trust_is_proof_carrying_and_fail_closed` <!-- source-fn: inspection_snapshot_trust_is_proof_carrying_and_fail_closed@534 --> | 534 | 对比 Exact、内部一致但跨源 Drift、Dirty 与 version 关联坏；前两者 snapshot trusted，后两者不 trusted，而独立合法 REST 仍 trusted，证明可信位不等于 verdict。 |
| `injected_drift_marks_synced_but_different_view_as_critical` <!-- source-fn: injected_drift_marks_synced_but_different_view_as_critical@582 --> | 582 | 将 Synced view 买量 9 改 7；断言 Drift/Mismatch、full_depth_mismatch 及差档 7/9。名称提到 critical，但本函数没有直接断言 severity，映射在引擎 finish。 |
| `same_timestamp_rest_hash_at_strictly_prior_chain_entry_is_reference_stale` <!-- source-fn: same_timestamp_rest_hash_at_strictly_prior_chain_entry_is_reference_stale@602 --> | 602 | REST hash 位于当前强尾之前的同时间戳链；断言 ReferenceStale comparison/verdict、Warning，仍保留 full_depth_mismatch 与 prefix reason，inspection 保留完整链。 |
| `derived_prefix_matches_before_but_not_at_its_exclusive_deadline` <!-- source-fn: derived_prefix_matches_before_but_not_at_its_exclusive_deadline@643 --> | 643 | 给 prefix `[10000,15000)`；14999 判 ReferenceStale，15000 判 Drift/Mismatch 且无授权 reason，精确验证排他截止。 |
| `stale_view_keeps_view_stale_verdict_when_content_proves_rest_prefix` <!-- source-fn: stale_view_keeps_view_stale_verdict_when_content_proves_rest_prefix@678 --> | 678 | 内容命中先前 WS 状态但视图年龄超限；verdict ViewStale，comparison 仍 ReferenceStale，同时保留 exchange stale 与 prefix reason。 |
| `same_timestamp_unknown_rest_hash_remains_true_drift` <!-- source-fn: same_timestamp_unknown_rest_hash_remains_true_drift@710 --> | 710 | 授权链只有别的 prior/current hash；REST 自洽但未命中，断言 Drift/Mismatch，不能因存在任意链就免除差异。 |
| `malformed_verified_ws_hash_chain_fails_closed_before_prefix_classification` <!-- source-fn: malformed_verified_ws_hash_chain_fails_closed_before_prefix_classification@736 --> | 736 | 遍历超容量、错 timestamp/格式、相邻重复（含不同 proof 时间）、尾不符、proof 缺字段/TTL 错/未来、非强尾；每例 Drift/NotComparable 且包含精确 invariant reason，不进入 prefix 授权。 |
| `injected_view_dirty_preserves_daemon_self_knowledge` <!-- source-fn: injected_view_dirty_preserves_daemon_self_knowledge@867 --> | 867 | 注入 Dirty top；断言 ViewDirty/NotComparable 与 view_reported_dirty，不拿旧 snapshot 做内容证明。 |
| `injected_pending_batch_fails_closed_without_reading_snapshot` <!-- source-fn: injected_pending_batch_fails_closed_without_reading_snapshot@882 --> | 882 | Pending top 配无 snapshot；断言 ViewDirty 与 batch_pending reason。这里是快照使用 gate，不表示生产 Redis 原子读不会读到 snapshot 键。 |

### 新鲜度、错误与竞态测试

| 函数 | 行号 | 输入场景 → 断言及关键边界 |
| --- | --- | --- |
| `injected_view_stale_is_not_mislabeled_as_drift` <!-- source-fn: injected_view_stale_is_not_mislabeled_as_drift@896 --> | 896 | 同内容旧视图；断言 ViewStale 而 comparison Exact，有 stale reason，不因静默簿年龄大就标内容 Drift。 |
| `stale_same_timestamp_still_performs_an_exact_full_depth_comparison` <!-- source-fn: stale_same_timestamp_still_performs_an_exact_full_depth_comparison@911 --> | 911 | 旧 exchange、新 publication、多档同簿；仍全深度比较为 Exact、无差档且三 hash/最佳价相同，verdict ViewStale。 |
| `stale_same_timestamp_deep_level_difference_is_content_mismatch` <!-- source-fn: stale_same_timestamp_deep_level_difference_is_content_mismatch@933 --> | 933 | 仅改旧视图第二买档；断言 Drift/Mismatch 及 0.48 价位数量 7/4，年龄过期不能遮蔽同时间戳真差异。 |
| `stale_view_cannot_hide_an_unverifiable_rest_hash` <!-- source-fn: stale_view_cannot_hide_an_unverifiable_rest_hash@954 --> | 954 | 旧 view 对照 reported hash 错的 REST；断言 Unavailable/NotComparable、reported/calculated=false 及 hash verification reason，REST 不可信优先。 |
| `freshness_defaults_and_zero_validation_are_dimension_specific` <!-- source-fn: freshness_defaults_and_zero_validation_are_dimension_specific@978 --> | 978 | 检查三项默认 Duration 分别对应常量，再分别设置 exchange/publication 为零，断言不同配置错误；helper source 闭包无外部 IO。 |
| `quiet_exact_uses_source_appropriate_exchange_and_fresh_publication_limits` <!-- source-fn: quiet_exact_uses_source_appropriate_exchange_and_fresh_publication_limits@1031 --> | 1031 | exchange 允许 200 秒、publication 仅 5 秒；旧而未变 book 加新 publication 仍 Exact，输出保留独立阈值和双发布时间。 |
| `default_publication_contract_accepts_two_heartbeats_plus_margin_boundary` <!-- source-fn: default_publication_contract_accepts_two_heartbeats_plus_margin_boundary@1052 --> | 1052 | 默认配置下 120 秒 publication age 与恰 150 秒边界可 Exact，150001ms 则 ViewStale 并给 top publication stale；测试模拟时间，不真的发送 heartbeat。 |
| `exchange_and_publication_staleness_preserve_all_dimension_reasons` <!-- source-fn: exchange_and_publication_staleness_preserve_all_dimension_reasons@1091 --> | 1091 | exchange/top publication/snapshot publication 都旧；断言 ViewStale 且三种 stale reason 全保留，不只报第一个。 |
| `stopped_publisher_is_stale_even_when_exchange_timestamp_is_fresh` <!-- source-fn: stopped_publisher_is_stale_even_when_exchange_timestamp_is_fresh@1113 --> | 1113 | exchange 新但 publication 旧；断言仅双 publication stale，避免把已停止发布误当正常新鲜视图。 |
| `future_exchange_and_publication_timestamps_report_their_own_clock_domain` <!-- source-fn: future_exchange_and_publication_timestamps_report_their_own_clock_domain@1136 --> | 1136 | 分别让 view exchange 或 publication 晚于检查时刻；均 ViewStale，只出现对应时钟域的 in_future reason，不混报另一维。 |
| `injected_unavailable_records_rest_failure_without_retry` <!-- source-fn: injected_unavailable_records_rest_failure_without_retry@1183 --> | 1183 | 注入 REST transport outage、Redis 正常；断言 Unavailable、两个原子调用计数均 1、仅一个 source error，证明引擎不重试。 |
| `injected_unavailable_covers_redis_read_failure` <!-- source-fn: injected_unavailable_covers_redis_read_failure@1211 --> | 1211 | 注入 Redis read error、REST 正常；断言 Unavailable、redis_read_failed 与 Redis source kind。 |
| `injected_race_inconclusive_requires_nonzero_timestamp_delta_inside_window` <!-- source-fn: injected_race_inconclusive_requires_nonzero_timestamp_delta_inside_window@1234 --> | 1234 | view/REST timestamp 差 100ms，在 200ms race 窗口；断言 RaceInconclusive/NotComparable、delta 和 within_race_tolerance，即使深度不同也不当同刻比较。 |
| `injected_view_lag_between_race_and_freshness_is_view_stale` <!-- source-fn: injected_view_lag_between_race_and_freshness_is_view_stale@1256 --> | 1256 | view 落后 REST 6000ms，race=5000、exchange=8000；断言 ViewStale 及专用 lag reason，保留 full_depth_mismatch 诊断但 comparison 不因此获授权。 |
| `active_lag_gap_uses_exchange_not_publication_freshness` <!-- source-fn: active_lag_gap_uses_exchange_not_publication_freshness@1281 --> | 1281 | 同 6000ms lag，publication 阈值仅 1000 且发布很新；断言仍按 8000 exchange 阈值判 lag ViewStale，没有 publication stale。 |
| `injected_future_rest_cannot_prove_view_lag` <!-- source-fn: injected_future_rest_cannot_prove_view_lag@1307 --> | 1307 | REST 时间晚于 checked_at；断言 Unavailable 与 rest_timestamp_in_future，禁止拿未来 REST 推导 view_lags reason。 |
| `injected_newer_view_outside_race_window_remains_drift` <!-- source-fn: injected_newer_view_outside_race_window_remains_drift@1331 --> | 1331 | view 比 REST 新 6000ms、超 race；断言 Drift，lag 特例仅适用于 view 落后而非反向差值。 |
| `race_and_freshness_boundaries_are_both_inclusive` <!-- source-fn: race_and_freshness_boundaries_are_both_inclusive@1352 --> | 1352 | gap 恰 5000 race 边界判 RaceInconclusive；恰 8000 exchange 边界判 ViewStale，验证包含等号及分支顺序。 |
| `exchange_age_inside_the_gap_does_not_override_exact_or_same_timestamp_drift` <!-- source-fn: exchange_age_inside_the_gap_does_not_override_exact_or_same_timestamp_drift@1378 --> | 1378 | 视图 age 在 race 与 exchange 限制之间，但双方 timestamp 相同；同簿 Exact、数量不同 Drift，lag 特例不能仅按 age 触发。 |
| `synced_top_with_missing_snapshot_is_drift_not_self_reported_dirty` <!-- source-fn: synced_top_with_missing_snapshot_is_drift_not_self_reported_dirty@1400 --> | 1400 | Synced top 缺 snapshot；断言 Drift 与 synced_view_snapshot_unusable，区别生产者显式 Pending/Dirty。 |
| `v1_top_and_snapshot_are_rejected_fail_closed` <!-- source-fn: v1_top_and_snapshot_are_rejected_fail_closed@1416 --> | 1416 | 分别改 top/snapshot schema 为 1；两个场景均 Unavailable 并给具体 unsupported schema reason，而非按旧格式继续比较。 |
| `internally_unverifiable_rest_reference_is_unavailable_not_daemon_drift` <!-- source-fn: internally_unverifiable_rest_reference_is_unavailable_not_daemon_drift@1455 --> | 1455 | REST reported hash 错但深度合法；inspection 为 Unavailable/NotComparable、hash false、rest_book_trusted=false，不把坏参考归咎生产者 Drift。 |

### 兼容、coverage 与 append-only 测试

| 函数 | 行号 | 输入场景 → 断言及关键边界 |
| --- | --- | --- |
| `legacy_validation_outcome_without_content_field_defaults_fail_closed` <!-- source-fn: legacy_validation_outcome_without_content_field_defaults_fail_closed@1476 --> | 1476 | 从 Exact outcome JSON 删除 content_comparison；旧记录仍反序列化，但 comparison 默认 NotComparable，不能凭 verdict 补造内容证明。 |
| `legacy_summary_without_round_coverage_cannot_gain_strict_evidence` <!-- source-fn: legacy_summary_without_round_coverage_cannot_gain_strict_evidence@1495 --> | 1495 | 删除 latest_round、reference_stale 计数与 drift_free；解码后分别 None、0、false，strict pass 保持 false。 |
| `latest_catalog_round_requires_every_asset_to_be_content_exact` <!-- source-fn: latest_catalog_round_requires_every_asset_to_be_content_exact@1522 --> | 1522 | 三预期资产全部 comparison Exact，其中一个 verdict ViewStale；coverage 完整/全可比/全 exact/全 resolved 且 soak pass，说明按内容而不是 freshness verdict 汇总。当前通过条件并非只允许 exact，下一测试覆盖 ReferenceStale。 |
| `exact_and_reference_stale_are_both_resolved_without_hiding_mismatch` <!-- source-fn: exact_and_reference_stale_are_both_resolved_without_hiding_mismatch@1580 --> | 1580 | 一资产 Exact、一资产 ReferenceStale；可比 2、exact 1、prefix 1、resolved 2，无 mismatch，all exact=false 而 all resolved=true，零 drift 下 strict pass。 |
| `legacy_round_coverage_without_resolution_fields_defaults_to_unresolved` <!-- source-fn: legacy_round_coverage_without_resolution_fields_defaults_to_unresolved@1630 --> | 1630 | 从完整轮 JSON 删除新增 prefix/resolved 字段；旧 coverage 可读但计数 0、清单空、all resolved=false，不自动继承新通过证据。 |
| `duplicate_asset_result_permanently_invalidates_round_coverage` <!-- source-fn: duplicate_asset_result_permanently_invalidates_round_coverage@1674 --> | 1674 | 同轮同资产先 Dirty/NotComparable 后 Exact；checked 仍 1，首 comparison 保留，不可比及 duplicate 清单含该资产，complete=false、soak 不通过，后好结果不能洗掉前结果。 |
| `dirty_assets_make_latest_catalog_round_incomplete_for_proof` <!-- source-fn: dirty_assets_make_latest_catalog_round_incomplete_for_proof@1715 --> | 1715 | 三资产都检查，其中一个 Dirty；complete=true 但 comparable/exact 仅 2、全目录证明 false，名称的 incomplete 指证明不足而非检查数缺失。 |
| `every_non_comparable_or_mismatched_asset_blocks_latest_round_pass` <!-- source-fn: every_non_comparable_or_mismatched_asset_blocks_latest_round_pass@1768 --> | 1768 | 分别以 Race、Unavailable、Mismatch 替换第二资产；均完成检查但不可比或差异清单/计数不同，所有场景均阻塞全 exact 与 soak pass。 |
| `failed_catalog_refresh_blocks_an_otherwise_exact_round` <!-- source-fn: failed_catalog_refresh_blocks_an_otherwise_exact_round@1849 --> | 1849 | 内容 Exact、检查完整但目录刷新失败；coverage 计数仍保留，catalog healthy=false 使全目录可比/exact 与 soak pass 为 false。 |
| `catalog_rotation_coverage_uses_only_the_latest_expected_set` <!-- source-fn: catalog_rotation_coverage_uses_only_the_latest_expected_set@1884 --> | 1884 | 第一轮 old-1/old-2，第二轮仅 new-1；最新 coverage 只期待并检查 new-1，不让历史资产成为遗漏，零 drift 下 pass。 |
| `missing_catalog_asset_blocks_round_coverage` <!-- source-fn: missing_catalog_asset_blocks_round_coverage@1944 --> | 1944 | 预期两资产只提交一个 Exact；missing 清单含第二资产、complete=false、全目录不可证明且 soak 不通过，不因已检查部分均 Exact 放行。 |
| `append_only_history_keeps_drift_after_later_exact_recovery` <!-- source-fn: append_only_history_keeps_drift_after_later_exact_recovery@1982 --> | 1982 | 同资产先 Drift 后 Exact；断言 Recovered/from Drift、历史计数各 1、episode=1/最长 1000ms、strict pass=false。写入内存 Vec 的 JSONL 得三行，依次仍为 DRIFT、EXACT、保留 drift 的 summary，未打开磁盘文件。 |

## 阅读与验证提示

可在仓库根运行 `cargo test -p pm-validator --test validator`，单例可加测试全名过滤。`src/validator.rs` 是判定实现，`src/report.rs` 管历史/coverage；`src/clients.rs` 的真实 Redis/HTTP 超时、重连和协议行为不由这些 stub 测试验证。本任务只做文档覆盖与链接校验，不执行服务请求或 cargo 测试。
