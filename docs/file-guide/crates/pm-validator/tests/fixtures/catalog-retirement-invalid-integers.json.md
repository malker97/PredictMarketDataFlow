# `crates/pm-validator/tests/fixtures/catalog-retirement-invalid-integers.json`

源码：[catalog-retirement-invalid-integers.json](../../../../../../crates/pm-validator/tests/fixtures/catalog-retirement-invalid-integers.json)；基线：`c676e9e`。

## 职责与关联

共享的退休见证整数越界反例集合。每一项不是完整 outcome，而是对 [正向 fixture](catalog-retirement-v1.json.md) 的 JSON Pointer 替换操作；Rust `retirement.rs::tests::shared_overflow_fixtures_are_rejected_by_rust_wire_types` 和 `infra/aws/test_retirement_witness.py` 读取同一组材料，用于防止不同语言把越界数字误当有效见证。

它不配置运行时，也不生成退休 token、不修改 Redis。所有数值是人工构造的测试输入，不代表实际 epoch、时间或 TTL。

## 主要类型与约束

顶层是 13 个对象组成的数组，每项有 `name` 和 `changes`。`changes` 的 key 为指向正向记录现有字段的 JSON Pointer，value 是替换后的 JSON 值；测试须对每项重新复制正常 fixture，不能把前一项改动累积到后一项。Rust 用 pointer_mut 定位，路径不存在会 unwrap panic，说明测试基线漂移而不是预期整数拒绝。

- u64 最大值是 `18446744073709551615`，大多数反例使用其加一 `18446744073709551616`。
- i64 最大值是 `9223372036854775807`，PTTL 反例使用其加一 `9223372036854775808`。
- 这些文本在 JSON 语法上合法，但不能解码为相应 Rust wire 整数类型。不得用浮点四舍五入、截断、取模、饱和转换“修复”再接受；Python 即使可以表示任意大整数，也必须执行契约范围校验。
- 序列/时间/预算语义中的正值、有序、freshness、token 一致性不能代替类型范围校验。反例刻意一起改同类字段，甚至保持时间关系，防止验证器仅比较相等或先后便放行。

| name | 替换字段与值 | 预期拒绝原因 |
|---|---|---|
| `producer_epoch_u64_overflow` | before/after 两份 identity 的 epoch_before/epoch_after 全改 u64+1；first/second token 的 epoch 文本同步改同值 | 四个数值超 u64，token epoch 也不可 parse 为 u64；“彼此相等”不使它合法。 |
| `global_invalidation_epoch_u64_overflow` | 前后 gate 的 global_invalidation_epoch 都为 u64+1 | 失效 epoch 超范围，即便前后一致也拒绝。 |
| `raw_gap_epoch_u64_overflow` | 前后 gate 的 raw_gap_epoch 都为 u64+1 | Option<u64> 的 Some 值仍受 u64 约束，非 null 不代表可接受。 |
| `pttl_i64_overflow` | first/second lifecycle_pttl_ms 都为 i64+1 | TTL 必须是有符号 i64；数学上正且不增加仍不足以合法。 |
| `elapsed_ms_u64_overflow` | outcome elapsed_ms=u64+1 | 外层统计字段也受 wire 类型约束，即使退休谓词不直接比较 elapsed。 |
| `exchange_freshness_limit_ms_u64_overflow` | exchange freshness=u64+1 | 不能只检查退休流程用到的 publication limit，整个 outcome 的整数都要可解码。 |
| `publication_freshness_limit_ms_u64_overflow` | publication freshness=u64+1 | 越界上限不能变成无限大窗口绕过 freshness。 |
| `race_tolerance_ms_u64_overflow` | race tolerance=u64+1 | 外层容忍窗口同样必须在 u64 范围。 |
| `round_catalog_published_at_ms_u64_overflow` | round catalog 发布=u64+1 | 旧 catalog 发布字段超范围，不能依赖之后 freshness 恰好拒绝来代替 wire 校验。 |
| `round_catalog_read_at_ms_u64_overflow` | round catalog 读取=u64+1 | catalog 读取时间超 u64。 |
| `catalog_after_published_at_ms_u64_overflow` | 后 catalog 发布=u64+1 | 新 catalog 发布超 u64，较旧版本更新不构成合法性。 |
| `catalog_after_read_at_ms_u64_overflow` | 后 catalog 读取=u64+1 | 后续读时间超 u64。 |
| `all_times_u64_overflow_with_preserved_order` | outcome 起止、两份 catalog/identity/gate、两次 asset 观察和 original checked 全整体平移到约 u64+100000；REST timestamp 同步换成超大十进制字符串 | 保留基准时序差与相对顺序，仍应由 u64 wire 范围拒绝；REST 字符串也不可通过 parse::<u64>。 |

最后一项以 `18446744073709651616` 作为平移后的 identity_before.started_at_ms，例如 outcome started 为 `18446744073709651620`、最终 checked 为 `18446744073709651629`，REST timestamp 为字符串 `18446744073709651615`。这些值全大于 u64::MAX；不能因为差值仍是 9 或时间顺序仍正确就接受。

## 函数逐项说明

本文件无具名函数，因此不含 source-fn 标记。JSON Pointer 应用和接受/拒绝断言都在读取它的 Rust/Python 测试里；这里不是 JSON Patch 的完整 RFC 操作数组，没有 op/add/remove 语义。

## 阅读与验证提示

- 对照 [retirement.rs 讲解](../../src/retirement.rs.md)：结构体类型边界、token 文本整数与 `valid_catalog_retirement` 语义校验分属不同层。Rust 反例测试要求整个 ValidationOutcome 反序列化报错，而不只是 `valid_catalog_retirement=false`。
- 可本地验证（本次未运行）：`cargo test -p pm-validator shared_overflow_fixtures_are_rejected_by_rust_wire_types`；`python3 -m unittest discover -s infra/aws -p 'test_retirement_witness.py'`。这些是离线/本地测试，不是上线验证。
- 这 13 项聚焦整数上界，不穷举负数、字符串数字、bool、浮点、未知字段及所有 token 非规范形式；不要把有限 fixture 集合称为所有非法见证的完整 proof。
