# `crates/pm-core/tests/event_model.rs`

源码：[event_model.rs](../../../../../crates/pm-core/tests/event_model.rs)；基线 `c676e9e`。

## 职责与关联
pm-core集成测试：通过include_str在编译时读取八份fixtures，对WS单对象/数组、REST模型与固定点协议进行往返验证。不连接外部服务，不计算或验证fixture中的摘要hash。

## 主要类型与约束
泛型helper要求DeserializeOwned、Serialize、PartialEq和Debug；JSON往返按serde_json::Value比较，不要求空格/字段顺序相同。Price/Size必须是字符串且≤6位小数；LastTradePrice的缺字段、空字符串与有效价格三态不能混同。所有test无参数、返回`()`, assert/expect/unwrap失败即panic。

## 函数逐项说明
| 函数 | 行号 | 输入 → 输出；行为、失败与副作用 |
|---|---:|---|
| `parse_and_assert_lossless_json_roundtrip` <!-- source-fn: parse_and_assert_lossless_json_roundtrip@18 --> | 18 | fixture &str→T；解析模型、序列化并比较两份JSON Value，再解析并比较模型；任一解析或相等断言失败panic。返回首个解析模型供专门断言。 |
| `parses_book_event_fixture_and_roundtrips` <!-- source-fn: parses_book_event_fixture_and_roundtrips@37 --> | 37 | 无→()；断言Book有两买两卖及首档价格/数量拼写，再将同fixture解析为Single(Book) frame。 |
| `parses_price_change_fixture_and_roundtrips` <!-- source-fn: parses_price_change_fixture_and_roundtrips@56 --> | 56 | 无→()；验证两个change分别Buy/Sell，第二档size数值为ZERO，支持删除档语义。 |
| `parses_tick_size_change_fixture_and_roundtrips` <!-- source-fn: parses_tick_size_change_fixture_and_roundtrips@69 --> | 69 | 无→()；验证tick从0.01到0.001且字符串精度往返保留。 |
| `parses_best_bid_ask_fixture_and_roundtrips` <!-- source-fn: parses_best_bid_ask_fixture_and_roundtrips@80 --> | 80 | 无→()；断言bid0.73、ask0.77、spread0.04，并要求完整JSON往返相等。 |
| `parses_last_trade_price_fixture_and_roundtrips` <!-- source-fn: parses_last_trade_price_fixture_and_roundtrips@92 --> | 92 | 无→()；验证成交价格0.456、六位数量219.217767、Buy及可选交易hash存在。 |
| `event_trade_prices_produce_lossless_summary_candidates` <!-- source-fn: event_trade_prices_produce_lossless_summary_candidates@105 --> | 105 | 无→()；0.79生成0.790和0.210；直接From包装与第一候选数值相等但wire_eq不同，0.1234不能被补精度规则截断。 |
| `parses_rest_book_fixture_and_roundtrips` <!-- source-fn: parses_rest_book_fixture_and_roundtrips@121 --> | 121 | 无→()；验证两侧档数、最小量1、tick0.01、末次价格0.45和neg_risk=false。 |
| `parses_empty_rest_last_trade_price_and_preserves_missing_distinction` <!-- source-fn: parses_empty_rest_last_trade_price_and_preserves_missing_distinction@139 --> | 139 | 无→()；空串映射Some(Empty)，删字段后映射None且再次序列化不输出该字段。 |
| `parses_empty_websocket_book_last_trade_price_and_roundtrips` <!-- source-fn: parses_empty_websocket_book_last_trade_price_and_roundtrips@161 --> | 161 | 无→()；向REST空成交样本加入event_type=book，验证WS同样保存Some(Empty)并无损往返。 |
| `parses_array_websocket_frame_and_roundtrips` <!-- source-fn: parses_array_websocket_frame_and_roundtrips@181 --> | 181 | 无→()；数组frame为Batch，恰两事件且顺序为tick变化、best bid ask。 |
| `price_parses_boundaries_and_preserves_decimal_spelling` <!-- source-fn: price_parses_boundaries_and_preserves_decimal_spelling@193 --> | 193 | 无→()；覆盖0、1及1/3/6位小数的scaled/位数/字符串JSON，允许.48与00.50；from_scaled规范为0.5，数值eq忽略尾零但wire_eq区分尾零与整数省略。 |
| `size_parses_boundaries_and_preserves_decimal_spelling` <!-- source-fn: size_parses_boundaries_and_preserves_decimal_spelling@224 --> | 224 | 无→()；覆盖零、小数、六位数量及18446744073709.551615恰u64::MAX，验证from_scaled精确输出。 |
| `invalid_fixed_point_inputs_return_errors` <!-- source-fn: invalid_fixed_point_inputs_return_errors@241 --> | 241 | 无→()；共同拒绝空、单点、尾点、字母、正号、多点和空白；分别断言Negative、7位超精度、Price>1、Size溢出，并拒绝JSON数值价格/数量。 |

## 阅读与验证提示
命令：`cargo test -p pm-core --test event_model`。相关生产逻辑在 `src/types/price.rs`、`events.rs`、`rest.rs`；fixtures/README说明样本来源限制，不能仅凭往返测试推断覆盖所有线上字段或事件。
