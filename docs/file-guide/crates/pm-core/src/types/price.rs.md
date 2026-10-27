# `crates/pm-core/src/types/price.rs`

源码：[price.rs](../../../../../../crates/pm-core/src/types/price.rs)；基线 `c676e9e`。

## 职责与关联
为 WS/REST 共用模型提供精确价格、数量和末次成交价格。没有浮点计算或网络 IO；`events.rs`、`rest.rs` 使用这些 Serde 类型，订单簿摘要哈希依赖它们保留的字符串拼写。行为测试在 `tests/event_model.rs`，本文件无内嵌测试。

## 主要类型与约束
- `FixedPoint` 私有保存百万倍 `scaled: u64`、小数位数和整数位数。`SCALE=1_000_000`，最多六位小数；整数宽度为零可保留 `.50`，大于规范宽度可保留 `00.50`。
- `Price` 限闭区间 [0,1]；`Size` 仅受非负及缩放后 u64 容量约束。`ZERO` 规范为 `0`，`Price::ONE` 为 `1`。
- 数值相等、顺序和 Rust `Hash` 只看 scaled；`wire_eq` 还看拼写，不能用数值相等代替摘要字符串一致。
- `LastTradePrice::{Empty, Price}` 区分显式空串与有效价格；外层 `Option` 才表示缺字段。摘要成交价格至少三位小数。
- `ParseFixedPointError` 区分空串、负数、格式、超精度、溢出和价格越界。Serde 只接收 JSON 字符串，不接收 JSON 数字。

## 函数逐项说明
| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
|---|---:|---|---|
| `ParseFixedPointError::fmt` <!-- source-fn: fmt@44 --> | 44 | 错误、formatter → fmt::Result | 按变体输出明确原因；超精度包含实际位数，写出失败向上传递。 |
| `Price::from_scaled` <!-- source-fn: from_scaled@95 --> | 95 | u64 → Result<Price, Error> | 大于百万直接越界；否则生成去掉冗余尾零及整数前导零的规范拼写。 |
| `Price::as_scaled` <!-- source-fn: as_scaled@109 --> | 109 | self → u64 | 读取精确百万倍整数，不变更拼写。 |
| `Price::decimal_places` <!-- source-fn: decimal_places@115 --> | 115 | self → u8 | 返回保留的分数位数，不是有效数字数。 |
| `Price::wire_eq` <!-- source-fn: wire_eq@125 --> | 125 | 两价格 → bool | 同时比较数值、小数位数、整数位数，以区分 `.50`、`0.50` 等。 |
| `Price::default` <!-- source-fn: default@133 --> | 133 | 无 → Price | 返回规范 ZERO，不解析字符串。 |
| `Price::from_str` <!-- source-fn: from_str@141 --> | 141 | &str → Result<Price, Error> | 共用解析器后额外拒绝 scaled>百万；成功保留原始位宽。 |
| `Price::fmt` <!-- source-fn: fmt@151 --> | 151 | 价格、formatter → fmt::Result | 委托固定点输出器，保留协议拼写。 |
| `Price::serialize` <!-- source-fn: serialize@157 --> | 157 | serializer → Result | 用 collect_str 输出字符串，不序列化内部整数。 |
| `Price::deserialize` <!-- source-fn: deserialize@166 --> | 166 | deserializer → Result<Price, D::Error> | 定义并使用 PriceVisitor，要求字符串类型。 |
| `PriceVisitor::expecting` <!-- source-fn: expecting@175 --> | 175 | formatter → fmt::Result | 为类型错误写出“字符串编码十进制价格”的期望。 |
| `PriceVisitor::visit_str` <!-- source-fn: visit_str@179 --> | 179 | &str → Result<Price,E> | 调用严格 parse，将业务错误转换成 Serde custom 错误。 |
| `LastTradePrice::price` <!-- source-fn: price@214 --> | 214 | self → Option<Price> | Empty 返回 None，否则返回内部价格。 |
| `LastTradePrice::wire_eq` <!-- source-fn: wire_eq@226 --> | 226 | 两末次价格 → bool | 两个 Empty 相同，两个 Price 委托 wire_eq，跨变体不同。 |
| `LastTradePrice::from_event_price` <!-- source-fn: from_event_price@239 --> | 239 | Price → LastTradePrice | 规范整数拼写，并补小数尾零到至少三位，数值无损。 |
| `LastTradePrice::candidates_from_event_price` <!-- source-fn: candidates_from_event_price@249 --> | 249 | Price → [Self;2] | 返回原价格与 1-price 的摘要拼写；不能自行断言哪一个是服务端采用的结果，调用者需完整摘要哈希甄别。 |
| `LastTradePrice::from` <!-- source-fn: from@258 --> | 258 | Price → Self | 直接包装 Price，区别于 from_event_price，不补摘要精度。 |
| `LastTradePrice::serialize` <!-- source-fn: serialize@264 --> | 264 | self、serializer → Result | Empty 写空字符串，Price 委托价格序列化。 |
| `LastTradePrice::deserialize` <!-- source-fn: deserialize@276 --> | 276 | deserializer → Result<Self> | 使用专用字符串 visitor，保留显式未成交状态。 |
| `LastTradePriceVisitor::expecting` <!-- source-fn: expecting@285 --> | 285 | formatter → fmt::Result | 错误期望描述允许空串或十进制成交价格。 |
| `LastTradePriceVisitor::visit_str` <!-- source-fn: visit_str@289 --> | 289 | &str → Result<Self,E> | 只有长度为零才是 Empty；其余严格按 Price 解析并转换错误。 |
| `Size::from_scaled` <!-- source-fn: from_scaled@328 --> | 328 | u64 → Size | 任意 u64 已缩放值均可，生成最短精确分数及规范整数宽度。 |
| `Size::as_scaled` <!-- source-fn: as_scaled@338 --> | 338 | self → u64 | 读取数量的百万倍精确整数。 |
| `Size::decimal_places` <!-- source-fn: decimal_places@344 --> | 344 | self → u8 | 返回输入保留的小数位宽。 |
| `Size::default` <!-- source-fn: default@350 --> | 350 | 无 → Size | 返回规范 ZERO。 |
| `Size::from_str` <!-- source-fn: from_str@358 --> | 358 | &str → Result<Size> | 直接包装共用解析结果，不添加 Price 的上限检查。 |
| `Size::fmt` <!-- source-fn: fmt@364 --> | 364 | 数量、formatter → fmt::Result | 委托同一拼写保留输出器。 |
| `Size::serialize` <!-- source-fn: serialize@370 --> | 370 | serializer → Result | 以 Display 字符串序列化，避免 JSON 数字精度损失。 |
| `Size::deserialize` <!-- source-fn: deserialize@379 --> | 379 | deserializer → Result<Size> | 指定 SizeVisitor，只接受字符串。 |
| `SizeVisitor::expecting` <!-- source-fn: expecting@388 --> | 388 | formatter → fmt::Result | 描述期望为字符串编码数量。 |
| `SizeVisitor::visit_str` <!-- source-fn: visit_str@392 --> | 392 | &str → Result<Size,E> | 严格解析数量，并映射为 Serde 错误。 |
| 宏内 `PartialEq::eq` <!-- source-fn: eq@407 --> | 407 | 两同类型值 → bool | 宏分别用于 Price、Size；只比较 scaled，忽略拼写。 |
| 宏内 `PartialOrd::partial_cmp` <!-- source-fn: partial_cmp@415 --> | 415 | 两值 → Option<Ordering> | 总是 Some(cmp)，不存在 NaN 或不可比较值。 |
| 宏内 `Ord::cmp` <!-- source-fn: cmp@421 --> | 421 | 两值 → Ordering | 用 u64 scaled 的整数顺序。 |
| 宏内 `Hash::hash` <!-- source-fn: hash@427 --> | 427 | self、hasher → () | 仅把 scaled 写入 hasher，保持与数值 eq 一致；不是 CLOB 摘要哈希。 |
| `parse_fixed_point` <!-- source-fn: parse_fixed_point@437 --> | 437 | &str → Result<FixedPoint> | 先拒绝空、负号和两侧空白，再限制最多一个点、分数非空且≤6位；允许省整数但不可只有点。逐段解析后 checked 乘加到百万倍，溢出返回错误，并保存原整数位宽。 |
| `parse_digits` <!-- source-fn: parse_digits@500 --> | 500 | &str → Result<u64> | 按 ASCII 字节逐位 checked 乘10加数字；非数字是格式错误，任何累积溢出报 Overflow。 |
| `canonical_decimal_places` <!-- source-fn: canonical_decimal_places@512 --> | 512 | scaled → u8 | 整数返回0，否则从六位起消除分数末尾零，返回最短精度。 |
| `canonical_integer_digits` <!-- source-fn: canonical_integer_digits@526 --> | 526 | scaled → usize | 计算 scaled/百万 的十进制位数，零也至少一位。 |
| `summary_price` <!-- source-fn: summary_price@536 --> | 536 | scaled → Price | 内部构造，精度取最短精度与3的最大值；本函数不单独校验价格范围，调用输入来自有效 Price/补数。 |
| `format_fixed_point` <!-- source-fn: format_fixed_point@545 --> | 545 | FixedPoint、formatter → fmt::Result | 根据小数位数从百万倍拆分整数与分数，按保存宽度补零；整数位宽0时直接输出点开头。所有写出错误通过 fmt::Result 返回。 |

## 阅读与验证提示
可运行 `cargo test -p pm-core --test event_model`；重点看六位极限、u64 最大数量、JSON 数字拒绝、空成交与缺失字段，以及数值 eq 与 wire_eq 的差别。宏内函数按声明各记一次，不把两次宏展开误算为两个源码声明。
