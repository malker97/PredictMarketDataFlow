# `crates/pm-core/src/types/events.rs`

源码：[events.rs](../../../../../../crates/pm-core/src/types/events.rs)；基线 `c676e9e`。

## 职责与关联
定义公开CLOB market WebSocket频道的Serde模型。只负责结构编解码，不连接WS、不订阅、不更新订单簿；Price/Size/BookLevel来自同级共用类型，集成测试用fixtures验证往返。

## 主要类型与约束
| 类型 | 字段/协议与边界 |
|---|---|
| `Side` | Buy/Sell以UPPERCASE编码，即BUY/SELL。 |
| `MarketEvent` | 内部tag `event_type`、snake_case：Book、PriceChange、TickSizeChange、BestBidAsk、LastTradePrice、NewMarket、MarketResolved。NewMarket用Box存大结构；未知event_type不属于此枚举。 |
| `MarketEventFrame` | untagged Single(MarketEvent)/Batch(Vec<MarketEvent>)，兼容一帧单对象或数组。保留Single大变体避免每个普通帧额外堆分配，显式allow large_enum_variant。 |
| `BookEvent` | 必填asset_id/market/bids/asks/timestamp；可选hash、min_order_size、tick_size、neg_risk、last_trade_price均default None且输出省略None。snapshot不在此排序或验证hash。 |
| `PriceChangeEvent` | market、price_changes向量、timestamp；一事件可同时涉及多个outcome资产。 |
| `PriceChange` | asset_id、Price price、Size size、Side side；size=0具有删除档位语义，但结构本身只携带值。hash/best_bid/best_ask可选并省略None。 |
| `TickSizeChangeEvent` | asset_id、market、old_tick_size/new_tick_size Price、timestamp；模型不检查新旧tick大小关系。 |
| `BestBidAskEvent` | market、asset_id、best_bid/best_ask/spread Price、timestamp；不在此验证spread等于ask-bid。属于custom feature通知。 |
| `LastTradePriceEvent` | asset_id/market、price/size、side/timestamp；fee_rate_bps与transaction_hash为可选字符串。成交事件price必须有效Price，不能是空串。 |
| `EventMessage` | id/ticker/slug/title/description均可选，派生Default，None省略输出。作为生命周期通知的父event元数据。 |
| `NewMarketEvent` | 必填id/question/market/slug、assets_ids/outcomes、timestamp；description/event_message可选；tags与clob_token_ids缺失默认空并省略空向量。condition_id、active、sports_market_type、line、game_start_time、order_price_min_tick_size、group_item_title均可选；tick最小价在这里保持String而非Price。不强制两个资产向量长度相等。 |
| `MarketResolvedEvent` | id/market/assets_ids、winning_asset_id/winning_outcome、timestamp；event_message可选。不检查获胜资产是否属于assets_ids。 |

所有模型派生Clone/Debug/PartialEq/Eq与Serde，部分小类型Copy。时间戳保留String，不自动转换时间或检验新鲜度。价格与数量严格规则由price.rs负责；普通派生反序列化未配置deny_unknown_fields，因此新增普通字段可能被忽略，不能把模型往返理解为所有未来字段都无损。

## 函数逐项说明
本文件无具名函数；枚举/结构与派生实现提供数据契约。没有内嵌测试、回调或IO副作用。

## 阅读与验证提示
命令：`cargo test -p pm-core --test event_model`。book与price_change等样本覆盖主要已知事件，但此测试文件没有NewMarket/MarketResolved专门fixture测试；custom feature是否订阅应查WS客户端，而非由枚举存在推断。LastTradePriceEvent与BookEvent的last_trade_price状态规则不同。
