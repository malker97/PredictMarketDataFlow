# `crates/pm-core/tests/fixtures/market_event_batch.json`

源码：[market_event_batch.json](../../../../../../crates/pm-core/tests/fixtures/market_event_batch.json)；基线 `c676e9e`。

## 职责与关联
验证单WS frame也可为事件数组；event_model.rs将其解析为MarketEventFrame::Batch并断言事件顺序及完整JSON往返。

## 主要类型与约束
数组恰两对象：第一tick_size_change含0.01→0.001、asset/market/timestamp；第二best_bid_ask含0.73/0.77/0.04及另一asset/market/timestamp。批内可涉及不同市场且时间不必相同，模型不强制同资产或自动排序。所有固定点值与时间保留字符串。

## 函数逐项说明
本文件无具名函数；数组只是载荷，不能按JSONL“一事件一行”假设拆分，整个数组可属于同一帧。

## 阅读与验证提示
命令：`cargo test -p pm-core --test event_model parses_array_websocket_frame_and_roundtrips`。阅读types/events.rs的untagged frame与fixtures/README；此处不验证消息应用顺序的业务效果。
