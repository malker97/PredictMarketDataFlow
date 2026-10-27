# `crates/pm-core/src/types/mod.rs`

源码：[mod.rs](../../../../../../crates/pm-core/src/types/mod.rs)；基线 `c676e9e`。

## 职责与关联
协议类型模块枢纽，公开events/price/recording/rest；重导出LastTradePrice、ParseFixedPointError、Price、Size，供WS/REST及调用者统一使用。

## 主要类型与约束
`BookLevel { price: Price, size: Size }`表示单价位聚合数量，派生Clone/Copy/Debug/PartialEq/Eq与Serde。价格和数量编码/验证委托固定点类型，本结构不校验档位排序、重复价位或数量是否非零。

## 函数逐项说明
本文件无具名函数；派生trait实现不是本文件手写函数声明。

## 阅读与验证提示
继续看`price.rs`区分数值相等与wire拼写、`events.rs`和`rest.rs`看BookLevel嵌入方式。可用`cargo test -p pm-core --test event_model`验证JSON往返。
