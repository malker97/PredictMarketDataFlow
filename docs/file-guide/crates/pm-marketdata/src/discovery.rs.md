# `crates/pm-marketdata/src/discovery.rs`

源码：[discovery.rs](../../../../../crates/pm-marketdata/src/discovery.rs)，基线 `c676e9e`。

## 职责与关联

纯逻辑层：将 Gamma 页面解析成事件，筛选可订阅二元市场，计算订阅差异，并维护发现失败/成功状态与确定性退避。`gamma.rs` 负责 HTTP 与分页，`runner.rs` 负责周期及最终币种限制，主 WS 消费差异；本文件不联网、不读取系统时钟。

## 主要类型与约束

- `CryptoSymbol` 支持 Bitcoin/Ethereum/Solana/Xrp，顺序固定；`MarketSource` 区分 crypto-hourly 与 daily-temperature。四种加密 slug 前缀与最高/最低温两个前缀同时用于筛选和 CLI 规则展示。
- `GammaWirePage` 接受 `{events,next_cursor}`（也接受 `nextCursor`）或事件裸数组。`GammaEvent`、私有 `GammaMarket` 对多个 camelCase/snake_case 字段兼容；部分字段通过容错反序列化变成 `None` 或空列表。
- `DiscoveredMarket` 保存 condition、正/负 token、来源、标签、精度、负风险及结束/结算字符串。标签只支持 Yes/Up 和 No/Down；要求 outcomes/token 各恰好两个，condition 与最终 slug 非空。
- 任一事件/市场显式 closed=true、active=false、enableOrderBook=false 都排除；市场 accepting_orders 必须显式可解析为 true。其他缺失状态并不自动排除。事件 slug 分类优先于市场 slug；市场元数据优先，缺省时继承事件 neg_risk、end_time、settled_at。
- **不在本地按 end_time 淘汰市场**，时间只是透传字符串；HTTP 窗口在 Gamma 查询层，成功刷新后的集合差异才移除消失市场。失败刷新保留旧集合由 runner 保证。
- `SubscriptionSet` 以 condition id 为键；发现阶段重复 condition 首个保留，而 `replace` 收集输入重复键时最后一个胜出。`ChangedMarket` 保存完整前后值，任一元数据差异都属于 changed。
- `DiscoveryHealth` 保存失败计数、最后错误、最近成功时间和下次退避；`BackoffPolicy` 无随机抖动。

## 函数逐项说明

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
|---|---:|---|---|
| `CryptoSymbol::as_str` <!-- source-fn: as_str@37 --> | 37 | 币种 → 静态名称 | 返回配置规范拼写，Xrp 映射 xrp。 |
| `CryptoSymbol::slug_prefix` <!-- source-fn: slug_prefix@48 --> | 48 | 币种 → 前缀 | 返回相应 `*-up-or-down-`，供过滤与展示共用。 |
| `CryptoSymbol::parse` <!-- source-fn: parse@59 --> | 59 | 文本 → 可选币种 | trim、小写后支持全称和 btc/eth/sol 别名，未知值返回 `None`。 |
| `CryptoSymbol::from_slug` <!-- source-fn: from_slug@71 --> | 71 | slug → 可选币种 | 归一化后按固定四币顺序检查前缀，不验证后缀日期或小时。 |
| `MarketSource::tag_slug` <!-- source-fn: tag_slug@91 --> | 91 | 来源 → Gamma tag | 加密使用 crypto，温度使用 daily-temperature，和进程来源名称并非完全相同。 |
| `MarketSource::as_str` <!-- source-fn: as_str@100 --> | 100 | 来源 → 静态名称 | 返回稳定下游标识 crypto-hourly/daily-temperature。 |
| `MarketSource::slug_prefixes` <!-- source-fn: slug_prefixes@112 --> | 112 | 来源 → 前缀切片 | 暴露该来源全部允许前缀，不应用币种子集配置。 |
| `MarketSource::fmt` <!-- source-fn: fmt@121 --> | 121 | 来源、formatter → 格式化结果 | 将规范来源名称写入 formatter，传播写入错误。 |
| `classify_slug` <!-- source-fn: classify_slug@128 --> | 128 | slug → 可选来源 | trim、小写并测试六个前缀，近似但不匹配的 slug 返回 `None`。 |
| `DiscoveredMarket::asset_ids` <!-- source-fn: asset_ids@181 --> | 181 | 市场引用 → 两个借用 id | 固定正向、负向顺序，不分配字符串。 |
| `DiscoveredMarket::crypto_symbol` <!-- source-fn: crypto_symbol@187 --> | 187 | 市场引用 → 可选币种 | 先检查父事件 slug，再回退市场 slug。 |
| `GammaPage::events` <!-- source-fn: events@202 --> | 202 | 页面引用 → 事件切片 | 只读借用页面中的事件，不执行过滤。 |
| `GammaPage::next_cursor` <!-- source-fn: next_cursor@208 --> | 208 | 页面引用 → 可选 cursor 切片 | 借用已规范化的游标。 |
| `GammaPage::into_parts` <!-- source-fn: into_parts@212 --> | 212 | 消耗页面 → 事件及游标 | 转移所有权供分页累加，避免克隆事件。 |
| `parse_gamma_page` <!-- source-fn: parse_gamma_page@343 --> | 343 | JSON 文本 → 页面或 JSON 错误 | 解析两种顶层形状，空白 cursor 规范化为无游标；纯解析，不判断日期。 |
| `discover_markets` <!-- source-fn: discover_markets@360 --> | 360 | 事件切片 → 市场列表 | 遍历子市场并调用选择器，以 condition 有序去重，首个合格条目保留。 |
| `select_market` <!-- source-fn: select_market@377 --> | 377 | 事件、市场 → 可选市场 | 按状态、slug、二元标签与 condition 过滤；映射 token 角色并继承缺省元数据，任一必需条件不满足返回 `None`。不校验 token 字符串非空/互异。 |
| `outcome_role_indexes` <!-- source-fn: outcome_role_indexes@420 --> | 420 | 标签列表 → 正负索引或无 | 忽略大小写与空白，分别寻找 Yes/Up、No/Down，要求索引不同。 |
| `nonempty` <!-- source-fn: nonempty@430 --> | 430 | 可选文本 → 可选 trim 切片 | 缺失或纯空白变成 `None`，无需分配。 |
| `normalize_optional_string` <!-- source-fn: normalize_optional_string@434 --> | 434 | 可选字符串 → 可选字符串 | trim 并移除空值，用于游标终止判断。 |
| `deserialize_optional_bool` <!-- source-fn: deserialize_optional_bool@441 --> | 441 | Serde 输入 → 可选 bool 或错误 | 接受布尔、整数 0/1、字符串 true/false/1/0/yes/no；其他形状为 `None`，底层解码错误仍传播。 |
| `deserialize_optional_scalar_string` <!-- source-fn: deserialize_optional_scalar_string@459 --> | 459 | Serde 输入 → 可选字符串 | 实际只接受 JSON 字符串并 trim，数字不会转为字符串。 |
| `deserialize_string_list` <!-- source-fn: deserialize_string_list@470 --> | 470 | Serde 输入 → 字符串列表 | 先读 JSON Value 再委托 `string_list`，支持原生数组或编码成字符串的数组。 |
| `deserialize_markets` <!-- source-fn: deserialize_markets@478 --> | 478 | Serde 输入 → 市场列表 | 可解析字符串内 JSON；非数组返回空列表，逐个忽略无法解码的市场，不因单个坏市场丢整页。 |
| `string_list` <!-- source-fn: string_list@496 --> | 496 | JSON Value → 字符串列表 | 字符串先尝试解码 JSON；非数组/非法字符串给空列表，数组中非字符串元素被丢弃。 |
| `scalar_string` <!-- source-fn: scalar_string@511 --> | 511 | JSON 引用 → 可选字符串切片 | 仅匹配 String，不接受数值、布尔或 null。 |
| `SubscriptionDiff::is_empty` <!-- source-fn: is_empty@541 --> | 541 | 差异引用 → bool | added/removed/changed 三者均空才为 true。 |
| `diff_subscriptions` <!-- source-fn: diff_subscriptions@548 --> | 548 | 当前/下一有序表 → 差异 | 键缺失形成增删，同键完整值不等形成前后快照；不修改任一输入，输出顺序确定。 |
| `SubscriptionSet::new` <!-- source-fn: new@589 --> | 589 | 无 → 空集合 | 构造空 BTreeMap，无 IO。 |
| `SubscriptionSet::markets` <!-- source-fn: markets@597 --> | 597 | 集合引用 → 有序表引用 | 暴露最后安装的市场，不能经该引用修改集合。 |
| `SubscriptionSet::replace` <!-- source-fn: replace@602 --> | 602 | 可变集合、市场迭代器 → 差异 | 先收集完整新表、计算差异，再整体替换；调用者只应在成功发现后使用。 |
| `BackoffPolicy::new` <!-- source-fn: new@626 --> | 626 | 初始/最大时长 → 策略 | 初始超过上限时向下夹紧；本构造器不禁止零。 |
| `BackoffPolicy::delay_for_failure` <!-- source-fn: delay_for_failure@637 --> | 637 | 策略、连续失败数 → 时长 | 零次返回零；从初始起倍增并封顶，最多考虑 128 次，乘法溢出回到上限。 |
| `BackoffPolicy::default` <!-- source-fn: default@654 --> | 654 | 无 → 策略 | 返回初始 1s、最大 60s 的确定性策略。 |
| `DiscoveryHealth::consecutive_failures` <!-- source-fn: consecutive_failures@671 --> | 671 | 健康引用 → 计数 | 返回自上次成功以来连续失败数。 |
| `DiscoveryHealth::last_error` <!-- source-fn: last_error@677 --> | 677 | 健康引用 → 可选错误切片 | 只读借用最近失败消息，不清除状态。 |
| `DiscoveryHealth::last_success_at` <!-- source-fn: last_success_at@683 --> | 683 | 健康引用 → 可选时间 | 返回调用者提供的最近成功时间。 |
| `DiscoveryHealth::next_retry` <!-- source-fn: next_retry@689 --> | 689 | 健康引用 → 可选时长 | 返回已计划的退避时长，不是绝对重试时刻。 |
| `DiscoveryHealth::record_success` <!-- source-fn: record_success@694 --> | 694 | 可变健康、时间 → `()` | 清零失败数、错误、重试，并记录成功时间。 |
| `DiscoveryHealth::record_failure` <!-- source-fn: record_failure@702 --> | 702 | 可变健康、错误、策略 → 重试时长 | 饱和增加失败数、替换错误并计算退避；保留上次成功时间。 |

## 阅读与验证提示

对照 `tests/market_discovery.rs` 和 Gamma fixtures，可列出本地验证命令 `cargo test -p pm-marketdata --test market_discovery`。这里的宽松 JSON 兼容不证明在线 API 仍使用这些字段，也不验证时间文本合法性；分页上限/游标循环由 `gamma.rs` 处理。
