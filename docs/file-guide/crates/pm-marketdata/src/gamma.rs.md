# `crates/pm-marketdata/src/gamma.rs`

源码：[gamma.rs](../../../../../crates/pm-marketdata/src/gamma.rs)，基线 `c676e9e`。

## 职责与关联

Reqwest 异步 Gamma 客户端，为 `DiscoveryRunner` 获取候选事件；JSON 解析和市场筛选委托 `discovery.rs`。主进程使用单来源构造器，库兼容构造器仍可并发发现两种来源。

## 主要类型与约束

- `GammaClientConfig` 默认 page_limit=500、max_pages=20、请求超时 20s、User-Agent 为 pm-marketdata/0.1；来源结束窗口默认加密 6h、温度 72h。公开默认 API origin 不等于运行时在线状态。
- `/events/keyset` 查询包含 active=true、closed=false、tag_slug、limit、end_date_min/max 和可选 after_cursor。同一来源整轮分页固定一个窗口起点，避免翻页时窗口漂移；时间输出 UTC 秒精度。
- **只根据下一游标判断终页，不根据短页长度判断**。重复游标错误；达到页数上限仍有游标则整轮失败，不把截断结果交给订阅替换，避免错误退订。
- `GammaError` 区分配置、HTTP、JSON、重复 cursor 与页数上限。上限错误携带实际累计事件数和调参提示。构造时仅验证非空 origin、正分页数量和非零显式窗口，URL 更严格的验证由 daemon config 完成。

## 函数逐项说明

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
|---|---:|---|---|
| `default_end_window` <!-- source-fn: default_end_window@18 --> | 18 | 来源 → 时长 | 为两种来源选择 6h/72h，供配置与请求共用。 |
| `GammaClientConfig::default` <!-- source-fn: default@43 --> | 43 | 无 → 配置 | 建立默认 origin、请求标识、500/20 分页及 20s 超时，不联网。 |
| `GammaClient::new` <!-- source-fn: new@103 --> | 103 | 配置 → 客户端或错误 | trim origin 并去末尾斜杠，校验边界后构建带超时的 Reqwest 客户端；默认不限制来源。 |
| `new_for_source` <!-- source-fn: new_for_source@141 --> | 141 | 配置、来源 → 客户端或错误 | 先经 `new` 校验，再绑定一个 daemon 来源，构造期间无网络请求。 |
| `fetch_page` <!-- source-fn: fetch_page@151 --> | 151 | 来源、可选游标 → 原始响应或错误 | 以当前系统时间委托单页抓取，供首次连通性检查等使用。 |
| `fetch_page_at` <!-- source-fn: fetch_page_at@160 --> | 160 | 来源、游标、时间 → 响应文本或错误 | 建请求、发送 HTTP、拒绝非成功状态、读取正文；传递网络和正文错误。 |
| `page_request` <!-- source-fn: page_request@174 --> | 174 | 来源、游标、时间 → 请求 builder 或错误 | 构造固定路径及窗口查询，不发送；结束时间加法超出支持范围时报配置错误。 |
| `fetch_source_events` <!-- source-fn: fetch_source_events@207 --> | 207 | 来源 → 全部事件或错误 | 固定窗口起点，串行取页并累加；游标耗尽才成功，重复游标/解析/网络错误及超限全部返回错误而非部分数据。 |
| `discover_all` <!-- source-fn: discover_all@234 --> | 234 | 客户端引用 → 筛选市场或错误 | 单来源只抓对应 tag；未绑定时 `try_join!` 并发抓两个来源，任一失败则整体失败，成功合并后执行纯筛选。 |
| `append_page` <!-- source-fn: append_page@248 --> | 248 | 文本、来源、可变累积状态 → 是否终页或错误 | 先解析并追加事件，无下一游标返回 true；否则验证 cursor 首次出现、更新 cursor 并返回 false。错误时局部累积可能已变化，但上层不会发布该轮结果。 |
| `format_rfc3339` <!-- source-fn: format_rfc3339@272 --> | 272 | 系统时间 → UTC 字符串 | 用公历日期换算与秒拆分生成 RFC3339，忽略亚秒；早于 Unix epoch 的时间按 epoch 处理，不引入日期库。 |

### 内嵌测试

以下测试无输入、返回 `()`，断言失败 panic；请求测试只 build 请求，不发网络。

| 函数 | 行号 | 具体行为 |
|---|---:|---|
| `page_request_includes_source_end_window` <!-- source-fn: page_request_includes_source_end_window@309 --> | 309 | 固定 epoch 与 6h 窗口，检查最小/最大结束时间和 after_cursor 的 URL 查询值。 |
| `source_defaults_use_six_and_seventy_two_hour_windows` <!-- source-fn: source_defaults_use_six_and_seventy_two_hour_windows@343 --> | 343 | 直接断言两个来源默认窗口，防止配置与请求漂移。 |
| `short_page_with_cursor_advances_using_actual_response` <!-- source-fn: short_page_with_cursor_advances_using_actual_response@355 --> | 355 | 顺序追加两个手写短页：首个仅一事件但有 cursor，第二个无 cursor 才结束，累计为两事件。 |
| `page_limit_error_reports_actual_events_seen` <!-- source-fn: page_limit_error_reports_actual_events_seen@385 --> | 385 | 构造超限错误，确认消息包含实际事件数与窗口/页数调参提示；不模拟 HTTP 超限。 |

## 阅读与验证提示

对照 `config.rs`、`runner.rs` 和两份 crypto 分页 fixture；可运行 `cargo test -p pm-marketdata gamma::tests`。结束窗口是服务器查询参数而非本地解析器的时间过滤；这些离线测试不证明 Gamma 服务的真实分页或字段契约。
