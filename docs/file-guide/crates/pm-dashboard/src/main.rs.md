# `crates/pm-dashboard/src/main.rs`

源码：[main.rs](../../../../../crates/pm-dashboard/src/main.rs)；基线 `c676e9e`。

## 职责与关联
Tokio TCP 上的轻量只读 HTTP 控制台，将编译嵌入的 HTML/JS/CSS 与 Redis catalog、运行健康字段、`pm-validator` 镜像/REST 对照结果提供给浏览器。REST 拉取与判定委托 `MirrorValidator<RedisViewReaderClient,ClobBookReader>`，此处不自己重建订单簿。测试通过 inspector 注入避免连接真实服务。

## 主要类型与约束
- `Config` 环境变量前缀 `PM_DASHBOARD_`：BIND 默认本机回环端口8080；REDIS_URL 默认本机 Redis；SOURCE 默认 crypto-hourly，只允许非空 ASCII 字母数字及 `._-`；CLOB_ENDPOINT 是公开 CLOB 基址。不得将该服务无鉴权地暴露到不可信网络。
- REQUEST_TIMEOUT_MS=15000、EXCHANGE_FRESHNESS_MS=8000、PUBLICATION_FRESHNESS_MS=150000、RACE_WINDOW_MS=5000、CATALOG_CACHE_MS=30000、COMPARISON_CACHE_MS=500；时长必须正数。MAX_COMPARISONS=8，也必须大于0。
- `Cached<T>` 使用单调 Instant 计本地缓存年龄；catalog 的发布新鲜度用墙钟。`ComparisonState` 同时持有结果缓存和每资产 Arc<Mutex<()>> gate，全局 Semaphore 限制 inspector 并发。
- `AppState` 缓存可复用 Redis multiplexed connection，锁保护 catalog 和 comparisons。嵌套取锁固定为 catalog→comparisons，不在这些嵌套临界区做网络 IO。
- `ApiError` 保存 HTTP 状态与文本，`ErrorBody` 输出 `error` 字段；`HttpResponse` 保存状态、内容类型、缓存头及字节体。
- 门控是 catalog 成员资格和 validator 信任判定，不是用户认证。catalog schema/source/发布时效校验失败返回不可用；资产离开目录后不允许旧缓存/在途结果继续发布。

## 函数逐项说明
### 生产入口、IO 与缓存
| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
|---|---:|---|---|
| `Config::load` <!-- source-fn: load@46 --> | 46 | 环境 → Result<Config,BoxError> | 读取并解析绑定地址、时长、并发和 source；零时长/并发、非法 source 或解析错误阻止启动。 |
| `ComparisonInspector::inspect`（trait） <!-- source-fn: inspect@96 --> | 96 | asset_id → boxed Send Future<Result<Value,ApiError>> | 注入式异步检查契约，要求实现 Send+Sync。 |
| `Validator::inspect` <!-- source-fn: inspect@100 --> | 100 | asset_id → future | 调用 inspect_asset 后序列化检查结果；序列化错误变500，业务 verdict 仍是正常 JSON 结果。 |
| `AppState::new` <!-- source-fn: new@119 --> | 119 | Config → Result<Self> | 构造 Redis reader、带超时和 user-agent 的 REST reader、带三种时效参数的 validator；配置错误向上传播。 |
| `AppState::with_inspector` <!-- source-fn: with_inspector@138 --> | 138 | Config、boxed inspector → Result<Self> | 打开 Redis client 定义，创建信号量与空缓存；此时不建立 Redis 连接，也用于测试注入。 |
| `AppState::connection` <!-- source-fn: connection@153 --> | 153 | &self → Result<MultiplexedConnection,String> | 有缓存就 clone，否则在超时内连接并缓存；连接期间持连接锁避免重复建立，失败返回字符串。 |
| `AppState::invalidate_redis` <!-- source-fn: invalidate_redis@169 --> | 169 | &self → () | 清空连接缓存，使后续请求重连；不清 catalog 或 comparison。 |
| `AppState::catalog` <!-- source-fn: catalog@173 --> | 173 | &self → Result<Catalog,String> | TTL内缓存仍要重新 validate；过期从 source_catalog_key GET，缺 key/超时/JSON/校验错误均失败。Redis命令错误清连接缓存；超时分支不做 invalidate。 |
| `AppState::store_catalog` <!-- source-fn: store_catalog@204 --> | 204 | candidate → Catalog | 锁内拒绝晚到旧值或同时间不同内容；接受则更新 loaded_at 并裁剪 retired comparison/gate，返回实际保留值。 |
| `AppState::comparison` <!-- source-fn: comparison@222 --> | 222 | asset_id → Result<Value,ApiError> | 先取有效 catalog 并确认成员，再锁内复核与查短缓存；同资产共享 gate，调用完成后清理退役 gate。catalog失败503，非成员404。 |
| `AppState::comparison_under_gate` <!-- source-fn: comparison_under_gate@254 --> | 254 | asset_id → Result<Value,ApiError> | 持资产 gate 再查成员与缓存，取得全局 permit 后调用 inspector。错误不缓存；成功释放 permit 后再次核对当前目录，退役404，否则缓存克隆结果。 |
| `AppState::prune_retired_gate` <!-- source-fn: prune_retired_gate@293 --> | 293 | asset_id、gate → () | 活跃资产不动；退役且 map 指针仍相同、引用只剩 map 与本调用两份时才删除，保护等待者共享同一 gate。 |
| `AppState::health` <!-- source-fn: health@313 --> | 313 | &self → Result<Value,String> | 先取 catalog，再逐个 HGETALL market_ws/discovery/orderbook_validation 运行字段，附 source、检查时刻及目录计数。命令错误清连接并失败，空字段本身仍可返回；不在此推导总体健康。 |
| `ApiError::not_found` <!-- source-fn: not_found@358 --> | 358 | message → Self | 包装404与文本，无IO。 |
| `ApiError::unavailable` <!-- source-fn: unavailable@365 --> | 365 | message → Self | 包装503与文本。 |
| `ApiError::internal` <!-- source-fn: internal@372 --> | 372 | message → Self | 包装500与文本。 |
| `main` <!-- source-fn: main@381 --> | 381 | 无 → Result<()> | 载入配置并绑定TCP，循环 accept 后为连接 spawn 任务；启动/accept错误退出，单连接错误仅写stderr。 |
| `handle_connection` <!-- source-fn: handle_connection@398 --> | 398 | stream、Arc状态 → Result<()> | 以1024字节块读取到CRLFCRLF，每次读取最多5秒；循环开头长度达到16KiB返回431，因此不是严格逐字节截断上限。UTF-8/读取错误向上传播；仅拆首行方法和去查询串路径，写一份响应后 shutdown，不支持keep-alive/通用HTTP解析。 |
| `route` <!-- source-fn: route@438 --> | 438 | method、path、state → HttpResponse | GET提供三静态资源、catalog、health和资产comparison。资产路径只接受非空数字，未知GET404，其余方法405；不做URL解码、登录或CORS扩展。 |
### 纯辅助与响应
| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
|---|---:|---|---|
| `validate_catalog` <!-- source-fn: validate_catalog@470 --> | 470 | config、catalog → Result<Catalog,String> | 校验schema、source和发布年龄≤publication_freshness；年龄用saturating_sub，未来时刻视年龄0，而非单独拒绝。 |
| `catalog_asset_count` <!-- source-fn: catalog_asset_count@493 --> | 493 | catalog → usize | 累加全部市场 outcomes 数量，不去重asset_id。 |
| `catalog_candidate_can_replace` <!-- source-fn: catalog_candidate_can_replace@501 --> | 501 | current、candidate → bool | 仅新时间戳或结构完全相等可替换；同时间内容冲突拒绝。 |
| `catalog_contains_asset` <!-- source-fn: catalog_contains_asset@508 --> | 508 | catalog、id → bool | 遍历所有 outcome 精确字符串匹配。 |
| `ensure_current_asset` <!-- source-fn: ensure_current_asset@516 --> | 516 | 可选缓存、id → Result<()> | 无目录或非成员404，存在即成功；本函数不独立重新验证时效。 |
| `fresh_comparison` <!-- source-fn: fresh_comparison@529 --> | 529 | map、id、TTL → Option<Value> | 只克隆 elapsed≤TTL 的结果，不删除过期项。 |
| `retain_catalog_comparisons` <!-- source-fn: retain_catalog_comparisons@540 --> | 540 | 可变map、catalog → () | 收集目录资产集合并原地删除非成员结果。 |
| `retain_catalog_gates` <!-- source-fn: retain_catalog_gates@553 --> | 553 | 可变gate map、catalog → () | 保留活跃成员或引用数>1的退役gate，后者留给最后请求清理。 |
| `HttpResponse::encode` <!-- source-fn: encode@577 --> | 577 | &self → Vec<u8> | 拼HTTP/1.1状态、精确字节长度和响应体；附nosniff、同源脚本/样式CSP及Connection:close。无TLS/认证实现。 |
| `static_response` <!-- source-fn: static_response@601 --> | 601 | 静态类型与正文 → response | 创建200与no-cache，正文复制为字节；资源来自include_str而非任意文件路径。 |
| `json_response` <!-- source-fn: json_response@610 --> | 610 | status、Serialize值 → response | 序列化成功用JSON与no-store，失败通过api_error转500。 |
| `api_error` <!-- source-fn: api_error@622 --> | 622 | ApiError → response | 将文本包装ErrorBody交json_response，保留错误状态。 |
| `env_value` <!-- source-fn: env_value@631 --> | 631 | name、default → String | env读取失败使用默认值，随后trim；不把空字符串自动改回默认。 |
| `duration_env` <!-- source-fn: duration_env@638 --> | 638 | name、默认毫秒 → Result<Duration> | 解析u64并拒绝0；解析错误向上传播。 |
| `duration_ms` <!-- source-fn: duration_ms@646 --> | 646 | Duration → u64 | 毫秒超u64时饱和到MAX。 |
| `unix_timestamp_ms` <!-- source-fn: unix_timestamp_ms@650 --> | 650 | 无 → u64 | 读取epoch毫秒，系统时间在epoch之前时返回0。 |
### 内嵌测试与 helper
下列测试均返回 `()`，断言或 expect 不满足会 panic；异步测试使用本地注入 inspector，不验证真实 Redis/REST 连通性。

| 函数 | 行号 | 输入 → 输出及具体行为 |
|---|---:|---|
| `StubInspector::immediate` <!-- source-fn: immediate@673 --> | 673 | failures→stub；初始化原子调用/活跃/峰值计数及剩余失败次数，不设置阻塞。 |
| `StubInspector::blocked` <!-- source-fn: blocked@683 --> | 683 | 无→stub；在immediate(0)上设置零许可Semaphore，让检查受测试控制。 |
| `StubInspector::calls` <!-- source-fn: calls@690 --> | 690 | self→usize；SeqCst读取累计调用数。 |
| `StubInspector::release` <!-- source-fn: release@694 --> | 694 | permits→()；给阻塞器加许可，无release semaphore时expect panic。 |
| `StubInspector::inspect` <!-- source-fn: inspect@703 --> | 703 | id→future；调用时递增调用/活跃数、更新峰值并原子消耗失败次数；future可等放行，消耗许可后减活跃数，再返回注入503或含id/call的JSON。 |
| `test_config` <!-- source-fn: test_config@733 --> | 733 | 无→Config；构建测试端口、固定source、短超时与5秒comparison缓存，不读取环境。 |
| `test_state` <!-- source-fn: test_state@749 --> | 749 | stub→Arc<AppState>；调用with_inspector，配置错误expect panic。 |
| `wait_for_calls` <!-- source-fn: wait_for_calls@756 --> | 756 | stub、expected→()；yield等待调用数达到下限，一秒超时panic防测试悬挂。 |
| `wait_for_gate_owners` <!-- source-fn: wait_for_gate_owners@766 --> | 766 | state、id、expected→()；锁内读gate强引用数，yield直到够数，一秒超时panic。 |
| `catalog_market` <!-- source-fn: catalog_market@787 --> | 787 | condition、两个资产→market；构造Yes/No、tick与neg_risk等固定测试元数据。 |
| `catalog_with_market` <!-- source-fn: catalog_with_market@813 --> | 813 | 发布时刻、condition、两资产→catalog；加当前schema和固定source的单市场目录。 |
| `install_test_catalog` <!-- source-fn: install_test_catalog@827 --> | 827 | state→()；以当前时间安装含active-a/active-b的有效缓存，避免Redis IO。 |
| `catalog_validation_is_source_schema_and_freshness_fail_closed` <!-- source-fn: catalog_validation_is_source_schema_and_freshness_fail_closed@839 --> | 839 | 无→()；从load读取配置后缩短时效，分别断言有效目录通过、旧schema/错source/过期拒绝；该测试受环境变量影响。 |
| `catalog_counts_outcomes_and_prunes_retired_comparisons` <!-- source-fn: catalog_counts_outcomes_and_prunes_retired_comparisons@861 --> | 861 | 无→()；双市场四资产计数与成员判断正确，裁剪后只留两项活跃comparison。 |
| `catalog_cache_rejects_late_older_or_ambiguous_same_timestamp_values` <!-- source-fn: catalog_cache_rejects_late_older_or_ambiguous_same_timestamp_values@889 --> | 889 | 无→()；旧时刻和同刻内容冲突拒绝，完全相同或更新时刻允许。 |
| `same_asset_concurrent_misses_share_one_inspection` <!-- source-fn: same_asset_concurrent_misses_share_one_inspection@914 --> | 914 | 无→()；阻塞首请求并等第二请求共享gate，释放一次后二者结果相等且总调用仅1。 |
| `different_assets_can_inspect_concurrently` <!-- source-fn: different_assets_can_inspect_concurrently@942 --> | 942 | 无→()；两个资产同时进入stub，峰值活跃数2，释放两许可后均成功。 |
| `fresh_comparison_cache_skips_inspection` <!-- source-fn: fresh_comparison_cache_skips_inspection@968 --> | 968 | 无→()；连续查同资产得到相同JSON且只调用一次inspector。 |
| `failed_inspection_is_not_cached_and_next_request_retries` <!-- source-fn: failed_inspection_is_not_cached_and_next_request_retries@981 --> | 981 | 无→()；首请求注入503，下一请求成功再被缓存，总调用2。 |
| `catalog_retirement_prunes_cached_value_and_idle_gate` <!-- source-fn: catalog_retirement_prunes_cached_value_and_idle_gate@1005 --> | 1005 | 无→()；先缓存active-a，再安装更新目录，断言旧值与空闲gate删除、旧资产404且无额外检查。 |
| `active_gate_is_removed_after_asset_retires` <!-- source-fn: active_gate_is_removed_after_asset_retires@1045 --> | 1045 | 无→()；检查阻塞时切目录，暂留在用gate；放行后拒绝旧结果404并清掉gate。 |

## 阅读与验证提示
可列用 `cargo test -p pm-dashboard`、`node --test crates/pm-dashboard/tests/app.test.cjs`。此HTTP服务器是最小请求解析而非完整协议框架；五秒限制按每次read计，未对所有连接数量限流。信号量只限制比较任务，catalog缓存miss也未合并。前端10ms近到期轮询不等于每次都会拉REST：后端默认500ms comparison缓存与single-flight共同约束实际检查。
