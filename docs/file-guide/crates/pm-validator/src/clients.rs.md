# `crates/pm-validator/src/clients.rs`

源码：[clients.rs](../../../../../crates/pm-validator/src/clients.rs)，基线 `c676e9e`。

## 职责与关联

定义可注入的 Redis 和 REST 只读边界及生产实现。`MirrorValidator` 并发调用两个 reader，每轮不在引擎内重试；生产 Redis client 在失败后清空连接供下一次调用重连，不能将此行为误称为本轮重试。CLI 构造 client，集成测试以 stub 替换。

## 主要类型与约束

- `RedisViewPayload` 保存同一原子读取的 top、snapshot、reference evidence 原始可选 JSON，以及仅进程内使用的可选 retirement 观察。正常读用同 hash slot 的三键 `MGET`；目录模式用 Redis 7+ `EVAL_RO` 同读生命周期 token 与 PTTL。
- key 为 `pm:v2:{asset:<id>}:top/snapshot`，花括号令单资产键落在同一 Redis cluster slot。这里不校验 asset ID 内容。
- `RedisViewReadFuture` / `RestBookReadFuture` 是有借用生命周期、`Send` 的 boxed future；trait 本身 `Send + Sync`。
- `RedisViewReaderClient` 缓存 multiplexed connection 于 `Arc<Mutex<Option<_>>>`；构造不连接，超时必须非零。`query_read` 是 crate 内部通用命令执行边界，调用者须遵守只读约定，类型系统并未筛选命令。
- `RedisReadError` 隔离 redis-rs 错误；REST 错误区分传输、HTTP 状态、JSON decode。缺 Redis 键是 `None`，不是 transport failure。
- `ClobBookReaderConfig` 包含 base URL、超时和 user-agent；默认超时 15 秒。生产 REST 仅请求 `GET /book?token_id=...`，不跟随重定向，不写市场或 Redis。

## 函数逐项说明

| 函数 | 行号 | 输入 → 输出；行为、失败与副作用 |
| --- | --- | --- |
| `asset_top_key` <!-- source-fn: asset_top_key@13 --> | 13 | asset ID → top key 字符串；只做格式化，无 IO 和合法性检查。 |
| `asset_snapshot_key` <!-- source-fn: asset_snapshot_key@19 --> | 19 | asset ID → snapshot key；与 top 使用相同 hash tag，以便原子多键读取。 |
| `RedisViewReader::read_view`（声明） <!-- source-fn: read_view@46 --> | 46 | 借用 reader/asset → 异步 payload 或错误；契约要求原子读取当前键且不得修改 Redis，fake 可实现此接口。 |
| `RedisViewReaderClient::new` <!-- source-fn: new@59 --> | 59 | URL、操作超时 → client 或 `RedisReadError`；拒绝零超时，解析 Redis URL，初始无缓存连接且默认不采集 retirement，不发命令。 |
| `RedisViewReaderClient::with_retirement_evidence` <!-- source-fn: with_retirement_evidence@76 --> | 76 | 消费并返回 self；打开生命周期证据采集开关，后续 view read 改用只读 Lua。 |
| `RedisViewReaderClient::connection` <!-- source-fn: connection@81 --> | 81 | self → multiplexed connection 或错误；持 mutex 复用现有连接，缺失时限时连接并缓存克隆，超时/连接失败转为统一错误。 |
| `RedisViewReaderClient::invalidate` <!-- source-fn: invalidate@97 --> | 97 | self → `()`；拿锁把缓存设为 `None`，使未来操作重连，不主动执行 Redis 命令。 |
| `RedisViewReaderClient::query_read` <!-- source-fn: query_read@103 --> | 103 | 可变 Redis command、操作名称 → 泛型解码值或错误；获取连接后限时执行一次，查询错误或超时清缓存并带操作名返回错误，连接阶段错误直接传播。 |
| `RedisViewReaderClient::read_optional_string` <!-- source-fn: read_optional_string@133 --> | 133 | key、操作名称 → 可选字符串；经统一边界执行 `GET`，nil 为成功 `None`，不会无谓失效连接。 |
| `RedisViewReaderClient::read_view_inner` <!-- source-fn: read_view_inner@141 --> | 141 | asset → payload；常规路径一次 `MGET` 三键，把 reference evidence 与视图绑定到同次读取，retirement 为空；开关启用时委托生命周期读取。 |
| `RedisViewReaderClient::read_view_with_lifecycle` <!-- source-fn: read_view_with_lifecycle@163 --> | 163 | asset → payload；用 `EVAL_RO` 在同槽原子读取三份文档、lifecycle token 和其 PTTL，并记录请求前后本地毫秒时间及三键是否均缺失。Redis 版本/权限/传输错误由 query 边界返回，绝不写键。 |
| `RedisViewReader for RedisViewReaderClient::read_view` <!-- source-fn: read_view@194 --> | 194 | asset → boxed future；包装 `read_view_inner`，保留其错误与生命周期，不增加请求。 |
| `RestBookReader::get_book`（声明） <!-- source-fn: get_book@217 --> | 217 | reader、asset → REST 订单簿 future；约定一次逻辑 book fetch，为测试提供独立边界。 |
| `ClobBookReaderConfig::default` <!-- source-fn: default@229 --> | 229 | 无输入 → 默认公共 CLOB URL、15 秒超时及 `pm-validator/0.1` user-agent；纯配置，无网络 IO。 |
| `ClobBookReader::new` <!-- source-fn: new@247 --> | 247 | config → reader 或 Transport 错误；拒绝零超时/空 URL，去空白与尾斜杠后拼 `/book`，构建禁重定向的限时 reqwest client；不发送请求。 |
| `ClobBookReader::get_book_inner` <!-- source-fn: get_book_inner@270 --> | 270 | asset → `OrderBookResponse` 或 REST 错误；GET endpoint 并设置 `token_id`，send 失败为 Transport、非 2xx 为 HttpStatus、响应 JSON 不合法为 Decode。订单簿可信度由 validator 后续检查，不由此函数授权。 |
| `RestBookReader for ClobBookReader::get_book` <!-- source-fn: get_book@289 --> | 289 | asset → boxed future；仅包装内部 GET，不自行重试、写缓存或验证 hash。 |

## 阅读与验证提示

关联 `validator.rs::inspect_asset_inner`、`evidence_io.rs` 的证据读取与 `retirement.rs` 的生命周期观察；`tests/validator.rs` 验证注入接口与单次调用次数。可运行 `cargo test -p pm-validator --test validator`，但该测试不证明真实 Redis 权限、Redis 7 可用性或线上 REST 状态。Redis/REST 只读不等于整个工具不写文件：报告输出属于 `report.rs`/CLI。
