# 项目结构与文件级中文阅读指南

> 源码阅读基线：`c676e9ed2206d6aa315b78fce7623ed139521f43`。该批次只增加文档与阅读导航，不改变业务代码，不访问线上服务。
>
> 后续业务变更见 [Astra 审计项1–4修复记录](../tasks/astra-audit-fixes-1-4.md)。本指南的函数行号、覆盖统计和逐文件说明仍对应上述历史基线，未随本次修复重新生成。

## 先从哪里读

- [全部源码、测试、配置及脚本的文件索引](file-index.md)：147 个文件，一文件一份讲解。
- [原有设计、事故、分析与任务文档索引](existing-docs.md)：118 个已有文件，保留原文并逐文件列出主题。
- [函数覆盖、团队分工与验证结果](coverage.md)：覆盖口径、测试结果及未验证边界。

讲解路径采用 `docs/file-guide/<原文件相对路径>.md`，例如 `crates/pm-marketdata/src/resync.rs` 对应 [resync.rs.md](crates/pm-marketdata/src/resync.rs.md)。这不是重新组织源码；原目录层级保留，便于查找。

## 项目现在是什么

这是 Polymarket 市场数据与 mirror orderbook 基础设施。**权威订单簿在 Rust 进程内存中，Redis 是异步分发物化视图，不是簿记热路径。** 当前仓库有数据接入、恢复、校验、只读检查面板、录制证据与运维验收工具；不能因为项目名称含“套利”就认为信号、下单或交易执行已经实现或启用。

| 目录 | 当前职责 | 最先读的文件 |
| --- | --- | --- |
| `crates/pm-core/` | WS/REST wire 类型、定点价格/数量、录制行协议。保留数字的 wire spelling，避免浮点改变 hash 输入。 | [types/price.rs](crates/pm-core/src/types/price.rs.md)、[types/events.rs](crates/pm-core/src/types/events.rs.md) |
| `crates/pm-orderbook/` | 单资产内存 book、hash 验证、同步/恢复状态机、时间顺序与 lineage、确定性回放和离线分析。 | [src/lib.rs](crates/pm-orderbook/src/lib.rs.md)、[src/replay.rs](crates/pm-orderbook/src/replay.rs.md) |
| `crates/pm-marketdata/` | Gamma 发现与订阅变更、主 WS、REST resync/audit、定向 fresh snapshot、录制、Redis 发布、指标；入口负责组装任务与关闭。 | [src/main.rs](crates/pm-marketdata/src/main.rs.md)、[src/config.rs](crates/pm-marketdata/src/config.rs.md) |
| `crates/pm-validator/` | 旁路只读比较 Redis 与 REST，分别评估内容/时效，记录 round coverage 和 append-only 历史，按证据证明 reference fork。 | [src/validator.rs](crates/pm-validator/src/validator.rs.md)、[src/main.rs](crates/pm-validator/src/main.rs.md) |
| `crates/pm-dashboard/` | 只读 HTTP inspection API 与静态前端；复用 validator 的可信比较，限制缓存/并发/选择竞态，不盲目展示旧 depth。 | [src/main.rs](crates/pm-dashboard/src/main.rs.md)、[static/app.js](crates/pm-dashboard/static/app.js.md) |
| `infra/aws/`、`infra/systemd/`、`infra/deploy*.sh` | Terraform 声明、Linux unit/env 示例、部署预检、受控维护及只读证据采集。存在模板不表示已部署或启用。 | [deploy-preflight.sh](infra/deploy-preflight.sh.md)、[aws/main.tf](infra/aws/main.tf.md) |
| `infra/soak/`、`infra/storage/` | 绑定进程/发布连续性、严格验收、epoch 与 validator archive 的磁盘压力清理和保护。 | [soak-verdict.sh](infra/soak/soak-verdict.sh.md)、[pm-storage.py](infra/storage/pm-storage.py.md) |
| `docs/`、`reference/` | 已跟踪的设计/溯源文档；`reference/` 只保留占位，本地旧代码不提交。 | [已有文档索引](existing-docs.md)、[reference/.gitkeep](reference/.gitkeep.md) |

根 [Cargo.toml](Cargo.toml.md) 定义虚拟 workspace；[Cargo.lock](Cargo.lock.md) 锁定依赖；[.gitignore](.gitignore.md) 排除构建、录制与部分本地敏感文件；[原 README 讲解](README.md.md) 说明最初的目录及 freshness 约定。

## 主要数据关系

下面是**源码中的逻辑关系**，不是当前部署拓扑。`pm-orderbook` 是链接进 marketdata 的库，不是额外的网络服务。

```mermaid
flowchart LR
    Gamma[Gamma 市场发现] --> Discovery[订阅目录与变更]
    Discovery --> Ingest[MarketWsClient / Protocol]
    WS[上游 Market WS] --> Ingest
    Ingest --> Book[进程内 BookSet / OrderBook]
    REST[CLOB REST] --> Recovery[Resync / RestAudit]
    Recovery --> Book
    Fresh[定向 WS fresh snapshot] --> Book
    Book --> Publisher[独立 RedisPublisher task]
    Publisher --> Redis[(Redis 物化视图)]
    Ingest -. raw / index / causal journal .-> Evidence[(本地录制证据)]
    Recovery -. REST 与应用证据 .-> Evidence
    Redis --> Validator[旁路 Validator / Inspection]
    REST --> Validator
    Evidence -. 有界 proof 扫描 .-> Validator
    Validator --> Reports[append-only JSONL / 验收]
    Validator --> Dashboard[Dashboard HTTP / 浏览器]
```

- **恢复和发布分离**：WS/REST 更新 Rust book；Redis publisher 使用独立任务和合并队列，不把网络 Redis 写入嵌进 book 的同步应用路径。
- **可信度不能混为一谈**：book 的 `Synced`、完整的 reference locator/proof、validator 内容相符、数据/发布新鲜度、服务健康、正式 24h 通过，是不同层面的结论。
- **失败关闭**：hash、generation、RecoveryToken、时间 fence、队列完整性或证据身份不满足时，不可用“已有 depth”冒充可信状态。retirement 也不是内容恢复。
- **记录不等于证明**：JSONL 存在或归档 `SEALED complete` 不代表严格内容验收通过；后续恢复不能抹掉 append-only 历史失败。

## 推荐阅读路线

### 路线 A：第一次了解项目

1. [core 类型与定点语义](crates/pm-core/src/types/price.rs.md) → [事件模型](crates/pm-core/src/types/events.rs.md)。
2. [OrderBook 类型与状态机](crates/pm-orderbook/src/lib.rs.md) → [回放](crates/pm-orderbook/src/replay.rs.md)。
3. [daemon 组装与关闭](crates/pm-marketdata/src/main.rs.md) → [WS protocol](crates/pm-marketdata/src/ws/protocol.rs.md) → [REST resync](crates/pm-marketdata/src/resync.rs.md)。
4. [Redis 发布](crates/pm-marketdata/src/redis.rs.md) → [validator 分类](crates/pm-validator/src/validator.rs.md) → [dashboard 前端](crates/pm-dashboard/static/app.js.md)。

### 路线 B：调查 Dirty、漂移或 proof 缺失

1. 从 [orderbook](crates/pm-orderbook/src/lib.rs.md) 的状态、hash、timestamp 与 recovery buffer 开始，不先假定是 Redis 问题。
2. 看 [BookSet](crates/pm-marketdata/src/ws/book_set.rs.md)、[resync](crates/pm-marketdata/src/resync.rs.md)、[target refresh](crates/pm-marketdata/src/target_refresh.rs.md) 的 generation/归属条件。
3. 再看 [reference_evidence](crates/pm-marketdata/src/reference_evidence.rs.md)、[evidence_io](crates/pm-validator/src/evidence_io.rs.md)、[reconciliation](crates/pm-validator/src/reconciliation.rs.md) 的真实 locator、扫描范围和证明限制。
4. 对应 [resync_worker 测试](crates/pm-marketdata/tests/resync_worker.rs.md)、[validator 测试](crates/pm-validator/tests/validator.rs.md) 和[历史事故矩阵](../incident-regression-matrix.md)，分开理解“应如何工作”和“这次具体证据证明了什么”。

### 路线 C：阅读部署与验收

先读 [deploy-preflight](infra/deploy-preflight.sh.md) 和 systemd/env 讲解，再读 [continuity 绑定](infra/soak/bind-marketdata-continuity.sh.md)、[soak verdict](infra/soak/soak-verdict.sh.md) 和 [storage controller](infra/storage/pm-storage.py.md)。部署脚本有远程写入、重启或清理能力；这里的阅读顺序**不是执行授权或操作步骤**。

## 单文件页面怎么读

每页说明职责、主要类型/字段、函数逐项行为、关联调用和验证提示。函数包括生产入口、公开/私有函数、类型方法、trait 声明/实现、内嵌测试和测试 helper；脚本还解释顶层顺序流程和嵌入函数。无函数文件明确说明无函数，转而解释资源、字段、布局或 fixture 场景。

函数旁的行号是基线中的声明位置；HTML 注释 `source-fn: NAME@LINE` 用于机械核对，不是编译要求。匿名事件/Promise 回调在所属函数中解释，匿名测试还按测试场景说明。调用关系以源码为依据，自动覆盖校验并不证明每句语义解释都正确；复核边界见[覆盖报告](coverage.md)。

本次没有读取秘密、忽略的旧代码或真实录制数据，没有部署、重启、清理生产文件，也没有把历史交接里的线上状态当作现在重新验证过的状态。
