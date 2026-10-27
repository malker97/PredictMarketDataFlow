# 覆盖、团队与验证记录

[返回总览](README.md) · [文件索引](file-index.md) · [已有文档索引](existing-docs.md)

## 基线与范围

阅读基线为 `c676e9ed2206d6aa315b78fce7623ed139521f43`。开始前工作区干净，已建立 Git 检查点。265 个基线跟踪文件分为：

- **147 个非 `docs/` 文件**：源码、内嵌/集成测试、examples、fixtures、manifest、lock、静态前端、基础设施与占位文件，逐文件建立讲解页。
- **118 个已有 `docs/` Markdown 文件**：逐文件列出原始链接和标题主题，不递归生成“文档的文档”，也不改写历史结论。
- `target/`、忽略的录制数据、真实秘密及本地 `reference/` 旧材料不在阅读范围；新文档不包含真实主机 IP 或凭证。

## 结构覆盖

最终整合校验通过：**147/147 文件讲解页、2334/2334 具名声明/方法，以及额外 19 个具名属性回调均有准确标记（共 2353 个）**；缺页、缺函数、重复/无效标记、失效相对路径链接和表格列数错误均为 0。另有总览、文件索引、已有文档索引和本报告，合计新增 151 份 Markdown；根 README 增加导航，业务源码未变。

基线声明清单及整合结果如下；函数数量按源码声明位置计数，不按 Rust 宏展开后的方法数量计数。

| 范围 | 文件数 | 具名声明 / 方法数 |
| --- | ---: | ---: |
| 根文件与 `reference/.gitkeep` | 5 | 0 |
| `pm-core` | 19 | 60 |
| `pm-orderbook` | 8 | 425 |
| `pm-marketdata` | 35 | 1073 |
| `pm-validator` | 14 | 484 |
| `pm-dashboard` | 6 | 124 |
| `infra` | 60 | 168 |
| 合计 | 147 | 2334 |

覆盖口径：Rust 含公开/私有函数、trait 声明/实现、const/async 方法和内嵌测试；Python 含类方法和嵌套函数；Shell 含具名函数、嵌入 Python/Perl 以及测试中的 jq 定义；JS/CJS 含函数声明、箭头函数绑定、类/对象方法及 getter/setter。同名函数以类型/模块和原始行号区分。

另有 CJS 测试中的 19 个具名属性回调（如 `fetch`、`json`、DOM/timer 替身）单独解释并标记；11 个匿名 JS test 按测试名称逐项说明。其他匿名事件/Promise/IIFE 回调在所属函数或场景中解释，不把返回 Promise 的变量误计为具名函数。

父代理按基线文件清单逐页对照 `source-fn: NAME@LINE`，检查缺页、缺函数、重复/无效标记以及相对链接；还检查 Markdown 表格列数与变更范围。Rust 提取先排除注释/字面量，Python 使用 AST，脚本/JS 使用针对当前仓库语法的声明匹配并人工核对额外回调。此结构检查不是完整语言解析器，也不证明所有语义解释都正确。

## Agent team

13 个独立 writer 按文件范围并行工作，各自使用专属 Git worktree；父代理逐份检查相对基线的 diff、覆盖及样本内容，再将文档提交整合到主目录。子代理没有部署、推送或修改业务代码。所有子代理均显式使用 **`openai-codex/gpt-6.1-sol` / thinking `medium`**，没有模型回退。

| Agent | 分工 |
| --- | --- |
| `filedoc-build-1` | pm-core 与 dashboard，全前后端、测试和夹具 |
| `filedoc-build-2` | OrderBook 主状态机及内嵌测试 |
| `filedoc-build-3` | orderbook 回放、分析工具与夹具 |
| `filedoc-build-4` | marketdata 配置、发现、组装与定向刷新 |
| `filedoc-build-5` | WebSocket 协议、I/O、BookSet 与回归 |
| `filedoc-build-6` | REST resync/audit 与恢复回归 |
| `filedoc-build-7` | Redis 物化视图、发布与回归 |
| `filedoc-build-8` | 录制/保留、reference evidence、指标与健康 |
| `filedoc-build-9` | validator clients、引擎、模型、报告与测试 |
| `filedoc-build-10` | validator 文件证据与退休见证 |
| `filedoc-build-11` | validator 入口、调度与 reconciliation |
| `filedoc-build-12` | 部署、AWS、systemd 与相关测试 |
| `filedoc-build-13` | soak、存储控制器与相关测试 |
| `filedoc-review-1` | 父目录中高风险文档的只读语义抽样复核 |

`filedoc-review-1` 是**同模型全新上下文复核，不是跨模型独立验证**。实际核对 9 页、每页至少两个重要函数/约束：validator 的 main、clients、retirement、report、validator；marketdata Redis；collect-deployment-evidence、deploy-preflight、deploy。抽样未发现可确认错误；不代表已对全部函数解释做穷尽语义审计。

## 已运行的本地验证

以下由父代理在主目录执行；子页面中“本任务未运行”指该 writer 的阅读阶段，统一结果以本页为准。

| 命令 | 实际结果 |
| --- | --- |
| `cargo test --workspace --all-targets --offline` | 498 passed，0 failed，1 ignored；包含两个分析 examples 的 21 项测试。忽略项为显式文件 I/O benchmark。 |
| `node --test crates/pm-dashboard/tests/app.test.cjs` | 11 passed，0 failed。 |
| `PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover -s infra/aws -p 'test_*.py'` | 14 passed。 |
| `PYTHONDONTWRITEBYTECODE=1 python3 infra/soak/tests/profiles.py` | 5 passed。 |
| `PYTHONDONTWRITEBYTECODE=1 python3 infra/storage/test_pm_storage.py` | 临时目录/mock 下全部 assert 检查通过；不运行生产 prune。 |
| `bash infra/test_deploy.sh` | PASS；使用伪造命令与临时远端目录，不真实部署。 |
| `bash infra/aws/test_maintenance_policy.sh` | PASS；维护调用被替换为测试设施。 |
| `bash infra/aws/test_collect_deployment_evidence.sh` | 退出 0；未真实采集线上证据。 |
| `bash infra/soak/tests/continuity.sh` | PASS；隔离测试输入，不绑定或修改正式窗口。 |

没有为了文档工作安装依赖、修改源码或配置、启用服务或运行真实部署/维护/retention/soak 操作。`--offline` 只约束 Cargo；这里使用的是测试 target，不是借 `--offline` 运行会联网的生产程序。

## 未验证与风险边界

- 未开启 `redis-integration` feature 下的真实 Redis/ACL smoke，没有连接真实 CLOB/Gamma/WS，也没有核对线上 host、mount、进程或时钟。
- 没有读取完整生产录制或重新执行独立 reference-fork 取证；本地测试通过不能代替正式内容验收，更不代表 24h soak 通过。
- 文档保留源码中的现实限制，例如有限扫描预算、Lua 数字精度边界、文件身份/持久化边界、简易 HTTP 与假 DOM。它们是阅读提醒，不是本次已修复的缺陷。
- 原有任务卡/交接的时间段和代码实现必须分开理解。基线交接明确旧失败窗口仅完成归档、正式 24h 尚未启动；本次没有重新观察远端，不能把这个历史结论冒充当前在线状态。
- 后续改源码时，函数行号和解释可能过时；应一并更新对应讲解页及覆盖清单，而不是保留旧基线却宣称与新实现完全一致。
