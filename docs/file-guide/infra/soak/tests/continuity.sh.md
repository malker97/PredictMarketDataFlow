# `infra/soak/tests/continuity.sh`

源码：[continuity.sh](../../../../../infra/soak/tests/continuity.sh)，基线 `c676e9e`。

## 职责与关联

Shell 集成回归，实际调用 binder、health、verdict 的测试模式，以临时文件和环境探针替代在线服务。不是验收报告：脚本内的固定日期、身份与 PASS/REVIEW 断言都是 fixture，不代表当前主机运行状态。创建规范化临时根并在 EXIT 时递归删除；本次只阅读，不执行。

## 主要类型与约束

基础 fixture 由一条 EXACT validation、覆盖一轮单资产的 raw summary、schema 5 reference summary 及 schema 1 continuity proof 组成。后续构造 DRIFT → 后续 EXACT → 独立 RECONCILED 证明，同时保留 raw drift。proof 带 release provenance、journal anchor、boot/进程身份与冻结 backfill 边界；文档不复制身份常量和用户目录。

## 函数逐项说明

下列行号均为整个 Shell 文件原始行号；额外列出 jq 具名定义，避免把它们误认成 Python。

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
|---|---:|---|---|
| `write_proof` <!-- source-fn: write_proof@87 --> | 87 | 全局 fixture → proof 文件 | jq 写 schema 1、backfill 模式及完整 release/journal/runtime 绑定，覆盖测试 proof；不调用真实探针。 |
| `run_verdict` <!-- source-fn: run_verdict@131 --> | 131 | 额外 env 赋值 → 子进程状态 | 向真实 verdict 入口注入临时输入、固定 active/inactive、PID/hash/journal 可见性，参数可覆盖默认探针以触发错误分支。 |
| `run_verdict_with_failed_journal` <!-- source-fn: run_verdict_with_failed_journal@161 --> | 161 | fixture → 子进程状态 | 不注入成功 journal count，改用 false 作为 journalctl，检查查询失败不能当零活动。 |
| `run_health` <!-- source-fn: run_health@189 --> | 189 | output/proof/breach/额外 env → 状态 | 以临时输出和 JSON health 覆盖运行真实 health 入口，余参可注入非法 proof 或探针。 |
| `assert_has_reason` <!-- source-fn: assert_has_reason@219 --> | 219 | 原因 pattern → 成功或 exit 1 | grep 检查 verdict 含预期原因；缺失时输出原因和全文到 stderr 并终止测试。 |
| `assert_lacks_reason` <!-- source-fn: assert_lacks_reason@227 --> | 227 | 原因 pattern → 成功或 exit 1 | 原因意外出现则打印诊断并失败，用于区分合法负证据与 malformed schema。 |
| heredoc Python `adjust` <!-- source-fn: adjust@261 --> | 261 | 递归 JSON 值 → 平移后值 | 对字典中整数 `_at_ms` 字段加统一 offset，递归处理列表/其他字典值，使 retirement fixture 对齐本次测试时钟；非相关标量保持原样。 |
| `write_reference_evidence_files` <!-- source-fn: write_reference_evidence_files@301 --> | 301 | evidence 目录变量 → 三个文件 | 创建目录并写三行 raw/index/journal 简化材料，供 verifier 的区间摘要与 inode 检验；覆盖现有测试文件。 |
| `prefix_witness_json` <!-- source-fn: prefix_witness_json@308 --> | 308 | path/可选起始行 → stdout JSON | 内嵌 Python 读取文件、取设备/inode/长度、计算指定起始行至 EOF 的 SHA256 和行数；raw_start_line 仅 raw 段非零，index/journal 用 0。 |
| `write_reconciled_reference_fork_fixture` <!-- source-fn: write_reconciled_reference_fork_fixture@339 --> | 339 | 当前时间/路径 → validation/reference/evidence 文件 | 构造同时间戳 DRIFT、更新轮 EXACT、候选及 UPSTREAM_REFERENCE_FORK 终态，包含 G1/A1/A2/G2、archive、fence、完整 lineage 与磁盘范围；summary 的有效 drift 为 0 而 raw drift 为 1。 |
| `write_expired_reference_fixture` <!-- source-fn: write_expired_reference_fixture@808 --> | 808 | source/output → 转换 fixture | 在候选链和 replay 链加 REST 派生前缀，改分类为 EXPIRED_AUTHORIZED_PREFIX，更新两个子类计数；候选有效期正好在 checked_at 到期。 |
| jq `derived` <!-- source-fn: derived@823 --> | 823 | jq 上下文/闭包时间 → 链项 | 构造候选 REST hash 前缀，创建/到期时间相差 5000ms，供唯一匹配与期限验证。 |
| jq `replay_derived` <!-- source-fn: replay_derived@828 --> | 828 | jq 上下文 → 链项 | 构造 replay 的同 hash 派生前缀，用另一组合法 5000ms 时间，检验双方来源而非要求时间字段完全相同。 |
| jq `tail` <!-- source-fn: tail@833 --> | 833 | jq 上下文 → 链项 | 构造目标 WS hash 尾项，不含派生时限字段。 |
| jq candidate `chain64` <!-- source-fn: chain64@974 --> | 974 | jq 上下文 → 64 项链 | 生成 63 个前缀加 WS 尾，作为容量边界负例；候选链长度达到 64 必须被拒绝。 |
| jq replay `chain64` <!-- source-fn: chain64@988 --> | 988 | jq 上下文 → 64 项链 | 在独立 jq 程序重复构造容量负例，专门替换 replay 链，确保不能只检查候选链。 |
| `run_bind_case` <!-- source-fn: run_bind_case@1507 --> | 1507 | proof 路径/额外 env → binder 状态 | 注入 START、release、journal anchor 和前后身份运行真实 binder；额外参数用于 journal 失败、晚启动、活动温度服务或身份竞态。 |

## 顶层执行流程与测试场景

- **1–255**：创建临时根和基础原始日志，写 proof 后确认 PASS-SO-FAR 且无 continuity 错误；备份基础 validation/reference。
- **256–338**：平移外部 catalog-retirement fixture；合法 retirement 是 NOT_COMPARABLE，不能让最新轮 coverage 通过，篡改 token 或 expected catalog 则为 malformed。
- **339–807**：完整独立 fork 证明可抵消 effective drift，但 raw DRIFT/MISMATCH 保留；多个诊断 PENDING 不提供证明权威，终态后追加 PENDING、PENDING 携 proof、旧 schema/缺 range 坐标均拒绝。托管 epoch 从第二行起的证据可验证，末 raw 段追加允许；范围内改写、已有下一段时前段追加、父目录 symlink 拒绝。
- **808–1127 左右**：过期前缀在排他截止时间等号处接受，提前 1ms、TTL 不等于 5000ms、创建晚于检查、重复 replay candidate、仅单侧存在前缀、用强前缀冒充派生项、重复匹配、空链/64 项链、bool 充当整数、root/recovery/generation/classification/reason/schema 错误均拒绝；子类计数篡改也拒绝。
- **1128–1380 左右**：末段证明区间外追加（含生成期间追加）仍可通过；删除 manifest、tail/convergence book 改写、fence/locator/read-time/hash 造假、raw 区间改写、日志缺失或 run 不绑定、重复原始事件/终态、summary 不覆盖尾/不绑定原 summary 均 REVIEW。无 locator 的候选可合法保留 PENDING/UNRESOLVED，但不能 RECONCILED；顶层 null 与 inspection 双字段同时省略可接受，半缺字段不行。
- **1381–1506**：生成期间追加 validation、touch reference/proof 被最终 witness 发现；无换行尾为 unstable，缺 proof、错误 anchor/bound/backfill、boot/PID/invocation/start/restarts/hash 偏离以及温度 journal 活动拒绝，确认 breach 在后续正常探针时仍锁存。journal 不可见和 post-generation 竞态亦 REVIEW。
- **1507–1770 左右**：binder 拒绝失败 journal、温度活动/active、晚启动、晚 anchor、不完整 backfill 及前后身份变化；成功 proof 为 0444 且不能覆盖。测试根缺失、路径越界不得产生逃逸文件。锁竞争必须把旧 PASS 覆盖为 REVIEW。
- **后半至 1933**：health 正常记录 continuity；Python 保留浮点原文构造 proof 负例，避免 jq 将整数形式 float 规范化；bool/string/null/缺字段/重复键均 proof_valid=false。温度活动 latch、非法 dashboard JSON、journal 失败均不能 continuity_ok。最后静态检查 env 的证据根、90 秒 freshness、pending/扫描/重试/12h 上限、retired evidence 24h TTL/30s settle，以及 validator 的非传播依赖、审计组、只读证据权限和 producer UMask。

### 副作用和退出码

`set -eu`，任一命令/断言失败通常非零；最后打印通过并正常退出只表示测试 fixture 全过。测试会调用真实脚本但开启测试模式；创建/改写/删除临时 JSONL、目录、链接，启动短时后台写入竞态并 wait，EXIT trap 清理临时根。它还读取仓库 unit/env 与 retirement fixture，依赖 jq、Python、GNU 兼容工具，不可当线上无副作用健康检查。

## 阅读与验证提示

关联：[verdict](../soak-verdict.sh.md)、[health](../health-snapshot.sh.md)、[binder](../bind-marketdata-continuity.sh.md)、[profile tests](profiles.py.md)。本次只做 `bash -n infra/soak/tests/continuity.sh` 等静态核对；完整集成命令为 `bash infra/soak/tests/continuity.sh`，仅供后续隔离测试环境使用，不在本次文档工作中执行。
