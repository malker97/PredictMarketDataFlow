# `infra/soak/soak-verdict.sh`

源码：[soak-verdict.sh](../../../../infra/soak/soak-verdict.sh)，基线 `c676e9e`。

## 职责与关联

正式 soak 的严格验收生成器；由对应 profile 的 verdict systemd service/timer 调用，消费 validator 的 `validation.jsonl`、`reference-fork.jsonl`、START/RUN 绑定、marketdata continuity proof 与不可自动清除的 breach 文件，写 `SOAK-VERDICT.txt`。它不重启采集器、不部署；但会创建锁、临时结果与 breach，不能当纯只读查询运行。`profile.sh` 在任何输入读取与写入前选择 VM/AWS 或拒绝非法覆盖。

## 主要类型与约束

- validation 的 verdict 与 content comparison 是两个维度；`REFERENCE_STALE` 可以是内容已解决，不等于任意 stale 均获认可。catalog retirement 只认可有完整见证的 `RACE_INCONCLUSIVE/NOT_COMPARABLE`，不会补足内容覆盖。
- reference-fork 记录要求 schema **5**，evidence manifest 要求 schema **3**；candidate 必须关联原始 DRIFT/MISMATCH 事件，reconciliation 的 producer/root/recovery token、后续 EXACT 收敛事件、tail book、hash、因果序列都须相互一致。
- baseline 绑定 boot、PID、InvocationID、启动墙钟/单调时钟、重启数、当前二进制及 release manifest/binary SHA256；仅 PID 不变不够。journal cursor 必须早于 START 且可在当前 boot 读回；daily-temperature 无 journal 活动才成立，查询失败不能冒充零条。
- JSON 禁止重复键；整数用精确 Python `int` 排除 bool。最新 summary 与最新轮完成时间均须在 120 秒内、不得来自未来，并覆盖 JSONL 尾部、属于当前 RUN/PID。
- raw coverage 不是相信 summary：重新核对序列从 1 连续、event_id 唯一、全量 verdict 计数、最新 catalog 资产多重集合及 EXACT/REFERENCE_STALE 分布。reference summary 的各子类计数、raw summary 时间绑定与有效 drift 也重新计算。

## 函数逐项说明

行号均为整个 Shell 源文件原始行号，含嵌入 Python 与嵌套函数。

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
|---|---:|---|---|
| Shell `cleanup` <!-- source-fn: cleanup@44 --> | 44 | 全局 TMP/LOCK_DIR → 状态 | EXIT trap 删除未发布的临时结果并尝试释放目录锁；锁释放失败被忽略，不删除正式输出。 |
| Shell `latch_breach` <!-- source-fn: latch_breach@62 --> | 62 | reason/details → 状态 | 生成含 START/RUN 的 schema 1 JSON，设为 0444 后用硬链接无覆盖发布；已有 breach 不改写，发布失败且目标不存在返回 1。 |
| Shell `input_witness` <!-- source-fn: input_witness@90 --> | 90 | start/run/proof 字符串 → stdout SHA256 | 调 Python 汇总输入文件身份、绑定内容与 reconciled evidence 范围摘要，供生成前后对照；读证据但不改证据。 |
| witness Python `path_identity` <!-- source-fn: path_identity@100 --> | 100 | path → 身份列表 | 读取设备、inode、长度、mtime/ctime 纳秒；OSError 转为 missing，从而让不可用输入影响 witness。 |
| witness Python `no_symlink_components` <!-- source-fn: no_symlink_components@114 --> | 114 | path → bool | 逐段 lstat 拒绝符号链接及 `.`/`..`；路径异常返回 False。 |
| witness Python `range_identity` <!-- source-fn: range_identity@129 --> | 129 | path/witness/require_eof → 身份和摘要或错误列表 | 校验区间整数，安全打开普通文件，分块重哈希精确范围；非末段要求 EOF 固定，缺失/短读/不安全路径不能产生正常身份。 |
| witness Python `reference_evidence_ranges` <!-- source-fn: reference_evidence_ranges@170 --> | 170 | reference JSONL → 去重排序范围列表 | 从 RECONCILED manifest 提取 index、journal、raw 分段范围；末 raw 段允许追加，其余段要求 EOF，不可解析输入返回空列表。 |
| audit Python `valid_catalog_retirement` <!-- source-fn: valid_catalog_retirement@383 --> | 383 | record/可选 expected_assets → bool | 无 retirement 声明的记录直接放行该专项检查；有声明时严格校验单一 reason、原始缺键错误、两次 live-key 缺失、catalog 消失、epoch/producer 不变及时间顺序，异常返回 False。 |
| `valid_catalog_retirement.keys` <!-- source-fn: keys@393 --> | 393 | value/字段串 → bool | 要求字典字段集合恰好匹配，拒绝缺字段或额外字段。 |
| `valid_catalog_retirement.integer` <!-- source-fn: integer@396 --> | 396 | value/min/max → bool | 要求精确 int 且在闭区间内，默认 unsigned 64 位；bool 不算整数。 |
| `valid_catalog_retirement.fresh` <!-- source-fn: fresh@399 --> | 399 | publish/read/limit → bool | 校验发布时间为正、读取不早于发布且年龄不超过 limit。 |
| `valid_catalog_retirement.catalog` <!-- source-fn: catalog@402 --> | 402 | catalog/source/limit → bool | 要求 schema 2、匹配 source、非空排序去重资产列表及新鲜读取；字段访问错误由外层 fail-closed 捕获。 |
| `valid_catalog_retirement.identity` <!-- source-fn: identity@411 --> | 411 | identity/source/limit → bool | 校验前后 epoch 相同、ready gate、健康 writers、有效 producer 和新鲜 gate 时间；不认可跨失效世代读取。 |
| `valid_catalog_retirement.asset` <!-- source-fn: asset@425 --> | 425 | asset witness → bool | 要求 lifecycle token、正 PTTL、live_keys_absent=true 及有序采样时间；由外层核对两次 token 一致且 TTL 不增加。 |
| audit Python `unique_object` <!-- source-fn: unique_object@536 --> | 536 | JSON 键值对 → dict | 遇重复键抛 ValueError，防止覆盖式 JSON 解析绕过审计。 |
| `orderbook_summary_hash` <!-- source-fn: orderbook_summary_hash@545 --> | 545 | book → SHA1/None | 验证字符串标量、bool neg_risk 和精确 price/size level，按固定字段顺序且 hash 置空编码后 SHA1；格式不合法返回 None。 |
| `is_uint` <!-- source-fn: is_uint@589 --> | 589 | value/min → bool | 精确 int 且不低于下界，排除 bool；这里不单独施加 uint64 上界。 |
| `valid_sha1_hex` <!-- source-fn: valid_sha1_hex@593 --> | 593 | value → bool | 只接受 40 字符小写十六进制字符串，无 IO。 |
| `valid_sha256_hex` <!-- source-fn: valid_sha256_hex@601 --> | 601 | value → bool | 只接受 64 字符小写十六进制字符串，无 IO。 |
| `reference_chain_valid` <!-- source-fn: reference_chain_valid@609 --> | 609 | chain/timestamp/ws hash/可选 publish → bool | 链长度须 1–63、时间戳统一、相邻 hash 不重复；派生证明起止字段成对且恰为 5000ms，末项必须是无派生时限的目标 WS hash。 |
| `reference_classification_kind` <!-- source-fn: reference_classification_kind@660 --> | 660 | candidate/proof → 子类字符串/None | 独立重算 UPSTREAM_REFERENCE_FORK 或 EXPIRED_AUTHORIZED_PREFIX；只允许一个 replay candidate 状态，核对原链、causal_seq、REST 匹配及候选检查时已到排他期限，证据不足返回 None。 |
| `reference_classification_kind.matching_indices` <!-- source-fn: matching_indices@748 --> | 748 | chain → 索引列表 | 在除末项外的同时间戳链项中定位 REST hash；用于证明双方完全不匹配或各有唯一过期匹配，避免歧义。 |
| `prefix_witness_valid` <!-- source-fn: prefix_witness_valid@790 --> | 790 | witness → bool | 检查两次设备/inode 一致、非空范围、文件长度不缩短、记录数合理且两次 SHA256 相同；不在此读取文件。 |
| `sequence_range_valid` <!-- source-fn: sequence_range_valid@820 --> | 820 | witness/first/last/root/epoch_scoped → bool | index/journal 的 raw_start_line 必须 0；托管 epoch 从 root 起精确连续计数，legacy 从序号 1 和字节 0 起覆盖到 last。 |
| audit Python `no_symlink_components` <!-- source-fn: no_symlink_components@829 --> | 829 | path → bool | 审计阶段再次逐段拒绝链接、点路径及 lstat 错误，不复用前一 Python 进程的结果。 |
| `stable_prefix_matches` <!-- source-fn: stable_prefix_matches@844 --> | 844 | path/witness/require_eof → bool | O_NOFOLLOW/O_NONBLOCK 打开普通文件，核对 inode、完整 JSONL 边界、行数及精确区间双摘要；读前后身份和 sealed 段 EOF 不一致均拒绝，finally 关闭 FD。 |
| `reference_state_valid` <!-- source-fn: reference_state_valid@910 --> | 910 | state/time/hash/incarnation/revision → bool | 要求 synced，timestamp 与 calculated/last_verified/sync hash 全部一致，恢复代次和修订号一致。 |
| `reference_evidence_manifest_valid` <!-- source-fn: reference_evidence_manifest_valid@926 --> | 926 | candidate/proof/decided_at → bool | 核对 G1/A1/A2/G2、retired archive、后收敛 ingress fence、完整 lineage、writers 持久化水位、raw/index/journal 路径命名与范围；实际重哈希磁盘证据，任何约束失败返回 False。 |
| `stable_snapshot` <!-- source-fn: stable_snapshot@1243 --> | 1243 | snapshot path → lines/bytes/stable | 按打开时长度读取 UTF-8，检查路径 inode、尺寸未变和尾部换行；IO/解码异常由调用点记为读取失败，不能当空成功。 |
| `parse_utc_ms` <!-- source-fn: parse_utc_ms@1864 --> | 1864 | UTC 字符串 → epoch ms/None | 仅按秒级 Z 格式解析并设 UTC；非字符串或错误格式返回 None。 |
| `parse_nonnegative_integer` <!-- source-fn: parse_nonnegative_integer@1947 --> | 1947 | 探针文本 → 非负 int/None | int 转换失败或负值返回 None，用于 PID、启动时间、重启数及 journal count；未知值不当作零。 |
| Shell `force_review` <!-- source-fn: force_review@2514 --> | 2514 | reason → 状态 | 从临时结果去掉全部 RESULT 行，追加原因与唯一 REVIEW，再替换 TMP；只降低结果，不恢复 PASS。 |

## 顶层流程与 fail-closed gate

1. 选 profile/隔离测试路径，`mkdir` 获取锁。锁冲突立即原子覆盖旧 verdict 为 `verdict_generation_locked/REVIEW` 并退出 0，防止旧 PASS 残留。获取锁后先发布 `in_progress/REVIEW`，再做耗时审计。
2. 读取 START/RUN/proof，生成 input witness；采样服务状态、validator PID、marketdata baseline、release hash 与 journal。能确认的 continuity 偏离会永久 latch，查询不可见则作为失败证据。
3. Python 读取稳定 validation/reference 快照，验证逐条 schema、事件关联、summary 尾覆盖与全部 raw history；对 RECONCILED 证明独立验证，而非按声称的状态减 drift。有效 drift 为 `max(raw_drift - independently_reconciled, 0)`，同时要求 pending/invalid/unresolved 全为 0、最新 catalog 完全 content-resolved。原始 DRIFT/MISMATCH 计数保留。
4. 尚未 START 输出 `STABILIZING`；有任一 review reason 输出 `REVIEW`；全部 gate 满足才 `PASS-SO-FAR`。该结果只是当前采样可接受，代码没有在这里实现“已完成 24h”时间门槛，更不是当前主机在线状态声明。
5. Python 异常会改写临时结果为 `verdict_generation_failed/REVIEW`；Shell 再次探测服务/身份/journal，与生成前及 baseline 比较，偏离 latch 并 force_review。最终重读绑定及 witness，输入身份或受保护范围变动也强制 REVIEW，最后 chmod 0644、原子 mv 发布。

### raw 范围与 namespace

同一 evidence 目录中固定命名 source raw、index 与 reference journal。epoch_scoped 要求规范 `.pm-recording-v1/<source>/epochs/epoch-<20位正整数>-<producer>` 路径；区间可以从 epoch root 开始，不要求历史全文件前缀。raw 段号规范且连续；首段可从区间内部行边界开始，后续段须从头。非末段 sealed 于 EOF，末段允许范围外追加；已见证区间被改写、inode 替换、目录链接均拒绝。这里的 retired archive 是证明对象，不是 storage 控制器的 `storage-archives` 清理池。

### 退出码与写入边界

正常生成 REVIEW/STABILIZING/PASS-SO-FAR 均可退出 0，不能以进程成功代替结果解析；profile 用法/覆盖错误退出 2，路径守卫或未处理的 IO/工具错误及信号通常非零。未处理资源失败可能仅保留先发布的 REVIEW；AWS unit 另有 OOM/内存/超时限制。脚本写 verdict、锁、临时文件和 breach，不清理原始证据或解除 breach。

## 阅读与验证提示

关联：[profile.sh](profile.sh.md)、[binder](bind-marketdata-continuity.sh.md)、[health](health-snapshot.sh.md)、[continuity 测试](tests/continuity.sh.md)、[AWS service](pm-aws-soak-verdict.service.md)。仅语法验证可用 `bash -n infra/soak/soak-verdict.sh`；集成测试命令 `bash infra/soak/tests/continuity.sh` 仅供隔离测试环境阅读，本次未运行。需要 GNU date、jq、systemd/journal 权限以及可读证据文件；不能从仓库静态内容推断线上 PASS/FAIL。
