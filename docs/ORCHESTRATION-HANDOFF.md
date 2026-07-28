# 调度交接 — 交给 GPT-5.6 SOL 继续推进

本文件让 GPT-5.6 SOL（Codex CLI）作为**调度者+执行者**接手，把里程碑 1 剩余任务跑完。先读 `docs/PROJECT-STATUS.md` 掌握全局，再按本文件的协议执行。

## 你的角色
你既写代码也自我调度。按任务卡逐个推进，每个任务：读卡 → 实现 → 本机验收 → 单任务一 commit → 更新卡的「结果记录」。**溯源链就是 `docs/tasks/T*.md` + 每任务一条 commit。**

## 工作协议（务必遵守）
1. **一次一个任务，做完再下一个**。不要并发编辑同一仓库。
2. 每个任务有一张卡 `docs/tasks/T<编号>-<slug>.md`，含目标/输入/交付/验收/约束。严格照卡做，不超范围。
3. **验收铁律**（每个改代码的任务都要过，全绿才提交）：
   ```
   cargo build --all-targets --offline
   cargo test --all-targets --offline
   cargo clippy --all-targets --offline -- -D warnings   # 零警告
   cargo fmt --all -- --check
   ```
4. **提交**：一任务一 commit，message 用英文祈使句概述 + 关键设计点，结尾：
   `Co-Authored-By: Claude Opus 4.8 <noreply@anthropic.com>`（或你的模型署名）。
5. 完成后在卡的「结果记录」追加：做了什么、设计取舍、验收结果、遗留问题。
6. 发现真 bug 但超出当前任务范围 → **只报告，另开卡**，不要顺手扩大改动。
7. 敏感/不可逆操作（SSH 生产机、密钥、terminate 实例、Redis FLUSHALL）→ 先问用户。

## 关键环境约束
- **离线 cargo**：sandbox 通常连不上 `crates.io`。所有依赖已预取进本机 cargo 缓存，一律用 `--offline`。若某任务需要新依赖，先在有网环境 `cargo add` + `cargo fetch` 预热，再离线用。
- **禁用 f64 表示价格/数量**：用 `pm-core` 的定点 `Price`/`Size`/`LastTradePrice`，保留原始小数拼写（hash 依赖）。
- **hash 语义**：`price_change[].hash` 是 `(market,timestamp)` batch 末态的完整 summary hash（py-clob-client `generate_orderbook_summary_hash`），不是每事件中间态。见 T1.3b。
- **Redis 只做物化视图，永不进热路径**：发布走独立 task + coalesce + try_send。消费者必须按 `docs/redis-materialized-view-schema.md` 的 fail-closed 规则读（先看 sync_state=Synced、验 version/hash、验 freshness）。

## 高价值工作循环（已被反复验证）
**冒烟 → 发现真实协议问题 → 最小修复 → 回归**。本机对实盘跑几分钟 daemon（`PM_MD_SOURCE=crypto-hourly ./target/release/pm-marketdata`，SIGTERM 停），或用 `crates/pm-orderbook/examples/analyze_hash_failures.rs` 回放 `data/recordings/*.jsonl`，能抓到单测永远造不出的生产事实（分页超限、空 last_trade、batch hash 语义、墓碑键都是这么抓到的）。每次修复都用 analyze 工具做**前后数字对比**写进卡。

## 剩余任务队列（按序）
已完成：T1.1d `1ce34ed`、兼容性 follow-up T1.1e `f40d6db`、T1.3c `3a25978`、
T3.1b `b339808`、T1.3d `2992422`、T3.1c `b7c38f3`、T2.1c `e132e2a`、
T2.4d `9e24e09`、T3.5 `870857f`、T1.3f `1ee7a6a`、T3.1d `10de209`、T2.3c `4b0dfbe`、
T3.5a `ecc561f`、T3.2d `eadfd9e`、T1.3g `c6a6dac`、T3.5b `8bad2f8`、T3.5c `95ff283`、
T3.5d `4937a51`、T1.3h `023b2cd`、T3.5e `a3aa43b`、T2.3d `4e1e48e`、T3.5f `b26d8a7`、
T2.3f `2593609`、T2.3g `a0d3bdb`、T1.4c `94170aa`、T3.1e `680469f`、T2.3i `688eabc`、
T2.3j `e6868ca`、T3.5g `db8ab21`、T3.5h `8ac4d73`、T3.4 `58e857a`、T3.1f `ec468d5`、
T3.1g `382ae14`、T3.4a `ae07db9`、T3.1h `cd320b3`、T2.3h `c9b4433`、T3.4b `0585096`、
T3.4c `315575d`、T3.5i `本提交`。首次 `688eabc` VM canary 因 T2.3i same-incarnation admission
liveness 回归被拒绝；T2.3j 修复后的 `e6868ca` 组合 short canary 已接受。T2.3h 随后增加
restart-safe recording epochs、manifest、bounded retention 与 disk guard；全仓 offline
build/test/clippy/fmt、外围脚本门禁与同一录制回放 `39912/34/3822/0` 全绿。

T3.5i 已把 T3.1f/g/h 与 T2.3h 同步到 Proxmox VM 和 AWS Ireland。VM accepted release 为
`/home/zhengmao/releases/polymarket-20260728T220245Z-c9b4433`；旧 soak 经逐文件 hash/字节验证
归档，新 warmup 14 rounds / 336 validations PASS。当前 24/24 Synced、WS stable、NRestarts=0；
正式 START `2026-07-28T22:24:39Z`、RUN `1785277479785-284698`、proof/baseline 已绑定，最早
满 24h 为 `2026-07-29T22:24:39Z`。封存 early gate 12 rounds / 288 validations 的核心 fault
全 0、rolling content-resolved 24/24，但它不替代 24h strict gate。

AWS `i-09ec2838e7c2b69e5`（`t3.small`、`52.209.114.170`）当前 data-plane release 为
`/opt/polymarket/releases/polymarket-20260728T221635Z-c9b4433`。12 markets / 24 assets 全
Synced、全 catalog comparison 24/24 pass；T3.4c 对 validator run 的 sealed collector cutoff 内
全部 54 rounds / 1,296 validations audit PASS，核心 fault 全 0、rolling resolved 24/24、最大
连续 Dirty=1；cutoff 后继续追加的 records 不属于该封存快照。
两地 retention 均 active=1、incomplete=0、planned/deleted/failure=0，legacy evidence 只保护不
删除。AWS T3.4a/b maintenance policy/status timer 已安装；当前保留明确 kernel reboot debt，本次
没有执行 APT/reboot。方向性延迟预览仍只作参考，正式两地结论需 raw event paired join。

1. **T3.2c 跑满当前 24h soak** — 封存 early gate 12 rounds / 288 validations 已为 DRIFT、
   CONTENT_MISMATCH、source error、non-resync drift 全 0；继续运行到最早完成时间后，执行
   86,400 秒 duration、cadence、raw/summary、process/journal、WS、recorder/Redis、continuity 与
   latest catalog 100% content-resolved strict coverage 终验。滚动 `REVIEW` 不能提前当作 PASS。

已另卡、暂缓且不阻塞 M1：

- **T1.4b / bug #4 causal apply journal** — 原表述“向 JSONL v1 加 journal”违反封闭 v1
  契约；需 v2 或 versioned companion、锁内 causal capture 和并发 barrier 证明，已按低优先
  裁决 defer。卡：`docs/tasks/T1.4b-live-apply-resync-journal.md`。
- **T1.3e resync attempt ownership**（hardening，当前 singleton 下不可达）—
   generation/owner token 防未来多 caller ABA。它是 T1.3d 审查中新发现的超范围项，不自动
   插入原授权队列；需用户另行决定。卡：`docs/tasks/T1.3e-resync-attempt-ownership.md`。
- **T2.3e fresh-session arbitration token** — invalid first full snapshot 当前会在验证前消费新
  generation 的一次性仲裁 privilege；需要 commit-after-verify hardening，已另卡且不阻断当前
  bounded reconnect 修复。卡：`docs/tasks/T2.3e-fresh-session-arbitration-token.md`。
- **T2.2b daily-temperature capacity** — 3,366 assets 现场不稳定，保持停止，另做容量阶梯
  与连接分片设计。卡：`docs/tasks/T2.2b-daily-temperature-capacity.md`。
## 部署到 VM（soak 用）
本机 macOS ARM 与 VM x86_64 异构，不能直接 rsync 二进制，也不能使用只覆盖单组件的
`infra/deploy.sh` 代替完整 release 切换。最小安全流程：
```
rsync -az --delete --exclude target --exclude reference --exclude .git --exclude data \
  <repo>/ zhengmao@192.168.50.110:~/polymarket/
ssh zhengmao@192.168.50.110 \
  'cd ~/polymarket && ~/.cargo/bin/cargo build --release --offline \
   -p pm-marketdata -p pm-validator -p pm-dashboard'
```
`pm-marketdata` package 同时产出 `pm-marketdata` 与 `pm-recording-retention`；构建后须把
marketdata、validator、dashboard、retention 四个二进制，对应 unit/env、soak script 与 SHA256
放进同一 release/rollback 目录。切换顺序：

1. 停 verdict/health 与 retention timers，并确认可能已经启动的
   `pm-recording-retention@crypto-hourly.service` 已自然退出、`ActiveState=inactive` 且
   `Result=success`；不得在 oneshot 运行中归档或替换 artifact。再停 validator、crypto marketdata；
   只有 dashboard code/env/schema 变化时才停 dashboard。Redis 不停、不清，daily-temperature 不启动。
2. 将当前 soak 的整个 evidence set（validation/health、START/RUN/verdict、marketdata proof、metrics
   baseline、earliest completion、continuity breach 若存在及全部相关 sidecars）以 manifest 校验后
   归入 immutable archive，确保新工作目录不残留旧窗口绑定。release/rollback 归档四个二进制；live
   只安装实际变更且已停止的组件。dashboard 未变化时不得覆盖其 live binary/env，并须保持原
   PID/InvocationID/hash。每个 changed component 安装后先核对 release/live SHA；retention 必须
   单独核对 release/live SHA。安装 `pm-recording-retention@.service/.timer` 以及
   `pm-marketdata@crypto-hourly.service.d/recording-epoch-rollover.conf`，经 daemon-reload 后核对
   `RuntimeMaxSec=30h`、`Restart=always`、`TimeoutStopSec=10m`。retention env 初始必须为
   `PM_RETENTION_MODE=--dry-run`，禁止在未检查 status 前直接 apply。
3. 只启动 crypto marketdata，等 discovery/WS healthy + stable、动态 catalog 全 assets Synced；
   T1.3h 起还必须确认 catalog/top/snapshot 全部为 schema v2。仅当 dashboard 此前因变更而停止时
   才启动新 dashboard，再完成全 catalog API/浏览器验收。对所有实际启动的长期进程核对
   release/live/proc SHA、PID、InvocationID、NRestarts；dashboard 未变化时只做兼容性复核，并
   证明原 live/proc hash 与 PID/InvocationID/NRestarts 均未变。v1 consumer 会忽略 derived proof
   deadline，因此禁止 v1/v2 混跑。
4. 对 live evidence root 运行一次 retention dry-run，检查 active/incomplete/legacy、watermark、
   planned delete、failure 与 `recording_storage_complete`，并以 oneshot `Result=success` 和 canonical
   status 证明实际执行；只有操作员明确批准后才切换 `--apply`，
   连续两次 apply 都成功且在同一 stable eligibility cutoff 下幂等收敛、没有误删 legacy/active/
   incomplete epoch，方可显式 enable/start hourly timer。首次合法删除后第二次应收敛为无新增删除，
   不要求两次计数机械相等。
5. validator 先跑不带 START/RUN sidecar 的 warmup；归档 warmup 后从空输出原子写 START，启动
   validator；warmup 与正式启动都须核对 release/live/proc SHA、PID、InvocationID、NRestarts，
   再以首条 JSON 的 run_id 绑定正式 MainPID 并恢复 timers。
6. 正式 soak 须绑定 marketdata InvocationID/MainPID/live binary SHA；任何 invocation 变化都使窗口
   失效。T3.2d 已实现，正式起跑时必须新建 `~/soak/SOAK-MARKETDATA-PROOF.json`，滚动 verdict/
   health 校验 process/release/journal continuity；T3.5g short canary 刻意没有该 proof，T3.5h
   窗口已在 T2.3h 发布时归档，当前 T3.5i 正式窗口已重新生成并绑定。具体契约见
   `docs/tasks/T3.2d-marketdata-continuity-proof.md`。

data-plane service units 刻意不设 `WantedBy`（旧 executor 停机后自启的教训）；其开机自启需操作员
显式 `systemctl add-wants`。retention service 是无 `WantedBy` 的 oneshot，匹配的 timer 有
`WantedBy=timers.target`，但也必须在上述 dry-run/apply 门禁后由操作员显式 enable。

仅 dashboard 代码/env 变化且 API/schema 不变时，可采用 T3.5c 的窄发布流程：从精确 commit 在
VM fresh source/target 只构建 `-p pm-dashboard`，建立独立 release 与 rollback，原子替换后只重启
`pm-dashboard`。切换前后仍须固定并核对 marketdata/validator PID、InvocationID、NRestarts、
binary hash、continuity proof/breach 和 timers；不得修改 T1.3g release 或 soak sidecars。现场证据见
`docs/tasks/T3.5c-dashboard-priority-refresh-deploy.md`。

## 验收总标准（M1 完成的定义）
见 `docs/PROJECT-STATUS.md` §4。核心：24h soak raw/cumulative DRIFT=0、latest catalog round
100% raw-reconciled content-resolved（`EXACT` 或已证明的 `REFERENCE_STALE`）；全部测试通过；
根因回归覆盖；两地 mirror 部署跑通。
