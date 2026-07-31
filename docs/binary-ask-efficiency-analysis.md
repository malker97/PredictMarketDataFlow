# Binary Yes/No best-ask 市场效率分析

> T4.1，2026-07-31。范围仅为现有 BTC/ETH crypto-hourly 二元市场录制；这是
> market-efficiency / paper-trade 指标，不是下单、成交、收益或任何地区交易资格声明。

## 问题与判定

对同一上游 `price_change` event，只有同时满足以下条件才形成一个 observation：

1. `market`（condition）相同；
2. event 内恰有两个不同 outcome asset；
3. 两边都携带 `best_ask`；
4. 使用 `pm-core::Price` 的六位定点整数判断
   `ask_a.as_scaled() + ask_b.as_scaled() < Price::SCALE`。

因此没有异步拼接两个单边 BBA，也没有 `f64` 舍入。`sum == 1.000000` 不算机会，并作为
已打开 episode 的第一个闭合 observation。`price_change.size` 是该条变化的订单数量，不是经过
深度回放证明的 top size；本分析的 size/capacity 字段一律为 `null`。

同一 host/condition 内，episode 从第一个 `< 1` observation 开始，在第一个后续 `>= 1`
observation 结束。只有此前已观察到正常双边状态、且 episode 两端均未遇到边界时才给出精确
`duration_us`。输入组切换、接收时间倒退、超过 5 秒的全局 gap、WS/REST book、单 asset BBA、
不完整 pair 与 EOF 都会 fail closed 地截断；截断项只给 `observed_lower_bound_us`，不伪造完整时长。

## 证据等级

- `atomic_raw_continuity_unproven`：legacy JSONL v1 能证明两边 ask 来自同一上游原子 event，
  但没有 disconnect、resync apply、live disposition 或 recorder-gap causal journal，不能证明
  整个区间始终处于本地 `Synced`。
- `atomic_raw_managed_closed`：T1.4c 后 closed epoch 的 raw 文件由 closed manifest 固定，且
  有 index/journal sidecar。若 raw 中存在 `< 1` candidate，才需要第二阶段读取 sidecar 做 causal
  qualification；若 raw candidate 为 0，则其 strict-causal 子集必然也是 0，无需读取 sidecar。

VM 与 AWS 的 `recv_ts_us` 来自各自主机的接收时钟，只在主机内计算时长；时间倒退会形成边界，
绝不跨主机拼接。
重叠录制用于独立复核，不重复加总为更长的市场覆盖。
若存在跨主机 candidate，只允许对双方各自唯一出现的 start-candidate fingerprint 做自动配对；
`fingerprint_output_occurrence` 是输出子序列序号而不是 raw-stream 序号。重复 fingerprint、缺事件、
censor/barrier 或邻域 multiplicity 不一致时一律标为 ambiguous/unmatched，closure fingerprint 只作佐证。

## 输入覆盖

| Host / 输入组 | Evidence | Raw files | Bytes | 首条 `recv_ts_us`（UTC） | 末条 `recv_ts_us`（UTC） |
|---|---|---:|---:|---|---|
| local smoke | legacy | 1 | 18,724,207 | 2026-07-24 01:36:27.445266Z | 2026-07-24 01:40:25.082783Z |
| VM legacy marketdata | legacy | 39 | 10,266,835,619 | 2026-07-24 01:53:03.652933Z | 2026-07-26 08:58:50.612388Z |
| VM legacy reference | legacy | 47 | 12,356,898,527 | 2026-07-26 08:59:03.031802Z | 2026-07-28 22:13:10.960131Z |
| VM managed epoch 2 | managed closed | 26 | 6,835,700,505 | 2026-07-30 04:15:58.137003Z | 2026-07-31 10:11:41.420232Z |
| AWS legacy reference | legacy | 41 | 10,786,286,263 | 2026-07-26 18:45:51.692269Z | 2026-07-28 22:25:18.707257Z |
| AWS managed epoch 2 | managed closed | 26 | 6,820,005,231 | 2026-07-30 04:29:13.319512Z | 2026-07-31 10:29:12.666889Z |
| AWS managed epoch 3 | managed closed | 1 | 24,448,649 | 2026-07-31 10:33:16.722718Z | 2026-07-31 10:43:04.808540Z |

VM 纳入 112 个 raw、29,459,434,651 bytes；组间 gap 为 12.419414 秒与
108,167.176872 秒。AWS 纳入 68 个 raw、17,630,740,143 bytes；组间 gap 为
108,234.612255 秒与 244.055829 秒。每个 gap 都是 episode barrier。

VM/AWS epoch 1 已有 deleted manifest 且目录不存在；VM epoch 3 与 AWS epoch 4 只有 started
manifest、仍由 live writer 写入。上述 deleted/active epoch 全部排除，分析期间也不跟随新文件。
每个纳入 raw 文件从同一预打开 FD 单遍读取并同时计算 SHA-256；结束前核对 inode/device、长度
与 mtime。closed epoch 另核 manifest 路径、类型、segment 连续性、sidecar 结构/bytes，以及 raw
segment SHA-256；没有声称重读 sidecar 内容哈希。

## 结果

| Host | Physical lines | Atomic pair observations | Managed atomic | `< 1` observations | Episodes | 全局最小 ask sum | Duration |
|---|---:|---:|---:|---:|---:|---:|---|
| local smoke | 25,000 | 21,943 | 0 | **0** | **0** | 1.010000 | N/A |
| VM Proxmox | 41,694,245 | 38,480,754 | 8,954,143 | **0** | **0** | **1.001000** | N/A |
| AWS Ireland | 25,082,842 | 23,069,802 | 9,016,281 | **0** | **0** | **1.001000** | N/A |

结论：在当前保留的 BTC/ETH hourly 录制中，没有发现同一原子 `price_change` event 内
`ask_a + ask_b < 1` 的 observation。因为 candidate 和 episode 都是空集合，所以“每次持续多久”
的答案是 **N/A / 没有可报告 episode**；不能把 `duration.total = 0` 解释成“机会持续 0 微秒”。

VM 的 352 个 conditions 中，260 个各自最接近 parity 的 sum 为 1.001，91 个为 1.01，1 个为
1.02。AWS 的 193 个 conditions 中，140 个最小值为 1.001，53 个为 1.01。也就是说，样本中
最接近理论套利阈值的原子报价，买齐两边的名义毛成本仍比 1 多 0.001/paired share；这还没有计入
手续费、滑点或执行风险。

VM 三个 retained groups 的组内时间跨度合计 146.2606 小时；AWS 三组为 81.8207 小时。AWS
与 VM 有重叠但接收时钟独立，两地 candidate 都为 0，所以没有 cross-host episode 需要配对，
也没有把两地 observations 相加成“唯一市场事件数”。两地 managed raw candidate 都为 0，故
各自 strict-causal candidate 子集也为 0；这是空候选集合推论，不表示 retained gap 或未录到的
所有中间 book 状态都被覆盖。

## 解释边界

- 指标只能回答“录制中是否原子观察到两边 best ask 之和严格小于 1”以及可见 episode 的时长；
  它不证明两个订单能同时成交，也没有扣除手续费、滑点、排队位置、最小数量或下单延迟。
- 未经可信 depth replay，不能从 `price_change.size` 推导可成交容量。
- legacy candidate 即使存在，也只能称 atomic raw candidate；没有 causal journal 就不能升级为
  连续 `Synced` mirror 证据。
- 本任务没有调用交易接口、没有下单，也没有改变 VM/AWS 的 marketdata、validator、Redis 或
  dashboard 服务。

## 可复现产物

- Analyzer：`crates/pm-orderbook/examples/analyze_binary_ask_efficiency.rs`
- 本地 smoke 输入 SHA-256：
  `3a0bad99e86ff546226f644b60428fff8c7c36cbd57de4f5c13fe9aa7db41f23`
- Linux analyzer SHA-256：
  `9d973a1cd5cad0b361cda128434298e7ee83a9cfda86e95d69e56150f56874c4`
- 每个 host 产出：`observations.jsonl`、`episodes.jsonl`、`summary.json`、`REPORT.md`、
  `input-manifest.json`。
- VM summary / input manifest SHA-256：
  `69e4589a19e707a6445d7bdb5b2741386b953214726b5b7922f4452371c81fbd` /
  `eb495c9df8b1faa250653fa8990682c5989af4d48cb32a7b3e53ff87dbcd7591`。
- AWS summary / input manifest SHA-256：
  `9b84afea792d8bb9893a2f26c8ef47079dee3dae39240c8a81da68ae53a26a3a` /
  `75ad179bfb87755cd33d43f709d1d25e5251295bdc1b9fe2a4d748aa1a8a353f`。

原 hash 回放保持：`lines=25000`、`hash_succeeded=39912`、`hash_failed=34`、
`rejected=3822`、`reconstruction_disagreements=0`。
