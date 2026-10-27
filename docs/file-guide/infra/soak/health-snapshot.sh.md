# `infra/soak/health-snapshot.sh`

源码：[health-snapshot.sh](../../../../infra/soak/health-snapshot.sh)，基线 `c676e9e`。

## 职责与关联

周期 health 取样器，由 profile 对应 health service 调用，向 `health-log.jsonl` 追加 dashboard health 与 continuity 状态；与 verdict 共用 binder 的 baseline/breach。读取探针并有 HTTP、日志追加、锁存 breach 副作用，不是纯读文件工具，也不输出最终 soak 验收结论。

## 主要类型与约束

schema1 continuity 对象包含 expected/current marketdata、proof_valid、marketdata_matches_expected、daily_temperature 的状态/窗口 journal 条数/可见性、breach_latched/latch_failed 与 continuity_ok。proof 先经 Python 校验重复键和9个精确 int 字段，避免 jq 将浮点改成整数；失败替换为空对象，再由 jq 检查完整字段、时间关系、unit/START/RUN/release/hash。

## 函数逐项说明

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
|---|---:|---|---|
| Shell `latch_breach` <!-- source-fn: latch_breach@34 --> | 34 | reason/details → 状态 | mktemp+jq 构造带 START/RUN 的 schema1 breach，chmod0444 后 ln 无覆盖发布；每个写入失败都清临时文件并返回1，已有 breach 原样保留。 |
| 内嵌 `python3 -c` 的 `unique_object` <!-- source-fn: unique_object@69 --> | 69 | JSON 键值对 → dict | 发现重复键抛 ValueError，不允许最后键覆盖先前证据；调用程序还要求 proof 为字典且所有声明整数精确为 int。 |

## 顶层流程、失败与写入边界

1. `profile.sh` 先确定路径/服务/health URL，测试模式检查所有输入输出都在隔离根；读 START/RUN/proof，Python 预审 proof 原文。
2. 采样 crypto runtime、release hashes、温度服务；从 proof anchor 查询 START 窗口温度 journal，读回 cursor/boot 确认可见性。缺 START/anchor、journal 查询失败或不可见令条数=-1，输出转为 null，绝非零活动。
3. 能确认温度有 journal/服务状态改变或 baseline identity 偏离时调用 latch；latch 写失败记 LATCHFAILED，使 continuity_ok=false。缺失/不合法探针不伪造身份；已 latch 的 breach 不自动清除。
4. 取 dashboard health：测试可直接注入 JSON，否则 curl 有3秒连接/10秒总超时。请求失败变 `dashboard_health_unavailable`，非 JSON object 变 `dashboard_health_invalid_json`；仍生成 continuity 诊断。
5. jq 对 proof 时间、hash、PID、run binding 与当前身份做独立检查，并把 ts/continuity 合并到 health 后**追加**一行。continuity_ok 要求 proof 有效、crypto active、daily inactive/零活动/可见、baseline 一致、无 breach 且 latch 未失败；marketdata_matches_expected 仅表示 marketdata 一侧匹配，不等于全局 continuity_ok。

脚本只 `set -u`，大部分探针失败被转成诊断；成功追加坏状态记录也可能退出0，不能以退出码判断健康。profile错误2、路径守卫1，最终 jq/重定向失败非零；早期非最终命令失败不具有统一 `set -e` 中断语义。写 health JSONL、临时 breach 及0444 breach，不删历史，也不重启服务。

## 阅读与验证提示

关联：[binder](bind-marketdata-continuity.sh.md)、[verdict](soak-verdict.sh.md)、[profile](profile.sh.md)、[continuity tests](tests/continuity.sh.md)。可列 `bash -n infra/soak/health-snapshot.sh` 做静态语法检查。本次未执行脚本、HTTP 或 systemd 探针；这里没有对当前在线状态作判断。
