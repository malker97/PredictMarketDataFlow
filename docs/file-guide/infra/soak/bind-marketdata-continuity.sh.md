# `infra/soak/bind-marketdata-continuity.sh`

源码：[bind-marketdata-continuity.sh](../../../../infra/soak/bind-marketdata-continuity.sh)，基线 `c676e9e`。

## 职责与关联

给一轮明确 START/RUN 的 soak 建立不可覆盖 marketdata continuity baseline；下游 health/verdict 用它检测重启、换包、boot 变化及禁止的 daily-temperature 活动。读取 systemd、journal、release 文件与二进制 hash，**写 proof/breach**，不是在线只读探针，也不会自行启动24小时窗口。

## 主要类型与约束

`profile.sh` 先做 production 覆盖白名单与测试路径隔离。生产 proof/START/RUN/breach 均在所选 SOAK_RUN_ROOT，测试模式才允许路径及探针覆盖。必填 `SOAK_RELEASE_ID`；proof 或 breach 已存在即拒绝。schema1 proof 绑定：unit/boot/PID/invocation、启动墙钟及单调时钟、NRestarts、live binary SHA256、release manifest/binary SHA256、START/RUN、capture_mode、bound_at 和 journal 覆盖见证。`at_start|backfill` 是模式标签，默认 backfill，不跳过同一组严格检查。

## 函数逐项说明

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
|---|---:|---|---|
| `latch_breach` <!-- source-fn: latch_breach@48 --> | 48 | reason/details → 状态 | 写 schema1 breach，附 detected_at/START/RUN，chmod0444 后硬链接无覆盖发布；已有文件保留首个原因，失败且文件未出现则返回1，临时文件被清理。 |

## 顶层流程与 fail-closed gate

1. 解析 profile、路径、release，确认 proof/breach 尚不存在、START/RUN 非空，取得 START ms；读取 crypto active/daily inactive、boot、runtime 身份与三个 SHA256。
2. 选取 START 之前的 system journal anchor；先冻结 bound_at/audited_through 的同一时刻，再查询 `after-cursor ... --until` 的温度 journal。追加一次不带 until 的查询覆盖绑定期间活动；两次都必须明确成功且零条。
3. 重新采样所有身份/服务/hash；读回 anchor cursor 且 boot 相同才能确认 journal 可见性。anchor 微秒必须**严格早于** START，marketdata 启动不得晚于 START，bound_at 必须等于 audited_through 且不早于 START。
4. 检查 PID/单调时间为正、数值非负、模式合法、invocation/boot 非空、hash 为64位小写十六进制，release binary 必须与 live 相同。前后身份不一致、温度 active 或有 journal 活动时 latch breach 并拒绝；未知/不可见也拒绝，不能 backfill 出伪连续性。
5. jq 生成完整 proof 到 mktemp，chmod0444，用 `ln` 原子无覆盖发布；并发出现 proof 也失败，不覆盖既有 baseline，成功后删除临时文件并打印 proof。

退出：正常发布0；输入/探针/时间/hash/已有绑定等检查失败通常1；profile 用法/覆盖错误2，其他工具错误受 set -eu 影响非零。无 rollback 去解除 breach，不能重复运行来刷新 baseline。脚本本身的日期转换与 override 一致性检查不等同下游 Python 的重复键/精确 JSON 整数校验。

## 阅读与验证提示

关联：[profile](profile.sh.md)、[health](health-snapshot.sh.md)、[verdict](soak-verdict.sh.md)、[continuity tests](tests/continuity.sh.md)。仅语法命令 `bash -n infra/soak/bind-marketdata-continuity.sh`；本次未执行绑定或请求服务。安装与新 START/RUN、绑定、启用 timers 是分开的运维动作；仓库不证明任何在线窗口已成功绑定。
