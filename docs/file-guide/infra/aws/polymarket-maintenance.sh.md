# `infra/aws/polymarket-maintenance.sh`

源码：[infra/aws/polymarket-maintenance.sh](../../../../infra/aws/polymarket-maintenance.sh) · 基线 `c676e9e`。

## 职责与关联

受控服务维护入口，默认只读计划，显式 --execute 才停启进程；不调用APT、shutdown或reboot。

## 主要类型与约束

闭合aws/vm profile绑定validator和health位置；其余服务为Redis、marketdata、dashboard。固定PATH；执行需root与/run/lock非阻塞flock。health最多60次、每次间隔2秒且curl超时5秒；不是精确120秒总超时。

## 函数逐项说明

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
| --- | --- | --- | --- |
| `systemctl_cmd` <!-- source-fn: systemctl_cmd@18 --> | 18 | systemctl参数 → 命令状态 | 原样转发给systemctl，保留stdout/失败，真实start/stop可改变服务；独立封装用于测试覆盖。 |
| `findmnt_cmd` <!-- source-fn: findmnt_cmd@22 --> | 22 | findmnt参数 → 挂载输出/状态 | 转发只读挂载查询，失败传播供前置检查拒绝继续；测试中替换避免依赖主机挂载。 |
| `collector_cmd` <!-- source-fn: collector_cmd@26 --> | 26 | 证据NAME → 收集器状态 | 给固定COLLECTOR强制附加当前--profile，防止维护与证据采用不同环境；真实调用会写证据并访问服务。 |
| `status_cmd` <!-- source-fn: status_cmd@30 --> | 30 | 无 → 状态报告器结果 | 调用STATUS_REPORTER刷新维护状态，传播失败；不会自行重启系统。 |
| `curl_cmd` <!-- source-fn: curl_cmd@34 --> | 34 | curl参数 → 响应/状态 | 直接转发curl，供health检查使用；网络或HTTP失败由调用者门禁处理。 |
| `sleep_cmd` <!-- source-fn: sleep_cmd@38 --> | 38 | 时间参数 → 等待状态 | 转发sleep，用于有界健康重试；测试可覆盖以免等待。 |
| `usage` <!-- source-fn: usage@42 --> | 42 | 无 → stderr帮助文本 | 输出允许profile和dry-run/execute语法，本身不退出或修改主机。 |
| `apply_profile` <!-- source-fn: apply_profile@46 --> | 46 | aws或vm → 全局profile、validator、health URL | 映射两种既定环境，未知profile返回2；VM使用soak validator，具体LAN地址不复制。 |
| `require_root` <!-- source-fn: require_root@66 --> | 66 | 当前EUID → 0/1 | execute只允许root，否则输出错误返回1；不会尝试sudo或提权。 |
| `acquire_lock` <!-- source-fn: acquire_lock@73 --> | 73 | 无 → 文件描述符9锁/失败 | 打开维护lock并非阻塞flock；已有维护操作时返回1，锁随进程/描述符生命周期释放。 |
| `show_reboot_status` <!-- source-fn: show_reboot_status@81 --> | 81 | 系统标记文件 → pending_reboot文本 | 读取reboot-required及包列表，逐包输出；不删除标记，不安排重启。 |
| `show_runtime` <!-- source-fn: show_runtime@92 --> | 92 | 当前服务变量 → 运行/挂载/重启状态 | 查询四服务身份状态，再展示两个证据挂载与重启债务；没有start/stop动作但命令失败可使dry-run退出。 |
| `print_plan` <!-- source-fn: print_plan@105 --> | 105 | PROFILE及服务映射 → 计划文本 | 输出恰当profile的显式execute命令、停启顺序和安全边界，声明不执行包管理或重启；仅stdout无主机修改。 |
| `assert_active` <!-- source-fn: assert_active@137 --> | 137 | 四服务状态 → 0/1 | 逐个systemctl is-active，任一非active立刻返回1，维护前后复用；不尝试修复服务。 |
| `assert_mounts` <!-- source-fn: assert_mounts@147 --> | 147 | 两个路径 → findmnt状态 | 查询/data与证据路径的所在挂载。注意findmnt -T不是AssertPathIsMountPoint，本helper不能独自证明路径是独立挂载点。 |
| `health_is_ready` <!-- source-fn: health_is_ready@152 --> | 152 | 固定health端点 → jq状态 | 要求crypto-hourly非空资产、discovery健康、WS连接订阅稳定，dirty/pending/resyncing为字符串0且synced等于资产数；curl/JSON/不变量失败都拒绝。 |
| `wait_for_health` <!-- source-fn: wait_for_health@168 --> | 168 | 重试常量 → 0/1 | 逐次尝试health，成功立即返回；每次失败sleep，耗尽输出错误返回1。 |
| `emergency_restore` <!-- source-fn: emergency_restore@180 --> | 180 | 服务映射 → 尽力启动 | 按Redis→marketdata→dashboard→validator顺序start，每个失败显式忽略以继续恢复；不等健康，不保证最终可用。 |
| `stop_protected_services` <!-- source-fn: stop_protected_services@188 --> | 188 | 服务映射 → 0/1 | 依次停validator/dashboard/marketdata/Redis；任何stop失败立即调用尽力恢复并返回1，避免继续维护。 |
| `start_protected_services` <!-- source-fn: start_protected_services@198 --> | 198 | 服务映射 → 0/1 | 先启动Redis/marketdata/dashboard并等待健康，再启动validator；任一步失败恢复四服务并返回1。 |
| `execute_maintenance` <!-- source-fn: execute_maintenance@216 --> | 216 | 当前PROFILE → PASS或失败 | 应用profile、root/锁/active/挂载与工具预检，生成时间命名的前置证据；成功才停启，再验active、刷新状态并报重启债务与PASS。具有真实写盘及服务中断副作用，不安装包、不重启OS。 |
| `main` <!-- source-fn: main@245 --> | 245 | CLI参数 → 计划或执行状态 | 拒绝未知参数、重复profile/模式与缺少profile值，返回2；默认aws/dry-run，先解析全部参数再应用映射，source时不会自动调用。 |

### 顶层流程与边界

main解析唯一profile和模式，默认dry-run展示runtime/mount/reboot与计划；execute先验证服务/挂载及工具、封存维护前证据，再停validator→dashboard→marketdata→Redis，启动Redis→marketdata→dashboard→健康门→validator。停启失败尝试恢复，但不是全流程trap或事务回滚；preflight/status失败并不一概触发emergency_restore。VM显式重启会结束原连续soak窗口，不能延续旧24h裁决。

## 阅读与验证提示

对照 test_maintenance_policy.sh 的mock顺序断言与collect-deployment-evidence.sh；默认dry-run仍调用systemctl/findmnt读取真实主机，本次也不运行。

本页仅描述仓库基线，不证明当前部署、挂载或单元启用状态；未执行部署、维护、云 CLI 或网络请求。
