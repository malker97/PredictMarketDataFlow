# `infra/aws/test_maintenance_policy.sh`

源码：[infra/aws/test_maintenance_policy.sh](../../../../infra/aws/test_maintenance_policy.sh) · 基线 `c676e9e`。

## 职责与关联

包管理防重启策略、状态文件和受控维护顺序的本地回归；source并覆盖生产helper避免真实systemctl停启。

## 主要类型与约束

临时scratch与EXIT清理；保护服务×动作矩阵要求policy退出101，不相关服务/status允许。检查APT配置不关闭更新；Perl读取needrestart正则配置。mock执行检查aws/vm的封证据和停启/健康次序。

## 函数逐项说明

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
| --- | --- | --- | --- |
| `fail` <!-- source-fn: fail@14 --> | 14 | 消息 → 退出1 | 输出FAIL到stderr并终止测试，不对主机采取恢复动作。 |
| `assert_policy_denies` <!-- source-fn: assert_policy_denies@19 --> | 19 | 动作、服务 → 断言 | 临时关闭errexit捕获policy退出码，恢复严格模式后要求101；否则调用fail。 |
| `denied` <!-- source-fn: denied@65 --> | 65 | Perl unit字符串 → 1或0 | heredoc中的Perl helper遍历override_rc正则，存在匹配且值0就认定禁止自动重启；用于保护服务和非保护ssh反例。 |
| `run_execution` <!-- source-fn: run_execution@119 --> | 119 | profile、日志路径 → 隔离模拟结果 | 子shell source维护脚本并替换所有IO/root/锁helper，执行真实编排函数，将collect/stop/start/health/status记录到临时日志而非操作服务。 |
| `systemctl_cmd（测试mock，第129行作用域）` <!-- source-fn: systemctl_cmd@129 --> | 129 | 动作参数 → 日志/状态 | run_execution内mock：is-active/show成功，start/stop记录动作，任何未知动作fail；不会调用真实systemctl。 |
| `findmnt_cmd（测试mock，第145行作用域）` <!-- source-fn: findmnt_cmd@145 --> | 145 | 任意参数 → 0 | run_execution内挂载mock总成功，仅测试编排次序而非挂载有效性。 |
| `collector_cmd（测试mock，第146行作用域）` <!-- source-fn: collector_cmd@146 --> | 146 | 证据名 → 日志 | run_execution内记录当前PROFILE与证据名，不调用生产collector或联网。 |
| `status_cmd（测试mock，第147行作用域）` <!-- source-fn: status_cmd@147 --> | 147 | 无 → 日志 | run_execution内记录status事件，避免改写真实/run状态。 |
| `health_is_ready（测试mock，第148行作用域）` <!-- source-fn: health_is_ready@148 --> | 148 | 无 → 0和日志 | run_execution内记录health且直接成功，用于断言validator在健康门之后才启动，不覆盖健康失败场景。 |
| `require_root（测试mock，第149行作用域）` <!-- source-fn: require_root@149 --> | 149 | 无 → 0 | run_execution内绕过EUID要求，使普通用户可测试编排，不改变真实身份。 |
| `acquire_lock（测试mock，第150行作用域）` <!-- source-fn: acquire_lock@150 --> | 150 | 无 → 0 | run_execution内跳过真实/run锁，避免测试占用生产维护锁。 |
| `show_reboot_status（测试mock，第151行作用域）` <!-- source-fn: show_reboot_status@151 --> | 151 | 无 → 日志 | run_execution内记录reboot-status事件，不读取真实系统标记。 |
| `systemctl_cmd（测试mock，第190行作用域）` <!-- source-fn: systemctl_cmd@190 --> | 190 | 参数 → 日志及0 | AWS默认dry-run子shell记录全部调用，以便断言没有start/stop/restart/reboot/poweroff。 |
| `findmnt_cmd（测试mock，第194行作用域）` <!-- source-fn: findmnt_cmd@194 --> | 194 | 任意参数 → 0 | AWS dry-run子shell跳过真实挂载读取，仅关注plan文本与动作边界。 |
| `systemctl_cmd（测试mock，第209行作用域）` <!-- source-fn: systemctl_cmd@209 --> | 209 | 任意参数 → 0 | VM dry-run子shell忽略runtime查询，隔离真实服务后检查VM专属计划文本。 |
| `findmnt_cmd（测试mock，第210行作用域）` <!-- source-fn: findmnt_cmd@210 --> | 210 | 任意参数 → 0 | VM dry-run子shell的挂载stub，确保文本测试不依赖本机/data布局。 |

### 顶层流程与边界

验证状态目录preserve，reboot marker不被消费、包列表空白规整；无参dry-run不发变更动作、VM CLI映射准确、无效/重复profile返回2、collector强制profile，执行日志不含包管理/重启。嵌套/重复mock同名函数均是独立声明。

## 阅读与验证提示

只列 `bash infra/aws/test_maintenance_policy.sh`；依赖bash/perl/jq等，未运行。生产挂载检查与mock成功并不证明真实独立挂载存在。

本页仅描述仓库基线，不证明当前部署、挂载或单元启用状态；未执行部署、维护、云 CLI 或网络请求。
