# `infra/soak/tests/profiles.py`

源码：[profiles.py](../../../../../infra/soak/tests/profiles.py)，基线 `c676e9e`。

## 职责与关联

unittest 测原生三个 soak 入口在副作用前选择 profile/拒绝 override，以及 units/安装器的静态安全约束。通过临时 PATH stub 捕捉意外 systemctl/curl/jq/mktemp/mkdir/install 调用；不是线上 profile 部署测试。

## 主要类型与约束

`SCRIPTS` 为 binder、health、verdict；`ROOTS` 含 VM/AWS 真实与 alias production roots，文档不复制用户/IP。`Profiles` 继承 unittest.TestCase。每个测试独立临时根、清理 SOAK_ 环境；stub 写 unexpected-command 后退出77，使守卫执行顺序可被观察。

## 函数逐项说明

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
|---|---:|---|---|
| `Profiles.setUp` <!-- source-fn: setUp@17 --> | 17 | self → None | 建临时目录并注册 cleanup，剔除继承的 SOAK_ 环境、建立六种命令 stub，前置 PATH；不改系统命令。 |
| `Profiles.run_script` <!-- source-fn: run_script@31 --> | 31 | script/args/env → CompletedProcess | 用 bash 运行真实入口，合并隔离环境与测试覆盖，捕获 stdout/stderr/返回码，调用者做断言。 |
| `Profiles.test_exact_profile_mapping_and_vm_default` <!-- source-fn: test_exact_profile_mapping_and_vm_default@35 --> | 35 | self → None | 对三个入口执行 --print-profile，要求默认=VM、AWS 四字段精确映射且全0；确认无 stub 调用，映射打印不能触发服务或写入。 |
| `Profiles.test_unknown_profile_and_overrides_rejected_before_side_effects` <!-- source-fn: test_unknown_profile_and_overrides_rejected_before_side_effects@50 --> | 50 | self → None | 枚举两模式下空/未知/路径/错误大小写 profile、生产 override、额外 CLI 和非法 mode，检查错误信息/非零；另测 installer 未知 profile，全部不得调用 stub。 |
| `Profiles.test_testmode_rejects_both_production_roots_aliases_and_input_escape` <!-- source-fn: test_testmode_rejects_both_production_roots_aliases_and_input_escape@68 --> | 68 | self → None | 对两 profile/三个入口测试 production 根重叠、START/RUN 越界及 proof 经 symlink 逃逸，均非零且副作用 stub 未被调用；临时链接随后删除。 |
| `Profiles.test_native_units_keep_binding_and_resource_boundaries` <!-- source-fn: test_native_units_keep_binding_and_resource_boundaries@88 --> | 88 | self → None | 静态读 AWS services/timers，要求 profile、审计组、strict sandbox、挂载断言、canonical writable root/ExecStart 和 timer 绑定；额外断言 verdict 内存1280M、OOM stop、10min超时，禁止 private alias。 |
| `Profiles.test_install_requires_stopped_units_and_their_triggers` <!-- source-fn: test_install_requires_stopped_units_and_their_triggers@103 --> | 103 | self → None | 先检查 require_stopped 调用位于首个 install 之前，再提取函数单独在受控 systemctl 输出下执行；loaded/not-found+inactive+PID0可接受，空/error/active/切换中/非零或缺PID拒绝。不运行完整 installer。 |

## 顶层执行流程与验证提示

直接执行调用 unittest.main，断言失败非零；import 仅定义常量/类，不自动运行测试。可用 `python3 infra/soak/tests/profiles.py`，本次仅静态阅读/语法解析，未执行入口或 install。该测试不验证真实 systemd mount namespace、权限、当前主机状态；[continuity.sh](continuity.sh.md) 另测证据与验收。关联：[profile](../profile.sh.md)、[installer](../install.sh.md)。
