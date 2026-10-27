# `infra/aws/test_audit_validator_rounds.py`

源码：[infra/aws/test_audit_validator_rounds.py](../../../../infra/aws/test_audit_validator_rounds.py) · 基线 `c676e9e`。

## 职责与关联

通过子进程调用真实离线审计入口的unittest回归；不是AWS集成测试。

## 主要类型与约束

ValidatorAuditTest 继承unittest.TestCase；fixture生成交错validation/summary JSONL；SCRIPT定位同目录审计器。临时文件隔离输入，捕获退出码/stdout/stderr；优化模式覆盖不可使用assert代替门禁的约束。

## 函数逐项说明

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
| --- | --- | --- | --- |
| `fixture` <!-- source-fn: fixture@18 --> | 18 | run/轮数/dirty漂移注入 → JSONL字符串 | 生成每轮单资产validation和summary，允许按轮注入dirty、DRIFT或non-resync计数，供测试最小可控输入；不写磁盘。 |
| `ValidatorAuditTest.run_audit` <!-- source-fn: run_audit@72 --> | 72 | JSONL、run_id、optimized → CompletedProcess | 类helper在临时目录写输入，选sys.executable执行审计脚本，必要时设PYTHONOPTIMIZE=1；捕获输出且不因非零check抛异常，退出临时目录清理文件。 |
| `ValidatorAuditTest.assert_fails` <!-- source-fn: assert_fails@99 --> | 99 | 子进程结果 → 断言/失败 | 同时要求非零退出码与stderr中的部署门禁错误前缀，避免把无关成功输出当拒绝。 |
| `ValidatorAuditTest.retirement_fixture` <!-- source-fn: retirement_fixture@103 --> | 103 | 可选dirty轮 → 记录列表 | 类helper加载Rust退役fixture并调整asset/catalog以更新最后validation，生成可通过结构核验的退役末轮；读取仓库fixture不改源码。 |
| `ValidatorAuditTest.test_verified_retirement_is_accounted_but_does_not_recover_dirty` <!-- source-fn: test_verified_retirement_is_accounted_but_does_not_recover_dirty@112 --> | 112 | self → 测试断言 | 验证见证退役计入RACE_INCONCLUSIVE且正常历史可通过，再在第9轮dirty后退役，要求门禁失败，不能伪装恢复。 |
| `ValidatorAuditTest.test_retirement_reason_without_witness_is_rejected_by_entrypoint` <!-- source-fn: test_retirement_reason_without_witness_is_rejected_by_entrypoint@120 --> | 120 | self → 测试断言 | 删除退役记录的catalog_retirement但保留reason，要求真实CLI入口拒绝，覆盖不仅helper级别的校验。 |
| `ValidatorAuditTest.test_good_fixture_passes` <!-- source-fn: test_good_fixture_passes@125 --> | 125 | self → 测试断言 | 标准十轮输入要求退出0、result PASS且rounds_audited=10，校验成功输出契约。 |
| `ValidatorAuditTest.test_explicit_run_ignores_other_appended_run` <!-- source-fn: test_explicit_run_ignores_other_appended_run@132 --> | 132 | self → 测试断言 | 旧run含漂移，新run正常；显式选新末段run应通过并返回其ID，不混入旧故障。 |
| `ValidatorAuditTest.test_selected_bad_run_cannot_fall_back_to_old_pass` <!-- source-fn: test_selected_bad_run_cannot_fall_back_to_old_pass@138 --> | 138 | self → 测试断言 | 在旧PASS后追加第11轮漂移的新run，选新run必须失败，防止回退寻找历史成功。 |
| `ValidatorAuditTest.test_selected_run_must_be_the_terminal_append_segment` <!-- source-fn: test_selected_run_must_be_the_terminal_append_segment@144 --> | 144 | self → 测试断言 | 所选run之后再追加另一run，要求拒绝旧段，即使本身十轮正常也不能封为当前证据。 |
| `ValidatorAuditTest.test_unknown_and_short_runs_fail` <!-- source-fn: test_unknown_and_short_runs_fail@148 --> | 148 | self → 测试断言 | 分别测试缺失run、九轮短run与未知record_type；都需门禁错误，且未知类型诊断明确。 |
| `ValidatorAuditTest.test_round_gap_sequence_gap_and_incomplete_tail_fail` <!-- source-fn: test_round_gap_sequence_gap_and_incomplete_tail_fail@158 --> | 158 | self → 测试断言 | 删中间轮、篡改sequence、移除末轮summary分别失败，防止表面总数足够但记录不完整。 |
| `ValidatorAuditTest.test_one_or_two_dirty_rounds_must_recover` <!-- source-fn: test_one_or_two_dirty_rounds_must_recover@183 --> | 183 | self → 测试断言 | 允许一次、连续两次或分散dirty后EXACT恢复；连续三次与末轮dirty无恢复必须拒绝。 |
| `ValidatorAuditTest.test_late_faults_and_non_resync_drift_fail_under_optimize` <!-- source-fn: test_late_faults_and_non_resync_drift_fail_under_optimize@192 --> | 192 | self → 测试断言 | 优化模式下注入第11轮故障、non-resync drift、UNAVAILABLE/MISMATCH/source_errors及未知verdict/content；每一种都应非零，防止优化跳过门禁。 |

### 顶层流程与边界

覆盖run选择/末段、至少10轮、round与sequence连续、完整摘要、短dirty恢复与尾部故障、退役不能恢复dirty、缺见证拒绝及未知字段枚举。无需主机服务或云凭证。

## 阅读与验证提示

只列 `python3 -m unittest infra/aws/test_audit_validator_rounds.py`；还依赖 Rust tests/fixtures 中的退役序列化样例，本次未运行。

本页仅描述仓库基线，不证明当前部署、挂载或单元启用状态；未执行部署、维护、云 CLI 或网络请求。
