# `infra/aws/test_retirement_witness.py`

源码：[infra/aws/test_retirement_witness.py](../../../../infra/aws/test_retirement_witness.py) · 基线 `c676e9e`。

## 职责与关联

用Rust序列化fixture验证AWS与soak两个standalone退役验证器的相同语义。

## 主要类型与约束

RetirementWitnessTests 为unittest类；ROOT 指仓库根；START/END哨兵限定抽取代码范围。load_validator 会exec受版本管理源码片段，不可用于不可信外部文件。

## 函数逐项说明

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
| --- | --- | --- | --- |
| `load_validator` <!-- source-fn: load_validator@13 --> | 13 | 源码Path → 代码字符串与函数对象 | 读取并按START/END截出V1验证段，在独立namespace执行，返回valid_catalog_retirement；缺哨兵/语法错误会抛出，不静默跳过。 |
| `RetirementWitnessTests.setUp` <!-- source-fn: setUp@22 --> | 22 | self → record和validate属性 | 每个测试加载合法Rust fixture，分别抽取AWS与soak实现并assertEqual，要求安全规则保持完全一致。 |
| `RetirementWitnessTests.test_verified_retirement_keeps_expected_and_not_comparable` <!-- source-fn: test_verified_retirement_keeps_expected_and_not_comparable@28 --> | 28 | self → 断言 | 正确expected资产集合通过，缺资产集合失败，并确认content仍NOT_COMPARABLE，退役不升级为EXACT。 |
| `RetirementWitnessTests.test_legacy_unavailable_is_unchanged` <!-- source-fn: test_legacy_unavailable_is_unchanged@33 --> | 33 | self → 断言 | 移除见证改为传统UNAVAILABLE和missing原因，退役helper应不干预且不改verdict；不表示整体部署审计允许UNAVAILABLE。 |
| `RetirementWitnessTests.test_wire_integer_ranges_match_rust` <!-- source-fn: test_wire_integer_ranges_match_rust@39 --> | 39 | self → 断言 | 读取非法整数fixture，按JSON pointer逐一深拷贝并替换字段，所有用例都须拒绝，检查bool/越界等wire契约。 |
| `RetirementWitnessTests.test_unproven_or_forged_retirement_claims_fail` <!-- source-fn: test_unproven_or_forged_retirement_claims_fail@52 --> | 52 | self → 断言 | 逐个修改见证schema、TTL/token/live key、身份/gate、catalog/时间、新鲜度、verdict/reason/error，要求拒绝每种伪造；深拷贝避免用例串扰。 |

### 顶层流程与边界

setUp先比较两份代码字节一致，然后逐个校验合法/不合法退役、整数wire范围和伪造字段；仅本地读取fixture，无真实网络或云操作。

## 阅读与验证提示

只列 `python3 -m unittest infra/aws/test_retirement_witness.py`；关注 crates/pm-validator/tests/fixtures 两份catalog-retirement JSON及soak-verdict的哨兵段，本次未运行。

本页仅描述仓库基线，不证明当前部署、挂载或单元启用状态；未执行部署、维护、云 CLI 或网络请求。
