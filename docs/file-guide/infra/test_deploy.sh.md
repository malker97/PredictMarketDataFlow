# `infra/test_deploy.sh`

源码：[infra/test_deploy.sh](../../../infra/test_deploy.sh) · 基线 `c676e9e`。

## 职责与关联

隔离临时目录的部署回归脚本，测试两个入口的 fail-closed 预检与安装次序，不是生产部署。

## 主要类型与约束

复制被测脚本和模板到含空格的 fixture；PATH 假工具记录命令并将远端绝对路径映射到临时根。fake cargo 合成 ELF/Mach-O/损坏头；fake SSH 执行仅临时映射后的安装。EXIT 清理 scratch。

## 函数逐项说明

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
| --- | --- | --- | --- |
| `fail` <!-- source-fn: fail@100 --> | 100 | 错误消息 → 退出1 | 向stderr打印FAIL并中止，供全部断言统一报告失败。 |
| `reset_fixture` <!-- source-fn: reset_fixture@101 --> | 101 | 无 → 重置测试环境 | 恢复Linux/x86_64和有效ELF等环境变量，清空日志、删除临时远端和target，重建安装父目录；只作用于scratch。 |
| `expect_failure` <!-- source-fn: expect_failure@111 --> | 111 | 额外CLI参数 → 断言结果 | 运行当前 entrypoint 并捕获输出；若意外成功或失败仍打印部署成功信息则 fail，隔离测试stdout/stderr。 |
| `assert_no_upload` <!-- source-fn: assert_no_upload@119 --> | 119 | 隐式命令日志 → 成功/退出1 | 拒绝日志出现rsync、staging SSH、sudo/install/systemd等写入动作，确保预检拒绝发生在上传前。 |
| `assert_local_only` <!-- source-fn: assert_local_only@124 --> | 124 | 隐式命令日志 → 成功/退出1 | 要求日志除uname外没有工具调用，证明本地拒绝和dry-run没有rustc/cargo/SSH副作用。 |

### 顶层流程与边界

覆盖 Darwin/不支持架构、Rust host/SSH/远端平台/构建/ELF失败，无上传保证，Linux dry-run 仅uname，双架构成功安装、显式 target、安装不启动、先证据组目录再二进制、旧产物不兜底、sysusers/tmpfiles失败阻断、显式restart最后执行。测试不会证明真实 SSH 兼容性或应用可运行。

## 阅读与验证提示

只列 `bash infra/test_deploy.sh`；本次仅静态阅读，未执行测试或其中的假部署。

本页仅描述仓库基线，不证明当前部署、挂载或单元启用状态；未执行部署、维护、云 CLI 或网络请求。
