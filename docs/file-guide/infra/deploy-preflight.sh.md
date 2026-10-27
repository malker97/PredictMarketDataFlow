# `infra/deploy-preflight.sh`

源码：[infra/deploy-preflight.sh](../../../infra/deploy-preflight.sh) · 基线 `c676e9e`。

## 职责与关联

由两个安装入口 source 的公共 shell helper；调用方提供 repo_root、ssh_host、dry_run。

## 主要类型与约束

支持 Linux x86_64/aarch64 且远端同架构；显式 --target 和 --target-dir 覆盖环境交叉构建默认。binary 为调用方共享变量；脚本本身不调用入口。

## 函数逐项说明

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
| --- | --- | --- | --- |
| `print_command` <!-- source-fn: print_command@4 --> | 4 | 命令与参数 → 文本 | 用 printf %q 对每个参数作 shell 可读转义，输出带+的计划，不执行命令。 |
| `run` <!-- source-fn: run@10 --> | 10 | 命令参数 → 命令状态或打印状态 | dry_run=1 时仅调用 print_command；否则原样执行并传播状态，由入口的严格模式阻止后续安装。 |
| `run_in_repo` <!-- source-fn: run_in_repo@18 --> | 18 | 命令参数 → 状态/计划 | dry-run 输出带正确转义的 cd 与命令；真实执行放在 repo_root 子 shell 中，避免更改调用者工作目录。 |
| `verify_native_elf` <!-- source-fn: verify_native_elf@28 --> | 28 | 产物路径、架构 → 0/1 | 拒绝不存在、不可执行或符号链接文件；读取前20字节检查 ELF64、小端、版本、ET_EXEC/ET_DYN 与 x86_64/aarch64 machine。不满足输出错误并返回1，不是完整 ELF 或运行时依赖验证。 |
| `prepare_native_binary` <!-- source-fn: prepare_native_binary@48 --> | 48 | 包名 → 全局 binary 路径/失败 | 检查本机 Linux 和支持架构；真实模式校验 rustc host 与 SSH 返回的 Linux同架构，离线原生构建后验 ELF。dry-run 只打印并用目标占位符，不构建、不上传、不访问远端。 |

### 顶层流程与边界

生产路径先 uname、rustc host 和 SSH uname 比对，再 cargo build --release --offline，最后验 ELF，失败不得上传旧产物。dry-run 不调用 rustc（避免 rustup下载），仅打印构建和检查命令，不能宣称已验目标。

## 阅读与验证提示

对照 deploy.sh/deploy-dashboard.sh 的 run 调用；test_deploy.sh 模拟平台、工具与损坏产物。

本页仅描述仓库基线，不证明当前部署、挂载或单元启用状态；未执行部署、维护、云 CLI 或网络请求。
