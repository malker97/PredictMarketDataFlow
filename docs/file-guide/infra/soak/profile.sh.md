# `infra/soak/profile.sh`

源码：[profile.sh](../../../../infra/soak/profile.sh)，基线 `c676e9e`。

## 职责与关联

binder、health、verdict 在任何输入读取/锁获取/输出写入前 source 的公共入口守卫。不是独立部署动作，负责只允许两个固定 profile、生产覆盖白名单和测试路径隔离。

## 主要类型与约束

- `SOAK_TEST_MODE` 缺省0，只接受0/1；`SOAK_PROFILE` 缺省 vm，只接受大小写精确 vm/aws，空值也非法。
- VM 选既有专属用户 soak 根、`pm-soak-validator.service`、VM dashboard health；AWS 选规范真实 `/data/polymarket/validator-aws`、`pm-validator@crypto-hourly.service` 和本机 dashboard health。文档不复制具体用户或内网地址。
- AWS 不使用 StateDirectory 的 symlink alias：raw witness 要求真实路径无 symlink，非 unit 上下文也必须一致。
- 生产环境仅允许 `SOAK_PROFILE/SOAK_TEST_MODE/SOAK_RELEASE_ID` 三种 SOAK_ 环境变量，其他测试/未知 override 都在副作用前退出2；普通 shell 局部变量不属于 env 枚举。

## 函数逐项说明

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
|---|---:|---|---|
| `soak_check_test_paths` <!-- source-fn: soak_check_test_paths@38 --> | 38 | SOAK_TEST_ROOT/路径参数 → Python 状态 | realpath 规范化隔离根，要求已存在目录且与所有已知 VM/AWS production roots 既不包含也不被包含；每个非空输入输出路径都须落根内，symlink 逃逸拒绝。失败 SystemExit 非零，不创建路径。 |

heredoc Python 没有具名 def，仅顶层目录关系判断。各个调用方自行决定何时调用该函数。

## 顶层执行流程与退出码

先校验模式/映射，再检查 production SOAK_ 环境变量，最后处理命令行：无参数继续返回调用方；唯一 `--print-profile` 打印四个映射字段后 exit0（source 时也会退出整个入口），其他参数 exit2。路径函数失败由调用方 `|| exit 1` 关闭入口；生产路径不接受任意 `--root`。此文件不读 proof/日志，不执行服务操作。

## 阅读与验证提示

关联：[入口测试](tests/profiles.py.md)、[installer](install.sh.md)、[verdict](soak-verdict.sh.md)。静态语法命令 `bash -n infra/soak/profile.sh`；测试命令 `python3 infra/soak/tests/profiles.py` 仅供后续隔离验证。本次未请求 `--print-profile` 或在线服务。
