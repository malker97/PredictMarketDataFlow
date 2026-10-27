# `infra/soak/install.sh`

源码：[install.sh](../../../../infra/soak/install.sh)，基线 `c676e9e`。

## 职责与关联

原生 soak 检查器安装器，唯一参数 `vm|aws`。安装公共 profile/binder/health/verdict、storage 控制器和审计组配置；AWS 安装完整 units，VM 仅覆盖已有 units 的 profile/ExecStart。不会创建新 START/RUN、绑定 proof、启动/启用任何 timer/service，本次未执行。

## 主要类型与约束

要求 root/Linux，`/data` 与 canonical evidence 根都是挂载点。选 profile 后先检查两个 checker 的 service/timer、对应 archive oneshot、validator、storage timer/service 都停止，避免活动检查下替换代码或意外武装未绑定窗口。VM 留存既有用户、sandbox、周期与 storage 守卫；因此仅凭此文件不能知道 VM 完整 unit 配置。

## 函数逐项说明

| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
|---|---:|---|---|
| `require_stopped` <!-- source-fn: require_stopped@14 --> | 14 | unit 名 → Shell 状态 | 读取 LoadState/ActiveState/MainPID；仅明确 loaded/not-found 且 inactive/failed 接受，service 另要求 PID=0。空输出、错误 load、正在切换状态均失败，不把 systemctl 失败当 stopped。 |

## 顶层执行流程与退出码

用法/profile 错误 exit2；权限/挂载/停止状态失败在 `set -euo pipefail` 下非零，且发生于首个 install 前。通过后创建 libexec/sysusers 目录，安装审计组定义并 systemd-sysusers，复制四个 helper（retirement 校验器已内嵌 verdict，不另装），复制 storage Python。AWS 原样安装 health/verdict service/timer；VM 写 native-profile drop-in，先清空旧 ExecStart 再设 helper。最后 daemon-reload、systemd-analyze verify 并打印完成，通常0。

这是有系统写入且非事务的 installer，不安装 env 文件、不验证线上 data 品质，也不自动停止正在运行的服务；遇活动服务应先按运维流程停机而非绕过守卫。

## 阅读与验证提示

关联：[profile](profile.sh.md)、[profile tests](tests/profiles.py.md)、[AWS health](pm-aws-soak-health.service.md)、[AWS verdict](pm-aws-soak-verdict.service.md)、[storage install](../storage/install.sh.md)。只列静态命令 `bash -n infra/soak/install.sh`，不得为文档核对运行安装器。
