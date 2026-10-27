# `infra/systemd/pm-reference-evidence.tmpfiles.conf`

源码：[infra/systemd/pm-reference-evidence.tmpfiles.conf](../../../../infra/systemd/pm-reference-evidence.tmpfiles.conf) · 基线 `c676e9e`。

## 职责与关联

为共享规范证据根声明稳定所有者和setgid权限，deploy.sh显式创建。

## 主要类型与约束

d /var/lib/pm-reference-evidence 2770 root pm-reference-audit -：创建目录，root拥有、audit组可访问，setgid令新证据继承组；年龄-不设置按龄清理。

## 函数逐项说明

本文件无具名函数；配置、模板或顶层流程说明如下。

### 顶层流程与边界

先有sysusers组才能创建；writer以UMask0007共享追加，validator通过unit只读挂载隔离，retention按source收窄可写范围。不是磁盘格式化或mount配置，root身份/组写权限仍需受控。

## 阅读与验证提示

对照sysusers、deploy.sh、test_deploy.sh及host/storage.conf；本次未运行tmpfiles。

本页仅描述仓库基线，不证明当前部署、挂载或单元启用状态；未执行部署、维护、云 CLI 或网络请求。
