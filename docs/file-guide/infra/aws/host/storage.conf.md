# `infra/aws/host/storage.conf`

源码：[infra/aws/host/storage.conf](../../../../../infra/aws/host/storage.conf) · 基线 `c676e9e`。

## 职责与关联

给 marketdata/validator 实例安装的 systemd [Unit] drop-in，防止丢挂载时写入根盘。

## 主要类型与约束

RequiresMountsFor 同时声明 /data 和 /var/lib/pm-reference-evidence 的挂载依赖；两个 AssertPathIsMountPoint 要求它们确实为挂载点。

## 函数逐项说明

本文件无具名函数；配置、模板或顶层流程说明如下。

### 顶层流程与边界

不负责 mount/format，也不创建数据目录；只有放入正确的实例 drop-in 目录并 daemon-reload 才影响 unit，仓库文件不证明线上已安装。

## 阅读与验证提示

对照 AWS README 的显式安装要求以及 retention service 的相同挂载约束。

本页仅描述仓库基线，不证明当前部署、挂载或单元启用状态；未执行部署、维护、云 CLI 或网络请求。
