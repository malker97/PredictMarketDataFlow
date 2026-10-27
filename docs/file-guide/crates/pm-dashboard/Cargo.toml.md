# `crates/pm-dashboard/Cargo.toml`

源码：[Cargo.toml](../../../../crates/pm-dashboard/Cargo.toml)；基线 `c676e9e`。

## 职责与关联
声明pm-dashboard包与同名二进制入口src/main.rs；version、edition继承workspace。HTTP和静态资源嵌入实现见main.rs。

## 主要类型与约束
本地路径依赖pm-marketdata（Redis目录契约）与pm-validator（镜像/REST检查）；redis 0.27.6启用tokio-comp，tokio 1.53启用full，serde启用derive且使用serde_json。未依赖通用HTTP服务器框架，TCP HTTP处理为main.rs手写。Node测试不由这个manifest声明或自动作为Cargo测试运行。

## 函数逐项说明
本文件无具名函数，只有包、bin与依赖配置。

## 阅读与验证提示
可列用`cargo test -p pm-dashboard`和单独的`node --test crates/pm-dashboard/tests/app.test.cjs`；根Cargo.toml和Cargo.lock决定workspace与解析依赖，不据此推断线上版本。
