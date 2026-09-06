# Polymarket maintenance handoff — 2026-09-06

先读 `docs/PROJECT-STATUS.md` 当前状态，再读 `docs/maintenance-20260906.md`。
`docs/ORCHESTRATION-HANDOFF.md` 保留工作协议与完整 release/rollback 流程；其中 July
队列和旧 PID/容量数据是历史快照，不是当前执行指令。

## 已完成

- 分支 `codex/maintenance-20260906`；维护代码 `9df4053`，十张卡各一个 commit。
- 原九项缺陷、T2.3m range scanner 和 Linux jq 1.6 health 整数校验问题均已修复。
- Mac/Linux 四门禁各 458 tests passed；1 ignored benchmark 已单独运行。Node 11、Python 8、
  完整 shell/continuity、真实 Redis 和 `39912/34/3822/0` 回放通过。
- Redis view v2、raw/index/journal v1 保留；reference-fork schema 5 / manifest 3 的 Rust 与
  soak consumers 必须匹配。Dashboard 10ms 轮询和 500ms cache 保留。

## 当前部署窗口（2026-09-06 20:30 UTC）

用户已授权 75% 自动回收与两机部署。T3.4f 的存储恢复已执行，VM root/data 为43%/71%，
AWS为54%/65%；两机 Redis PID保持且bgsave ok。旧日志备份已校验，旧store冻结登记，
当前canonical录制根重新bind，validator输出已bind到/data。VM旧epoch32正常关闭。
当前MD/validator已停止等待精确发布包；Dashboard尚未切版，不能据旧页面判断新版本效果。

新增 T2.3o/T2.3p/T3.1k 与 T3.4g，Rust `3b4f7e0`，本机473 tests与全部门禁通过。
下一步为 VM canary/正常rollover/retention，再同步AWS；各自启动全新窗口。
24h strict、真实proof命中与reboot debt仍未关闭。后续现场结果写回T3.4f及维护总览。

## 环境与约束

- 仓库 `/Users/zhengmao/Documents/polymarket`；VM `zhengmao@192.168.50.110`，soak路径
  `/home/zhengmao/soak`；AWS `i-09ec2838e7c2b69e5` / `52.209.114.170`。保存的旧 SSH alias
  地址已过期，不可直接沿用；未修改 SSH 配置。
- Cargo 使用 `--offline`，每张代码卡通过 build/test/clippy（零 warning）/fmt 后提交。
- 一次一张卡，不并发编辑同一仓库，保留无关文件；价格/数量使用既有定点类型和 wire spelling。
- Redis 不进入热路径。temperature、信号引擎和 executor 未启动；T1.3e/T2.3e hardening、
  temperature 扩容、M2/M3 暂缓，AWS reboot debt 待处理。
- 没有建立新的 production run 或 follow-up monitor；新窗口开始后才能绑定对应身份和验收。
