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

## 当前阻断与下一步

2026-09-06 07:38 UTC：VM root 100%，validator ENOSPC 重启、Redis bgsave失败；AWS
root/data 100%，marketdata/validator failed。维护代码未部署；未执行生产停止/重启、
迁移、APT 或历史删除。

1. 按 `docs/tasks/T3.4f-dual-host-storage-recovery.md` 在用户确认的独立窗口保全证据并恢复
   存储；窗口问题尚未答复。AWS 需等待 retention 自然结束并检查实际释放量，再决定明确
   获批的导出或容量方案，不能照搬 VM 的本机搬盘。
2. 容量、挂载、Redis/catalog 门禁恢复后做精确 source 的协调 release/rollback；VM canary
   通过后同步 AWS。组件 install-only 脚本不代替完整发布流程。
3. 新空日志、新 START/RUN/proof/baseline 启动至少 24h strict soak，验证正常 rollover 和
   retention；旧失败窗口不续算，0 candidate 不证明真实 proof 路径。

## 环境与约束

- 仓库 `/Users/zhengmao/Documents/polymarket`；VM `zhengmao@192.168.50.110`，soak路径
  `/home/zhengmao/soak`；AWS `i-09ec2838e7c2b69e5` / `52.209.114.170`。保存的旧 SSH alias
  地址已过期，不可直接沿用；未修改 SSH 配置。
- Cargo 使用 `--offline`，每张代码卡通过 build/test/clippy（零 warning）/fmt 后提交。
- 一次一张卡，不并发编辑同一仓库，保留无关文件；价格/数量使用既有定点类型和 wire spelling。
- Redis 不进入热路径。temperature、信号引擎和 executor 未启动；T1.3e/T2.3e hardening、
  temperature 扩容、M2/M3 暂缓，AWS reboot debt 待处理。
- 没有建立新的 production run 或 follow-up monitor；新窗口开始后才能绑定对应身份和验收。
