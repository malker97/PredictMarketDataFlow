# 当前修复状态 — 2026-09-08（继续修复，未启动合格24h）

当前主分支源码aacc69f（T2.3s有限transport-gap恢复+T3.4k退出日志），Mac/Linux494测试、真实Redis、外围与回放通过。**VM新canary再次失败；没有宣称24h通过，也没有新Codex heartbeat。**

- VM运行aacc69f：MD1226001 / invf854029803da4df09816a5e4c867ae6a；validator1226719 / run1788858330249-1226719是未绑定warmup。21–23轮两资产hash_mismatch连续Dirty导致历史门槛失败。
- AWS仍运行4d1ec60：MD1148725 / inv191ce0943b664672b91dbddfa4ed34aa；validator1149000 / run1788852396527-1149000未绑定。未通过VM canary前没有继续发布。
- 最新RCA是同session三δ跨1ms边界导致Pending提前结算、恢复queue缺第二δ；不是已修transport-gap问题。真实输入+原生复现在`data/maintenance-20260908/followup-rollout/second-recovery-repro/`。T2.3t在独立clone做小事务式verified Pending successor，严格新Y完整H2才commit，不改旧S/raw/hash或放宽恢复/证明门槛。
- 上一4d正式VM失败run1788852241742-1221662已FINAL归档并PIN（路径见T3.5m）；旧20260906失败run两机也有PIN。75%清理保持--apply，Redis从未重启。
- 进度来源：`data/maintenance-20260908/execution-state.json`、[T3.5m](tasks/T3.5m-bounded-gap-dual-host-rollout.md)、[维护记录](maintenance-20260908.md)。旧heartbeat已删除，当前不能假定已经安排续跑。只有具体修复验证及新canary通过后才起新严格窗口。

以下2026-09-06内容是历史部署快照，不代表当前状态。

# Polymarket maintenance handoff — 2026-09-06

## 当前结果

应用运行 release `41aa691`（四个Linux ELF沿用已验39a4a67相同Rust树/SHA），collector只读工具
已独立升级至 `200dde3`，其自身SHA被写入采集manifest。两机服务均运行，Redis原PID保持、
bgsave恢复ok；未执行APT/reboot、未启动daily-temperature或交易程序。

| 主机 | Root / Data | MD PID / Invocation | 正式validator run / START UTC |
|---|---|---|---|
| VM 192.168.50.110 | 40% / 71% | 1173221 / 1613375098494d7eb1be112575b14fc8 | 1788730005815-1174287 / 2026-09-06T21:26:45Z |
| AWS 52.209.114.170 | 49% / 65% | 1107320 / 418c77fe6573468db28ffa6bf9473ed0 | 1788730604030-1108995 / 2026-09-06T21:36:44Z |

- `pm-storage.timer`每五分钟运行，75%触发、实测清至70%，失败/保护空间不足明确非零。
  旧native retention timer停用，controller串行调用它；closed和sealed archive最近24h受保护。
- validator输出已bind至/data，30h soft limit等既有proof排空后FINAL/自动restart；独立root
  archive oneshot解决服务namespace跨bind的EXDEV。主validator的两个reference路径保持ro。
  native journald/rsyslog已设上限与hourly轮转，避免根盘继续累积巨型summary。
- Mac/Linux四门禁均473 passed / 0 failed / 1既有ignored benchmark；真实Redis1/1、外围
  脚本/Node11/Python8、固定回放39912/34/3822/0通过。未新增依赖。
- VM warmup13round/312checks、AWS21round/504checks通过，DRIFT/UNAVAILABLE0。
  VM实测正常MD epoch1 closed(140,412,476B)→epoch2；validator临时1秒soft limit的自动
  FINAL→归档→新run通过后恢复108000秒。测试run均独立归档，不混入正式窗口。
- VM正式collector已完整封存：61round/1464checks raw audit PASS、24/24 comparison PASS、
  无未恢复VIEW_DIRTY；曾失败的早期快照也保留。VM continuity/proof/baseline已绑定，health/
  verdict timers恢复。AWS正式45round/1080checks时DRIFT/UNAVAILABLE0，但两只quiet ETH
  token固定REST落后WS2ms、深度差15.09，正式覆盖保持REVIEW，未重置run或降低门禁。

**M1/24h未宣称通过。** 最早满24h：VM 2026-09-07T21:26:45Z，AWS 21:36:44Z。
Codex heartbeat `polymarket-24h`每小时只读复核；状态未变保持安静，有实质变化、失败或完成
再提醒。MD invocation变化立即作废原窗口；零candidate不能代替真实proof命中。
Quiet coverage见[T3.1l](tasks/T3.1l-quiet-reference-coverage.md)，reboot debt继续独立维护。

## 发布与证据

- 分支 `codex/maintenance-20260906`；原审查问题、T2.3m、75%回收、validator滚动及部署发现的
  namespace/clock-provider问题均已分卡修复并验收。完整溯源见[维护总览](maintenance-20260906.md)。
- VM release `/home/zhengmao/releases/polymarket-20260906T212900Z-41aa691`；AWS release
  `/opt/polymarket/releases/polymarket-20260906T212900Z-41aa691`。四bin live/proc/release SHA已核对。
- 包 `data/storage-rollout-20260906/release-41aa691.tar.gz`，SHA
  `61fc38bf32ba4fb13e20a6edefaea8ccd8dedd3201d165444e5409a367e165a6`。
- VM证据 `data/storage-rollout-20260906/vm-post-release-evidence.tar.gz`，28文件manifest独立核验；
  AWS摘要 `data/storage-rollout-20260906/aws-final-41aa691/SUMMARY.json`，完整tar同目录。
- 旧日志备份/冻结metadata/删除receipt均保留。当前与rollback release保留；仅清理本任务
  已校验上传临时包和隔离Docker两个容器/专用network，原59容器、镜像缓存未动。

## 继续执行时

先读上述当前状态、[T3.4f](tasks/T3.4f-dual-host-storage-recovery.md)与
[T3.1l](tasks/T3.1l-quiet-reference-coverage.md)。先刷新实时身份；July和部署中间PID均是历史。
保持原始数据与fail-closed契约，不用自动重启/新run掩盖REVIEW。需要改变data-plane invocation
时重新建立完整窗口。工作协议与release/rollback细节在`docs/ORCHESTRATION-HANDOFF.md`。
