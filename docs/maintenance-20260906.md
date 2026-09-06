# 2026-09-06 maintenance result and release handoff

## Status — final rollout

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

## Completed cards

| Card | Commit | Change |
|---|---|---|
| [T3.3a](tasks/T3.3a-redis-test-io-wait.md) | `0a82c4a` | Bounded real I/O waits and unique concurrent test paths. |
| [T3.4e](tasks/T3.4e-comparison-gate-schema.md) | `103f00f` | Reject malformed deployment comparison outcomes. |
| [T4.1a](tasks/T4.1a-analysis-output-flush.md) | `a18e3e1` | Propagate final buffered output failures. |
| [T2.2c](tasks/T2.2c-ws-liveness-deadlines.md) | `7cf3fa7` | WS inbound 30s, connect/send 15s, Close 1s; preserve recovery and recorder drain. |
| [T2.3n](tasks/T2.3n-rest-audit-confirmation-clock.md) | `1e3806c` | Preserve the first repeated REST mismatch observation. |
| [T3.5k](tasks/T3.5k-dashboard-request-timeout.md) | `f90299e` | Expire headers/body after 20s, clear old inspection and retry. |
| [T1.3i](tasks/T1.3i-timestamp-ordering.md) | `a796368` | Exact UTC ISO ordering and unordered overwrite rejection, without changing wire hash. |
| [T2.6a](tasks/T2.6a-native-deploy-preflight.md) | `75f1514` | Native Linux/target/ELF checks, honest dry-run, scoped sysusers/tmpfiles setup. |
| [T2.3m](tasks/T2.3m-lineage-root-range-scanning.md) | `22f1241` | Exact-root range scanning, closed full-manifest verification and mutation/lifecycle fences. |
| [T3.3b](tasks/T3.3b-health-proof-json-integers.md) | `9df4053` | Validate raw JSON integer types before jq 1.6 can normalize floats. |

No dependencies were added. Redis view remains v2; raw/index/journal formats remain v1.
Reference-fork reports are now **schema 5**, evidence manifests **schema 3**; Rust and soak consumers
must be released together. The user-selected 10ms browser cadence and 500ms server cache remain.

## Verification

- Mac arm64 and isolated Linux aarch64: offline all-targets build/test/clippy (`-D warnings`)/fmt
  passed, **458 tests passed**, with one ignored filesystem benchmark explicitly run separately.
- Both jq `1.7.1-apple` and jq `1.6`: full continuity suite passed, including 14 malformed health
  proofs. Deploy/maintenance/collector checks, shell syntax, Python auditor **8 tests** and Node
  **11 tests** passed. The disposable Redis 7.4.9 integration test passed.
- Fixed 25,000-line replay: **39912 / 34 / 3822 / 0** for hash succeeded / hash failed / rejected /
  reconstruction disagreements. Existing hash failures were not hidden or reclassified.
- Linux x86_64 preparation: four release ELF binaries built offline with Rust 1.95; highest glibc
  requirement is 2.34. Three supported `--help` entrypoints passed. Dashboard has no help flag and
  was inspected statically rather than started.

T2.3m's same-input, independent-process benchmark uses 50,000 unrelated prefix rows: active charged
bytes **120,514,792 → 37,391**; closed **120,514,792 → 60,258,807**, retaining the complete
**60,257,396-byte** first acquisition. Peak RSS remained below 4 MB. These are warm-cache scanner
measurements, not production gp3 or network latency claims; the card contains full results.

Initial Linux failure evidence remains in `/tmp/polymarket-linux-75f1514.SkDD2f/`; final combined
results are in `/tmp/polymarket-t33b-snapshot-22f1241.htplee/final-results.json`. Individual cards
record all checks. The pre-existing untracked PNG was left untouched.

## Live incident baseline: read-only, 2026-09-06 07:38 UTC

| Host | Storage | Data plane |
|---|---|---|
| VM `192.168.50.110` | Root 100%, 0 available; `/data` 70%, about 60G available. | Marketdata running; soak validator ENOSPC restart loop, NRestarts 28,110; Redis last bgsave `err`, catalog previously absent. |
| AWS `i-09ec2838e7c2b69e5`, `52.209.114.170` | Root and `/data` both 100%, 0 available. | Marketdata and validator failed; retention oneshot still running. Its prior `Result=success` does not prove free space. |

VM marketdata PID `1130798`, Dashboard `259242` and Redis `324772` stayed unchanged across our
read-only checks. Refresh identities before any later operation. VM validation is 18,580,721,664
bytes, with the whole soak directory about 18.7 GB. July START/RUN and a breach remain; old verdict
generation reported REVIEW errors. Do not feed this file back into the in-memory verdict reader
on a roughly 3 GB VM or continue it as a clean window.

AWS validator output occupies about 4.1G on root; reference evidence about 185G on `/data`, including
142G managed epochs. These are not automatically deletable. The saved SSH alias points to an old
address; the address above was verified against the instance ID. No SSH configuration was changed.

## Remaining execution

1. Agree and execute [T3.4f storage recovery](tasks/T3.4f-dual-host-storage-recovery.md), preserving
   all evidence and checking capacity for archive, a new run and the configured storage reserve.
2. Use a coordinated exact-source release/rollback, matching binaries/helpers and schema consumers.
   Generic component install scripts do not replace the full soak release procedure.
3. Run VM canary, synchronize AWS only after its own storage/canary gates, and establish empty
   outputs plus new START/RUN/proof/baseline. Require at least 86,400 seconds and existing strict
   raw/summary, process, storage and latest-catalog content-resolved gates.
4. Verify normal rollover/retention and real reconciliation episodes. Zero candidates do not prove
   production reconciliation coverage. Preserve failed windows.

AWS reboot debt and production acceptance remain outstanding. T1.3e/T2.3e hardening, temperature
expansion and M2/M3 remain deferred. No production run or follow-up monitor was started in this turn.
