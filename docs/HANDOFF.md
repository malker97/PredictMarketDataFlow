# 当前交接 — 2026-09-23 UTC VM四小时终验

**四小时观察已完成，严格数据验收失败。** source/release仍为 `94f499060e7de7a8d3260a689282c3078d394a5d`；六项代码修复及发布工具已部署，537 Rust/42工具/真实Redis和源提交CI通过，但不能替代实盘验收。私有PR #1保持draft。

固定run `1790113498083-1358257`：真实单调14401.935秒，冻结round486覆盖14552.175秒、11664次检查。原生单次任务01:47:38–01:47:41执行完毕，native REVIEW；原raw auditor在round11的连续Dirty3轮退出1。全历史DRIFT/MISMATCH各1、VIEW_DIRTY238、最大连续Dirty4轮，3个资产最后Dirty后在冻结历史无后续内容确认。reference只有1 UNRESOLVED、0 reconciled、0扫描：原始producer/root locator缺失，原因尚须查真实raw/journal。

冻结末轮严格内容解决15/24；01:48:50–01:48:56仅一次已发布check_catalog全量24项，允许已知stale/race的comparison/readiness门禁PASS，严格内容16/24。终点health同时返回22 Synced/2 Pending和24 Synced/0 Pending，原响应保留。不得以当前健康或部署门禁覆盖历史失败，不宣称24h/M1或真实proof已验收。

原MD1355789/inv5e39ee81cdde460b85f111c25129d89a、VD1358257/inv6744f94c992f42c59f07c7372ae67117、dashboard1355794和Redis324772未变，boot/二进制/controls/source inode/continuity及冻结副本SHA通过。data61%/root37%，75% apply配置保持但本窗口未触发压力清理；NTP同步、未见OOM。metrics对照与限制已保存，零recording/publish失败不抵消内容失败。

原生冻结结果在 `/data/polymarket/deployments/maintenance-20260922-94f4990/four-hour-final/`；本地证据 `data/maintenance-20260922/T3.5r/final/`。Codex heartbeat `polymarket-vm` 已删除，数据服务和既有storage/native监控继续运行；未重启、清空Redis、删除历史或另开窗口，未推广AWS。下一步依次定位缺locator、3–4轮Dirty与退市后缺后续确认、health计数一致性，再验证最新全catalog和真实独立proof路径。详见[T3.5r](tasks/T3.5r-vm-four-hour-final-assessment.md)。

# 历史交接 — 2026-09-10 02:38 UTC

**两个原MD和两个原validator的自然关闭、归档核验及失败证据保护全部完成；旧窗口失败，正式24h仍未启动。** VM原run1788862391329-1228845在02:00:43.467Z写两份FINAL，原生archive hook生成`run-vm-1789005673612427314-5ff25f3e`；完整329373004B payload与远端稳定SHA相符，120284条检查/4776轮/7164份summary及9个唯一候选终态全量一致。VM归档已加0444 PIN；AWS此前已完成的归档PIN/SEALED在02:38再次只读核对未变。

| 原批次 | 最终候选结果 | 历史DRIFT / Dirty | 末轮内容解决 |
|---|---|---|---|
| VM1788862391329-1228845 | 9UNRESOLVED / 0proof | 11 / 2678 | 20/24 |
| AWS1788852396527-1149000 | 12UNRESOLVED / 0proof | 16 / 1995 | 18/24 |

VM最后c40在02:00:43.375Z以proof_pending_deadline_exceeded终止，722次worker完成/重试失败、0扫描，last_reason=awaiting_retired_evidence。现有native raw gate仍在旧round208的mismatch返回1；AWS仍因旧round56持续Dirty返回1。SEALED complete及日志一致性通过只表示正常收尾和记录完整，不能视为严格数据门禁通过。原失败记录未删除、重分类或与后继拼接。

VM证据`successor-rollout/monitor/20260910T023350Z/`包含完整副本、SHA、全量审计、unit journal和PIN回读；AWS在`013352Z/`。VM新validator1250548/inve707a9b960d840ff9e074380d1332810、run1789005674007-1250548于02:01:14.007Z启动；后继仅作健康观察，新零候选不是proof覆盖。新观测baseline确认在`023822Z/`，两机四bin/WS/Redis/storage正常。已有75%清理及native轮转继续；本次Codex旧批次收尾观察结束，不再等后继另一个30h。

核心缺口仍未实现：复合REST+WS恢复的可验证proof根、旧root被替换后的归档入口。下一步仍是[T3.5o](tasks/T3.5o-formal-window-readiness.md)的实际修复与验证，之后受控VM→AWS canary通过，再建立真实全新START/RUN/proof、跑满86400秒。用户已授权条件满足后启动，无需重复问许可；当前不满足，不能宣称整项修复或24h验收完成。关闭记录见[T3.5p](tasks/T3.5p-natural-rollover-closeout.md)。

# 此前交接 — 2026-09-10 01:42 UTC

**AWS原validator的FINAL、自动归档和PIN保护均已核验完成；只剩VM原validator收尾，正式24h仍未启动。** AWS原run1788852396527-1149000在01:05:37.279Z/01:05:37.280Z分别写raw/reference FINAL；原生退出后，同步archive hook在01:05:47生成`run-aws-1789002347607870698-276dfabe`。SEALED标记complete仅指文件正常结束，不代表验收通过。

完整338458387B raw和7604179B reference已复制并与远端稳定SHA匹配；全量125748条检查、4999轮、唯一event/候选终态及summary绑定无结构差异。最终12候选全部UNRESOLVED、0reconciled，c52/c54在01:05:37.139Z/.279Z以proof_pending_deadline_exceeded终止，最后原因为awaiting_retired_evidence，各722次worker完成、0扫描。历史DRIFT16、VIEW_DIRTY1995、末轮18/24内容解决；现有native raw gate仍因旧round56持续Dirty返回1，未改写失败。

归档已在原生pool锁内复核后加入0444 PIN，SEALED及payload未改；本地完整压缩副本SHA为be04a325275cb1d74213b71ed27cd4bd9950a8634b4fb835b64775233d15c336。证据在`successor-rollout/monitor/20260910T013352Z/`，包含完整副本、逐文件SHA、流式审计、原始unit journal和PIN记录。AWS后继validator1175319/inv2c4eca21c5a34e6491c8880a725c07d5、run1789002347739-1175319在01:05:47启动；其已知null-locator候选属于新run，不加入旧12候选，不再要求后继另跑30h。仅完成归档核验后更新健康观测baseline，旧baseline完整保留。

VM原validator1228845/run1788862391329-1228845仍1PENDING/8UNRESOLVED，开放c40的既有12h派生期限为02:00:43.328Z，须等实际FINAL/SEALED而不强停。两原MD关闭保持完成；核心复合恢复proof及旧root保存两处缺口仍未修复。见[T3.5p](tasks/T3.5p-natural-rollover-closeout.md)。

# 此前交接 — 2026-09-09 20:32 UTC

**AWS先前的双资产长Dirty已自行恢复，正式24h仍未启动。** ETH 5PM ET Up/Down最后各累计81次连续VIEW_DIRTY；原始记录首次恢复为19:40:37.223Z/19:40:36.673Z，均Synced/contentEXACT/hash一致，因exchange年龄仍为VIEW_STALE。首次Dirty至首次恢复采样约40.5min。20:30单点Up为RACE、Down为EXACT，20:32两份独立comparison均内容EXACT但VIEW_STALE，不能改写成持续新鲜EXACT或整段历史通过。证据在`successor-rollout/monitor/20260909T203042Z/`，从上次固定inode偏移读取9.36MB区间、保留252条目标原始行及SHA，定位恢复边界；不是完整原run或逐毫秒审计。未改guard/backoff或重启，先前66次Dirty、SnapshotRollback及5分钟退避证据仍在`193038Z/`。

两原validator仍为PERIODIC：VM9候选/1PENDING/8UNRESOLVED，AWS12候选/2PENDING/10UNRESOLVED，成功proof0；VM c40最近进度记录240次worker完成仅是同类重试刷新。两个原MD关闭保持完成，剩余仍仅两原validator的FINAL/SEALED/归档保护。VM retention的单次proc hash读取失败已核实为oneshot成功退出导致PID消失，live/release SHA未变；两机storage完成码0，root/data分别38/65%、52/74%。核心proof修复仍未实施。

以下16:38状态为此前关闭/回收核验记录。

**两个原MD的正常30h轮转均已核验；两个原validator仍在排空3个既有PENDING，未FINAL/SEALED，正式24h未启动。** VM旧MD1228539在16:10:08.798Z到runtime limit，16:10:10.686Z writers flush、epoch7正常closed（29787347047B/28文件）及shutdown_complete；同8ab版本新MD1245346/inv91a7a78422eb410fb40ba9527ccffb95、epoch8/run62869094205e5239884c00c4fb0861b3在16:10:20开始。核验manifest SHA、文件清单/size、新writer FD，未重算29.8GB全部payload hash。

VM随后因既有closed录制容量上限`max_bytes`自动删除已关闭67.18h/37.14h的epoch1/2，共22878118752B，水位74%→63%，native失败0。`disk_pressure_triggered=false`，不能称为75%水位触发；活动epoch8、近期epoch7及3份failed-validator PIN/SEALED仍保留。回执、生命周期/清理日志、前后基线在`successor-rollout/monitor/20260909T162810Z/`，新基线双机确认在`163835Z/`。

VM原validator1228845/run1788862391329-1228845在16:13:14.017Z进入软限时排空，仍candidate40 PENDING；AWS原validator1149000/run1788852396527-1149000仍candidate52/54 PENDING，均awaiting_retired_evidence。派生期限分别9月10日02:00:43Z、01:05:37Z附近，实际FINAL仍需原始记录确认。下一步只等这两个原run自然FINAL/SEALED并保护归档，不等待两机后继MD再跑30h。详情[T3.5p](tasks/T3.5p-natural-rollover-closeout.md)；核心proof修复仍未实施。

以下为此前观察记录。

后继AWS MD1167914发现并记录一次长恢复停滞：ETH12PM ET Down资产891647...33747连续21次VIEW_DIRTY，从15:26:07首次Dirty到15:36:37首次恢复采样约10.5min。SnapshotRollback拒绝落后1–2ms的恢复快照，重试7轮后退避300000ms；后续已Synced/contentEXACT/hash一致，verdict因exchange年龄仍VIEW_STALE。未重启或改guard，原始记录保留；这是后继健康事件，不撤销已完成的原AWS MD关闭，也不扩展收尾范围。详情及采样限制见[T3.5p](tasks/T3.5p-natural-rollover-closeout.md)。VM原MD16:10:08轮转仍待验，两机原validator尚有3个PENDING，未FINAL/SEALED；正式24h未启动。

**AWS原批次行情进程已正常30h轮转；两机validator尚未全部收尾，正式24h未启动。** AWS旧MD1148725在13:24:59收到runtime-limit SIGTERM，writers flush后epoch3正常closed（26422434617B/25文件），随后shutdown_complete；13:25:09 systemd启动同4d1ec60新MD1167914/inv77aab9a7df36427b963eeeeb5d2b370c，epoch4/run8471daa629f846b54e0892a116ca317e于13:25:10开始录制。manifest SHA、全部文件清单/size及新writer FD已核验；未重算26.4GB全部payload SHA，不宣称独立proof成功。

AWS validator1149000/原run1788852396527-1149000在13:26:36进入既有soft-run-limit排空，仍有2个PENDING（candidate52/54，原producer/root有效，awaiting_retired_evidence）；因此没有FINAL/SEALED，不得强停或将未归档标完成。该模式继续写raw、停止新candidate准入；后续DRIFT数可超过candidate数。VM MD1228539仍等16:10:08原30h边界，validator1228845/原run1788862391329-1228845新增candidate35仍PENDING（null locator、convergence_not_fresh_exact）。按既有12h配置，3个候选的期限均在2026-09-10T01:05:37–43Z附近；软时限不是硬30h/42h退出承诺。

仅经核验后更新AWS监控MD身份，原baseline保存在`successor-rollout/monitor/20260909T132812Z/monitor-baselines-before.json`；原失败validator run保持，明确不构成跨MD连续正式窗口。新baseline双机复核在`20260909T133711Z/`。只需完成这两个原MD及两个原validator批次的自然关闭/归档保护，不无限追随后继批次。工作卡[T3.5p](tasks/T3.5p-natural-rollover-closeout.md)记录完成项与待办；核心proof修复仍见T3.5o，未实施。

以下2026-09-08状态是此前核验记录。

**用户再次授权满足条件即可直接启用；当前条件仍不满足。** 20:57最新核验：VM1candidate/1UNRESOLVED，AWS2candidate/2UNRESOLVED，成功proof0；末轮VM18/24、AWS21/24。AWS原候选1在20:51:37.279Z以`proof_pending_deadline_exceeded`终止，最后原因为`awaiting_retired_evidence`，722次worker完成/重试、扫描0。

本次已实际取得VM原始raw/index/journal：1092095/raw575523的REST种子timestamp1788868561003，经缓存WS恢复后的实际末态为1788868561005，因此记录`rest_resync_not_self_contained` Barrier。到目标1093877/1093879（raw576487/576488）的完整区间没有新VerifiedRoot；这解释该次Synced发布仍缺locator，不能归因于短暂checkpoint延迟。另确认单个live lineage被Root/Barrier替换后，旧root没有后续catalog退休归档入口；AWS该失败尚未定位首次替换的精确causal序号，不夸大为完整proof。

真实证据及读取范围见`data/maintenance-20260908/locator-followup-20260908/producer-event/README.md`，下一步修复范围见[T3.5o](tasks/T3.5o-formal-window-readiness.md)。21:01原生RuntimeMax核对：VM/AWS当前MD只剩19.14/16.39h，不能直接绑定出新的86400s窗口。修复验收后需受控关闭旧失败run并开启新MD/validator；无需重复请求已有部署授权。以下11:59–19:13记录保留为历史。

**VM8ab18cf canary 新增历史硬失败，AWS最终发布与正式24h起跑停止推进。** 11:59:38Z完整观察213round/5964checks，DRIFT1、candidate1/UNRESOLVED1、max连续Dirty2，latest25/28。两机进程、binary身份和Redis正常；这不是合格窗口，也不能继续等待变成合格窗口。

- VM候选1与AWS新增候选7在同一资产、同一timestamp1788868592001记录到bid0.39的size30/40差异，WS/REST各自可信但hash不同。两者`reference_locator_reason=reference_evidence_missing`、producer/root均null；随后获得新鲜EXACT convergence后立即以`producer_locator_unavailable`进入UNRESOLVED，scan_attempts/worker_completions均0。分别在11:59:11.829Z/11:58:06.668Z终止，**不是12h超时**，恢复后的EXACT不能代替原始证明。
- AWS旧候选1仍PENDING/awaiting_retired_evidence；当前累计2候选、1pending、1unresolved、0reconciled。跨主机相同差异提供调查线索，不能据此直接证明上游归因。
- 两机完整固定raw/reference前缀、SHA/inode及事件journal已只读保存在`successor-rollout/monitor/20260908T115859Z/`，见`FAILURE.md`。VM root/data41/61%、AWS52/70%，既有75%→70%清理正常，没有新清理失败。
- heartbeat `polymarket-24h`已更新为每小时观察剩余AWS proof及既有30h自然收尾，**撤销旧的canary通过即自动推广阶段**；当前失败run不执行seal/deploy/bind。额外定位缺口需修复、重新验证并另建新正式24h。当前正式24h仍NOT_STARTED。
- 19:13Z只读复核确认AWS在18:55:06Z触发75%自动归档池清理，75%→63%，删除1组已封存历史epoch14（24文件、23586835735B）。其最后写入为2026-08-14，9月6日封存；原`incomplete`性质保留在删除回执中，不伪称正常closed。当前活动/近期录制仍受保护，原失败run的PIN/SEALED仍在，MD/validator身份未变。回执与原生journal在`successor-rollout/monitor/20260908T191128Z/aws-archive-prune-capture.json`。这是存储回收结果，不能替代数据验收；reference候选状态未变。

以下10:39状态是新失败发生前的历史记录。

# 发布阶段记录 — 2026-09-08 10:39 UTC

**代码修复和验证完成，正式24h尚未启动。** 最新源码/VM release为8ab18cf，AWS仍为4d1ec60，最终AWS发布等待VM canary内容门槛。不要将此状态写成双机最终发布或24h通过。

- VM：MD1228539 / inve7da7971fe1c4608b2c757f27c38ecdb（10:10:08Z）；validator1228845 / inv807877e7707744138be6ebc8bca3b0d2，未绑定canary run1788862391329-1228845（10:13:11Z）。有界观察38round/1064checks，DRIFT/UNAVAILABLE/candidate/sourceerror0、最大连续Dirty2，末轮21/28 content-resolved，REVIEW_TIMEOUT，**没有历史硬失败**。
- AWS：MD1148725 / inv191ce0943b664672b91dbddfa4ed34aa；validator1149000 / run1788852396527-1149000未绑定旧版本canary。旧run已有DRIFT/pending，须原样归档，不得拼入下一窗口。
- 498项Mac/Linux Rust、四Cargo门禁、真实Redis1项、完整manifest3 fixture通过；固定回放39912/34/3822/0。真实三δ原始反例从2成功/2失败/2拒绝修复为4成功/0失败/0拒绝，无输入/时间戳改写。外围68文件不变，11项原PASS来源已核对。
- 最终待发布包为`successor-rollout/polymarket-20260908T100636Z-8ab18cf.tar.gz`，SHA88f5650fecd431229c0be543602fa7227807c754b47dd07e62d4c9d565c9bc53。release目录、70payload及四binary SHA见`release-package.json`。
- Codex heartbeat **polymarket-24h已重新创建并生效，每15分钟**，绑定本任务，完整执行说明见`successor-rollout/heartbeat-prompt.txt`。在canary严格通过后继续已授权AWS部署、分别创建真实新START/RUN/proof/baseline与native timers；其后再实际跑满86400秒。无变化不通知，有新失败/起跑/proof/完成再通知。不能把旧失败等成PASS或用零candidate替代真实proof覆盖。
- 三类旧失败validator档案均保留并PIN：原20260906双机、4d新VM正式run、aacc VMcanary。75%自动清理--apply继续，活动/近期录制按现有policy保护；Redis未重启，未APT/reboot/交易/daily-temperature。

工作入口：[T3.5n](tasks/T3.5n-verified-pending-successor-rollout.md)、[维护记录](maintenance-20260908.md)、`data/maintenance-20260908/execution-state.json`、`successor-rollout/STATUS.json`、`successor-rollout/monitor/latest.json`。小时probe仅诊断，不能替代完整native验收。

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
