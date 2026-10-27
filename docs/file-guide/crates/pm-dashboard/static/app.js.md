# `crates/pm-dashboard/static/app.js`

源码：[app.js](../../../../../crates/pm-dashboard/static/app.js)；基线 `c676e9e`。

## 职责与关联
浏览器端只读控制台：拉取catalog/health/comparison，选择outcome，展示可信镜像与REST订单簿和原始诊断。`main.rs` 编译嵌入并以 `/app.js` 服务；HTML提供DOM锚点，CSS提供状态与深度条。CommonJS导出部分函数供 `tests/app.test.cjs` 直接测试；存在window/document时才自动init。

## 主要类型与约束
- `state` 保存catalog、health、selected `{market,outcome}`、inspection、全深度开关、失败次数，以及catalog请求序号、选择generation、在途comparison和timer。
- 默认comparison结算后等2000ms；市场结束时刻在未来(0,2小时]内改10ms。不是固定interval，也不代表后端每次重新请求REST。后台页停comparison定时器，旧在途请求不主动abort，但generation与token防旧结果污染。
- `decimalUnits` 用18位BigInt单位进行前端排序/深度比例，区别于Rust六位约束；禁止浮点Number比较价格。UI不是协议解析器，不应以其宽松的正号处理替代Rust验证。
- 镜像须 `view_sync_state === Synced` 且 `view_snapshot_trusted === true`；REST须 `rest_book_trusted === true`。不可信订单簿不画档位，但原始diagnostics仍保留payload供排错。
- 动态字符串主要经textContent写入；innerHTML只清空节点，不把服务端文本当HTML执行。

## 函数逐项说明
| 函数 | 行号 | 输入 → 输出 | 行为、失败与副作用 |
|---|---:|---|---|
| `$` <!-- source-fn: $@20 --> | 20 | id→DOM元素/null | 直接getElementById；调用者假设HTML锚点存在。 |
| `el` <!-- source-fn: el@21 --> | 21 | tag、class、可选value→元素 | createElement并设置className/textContent，value未提供则不写文本。 |
| `short` <!-- source-fn: short@28 --> | 28 | 字符串→短文本 | 有值显示首8尾6加省略号，否则破折号；只用于展示资产，不改变真实id。 |
| `age` <!-- source-fn: age@30 --> | 30 | 时间戳→文本 | 缺值破折号，未来值future，其余按毫秒/向下取整秒/分钟显示，不改时钟。 |
| `api` <!-- source-fn: api@39 --> | 39 | path→Promise<JSON> | fetch no-store并附20秒AbortSignal；JSON解码失败若已abort重新抛超时原因，否则回退HTTP错误体；非ok抛Error。 |
| `decimalUnits` <!-- source-fn: decimalUnits@50 --> | 50 | 数字拼写→BigInt | 正则要求整数部分及可选非空小数，最多18位；补尾零后转BigInt，无效抛TypeError。 |
| `compareDecimal` <!-- source-fn: compareDecimal@59 --> | 59 | 两拼写→-1/0/1 | 比较精确单位，解析错误传出，不转浮点。 |
| `bookModel` <!-- source-fn: bookModel@67 --> | 67 | asks、bids、limit→模型 | 复制数组，asks升序bids降序；best取首项，显示asks先取最近limit再反转，使最优卖价靠中线，bids直接截取，不改原数组。 |
| `catalogAssetCount` <!-- source-fn: catalogAssetCount@84 --> | 84 | catalog→number | 累加outcomes长度，空catalog/缺outcomes按0，不按市场×2猜测。 |
| `marketEndTimeMs` <!-- source-fn: marketEndTimeMs@91 --> | 91 | market→number/null | end_time必须非空字符串且Date.parse有限，否则返回null。 |
| `compareText` <!-- source-fn: compareText@97 --> | 97 | 两值→-1/0/1 | 缺值转空串后按JS字符串顺序比较，不使用locale排序。 |
| `compareMarketsByEndTime` <!-- source-fn: compareMarketsByEndTime@105 --> | 105 | 两market→比较值 | 有效end_time先升序，无效放后；同时间依次event_slug、slug、condition_id确定顺序。 |
| `sortedCatalogMarkets` <!-- source-fn: sortedCatalogMarkets@120 --> | 120 | catalog→数组 | 复制markets后用上述比较器排序，缺失为空数组，保留源catalog。 |
| `comparisonRefreshDelay` <!-- source-fn: comparisonRefreshDelay@124 --> | 124 | market、nowMs→10/2000 | 仅未来且≤2小时使用10ms；已结束、无效时间及更远期均2000ms。 |
| `reconcileSelection` <!-- source-fn: reconcileSelection@135 --> | 135 | catalog、原id→候选/null | 在排序目录中优先保留同id并更新market引用，找不到则返回首outcome，无资产返回null。 |
| `mirrorBookOrNull` <!-- source-fn: mirrorBookOrNull@147 --> | 147 | inspection→book/null | 仅Synced且显式trusted true可取snapshot；即使retained snapshot有内容，也不能绕过门控。 |
| `restBookOrNull` <!-- source-fn: restBookOrNull@157 --> | 157 | inspection→book/null | 要求显式rest_book_trusted true，不从verdict猜可信性。 |
| `isCurrentComparison` <!-- source-fn: isCurrentComparison@161 --> | 161 | id、generation→bool | 同时匹配当前asset与选择代次，防离开又返回同资产时旧请求生效。 |
| `refreshCatalog` <!-- source-fn: refreshCatalog@168 --> | 168 | 选项→Promise<void> | 增请求序号，晚到响应/错误直接忽略。成功更新目录并协调选择；无候选清空视图，换资产可按选项触发comparison，原资产则更新header；失败保留旧目录并显示错误和坏健康状态。 |
| `refreshHealth` <!-- source-fn: refreshHealth@205 --> | 205 | 无→Promise<void> | 拉health；components恰3个且state忽略大小写均healthy/connected才亮绿，更新source/metrics；失败显示错误健康，不清inspection。 |
| `setHealth` <!-- source-fn: setHealth@220 --> | 220 | good、label→void | 替换pill类，清空再加圆点与文本节点，避免插入HTML。 |
| `renderCatalog` <!-- source-fn: renderCatalog@228 --> | 228 | state/搜索框→void | 清目录，按排序结果搜索slug/question/label/id并按event_slug分组；生成outcome按钮及选择闭包，更新总市场/资产计数，不以过滤后结果代替总数。 |
| `renderSelectionHeader` <!-- source-fn: renderSelectionHeader@276 --> | 276 | state→void | 有选择时写event、question回退slug及完整资产信息，无选择不操作。 |
| `showNoSelection` <!-- source-fn: showNoSelection@284 --> | 284 | state→void | 取消timer并递增generation、脱离在途句柄、清inspection，隐藏检查显示空态；不主动abort网络请求。 |
| `selectAsset` <!-- source-fn: selectAsset@293 --> | 293 | market/outcome、选项→Promise | 取消旧timer并开启新generation，同步清旧内容设LOADING并更新目录/header，按选项请求comparison或返回已解决Promise。 |
| `clearInspectionView` <!-- source-fn: clearInspectionView@306 --> | 306 | state/DOM→void | inspection置null，清原因、指标、两簿与raw，时间戳置破折号，避免旧深度被误认成当前结果。 |
| `setLoading` <!-- source-fn: setLoading@317 --> | 317 | 无→void | 先清内容，增加loading类，重设中性LOADING verdict。 |
| `cancelComparisonTimer` <!-- source-fn: cancelComparisonTimer@325 --> | 325 | state→void | 若有timer则clearTimeout并置null，不影响已有请求。 |
| `scheduleNextComparison` <!-- source-fn: scheduleNextComparison@331 --> | 331 | id、generation→void | 先撤旧timer；页面可见且仍为当前选择才按结束时间排下一次，回调核对token和generation后再刷新，过期回调无副作用。 |
| `refreshComparison` <!-- source-fn: refreshComparison@346 --> | 346 | state→Promise | 无选择/隐藏页立即结束，同资产同generation在途复用Promise。成功或错误只对当前选择落地；finally仅匹配token才清句柄并结算后安排下次，错误会清可信旧簿但仍重试。 |
| `refreshVisibleDashboard` <!-- source-fn: refreshVisibleDashboard@382 --> | 382 | 无→Promise<void> | 取消轮询，health并行启动，先等catalog协调且禁止其自动comparison，再可见时检查一次当前资产，最后等health。 |
| `handleVisibilityChange` <!-- source-fn: handleVisibilityChange@390 --> | 390 | document.hidden→Promise | 隐藏仅取消timer；恢复执行先协调目录的刷新序列。 |
| `renderInspection` <!-- source-fn: renderInspection@398 --> | 398 | state.inspection→void | 无inspection不动；写verdict、原因/默认无差异与指标，分别按两个信任门控渲染簿或fail-closed提示；raw写完整JSON文本，门控失败不删诊断payload。 |
| `renderInspectionError` <!-- source-fn: renderInspectionError@446 --> | 446 | message→void | 清旧inspection，移loading、设UNAVAILABLE，原因及两簿只显示错误文本。 |
| `renderMetrics` <!-- source-fn: renderMetrics@457 --> | 457 | state→void | 重建九项指标，包括交换时间、delta（0不丢）、耗时、版本、状态、比较、三hash一致性与发布年龄；缺值显示破折号。 |
| `renderBookSafely` <!-- source-fn: renderBookSafely@492 --> | 492 | root、asks/bids→void | 缺数组回退空数组，捕获解析/渲染错误后清簿显示Invalid orderbook，而非保留半幅深度。 |
| `renderBookUnavailable` <!-- source-fn: renderBookUnavailable@500 --> | 500 | root、message→void | 清root并插入book-unavailable文本。 |
| `renderBook` <!-- source-fn: renderBook@505 --> | 505 | root、asks/bids→void | 双空显示空态，否则按20档或Infinity建模型，对可见size取BigInt最大值（至少1），绘表头、卖档、中线最佳买卖及买档；非法十进制向外抛。 |
| `bookHead` <!-- source-fn: bookHead@529 --> | 529 | 无→元素 | 创建PRICE/SIZE两列标题，不挂到DOM直到调用者append。 |
| `levelRow` <!-- source-fn: levelRow@536 --> | 536 | level、side、maxSize→元素 | 以整数比例设置--depth，最小2%，价格数量按原拼写显示；解析错误传出，maxSize由调用者保证非零。 |
| `init` <!-- source-fn: init@545 --> | 545 | 浏览器DOM→void | 绑定搜索、手动刷新、全深度和visibility事件；时钟每秒，catalog/health每30秒且可见才请求，启动时各刷新一次。全深度只重绘已有inspection；自动comparison由选择与结算timer驱动。 |

## 阅读与验证提示
本地命令：`node --test crates/pm-dashboard/tests/app.test.cjs`。重点回归超时（含响应体卡住）、same-flight、切资产迟到成功/错误、目录轮换、隐藏恢复和不可信retained depth。该单元测试使用假DOM，不等价于浏览器CSS布局或真实AbortSignal/fetch集成验证。
