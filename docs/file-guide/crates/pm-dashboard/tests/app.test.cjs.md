# `crates/pm-dashboard/tests/app.test.cjs`

源码：[app.test.cjs](../../../../../crates/pm-dashboard/tests/app.test.cjs)；基线 `c676e9e`。

## 职责与关联
Node内建test/assert驱动的前端回归，require `static/app.js` 的CommonJS接口，不启动浏览器或dashboard HTTP服务。读取 `pm-marketdata/tests/fixtures/same-timestamp-rest-prefix.json` 作为反向REST档位样本，其他数据由本文件helper构造。

## 主要类型与约束
`FakeClassList` 将owner.className作为真值；`FakeElement` 保存children、文本和class，仅支持测试所需的标签查询，不是完整DOM。假timer保存callback/delay供手工fire，不自动推进时间。测试替换global.fetch/document/timer；钩子重置共享dashboard.state，退出时撤timer，带fake timer的测试另外恢复原函数。断言失败抛出，所有用例均无真实网络IO。

## 函数逐项说明
### DOM 与数据 helper
| 函数 | 行号 | 输入 → 输出；行为、失败与副作用 |
|---|---:|---|
| `FakeClassList::constructor` <!-- source-fn: constructor@14 --> | 14 | owner→实例；保存所属元素以便class读写共享状态。 |
| `FakeClassList::values` <!-- source-fn: values@18 --> | 18 | 无→Set；按空白切className并去空/去重，每次重建。 |
| `FakeClassList::add` <!-- source-fn: add@22 --> | 22 | names→void；在集合加类后回写空格分隔className。 |
| `FakeClassList::remove` <!-- source-fn: remove@28 --> | 28 | names→void；从集合删类并回写，不存在的类无影响。 |
| `FakeClassList::contains` <!-- source-fn: contains@34 --> | 34 | name→bool；在当前className生成的集合中查成员。 |
| `FakeElement::constructor` <!-- source-fn: constructor@40 --> | 40 | tagName、id→实例；大写标签、初始化空children/文本/属性，配置style和classList替身。 |
| `style.setProperty` <!-- source-fn: setProperty@50 --> | 50 | name/value→赋值结果；记录到style对象，供深度条样式写入，不计算CSS。 |
| `FakeElement::append` <!-- source-fn: append@54 --> | 54 | children→void；元素直接保存，其余转字符串包装FakeText。 |
| `FakeElement::addEventListener` <!-- source-fn: addEventListener@62 --> | 62 | 任意→undefined；空实现，不真正注册或触发事件，测试通过导出函数直接驱动。 |
| `FakeElement::querySelector` <!-- source-fn: querySelector@64 --> | 64 | selector→元素/null；仅将selector当标签名递归深度优先查children，不实现CSS选择器。 |
| `FakeElement::innerHTML setter` <!-- source-fn: innerHTML@74 --> | 74 | value→void；保存字符串并清文本和children，不解析HTML。 |
| `FakeElement::innerHTML getter` <!-- source-fn: innerHTML@80 --> | 80 | 无→string；优先已存HTML，否则拼孩子textContent，非真正HTML序列化。 |
| `FakeElement::textContent setter` <!-- source-fn: textContent@84 --> | 84 | value→void；转字符串存_text，清HTML与children。 |
| `FakeElement::textContent getter` <!-- source-fn: textContent@90 --> | 90 | 无→string；拼自身文本及所有孩子文本。 |
| `FakeText::constructor` <!-- source-fn: constructor@96 --> | 96 | value→实例；以#text初始化父类并写_text。 |
| `installDom` <!-- source-fn: installDom@102 --> | 102 | 无→Map；创建app使用的全部id，给verdict添加small/strong，初始化hidden，安装global.document。 |
| `document.getElementById` <!-- source-fn: getElementById@135 --> | 135 | id→元素/undefined；从本轮Map查找，不做浏览器树搜索。 |
| `document.createElement` <!-- source-fn: createElement@136 --> | 136 | tag→FakeElement；供app动态节点创建。 |
| `document.createTextNode` <!-- source-fn: createTextNode@137 --> | 137 | value→FakeText；转字符串后包装。 |
| `document.addEventListener` <!-- source-fn: addEventListener@138 --> | 138 | 任意→undefined；空替身，不模拟visibility事件分发。 |
| `resetState` <!-- source-fn: resetState@143 --> | 143 | 无→void；先取消旧timer，再把catalog/选择/inspection/计数/generation/在途状态全部还原。 |
| `response` <!-- source-fn: response@159 --> | 159 | body、ok/status→响应替身；默认200成功，失败默认503，只提供app读取的字段。 |
| `response.json` <!-- source-fn: json@160 --> | 160 | 无→Promise<body>；直接解决指定数据，不解析文本。 |
| `deferred` <!-- source-fn: deferred@163 --> | 163 | 无→{promise,resolve,reject}；捕获Promise执行器参数供测试手控响应完成/失败。 |
| `market` <!-- source-fn: market@173 --> | 173 | slug、outcomes、event/end/condition→market；生成问题文本和默认condition，支持缺结束时间。 |
| `outcome` <!-- source-fn: outcome@190 --> | 190 | label、id→对象；按catalog字段拼装资产。 |
| `inspection` <!-- source-fn: inspection@194 --> | 194 | id、marker→检查结果；构造Synced/trusted、EXACT与三hash一致的双簿，marker用于检测迟到结果污染。 |
| `descendantsWithClass` <!-- source-fn: descendantsWithClass@220 --> | 220 | root、class→数组；递归搜后代class，不包含root本身。 |
| `installFakeTimers` <!-- source-fn: installFakeTimers@229 --> | 229 | 无→控制器；保存原timeout函数并替换为Map记录器，分配递增id。 |
| `global.setTimeout` <!-- source-fn: setTimeout@235 --> | 235 | callback/delay→id；只存记录，不自动运行callback。 |
| `global.clearTimeout` <!-- source-fn: clearTimeout@240 --> | 240 | id→bool；从Map删除timer。 |
| `timer.fire` <!-- source-fn: fire@244 --> | 244 | id→timer；assert存在、先删除记录再调用callback，允许callback排新timer。 |
| `timer.restore` <!-- source-fn: restore@251 --> | 251 | 无→void；恢复global原setTimeout/clearTimeout。 |
| `withEndTime`（嵌套） <!-- source-fn: withEndTime@354 --> | 354 | endTime→market；为刷新窗口用例统一创建单outcome时间样本。 |

### 具名属性上的请求替身
这些箭头赋值不是app生产函数，但每次替换独立影响所在用例；错误通常通过deferred或response进入app的catch。

| 函数 | 行号 | 输入 → 输出；具体场景 |
|---|---:|---|
| `global.fetch` <!-- source-fn: fetch@288 --> | 288 | 任意→Promise<response>；超时前先返回可信1号资产，使旧深度确实存在。 |
| `global.fetch` <!-- source-fn: fetch@291 --> | 291 | path、signal→Promise；监听abort一次并reject deferred，按headers/body阶段把阻塞放在fetch或json。 |
| 阻塞响应 `json` <!-- source-fn: json@295 --> | 295 | 无→deferred Promise；模拟HTTP头已到而正文永不完成，abort触发拒绝。 |
| `global.fetch` <!-- source-fn: fetch@310 --> | 310 | 任意→Promise<response>；返回after-timeout marker，验证自动重试恢复。 |
| `global.fetch` <!-- source-fn: fetch@540 --> | 540 | 任意→Promise；计数并shift预备deferred，证明多次refresh仅一个请求。 |
| `global.fetch` <!-- source-fn: fetch@597 --> | 597 | url→Promise<response>；计数并按asset-a/asset-b返回检查结果，用于timer代次切换。 |
| `global.fetch` <!-- source-fn: fetch@629 --> | 629 | 任意→Promise<response>；预热retired资产可信inspection。 |
| `global.fetch` <!-- source-fn: fetch@647 --> | 647 | url→Promise；记录路径，catalog延迟返回、health即时成功，其余返回LIVE检查，用于验证恢复顺序。 |
| `global.fetch` <!-- source-fn: fetch@694 --> | 694 | 任意→Promise；按initialA/staleA/currentB顺序弹出受控请求。 |
| `global.fetch` <!-- source-fn: fetch@732 --> | 732 | 任意→Promise<response>；先完成A-MARKER以建立旧视图。 |
| `global.fetch` <!-- source-fn: fetch@738 --> | 738 | 任意→Promise；顺次弹出迟到A错误与当前B结果。 |
| `global.fetch` <!-- source-fn: fetch@774 --> | 774 | url→Promise<response>；记录请求，catalog返回新拓扑，其余返回b1检查。 |

### 匿名钩子与每个匿名 test 回归
匿名callback按测试名称列出，不虚构具名source-fn。`beforeEach`（258）重置state、安装DOM并删除fetch；`afterEach`（264）取消comparison timer、删fetch。局部`t.after`及finally恢复fake timer，Promise/setImmediate仅让异步响应队列落地。

| test 名称 | 行号 | 验证内容与失败含义 |
|---|---:|---|
| `request timeout clears trusted depth and retries after headers or body stall` | 269 | mock AbortSignal.timeout，断言20秒；分别卡headers与body并abort，旧可信深度、inspection、在途句柄清空，显示UNAVAILABLE，再手动触发10ms timer恢复EXACT。证明正文超时也不能保留旧簿。 |
| `canonicalizes the real opposite-order REST book without Number coercion or mutation` | 322 | 使用跨crate fixture验证最优ask0.51/bid0.5、20档与卖档显示方向，原数组不改；构造镜像远端数量差异仍不改变top，并以18位邻近小数证明非Number比较。 |
| `uses the fast cadence only inside the future two-hour window` | 352 | 断言未来1ms与恰2小时用10ms，已结束/恰现在/超过2小时1ms/无效或缺时间均2000ms。 |
| `sorts event groups and markets by end time without mutating the catalog` | 387 | 构造同时间、同slug不同condition、缺失及坏时间，检查排序和selection保留/回退；DOM事件分组及组内市场顺序正确，源catalog结构不变。 |
| `retained depth renders only for a Synced, validator-trusted snapshot` | 458 | Dirty/Pending/Resyncing和Synced不可信都不能取镜像；REST也须trusted。实际渲染隐藏retained价格而raw仍含其值，证明展示门控与诊断保留分开。 |
| `slow comparison polling stays single-flight and schedules only after settle` | 522 | 多个refresh共享首个慢请求，在途无timer；settle后仅一个10ms timer，fire后仍合并请求且第二结果替换marker。 |
| `selection changes cancel the old generation timer` | 575 | A近到期10ms切B远期2000ms，generation加1且只留一个新timer；手工执行旧callback不能多发请求或改B的timer。 |
| `visibility resume reconciles catalog before one immediate comparison` | 620 | 隐藏撤timer，恢复时catalog未完成不得查资产；新catalog退役旧选择后只查一次live资产，展示LIVE并排10ms，下次隐藏再次撤timer。 |
| `A success to B error clears synchronously and ignores a late A success` | 683 | A成功后发A慢请求并切B，立即清旧指标/簿/raw设LOADING；迟到A成功无效，B错误最终UNAVAILABLE且不残留A内容。 |
| `a late A error cannot overwrite the current B inspection` | 725 | 切B后迟到A错误不改变B的LOADING或原因，B成功后只展示B-MARKER。 |
| `catalog rollover reselects a live asset and renders event, market, and outcome topology` | 754 | 旧资产退役，两个市场共享event、合计5个outcome；按end_time先选beta的b1，DOM一个event组/两个市场/五按钮，发b1比较而不访问retired。 |

## 阅读与验证提示
命令：`node --test crates/pm-dashboard/tests/app.test.cjs`。假DOM不解析innerHTML、不分发事件，不验证真实CSS/CSP或浏览器布局；假fetch超时通过手动abort模拟，不测真实网络计时。测试中含非数字资产名，只是前端替身，不意味着后端数字id路由接受这些名称。
