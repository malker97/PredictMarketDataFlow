# `crates/pm-dashboard/static/styles.css`

源码：[styles.css](../../../../../crates/pm-dashboard/static/styles.css)；基线 `c676e9e`。

## 职责与关联
控制台暗色布局与状态视觉样式，由index.html同源link加载，main.rs编译嵌入后提供/styles.css。app.js动态添加verdict、loading、active、book-unavailable等类及--depth变量；本文件不拉数据、不做可信判定。

## 主要类型与约束
- :root定义背景/面板/边线/文字及蓝青绿黄红紫调色变量，使用系统字体回退；body径向背景，统一border-box，hidden用!important彻底隐藏。
- topbar高度64px、sticky且z-index=5；shell桌面340px目录栏+可收缩workspace，高度扣除topbar，rail/catalog与workspace各自滚动。
- event-group/event-label/market-slug/market-label/outcome-button区分拓扑，active按钮突出选择；长slug省略，完整asset-meta允许任意换行。搜索focus-within有边线和光晕。
- pill.good/bad以绿/红显示健康；verdict.exact绿，reference_stale/race_inconclusive/view_dirty黄，view_stale/unavailable橙，drift红并光晕。颜色来自类名，不证明后端状态真实。
- metrics桌面四列；books两列，每簿表头及level两列price/size，ask红bid绿；level::after宽度取脚本--depth。空簿与unavailable采用不同文字样式。
- toggle通过隐藏原input及相邻span呈现滑块；diagnostics pre横向滚动并限高420px；loading整体opacity=.55，仅视觉变化，不负责清旧数据。
- radar有同心环与sweep关键帧3秒匀速循环旋转；这是CSS动画规则，不是JS函数。
- ≤900px：目录280px、指标两列、簿单列。≤680px：shell改块布局、rail 42vh、workspace最小58vh，隐藏时钟，verdict移到标题下。

## 函数逐项说明
本文件无具名函数。CSS伪元素、var()/渐变与@keyframes不按源码具名函数计算；动画仅改变transform，不触发网络或状态迁移。

## 阅读与验证提示
结合index.html与app.js核对选择器、verdict小写类和--depth生产者。Node单元测试不计算CSS，需浏览器另核对900/680px断点、长文本与深度条；本任务不运行服务或部署脚本。
