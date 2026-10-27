# `crates/pm-dashboard/static/index.html`

源码：[index.html](../../../../../crates/pm-dashboard/static/index.html)；基线 `c676e9e`。

## 职责与关联
英文静态控制台DOM骨架，由main.rs include_str嵌入并响应GET /。根路径引用/styles.css及defer /app.js；页面不内联脚本/样式，匹配后端同源CSP。

## 主要类型与约束
- 文档lang=en、UTF-8、viewport响应式；topbar含source/health-pill/clock，初始为未知/connecting。
- rail含refresh按钮（aria-label）、search输入、带aria-label的catalog nav与默认hidden的catalog-error；动态event/market/outcome按钮由app.js填入。
- workspace初始显示empty；inspection默认hidden，其event-slug/question/asset-meta由选择更新。verdict内small/strong结构是脚本querySelector("strong")依赖。
- reason-row、metrics、full-depth开关、mirror-book/rest-book及两个stamp是检查渲染锚点；raw位于details/pre，显示原始诊断文本，可能包含不被信任而不绘制的簿。
- HTML自身不具备认证、数据请求或可信性判断；“ground truth”展示文案不替代validator信任门控。

## 函数逐项说明
本文件无具名函数。脚本defer保证DOM解析后执行，点击/轮询等行为均见app.js。

## 阅读与验证提示
`node --test crates/pm-dashboard/tests/app.test.cjs`覆盖脚本依赖的id与部分渲染行为，但假DOM由测试另行构造，不自动证明HTML锚点永远一致。布局及键盘可访问性需浏览器另验；不需要运行运维脚本。
