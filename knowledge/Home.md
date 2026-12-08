---
note_type: home
tags: [home]
---

# 第二大脑 · Home

投资—交易—资产智能系统的长期知识库。原则：**LLM 起草，主人审核，审核过的才算知识**。Hermes 和各 Agent 读取这里的笔记作答。

## 市场档案（按省）
- [[provinces/_index|省份档案总览]] — 每省一份活档案：数据快照 + Q1–Q16 主题事实 + 开放问题
- [[provinces/省份档案.base|档案表格视图]] — 按省份、更新日期排序
- 周日 19:00 Hermes 生成草稿 → `provinces/_drafts/`；飞书回复「采纳 <省>」生效，旧版进 `provinces/_archive/`
- 飞书「记一下：…」的现场情报自动写入对应省份档案的「现场情报」一节（标注未核实）

## 自动更新（Hermes 每日 / 每周写入）
- **每日入库**：`daily/` — 每晚约 02:40 生成《<日期>-入库》摘要，列出当天新进知识库的文件（最新：[[daily/2026-12-08-入库]]）
- **来源笔记**：`sources/<年>/<月>/` — 每篇新入库文档一则笔记（摘要 + 原文出处），同样每晚生成
- **市场与机会周报**：`briefs/` — 每周一 08:20（最新：[[briefs/2026-W49-市场与机会周报]]）
- **认知草稿**：`认知/_drafts/` — 每周日 20:30 汇总本周新认知，待审核（最新：[[认知/_drafts/2026-W49]]）
- **电网分区**：`zones/` — 各省网架图解读与储能可行性（待审核）：[[zones/冀北-电网分区|冀北]] · [[zones/宁夏-电网分区|宁夏]]
- **投资假设**：[[investment/投资假设]] — 测算用的投资假设（沿用代码现值，待主人修订）
- **收件箱**：`inbox/` — 转发给 Hermes 的零散笔记，待整理
- **整理守则**：[[librarian/守则]] — 告诉 Hermes 夜间整理时关注什么（省份、主题、数据类型），可直接编辑

## 跨省对比
- [[topics/_index|跨省主题总览]] — 16 个主题，每个一张 27 省对比表
- [[topics/数据总览|27 省数据总览]] — 近 30 天价格、价差、理论收益、捕获率（数据库直出）
- [[topics/136机制竞价结果|136 机制竞价结果]] — 各省各批次出清与竞价通告（Hermes 每日自动收录）
- [[topics/储能容量电价|新型储能容量电价]] — 各省容量补偿标准、顶峰时长、4h 等效补偿

## 操作手册（已审核 2026-12-04）
- [[playbooks/数据口径与陷阱|数据口径与陷阱]] — 单位、时区、空值、坏源、结算符号：写分析前必读
- [[playbooks/储能投资评估框架|储能投资评估框架]] — 收益口径、预测模型、收入叠加、门槛与筛选
- [[playbooks/蒙西资产运营手册|蒙西资产运营手册]] — 名册、每日节奏、交通灯、结算与归因

## 方法与框架
- [[research/province_research_framework|省份调研主线框架（Q1–Q16）]]
- [[research/anhui_2026-10_pack|安徽调研资料包 2026-10]]
- [[knowledge_intelligence_architecture|知识智能架构]]

## 资产与交易（蒙西）
- [[mengxi/bess_node_registry|蒙西储能节点登记]] · [[mengxi/bess_asset_registry_draft|资产登记草稿]]
- [[mengxi/cap_payment_list|容量补偿名单]] · [[mengxi/substation_capacity|变电站容量]]
- [[mengxi/zerocarbon46_settlement_model|零碳46结算模型]] · [[mengxi_trading_ops|蒙西交易运营]]

## 跨区通道
- 见 `interconnectors/` 文件夹

## 现货日报（交易所日报自动生成）
- [[spot_market/04_indices/index|日报索引]] — 860 篇，`spot_market/01_daily_reports/`
- 主题笔记：`spot_market/03_concepts/`

## Agent 长期记忆（审核后随应用生效）
- [[agents/strategist|Strategist 策略分析师]] · [[agents/quant|Quant 量化分析师]] · [[agents/trader|Trader 蒙西交易员]]
- 修改/删除/新增条目 → 提交到仓库 → 下次部署后 Agent 使用；删除的条目不再从数据库注入

## Hermes
- 长期记忆（主人审核）：[[hermes/memory/approved_insights|approved_insights]] — 周日 20:00 学习摘要，回复「记住 12 15」/「忘记 13」
- 积压待审：[[hermes/memory/待审要点_积压|154 条从未审核的要点]] — 同样用「记住 / 忘记 + 编号」处理
- 每日简报：`hermes/briefings/`
- 待审收件箱：`hermes/inbox/`（未审核，Agent 不读取）

## 使用方式
- ⌘O 按名称打开；⌘⇧F 全库搜索（试试 `⚠️待核实`、`知识库未覆盖`）
- 在任意笔记里直接修改即可，OneDrive 同步，Hermes 15 分钟内读到新版
- 开发交接记录（handoff_*）在库根目录，仅作历史参考
