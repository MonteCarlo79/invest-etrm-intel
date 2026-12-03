---
note_type: agent_memory
agent: quant
exported: 2026-12-04
exported_ids: [3, 4, 15, 42, 5, 12, 14, 40, 41, 43, 49, 52, 1, 2, 13, 39]
---

# Quant（量化分析师） — 审核后的长期记忆

> 从对话中自动提取、经主人审核。可直接修改、删除或新增条目；提交到仓库后随应用镜像生效。
> 删除的条目不会再从数据库注入；导出之后新学到的记忆仍从数据库注入，直到下次导出。

## investment_thesis

- **辽宁、河北南网储能投资机会**：辽宁和河北南网4小时储能下半年收益突破20万元/MWh/年，同比上升约47-49%，显示下半年投资价值提升  <!-- mem:#3 -->
- **新疆储能价值翻倍增长**：新疆4小时储能下半年收益同比增长90.4%（从43,049升至82,016元/MWh/年），虽然基数较低但增长潜力值得关注  <!-- mem:#4 -->
- **Need for Debt/Leverage Sensitivity Analysis**：Equity IRR highly sensitive to revenue changes under high leverage. Conservative all-equity baseline needed to isolate true project economics from financing effects  <!-- mem:#15 -->
- **Borderline provinces may cross IRR threshold with subsidies**：Provinces currently below 6.5% IRR target (e.g., Guizhou, Hubei, Gansu) could become viable if frequency regulation and capacity compensation are factored in. Requires province-specific policy assumptions.  <!-- mem:#42 -->

## market_view

- **2025年下半年储能市场分化加剧**：下半年各省储能收益呈现明显分化：东北（辽宁、吉林）、华北（河北南网）上升，而山东、贵州、黑龙江等传统强省下滑  <!-- mem:#5 -->

## methodology

- **Energy Storage IRR Calculation Parameters**：Default assumptions: 500 ¥/kWh capex, 30% equity (70% debt), 5.5% loan rate, 10yr term, 15yr project life, 2% annual degradation, 24,000 ¥/MW/yr O&M  <!-- mem:#12 -->
- **Conservative IRR Retest Parameters**：Alternative conservative scenario: 600 ¥/kWh capex, 100% equity financing, actual OLS revenue basis (not theoretical)  <!-- mem:#14 -->
- **Three core tools lack auxiliary service data**：get_bess_economics, get_dispatch_detail, and get_irr_estimate use only real-time spot market prices and dispatch optimization. Do not include AGC/frequency regulation income or capacity payments in any calculation.  <!-- mem:#40 -->
- **Subsidy parameter available for sensitivity**：get_irr_estimate has subsidy_per_mwh parameter (元/MWh) that can approximate ancillary service revenues. Can model scenarios at 50/100/150 元/MWh to test margin provinces (Guizhou, Hubei, Gansu).  <!-- mem:#41 -->
- **Need market structure assumptions for realistic modeling**：To close analysis gap, require either: (1) user-provided ancillary service rates by province, or (2) permission to run 50/100/150 元/MWh scenario bands across all provinces for comprehensive sensitivity.  <!-- mem:#43 -->

## province_note

- **宁夏 — 宁夏电力装机、储能现状与规划及调峰调频需求分析**：【储能需求体量】2025年系统调峰缺口480万kW（4.8GW），2030年扩大至950万kW（9.5GW），为储能核心任务，且为日内长时间尺度电量约束型需求，以4h为主配置。二次调频AGC需求为最大负荷1%-2%（2025年：17.65-35.3万kW；2030年：26-52万kW），可与调峰功率复用，无需单独预留。一次调频以火电为主，储能仅做裕量快速补充，非主要收益来源。

【鸭曲线/净负荷分析】夏季典型晴天净负荷峰谷差高达4565万kW（45.65GW），午间盈余2900万kW需充电/外送，傍晚缺口1665万kW需放电，对4h及以上储能配置强需求。

【在库项目竞争格局】在库项目19.93GW vs规划缺口11.46GW，在库容量/规划缺口=1.45倍，备案总量/规划缺口=2.31倍，竞争激烈，仅清单内项目可申报容量电价和并网接入。

【网架约束】规划缺口11.46GW中仅5.1GW可直接接入，6.35GW需网架升级，是项目落地的硬约束，站点空间分布不均匀加剧风险。

【时长结构】主流4h，部分6h/8h长时储能受鼓励；自治区独立储能规划以4h为主，长时储能作为补充但非主体。  <!-- mem:#49 -->
- **辽宁 — 辽宁电力市场调研报告_辽宁_2026-09-14**：【理论价差区间】4h口径月均202.56~684.33元/兆瓦时，2h口径233.74~746.60元/兆瓦时（全窗口2025-01至2026-08）；2h>4h，短时长聚焦高价值窗口效果更优。最低月：2026年2月（4h=202.56、2h=233.74），对应均价39.29元/兆瓦时。最高值约2026年3月（2h=576.83）。【价差方法论】采用规范V1.4第6节：放电侧取最高价点，充电侧取最低价点，4h=24点/侧，2h=16点/侧，不要求连续，全部月份负价差日=0。不使用当日极差，不代表可实现套利收益。【风光捕获率结构性折价】光伏出力集中09—13时，与11—14时最低价段重叠，分时相关系数-0.451；风电出力全天平坦，夜间午间两低价段均满发，系数+0.458，但夜间低价拉低整体捕获率。储能若能在午间低价时段充电、晚峰放电，可捕获该价差。【四费负担】充电侧合计费用约0.388元/千瓦时（单一制1—10千伏，2026-09），其中系统运行费0.106884元/千瓦时占比最大（核电差价结算+新能源机制电价差价合计77.6%）；放电侧输配电费退减；四费对净收益影响显著，需从价差中扣除充放电侧净费用。【调频市场】调频月度补偿总额及储能分项补偿未取得权威数据，无法量化；储能已纳入调频单元，可参与辅助服务（调频）市场。【容量补偿】机制仍为征求意见稿阶段（发改价格〔2026〕114号，2026-06-02），新型储能适用「新业态政策体系」口径，尚无落地费率。【装机不确定性】独立储能已投运规模未取得权威口径（「65.25万千瓦」待核，「210万千瓦」与计划53.1万千瓦新增严重矛盾），竞争格局参数存在较大不确定性。  <!-- mem:#52 -->

## red_flag

- **山东储能收益大幅下滑**：山东4小时储能下半年理论收益较上半年下滑63.3%（从177,111降至64,992元/MWh/年），2小时时长跌幅61.4%，需要警惕投资价值  <!-- mem:#1 -->
- **海南储能收益断崖式下跌**：海南4小时储能下半年收益下滑61.3%，2小时时长跌64.0%，原因为下半年拆分为新的市场区域且数据覆盖期较短（121天）  <!-- mem:#2 -->
- **Theoretical IRR Inflation Risk**：High leverage (70% debt) + theoretical perfect-foresight revenue creates dual optimism bias. 57-70% IRR likely overstates true achievable returns significantly  <!-- mem:#13 -->
- **BESS analysis excludes ancillary service revenues**：Current IRR/NPV calculations cover only electricity arbitrage (40-60% of revenue). Missing: frequency regulation (15-30%), capacity compensation (10-20%), reserve services (5-10%). Actual returns likely underestimated.  <!-- mem:#39 -->
