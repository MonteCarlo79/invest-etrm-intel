---
note_type: agent_memory
agent: strategist
exported: 2026-12-04
exported_ids: [6, 8, 9, 10, 16, 19, 20, 22, 25, 31, 34, 36, 44, 46, 48, 11, 18, 21, 24, 33, 35, 37, 45, 7, 17, 23, 26, 32, 38, 47, 50, 51]
---

# Strategist（策略分析师） — 审核后的长期记忆

> 从对话中自动提取、经主人审核。可直接修改、删除或新增条目；提交到仓库后随应用镜像生效。
> 删除的条目不会再从数据库注入；导出之后新学到的记忆仍从数据库注入，直到下次导出。

## market_view

- **上海外来电省间价差**：省间外送至上海的电力午间（10:00-15:00）均价可低至¥0.084-0.287/kWh，比上海市内现货价低30%-80%，主要来自浙江、安徽、四川等省份。  <!-- mem:#6 -->
- **上海外来电主力来源**：浙江是上海最大的外来电源供应方，电量份额达29%-84%，但西南（四川）和中部（安徽）在水电丰期价格最低。  <!-- mem:#8 -->
- **山东储能套利价差结构**：山东现货市场日内价差最高1.4¥/kWh，典型价差0.5-0.6¥/kWh，3-4月负价频发（-0.08~-0.10¥/kWh），峰值价格多次突破1.0¥/kWh，峰谷价差结构性扩大。  <!-- mem:#9 -->
- **光伏装机与储能需求驱动**：山东光伏装机2024-2025年增长25%至9485万kW，风光合计装机占比提升至48.6%，大规模间歇式电源产生的中午低谷-晚高峰价差是储能套利的根本驱动力。  <!-- mem:#10 -->
- **集中式光伏投资核心指标**：投资可行性关键由光伏时段电价、消纳率、年利用小时数和负价风险决定，不应看全日均价。  <!-- mem:#16 -->
- **水光互补地域优势**：云贵等丰水地区光伏出力时段电价能被水电释放支撑，枯水期价格进一步上行，具备天然对冲机制。  <!-- mem:#19 -->
- **Summer hydropower surplus dwarfs load growth**：Southwest hydropower (Sichuan+Yunnan) seasonal output increase of 40-80 GW vastly exceeds Shanghai summer load increment of 5-15 GW, making transmission capacity and cross-province settlement mechanisms the true constraints, not generation.  <!-- mem:#20 -->
- **Sichuan water pricing signals summer surplus**：Summer spot prices at Sichuan sending end (¥0.084-0.20/kWh) versus winter (¥0.26-0.35/kWh) demonstrate structural oversupply during monsoon season despite Shanghai's nominal peak demand.  <!-- mem:#22 -->
- **上海受端电力来源结构**：上海省间现货市场中浙江份额最高（可达87%），四川其次（冬季枯水期34-62%），湖北虽有三峡但不在现货市场中直接向沪大规模供电。  <!-- mem:#25 -->
- **Shanghai premium pricing in inter-regional contracts**：Shanghai commands the highest landing prices (451–469 CNY/MWh) across all destinations, making it a priority destination for high-value dispatch optimization.  <!-- mem:#31 -->
- **Quota-settled vs. market-cleared volume segmentation**：North China→Jiangsu includes 246 TWh of quota-settled thermal/renewable bundles at 0 CNY/MWh, distinct from 65 TWh of market-cleared transactions at 469 CNY/MWh.  <!-- mem:#34 -->
- **Structural blind spot in Chinese power data**：State-planned (国家计划) power allocations are not reflected in spot market data, limiting visibility into total power movement.  <!-- mem:#36 -->
- **Electricity price volatility drives hedging demand in China**：Intraday spreads exceeding 75× (¥0.014–¥1.060/kWh) and RT price spikes to ¥1.789/kWh in Guangdong create acute unhedged cost risk for AI infrastructure operators and drive institutional demand for electricity derivatives.  <!-- mem:#44 -->
- **Green electricity + computing power convergence is operational**：Shandong and Qinghai power exchanges are already implementing bundled green certificate-electricity trading explicitly targeting data centre operators, establishing institutional foundations for computing-power-linked electricity futures.  <!-- mem:#46 -->
- **China's electricity futures window is 2026–2028**：First-mover advantage in exchange-listed electricity derivatives is open but closing; regulatory alignment between NDRC/NEA, CSRC, and CBIRC is the critical path dependency.  <!-- mem:#48 -->

## methodology

- **储能投资风险评估框架**：评估储能投资需关注：①装机竞争对价差的压低效应；②政策补贴/容量租赁机制的变化；③实际可调度时段与理论充放电次数的偏差；④不同季节（春秋vs夏冬）的价差异质性。  <!-- mem:#11 -->
- **高渗透省份评估方法**：西北>40%渗透率省份应避免，因春季光伏出力时段价格可跌至¥0.04–0.10/kWh，新项目IRR难以覆盖资本成本。  <!-- mem:#18 -->
- **Compare seasonal capacity deltas not absolute values**：When assessing supply-demand balance for seasonal demand spikes, analyze the seasonal swing in generation capacity (e.g., hydro dryness-to-wetness differential) against the seasonal demand increment, not total installed base.  <!-- mem:#21 -->
- **省间现货vs国家计划分配**：特高压输电的大宗电力（如三峡）通常走国家计划/长期合同通道，不体现在省间现货市场数据中；省间现货反映的是实时余量交易。  <!-- mem:#24 -->
- **Corridor-specific network loss impact on pricing**：Corridor selection (e.g., Xitai DC vs. Yanhuai DC) materially affects landed prices for identical source-destination pairs through differential network loss adjustments.  <!-- mem:#33 -->
- **Data tool inventory for Chinese power markets**：Agent has structured tools for spot prices, interprov flows, market summaries, fundamentals, and Inner Mongolia BESS P&L, but lacks line-level UHVDC data, capacity auction results, and state-planned allocations.  <!-- mem:#35 -->
- **Knowledge base dependency for grid code details**：Technical specs like BESS frequency regulation requirements, auxiliary service compensation standards, and green certificate bundling rules depend entirely on ingested reference documents rather than structured tools.  <!-- mem:#37 -->
- **Provincial DA-RT spreads reveal market structure anomalies**：Persistent day-ahead minus real-time price spreads (e.g., −¥0.119 in Guangdong, −¥0.003 in Zhejiang) signal systematic intraday imbalances suitable for arbitrage via short-dated futures or options.  <!-- mem:#45 -->

## preference

- **上海电价数据关注维度**：用户关注上海市内现货价与省间外送价的对比分析，重视分时段和分送端省份的细粒度价格差异。  <!-- mem:#7 -->
- **优先评估的省份特征**：光伏容量占比<30%、午间现货价¥0.25–0.45/kWh、负价率接近零、无强制配储要求的省份。  <!-- mem:#17 -->
- **Prioritize transmission bottlenecks over capacity**：For China's east-west power flows, focus analysis on UHVDC corridor utilization (e.g., Sichuan-East corridor at ~25 GW) and inter-provincial settlement rules rather than installed capacity forecasts.  <!-- mem:#23 -->
- **数据来源优先级**：省间现货交易数据和国家计划分配数据须分开分析；单看现货数据可能遗漏特高压计划送电的关键信息。  <!-- mem:#26 -->
- **Green power premium monetization strategy**：Green electricity consistently earns 20–80 CNY/MWh premiums over standard transactions on identical corridors, creating strong incentive for green certificate bundling.  <!-- mem:#32 -->
- **Transparency about data limitations**：Agent prioritizes explicitly stating what is not known (provincial coverage gaps, imbalance settlement formulas, competitive bidding outcomes) rather than speculating.  <!-- mem:#38 -->
- **Basis swap structure preferred over nodal LMP futures**：West-East electricity basis (Xinjiang to Zhejiang) averages ¥0.20–¥0.30/kWh with structural stability, enabling standardized basis swap contracts without requiring full nodal LMP pricing reform.  <!-- mem:#47 -->

## province_note

- **宁夏 — 宁夏电力装机、储能现状与规划及调峰调频需求分析**：【供需格局】宁夏新能源渗透率极高（风光装机5732万kW vs最大负荷1765万kW，装机/负荷比>3倍），午间光伏大发形成深度反调峰（净负荷-2900万kW），傍晚急剧转为缺口（1665万kW），鸭曲线极为突出，是全国鸭曲线最深地区之一。

【价格时段判断】午间（11:00-14:00）电力严重过剩，现货价格极低甚至负电价概率高；傍晚（17:00-20:00）负荷高峰+新能源出力骤降，价差空间大，储能放电收益集中于此时段。冬季夜间低谷（谷值710万kW）与高峰（1710万kW）峰谷差1000万kW，调峰压力年内最大。

【外送能力重要性】宁夏是重要电力外送省份，午间盈余2900万kW需外送消纳，特高压通道利用率与外送电价直接影响系统平衡；储能充电时段的电价水平受外送能力约束。

【2030年变化趋势】新能源装机目标≥10000万kW（较2025年翻近一倍），最大负荷2600万kW，净负荷峰谷差将进一步扩大，价差收益空间预计持续扩大，但同期储能装机目标20-30GW同步扩张，竞争加剧。  <!-- mem:#50 -->
- **辽宁 — 辽宁电力市场调研报告_辽宁_2026-09-14**：【价格制度断点】2026年1月起出清下限从0降至-100元/兆瓦时，同一过剩现象由「零价」转为「负价」，负价占比从0升至10.1%~62.8%，集中于午间09:00—15:00光伏大发时段。【价格水平】全期（2025-01至2026-08）实时均价244.39元/兆瓦时；2026年2月最低仅39.29元/兆瓦时。【时段形态】午间深谷（光伏+过剩）vs晚高峰（18—19时）尖峰，「午谷晚峰」格局清晰。【中长期溢价】年度加权均价302.66元/兆瓦时，高于月度均价271.60约31元/兆瓦时，存在显著年度锁价溢价。【供需格局】2026年上半年供需整体充裕，月度电力裕度628~1103万千瓦；2026年上半年最大负荷4333万千瓦（1月21日09时）。【风光竞争】风电装机2533.86万千瓦为第二大电源，新能源合计占装机45.65%，发电量占30.97%，限电压力持续存在（风电限电率10.6%~23.3%，光伏2026年升至3.45%~17.02%）。  <!-- mem:#51 -->
