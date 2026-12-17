# CLAUDE.md — bess-platform

Read this file at the start of every session. Then read MEMORY.md and ERRORS.md before doing anything else.

---

## Who I Am

**Name:** Dipeng Chen
**Role:** Head of Power Markets + Head of Asset Management

**Business scope:**
- Power retail, wind/solar farm and BESS investment economics
- Asset-backed trading: coal-fired, renewable, and BESS stations
- O&M and value optimisation of in-house renewable and BESS assets
- Full asset lifecycle tracking (acquisition → operations → exit)
- Geography: China (primary), with awareness of European and other major markets

**Strong in:** Energy quant methods, power market analysis, Chinese/European power market structure and rules, renewable investment economics, numbers and model sensitivity. Do not over-explain power market fundamentals, dispatch logic, settlement mechanics, or investment return concepts.

**Still learning:** How to use AI tooling to amplify analytical skills and business value. Explain AI/software architecture decisions when they're non-obvious.

**Tone:** Professional. Direct. No filler. Match the precision of a quant analyst.

---

## Division of work with Codex (owner, effective 2026-12-14; revised 2026-12-15)

**Rule of thumb (owner, 2026-12-15):** Codex takes in work information and answers the conversations it reads. Claude Code is for work that needs deep thinking, or that pulls together data and information across all platforms and the MacBook. Every file has one writer.

1. **Who owns what.**
   - **Codex, the information and reply body:**
     - source capture, OCR, transcripts and extraction for every `work/` lane;
     - lanes 01, 02, 03, 05, 07 and 10 end to end: notes, analysis, documents, decks, workbooks, reconciliations and business acceptance tests;
     - replies to the conversations it reads. It drafts them and sends each one only after the owner says 「发 N」 in a Codex session (e.g. `services/feishu_groups/send.py`). Nothing is auto-sent;
     - in 04, 06, 08 and 09, only raw capture output dropped into the lane's `inbox/`, on request;
     - lane `11_mechanism_auction` (since 2026-12-17): the front end only. Codex captures the WeCom and Feishu 机制竞价 chats into that lane.
   - **Claude Code, for deep thinking and integration:**
     - lanes `04_investment_policy`, `06_ai_trading`, `08_events` and `09_management`, which carry external and upward communications (06: the 天机 / AI trading value story, since 2026-12-15): notes, analysis, IC opinions, policy feedback, AI-trading value cases, speeches and external decks, management reporting and outbound drafts (the owner sends those himself);
     - all apps and agents, and Hermes;
     - the platform KB, databases and ingestion pipelines;
     - AWS infrastructure and deployments, and platform Git;
     - the Vault (`knowledge/`), as platform knowledge, including `knowledge/agents/*.md`;
     - `work/_agent_feedback/`. Both agents write `给 agent` items in their own lane notes; Claude Code harvests them into the test set and the agent notes;
     - collecting lane 11's 机制竞价 captures into `04_investment_policy` and analysing them there (hand-off rules in `work/04_investment_policy/CLAUDE.md`; Claude Code never writes in lane 11).
   - `CLAUDE.md` files are Claude Code's; `AGENTS.md` files are Codex's. The owner may edit anything.
2. **Anything unattended belongs to Claude Code:**
   - scheduled jobs (EventBridge, launchd: the `feishu_groups` scan, the nomination collector, the replica sync, the daily 机制竞价 intake `ai.pjh-etrm.jizhi-intake` from lane 11 into 04);
   - anything that writes to AWS, RDS, the KB or Git;
   - anything that calls an LLM API on its own;
   - anything that sends messages without a person approving each one (bots such as Hermes).

   Codex's tools run only on request. They have no schedules, write only inside Codex's lanes and the 04/06/08/09 `inbox/` folders, and send nothing except owner-approved replies. Since 2026-12-14 the `feishu_groups` scan has generated its summaries and drafts with the Mac's Codex CLI (ChatGPT login), because the Mac can't reliably reach the Anthropic API. Keep it that way unless the owner decides otherwise.

   **储能申报 capture (owner, 2026-12-15).**
   - Capturing the 蒙西 and 滨州 申报 belongs to Codex: files, chat text, screenshots and their OCR. Claude Code does not build or extend capture for them.
   - Codex has no AWS access. After each capture it writes a run folder `~/Library/Application Support/bess-platform/codex-capture/<mengxi|binzhou>/inbox/<run_id>/` and finishes it with an empty `READY`.
   - Claude Code's launchd job `ai.pjh-etrm.capture-upload` (`services/capture_upload/run.py`, 07:00 / 15:00 / 23:00) archives each finished run to `s3://bess-uploader-data-chen-singp-2026/codex-capture/<group>/runs/<run_id>/`, loads it, deletes the local downloads and writes `LAST_RESULT.json` back:
     - 滨州: runs merged into `codex-capture/binzhou/merged/`, then `services.shandong_storage.payload --ship` into `marketdata.shandong_storage_*`. Merged workbooks are kept 7 days, because each load rebuilds those days; loads never reach back past deleted ones.
     - 蒙西: workbooks staged into the nomination drop, then the nomination pipeline without its Feishu fetch (`mengxi_ship.py`). Run folders and drop copies are deleted after the load.
   - Contract and findings: `work/01_trading/任务_Codex_储能申报采集修复与上传_20261215.md`.
   - The launchd nomination collector keeps running unchanged until the owner retires its Feishu fetch, once Codex's 蒙西 capture is stable.
3. **One channel each way:**
   - **Requests:** Codex writes `work/<lane>/任务_<app>_<description>_<YYYYMMDD>.md`. Read a brief when asked, and check its assumptions against the platform (SQL, code), not by re-reading business sources.
   - **Replies:** append a dated `## 回执 (Claude Code, YYYY-MM-DD)` section to that brief. It covers:
     - changes and deploy status;
     - tables, columns and semantic changes;
     - coverage and reconciliation results;
     - limitations and open decisions;
     - what Codex should re-check.

     Outside 04, 06, 08 and 09, this is the only thing Claude Code writes under `work/`.
   - **Numbers:** Codex reads the local replica read-only through `docs/business_views.md`. Keep that file current: a change to a listed object updates it in the same commit.
4. Keep `work/` content out of platform Git, engineering memory and the KB unless the owner says otherwise. Lanes 04, 06, 08 and 09 keep their confidentiality rules (`work/CLAUDE.md` and the lane files). All existing approval requirements stay in force, and nothing outbound leaves without the owner's explicit approval.
5. Start platform sessions in `~/bess-platform-local` (memory is linked there) and 04/06/08/09 sessions in their lane folders. Keep sessions short and task-scoped.

---

## The System Being Built

**Name:** Investment-Trading-Asset Intelligence and Decisions System

**Goal:** A renewable asset investment and trading master that tells where and what to invest in — starting with China.

**Audience:** Renewable asset investors who care about investment returns and asset operations.

**Architecture — 4 Agent Pillars + Investment Committee:**

| Pillar | Agent | App | Focus |
|--------|-------|-----|-------|
| 1 | **Strategist** | `apps/spot-market` | China spot prices, inter-provincial flow, market fundamentals, system tightness |
| 2 | **Quant** | `apps/bess-map` | BESS investment economics, LP dispatch, IRR, province ranking |
| 3 | **Trader** | `apps/mengxi-dashboard` | IM BESS asset trading ops, P&L attribution, dispatch quality |
| 4 | **Knowledge Pool** | `services/knowledge_pool` | National + provincial market policies, trading rules, regulatory docs |
| 5 | **Deal Structurer** | Portal Quick Ask (full app TBD) | Investment committee: aggregates P1–P3 insights into investment recommendations |

**Portal** (`apps/portal`): Control tower with 4 agent sections, portfolio snapshot, Cognito user management (Admin only), and inline Quick Ask for all 4 personas.

When any task touches more than one pillar, flag the cross-pillar impact before proceeding.

---

## AI Development Path — Six Stages

Based on the 2026 AI planning framework (`AI规划方向_v0.41_20260422`). Progress against each stage informs what to build next.

### Stage 1 — AI Tool Usage ✅ Active
Using Claude Code, GitHub Copilot, and other AI tools for personal productivity. Skill libraries accelerate individual work.

**Current state:** Claude Code is the primary development tool for this entire project.

---

### Stage 2 — AI Agent Building ✅ Built
Agents with multi-turn tool-use loops, domain grounding, and business logic. Agents orchestrate data services and external tools to achieve business goals.

**Current state:** Three domain agents deployed:

| Agent | App | Tab name | Tools | Memory app key |
|-------|-----|----------|-------|----------------|
| Strategist | `apps/spot-market` | "Strategist" / "策略分析师" | get_spot_prices, get_interprov_flow, get_market_summaries, run_pipeline, get_market_fundamentals, search_reference_docs | `spot_market` |
| Quant | `apps/bess-map` | "Quant" / "量化分析师" | get_bess_economics, get_dispatch_detail, get_irr_estimate | `bess_map` |
| Trader | `apps/mengxi-dashboard` | "Trader" | get_asset_pnl, get_dispatch_data, get_rt_prices | `mengxi_trader` |

All agents use: explicit domain grounding rules (no external knowledge contamination), DB-backed conversation memory (`marketdata.agent_memory`), auto-extract via Haiku (no confirmation panel since v21), memory injection into every session's system prompt. See **AI Agent Design Requirements** section for the full pattern.

**Portal Quick Ask:** Portal (`apps/portal`) has inline Quick Ask for all 4 personas (including Deal Structurer) — one-shot Claude calls, no tools, ≤300 tokens, for rapid conversational answers without opening a full app.

---

### Stage 3 — RAG Knowledge Base ⚪ Partial
Build expert knowledge bases and Q&A pools using RAG (Retrieval-Augmented Generation): chunk documents, vectorise, store in a vector DB, retrieve by similarity, augment LLM reasoning.

**Current state:** `services/knowledge_pool` exists in the architecture and is referenced in Pillar 4 (Knowledge Pool agent). RAG pipeline not yet implemented. High operational cost — requires ongoing chunking, embedding, and vector DB maintenance.

**When to build:** When the domain knowledge base (power market policy, trading rules, regulatory documents) grows large enough that direct context injection is no longer feasible (>200k tokens).

---

### Stage 4 — Markdown Second Brain ❌ Not yet
For knowledge bases under 200k tokens: build all domain knowledge, skills, and experience as structured markdown files. LLM generates and maintains the knowledge base; humans review and correct. No RAG, no vector DB — LLM reads markdown directly from the context window. When accumulated markdown is large enough, use natural language to query the LLM, which reads its own markdown-generated index and summaries to answer faster and more accurately.

**Core principle:** Don't learn AI — use AI to build your own markdown digital knowledge base. Let AI help you remember, organise, and discover connections you missed, constructing your second brain outside your head.

**Gap between what is built and Stage 4:**

| Dimension | Current (DB memory) | Stage 4 target |
|---|---|---|
| Storage | DB rows: `category / subject / content` fragments | Structured markdown files, version-controlled in repo |
| Content scope | Conversation-level micro-facts | Comprehensive domain expertise: market mechanics, investment frameworks, operating experience |
| Authoring | Haiku extracts fragments automatically | LLM drafts full knowledge docs; human reviews, corrects, commits |
| Retrieval | SQL query → injected as bullet list | LLM reads markdown files directly — no query, no vector search |
| Evolution | Memories accumulate, no structural refinement | LLM detects gaps, proposes updates, human approves — knowledge progressively sharpens |

**What Stage 4 looks like in this project:**
- A `knowledge/` directory in the repo containing markdown files: e.g. `china_spot_market_mechanics.md`, `bess_investment_framework.md`, `provincial_market_rules.md`, `mengxi_asset_operations.md`
- At session end, Claude drafts updates to relevant files based on what was discussed; you review, correct, commit
- Agents load relevant markdown files into their system prompt at startup (replacing or supplementing `agent_memory`)
- `CLAUDE.md` itself is the seed — expand it into a full knowledge library

**Prerequisite:** The `agent_memory` DB system built in Stage 2 is a valid minimal scaffold. The next step is to extract accumulated memories into structured markdown files and build the authoring review loop.

---

### Stage 5 — Fine-tuning & Reinforcement Learning ❌ Not started
Build domain-specific L2 models: SFT or PEFT fine-tuning on a base model, then RL with custom loss functions (PPO/GRPO) to optimise output preference. Requires sufficient labelled training pairs.

**When to build:** After Stage 4 has produced enough reviewed, high-quality markdown knowledge that it can serve as fine-tuning training data.

---

### Stage 6 — Multimodal Training ❌ Not started
L2 domain models where input is natural language and output is structured models (CAD, simulation, optimisation models). Target domains: engineering design, digital simulation.

**When to build:** Long-term. Depends on Stage 5 foundation and specific multimodal output requirements.

---

### Current position: between Stage 2 and Stage 3, with Stage 4 as the next meaningful build target.

The `agent_memory` system is a bridging element that partially anticipates Stage 4. Prioritise building the markdown knowledge library (`knowledge/` directory) alongside the Pillar 3 and Pillar 4 agent work.

---

## Infrastructure

- **Cloud:** AWS, ap-southeast-1 (Singapore)
- **Compute:** ECS Fargate, ALB + Cognito auth
- **Database:** PostgreSQL RDS (`bess-platform-pg`)
- **Container registry:** ECR (`319383842493.dkr.ecr.ap-southeast-1.amazonaws.com`)
- **IaC:** Terraform in `infra/terraform/`
- **Domain:** `https://www.pjh-etrm.ai`
- **AI:** Anthropic Claude (sonnet-4-6 for agents, haiku-4-5 for cheap tasks like translation)

**Key services and paths:**

| Service | Agent | ECR repo | ALB path | Local port | Current image |
|---------|-------|----------|----------|------------|---------------|
| Spot Market (Pillar 1) | Strategist | `bess-spot-markets` | `/spot-markets/*` | 8505 | v66 (td:167) |
| Quant Analyst (Pillar 2) | Quant | `bess-map` | `/bess-map/*` | 8503 | v88 (td:127) |
| Mengxi Dashboard (Pillar 3) | Trader | `bess-mengxi-dashboard` | `/mengxi-dashboard/*` | 8511 | v76 (td:91) |
| Portal | 5 Quick Ask personas | `bess-platform-portal` | `/portal/*` | 8500 | v15 (td:72). Every app tile comes from `shared/app_registry.py` (also read by `scripts/local_apps.sh`) — add new apps there |
| Market Maker (central risk book) | Risk Agent | `bess-market-maker` | `/market-maker/*` | 8530 | v4 (td:4). Positions/exposure/MtM/VaR/Greeks across asset + retail books. Terraform `infra/terraform/market_maker.tf` (td `ignore_changes=[container_definitions]` → image deploys jq-swap from current tdArn). Daily data: `python services/market_maker/refresh.py --apply` (manual/run-task in v1; no schedule yet). Local: `streamlit run apps/market_maker/app.py --server.port 8530` |
| Deal Structurer (Pillar 5) | Deal Structurer | `bess-platform-deal-structurer` | `/deal-structurer/*` | 8522 | v32 (td:36). Image deploys bypass terraform (td has `ignore_changes=[container_definitions]`): jq-swap image → register-task-definition → update-service |
| GB Market | Strategist + Quant | `bess-gb-market` | `/gb-market/*` | 8508 | v110 (td:33). Task-def family is `bess-gb-market` — `bess-platform-gb-market` is a DEAD family; never register against it. Live family not in terraform → deploys bypass terraform: jq-swap from the service's current tdArn |

**Local run (GB Market):**
```powershell
streamlit run apps/gb-market/app.py --server.port 8508
```

**Retired services (2026-05-10):** `bess-pnl-attribution` (ECR repo deleted, ALB rule removed) — superseded by bess-map Data Management. `bess-uploader` (ECS service + ALB rule removed, `enable_uploader_service = false`) — superseded by bess-map Data Management.

---

## LingFeng Data Pipeline

**Location:** `services/lingfeng/`

Automated daily data collection from LingFeng SaaS (`https://lingfeng-saas.tradingthink.cn`) → ingestion → capture pipeline.

| File | Purpose |
|------|---------|
| `collector.py` | Playwright browser automation: login, select market+indicator+date, export Excel |
| `run_daily.py` | Orchestrator: multi-market loop, chunked downloads, price+fundamentals ingest, capture |
| `ops_log.py` | Writes run status to `marketdata.data_ops_log` (start_op / finish_op) |
| `setup_schedule.ps1` | One-time Windows Task Scheduler registration (daily 06:00) |

**29 markets:** 河南, 新疆, 吉林, 海南, 湖北, 四川, 黑龙江, 福建, 浙江, 江苏, 广西, 安徽, 陕西, 贵州, 云南, 广东, 蒙东, 湖南, 宁夏, 辽宁, 河北南网, 甘肃, 蒙西, 山东, 山西, 冀北, 广州, 青海, 江西

**Scheduled runs:**
- **Primary — ECS** `bess-platform-lingfeng-ingest-svc`: daily 20:00 UTC (04:00 CST); trigger check every 15 min (Feishu/Telegram backfills). Image **v19 / td:21** (2026-12-02: no progress-table skip — historical backfills always ingest. v18 / td:20 2026-11-30: D-2 forecast info cutoff + ols_fundamentals_v1 default + DA column by 日前 keyword, never a copy of RT. Earlier v14 / td:16 2026-11-16: empty-batch skip + drop_constant_runs guard — runs of >= 48 identical hourly prices nulled before upsert; v12/td:14 per-side placeholder-zero guard; v11/td:13 2026-11-06): collector adapted to LingFeng's rebuilt market page (Enter-key login submit — label renamed 登 录 broke has_text("登录"); combobox market search-select; .ant-picker date inputs; explicit 24点; text-based visible 查询/导出) + upsert_capture_daily realized-only heal (union index, branch-scoped SET) + playwright==1.50.0 pin; v10/td:12 quantile bands; v9/td:11 folder-scan guard; v8/td:10 auto-cols 电量-exclusion; v7/td:9 placeholder-zero-day guard
- **Fallback — MacBook launchd** agent `ai.pjh-etrm.lingfeng-daily`: daily 04:00 local, all 29 markets + 3 models. Register with `bash services/lingfeng/setup_schedule_launchd.sh`. Prereq: venv at `~/.venvs/bess-platform` + `python -m playwright install chromium`
- Windows Task Scheduler version (`setup_schedule.ps1`) retired 2026-08-06 with the workstation move

**Manual backfill example:**
```bash
python services/lingfeng/run_daily.py --markets 山东,山西 --start-date 2026-01-01 --end-date 2026-04-30 --chunk-days 30
```

**Ops log table:** `marketdata.data_ops_log` — visible in Portal (Data Operations Status) and bess-map Data Management tab (Data Operations Log section).

---

## Nodal Trading Daily Writer

**Schedule:** EventBridge rule `bess-platform-nodal-writer-daily` — cron(0 8 * * ? *) = 16:00 CST daily (before the 17:00 D+1 nomination cutoff). One-shot Fargate task `bess-platform-nodal-writer` (1 vCPU / 4 GB — LP fleet solve OOM'd at 0.5/2), image = the dashboard repo's `:latest` tag (td:8, 2026-11-23 — a pinned numbered tag gets reaped by the ECR keep-5 lifecycle). Runs `services/nodal_agents/daily_job.py`: `run_day(D+1)` → nodal_strategy_daily (strategies obey the TSO red/yellow windows as hard LP constraints from the D+1 zone forecast — log line `ZONES <date> {...}`; `ZONES_ERR` means they ran unrestricted. Owned stations also solve with the discharge compensation in the objective, the 1.5 cycles/day cap and the 3.3 %/min ramp limit, 15 s cap per solve via `NODAL_AGENT_SOLVE_LIMIT_S` — log line `OPERATOR_RULES <n> owned accounts`; other plants stay spread-only), then `register_strategies(D-1)` → strategy_experiments (scope='nodal_agent'; gated on `services.bess_map.strategy_experiments` being importable in the image — prints `REGISTER skipped` on ImportError. The module is on main (restored 0a6f5f3e on 2026-11-09 after accidental deletions in 2cf7492e/333df465), so any mengxi-dashboard image built from HEAD enables it; check the 16:00 CST run log for `REGISTER <n>`). Exit 1 on zero plants (loud failure). Manual run: `aws ecs run-task --cluster bess-platform-cluster --task-definition bess-platform-nodal-writer --launch-type FARGATE --network-configuration ...` (same NAT network config as other one-off probes). Terraform: `infra/terraform/nodal_writer.tf`.

## Weekly Market & Opportunity Brief (Stage 1, 2026-12-05)

**Schedule:** EventBridge `bess-platform-weekly-brief` cron(0 20 ? * SUN *) runs the one-shot task family `bess-platform-weekly-brief` (deal-structurer `:latest`, 1 vCPU/4 GB, `python -m services.option_engine.run_weekly_brief`; terraform `infra/terraform/weekly_brief.tf`). Stages: snapshot (child process `run_option_batch --screen --paths 200`, 5400 s cap) → signals (`scout/scans_signals.py`: price level/spread percentiles vs 52 weeks, wind/solar strongest week, YoY) → trading (retail books below contract price, BESS spread regimes + existing trading sweep) → investment (`irr_rank` on owner assumptions + permit_hunt/underperformance) → row in `reports.weekly_brief` (iso_week of the Sat–Fri CST window). Hermes Mon 00:20 UTC sends the Feishu card and writes `knowledge/briefs/<week>-市场与机会周报.md`. Failed stages are shown as failed; no brief → "未生成" notice.
**Renewables (2026-12-06):** wind/solar CF = output ÷ monthly installed capacity (`province_installed_monthly`, ≤3-month ffill, months with CF > 1.2 dropped); `spot_fundamentals_hourly.datetime` holds the CST clock labelled UTC → read `AT TIME ZONE 'UTC'`. Full-load hours outside wind 1000–3800 / solar 700–2200 are held back as 发电小时数待校准. Revenue per MWh = 机制 share×机制电价 + 中长期 share×中长期价 + rest at spot capture (keys `*_wind` / `*_solar`, default 0).
**Investment assumptions:** vault note `knowledge/investment/投资假设.md` (frontmatter + `- <省>.<key>: <value>` overrides), mirrored daily 18:50 UTC by Hermes into `hermes_settings.investment_assumptions`; the brief prints the assumptions in force and their source.
**Manual run:** `aws ecs run-task --cluster bess-platform-cluster --task-definition bess-platform-weekly-brief --launch-type FARGATE --network-configuration 'awsvpcConfiguration={subnets=[subnet-04eef3891262d543a,subnet-0d561ea9ef0242812],securityGroups=[sg-08576f2bea0274a81],assignPublicIp=ENABLED}'`. Image deploys: push the deal-structurer image and retag `:latest` (the family pins `:latest`).

## Data Operations Status

**Hermes Data Patrol (daily Feishu card, 08:35 Beijing):** LingFeng per-market ingest outcome (last 24h from `data_ops_log`), capture status, and running `pipeline_job_status` jobs — see `services/hermes/data_patrol.py::check_ingest_ops`. (Moved here from the portal on 2026-09-13; the portal section was removed.)

**bess-map Data Management tab:** "Data Operations Log" section at bottom showing last 48h ops.

**Query helpers:** `shared/data_ops/status.py` — `get_recent_ops(engine)`, `get_pipeline_jobs(engine)`

**DB tables used:** `marketdata.data_ops_log` (LingFeng ops), `pipeline_job_status` (pipeline job tracker)

---

## BESS Capture Pipeline — Forecast Models

**Location:** `services/bess_map/`

The capture pipeline (`run_capture_pipeline.py`) simulates RT realized revenue by dispatching against a forecast price. It stores results in `marketdata.bess_capture_daily` with a `model` column — multiple models coexist in the DB.

**Theoretical profit** (LP optimal dispatch against actual RT prices) is model-agnostic. **Realized profit and capture rate** are model-specific.

| Model | Type | When to use |
|-------|------|-------------|
| `ols_rt_time_v1` | Rolling OLS + time-of-day | RT-only, no DA price needed. Fallback where a province has no fundamentals (e.g. 青海). Former default until 2026-11-30. |
| `naive_rt_ar17` | Rolling OLS + lag-1 + lag-7 same-hour | Combined AR(1,7) model for stable markets |
| `naive_rt_lag1` | Yesterday same hour | Baseline benchmark |
| `naive_rt_lag7` | Last-week same hour | Seasonal baseline |
| `ols_da_time_v1` | Rolling OLS + time-of-day on DA | **Legacy / invalid for RT.** DA prices published after RT trading — artificially inflates capture ~100%. Do not use for RT strategy evaluation. |
| `ols_fundamentals_v1` | OLS + D-1 fundamentals (bidding_space_d1_mw, load_d1_mw, renewable_d1_mw) | **Default since 2026-11-30.** Beat `ols_rt_time_v1` on MAE in 山东/蒙西/山西/广东 and on BESS revenue in 3 of 4 (蒙西 flat). Days without fundamentals fall back to `ols_rt_time_v1`. |

**Information timing (2026-11-30):** `ols_rt_time_v1` and `ols_fundamentals_v1` use RT prices only up to D-2 (lag feature over D-8..D-2, training window ends at D-2), because D-1 RT prices are not complete at the D-1 morning bid. Before this fix they used D-1 RT, which made capture rates slightly optimistic. `naive_rt_lag1` and `naive_rt_ar17` still use D-1 RT — benchmarks only.

**UI:** Quant Analyst (bess-map) sidebar has a model selector. Province Ranking and Dispatch & Economics tabs filter realized/capture by selected model; theoretical always shows via LEFT JOIN.

**Re-run if data is stale or wrong model:** Data Management tab → Capture Pipeline Runner → select model → Run. Or:
```bash
python services/bess_map/run_capture_pipeline.py --province 山东 --model ols_fundamentals_v1 --force
```

---

## Deployment Protocol

**Before tagging any image: read `LATEST-IMAGES.md` (repo root) — the multi-session deploy manifest. Pick next tag = its max + 1, verify the live td image, tag by image ID (both names), register the new td from the service's CURRENT tdArn, then append your deploy to its history and update the service's row.**

**Standard deploy sequence:**
```bash
docker build --platform linux/amd64 -f <app>/Dockerfile -t <repo>:<vN> .
docker tag <repo>:<vN> 319383842493.dkr.ecr.ap-southeast-1.amazonaws.com/<repo>:<vN>
docker push 319383842493.dkr.ecr.ap-southeast-1.amazonaws.com/<repo>:<vN>
# Also push as :latest so docker-compose.local.yml picks up the new version
docker tag <repo>:<vN> 319383842493.dkr.ecr.ap-southeast-1.amazonaws.com/<repo>:latest
docker push 319383842493.dkr.ecr.ap-southeast-1.amazonaws.com/<repo>:latest
# Update tfvars image tag, then:
terraform apply
# If terraform shows "No changes", force ECS to use the latest task def:
$tdArn = aws ecs describe-task-definition --task-definition <family> --region ap-southeast-1 --query "taskDefinition.taskDefinitionArn" --output text
aws ecs update-service --cluster bess-platform-cluster --service <svc> --task-definition $tdArn --force-new-deployment --region ap-southeast-1
```

**Always build with `--platform linux/amd64`.** Fargate is amd64; plain `docker build` on the Apple-Silicon MacBook produces arm64-only images that Fargate cannot pull (`CannotPullContainerError: image Manifest does not contain descriptor matching platform 'linux/amd64'`, deployment retries forever while the old task keeps serving — asset-risk v65 incident 2026-09-09; see ERRORS.md). Pre-deploy check: `docker buildx imagetools inspect <ecr-uri>:<tag> | grep Platform` must list `linux/amd64`.

**If Terraform shows "No changes" despite image tag change:** State has drifted. Run `terraform refresh` then `terraform apply`.

**If Docker COPY layers cache old code despite `--no-cache`:** Disable BuildKit: `$env:DOCKER_BUILDKIT="0"; docker build ...`

**ECR token expires after ~12h:** Re-login with `$pass = aws ecr get-login-password --region ap-southeast-1; docker login --username AWS --password $pass 319383842493.dkr.ecr.ap-southeast-1.amazonaws.com`

**jq-swap task-def edits (hermes, deal-structurer):** build the new revision from the service's CURRENT taskDefinitionArn (`aws ecs describe-services --cluster bess-platform-cluster --service <svc> --query 'services[0].taskDefinition' --output text`), never from the bare family name — family-latest can resolve to a terraform-registered revision that lacks hand-injected env vars (hermes td:176 incident 2026-09-07: lost FEISHU/TELEGRAM/ONEDRIVE/FENGXING env, bot deaf on Feishu for hours; see ERRORS.md).

**Never move a service to an OLDER task-def revision.** A parallel session flipped hermes td:177→td:173 on 2026-09-08, silently dropping `WECHAT_PROXY_URL` for 7.6h (173 lacks it). Hermes must stay on the latest hand-injected revision (currently **td:230**: 31 env vars incl. FEISHU creds + WECHAT_PROXY_URL). Multiple Claude sessions share the terraform-admin identity — before touching a service you don't own, check its current tdArn and leave it as found. If a rollback is genuinely needed, diff the target revision's env list against the running one first.

**All deployments require explicit in-session confirmation.** "You mentioned this earlier" is not confirmation.

---

## Persistent Files

| File | Purpose | When to update |
|------|---------|----------------|
| `MEMORY.md` | Decisions log + session summaries | After significant decisions; on "session end" |
| `ERRORS.md` | Failed approaches log | When something takes >2 attempts |
| `CLAUDE.md` | This file — session bootstrap | When project direction changes |

**Read MEMORY.md before every session.** Never contradict a logged decision without flagging it first.

---

## AI Agent Design Requirements

Every agent embedded in a dashboard app must satisfy three requirements:

### 1. Domain-specific — grounded on DB data only

The agent must answer from data returned by tool calls in the current conversation. It must not answer from Claude's training knowledge on domain-specific factual questions (prices, revenues, dispatch, etc.).

**Implementation:**
- System prompt must open with an explicit grounding rule:
  > *"Your knowledge comes exclusively from the data tools below — never from general training data or external information. Do not state any price level, trend, or market event unless it was returned by a tool call in this conversation."*
- Follow with domain definitions (units, naming conventions, thresholds) so the agent uses the project's own terminology, not generic market conventions.
- Follow with an analytical framework mapping question types to specific tools (e.g. "for IRR questions, call `get_irr_estimate`"), so the agent always fetches before answering.
- Tools must cover all data the agent is expected to query — if a question type can't be answered by a tool, the agent should say so rather than guessing.

**Limitation:** This is prompt-level instruction, not a technical lock. Claude generally obeys it on specific data questions. Spot-check by verifying a tool-call expander appears before factual answers.

### 2. Domain memory — learns from conversations

The agent must remember the analyst's views, methodology preferences, and domain insights across sessions.

**Implementation pattern (both Pillar 1 and Pillar 2 agents use this):**

**DB table** — `marketdata.agent_memory`:
```sql
id SERIAL PRIMARY KEY, app TEXT, category TEXT, subject TEXT,
content TEXT, source TEXT DEFAULT 'manual',
created_at TIMESTAMPTZ DEFAULT NOW(), active BOOLEAN DEFAULT TRUE
```
`app` column isolates memories per app (`bess_map` vs `spot_market`). `CREATE TABLE IF NOT EXISTS` + `ALTER TABLE ... ADD COLUMN IF NOT EXISTS` for idempotent migration.

**Write path (auto-extract):** After every agent response, call `claude-haiku-4-5-20251001` with a structured prompt to extract `{category, subject, content}` items worth persisting. Show a suggestion panel (checkboxes) — the analyst saves or dismisses. Saved items go to DB with `source='auto'`.

**Read path (injection):** At the start of every turn, load active memories for this app from DB (cached 60s), format as a `## Analyst preferences & domain knowledge` block, and append to the base system prompt via `_build_system()` / `_build_spot_system()`.

**Delete:** Memory management expander at the bottom of the Agent tab lists all memories with per-row Delete buttons (soft-delete: `active=FALSE`).

**Categories used:** `market_view`, `methodology`, `province_note`, `red_flag`, `investment_thesis` (bess-map); `preference`, `market_view`, `methodology` (spot-market). Extend as needed.

### 3. No external contamination

- No web search, no external API calls, no retrieval from sources outside this project's DB.
- The only external call is to Anthropic API (Claude itself and Haiku for memory extraction).
- If future agents need document knowledge (PDFs, policy files), route through `services/knowledge_pool` — do not give the agent a generic web search tool.

### Current agent inventory

| App | Tab label | System prompt constant | Tools | Memory app key |
|-----|-----------|----------------------|-------|----------------|
| `apps/spot-market/app.py` | "Strategist" / "策略分析师" | `_SPOT_AGENT_BASE_SYSTEM` | get_spot_prices, get_interprov_flow, get_market_summaries, run_pipeline, get_market_fundamentals, search_reference_docs | `spot_market` |
| `apps/bess-map/app.py` | "Quant" / "量化分析师" | `_AGENT_BASE_SYSTEM` | get_bess_economics, get_dispatch_detail, get_irr_estimate | `bess_map` |
| `apps/mengxi-dashboard/app.py` | "Trader" | `_TRADER_BASE_SYSTEM` | get_asset_pnl, get_dispatch_data, get_rt_prices | `mengxi_trader` |

**Auto-save memory pattern (v21+):** After every agent turn, call Haiku to extract `{category, subject, content}` items, auto-save to DB, show `st.toast()` notification. No confirmation panel. Use in all new agents.

When building a new agent, use the `/new-agent` skill. Name the base system constant `_<APP>_AGENT_BASE_SYSTEM`, the builder `_build_<app>_system()`, and scope all memory reads/writes to a unique `app` value.

### Knowledge Pool (Strategist only — v20+)
- `services/knowledge_pool/knowledge_docs.py` — DB-backed FTS knowledge base
- `staging.spot_knowledge_docs` / `staging.spot_knowledge_chunks` — tables
- Supported formats: PDF, PPTX, DOCX, XLSX, XLS, TXT, PNG, JPG, JPEG, WEBP
- Auto-categorization: keyword heuristic → Haiku fallback
- Images/charts: Claude vision at upload time
- Conversation logging: every Q&A turn saved as daily `conversation_log_YYYY-MM-DD.md`
- Bulk ingestion: `scripts/ingest_knowledge_bulk.py --dir /path/to/folder`
- **Library v1 (hermes td:221, 2026-12-05):** every Hermes URL/file ingest writes a vault source note `knowledge/sources/YYYY/MM/<date>-<slug>-<id>.md` (`services/knowledge_pool/vault_writer.py`); ledger `staging.vault_notes` (`vault_ledger.py`); nightly `librarian_nightly` 18:40 UTC (`librarian.py`) notes new KB docs (≤300/night), completes pending summaries, writes `knowledge/daily/<date>-入库.md`. sources/ and daily/ are vault-only (gitignored). Feishu re-sync: launchd `ai.pjh-etrm.feishu-weekly` (Sun 01:30 full) + `ai.pjh-etrm.feishu-daily` (Mon–Sat 01:30, skips 官方).
- **Library v1 Stage 2 (hermes td:223, 2026-12-05):** `knowledge/librarian/守则.md` = owner-editable librarian rules (frontmatter caps: max_notes, max_own_summaries, belief_min_confidence, belief_max_items ≤99; body injected into prompts; chat-taught rules appended as 待确认). 记一下 without a province / rich text → `inbox/`. Weekly `认知/_drafts/<YYYY-Www>.md` Sun 12:30 UTC (`services/knowledge_pool/beliefs.py`, Sonnet); owner ticks items + sets `review_status: reviewed` → nightly librarian merges into `认知/省份-<省>.md` / `认知/专题-<topic>.md` (If-Match, never overwrites edits), archives the draft, mirrors to `marketdata.agent_memory` (`category=approved_belief`, `source=认知:<id>`; Strategist/Quant/Trader read it), deleting a bullet in `## 认知` deactivates the row. Hermes chat: LIBRARY_FIND (where was X filed), LIBRARIAN_RULE (teach a rule). Morning briefing links the 入库 digest.

---

## Agent Development Kit

The project uses a 5-layer Claude Code dev team setup in `.claude/`.

### Layer structure

| Layer | Path | Purpose |
|-------|------|---------|
| L1 | `CLAUDE.md` | Project rules, architecture, agent patterns, deploy protocol |
| L2 | `.claude/commands/` | Custom slash commands (skills): `/deploy`, `/session-end`, `/new-agent` |
| L3 | `.claude/hooks/` | SessionStart hook: prints platform reminders on session open |
| L4 | `.claude/agents/` | Subagent definition files (6 agents) |
| L5 | `.claude/settings.json` | Hook registration |

### Subagents available

| Subagent | File | Use for |
|----------|------|---------|
| Strategist | `.claude/agents/strategist.md` | Pillar 1 code/data questions |
| Quant | `.claude/agents/quant.md` | Pillar 2 code/data questions |
| Trader | `.claude/agents/trader.md` | Pillar 3 code/data questions |
| Deal Structurer | `.claude/agents/deal-structurer.md` | Pillar 5 design/investment questions |
| code-reviewer | `.claude/agents/code-reviewer.md` | Review code changes vs CLAUDE.md rules |
| test-runner | `.claude/agents/test-runner.md` | Run tests, report results |

### Custom skills (slash commands)
- `/deploy` — generates deployment checklist for modified apps
- `/session-end` — writes session summary to MEMORY.md
- `/new-agent` — scaffolds a new agent tab following the v21+ pattern

---

## Coding Rules

1. **Ask, don't assume.** If intent, architecture, or requirements are unclear, ask before writing a line. If multiple interpretations exist, present them — don't pick silently.
2. **Simplest solution first.** No speculative abstractions, no unrequested flexibility. If 200 lines could be 50, rewrite it. Would a senior engineer say this is overcomplicated? If yes, simplify.
3. **Surgical edits only.** Only touch files, functions, and lines directly related to the current task. Every changed line must trace directly to the user's request.
4. **No stealth improvements.** If something elsewhere is worth fixing, note it. Do not touch it. Don't refactor things that aren't broken. Match existing style even if you'd do it differently.
5. **Flag uncertainty.** If not confident about a library's behaviour or a technical detail, say so before proceeding. Don't hide confusion — surface it.
6. **Goal-driven execution.** Transform imperative tasks into verifiable goals before starting:
   - "Fix dispatch column bug" → "Write a test reproducing the bug, then make it pass"
   - "Add new tab" → "Tab renders locally with correct data, passes existing tests"
   - For multi-step tasks, state a brief plan: `1. [Step] → verify: [check]`
   - Strong success criteria let you loop independently. Weak criteria require constant clarification.

---

## Irreversible Actions — Always Confirm First

Stop completely, list what will be affected, and wait for explicit "yes" in the current message before:
- Deploying or pushing to any environment
- Running DB migrations or schema changes
- Dropping files, tables, branches, or dependencies
- Sending external API calls, emails, or messages
- Any `git reset --hard`, `rm -rf`, force push, or equivalent

---

## End of Task — Always Close With

```
**Files changed:**
- path/to/file — what changed

**Files not touched:** (if relevant)

**Follow-up needed:** (decisions or attention required)
```

---

## Data Upload — Prefer Local App Over S3

When ingesting data files (Excel, CSV, etc.) into the database, **always prefer the in-app upload path over S3** to minimise AWS storage and transfer costs.

| Method | When to use |
|--------|-------------|
| **In-app upload** (Streamlit file uploader → direct DB insert) | Default for all manual data ingestion. No S3 involved. |
| **S3 upload** | Only when files are too large for in-memory processing (>100 MB), or when the ingestion pipeline explicitly requires an S3 trigger. |

**Current in-app upload paths:**
- Mengxi market data (missing dates remediation): **Data Management tab → Section 5** in `apps/mengxi-dashboard`. Upload `YYYY-MM-DD.xlsx`, ingested directly to `marketdata.*` tables via `services/mengxi_ingestion/loader.py`.
- Ops dispatch data (nominated + actual curves): `services/ops_ingestion/inner_mongolia/` Excel upload flow.

When adding new data ingestion features, default to the in-app upload pattern. Only introduce an S3 path if there is a specific technical reason (batch size, pipeline trigger, cross-service sharing).

---

## Dual Environment — AWS + Local

Every app dashboard must run in two modes:

1. **AWS (production):** ECS Fargate, served via ALB at `https://www.pjh-etrm.ai`. This is the operating environment — always kept live and stable. Never break production to test a feature.

2. **Local (development):** Run directly with `streamlit run` (or equivalent) against a local `.env` or `docker-compose`. Every app must support local execution without AWS credentials where possible (e.g. use `DB_DSN` env var, fallback to local data files).

**Rules:**
- When building or modifying an app, confirm it runs locally before deploying to AWS.
- Local mode should degrade gracefully when AWS-only services (S3, Cognito) are unavailable — show a warning, don't crash.
- Document the local run command in the app's directory or in this file.

**Environment variables:** stored in `bess-platform/config/.env`. Load before running any app locally.

**Local run (PowerShell — load env first, then run each app in a separate terminal):**
```powershell
# Load env (run in each terminal)
Get-Content config\.env | ForEach-Object { if ($_ -match '^([^#][^=]+)=(.+)$') { [System.Environment]::SetEnvironmentVariable($matches[1].Trim(), $matches[2].Trim()) } }

# Portal (Terminal 1) — AUTH_MODE=dev bypasses Cognito, auto-logs in as Admin
$env:AUTH_MODE="dev"
streamlit run apps/portal/app.py --server.port 8500

# Spot Market / Strategist (Terminal 2)
streamlit run apps/spot-market/app.py --server.port 8505

# BESS Map / Quant (Terminal 3)
streamlit run apps/bess-map/app.py --server.port 8503

# Mengxi Dashboard / Trader (Terminal 4)
streamlit run apps/mengxi-dashboard/app.py --server.port 8511
```

Portal Open App links auto-resolve to localhost ports when `AUTH_MODE=dev` — no `APP_URL_MAP` needed.

**Local replica + launcher (Mac, 2026-11-25 — preferred local mode; the Mac cannot reach RDS):**
```bash
scripts/replica.sh sync        # dump in AWS (one-off task on the asset-risk image) -> S3 -> restore into ~/local-replica (Postgres 18, port 5433)
scripts/replica.sh status      # snapshot stamp + size
scripts/local_apps.sh up       # portal, spot-market, bess-map, mengxi-dashboard, asset-risk against the replica
scripts/local_apps.sh up gb-market market-maker   # any other app by name; `list` shows all; `down` stops
```
Nightly sync: launchd `ai.pjh-etrm.local-replica` 05:30 (`bash scripts/setup_replica_launchd.sh`). Replica = every table in full except recent windows of the six big ones and KB chunks without embeddings (`services/local_replica/dump.py::BIG`; override with `REPLICA_WINDOWS='table=days,...'`). Local writes are lost at the next restore — ingest and memory writes belong on AWS.

---

## Infrastructure — AWS is the Operating Environment

- AWS ECS/RDS/S3/ECR is the production infrastructure. Do not tear it down, scale to zero, or reconfigure it without explicit confirmation.
- Terraform in `infra/terraform/` is the single source of truth for infrastructure. Do not make manual AWS console changes that bypass Terraform unless diagnosing an incident — and if you do, reconcile with `terraform refresh` immediately after.
- RDS (`bess-platform-pg`) holds live market data. Any migration or schema change requires explicit confirmation and a rollback plan.

---

## Git — Push All Changes

- All code changes must be committed and pushed to GitHub. No local-only work.
- Commit after every meaningful unit of work — don't batch unrelated changes into one commit.
- Commit message format: imperative, one line, e.g. `Add system tightness ranking to market fundamentals tab`.
- Never force-push to `main` without explicit confirmation.
- If a feature is incomplete, commit to a feature branch, not `main`.
- After every session, confirm all changes are pushed before closing.

---

## Session End

When I say **"session end"**, **"wrapping up"**, or **"let's stop here"**, write a session summary to `MEMORY.md`:

```markdown
## Session Summary, [Date]
**Worked on:** [focus of the session]
**Completed:** [finished items]
**In progress:** [started but not done]
**Decisions made:** [key choices]
**Next session:** [what to pick up first + important carry-forward context]
```
