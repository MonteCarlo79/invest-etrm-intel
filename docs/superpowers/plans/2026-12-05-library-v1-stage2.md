# Library v1 Stage 2 — quick notes, 守则, weekly 认知 loop — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Unfiled notes reach `inbox/`, the librarian obeys an owner-editable `knowledge/librarian/守则.md`, and once a week the owner ticks proposed beliefs in Obsidian that are then merged into `认知/` pages and read back by Hermes and the three app agents.

**Architecture:** Everything runs inside Hermes (ECS) and writes the vault through Microsoft Graph, as Stage 1 does. New modules: `librarian_rules.py` (守则), `beliefs.py` (weekly draft, merge, read-back mirror). The nightly librarian run gains the merge step and a 来源已停用 digest section; the Sunday job builds the draft. App agents get approved beliefs through the `marketdata.agent_memory` rows they already inject — no app image change.

**Tech Stack:** Python 3.11, psycopg2, Microsoft Graph (`services/hermes/onedrive_client.py`), Anthropic SDK (`claude-sonnet-4-6` for the weekly draft, `claude-haiku-4-5-20251001` already used for summaries), APScheduler, pytest.

**Spec:** `docs/superpowers/specs/2026-12-05-library-v1-design.md` — sections "Stage 2", "Talking to the librarian", plus Stage 1 "deactivated doc … 来源已停用" and "Hermes's morning briefing links to it".

## Global Constraints

- Vault root `etrm/bess-platform/knowledge` (`vault_writer.VAULT_ROOT`); all writes through `vault_writer` / `OneDriveClient`; no S3, no git.
- "LLM 起草，主人审核，审核过的才算知识": every generated note carries `review_status: draft`; agents read only merged `认知/` pages (never `认知/_drafts/`, `认知/_archive/`, `inbox/`, `sources/`, `daily/`).
- Hermes never overwrites a file the owner edits: `守则.md` and `认知/` pages are changed only by read-modify-write with a Graph `If-Match: <eTag>` precondition; on 412 the change is skipped and retried next run.
- No schema changes: settings live in `hermes_settings` (via `vault_ledger.get_setting/set_setting`); beliefs mirror into the existing `marketdata.agent_memory(app, category, subject, content, source, active)`.
- Owner-tunable parameters live in `守则.md` frontmatter, with code defaults: `max_notes: 300`, `max_own_summaries: 60`, `belief_min_confidence: medium`, `belief_max_items: 25`. A missing/invalid value falls back to the default, never crashes.
- Draft file `认知/_drafts/<ISO year>-W<ww>.md` (e.g. `2026-W49.md`); item id `B-<ISO year>W<ww>-<nn>` (e.g. `B-2026W49-03`); item line `- [ ] (B-2026W49-03) <statement> · 置信度:<高|中|低> · → 认知/<page>`; pages `认知/省份-<省>.md`, `认知/专题-<topic>.md` (topic = note stem from vault `topics/`, e.g. `Q7 储能价差与调频收益`).
- Draft is merged only when its frontmatter says `review_status: reviewed`; only `[x]` items merge; ids already on the target page are skipped; merged draft moves to `认知/_archive/`.
- Inbox file `inbox/<YYYYMMDD-HHMMSS CST>-<slug>.md`, frontmatter `note_type: inbox, sender, channel, created, review_status: draft`.
- Reads that leave a connection idle must roll back (Stage 1 rule — idle-in-transaction blocked production DDL before).
- Tests: `~/.venvs/bess-platform/bin/python -m pytest -q tests/knowledge_pool tests/hermes/test_library_wiring.py tests/hermes/test_library_stage2.py tests/hermes/test_data_patrol.py`; baseline 179 passed must stay green.
- Commit with explicit paths (`git commit -- <paths>`), never `git add -A`.

## Review Focus

1. Owner edits the draft wording, deletes the `· 置信度` part or retargets `→` to a page that does not exist → the item still merges (statement = text between id and the first ` · ` or `→`; missing page is created); a target outside `认知/` or containing `_drafts`/`_archive`/`..` is skipped and reported in the Feishu notice, never written. (Task 4 test `test_parse_ticked_items_tolerates_edits`.)
2. The page was edited in Obsidian between read and write (412) → nothing is lost, the draft is not archived, next run merges the rest without duplicating ids. (Task 4 `test_merge_conflict_keeps_draft`.)
3. Graph listing of `认知/` fails during the memory sync → no `approved_belief` row is deactivated. (Task 4 `test_sync_listing_failure_deactivates_nothing`.)
4. `守则.md` hand-edited into invalid YAML or with `max_notes: abc` → defaults used, run continues. (Task 1 `test_rules_bad_frontmatter_falls_back`.)
5. A 记一下 whose extraction raises (LLM down) → the text is saved to `inbox/`, not lost. (Task 2 `test_record_fact_extraction_error_goes_to_inbox`.)

---

### Task 1: 守则 — owner-editable librarian rules + 来源已停用 digest section

**Files:**
- Create: `services/knowledge_pool/librarian_rules.py`
- Modify: `services/knowledge_pool/librarian.py` (`run`, `resolve_summary` prompt, `render_daily_digest`, `_write_digest`)
- Modify: `services/hermes/onedrive_client.py` (`upload_file` gains `if_match: Optional[str] = None`; when set, the simple PUT sends header `If-Match` and a 412 raises `requests.HTTPError` with `response.status_code == 412`)
- Test: `tests/knowledge_pool/test_librarian_rules.py`, extend `tests/knowledge_pool/test_librarian.py`

**Interfaces:**
- Produces: `RULES_PATH = "librarian/守则.md"`; `DEFAULTS = {"max_notes": 300, "max_own_summaries": 60, "belief_min_confidence": "medium", "belief_max_items": 25}`; `@dataclass Rules(params: dict, body: str, etag: Optional[str])`; `load_rules() -> Rules` (seeds the default note when absent; on any read error returns `Rules(DEFAULTS.copy(), "", None)`); `parse_rules(text: str) -> tuple[dict, str]`; `append_proposed_rule(rule: str, today: str) -> Optional[str]` (adds `- [待确认 <today>] <rule>` under `## 待确认规则`, read-modify-write with `if_match`; returns the vault path or None); `prompt_block(rules: Rules, max_chars: int = 3000) -> str` (`""` when body empty, else `"## 主人的整理守则\n" + body` capped).
- Produces: `OneDriveClient.upload_file(..., if_match=None)`.
- Consumes: `vault_writer._upload_item`, `vault_writer._client`, `librarian._existing_etag`.

- [ ] **Step 1: Write failing tests** — `test_rules_defaults_when_absent_seeds_note` (absent → upload of seed text containing every DEFAULTS key and the six headings `## 关注重点`, `## 归档规则`, `## 可信来源`, `## 不可信来源`, `## 摘要风格`, `## 待确认规则`; returns DEFAULTS); `test_rules_frontmatter_overrides` (`max_notes: 50` → params["max_notes"] == 50, others default); `test_rules_bad_frontmatter_falls_back` (`max_notes: abc` and unparsable frontmatter → DEFAULTS); `test_append_proposed_rule_uses_if_match` (upload called with the read eTag; line `- [待确认 2026-12-05] 配储政策归到专题-Q7 储能价差与调频收益` lands under `## 待确认规则`; 412 → returns None, nothing else uploaded); `test_librarian_uses_rules_caps` (rules `max_notes: 2` with 5 new docs → written 2, overflow 3); `test_summary_prompt_includes_rules_body`; `test_digest_lists_deactivated_once` (ledger row whose doc is `active=False` appears under `## 来源已停用` once; the next run's digest does not list it again — listed ids kept in setting `librarian_inactive_listed` as a JSON list).
- [ ] **Step 2: Run** `~/.venvs/bess-platform/bin/python -m pytest -q tests/knowledge_pool/test_librarian_rules.py tests/knowledge_pool/test_librarian.py` → new tests FAIL.
- [ ] **Step 3: Implement.** Frontmatter parsing by simple `key: value` lines (no PyYAML dependency); ints via `int()`, `belief_min_confidence` must be one of `high|medium|low`. `librarian.run` calls `load_rules()` once and uses `params["max_notes"]` / `params["max_own_summaries"]` instead of the module constants (keep constants as the defaults' source), and passes `prompt_block(rules)` into the own-summary prompt. Digest gets a `## 来源已停用` section (title + `[[path]]`) for ledger rows joined to inactive docs not yet in `librarian_inactive_listed`; the setting is updated only after the digest upload succeeds.
- [ ] **Step 4: Run** the same command → PASS; full Global Constraints suite → PASS.
- [ ] **Step 5: Commit** `git commit -m "Librarian: owner-editable 守则 note, rule-driven caps, 来源已停用 digest" -- <paths>`

### Task 2: Quick notes to inbox/ (记一下 without a province, rich text, merged forwards)

**Files:**
- Modify: `services/knowledge_pool/vault_writer.py` (add `write_inbox_note`)
- Modify: `services/hermes/agent.py` (`_record_fact`)
- Modify: `services/hermes/app.py` (Feishu WS `handle`: `post` and `merge_forward` message types; HTTP webhook unchanged)
- Test: `tests/hermes/test_library_stage2.py`, extend `tests/knowledge_pool/test_source_note.py`

**Interfaces:**
- Produces: `vault_writer.write_inbox_note(text: str, sender: str, channel: str, now: Optional[datetime] = None) -> Optional[str]` (vault path or None; slug = first 20 chars of the text with the `记一下` prefix and punctuation stripped; body = the text verbatim; `vault_writer.last_error` set on failure). `app._post_text(content_obj: dict) -> str` (concatenates `text`/`a`/`at` element texts of a Feishu `post` across lines, newline-joined; title first if present).
- Consumes: `services.hermes.record_fact.extract_fact`, `agent._write_vault_note` failure path (bump_failure + maybe_alert_auth on None).

- [ ] **Step 1: Write failing tests** — `test_inbox_note_path_and_frontmatter` (path `inbox/20261205-163600-<slug>.md` for 2026-12-05 08:36 UTC; frontmatter keys exactly `note_type: inbox`, `sender`, `channel`, `created`, `review_status: draft`); `test_record_fact_without_province_goes_to_inbox` (extract returns `province: None` → `write_inbox_note` called, no `write_fact_drafts`, no KB ingest, no dossier; reply contains the inbox path); `test_record_fact_extraction_error_goes_to_inbox`; `test_record_fact_with_province_unchanged` (existing path, no inbox write); `test_post_message_text_routed` (a `post` whose text starts with `记一下` reaches `_handle_message` as `InboundMessage.text`); `test_merge_forward_asks_to_paste` (reply text `合并转发的消息我暂时读不到，请把内容直接粘贴给我（可加「记一下」）。`, nothing enqueued to the agent).
- [ ] **Step 2: Run** `~/.venvs/bess-platform/bin/python -m pytest -q tests/hermes/test_library_stage2.py tests/knowledge_pool/test_source_note.py` → FAIL.
- [ ] **Step 3: Implement.** In `_record_fact`, extraction error or `fact["province"]` falsy → inbox path only; sender = the message sender name when available (thread it through as an optional `sender` arg defaulting to `""`), channel `hermes_chat`. Inbox write failure is loud (same failure bookkeeping as `_write_vault_note`) and the reply says the note was not saved. `post` messages: build text with `_post_text`, then the same path as `text`. `merge_forward`: send the fixed reply via `feishu.send_text`, return. `vault_reader` keeps refusing `inbox/` (already a path-segment check).
- [ ] **Step 4: Run** → PASS; full suite → PASS.
- [ ] **Step 5: Commit** `git commit -m "Hermes: 记一下 without a province, rich text and merged forwards go to inbox/" -- <paths>`

### Task 3: Weekly 认知 draft (Sunday) with the librarian's questions

**Files:**
- Create: `services/knowledge_pool/beliefs.py`
- Modify: `services/hermes/app.py` (Sunday job `_weekly_beliefs_job` at 12:30 UTC, `max_instances=1`, `misfire_grace_time=3600`, usage tag `beliefs`; Feishu notice to `FEISHU_OWNER_OPEN_ID`)
- Test: `tests/knowledge_pool/test_beliefs.py`

**Interfaces:**
- Produces: `iso_week(now: datetime) -> str` (`"2026-W49"`, CST date); `DRAFT_AREA = "认知/_drafts"`, `ARCHIVE_AREA = "认知/_archive"`, `PAGE_AREA = "认知"`; `allowed_pages(topics: list[str]) -> list[str]` (`省份-<p>` for `province_dossier.DOSSIER_PROVINCES` + `专题-<t>` for topic stems, `_index`/`数据总览` excluded); `build_weekly_draft(pg_url: str, api_key: str, now: Optional[datetime] = None, client=None) -> dict` returning `{"path": str|None, "items": int, "skipped": str|None, "error": str|None}`; `render_draft(week: str, items: list[dict], report: dict, evidence: dict[int, list[str]]) -> str`.
- Consumes: `librarian_rules.load_rules/prompt_block`, `vault_ledger` (ledger paths by doc_id), `vault_writer._upload_item`, `librarian._existing_etag`, `vault_reader.read_note`-style Graph read for existing pages (pages in `认知/` are agent-readable).

- [ ] **Step 1: Write failing tests** — `test_iso_week_uses_cst` (2026-12-06 17:00 UTC → `2026-W50`); `test_draft_skipped_when_no_insights` (returns `skipped="无新洞见"`, no upload); `test_draft_skipped_when_week_file_exists` (existing `认知/_drafts/2026-W49.md` → no overwrite, `skipped="本周草稿已存在"`); `test_draft_render` (two LLM items → lines `- [ ] (B-2026W49-01) … · 置信度:高 · → 认知/省份-山东` and `(B-2026W49-02)`; under each an indented `证据:` line with `[[sources/2026/12/…]]` links from insight `source_doc_ids` via the ledger (doc without note → `KB#<id>`) and a tag `#新增|#修订|#矛盾`; frontmatter `note_type: belief_draft, week, review_status: draft`; a header line telling the owner: 勾选要保留的条目，可改写措辞或 → 目标页，完成后把 review_status 改为 reviewed); `test_draft_respects_rules` (`belief_min_confidence: high` filters insight query; `belief_max_items: 1` keeps one item); `test_llm_page_outside_allowed_list_dropped_to_report`; `test_report_section` (`## 图书管理员的问题` lists: unfiled notes this week = ledger rows of the week whose doc has no province and category `other`, count + up to 10 links; `待确认` rules count in 守则; the LLM's `unsure`/`proposed_rules`/`useless_sources` strings).
- [ ] **Step 2: Run** `~/.venvs/bess-platform/bin/python -m pytest -q tests/knowledge_pool/test_beliefs.py` → FAIL.
- [ ] **Step 3: Implement.** Insights: `staging.kp_expert_insights` active, `created_at >= now - 7 days`, confidence ≥ rule (`high` > `medium` > `low`). One `claude-sonnet-4-6` call (max_tokens 6000) given: the insights (id, text, type, province, confidence), the allowed page list, the current text of the pages those insights' provinces map to (≤ 10 pages, 2,000 chars each, missing pages skipped), and `prompt_block(rules)`; it returns JSON `{"items":[{"statement","confidence":"高|中|低","page","tag":"新增|修订|矛盾","insight_ids":[...]}], "report":{"unsure":[],"proposed_rules":[],"useless_sources":[]}}`. Code assigns ids in output order, drops items whose page is not allowed (listed in the report), caps at `belief_max_items`. Upload with conflictBehavior `fail` semantics via the existence check. LLM/JSON error → `error` set, nothing written. Job's Feishu notice: `🧠 本周认知草稿：<n> 条 → knowledge/认知/_drafts/<week>.md（在 Obsidian 勾选并把 review_status 改为 reviewed，次日凌晨合并）`, or the skip/error reason.
- [ ] **Step 4: Run** → PASS; full suite → PASS.
- [ ] **Step 5: Commit** `git commit -m "Librarian: weekly 认知 draft with evidence links and questions for the owner" -- <paths>`

### Task 4: Merge reviewed drafts into 认知 pages; mirror to agent memory

**Files:**
- Modify: `services/knowledge_pool/beliefs.py` (merge + mirror)
- Modify: `services/hermes/onedrive_client.py` (add `move_item(path: str, dest_folder: str) -> dict` — Graph PATCH `parentReference.path`, creating the destination folder when missing)
- Modify: `services/knowledge_pool/librarian.py` (`run` calls `beliefs.merge_reviewed(conn)` after `_complete_pending`, before the digest; its stats under `stats["beliefs"]`; failures go through `_Outcome.fail`)
- Test: extend `tests/knowledge_pool/test_beliefs.py`

**Interfaces:**
- Produces: `parse_ticked_items(text: str) -> tuple[list[dict], list[str]]` (items `{"id","statement","confidence","page"}`, plus rejected-line reasons); `merge_into_page(page_text: Optional[str], page: str, items: list[dict], today: str) -> str`; `merge_reviewed(conn) -> dict` (`{"drafts": n, "merged": n, "skipped_existing": n, "conflicts": n, "rejected": [..]}`); `sync_belief_memory(conn) -> dict`; `MEMORY_APPS = {"default": ["spot_market", "bess_map"], "省份-蒙西": ["spot_market", "bess_map", "mengxi_trader"]}`.
- Consumes: Task 3 constants and id/line format; `OneDriveClient.upload_file(if_match=...)` from Task 1.

- [ ] **Step 1: Write failing tests** — `test_parse_ticked_items_tolerates_edits` (reworded statement, missing `· 置信度`, `[X]`, page without `.md`, extra spaces → parsed; `→ 认知/_drafts/x`, `→ ../x`, `→ provinces/山东` rejected; `[ ]` ignored); `test_draft_not_reviewed_is_untouched` (`review_status: draft` → no reads of pages, no move); `test_merge_creates_page_and_changelog` (new page has frontmatter `note_type: belief_page, scope: 省份-山东, review_status: reviewed`, `## 认知` bullet `- <statement>（B-2026W49-01 · 置信度:高 · 2026-12-07）`, `## 变更记录` line `- 2026-12-07 新增 B-2026W49-01`); `test_merge_skips_ids_already_present`; `test_merge_conflict_keeps_draft` (412 on one page → that page counted as conflict, other pages written, draft not moved; re-run with no conflict merges the remainder only); `test_merged_draft_moved_to_archive`; `test_mirror_inserts_agent_memory_once` (rows `app ∈ MEMORY_APPS`, `category='approved_belief'`, `subject=<page>`, `content=<statement>`, `source='认知:<id>'`, inserted only when no active row with that app+source exists); `test_sync_deactivates_removed_beliefs` (id no longer on its page → `active=FALSE`); `test_sync_listing_failure_deactivates_nothing`; `test_librarian_run_calls_merge` (stats has `beliefs`).
- [ ] **Step 2: Run** `~/.venvs/bess-platform/bin/python -m pytest -q tests/knowledge_pool/test_beliefs.py tests/knowledge_pool/test_librarian.py` → FAIL.
- [ ] **Step 3: Implement.** Order per draft: parse → for each target page read text+eTag (404 → new page) → `merge_into_page` → upload with `if_match` (new page: existence re-check then plain upload) → mirror the page's merged items → when every page succeeded, `move_item` the draft to `认知/_archive/`. `sync_belief_memory` runs once per `merge_reviewed` call: list `认知/` pages; only when the listing and each page read succeed, deactivate `approved_belief` rows whose `source` id is absent from that page's text. DB writes commit per page; reads roll back.
- [ ] **Step 4: Run** → PASS; full suite → PASS.
- [ ] **Step 5: Commit** `git commit -m "Librarian: merge ticked 认知 items into pages, mirror approved beliefs to agent memory" -- <paths>`

### Task 5: Read-back and talking to the librarian in Hermes; briefing link

**Files:**
- Modify: `services/knowledge_pool/vault_reader.py` (area `"beliefs": "认知"`; `search_notes` adds `认知/省份-<prov>.md` when a province matches and `认知/专题-<t>.md` when a topic stem or its `Q<n>` label appears in the query; `_agent_readable` also refuses `认知/_archive`)
- Modify: `services/hermes/agent.py` (router actions `LIBRARY_FIND` and `LIBRARIAN_RULE` in the action list text + dispatch)
- Modify: `services/hermes/scheduler.py` (`send_morning_briefing` adds one line from setting `librarian_last_run`)
- Create: `services/knowledge_pool/library_find.py`
- Test: extend `tests/hermes/test_library_stage2.py`, `tests/knowledge_pool/test_vault_reader*.py` (create `tests/knowledge_pool/test_vault_reader_beliefs.py` if none exists)

**Interfaces:**
- Produces: `library_find.find(pg_url: str, query: str, days: int = 30, limit: int = 10) -> str` — ledger rows joined to `staging.spot_knowledge_docs` where title/file_name ILIKE any whitespace-separated term of the query (all terms, AND) and `written_at` within `days`; lines `• <title> → <path>（<channel>，<YYYY-MM-DD>）`; `"没有找到相关入库记录（近 <days> 天）。"` when empty. Router action text: `LIBRARY_FIND — params {"query": "...", "days": 30} — use when the owner asks where something was filed / what arrived on a topic`; `LIBRARIAN_RULE — params {"rule": "..."} — use when the owner teaches a filing/tagging/summary rule (以后…/规则…)`; reply for the rule: `已记入守则（待确认）：knowledge/librarian/守则.md — 在 Obsidian 删除「待确认」标记即生效，或直接删掉这一行。`
- Consumes: `librarian_rules.append_proposed_rule`; `vault_ledger.get_setting`.

- [ ] **Step 1: Write failing tests** — `test_search_notes_includes_belief_pages` (province 山东 in query → `认知/省份-山东.md` among hits when listed); `test_reader_refuses_archive_and_drafts`; `test_library_find_formats_and_empty`; `test_router_library_find_dispatch`; `test_router_librarian_rule_dispatch` (calls `append_proposed_rule` with today CST; None → reply `⚠️ 守则写入失败，请稍后再试。`); `test_briefing_has_digest_line` (setting `{"written": 12, "pending_summary": 3, "digest_path": "daily/2026-12-06-入库.md"}` → card contains `📚 昨日入库 12 篇（待补摘要 3）→ knowledge/daily/2026-12-06-入库.md`; missing setting → no line, no error).
- [ ] **Step 2: Run** `~/.venvs/bess-platform/bin/python -m pytest -q tests/hermes/test_library_stage2.py tests/knowledge_pool` → FAIL.
- [ ] **Step 3: Implement** per Interfaces. 守则 rules marked `待确认` are shown to the LLM as proposals only: `prompt_block` keeps them under their heading — the summary/draft prompts already say lines tagged 待确认 are not yet in force (add that sentence to `prompt_block`'s header in this task).
- [ ] **Step 4: Run** → PASS; full suite → PASS.
- [ ] **Step 5: Commit** `git commit -m "Hermes: read approved 认知 pages, find-in-library and teach-a-rule chat actions, briefing digest line" -- <paths>`

### Task 6: Deploy and live check (controller; owner yes required)

- [ ] Hermes delta image FROM the live Hermes digest + the changed files, baseline sha of each replaced file asserted in-build; smoke imports `librarian, librarian_rules, beliefs, library_find, vault_reader` and renders `render_draft` on a sample.
- [ ] STOP for owner "yes" (no schema change in this stage). td from the service's CURRENT tdArn, image-only diff, 31 env.
- [ ] Live: `记一下 <text without province>` → inbox note; teach one rule → 守则 line; trigger `_weekly_beliefs_job` once by run-task on the new td → draft in `认知/_drafts/`; owner ticks one item + `reviewed`; next librarian run → page + `agent_memory` row + archive.
- [ ] Update CLAUDE.md (Knowledge Pool), LATEST-IMAGES, memory.

**Not built in Stage 2 (ruling, tell the owner):** re-render of notes for docs updated in place — `staging.spot_knowledge_docs` has no `updated_at`, so an in-place update cannot be detected without a schema change; orphan notes from Feishu delete+recreate surface through the 来源已停用 section (old doc inactive) instead of being merged.
