# Library v1 — Stage 1 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Every document or URL that enters the knowledge base gets a source note in the Obsidian vault, a daily "入库" note lists what arrived, and vault write failures are visible.

**Architecture:** A pure renderer (`vault_writer.write_source_note`) plus a small Postgres ledger (`staging.vault_notes`) and a nightly librarian job in Hermes that turns new `staging.spot_knowledge_docs` rows into notes through the existing Microsoft Graph writer. The two interactive Hermes paths (URL, file) also write their note immediately. The Mac's Feishu folder sync becomes daily so policy documents arrive within a day.

**Tech Stack:** Python 3.11 (Hermes image), psycopg2, APScheduler, `services/hermes/onedrive_client.py` (Graph), `shared.anthropic_client` (`claude-haiku-4-5-20251001` for summaries), pytest with fakes (no DB, no network).

**Spec:** `docs/superpowers/specs/2026-12-05-library-v1-design.md` (Stage 1 only; Stages 2–3 get their own plans).

## Global Constraints

- Vault root (Graph path): `etrm/bess-platform/knowledge`. New areas: `sources/YYYY/MM`, `daily`.
- Source note path: `sources/YYYY/MM/<YYYY-MM-DD>-<slug>-<doc_id>.md`; date = the doc's `created_at` in CST.
- Frontmatter keys, in this order: `note_type: source, doc_id, channel, title, province, category, published, origin, sender, created, review_status: draft`. Empty values are omitted except `sender`, written as `未知` when unknown.
- `channel` ∈ `hermes_file | hermes_url | feishu_doc | news | citic | field_note | other`.
- Summary order: `kp_doc_summaries.summary_text` → `spot_knowledge_docs.ai_summary` → librarian's own Haiku summary over the first chunks → `summary: pending` when the run's budget is spent.
- No backfill: the librarian only considers docs created after its first-run timestamp. Cap **300** notes per run, oldest first; the rest carry over.
- Hermes never overwrites a note it has already written unless the stored eTag is still current.
- `sources/`, `daily/` are not agent-readable; `vault_reader`'s inbox refusal is a path-**segment** check.
- Every vault write failure is counted and surfaced; no function may raise into the chat or scheduler loop.
- No full document text in notes. No LLM call from the Mac.
- Tests: `~/.venvs/bess-platform/bin/python -m pytest tests/knowledge_pool tests/hermes -q` from the repo root. Commit with explicit paths; never stage `infra/terraform/terraform.tfvars`.
- Deploy and the new table need the owner's explicit confirmation (Task 6 stops before both).

## Review Focus

1. Graph token expired → every upload returns `None`: the librarian finishes, records failures, writes no ledger rows, and the owner is alerted once — test in Task 3 and Task 4.
2. A doc with no summary and no chunks (failed parse) → a note with `summary: pending`, never an exception — test in Task 3.
3. The job runs twice in one night → no duplicate notes or ledger rows — test in Task 3.
4. Titles that are long, empty, or contain `/ \\ : * ? " < > |`, emoji or newlines → a valid single-segment filename and intact YAML — test in Task 1.
5. A bulk week (1,400 new docs) → exactly 300 notes, oldest first, overflow count reported, the rest next run — test in Task 3.

---

### Task 1: Source-note renderer and channel rules

**Files:**
- Modify: `services/knowledge_pool/vault_writer.py`
- Test: `tests/knowledge_pool/test_source_note.py`

**Interfaces:**
- Produces:
  - `derive_channel(doc: dict) -> tuple[str, str]` → `(channel, origin)` from `source_name`, `category`, `file_name` per the spec's rules (`feishu:%` → `feishu_doc` with origin = the path after `feishu:`; category `futures_weekly` → `citic`; `file_name` starting `field_note_` → `field_note`; other non-null `source_name` → `news`, origin = `source_name` plus ` · <file_name>` when `file_name` starts with `http`; else `other`, origin `""`).
  - `source_note_path(doc: dict) -> tuple[str, str]` → `(area, filename)`.
  - `render_source_note(doc: dict, summary: str | None, channel: str, origin: str, sender: str = "") -> str`.
  - `write_source_note(doc: dict, summary: str | None, channel: str | None = None, origin: str | None = None, sender: str = "") -> dict | None` → `{"path": "sources/2026/12/…md", "etag": str | None}`; `None` on upload failure. When `channel` is None it calls `derive_channel`.
  - `_upload` gains a return of the Graph response's `eTag` (keep the old string-returning behaviour for existing callers via a new internal `_upload_item(area, filename, text) -> dict | None`).
- `doc` keys used: `id, title, file_name, category, province, region_province, source_name, published_at, created_at`.

- [ ] **Step 1: Write the failing tests**

```python
from datetime import datetime, timezone
from services.knowledge_pool import vault_writer as vw

DOC = dict(id=4711, title='关于加快推动新能源场站配建储能高质量发展的通知（鲁发改能源2026-632号）', file_name="x.pdf",
           category="policy_doc", province="山东", region_province=None, source_name="feishu:官方/山东/政策",
           published_at=None, created_at=datetime(2026, 12, 4, 17, 30, tzinfo=timezone.utc))

def test_channel_rules():
    assert vw.derive_channel(DOC) == ("feishu_doc", "官方/山东/政策")
    assert vw.derive_channel(dict(DOC, source_name=None, category="futures_weekly"))[0] == "citic"
    assert vw.derive_channel(dict(DOC, source_name=None, file_name="field_note_山东_2026-12-01.md"))[0] == "field_note"
    assert vw.derive_channel(dict(DOC, source_name="上海电力交易中心", file_name="https://a.b/c")) == ("news", "上海电力交易中心 · https://a.b/c")
    assert vw.derive_channel(dict(DOC, source_name=None)) == ("other", "")

def test_path_uses_cst_date_and_doc_id():
    area, name = vw.source_note_path(DOC)          # 17:30 UTC = 01:30 CST next day
    assert area == "sources/2026/12" and name.startswith("2026-12-05-") and name.endswith("-4711.md")

def test_filename_is_one_safe_segment():
    bad = dict(DOC, title='a/b\\\\c:d*e?f"g<h>i|j\\n😀' + "长" * 200)
    _, name = vw.source_note_path(bad)
    assert "/" not in name and "\\n" not in name and len(name) <= 120
    assert vw.source_note_path(dict(DOC, title=""))[1] == "2026-12-05-note-4711.md"

def test_render_frontmatter_and_links():
    text = vw.render_source_note(DOC, "摘要一句话。", "feishu_doc", "官方/山东/政策")
    head = text.split("---")[1]
    assert "note_type: source" in head and "doc_id: 4711" in head and "review_status: draft" in head
    assert "sender: 未知" in head and "channel: feishu_doc" in head
    assert "[[provinces/山东]]" in text and "摘要一句话。" in text

def test_render_pending_summary_and_yaml_safe_title():
    text = vw.render_source_note(dict(DOC, title='标题: 含"引号"\\n换行'), None, "other", "")
    assert "summary: pending" in text.split("---")[1]
    assert "\\n换行" not in text.split("---")[1]          # title is single-line, quoted

def test_write_returns_none_when_upload_fails(monkeypatch):
    monkeypatch.setattr(vw, "_client", lambda: None)
    assert vw.write_source_note(DOC, "s") is None
```

- [ ] **Step 2: Run to verify failure** — `-m pytest tests/knowledge_pool/test_source_note.py -q`; Expected: AttributeError (`derive_channel`).
- [ ] **Step 3: Implement** the four functions in `vault_writer.py`. Title in frontmatter is JSON-quoted (valid YAML). Province = `province or region_province`. Body sections: `## 摘要`, `## 来源` (channel, origin, sender, 入库时间), `## 关联` (province link when known; category as a tag line).
- [ ] **Step 4: Run to verify pass** — Expected: 6 passed; then the existing vault tests: `-m pytest tests/knowledge_pool tests/hermes/test_province_dossier.py -q` unchanged.
- [ ] **Step 5: Commit** — `git commit -m "Vault: source-note renderer and channel rules" -- services/knowledge_pool/vault_writer.py tests/knowledge_pool/test_source_note.py`

### Task 2: Note ledger and failure counter

**Files:**
- Create: `services/knowledge_pool/vault_ledger.py`, `db/ddl/staging/vault_notes.sql`
- Test: `tests/knowledge_pool/test_vault_ledger.py`

**Interfaces:**
- DDL: `staging.vault_notes(path TEXT PRIMARY KEY, doc_id BIGINT NULL, channel TEXT, origin TEXT, sender TEXT, etag TEXT, summary_state TEXT CHECK (summary_state IN ('done','pending')), written_at TIMESTAMPTZ DEFAULT NOW())` + index on `doc_id`.
- Produces (all take a psycopg2 connection; none raise — they log and return a safe default):
  - `ensure_table(conn) -> None`
  - `record(conn, path, doc_id, channel, origin, sender, etag, summary_state) -> None` (upsert on `path`)
  - `noted_doc_ids(conn, doc_ids: list[int]) -> set[int]`
  - `pending_summaries(conn, limit: int) -> list[dict]`
  - `get_setting(conn, key) -> str | None`, `set_setting(conn, key, value) -> None` (table `hermes_settings`, same upsert as `fa_ingest.py`)
  - `bump_failure(conn, error: str) -> int` (keys `vault_write_failures` = count since last success, `vault_write_last_error`), `clear_failures(conn) -> None`, `failure_state(conn) -> dict` → `{"count": int, "last_error": str | None}`

- [ ] **Step 1: Write the failing tests** with a fake connection that records `(sql, params)`:

```python
def test_record_is_an_upsert_on_path(fake_conn): ...   # asserts "ON CONFLICT (path) DO UPDATE" and the 7 params in order
def test_noted_doc_ids_empty_input_makes_no_query(fake_conn): ...   # returns set(), zero executes
def test_bump_failure_increments_and_stores_error(fake_conn): ...   # count goes 0→1→2; last_error truncated to 300 chars
def test_helpers_swallow_db_errors(broken_conn): ...   # every function returns its default, none raises
```

- [ ] **Step 2: Run to verify failure** — Expected: ImportError.
- [ ] **Step 3: Implement** `vault_ledger.py` and the DDL file (the DDL text is also what `ensure_table` executes).
- [ ] **Step 4: Run to verify pass** — Expected: 4 passed.
- [ ] **Step 5: Commit** — `git commit -m "Vault: note ledger and write-failure counter" -- services/knowledge_pool/vault_ledger.py db/ddl/staging/vault_notes.sql tests/knowledge_pool/test_vault_ledger.py`

### Task 3: The librarian run

**Files:**
- Create: `services/knowledge_pool/librarian.py`
- Test: `tests/knowledge_pool/test_librarian.py`

**Interfaces:**
- Consumes: Task 1 `write_source_note`, `_upload_item`; Task 2 ledger functions.
- Produces:
  - `MAX_NOTES = 300`, `MAX_OWN_SUMMARIES = 60`, `START_KEY = "librarian_start"`.
  - `select_new_docs(conn, start_ts, limit) -> tuple[list[dict], int]` — active docs with `created_at > start_ts` and no ledger row, oldest first, plus the overflow count (total eligible − returned).
  - `resolve_summary(conn, doc, client, budget: dict) -> str | None` — the spec's order; the Haiku call reads up to 8 chunks, max 300 output tokens, prompt asks for ≤ 120 字 with 核心观点 / 关键数据; decrements `budget["own"]`; returns None when the budget is 0 or there is nothing to summarise.
  - `render_daily_digest(day, written: list[dict], overflow: int, failures: int, by_channel: dict) -> str` — frontmatter `note_type: daily, date, created`; sections 概览 (counts by channel, overflow, failures), then links grouped by province (`未分类` last) and category.
  - `run(pg_url: str, api_key: str, now: datetime | None = None, client=None) -> dict` — returns `{"written": n, "pending_summary": n, "failed": n, "overflow": n, "digest_path": str | None}`. First ever run sets `librarian_start = now − 24 h`. Completes notes whose `summary_state='pending'` (up to the own-summary budget) before new docs. A failed upload: no ledger row, `bump_failure`; any success: `clear_failures`.

- [ ] **Step 1: Write the failing tests** (fake `conn`, fake `write_source_note` via monkeypatch, fake LLM client):

```python
def test_first_run_sets_start_and_ignores_older_docs(): ...
def test_summary_order_prefers_kp_summary_then_ai_summary_then_own(): ...
def test_doc_without_summary_or_chunks_gets_pending_note(): ...            # Review Focus 2
def test_cap_300_oldest_first_and_overflow_reported(): ...                 # 1,400 eligible → written 300, overflow 1100 (Review Focus 5)
def test_second_run_same_night_writes_nothing_new(): ...                   # Review Focus 3
def test_upload_failure_counts_and_skips_ledger_and_run_finishes(): ...    # Review Focus 1: all uploads None → failed == n, no record() calls
def test_digest_groups_by_province_with_unclassified_last(): ...
def test_own_summary_budget_is_respected(): ...                            # 61st doc → pending
```

- [ ] **Step 2: Run to verify failure** — Expected: ImportError.
- [ ] **Step 3: Implement `librarian.py`.** The digest is written to `daily/<YYYY-MM-DD>-入库.md` (CST date of `now`), once per day: a second run the same day rewrites it only through `_upload_item` with the day's full list read back from the ledger (`written_at` that day).
- [ ] **Step 4: Run to verify pass** — Expected: 8 passed.
- [ ] **Step 5: Dry run against the local replica** (read-only DB, uploads redirected): a small script in the test dir, not committed, that monkeypatches `vault_writer._upload_item` to write under `/tmp/vault_dry/` and the ledger writers to an in-memory dict, sets `librarian_start` to 7 days ago, and runs with `client=None`. Report: notes written, 5 sample note paths, the digest text. Expected: ≥ 1 note per channel present in the last week; no exception.
- [ ] **Step 6: Commit** — `git commit -m "Librarian: nightly source notes and daily 入库 digest" -- services/knowledge_pool/librarian.py tests/knowledge_pool/test_librarian.py`

### Task 4: Hermes wiring

**Files:**
- Modify: `services/hermes/agent.py` (`_ingest_url` ~line 902, `ingest_file_to_kb` ~line 1110), `services/hermes/app.py` (`_handle_file_message` ~line 2412, scheduler block ~line 749–1170), `services/hermes/data_patrol.py` (`build_summary_card` line 512, `run_patrol` line 742), `services/knowledge_pool/vault_reader.py` (inbox refusal)
- Test: `tests/hermes/test_library_wiring.py`, extend `tests/hermes/test_data_patrol.py`

**Interfaces:**
- Consumes: Tasks 1–3.
- Behaviour:
  1. `_ingest_url`: after `register_url` succeeds for a **new** doc and the Haiku summary is produced, call `write_source_note(doc, summary, channel="hermes_url", origin=url, sender=<Feishu sender name or open_id>)`, record it in the ledger, and append `\\n📒 笔记：<path>` to the reply. A failed note never changes the rest of the reply.
  2. `ingest_file_to_kb`: same with `channel="hermes_file"`, origin = the OneDrive folder path the file was saved to, `summary=None` (the librarian completes it); reply gains the note path.
  3. `_handle_file_message`: files with extension in `{pdf, docx, doc, pptx, ppt, txt, md, png, jpg, jpeg, webp}` are KB-ingested by default (the existing explicit / rule / survey paths keep working); `xlsx, xls, csv` keep today's routing.
  4. Scheduler: job id `librarian_nightly`, cron 18:40 UTC, registered inside the existing `if _mengxi_pg_url:` block, calling `librarian.run(pg_url, api_key)`; after the run, if `failure_state.count` went from 0 to > 0 **and** the error text mentions `401`, `invalid_grant` or `token`, send the owner one Feishu text: `知识库写入失败（OneDrive 授权过期）— 运行 scripts/reauth_onedrive_hermes.py`.
  5. Data patrol: `PatrolReport` gains `vault_failures: int` and `vault_last_error: str | None` (from `failure_state`); `build_summary_card` adds a line `知识库写入失败 N · <last error, 80 chars>` only when N > 0.
  6. `vault_reader.read_note`: refuse when `"inbox"` is one of the path **segments** (split on `/`), not a substring.

- [ ] **Step 1: Write the failing tests**

```python
def test_url_reply_includes_note_path_and_survives_note_failure(monkeypatch): ...
def test_document_extensions_default_to_kb_ingest_and_spreadsheets_do_not(): ...   # pdf → True, xlsx → False
def test_reader_blocks_inbox_segment_but_not_inbox_in_a_title(): ...               # "sources/2026/12/2026-12-05-inbox-zero-7.md" readable; "hermes/inbox/x.md" refused
def test_patrol_card_shows_vault_failures_only_when_present(): ...
def test_auth_failure_alert_sent_once(): ...                                       # count 0→3 with "invalid_grant" → one send_text; next run count 3→5 → none
```

- [ ] **Step 2: Run to verify failure.**
- [ ] **Step 3: Implement** the six behaviours. Factor the default-ingest rule as `_should_auto_ingest(filename: str) -> bool` and the alert rule as `_vault_alert_needed(prev_count: int, state: dict) -> bool` so the tests call pure functions.
- [ ] **Step 4: Run** `-m pytest tests/hermes tests/knowledge_pool -q`; Expected: new tests pass, and the set of previously failing tests (if any) is unchanged — compare against a clean worktree at the task's BASE, not `git stash` (the clone is shared).
- [ ] **Step 5: Commit** — `git commit -m "Hermes: immediate source notes, default document ingest, librarian job, vault failure alerts" -- <the five files + tests>`

### Task 5: Daily Feishu folder sync

**Files:**
- Modify: `services/feishu_ingest/weekly_sync.py`, `services/feishu_ingest/setup_weekly_launchd.sh`, `services/feishu_ingest/README.md`
- Test: `tests/feishu_ingest/test_sync_mode.py` (create the package dir with `__init__.py` if absent)

**Interfaces:**
- `weekly_sync.py` gains `--mode full|daily` (default `full` = today's behaviour). `daily` re-lists every configured folder **except** `官方-各省披露文件` (its listing takes 4–5 h and stays in the Sunday full run), and otherwise runs the same select → export → stage → ingest steps.
- `folders_for_mode(mode: str, folders: list[str]) -> list[str]` — pure.
- launchd: the existing Sunday 01:30 entry runs `--mode full`; a second plist `ai.pjh-etrm.feishu-daily` runs `--mode daily` at 01:30 Monday–Saturday. Both scripts start with the same network wait used by the nomination collector (`services/wecom_nominations/run_daily.wait_for_network`, 20 min) and exit 2 when offline.

- [ ] **Step 1: Write the failing tests** — `folders_for_mode("daily", [...])` drops exactly `官方-各省披露文件`; `"full"` returns all; an unknown mode raises `ValueError`.
- [ ] **Step 2: Run to verify failure.**
- [ ] **Step 3: Implement**; update the README's schedule section.
- [ ] **Step 4: Run to verify pass**, then `python services/feishu_ingest/weekly_sync.py --mode daily --dry-run` on the Mac; Expected: lists the folders it would re-list, no 官方 folder, exit 0 (or the session-expired notice).
- [ ] **Step 5: Commit** — `git commit -m "Feishu ingest: daily sync of the fast folders (官方 stays weekly)" -- <files>`
- [ ] **Step 6 (owner's machine, not CI):** copy the changed files into the OneDrive tree only after checking that tree's copies equal the pre-change versions (`cmp` against `git show <BASE>:<path>`), then run `setup_weekly_launchd.sh`. Report the two `launchctl print` schedules.

### Task 6: Verification, records, deploy checklist (stop before deploy)

**Files:**
- Modify: project memory notes; `CLAUDE.md` (Knowledge Pool section: one paragraph on source notes, the librarian job time and the ledger table).

- [ ] **Step 1:** Run the full Hermes + knowledge_pool test suites; report counts.
- [ ] **Step 2:** Prepare the Hermes deploy: delta image FROM the service's current image digest with the changed files; smoke command imports `services.knowledge_pool.librarian`, `vault_ledger`, `vault_writer` and calls `vault_writer.render_source_note` on a sample dict. List: image tag (LATEST-IMAGES max + 1), the task definition to copy (the service's CURRENT tdArn — Hermes carries hand-injected env vars), the new table DDL, the new scheduler job time.
- [ ] **Step 3:** **Stop and ask the owner** to confirm (a) creating `staging.vault_notes`, (b) the Hermes deploy. Do neither without an explicit yes in that message.
- [ ] **Step 4 (after yes):** create the table through a one-off ECS task, deploy, send Hermes one URL and one PDF, confirm both notes appear in the vault within 5 minutes, and after the first 18:40 UTC run confirm `daily/<date>-入库.md` exists and the ledger row count matches the notes written.
