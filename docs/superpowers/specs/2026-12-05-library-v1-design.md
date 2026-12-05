# Library v1 — every input becomes a note in the vault

Date: 2026-12-05 · Status: draft for owner approval

## Intent

The owner wants a team of agents that push documents to them, with **Obsidian as the knowledge
library**, instead of dashboards they rarely open. Everything they feed in — files and URLs through
Hermes in Feishu, Feishu/WeCom scraping, quick notes and chat excerpts — should land fast in the
vault, be filed, and advance the agents' understanding (自我迭代 认知). Every later agent (risk,
performance, market analyst, investment consultant) reads from this library, so it is built first.

Success: (1) anything the owner sends is a readable, linked note in Obsidian within minutes;
(2) each morning one note says what entered the library yesterday; (3) once a week the owner sees what
the agents newly believe, with evidence, and can approve or strike it in Obsidian.

## What exists (verified 2026-12-05)

- The vault is the OneDrive folder `etrm/bess-platform/knowledge` (Mac:
  `~/Library/CloudStorage/OneDrive-Personal/ETRM/bess-platform/knowledge`), already an Obsidian vault
  (`.obsidian/`, `Home.md` with the principle "LLM 起草，主人审核，审核过的才算知识", `provinces/` 27 notes,
  `topics/` Q1–Q16, `playbooks/`, `hermes/briefings/` 158 notes, `agents/`).
- Hermes (ECS) writes into it through Microsoft Graph: `services/knowledge_pool/vault_writer.py`
  (`write_briefing_note`, `write_insight_note`, `_upload`), reads through `vault_reader.py` (15-min
  cache; refuses paths containing "inbox"). OneDrive syncs to the Mac. No S3 or git step.
- Province dossiers: weekly drafts in `provinces/_drafts/`, adopted with 采纳.
- Intake today: **URL** → KB rows + Haiku summary in the reply, no note. **File** → saved to a OneDrive
  data folder; KB ingest only on request or by rule; no note. **记一下** → fact drafts + KB field note +
  a line appended to the province page (the only path that writes markdown). **Chat** → `hermes.conversations`
  / `hermes.insights`, no note.
- Nightly `kb_digest` (18:07 UTC) writes `kp_doc_summaries` (7,578) and `kp_expert_insights`
  (979 in 60 days). The insight inbox mirror has been dry since May; `hermes/memory/approved_insights.md`
  has never been created; knowledge-graph and policy-timeline phases have never run.
- Scraped sources (Feishu docs, news sites, CITIC) reach the KB tables but never the vault.
- A vault write that fails (e.g. expired Graph token) returns `None` with a debug log only.
- Feishu group messages are not captured: the bot receives only DMs and @-mentions; no history call.

## Goals

1. A **source note** for every document or URL that enters the knowledge base, whatever the channel.
2. A fast path for quick notes and forwarded chat text that have no province or structure yet.
3. A daily "what entered the library" note.
4. A weekly, reviewable **认知** (belief) draft built from the insights the pipeline already extracts,
   approved by the owner in Obsidian, and read back by the agents.
5. Vault write failures are visible.
6. Daily notes for chosen Feishu group chats.

## Non-goals

- A new chat UI (Hermes in Feishu is the chat; Obsidian is the reading and editing side).
- WeCom chat text (the client does not expose it; forwarding to Hermes is the route).
- Replacing the knowledge-base tables or the search/RAG path.
- Scoring beliefs against outcomes (later, with the risk/performance and brief projects).
- Running the dormant knowledge-graph / policy-timeline phases.
- Git as the store for source notes (the OneDrive tree's git is stale; the vault is the store).

## Anti-goals

- Agent text presented as reviewed knowledge. Every generated note carries `review_status: draft`
  until the owner changes it; agents treat only `approved` 认知 as their own beliefs.
- Auto-editing pages the owner has reviewed (province pages, playbooks). New material links *to*
  them; Obsidian backlinks show it there.
- Notes without provenance: every note states channel, sender or site, original location and date.
- Chat capture beyond the groups the owner lists; personal chats are never collected.

## Approaches considered

1. **Extend the existing Graph writer and add one librarian job** — notes are produced from the
   knowledge-base rows the pipelines already create. **Chosen:** covers every channel with one
   mechanism, reuses summaries already paid for, no new infrastructure.
2. Write notes at each intake point (URL handler, file handler, each scraper) — immediate, but a
   dozen places to change and scrapers that run outside Hermes would still be missed.
3. A Mac-side job that renders notes from the local replica straight into the vault folder — free
   compute, but the Mac cannot call the LLM, sleeps, and the replica is a day old.

v1 uses 1, plus the immediate write from 2 only for the two interactive paths (URL and file sent to
Hermes), so "within minutes" holds for what the owner sends by hand.

## Design

### Vault layout (new folders only)

```
knowledge/
  inbox/                 quick notes and forwarded text, unfiled
  sources/YYYY/MM/       one note per document or URL
  sources/chats/<group>/ one note per group per day (Stage 3)
  daily/                 YYYY-MM-DD-入库.md — what entered yesterday
  认知/                  approved belief pages, by topic or province
  认知/_drafts/          weekly proposed changes
```

### Source note

`sources/YYYY/MM/<YYYY-MM-DD>-<slug>-<doc_id>.md`, frontmatter:
`note_type: source, doc_id, channel (hermes_file|hermes_url|feishu_doc|news|citic|field_note|other),
title, province, category, published, origin (URL or OneDrive/Feishu path), sender, created,
review_status: draft`.

*(Builder calls)* Channel, origin and sender: the two interactive paths pass them explicitly. For the
librarian path they are derived by fixed rules — `source_name LIKE 'feishu:%'` → `feishu_doc`
(origin = that path); category `futures_weekly` → `citic`; `file_name LIKE 'field_note_%'` →
`field_note`; any other non-null `source_name` → `news` (origin = source name, plus the URL when
`file_name` is one); else `other`. Unknown sender is written as `未知`, never guessed.

Body: summary — first of `kp_doc_summaries.summary_text`, `spot_knowledge_docs.ai_summary`, or a
summary the librarian makes itself (`claude-haiku-4-5` over the first chunks). The nightly `kb_digest`
only summarises ~30 docs, so the librarian cannot wait for it. If the run's summary budget is spent,
the note is written with `summary: pending` and completed on a later run. Then key data points, `[[provinces/<省>]]` and `[[topics/…]]` links where the province or
category is known, and the origin link. No full text (it stays in the knowledge base).

### Stage 1 — notes for everything, daily digest, loud failures

- `vault_writer.write_source_note(doc: dict, summary: str) -> str | None`.
- **Immediate:** the Hermes URL path and the file path call it right after ingest and include the
  note's vault path in the reply. Files that are documents (pdf, docx, pptx, txt, md, images) are now
  KB-ingested by default so they get a note; spreadsheets routed to data folders/ETL are not.
- **Librarian job** in Hermes, nightly after `kb_digest` (18:40 UTC): for every active
  `spot_knowledge_docs` row created since the previous run that has a summary and no note yet, write
  the source note. A small table `staging.vault_notes(path PK, doc_id NULL, channel, origin, sender,
  etag, summary_state, written_at)` records what was written (chat notes have no doc_id).
  A doc updated in place is re-rendered only while its note is untouched (stored eTag still current);
  otherwise the note is left alone and the digest lists it. A deactivated doc keeps its note; the
  digest lists it as 来源已停用. **No backfill**: the first run starts from its own date. Cap 300 notes per run; overflow
  is counted and carried to the next night.
- **Daily digest:** the same job writes `daily/<date>-入库.md` — counts by channel, then the new notes
  grouped by province and category as links, plus the overflow and failure counts. Hermes's morning
  briefing links to it.
- **Who reads what** *(builder call)*: `sources/`, `daily/`, `inbox/` and `认知/_drafts/` are for the
  owner only in v1 — agents keep getting document content through the knowledge-base search, and read
  only approved `认知/` pages from the new folders. The reader's "inbox" refusal becomes a path-segment
  check (a title containing the word must not block a note).
- **One writer per file** *(builder call)*: Hermes never overwrites a file the owner edits. Source and
  daily notes are created once; later changes go through the eTag rule above. Merges into `认知/` pages
  are read-modify-write with an eTag precondition (added to `onedrive_client` if absent); on conflict
  the merge is skipped and retried next run.
- **Failures:** `_upload` returning `None` increments a counter kept in `hermes_settings`; the daily
  data-patrol card shows "知识库写入失败 N" with the last error, and a Graph auth failure sends the
  owner a Feishu message with the re-auth command.

### Stage 2 — quick notes and the 认知 loop

- **Quick notes:** a text or rich-text message to Hermes that starts with `记一下` but yields no
  province fact (pasted chat text included) is saved as `inbox/<timestamp>-<slug>.md` (`note_type: inbox`, sender,
  channel) and acknowledged with its path. The existing province-fact path is unchanged. Feishu "merged
  forward" messages are answered with a request to paste the text (v1 does not fetch their children).
  Spreadsheets (xlsx/xls/csv) are never auto-ingested; today's rule-based routing stays.
  `vault_reader` keeps refusing `inbox/` — unfiled notes are not agent knowledge.
- **Weekly 认知 draft** (Sunday, after the learning digest): from the week's `kp_expert_insights`,
  grouped by province and topic, write `认知/_drafts/<ISO week>.md`. Each proposed belief is one
  checkbox item with a stable id: `- [ ] (B-2026W49-03) <statement> · 置信度 · → 认知/<page>` followed by
  its evidence links and a tag 新增 / 修订 / 矛盾 against the existing page (one `claude-sonnet-4-6`
  call per draft, given the relevant existing pages).
- **Pages:** `认知/省份-<省>.md` and `认知/专题-<topic>.md`, topics taken from the existing `topics/`
  list; the owner can retarget an item by editing the `→` path.
- **Approval in Obsidian:** the owner ticks `[x]` the items to keep, edits wording freely, and sets the
  file's `review_status: reviewed` when done. The next librarian run merges only ticked items into
  their pages with a dated change-log line carrying the id (ids already present are skipped), then
  moves the draft to `认知/_archive/`. Nothing is merged before `reviewed`.
- **Read-back:** `vault_reader` gains an area `认知`; Hermes and the app agents load the relevant
  approved pages (same 15-minute cache). This replaces nothing — agent memory notes keep working.
- *(Plan ruling 2026-12-05)* App agents cannot reach OneDrive, so merged items are mirrored into
  `marketdata.agent_memory` (`category=approved_belief`, `source=认知:<id>`), which the Strategist, Quant
  and Trader already inject; deleting a belief from its page deactivates the row. No app image change.
- *(Plan ruling 2026-12-05)* Owner-tunable parameters (caps, belief confidence floor, item cap) live in
  `守则.md` frontmatter. Re-filing/re-tagging by chat is not built — the owner edits the note in Obsidian.
  Re-render of docs updated in place is dropped: the docs table has no `updated_at` (schema change).

### Stage 3 — Feishu group chats

- A list of group names the owner chooses, in a config file outside the repo.
- Once a day on the Mac at 07:30 CST (launchd, the existing web session `~/feishu-ingest/state.json`,
  same network-wait and stay-awake rules as the nomination collector): read each group's messages for
  the previous CST day and write the raw thread to `sources/chats/<group>/<date>.md` directly in the local
  vault folder (`note_type: chat, group, date, message_count, review_status: draft`; sender and time
  per message; files listed by name).
- A second, light librarian pass at 23:50 UTC (07:50 CST) lists `sources/chats/` through Graph, writes
  a sibling `<date>-摘要.md` for each raw note that has none (the raw note stays Mac-written only), and
  then writes the daily digest so the 08:03 CST morning briefing can link it. If Envision IT later allows a bot in those groups, the bot replaces the browser step
  and the note format stays.

## Schema changes (owner confirmation at deploy)

- New table `staging.vault_notes`.
- New keys in `hermes_settings` (failure counter, last librarian run).

## Risks

- One rotating Graph token carries every vault write — hence the loud failure path.
- Volume: bulk ingests bring ~1,400 docs in a week; the cap and carry-over keep notes flowing without
  flooding one day.
- Document province/category tags are thin (province on ~22 % of docs); notes without tags still get
  written and appear under "未分类" in the digest.
- The web-session chat reader breaks when Feishu changes its page, and needs a QR re-login when the
  session expires.

## Owner decisions (2026-12-05)

1. Stage 3 group list: set later (the config file starts empty; Stage 3 does nothing until it has
   entries). The main Feishu policy source today is the shared folder
   `https://envision-energy.feishu.cn/drive/folder/G6LTfXPIilJKr5dncWAcdbYknRd` — already the
   `shared_root` of the weekly Feishu ingest, so its documents get source notes through the librarian
   from Stage 1. Its re-sync moves from weekly to daily (new and modified documents only) so policy
   documents reach the vault within a day.
2. Documents sent to Hermes are added to the knowledge base by default (spreadsheets excluded).

## Talking to the librarian (Stage 2)

Two surfaces, each for what it is good at — no new UI:

- **Hermes in Feishu is the conversation.** Ask where something was filed and why, ask what arrived on
  a topic, tell it to re-file, re-tag or re-summarise a note, or teach it a rule ("以后把配储政策归到
  专题-配建储能"). Answers are grounded on the vault and the knowledge base and cite note paths.
- **Obsidian is the editing desk.** Editing a note is the strongest feedback; ticking 认知 items is the
  approval step.
- **The librarian's standing instructions are a note:** `knowledge/librarian/守则.md` — what matters to
  the owner, tagging and filing rules, trusted and distrusted sources, summary style. The librarian
  reads it on every run. A rule taught in chat is appended there as a proposed line (marked 待确认)
  that the owner can edit or delete; nothing else changes the librarian's behaviour.
- **Weekly librarian report** (inside the Sunday 认知 draft): what it was unsure how to file, rules it
  proposes, sources that produced nothing useful — as questions for the owner.

Not chosen: a chat panel inside Obsidian (LLM calls cannot run from the Mac; they run on ECS), or a
separate web chat app (one more service to run and pay for).

## Left to the builder

- Slug rules, note body wording, digest layout.
- How the weekly draft groups insights into belief statements.
