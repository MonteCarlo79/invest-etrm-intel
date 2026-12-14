# Codex in the BESS platform repository

This repository is the BESS platform, owned by Claude Code (owner decision, 2026-12-14). Codex's work lives in the OneDrive `work/` folder, and its rules are in `work/AGENTS.md`.

- Read platform code freely. Don't modify code, Git, the KB, the Vault (`knowledge/`), databases or AWS.
- For numbers, query the local replica read-only through the sources in `docs/business_views.md`, and quote the snapshot time (`bash scripts/replica.sh status`).
- Request platform changes with a brief `work/<lane>/任务_<app>_<description>_<YYYYMMDD>.md`. It should cover: objective, sources and tables, verified findings, required change, acceptance criteria and exclusions. Claude Code replies by appending a dated `## 回执` section to the brief.
- Anything unattended belongs to Claude Code: schedules, writes to AWS/RDS/KB/Git, LLM calls made on its own, and outbound messages.
- Keep secrets, private business documents and raw operational records out of this repository.
