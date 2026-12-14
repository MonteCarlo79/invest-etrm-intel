# Codex guide for BESS engineering

## Start here

- Confirm the checkout, branch and staged and unstaged changes with `git status --short --branch`. Work in the engineering clone. Keep the OneDrive work folders and private notes outside Git.
- Read `MEMORY.md` for decisions and `ERRORS.md` for past failures before editing. Flag conflicts with recorded decisions. Check current code and tests before relying on dated notes.
- Use `docs/platform-design/data_contracts.md` and `docs/platform-design/implementation_design.md` for design context. Consult `CLAUDE.md` for shared operational details. Its Claude commands, hooks and automatic push instructions do not govern Codex.

## Make focused changes

- Preserve existing apps, routes, scheduled jobs, access controls and database contracts. Follow nearby code and tests. Keep Streamlit views read-first and put calculations in testable modules.
- Reuse ECS, EventBridge and RDS. Keep containers stateless and configuration environment-driven. Put infrastructure in Terraform and schema changes under `db/ddl/`. Preserve `marketdata` and existing `hist_*` tables.
- Keep source data separate and make precedence explicit in canonical views. Use TT province data for market context and TT asset data for nodal prices, forecasts and strategy. Prefer Mengxi ingestion for cleared dispatch and energy when TT is stale or incomplete. Report discrepancies.
- Resolve assets through stable `asset_code` values and alias mappings. Keep agency and owned exposure distinct. For daily P&L, compare unrestricted and grid-feasible perfect foresight with cleared actuals. Add forecast, strategy and nomination steps only where inputs exist. Leave unsupported loss buckets null.
- Include compensation in scenario P&L. Use the latest asset rate effective on or before the trade month. Show the rate, discharge-based compensation, market revenue and total separately. Check `tests/decision_models/test_asset_comp_rate.py` before changing fallback behavior.

## Protect shared work

- Keep secrets, private communications and raw operational records out of tracked files, logs and summaries. Extract PDF text with `~/.codex/scripts/pdf_to_text` before reading it.
- Require explicit approval in the current session before pushing, deploying, changing infrastructure or databases, sending messages, calling external APIs or taking destructive actions. Identify the target and impact first. Approval for a local commit does not authorize a push.
- Before an approved deployment, read `LATEST-IMAGES.md` and verify the running ECS task definition and image digest. Build in AWS. Base changes on the service’s current revision, preserve its environment and recheck for concurrent changes. Verify the rollout and running digest before updating the manifest row and appending history.

## Verify and hand off

- Run relevant tests and `git diff --check`. Review the final diff and index. Distinguish local checks from live verification and state what remains untested.
- For requested commits, name the exact paths, preserve other sessions’ edits and verify each commit’s file list. Never stage the whole tree or push automatically.
- Report changes, evidence and unresolved decisions. At session close, record durable engineering decisions in `MEMORY.md` and recurring failures in `ERRORS.md`. Keep private business details in their designated OneDrive folders.
