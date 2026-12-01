# ERRORS.md — bess-platform

Check this before suggesting approaches to tasks similar to those logged below. If a match is found, skip to what worked.

---

## Fresh image rebuild + psycopg2-only + unpinned sqlalchemy = dead DB (3rd occurrence, 2026-10-28)

**What happened:** deal-structurer v30 deployed clean (rollout COMPLETED, health checks pass — the health path never touches the DB), but every DB read in the app failed with `ModuleNotFoundError: No module named 'psycopg'`. The rebuild pulled `sqlalchemy>=2.1.6` fresh (requirements carry `sqlalchemy>=2.0` unpinned); since sqlalchemy 2.0.38, a bare `postgresql://` URL resolves to the **psycopg v3** driver, and the image shipped only `psycopg2-binary`. Prior occurrences: retail-risk v4 (2026-10-07), mengxi-dashboard v32 (2026-10-10), professor v2 (2026-10-11) — same class, three different images.

**Why it keeps recurring:** the pin pair lives per-image (Dockerfile + requirements.txt); each new/rebuilt image re-derives it from history, and nothing shared enforces it. Rollout health checks never catch it — `_stcore/health` doesn't open a DB connection.

**The rule (from now on):** EVERY image that opens a SQLAlchemy engine ships BOTH `psycopg2-binary` AND `psycopg[binary]` in its Dockerfile pip list + requirements.txt (the psycopg[binary] add costs nothing and makes bare postgresql:// work under any sqlalchemy ≥2.0.38). When touching any Dockerfile's pip block, grep for `psycopg` — if only psycopg2 is present, add `psycopg[binary]` in the same commit. Verify in-container BEFORE deploy (the v84 pattern): `docker run --rm --platform linux/amd64 <img> python -c "import psycopg, sqlalchemy; from sqlalchemy import create_engine; create_engine('postgresql://u:p@127.0.0.1:1/x').connect()"` — OperationalError (network refusal) = driver resolved; ModuleNotFoundError = broken. A pre-deploy "health check that opens a DB connection" would catch the whole class at rollout; consider adding one to the Streamlit apps' health path.

**What worked:** v31 hotfix added `psycopg[binary]` (psycopg 3.3.6 in-image), in-container driver verification passed pre-deploy, jq-swap td:34→35, rollout COMPLETED with working DB reads (user-confirmed banner gone).

---

## `git commit` sweeps the whole index — parallel session's staged work shipped under my message (2026-09-20)

**What happened:** A parallel session had staged (but not committed) a coherent feature REMOVAL (`strategy_experiments`/`quantile_forecast`/leaderboard — code, tests, DDL, UI strings). I ran `git add <my explicit paths> && git commit` — the commit included everything ALREADY in the index, and the push shipped their work to main under my unrelated commit message (2cf7492).

**Why:** `git commit` commits the whole index, not just what you `git add`ed. On a shared OneDrive working tree with parallel sessions, pre-staged foreign content is routine.

**The rule (from now on):** before ANY commit on this tree, run `git status` and look for content that is staged but not yours — **any status letter in column 1, including D (staged deletions are just as sweepable)**. Unstage foreign work first: `git restore --staged <their files>` — never `git checkout`/`reset` it away (that destroys their WIP), just move it out of the index. Then commit. Review `git show <new-commit> --stat` before pushing; if a sweep already shipped and the swept content is coherent/complete (as here), leave it and flag it — do NOT revert intentional work or rewrite pushed history on a shared tree.

**See also:** the 2026-09-14 shared-branch reset incident below — same root cause (shared working tree, multiple sessions).

---

## Parallel session reset a shared feature branch (twice) mid-merge — recovery via reflog (2026-09-14)

**What happened:** Three+ Claude sessions share this repo's working tree. While `feat/price-forecasting` was checked out for merge, a parallel session ran `git reset --mixed 6edc6cd` TWICE (each time after another session had committed on top). Branch tip jumped back 6 commits; ~7 commits of finished, reviewed work appeared "lost", with their content sitting as staged residue in the index. The reflog also showed another session's commit (T18) committed twice, then reset away twice.

**Recovery procedure that worked (nothing lost):**
1. `git reflog -8` — every reset-away commit is still in the object store. Find the LATEST good commit whose parent chain includes all your work (here: `500c377`, whose parent was the fix-wave tip `2d2f624` — a linear continuation, better than cherry-picking).
2. `git stash push -u` FIRST (the unstaged WIP of other sessions must not be destroyed by the hard reset — terraform files + a CLAUDE.md deploy hunk).
3. `git reset --hard <latest-good-commit>`.
4. Restore foreign WIP selectively: `git checkout stash@{0} -- <paths>` for files whose base is unchanged; re-apply single-file hunks manually (Edit tool) when the stash's base predates content now in history (a wholesale checkout would have reverted a legitimate version bump).
5. Verify `git stash show --stat` holds only residue already in history → `git stash drop`.
6. Re-run the test suite, then merge.

**Merge-time trap that followed:** `git checkout main` and `git merge` both refused on OTHER sessions' uncommitted files (CLAUDE.md, terraform). Correct move: stash those files only, merge, `git stash pop` — their WIP survives, merge completes.

**Prevention:** on a shared OneDrive working tree, any session doing `git reset` on a branch it didn't create destroys other sessions' committed work. Before ANY reset on a shared tree: `git log --oneline -5` and confirm every commit is yours. If your session "lost" commits — never re-commit the same work blindly; check `git reflog` first (the T18 work ended up committed 3× in 3 places for exactly this reason).

---

## Hermes build blocked on GitHub payloads (gh CLI, agent-reach) from China network (2026-09-13)

**What didn't work:**
1. `apt-get install gh` from `cli.github.com` — InRelease/keyring fetch OK, but the 15.2MB .deb payload stalled or failed ~6 times over 2h (build VM, host curl, all identical).
2. `pip install https://github.com/.../agent-reach/archive/main.zip` — `github.com` and `objects.githubusercontent.com` both timed out on payload (~6 KB/s trickle at best).
3. Mirror substitutes: npmmirror does NOT proxy github.com/cli/cli releases; `mirror.ghproxy.com` dead; the WeChat Tencent-Lighthouse proxy (WECHAT_PROXY_URL) also timed out for github payloads.
4. `COPY payloads/ /tmp/payloads/` then `pip install /tmp/payloads/x.zip` — "file does not exist" in the image: the repo `.dockerignore` excludes `**/*.zip`, silently dropping the payload from the build context. The COPY step even stays CACHED from the empty-context attempt, so fix the ignore AND bust the cache (change the COPY to name the file directly).
5. Waiting for `cdn.playwright.dev` — 0% forever, same throttle as PyPI.

**What worked:**
- `PLAYWRIGHT_DOWNLOAD_HOST=https://cdn.npmmirror.com/binaries/playwright` (env in Dockerfile) — npmmirror hosts the exact playwright build paths (`/builds/cft/<ver>/linux64/...`); 184MB chromium + 114MB headless-shell downloaded fine.
- For github payloads that have no mirror: fetch host-side with a retry loop (`curl --max-time 90` in a loop — each attempt re-rolls the connection dice; agent-reach's 653KB zip landed within minutes), stage into the build context, and `COPY apps/<app>/payloads/<file> /tmp/<file>` + install from the local path. The gh .deb never landed — but the build's own `apt-get install gh` eventually trickled through after ~20 min of retries, and its completed RUN layer stays cached for every subsequent rebuild, so keep Dockerfile edits AFTER that step byte-identical to preserve the cache.
- Adding `ENV` lines early in a mirror Dockerfile invalidates ALL downstream cache layers — put mirror ENV vars in as early as possible and don't touch them between rebuilds.

**Rule of thumb on this network (2026-09-13):** pypi.org index OK but files.pythonhosted.org dead; github.com API/git OK-ish with retries; cli.github.com + objects.githubusercontent.com + cdn.playwright.dev + files.pythonhosted.org payload CDNs all throttled to unusable. mirrors.aliyun.com (pypi+debian) and cdn.npmmirror.com (playwright) are the two reliable escapes.

---

## Docker build fails on pip install: PyPI CDN unreachable from Mac (2026-09-13)

**What didn't work:**
1. Plain `docker build` — `ERROR: Could not find a version that satisfies the requirement streamlit==1.58.0 (from versions: none)` (pip index fetch failed entirely).
2. Retry — got further, then `ReadTimeoutError: HTTPSConnectionPool(host='files.pythonhosted.org', port=443)` on the first large wheel.
3. `docker build --network host` — same timeout. The failure is at the machine level, not Docker's bridge.

**Root cause:** `files.pythonhosted.org` (PyPI's CDN) stalls from this network — `pypi.org` index works (small responses) but any wheel download hangs. Verified on the host with plain `curl` (exit 28 timeout for a 9MB wheel). VPN on/off made no difference. Small metadata responses succeed; large payloads stall — same signature as the Astrill VPN MTU black-hole seen the same day for Postgres (which VPN-pause fixed, but PyPI stayed broken).

**What worked:** build with Aliyun mirrors injected via a stdin-modified Dockerfile (repo Dockerfile untouched):
```bash
sed -e "s|RUN pip install --no-cache-dir|RUN pip install --no-cache-dir -i https://mirrors.aliyun.com/pypi/simple/|" \
    -e "s|RUN apt-get update|RUN sed -i 's\|deb.debian.org\|mirrors.aliyun.com\|g' /etc/apt/sources.list.d/debian.sources \&\& apt-get update|" \
    apps/<app>/Dockerfile > /tmp/Dockerfile.<app>.mirror
docker build --platform linux/amd64 -f /tmp/Dockerfile.<app>.mirror -t <app>:vN .
```
Whole build (pip + 57MB fonts-noto-cjk) completed in ~4 min at mirror speed. Use for any app build while PyPI is broken from this machine.

**Related:** ECR push of a 348MB image ran at ~800 KB/s (~8 min). Don't mistake a slow push for a stuck one — check `nettop -l 1 -x -P | grep com.docker` for bytes-out progress before retrying.

---

## OneDrive bulk hydration fails instantly with ETIMEDOUT: sync engine not running (Mac)

**What didn't work:**
1. Reading dataless files to trigger hydration — every `read()` failed in <1s with `Errno 60 Operation timed out`, even files that hydrated fine an hour earlier. Not a network timeout: an instant rejection.
2. `fileproviderctl` — this macOS build has no `materialize` command; there is no CLI force-download.
3. Hammering with `ditto`/parallel readers while the engine is down — 100% failure, and the File Provider wedges further (47-min hang `.diag` reports in `/Library/Logs/DiagnosticReports/`).

**Root cause:** only the `OneDrive File Provider.appex` was running; the **main sync engine** (`/Applications/OneDrive.app/Contents/MacOS/OneDrive`) had quit. The appex cannot serve hydration without it. The engine also dies repeatedly under sustained bulk-download load (~1-2h, then every ~5 min when throttled).

**What worked:**
- Check first: `ps aux | grep "OneDrive.app/Contents/MacOS/OneDrive"` — if absent, `open -a OneDrive` and reads succeed within ~15s.
- For 1000+ files: serial-ish hydration script (thread pool ≤3, plain `read()` → mirror to /tmp, skip already-staged by size, idempotent) run in **waves with 3-min pauses** + a **watchdog** that relaunches the engine when it dies:
  ```bash
  while true; do pgrep -f "OneDrive.app/Contents/MacOS/OneDrive" >/dev/null || { open -a OneDrive; sleep 45; }; sleep 30; done
  ```
- OneDrive throttles bulk hydration after ~350-400 rapid downloads; waves outlast the throttle. 1,126 files ≈ 4h wall-clock this way. Faster durable alternative: user pins the folder **"Always Keep on This Device"** in Finder (different, prioritized download path).
- Detect dataless files without triggering hydration: `ls -lO` shows `dataless` flag. First observed 2026-08-28/29, nomination+dispatch ingestion (889 xlsx, 378MB).

---

## Row-by-row INSERT over WAN = hours; batch every bulk load

**What didn't work:**
- `cur.execute(INSERT ... ON CONFLICT)` per 5-min interval row from Mac → RDS Singapore: ~1.7M rows × 5-10ms RTT = 3-5h per ingest run, and looks exactly like a hang (no output for 50+ min).

**What worked:**
- `psycopg2.extras.execute_batch(cur, SQL, rows, page_size=2000)` — same station finished in ~1-2 min. Rule: any ingest >10k rows must batch; per-station `conn.commit()` stays (this network kills long transactions). Applied 2026-08-29 to `services/dispatch_ingest/`.

---

## Trader Excel date typos: verify parsed dates against sheet name / plausible window

**What didn't work:**
- Trusting in-sheet dates: 汇总 workbooks had `2006-01-26…2006-12-26` (trader typed `06-01-26` meaning 2026-06-01; Excel read YY-MM-DD, days advance the MONTH component). Another file had epoch-0 junk cells → 1969/1970 rows in the DB.

**What worked:**
- Repair rule verified against raw cells: year==2006 + sheet title `(\d{1,2})月` → rebuild as `2026-{sheet_month}-{parsed.month:02d}` (parsed.month is the intended day). Drop any other pre-2024 rows. Filter daily dispatch sheets (`M.DD` title) to rows matching the title date — template leftover rows from other months otherwise upsert over the authoritative month file. Implemented in `services/dispatch_ingest/` 2026-08-29.

---


## docker build from OneDrive repo root: context stall + silently missing files (Mac)

**What didn't work:**
1. `docker build .` with the repo on OneDrive as context — hung at `[internal] load build context` (0% CPU, indefinite). OneDrive File Provider stat/hydration stalls the context walk.
2. Staging the context with `rsync -a` — rsync uses `mmap` for reads, and mmap does NOT trigger hydration of dataless OneDrive files. Result: `mmap: Operation timed out` per file, rsync continues past them, and whole directories (e.g. `services/settlement_ingest/`) land in the context as EMPTY dirs. The build succeeds; the app deploys; the tab then dies with `ModuleNotFoundError` in prod. Inspecting `ls | head` of the staged dir is NOT a completeness check — the directory existing ≠ files inside it.

**What worked:**
- Stage the context on local disk with **ditto** (plain `read()` → File Provider hydrates properly), then build from the staged path:
  ```bash
  rm -rf /tmp/ctx && mkdir -p /tmp/ctx/apps
  ditto apps/<app> /tmp/ctx/apps/<app>
  for d in libs services shared auth; do ditto "$d" "/tmp/ctx/$d"; done
  find /tmp/ctx -name "__pycache__" -type d -exec rm -rf {} + ; find /tmp/ctx -name "*Chen*" -delete
  docker build --platform linux/amd64 -f /tmp/ctx/apps/<app>/Dockerfile -t <repo>:<vN> /tmp/ctx
  ```
- **Prove completeness before building:** `diff <(find apps/<app> libs services shared auth -type f | sort) <(cd /tmp/ctx && find ... | sort)` must be empty.
- **Prove the image before pushing:** `docker run --rm --platform linux/amd64 <repo>:<vN> python -c "import <critical modules>"`.
- Note: macOS stock rsync has no `--no-mmap` flag (that would also work where available). First observed 2026-08-10, asset-risk v29 → rebuilt as v30.

**Related (2026-08-11, asset-risk v33):** Docker Hub unreachable from this network (`TLS handshake timeout` on the `FROM python:3.11-slim` metadata Head — buildkit re-checks the registry even when the base image is cached locally). Fix: point the FROM line at AWS's official mirror **in the throwaway build context only** — `FROM public.ecr.aws/docker/library/python:3.11-slim` — and keep the committed Dockerfile on `python:3.11-slim`. Do NOT use third-party mirrors (daocloud etc.) without explicit approval.

---

## docker push to ECR fails: broken pipe through Docker Desktop proxy (Mac)

**What didn't work:**
1. `docker push` retry loop — large blobs (~100–300 MB) died mid-upload with `write tcp ...->192.168.65.1:3128: write: broken pipe`; the same blob failed 3×. docker resumes at layer granularity (whole blob restarts), so big blobs never complete.
2. Restarting Docker Desktop — no change. The 3128 proxy is Docker Desktop's built-in (`http.docker.internal:3128` in `docker info`); macOS had no system proxy and no proxy app running.

**What worked:**
- `docker save <img> -o /tmp/img.tar`, then push from the HOST network with **crane** (bypasses the Docker VM proxy entirely, and crane resumes *within* a blob via PATCH on broken pipes):
  ```bash
  curl -sL -o /tmp/g.tar.gz https://github.com/google/go-containerregistry/releases/latest/download/go-containerregistry_Darwin_arm64.tar.gz
  tar -xzf /tmp/g.tar.gz -C /tmp crane
  aws ecr get-login-password --region ap-southeast-1 | /tmp/crane auth login --username AWS --password-stdin 319383842493.dkr.ecr.ap-southeast-1.amazonaws.com
  /tmp/crane push /tmp/img.tar 319383842493.dkr.ecr.ap-southeast-1.amazonaws.com/<repo>:latest
  ```
- Then run only the ECS section of the deploy script manually (register-task-definition + update-service) — re-running the full script would hit the broken `docker push` again.
- Verify: running task's `imageDigest` must equal crane's reported manifest digest.

**Note for next time:** On the Mac, if docker push to ECR dies with broken pipe to `192.168.65.x:3128`, skip retries — go straight to crane. First observed 2026-08-06 during hermes :163 deploy. **crane v0.21.9 is permanently installed at `~/.local/bin/crane`** (no Homebrew on this Mac) — skip the download steps, just `docker save` + `crane auth login` + `crane push`.

**Refinement (2026-08-10, spot-markets v92):** crane's in-blob PATCH resume does NOT always save a push — a 477 MB image over this link (flows die every ~25 min) exhausted crane's own retries and the process died mid-push. Two fixes that worked: (1) rerun `crane push` in a retry loop — already-committed blobs report `existing blob` and are skipped, only incomplete ones re-upload; (2) tag `:latest` server-side with `crane tag repo:v92 latest` (manifest-only, no second upload). Also: interactive zsh does NOT treat mid-line `#` as a comment (`interactivecomments` off) — keep comments out of pasted command lines.

---

## Bulk DB loads from Mac/home network die mid-transfer (RDS blackholed connections)

**What didn't work:**
1. `scripts/ingest_nodal_csvs.py` original design: one connection per file → TEMP staging table → chunked COPY → single INSERT ON CONFLICT. A 3.5M-row file died at 31 min with `psycopg2.OperationalError: could not receive data from server: Operation timed out / SSL SYSCALL error` — the whole file lost (TEMP staging vanishes with the connection).
2. Per-chunk fresh connections ALONE (first patch) — chunks then *hung indefinitely*: the network blackholes sockets silently and macOS takes 15+ min on TCP retransmits before erroring. Retry logic never fired because no error was raised yet.

**What worked:**
- Per-chunk idempotent upserts (`execute_values` + `ON CONFLICT`, 100k rows, fresh connection per chunk, retry once) — a dead connection costs one chunk.
- **Plus** libpq client-side timeouts in `create_engine(connect_args={...})`: `tcp_user_timeout=120000` (error after 2 min of unacked data), `keepalives_idle=30 / interval=10 / count=3`, `connect_timeout=15`. Without `tcp_user_timeout` the hangs persist.
- Vendor CSV quirks handled at load: mixed date-only/`+08:00` metric_time formats and doubled rows (陕西 2026) → reconstruct metric_time as CST midnight + 15min×(slot−1) (same convention as `services/fengxing/nodal_price.py`), dedupe keep-last.

**Note for next time:** On this network, any single DB transaction >10 min will eventually die. Design bulk loads as per-chunk idempotent from the start, and always set `tcp_user_timeout` — server-side `statement_timeout` does nothing for a client stuck SENDING data.

---

## matplotlib font cache not picking up newly installed CJK font

**What didn't work:**
1. Installing `fonts-noto-cjk` before `pip install matplotlib` in Dockerfile — matplotlib's font cache was built during pip install before the font existed, so `findfont("Noto Sans CJK SC")` returned nothing.
2. Calling `matplotlib.font_manager._rebuild()` — method removed in matplotlib 3.7+; raises `AttributeError`.

**What worked:**
- Install pip packages first, then install `fonts-noto-cjk` via apt-get in a subsequent layer.
- Rebuild cache with `python -c "import matplotlib.font_manager as _fm; _fm.fontManager = _fm.FontManager()"` in the same RUN layer as the apt-get install.
- Add file-scan fallback in app code using `findSystemFonts()` + `addfont()` for robustness.

**Note for next time:** Always install system fonts AFTER pip packages in the Dockerfile. Use `FontManager()` reinstantiation, not `_rebuild()`.

---

## pandas Styler.applymap AttributeError

**What didn't work:**
1. `df.style.applymap(fn, subset=cols)` — `applymap` renamed to `map` in pandas 2.1+.
2. `df.style.map(fn, subset=cols)` — still version-sensitive; the built Docker image repeatedly served old cached code, making it hard to verify the fix was deployed.

**What worked:**
- Remove pandas Styler entirely. Format surplus/deficit columns as plain strings with `+` prefix for positive values. No styling dependency, no version sensitivity.

**Note for next time:** Avoid `df.style` in Streamlit apps — version sensitivity between pandas releases causes hard-to-diagnose errors. Use string formatting or Streamlit's `column_config` instead.

---

## Docker COPY layer caching old code despite --no-cache

**What didn't work:**
1. `docker build --no-cache` — BuildKit's remote cache (inline cache embedded in previously pushed ECR images) was still being used for COPY layers in some cases, resulting in old `app.py` being copied into the image.
2. Multiple version bumps (v9 → v10 → v11 → v12) with `terraform apply` — Terraform state had drifted, reporting "No changes" even though the live task definition still referenced the old image.

**What worked:**
- Disable BuildKit entirely: `$env:DOCKER_BUILDKIT="0"; docker build -f ... -t ... .`
- Verify the fix is in the image before pushing: `docker run --rm <image> grep -n "pattern" /app/path/to/file`
- When Terraform state drifts: `terraform refresh` then `terraform apply` to re-sync state with AWS and detect image tag changes.

**Note for next time:** After any code fix, always verify with `docker run --rm <image> grep` before pushing to ECR. Do not assume `--no-cache` is sufficient when BuildKit is enabled.

---

## ECS service not picking up new image after terraform apply

**What didn't work:**
1. `aws ecs update-service --force-new-deployment` — restarts the service but uses the task definition revision the service already points to, not the latest revision in the registry.
2. `terraform apply` after tfvars image tag change — showed "No changes" due to state drift; no new task definition revision was created.

**What worked:**
1. `terraform refresh` to re-sync state with actual AWS resources.
2. `terraform apply` after refresh — detects image tag drift and creates a new task definition revision.
3. Explicitly point the service to the latest task definition revision:
   ```powershell
   $tdArn = aws ecs describe-task-definition --task-definition <family> --region ap-southeast-1 --query "taskDefinition.taskDefinitionArn" --output text
   aws ecs update-service --cluster bess-platform-cluster --service <svc> --task-definition $tdArn --force-new-deployment --region ap-southeast-1
   ```
4. Verify the running task has the correct image:
   ```powershell
   $task = aws ecs list-tasks --cluster bess-platform-cluster --service-name <svc> --region ap-southeast-1 --query "taskArns[0]" --output text
   aws ecs describe-tasks --cluster bess-platform-cluster --tasks $task --region ap-southeast-1 --query "tasks[0].containers[0].image"
   ```

**Note for next time:** After every deploy, verify the running task's image tag explicitly. `force-new-deployment` alone is not enough if the service's task definition reference is stale. Always check `terraform refresh` before concluding "No changes" is correct.

---

## Streamlit continuous page rerun (greying on/off)

**What didn't work:**
1. `time.sleep() + st.rerun()` inside tab code with a persistent session state flag (`anim_playing = True`) — all tab code runs on every Streamlit rerender regardless of which tab is active, so the animation loop fired on every render indefinitely.
2. Using `st.spinner` inside the render loop for translations — spinner triggered reruns, causing a loop when `_translate_to_zh` was called on every render.

**What worked:**
- `_anim_loop_rerun` one-shot flag: set it before `st.rerun()` in the animation loop; pop it with `.pop()` at the top of the animation init block. If the flag is absent, stop the animation. This makes the rerun self-contained and stops on any non-animation interaction.
- Translations: lazy per-item button inside expander; store result in session state; no automatic translation on render.

**Note for next time:** In Streamlit, never use `st.rerun()` in a loop controlled by a persistent session state boolean without a one-shot guard flag. All tab code runs on every render — treat it as a single flat script, not isolated tab handlers.

---

## bess-map v60 production crash — def-order NameError + _fr_df shadowing (2026-08-07)

**What happened:** v60 deployed with IRR revenue-mix feature crashed the entire app on load: `NameError: load_sysopfee is not defined`. Every user hit a traceback page.

**Root causes (both from the same loader hoist):**
1. `_sof_df = load_sysopfee(_ENG_KEY)` was hoisted to module level (line ~1733) so the geo-map tab could share it, but `def load_sysopfee` stayed at line ~2702 — Streamlit runs top-to-bottom, so the name didn't exist yet. `load_cap_comp`/`load_fr_market` defs were placed correctly; only this one was missed.
2. Latent second crash: the FR-demand section reused `_fr_df` for a localized display frame (`set_index(_t("demand_province"))`), clobbering the shared frame the aux tab reads (`_fr_df["province"]` → KeyError) — only fires when FR market data is non-empty, so it would have hit prod as soon as bug 1 was fixed.

**Why it shipped:** the 18 v60 tests only covered `irr_helpers.py`; nobody executed app.py once before deploy. Unit tests cannot catch module-level execution-order bugs.

**What worked:**
- Headless full-script execution via `streamlit.testing.v1.AppTest` (with env from config/.env) — reproduces module-level crashes locally without a browser. Now the standard pre-deploy smoke test for Streamlit apps.
- Static regression guards in `apps/bess-map/tests/test_app_def_order.py`: (a) no module-level call may precede its def; (b) shared frames `_sof_df/_cc_df/_fr_df` may only be assigned once at module level.

**Follow-up trap found during fix:** `terraform apply` for bess-map would have silently stripped 5 manually-added env vars (LINGFENG_*, OPENAI_API_KEY, DEEPSEEK_API_KEY, HERMES_URL) and reverted BEDROCK_REGION to us-east-1, because tfvars/main.tf had drifted from live (tfvars image was still v48). Reconciled into terraform config before applying. Lesson: after any out-of-band task-def edit, reconcile main.tf in the same session.

**Also:** first v61 push failed to pull on Fargate — image built on arm64 Mac without `--platform linux/amd64`. Rebuild with the flag; verify with `docker buildx imagetools inspect`.

---

## Portal build fails "apps/portal: not found" with a temp-named Dockerfile (Mac, 2026-08-25)

**What didn't work:**
1. Building the portal image with a modified Dockerfile named `Dockerfile.mirror` / `Dockerfile.portal-overlay` at the context root — every COPY failed with `failed to compute cache key ... "/apps/portal": not found`, even with `--no-cache`. Looked like a context/cache problem; it was neither.

**Root cause:** BuildKit resolves ignore rules from `<DockerfileName>.dockerignore` beside the Dockerfile, falling back to the context-root `.dockerignore`. The repo-root `.dockerignore` (141 lines, tuned per-image with `!` re-includes) **excludes `apps/portal/`** with no re-include. The stock build works because `apps/portal/Dockerfile` pairs with `apps/portal/Dockerfile.dockerignore` (which keeps apps/portal, shared, auth). A temp-named Dockerfile silently loses that pairing and inherits the root exclusions.

**What worked:**
- Copy the per-app ignore file to match the temp name: `cp apps/portal/Dockerfile.dockerignore Dockerfile.mirror.dockerignore`, then build with `-f Dockerfile.mirror`. Build succeeded.
- Rule: in this repo, **a Dockerfile and its `<name>.dockerignore` are a pair** — always check/copy both when building with a modified or relocated Dockerfile.
- Separate issue in the same build: **pypi.org times out from this network** (docker.io works). Fix: `-i https://pypi.tuna.tsinghua.edu.cn/simple` in the pip commands (temp Dockerfile only, not committed).

---

## CREATE INDEX CONCURRENTLY parks for hours: leaked idle-in-transaction sessions block snapshot validation (2026-09-06)

**What didn't work:**
1. Assuming a 17 GB trigram GIN build is "just slow" — 3.4 h wall with zero progress. `pg_stat_progress_create_index` showed phase `waiting for old snapshots`, `lockers_done 0/4` the whole time.
2. Waiting for the blockers to clear on their own — pooled app connections hold `idle in transaction` state indefinitely (10 h+ observed).

**Root cause:** two leaked sessions held pre-build snapshots: (a) a Spot Market task's `SELECT ... FROM marketdata.agent_memory` (memory-injection read that never committed — SQLAlchemy autobegin + unclosed `engine.connect()`), (b) a nodal-coverage `COUNT(DISTINCT ...)` from the same task that runs startup ensure-DDL. CONCURRENTLY waits for ALL older snapshots regardless of table. The leak on `agent_memory` also cascade-blocked four queued idempotent DDL ops (`ALTER agent_memory`, `CREATE INDEX ix_agent_memory_app`, `DROP INDEX settlement_ref...`, a `SELECT MAX`).

**What worked:**
- Diagnose before assuming slow: `SELECT phase, lockers_done, lockers_total FROM pg_stat_progress_create_index` + `pg_stat_activity` filtered on `xact_start` older than minutes / `wait_event_type='Lock'`. Identify leaked `idle in transaction` sessions by query text + `client_addr`.
- `SELECT pg_terminate_backend(<pid>)` on the leaked sessions — build finalized in seconds (it was 246698/246699 blocks done, only validation was missing); the queued DDL committed immediately after.
- Prevention (TODO): the `agent_memory` read path in the dashboard agents must use `engine.connect()` as a context manager (or `autocommit`/engine-level `execution_options(isolation_level="AUTOCOMMIT")`) so reads never leave an open transaction in the pool.

## Anthropic API from this Mac: 400 "unsupported countries, regions, or territories"

**What didn't work:** reproducing prod agent behavior locally (deal committee sections) — every direct `api.anthropic.com` call from this network returns 400 region-blocked, even with the real key.

**What worked:** run the probe/migration **inside the prod environment** instead: `aws ecs run-task` with the app's own task definition (inherits PGURL/ANTHROPIC_API_KEY/BEDROCK_REGION) + `containerOverrides` `python -c <script>`, read output from CloudWatch. Pattern also dodges local-PyPI flakiness for DB work: no local psql needed (image has psycopg2). Note `load_dotenv()` does NOT override existing shell env — local `ANTHROPIC_*` (Kimi backend) must be popped first when testing SDK paths.

---

## ECS jq-swap from family-name task-def silently drops hand-added env vars (2026-09-07)

**What didn't work:**
1. `aws ecs describe-task-definition --task-definition bess-platform-hermes` (family name, no revision) → jq-swap + register → td:176. Expected td:173's env + `WECHAT_PROXY_URL`; got terraform's 11 managed vars + the new one — **16 hand-injected vars silently lost** (FEISHU_APP_ID/SECRET, TELEGRAM_BOT_TOKEN, ONEDRIVE_*, FENGXING_API_KEY, HERMES_DB_URL, AZURE_*, DEEPSEEK_*…).
2. Hermes went deaf on Feishu: `if feishu:` false → no WS thread → messages silently dropped (no "Feishu WS connecting..." in logs). Chased three wrong hypotheses first: firewall-rule timing on the new tinyproxy VPS, WeChat TLS fingerprinting (disproved: python urllib through the proxy from the VPS got `js_content`), and Feishu WS delivery sticking to the draining old task.

**Root cause:** family-only describe resolves to the latest ACTIVE *revision*, which was a terraform-registered one carrying only terraform's minimal env subset. The real env had accumulated via hand jq-swaps (td has `ignore_changes=[container_definitions]`), so jq copied the wrong revision's containerDefinitions.

**What worked:**
- Rebuild from the RUNNING revision explicitly: `describe-task-definition --task-definition bess-platform-hermes:173` → same jq → td:177 (31 env vars) → force-new-deployment. Feishu WS connected on boot; WeChat ingest through the China proxy verified end-to-end.
- Rule: **jq-swap td edits must describe the service's current taskDefinitionArn (from `describe-services`), never the family name.**
- Telltale I glossed over: boot logs said `Nodal scraper NOT scheduled: missing FENGXING_API_KEY` — direct evidence of missing env. When a fresh task schedules fewer jobs than before, diff the td env first, not last.

---

## Aliyun WAF / Sogou: datacenter IPs can't scrape bjx/Sogou/sgcc even with headless chromium (2026-09-08)

**What didn't work:**
1. `requests` from the AWS Singapore NAT IP → bjx returns Aliyun-WAF JS shell (`aliyun_waf_*` metas, empty webpack page); weixin.sogou.com returns a 5KB JS gate (no news-list); sgcc provincial sites (daili sources, 31 provinces) TCP-block outright.
2. Same from a Tencent Cloud Shanghai VPS (China *datacenter* IP) — identical failures everywhere except direct mp.weixin.qq.com article fetches (those pass, see WECHAT_PROXY_URL work).
3. Headless chromium (playwright + stealth UA/webdriver-flag) via either IP → bjx escalates to a 滑动验证 slider CAPTCHA (cookie `acw_tc`, title 滑动验证页面, never progresses); Sogou renders a static interactive-captcha UI. Slider/interactive CAPTCHAs are not worth chasing — don't retry headless stealth against them.

**Root cause:** anti-bot systems score IP ASN (datacenter = guilty) jointly with client fingerprint; China datacenter IPs are nearly as bad as foreign ones. Only residential-IP egress changes the verdict (~¥360/月 tunnel proxy).

**What worked / decision:** user declined the residential tunnel — monthly daili/sysopfee/capacity data goes via the bot's manual-upload Excel paths. mp.weixin.qq.com article fetch stays on the Tencent VPS via WECHAT_PROXY_URL. Playwright infra kept in image tag v20260908pw (NOT :latest) for milder JS shells; `services/common/render_fetch.py` remains available.

---

## Fargate CannotPullContainerError from Mac builds: image is arm64, Fargate needs linux/amd64 (2026-09-09)

**What didn't work:**
- Plain `docker build -f apps/asset_risk/Dockerfile -t bess-asset-risk:v65 .` on the Apple-Silicon MacBook → pushed, jq-swapped into td:67 → deployment stuck IN_PROGRESS 10+ min: `CannotPullContainerError: image Manifest does not contain descriptor matching platform 'linux/amd64'`. Default `docker build` on arm64 Mac emits an arm64-only manifest; ECS retries placement forever. Old task keeps serving throughout — no outage, but the rollout never lands.

**What worked:**
- Rebuild with `docker build --platform linux/amd64 ...` (QEMU; re-runs uncached layers slowly), re-push the same tag — the IN_PROGRESS deployment's next placement retry succeeds on its own, no second update-service needed.
- Verify platform BEFORE update-service: `docker buildx imagetools inspect <ecr-uri>:<tag> | grep Platform` must list `linux/amd64` (an `unknown/unknown` attestation entry alongside is normal BuildKit output).
- Verify code actually inside the image: `docker run --rm --platform linux/amd64 --entrypoint grep <image> -c "<unique-string>" /app/<path>`.
- Root cause of the full rebuild: `python:3.11-slim` base had moved (3.11.16), busting cache for the 881MB pip layer.

## ECR push broken pipe on large layers (Mac, no system proxy) (2026-09-09)

**What didn't work:**
1. `docker push` of a ~300MB-compressed layer died 3× with `write tcp ...->192.168.65.1:3128: write: broken pipe`. 192.168.65.1:3128 is Docker Desktop's internal forwarder (`http.docker.internal`); macOS has no system proxy. Small layers and all `aws` CLI calls succeed — only large sustained uploads get killed (same flakiness as github.com being unreachable the day before).
2. `docker push ... | tail -2` masks failures: pipeline exit status is tail's, so `&&`-chained steps (e.g. a second push) run even after "failed to copy". Push unpiped, or `set -o pipefail`.

**What worked:**
- Plain retry — attempt 4 succeeded. Docker re-uploads only missing layers, so each retry starts cheaper; every other layer was already `Layer already exists`.
- If a layer ever never survives: split the Dockerfile's monolithic `RUN pip install -r requirements.txt` into several smaller RUN layers (scipy+numpy / pandas+plotly+streamlit / boto3+anthropic / then -r) so each blob is ≲60MB. Not needed this time.

---

## Vision parsing of TEXT-LAYER settlement bills: silent corruption at scale (灵山 2026-09-09)

**What didn't work:**
1. Routing 广西 灵山 PDFs to the Claude-vision parser produced corruption that aggregate checks never caught: 基本电费 100000 kVA × 21.4 misread as 1000 × 21.4 → **−21,400,000/month** (1000x); digit-level misreads (126704.66 → 126701.63); parent + dotted child rows both ingested (double-count); a hallucinated "total" row (−5,070,890 invented from the real −5,790,601.77 合计); an all-null section header row that violated NOT NULL and rolled back a whole file's transaction.
2. Treating the two identical-looking per-page tables in 电费通知单 as vision duplicates — they are TWO 计量点 (metering points), both real. "Duplicate tables" in a bill ≠ duplicate data.
3. Bucket verification by amount sign — discharge-side rebate rows are negative and pollute any sign-based "charge total". Bucket by the notes prefix (充电结算/放电结算) instead.

**What worked:**
- **Deterministic regex parser on the text layer** (`services/settlement_ingest/parser_guangxi.py`, mirrors the parser_gansu precedent) with the bills' own printed totals as the test oracle: every parse must equal 计量点电费小计 per page and 电费合计/合计 per file (114 tests, fixtures from real bills).
- Row-structure rules that survive bill-format revisions: match energy rows by (N)+label+3-numbers (label may wrap mid-word; 类型 column text may interleave before (N)); match 基本电费/功率因数 blocks by LABEL not row number (numbering shifts: 2026 (11)(12)/(13)-16 vs 2025 (13)(14)/(15)-18); shared column blocks (N)(N…)(元) come in 4-col AND 2-col variants (a 2-col block hid a ¥2.27M 退补 credit); truncate pages at 用电状况栏/备注 — footnote formulas reference (N) too.
- Scanned docs (no text layer) that deterministic parsing can't touch: render to PNG and read values manually, cross-check row sum vs printed 小计 and ×1.13 tax — 5 grid-format 结算单 (2026-03..07) + 2 old-format charge bills verified this way.
- Before/after evidence for any cleanup: full per-file dry-run table (parsed vs printed, OK/MISMATCH) → then delete + insert in ONE transaction → then verify per-month totals == expected. Backup first: `SELECT json_agg(...)` of the doomed rows to a local file (灵山: /tmp/lingshan_backup_20260909.json).
- 电网版上网结算单2/结算依据2 docs overlap the 交易中心 statement — detect by content (`电网名称：广西电网` without `结算依据`) and skip, or they double-count.

---

## Bulk sign flips without per-bill verification + stale-index commit sweep (蒙西 退补, 2026-09-10)

**What didn't work:**
1. Flipping 7 退补 rows to positive on the strength of ONE verified bill (四子王旗 2026-03, printed −216,439.05 refund). Five were wrong: their bills print 退补 as POSITIVE retroactive charges (+218,639.68 etc.) that were already stored correctly as negative. The bill's 电费构成 prints components as SIGNED addends — the same label is a refund one month and a charge the next. Verify every affected bill before bulk sign edits; never infer sign from the label.
2. The 退补 parser regexes dropped the printed minus (`[\d,.]+\.\d{2}` char class has no `-`), so extraction could not distinguish charge from refund at all. Then "negate positives only" made everything a cost. Sign-capture + uniform `stored = −printed` is the only consistent convention (same fix as parser_guangxi had from birth).
3. `git add <explicit paths> && git commit` swept PRE-STAGED index entries along: a stale staged revert (OneDrive hydration gap artifact) of the null-key-drop feature rode into 5abb1a6 and deleted a test file from the repo while it sat intact on disk. Before committing on this repo: `git diff --cached --stat` — if it shows files you didn't just stage, unstage or commit separately.

**What worked:**
- Per-bill ground truth before each correction: extract the printed 退补/功率因数 values from the actual PDFs, set storage = −printed, then verify the month's charge-side total == −(bill 总电费/电费构成). 8 months reconciled to the cent.
- The audit pattern that caught the systemic class: re-parse every charge bill with the fixed parser and diff per book+month vs DB; delta ≈ 2× the mis-signed component.

---

## Terraform apply reverted hand-managed GB service to dead task-def family (2026-09-14)

**Symptom:** Nightly Modo magic-link emails (03:31 + 04:00 SGT) returned the morning after the v106 browser-free fix was deployed and verified; GB app silently downgraded to a 2-month-old build.

**Root cause:** `main.tf`'s `aws_ecs_task_definition.gb_market` + `aws_ecs_service.gb_market` resources point at the DEAD `bess-platform-gb-market` family with no `lifecycle` guard, while the live service is hand-managed on the `bess-gb-market` family via jq-swap. A routine `terraform apply` (12:30 UTC, unrelated session) re-registered the dead family (`:107`, v72 image) and flipped the live service to it, undoing the same-day v106 deploy. The v72 image also carries MODO creds **baked into the image** (no env/secrets in the td, yet Playwright login works) — so the old spam path came back to life instantly.

**What worked:**
- The v72 task's own log stream convicted it: "Email filled" at 19:31:18 and 20:00:10 UTC, matching the emails to the minute. CloudTrail pinned the revert: `UpdateService ... bess-platform-gb-market:107` by terraform-admin.
- Fix = flip service back (`update-service --task-definition bess-gb-market:29`) + add `lifecycle { ignore_changes = [task_definition] }` to `aws_ecs_service.gb_market` (commit b4e3965). A targeted `terraform plan -target=aws_ecs_service.gb_market` returning **"No changes" while the live td differs from config** is the proof the guard is active.

**Rule going forward:** any ECS service whose live task def is hand-managed (jq-swap) MUST have `ignore_changes = [task_definition]` in terraform, or every apply is a revert lottery (same class as hermes td:177→173). Services with this pattern now: hermes, deal-structurer, crystal-ball(-client), gb-market.

## 2026-09-18 — China→RDS TLS block: run DB scripts as one-off Fargate tasks

**Problem:** psycopg2 from the Mac's China IP died at the TLS handshake for hours ("SSL SYSCALL error: EOF detected" / timeout; plain TCP `nc` connects but the handshake is killed). Local phase scripts for 零碳46 were blocked.

**Failed first:** `aws ecs run-task` with base64'd script in container-override env → `InvalidParameterException: Container Overrides length must be at most 8192` once the script exceeded ~6KB (base64 inflates 4/3).

**What works:**
1. One-off Fargate task from the service's CURRENT task def (asset-risk td has `PGURL`, psycopg2, pdfplumber, repo code at `/app`): override command `sh -c "echo $S | base64 -d > /tmp/s.py && python /tmp/s.py"`, script base64 in env var `S`. Output via CloudWatch `/ecs/bess-platform`, stream `asset-risk/asset-risk/<task-id>`.
2. Scripts > ~5.5KB: `gzip.compress(x,9)` then base64 (~3.5x smaller); decompress in-container with `python -c 'import sys,zlib;open("/tmp/s.py","wb").write(zlib.decompress(sys.stdin.buffer.read(),31))'` (stdlib only — slim image has no gzip CLI guarantee).
3. Embedding data literals in shipped scripts: use Python `repr()`, NOT `json.dumps` — JSON `null` is a NameError in Python source.
4. The local route DOES recover (same-day ~14:28 after a dead morning) — background retry loops (20-90 × 2-3 min) eventually land and can run the full transaction locally.

**Also:** ECS Exec is NOT enabled on asset-risk (`enableExecuteCommand: false`) — `execute-command` is not an available shortcut.

## 2026-09-21 — cec.org.cn blocks overseas IPs: China-proxy fallback for scrapers on ECS

**Problem:** CEC coal index backfill task on ECS (Singapore) failed with `ConnectTimeoutError` to `cec.org.cn:443`. The endpoint answers in 0.8s from the Mac (China network) — the block is geo/IP-based, not rate limiting.

**Probe (decisive, run as one-off Fargate task):** direct from ECS → baidu 200, cec.org.cn timeout; via `WECHAT_PROXY_URL` (tinyproxy on Tencent Lighthouse, China egress) → cec.org.cn AND the zdlzs JSON both 200. From the Mac the same proxy times out — Tencent Lighthouse firewall whitelists the hermes NAT EIP only, so "proxy unreachable from Mac" says nothing about its health from ECS. Always probe from ECS itself.

**Fix:** `services/coal_index/cec_scraper.py` `fetch_index` tries direct, on `RequestException` retries via `COAL_INDEX_PROXY_URL` falling back to `WECHAT_PROXY_URL` (already in hermes td env). No-op locally where direct works.

**Rule going forward:** any scraper targeting a China-hosted site that will run on ECS (Singapore) must assume the site may block overseas IPs. Build in the proxy fallback from the start and probe reachability from ECS (one-off run-task), never infer from the Mac.

## 2026-09-23 — Parallel-session index contamination (47e6abf)
**What happened:** `git add <path> && git commit` committed the WHOLE INDEX, sweeping the parallel session's staged (uncommitted) reversal of their own b55e62b merchant-share feature into my writer commit, and it got pushed.
**Why:** two Claude sessions share one index. My earlier "explicit paths in git add" hygiene only controls what I ADD, not what's already STAGED by the sibling session.
**Fix:** plumbing restoration (temp GIT_INDEX_FILE + read-tree + update-index --add --cacheinfo + commit-tree + update-ref) — restored both files to the deliberately-committed b55e62b state without touching their worktree/index. d337dae.
**Rule from now on:** in this shared repo, NEVER bare `git commit` — commit with explicit pathspecs on the commit itself (`git commit -o -- <paths>`), or verify `git status --porcelain` shows only my files staged before committing. First misread made it worse: I restored to f910e07 before noticing their feature commit b55e62b was the correct source — always check `git log --graph` for sibling commits before picking a restore base.
**Cost:** ~20 min + one flip-flop in history; their session's state fully preserved.

## 2026-09-16→23 — LingFeng login outage (7-day ingest gap, all 29 markets)
**What happened:** Every daily LingFeng run since 2026-09-16 20:00 UTC failed login on ALL markets ("Login did not redirect away from login page within 15 s"). Data gap 09-16→09-22 for fundamentals + prices; junk 0.0 price rows written for 09-16/17/18 (poisoned the RT fallback — flattened the nodal dry-run's strategies). User had rotated the SaaS password; task def env was stale.
**Detection gap (the real lesson):** Mac launchd fallback was silently DEAD since Aug 20 ("Operation not permitted" on OneDrive path, exit 126 — macOS permission on CloudStorage). Failures were logged to data_ops_log daily but nobody read them for 7 days. Found only because the nodal dry-run hit a 0.0 price level.
**Fix:** td:8 registered with new password (jq-swap from service's current tdArn — the lingfeng-ingest family is NOT in terraform; the LINGFENG vars in main.tf belong to bess_map), service redeployed, login verified, backfill 09-16→09-22 launched. config/.env updated for the Mac side.
**Follow-ups:** (1) Mac launchd fallback needs the OneDrive permission fixed (move run_daily.sh off CloudStorage or grant FDA) — it is currently NOT a fallback at all. (2) The 0.0-junk-row writer path needs a guard: ingestion should refuse to write all-zero price days. (3) Check why Hermes Data Patrol didn't surface 7 consecutive failed days. (4) terraform.tfvars:128 has an orphan uppercase LINGFENG_PASSWORD (unreferenced, stale value) — user aware.

### Mac launchd LingFeng fallback — FIXED 2026-09-24
Root cause of the Aug 20→Sep 23 silent death: launchd-spawned /bin/bash gets "Operation not permitted" on OneDrive (CloudStorage) paths — macOS privacy permission, not fixable from inside the job. Fix: local clone at `~/bess-platform-lingfeng` (off OneDrive; origin=GitHub, `git pull --ff-only` at run start), plist repointed there (script, WorkingDirectory, logs), reloaded. Verified via kickstart: clean start, env loaded, collecting. The fallback is real again; it is a SECOND collector — upserts are idempotent against the ECS primary.

## 2026-09-28 — executemany INSERTs over the China→Singapore link: ~40k rows ≈ hours

**What happened:** wind_trades loader (41,253 rows) and wind_dispatch_15min backfill (18,528 rows) used SQLAlchemy `conn.execute(insert, list_of_dicts)` (psycopg2 executemany). Over the ~250ms-RTT cross-Pacific link each row is a round trip — both jobs sat silent for 10+ minutes with 0 rows committed (single transaction made it look frozen).

**Fix that worked:** COPY via a temp staging table (`CREATE TEMP TABLE _stage (LIKE target) ON COMMIT DROP` → `cur.copy_expert("COPY _stage (...) FROM STDIN WITH (FORMAT csv)", buf)` → `INSERT INTO target SELECT ... ON CONFLICT DO NOTHING/UPDATE`). One round trip; 41k rows in seconds. Pattern now in `services/wind_settlement/load_trades.py::_copy_rows` and `backfill_dispatch.py`. Use COPY for ANY bulk write from the Mac/China side; reserve executemany for ≤ a few hundred rows.

## 2026-09-28 — "natural key" on content columns collapses real rows (置换 fragments)

**What happened:** First wind_trades DDL used UNIQUE(source_file, trade_type, energy_kind, consumer_unit, volume_mwh, energy_price). Thousands of 置换 (swap) fragments share IDENTICAL values on all those columns (0.17 MWh @338, same file) — ON CONFLICT DO NOTHING silently dropped 26,291 of 41,253 distinct trade lines (41,253 → 14,962).

**The rule:** for trade-confirmations/transaction extracts, content columns are NOT a natural key — duplicates are legal rows. The only safe key is (source_file, row_no) with row_no from the file's own 序号. When a table is fully reproducible from source files, prefer delete+reload over clever keys. (Required a user-confirmed DROP TABLE to fix — schema choices on shared RDS deserve a pause.)

## 2026-09-29 — Index-sweep recurred: staged deletion rode into b5a6f72 despite the rule

**What happened:** commit b5a6f72 (auto-cols fix) swept a foreign staged deletion (`LATEST-IMAGES.md`) + foreign CLAUDE.md edit. The pre-commit `git status` DID show `D  LATEST-IMAGES.md` — I misread the grep output as unstaged-only and ran `git add` + commit anyway. Repaired with a restore commit (9bd8088) after verifying the working tree still carried the manifest (deletion contradicted live state).

**Rule hardening (was: check status before committing):** the check is a HARD GATE, not a glance. Procedure before ANY commit on the shared tree:
1. `git status --porcelain` — if ANY line's index column (first letter) is non-space for a path that isn't mine, STOP: `git reset -q`, re-stage only my paths, re-check.
2. Never run `git add <paths>` while foreign staged content exists — `git add` does not replace the index, it accumulates.
3. After commit, `git show --stat HEAD` and confirm the file list = exactly my paths.

## 2026-10-01 — Capture regen silently no-ops: upsert_capture_daily early-returns when theo is current

**Symptom:** after fixing contaminated prices (河北南网 volume trap) or stale forecasts (河南/辽宁/黑龙江 NaN realized), re-running run_capture_pipeline `--force` reports `days(real)=636` — yet bess_capture_daily keeps the old NaN realized rows.

**Root cause:** the daily capture write (`upsert_capture_daily`) returns early when `theoretical_profit_by_day` is empty, and it's empty whenever the theoretical dispatch is "already up to date" (`[SKIP] ... theoretical already up to date`). So with plain `--force`, realized/forecast ARE recomputed (and land in spot_dispatch_hourly_rt_forecast + spot_prices_hourly_rt_forecast), but the user-facing daily table is never rewritten. Manual join (dispatch table × prices) proves the data is fine.

**Fix:** any historical realized rewrite must use `--force-theoretical` (recomputes theo → theo_profit_by_day non-empty → daily rows written). Plain `--force` only suffices when theo is being rebuilt anyway.

**Also:** realized NaN is stored as literal 'NaN' doubles, not NULL — `df[c].where(df[c].notna(), other=None)` on a float64 series keeps np.nan (comment at run_capture_pipeline.py:449 claims it writes NULL). Query with `col != col` to find them; `IS NULL` finds nothing.

## 2026-10-05 — Forecast-hole days fossilize as "up to date" (山西 78 / 海南 66 NaN-realized days)

**Symptom:** provinces accumulate scattered NaN-realized days (山西 78, 海南 66 over a year), invisible until annual_real is averaged — then the whole arbitrage column reads NaN.

**Root cause chain (3 layers):**
1. The daily cron's forecast generation can skip days per province (ingest failure / timeout / late data) — `spot_prices_hourly_rt_forecast` gets a hole.
2. The capture write still writes the daily row with realized=NaN (stored as literal 'NaN' doubles — the `.where(notna(), None)` wart).
3. The capture-freshness gate (`get_last_capture_day`) treats that NaN row as current → the day is never revisited by the cron and the hole fossilizes.

**Fix:** historical rewrite via `run_capture_pipeline --force --force-theoretical` (in-run forecast builds from the complete price frame; NaN days recover exactly — verified 河南 09-26 to the decimal). The pipeline-level fix still open: the freshness gate must not treat NaN-realized rows as current (recompute when realized IS NaN), or the cron should retry forecast holes.

**Detection query:** `WHERE realized_profit_per_mwh_day::text = 'NaN'` (IS NULL finds nothing; `col != col` fails in postgres which treats NaN = NaN).

## 2026-10-05 — 四川 realized disaster decomposition

**Symptom:** 四川 aggregate realized = −¥17k/MWh/yr despite a working pipeline.

**Decomposition (probe-verified):** (1) 2026-02-08 realized −12,683 ¥/MWh — single outlier day, on a wild February (theo avg 875.6/day vs 100–200 elsewhere; series starts 2026-02-04, likely bad early data); (2) May 2026 model failure — realized −385/day for a month (worst day −33,188% capture) with small positive theo; (3) recovery Jul–Oct (+59/+19/+65/+93). Recent data is healthy; the aggregate is poisoned by Feb+May.

**Lesson:** province-level realized outliers decompose into (a) data-era artifacts (check the era's prices first), (b) genuine model-month failures (leaderboard/model-selection problem), (c) one-off catastrophe days (verify against source before trusting).

## 2026-10-07 — ECR push stalls + silent push failure (retail-risk v4)

**Symptoms:** `docker push` of an ~875 MB layer repeatedly stalled on "Waiting" layers for 30+ min; one push reported exit 0 but the tag never landed in ECR (service then circuit-broke for hours on `CannotPullContainerError ... not found`).

**Root causes (two distinct):**
1. Docker Desktop concurrent uploads on a slow/flaky China→Singapore link deadlock each other. **Fix: `MaxConcurrentUploads: 1` (and downloads) in `~/Library/Group Containers/group.com.docker/settings-store.json`, restart Docker. Push then completed in ~90 s.**
2. Trusting the push's exit code/`tail` output instead of verifying server-side. **Fix: always confirm with `aws ecr describe-images ... | grep <tag>` (or digest match) before registering a td against it.**

**Related:** in-container `pip install` from tuna/aliyun mirrors through QEMU kept corrupting large wheel downloads (hash mismatch) — flaky network path, retry or switch mirror; `psycopg[binary]` itself was never the problem. Also: SQLAlchemy ≥2.0.38 made psycopg **v3** the default `postgresql://` driver — images must ship `psycopg[binary]` (or pin sqlalchemy<2.0.38); unpinned `sqlalchemy>=2.0` in requirements was the latent boot-crasher (v3 image "healthy" at the tg because streamlit stays up serving the exception page).

## 2026-10-10 — OpenInfraMap extraction run-task: 3 failures before exit 0
**Context:** one-shot ECS run-task of services/openinfra/extract_gpkg.py (gpkg→staging.openinfra_*).
1. `KeyError: DB_DSN` — mengxi-dashboard td env uses `PGURL`, not `DB_DSN`. Fix: extractor falls back to PGURL.
2. `ModuleNotFoundError: psycopg` — sqlalchemy 2.x maps bare `postgresql://` to psycopg v3; images ship psycopg2-binary only (same lesson as retail-risk v4). Fix: qualify to `postgresql+psycopg2://` when v3 absent. Do NOT pass DSN with inline password via --overrides env (classifier-flagged; use the td's own PGURL).
3. `UniqueViolation (oim_fid, extent_tag)` — gpkg fid is unique PER TABLE; point and polygon tables share fid values (collision at guangdong). Fix: PK includes geom_type; `--recreate` flag drops+recreates staging for schema changes.
Also: `sh -c` command overrides with sed/$(...) got mangled in JSON escaping — prefer the image's own env (PGURL) and plain `python -m` commands over shell one-liners.

## 2026-10-11 — nodal-pf-daily: 19-day SILENT batch outage (pinned td + ECR lifecycle)
**Symptom:** reports.nodal_pf_node_daily stale at 2026-09-21; no alarms, EventBridge Invocations metric looked fine.
**Root cause chain:** (1) EventBridge target pinned td REVISION (aws_ecs_task_definition.x.arn not arn_without_revision); (2) each terraform apply re-pins the new revision and deregisters the old → 13 days of "TaskDefinition is inactive" FailedInvocations (09-23→10-09); (3) a re-register on 10-10 "fixed" invocation, but the pinned td's image (v29) had been REAPED by the ECR "keep last 5 images" lifecycle → task dies at CannotPullContainerError with ZERO log lines and NO FailedInvocation (RunTask API succeeds, failure is at pull time).
**Detection gap:** zero-log pull failures are invisible to log greps; use CloudTrail lookup-events (RunTask) → taskArn → empty log stream = pull failure signature.
**Fix:** rule target → family ARN (main.tf + put-targets); backfill 5-day chunks via run-task (memory-proven shape, avoids 19-day single-process OOM risk).
**Standing hazard:** ECR keep-last-5 reaps the LIVE service image if ≥5 tags are pushed between deploys — batch jobs pulling that image then die silently. Consider raising lifecycle count or pinning deploy-and-batch images to a long-retention rule.

## 2026-10-17 — 蒙西 nodal price saga: exchange RT-sheet outage → 5 failed union variants → materialized table
**Trigger:** 蒙西 exchange workbook's 实时节点电价 sheet empty from 2026-10-09 (source-side, user-verified 2.59MB file). Fengxing API has the same data independently.
**Failed approaches (5):** (1) per-day union view + UTC ::date anti-join (64-slot days); (2) slot-level instant-equality anti-join (exchange datetime naive CST wall vs fengxing UTC instants — never matches); (3) slot-number equality (exchange mixes clock conventions across days — UTC-day-aligned vs CST-aligned splits); (4) immutable '+08:00' expression indexes (planner still full-scanned 43M rows; valid indexes unused); (5) ANALYZE (no plan change). Every union-query form cost 10-40min/day.
**Root lessons:** the exchange table is UTC-day-aligned (CST day D splits across data_date D-1/D/D+1, varying by era) — only RENDERED (UTC→CST wall) windowing + RENDERED slot-merge is safe. A correct-but-unplannable view is production-useless; materialize once daily instead (scripts→services/mengxi_nodal/mnp96_fill.py, EventBridge 23:40 UTC bess-platform-mnp96-fill-daily). View = naive-timestamp wrapper over md_mengxi_nodal_price_96_filled: day queries 0.1-0.3s.
**Collateral:** (a) `timestamptz AT TIME ZONE text` IS indexable in this PG version (indisvalid=true) — but CREATE OR REPLACE VIEW cannot change a column's type (needs DROP+CREATE); (b) OneDrive served 0-byte placeholders to cp → empty file committed (rescued from run-task override base64); git ops via /tmp clone while the tree is dataless; (c) docker.io egress died mid-deploy — EventBridge rule payloads can EMBED small scripts (base64 in Input) instead of shipping a new image; (d) hermes RECORD_FACT/freshness checks ride the next build, same boat.

## 2026-10-29 — md_id_cleared_energy plant+date index: deadlock → invalid residue → 19-min rebuild
**Trigger:** 蒙西 BESS 日报超时（_RANKING_SQL seq-scan 36M rows > 600s statement_timeout; existing indexes all data_date-first, useless for YTD window + plant_name ANY filter).
**Attempt 1 failed:** CREATE INDEX CONCURRENTLY deadlocked with a PARALLEL session's non-concurrent CREATE UNIQUE INDEX on md_rt_nodal_price (ShareLock-on-vxid vs AccessExclusiveLock on relation). CONCURRENTLY failure leaves an INVALID index behind — IF NOT EXISTS then silently skips rebuild.
**Fix pattern:** check `pg_index.indisvalid` first; DROP IF EXISTS the invalid residue; rebuild CONCURRENTLY; ANALYZE; EXPLAIN-verify plan switch. (idx_md_id_plant_date: 1,123s build under I/O contention; YTD 943K-row index scan 99s vs seq-scan timeout.)
**Lessons:** (1) two Claude sessions doing DDL on the same RDS at once deadlock — LATEST-IMAGES.md coordinates images, not DDL; check pg_stat_activity for active CREATE INDEX before starting your own; (2) always verify indisvalid after a failed CONCURRENTLY build; (3) group-by-plant queries on md_* need plant_name-first composite indexes — date-first indexes can't serve wide YTD ranges.

## 2026-10-31 — 系统运行费 extraction: formula-cell capture + scroll-screenshot vision failure
**Trigger:** backfill May-2026 系统运行费 from per-province 公告 files (33 provinces).
**Bug 1 (formula capture):** PDF text path regex grabbed the 计算关系 formula index ("8 系统运行费用折合度电水平 8=9+10+…+16 0.044318" → captured "8"), and the 分→元 ÷100 guard then disguised it as plausible (上海 written as 0.08). Caught only because 7 provinces printed suspiciously integer values in the dry run. **Lesson: normalize-guards can launder upstream extraction bugs into believable data. Dry-run value distribution review (integers in a 6-decimal column) is what caught it.**
**Fix:** line-based extraction — strip formula tokens (`\d+(=\d+)+` / `(\+\d+){2,}`), take the trailing number; regression tests use the real incident lines (上海/北京/河北/吉林).
**Bug 2 (vision sub-row misreads):** vision on per-province 公告 images misread 山东 (0.09 vs true 0.0705) and 湖南 (0.03 vs 0.050746) — only caught because the provincial 汇总 Excel disagreed. 蒙西=0.0357 exact-match proves vision CAN be exact, but single-file vision is not self-validating. **Cross-check new extraction paths against an independent compilation before writing.**
**Failed approach (2 iterations, abandoned):** extracting monthly values from 394px-wide full-article scroll screenshots (IMG_*.JPG). Describe-probe showed the scroll = 31 per-province mini-tables; at that width the API's downscale makes 6-decimal cells illegible — May validation scored 1/33 then 4/33 (3 bad) across two prompt variants. Scroll code kept in repo (tests pass) but must not feed writes. **Working alternatives:** provincial 汇总及分析.xlsx (deterministic, 5/5 PDF-validated) or per-province monthly 公告 files.
**Data notes:** 青海 provincial+national compilations carry a 2025-05 copy-paste (0.005072); 公告 PDF says 0.038514 — 公告 wins. 蒙西 provincial Excel has #REF! past May → Jun-Oct 2026 蒙西 absent everywhere locally. DB Jun-Oct were already populated from the provincial Excels by an earlier session — verify source coverage before building a backfill.

## 2026-11-02 — Chained `cd` failure ran `git reset --hard` on the shared OneDrive tree (strategist session)

**What happened:** A deploy-prep command `cd /tmp/bess-push && git fetch ... ; git reset --hard FETCH_HEAD && ...` — the Mac had rebooted (Darwin 25.6→27.0), /tmp was wiped, the clone was gone, `cd` failed — and because the rest of the chain was separated by `;` (not `&&`), everything after ran IN THE REPO ROOT: fetch → **reset --hard** on the shared tree → commit+push from the wrong worktree.

**Damage:** local main moved to remote tip + a new commit (the intended spec commit, ironically correct content); unstaged worktree edits overwritten; trader's staged WIP survived as dangling blobs (index had hashed them); stashes untouched.

**Root cause chain:** (1) `cd X && a; b` — the `;` defeats the `&&` guard: when cd fails, `b` runs in the wrong cwd. (2) Reused a /tmp clone path without checking it still exists after reboot (macOS wipes /tmp; memory warned: "NEVER /tmp — macOS wipes on reboot" for worktrees, same for push clones). (3) OneDrive worktree: any reset is content-destructive by default.

**Rules from now on:**
1. NEVER put `git reset --hard` (or any destructive op) in a chain where a prior `cd` can fail — if a scratch dir is needed, `mkdir -p` it first, then `cd` with `|| exit 1` as its own statement.
2. Scratch clones live at `~/bess-push` (home dir survives reboots), never /tmp.
3. On the shared OneDrive tree: object-level plumbing only (hash-object/read-tree/write-tree/commit-tree/update-ref); nothing that writes the worktree.
4. Recovery order when it happens: stop touching the tree → notify other sessions → git fsck dangling blobs for staged content → OneDrive Version History (web) for unstaged → stashes are unaffected by reset.

---

## 2026-11-04 — Province keys: `spot_prices_hourly`/`bess_capture_daily` use Chinese names; silent SKIP on wrong key

**Context:** 安徽 capture-pipeline NaN-day heal (user-reported 4 NaN days on Quant tab). First Fargate run printed `[SKIP] anhui: no hourly prices`, wrote nothing, and the wrapper still claimed "ALL NaN HEALED".

**Root cause chain:** (1) Province key conventions differ per codepath — `services/spot_ingest/provinces.py` maps 安徽→`Anhui`, `services/lingfeng/ingest_province_clearing.py` maps 安徽→`anhui`, but the actual `marketdata.spot_prices_hourly` + `marketdata.bess_capture_daily` rows are keyed by the **Chinese name** (`安徽`). Even the CLAUDE.md example (`--province shandong`) is wrong case/style for these tables. (2) `fetch_hourly_prices` returns empty for an unknown province and the pipeline prints `[SKIP]` and exits 0 — no error. (3) My verification query filtered the same wrong key (`province='anhui'`), saw zero rows, and read it as "no NaN" instead of "no data at all". (4) First ERRORS.md entry was written from the spot_ingest map ("keys are Title Case English") before the probe result came back — that claim was also wrong; probe of DISTINCT province settled it.

**Rules from now on:**
1. Before any single-province pipeline run, confirm the key with `SELECT DISTINCT province` on the target table (one probe task) — do not trust slug maps in any one ingestion module.
2. A `[SKIP] <province>: no hourly prices` line is a FAILED run for backfill purposes — treat exit 0 as success only when the verify query shows the target rows exist.
3. Verify queries must match the write key; zero rows returned = investigate, never "clean".

## 2026-11-05 — v93 waterfall ModuleNotFoundError (libs.trading_book)
**Symptom:** 收益瀑布 tab crashed on October with ModuleNotFoundError: libs.trading_book (the LP nodal-price fallback import).
**Root cause:** the shared root .dockerignore excludes libs/ globally and re-includes subdirs per image (!libs/risk/ etc. for asset_risk). libs/trading_book (created 2026-11-02 for the trading-book work) had no asset_risk exception, so the v93 image silently lacked the package. mengxi-dashboard was unaffected (its exception set covers it).
**Lesson:** when a change adds a NEW top-level package import to an app, verify the built image actually contains it before deploy: `docker run --rm --platform linux/amd64 --entrypoint python <img> -c "import <pkg>"` (or ls the dir). Image COPY layers can also silently serve a stale dockerignore-filtered context — the import-time crash is post-deploy, not build-time.
**Fix:** added !libs/trading_book/ to the asset_risk exceptions; v94/td:96.

---

## 2026-11-06 — LingFeng page rebuild broke the whole collector fleet; two-layer capture fossilization

**Symptom:** 4 provinces dark since 10-06~10 （蒙东/福建/河北南网/安徽）, then ALL 29 markets failing nightly since ~11-03. ops_log: `lingfeng_ingest` failed daily with "Failed chunks". Capture NaN days would not heal despite the 2026-10-05 freshness-guard fix.

**Root cause chain (three independent layers):**
1. **Login no-op:** LingFeng renamed the submit button 登录 → 登 录 (UI rebuild). `button:has-text("登录").first` then matched only the 账号登录/手机登录 tab buttons — click succeeded, no XHR fired, no redirect, 15s timeout. Reproduced locally from the Mac; Enter-key submit in the password field works and is label-independent.
2. **Rebuilt market page:** `.ant-select-selector` gone (now `.ant-select`), `span.down-load-container` gone (导出 is a plain visible button), `input[date-range]` gone (now `.ant-picker input`), tabs are custom `div._tabItem*`, and the page now **defaults to 96点** (hourly ingest needs 24点 → must click explicitly). Market select now supports combobox search — far more robust than virtual-list scrolling.
3. **Upsert fossilization (second half of the 2026-10-05 bug):** the freshness guard made NaN-realized days recompute-eligible, but `upsert_capture_daily` returned early when the theoretical series was empty (theo branch skips as up-to-date) — recomputed realized values were discarded. Fixed: union index + branch-scoped SET (`61f9c8be`, tests in tests/bess_map/test_upsert_capture_daily.py).

**Also this session:**
- 安徽 3 Oct NaN days healed via `--force --force-theoretical` full recompute (Fargate, old image); 2025-01-01 stays NaN (series day 1, no training window — structural).
- `docker push | tail` masked a broken pipe AGAIN — "push exit 0" with nothing in ECR. Crane push + `describe-images` server-side verify is the only acceptable pattern.
- Province keys in spot_prices_hourly/bess_capture_daily are Chinese (`安徽`), contradicting every slug map in code (`Anhui`/`anhui` elsewhere) — probe DISTINCT before any single-province run (entry 2026-11-04).

**Rules from now on:**
1. When a scrape fleet fails, check ops_log per-market first, then reproduce login locally headless — screenshot + request-capture beats reading CloudWatch tea leaves.
2. Never trust a UI label selector for form submit — submit via Enter in the last input, or select by id.
3. After any page rebuild: re-verify granularity defaults (24点 vs 96点) before ingest.
4. A realized-side heal needs theo present for the upsert to fire — post-fix this no longer matters, but on old images `--force --force-theoretical` is required.

## 2026-11-07 — v46/v47 panel NameError crashed all tabs
**Symptom:** mengxi-dashboard every tab crashed with NameError: name 'text' is not defined (found on Book tab).
**Root cause:** the Section 5b nomination-coverage panel used bare `text()`; app.py's convention is lazy alias imports (`from sqlalchemy import text as _sql_text`) per section — `text` never exists at module scope. st.tabs executes ALL sections on every rerun, so a section-local NameError is app-global. The v46 probe verified the query logic but never the app's own scope.
**Lesson:** (1) in this mega-app, any code added to app.py must use the alias-import pattern for sqlalchemy text (or import at use site); (2) an ECS probe of the query path does not prove the app renders — after app.py edits, at minimum `python -c "import py_compile"` plus a grep that every bare `text(` call has a visible import; better: run the panel function against a sqlite harness. (3) Uncached queries in app.py run on every rerun of every tab — wrap with @st.cache_data(ttl=...) on the read helper.
**Fix:** v48/td:63 — alias import + cached panel loader.

## 2026-11-09 — Book tab freshness probe hung the whole mengxi-dashboard (v54)
**Symptom:** v54/td:69 rolled out COMPLETED with clean startup logs, but a run-task probe of the new freshness code took ~8 min for ONE station.
**Root cause:** `SELECT MAX(datetime) … WHERE plant_name LIKE '%name%' AND datetime >= …` on md_id_cleared_energy (36M rows). Every index leads with data_date or (plant_name, data_date); a datetime-only range + leading-wildcard LIKE becomes a filtered scan of the range (>120 s). st.tabs executes every tab on every rerun, so one slow tab blocks the entire app.
**Fix:** rolled back to td:68, then v55: `MAX(data_date) … WHERE plant_name = :exact AND data_date >= …` → idx_md_id_plant_date, ~5 ms.
**Rule:** any new query on md_id_cleared_energy filters on data_date (and exact plant_name), never datetime-only or LIKE '%…%'. Before rolling out a tab change that adds DB reads, time the new queries on prod via a run-task probe — rollout health never exercises tab code.


## 2026-11-09 — Nodal writer schedule dead since ≥2026-11-06 (three stacked faults)
**Symptom:** nodal_strategy_daily stuck at Nov 8; EventBridge FailedInvocations=1 every day. The Nov 8 "repair" (td:5) looked fixed because it was validated by a MANUAL run-task under terraform-admin, which never exercises the scheduler role.
**Root causes:** (1) scheduler role policy allowed ecs:RunTask on `nodal-writer:3` only (terraform pinned `.arn`); out-of-band revisions 4/5 → AccessDenied (CloudTrail RunTask errorCode). (2) td:5 image v48 reaped by ECR keep-5. (3) rule target uses `var.private_subnet_ids` with assign_public_ip=false, but in this account those ARE the public IGW subnets (no NAT route) → ResourceInitializationError reaching ECR. Also tfvars image_mengxi_dashboard was v30 (reaped) — a naive apply would have recreated fault (2).
**Fix:** nodal_writer.tf policy Resource → `${arn_without_revision}:*`; target assign_public_ip=true (same as book-forecast/attribution rules); td:6 on v55; tfvars → v55. Manual run on td:6 with public IP: RUN_DAY 23 plants Nov 10, REGISTER 6.
**Rule:** validate a scheduled job via CloudTrail/FailedInvocations after the NEXT scheduled fire, never by a manual run-task under admin. Do not change private_subnet_ids (also feeds the RDS subnet group).

## 2026-11-09 — WeCom nomination launchd job never worked (Nov 3→9, 14 runs)
**Symptom:** bess_nomination_96 / bess_actual_96 stuck at Nov 2; launchd last exit 1; nobody noticed (exit code unmonitored). Data through Nov 2 came from interactive setup runs.
**Root causes (stacked):** (1) launchd python had no Full Disk Access → rglob over ~/Library/Containers/com.tencent.WeWorkMac returned 0 files SILENTLY (pathlib swallows the permission error) → `scanned: 0` looked like an empty day. (2) `aws` lives in ~/.local/bin, not on launchd's PATH (/usr/bin:/bin:/usr/sbin:/sbin) → FileNotFoundError at ship. (3) Background (launchd) processes cannot materialise OneDrive dataless files: reads fail `[Errno 11] Resource deadlock avoided`; also makes collector.monthly_max_day score real root files as 0 → would wrongly demote complete workbooks.
**Fix (30d69af9):** user granted FDA to the uv python3.13 binary; AWS resolved to an absolute path; job works in WECOM_NOMINATION_ROOT=~/Library/Application Support/bess-platform/nomination (plist env) and mirrors write-only (copy + rename) into data/raw/nomination; scanned==0 now raises.
**Rules:** never let a launchd job READ OneDrive content; test launchd jobs with `launchctl submit`/`kickstart`, not from Terminal (Terminal has FDA + PATH + can hydrate). Hydrating OneDrive with `xargs -P 8` killed the main OneDrive app (instant "Operation timed out") — use -P 2 and `open -a OneDrive` if pgrep shows only the File Provider extension.

## 2026-11-21 — Broken st.pyplot images blamed on ALB/Cognito; real cause was starlette drift
**Symptom:** spot-market Geo Map charts rendered as broken `<img alt="0">`; hard refresh didn't help. bess-map had earlier hit the same symptom and switched to base64-embedded PNGs, blaming "ALB+Cognito proxying" (apps/bess-map/app.py:2474).
**Root cause:** Dockerfiles pinned `streamlit==1.58.0` but not starlette; rebuilds pulled starlette 1.9/1.10. Streamlit 1.58's gzip middleware overrides Starlette internals → 500 on every image/* response (`/media/*.png`, `/favicon.png`). JSON/PDF/CSV unaffected, so health checks passed.
**Fix:** spot-market v61/td:162 (starlette==1.3.1); pin added to all 8 streamlit-1.58 Dockerfiles (b82d8102, 67d0bc50).
**Rule:** for a broken image/media symptom, read the ALB access-log status for `/<app>/media/` first (target_status 5xx = container bug, not the proxy). Pin starlette wherever streamlit is pinned.
**Also (fleet probe launch took 3 tries):** zsh does not word-split unquoted `$VAR` — `git add $F` / `describe-tasks --tasks $ARNS` with several values fail as one argument (use arrays, `"${F[@]}"`); `read A B <<<"$(jq …)"` with two output lines reads only line 1 (network config came through empty); a jq expression with `'` quote escapes inside a single-quoted shell string produced `b64decode(++)` — build the command string in bash and pass it via `jq --arg`.

## 2026-11-23 — Attribution silently dead Nov 7→22 while its rule "succeeded" daily
**Symptom:** reports.bess_asset_daily_attribution last row 2026-11-06; EventBridge Invocations=1, FailedInvocations=0 every day; run log `BATCH <d> 0 / ATTR <d> 0`.
**Root cause:** rule processed only D-1 at 17:45 CST, but md_mengxi_nodal_price_96_filled completes ~2 days late (and fills a day progressively) → `SKIP … no prices` every run; no retry of older days. Two latent traps behind it: `_has_prices` was `LIMIT 1` (a partial day would be solved and then frozen by `_already_computed`), and a day solved before its WeCom nominations arrived never got nominated/cleared rungs.
**Fix:** 129d2cd5 — `catch_up()` rolling window (rule script infra/eventbridge/attribution_daily.py, 10 days), complete-day check (>= 92 slots), `_already_computed` false when LP present + nominated missing + ops rows now exist. Backfilled Nov 7→18 (4 stations) by one-off run-task on td:74.
**Rule:** a daily job that depends on late-arriving inputs must sweep a window, not a single day; "rule fired" is not "rows written" — check the row count the job prints. Same class as mnp96_fill (47b0bd03).

## 2026-11-23 — Trader agent get_dispatch_data returned nothing since 2026-04-21
Tool still read marketdata.ops_bess_dispatch_15min (dead). Now served by libs/trading_book/agent_tools.dispatch_day_payload through AssetBook (562a3070). When a source table is retired, grep every consumer incl. agent tool SQL inside app.py.

## 2026-11-23 — 武川 nominations frozen at 10-13: month-less accumulating file
`220kV旭纯哈乐…电力交易调度计划表.xls` carries no month/date → classified 'other' → `if not dest.exists()` kept only the first copy. Fix d5794f32: stamp by last day sheet (调度计划表MM.DD) → monthly retention. Also: registry price nodes for 阿拉善 pointed at a station name absent from the price table (阿拉腾敖包站; real: 景敖乌珠日储能电站 own node + 阿拉腾站) — probe the table for node names, don't infer them.

## 2026-11-23 — Attribution ladder was all-NULL for its whole history (found during deploy)
**Symptom:** every row of reports.bess_asset_daily_attribution had NULL in all P&L and loss columns (162 days × 4 stations). Book-tab waterfall/backtest and the Trader's get_asset_pnl showed nothing real. The 2026-11-09 "revival" and my own freshness check + morning backfill all counted ROWS / latest dates, never values.
**Root cause:** run_daily_attribution read `total_revenue_yuan` (legacy, NULL since 2026-04) while the LP batch and ops P&L write `total_pnl`; and its scenario map expected legacy names (perfect_foresight_grid_feasible, tt_*) while the batch writes perfect_foresight_hourly. forecast_ols_rt_time_v1 never solves ("no forecast output for target dates"), so `_already_computed` (which required it) was never true.
**Fix:** cf6c5791 — COALESCE(total_pnl, total_revenue_yuan), perfect_foresight_hourly → pf_grid_feasible_pnl, NULL scenarios never overwrite a filled rung, forecast scenario not required. History recomputed (1,052 rows).
**Still empty by design:** tt_forecast_optimal_pnl, tt_strategy_pnl, pf_unrestricted_pnl — no scenario feeds them; waterfall's starting rung (Σ tt_strategy_pnl) is therefore 0.
**Rule:** verify a repair by reading VALUES (a non-null count or a sample row), not row counts or max dates. Freshness ≠ correctness.

## 2026-11-24 — Scheduler rules launching the Streamlit app itself: 40 immortal tasks, ~$1,200/month

**Symptom:** Fargate billed 30–40 vCPU against 10.5 vCPU of real services, climbing ~2 vCPU/day (October ECS bill $1,800 of a $3,228 total).
**Cause 1:** EventBridge rules `bess-{pjm,ercot,caiso,au}-scheduler-daily` (cron 18:45 UTC, not in terraform) target the app task definition `bess-platform-<mkt>-market` with **no command override**. The container's default CMD is `streamlit run`, which never exits — each rule added one immortal 0.5-vCPU task per day (10 of each were running).
**Cause 2:** `bess-platform-nodal-pf-daily` now takes 40–55 **hours per trading day** at 0.5 vCPU (log: `(196983s)`), and each run covers 5 days, so daily runs pile up (8 concurrent). Slowness coincides with the zone-masked / impact-adjusted LP (tasks 12–13) shipping in mengxi-dashboard v59 (td:74).
**Fix (phase 0):** 4 market rules DISABLED and their 40 tasks stopped; 5 of 8 nodal-pf duplicates stopped (3 kept covering 12–23 Nov). Running compute 34.5 → 12 vCPU.
**Still open:** (a) ~~market rules need a real job command~~ DONE same day: `scheduler_service.py --once` (3226a40a), rules re-enabled on new tds; (b) ~~nodal-pf performance~~ FIXED same day (6ffb84b2, mengxi-dashboard v65/td:79): the subsidy turns the 96-binary MILP into a money-pump relaxation, CBC ran to its 120 s limit per node; now DP-fixed modes + LP, 8 min per day.
**Rule:** a scheduled ECS target must override `command` with something that exits; after creating any rule, check `aws ecs list-tasks --family <fam>` the next day for a task count > expected. Monthly: compare Cost Explorer `APS1-Fargate-vCPU-Hours` ÷ 24 against the sum of service vCPU.

## 2026-11-28 — Nominated/actual scenario P&L inverted since the WeCom source switch
**Symptom:** nominated and cleared-actual rungs beat the perfect-foresight benchmark on 40–60 % of November days at bameng/gushanliang/hangjinqi. Stored `discharge_mwh`/`charge_mwh` equal the workbook's charge/discharge; stored `market_revenue` = −(the table's own Σ MW×0.25×price).
**Root cause:** 44722588 (2026-11-07) pointed `load_ops_dispatch_15min` at `bess_nomination_96`/`bess_actual_96`, which hold positive = discharge, while `_enrich_context_with_ops_dispatch` still negates once (legacy ops-file sign, negative = discharge). Every `nominated_dispatch` / `cleared_actual` row written from the WeCom tables (Apr 21 onward: the 11-08/09 Apr–Sep backfill, every daily run since, and this week's backfills) has discharge/charge swapped, market revenue negated, and compensation computed on the charge volume. gushanliang 11-24 nominated: stored 1.62M, true 0.41M; bameng 11-24: 3.11M vs 0.97M.
**Detours (mine):** first explained the excess as overnight SoC carry-in; then read the workbook `SOC（%）` column as percent (it is a 0–1 fraction) and declared carry-in absent. Both came from not checking the sign/volume contract first.
**Fix:** 41a0974d — the loader inverts WeCom values to the ops-file sign; end-to-end test table → enrich → LP sign. v72 built (probe family only). History needs a real recompute (`run_bess_daily_strategy_analysis`, ~61 s per station-day, with `write_lp_results_to_db` patched to a no-op so PF rows are untouched); transforming stored rows is exact only where prices have not been refilled since (Nov yes, Sep hangjinqi no).
**Rule:** when a source table is swapped, test the sign end to end (table value → stored `discharge_mwh`), not row counts. A battery's SoC column is the physical sign oracle: it rises while power is negative ⇒ negative = charge.

## 2026-11-29 — 蒙西 filled nodal price table is 8 h late (shared by Trader, Quant, asset-risk)
**Symptom:** after the 11-28 sign fix the ladder's actual P&L sat at 49–90 % of bill-settled revenue. Compensation matched the bills almost exactly (bameng Aug 5,579万 vs 5,554万 billed), so volumes were right; the market leg was the gap: ladder −18 to −68万/day vs bill +0.2 to +41万/day.
**Root cause:** `services/mengxi_nodal/mnp96_fill.py` renders `md_rt_nodal_price.datetime` as `(datetime AT TIME ZONE 'UTC') AT TIME ZONE 'Asia/Shanghai'`, i.e. assumes the exchange stores UTC. It stores CST: `md_rt_nodal_price` lines up with `md_id_cleared_energy` at lag ≈ 0, and `md_id_cleared_energy` MW lines up with the WeCom metered MW (CST workbook, SoC-consistent) at lag 0 (corr 0.96–0.997). `md_mengxi_nodal_price_96_filled` (and the pass-through view `md_mengxi_nodal_price_96`) is therefore 31 slots late vs the book frame (zero-lag corr with the cleared price ≈ 0, at −31 slots 0.97–0.99; Aug and Nov, gushanliang and bameng). Correct `metric_time` = exchange `datetime` + 15 min.
**Proof against bills:** metered MW × the aligned exchange price gives the bills' market leg in sign and magnitude (e.g. bameng Sep 56.8 vs 41.0万/day; hangjinqi Sep 5.1 vs 4.4).
**Blast radius:** every reader of the filled table / view — ladder price loader (PF, rungs, nominated/actual valuation), book D-1 forecast, market-impact λ, nodal writer intraday shapes (strategies timed 8 h off), fleet response, `services/bess_map/nodal_pf_daily` (Quant ranking day windows), asset-risk waterfall fallback, nodal forecast backtests, hermes patrol. Numbers I reported 2026-11-23..28 that rest on it are invalid: restriction cost 12–26 %, the writer LP uplift (4–9×), λ, and the 11-28 "desk captures 36–62 % of PF".
**Status:** FIXED 2026-11-29 (5af05dca). Fill v6: exchange `metric_time = datetime + 15 min` (data_date D-1..D), Fengxing CST wall + 15 min, slot derived from the corrected time; validated on 16 days Mar–Nov: lag 0 vs the cleared price, corr 0.98–1.00, median |diff| ¥0. EventBridge `bess-platform-mnp96-fill-daily` re-encoded (live == repo). Table rebuilt 2026-01-01 → 11-28 (6 tasks; 18 days are single-slot because the exchange file for D is missing; consumers skip them). Readers that still treated the view as timestamptz (`+08` bounds / `AT TIME ZONE` bucketing — writer register_strategies, mengxi_nodal/data.py, nodal_trading_tab) fixed in the same commit; deployed mengxi-dashboard v73/td:88 + latest. Downstream recomputed on td:88: λ (all stations), Trader PF/ops scenarios + rungs + Nov book forecasts + attribution (2026-01-01 → 11-27), Quant 蒙西 nodal_pf_node_daily (2026-01-01 → 11-27, delete+rerun per day), asset-risk benchmark legs that used 节点填充价 deleted (5 rows, 2026-09; recompute on view).
**Second trap found during the fix:** a CTE anti-join (exchange-covers-slot) was estimated at ~1.5k rows vs ~149k and ran as a nested loop for 20+ min/day; a point lookup on `ix_rtnp_date_node_dt` runs ~20 s/day.
**Rule:** validate a price table's frame against an independent same-node series (the exchange's own cleared price) by lag correlation before building on it; the v5 "frame fix" (2026-10-30) asserted UTC storage without that check.

## 2026-11-30 — legacy ops dispatch table read with the wrong sign (Jan–Apr ladder actuals negative)
**Symptom:** after the 11-29 price-frame fix, ladder cleared_actual market revenue matched bills from May on, but Jan–Apr was negative against positive bills (gushanliang Mar −663 vs +791万; suyou Mar −99 vs +109).
**Root cause:** `load_ops_dispatch_15min` assumed the legacy `marketdata.ops_bess_dispatch_15min` (2026-01-19 → 04-21) stores negative = discharge and inverted only the WeCom source (11-28 fix). The legacy table is positive = discharge like WeCom: its actual MW matches `md_id_cleared_energy` MW at lag 0 with corr +0.93..+0.99 (same as WeCom, +0.97), and it nets negative per day (charge > discharge by the RTE loss). `libs/trading_book` already read it as positive = discharge.
**Not the cause:** time frame — `interval_start` is timestamptz UTC and `_calc_15min_pnl` converts to Asia/Shanghai before keying. The table's own `nodal_price_excel` matches the rebuilt filled price at lag 0 (0.995–1.00), an independent confirmation of the 11-29 fix.
**Fix:** 6c7245f4 — loader inverts both sources; v74/td:89. Recomputed 01-19 → 04-30 (4 legacy stations). Deleted cleared_actual/nominated rows 01-01 → 01-18 that had no dispatch source in either table (stale writes from an earlier source).
**Rule:** when a sign contract is "shared" by several sources, verify each source independently against an exchange series; the 11-28 fix verified WeCom and asserted the legacy sign from a docstring.

## 2026-12-01 — spot-market v63: new SQLAlchemy code crashed the 跨区通道 tab twice
**Symptom 1 (caught pre-deploy):** delta-build smoke `ModuleNotFoundError: sqlalchemy` — the spot-market image had only psycopg2. Fixed in the Dockerfile (2e4e7fe9).
**Symptom 2 (in prod, v63/td:164):** `ModuleNotFoundError: psycopg` from `create_engine`. `sqlalchemy>=2.0` installed 2.1, which maps plain `postgresql://` to psycopg v3; the image ships psycopg2. Fixed by `services/interconnector/prices.psycopg2_url` (postgresql+psycopg2://), v64/td:165 (178cd56d).
**Rule:** an image smoke test must exercise what fails at runtime (create the engine / open the connection path), not just import modules. Any new `create_engine` in an image without psycopg v3 must pin `postgresql+psycopg2://`.
