"""Read-only capture of the lane-01 trading groups (储能交易小组), in the 资管 scan's browser pass.

Codex's brief work/01_trading/任务_feishu_groups_储能交易小组每日汇总_20261218.md. Unlike scan.read_group (the
four 资管 groups, unchanged):
- the group must be listed in the chat list: no typed-search fallback, and the opened chat's title is checked;
- the list is scrolled through its own scroller (image and file cards can swallow the mouse wheel), and every
  pass re-reads the last LOOKBACK_H hours, so edits and recalls are picked up;
- senders are carried forward in render order (the low bits of an id are not a sequence); system items such
  as recall notices neither take nor break the run;
- each image is screenshotted while on screen and OCR'd (RapidOCR); a missing image is marked, never guessed.
Store: STATE_DIR/trading/<group>/store.json, one record per message id, edits and recalls kept; every run's
outcome is appended to runs.jsonl beside it.

  python -m services.feishu_groups.trading_scan --since 2026-12-01      # backfill
"""
from __future__ import annotations

import base64
import json
import re
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from services.feishu_groups import scan as sc  # noqa: E402

CST = timezone(timedelta(hours=8))
LOOKBACK_H = 24
RECALL = re.compile(r"recalled a message|撤回了一条消息")
# Image content, not avatars or emoji: pictures in the message body, as on-screen rectangles (nothing is changed
# on the page; the screenshot is clipped to each rectangle).
_JS_IMAGES = r"""(id) => { const e = document.getElementById(id); if (!e) return [];
  const body = e.querySelector('.message-section-left') || e;
  return Array.from(body.querySelectorAll('img')).filter(i => i.naturalWidth > 80 && i.naturalHeight > 40)
    .map(i => i.getBoundingClientRect()).filter(r => r.width > 40 && r.height > 30)
    .map(r => ({x: r.x, y: r.y, width: r.width, height: r.height})) }"""
# The same pictures at their natural size, copied through an off-page canvas (blob: images are same-origin; the
# page is not changed). null when a picture cannot be copied; the clipped screenshot is the fallback.
_JS_IMAGE_DATA = r"""(id) => { const e = document.getElementById(id); if (!e) return [];
  const body = e.querySelector('.message-section-left') || e;
  return Array.from(body.querySelectorAll('img')).filter(i => i.naturalWidth > 80 && i.naturalHeight > 40).map(i => {
    try { const c = document.createElement('canvas'); c.width = i.naturalWidth; c.height = i.naturalHeight;
          c.getContext('2d').drawImage(i, 0, 0); return c.toDataURL('image/png'); } catch (err) { return null; } }) }"""
_JS_SCROLL = r"""(dy) => {
  let s = document.querySelector('.js-message-item');
  while (s && !(/(auto|scroll)/.test(getComputedStyle(s).overflowY) && s.scrollHeight > s.clientHeight))
    s = s.parentElement;
  if (!s) return null;
  if (dy) s.scrollBy(0, dy);
  return [Math.round(s.scrollTop), s.scrollHeight, s.clientHeight];
}"""
_OCR = None


class GroupNotFound(RuntimeError):
    pass


def group_dir(group: str) -> Path:
    return sc.STATE_DIR / "trading" / group


def kind_of(cls: str) -> str:
    return "system" if "system-text" in cls else sc._kind(cls)


def normalize(items: list[dict]) -> list[dict]:
    """Rendered items, in visible order → messages, oldest first. Stable sort by send second keeps the
    render order of messages sent in the same second."""
    out, name, done = [], "", set()
    for it in sorted((i for i in items if str(i.get("id", "")).isdigit()), key=lambda i: int(i["id"]) >> 32):
        if it["id"] in done:
            continue
        done.add(it["id"])
        kind, text, self_ = kind_of(it.get("cls", "")), (it.get("text") or "").strip(), bool(it.get("self"))
        if kind != "system" and not self_:
            name = it.get("name") or name
        out.append({"id": it["id"], "time": datetime.fromtimestamp(int(it["id"]) >> 32, CST).isoformat(),
                    "sender": "" if kind == "system" else ("我" if self_ else name), "self": self_, "kind": kind,
                    "text": text, "links": it.get("links", []),
                    "recall_notice": kind == "system" and bool(RECALL.search(text))})
    return out


def merge(store: dict[str, dict], scanned: list[dict]) -> dict:
    """Fold one scan into the store (in place); never deletes. A recalled message keeps its id and turns into
    a system item: the stored message is marked recalled and keeps its text."""
    st = {"new": 0, "edited": 0, "recalled": 0}
    for m in scanned:
        old = store.get(m["id"])
        if old is None:
            store[m["id"]] = {**m, "recalled": False, "edits": []}
            st["new"] += 1
            continue
        if m["recall_notice"] and old["kind"] != "system":
            if not old.get("recalled"):
                old["recalled"] = True
                st["recalled"] += 1
        elif m["kind"] == old["kind"] and m["text"] != old["text"] and not old.get("recalled"):
            old.setdefault("edits", []).append(old["text"])
            old["text"] = m["text"]
            st["edited"] += 1
        if not old.get("sender") and m["sender"]:
            old["sender"] = m["sender"]
    return st


def load_store(group: str) -> dict[str, dict]:
    f = group_dir(group) / "store.json"
    return json.loads(f.read_text(encoding="utf-8")) if f.exists() else {}


def save_store(group: str, store: dict[str, dict]) -> None:
    d = group_dir(group)
    d.mkdir(parents=True, exist_ok=True)
    tmp = d / "store.tmp"
    tmp.write_text(json.dumps(store, ensure_ascii=False), encoding="utf-8")
    tmp.replace(d / "store.json")


def log_run(group: str, rec: dict) -> None:
    group_dir(group).mkdir(parents=True, exist_ok=True)
    with open(group_dir(group) / "runs.jsonl", "a", encoding="utf-8") as f:
        f.write(json.dumps({"time": datetime.now(CST).isoformat(timespec="seconds"), **rec}, ensure_ascii=False) + "\n")


def open_group(pg, group: str) -> None:
    """Click the group in the chat list and check the opened chat's title. Read-only: an unlisted group
    raises GroupNotFound (nothing is typed into Feishu)."""
    pg.goto(sc.MESSENGER, timeout=90000, wait_until="domcontentloaded")
    time.sleep(5)
    if "accounts." in pg.url or "/login" in pg.url:
        raise sc.SessionExpired(pg.url)
    g = pg.get_by_text(group, exact=True).first
    try:
        g.wait_for(timeout=90000)
    except Exception as ex:
        if "accounts." in pg.url or "/login" in pg.url:
            raise sc.SessionExpired(pg.url) from ex
        raise GroupNotFound(group) from ex
    g.click()
    time.sleep(6)
    if sc.OFFLINE.search(pg.inner_text("body")[:5000]):
        raise RuntimeError("Feishu offline banner")
    if pg.get_by_text(group, exact=True).count() < 2:  # the chat list entry plus the open chat's header
        raise RuntimeError(f"title check failed: {group} is not the open chat")


def collect(pg, stop_ts: int, max_steps: int, shots: Path) -> tuple[list[dict], dict[str, list[str]]]:
    """Scroll up until a message at or before stop_ts (unix s) is on screen, or the top. Items come back in
    visible order: by send second, then later-revealed (older) first, then position on screen."""
    got: dict[str, dict] = {}
    pos: dict[str, tuple[int, int]] = {}
    images: dict[str, list[str]] = {}
    quiet = 0
    for step in range(max_steps):
        before = len(got)
        for k, it in enumerate(i for i in pg.evaluate(sc._JS_ITEMS) if str(i.get("id", "")).isdigit()):
            if it["id"] in got:
                continue
            got[it["id"]], pos[it["id"]] = it, (step, k)
            if "im-image-message" in it.get("cls", "") or "post-message" in it.get("cls", ""):
                images[it["id"]] = snap(pg, it["id"], shots)
        if got and min(int(i) >> 32 for i in got) <= stop_ts:
            break
        quiet = quiet + 1 if len(got) == before else 0
        if quiet >= 6:  # top of history
            break
        pg.evaluate(_JS_SCROLL, -700)
        time.sleep(1.2 if quiet < 3 else 3)
    order = sorted(got, key=lambda i: (int(i) >> 32, -pos[i][0], pos[i][1]))
    return [got[i] for i in order], images


def snap(pg, msg_id: str, shots: Path) -> list[str]:
    """Screenshot the image(s) of one message while it is on screen; [] when none could be taken."""
    out = []
    try:  # pictures load lazily, only once on screen: bring the message to the middle and wait for them
        pg.evaluate("(id) => { const e = document.getElementById(id); if (e) e.scrollIntoView({block: 'center'}) }", msg_id)
        rects = []
        for _ in range(12):
            time.sleep(0.5)
            rects = pg.evaluate(_JS_IMAGES, msg_id)
            if rects:
                break
        full = pg.evaluate(_JS_IMAGE_DATA, msg_id) if rects else []
        for k, rect in enumerate(rects[:6]):
            shots.mkdir(parents=True, exist_ok=True)
            p = shots / f"{msg_id}_{k}.png"
            data = full[k] if k < len(full) else None
            if data and data.startswith("data:image/png;base64,"):
                p.write_bytes(base64.b64decode(data.split(",", 1)[1]))
            else:
                pg.screenshot(path=str(p), clip=rect, timeout=8000)
            out.append(str(p))
    except Exception:  # noqa: BLE001 - recorded as a missing image, never guessed
        pass
    return out


def ocr(path: str) -> str:
    global _OCR
    if _OCR is None:
        from rapidocr_onnxruntime import RapidOCR
        _OCR = RapidOCR()
    res, _ = _OCR(path)
    return " / ".join(r[1] for r in res or [])


def add_images(store: dict[str, dict], images: dict[str, list[str]]) -> dict:
    """OCR new screenshots into their messages: ocr_status ok, empty (no text found) or missing (no image)."""
    st = {"ocr_ok": 0, "ocr_missing": 0}
    for mid, paths in images.items():
        m = store.get(mid)
        if m is None or m.get("ocr_status") == "ok" or m["kind"] not in ("image", "post"):
            continue
        if m["kind"] == "post" and not paths:
            continue  # a rich-text post without pictures
        texts = []
        for p in paths:
            try:
                texts.append(ocr(p))
            except Exception:  # noqa: BLE001
                texts.append("")
        m["images"] = paths
        m["ocr_text"] = " | ".join(t for t in texts if t)
        m["ocr_status"] = "ok" if m["ocr_text"] else ("empty" if paths else "missing")
        st["ocr_ok" if m["ocr_status"] == "ok" else "ocr_missing"] += 1
    return st


def scan_group(pg, group: str, stop_ts: int, max_steps: int = 120) -> dict:
    open_group(pg, group)
    items, images = collect(pg, stop_ts, max_steps, group_dir(group) / "images")
    store = load_store(group)
    st = merge(store, normalize(items))
    st.update(add_images(store, images))
    save_store(group, store)
    return {"scanned": len(items), **st}


def scan_groups(pg, state: dict, since: datetime | None = None, max_steps: int = 120) -> dict[str, dict]:
    """Every trading group in one browser pass; a failure is logged per group and never stops the others."""
    out = {}
    for g in sc.TRADING_GROUPS:
        last = int(state.get(g, {}).get("last_id", 0))
        stop = int((since or datetime.now(CST) - timedelta(hours=LOOKBACK_H)).timestamp())
        if last and not since:
            stop = min(stop, last >> 32)
        try:
            res = scan_group(pg, g, stop, max_steps)
        except sc.SessionExpired:
            raise
        except Exception as ex:  # noqa: BLE001
            log_run(g, {"ok": False, "error": f"{type(ex).__name__}: {str(ex)[:300]}"})
            try:
                pg.screenshot(path=str(sc.STATE_DIR / f"fail_trading_{datetime.now():%Y%m%d-%H%M}.png"))
            except Exception:  # noqa: BLE001
                pass
            out[g] = {"ok": False, "error": str(ex)[:300]}
            continue
        store = load_store(g)
        if store:
            state[g] = {"last_id": max(int(i) for i in store), "last_run": datetime.now().isoformat(timespec="minutes")}
        log_run(g, {"ok": True, **res})
        out[g] = {"ok": True, **res}
    return out


def main(argv: list[str] | None = None) -> int:
    import argparse
    from playwright.sync_api import sync_playwright
    ap = argparse.ArgumentParser(description="Capture the lane-01 trading groups (read-only).")
    ap.add_argument("--since", type=lambda s: datetime.fromisoformat(s).replace(tzinfo=CST), help="backfill start date")
    ap.add_argument("--max-steps", type=int, default=600)
    a = ap.parse_args(argv)
    st = sc.load_state()
    with sync_playwright() as p:
        br = p.chromium.launch(headless=True)
        ctx = br.new_context(storage_state=str(sc.SESSION), viewport={"width": 1500, "height": 1000})
        try:
            res = scan_groups(ctx.new_page(), st, a.since, a.max_steps)
            ctx.storage_state(path=str(sc.SESSION))
        finally:
            br.close()
    sc.save_state({**sc.load_state(), **{g: st[g] for g in sc.TRADING_GROUPS if g in st}})
    print(json.dumps(res, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
