"""Message reader for the 滨州储能对接群 Feishu chat (2026-12-15).

The 滨州 bids (charge/discharge price spreads, declared efficiency, 调频 bids) are posted as chat
text, not files. This reads the rendered message list of the already-open chat — scrolling only,
never typing — into a JSON store keyed by message id (BINZHOU_ROOT/chat.json):

- Time: Feishu message ids carry the send time (unix seconds) in their top 32 bits.
- Sender: rendered only on the first message of a run, so it is carried forward; system items
  (recall notices, joins) neither take nor break it.
- Recall: a recalled message keeps its id and turns into a system item ("… recalled a message.").
  The stored message is marked `recalled` and keeps its text; ids missing from a scan stay as stored.
- Edit: the same id with new text replaces `text`; the old text goes to `edits`.
- The chat opens at the first unread message, so the reader scrolls down to the newest message
  before it scrolls up to the stop point.
"""
from __future__ import annotations

import json
import re
import time
from datetime import datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

CST = ZoneInfo("Asia/Shanghai")
RECALL = re.compile(r"recalled a message|撤回了一条消息")
# The size starts its line; a file edited in Feishu has "Last updated …" glued after it (2026-12-13).
_SIZE = re.compile(r"^[\d.]+\s*[KMG]?B")

# Copy of services/feishu_groups/scan.py::_JS_ITEMS (that file is the 资管 scan's; left untouched).
_JS_ITEMS = r"""() => Array.from(document.querySelectorAll('.js-message-item')).map(e => {
  const q = s => { const n = e.querySelector(s); return n ? n.innerText.trim() : '' };
  const links = Array.from(e.querySelectorAll('a[href]')).map(a => a.href)
      .filter(h => /feishu\.cn\/(docx|docs|wiki|sheets|base|file|slides|minutes)\//.test(h));
  const body = e.querySelector('.message-section-left') || e;
  return { id: e.id, self: e.classList.contains('message-self'),
           name: q('.message-info-name'),
           text: body.innerText.trim(), links: Array.from(new Set(links)),
           cls: e.className };
})"""

# Scroll the message list's own scroller by dy px and report (scrollTop, scrollHeight, clientHeight).
# Not the mouse wheel: the first live read (2026-12-15) stalled mid-history, and the 滨州 chat is full
# of xlsx preview cards that can take the wheel. Scrolling only — nothing is clicked or typed.
_JS_SCROLL = r"""(dy) => {
  let s = document.querySelector('.js-message-item');
  while (s && !(/(auto|scroll)/.test(getComputedStyle(s).overflowY) && s.scrollHeight > s.clientHeight))
    s = s.parentElement;
  if (!s) return null;
  if (dy) s.scrollBy(0, dy);
  return [Math.round(s.scrollTop), s.scrollHeight, s.clientHeight];
}"""


def msg_time(msg_id: str) -> datetime:
    return datetime.fromtimestamp(int(msg_id) >> 32, CST)


def _kind(cls: str) -> str:
    """As services/feishu_groups/scan.py::_kind, plus `system` for system items."""
    if "system-text" in cls:
        return "system"
    for k in ("card-message", "file-message", "im-image-message", "text-message", "post-message"):
        if k in cls:
            return k.replace("-message", "").replace("im-", "")
    return "other"


def normalize(items: list[dict]) -> list[dict]:
    """Rendered items {id, self, name, text, cls} → messages, oldest first."""
    out, name, done = [], "", set()
    for it in sorted((i for i in items if str(i.get("id", "")).isdigit()), key=lambda i: int(i["id"])):
        if it["id"] in done:
            continue
        done.add(it["id"])
        kind = _kind(it.get("cls", ""))
        text = (it.get("text") or "").strip()
        self_ = bool(it.get("self"))
        if kind != "system" and not self_:
            name = it.get("name") or name
        file_name = file_size = ""
        if kind == "file":
            lines = [ln.strip() for ln in text.splitlines() if ln.strip()]
            file_name = lines[0] if lines else ""
            file_size = next((m[0] for m in map(_SIZE.match, lines[1:]) if m), "")
        out.append({"id": it["id"], "time": msg_time(it["id"]).isoformat(),
                    "sender": "" if kind == "system" else ("我" if self_ else name),
                    "self": self_, "kind": kind, "text": text,
                    "file_name": file_name, "file_size": file_size,
                    "recall_notice": kind == "system" and bool(RECALL.search(text))})
    return out


def merge(store: dict[str, dict], scanned: list[dict]) -> dict:
    """Fold one scan into the store (in place). Never deletes."""
    st = {"new": 0, "recalled": 0, "edited": 0}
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


def _covered(got: dict[str, dict], stop_ts: int) -> bool:
    """A message with a rendered sender name lies before the stop point, so every message from
    the stop point on has its carried-forward sender."""
    return any((int(i) >> 32) < stop_ts and it.get("name") and "system-text" not in it.get("cls", "")
               for i, it in got.items())


STALL_STEPS = 15   # scrolls in a row that change nothing, anywhere in the list: give up on that direction


def collect(evaluate, wheel, stop_before: datetime, max_steps: int = 150) -> list[dict]:
    """Scroll loop over evaluate() (the rendered items) and wheel(dy) (dy > 0 = towards newer),
    which returns (scrollTop, scrollHeight, clientHeight) after the scroll, or None if unknown.
    Down to the newest message first, then up until stop_before is covered or the top is
    reached. Only the upward walk, which is contiguous from the bottom, can cover stop_before:
    the 2000 px downward jumps skip messages, and the opening view (the unread divider) may
    already hold older messages. An end counts only where the list really ends (3 quiet scrolls
    at the bottom, 6 at the top); a list that stops moving elsewhere is given up after
    STALL_STEPS. Returns the raw items, oldest first."""
    got: dict[str, dict] = {}
    walk: set[str] = set()
    steps = 0

    def take() -> None:
        for it in evaluate():
            if str(it.get("id", "")).isdigit():
                prev = got.get(it["id"]) or {}
                got[it["id"]] = {**it, "name": it.get("name") or prev.get("name", "")}
                walk.add(it["id"])

    def scroll(dy: int, progress, at_edge, quiet_needed: int, done=lambda: False) -> None:
        nonlocal steps
        quiet = idle = 0
        while steps < max_steps and not done():
            mark = progress()
            pos = wheel(dy)
            steps += 1
            take()
            if progress() != mark:
                quiet = idle = 0
                continue
            idle += 1
            if pos is None or at_edge(pos):
                quiet += 1
            if quiet >= quiet_needed or idle >= STALL_STEPS:
                return

    take()
    scroll(2000, lambda: max((int(i) for i in got), default=0),
           lambda p: p[0] + p[2] >= p[1] - 4, 3)
    stop_ts = int(stop_before.timestamp())
    walk.clear()
    take()
    scroll(-700, lambda: len(got), lambda p: p[0] <= 0, 6,
           lambda: _covered({i: got[i] for i in walk}, stop_ts))
    return [got[i] for i in sorted(got, key=int)]


def stop_point(store: dict, now: datetime, window_h: int) -> datetime:
    """Re-read the last window_h hours, or back to the newest stored message if that is older.
    An empty store reads the whole history (the 滨州 chat starts 2026-12-03)."""
    if not store:
        return datetime(2000, 1, 1, tzinfo=CST)
    return min(now - timedelta(hours=window_h), msg_time(max(store, key=int)))


def load_store(path: Path) -> dict:
    try:
        return json.loads(Path(path).read_text(encoding="utf-8"))
    except FileNotFoundError:
        return {}


def save_store(path: Path, store: dict) -> None:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(json.dumps({i: store[i] for i in sorted(store, key=int)}, ensure_ascii=False, indent=1),
                   encoding="utf-8")
    tmp.replace(path)


def read_and_store(pg, path: Path, window_h: int = 72) -> dict:
    """Read the open chat into the store at `path`. Returns merge stats plus scanned/newest."""
    store = load_store(path)
    stop = stop_point(store, datetime.now(CST), window_h)

    def wheel(dy: int):
        pg.evaluate(_JS_SCROLL, dy)
        time.sleep(1.2)
        return pg.evaluate(_JS_SCROLL, 0)

    msgs = normalize(collect(lambda: pg.evaluate(_JS_ITEMS), wheel, stop))
    stats = merge(store, msgs)
    save_store(path, store)
    return {**stats, "scanned": len(msgs), "newest": msgs[-1]["time"] if msgs else None}
