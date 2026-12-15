"""滨州 daily bids from the 滨州储能对接群 chat (2026-12-15).

The bidders post the next day's bid as chat text, in one of two alternative modes:
  energy  "明日申报电能量 / 申报充电-80，放电60 / 储能转换效率94%"   (charge/discharge price spread, ¥/MWh)
  调频     "明日申报调频 / 申报价格2元"
plus standalone efficiency corrections ("储能转换率先填93%") and confirmations ("申报策略无需修改").
The submitter account then confirms with a screenshot or 已提交.

Per posting day D (trading day D+1), messages up to the cutoff apply in time order: the last mode
message wins (the other mode's fields are NULL) and the last efficiency wins; nothing carries over
from earlier days. Recalled, late, unlisted-sender and no-change messages are kept in `messages`
with a flag and not applied. The cutoff is a provisional 17:00 (env SHANDONG_BID_CUTOFF=HH:MM).
"""
from __future__ import annotations

import os
import re
from collections import defaultdict
from datetime import date, datetime, time, timedelta
from zoneinfo import ZoneInfo

CST = ZoneInfo("Asia/Shanghai")
ASSET = "binzhou"
BIDDERS = ("高婷婷", "李菲")
SUBMITTERS = ("用户174271",)
_ENERGY = re.compile(r"申报充电\s*(-?\d+(?:\.\d+)?)\s*[，,]\s*放电\s*(-?\d+(?:\.\d+)?)")
_FM_PRICE = re.compile(r"申报价格\s*(\d+(?:\.\d+)?)\s*元")
_EFFICIENCY = re.compile(r"转换(?:效)?率[^\d%]{0,6}(\d+(?:\.\d+)?)\s*%")
_NO_CHANGE = re.compile(r"无需修改|无需更改|不变")


def classify(text: str) -> dict | None:
    """What a message says about the bid; None when it says nothing about it."""
    text = text or ""
    out = {"mode": None, "charge": None, "discharge": None, "efficiency": None, "fm_price": None,
           "no_change": bool(_NO_CHANGE.search(text))}
    e = _ENERGY.search(text)
    f = _FM_PRICE.search(text) if "申报调频" in text else None
    if e:
        out.update(mode="energy", charge=float(e[1]), discharge=float(e[2]))
    elif f:
        out.update(mode="fm", fm_price=float(f[1]))
    effs = _EFFICIENCY.findall(text)
    if effs:
        out["efficiency"] = float(effs[-1])
    if out["mode"] is None and out["efficiency"] is None and not out["no_change"]:
        return None
    return out


def _cutoff() -> str:
    return os.environ.get("SHANDONG_BID_CUTOFF", "17:00")


def _at(day: date, hhmm: str) -> datetime:
    h, m = hhmm.split(":")
    return datetime.combine(day, time(int(h), int(m)), CST)


def _status(day: date, cut: datetime, statuses: list[dict], recalled: set[str]) -> tuple[list | None, str | None]:
    """The day's last bidder template before the cutoff, else the latest default posted by then."""
    live = [s for s in statuses if s.get("states") and s.get("message_id") not in recalled]
    tpl = [s for s in live if s["kind"] == "status" and s["sender"] in BIDDERS
           and datetime.fromisoformat(s["posted_at"]).date() == day and datetime.fromisoformat(s["posted_at"]) < cut]
    if tpl:
        return max(tpl, key=lambda s: s["posted_at"])["states"], "template"
    dft = [s for s in live if s["kind"] == "status_default" and datetime.fromisoformat(s["posted_at"]) <= cut]
    if dft:
        return max(dft, key=lambda s: s["posted_at"])["states"], "default"
    return None, None


def _day(day: date, msgs: list[dict], statuses: list[dict], recalled: set[str], cutoff: str) -> dict | None:
    cut = _at(day, cutoff)
    state = {"mode": None, "charge": None, "discharge": None, "fm_price": None, "efficiency": None}
    mode_msg = eff_msg = last_applied = None
    log, unlisted = [], False
    for m in msgs:
        c = classify(m["text"]) if m["kind"] in ("text", "post") else None
        if c is None:
            continue
        t = datetime.fromisoformat(m["time"])
        entry = {"id": m["id"], "time": m["time"], "sender": m["sender"], "text": m["text"], "flags": []}
        log.append(entry)
        if m.get("recalled"):
            entry["flags"].append("recalled")
        elif m["sender"] not in BIDDERS:
            entry["flags"].append("unlisted")
            unlisted = True
        elif t >= cut:
            entry["flags"].append("late")
        elif c["mode"] is None and c["efficiency"] is None:
            entry["flags"].append("no_change")
        else:
            if c["mode"]:
                state.update(mode=c["mode"], charge=c["charge"], discharge=c["discharge"], fm_price=c["fm_price"])
                mode_msg = m
            if c["efficiency"] is not None:
                state["efficiency"] = c["efficiency"]
                eff_msg = m
            entry["flags"].append("applied")
            if t.hour < 6:
                entry["flags"].append("early")
            last_applied = t
    posted_files = any(datetime.fromisoformat(s["posted_at"]).date() == day and s.get("message_id") not in recalled
                       for s in statuses)
    if not posted_files and not any(e["flags"] != ["recalled"] for e in log):
        return None
    submitted = None
    if last_applied is not None:
        for m in msgs:
            t = datetime.fromisoformat(m["time"])
            if (last_applied < t < cut and m["sender"] in SUBMITTERS and not m.get("recalled")
                    and (m["kind"] in ("image", "post") or "已提交" in m["text"])):
                submitted = m["time"]
                break
    status_24h, source = _status(day, cut, statuses, recalled)
    effective = list(dict.fromkeys(x["id"] for x in (mode_msg, eff_msg) if x))
    texts = list(dict.fromkeys(x["text"] for x in (mode_msg, eff_msg) if x))
    return {"asset_code": ASSET, "trading_day": (day + timedelta(days=1)).isoformat(), "bid_date": day.isoformat(),
            "mode": state["mode"], "charge": state["charge"], "discharge": state["discharge"],
            "efficiency": state["efficiency"], "freq_bid": state["mode"] == "fm", "freq_price": state["fm_price"],
            "status_24h": status_24h, "status_source": source, "submitted_at": submitted,
            "cutoff": cutoff, "cutoff_provisional": True, "unlisted_sender": unlisted,
            "effective_message_ids": effective, "messages": log, "raw_text": "\n---\n".join(texts)}


def derive(messages: list[dict], statuses: list[dict]) -> list[dict]:
    """One bid_daily row per posting day that has a bid-looking message or a posted status file."""
    cutoff = _cutoff()
    recalled = {m["id"] for m in messages if m.get("recalled")}
    by_day: dict[date, list[dict]] = defaultdict(list)
    for m in sorted(messages, key=lambda m: int(m["id"])):
        by_day[datetime.fromisoformat(m["time"]).date()].append(m)
    days = set(by_day) | {datetime.fromisoformat(s["posted_at"]).date() for s in statuses}
    rows = (_day(d, by_day.get(d, []), statuses, recalled, cutoff) for d in sorted(days))
    return [r for r in rows if r]
