"""Physical connectivity vs trade anchors. Pure — no DB, no UI.

Registry and grid snapshot know 内蒙古 as one province; trades use the anchors 锡盟/蒙西/蒙东.
"""
from __future__ import annotations

IM_PROV = "内蒙古"
IM_ANCHORS = {"锡盟", "蒙西", "蒙东"}


def _anchor_channels(cells: list[dict]) -> dict[str, set[str]]:
    return {a: {ch for c in cells if a in (c["send"], c["recv"]) for ch in (c.get("channels") or [])}
            for a in IM_ANCHORS}


def connected_pairs(channels: list[dict], grid_projects: list[dict], cells: list[dict]) -> set[tuple]:
    """(send, recv) pairs that are physically connected (registry + grid snapshot).

    A 内蒙古 side is attributed to every IM anchor that trades over that channel name or with
    that counterpart; the 内蒙古 pair itself is kept only when no IM anchor relates to it.
    """
    raw = [(c["send_prov"], c["recv_prov"], c["name"]) for c in channels]
    raw += [(p["start_prov"], p["end_prov"], p.get("name")) for p in grid_projects
            if p.get("start_prov") and p.get("end_prov")]
    traded = {(c["send"], c["recv"]) for c in cells}
    im_ch = _anchor_channels(cells)
    out: set[tuple] = set()
    for s, r, name in raw:
        if s == r:
            continue
        if IM_PROV not in (s, r):
            out.add((s, r))
            continue
        send_side = s == IM_PROV
        other = r if send_side else s

        def pair(a, send_side=send_side, other=other):
            return (a, other) if send_side else (other, a)

        rel = [a for a in sorted(IM_ANCHORS) if name in im_ch[a] or pair(a) in traded]
        out |= {pair(a) for a in rel}
        if not rel:
            out.add((s, r))
    return out


def province_channels(prov: str, channels: list[dict], cells: list[dict]) -> list[dict]:
    """Registry channels touching prov (send or recv), plus channels named in prov's traded cells."""
    names = {ch for c in cells if prov in (c["send"], c["recv"]) for ch in (c.get("channels") or [])}
    return [c for c in channels
            if prov in (c["send_prov"], c["recv_prov"]) or c["name"] in names]


def channel_partners(prov: str, chans: list[dict]) -> set[str]:
    """Far-end provinces of prov's channels (an IM anchor's own end is 内蒙古)."""
    own = {prov, IM_PROV} if prov in IM_ANCHORS else {prov}
    out = set()
    for c in chans:
        if c["send_prov"] in own:
            out.add(c["recv_prov"])
        elif c["recv_prov"] in own:
            out.add(c["send_prov"])
        else:  # traded over it but neither end is prov (e.g. relayed): both ends are partners
            out |= {c["send_prov"], c["recv_prov"]}
    return out - own


def is_own_channel(prov: str, send_view: bool, ch: dict) -> bool:
    """送出: channel originates at prov (an IM anchor originates at 内蒙古); 受入: terminates at prov.
    Anything else (relay / shared, e.g. 锡泰 for 江苏 seen from 甘肃) is drawn but not summed."""
    if send_view:
        return ch["send_prov"] == prov or (prov in IM_ANCHORS and ch["send_prov"] == IM_PROV)
    return ch["recv_prov"] == prov


def own_remaining_gwh(prov: str, send_view: bool, chans: list[dict], rows: list[dict]) -> tuple[float | None, int, int]:
    """(sum of remaining_gwh over own channels with history or None, own count, own-with-history count).
    `rows` are forward_headroom rows aligned with `chans`."""
    own = [r for c, r in zip(chans, rows) if is_own_channel(prov, send_view, c)]
    rem = [r["remaining_gwh"] for r in own if r["remaining_gwh"] is not None]
    return (sum(rem) if rem else None), len(own), len(rem)
