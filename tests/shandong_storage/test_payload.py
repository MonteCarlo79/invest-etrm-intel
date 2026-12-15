"""滨州 payload: manifest + chat → rows for the four marketdata tables. Synthetic files and messages."""
import json
from datetime import date, datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import openpyxl
import pytest

from services.shandong_storage import payload as P

CST = ZoneInfo("Asia/Shanghai")
UNIT = "滨州远凌新能源有限责任公司"


def msg(when: str, sender: str, kind: str = "text", text: str = "", file_name: str = "", file_size: str = "",
        recalled: bool = False) -> dict:
    t = datetime.strptime("2026-" + when, "%Y-%m-%d %H:%M:%S").replace(tzinfo=CST)
    return {"id": str((int(t.timestamp()) << 32) | 7), "time": t.isoformat(), "sender": sender, "self": False,
            "kind": kind, "text": text or (f"{file_name}\n{file_size}" if file_name else ""),
            "file_name": file_name, "file_size": file_size, "recall_notice": False, "recalled": recalled, "edits": []}


def entry(name: str, size: str, sender: str, row_date: str, seq: int = 0, path: str = "") -> dict:
    return {"name": name, "size": size, "sender": sender, "row_date": row_date, "seq": seq,
            "downloaded_at": "2026-12-15T10:00:00", "path": path or f"files/2026-12/{name}"}


def book(path: Path, rows: list) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    wb = openpyxl.Workbook()
    for r in rows:
        wb.active.append(r)
    wb.save(path)


def da_rows(price: float) -> list:
    out = [["机组名称", "时刻", "出力", "电量", "电价", "标签", "开停"]]
    for u in (UNIT, UNIT + "(发电)", UNIT + "(用电)"):
        for s in range(1, 97):
            out.append([u, f"{15 * s // 60:02d}:{15 * s % 60:02d}", "-95", "-11.88" if s % 2 else "0",
                        str(price), "储能" if u == UNIT else "", "开机"])
    return out


def write_root(root: Path, manifest: list[dict], messages: list[dict]) -> None:
    root.mkdir(parents=True, exist_ok=True)
    (root / "manifest.jsonl").write_text("".join(json.dumps(e, ensure_ascii=False) + "\n" for e in manifest))
    (root / "chat.json").write_text(json.dumps({m["id"]: m for m in messages}, ensure_ascii=False))


def test_match_files_by_name_size_sender_date():
    a = msg("12-05 20:25:38", "用户174271", "file", file_name="发电侧日前交易结果查询.xls", file_size="39.0 KB")
    b = msg("12-05 21:13:17", "用户174271", "file", file_name="发电侧日前交易结果查询.xls", file_size="39.0 KB")
    out = P.match_files([entry("发电侧日前交易结果查询.xls", "39 KB", "用户174271", "2026-12-05", seq=s) for s in (0, 1, 2)]
                        + [entry("发电侧日前交易结果查询.xls", "39 KB", "用户174271", "2026-12-06")], [a, b])
    assert [(e.get("message_id"), e.get("posted_at")) for e in out[:2]] == [(a["id"], a["time"]), (b["id"], b["time"])]
    assert out[2]["message_id"] == b["id"] and out[2]["seq_overflow"] is True
    assert out[3]["unmatched"] is True and "message_id" not in out[3]


def test_unmatched_file_not_stored(tmp_path):
    write_root(tmp_path, [entry("发电侧日前交易结果查询.xlsx", "39 KB", "用户174271", "2026-12-05")], [])
    book(tmp_path / "files/2026-12/发电侧日前交易结果查询.xlsx", da_rows(118))
    p = P.build(tmp_path)
    assert p["da"] == [] and p["stats"]["unmatched"] == 1


def test_repost_latest_wins(tmp_path):
    m1 = msg("12-05 20:25:38", "用户174271", "file", file_name="发电侧日前交易结果查询.xlsx", file_size="39.0 KB")
    m2 = msg("12-05 21:13:17", "用户174271", "file", file_name="发电侧日前交易结果查询 (1).xlsx", file_size="39.0 KB")
    write_root(tmp_path, [entry("发电侧日前交易结果查询.xlsx", "39 KB", "用户174271", "2026-12-05"),
                          entry("发电侧日前交易结果查询 (1).xlsx", "39 KB", "用户174271", "2026-12-05")], [m1, m2])
    book(tmp_path / "files/2026-12/发电侧日前交易结果查询.xlsx", da_rows(100))
    book(tmp_path / "files/2026-12/发电侧日前交易结果查询 (1).xlsx", da_rows(200))
    p = P.build(tmp_path)
    assert len(p["da"]) == 288 and {r["price"] for r in p["da"]} == {200.0}
    assert {r["trading_day"] for r in p["da"]} == {"2026-12-06"} and {r["posted_at"] for r in p["da"]} == {m2["time"]}
    assert p["stats"]["superseded"] == 1


def _full_root(root: Path) -> None:
    msgs = [msg("12-05 14:44:47", "高婷婷", text="明日申报电能量\n申报充电-80，放电60\n储能转换效率94%"),
            msg("12-05 14:48:35", "用户174271", "image"),
            msg("12-05 14:48:52", "高婷婷", "file", file_name="日前充放电填充模板.xlsx", file_size="10.6 KB"),
            msg("12-05 15:01:15", "用户174271", "file", file_name="日内机组计划出清数据.xlsx", file_size="23.7 KB"),
            msg("12-05 20:25:38", "用户174271", "file", file_name="发电侧日前交易结果查询.xlsx", file_size="39.0 KB"),
            msg("12-08 22:17:54", "用户174271", "file", file_name="调频市场日前出清结果.xlsx", file_size="24.3 KB")]
    write_root(root, [entry("日前充放电填充模板.xlsx", "10.6 KB", "高婷婷", "2026-12-05"),
                      entry("日内机组计划出清数据.xlsx", "23.7 KB", "用户174271", "2026-12-05"),
                      entry("发电侧日前交易结果查询.xlsx", "39 KB", "用户174271", "2026-12-05"),
                      entry("调频市场日前出清结果.xlsx", "24.3 KB", "用户174271", "2026-12-08")], msgs)
    book(root / "files/2026-12/日前充放电填充模板.xlsx",
         [["日前充放电默认填充模板", None], ["时刻点", "运行状态"]] + [[h, "仅充电" if 11 <= h <= 14 else "不充不放"]
                                                                  for h in range(1, 25)])
    book(root / "files/2026-12/日内机组计划出清数据.xlsx",
         [["机组名称", "时刻", "出清计划"]] + [[UNIT, f"{m // 60:02d}:{m % 60:02d}", "0"] for m in range(480, 1441, 15)])
    book(root / "files/2026-12/发电侧日前交易结果查询.xlsx", da_rows(118))
    book(root / "files/2026-12/调频市场日前出清结果.xlsx",
         [["机组名称", "时刻", "是否中标", "出清价格（元MWh）"]]
         + [[u, f"{h}:00", "中标" if h == 3 and u == UNIT else "", "1.00" if h == 3 and u == UNIT else ""]
            for u in (UNIT, UNIT + "(发电)", UNIT + "(用电)") for h in range(1, 25)])


def test_payload_rows_shapes(tmp_path):
    _full_root(tmp_path)
    p = P.build(tmp_path)
    for name in ("da", "id_plan", "fm", "bids"):
        assert p[name], name
        assert all(list(r) == P.COLUMNS[name] for r in p[name]), name
        assert all(isinstance(r["trading_day"], str) and date.fromisoformat(r["trading_day"]) for r in p[name])
    assert {(r["trading_day"], r["market"]) for r in p["fm"]} == {("2026-12-09", "da")}
    assert {r["trading_day"] for r in p["id_plan"]} == {"2026-12-05"}
    bid = p["bids"][0]
    assert (bid["trading_day"], bid["charge"], bid["efficiency"], bid["status_source"]) == ("2026-12-06", -80.0, 94.0, "template")
    for col in ("status_24h", "messages", "effective_message_ids"):
        assert isinstance(bid[col], str) and json.loads(bid[col])
    assert sum(r["mwh"] for r in p["da"] if r["component"] == "net") == pytest.approx(-11.88 * 48)
    assert p["stats"]["unmatched"] == 0 and p["stats"]["da_days"] == 1


def test_since_keeps_recent_trading_days(tmp_path):
    _full_root(tmp_path)
    p = P.build(tmp_path, since=date(2026, 12, 7))
    assert p["da"] == [] and p["bids"] == [] and p["id_plan"] == [] and {r["trading_day"] for r in p["fm"]} == {"2026-12-09"}


def test_cli_prints_counts_without_db(tmp_path, capsys):
    _full_root(tmp_path)
    P.main(["--root", str(tmp_path)])
    out = capsys.readouterr().out
    assert "2026-12-06" in out and "shandong_storage_da_clear_96" in out and "288" in out


def test_ddl_file_matches_module():
    ddl = (Path(__file__).resolve().parents[2] / "db/ddl/marketdata/shandong_storage.sql").read_text()
    assert ddl.strip() == P.DDL.strip()


def test_writer_script_compiles():
    script = P.writer_script("bess-bucket", "zones/shandong_storage_2026-12-15.json")
    compile(script, "writer", "exec")
    assert ".begin() as c:" in script and "zones/shandong_storage_2026-12-15.json" in script


def _run_writer(body: dict, monkeypatch) -> list:
    """Execute the writer script against stand-in boto3/sqlalchemy; returns the executed (sql, params)."""
    import sys
    import types
    calls = []

    class Conn:
        def execute(self, sql, params=None):
            calls.append((sql, params))

    class Begin:
        def __enter__(self):
            return Conn()

        def __exit__(self, *a):
            return False

    sa = types.ModuleType("sqlalchemy")
    sa.create_engine = lambda url: types.SimpleNamespace(begin=Begin)
    sa.text = lambda s: s
    raw = json.dumps(body).encode()
    b3 = types.ModuleType("boto3")
    b3.client = lambda *a, **k: types.SimpleNamespace(
        get_object=lambda **kw: {"Body": types.SimpleNamespace(read=lambda: raw)})
    monkeypatch.setitem(sys.modules, "sqlalchemy", sa)
    monkeypatch.setitem(sys.modules, "boto3", b3)
    monkeypatch.setenv("PGURL", "postgresql://stand-in")
    exec(P.writer_script("bess-bucket", "zones/k.json"), {"__name__": "writer"})
    return calls


def test_writer_replaces_the_shipped_window_per_table(tmp_path, monkeypatch):
    _full_root(tmp_path)
    p = P.build(tmp_path, since=date(2026, 12, 1))
    body = {k: p[k] for k in ("since", "da", "id_plan", "fm", "bids")}
    body["id_plan"] = []                                        # an empty table is left alone
    calls = _run_writer(body, monkeypatch)
    deletes = [(s.split(" WHERE")[0], prm) for s, prm in calls if s.startswith("DELETE")]
    assert deletes == [(f"DELETE FROM marketdata.{P.TABLES[t]}", {"asset_code": "binzhou", "since": "2026-12-01"})
                       for t in ("da", "fm", "bids")]
    inserts = {s.split(" (")[0]: prm for s, prm in calls if s.startswith("INSERT")}
    assert len(inserts["INSERT INTO marketdata.shandong_storage_da_clear_96"]) == 288
    assert "INSERT INTO marketdata.shandong_storage_id_plan_96" not in inserts


def test_build_reports_its_window(tmp_path):
    _full_root(tmp_path)
    assert P.build(tmp_path)["since"] == "2026-12-05"                  # the capture's first trading day
    assert P.build(tmp_path, since=date(2026, 12, 7))["since"] == "2026-12-07"


def test_partial_capture_replaces_only_its_own_days(tmp_path):
    """A capture holding only recent files must not reach back and clear older days in RDS."""
    m = msg("12-08 22:17:54", "用户174271", "file", file_name="调频市场日前出清结果.xlsx", file_size="24.3 KB")
    write_root(tmp_path, [entry("调频市场日前出清结果.xlsx", "24.3 KB", "用户174271", "2026-12-08")], [m])
    book(tmp_path / "files/2026-12/调频市场日前出清结果.xlsx",
         [["机组名称", "时刻", "是否中标", "出清价格（元MWh）"]]
         + [[u, f"{h}:00", "", ""] for u in (UNIT, UNIT + "(发电)", UNIT + "(用电)") for h in range(1, 25)])
    assert P.build(tmp_path)["since"] == "2026-12-09"


def test_ship_uses_the_s3_and_ecs_writer_path(tmp_path, monkeypatch):
    from services.wecom_nominations import run_daily
    _full_root(tmp_path)
    sent, launched = {}, []
    monkeypatch.setattr(run_daily, "_s3_put", lambda tmp, key: sent.update(key=key, body=json.loads(Path(tmp).read_text())))
    monkeypatch.setattr(run_daily, "_launch_writer", launched.append)
    key = P.ship(P.build(tmp_path), "2026-12-15-1200")
    assert key == sent["key"] == "zones/shandong_storage_2026-12-15-1200.json"
    assert sent["body"]["since"] == "2026-12-05" and len(sent["body"]["da"]) == 288
    assert len(launched) == 1 and key in launched[0]
    assert P.ship({"since": None, "da": [], "id_plan": [], "fm": [], "bids": []}, "x") is None and len(launched) == 1


def test_cli_ships_only_when_asked(tmp_path, monkeypatch, capsys):
    _full_root(tmp_path)
    shipped = []
    monkeypatch.setattr(P, "ship", lambda p, tag: shipped.append(p["since"]) or "zones/k.json")
    P.main(["--root", str(tmp_path), "--since", "2026-12-07"])
    assert shipped == []
    P.main(["--root", str(tmp_path), "--since", "2026-12-07", "--ship"])
    assert shipped == ["2026-12-07"] and "zones/k.json" in capsys.readouterr().out


def test_recalled_post_is_warned_by_name_and_day(tmp_path, caplog):
    import logging
    m = msg("12-05 20:25:38", "用户174271", "file", file_name="发电侧日前交易结果查询.xlsx", file_size="39.0 KB",
            recalled=True)
    write_root(tmp_path, [entry("发电侧日前交易结果查询.xlsx", "39 KB", "用户174271", "2026-12-05")], [m])
    book(tmp_path / "files/2026-12/发电侧日前交易结果查询.xlsx", da_rows(118))
    with caplog.at_level(logging.WARNING):
        p = P.build(tmp_path)
    assert p["da"] == [] and p["stats"]["recalled"] == 1
    assert "发电侧日前交易结果查询.xlsx" in caplog.text and "2026-12-05" in caplog.text and "recalled" in caplog.text


def test_writer_fits_the_run_task_overrides_limit():
    """ECS RunTask caps overrides at 8192 characters; run_daily._launch_writer base64-wraps the script."""
    import base64
    w = P.writer_script("bess-uploader-data-chen-singp-2026", "zones/shandong_storage_2026-12-15.json")
    b64 = base64.b64encode(w.encode()).decode()
    overrides = json.dumps({"containerOverrides": [{"name": "mengxi-dashboard", "command": [
        "sh", "-c", f"echo {b64} | base64 -d | python -u"]}]})
    assert len(overrides) < 7000
