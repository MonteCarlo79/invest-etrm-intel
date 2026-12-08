"""Zone thresholds + overrides: parsing and DB load (no DB)."""
import json

from shared import zone_rules as zr


def test_rules_defaults_and_overrides():
    assert zr.DEFAULTS["separation_abs"] == 15 and zr.DEFAULTS["grade_a_rank"] == 75
    assert zr.parse_rules("") == zr.DEFAULTS and zr.parse_rules(None) == zr.DEFAULTS
    out = zr.parse_rules("﻿---\nmin_days: 45\nexport_night_gap: -12.5\n---\nbody")
    assert out["min_days"] == 45 and out["export_night_gap"] == -12.5
    assert out["window_days"] == 90
    assert zr.parse_rules(zr.seed_rules_text()) == zr.DEFAULTS


def test_rules_bad_values_fall_back():
    out = zr.parse_rules("---\nmin_days: abc\nbogus: 3\ncongestion_neg_share: 7\ngrade_a_rank: 150\nwindow_days: 0\n---\n")
    assert out == zr.DEFAULTS


def test_override_parse_ok():
    text = ("# x\n- 银川: type=负荷中心 grade=A crowding=高 note=靠近 负荷 中心 play=现货套利\n"
            "- 普通说明：没有键值对\n- 其他: 备注\n")
    ov, rej = zr.parse_overrides(text)
    assert rej == []
    assert ov == [{"match": "银川", "type": "负荷中心", "grade": "A", "crowding": "高",
                   "note": "靠近 负荷 中心", "play": "现货套利"}]
    assert zr.parse_overrides("- 吴忠: note=a b crowding=低")[0] == [
        {"match": "吴忠", "note": "a b", "crowding": "低"}]
    assert zr.parse_overrides("﻿- 吴忠：grade=B")[0] == [{"match": "吴忠", "grade": "B"}]
    assert zr.parse_overrides("# 无 override\n- 说明: 文字\n") == ([], [])


def test_override_parse_bad_line():
    ov, rej = zr.parse_overrides("- 甲: type=火星 grade=A\n- 乙: type=平衡 grade=D\n- 丙: type=平衡\n")
    assert ov == [{"match": "丙", "type": "平衡"}]
    assert len(rej) == 2 and "甲" in rej[0] and "type" in rej[0] and "grade" in rej[1]
    ov, rej = zr.parse_overrides("- 丁: foo=1\n")
    assert ov == [] and len(rej) == 1


class _Res:
    def __init__(self, row): self.row = row
    def fetchone(self): return self.row


class _Conn:
    def __init__(self, row=None, boom=False): self.row, self.boom = row, boom
    def execute(self, *a, **k):
        if self.boom:
            raise RuntimeError("db down")
        return _Res(self.row)
    def rollback(self): pass
    def close(self): pass


class _Eng:
    def __init__(self, conn): self.conn = conn
    def connect(self): return self.conn


def test_load_missing_settings_defaults():
    for conn in (_Conn(None), _Conn(("not json",)), _Conn(("[1]",)), _Conn(boom=True)):
        assert zr.load_rules(_Eng(conn)) == zr.DEFAULTS
    for conn in (_Conn(None), _Conn(("not json",)), _Conn(("{}",)), _Conn(boom=True)):
        assert zr.load_overrides(_Eng(conn), "宁夏") == []
    assert zr.load_rules(_Eng(_Conn((json.dumps({"min_days": 30}),))))["min_days"] == 30
    assert zr.load_overrides(_Eng(_Conn((json.dumps([{"match": "银川", "grade": "A"}]),))), "宁夏") == [
        {"match": "银川", "grade": "A"}]


def test_task6a_defaults_and_wind_type():
    d = zr.DEFAULTS
    assert (d["congestion_neg_share"], d["wind_evening_gap"], d["wind_night_gap"],
            d["grade_a_min_premium"]) == (0.3, -15, -15, 10)
    assert "风电富集" in zr.ZONE_TYPES
    ov, rej = zr.parse_overrides("- 武川: type=风电富集")
    assert rej == [] and ov[0]["type"] == "风电富集"
    assert zr.parse_rules(zr.seed_rules_text()) == d
