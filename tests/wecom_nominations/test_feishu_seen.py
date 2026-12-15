"""Stable Files-tab identity: name|size|sender|post-date with per-key counts.

The Files tab shows a relative time label that rolls over (11:06 -> Yesterday -> Dec 10); the old key embedded
that label, so every post was downloaded again each time its label changed (about 3 copies per post).
"""
from datetime import date

from services.wecom_nominations.feishu_fetch import (
    Seen, label_date, parse_row, pick_download, seen_key)


def test_parse_row_splits_name_size_sender_label():
    r = parse_row("日内机组计划出清数据 (1).xlsx 24.1 KB 用户174271 Dec 6")
    assert (r.name, r.size, r.sender, r.label) == ("日内机组计划出清数据 (1).xlsx", "24.1 KB", "用户174271", "Dec 6")
    r = parse_row("聊天记录_20261207_104051.zip 1.8 MB xinyu sui (xinyu.sui) Dec 7")
    assert (r.sender, r.label) == ("xinyu sui (xinyu.sui)", "Dec 7")


def test_parse_row_rejects_non_file_text():
    assert parse_row("Search in chat") is None


def test_label_roll_over_is_same_key():
    r1 = parse_row("日前充放电填充模板.xlsx 10.6 KB 高婷婷 11:06")
    r2 = parse_row("日前充放电填充模板.xlsx 10.6 KB 高婷婷 Yesterday")
    r3 = parse_row("日前充放电填充模板.xlsx 10.6 KB 高婷婷 Dec 10")
    k = seen_key(r1, date(2026, 12, 10))
    assert k is not None
    assert k == seen_key(r2, date(2026, 12, 11)) == seen_key(r3, date(2026, 12, 13))


def test_unparseable_label_is_skipped():
    row = parse_row("x.xlsx 10.6 KB 高婷婷 Monday")
    assert row is not None and row.label == "Monday"
    assert seen_key(row, date(2026, 12, 15)) is None
    assert pick_download([None], Seen({}), {}) is None


def test_hhmm_and_yesterday_and_chinese_labels():
    today = date(2026, 12, 15)
    assert label_date("11:06", today) == today
    assert label_date("Yesterday", today) == date(2026, 12, 14)
    assert label_date("昨天", today) == date(2026, 12, 14)
    assert label_date("12月9日", today) == date(2026, 12, 9)


def test_year_rollover_and_explicit_year():
    assert label_date("Dec 30", date(2027, 1, 2)) == date(2026, 12, 30)
    assert label_date("Jan 2", date(2027, 1, 2)) == date(2027, 1, 2)
    assert label_date("Dec 30", date(2026, 12, 15)) == date(2025, 12, 30)   # never a future date
    assert label_date("Dec 9, 2025", date(2026, 12, 15)) == date(2025, 12, 9)


def test_sender_whitespace_normalized():
    a = parse_row("聊天记录.zip 1.8 MB xinyu sui (xinyu.sui) Dec 7")
    b = parse_row("聊天记录.zip 1.8 MB xinyu sui(xinyu.sui) Dec 7")
    assert seen_key(a, date(2026, 12, 15)) == seen_key(b, date(2026, 12, 15))


def test_seen_rows_not_redownloaded():
    assert pick_download(["A", "B"], Seen({"A": 1, "B": 1}), {}) is None


def test_same_key_posts_download_oldest_first():
    """Rows are newest first; downloads go oldest first, so a key's n-th download is its n-th post
    (payload.match_files pairs it with the key's n-th chat message by id)."""
    s, k_max = Seen({}), {}
    assert pick_download(["A", "A", "B"], s, k_max) == 2        # bottom-most key first
    s.add("B")
    assert pick_download(["A", "A", "B"], s, k_max) == 1        # then the older A
    s.add("A")
    assert pick_download(["A", "A", "B"], s, k_max) == 0        # then the newer A
    s.add("A")
    assert pick_download(["A", "A", "B"], s, k_max) is None


def test_new_post_of_a_partly_downloaded_key():
    s = Seen({"A": 1})                                          # its older post came in a past run
    assert pick_download(["A", "A"], s, {}) == 0


def test_partial_view_does_not_lower_the_count():
    s, k_max = Seen({"A": 2}), {}
    assert pick_download(["A", "A", "A"], s, k_max) == 0       # 3 visible, the 2 oldest downloaded
    assert pick_download(["A", "A"], s, k_max) is None          # 2 of its 3 rows in view: wait for all
    s.add("A")
    assert pick_download(["A", "A", "A"], s, k_max) is None


def test_seen_store_roundtrip(tmp_path):
    p = tmp_path / ".seen_v2.json"
    s = Seen.load(p)
    assert s.count("k") == 0
    s.add("k")
    s.add("k")
    s.save()
    assert Seen.load(p).count("k") == 2
    import json
    assert json.loads(p.read_text())["version"] == 2
