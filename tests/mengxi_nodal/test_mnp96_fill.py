"""Frame contract for the filled nodal table (2026-11-29 fix).

Up to v5 the fill rendered the exchange's naive-CST `datetime` as if it were
UTC, putting the whole table 8 h ahead (-31 slots vs the exchange's own
cleared price). The live SQL needs Postgres, so pin the frame rules at the
string level.
"""
from services.mengxi_nodal import mnp96_fill as m


def test_exchange_rows_are_not_rendered_from_utc():
    assert "AT TIME ZONE 'UTC'" not in m.FILL_SQL


def test_exchange_stamp_maps_to_next_slot_start():
    # exchange row stamped T = slot starting T + 15 min (book frame)
    assert "datetime + INTERVAL '15 minutes' AS mt" in m.FILL_SQL


def test_fengxing_rendered_to_cst_then_shifted():
    assert "(metric_time AT TIME ZONE 'Asia/Shanghai') + INTERVAL '15 minutes' AS mt" in m.FILL_SQL


def test_slot_derived_from_corrected_time_not_source_slot():
    assert "time_order_96::smallint" not in m.FILL_SQL
    assert m.FILL_SQL.count("EXTRACT(hour FROM") == 2


def test_exchange_window_reads_previous_data_date_only_backwards():
    # D 00:00 slot comes from data_date D-1's 23:45 row; nothing from D+1
    assert "data_date BETWEEN :dminus AND :d" in m.FILL_SQL
    assert ":dplus" not in m.FILL_SQL


def test_no_posix_offset_literals():
    assert "+08" not in m.FILL_SQL
