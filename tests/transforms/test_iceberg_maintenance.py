"""Bảo trì Iceberg (transforms/ops/iceberg_maintenance.py): câu CALL đúng thứ tự, đúng mốc thời gian, chặn tên lạ."""

from __future__ import annotations

import datetime as dt

import pytest

from transforms.ops import iceberg_maintenance as M


def test_ke_hoach_dung_thu_tu_va_moc():
    now = dt.datetime(2026, 12, 7, 0, 0, tzinfo=dt.timezone.utc)
    q = M.plan_sql("silver_cards", "card_authorization", M.opts({}), now)
    assert [x.split("system.")[1].split("(")[0] for x in q] == [
        "rewrite_data_files", "rewrite_position_delete_files", "expire_snapshots", "remove_orphan_files"]
    assert "TIMESTAMP '2026-11-30 00:00:00'" in q[2] and "retain_last => 5" in q[2]
    assert "TIMESTAMP '2026-12-04 00:00:00'" in q[3]
    assert "'target-file-size-bytes', '134217728'" in q[0]


def test_chan_ten_bang_la():
    with pytest.raises(ValueError):
        M.plan_sql("silver_cards", "x'); DROP TABLE y; --", M.opts({}))


def test_tham_so_va_tang_mac_dinh():
    o = M.opts({"RETAIN_DAYS": "3", "DRY_RUN": "true"})
    assert o["retain_days"] == 3 and o["dry_run"]
    assert M.LAYER_DB["onto"] == ["track_a_onto"]
