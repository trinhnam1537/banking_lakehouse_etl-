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


def test_doc_log_bi_tach_va_tong_tu_tung_bang():
    import importlib.util
    import pathlib

    spec = importlib.util.spec_from_file_location("im", pathlib.Path(__file__).resolve().parents[2] / "scripts" / "iceberg_maintenance.py")
    S = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(S)
    row = ('[maint] {"table": "db.t", "before": {"rows": 10, "data_files": 5, "delete_files": 2, "snapshots": 8, "data_mb": 1.0}, '
           '"after": {"rows": 10, "data_files": 1, "delete_files": 0, "snapshots": 5, "data_mb": 1.0}, "steps": [{"step": "x", "ok": true}]}')
    parts = [row[:40], row[40:90], row[90:]]                 # CloudWatch tách một dòng dài thành 3 sự kiện
    tables = S._records(parts + ['[maint] TONG {"cut": '])  # dòng TONG bị cắt: bỏ qua, không làm hỏng
    s = S.summarize(tables)
    assert s["maintained"] == 1 and s["data_files"] == [5, 1] and s["rows_match"] and s["failed_steps"] == 0
    bad = dict(tables[0], after=dict(tables[0]["after"], rows=9))
    assert not S.summarize([bad])["rows_match"]
