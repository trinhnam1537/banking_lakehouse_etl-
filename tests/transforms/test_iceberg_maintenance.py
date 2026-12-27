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


class _Row(dict):
    def asDict(self):
        return dict(self)

    def __getitem__(self, k):
        return dict.__getitem__(self, k)


class _Res:
    def __init__(self, rows):
        self.rows = rows

    def collect(self):
        return self.rows


class _FakeSpark:
    """Bảng stg_stream.card_events đang được sink ghi: số dòng tăng giữa trước / sau; snapshot replace 2 có cha 1."""
    def __init__(self, replace_rows=1000, parent_rows=1000):
        self.count_calls = 0
        self.replace_rows, self.parent_rows = replace_rows, parent_rows

    def sql(self, q):
        if q.startswith("SHOW TABLES"):
            return _Res([_Row(tableName="card_events")])
        if ".files" in q:
            return _Res([_Row(content=0, n=40, b=40 * 2**20)])
        if "operation = 'replace'" in q:
            return _Res([_Row(snapshot_id=2, parent_id=1)])
        if ".snapshots" in q:
            return _Res([_Row(n=60)])
        if "VERSION AS OF 2" in q:
            return _Res([_Row(n=self.replace_rows)])
        if "VERSION AS OF 1" in q:
            return _Res([_Row(n=self.parent_rows)])
        if q.startswith("SELECT count(*)"):
            self.count_calls += 1
            return _Res([_Row(n=1000 if self.count_calls == 1 else 1065)])      # sink append 65 dòng trong lúc bảo trì
        if q.startswith("CALL"):
            return _Res([_Row(ok=1)])
        raise AssertionError(q)


def test_bang_dang_ghi_so_replace_voi_snapshot_cha():
    out = M.maintain(_FakeSpark(), ["stg_stream"], {"CONCURRENT_WRITES": "true"}, log=lambda *_: None)
    t = out["tables"][0]
    assert t["before"]["rows"] == 1000 and t["after"]["rows"] == 1065            # đổi số dòng nhưng không lỗi
    assert t["replace_checks"] == [{"snapshot": 2, "parent": 1, "rows": 1000, "parent_rows": 1000}]
    # không bật CONCURRENT_WRITES: phép so cũ báo lệch
    with pytest.raises(RuntimeError):
        M.maintain(_FakeSpark(), ["stg_stream"], {}, log=lambda *_: None)
    # snapshot replace làm mất dòng: lỗi
    with pytest.raises(RuntimeError):
        M.maintain(_FakeSpark(replace_rows=990), ["stg_stream"], {"CONCURRENT_WRITES": "true"}, log=lambda *_: None)
