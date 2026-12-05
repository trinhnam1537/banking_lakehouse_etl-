"""transforms.common.current trên bảng SCD2: khoá đã xoá KHÔNG được sống lại (lỗi tới 12-2026, corebank là SCD2)."""

from __future__ import annotations

import datetime as dt

from tests.silver.conftest import requires_spark

from transforms.common import current

pytestmark = requires_spark


def test_scd2_khoa_da_xoa_khong_song_lai_va_lay_ban_hien_hanh(spark):
    t0, t1, t2 = (dt.datetime(2026, 1, d) for d in (1, 2, 3))
    rows = [
        # khoá 1: đổi một lần -> chỉ giữ bản hiện hành "B"
        (1, "A", "I", False, t0), (1, "B", "U", True, t1),
        # khoá 2: bị xoá ở t2 -> bản trước đó (is_current=False) KHÔNG được trả về
        (2, "X", "I", False, t0), (2, "X", "D", True, t2),
        # khoá 3: không đổi
        (3, "Z", "I", True, t0),
    ]
    df = spark.createDataFrame(rows, "client_id int, status string, ds_record_status string, "
                                     "ds_is_current boolean, ds_etl_timestamp timestamp")
    out = {r.client_id: r.status for r in current(df, "client_id").collect()}
    assert out == {1: "B", 3: "Z"}
    assert not [c for c in current(df, "client_id").columns if c.startswith("ds_")]


def test_bang_simple_khong_co_ds_is_current_van_lay_ban_moi_nhat(spark):
    t0, t1 = dt.datetime(2026, 1, 1), dt.datetime(2026, 1, 2)
    df = spark.createDataFrame([(1, "old", "I", t0), (1, "new", "U", t1), (2, "gone", "D", t1)],
                               "id int, v string, ds_record_status string, ds_etl_timestamp timestamp")
    assert {r.id: r.v for r in current(df, "id").collect()} == {1: "new"}
