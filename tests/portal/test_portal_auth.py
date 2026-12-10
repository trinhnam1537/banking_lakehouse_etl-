"""Đăng nhập và phân quyền: hết hạn, không nhóm, nhóm lạ; hạn mức trợ lý AI; trang Vận hành chỉ cho nhóm data-platform."""

import datetime as dt
import json

import pytest

from apps.portal import auth as A
from apps.portal import ops as O

NOW = 1_800_000_000


def claims(**kw):
    return {"sub": "u1", "email": "a@x.vn", "auth_time": NOW - 60, "cognito:groups": ["staff"], **kw}


def test_nguoi_hop_le_va_nhom():
    u, why = A.evaluate(claims(), NOW)
    assert (u.id, u.name, u.data_platform, why) == ("u1", "a@x.vn", False, "")
    assert A.evaluate(claims(**{"cognito:groups": ["data-platform"]}), NOW)[0].data_platform


@pytest.mark.parametrize("kw,why", [
    ({"auth_time": NOW - A.MAX_SESSION_S - 1}, "expired"), ({"auth_time": NOW + 3600}, "expired"), ({"auth_time": None}, "expired"),
    ({"auth_time": "x"}, "expired"), ({"sub": ""}, "expired"), ({"cognito:groups": []}, "no_group"),
    ({"cognito:groups": ["admin"]}, "no_group"), ({"cognito:groups": None}, "no_group")])
def test_tu_choi(kw, why):
    assert A.evaluate(claims(**kw), NOW) == (None, why)


def test_han_muc_moi_nguoi_moi_ngay():
    q = A.DailyQuota(2)
    assert [q.take("a", "d1") for _ in range(3)] == [True, True, False]
    assert q.take("b", "d1") and q.take("a", "d2") and q.left("a", "d2") == 1


def test_audit_mot_dong_json(capsys):
    A.audit(A.LOCAL, "feedback", event_id="e1")
    line = capsys.readouterr().out.strip()
    assert line.startswith("[audit] ") and json.loads(line[8:])["event_id"] == "e1" and "\n" not in line


@pytest.mark.parametrize("r,want", [
    ({"heap_max": 0.95, "cpu_avg": 0.1, "workers": 4}, "Thiếu"), ({"heap_max": 0.2, "cpu_avg": 0.1, "workers": 4, "tasks_failed": 3}, "Thiếu"),
    ({"heap_max": 0.2, "cpu_avg": 0.1, "workers": 4}, "Dư"), ({"heap_max": 0.2, "cpu_avg": 0.1, "workers": 2}, "Nhẹ"),
    ({"heap_max": 0.6, "cpu_avg": 0.85, "workers": 2}, "CPU kín"), ({"heap_max": 0.6, "cpu_avg": 0.5, "workers": 2}, "Vừa"),
    ({"heap_max": None, "cpu_avg": None, "workers": None}, "Nhẹ")])
def test_nhan_xet_spark(r, want):
    assert O.spark_verdict(r).startswith(want)


def test_du_bao_va_tinh_trang_bang():
    assert O.forecast(10, dt.date(2026, 12, 10)) == pytest.approx(31)
    assert O.forecast(10, dt.date(2028, 2, 10)) == pytest.approx(29)
    assert O.table_flag({"rows": 5, "data_files": 322, "size_mb": 104, "delete_files": 0}) == "nhiều file nhỏ"
    assert O.table_flag({"rows": 5, "data_files": 1, "size_mb": 1, "delete_files": 0}) == "ổn"


def test_sql_chan_so_ngay_la():
    assert "INTERVAL '400' DAY" in O.sql_cost(99999) and "INTERVAL '1' DAY" in O.sql_jobs_daily(-5)
    with pytest.raises(ValueError):
        O.sql_cost("1' OR '1'='1")
