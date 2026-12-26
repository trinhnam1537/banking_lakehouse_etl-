"""Cache trả bản cũ rồi làm mới ở nền, và chạy truy vấn song song (trang rủi ro)."""

import threading
import time

import pytest

pytest.importorskip("fastapi")
pytest.importorskip("numpy")

from apps.web import service as S          # noqa: E402
from apps.web.risk import Risk             # noqa: E402


def test_het_han_trong_stale_tra_ban_cu_roi_lam_moi_nen(monkeypatch):
    now = [1000.0]
    monkeypatch.setattr(S.time, "monotonic", lambda: now[0])
    c, calls, done = S.TTL(), [], threading.Event()

    def load():
        calls.append(1)
        if len(calls) > 1:
            done.set()
        return len(calls)

    assert c.get(("k",), 10, load, stale=100) == 1
    now[0] += 20                                    # hết hạn, còn trong stale
    assert c.get(("k",), 10, load, stale=100) == 1  # trả bản cũ ngay
    assert done.wait(2)
    for _ in range(50):
        if c.items[("k",)][1] == 2:
            break
        time.sleep(0.01)
    assert c.get(("k",), 10, load, stale=100) == 2


def test_qua_stale_thi_cho_tai_lai(monkeypatch):
    now = [0.0]
    monkeypatch.setattr(S.time, "monotonic", lambda: now[0])
    c, n = S.TTL(), iter(range(1, 9))
    assert c.get(("k",), 10, lambda: next(n), stale=5) == 1
    now[0] += 30
    assert c.get(("k",), 10, lambda: next(n), stale=5) == 2


def test_compliance_gui_5_cau_cung_luc():
    started, gate = [], threading.Barrier(5, timeout=3)

    def q(sql, **kw):
        started.append(sql)
        gate.wait()                                 # chỉ qua được khi cả 5 câu cùng đang chạy
        return []

    r = Risk(q, run=S.parallel).compliance()
    assert len(started) == 5 and r["aml"] == [] and r["card"] is None


def test_alerts_chua_dung_bang_thi_ready_false():
    from apps.portal import data as D

    def q(sql, **kw):
        raise D.QueryError("TABLE_NOT_FOUND: aml_alert")

    assert Risk(q, run=S.parallel).alerts(None, None)["ready"] is False
