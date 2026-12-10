"""Đi qua các trang nhân viên bằng Streamlit AppTest với dữ liệu giả, đúng cấu hình máy chủ (khoá persona analyst)."""

from pathlib import Path

import pytest

pytest.importorskip("streamlit")
from streamlit.testing.v1 import AppTest    # noqa: E402

from apps.portal import data as D           # noqa: E402
from recsys.v2.online import in_holdout     # noqa: E402

APP = str(Path(__file__).resolve().parents[2] / "apps" / "portal" / "app.py")
HOLD = next(str(i) for i in range(3, 500) if in_holdout(i))
UID = "a" * 32
PAGES = ["Trang chủ", "Gợi ý cho khách", "Khách hàng 360", "Chiến dịch", "Giám sát gợi ý", "Điều tra AML", "Gian lận thẻ",
         "Danh mục dữ liệu", "Truy vấn SQL", "Trợ lý AI"]


class Log:
    sql = "api"

    def __init__(self):
        self.sent, self.down = [], False

    def read(self):
        return []

    def write(self, ev, rec_uid=None):
        if self.down:
            raise OSError("mat mang")
        self.sent.append((ev.client_id, ev.event_type, ev.event_id, rec_uid))


class API:
    down = False

    def _check(self):
        if self.down:
            raise OSError("mat mang")

    def health(self):
        self._check()
        return {"scored_month": "2023-10-01", "model_version": "v", "clients": 10, "recommendations": 7, "published_at": "2026-12-06"}

    def recommendations(self, cid):
        self._check()
        if in_holdout(cid):
            return {"holdout": True, "items": []}
        return {"holdout": False, "scored_month": "2023-10-01", "model_version": "v", "variant": "treatment", "items": [
            {"rank": 1, "product": "card_gold", "label": "Thẻ vàng", "p": 0.04, "rec_uid": UID, "pitch": "x",
             "reasons": [{"type": "behaviour", "text": "Số dư cao"}]}]}

    def call(self, method, path, body=None):
        return 200, {"reasons": [{"type": "already_held", "text": "Khách đã có"}]}, 1.0


def fake_sql(session, workgroup, sql, timeout_s=90, max_rows=1000):
    if "corebank_client_month" in sql:
        return [{"month": f"2023-0{m}-01", "gender": "M", "age": "54", "region": "Prague", "tenure_months": "9",
                 "end_balance": "100", "inflow": "5", "outflow": "4", "has_loan": "true"} for m in (1, 2)]
    if "reco_score" in sql:
        return [{"client_id": str(i), "p_calibrated": "0.1", "expected_value": "5", "scored_month": "2023-10-01",
                 "model_version": "v"} for i in range(1, 1501)][:max_rows]
    return []


@pytest.fixture
def app(monkeypatch):
    import boto3
    import streamlit as st

    class Session:
        def __init__(self, *a, **k): pass
        def client(self, *a, **k): return self
        def get_caller_identity(self): return {"Arn": "arn:aws:sts::1:assumed-role/fingraph-dev-analyst/x"}

    log, api = Log(), API()
    monkeypatch.setenv("FINGRAPH_PERSONAS", "analyst")
    monkeypatch.setattr(boto3, "Session", Session)
    monkeypatch.setattr(D, "run_sql", fake_sql)
    monkeypatch.setattr(D, "visible_tables", lambda s: [{"database": "d", "table": "t", "columns": 1, "updated": ""}])
    monkeypatch.setattr(D, "reco_api", lambda p: api)
    monkeypatch.setattr(D, "reco_event_log", lambda p=None: log)
    from agent.tools import Tools
    monkeypatch.setattr(Tools, "call", lambda self, name, args: {"rows": []})
    st.cache_data.clear(), st.cache_resource.clear()
    at = AppTest.from_file(APP, default_timeout=60).run()
    at.log, at.api = log, api
    return at


def open_page(at, name, client=None):
    at.radio(key="page_analyst").set_value(name).run()
    if client:
        at.text_input(key="_cid").set_value(client).run()
    return at


def texts(at):
    return " ".join(str(e.value) for kind in ("markdown", "caption", "info", "warning", "error", "success") for e in getattr(at, kind))


def test_moi_trang_mo_duoc(app):
    assert app.radio(key="page_analyst").options == PAGES        # không còn trang chết trên máy chủ
    for p in PAGES:
        open_page(app, p)
        assert not app.exception and not app.error, (p, [e.value for e in app.exception], [e.value for e in app.error])


def test_khach_doi_chung_khong_hien_loi_chao(app):
    open_page(app, "Gợi ý cho khách", HOLD)
    assert "Không chào khách này" in texts(app) and not [b for b in app.button if "Khách đồng ý" in b.label]
    assert not [e for e in app.log.sent if e[0] == HOLD]          # không tính là đã hiển thị


def test_ghi_phan_hoi_mot_lan(app):
    open_page(app, "Gợi ý cho khách", "2")
    next(b for b in app.button if b.label == "Khách không quan tâm").click().run()
    assert [(e[1], e[3]) for e in app.log.sent if e[0] == "2"] == [("impression", UID), ("dismiss", UID)]
    assert "Không chào lại sản phẩm này trong 60 ngày" in texts(app)
    assert not [b for b in app.button if b.label == "Khách không quan tâm"]


def test_mat_mang_khong_mat_phan_hoi(app):
    open_page(app, "Gợi ý cho khách", "2")
    app.log.down = True
    next(b for b in app.button if b.label == "Khách đồng ý").click().run()
    assert "1 phản hồi chưa gửi được" in texts(app)
    app.log.down = False
    next(b for b in app.button if b.label == "Gửi lại").click().run()
    assert [e[1] for e in app.log.sent if e[0] == "2"][-1] == "accept" and "chưa gửi được" not in texts(app)


def test_api_loi_bao_de_hieu(app):
    app.api.down = True
    open_page(app, "Gợi ý cho khách", "874")
    assert not app.exception and "Chưa lấy được gợi ý" in texts(app)


def test_giu_khach_khi_doi_trang_va_nut_trang_chu(app):
    open_page(app, "Khách hàng 360", "874")
    open_page(app, "Gợi ý cho khách")
    assert app.text_input(key="_cid").value == "874"
    open_page(app, "Trang chủ")
    app.button(key="go_Chiến dịch").click().run()
    assert app.radio(key="page_analyst").value == "Chiến dịch"


def test_chien_dich_khong_bi_cat_o_1000_dong(app):
    open_page(app, "Chiến dịch")
    n = sum(not in_holdout(i) for i in range(1, 1501))
    assert n > 1000 and next(m.value for m in app.metric if m.label == "Khách có thể liên hệ") == f"{n:,}"


def test_menu_theo_cong_viec(app):
    app.selectbox(key="work").set_value("Marketing").run()
    assert app.radio(key="page_analyst").options == ["Trang chủ", "Chiến dịch", "Giám sát gợi ý", "Trợ lý AI"] and not app.exception
