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
PAGES = ["Trang chủ", "Gợi ý cho khách", "Khách hàng 360", "Chiến dịch", "Giám sát gợi ý", "Tuân thủ", "Điều tra AML",
         "Gian lận thẻ",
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
    for key, rows in COMPLIANCE.items():
        if key in sql:
            return rows
    return []


# Trang Tuân thủ: mỗi câu SQL nhận ra bằng một chuỗi riêng của nó
COMPLIANCE = {
    "review_queue": [{"cases": "2756", "accounts": "22279", "sanctioned": "66435", "review_queue": "19", "ownership": "4081"}],
    "AS typology": [{"typology": "CYCLE", "cases": "367", "txn": "3000"}, {"typology": "FAN-IN", "cases": "355", "txn": "2900"}],
    "AS day": [{"day": "2023-01-05", "cases": "12"}, {"day": "2023-01-06", "cases": "30"}],
    "AS bank": [{"bank": "Ngân hàng AML 0", "accounts": "257", "cases": "257"}],
    "AS band": [{"band": "0,6 – 0,7", "pairs": "17"}, {"band": "0,8 – 0,9", "pairs": "1"}],
    "severity = 'any'": [{"rule": "MULTI_RULE_2", "n": "102630", "tp": "442", "fp": "12", "fn": "2", "precision": "0.97",
                          "recall": "0.99", "alert_rate": "0.004", "eval_from": "2026-11-30", "eval_to": "2027-02-02"}],
}


def build(monkeypatch, user=None, **env):
    import boto3
    import streamlit as st

    class Session:
        def __init__(self, *a, **k): pass
        def client(self, *a, **k): return self
        def get_caller_identity(self): return {"Arn": "arn:aws:sts::1:assumed-role/fingraph-dev-analyst/x"}

    log, api = Log(), API()
    monkeypatch.setenv("FINGRAPH_PERSONAS", "analyst")
    for k, v in env.items():
        monkeypatch.setenv(k, v)
    monkeypatch.setattr(boto3, "Session", Session)
    monkeypatch.setattr(D, "run_sql", fake_sql)
    monkeypatch.setattr(D, "visible_tables", lambda s: [{"database": "d", "table": "t", "columns": 1, "updated": ""}])
    monkeypatch.setattr(D, "reco_api", lambda p: api)
    monkeypatch.setattr(D, "reco_event_log", lambda p=None: log)
    from agent.tools import Tools
    monkeypatch.setattr(Tools, "call", lambda self, name, args: {"rows": []})
    st.cache_data.clear(), st.cache_resource.clear()
    at = AppTest.from_file(APP, default_timeout=60)
    if env.get("FINGRAPH_AUTH_REQUIRED") and user != "chua_cau_hinh":
        at.secrets["auth"] = {"cookie_secret": "x"}

        class FakeUser(dict):
            is_logged_in = user is not None
            to_dict = lambda self: dict(self)       # noqa: E731

        monkeypatch.setattr(st, "user", FakeUser(user or {}))
        monkeypatch.setattr(st, "logout", lambda: at.calls.append("logout"))
        at.calls = []
    at.run()
    at.log, at.api = log, api
    return at


@pytest.fixture
def app(monkeypatch):
    return build(monkeypatch)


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


CARDS = [{"client_id": str(i), "display_name": n, "account_no": f"{i:010d}", "account_opened": "2017-02-26",
          "district_name": "Hl.m. Praha", "region": "Prague"} for i, n in ((1, "Ema V."), (2, "Denisa D."), (874, None))]


@pytest.fixture
def named(monkeypatch):
    plain = fake_sql
    monkeypatch.setitem(globals(), "fake_sql", lambda s, w, sql, *a, **k: CARDS if "corebank_customer_card" in sql
                        else plain(s, w, sql, *a, **k))
    return build(monkeypatch)


def test_chon_khach_theo_ten_va_so_tai_khoan(named):
    open_page(named, "Khách hàng 360")
    box = named.selectbox(key="_cid")
    assert box.value == "2" and "Denisa D. · TK 0000000002 · Prague · KH 2" in box.options
    assert "TK 0000000874 · Prague · KH 874" in box.options            # thiếu tên vẫn tìm được bằng số tài khoản
    box.set_value("1").run()
    open_page(named, "Gợi ý cho khách")                                # đổi trang vẫn giữ khách
    assert named.selectbox(key="_cid").value == "1" and not named.exception


def test_chien_dich_hien_ten_va_so_tai_khoan(named):
    open_page(named, "Chiến dịch")
    df = next(d.value for d in named.dataframe if "Mã khách" in d.value)
    assert list(df.columns[:3]) == ["Khách hàng", "Số tài khoản", "Mã khách"]
    assert df.set_index("Mã khách").loc["2", "Khách hàng"] == "Denisa D."


def test_trang_tuan_thu(app):
    open_page(app, "Tuân thủ")
    assert not app.exception and not app.error
    assert [m.value for m in app.metric][:2] == ["2.756", "22.279"]
    assert "Kết hợp ≥ 2 luật" in app.dataframe[-1].value["Luật"].tolist()
    assert "102.630 giao dịch" in texts(app)


def test_menu_rui_ro_co_trang_tuan_thu(app):
    app.selectbox(key="work").set_value("Rủi ro").run()
    assert app.radio(key="page_analyst").options == ["Trang chủ", "Tuân thủ", "Điều tra AML", "Gian lận thẻ",
                                                    "Khách hàng 360", "Trợ lý AI"] and not app.exception


def test_menu_theo_cong_viec(app):
    app.selectbox(key="work").set_value("Marketing").run()
    assert app.radio(key="page_analyst").options == ["Trang chủ", "Chiến dịch", "Giám sát gợi ý", "Trợ lý AI"] and not app.exception


# ------------------------------------------------------------------ đăng nhập trên máy chủ mở ra Internet

def who(*groups, age=60):
    import time

    return {"sub": "u1", "email": "a@x.vn", "auth_time": time.time() - age, "cognito:groups": list(groups)}


AUTH = {"FINGRAPH_AUTH_REQUIRED": "1"}


@pytest.mark.parametrize("user,expect", [
    ("chua_cau_hinh", "chưa được cấu hình đăng nhập"), (None, "Dùng tài khoản nội bộ"), (who("la"), "chưa được cấp quyền"),
    (who("staff", age=13 * 3600), "đã hết hạn")])
def test_chua_dang_nhap_hop_le_thi_khong_thay_gi(monkeypatch, user, expect):
    at = build(monkeypatch, user, **AUTH)
    assert expect in texts(at) and not at.exception
    assert not at.radio and not at.sidebar.caption and not at.log.sent          # không menu, không truy vấn


def test_nhan_vien_khong_thay_trang_van_hanh(monkeypatch):
    at = build(monkeypatch, who("staff"), **AUTH)
    assert at.radio(key="page_analyst").options == PAGES and "a@x.vn" in texts(at.sidebar)


def test_may_chu_khoa_persona_chua_bat_dang_nhap_thi_khong_co_van_hanh(app):
    assert "Vận hành hệ thống" not in app.radio(key="page_analyst").options


def test_cong_noi_bo_qua_ssm_thay_trang_van_hanh(monkeypatch):
    at = build(monkeypatch, None, FINGRAPH_INTERNAL="1")
    assert "Vận hành hệ thống" in at.radio(key="page_analyst").options


def test_nhom_du_lieu_thay_trang_van_hanh_va_tung_phan(monkeypatch):
    from apps.portal import ops as O

    at = build(monkeypatch, who("data-platform"), **AUTH)
    for n in ("machines", "alarms", "recent_runs"):
        monkeypatch.setattr(O, n, lambda *a: [])
    rows = {
        "ORDER BY 1\x00": [],
        "count_if(state": [{"day": "2026-12-01", "layer": "silver", "runs": "4", "failed": "1", "usd": "0.5"}],
        "approx_percentile": [{"layer": "gold", "entry": "gold.x", "runs": "2", "p50_s": "60", "p95_s": "70", "records": None,
                               "dpu_hours": "0.1", "usd": "0.04", "last_s": "61"}],
        "SELECT CAST(started_at": [{"started_at": "2026-12-01 01:00:00.000", "layer": "silver", "entry": "e", "state": "FAILED",
                                    "seconds": "3", "error": "x"}],
        "ops.spark_usage": [{"glue_job": "j", "entry": "e", "runs": "2", "workers": "4", "worker_type": "G.1X", "cpu_avg": "0.1",
                             "cpu_max": "0.2", "heap_max": "0.2", "tasks_failed": "0", "read_gb": "1", "write_gb": None, "seconds": "60"}],
        "date_trunc('month', usage_date)": [{"month": "2026-12-01", "usd": "30", "last_day": "2026-12-10"},
                                            {"month": "2026-11-01", "usd": "52.5", "last_day": "2026-11-30"}],
        "GROUP BY 1, 2 ORDER BY 1": [{"day": "2026-12-01", "component": "Job Glue", "usd": "1"}],
        "HAVING": [{"component": "Job Glue", "service": "AWSGlue", "usage_type": "u", "resource_id": "", "usd": "1"}],
        "ops.table_health": [{"db": "d", "table_name": "t", "rows": "5", "data_files": "100", "delete_files": "0", "size_mb": "10",
                              "snapshots": "2", "last_write": "2026-12-01 01:00:00.000 UTC", "rows_delta": None}]}
    seen = []

    def sql(session, workgroup, q, timeout_s=90, max_rows=1000):
        if "ops." in q:
            seen.append(workgroup)
            return next(v for k, v in rows.items() if k in q)
        return fake_sql(session, workgroup, q, timeout_s, max_rows)

    monkeypatch.setattr(D, "run_sql", sql)
    open_page(at, "Vận hành hệ thống")
    assert not at.exception and "Không có job nào chạy" in texts(at)
    want = {"Job": "Khối lượng", "Tài nguyên Spark": "Nhận xét", "Chi phí": "vượt ngân sách", "Bảng dữ liệu": None}
    for name, text in want.items():
        at.button_group[0].set_value(name).run()
        assert not at.exception and not [w.value for w in at.warning], (name, [e.value for e in at.exception], [w.value for w in at.warning])
        assert text is None or text in texts(at) + " ".join(x.value for x in at.subheader), name
    assert {m.label: m.value for m in at.metric}["Cần chú ý"] == "1" and seen


def test_han_muc_tro_ly_ai(monkeypatch):
    at = build(monkeypatch, who("staff"), FINGRAPH_AI_DAILY_LIMIT="0", **AUTH)
    open_page(at, "Trợ lý AI")
    at.chat_input[0].set_value("hỏi").run()
    assert "hết 0 câu hỏi hôm nay" in texts(at) and not at.exception


def test_tro_ly_ai_dung_tool_an_khach_doi_chung(monkeypatch):
    from agent import loop as L

    seen = []

    def ask(q, tools, client, model, provider=None, **kw):
        seen.append(type(tools).__name__)
        return L.Answer("Xong", True, turns=1)
    monkeypatch.setattr(L, "make_client", lambda p: (None, "m"))
    monkeypatch.setattr(L, "ask", ask)
    at = build(monkeypatch, who("staff"), **AUTH)
    open_page(at, "Trợ lý AI")
    at.chat_input[0].set_value("Khách 3 nên chào gì?").run()
    assert seen == ["StaffTools"] and not at.exception


def test_dang_xuat(monkeypatch):
    at = build(monkeypatch, who("staff"), **AUTH)
    next(b for b in at.sidebar.button if b.label == "Đăng xuất").click().run()
    assert at.calls == ["logout"]
