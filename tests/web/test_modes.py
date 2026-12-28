"""Ba chế độ theo nhóm Cognito: quyền gọi API, mã khách lấy từ tài khoản, bảng xếp hạng job. Không chạm AWS."""

import datetime as dt
import time

import pytest

pytest.importorskip("fastapi")
pytest.importorskip("authlib")

from apps.portal import auth as A          # noqa: E402
from apps.web import platform as PF         # noqa: E402
from tests.web.test_web_api import EID, H, client, env  # noqa: E402,F401


def who(*groups, **extra):
    return {"sub": "u9", "email": "x@y.vn", "cognito:groups": list(groups), "auth_time": time.time(), **extra}


# ------------------------------------------------------------------ chế độ
def test_che_do_lay_nhom_cao_nhat():
    for groups, mode in ((["customer"], "customer"), (["staff"], "staff"), (["data-platform"], "platform"),
                         (["staff", "data-platform"], "platform"), (["customer", "staff"], "staff")):
        u, why = A.evaluate(who(*groups, **({"custom:client_id": "2"} if groups == ["customer"] else {})))
        assert u is not None and u.mode == mode, (groups, why)


def test_khach_chua_gan_ma_khach_bi_tu_choi():
    assert A.evaluate(who("customer")) == (None, "no_client")
    assert A.evaluate(who("customer", **{"custom:client_id": "abc"})) == (None, "no_client")
    u, _ = A.evaluate(who("customer", **{"custom:client_id": "2"}))
    assert u.client_id == "2"


def test_khach_khong_goi_duoc_api_nhan_vien_va_giam_sat(env):
    c = client(env, claims=who("customer", **{"custom:client_id": "2"}))
    assert c.get("/api/me").json()["mode"] == "customer"
    for p in ("/api/customers/2", "/api/campaign/loan", "/api/data/catalog", "/api/monitor/runs", "/api/aml/sanctions", "/api/mlops"):
        assert c.get(p).status_code == 403, p
    assert c.post("/api/data/query", headers=H, json={"sql": "select 1 x"}).status_code == 403
    assert c.post("/api/assistant", headers=H, json={"question": "abc"}).status_code == 403


def test_nhan_vien_khong_xem_duoc_giam_sat_va_trang_khach(env):
    c = client(env)
    for p in ("/api/monitor/overview", "/api/monitor/runs", "/api/monitor/freshness", "/api/monitor/cost", "/api/monitor/spark", "/api/monitor/streaming", "/api/monitor/audit", "/api/my/account", "/api/my/offers"):
        assert c.get(p).status_code == 403, p


def test_khach_chi_ghi_phan_hoi_cho_chinh_minh(env, monkeypatch):
    from apps.web.service import Service

    seen = []
    monkeypatch.setattr(Service, "_record", lambda self, user, cid, *a, **k: seen.append(cid) or {"ok": True})
    c = client(env, claims=who("customer", **{"custom:client_id": "2"}))
    r = c.post("/api/my/offers/event", headers=H, json={"product": "loan", "event": "click", "event_id": EID, "client_id": "999"})
    assert r.status_code == 200 and seen == ["2"]


def test_sql_sai_bi_chan_truoc_khi_toi_athena(env):
    c = client(env)
    r = c.post("/api/data/query", headers=H, json={"sql": "drop table silver_corebank.client"})
    assert r.status_code == 400


def test_che_do_may_ca_nhan(monkeypatch):
    monkeypatch.setenv("FINGRAPH_LOCAL_MODE", "customer")
    assert A.local_user().mode == "customer" and A.local_user().client_id == "2"
    monkeypatch.setenv("FINGRAPH_LOCAL_MODE", "staff")
    assert A.local_user().mode == "staff"
    monkeypatch.delenv("FINGRAPH_LOCAL_MODE")
    assert A.local_user().mode == "platform"


def test_persona_du_lieu_theo_che_do():
    assert PF.data_persona("platform").key == "de"
    assert PF.data_persona("staff").key == "analyst"
    assert PF.customer_persona("2").workgroup.endswith("customer-client-2")
    assert PF.customer_persona("7") is None


# ------------------------------------------------------------------ bảng xếp hạng
NOW = dt.datetime(2026, 12, 20, 12, tzinfo=dt.timezone.utc)


def run(h, status, secs=10, rec=5, err=""):
    t = (NOW - dt.timedelta(hours=h)).isoformat(timespec="seconds")
    return {"run_key": f"RUN#{t}#x{h}", "status": status, "started_at": t, "duration_seconds": secs, "records_written": rec, "err": err}


def test_bang_xep_hang_thang_hoa_thua_va_phong_do():
    cfg = {("src", "a"): {"source_type": "jdbc", "schedule_enabled": True, "schedule_expression": "cron(0 12 * * ? *)"},
           ("slv", "b"): {"source_type": "", "schedule_enabled": False}, ("src", "idle"): {}}
    runs = {("src", "a"): [run(h, "SUCCESS") for h in (1, 25, 49)] + [run(73, "NO_DATA")],
            ("slv", "b"): [run(5, "SUCCESS"), run(3, "FAILED", err="Boom\nTraceback (most recent call last): ..."), run(2, "FAILED", err="Boom")]}
    out = PF.standings(cfg, runs, NOW)
    a, b = out["rows"]
    assert (a["job"], a["rank"], a["win"], a["draw"], a["loss"], a["points"]) == ("a", 1, 3, 1, 0, 10)
    assert a["form"] == ["NO_DATA", "SUCCESS", "SUCCESS", "SUCCESS"] and a["schedule"] == "cron(0 12 * * ? *)"
    assert b["form"][-1] == "FAILED" and b["streak"] == {"status": "FAILED", "n": 2} and b["last_error"] == "Boom"
    assert out["attention"] == [b] and out["idle_jobs"] == 1
    assert out["summary"]["played"] == 7 and abs(out["summary"]["rate"] - 5 / 7) < 1e-9
    assert sum(d["loss"] for d in out["daily"]) == 2


def test_streaming_dang_chay_khong_co_lo_moi_va_tat():
    st = {"rows": []}
    on = [{"name": "kafka", "state": "running", "type": "t3.medium", "spot": True}]
    fresh = [run(0.05, "SUCCESS", rec=100), run(0.2, "SUCCESS", rec=50)]
    v = PF.streaming_view(st, on, NOW, fresh)
    assert v["state"] == "flowing" and v["records_24h"] == 150
    assert PF.streaming_view(st, on, NOW, [run(2, "SUCCESS")])["state"] == "idle"
    assert PF.streaming_view(st, [{**on[0], "state": "stopped"}], NOW, fresh)["state"] == "off"


def test_audit_view_tong_hop_theo_nguoi_va_viec_nhay_cam():
    from apps.web import platform as PF

    ev = [{"ts": "2026-12-21T01:00:00+00:00", "user": "a@x", "sub": "1", "action": "login", "app": "web"},
          {"ts": "2026-12-21T02:00:00+00:00", "user": "a@x", "sub": "1", "action": "sql", "sql": "SELECT 1", "role": "data-engineer"},
          {"ts": "2026-12-21T03:00:00+00:00", "user": "b@x", "sub": "2", "action": "campaign_export", "product": "loan", "rows": 50}]
    v = PF.audit_view(ev)
    assert v["total"] == 3 and v["people"] == 2 and v["sensitive"] == 2
    assert v["rows"][0]["action"] == "campaign_export"                   # mới nhất trước
    assert v["rows"][1]["detail"] == {"sql": "SELECT 1", "role": "data-engineer"}
    assert v["by_user"][0]["user"] == "a@x" and v["by_user"][0]["actions"] == {"login": 1, "sql": 1}


def test_audit_events_bo_dong_khong_phai_json():
    from apps.web import platform as PF

    class Logs:
        def __init__(self):
            self.pages = [{"events": [{"message": '[audit] {"action": "login", "user": "a"}'}, {"message": "[audit] hỏng"}], "nextToken": "t"},
                          {"events": [{"message": 'x [audit] {"action": "sql", "user": "b"}'}]}]

        def start_query(self, **kw):
            raise RuntimeError("AccessDenied")              # role chưa có quyền Insights: lùi về FilterLogEvents

        def filter_log_events(self, **kw):
            return self.pages.pop(0)

    s = type("S", (), {"client": lambda self, name: Logs()})()
    assert [e["action"] for e in PF.audit_events(s, 0)] == ["login", "sql"]

    class Insights:
        def start_query(self, **kw):
            return {"queryId": "q"}

        def get_query_results(self, queryId):
            return {"status": "Complete", "results": [[{"field": "@message", "value": '[audit] {"action": "sql"}'}], [{"field": "@ptr", "value": "p"}]]}

    s = type("S", (), {"client": lambda self, name: Insights()})()
    assert PF.audit_events(s, 0) == [{"action": "sql"}]


def test_danh_muc_gom_theo_tang_theo_dong_chay_du_lieu():
    names = ["sandbox", "track_a_gold", "silver_cards", "ops", "stg_stream", "track_a_onto", "track_a_pretrain", "track_a_bronze",
             "track_a_silver", "silver_aml", "la_la"]
    out = PF.with_layers([{"database": n, "description": "", "tables": []} for n in names])
    assert [(d["layer"], d["database"]) for d in out] == [
        ("bronze", "stg_stream"), ("bronze", "track_a_bronze"), ("silver", "silver_aml"), ("silver", "silver_cards"),
        ("silver", "track_a_silver"), ("gold", "track_a_gold"), ("pretrain", "track_a_pretrain"), ("onto", "track_a_onto"),
        ("ops", "ops"), ("sandbox", "sandbox"), ("other", "la_la")]
    assert out[0]["layer_label"] == "Bronze & staging" and out[5]["layer_label"] == "Gold"
