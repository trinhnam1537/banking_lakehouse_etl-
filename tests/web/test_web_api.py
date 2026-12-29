"""App web (FastAPI): chặn khi chưa đăng nhập, ẩn khách đối chứng, phản hồi không đếm đôi, duyệt mô hình đúng người. Không chạm AWS."""

import json
import time
from types import SimpleNamespace as NS

import pytest

pytest.importorskip("fastapi")
pytest.importorskip("authlib")
from fastapi.testclient import TestClient       # noqa: E402

from apps.portal import auth as A               # noqa: E402
from apps.portal import data as D               # noqa: E402
from apps.web import assistant as AS            # noqa: E402
from apps.web import login as LG                # noqa: E402
from apps.web import main as W                  # noqa: E402
from apps.web import mlops as M                 # noqa: E402
from apps.web.service import Service            # noqa: E402
from recsys.v2.online import in_holdout         # noqa: E402
from tests.web.fakes import API, UID, Log, fake_sql  # noqa: E402

HOLD = next(str(i) for i in range(3, 500) if in_holdout(i))
FREE = next(str(i) for i in range(3, 500) if not in_holdout(i))
H = {"x-fingraph": "1"}
EID = "e" * 32
SECRETS = """[auth]
redirect_uri = "https://app.example/oauth2callback"
cookie_secret = "s"
client_id = "cid"
client_secret = "sec"
server_metadata_url = "https://app.example/.well-known/portal-oidc.json"
client_kwargs = { scope = "openid email profile", prompt = "login" }
"""


@pytest.fixture()
def env(monkeypatch, tmp_path):
    """Đúng cấu hình máy chủ: bắt buộc đăng nhập, khoá persona analyst, dữ liệu giả."""
    f = tmp_path / "secrets.toml"
    f.write_text(SECRETS, encoding="utf-8")
    monkeypatch.setattr(LG, "AUTH_FILE", f)
    monkeypatch.setattr(LG.settings, "__defaults__", (f,))
    monkeypatch.setenv("FINGRAPH_AUTH_REQUIRED", "1")
    monkeypatch.setenv("FINGRAPH_PERSONAS", "analyst")
    log, api = Log(), API()
    monkeypatch.setattr(D, "run_sql", fake_sql)
    monkeypatch.setattr(D, "reco_api", lambda p: api)
    monkeypatch.setattr(D, "reco_event_log", lambda p=None: log)
    monkeypatch.setattr(Service, "session", lambda self, profile=None: None)
    monkeypatch.setattr(Service, "warm", lambda self: None)
    user = {"sub": "u1", "email": "a@x.vn", "cognito:groups": ["staff"], "auth_time": time.time()}
    return NS(log=log, api=api, user=user, mp=monkeypatch)


def client(env, mlops=None, claims="staff"):
    app = W.create_app(mlops=mlops)
    if claims == "staff":
        claims = env.user
    if claims is not None:
        @app.get("/_test/login")
        def put(request: W.Request):
            request.session["claims"] = claims
            return {}
        app.router.routes.insert(0, app.router.routes.pop())
    c = TestClient(app, base_url="https://app.example", raise_server_exceptions=False)
    if claims is not None:
        c.get("/_test/login")
    return c


# ------------------------------------------------------------------ đăng nhập
def test_moi_api_du_lieu_deu_doi_dang_nhap(env):
    c = client(env, claims=None)
    paths = {r.path for r in c.app.routes if getattr(r, "path", "").startswith("/api/")} - {"/api/logout", "/api/{rest:path}"}
    assert len(paths) >= 14
    for p in sorted(paths):
        url = (p.replace("{cid}", "3").replace("{product}", "loan").replace("{run_id}", "r").replace("{version}", "v")
               .replace("{alert_id}", "0" * 16).replace("{job_id}", "src.a").replace("{job}", "card_events_iceberg").replace("{action}", "status")
               .replace("{command_id}", "0" * 8 + "-0000-0000-0000-" + "0" * 12)
               .replace("{qid}", "0" * 8 + "-0000-0000-0000-" + "0" * 12).replace("{bid}", "0" * 12))
        post = p.endswith(("/feedback", "/event", "/approve", "/rollback", "/assistant", "/help", "/query", "/run", "/validate", "/stop",
                           "/pause", "/resume", "/streaming/{action}", "/console", "/cancel", "/check", "/resync", "/stream-usage", "/plan", "/backfill", "/at-time",
                           "/control", "/seek"))
        r = c.post(url, headers=H, json={"question": "abc", "product": "loan", "event": "click", "event_id": EID}) if post else c.get(url)
        assert r.status_code == 401, p


def test_phien_cu_va_sai_nhom_bi_tu_choi(env):
    assert client(env, claims={**env.user, "auth_time": 1}).get("/api/me").json()["detail"] == "expired"
    assert client(env, claims={**env.user, "cognito:groups": ["khac"]}).get("/api/me").json()["detail"] == "no_group"


def test_thieu_cau_hinh_dang_nhap_thi_khong_phuc_vu(env):
    env.mp.setattr(LG, "settings", lambda: None)
    assert client(env, claims=env.user).get("/api/home").status_code == 503


def test_dang_nhap_chuyen_sang_cognito_co_pkce_va_state(env):
    from authlib.integrations.starlette_client import apps as AP

    async def meta(self):
        return {"issuer": "https://i", "authorization_endpoint": "https://login.example/oauth2/authorize",
                "token_endpoint": "https://login.example/oauth2/token", "end_session_endpoint": "https://login.example/logout?logout_uri=x"}
    env.mp.setattr(AP.StarletteOAuth2App, "load_server_metadata", meta)
    c = client(env, claims=None)
    r = c.get("/auth/login", follow_redirects=False)
    url = r.headers["location"]
    assert r.status_code == 302 and url.startswith("https://login.example/oauth2/authorize?")
    for part in ("code_challenge_method=S256", "state=", "nonce=", "prompt=login", "redirect_uri=https%3A%2F%2Fapp.example%2Foauth2callback"):
        assert part in url
    cookie = r.headers["set-cookie"]
    assert "__Host-fingraph=" in cookie and "secure" in cookie and "httponly" in cookie and "samesite=lax" in cookie
    # state lạ (link cũ, yêu cầu giả): không thành phiên
    r = c.get("/oauth2callback?code=x&state=sai", follow_redirects=False)
    assert r.headers["location"] == "/?login=failed" and c.get("/api/me").status_code == 401
    assert c.post("/api/logout", headers=H).json()["url"] == "https://login.example/logout?logout_uri=x&client_id=cid"


def test_yeu_cau_ghi_tu_trang_khac_bi_chan(env):
    c = client(env)
    assert c.post(f"/api/customers/{FREE}/feedback", json={}).status_code == 403
    r = c.get("/api/me")
    assert "frame-ancestors 'none'" in r.headers["content-security-policy"] and r.headers["cache-control"] == "no-store"


# ------------------------------------------------------------------ khách, gợi ý
def test_khach_360_va_tim_khach(env):
    c = client(env)
    d = c.get(f"/api/customers/{FREE}").json()
    assert d["gender"] == "Nam" and d["history"] and d["history"][0]["month"].startswith("2023")
    assert c.get("/api/customers/abc").status_code == 422
    assert isinstance(c.get("/api/customers?q=den").json(), list)


def test_tim_theo_ten_khong_dau_so_tai_khoan_va_ma(env):
    s = Service()
    rows = [{"client_id": "2", "display_name": "Denisa D.", "account_no": "0000000012", "region": "Prague", "account_opened": "1993-02-26"},
            {"client_id": "12", "display_name": "Žofie Đ.", "account_no": "0000000777", "region": "Brno"},
            {"client_id": "120", "display_name": "Petr P.", "account_no": "0000000120", "region": "Brno"}]
    env.mp.setattr(D, "run_sql", lambda *a, **k: rows)
    assert [x["client_id"] for x in s.search("12")] == ["12", "2", "120"]      # mã khách, rồi số tài khoản, rồi tiền tố
    assert [x["client_id"] for x in s.search("zofie d")] == ["12"]
    assert [x["client_id"] for x in s.search("brno")] == ["12", "120"]


def test_khach_doi_chung_khong_co_loi_chao_va_khong_ghi_duoc_phan_hoi(env):
    c = client(env)
    v = c.get(f"/api/customers/{HOLD}/reco").json()
    assert v["holdout"] and v["items"] == [] and v["fallback"] is None
    r = c.post(f"/api/customers/{HOLD}/feedback", headers=H, json={"product": "card_gold", "event": "accept", "event_id": EID})
    assert r.status_code == 404 and env.log.sent == []


def test_phan_hoi_giu_nguyen_event_id_khi_gui_lai_va_hien_lai(env, capsys):
    c, body = client(env), {"product": "card_gold", "event": "accept", "event_id": EID}
    env.log.down = True
    assert c.post(f"/api/customers/{FREE}/feedback", headers=H, json=body).status_code == 503
    assert c.get(f"/api/customers/{FREE}/reco").json()["feedback"] == {}
    env.log.down = False
    assert c.post(f"/api/customers/{FREE}/feedback", headers=H, json=body).status_code == 200
    assert env.log.sent == [(FREE, "accept", EID, UID)]
    assert c.get(f"/api/customers/{FREE}/reco").json()["feedback"]["card_gold"]["event"] == "accept"
    assert '"user": "a@x.vn"' in capsys.readouterr().out
    assert c.post(f"/api/customers/{FREE}/feedback", headers=H, json={**body, "event": "xoa"}).status_code == 422


def test_xem_goi_y_khong_tinh_la_da_phan_hoi(env):
    c = client(env)
    c.post(f"/api/customers/{FREE}/feedback", headers=H, json={"product": "card_gold", "event": "impression", "event_id": EID})
    assert len(env.log.sent) == 1 and c.get(f"/api/customers/{FREE}/reco").json()["feedback"] == {}


def test_loi_he_thong_khong_lo_chi_tiet(env):
    env.api.down = True
    r = client(env).get(f"/api/customers/{FREE}/reco")
    assert r.status_code == 500 and "mat mang" not in r.text


# ------------------------------------------------------------------ kênh số (demo)
class SurfaceLog(Log):
    def write(self, ev, rec_uid=None):
        super().write(ev, rec_uid)
        self.surfaces = getattr(self, "surfaces", []) + [(ev.surface, ev.actor)]


def test_demo_chi_khach_mau_va_khong_lo_so_lieu_noi_bo(env):
    env.mp.setenv("FINGRAPH_DEMO_CLIENTS", f"{FREE}, {HOLD}")
    c = client(env)
    assert [x["client_id"] for x in c.get("/api/demo/clients").json()] == [FREE, HOLD]
    d = c.get(f"/api/demo/offers/{FREE}").json()
    assert [o["label"] for o in d["offers"]] == ["Thẻ vàng"] and d["offers"][0]["reasons"] == ["Số dư cao"]
    text = json.dumps(d, ensure_ascii=False)
    for secret in ('"p"', "expected_value", "model_version", "variant", "rec_uid", "Khách đã có", "blocked", "pitch"):
        assert secret not in text, secret
    assert c.get(f"/api/demo/offers/{HOLD}").json()["offers"] == []                      # nhóm đối chứng: không chào
    other = next(str(i) for i in range(int(FREE) + 1, 900) if not in_holdout(i))
    assert c.get(f"/api/demo/offers/{other}").status_code == 404                          # không phải khách mẫu
    r = c.post(f"/api/demo/offers/{other}/event", headers=H, json={"product": "card_gold", "event": "click", "event_id": EID})
    assert r.status_code == 404 and env.log.sent == []


def test_demo_tu_chon_khach_khong_thuoc_doi_chung(env):
    cards = {str(i): {"display_name": f"K{i}"} for i in range(1, 60)}
    env.mp.setattr(Service, "cards", lambda self: cards)
    ids = [x["client_id"] for x in client(env).get("/api/demo/clients").json()]
    assert len(ids) == 6 and not any(in_holdout(i) for i in ids) and ids == sorted(ids, key=int)


def test_demo_ghi_su_kien_kenh_khach_mot_lan_va_an_san_pham_da_bo_qua(env):
    env.mp.setenv("FINGRAPH_DEMO_CLIENTS", FREE)
    log = SurfaceLog()
    env.mp.setattr(D, "reco_event_log", lambda p=None: log)
    c, body = client(env), {"product": "card_gold", "event": "dismiss", "event_id": EID}
    assert c.post(f"/api/demo/offers/{FREE}/event", json=body).status_code == 403              # thiếu header chống giả mạo
    log.down = True
    assert c.post(f"/api/demo/offers/{FREE}/event", headers=H, json=body).status_code == 503
    log.down = False
    assert c.post(f"/api/demo/offers/{FREE}/event", headers=H, json=body).status_code == 200
    assert log.sent == [(FREE, "dismiss", EID, UID)] and log.surfaces == [("portal_customer", "customer_demo")]
    assert c.get(f"/api/demo/offers/{FREE}").json()["offers"] == []                         # đã ẩn: không chào lại


def test_demo_da_dang_ky_thi_hien_trang_thai(env):
    env.mp.setenv("FINGRAPH_DEMO_CLIENTS", FREE)
    c = client(env)
    c.post(f"/api/demo/offers/{FREE}/event", headers=H, json={"product": "card_gold", "event": "accept", "event_id": EID})
    assert c.get(f"/api/demo/offers/{FREE}").json()["offers"][0]["accepted"] is True


def test_bao_cao_danh_gia_va_do_lech(env):
    env.mp.setattr(D, "reco_report", lambda name, domain="corebank": f"# {name}" if name == "offline" else None)
    assert client(env).get("/api/mlops/reports").json() == {"offline": "# offline", "drift": None}


# ------------------------------------------------------------------ chiến dịch
def test_chien_dich_bo_khach_doi_chung_va_xuat_csv(env):
    c = client(env)
    d = c.get("/api/campaign/card_gold?n=10&cost=10").json()
    assert d["available"] + d["holdout"] + d["cooldown"] > 0 and not any(in_holdout(r["client_id"]) for r in d["rows"])
    csv = c.get("/api/campaign/card_gold/csv?n=10")
    assert csv.content.startswith(b"\xef\xbb\xbf") and len(csv.text.strip().splitlines()) == len(d["rows"]) + 1
    assert c.get("/api/campaign/khong_co").status_code == 404


# ------------------------------------------------------------------ trợ lý
def test_tool_cua_tro_ly_an_khach_doi_chung_moi_duong():
    class B:
        workgroup = "w"

        def run_sql(self, sql):
            if "reco_topk" in sql:
                return [{"rank": "1", "product": "loan", "product_label": "Khoản vay", "p_calibrated": "0.1", "headline_vi": "h",
                         "rec_uid": UID, "customer_uid": "b" * 32, "scored_month": "m"}]
            if "reco_reason" in sql:
                return []
            if "FROM track_a_onto.entity" in sql and "natural_key" in sql:
                return [{"uid": "b" * 32, "class_iri": "fin:Customer", "label": f"Khách {HOLD}", "natural_key": f"client_id={HOLD}"}]
            if "'out' AS dir" in sql or "'in' AS dir" in sql:
                return [{"other_uid": UID, "class_iri": "fin:Recommendation", "label": "Gợi ý vay"}, {"other_uid": "c" * 32, "class_iri": "fin:Account", "label": "TK"}]
            return []
    t = AS.StaffTools(B(), {"classes": []})
    for name, args in (("recommend", {"customer": HOLD}), ("why_not", {"client_id": HOLD, "product": "loan"}), ("customer_360", {"uid": "b" * 32})):
        out = t.call(name, args)
        assert not out.get("_is_error") and "Khoản vay" not in json.dumps(out, ensure_ascii=False), name
        assert "doi chung" in out["note"]
    out = t.call("neighborhood", {"uid": "b" * 32, "direction": "both"})
    assert [r["class_iri"] for r in out["rows"]] == ["fin:Account"]
    for sql in ("SELECT * FROM track_a_gold.reco_topk", "SELECT label FROM track_a_onto.entity WHERE class_iri='fin:Recommendation'"):
        assert t.call("query", {"sql": sql})["_is_error"]
    assert t.call("recommend", {"customer": FREE})["rows"] and t.sources[UID]["text"] == "Gợi ý: Khoản vay"


def _events(r):
    return [json.loads(x[6:]) for x in r.text.split("\n\n") if x.startswith("data: ")]


def test_tro_ly_phat_dan_va_tru_han_muc(env):
    from agent import loop as L

    def ask(q, tools, client, model, provider, on_event, **kw):
        on_event({"type": "tool", "name": "recommend"})
        on_event({"type": "text", "text": "Nháp"})
        tools.sources[UID] = {"text": "Gợi ý: Thẻ vàng", "tool": "x", "source": "s"}
        return L.Answer(f"Chào thẻ vàng [uid:{UID}]", True, turns=2)
    env.mp.setattr(L, "make_client", lambda p: (None, "m"))
    env.mp.setattr(L, "ask", ask)
    c = client(env)
    ev = _events(c.post("/api/assistant", headers=H, json={"question": "Khách 3?"}))
    assert [e["type"] for e in ev] == ["tool", "text", "done"] and ev[0]["label"] == "Đọc gợi ý và lý do"
    assert ev[-1]["grounded"] and ev[-1]["sources"] == [{"id": UID, "text": "Gợi ý: Thẻ vàng", "tool": "x", "source": "s"}]
    assert not {"usage", "tools", "model"} & set(ev[-1]) and c.get("/api/me").json()["ai_left"] == 29
    c.app.state.ai.quota.limit = 1
    assert c.post("/api/assistant", headers=H, json={"question": "Khách 3?"}).status_code == 429


def test_tro_ly_loi_thi_bao_gon_va_tra_lai_cho(env):
    from agent import loop as L

    env.mp.setattr(L, "make_client", lambda p: 1 / 0)
    c = client(env)
    for _ in range(AS.MAX_PARALLEL + 2):
        ev = _events(c.post("/api/assistant", headers=H, json={"question": "Khách 3?"}))
        assert ev[-1]["type"] == "error" and "division" not in ev[-1]["text"]


# ------------------------------------------------------------------ vòng đời mô hình
class FakeML(M.MLOps):
    def __init__(self, svc, status=M.PENDING, champion="v1", running=False):
        super().__init__(svc)
        self.doc = {"run_id": "weekly-1", "status": status, "champion": "v1", "candidate": "v2", "checks": {"map3_tot_hon": True},
                    "map3": [0.01, 0.002, 0.02]}
        self.files = {f"{M.RUNS}/weekly-1/run.json": json.dumps(self.doc), f"{M.RUNS}/weekly-1/retrain.md": "# Báo cáo",
                      f"{M.REGISTRY}/CHAMPION": champion + "\n", f"{M.REGISTRY}/v1/model_card.json": "{}", f"{M.REGISTRY}/v2/model_card.json": "{}",
                      f"{M.REGISTRY}/v0/model_card.json": "{}", f"{M.RUNS}/weekly-0/run.json": json.dumps({"run_id": "weekly-0", "status": "da_cham", "scored": {"version": "v0"}})}
        self.started, self.running = [], running

    def _target(self):
        return {"arn": "arn:sm", "bucket": "b"}

    def _text(self, key):
        return self.files.get(key)

    def _keys(self, prefix, name):
        import datetime as dt

        return [{"Key": k, "LastModified": dt.datetime(2026, 12, 11)} for k in self.files if k.startswith(prefix) and k.endswith("/" + name)]

    def _client(self, name):
        import datetime as dt

        ex = [{"name": "weekly-9", "status": "RUNNING", "startDate": dt.datetime(2026, 12, 11)}] if self.running else []
        return NS(list_executions=lambda **k: {"executions": ex}, start_execution=lambda **k: self.started.append(k))


def ml_client(env, group="data-platform", **kw):
    ml = FakeML(Service(), **kw)
    return ml, client(env, mlops=ml, claims={**env.user, "cognito:groups": [group]})


def test_chi_data_platform_duoc_duyet_va_ghi_ten_nguoi_duyet(env):
    ml, c = ml_client(env, "staff")
    assert c.get("/api/mlops/runs/weekly-1").json()["report"] == "# Báo cáo" and not c.get("/api/me").json()["can_approve"]
    assert c.post("/api/mlops/runs/weekly-1/approve", headers=H).status_code == 403
    assert c.post("/api/mlops/versions/v2/rollback", headers=H).status_code == 403 and ml.started == []
    ml, c = ml_client(env)
    o = c.get("/api/mlops").json()
    assert o["champion"] == "v1" and [r["run_id"] for r in o["pending"]] == ["weekly-1"]
    assert c.post("/api/mlops/runs/weekly-1/approve", headers=H).status_code == 202
    assert json.loads(ml.started[0]["input"]) == {"action": "approve", "run_id": "weekly-1", "by": "a@x.vn"}


def test_khong_duyet_khi_da_doi_mo_hinh_dang_chay_hoac_khong_cho_duyet(env):
    for kw in ({"status": "giu_champion"}, {"champion": "v9"}, {"running": True}):
        ml, c = ml_client(env, **kw)
        assert c.post("/api/mlops/runs/weekly-1/approve", headers=H).status_code == 409 and ml.started == []
    ml, c = ml_client(env)
    assert c.post("/api/mlops/runs/khong-co/approve", headers=H).status_code == 404


def test_quay_ve_ban_cu(env):
    ml, c = ml_client(env)
    assert c.post("/api/mlops/versions/v1/rollback", headers=H).status_code == 409        # đang dùng
    assert c.post("/api/mlops/versions/v7/rollback", headers=H).status_code == 404
    r = c.post("/api/mlops/versions/v2/rollback", headers=H)                               # ứng viên chưa duyệt: không có đường tắt
    assert r.status_code == 409 and "chưa từng được duyệt" in r.json()["detail"] and ml.started == []
    assert {v["version"]: v["can_return"] for v in c.get("/api/mlops").json()["versions"]} == {"v0": True, "v1": False, "v2": False}
    assert c.post("/api/mlops/versions/v0/rollback", headers=H).status_code == 202
    assert json.loads(ml.started[0]["input"]) == {"action": "rollback", "version": "v0", "by": "a@x.vn"}


def test_cong_noi_bo_khong_dang_nhap_chi_duoc_xem(env):
    env.mp.delenv("FINGRAPH_AUTH_REQUIRED")
    ml = FakeML(Service())
    c = client(env, mlops=ml, claims=None)
    assert c.get("/api/mlops").status_code == 200 and not c.get("/api/me").json()["can_approve"]
    assert c.post("/api/mlops/runs/weekly-1/approve", headers=H).status_code == 403


def test_may_chu_chua_noi_mlops_thi_bao_ro(env):
    env.mp.delenv("FINGRAPH_PROFILE_MLOPS", raising=False)
    r = client(env).get("/api/mlops")
    assert r.status_code == 503 and "chưa được nối" in r.json()["detail"]


def test_duong_dan_s3_khop_pipeline():
    from pathlib import Path

    root = Path(__file__).resolve().parents[2] / "recsys" / "v2"
    assert f'RUNS = "{M.RUNS}"' in (root / "pipeline.py").read_text(encoding="utf-8")
    assert f'PENDING = "{M.PENDING}"' in (root / "pipeline.py").read_text(encoding="utf-8")
    assert f'REGISTRY_S3 = "{M.REGISTRY.rsplit("/", 1)[0]}"' in (root / "refresh.py").read_text(encoding="utf-8")
    from recsys.v2.config import COREBANK

    assert W.CONTACT_COST == COREBANK.contact_cost


@pytest.mark.parametrize("code", ["NoSuchKey", "AccessDenied"])
def test_bao_cao_khong_ton_tai_thi_khong_phai_loi(monkeypatch, code):
    from types import SimpleNamespace

    from botocore.exceptions import ClientError

    from apps.web.mlops import MLOps

    def get_object(**kw):
        raise ClientError({"Error": {"Code": code, "Message": ""}}, "GetObject")

    ml = MLOps(None)
    monkeypatch.setattr(ml, "_target", lambda: {"arn": "a", "bucket": "b"})
    monkeypatch.setattr(ml, "_client", lambda name: SimpleNamespace(get_object=get_object))
    assert ml._text("_ops/recsys/runs/x/retrain.md") is None
