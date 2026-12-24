"""API workspace: chỉ data-platform, việc ghi đòi đăng nhập lại (MFA) trong 15 phút, ghi audit; proxy Grafana sau đăng nhập."""

import time

import pytest

pytest.importorskip("fastapi")
pytest.importorskip("authlib")

from apps.web import login as LG                     # noqa: E402
from apps.web import workspace as WS                 # noqa: E402
from tests.web.test_web_api import H, client, env    # noqa: E402,F401

PLATFORM = {"sub": "p1", "email": "de@x.vn", "cognito:groups": ["data-platform"]}


def _fake(env):
    calls = []
    env.mp.setattr(WS.Aws, "read", lambda self: "READ")
    env.mp.setattr(WS.Aws, "operator", lambda self, who: f"OP:{who}")
    env.mp.setattr(WS, "run_job", lambda s, jid, who, dry=False: calls.append(("run", s, jid, who)) or {"ok": True, "status": "STARTED"})
    env.mp.setattr(WS, "set_paused", lambda s, jid, p, who, reason="": calls.append(("pause", s, jid, p)) or {"ok": True})
    env.mp.setattr(WS, "job_catalog", lambda s: {"jobs": [], "summary": {}})
    return calls


def test_nhan_vien_khong_vao_duoc_workspace(env):
    _fake(env)
    c = client(env)                                   # nhóm staff
    assert c.get("/api/ws/jobs").status_code == 403
    assert c.post("/api/ws/jobs/src.a/run", headers=H, json={}).status_code == 403
    assert c.get("/grafana/").status_code == 403


def test_xem_duoc_ngay_nhung_ghi_phai_dang_nhap_lai(env):
    calls = _fake(env)
    c = client(env, claims={**PLATFORM, "auth_time": time.time() - 3600})       # đăng nhập 1 giờ trước
    assert c.get("/api/ws/jobs").status_code == 200
    r = c.post("/api/ws/jobs/src.a/run", headers=H, json={})
    assert r.status_code == 403 and r.json()["detail"] == "stepup" and calls == []
    assert c.get("/api/ws/access").json()["can_operate"] is False


def test_vua_dang_nhap_lai_thi_chay_duoc_bang_phien_rieng(env, capsys):
    calls = _fake(env)
    c = client(env, claims={**PLATFORM, "auth_time": time.time() - 60})
    assert c.post("/api/ws/jobs/src.a/run", headers=H, json={}).status_code == 202
    assert c.post("/api/ws/jobs/slv.b/pause", headers=H, json={"reason": "bao tri"}).status_code == 200
    assert calls == [("run", "OP:de@x.vn", "src.a", "de@x.vn"), ("pause", "OP:de@x.vn", "slv.b", True)]
    out = capsys.readouterr().out
    assert '"action": "ws_job_run"' in out and '"action": "ws_job_pause"' in out
    acc = c.get("/api/ws/access").json()
    assert acc["can_operate"] and acc["source_identity"] == "de@x.vn" and 0 < acc["stepup_left"] <= LG.STEPUP_S


def test_job_id_sai_bi_chan_truoc_aws(env):
    _fake(env)
    c = client(env, claims={**PLATFORM, "auth_time": time.time()})
    assert c.post("/api/ws/jobs/src.x;rm/run", headers=H, json={}).status_code in (404, 422)
    assert c.post("/api/ws/streaming/reboot", headers=H, json={}).status_code == 422


def test_dang_nhap_lai_quay_ve_dung_trang():
    assert LG.safe_next("/jobs/src.a") == "/jobs/src.a"
    for bad in ("//evil.com", "https://evil.com", "/\\evil", None, "x" * 400):
        assert LG.safe_next(bad) == "/"


def test_proxy_bao_ro_khi_may_kafka_tat(env):
    _fake(env)
    env.mp.setattr(WS, "kafka_instance", lambda s: None)
    env.mp.delenv("FINGRAPH_GRAFANA_UPSTREAM", raising=False)
    c = client(env, claims={**PLATFORM, "auth_time": time.time()})
    r = c.get("/grafana/api/health")
    assert r.status_code == 503 and "Kafka" in r.json()["detail"]
