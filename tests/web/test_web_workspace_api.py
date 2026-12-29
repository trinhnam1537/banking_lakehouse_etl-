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
    c = client(env, claims={**PLATFORM, "auth_time": time.time() - 5 * 3600})   # đăng nhập 5 giờ trước (quá hạn xác thực lại 4 giờ)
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


def test_proxy_chuyen_tiep_grafana_dung_nguoi_va_giu_cookie_grafana(env):
    import httpx
    from fastapi import FastAPI
    from fastapi.testclient import TestClient
    from apps.portal import auth as A
    from apps.web import proxy as PX

    seen = []

    def upstream(req: httpx.Request):
        seen.append(req)
        return httpx.Response(200, headers={"content-type": "application/json", "set-cookie": "grafana_session=g2; Path=/grafana"}, json={"ok": 1})

    app = FastAPI()
    user = A.User("p1", "de@x.vn", frozenset({"data-platform"}))
    PX.mount(app, lambda: user, PX.Upstream(lambda: "10.0.1.5"), lambda *a, **k: None, transport=httpx.MockTransport(upstream))
    c = TestClient(app, base_url="https://app.example")
    r = c.post("/grafana/api/ds/query?from=now-1h", json={"q": 1}, headers={"X-WEBAUTH-USER": "admin", "Origin": "https://app.example"},
               cookies={"__Host-fingraph": "secret", "grafana_session": "g1"})
    assert r.status_code == 200 and r.json() == {"ok": 1} and "grafana_session=g2" in r.headers["set-cookie"]
    q = seen[0]
    assert str(q.url) == "http://10.0.1.5:3000/grafana/api/ds/query?from=now-1h" and q.method == "POST"
    assert q.headers["x-webauth-user"] == "de@x.vn" and q.headers["host"] == "app.example"
    assert "secret" not in q.headers.get("cookie", "") and "grafana_session=g1" in q.headers["cookie"]


def test_tinh_trang_streaming_xem_duoc_khong_can_dang_nhap_lai(env):
    _fake(env)
    env.mp.setattr(WS, "kafka_instance", lambda s: {"id": "i-1", "state": "running", "ip": "10.0.0.1", "type": "t3.medium", "spot": True, "since": ""})
    env.mp.setattr(WS.Aws, "status", lambda self: "STATUS")
    seen = []
    env.mp.setattr(WS, "stream_state", lambda s, iid: seen.append((s, iid)) or {"flag": False, "units": []})
    assert client(env).get("/api/ws/streaming/state").status_code == 403          # nhân viên: không
    c = client(env, claims={**PLATFORM, "auth_time": time.time() - 3600})
    r = c.get("/api/ws/streaming/state").json()
    assert r["available"] and r["flag"] is False and "as_of" in r and seen == [("STATUS", "i-1")]
    c.get("/api/ws/streaming/state")
    assert len(seen) == 1                                                          # nhớ 20 giây


def test_tinh_trang_streaming_khi_may_tat(env):
    _fake(env)
    env.mp.setattr(WS, "kafka_instance", lambda s: {"id": "i-1", "state": "stopped", "ip": None, "type": "t3.medium", "spot": True, "since": ""})
    env.mp.setattr(WS, "stream_state", lambda s, iid: pytest.fail("không được gửi lệnh khi máy tắt"))
    c = client(env, claims={**PLATFORM, "auth_time": time.time()})
    assert c.get("/api/ws/streaming/state").json() == {"available": False, "machine_state": "stopped"}


def test_job_streaming_dieu_khien_can_mfa_va_chi_lenh_co_dinh(env, capsys):
    _fake(env)
    env.mp.setattr(WS, "kafka_instance", lambda s: {"id": "i-1", "state": "running", "ip": "10.0.0.1", "type": "t3.medium", "spot": True, "since": ""})
    env.mp.setattr(WS.Aws, "status", lambda self: "STATUS")
    env.mp.setattr(WS, "stream_state", lambda s, iid: {"units": [], "groups": [], "clickhouse": {}})
    sent = []
    env.mp.setattr(WS, "run_script", lambda s, iid, script, comment, wait_s=25: sent.append((s, iid, script)) or "active\n")
    old = client(env, claims={**PLATFORM, "auth_time": time.time() - 5 * 3600})
    assert old.post("/api/ws/stream-jobs/card_events_iceberg/control", headers=H, json={"action": "restart"}).json()["detail"] == "stepup"
    c = client(env, claims={**PLATFORM, "auth_time": time.time() - 60})
    assert c.post("/api/ws/stream-jobs/card_events_iceberg/control", headers=H, json={"action": "reboot"}).status_code == 422
    assert c.post("/api/ws/stream-jobs/card_events_iceberg/control", headers=H, json={"action": "pause"}).status_code == 404
    assert c.post("/api/ws/stream-jobs/x;ls/control", headers=H, json={"action": "stop"}).status_code in (404, 422)
    r = c.post("/api/ws/stream-jobs/card_events_iceberg/control", headers=H, json={"action": "restart"})
    assert r.status_code == 200 and sent == [("OP:de@x.vn", "i-1", "systemctl restart fingraph-stream-iceberg.service && "
                                                                   "systemctl is-active fingraph-stream-iceberg.service || true")]
    assert '"action": "ws_stm_restart"' in capsys.readouterr().out
    # ClickHouse chỉ lùi theo thời điểm; job khác lùi ở panel Checkpoint
    assert c.post("/api/ws/stream-jobs/clickhouse_ingest/seek", headers=H, json={"offsets": {"0": 1}}).status_code == 400
    assert c.post("/api/ws/stream-jobs/card_profile_dynamo/seek", headers=H, json={"at": "2026-12-26T10:00:00Z"}).status_code == 400
    r = c.post("/api/ws/stream-jobs/clickhouse_ingest/seek", headers=H, json={"at": "2026-12-26T10:00:00Z"})
    assert r.status_code == 200 and "group seek fingraph-rt-clickhouse --to 1798279200000" in sent[-1][2]
