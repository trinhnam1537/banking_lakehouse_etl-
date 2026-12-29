"""Xác thực lại chỉ bằng mã TOTP (login.py stepup_totp): token chỉ ở RAM, sai mã đếm lượt, mã không dùng lại, lỗi lạ -> đăng nhập đầy đủ."""

import base64
import json
import time

import pytest

pytest.importorskip("fastapi")
pytest.importorskip("authlib")
from botocore.exceptions import ClientError          # noqa: E402
from fastapi.testclient import TestClient            # noqa: E402

from apps.web import login as LG                     # noqa: E402
from apps.web import main as W                       # noqa: E402
from tests.web.test_web_api import H, env            # noqa: E402,F401

PLATFORM = {"sub": "p1", "email": "de@x.vn", "cognito:groups": ["data-platform"]}


def _jwt(scope: str) -> str:
    part = base64.urlsafe_b64encode(json.dumps({"scope": scope}).encode()).decode().rstrip("=")
    return f"h.{part}.s"


ACCESS = _jwt("openid email profile aws.cognito.signin.user.admin")


@pytest.fixture(autouse=True)
def _clean():
    for d in (LG.TOKENS, LG.FAILS, LG.USED):
        d.clear()
    yield
    for d in (LG.TOKENS, LG.FAILS, LG.USED):
        d.clear()


def client(env, claims=None, token=None):
    """Phiên đăng nhập 2 giờ trước (quá hạn thao tác AWS); token: như Cognito trả ở /oauth2callback."""
    app = W.create_app()

    @app.get("/_test/login")
    def put(request: W.Request):
        request.session["claims"] = claims or {**PLATFORM, "auth_time": time.time() - 5 * 3600}
        if token:
            LG.keep_tokens(request, token)
        return {}
    app.router.routes.insert(0, app.router.routes.pop())
    c = TestClient(app, base_url="https://app.example", raise_server_exceptions=False)
    c.get("/_test/login")
    return c


def _verify(env, result):
    calls = []

    def fake(region, access, code):
        calls.append((region, access, code))
        if isinstance(result, Exception):
            raise result
        return result
    env.mp.setattr(LG, "verify_totp", fake)
    return calls


def _err(code):
    return ClientError({"Error": {"Code": code, "Message": "x"}}, "VerifySoftwareToken")


def _can_operate(c):
    return c.get("/api/ws/access").json()["can_operate"]


def test_token_thieu_scope_khong_giu():
    req = type("R", (), {"session": {}})()
    LG.keep_tokens(req, {"access_token": _jwt("openid email profile")})
    assert LG.TOKENS == {} and "tk" not in req.session
    LG.keep_tokens(req, {"access_token": ACCESS, "refresh_token": "r", "expires_in": 3600})
    assert len(LG.TOKENS) == 1 and LG.TOKENS[req.session["tk"]]["refresh"] == "r"


def test_dung_ma_thi_duoc_thao_tac(env):
    calls = _verify(env, "SUCCESS")
    c = client(env, token={"access_token": ACCESS, "expires_in": 3600})
    assert not _can_operate(c)
    r = c.post("/api/auth/stepup", headers=H, json={"code": "123456"})
    assert r.status_code == 200 and 0 < r.json()["stepup_left"] <= LG.STEPUP_S
    assert calls == [("ap-southeast-1", ACCESS, "123456")]
    assert _can_operate(c)
    # cùng mã không dùng lại được (chặn phát lại trong cửa sổ 30 giây của TOTP)
    assert c.post("/api/auth/stepup", headers=H, json={"code": "123456"}).status_code == 400


def test_sai_ma_dem_luot_roi_chan(env):
    _verify(env, _err("EnableSoftwareTokenMFAException"))
    c = client(env, token={"access_token": ACCESS, "expires_in": 3600})
    for i in range(LG.MAX_FAILS):
        r = c.post("/api/auth/stepup", headers=H, json={"code": f"00000{i}"})
        assert r.status_code == 400 and "không đúng" in r.json()["detail"]
    assert c.post("/api/auth/stepup", headers=H, json={"code": "999999"}).status_code == 429
    assert not _can_operate(c)


def test_khong_co_token_hoac_loi_la_thi_dang_nhap_day_du(env):
    _verify(env, "SUCCESS")
    c = client(env)                                                    # đăng nhập trước khi có scope / container vừa khởi động lại
    assert c.post("/api/auth/stepup", headers=H, json={"code": "123456"}).json()["detail"] == "full"
    _verify(env, _err("NotAuthorizedException"))
    c = client(env, token={"access_token": ACCESS, "expires_in": 3600})
    r = c.post("/api/auth/stepup", headers=H, json={"code": "123456"})
    assert r.status_code == 409 and r.json()["detail"] == "full" and not _can_operate(c)
    # token hết hạn, không có refresh
    c = client(env, token={"access_token": ACCESS, "expires_at": time.time() - 10})
    assert c.post("/api/auth/stepup", headers=H, json={"code": "123456"}).json()["detail"] == "full"


def test_kiem_dau_vao_va_nhom(env):
    calls = _verify(env, "SUCCESS")
    c = client(env, token={"access_token": ACCESS, "expires_in": 3600})
    for bad in ("12345", "abcdef", "1234567", ""):
        assert c.post("/api/auth/stepup", headers=H, json={"code": bad}).status_code == 400
    assert c.post("/api/auth/stepup", json={"code": "123456"}).status_code == 403          # thiếu header chống CSRF
    staff = client(env, claims={"sub": "s1", "email": "s@x.vn", "cognito:groups": ["staff"], "auth_time": time.time()})
    assert staff.post("/api/auth/stepup", headers=H, json={"code": "123456"}).status_code == 403
    assert calls == []


def test_dang_xuat_xoa_token(env):
    c = client(env, token={"access_token": ACCESS, "expires_in": 3600})
    assert len(LG.TOKENS) == 1
    c.post("/api/logout", headers=H)
    assert LG.TOKENS == {}
