"""API /api/santander: nhân viên đọc được, khách hàng bị 403. Không chạm AWS."""

import pytest

pytest.importorskip("fastapi")
pytest.importorskip("authlib")

from tests.web.test_web_api import client, env            # noqa: E402,F401  (fixture)


def test_api_chi_cho_nhan_vien(env):
    d = client(env).get("/api/santander").json()
    assert d["ready"] and d["eval"]["ranking"] and d["eval"]["model_version"].startswith("v2-")
    khach = {**env.user, "cognito:groups": ["customer"], "custom:client_id": "2"}
    assert client(env, claims=khach).get("/api/santander").status_code == 403
