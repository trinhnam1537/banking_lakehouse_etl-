"""Test web không bao giờ đọc token Claude thật trên SSM hay gọi `claude` trên máy (FINGRAPH_PROVIDER=auto)."""
import pytest


@pytest.fixture(autouse=True)
def _no_claude_cli(monkeypatch):
    try:
        from apps.web import assistant as AS
    except Exception:  # noqa: BLE001  (thiếu fastapi: test bị skip)
        return
    monkeypatch.setattr(AS, "cli_token", lambda ttl=300: None)
