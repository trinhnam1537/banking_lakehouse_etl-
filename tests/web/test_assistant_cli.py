"""Trợ lý trên app chạy bằng Claude CLI khi có token (SSM), rơi về Bedrock khi CLI lỗi hoặc đã đủ câu chạy CLI."""
import pytest

pytest.importorskip("fastapi")
pytest.importorskip("authlib")

from agent import cli                     # noqa: E402
from agent import loop as L               # noqa: E402
from apps.web import assistant as AS      # noqa: E402


class T:
    cat: dict = {}
    sources: dict = {}

    def __init__(self):
        self.seen_ids, self.log = set(), (lambda r: None)

    def call(self, name, args):
        return {}


@pytest.fixture()
def cli_on(monkeypatch):
    monkeypatch.setenv("FINGRAPH_PROVIDER", "auto")
    monkeypatch.setattr(AS, "cli_token", lambda ttl=300: "tok")
    monkeypatch.setattr(AS.shutil, "which", lambda b: "/usr/bin/claude")
    calls = []
    monkeypatch.setattr(L, "ask", lambda *a, **kw: calls.append(("bedrock", kw.get("provider"))) or L.Answer("B", True, turns=1))
    monkeypatch.setattr(L, "make_client", lambda p: (None, "m"))
    return calls


def test_chon_provider(monkeypatch):
    monkeypatch.setenv("FINGRAPH_PROVIDER", "auto")
    monkeypatch.setattr(AS.shutil, "which", lambda b: None)
    assert AS.pick_provider() == "bedrock-runtime"
    monkeypatch.setattr(AS.shutil, "which", lambda b: "/usr/bin/claude")
    monkeypatch.setattr(AS, "cli_token", lambda ttl=300: "tok")
    assert AS.pick_provider() == "claude-cli"
    monkeypatch.setenv("FINGRAPH_PROVIDER", "bedrock-runtime")
    assert AS.pick_provider() == "bedrock-runtime"


def test_cli_nhan_token_qua_env(cli_on, monkeypatch):
    got = {}

    def fake(q, tools, **kw):
        got.update(kw)
        return L.Answer("Xong", True, turns=2, stop_reason="end_turn")
    monkeypatch.setattr(cli, "ask", fake)
    out = AS.answer("hoi", T(), lambda ev: None)
    assert got["env"] == {"CLAUDE_CODE_OAUTH_TOKEN": "tok"} and out["model"].startswith("claude-cli:") and cli_on == []


def test_cli_loi_chuyen_bedrock(cli_on, monkeypatch):
    evs = []
    monkeypatch.setattr(cli, "ask", lambda q, tools, **kw: L.Answer("Claude CLI loi (error_during_execution)", False, stop_reason="error"))
    out = AS.answer("hoi", T(), evs.append)
    assert cli_on == [("bedrock", "bedrock-runtime")] and out["text"] == "B" and {"type": "reset"} in evs
    monkeypatch.setattr(cli, "ask", lambda q, tools, **kw: 1 / 0)
    AS.answer("hoi", T(), evs.append)
    assert len(cli_on) == 2


def test_het_cho_cli_dung_bedrock(cli_on, monkeypatch):
    monkeypatch.setattr(AS, "CLI_SLOTS", AS.threading.BoundedSemaphore(1))
    AS.CLI_SLOTS.acquire()
    monkeypatch.setattr(cli, "ask", lambda *a, **kw: pytest.fail("khong duoc goi CLI"))
    AS.answer("hoi", T(), lambda ev: None)
    assert cli_on == [("bedrock", "bedrock-runtime")]
    AS.CLI_SLOTS.release()
