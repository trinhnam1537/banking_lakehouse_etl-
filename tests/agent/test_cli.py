"""Provider claude-cli (agent/cli.py): MCP HTTP bọc tools trong tiến trình, đọc stream-json, grounding + --resume."""
import json
import pathlib
import sys

from agent import cli
from agent import loop as L

FAKE = pathlib.Path(__file__).with_name("fixtures") / "fake_claude.py"
SPECS = [{"name": "lookup", "strict": True, "description": "tim", "input_schema": {"type": "object", "properties": {"q": {"type": "string"}}}}]


class FakeTools:
    cat: dict = {}

    def __init__(self):
        self.seen_ids, self.calls = set(), []
        self.log = lambda rec: None

    def call(self, name, args):
        self.calls.append((name, args))
        self.log({"tool": name, "ms": 1})
        self.seen_ids.add("a" * 32)
        return {"uid": "a" * 32}


def test_rpc_list_bo_strict_va_call():
    t = FakeTools()
    lst = cli.rpc(t, SPECS, {"jsonrpc": "2.0", "id": 1, "method": "tools/list"})["result"]["tools"]
    assert lst == [{"name": "lookup", "description": "tim", "inputSchema": SPECS[0]["input_schema"]}]
    r = cli.rpc(t, SPECS, {"jsonrpc": "2.0", "id": 2, "method": "tools/call", "params": {"name": "lookup", "arguments": {"q": "x"}}})
    assert json.loads(r["result"]["content"][0]["text"]) == {"uid": "a" * 32} and r["result"]["isError"] is False
    bad = cli.rpc(t, SPECS, {"jsonrpc": "2.0", "id": 3, "method": "tools/call", "params": {"name": "Bash", "arguments": {}}})
    assert bad["result"]["isError"] and t.calls == [("lookup", {"q": "x"})]
    assert cli.rpc(t, SPECS, {"jsonrpc": "2.0", "method": "notifications/initialized"}) is None


def test_lenh_khong_co_tool_san_va_khong_co_cau_hoi():
    cmd = cli.command("claude", "opus", "s.md", "m.json", 12, "medium")
    assert cmd[cmd.index("--tools") + 1] == "" and "--strict-mcp-config" in cmd
    assert cmd[cmd.index("--allowedTools") + 1] == "mcp__fingraph__*" and "--resume" not in cmd
    assert cli.command("claude", "opus", "s.md", "m.json", 12, "medium", resume="s1")[-2:] == ["--resume", "s1"]


def test_parse_phat_nhap_va_reset():
    evs = []
    lines = [json.dumps({"type": "assistant", "session_id": "s", "message": {"content": [{"type": "text", "text": "a"}, {"type": "tool_use"}]}}),
             "khong phai json", json.dumps({"type": "result", "subtype": "success", "result": "xong"})]
    out = cli.parse(lines, evs.append)
    assert evs == [{"type": "text", "text": "a"}, {"type": "reset"}] and out["result"] == "xong" and out["session_id"] == "s"


def test_ask_dau_cuoi_grounding_chan_roi_resume(monkeypatch):
    real = cli.command
    monkeypatch.setattr(cli, "claude_bin", lambda: "claude")
    monkeypatch.setattr(cli, "command", lambda *a, **kw: [sys.executable, str(FAKE)] + real(*a, **kw)[1:])
    t, evs = FakeTools(), []
    ans = L.ask("Khach 1 giu gi?", t, None, "opus", provider="claude-cli", system=[{"type": "text", "text": "quy tac"}],
                tool_specs=SPECS, on_event=evs.append)
    assert ans.grounded and ans.retried and ans.text.endswith("[uid:" + "a" * 32 + "]")
    assert t.calls == [("lookup", {"q": "Khach 1 giu gi?"})] and [r["tool"] for r in ans.tool_log] == ["lookup"]
    assert ans.turns == 4 and ans.usage["input_tokens"] == 20 and ans.cost_usd == 0.02
    assert {"type": "tool", "name": "lookup"} in evs and {"type": "reset"} in evs


def test_make_client_cli():
    assert L.make_client("claude-cli") == (None, cli.MODEL)
