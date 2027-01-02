"""`claude -p` giả cho test agent/cli.py: đọc stdin, nối MCP HTTP trong --mcp-config, gọi tool, in stream-json.
Lượt đầu trả lời trích id LẠ (bị chặn grounding), lượt --resume trích đúng id tool đã trả."""
import json
import sys
import urllib.request

args = sys.argv[1:]
cfg = json.load(open(args[args.index("--mcp-config") + 1], encoding="utf-8"))
url = cfg["mcpServers"]["fingraph"]["url"]
question = sys.stdin.read()
resume = "--resume" in args
assert "--tools" in args and args[args.index("--tools") + 1] == ""
assert question not in args


def call(method, params=None, mid=1):
    req = urllib.request.Request(url, json.dumps({"jsonrpc": "2.0", "id": mid, "method": method, "params": params or {}}).encode(),
                                 {"Content-Type": "application/json", "Accept": "application/json, text/event-stream"})
    return json.loads(urllib.request.urlopen(req).read())["result"]


def out(ev):
    print(json.dumps({**ev, "session_id": "sess-1"}), flush=True)


out({"type": "system", "subtype": "init"})
if not resume:
    call("initialize", {"protocolVersion": "2025-06-18"})
    names = [t["name"] for t in call("tools/list")["tools"]]
    out({"type": "assistant", "message": {"content": [{"type": "text", "text": "de xem"}, {"type": "tool_use", "name": names[0]}]}})
    res = call("tools/call", {"name": "lookup", "arguments": {"q": question}})
    uid = json.loads(res["content"][0]["text"])["uid"]
    text = "Khach 1 giu the [uid:" + "f" * 32 + "]"
else:
    assert question.startswith("[Kiem tra tu dong]")
    text = "Khach 1 giu the [uid:" + "a" * 32 + "]"
out({"type": "assistant", "message": {"content": [{"type": "text", "text": text}]}})
out({"type": "result", "subtype": "success", "is_error": False, "result": text, "num_turns": 2, "total_cost_usd": 0.01,
     "usage": {"input_tokens": 10, "output_tokens": 5}})
