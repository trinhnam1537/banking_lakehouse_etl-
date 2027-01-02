"""Provider `claude-cli`: chạy agent bằng Claude Code CLI (`claude -p`) thay vì gọi Bedrock / Claude API.

Dùng phiên `claude` đã đăng nhập trên máy (gói Pro / Max), không tốn tiền API theo token. Chế độ dev / demo / đánh giá trên
máy cá nhân: gói cá nhân là cho một người dùng, không mở cho nhiều người dùng thật (xem fingraph-docs/etl/KE-HOACH-TRO-LY-LINEAGE.md).

Cách làm: tool vẫn chạy TRONG tiến trình này, trên đúng đối tượng `tools` (Tools / BaselineTools / StaffTools...), nên
`seen_ids`, log tool, quyền của người hỏi giữ nguyên như vòng lặp agent/loop.py. Ta mở một MCP server HTTP nhỏ trên
127.0.0.1 (đường dẫn có mã ngẫu nhiên) bọc `tools.call`, rồi cho `claude -p` nối vào bằng --mcp-config. CLI chỉ thấy tool
FinGraph (--tools "" tắt Bash / Read / Web...). Grounding kiểm ở đây sau khi CLI trả lời, như loop.ask; bị chặn thì tiếp tục
đúng phiên CLI (--resume) với lời nhắc sửa trích dẫn, một lần.
"""

from __future__ import annotations

import json
import os
import secrets
import shutil
import subprocess
import tempfile
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Callable, Dict, List, Optional

from . import grounding as G

MODEL = os.environ.get("FINGRAPH_CLI_MODEL", "opus")
SERVER = "fingraph"
PROTOCOL = "2025-06-18"
TIMEOUT_S = int(os.environ.get("FINGRAPH_CLI_TIMEOUT", "900"))


# ------------------------------------------------------------------ MCP server HTTP (JSON-RPC, trả application/json)

def mcp_tools(specs: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Định nghĩa tool cho MCP: chỉ giữ name / description / inputSchema (`strict` là khoá riêng của Messages API)."""
    return [{"name": s["name"], "description": s.get("description", ""), "inputSchema": s["input_schema"]} for s in specs]


def rpc(tools, specs: List[Dict[str, Any]], msg: Dict[str, Any], instructions: str = "",
        on_tool: Optional[Callable[[str], None]] = None) -> Optional[Dict[str, Any]]:
    """Thuần (trừ tools.call): một thông điệp JSON-RPC -> phản hồi, None với notification."""
    mid, method, params = msg.get("id"), msg.get("method"), msg.get("params") or {}
    if mid is None:
        return None
    ok = lambda result: {"jsonrpc": "2.0", "id": mid, "result": result}  # noqa: E731
    if method == "initialize":
        return ok({"protocolVersion": params.get("protocolVersion") or PROTOCOL, "capabilities": {"tools": {"listChanged": False}},
                   "serverInfo": {"name": SERVER, "version": "0.2"}, **({"instructions": instructions} if instructions else {})})
    if method == "ping":
        return ok({})
    if method == "tools/list":
        return ok({"tools": mcp_tools(specs)})
    if method == "tools/call":
        name, args = params.get("name", ""), params.get("arguments") or {}
        if name not in {s["name"] for s in specs}:
            return ok({"content": [{"type": "text", "text": json.dumps({"error": f"khong co tool {name}"})}], "isError": True})
        if on_tool:
            on_tool(name)
        try:
            out = tools.call(name, args)
        except Exception as e:  # noqa: BLE001  (lỗi tool trả cho model như loop.ask, không làm sập phiên)
            out = {"error": f"{type(e).__name__}: {e}", "_is_error": True}
        is_err = bool(out.pop("_is_error", False))
        return ok({"content": [{"type": "text", "text": json.dumps(out, ensure_ascii=False, default=str)}], "isError": is_err})
    return {"jsonrpc": "2.0", "id": mid, "error": {"code": -32601, "message": f"method not found: {method}"}}


class McpHttp:
    """MCP server HTTP trên 127.0.0.1, cổng ngẫu nhiên, đường dẫn /mcp/<mã ngẫu nhiên> để tiến trình khác trên máy không gọi được."""

    def __init__(self, tools, specs, instructions: str = "", on_tool: Optional[Callable[[str], None]] = None):
        self.secret = secrets.token_urlsafe(24)
        owner = self

        class H(BaseHTTPRequestHandler):
            def log_message(self, *a):   # im lặng: stdout / stderr của app
                pass

            def _deny(self, code: int) -> None:
                self.send_response(code)
                self.send_header("Content-Length", "0")
                self.end_headers()

            def do_GET(self):        # không mở luồng SSE do server chủ động gửi
                self._deny(405)

            def do_DELETE(self):
                self._deny(405)

            def do_POST(self):
                if self.path != f"/mcp/{owner.secret}":
                    return self._deny(404)
                body = self.rfile.read(int(self.headers.get("Content-Length") or 0))
                try:
                    msg = json.loads(body or b"{}")
                except ValueError:
                    return self._deny(400)
                msgs = msg if isinstance(msg, list) else [msg]
                outs = [r for r in (rpc(tools, specs, m, instructions, on_tool) for m in msgs) if r is not None]
                if not outs:
                    return self._deny(202)
                data = json.dumps(outs if isinstance(msg, list) else outs[0], ensure_ascii=False).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

        self.httpd = ThreadingHTTPServer(("127.0.0.1", 0), H)
        self.httpd.daemon_threads = True
        self.url = f"http://127.0.0.1:{self.httpd.server_address[1]}/mcp/{self.secret}"
        self._t = threading.Thread(target=self.httpd.serve_forever, daemon=True)

    def __enter__(self):
        self._t.start()
        return self

    def __exit__(self, *exc):
        self.httpd.shutdown()
        self.httpd.server_close()


# ------------------------------------------------------------------ gọi claude -p

def claude_bin() -> str:
    b = os.environ.get("FINGRAPH_CLAUDE_BIN") or shutil.which("claude")
    if not b:
        raise RuntimeError("Khong thay lenh `claude` (Claude Code CLI). Cai: npm i -g @anthropic-ai/claude-code, roi `claude` de dang nhap.")
    return b


def command(binary: str, model: str, prompt_file: str, mcp_file: str, max_turns: int, effort: str,
            resume: Optional[str] = None) -> List[str]:
    """Tham số cố định (câu hỏi đi qua stdin: không có chữ của người dùng trên dòng lệnh)."""
    cmd = [binary, "-p", "--output-format", "stream-json", "--verbose", "--model", model,
           "--system-prompt-file", prompt_file, "--tools", "", "--mcp-config", mcp_file, "--strict-mcp-config",
           "--allowedTools", f"mcp__{SERVER}__*", "--setting-sources", "", "--disable-slash-commands",
           "--max-turns", str(max_turns), "--effort", effort]
    return cmd + (["--resume", resume] if resume else [])


def parse(lines, emit: Callable[[Dict[str, Any]], None]) -> Dict[str, Any]:
    """Thuần. Đọc stream-json của `claude -p`: phát chữ nháp / reset như loop.ask, trả sự kiện `result` cuối (kèm session_id)."""
    final: Dict[str, Any] = {}
    session = None
    for raw in lines:
        raw = raw.strip()
        if not raw:
            continue
        try:
            ev = json.loads(raw)
        except ValueError:
            continue
        session = ev.get("session_id") or session
        if ev.get("type") == "assistant":
            blocks = (ev.get("message") or {}).get("content") or []
            for b in blocks:
                if b.get("type") == "text" and b.get("text"):
                    emit({"type": "text", "text": b["text"]})
            if any(b.get("type") == "tool_use" for b in blocks):
                emit({"type": "reset"})        # chữ viết trước khi gọi tool không phải câu trả lời
        elif ev.get("type") == "result":
            final = ev
    return {**final, "session_id": final.get("session_id") or session}


def run_once(cmd: List[str], stdin_text: str, cwd: str, emit: Callable[[Dict[str, Any]], None],
             timeout: int = TIMEOUT_S, extra_env: Optional[Dict[str, str]] = None) -> Dict[str, Any]:
    env = {k: v for k, v in os.environ.items() if k not in ("ANTHROPIC_API_KEY", "CLAUDE_CODE_USE_BEDROCK")}
    env.setdefault("DISABLE_AUTOUPDATER", "1")
    env.update(extra_env or {})     # vd CLAUDE_CODE_OAUTH_TOKEN trên app: chỉ tiến trình claude thấy, không vào os.environ
    p = subprocess.Popen(cmd, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, cwd=cwd, env=env,
                         text=True, encoding="utf-8", errors="replace")
    timer = threading.Timer(timeout, p.kill)
    timer.start()
    err: List[str] = []
    t_err = threading.Thread(target=lambda: err.extend(p.stderr), daemon=True)
    t_err.start()
    try:
        p.stdin.write(stdin_text)
        p.stdin.close()
        out = parse(p.stdout, emit)
    except BaseException:
        p.kill()
        raise
    finally:
        timer.cancel()
        p.wait()
        t_err.join(2)
    if not out.get("type"):
        raise RuntimeError(f"claude -p thoat ma {p.returncode} khong co ket qua: {''.join(err)[-800:]}")
    return out


USAGE_KEYS = ("input_tokens", "output_tokens", "cache_read_input_tokens", "cache_creation_input_tokens")
STOP = {"success": "end_turn", "error_max_turns": "max_turns", "error_during_execution": "error"}


def ask(question: str, tools, model: str = MODEL, max_turns: int = 12, system: Optional[List[Dict[str, Any]]] = None,
        tool_specs: Optional[List[Dict[str, Any]]] = None, check_grounding: bool = True,
        on_event: Optional[Callable[[Dict[str, Any]], None]] = None, effort: str = "medium",
        env: Optional[Dict[str, str]] = None):
    """Cùng hợp đồng với loop.ask (trả loop.Answer)."""
    from . import loop as L
    from .tools import TOOL_SPECS

    log: List[Dict[str, Any]] = []
    prev_log = tools.log
    tools.log = lambda rec: (log.append(rec), prev_log(rec))
    system = system if system is not None else L.system_blocks(tools.cat)
    specs = tool_specs if tool_specs is not None else TOOL_SPECS
    emit = on_event or (lambda ev: None)
    usage = dict.fromkeys(USAGE_KEYS, 0)
    turns, cost, retried = 0, 0.0, False
    binary = claude_bin()

    def done(text, grounded, rep, stop):
        a = L.Answer(text, grounded, rep, log, turns, stop, retried, usage)
        a.cost_usd = round(cost, 4)      # giá quy đổi theo API do CLI báo; gói Pro / Max không tính theo token
        return a

    with tempfile.TemporaryDirectory(prefix="fg-cli-") as work, \
            McpHttp(tools, specs, on_tool=lambda n: emit({"type": "tool", "name": n})) as srv:
        prompt_file, mcp_file = os.path.join(work, "system.md"), os.path.join(work, "mcp.json")
        with open(prompt_file, "w", encoding="utf-8") as f:
            f.write("\n\n".join(b["text"] for b in system))
        with open(mcp_file, "w", encoding="utf-8") as f:
            json.dump({"mcpServers": {SERVER: {"type": "http", "url": srv.url}}}, f)
        session, msg = None, question
        for _ in range(2):
            out = run_once(command(binary, model, prompt_file, mcp_file, max_turns, effort, resume=session), msg, work, emit,
                           extra_env=env)
            session = out.get("session_id")
            turns += int(out.get("num_turns") or 0)
            cost += float(out.get("total_cost_usd") or 0)
            for k in USAGE_KEYS:
                usage[k] += int((out.get("usage") or {}).get(k) or 0)
            stop = STOP.get(out.get("subtype"), out.get("subtype") or "error")
            if stop == "max_turns":
                return done("Vuot so buoc toi da.", False, None, "max_turns")
            if out.get("is_error") or stop != "end_turn":
                return done(f"Claude CLI loi ({out.get('subtype')}): {str(out.get('result') or '')[:300]}", False, None, stop)
            text = str(out.get("result") or "")
            if not check_grounding:
                return done(text, False, None, "end_turn")
            rep = G.check(text, tools.seen_ids)
            if rep.ok:
                return done(text, True, rep, "end_turn")
            if retried:
                return done("Khong du can cu de tra loi (kiem tra trich dan khong dat).", False, rep, "ungrounded")
            retried = True
            emit({"type": "reset"})
            msg = (f"[Kiem tra tu dong] Cau tra loi bi chan: {rep.reason}. "
                   "Chi trich id co trong ket qua tool; thieu thi goi tool hoac noi khong du can cu.")
    return done("Khong du can cu de tra loi (kiem tra trich dan khong dat).", False, None, "ungrounded")
