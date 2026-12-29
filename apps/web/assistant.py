"""Trợ lý AI của app: chạy agent/loop.py, phát tiến trình bằng SSE, ẩn khách nhóm đối chứng và dịch trích dẫn thành nguồn đọc được.

Một trợ lý cho mọi người trong ngân hàng, bộ tool theo chế độ đăng nhập: nhân viên dùng tool nghiệp vụ (đồ thị, gold, gợi ý) dưới
persona analyst; nhóm data-platform có thêm tool vận hành chỉ đọc (apps/web/ops_tools.py) dưới quyền đọc của app và persona
data engineer chỉ đọc. Khách hàng không vào trang này."""

from __future__ import annotations

import asyncio
import json
import os
import re
import threading
import time
from typing import Any, AsyncIterator, Callable, Dict, List, Optional

from agent.grounding import CITE
from agent.tools import TOOL_SPECS, AthenaBackend, ToolError, Tools
from apps.web import help as HP
from apps.web import ops_tools as OT
from apps.portal import auth as A
from recsys.v2.online import in_holdout

# Model của app (chỉ khi gọi qua bedrock-runtime; agent/eval vẫn dùng Opus 4.6 mặc định của agent/loop.py để số liệu lặp lại được).
# Kiểm 12-29 trên tài khoản: Sonnet 4.6, Haiku 4.5, Opus 4.6 gọi được; Sonnet 5.5, Haiku 5.5 bị 403 (chưa được cấp).
DATA_MODEL = os.environ.get("FINGRAPH_AI_MODEL", "global.anthropic.claude-sonnet-4-6")
HELP_MODEL = os.environ.get("FINGRAPH_HELP_MODEL", "global.anthropic.claude-haiku-4-5-20251001-v1:0")
HEARTBEAT_S = 10                       # CloudFront cắt kết nối sau 60 giây im lặng
MODEL_SILENCE_S = 60
MAX_PARALLEL = 4
TOOL_VI = {"describe": "Tra định nghĩa trong ontology", "find_entity": "Tìm trên đồ thị", "customer_360": "Đọc hồ sơ khách trên đồ thị",
           "neighborhood": "Xem các quan hệ liền kề", "count_holders": "Đếm khách giữ sản phẩm", "query": "Truy vấn bảng dữ liệu",
           "explain_link": "Tìm đường liên hệ", "aml_subgraph": "Đọc vùng điều tra AML", "sanctions_review": "Đọc hàng đợi cấm vận",
           "recommend": "Đọc gợi ý và lý do", "why_not": "Kiểm điều kiện chào", "product_catalog": "Đọc danh mục sản phẩm",
           "metric": "Tính chỉ số", **OT.TOOL_VI, **HP.TOOL_VI}
HOLDOUT_NOTE = ("Khach thuoc nhom doi chung (10% khach, de do hieu qua that cua goi y): KHONG duoc chao san pham nao. Noi ro dieu "
                "nay va khong neu san pham hay xac suat. Khach tu hoi thi phuc vu binh thuong.")
_RECO_SQL = re.compile(r"reco_(topk|reason|score)|recommendation|hasreason", re.IGNORECASE)
_RECO_CLASS = ("fin:Recommendation", "fin:Reason")


class StaffTools(Tools):
    """Tool của agent cho nhân viên: khách nhóm đối chứng không lộ lời chào qua bất kỳ đường nào (tool gợi ý, hồ sơ, đồ thị, SQL)."""

    def __init__(self, *a, **kw):
        super().__init__(*a, **kw)
        self.sources: Dict[str, Dict[str, str]] = {}

    def _dispatch(self, name: str, a: Dict[str, Any]) -> Dict[str, Any]:
        if name == "query" and _RECO_SQL.search(str(a.get("sql") or "")):
            raise ToolError("bang goi y chi doc qua tool recommend / why_not")
        out = super()._dispatch(name, a)
        if name in ("recommend", "why_not") and in_holdout(out["client_id"]):
            out = {"client_id": out["client_id"], "holdout": True, "rows": [], "note": HOLDOUT_NOTE}
        elif name == "customer_360":
            nk = str((out.get("entity") or {}).get("natural_key") or "")
            if nk.startswith("client_id=") and in_holdout(nk.split("=", 1)[1]):
                out.pop("recommendations", None)
                out["note"] = HOLDOUT_NOTE
        elif name in ("neighborhood", "find_entity"):
            out["rows"] = [r for r in out["rows"] if r.get("class_iri") not in _RECO_CLASS]
        self._remember(name, out)
        return out

    def _remember(self, tool: str, out: Dict[str, Any]) -> None:
        """id trích dẫn -> một dòng mô tả, để người đọc bấm vào biết câu trả lời dựa trên gì."""
        tables = ", ".join(out.get("source_tables") or []) or str(out.get("source") or "")

        def walk(o: Any) -> None:
            if isinstance(o, list):
                for x in o:
                    walk(x)
            if not isinstance(o, dict):
                return
            for key, text in (
                    ("triple_id", " · ".join(str(x) for x in (o.get("item_label") or o.get("label") or o.get("predicate_iri"), o.get("detail"),
                                                             f"từ {str(o['valid_from'])[:10]}" if o.get("valid_from") else None) if x)),
                    ("evidence_triple_id", f"Đang giữ từ {str(o.get('held_since') or '')[:10]}"),
                    ("item_uid", o.get("item_label")), ("other_uid", o.get("label")), ("uid", o.get("label")),
                    ("uid_a", o.get("label_a")), ("uid_b", o.get("label_b")),
                    ("rec_uid", o.get("product_label") and f"Gợi ý: {o['product_label']}"), ("reason_uid", o.get("text_vi"))):
                if o.get(key) and text:
                    src = str(o.get("source_dataset") or o.get("source_system") or tables or "track_a_onto")
                    self.sources.setdefault(str(o[key]), {"text": str(text), "tool": TOOL_VI.get(tool, tool), "source": src})
            for v in o.values():
                if isinstance(v, (dict, list)):
                    walk(v)
        walk(out)
        if out.get("cite_id"):
            self.sources[out["cite_id"]] = {"text": str(out.get("definition") or out.get("metric") or "Danh mục sản phẩm chào"),
                                            "tool": TOOL_VI.get(tool, tool), "source": tables}


class PlatformTools(StaffTools):
    """Tool của nhân viên + tool vận hành chỉ đọc cho nhóm data-platform. ops: loader của app (main.py), cùng cache với trang Workspace."""

    def __init__(self, *a, ops: Dict[str, Callable[..., Any]], user: Optional[A.User] = None, **kw):
        super().__init__(*a, **kw)
        self.ops, self.user = ops, user

    def _dispatch(self, name: str, a: Dict[str, Any]) -> Dict[str, Any]:
        if name not in OT.NAMES:
            return super()._dispatch(name, a)
        if name == "lake_sql" and _RECO_SQL.search(str(a.get("sql") or "")):
            raise ToolError("bang goi y chi doc qua tool recommend / why_not")
        if name in ("lake_sql", "clickhouse_sql") and self.user is not None:      # câu SQL của agent cũng vào nhật ký như câu người gõ
            A.audit(self.user, "assistant_sql", engine=name, sql=str(a.get("sql") or "")[:500], app="web")
        try:
            out = OT.run(name, a, self.ops, self.user.name if self.user is not None else "")
        except (OT.Refused, LookupError, ValueError) as e:
            raise ToolError(str(e)[:400])
        except Exception as e:  # noqa: BLE001  (HTTPException, AWS, máy Kafka tắt...: trả cho model để nó nói rõ)
            raise ToolError(f"{type(e).__name__}: {str(getattr(e, 'detail', None) or e)[:400]}")
        self.sources[out["cite_id"]] = {"text": OT.label(name, a), "tool": TOOL_VI.get(name, name), "source": OT.SOURCE.get(name, "")}
        return out


class Cancelled(Exception):
    pass


def answer(question: str, tools: Tools, emit: Callable[[Dict[str, Any]], None]) -> Dict[str, Any]:
    from agent import loop as L

    provider = os.environ.get("FINGRAPH_PROVIDER", "bedrock-runtime")
    client, model = L.make_client(provider)
    if provider == "bedrock-runtime":
        model = HELP_MODEL if isinstance(tools, HP.HelpTools) else DATA_MODEL
    if hasattr(client, "with_options"):             # im lặng quá lâu thì gọi lại, không để người dùng chờ vài phút
        client = client.with_options(timeout=MODEL_SILENCE_S, max_retries=3)

    def on_event(ev: Dict[str, Any]) -> None:
        emit({**ev, "label": TOOL_VI.get(ev["name"], ev["name"])} if ev["type"] == "tool" else ev)
    if isinstance(tools, HP.HelpTools):              # trợ lý sử dụng: bộ tool và quy tắc riêng, không có tool đọc dữ liệu
        system, specs = [{"type": "text", "text": HP.RULES}], HP.SPECS
    elif isinstance(tools, PlatformTools):
        system, specs = L.system_blocks(tools.cat) + [{"type": "text", "text": OT.RULES}], TOOL_SPECS + OT.SPECS
    else:
        system, specs = None, None
    ans = L.ask(question, tools, client, model, provider=provider, on_event=on_event, system=system, tool_specs=specs)
    ids: List[str] = list(dict.fromkeys(m.group(2) for m in CITE.finditer(ans.text)))
    return {"type": "done", "text": ans.text, "grounded": ans.grounded, "turns": ans.turns, "model": model, "usage": ans.usage,
            "tools": [[r.get("tool"), r.get("ms")] for r in ans.tool_log],
            "sources": [{"id": i, **tools.sources.get(i, {"text": "Bản ghi trong kho dữ liệu", "tool": "", "source": ""})} for i in ids]}


class Assistant:
    def __init__(self, svc):
        self.svc = svc
        self.quota = A.make_quota(int(os.environ.get("FINGRAPH_AI_DAILY_LIMIT", "30")))
        self.slots = threading.BoundedSemaphore(MAX_PARALLEL)
        self.ops: Dict[str, Callable[..., Any]] = {}     # main.py gắn loader vận hành; rỗng = chỉ tool nghiệp vụ
        self.help: Dict[str, Callable[..., Any]] = {}    # main.py gắn catalog(user), explain(user, engine, sql) cho trợ lý sử dụng

    def tools(self, user: A.User) -> StaffTools:
        backend = AthenaBackend(self.svc.p.workgroup, session=self.svc.session())
        if user.mode == "platform" and self.ops:
            return PlatformTools(backend, asker=user.id, ops=self.ops, user=user)
        return StaffTools(backend, asker=user.id)

    def help_tools(self, user: A.User) -> HP.HelpTools:
        h = self.help
        return HP.HelpTools(None, "platform" if user.mode == "platform" else "staff",
                            catalog=lambda: h["catalog"](user) if "catalog" in h else [],
                            explain=lambda engine, sql: h["explain"](user, engine, sql) if "explain" in h else {"ok": False, "error": "chua bat"},
                            asker=user.id, persona="help")

    async def stream(self, user: A.User, question: str, kind: str = "data") -> AsyncIterator[str]:
        """SSE. Người dùng đóng trang thì lần phát kế tiếp dừng agent, không trả tiền cho câu không ai đọc."""
        loop, q, gone = asyncio.get_running_loop(), asyncio.Queue(), threading.Event()

        def emit(ev: Dict[str, Any]) -> None:
            if gone.is_set():
                raise Cancelled
            loop.call_soon_threadsafe(q.put_nowait, ev)

        def work() -> None:
            t0 = time.monotonic()
            try:
                out = answer(question, self.help_tools(user) if kind == "help" else self.tools(user), emit)
                A.audit(user, "assistant_help" if kind == "help" else "assistant", grounded=out["grounded"], turns=out["turns"], model=out.pop("model"), usage=out.pop("usage"),
                        tools=out.pop("tools"), seconds=round(time.monotonic() - t0, 1), app="web")
                emit(out)
            except Cancelled:
                print("[assistant] nguoi dung dong trang", flush=True)
            except Exception as e:  # noqa: BLE001  (chi tiết ở log máy chủ)
                print(f"[assistant] {type(e).__name__}: {e}", flush=True)
                if not gone.is_set():
                    loop.call_soon_threadsafe(q.put_nowait, {
                        "type": "error", "text": f"Trợ lý đang không trả lời được, hãy thử lại sau ít phút. (Mã lỗi: {type(e).__name__})"})
            finally:
                self.slots.release()
        try:
            threading.Thread(target=work, daemon=True).start()
            while True:
                try:
                    ev = await asyncio.wait_for(q.get(), HEARTBEAT_S)
                except asyncio.TimeoutError:
                    yield ": cho\n\n"
                    continue
                yield f"data: {json.dumps(ev, ensure_ascii=False)}\n\n"
                if ev["type"] in ("done", "error"):
                    return
        finally:
            gone.set()
