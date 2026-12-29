"""Trợ lý sử dụng hệ thống: kho tài liệu chia theo nhóm người dùng, trang khớp menu, SQL chỉ được kiểm (không chạy). Không chạm AWS."""

import re
import time
from pathlib import Path

import pytest

pytest.importorskip("fastapi")
pytest.importorskip("authlib")

from agent import grounding as G                 # noqa: E402
from apps.web import help as HP                  # noqa: E402
from tests.web.test_web_api import H, _events, client, env  # noqa: E402,F401  (fixture env)

ROOT = Path(__file__).resolve().parents[2]
DOC = """# Hướng dẫn app

Mở đầu.

## 1. Trang Dữ liệu

Bấm **Tải CSV** dưới kết quả để tải kết quả truy vấn.

```bash
# không phải tiêu đề
```

### 1.1 Câu đã lưu

Lưu câu SQL để dùng lại.

## 2. Checkpoint

Lùi checkpoint ở tab Checkpoint.
"""


@pytest.fixture()
def docs(tmp_path):
    for rel, text in (("etl/HUONG-DAN.md", DOC), ("ha-tang/RUNBOOK.md", "# Runbook\n\n## Khởi động\n\nChạy streaming.sh start để bật luồng.\n"),
                      ("bao-cao/x.md", "# Bao cao\n\nTải CSV bí mật\n"), ("etl/KE-HOACH-A.md", "# Ke hoach\n\nTải CSV cũ\n")):
        f = tmp_path / rel
        f.parent.mkdir(parents=True, exist_ok=True)
        f.write_text(text, encoding="utf-8")
    return tmp_path


def test_cat_theo_tieu_de_va_bo_tieu_de_trong_code(docs):
    ch = HP.chunks("etl/HUONG-DAN.md", DOC, "all")
    assert [c["heading"] for c in ch] == ["Hướng dẫn app", "1. Trang Dữ liệu", "1. Trang Dữ liệu › 1.1 Câu đã lưu", "2. Checkpoint"]
    assert all(c["title"] == "Hướng dẫn app" and re.fullmatch(r"[0-9a-f]{32}", c["id"]) for c in ch)


def test_kho_tai_lieu_bo_bao_cao_ke_hoach_va_chia_nhom(docs):
    corpus = HP.load_corpus(docs, root=docs)
    paths = {c["path"] for c in corpus}
    assert paths == {"etl/HUONG-DAN.md", "ha-tang/RUNBOOK.md"}
    idx = HP.Index(corpus)
    assert idx.search("tai csv ket qua", "staff")[0][1]["heading"] == "1. Trang Dữ liệu"   # không dấu vẫn khớp
    assert not idx.search("streaming.sh start", "staff") and idx.search("streaming.sh start", "platform")


def test_trang_cua_tro_ly_khop_menu_app():
    src = (ROOT / "apps/web/ui/src/app.tsx").read_text(encoding="utf-8")
    nav = set(re.findall(r'\["(/[a-z-]*)", "[^"]+"\]', src))
    assert {p for p, *_ in HP.PAGES} == nav
    staff = {p["path"] for p in HP.pages("staff")}
    assert "/jobs" not in staff and "/jobs" in {p["path"] for p in HP.pages("platform")}


CAT = [{"database": "silver_cards", "layer_label": "Silver", "description": "", "tables": [
    {"name": "card_authorization", "format": "iceberg", "updated": "2026-12-03", "columns": [{"name": "trans_num", "type": "string"},
                                                                                          {"name": "amount", "type": "double"}]}]}]


def tools(docs, mode="staff", explained=None):
    seen = explained if explained is not None else []

    def explain(engine, sql):
        seen.append((engine, sql))
        return {"ok": "loi" not in sql, "engine": engine, **({"error": "COLUMN_NOT_FOUND"} if "loi" in sql else {})}
    return HP.HelpTools(None, mode, catalog=lambda: CAT, explain=explain, idx=HP.Index(HP.load_corpus(docs, root=docs)),
                        cat={"classes": [], "properties": []}, persona="help")


def test_tool_chi_doc_metadata_va_ghi_nguon(docs):
    seen = []
    t = tools(docs, explained=seen)
    r = t.call("search_docs", {"query": "lùi checkpoint"})
    top = r["rows"][0]
    assert top["section"] == "2. Checkpoint" and t.sources[top["id"]]["source"] == "etl/HUONG-DAN.md"
    assert t.call("read_doc", {"id": top["id"]})["prev_id"]
    platform_doc = HP.Index(HP.load_corpus(docs, root=docs)).search("streaming.sh", "platform")[0][1]["id"]
    assert t.call("read_doc", {"id": platform_doc})["_is_error"]                 # nhân viên không đọc runbook hạ tầng
    f = t.call("find_tables", {"text": "the trans_num"})
    assert f["rows"][0]["table"] == "card_authorization" and f["rows"][0]["columns_matched"] == ["trans_num"]
    s = t.call("table_schema", {"database": "silver_cards", "table": "card_authorization"})
    assert s["detail_page"] == "/du-lieu/bang/silver_cards/card_authorization" and s["id"] == f["rows"][0]["id"]
    assert t.call("table_schema", {"database": "x", "table": "y"})["_is_error"]
    assert t.call("check_sql", {"sql": "SELECT 1", "engine": "clickhouse"})["_is_error"] and seen == []   # ClickHouse: chỉ data-platform
    ok = t.call("check_sql", {"sql": "SELECT amount FROM silver_cards.card_authorization", "engine": "athena"})
    assert ok["ok"] and seen == [("athena", "SELECT amount FROM silver_cards.card_authorization")]
    assert G.check(f"Xem tab Checkpoint [ref:{top['id']}], bảng có 2 cột [ref:{s['id']}]", t.seen_ids).ok
    assert not G.check(f"Có 2 cột [ref:{'e' * 32}]", t.seen_ids).ok


def test_api_help_dung_bo_tool_rieng_cho_ca_nhan_vien_va_data_platform(env, docs):
    from agent import loop as L

    seen = {}

    def ask(q, tools, client, model, provider, on_event, system=None, tool_specs=None):
        seen.update(tools=type(tools).__name__, mode=tools.mode, specs=[s["name"] for s in tool_specs or []], system=system)
        return L.Answer("Không có trong tài liệu.", True, turns=1)
    env.mp.setattr(L, "make_client", lambda p: (None, "m"))
    env.mp.setattr(L, "ask", ask)
    env.mp.setattr(HP, "_INDEX", {"i": HP.Index(HP.load_corpus(docs, root=docs))})
    ev = _events(client(env).post("/api/help", headers=H, json={"question": "Tải CSV ở đâu?"}))
    assert ev[-1]["type"] == "done" and seen["tools"] == "HelpTools" and seen["mode"] == "staff"
    assert set(seen["specs"]) == set(HP.NAMES) and "query" not in seen["specs"] and seen["system"][0]["text"] == HP.RULES
    c = client(env, claims={**env.user, "cognito:groups": ["data-platform"], "auth_time": time.time()})
    _events(c.post("/api/help", headers=H, json={"question": "Lùi checkpoint thế nào?"}))
    assert seen["mode"] == "platform"


def test_model_re_theo_tro_ly_va_haiku_khong_gui_thinking(env, docs):
    from agent import loop as L
    from apps.web import assistant as AS

    assert L.model_params("global.anthropic.claude-haiku-4-5-20251001-v1:0") == {}
    assert L.model_params("global.anthropic.claude-sonnet-4-6")["thinking"] == {"type": "adaptive"}
    seen = []

    def ask(q, tools, client, model, provider, on_event, system=None, tool_specs=None):
        seen.append(model)
        return L.Answer("Không có trong tài liệu.", True, turns=1)
    env.mp.delenv("FINGRAPH_PROVIDER", raising=False)
    env.mp.setattr(L, "make_client", lambda p: (None, "global.anthropic.claude-opus-4-6-v1"))
    env.mp.setattr(L, "ask", ask)
    env.mp.setattr(HP, "_INDEX", {"i": HP.Index(HP.load_corpus(docs, root=docs))})
    c = client(env)
    _events(c.post("/api/help", headers=H, json={"question": "Tải CSV ở đâu?"}))
    _events(c.post("/api/assistant", headers=H, json={"question": "Khách 3?"}))
    assert seen == [AS.HELP_MODEL, AS.DATA_MODEL] and "haiku" in AS.HELP_MODEL and "opus-4-6" in AS.DATA_MODEL
