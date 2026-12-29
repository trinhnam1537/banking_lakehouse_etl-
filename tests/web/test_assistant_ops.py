"""Trợ lý AI một cho mọi người: nhóm data-platform có thêm tool vận hành chỉ đọc, nhân viên thì không. Không chạm AWS."""

import json
import time

import pytest

pytest.importorskip("fastapi")
pytest.importorskip("authlib")

from agent import grounding as G                 # noqa: E402
from apps.web import assistant as AS             # noqa: E402
from apps.web import ops_tools as OT             # noqa: E402
from tests.web.test_web_api import H, _events, client, env  # noqa: E402,F401  (fixture env)

JOBS = {"jobs": [
    {"id": "src.corebank_trans", "layer": "src", "enabled": True, "kind": "jdbc", "schedule": "cron(0 1 * * ? *)", "schedule_on": True,
     "paused": False, "running": False, "description": "giao dich", "recent": ["SUCCEEDED", "FAILED"],
     "last": {"run_id": "r1", "status": "FAILED", "started_at": "2026-12-28T01:00:00Z", "error": "Timeout", "glue_job": "x"}},
    {"id": "slv.corebank_trans", "layer": "slv", "enabled": True, "kind": "iceberg", "schedule_on": False, "description": "silver",
     "last": {"run_id": "r2", "status": "SUCCEEDED"}},
]}


class B:
    workgroup = "wg"

    def run_sql(self, sql):
        return []


def ops(**over):
    calls = []
    base = {"overview": lambda: {"kpi": {"runs": 3}, "incidents": [], "now": "t"}, "jobs": lambda: JOBS,
            "job": lambda j: {"id": j, "config": {"cdc": {"mode": "cdc1"}}, "yaml": "x" * 5000, "runs": [{"run_id": f"r{i}", "status": "SUCCEEDED"} for i in range(30)]},
            "flow": lambda j: {"nodes": [{"id": "src"}]},
            "logs": lambda j, r, s: {"glue_run_id": "jr_1", "lines": [{"ts": f"t{i}", "text": "Traceback boom" if i == 5 else f"dong {i}"} for i in range(200)]},
            "runs": lambda d: {"runs": [{"status": "FAILED", "job": "src.a"}, {"status": "SUCCEEDED"}], "errors": [{"signature": "Timeout", "count": 1}]},
            "freshness": lambda: {"rows": [{"id": "slv.a", "state": "late", "links": {"x": "https://console"}}], "summary": {"late": 1}},
            "checkpoint": lambda j: calls.append(("ckpt", j)) or {"current": {"0": "12"}},
            "streaming": lambda: {"jobs": []}, "lineage": lambda n: {"nodes": [n]},
            "lake_sql": lambda sql: calls.append(("lake", sql)) or {"rows": [{"n": i} for i in range(300)]},
            "clickhouse_sql": lambda sql, who: calls.append(("ch", sql, who)) or {"state": "SUCCEEDED", "rows": [[1]]}}
    base.update(over)
    return base, calls


def test_loc_job_gon_va_co_cite_id():
    o, _ = ops()
    out = OT.run("list_jobs", {"layer": "src", "status": "failed", "text": None}, o, "nam")
    assert out["count"] == 1 and out["jobs"][0]["id"] == "src.corebank_trans" and out["jobs"][0]["last"]["error"] == "Timeout"
    assert out["cite_id"] == OT.cite_id("list_jobs", {"layer": "src", "status": "failed", "text": None}) and len(out["cite_id"]) == 32
    d = OT.run("job_detail", {"job_id": "src.corebank_trans"}, o, "nam")
    assert len(d["runs"]) == 10 and "yaml" not in d and d["flow"] == {"nodes": [{"id": "src"}]}


def test_log_lay_duoi_va_dong_loi_truoc_do():
    o, _ = ops()
    out = OT.run("run_logs", {"job_id": "src.a", "run_id": "r1", "stream": "error"}, o, "nam")
    assert out["total_lines"] == 200 and len(out["tail"]) == OT.LOG_LINES and out["tail"][-1].endswith("dong 199")
    assert out["error_lines_before_tail"] == ["t5 Traceback boom"]


def test_tham_so_sai_bi_tu_choi_truoc_khi_goi_loader():
    o, calls = ops()
    for name, a in (("job_detail", {"job_id": "src.a; drop"}), ("checkpoint", {"job_id": "slv.a"}), ("lineage", {"node": "x"}),
                    ("run_logs", {"job_id": "src.a", "run_id": "../x", "stream": "error"})):
        with pytest.raises(OT.Refused):
            OT.run(name, a, o, "nam")
    assert calls == []


def test_gon_ket_qua_bo_link_cat_danh_sach():
    o, _ = ops()
    f = OT.run("freshness", {}, o, "nam")
    assert "links" not in json.dumps(f) and f["summary"] == {"late": 1}
    sql = OT.run("lake_sql", {"sql": "SELECT 1"}, o, "nam")
    assert len(sql["rows"]) == OT.SQL_ROWS + 1 and sql["rows"][-1].startswith("... con 100")


def test_platform_tools_chan_bang_goi_y_ghi_nguon_va_tra_loi_loi():
    o, calls = ops(checkpoint=lambda j: (_ for _ in ()).throw(LookupError("Không có job này.")))
    t = AS.PlatformTools(B(), {"classes": []}, ops=o)
    assert t.call("lake_sql", {"sql": "SELECT * FROM track_a_gold.reco_topk"})["_is_error"] and calls == []
    out = t.call("clickhouse_sql", {"sql": "SELECT 1"})
    assert not out.get("_is_error") and out["cite_id"] in t.seen_ids and t.sources[out["cite_id"]]["tool"] == "Truy vấn ClickHouse"
    err = t.call("checkpoint", {"job_id": "src.a"})
    assert err["_is_error"] and "Không có job" in err["error"]
    assert G.check(f"Lag 6 [ops:{out['cite_id']}]", t.seen_ids).ok
    assert not G.check(f"Lag 6 [ops:{'f' * 32}]", t.seen_ids).ok


def _ask_spy(env, seen):
    from agent import loop as L

    def ask(q, tools, client, model, provider, on_event, system=None, tool_specs=None):
        seen.update(tools=type(tools).__name__, specs=[s["name"] for s in tool_specs or []], system=system)
        return L.Answer("Không đủ căn cứ.", True, turns=1)
    env.mp.setattr(L, "make_client", lambda p: (None, "m"))
    env.mp.setattr(L, "ask", ask)


def test_data_platform_co_tool_van_hanh_nhan_vien_thi_khong(env):
    seen = {}
    _ask_spy(env, seen)
    c = client(env, claims={**env.user, "cognito:groups": ["data-platform"], "auth_time": time.time()})
    ev = _events(c.post("/api/assistant", headers=H, json={"question": "Job nào lỗi?"}))
    assert ev[-1]["type"] == "done" and seen["tools"] == "PlatformTools"
    assert {"list_jobs", "checkpoint", "clickhouse_sql", "recommend"} <= set(seen["specs"]) and OT.RULES in seen["system"][-1]["text"]
    seen.clear()
    c = client(env)
    _events(c.post("/api/assistant", headers=H, json={"question": "Khách 3?"}))
    assert seen["tools"] == "StaffTools" and seen["specs"] == [] and seen["system"] is None


def _strict_budget(specs):
    """(số tool strict, số tham số union) như API đếm cho Claude <= 5.5: tối đa 20 và 16 mỗi request."""
    def unions(sch):
        n = 0
        for v in (sch.get("properties") or {}).values():
            n += isinstance(v.get("type"), list) or "anyOf" in v
            if v.get("type") == "object":
                n += unions(v)
        return n
    strict = [s for s in specs if s.get("strict")]
    return len(strict), sum(unions(s["input_schema"]) for s in strict)


def test_moi_tro_ly_trong_gioi_han_tool_strict_cua_model():
    from agent.tools import TOOL_SPECS
    from apps.web import help as HP
    for specs in (TOOL_SPECS, TOOL_SPECS + OT.SPECS, HP.SPECS):
        n, u = _strict_budget(specs)
        assert n <= 20 and u <= 16, (n, u)


def test_enum_khong_di_cung_type_dang_mang():
    """Sự cố 12-29: Haiku 4.5 trên Bedrock trả 400 cho {"type": ["string", "null"], "enum": [...]}; viết bằng anyOf."""
    from agent.tools import TOOL_SPECS
    from apps.web import help as HP

    def bad(sch, path):
        if isinstance(sch, dict):
            if "enum" in sch and isinstance(sch.get("type"), list):
                yield path
            for k, v in sch.items():
                yield from bad(v, f"{path}.{k}")
        elif isinstance(sch, list):
            for i, v in enumerate(sch):
                yield from bad(v, f"{path}[{i}]")
    found = [p for s in TOOL_SPECS + OT.SPECS + HP.SPECS for p in bad(s["input_schema"], s["name"])]
    assert not found, found
