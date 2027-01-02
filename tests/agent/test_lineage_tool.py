"""Tool lineage của trợ lý (kế hoạch 01-2027 L7): dựng từ YAML trong repo, nối lớp ontology -> bảng silver, id trích dẫn được."""
import re

import pytest

pytest.importorskip("yaml")

from agent import grounding as G          # noqa: E402
from agent import lineage_tool as LT      # noqa: E402
from agent.tools import TOOL_SPECS, Tools  # noqa: E402

HEX = re.compile(r"^[0-9a-f]{32}$")


class NoSql:
    workgroup = "wg"

    def run_sql(self, sql):
        raise AssertionError("lineage khong duoc chay SQL")


def test_yaml_repo_thanh_item_job_config():
    c = LT.repo_configs()
    assert c["src"] and c["slv"]
    s = next(i for i in c["slv"] if i["job_name"] == "corebank_trans")
    assert s["target_table"] == "silver_corebank.trans" and s["config_path"].startswith("silver_etl/entries/")


def test_bang_silver_co_nguon_va_noi_dung():
    t = LT.lineage("silver_corebank.trans")["tables"][0]
    steps = {h["step"] for h in t["upstream"]}
    assert {"Nguồn → landing (raw)", "Landing → silver"} <= steps
    slv = next(h for h in t["upstream"] if h["step"] == "Landing → silver" and h["to"] == "silver_corebank.trans")
    assert slv["glue_job"] == "fingraph-dev-slv-spark" and slv["yaml"].endswith("corebank_trans.yml")
    assert all(HEX.match(h["ref_id"]) for h in t["upstream"] + t["downstream"])


def test_lop_ontology_quy_ra_bang_silver():
    out = LT.lineage("fin:Loan")
    tabs = {t["table"] for t in out["tables"]}
    assert "silver_berka.loan" in tabs
    loan = next(t for t in out["tables"] if t["table"] == "silver_berka.loan")
    assert any(o["iri"] == "fin:Loan" for o in loan["ontology"])
    assert any(h.get("args") == "--TRANSFORM onto.build_graph" for h in loan["downstream"])


def test_ten_ngan_va_khong_co():
    assert "silver_berka.loan" in {t["table"] for t in LT.lineage("loan")["tables"]}
    out = LT.lineage("bang_khong_ton_tai")
    assert out["tables"] == [] and out["note"]


def test_qua_tools_call_id_vao_seen_ids_va_grounding():
    tools = Tools(NoSql(), cat={})
    out = tools.call("lineage", {"term": "silver_corebank.trans", "direction": "upstream"})
    rid = out["tables"][0]["upstream"][0]["ref_id"]
    assert rid in tools.seen_ids
    assert G.check(f"Bang nay do job corebank_trans ghi [ref:{rid}]", tools.seen_ids).ok
    assert not G.check("Bang do job X ghi [ref:" + "0" * 32 + "]", tools.seen_ids).ok


def test_spec_dang_ky():
    spec = next(s for s in TOOL_SPECS if s["name"] == "lineage")
    assert spec["input_schema"]["required"] == ["term", "direction"]
