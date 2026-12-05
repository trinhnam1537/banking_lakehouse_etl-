"""Tầng chỉ số của agent (agent/metrics.py): whitelist tham số, SQL đọc bản hiện hành, trích dẫn qua grounding."""

import pytest

from agent import catalog as C
from agent import grounding as G
from agent import metrics as MT
from agent.tools import TOOL_SPECS, Tools


@pytest.fixture(scope="module")
def cat():
    return C.load()


class FakeBackend:
    def __init__(self, rows=None):
        self.rows = rows if rows is not None else [{"job": "student", "subscription_rate": "0.30006"}]
        self.sql = []

    def run_sql(self, sql):
        self.sql.append(sql)
        return self.rows


def test_moi_chi_so_sinh_sql_hop_le_va_chi_doc():
    for name, m in MT.METRICS.items():
        sql = MT.build_sql(name, list(m.dims)[:1], None)
        assert sql.startswith("SELECT ") and sql.endswith("LIMIT 200")
        for t in m.source_tables:
            assert t in sql
        if any(t.startswith("silver_") for t in m.source_tables):
            assert "ds_record_status" in sql and "row_number()" in sql      # bản hiện hành


@pytest.mark.parametrize("by,filters", [
    (["job; DROP TABLE x"], None),
    (["job", "marital", "education"], None),
    (["khong_co"], None),
    (["job"], {"job": "admin.' OR '1'='1"}),
    (["job"], {"khong_co": "x"}),
])
def test_tham_so_ngoai_whitelist_bi_chan(by, filters):
    with pytest.raises(MT.MetricError):
        MT.build_sql("bank_marketing_subscription", by, filters)


def test_bo_loc_dang_co_va_gia_tri():
    sql = MT.build_sql("bank_marketing_subscription", ["job"], {"exclude_unknown_job": "true", "dataset": "full"})
    assert "job <> 'unknown'" in sql and "dataset = 'full'" in sql and "GROUP BY 1" in sql


def test_bang_da_tong_hop_khong_gop_va_co_bo_loc_mac_dinh():
    sql = MT.build_sql("card_fraud_rules", None, None)
    assert "GROUP BY" not in sql and "max(" not in sql and "severity = 'any'" in sql
    assert "severity = 'high'" in MT.build_sql("card_fraud_rules", None, {"severity": "high"})


def test_cite_id_on_dinh_va_doi_theo_tham_so():
    a = MT.cite_id("berka_loans", ["region"], None)
    assert a == MT.cite_id("berka_loans", ["region"], {}) and len(a) == 32
    assert a != MT.cite_id("berka_loans", ["district"], None)


def test_tool_metric_ghi_cite_id_cho_grounding(cat):
    be = FakeBackend()
    tools = Tools(be, cat=cat)
    out = tools.call("metric", {"metric": "bank_marketing_subscription", "by": ["job"],
                                "filters": [{"name": "exclude_unknown_job", "value": "true"}]})
    assert "_is_error" not in out and out["source_tables"]
    cid = out["cite_id"]
    assert G.check(f"Sinh viên đăng ký 30,0% [metric:{cid}] (silver_bank_marketing).", tools.seen_ids).ok
    assert not G.check(f"Sinh viên 30,0% [metric:{'0' * 32}]", tools.seen_ids).ok


def test_tool_metric_tham_so_sai_tra_is_error(cat):
    out = Tools(FakeBackend(), cat=cat).call("metric", {"metric": "berka_loans", "by": ["khong_co"], "filters": None})
    assert out.get("_is_error") and "khong hop le" in out["error"]


def test_spec_tool_metric_strict():
    spec = next(t for t in TOOL_SPECS if t["name"] == "metric")
    assert spec["strict"] and set(spec["input_schema"]["required"]) == {"metric", "by", "filters"}
    assert spec["input_schema"]["properties"]["metric"]["enum"] == sorted(MT.METRICS)


def test_nhat_ky_tool_ghi_nguoi_hoi_persona_va_id(cat, tmp_path, monkeypatch):
    """Checklist O11: mọi lời gọi tool ghi log (người hỏi, persona, tool, id trả về), ghi được ra file kiểm toán."""
    audit = tmp_path / "audit.jsonl"
    monkeypatch.setenv("FINGRAPH_AGENT_AUDIT", str(audit))
    be = FakeBackend(rows=[{"uid": "a" * 32, "label": "Khach 2"}])
    be.workgroup = "fingraph-dev-analyst"
    recs = []
    tools = Tools(be, cat=cat, log=recs.append, asker="rm01")
    tools.call("find_entity", {"text": "Khach 2", "class_iri": None, "limit": 5})
    tools.call("find_entity", {"text": "", "class_iri": None, "limit": 5})          # loi tham so cung ghi
    assert [r["ok"] for r in recs] == [True, False]
    r = recs[0]
    assert r["asker"] == "rm01" and r["persona"] == "fingraph-dev-analyst" and r["ids"] == ["a" * 32]
    assert len(audit.read_text(encoding="utf-8").splitlines()) == 2


class RecoBackend:
    """Trả lời theo bảng được hỏi: reco_topk, reco_reason, cạnh hasHolding trên đồ thị."""
    REC, RSN, RSN_B = "a" * 32, "b" * 32, "c" * 32
    CUST, HELD, TRIPLE = "d" * 32, "e" * 32, "f" * 32

    def __init__(self):
        self.sql = []

    def run_sql(self, sql):
        self.sql.append(sql)
        if "reco_topk" in sql:
            return [{"rank": "1", "product": "card_classic", "product_label": "Thẻ classic", "p_calibrated": "0.004",
                     "headline_vi": "Thẻ classic: đang dùng thanh toán định kỳ", "model_version": "v2-x",
                     "scored_month": "2023-01-01", "rec_uid": self.REC, "customer_uid": self.CUST,
                     "product_uid": "1" * 32}]
        if "reco_reason" in sql:
            rows = [{"rec_uid": self.REC, "reason_uid": self.RSN, "product": "card_classic", "status": "shown",
                     "reason_type": "holding", "text_vi": "Đang dùng thanh toán định kỳ", "evidence_uid": self.HELD,
                     "evidence_kind": "held_product"},
                    {"rec_uid": None, "reason_uid": self.RSN_B, "product": "card_gold", "status": "blocked",
                     "reason_type": "rule_block", "text_vi": "Chưa đủ điều kiện thẻ vàng: cần số dư bình quân 3 tháng "
                     ">= 50.000 CZK (hiện 41.051 CZK)", "evidence_uid": "fin:rule_gold_min_balance",
                     "evidence_kind": "rule"}]
            return [r for r in rows if "product = 'card_gold'" not in sql or r["product"] == "card_gold"]
        if "fin:hasHolding" in sql:
            return [{"triple_id": self.TRIPLE, "valid_from": "2017-08-05", "product_uid": self.HELD}]
        return []


def test_tool_recommend_doc_ly_do_co_cau_truc_va_bang_chung_do_thi(cat):
    """recommend: gợi ý + lý do từ bảng chung, trích uid (= node trên KG), lý do 'đang giữ' kèm triple_id cạnh hasHolding."""
    be = RecoBackend()
    tools = Tools(be, cat=cat)
    out = tools.call("recommend", {"customer": "2"})
    assert any("client_id = '2'" in q and "reco_topk" in q and "domain = 'corebank'" in q for q in be.sql)
    rec = out["rows"][0]
    assert rec["rec_uid"] == be.REC and rec["reasons"][0]["reason_uid"] == be.RSN
    assert rec["reasons"][0]["evidence_triple_id"] == be.TRIPLE and rec["reasons"][0]["held_since"] == "2017-08-05"
    assert {be.REC, be.RSN, be.TRIPLE} <= tools.seen_ids
    ans = (f"Nên chào Thẻ classic (0,4%) [uid:{be.REC}] vì khách đang dùng thanh toán định kỳ từ 08/2017 "
           f"[uid:{be.RSN}] [triple:{be.TRIPLE}]")
    assert G.check(ans, tools.seen_ids).ok
    assert not G.check("Nên chào Thẻ vàng (5%) [uid:" + "9" * 32 + "]", tools.seen_ids).ok   # id bịa bị chặn
    assert tools.call("recommend", {"customer": "2' OR '1'='1"}).get("_is_error")
    assert tools.call("recommend", {"customer": ""}).get("_is_error")


def test_tong_tham_so_union_cua_tool_strict_trong_gioi_han_bedrock():
    """Bedrock từ chối schema có > 16 tham số union (nullable) trên mọi tool strict (đo 12-05: 17 -> 400)."""
    n = sum(1 for t in TOOL_SPECS for v in t["input_schema"]["properties"].values()
            if isinstance(v.get("type"), list) or "anyOf" in v)
    assert n <= 16, n


def test_tool_why_not_va_danh_muc_tu_ontology(cat):
    be = RecoBackend()
    tools = Tools(be, cat=cat)
    out = tools.call("why_not", {"client_id": "2", "product": "fin:GoldCard"})      # nhận cả IRI
    assert out["recommended"] is False and out["rows"][0]["reason_type"] == "rule_block"
    assert "50.000" in out["rows"][0]["text_vi"] and be.RSN_B in tools.seen_ids
    assert tools.call("why_not", {"client_id": "2", "product": "bao_hiem"}).get("_is_error")
    cat_out = tools.call("product_catalog", {})
    assert [r["code"] for r in cat_out["rows"]] == ["loan", "card_classic", "card_junior", "card_gold"]
    gold = next(r for r in cat_out["rows"] if r["code"] == "card_gold")
    assert any("50.000" in t for t in gold["rules"]) and cat_out["cite_id"] in tools.seen_ids
