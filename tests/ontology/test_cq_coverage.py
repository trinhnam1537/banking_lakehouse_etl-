"""Logic chấm câu hỏi năng lực (scripts/cq_coverage.py) trên số đếm giả, không gọi AWS."""

from __future__ import annotations

import importlib.util
import pathlib

import yaml

from transforms.onto import tbox as T

ROOT = pathlib.Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location("cq_coverage", ROOT / "scripts" / "cq_coverage.py")
CQ = importlib.util.module_from_spec(spec)
spec.loader.exec_module(CQ)


def counts(**kw):
    base = {"classes": {}, "also": {}, "predicates": {}, "attributes": {}, "holdings": {}}
    base.update(kw)
    return base


def run(q, c):
    return CQ.evaluate([q], T.load(), c)[0]


def test_lop_san_pham_tinh_bang_product_holding_ke_ca_lop_con():
    q = {"id": "X", "question": "?", "phase": 2, "concepts": ["fin:CreditProduct"]}
    assert run(q, counts(classes={"fin:GoldCard": 1}))["verdict"] == "thiếu dữ liệu"   # node đại diện không tính
    assert run(q, counts(holdings={"fin:GoldCard": 5}))["verdict"] == "trả lời được"   # GoldCard là con CreditProduct


def test_thuoc_tinh_gia_tri_doc_ca_attributes():
    q = {"id": "X", "question": "?", "phase": 2, "concepts": ["fin:birthYear"]}
    assert run(q, counts(attributes={"birth_year": 3}))["verdict"] == "trả lời được"


def test_giai_doan_1_chi_can_tbox_va_tuy_chon_khong_quyet_dinh():
    assert run({"id": "X", "question": "?", "phase": 1, "concepts": ["fin:TermDeposit"]}, counts())["verdict"] == \
        "trả lời bằng TBox"
    q = {"id": "X", "question": "?", "phase": 4, "concepts": ["fin:EligibilityRule"],
         "optional_concepts": ["fin:frequentlyFollowedBy"]}
    r = run(q, counts())
    assert r["verdict"] == "trả lời được" and r["concepts"][-1]["optional"]          # luật đếm trong TBox


def test_khai_niem_chua_khai_bao():
    assert run({"id": "X", "question": "?", "phase": 2, "concepts": ["fin:KhongCo"]}, counts())["verdict"] == "chưa khai báo"


def test_moi_khai_niem_tuy_chon_deu_da_khai_bao():
    known = {c["iri"] for c in T.load()["classes"]} | {p["iri"] for p in T.load()["properties"]}
    for q in yaml.safe_load((ROOT / "ontology" / "competency_questions.yml").read_text(encoding="utf-8")):
        assert set(q.get("optional_concepts", [])) <= known, q["id"]
