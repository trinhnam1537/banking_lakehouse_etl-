"""Danh mục sản phẩm chào có MỘT nguồn (ontology): recsys, portal, mapping phải khớp tbox.json["offers"].
Chỉ thư viện chuẩn (+ yaml) để chạy được ở job CI Python 3.9."""

from __future__ import annotations

import re

import pytest
import yaml

from recsys.v2 import config as C
from transforms.onto import mapping as M
from transforms.onto import tbox as T


def test_danh_muc_chao_lay_tu_ontology_dung_thu_tu_model():
    offers = T.offers()
    # thứ tự fin:offerRank = chỉ số `product` của model champion đang phục vụ: đổi là phải huấn luyện lại
    assert [o["code"] for o in offers] == ["loan", "card_classic", "card_junior", "card_gold"]
    for dom in (C.BERKA, C.COREBANK):
        assert [(p.code, p.iri, p.label_vi, p.value, p.pitch) for p in dom.products] == \
               [(o["code"], o["iri"], o["label_vi"], o["value"], o["pitch_vi"]) for o in offers]
        assert all(p.pitch for p in dom.products)


def test_luat_tu_ontology_giu_hanh_vi_cu():
    rules = {r.code: r for r in C.BERKA.rules}
    assert set(rules) == {"card_gold", "loan", "card_junior", "card_classic"}
    gold, loan, junior = rules["card_gold"], rules["loan"], rules["card_junior"]
    assert gold.feature == "avg_balance_3m" and gold.passes(50000) and not gold.passes(49999.9)
    assert loan.feature == "overdraft_3m" and loan.passes(0) and not loan.passes(1)
    assert junior.passes(25) and junior.passes(60) and not junior.passes(24) and not junior.passes(61)
    # thiếu giá trị = 0, như luật trước 1.1.0 (`r.get(f) or 0`)
    assert loan.passes(None) and not gold.passes(None) and not junior.passes(float("nan"))
    assert all(r.text_vi for r in C.BERKA.rules)


def test_khong_chao_hang_thap_hon_hang_dang_giu():
    """1.2.0: đang giữ thẻ vàng thì không chào thẻ classic; luật nằm trong ontology, không trong code."""
    classic = next(r for r in C.COREBANK.rules if r.code == "card_classic")
    assert classic.id == "fin:rule_classic_no_downgrade" and classic.feature == "has_card_gold"
    assert classic.passes(False) and classic.passes(0) and classic.passes(None)     # chưa có thẻ vàng (thiếu = 0)
    assert not classic.passes(True) and not classic.passes(1)
    assert "thẻ vàng" in classic.text_vi


def test_rule_mask_chan_classic_voi_khach_the_vang():
    pd = pytest.importorskip("pandas")
    pytest.importorskip("numpy")
    from types import SimpleNamespace

    from recsys.v2 import serve as SV

    d = pd.DataFrame({"has_card_gold": [True, False], "avg_balance_3m": [80000.0, 80000.0],
                      "overdraft_3m": [0, 0], "age": [40, 40]})
    M = SV.rule_mask(SimpleNamespace(domain=C.COREBANK), d)
    j = C.COREBANK.codes.index("card_classic")
    assert M[:, j].tolist() == [False, True]
    assert M[:, C.COREBANK.codes.index("loan")].all()          # luật khác không đổi


def test_mapping_do_thi_ra_dung_lop_cua_danh_muc():
    """CASE trong berka.yml (mã sản phẩm -> skos:notation) phải trỏ đúng lớp của offer qua notation của TBox."""
    raw = yaml.safe_load((M.MAPPING_DIR / "berka.yml").read_text(encoding="utf-8"))
    expr = next(e for e in raw["edges"] if e["id"] == "recommendation_product")["object"]["product"]
    assert "WHEN product = 'loan' THEN 'loan'" in expr and "concat('card_type='" in expr

    def case(code: str) -> str:            # bản Python của biểu thức CASE
        return "loan" if code == "loan" else "card_type=" + re.sub(r"^card_", "", code)

    notations = M.resolve_notations(T.load())
    for o in T.offers():
        assert notations.get("berka:" + case(o["code"])) == o["iri"], o["code"]
        assert "corebank:" + case(o["code"]) in o["notations"]


def test_portal_va_do_thi_dung_cung_danh_muc():
    pytest.importorskip("numpy")
    pytest.importorskip("pandas")
    from apps.portal import data as D
    from recsys.v2 import graph as G

    codes = [o["code"] for o in T.offers()]
    assert list(D.RECO_PRODUCTS) == codes
    assert all(D.PRODUCTS[c][1] == o["label_vi"] for c, o in zip(codes, T.offers()))
    assert all(G.IRI[o["iri"]] == o["code"] for o in T.offers())
