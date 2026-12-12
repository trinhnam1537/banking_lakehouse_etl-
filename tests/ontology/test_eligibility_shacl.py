"""Luật đủ điều kiện bằng SHACL sinh từ ontology (transforms/onto/eligibility_shacl.py): shape sinh đủ từ
fin:EligibilityRule, kết quả vi phạm khớp luật Python của hệ gợi ý."""

from __future__ import annotations

import pytest

pytest.importorskip("pyshacl")
np = pytest.importorskip("numpy")

from transforms.onto import eligibility_shacl as E  # noqa: E402
from transforms.onto import tbox as TB  # noqa: E402


def test_shape_sinh_du_tu_ontology():
    ttl = E.shapes_ttl()
    for o in TB.offers():
        for r in o["rules"]:
            assert r["id"] in ttl and f"fin:{r['feature']}" in ttl
    assert E.SHAPES_PATH.read_text(encoding="utf-8").strip() == ttl.strip()   # file trong repo khớp TTL hiện tại


def test_vi_pham_khop_luat_python():
    codes = [o["code"] for o in TB.offers()]
    rng = np.random.default_rng(0)
    rows = []
    for c in range(60):
        r = {"client_id": c, "avg_balance_3m": float(rng.choice([0, 49_999, 50_000, 120_000])),
             "overdraft_3m": float(rng.choice([0, 0, 2])), "age": float(rng.choice([18, 25, 40, 60, 61, None] and [18, 25, 40, 60, 61])),
             "has_card_gold": float(rng.choice([0, 0, 1]))}
        r.update({f"elig_{p}": bool(rng.random() > 0.2) for p in codes})
        rows.append(r)
    viol, n = E.validate(rows)
    mask = np.ones((len(rows), len(codes)), bool)
    for o in TB.offers():
        j = codes.index(o["code"])
        for rule in o["rules"]:
            v = np.array([r[rule["feature"]] for r in rows])
            if rule["min"] is not None:
                mask[:, j] &= v >= rule["min"]
            if rule["max"] is not None:
                mask[:, j] &= v <= rule["max"]
    assert E.compare(rows, mask, codes, viol)["agree"]
    assert n == sum(r[f"elig_{p}"] for r in rows for p in codes)
