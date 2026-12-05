"""KG embedding theo lát thời gian (recsys/v2/kge.py): chống rò rỉ tương lai, taxonomy ontology bật / tắt, TransE học
được cấu trúc."""

from __future__ import annotations

import pytest

pytest.importorskip("torch")
pd = pytest.importorskip("pandas")
np = pytest.importorskip("numpy")

from recsys.v2 import kge as K  # noqa: E402


def _g():
    ts = pd.Timestamp
    return {"hold": pd.DataFrame({"client_id": [1, 2, 3], "product": ["fin:Loan", "fin:GoldCard", "fin:Loan"],
                                  "since": [ts("2020-01-05"), ts("2020-03-01"), ts("2021-02-01")]}),
            "loc": pd.DataFrame({"client_id": [1, 2, 3], "district": ["A", "A", "B"], "region": ["R", "R", "R"]}),
            "acc": pd.DataFrame({"client_id": [1, 2, 3], "account": ["x", "y", "z"],
                                 "since": [ts("2019-01-01")] * 3})}


def test_anh_chup_khong_chua_canh_tuong_lai_va_ontology_bat_tat():
    g = _g()
    ent = K.entity_index(g, ["fin:Loan", "fin:GoldCard"])
    cut = pd.Timestamp("2021-01-01")
    t_on = K.snapshot_triples(g, cut, ent, with_onto=True)
    t_off = K.snapshot_triples(g, cut, ent, with_onto=False)
    holds = {(h, t) for h, r, t in t_on if r == K.REL["holds"]}
    assert (ent["c:3"], ent["fin:Loan"]) not in holds            # khách 3 mua vay 2021-02: SAU mốc -> không được thấy
    assert (ent["c:1"], ent["fin:Loan"]) in holds
    sub = [x for x in t_on if x[1] == K.REL["subClassOf"]]
    assert sub and not [x for x in t_off if x[1] == K.REL["subClassOf"]]   # tầng ontology bật / tắt được
    assert (ent["fin:GoldCard"], K.REL["subClassOf"], ent["fin:CreditCard"]) in {tuple(x) for x in sub}


def test_transe_cap_that_co_diem_cao_hon_cap_ngau_nhien():
    rng = np.random.default_rng(0)
    n_c, n_p = 200, 4
    tri = []
    for c in range(n_c):                       # khách nhóm k giữ sản phẩm k
        tri.append((c, 0, n_c + c % n_p))
    E, R = K.train_transe(np.array(tri), n_c + n_p, 1, dim=16, epochs=150, batch=32, seed=0)
    score = lambda c, p: -np.linalg.norm(E[c] + R[0] - E[n_c + p])  # noqa: E731
    right = np.mean([score(c, c % n_p) for c in range(n_c)])
    wrong = np.mean([score(c, (c + 1 + rng.integers(0, n_p - 1)) % n_p) for c in range(n_c)])
    assert right > wrong + 0.1
