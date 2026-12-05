"""So sánh họ thuật toán (recsys/v2/compare.py): mô hình cộng tác học được cấu trúc đồng sở hữu, ALS fold-in đúng chiều,
Markov lùi về độ phổ biến khi trạng thái hiếm."""

from __future__ import annotations

import pytest

pytest.importorskip("lightgbm")  # import truoc numpy/pandas (thu tu import tren Windows, xem test_explain)
np = pytest.importorskip("numpy")
pd = pytest.importorskip("pandas")

from recsys.v2 import compare as C  # noqa: E402


def _df(n=600, seed=0):
    rng = np.random.default_rng(seed)
    rows = []
    for i in range(n):
        g = i % 2                                   # nhóm 0: giữ household -> mua loan; nhóm 1: giữ insurance -> card_classic
        r = {f"has_{p}": 0 for p in C.ITEMS}
        r.update({f"y_{p}": 0 for p in C.ITEMS})
        r["has_household" if g == 0 else "has_insurance"] = 1
        r["y_loan" if g == 0 else "y_card_classic"] = int(rng.random() < 0.8)
        rows.append(r)
    return pd.DataFrame(rows)


def test_itemknn_va_ease_hoc_duoc_dong_so_huu():
    tr = _df()
    for M in (C.itemknn(tr), C.ease(tr, 10.0)):
        hh, ins = C.ITEMS.index("household"), C.ITEMS.index("insurance")
        loan, cc = C.ITEMS.index("loan"), C.ITEMS.index("card_classic")
        assert M[hh, loan] > M[hh, cc] and M[ins, cc] > M[ins, loan]
        assert np.allclose(np.diag(M), 0)


def test_als_fold_in_xep_dung_chieu():
    tr = _df()
    H = C.holdings(tr.iloc[:2])
    S = C.als(tr, k=2, alpha=1.0)(H)       # k gần số sản phẩm thì fold-in chỉ chép lại sản phẩm đang giữ
    loan, cc = C.ITEMS.index("loan"), C.ITEMS.index("card_classic")
    assert S[0, loan] > S[0, cc] and S[1, cc] > S[1, loan]
