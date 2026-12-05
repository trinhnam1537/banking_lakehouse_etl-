"""Huấn luyện lại có kiểm soát (recsys/v2/retrain.py): bỏ đúng cặp được chào trong cửa sổ nhãn."""

from __future__ import annotations

import pytest

pytest.importorskip("lightgbm")  # import truoc numpy/pandas (Windows)
pd = pytest.importorskip("pandas")

from recsys.v2 import retrain as RT  # noqa: E402
from recsys.v2.config import COREBANK  # noqa: E402
from recsys.v2.data import Dataset  # noqa: E402


def test_bo_cap_duoc_chao_trong_cua_so_nhan():
    rows = []
    for c, m in (("1", "2023-01-01"), ("1", "2022-10-01"), ("2", "2023-01-01")):
        r = {"client_id": c, "month": m, "split": "test"}
        r.update({f"elig_{p}": True for p in COREBANK.codes})
        rows.append(r)
    ds = Dataset(COREBANK, pd.DataFrame(rows), [], {})
    docs = [{"scored_month": "2023-02-01", "offers": [{"client_id": "1", "product": "loan", "rank": 1}],
             "holdout": [{"client_id": "2", "product": "loan", "rank": 1}]}]
    n = RT.mask_treated(ds, docs, horizon=3)
    df = ds.df.set_index(["client_id", "month"])
    assert not df.loc[("1", "2023-01-01"), "elig_loan"]          # chào 2023-02 nằm trong (2023-01, 2023-04]
    assert df.loc[("1", "2022-10-01"), "elig_loan"]              # cửa sổ (2022-10, 2023-01]: chưa chào
    assert df.loc[("2", "2023-01-01"), "elig_loan"]              # holdout: không bị can thiệp
    assert n["loan"] == 1 and n["rows_dropped"] == 0


def test_label_end_cong_thang():
    import datetime as dt

    assert RT._add(dt.date(2023, 11, 1), 3) == dt.date(2024, 2, 1)
    assert RT._month("2023-04-17") == dt.date(2023, 4, 1)
