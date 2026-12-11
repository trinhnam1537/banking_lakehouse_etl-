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


def test_cua_so_truot():
    assert RT.windows("2023-09-01") == {"COREBANK_VALID_START": "2022-07-01", "COREBANK_TEST_START": "2023-01-01"}
    assert RT.windows("2023-10-01") == {"COREBANK_VALID_START": "2022-08-01", "COREBANK_TEST_START": "2023-02-01"}


def test_nhan_khong_lan_sang_tap_sau():
    df = pd.DataFrame({"client_id": "1", "month": ["2022-04-01", "2022-05-01", "2022-10-01", "2022-11-01", "2023-01-01"],
                       "split": ["train", "train", "valid", "valid", "test"]})
    ds = Dataset(COREBANK, df, [], {})
    assert RT.embargo(ds, RT.windows("2023-09-01")) == {"train": 1, "valid": 1}
    assert list(ds.df["month"]) == ["2022-04-01", "2022-10-01", "2023-01-01"]


@pytest.mark.parametrize("low, ece, seg, want", [(0.001, 0.010, -0.01, "candidate"), (-0.001, 0.010, 0.0, "keep_champion"),
                                                 (0.001, 0.020, 0.0, "keep_champion"), (0.001, 0.010, -0.03, "keep_champion")])
def test_cong_thay_champion(low, ece, seg, want):
    assert RT.decide(low, ece, 0.010, [{"segment": "x", "rows": 200, "diff": seg}])["decision"] == want


def test_bootstrap_theo_khach_rong_hon_khi_dong_lap():
    import numpy as np

    from recsys.v2 import evaluate as EV

    rng = np.random.default_rng(0)
    Y = np.eye(3, dtype=int)[rng.integers(0, 3, 60)].repeat(6, 0)        # mỗi khách 6 tháng giống hệt nhau
    a, b = rng.random((60, 3)).repeat(6, 0), rng.random((60, 3)).repeat(6, 0)
    wide = lambda r: r["map@3"][2] - r["map@3"][1]  # noqa: E731
    by_row, by_client = EV.bootstrap_diff(Y, a, b, n=300), EV.bootstrap_diff(Y, a, b, n=300, groups=np.arange(60).repeat(6))
    assert wide(by_client) > 1.5 * wide(by_row)
