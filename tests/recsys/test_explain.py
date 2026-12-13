"""Lý do gợi ý có cấu trúc (recsys/v2/explain.py, fingraph-docs/etl/ARCHITECTURE-ROLES.md mục 4): trung thực với mô hình, không
dùng đặc trưng nhạy cảm, có "vì sao không", uid khớp khoá của mapping đồ thị."""

from __future__ import annotations

import pytest

lightgbm = pytest.importorskip("lightgbm")  # import truoc numpy/pandas (thu tu import tren Windows)

import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402
import yaml  # noqa: E402

from recsys.v2 import explain as X  # noqa: E402
from recsys.v2 import serve as SV  # noqa: E402
from recsys.v2.config import Domain, Product, Rule  # noqa: E402
from recsys.v2.data import Dataset  # noqa: E402
from recsys.v2.model import Ranker  # noqa: E402
from transforms.onto import ids, mapping as M  # noqa: E402

# a phụ thuộc số dư (hành vi), b phụ thuộc TUỔI (nhạy cảm) + đang dùng thanh toán định kỳ
DOM = Domain("toy", [Product("a", "Sản phẩm A", "fin:Loan", 100.0, "lời chào A"),
                     Product("b", "Sản phẩm B", "fin:GoldCard", 50.0, "lời chào B")], "y_", "CZK", 1.0,
             min_p_show=0.0,
             rules=(Rule("fin:rule_b", "b", "avg_balance_3m", 0.0, None, "số dư bình quân 3 tháng >= 0"),))
FEATS = ["avg_balance_3m", "cash_wd_cnt_3m", "age", "has_household"]


def dataset(n=6000, seed=1) -> Dataset:
    rng = np.random.default_rng(seed)
    bal = rng.normal(30000, 20000, n)
    age = rng.integers(18, 80, n).astype(float)
    hh = (rng.random(n) < 0.5).astype(int)
    df = pd.DataFrame({"client_id": np.arange(n) % 1500, "avg_balance_3m": bal,
                       "cash_wd_cnt_3m": rng.integers(0, 20, n).astype(float), "age": age, "has_household": hh,
                       "region": rng.choice(["Prague", "north Moravia"], n),
                       "month": np.repeat(["2022-01", "2022-02", "2022-03", "2022-04"], n // 4)})
    df["y_a"] = (rng.random(n) < 1 / (1 + np.exp(-((bal - 30000) / 8000 - 2)))).astype(int)
    df["y_b"] = (rng.random(n) < 1 / (1 + np.exp(-((age - 50) / 6 + hh - 2)))).astype(int)
    df["elig_a"], df["elig_b"] = True, rng.random(n) < 0.85
    df["split"] = np.select([df.month <= "2022-02", df.month == "2022-03"], ["train", "valid"], "test")
    return Dataset(DOM, df, FEATS, {"a": {}, "b": {}})


@pytest.fixture(scope="module")
def served():
    ds = dataset()
    m = Ranker.fit(ds, log=lambda *_: None)
    m.meta["version"] = "v-test"
    m.profile = X.adopter_profile(ds)
    d = SV.latest(ds)
    out = SV.recommend(ds, d, m, k=2)
    return ds, m, d, out, out.attrs["reasons"]


def test_khong_bao_gio_dung_dac_trung_nhay_cam_lam_ly_do(served):
    ds, m, d, out, R = served
    shown = R[R.status == "shown"]
    assert len(shown) and not set(shown.feature.dropna()) & {"age", "is_male", "region_code", "moy", "product"}
    # nhưng tuổi THỰC SỰ là tín hiệu mạnh của b: tỉ trọng SHAP nhạy cảm được ghi lại để báo cáo, không giấu
    top_b = out[(out["rank"] == 1) & (out["product"] == "b")]
    assert len(top_b) and top_b.sensitive_share.mean() > 0.2


def test_ly_do_hanh_vi_trung_thuc_dau_va_gia_tri(served):
    ds, m, d, out, R = served
    beh = R[(R.status == "shown") & (R.reason_type == "behaviour")]
    assert len(beh) > 0 and (beh.shap > 0).all()                      # chỉ đặc trưng đẩy điểm LÊN
    row = d.set_index(d[ds.id_col].astype(str))
    for _, r in beh.head(200).iterrows():
        assert r.value == pytest.approx(float(row.at[r.client_id, r.feature]))    # đúng giá trị trong dòng đặc trưng
        assert (r.direction == "high") == (r.population_pct >= 50)
    # sản phẩm a học từ số dư: với khách số dư CAO, lý do số 1 của a là số dư, kèm trung vị người từng dùng
    rich = set(d.loc[d.avg_balance_3m > 45000, ds.id_col].astype(str))
    a1 = beh[(beh["product"] == "a") & (beh.ordinal == 1) & beh.client_id.isin(rich)]
    assert len(a1) > 20 and (a1.feature == "avg_balance_3m").mean() > 0.9 and a1.adopter_median.notna().all()
    assert all("CZK" in t and "cao hơn" in t for t in a1.text_vi.head(20))
    # đặc trưng nhiễu không được thành lý do chỉ vì SHAP dương rất nhỏ (không ngưỡng: ~50% lý do số 1 của a là nhiễu).
    # Phần còn lại là khi CHÍNH mô hình dựa vào nó (>= 10% tổng SHAP dương): giữ, vì lý do phải trung thực với mô hình.
    noise = beh[beh.feature == "cash_wd_cnt_3m"]
    assert len(noise) < 0.2 * len(beh)
    # mỗi gợi ý không nêu hai lý do cùng một nhóm đặc trưng (vd hai biến thể số dư)
    fam = beh.assign(f=beh.feature.map(lambda x: X.FAMILY.get(x, x)))
    assert not fam.duplicated(["rec_uid", "f"]).any()


def test_vi_sao_khong_va_luat(served):
    ds, m, d, out, R = served
    # mỗi (khách, sản phẩm) KHÔNG được gợi ý có đúng một dòng blocked giải thích lý do
    picked = set(zip(out.client_id, out["product"]))
    blocked = R[R.status == "blocked"]
    assert not set(zip(blocked.client_id, blocked["product"])) & picked
    assert set(blocked.reason_type) <= {"already_held", "rule_block", "cooldown", "low_probability", "lower_rank"}
    rb = blocked[blocked.reason_type == "rule_block"]
    assert len(rb) and (rb.evidence_uid == "fin:rule_b").all() and (rb.value < 0).all()
    # sản phẩm có luật mà được gợi ý thì có dòng rule_pass trỏ về luật trong ontology
    rp = R[(R.reason_type == "rule_pass")]
    assert len(rp) and (rp["product"] == "b").all() and (rp.value >= 0).all()


def test_uid_tat_dinh_khop_khoa_mapping_do_thi(served):
    ds, m, d, out, R = served
    raw = yaml.safe_load((M.MAPPING_DIR / "berka.yml").read_text(encoding="utf-8"))
    key = next(e for e in raw["entities"] if e["id"] == "recommendation")["key"]
    assert tuple(key) == X.REC_KEY                                   # Python và Spark dựng cùng khoá tự nhiên
    r = out.iloc[0]
    nk = ids.natural_key(key, [r.client_id, r["product"], r.scored_month, r.model_version])
    assert r.rec_uid == ids.make_uid("fin:Recommendation", "toy", nk)
    assert r.customer_uid == ids.make_uid("fin:Customer", "toy", f"client_id={r.client_id}")
    assert r.product_uid == ids.product_uid(r.product_iri)
    assert set(R[R.status == "shown"].rec_uid) <= set(out.rec_uid)
    assert R.reason_uid.is_unique
    assert r.headline_vi.startswith(r.product_label)
