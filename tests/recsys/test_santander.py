"""Santander trong recsys: giải mã bitmask, lấy mẫu có trọng số, huấn luyện -> đánh giá trên dữ liệu tổng hợp."""

import pytest

lightgbm = pytest.importorskip("lightgbm")  # import truoc numpy/pandas (thu tu import tren Windows)

import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402

from recsys import santander as S  # noqa: E402
from recsys.v2 import evaluate as EV  # noqa: E402
from recsys.v2 import model as MD  # noqa: E402
from recsys.v2 import run as RUN  # noqa: E402
from recsys.v2.config import SANTANDER  # noqa: E402
from recsys.v2.data import Dataset, matrices, popularity  # noqa: E402
from transforms.onto import tbox as T  # noqa: E402
from transforms.pretrain.uc2_next_product_santander import source_column  # noqa: E402


def test_san_pham_khop_ontology():
    assert SANTANDER.codes == S.PRODUCTS and len(S.PRODUCTS) == 22
    t, iris = T.load(), {}
    for node in t["classes"] + t["concepts"]:
        for x in node.get("notations", []):
            if x.startswith("santander:"):
                iris.setdefault(x.split(":", 1)[1], set()).add(node["iri"])
    assert iris, "khong doc duoc notation santander trong tbox"
    for p in SANTANDER.products:
        assert p.iri in iris[source_column(p.code)], p.code


def test_giai_ma_bitmask():
    midx = np.array([7])
    held = sum(1 << m for m in (2, 3, 5))             # giữ tháng 2, 3, 5; đang ở tháng 7
    h, o = S.window(np.array([held]), midx), S.window(np.array([(1 << 8) - 1]), midx)
    f = {k: v[0] for k, v in S.own_features(h, o).items()}
    assert (f["lag1"], f["lag2"], f["lag3"]) == (0, 1, 0)
    assert (f["cnt"], f["since"], f["adds"], f["drops"]) == (3, 2, 1, 2)
    # bit ngoài cửa sổ 6 tháng (tháng 0, 1) không ảnh hưởng
    assert S.window(np.array([held | 0b11]), midx)[0] == h[0]
    # tháng vắng mặt là thiếu, không phải "không giữ", và không sinh lượt thêm giả
    o2 = S.window(np.array([(1 << 8) - 1 - (1 << 6)]), midx)
    g = S.own_features(h, o2)
    assert np.isnan(g["lag1"][0]) and g["drops"][0] == 1


def raw(n=6000, seed=0) -> pd.DataFrame:
    """Bảng pre-train giả: khách từng giữ recibo hay mở lại; khách hoạt động hay thêm tjcr."""
    rng = np.random.default_rng(seed)
    midx = rng.integers(S.MIN_MIDX, 16, n)
    full = (1 << (midx + 1)) - 1
    d = pd.DataFrame({"client_id": np.arange(n), "month": [f"{2015 + m // 12}-{m % 12 + 1:02d}-01" for m in midx],
                      "midx": midx, "obs_mask": full, "split": np.where(midx < 14, "train", np.where(midx == 14, "valid", "test"))})
    for p in S.ALL_PRODUCTS:
        d[f"hist_{p}"] = np.where(rng.random(n) < .1, full, 0)
    act, old = rng.random(n) < .5, rng.random(n) < .3
    d["hist_tjcr"] = 0
    d["hist_recibo"] = np.where(old, 1 << (midx - 1), 0)
    y = np.where(rng.random(n) < np.where(old, .5, .02), 1 << S.BIT["recibo"], 0)
    d["y_mask"] = y | np.where(rng.random(n) < np.where(act, .3, .02), 1 << S.BIT["tjcr"], 0)
    d["n_added"] = [bin(v).count("1") for v in d["y_mask"]]
    for c in S.NUMS:
        d[c] = rng.integers(18, 80, n).astype(float)
    for c in S.BOOLS:
        d[c] = rng.random(n) < .5
    d["is_active"] = act
    for c in S.CATS:
        d[c] = rng.choice(["A", "I"], n)
    d["sex"] = rng.choice(["H", "V"], n)
    return d


def dataset(d) -> Dataset:
    df, cats = S.prepare(d)
    return Dataset(SANTANDER, df, list(S.FEATURES), {c: {f"own_{s}": f"{c}_{s}" for s in S.OWN} for c in SANTANDER.codes},
                   categorical=[f"{c}_code" for c in S.CATS], weight_col="weight", meta={"category_maps": cats},
                   segments={"hoat dong": "seg_active"})


def test_khong_lo_nhan_va_khong_dung_gioi_tinh():
    d = raw(500)
    a, _ = S.prepare(d)
    b, _ = S.prepare(d.assign(y_mask=0))             # đổi nhãn không làm đổi đặc trưng nào
    cols = S.FEATURES + [f"{p}_{s}" for p in S.PRODUCTS for s in S.OWN]
    pd.testing.assert_frame_equal(a[cols], b[cols])
    assert not [c for c in cols if c.startswith("y_") or "sex" in c]


def test_ty_le_co_trong_so_bang_tong_the():
    d = raw(40000).assign(split="train")
    row = np.random.default_rng(1).integers(0, 1000, len(d))
    ds = dataset(d[(d["n_added"] > 0) | (row < S.TRAIN_KEEP)])
    Y, E = matrices(dataset(d), dataset(d).df)
    true = Y.sum(0) / np.maximum(E.sum(0), 1)
    j = SANTANDER.codes.index("tjcr")
    assert popularity(ds, ds.df)[j] == pytest.approx(true[j], rel=.1)


def test_huan_luyen_danh_gia(tmp_path, monkeypatch):
    ds = dataset(raw())
    monkeypatch.setattr(MD, "PREDICT_ROWS", 100)
    m = MD.Ranker.fit(ds, log=lambda *_: None, params={"min_data_in_leaf": 20})
    m.meta["version"] = "t"
    te = ds.split("test")
    P = m.predict(ds, te)
    monkeypatch.setattr(MD, "PREDICT_ROWS", 10 ** 9)
    assert np.allclose(P, m.predict(ds, te))          # chấm theo khúc = chấm một lần
    monkeypatch.setattr(RUN, "REPORTS", tmp_path)
    r = RUN.cmd_evaluate(ds, m, log=lambda *_: None)
    at7 = {x["model"]: x for x in r["ranking_at7"]}
    assert r["bootstrap_vs"] == "kaggle_multiclass" and "MAP@7" in (tmp_path / "santander" / "offline.md").read_text("utf-8")
    champ = next(v for k, v in at7.items() if "champion" in k)
    assert champ["map@7"] > at7["popularity"]["map@7"] + .05
    m.save(tmp_path / "reg", "t")
    assert MD.Ranker.load(tmp_path / "reg", "santander").meta["category_maps"]["segment"]


def test_map7_chia_cho_moi_khach():
    Y, E = np.zeros((4, 10), int), np.ones((4, 10), bool)
    Y[0, 3] = 1
    s = np.zeros((4, 10))
    s[0, 3] = 1
    assert EV.map7(Y, s, E) == {"rows": 1, "map@7": 1.0, "recall@7": 1.0, "map@7_all": 0.25}


def test_bao_cao_du_lieu():
    st = pd.DataFrame([{"month": m, "clients": 10, "labeled": lab, "buyers": b, "product": p, "holders": 2, "added": a, "dropped": 0}
                       for m, lab, b, a in (("2015-01-01", 8, 2, 2), ("2015-02-01", 0, np.nan, np.nan)) for p in ("cco", "tjcr")])
    q = pd.DataFrame([{"rows": 20, "column_name": "age", "nulls": 5, "distinct_values": 9}])
    md = S.data_report(st, q)
    assert "25.00%" in md and "| 2015-01-01 | 10 | 8 | 2 | 4 | 25.00% |" in md and "TỔNG HỢP" not in md
    assert "TỔNG HỢP" in S.data_report(st, q, synthetic=True)


def test_file_nop_kaggle():
    from recsys import santander_submit as U

    K = len(S.PRODUCTS)
    score, elig = np.arange(K, 0, -1.0)[None].repeat(2, 0), np.ones((2, K), bool)
    elig[0, 0] = False                               # đang giữ sản phẩm điểm cao nhất -> không được đề xuất
    elig[1, 3:] = False                              # chỉ còn 3 sản phẩm -> xuất đúng 3
    a, b = U.top_products(score, elig)
    assert a.split() == [source_column(p) for p in S.PRODUCTS[1:8]] and len(b.split()) == 3
    truth = [{S.PRODUCTS[2]}, set()]                 # đúng ở vị trí 2 -> AP 0,5; khách không mua tính 0
    assert U.apk_from_strings([a, b], truth) == pytest.approx(0.25)
