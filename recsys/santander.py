"""Gợi ý sản phẩm trên Santander (Kaggle 2016): đọc bảng pre-train, giải mã bitmask lịch sử, lấy mẫu có trọng số, đối chứng.

Bài toán: cuối tháng m, xếp hạng sản phẩm khách CHƯA giữ theo khả năng thêm mới ở tháng m+1. Xem fingraph-docs/etl/RECSYS-SANTANDER.md."""

from __future__ import annotations

import os
import pathlib
from typing import Dict, List

import numpy as np
import pandas as pd

from transforms.pretrain.uc2_next_product_santander import PRODUCTS as ALL_PRODUCTS

TABLE = "track_a_pretrain.uc2_next_product_santander"
# Bỏ ahor và aval: gần như không bao giờ được thêm mới nên không có mẫu dương để học / chấm
DROPPED = ("ahor", "aval")
PRODUCTS = [p for p in ALL_PRODUCTS if p not in DROPPED]
BIT = {p: j for j, p in enumerate(ALL_PRODUCTS)}

WINDOW = 6                     # lịch sử nhìn lại 6 tháng ở MỌI dòng, để tháng sớm và tháng muộn có đặc trưng cùng nghĩa
MIN_MIDX = WINDOW - 1          # nên tháng đặc trưng đầu tiên dùng để huấn luyện là 2015-06
TRAIN_KEEP = 50                # train: giữ mọi dòng có mua + 50/1000 dòng không mua (trọng số bù 20)
VALID_CLIENTS, TEST_CLIENTS = 10, 20   # valid / test: % KHÁCH chọn bằng băm, không nhìn nhãn -> đại diện, không cần trọng số
MAX_CHANNELS = 40

RAW = ["client_id", "month", "midx", "age", "is_new_customer", "seniority_months", "primary_status", "customer_type",
       "relation_type", "is_resident", "is_foreign", "employee_index", "join_channel", "is_deceased", "province_code",
       "is_active", "household_income", "segment", "sex", "prev_is_active", "prev_relation_type", "obs_mask", "y_mask",
       "n_added", "split", *[f"hist_{p}" for p in ALL_PRODUCTS]]
BOOLS = ["is_new_customer", "is_resident", "is_foreign", "is_deceased", "is_active", "prev_is_active"]
NUMS = ["age", "seniority_months", "primary_status", "province_code", "household_income"]
CATS = ["join_channel", "segment", "customer_type", "relation_type", "prev_relation_type", "employee_index"]
OWN = ("lag1", "lag2", "lag3", "cnt", "since", "adds", "drops")

# Giới tính KHÔNG vào mô hình, chỉ làm phân khúc để đo công bằng. Tháng dương lịch cũng bỏ: train chưa đủ một năm.
FEATURES = (NUMS + BOOLS + [f"{c}_code" for c in CATS] + ["obs_months", "n_held", "n_held_lag1", "n_added_recent", "n_dropped_recent"]
            + [f"held_{p}" for p in ALL_PRODUCTS])


def sql(table: str = TABLE) -> str:
    return f"""SELECT {', '.join(RAW)} FROM {table}
WHERE (split = 'train' AND midx >= {MIN_MIDX} AND (n_added > 0 OR row_bucket < {TRAIN_KEEP}))
   OR (split = 'valid' AND client_bucket < {VALID_CLIENTS})
   OR (split = 'test' AND client_bucket < {TEST_CLIENTS})"""


def read_lake(root) -> pd.DataFrame:
    """Đầu ra của local/santander.py: cùng phép chọn dòng với sql()."""
    f = [[("split", "=", "train"), ("midx", ">=", MIN_MIDX), ("n_added", ">", 0)],
         [("split", "=", "train"), ("midx", ">=", MIN_MIDX), ("row_bucket", "<", TRAIN_KEEP)],
         [("split", "=", "valid"), ("client_bucket", "<", VALID_CLIENTS)],
         [("split", "=", "test"), ("client_bucket", "<", TEST_CLIENTS)]]
    return pd.read_parquet(pathlib.Path(root) / "pretrain", columns=RAW, filters=f)


def is_synthetic() -> bool:
    """Thư mục lake có file đánh dấu SYNTHETIC (local/santander.py ghi khi chạy với --min-rows)."""
    root = os.environ.get("SANTANDER_LAKE")
    return bool(root) and (pathlib.Path(root) / "SYNTHETIC").exists()


def read(use_cache: bool = True) -> pd.DataFrame:
    root = os.environ.get("SANTANDER_LAKE")
    if root:
        return read_lake(root)
    from .data import athena_df

    return athena_df(sql(), use_cache=use_cache)


# ---------------------------------------------------------------------------------------------- giải mã
_POP = np.array([bin(i).count("1") for i in range(1 << WINDOW)], np.int8)
_LAST = np.array([-1] + [i.bit_length() - 1 for i in range(1, 1 << WINDOW)], np.int8)      # vị trí bit cao nhất


def window(mask: np.ndarray, midx: np.ndarray) -> np.ndarray:
    """WINDOW tháng gần nhất của mask: bit WINDOW-1 = tháng m, bit 0 = tháng m-WINDOW+1."""
    mask, midx = np.asarray(mask, np.int64), np.asarray(midx, np.int64)
    return (np.left_shift(mask, WINDOW - 1) >> midx) & ((1 << WINDOW) - 1)


def own_features(h: np.ndarray, o: np.ndarray) -> Dict[str, np.ndarray]:
    """Lịch sử MỘT sản phẩm từ cửa sổ giữ `h` và cửa sổ có mặt `o`. Tháng khách vắng mặt = NaN, không phải 'không giữ'."""
    out = {}
    for k in (1, 2, 3):
        b = WINDOW - 1 - k
        out[f"lag{k}"] = np.where((o >> b) & 1, (h >> b) & 1, np.nan).astype(np.float32)
    before = h & ((1 << (WINDOW - 1)) - 1)                  # trước tháng m
    out["cnt"] = _POP[before].astype(np.float32)
    out["since"] = np.where(before > 0, WINDOW - 1 - _LAST[before], np.nan).astype(np.float32)
    both = o & (o >> 1)                                     # bit i: có mặt cả tháng i và i+1
    out["adds"] = _POP[(h >> 1) & ~h & both].astype(np.float32)
    out["drops"] = _POP[h & ~(h >> 1) & both].astype(np.float32)
    return out


def _bool(s: pd.Series) -> np.ndarray:
    return s.map({True: 1.0, False: 0.0, "true": 1.0, "false": 0.0, "True": 1.0, "False": 0.0}).to_numpy(np.float32)


def category_maps(df: pd.DataFrame) -> Dict[str, List[str]]:
    """Bảng mã học trên TRAIN (giá trị lạ lúc phục vụ -> NaN = thiếu); lưu vào model card."""
    tr = df[df["split"] == "train"]
    return {c: tr[c].dropna().astype(str).value_counts().index[:MAX_CHANNELS].tolist() for c in CATS}


def prepare(df: pd.DataFrame, cats: Dict[str, List[str]] = None):
    """Bảng pre-train -> (khung đặc trưng, bảng mã). Cột theo hợp đồng recsys/v2/data.Dataset."""
    df = df.reset_index(drop=True)
    cats = cats or category_maps(df)
    midx = df["midx"].to_numpy(np.int64)
    if (midx < MIN_MIDX).any():
        raise ValueError(f"can it nhat {WINDOW} thang lich su (midx >= {MIN_MIDX})")
    c: Dict[str, object] = {"client_id": df["client_id"].to_numpy(), "month": df["month"].astype(str).to_numpy(),
                            "split": df["split"].astype(str).to_numpy()}
    for n in NUMS:
        c[n] = pd.to_numeric(df[n]).to_numpy(np.float32, na_value=np.nan)
    for n in BOOLS:
        c[n] = _bool(df[n])
    for n in CATS:
        code = pd.Categorical(df[n].astype("string"), categories=cats[n]).codes
        c[f"{n}_code"] = np.where(code < 0, np.nan, code).astype(np.float32)

    o = window(df["obs_mask"], midx)
    H = {p: window(df[f"hist_{p}"], midx) for p in ALL_PRODUCTS}
    now, prev = WINDOW - 1, WINDOW - 2
    c["obs_months"] = _POP[o].astype(np.float32)
    c["n_held"] = sum((H[p] >> now) & 1 for p in ALL_PRODUCTS).astype(np.float32)
    c["n_held_lag1"] = np.where((o >> prev) & 1, sum((H[p] >> prev) & 1 for p in ALL_PRODUCTS), np.nan).astype(np.float32)
    adds = drops = 0
    y = df["y_mask"].fillna(0).to_numpy(np.int64)
    for p in ALL_PRODUCTS:
        own = own_features(H[p], o)
        adds, drops = adds + own["adds"], drops + own["drops"]
        c[f"held_{p}"] = ((H[p] >> now) & 1).astype(np.float32)
        if p in DROPPED:
            continue
        for s, v in own.items():
            c[f"{p}_{s}"] = v
        c[f"elig_{p}"] = ((H[p] >> now) & 1) == 0
        c[f"y_{p}"] = ((y >> BIT[p]) & 1).astype(np.int8)
    c["n_added_recent"], c["n_dropped_recent"] = adds, drops
    # Dòng không mua của train đại diện cho 1000/TRAIN_KEEP dòng; valid / test lấy theo khách nên trọng số 1
    thin = (c["split"] == "train") & (df["n_added"].fillna(0).to_numpy() == 0)
    c["weight"] = np.where(thin, 1000.0 / TRAIN_KEEP, 1.0).astype(np.float32)

    c["seg_segment"] = df["segment"].fillna("khong ro").astype(str).to_numpy()
    c["seg_active"] = np.where(c["is_active"] == 1, "hoat dong", "khong hoat dong")
    age = pd.cut(pd.Series(c["age"]), [0, 24, 35, 50, 65, 200], labels=["<=24", "25-35", "36-50", "51-65", ">65"])
    c["seg_age"] = age.astype(object).fillna("khong ro").to_numpy()
    c["seg_sex"] = df["sex"].fillna("khong ro").astype(str).to_numpy()
    return pd.DataFrame(c), cats


# ---------------------------------------------------------------------------------------------- đối chứng
def repeat_score(d: pd.DataFrame) -> np.ndarray:
    """Luật hành vi: vừa bỏ tháng trước (x100) > số tháng từng giữ trong 6 tháng (x10). Sản phẩm bật / tắt theo kỳ."""
    return np.column_stack([100 * d[f"{p}_lag1"].fillna(0) + 10 * d[f"{p}_cnt"] for p in PRODUCTS]).astype(float)


MC_COLS = FEATURES + [f"{p}_{s}" for p in PRODUCTS for s in ("lag1", "cnt", "since", "adds")]


def _mc_x(d: pd.DataFrame) -> np.ndarray:
    return np.ascontiguousarray(d[MC_COLS].to_numpy(np.float32))


def multiclass_fit(tr: pd.DataFrame, va: pd.DataFrame, rounds: int = 600, log=print):
    """Công thức của các lời giải đầu bảng Kaggle: chỉ lấy dòng có mua, mỗi lượt thêm là một mẫu, softmax trên mọi sản phẩm."""
    import lightgbm as lgb

    def expand(d):
        r, k = np.nonzero(d[[f"y_{p}" for p in PRODUCTS]].to_numpy())
        return _mc_x(d.iloc[r]), k

    (Xt, yt), (Xv, yv) = expand(tr), expand(va)
    cat = [MC_COLS.index(f"{c}_code") for c in CATS]
    dt = lgb.Dataset(Xt, yt, categorical_feature=cat)
    m = lgb.train({"objective": "multiclass", "num_class": len(PRODUCTS), "learning_rate": 0.07, "num_leaves": 31,
                   "min_data_in_leaf": 50, "feature_fraction": 0.6, "bagging_fraction": 0.8, "bagging_freq": 1,
                   "lambda_l2": 1.0, "verbosity": -1, "seed": 7, "num_threads": 8}, dt, rounds,
                  valid_sets=[lgb.Dataset(Xv, yv, reference=dt, categorical_feature=cat)],
                  callbacks=[lgb.early_stopping(40, verbose=False)])
    log(f"  kaggle_multiclass: {len(yt):,} mau, best_iter={m.best_iteration}")
    return m


def multiclass_predict(m, d: pd.DataFrame) -> np.ndarray:
    return m.predict(_mc_x(d), num_iteration=m.best_iteration)


def multiclass_score(tr: pd.DataFrame, va: pd.DataFrame, te: pd.DataFrame, log=print) -> np.ndarray:
    return multiclass_predict(multiclass_fit(tr, va, log=log), te)


# ---------------------------------------------------------------------------------------------- đánh giá dữ liệu
def data_report(stats: pd.DataFrame, quality: pd.DataFrame, synthetic: bool = False) -> str:
    """Báo cáo chất lượng + phân bố nhãn từ bảng *_stats và *_quality (tính trên TOÀN BỘ dữ liệu, không phải mẫu)."""
    from .metrics import table

    s = stats.assign(month=stats["month"].astype(str)).sort_values("month")
    m = s.drop_duplicates("month")[["month", "clients", "labeled", "buyers"]].copy()
    m["buyers"] = m["buyers"].fillna(0).astype(int)
    last = m["month"].max()
    m["added"] = m["month"].map(s.groupby("month")["added"].sum()).fillna(0).astype(int)
    m["buyer_rate"] = [f"{b / n:.2%}" if n else "" for b, n in zip(m["buyers"], m["labeled"])]
    lab = s[s["month"] != last]
    p = lab.groupby("product").agg(holders=("holders", "sum"), added=("added", "sum"), dropped=("dropped", "sum"),
                                   labeled=("labeled", "sum")).reset_index()
    p["hold_rate"] = [f"{a / b:.3%}" for a, b in zip(p["holders"], p["labeled"])]
    p["add_rate"] = [f"{a / max(b - h, 1):.4%}" for a, b, h in zip(p["added"], p["labeled"], p["holders"])]
    p["share"] = [f"{a / max(p['added'].sum(), 1):.1%}" for a in p["added"]]
    p[["added", "dropped"]] = p[["added", "dropped"]].fillna(0).astype(int)
    p = p.sort_values("added", ascending=False)
    q = quality.sort_values("nulls", ascending=False).copy()
    q["null_rate"] = [f"{a / b:.2%}" for a, b in zip(q["nulls"], q["rows"])]
    n = int(q["rows"].iloc[0])
    low = [r.product for r in p.itertuples() if r.added < 200]
    L = ["# Santander: đánh giá dữ liệu", ""]
    if synthetic:
        L += ["> **DỮ LIỆU TỔNG HỢP** (simulators/santander/synth.py): không phải số liệu Santander.", ""]
    L += [f"{n:,} dòng (khách × tháng), {len(m)} tháng ({m['month'].min()[:7]} .. {last[:7]}). `labeled` = khách còn xuất hiện ở "
          "tháng sau nên biết kết quả; `buyers` = khách thêm ít nhất một sản phẩm ở tháng sau. Tháng cuối chưa có nhãn.", "",
          "## Theo tháng", "", table(m.to_dict("records"), ["month", "clients", "labeled", "buyers", "added", "buyer_rate"]),
          "## Theo sản phẩm (cộng mọi tháng có nhãn)", "",
          table(p.to_dict("records"), ["product", "hold_rate", "added", "dropped", "add_rate", "share"]),
          f"Dưới 200 lượt thêm trong toàn bộ dữ liệu: {', '.join(low) or 'không có'}. "
          f"Không đưa vào mô hình: {', '.join(DROPPED)}.", "",
          "## Giá trị thiếu theo thuộc tính", "", table(q.to_dict("records"), ["column_name", "nulls", "null_rate", "distinct_values"])]
    return "\n".join(L) + "\n"


def main(argv=None) -> int:
    """python -m recsys.santander: ghi recsys/v2/reports/santander/data.md."""
    root = os.environ.get("SANTANDER_LAKE")
    if root:
        st, qu = (pd.read_parquet(pathlib.Path(root) / n) for n in ("stats", "quality"))
    else:
        from .data import athena_df

        st, qu = (athena_df(f"SELECT * FROM {TABLE}_{n}", use_cache=False) for n in ("stats", "quality"))
    if is_synthetic():
        print(data_report(st, qu, synthetic=True))        # chỉ in: không để số giả lẫn vào thư mục báo cáo
        return 0
    out = pathlib.Path(__file__).resolve().parent / "v2" / "reports" / "santander" / "data.md"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(data_report(st, qu), encoding="utf-8")
    print(f"bao cao {out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
