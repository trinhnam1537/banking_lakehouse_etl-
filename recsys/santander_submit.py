"""File nộp Kaggle Santander: 7 sản phẩm khách chưa giữ, dự đoán cho 2016-06 từ lịch sử tới 2016-05.

    $env:SANTANDER_LAKE = "data/santander/lake"
    python -m recsys.santander_submit data/santander/test_ver2.csv.zip
Mỗi mô hình một file .csv.gz ở data/santander/submission/. Trước khi ghi, cùng đoạn mã xuất dự đoán cho tháng test nội bộ
(đã có đáp án) rồi chấm lại từ chuỗi: phải ra đúng MAP@7 của báo cáo offline."""

from __future__ import annotations

import argparse
import json
import os
import pathlib
import sys

import lightgbm  # noqa: F401  (trước pandas trên Windows)
import numpy as np
import pandas as pd

from transforms.pretrain.uc2_next_product_santander import source_column

from . import santander as S

CHUNK = 100_000
TOP = 7
CODE = {source_column(p): p for p in S.PRODUCTS}


def top_products(score: np.ndarray, elig: np.ndarray, k: int = TOP) -> list:
    """Chuỗi tên cột nguồn của k sản phẩm điểm cao nhất mà khách CHƯA giữ."""
    names = np.array([source_column(p) for p in S.PRODUCTS])
    order = np.argsort(-np.where(elig, score, -np.inf), axis=1, kind="stable")[:, :k]
    ok = np.take_along_axis(elig, order, 1)
    return [" ".join(names[o[m]]) for o, m in zip(order, ok)]


def apk_from_strings(pred, truth, k: int = TOP) -> float:
    """MAP@7 đọc thẳng từ chuỗi đã xuất, viết độc lập với recsys.v2.evaluate để kiểm chéo. Khách không mua tính 0."""
    total = 0.0
    for p, t in zip(pred, truth):
        if not t:
            continue
        hit = ap = 0
        for i, x in enumerate(p.split()[:k]):
            if CODE[x] in t:
                hit += 1
                ap += hit / (i + 1)
        total += ap / min(len(t), k)
    return total / max(len(pred), 1)


def predict(raw: pd.DataFrame, scorers: dict, cats: dict) -> pd.DataFrame:
    parts = []
    for i in range(0, len(raw), CHUNK):
        d, _ = S.prepare(raw.iloc[i:i + CHUNK], cats)
        E = d[[f"elig_{p}" for p in S.PRODUCTS]].to_numpy(bool)
        parts.append(pd.DataFrame({"client_id": d["client_id"], **{n: top_products(f(d), E) for n, f in scorers.items()}}))
    return pd.concat(parts, ignore_index=True)


def main(argv=None) -> int:
    from .v2.data import load
    from .v2.model import Ranker
    from .v2.run import REGISTRY, REPORTS

    sys.stdout.reconfigure(encoding="utf-8")
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("test", help="test_ver2.csv hoặc .zip của Kaggle (chỉ dùng cột ncodpers)")
    a = ap.parse_args(argv)
    lake = pathlib.Path(os.environ["SANTANDER_LAKE"])
    ids = pd.read_csv(a.test, usecols=["ncodpers"])["ncodpers"].astype(np.int64)
    assert ids.is_unique, "ncodpers trung trong file test"

    ds = load("santander")
    m = Ranker.load(REGISTRY, "santander")
    cats = m.meta["category_maps"]
    assert cats == ds.meta["category_maps"], "bang ma cua champion khac du lieu dang doc"
    mc = S.multiclass_fit(ds.split("train"), ds.split("valid"))
    scorers = {"v2": lambda d: m.rank_scores(ds, d), "kaggle_multiclass": lambda d: S.multiclass_predict(mc, d)}

    # 1. Kiểm chéo trên tháng đã có đáp án
    te = pd.read_parquet(lake / "pretrain", columns=S.RAW,
                         filters=[("split", "=", "test"), ("client_bucket", "<", S.TEST_CLIENTS)])
    truth = [{p for p in S.PRODUCTS if int(y) >> S.BIT[p] & 1} for y in te["y_mask"]]
    back = predict(te, scorers, cats)
    rep = json.loads((REPORTS / "santander" / "offline.json").read_text(encoding="utf-8"))["ranking_at7"]
    for n in scorers:
        want = next(r["map@7_all"] for r in rep if (n in r["model"] if n != "v2" else "champion" in r["model"]))
        got = apk_from_strings(back[n], truth)
        print(f"  kiem cheo {n}: MAP@7 tu file {got:.6f}, bao cao offline {want:.6f}")
        if abs(got - want) > 1e-4:
            raise SystemExit(f"{n}: file xuat khong khop danh gia offline, dung lai")

    # 2. Dự đoán 2016-06
    live = pd.read_parquet(lake / "pretrain", columns=S.RAW, filters=[("split", "=", "live")])
    out = ids.to_frame("client_id").merge(predict(live, scorers, cats), on="client_id", how="left")
    miss = int(out["v2"].isna().sum())
    print(f"  {len(out):,} khach trong file test; {miss:,} khach khong co o thang 2016-05 (de trong)")
    dst = lake.parent / "submission"
    dst.mkdir(exist_ok=True)
    for n in scorers:
        f = dst / f"santander_{n}.csv.gz"
        out[["client_id", n]].rename(columns={"client_id": "ncodpers", n: "added_products"}).to_csv(f, index=False)
        z = pd.read_csv(f, keep_default_na=False)
        assert list(z.columns) == ["ncodpers", "added_products"] and (z["ncodpers"].to_numpy() == ids.to_numpy()).all()
        print(f"  {f} ({f.stat().st_size / 1e6:.1f} MB)")
    same = float((out["v2"] == out["kaggle_multiclass"]).mean())
    first = float((out["v2"].str.split().str[0] == out["kaggle_multiclass"].str.split().str[0]).mean())
    print(f"  hai mo hinh: giong het {same:.1%}, cung san pham dau {first:.1%}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
