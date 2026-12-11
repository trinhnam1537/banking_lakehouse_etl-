"""Nạp dữ liệu hệ gợi ý v2: mọi miền trả cùng hợp đồng `Dataset` (nhãn, elig_*, đặc trưng, split), đọc qua Athena dưới persona."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Dict, List

import numpy as np
import pandas as pd

from .config import BERKA, COREBANK, DOMAINS, MBD, SANTANDER, Domain

OWN_SUFFIX = ("lag1", "lag2", "lag3", "cnt", "since", "rate", "ever", "recent3")


@dataclass
class Dataset:
    domain: Domain
    df: pd.DataFrame
    features: List[str]
    own: Dict[str, Dict[str, str]]                 # code -> {own_<s>: cột}
    categorical: List[str] = field(default_factory=list)
    segments: Dict[str, str] = field(default_factory=dict)    # tên phân khúc -> cột
    id_col: str = "client_id"
    month_col: str = "month"
    weight_col: str = ""                            # train lấy mẫu không đều: cột trọng số bù (rỗng = đều)
    meta: Dict = field(default_factory=dict)        # đi vào model card (vd bảng mã phân loại để phục vụ)

    @property
    def own_names(self) -> List[str]:
        return sorted({k for m in self.own.values() for k in m})

    def split(self, name: str) -> pd.DataFrame:
        return self.df[self.df["split"] == name]


def load_mbd(use_cache: bool = True) -> Dataset:
    from recsys import mbd
    from recsys.bench.features import FEATURES_V2, add_v2
    from recsys.data import athena_df

    df = add_v2(athena_df(mbd.FEATURE_SQL, use_cache=use_cache))
    df["month"] = df["report_month"]
    for c in MBD.codes:
        df[f"elig_{c}"] = True                      # MBD: sản phẩm mua lặp được, luôn đủ điều kiện
    own = {c: {f"own_{s}": f"t{c}_{s}" for s in OWN_SUFFIX} for c in MBD.codes}
    df["seg_activity"] = np.where(df["trx_m"] > 0, "co giao dich thang nay", "khong giao dich")
    df["seg_history"] = np.where(df["any_cnt"] > 0, "da tung mua", "chua tung mua")
    df["seg_tenure"] = pd.cut(df["midx"], [-1, 2, 5, 8, 99], labels=["0-2 thang", "3-5", "6-8", "9+"]).astype(str)
    return Dataset(MBD, df, list(FEATURES_V2), own,
                   segments={"hoat dong": "seg_activity", "lich su mua": "seg_history", "tham nien": "seg_tenure"})


def region_codes(region: pd.Series, categories=None) -> np.ndarray:
    """Mã vùng cho `region_code`; khi phục vụ phải truyền `categories` đã lưu lúc huấn luyện để mã không lệch."""
    cats = list(categories) if categories is not None else sorted(region.dropna().astype(str).unique())
    return pd.Categorical(region.astype(str), categories=cats).codes


def _finish_uc2(domain: Domain, df: pd.DataFrame, region_categories=None, drop_ineligible: bool = True) -> Dataset:
    from recsys import berka

    df["region_code"] = region_codes(df["region"], region_categories)
    for p in berka.PRODUCTS:
        df[f"elig_{p}"] = df[f"elig_{p}"].astype(bool)
    keep = domain.codes
    if drop_ineligible:
        df = df[df[[f"elig_{c}" for c in keep]].any(axis=1)].reset_index(drop=True)
    df["seg_tenure"] = pd.cut(df["tenure_months"], [0, 6, 12, 24, 999],
                              labels=["<=6 thang", "7-12", "13-24", ">24"]).astype(str)
    df["seg_gender"] = np.where(df["is_male"] == 1, "nam", "nu")
    df["seg_region"] = df["region"].astype(str)
    df["seg_balance"] = pd.qcut(df["avg_balance_3m"].rank(method="first"), 3, labels=["thap", "vua", "cao"]).astype(str)
    return Dataset(domain, df, list(berka.FEATURES), {c: {} for c in keep}, categorical=["region_code"],
                   segments={"tham nien": "seg_tenure", "gioi tinh": "seg_gender", "vung": "seg_region",
                             "so du": "seg_balance"})


def load_berka(use_cache: bool = True) -> Dataset:
    from recsys import berka
    from recsys.data import athena_df

    return _finish_uc2(BERKA, athena_df(berka.SQL, use_cache=use_cache))


def load_corebank(use_cache: bool = True, table: str = "track_a_pretrain.uc2_next_product_corebank",
                  region_categories=None) -> Dataset:
    """Core banking (Berka dời +24 năm + simulator): huấn luyện / đánh giá trên lịch sử tới 2022-12 (pre-train cắt
    nhãn ở LABEL_END, transforms/pretrain/uc2_next_product_corebank.py)."""
    from recsys import berka
    from recsys.data import athena_df

    return _finish_uc2(COREBANK, athena_df(berka.wide_sql(table), use_cache=use_cache),
                       region_categories)


def load_santander(use_cache: bool = True) -> Dataset:
    from recsys import santander as S

    df, cats = S.prepare(S.read(use_cache))
    return Dataset(SANTANDER, df, list(S.FEATURES), {c: {f"own_{s}": f"{c}_{s}" for s in S.OWN} for c in SANTANDER.codes},
                   categorical=[f"{c}_code" for c in S.CATS], weight_col="weight", meta={"category_maps": cats},
                   segments={"phan khuc": "seg_segment", "hoat dong": "seg_active", "tuoi": "seg_age", "gioi tinh": "seg_sex"})


def serving_frame(domain: str, region_categories=None, use_cache: bool = False, month: str = "") -> Dataset:
    """Tháng LIVE mới nhất để chấm điểm (corebank: gold corebank_client_month). Không cache mặc định: luôn mới.
    Giữ cả khách đã giữ mọi sản phẩm (không có gì để chào, nhưng vẫn cần dòng "vì sao không")."""
    from recsys import berka
    from recsys.data import athena_df

    if domain != "corebank":
        raise ValueError("serving_frame chi co cho corebank (berka dung ban chup cuoi cua pre-train)")
    if month and not __import__("re").fullmatch(r"\d{4}-\d{2}-\d{2}", month):
        raise ValueError("month phai YYYY-MM-DD")
    return _finish_uc2(COREBANK, athena_df(berka.serving_sql("track_a_gold.corebank_client_month", month=month),
                                           use_cache=use_cache), region_categories, drop_ineligible=False)


def load(domain: str, use_cache: bool = True) -> Dataset:
    if domain not in DOMAINS:
        raise ValueError(f"mien {domain!r} khong co; chon {sorted(DOMAINS)}")
    return {"mbd": load_mbd, "berka": load_berka, "corebank": load_corebank,
            "santander": load_santander}[domain](use_cache)


def popularity(ds: Dataset, d: pd.DataFrame) -> np.ndarray:
    """Tỉ lệ mua trên khách đủ điều kiện theo sản phẩm, có trọng số nếu `d` là mẫu không đều."""
    Y, E = matrices(ds, d)
    if ds.weight_col:
        w = d[ds.weight_col].to_numpy(float)[:, None]
        return (Y * w).sum(0) / np.maximum((E * w).sum(0), 1)
    return Y.sum(0) / np.maximum(E.sum(0), 1)


def matrices(ds: Dataset, d: pd.DataFrame):
    """(Y, E): nhãn và đủ điều kiện dạng ma trận (n, K) theo thứ tự domain.codes."""
    Y = d[ds.domain.labels].fillna(0).astype(int).to_numpy()
    E = d[[f"elig_{c}" for c in ds.domain.codes]].astype(bool).to_numpy()
    return Y * E, E
