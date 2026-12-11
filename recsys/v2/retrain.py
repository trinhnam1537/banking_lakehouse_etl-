"""Huấn luyện lại có kiểm soát: challenger học tháng live (bỏ cặp đã được chào), qua cổng `decide` mới thành ứng viên chờ duyệt."""

from __future__ import annotations

import argparse
import datetime as dt
import json
import sys
import time
from typing import Dict, Iterable, List, Set, Tuple

import lightgbm  # noqa: F401  (import trước numpy/pandas trên Windows)
import numpy as np
import pandas as pd

from . import evaluate as EV
from .data import Dataset, load_corebank, matrices
from .run import REGISTRY, REPORTS

LIVE_TABLE = "uc2_next_product_corebank_live"
HORIZON = 3
VALID_MONTHS = TEST_MONTHS = 6
# Cổng thay champion: MAP@3 phải tốt hơn thật; hiệu chỉnh và từng nhóm khách không được xấu đi quá mức này
MAX_ECE_INCREASE = 0.005
MAX_SEGMENT_DROP = 0.02
MIN_SEGMENT_ROWS = 100


def _month(s) -> dt.date:
    d = pd.Timestamp(str(s)[:10]).date()
    return d.replace(day=1)


def _add(m: dt.date, k: int) -> dt.date:
    y, mm = divmod(m.month - 1 + k, 12)
    return dt.date(m.year + y, mm + 1, 1)


def windows(label_end: str) -> Dict[str, str]:
    """Mốc chia tập trượt theo tháng cuối có đủ nhãn: 6 tháng test mới nhất, 6 tháng valid ngay trước đó."""
    last_feature_month = _add(_month(label_end), -HORIZON)
    test = _add(last_feature_month, 1 - TEST_MONTHS)
    return {"COREBANK_VALID_START": str(_add(test, -VALID_MONTHS)), "COREBANK_TEST_START": str(test)}


def embargo(ds: Dataset, splits: Dict[str, str], horizon: int = HORIZON) -> Dict[str, int]:
    """Bỏ các tháng cuối của train / valid có cửa sổ nhãn (m, m + horizon] lấn sang tập kế tiếp."""
    m = ds.df[ds.month_col].map(_month)
    cut = {"train": _add(_month(splits["COREBANK_VALID_START"]), -horizon),
           "valid": _add(_month(splits["COREBANK_TEST_START"]), -horizon)}
    drop = np.zeros(len(ds.df), dtype=bool)
    n = {}
    for name, last in cut.items():
        hit = ((ds.df["split"] == name) & (m > last)).to_numpy()
        n[name] = int(hit.sum())
        drop |= hit
    ds.df = ds.df[~drop].reset_index(drop=True)
    return n


def mean_ece(ds: Dataset, d: pd.DataFrame, model) -> float:
    """Sai số hiệu chỉnh trung bình các sản phẩm, trên dòng đủ điều kiện."""
    Y, E = matrices(ds, d)
    P = model.predict(ds, d)
    return float(np.mean([EV.calibration(Y[E[:, j], j], P[E[:, j], j])["ece"] for j in range(Y.shape[1]) if E[:, j].any()]))


def segment_drops(ds: Dataset, te: pd.DataFrame, Y, E, S_new, S_old) -> List[Dict]:
    """MAP@3 ứng viên trừ champion trong từng nhóm khách đủ lớn (thâm niên, giới tính, vùng, số dư)."""
    out = []
    for name, col in ds.segments.items():
        seg = te[col].astype(str).to_numpy()
        old = {r["segment"]: r["map@3"] for r in EV.by_segment(seg, Y, S_old, E, MIN_SEGMENT_ROWS)["rows"]}
        for r in EV.by_segment(seg, Y, S_new, E, MIN_SEGMENT_ROWS)["rows"]:
            out.append({"segment": f"{name}: {r['segment']}", "rows": r["rows"], "diff": r["map@3"] - old[r["segment"]]})
    return sorted(out, key=lambda x: x["diff"])


def decide(map3_ci_low: float, ece_new: float, ece_old: float, segments: List[Dict]) -> Dict:
    """Cổng thay champion: trả từng điều kiện để báo cáo nói rõ trượt ở đâu."""
    worst = segments[0]["diff"] if segments else 0.0
    checks = {"map3_tot_hon": map3_ci_low > 0, "hieu_chinh": ece_new <= ece_old + MAX_ECE_INCREASE,
              "nhom_khach": worst >= -MAX_SEGMENT_DROP}
    return {"checks": checks, "decision": "candidate" if all(checks.values()) else "keep_champion"}


def treated_index(docs: Iterable[Dict]) -> Dict[Tuple[str, str], List[dt.date]]:
    """(client_id, product) -> các tháng chấm mà cặp này được CHÀO (holdout không tính)."""
    out: Dict[Tuple[str, str], List[dt.date]] = {}
    for d in docs:
        s = _month(d["scored_month"])
        for o in d.get("offers", []):
            out.setdefault((str(o["client_id"]), o["product"]), []).append(s)
    return out


def mask_treated(ds: Dataset, docs: Iterable[Dict], horizon: int = HORIZON) -> Dict[str, int]:
    """Đặt elig_p = False cho cặp được chào trong cửa sổ nhãn (m, m + horizon]; bỏ dòng không còn sản phẩm nào."""
    idx = treated_index(docs)
    df = ds.df
    months = df[ds.month_col].map(_month)
    cids = df[ds.id_col].astype(str)
    n = {}
    for p in ds.domain.codes:
        col = f"elig_{p}"
        hit = np.zeros(len(df), dtype=bool)
        for i, (c, m) in enumerate(zip(cids, months)):
            when = idx.get((c, p))
            if when and any(m < s <= _add(m, horizon) for s in when):
                hit[i] = True
        n[p] = int((hit & df[col].to_numpy()).sum())
        df.loc[hit, col] = False
    keep = df[[f"elig_{c}" for c in ds.domain.codes]].any(axis=1)
    ds.df = df[keep].reset_index(drop=True)
    n["rows_dropped"] = int((~keep).sum())
    return n


def label_end_from_data() -> str:
    """Tháng trọn vẹn cuối cùng của dữ liệu live (silver core banking)."""
    from recsys.data import athena_df

    d = athena_df("SELECT CAST(max(trans_date) AS varchar) AS d FROM silver_corebank.trans", use_cache=False)
    last = pd.Timestamp(str(d["d"].iat[0])).date()
    return str(_add(last.replace(day=1), -1))


def run(label_end: str = "", glue: bool = True, push: bool = True, log=print) -> dict:
    """Train ứng viên, so với champion, ghi báo cáo. KHÔNG thay champion: việc đó của `recsys.v2.pipeline approve`."""
    from . import online_loop as OL
    from . import refresh as RF
    from .model import Ranker
    from .run import cmd_train

    t0 = time.time()
    label_end = label_end or label_end_from_data()
    splits = windows(label_end)
    log(f"LABEL_END {label_end}; train < {splits['COREBANK_VALID_START']} <= valid < {splits['COREBANK_TEST_START']} <= test")
    if glue:
        RF.run_glue("pretrain.uc2_next_product_corebank", "fingraph-dev-pretrain-spark",
                    extra={"--COREBANK_OUT_TABLE": LIVE_TABLE, "--COREBANK_LABEL_END": label_end,
                           **{f"--{k}": v for k, v in splits.items()}})
    champ = Ranker.load(REGISTRY, "corebank")
    ds = load_corebank(use_cache=False, table=f"track_a_pretrain.{LIVE_TABLE}",
                       region_categories=champ.meta.get("region_categories"))
    first_test = str(ds.split("test")[ds.month_col].min())[:10]
    if first_test != splits["COREBANK_TEST_START"]:
        raise SystemExit(f"bang {LIVE_TABLE} chia tap tu {first_test}, can {splits['COREBANK_TEST_START']}: chay lai pre-train")
    docs = OL.load_offer_history(latest_only=False)
    masked = mask_treated(ds, docs)
    log(f"  bo cap da duoc chao trong cua so nhan: {masked} ({len(docs)} lan cham co danh sach chao)")
    gap = embargo(ds, splits)
    log(f"  bo thang co nhan lan sang tap sau: {gap}")
    te = ds.split("test")
    Y, E = matrices(ds, te)
    log(f"  champion {champ.meta.get('version')}; huan luyen ung vien ...")
    chal = cmd_train(ds, log=log, promote=False)
    S = {"champion": champ.rank_scores(ds, te), "challenger": chal.rank_scores(ds, te)}
    tr = ds.split("train")
    Ytr, Etr = matrices(ds, tr)
    pop = Ytr.sum(0) / np.maximum(Etr.sum(0), 1)
    S["popularity"] = np.tile(pop, (len(te), 1))
    segs = segment_drops(ds, te, Y, E, S["challenger"], S["champion"])
    ece = {"champion": mean_ece(ds, te, champ), "challenger": mean_ece(ds, te, chal)}
    res = {"label_end": label_end, "splits": splits, "masked": masked, "embargo": gap, "n_test": len(te),
           "test_months": sorted(map(str, set(te[ds.month_col]))), "positives": Y.sum(0).tolist(),
           "codes": list(ds.domain.codes), "champion": champ.meta.get("version"), "challenger": chal.meta.get("version"),
           "ranking": {k: EV.ranking(Y, s, E) for k, s in S.items()},
           "diff": EV.bootstrap_diff(Y, S["challenger"], S["champion"], E, groups=te[ds.id_col].to_numpy()),
           "ece": ece, "segments": segs,
           "per_product": {k: EV.per_product(Y, s, E, ds.domain.codes) for k, s in S.items() if k != "popularity"}}
    res.update(decide(res["diff"]["map@3"][1], ece["challenger"], ece["champion"], segs))
    if push:
        RF.push_registry(version=chal.meta["version"], log=log)
    res["seconds"] = time.time() - t0
    out = REPORTS / "corebank"
    out.mkdir(parents=True, exist_ok=True)
    (out / "retrain.json").write_text(json.dumps(res, ensure_ascii=False, indent=1, default=float), encoding="utf-8")
    (out / "retrain.md").write_text(to_md(res), encoding="utf-8")
    log(f"  {res['decision']} {res['checks']}; bao cao {out / 'retrain.md'} [{res['seconds']:.0f}s]")
    return res


CHECK_VI = {"map3_tot_hon": "MAP@3 tốt hơn champion (cận dưới CI 95% > 0)",
            "hieu_chinh": f"Sai số hiệu chỉnh không tăng quá {MAX_ECE_INCREASE}",
            "nhom_khach": f"Không nhóm khách nào giảm MAP@3 quá {MAX_SEGMENT_DROP}"}


def to_md(r: dict) -> str:
    rk = r["ranking"]
    d = r["diff"]
    worst = r["segments"][0] if r["segments"] else None
    seen = {"map3_tot_hon": f"{d['map@3'][0]:+.4f} [{d['map@3'][1]:+.4f}; {d['map@3'][2]:+.4f}]",
            "hieu_chinh": f"{r['ece']['champion']:.4f} → {r['ece']['challenger']:.4f}",
            "nhom_khach": f"xấu nhất {worst['segment']}: {worst['diff']:+.4f}" if worst else "không có nhóm đủ lớn"}
    L = [f"# Huấn luyện lại có kiểm soát: champion và ứng viên (corebank, {time.strftime('%Y-%m-%d')})", "",
         f"Ứng viên học thêm các tháng live tới mốc nhãn {r['label_end']} (train < {r['splits']['COREBANK_VALID_START']} "
         f"<= valid < {r['splits']['COREBANK_TEST_START']} <= test). Tập test live: {r['n_test']:,} dòng, tháng "
         f"{', '.join(r['test_months'])}; số lượt mua theo sản phẩm {dict(zip(r['codes'], r['positives']))}.", "",
         f"Đã bỏ các cặp được chào trong cửa sổ nhãn (thiên lệch phản hồi): {r['masked']}; và các tháng có nhãn lấn sang tập "
         f"sau: {r['embargo']}. Sinh bởi `python -m recsys.v2.retrain`.", "",
         "| Mô hình | Hit@1 | MAP@3 | NDCG@3 | Số dòng có mua |", "|---|---:|---:|---:|---:|"]
    for k, name in (("champion", f"Champion `{r['champion']}`"), ("challenger", f"Ứng viên `{r['challenger']}`"),
                    ("popularity", "Độ phổ biến")):
        x = rk[k]
        L.append(f"| {name} | {x.get('hit@1', 0):.4f} | {x.get('map@3', 0):.4f} | {x.get('ndcg@3', 0):.4f} | {x.get('rows', 0):,} |")
    L += ["", "| Điều kiện thay champion | Đo được | Đạt |", "|---|---|---|"]
    L += [f"| {CHECK_VI[k]} | {seen[k]} | {'Có' if ok else '**Không**'} |" for k, ok in r["checks"].items()]
    L += ["", f"**Kết luận: {'ứng viên đạt, chờ người duyệt' if r['decision'] == 'candidate' else 'giữ champion'}.** "
          "CI tính bằng bootstrap theo khách.", ""]
    return "\n".join(L)


def main(argv=None) -> int:
    sys.stdout.reconfigure(encoding="utf-8")
    ap = argparse.ArgumentParser()
    ap.add_argument("--label-end", default="")
    ap.add_argument("--no-glue", action="store_true", help="dung bang pretrain live da co")
    ap.add_argument("--no-push", action="store_true", help="khong day ung vien len S3")
    a = ap.parse_args(argv)
    run(a.label_end, not a.no_glue, not a.no_push)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
