"""Huấn luyện lại có kiểm soát (R2): challenger học thêm các tháng live, chỉ thay champion khi thắng có ý nghĩa.

Vì sao cần: báo cáo trôi tháng 2023-04 cho PSI điểm vay 0,84 (> 0,25). Champion học lịch sử Berka dời thời gian (tới
2022-12); khách live (simulator) có hành vi khác.

Thiết kế chống thiên lệch phản hồi (feedback loop):
  - Từ 2023-02 lượt mua chịu ảnh hưởng của CHÍNH lời chào (simulator: hệ số 1 + 1,5 × vị trí). Học / đánh giá trên các
    cặp đã được chào sẽ thưởng cho mô hình "đoán lại điều mình đã chào".
  - Vì vậy bỏ mọi cặp (khách, tháng chụp m, sản phẩm p) mà p được CHÀO cho khách trong cửa sổ nhãn (m, m + H] (lịch
    sử danh sách chào trên S3, recsys/v2/serve.export_offers). Nhóm holdout và khách không được chào giữ nguyên:
    đó là hành vi tự nhiên, không bị can thiệp.
  - Cùng tập test live đã lọc cho cả hai mô hình; bootstrap theo dòng. Thăng hạng khi cận dưới CI 95% của chênh lệch
    MAP@3 > 0; không thì giữ champion và ghi lý do.

    python -m recsys.v2.retrain [--label-end 2023-09-01] [--no-glue] [--promote-if-better]
"""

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
SPLITS = {"COREBANK_VALID_START": "2022-07-01", "COREBANK_TEST_START": "2023-01-01"}


def _month(s) -> dt.date:
    d = pd.Timestamp(str(s)[:10]).date()
    return d.replace(day=1)


def _add(m: dt.date, k: int) -> dt.date:
    y, mm = divmod(m.month - 1 + k, 12)
    return dt.date(m.year + y, mm + 1, 1)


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


def run(label_end: str = "", glue: bool = True, promote_if_better: bool = False, log=print) -> dict:
    from . import online_loop as OL
    from . import refresh as RF
    from .model import Ranker
    from .run import cmd_train

    t0 = time.time()
    label_end = label_end or label_end_from_data()
    log(f"LABEL_END {label_end}; train < {SPLITS['COREBANK_VALID_START']} <= valid < {SPLITS['COREBANK_TEST_START']} <= test")
    if glue:
        RF.run_glue("pretrain.uc2_next_product_corebank", "fingraph-dev-pretrain-spark",
                    extra={"--COREBANK_OUT_TABLE": LIVE_TABLE, "--COREBANK_LABEL_END": label_end,
                           **{f"--{k}": v for k, v in SPLITS.items()}})
    ds = load_corebank(use_cache=False, table=f"track_a_pretrain.{LIVE_TABLE}")
    docs = OL.load_offer_history(latest_only=False)
    masked = mask_treated(ds, docs)
    log(f"  bo cap da duoc chao trong cua so nhan: {masked} ({len(docs)} lan cham co danh sach chao)")
    te = ds.split("test")
    if not len(te):
        raise SystemExit("tap test live rong: chay them vong recsys.v2.cycle de co nhan")
    Y, E = matrices(ds, te)
    champ = Ranker.load(REGISTRY, "corebank")
    log(f"  champion {champ.meta.get('version')}; huan luyen challenger ...")
    chal = cmd_train(ds, log=log, promote=False)
    S = {"champion": champ.rank_scores(ds, te), "challenger": chal.rank_scores(ds, te)}
    tr = ds.split("train")
    Ytr, Etr = matrices(ds, tr)
    pop = Ytr.sum(0) / np.maximum(Etr.sum(0), 1)
    S["popularity"] = np.tile(pop, (len(te), 1))
    res = {"label_end": label_end, "splits": SPLITS, "masked": masked, "n_test": len(te),
           "test_months": sorted(map(str, set(te[ds.month_col]))), "positives": Y.sum(0).tolist(),
           "codes": list(ds.domain.codes), "champion": champ.meta.get("version"), "challenger": chal.meta.get("version"),
           "ranking": {k: EV.ranking(Y, s, E) for k, s in S.items()},
           "diff": EV.bootstrap_diff(Y, S["challenger"], S["champion"], E),
           "per_product": {k: EV.per_product(Y, s, E, ds.domain.codes) for k, s in S.items() if k != "popularity"}}
    lo = res["diff"]["map@3"][1]
    res["decision"] = "promote" if lo > 0 else "keep_champion"
    res["promoted"] = False
    if res["decision"] == "promote" and promote_if_better:
        (REGISTRY / "corebank" / "CHAMPION").write_text(chal.meta["version"], encoding="utf-8")
        RF.push_registry()
        res["promoted"] = True
    res["seconds"] = time.time() - t0
    out = REPORTS / "corebank"
    (out / "retrain.json").write_text(json.dumps(res, ensure_ascii=False, indent=1, default=float), encoding="utf-8")
    (out / "retrain.md").write_text(to_md(res), encoding="utf-8")
    log(f"  {res['decision']} (promoted={res['promoted']}); bao cao {out / 'retrain.md'} [{res['seconds']:.0f}s]")
    return res


def to_md(r: dict) -> str:
    rk = r["ranking"]
    d = r["diff"]
    L = [f"# Huấn luyện lại có kiểm soát: champion và challenger (corebank, {time.strftime('%Y-%m-%d')})", "",
         f"Challenger học thêm các tháng live tới mốc nhãn {r['label_end']} (train < {r['splits']['COREBANK_VALID_START']} "
         f"<= valid < {r['splits']['COREBANK_TEST_START']} <= test). Tập test live: {r['n_test']:,} dòng, tháng "
         f"{', '.join(r['test_months'])}; số lượt mua theo sản phẩm {dict(zip(r['codes'], r['positives']))}.", "",
         f"Đã bỏ các cặp được chào trong cửa sổ nhãn (thiên lệch phản hồi): {r['masked']}. Sinh bởi `python -m recsys.v2.retrain`.", "",
         "| Mô hình | Hit@1 | MAP@3 | NDCG@3 | Số dòng có mua |", "|---|---:|---:|---:|---:|"]
    for k, name in (("champion", f"Champion `{r['champion']}`"), ("challenger", f"Challenger `{r['challenger']}`"),
                    ("popularity", "Độ phổ biến")):
        x = rk[k]
        L.append(f"| {name} | {x.get('hit@1', 0):.4f} | {x.get('map@3', 0):.4f} | {x.get('ndcg@3', 0):.4f} | {x.get('rows', 0):,} |")
    L += ["", f"Chênh lệch challenger − champion (bootstrap, CI 95%): MAP@3 {d['map@3'][0]:+.4f} "
          f"[{d['map@3'][1]:+.4f}; {d['map@3'][2]:+.4f}], Hit@1 {d['hit@1'][0]:+.4f} [{d['hit@1'][1]:+.4f}; {d['hit@1'][2]:+.4f}].", "",
          f"**Quyết định: {'thăng hạng challenger' if r['decision'] == 'promote' else 'giữ champion'}** "
          f"(luật: cận dưới CI 95% MAP@3 > 0){'; đã ghi CHAMPION và đẩy registry lên S3' if r['promoted'] else ''}.", ""]
    return "\n".join(L)


def main(argv=None) -> int:
    sys.stdout.reconfigure(encoding="utf-8")
    ap = argparse.ArgumentParser()
    ap.add_argument("--label-end", default="")
    ap.add_argument("--no-glue", action="store_true", help="dung bang pretrain live da co")
    ap.add_argument("--promote-if-better", action="store_true")
    a = ap.parse_args(argv)
    run(a.label_end, not a.no_glue, a.promote_if_better)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
