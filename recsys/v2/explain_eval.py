"""Đánh giá CHẤT LƯỢNG LÝ DO gợi ý (docs/RECSYS-V2.md mục 4 bổ sung; docs/ARCHITECTURE-ROLES.md mục 4).

    python -m recsys.v2.explain_eval            # corebank, tháng live -> reports/corebank/explain_eval.{md,json}

Một lý do "đẹp" chưa chắc đúng. Bộ đo này trả lời năm câu:
  1. Độ phủ          % gợi ý có >= 1 / >= 2 lý do (không tính dòng luật); % khách có "vì sao không" cho mọi sản phẩm
                     không được chào.
  2. Trung thực      dấu: lý do hành vi có SHAP > 0 cho ĐÚNG sản phẩm (phải 100%); giá trị: con số trong lý do bằng giá
                     trị trong dòng đặc trưng (phải 100%).
  3. Công bằng       số lý do dùng đặc trưng nhạy cảm (phải 0); tỉ trọng SHAP của đặc trưng nhạy cảm (báo cáo, không giấu).
  4. Thử xoá         thay các đặc trưng được nêu làm lý do bằng trung vị tổng thể -> xác suất của sản phẩm giảm bao nhiêu,
                     so với thay CÙNG SỐ đặc trưng hành vi ngẫu nhiên khác. Lý do có ý nghĩa thì giảm nhiều hơn.
  5. Ổn định         cùng khách, cùng sản phẩm hạng 1 ở tháng trước và tháng live: độ trùng (Jaccard) tập đặc trưng lý do.
"""

from __future__ import annotations

import json
import sys
import time

import lightgbm  # noqa: F401  (import trước numpy/pandas trên Windows)
import numpy as np
import pandas as pd

from . import explain as X
from . import serve as SV
from .data import serving_frame
from .model import Ranker
from .run import REGISTRY, REPORTS


def _score(ds, d, m):
    out = SV.recommend(ds, d, m, k=3)
    reasons = out.attrs.pop("reasons")
    out.attrs = {}            # pandas so sánh attrs khi merge / concat: DataFrame trong attrs -> lỗi
    return out, reasons


def deletion_test(ds, d, m, top: pd.DataFrame, R: pd.DataFrame, seed: int = 0) -> dict:
    rng = np.random.default_rng(seed)
    beh_all = [f for f in m.features if f in X.FEATURE_META and X.FEATURE_META[f].kind == "behaviour"]
    med = {f: float(d[f].median()) for f in beh_all}
    t1 = top[top["rank"] == 1]
    rows = d.set_index(d[ds.id_col].astype(str))
    drops_r, drops_x = [], []
    for _, rec in t1.iterrows():
        feats = list(R[(R.rec_uid == rec.rec_uid) & (R.reason_type == "behaviour")].feature)
        if not feats:
            continue
        others = [f for f in beh_all if f not in feats]
        rnd = list(rng.choice(others, size=min(len(feats), len(others)), replace=False))
        base = rows.loc[[rec.client_id]].reset_index(drop=True)
        j = ds.domain.codes.index(rec["product"])
        p0 = m.predict(ds, base)[0, j]
        a, b = base.copy(), base.copy()
        for f in feats:
            a[f] = med[f]
        for f in rnd:
            b[f] = med[f]
        drops_r.append(p0 - m.predict(ds, a)[0, j])
        drops_x.append(p0 - m.predict(ds, b)[0, j])
    dr, dx = np.array(drops_r), np.array(drops_x)
    return {"n": int(len(dr)), "mean_drop_reasons": float(dr.mean()) if len(dr) else None,
            "mean_drop_random": float(dx.mean()) if len(dx) else None,
            "share_reason_drop_gt_random": float((dr > dx).mean()) if len(dr) else None}


def run(log=print) -> dict:
    m = Ranker.load(REGISTRY, "corebank")
    cats = m.meta.get("region_categories")
    live = serving_frame("corebank", region_categories=cats)
    d = live.df
    top, R = _score(live, d, m)
    shown = R[R.status == "shown"]
    nonrule = shown[shown.reason_type != "rule_pass"].groupby("rec_uid").size().reindex(top.rec_uid).fillna(0)
    beh = shown[shown.reason_type == "behaviour"]
    rows = d.set_index(d[live.id_col].astype(str))
    val_ok = [np.isclose(float(rows.at[r.client_id, r.feature]), r.value) for r in beh.itertuples()]
    # khách có sản phẩm KHÔNG được chào thì phải có đúng một dòng "vì sao không" cho sản phẩm đó
    K = len(live.domain.codes)
    per_client = top.groupby("client_id").size()
    blocked = R[R.status == "blocked"].groupby("client_id").size()
    need = (K - per_client).reindex(d[live.id_col].astype(str)).fillna(K)
    have = blocked.reindex(need.index).fillna(0)
    sens = set(f for f, x in X.FEATURE_META.items() if x.kind not in X.SHOWABLE)
    res = {"model_version": m.meta.get("version"), "month": str(d["month"].max()), "clients": int(len(d)),
           "recommendations": int(len(top)),
           "coverage": {"ge1": float((nonrule >= 1).mean()), "ge2": float((nonrule >= 2).mean()),
                        "why_not_complete": float((have == need).mean())},
           "reason_types": shown.reason_type.value_counts().to_dict(),
           "blocked_types": R[R.status == "blocked"].reason_type.value_counts().to_dict(),
           "faithful_sign": float((beh.shap > 0).mean()) if len(beh) else None,
           "faithful_value": float(np.mean(val_ok)) if val_ok else None,
           "sensitive_reasons": int(shown.feature.isin(sens).sum()),
           "sensitive_shap_share_top1": float(top.sensitive_share.dropna().mean()),
           "top_behaviour_features": beh.feature.value_counts().head(8).to_dict()}
    log("  thu xoa ...")
    res["deletion"] = deletion_test(live, d, m, top, R)
    # ổn định: tháng liền trước (lịch sử) so với tháng live
    prev_month = (pd.Timestamp(res["month"]) - pd.offsets.MonthBegin(1)).strftime("%Y-%m-%d")
    prev = serving_frame("corebank", region_categories=cats, month=prev_month)
    top_p, R_p = _score(prev, prev.df, m)
    a = top[top["rank"] == 1][["client_id", "product", "rec_uid"]]
    b = top_p[top_p["rank"] == 1][["client_id", "product", "rec_uid"]]
    both = a.merge(b, on=["client_id", "product"], suffixes=("", "_p"))
    fa = R[R.reason_type == "behaviour"].groupby("rec_uid").feature.apply(set)
    fb = R_p[R_p.reason_type == "behaviour"].groupby("rec_uid").feature.apply(set)
    jac = []
    for r in both.itertuples():
        x, y = fa.get(r.rec_uid, set()), fb.get(r.rec_uid_p, set())
        if x or y:
            jac.append(len(x & y) / len(x | y))
    res["stability"] = {"prev_month": prev_month, "same_top1_share": float(len(both) / max(len(a), 1)),
                        "reason_jaccard_mean": float(np.mean(jac)) if jac else None, "pairs": len(jac)}
    out = REPORTS / "corebank"
    (out / "explain_eval.json").write_text(json.dumps(res, ensure_ascii=False, indent=1, default=float), encoding="utf-8")
    (out / "explain_eval.md").write_text(to_md(res), encoding="utf-8")
    log(f"  bao cao {out / 'explain_eval.md'}")
    return res


def to_md(r: dict) -> str:
    c, dl, st = r["coverage"], r["deletion"], r["stability"]
    pct = lambda v: "-" if v is None else f"{v:.1%}"  # noqa: E731
    jac = "-" if st["reason_jaccard_mean"] is None else f"{st['reason_jaccard_mean']:.2f}"
    L = [f"# Chất lượng lý do gợi ý: corebank ({time.strftime('%Y-%m-%d')})", "",
         f"Mô hình `{r['model_version']}`, tháng chấm {r['month']}: {r['clients']:,} khách, {r['recommendations']:,} gợi ý. "
         "Sinh bởi `python -m recsys.v2.explain_eval`.", "",
         "| Câu hỏi | Chỉ số | Kết quả | Yêu cầu |", "|---|---|---:|---|",
         f"| Độ phủ | gợi ý có >= 1 lý do (không tính luật) | {pct(c['ge1'])} | báo cáo |",
         f"| | gợi ý có >= 2 lý do | {pct(c['ge2'])} | báo cáo |",
         f"| | khách có đủ \"vì sao không\" cho mọi sản phẩm không chào | {pct(c['why_not_complete'])} | 100% |",
         f"| Trung thực | lý do hành vi có SHAP > 0 cho đúng sản phẩm | {pct(r['faithful_sign'])} | 100% |",
         f"| | con số trong lý do = giá trị đặc trưng | {pct(r['faithful_value'])} | 100% |",
         f"| Công bằng | lý do dùng đặc trưng nhạy cảm | {r['sensitive_reasons']} | 0 |",
         f"| | tỉ trọng SHAP nhạy cảm / bối cảnh (gợi ý hạng 1) | {pct(r['sensitive_shap_share_top1'])} | báo cáo |",
         f"| Thử xoá | xác suất giảm khi xoá đặc trưng lý do (TB) | {dl['mean_drop_reasons']:.4f} | > ngẫu nhiên |",
         f"| | xác suất giảm khi xoá cùng số đặc trưng ngẫu nhiên (TB) | {dl['mean_drop_random']:.4f} | |",
         f"| | % gợi ý mà xoá lý do giảm nhiều hơn xoá ngẫu nhiên | {pct(dl['share_reason_drop_gt_random'])} | > 50% |",
         f"| Ổn định | khách giữ nguyên sản phẩm hạng 1 so với {st['prev_month']} | {pct(st['same_top1_share'])} | báo cáo |",
         f"| | Jaccard tập đặc trưng lý do (cùng khách, cùng sản phẩm) | {jac} | báo cáo |", "",
         "Loại lý do hiện: " + ", ".join(f"{k} {v:,}" for k, v in r["reason_types"].items()) + ".",
         "Loại \"vì sao không\": " + ", ".join(f"{k} {v:,}" for k, v in r["blocked_types"].items()) + ".",
         "Đặc trưng hay làm lý do hành vi nhất: " + ", ".join(f"`{k}` {v:,}" for k, v in r["top_behaviour_features"].items())
         + ".", ""]
    return "\n".join(L)


if __name__ == "__main__":
    sys.stdout.reconfigure(encoding="utf-8")
    run()
