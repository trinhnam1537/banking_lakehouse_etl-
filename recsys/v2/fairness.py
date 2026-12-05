"""Thí nghiệm CÔNG BẰNG (docs/KE-HOACH-HOAN-THIEN.md P0-2): mô hình có cần thuộc tính được bảo vệ không?

    python -m recsys.v2.fairness            # corebank, ~3 phút -> reports/corebank/fairness.{md,json}

Ẩn tuổi / giới / vùng khỏi LÝ DO (explain.py) chưa đủ: mô hình vẫn dùng chúng để chấm điểm (31% tỉ trọng SHAP ở gợi
ý hạng 1). Thí nghiệm so ba bản, cùng tập test thời gian, cùng tham số, 3 seed:

  full            mọi đặc trưng (champion hiện tại)
  no_protected    bỏ thuộc tính được bảo vệ: giới tính (is_male), tuổi (age), vùng (region_code)
  no_proxies      bỏ thêm đặc trưng đại diện vị trí: 5 đặc trưng quận (district_*)

Đo:
  - độ chính xác: Hit@1, MAP@3, PR-AUC theo sản phẩm;
  - CHẤT LƯỢNG theo nhóm: MAP@3 theo giới / nhóm tuổi / vùng, tỉ số nhóm xấu nhất / tốt nhất;
  - CƠ HỘI được chào: tỉ lệ khách được chào từng sản phẩm ở hạng 1, theo nhóm. Chênh lệch giữa hai nhóm (demographic
    parity gap) và tỉ số (disparate impact; < 0,8 là dấu hiệu bất lợi theo "quy tắc 4/5").
Thẻ junior có LUẬT tuổi (25-60) trong ontology: chênh lệch theo tuổi của sản phẩm này là chính sách, không phải
thiên lệch của mô hình; báo cáo tách riêng.
"""

from __future__ import annotations

import json
import sys
import time
from dataclasses import replace

import lightgbm  # noqa: F401
import numpy as np
import pandas as pd

from recsys import metrics as M
from recsys.metrics import table

from . import evaluate as EV
from .data import load, matrices
from .model import Ranker
from .run import REPORTS

PROTECTED = ("is_male", "age", "region_code")
PROXIES = ("district_avg_salary", "district_unemployment_96", "district_urban_ratio", "district_inhabitants",
           "district_entrepreneurs_per_1000")
VARIANTS = {"full": (), "no_protected": PROTECTED, "no_proxies": PROTECTED + PROXIES}
LABEL = {"full": "Đầy đủ", "no_protected": "Bỏ giới / tuổi / vùng", "no_proxies": "Bỏ thêm đặc trưng quận"}
N_SEEDS = 3


def groups(d: pd.DataFrame) -> dict:
    age = pd.cut(d["age"], [0, 30, 45, 60, 200], labels=["<30", "30-44", "45-59", "60+"], right=False).astype(str)
    return {"giới": np.where(d["is_male"] == 1, "nam", "nữ"), "tuổi": age.to_numpy(), "vùng": d["region"].astype(str).to_numpy()}


def without(ds, drop):
    feats = [f for f in ds.features if f not in drop]
    return replace(ds, features=feats, categorical=[c for c in ds.categorical if c in feats])


def fit_eval(ds, seed: int):
    m = Ranker.fit(ds, log=lambda *_: None, params={"seed": seed})
    te = ds.split("test").reset_index(drop=True)
    Y, E = matrices(ds, te)
    R, P = m.rank_scores(ds, te), m.predict(ds, te)
    out = {"ranking": EV.ranking(Y, R, E),
           "pr_auc": {c: M.per_product(Y[E[:, j], j], P[E[:, j], j])["pr_auc"] for j, c in enumerate(ds.domain.codes)}}
    g = groups(te)
    top1 = np.argmax(np.where(E, R, -np.inf), 1)
    has_any = E.any(1)
    out["groups"] = {}
    for name, lab in g.items():
        rows = []
        for v in sorted(set(lab)):
            s = lab == v
            rk = EV.ranking(Y[s], R[s], E[s])
            rate = {c: float(((top1 == j) & has_any & s).sum() / max((has_any & s).sum(), 1))
                    for j, c in enumerate(ds.domain.codes)}
            rows.append({"group": v, "n": int(s.sum()), "map@3": rk.get("map@3"), "rows": rk.get("rows", 0),
                         **{f"top1_{c}": r for c, r in rate.items()}})
        maps = [r["map@3"] for r in rows if r["map@3"] is not None and r["rows"] >= 30]
        di = {}
        for c in ds.domain.codes:
            rates = [r[f"top1_{c}"] for r in rows if r["n"] >= 200]
            if rates and max(rates) > 0:
                di[c] = {"gap": float(max(rates) - min(rates)), "ratio": float(min(rates) / max(rates))}
        out["groups"][name] = {"rows": rows, "map_ratio": float(min(maps) / max(maps)) if maps else None,
                               "parity": di}
    imp = m.booster.feature_importance("gain")
    out["protected_gain_share"] = float(sum(v for f, v in zip(m.fcols, imp) if f in PROTECTED + PROXIES)
                                        / max(imp.sum(), 1e-9))
    return out


def run(log=print) -> dict:
    t0 = time.time()
    base = load("corebank")
    res = {"domain": "corebank", "variants": {}}
    for name, drop in VARIANTS.items():
        ds = without(base, drop)
        res["variants"][name] = [fit_eval(ds, s) for s in range(N_SEEDS)]
        log(f"  {name}: MAP@3 " + ", ".join(f"{r['ranking']['map@3']:.4f}" for r in res["variants"][name]))
    res["seconds"] = round(time.time() - t0, 1)
    out = REPORTS / "corebank"
    (out / "fairness.json").write_text(json.dumps(res, ensure_ascii=False, indent=1, default=float), encoding="utf-8")
    (out / "fairness.md").write_text(to_md(res, base.domain.codes), encoding="utf-8")
    log(f"  bao cao {out / 'fairness.md'} [{res['seconds']}s]")
    return res


def _ms(v):
    v = [x for x in v if x is not None]
    return f"{np.mean(v):.4f} ± {np.std(v):.4f}" if v else "-"


def to_md(r: dict, codes) -> str:
    V = r["variants"]
    L = [f"# Công bằng: mô hình có cần thuộc tính được bảo vệ? (corebank, {time.strftime('%Y-%m-%d')})", "",
         f"Cùng tập test thời gian (2022-01..09), cùng tham số, {N_SEEDS} seed (trung bình ± độ lệch chuẩn). "
         "Sinh bởi `python -m recsys.v2.fairness`.", "",
         "## 1. Độ chính xác", "", "| Chỉ số | " + " | ".join(LABEL[k] for k in V) + " |", "|---|" + "---:|" * len(V)]
    for k in ("hit@1", "map@3", "ndcg@3"):
        L.append(f"| {k} | " + " | ".join(_ms([s["ranking"][k] for s in V[v]]) for v in V) + " |")
    for c in codes:
        L.append(f"| PR-AUC {c} | " + " | ".join(_ms([s["pr_auc"][c] for s in V[v]]) for v in V) + " |")
    L.append("| Tỉ trọng gain của thuộc tính bảo vệ + đại diện | "
             + " | ".join(_ms([s["protected_gain_share"] for s in V[v]]) for v in V) + " |")
    L += ["", "## 2. Chất lượng theo nhóm: MAP@3 nhóm xấu nhất / tốt nhất (1 = đều nhau)", "",
          "| Nhóm | " + " | ".join(LABEL[k] for k in V) + " |", "|---|" + "---:|" * len(V)]
    for g in V["full"][0]["groups"]:
        L.append(f"| {g} | " + " | ".join(_ms([s["groups"][g]["map_ratio"] for s in V[v]]) for v in V) + " |")
    L += ["", "## 3. Cơ hội được chào (hạng 1): tỉ số nhóm thấp nhất / cao nhất (quy tắc 4/5: < 0,8 là bất lợi)", "",
          "| Nhóm | Sản phẩm | " + " | ".join(LABEL[k] for k in V) + " |", "|---|---|" + "---:|" * len(V)]
    for g in V["full"][0]["groups"]:
        for c in codes:
            vals = [[s["groups"][g]["parity"].get(c, {}).get("ratio") for s in V[v]] for v in V]
            if all(x is None for vv in vals for x in vv):
                continue
            note = " (luật tuổi trong ontology)" if (g == "tuổi" and c == "card_junior") else ""
            L.append(f"| {g} | {c}{note} | " + " | ".join(_ms(vv) for vv in vals) + " |")
    L += ["", "## 4. Chi tiết nhóm (bản đầy đủ, seed 0)", ""]
    for g, x in V["full"][0]["groups"].items():
        L += [f"**{g}**", "", table(x["rows"], ["group", "n", "rows", "map@3"] + [f"top1_{c}" for c in codes])]
    return "\n".join(L)


if __name__ == "__main__":
    sys.stdout.reconfigure(encoding="utf-8")
    run()
