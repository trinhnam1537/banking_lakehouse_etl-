"""Đánh giá ONLINE trên VÒNG PHẢN HỒI KHÉP KÍN (docs/KE-HOACH-HOAN-THIEN.md P1-6).

    python -m recsys.v2.online_loop [--window 2]     # -> reports/corebank/online_loop.{md,json}

Khác recsys/v2/online.py (khách ảo trả lời theo nhãn lịch sử): ở đây lượt mua là sự kiện NGHIỆP VỤ do simulator core
banking sinh (xu hướng ẩn + hiệu ứng khi được chào, simulators/corebank/purchase.py), đi qua đúng đường dữ liệu thật:
Postgres -> sourcing CDC -> silver -> gold corebank_product_event. Hệ gợi ý không biết mô hình ẩn.

Đầu vào:
  - danh sách chào đã xuất (track-a/gold/_exports/reco_offers/corebank/history/*.json): mỗi gợi ý có nhóm A/B; khách
    holdout (10%, băm ổn định) được chấm nhưng KHÔNG được chào;
  - lượt mua: track_a_gold.corebank_product_event, tháng mua trong [tháng chấm, tháng chấm + window).

Ba phép đo:
  1. A/B chính sách   khách được chào mua sản phẩm được chào: treatment (v2, giá trị kỳ vọng) vs control (độ phổ biến).
  2. Gia tăng         cùng loại cặp (khách, sản phẩm được gợi ý): tỉ lệ mua khi ĐƯỢC chào / khi holdout (không chào).
                      Simulator dùng hệ số thật 1 + UPLIFT × vị trí: phép đo kiểm chứng được.
  3. Dự đoán          trên holdout (không can thiệp): gợi ý hạng 1 trúng sản phẩm khách tự mua bao nhiêu.
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from typing import Dict, List, Tuple

import numpy as np
import pandas as pd

from .online import two_proportion
from .run import REPORTS


def load_offer_history(profile: str = "fg-analyst-mcp", region: str = "ap-southeast-1", latest_only: bool = True):
    import boto3

    sess = boto3.Session(profile_name=profile, region_name=region)
    loc = sess.client("glue").get_database(Name="track_a_gold")["Database"]["LocationUri"].rstrip("/")
    bucket, _, prefix = loc.removeprefix("s3://").partition("/")
    s3 = sess.client("s3")
    keys = sorted(o["Key"] for o in s3.list_objects_v2(Bucket=bucket, Prefix=f"{prefix}/_exports/reco_offers/corebank/history/")
                  .get("Contents", []))
    if not keys:
        raise SystemExit("chua co danh sach chao nao (python -m recsys.v2.refresh)")
    keys = keys[-1:] if latest_only else keys
    return [json.loads(s3.get_object(Bucket=bucket, Key=k)["Body"].read()) for k in keys]


def purchases_sql(start: str, window: int) -> str:
    return ("SELECT CAST(client_id AS varchar) AS client_id, product, CAST(acquired_month AS varchar) AS acquired_month "
            "FROM track_a_gold.corebank_product_event "
            f"WHERE acquired_month >= DATE '{start}' AND acquired_month < date_add('month', {int(window)}, DATE '{start}')")


def cluster(client_id: str) -> str:
    """'123@2023-05' -> '123': cụm bootstrap là khách thật khi gộp nhiều tháng (pooled)."""
    return str(client_id).split("@", 1)[0]


def evaluate(doc: dict, buys: pd.DataFrame, n_boot: int = 1000, seed: int = 0) -> dict:
    bought = set(zip(buys.client_id.astype(str), buys["product"]))
    off = pd.DataFrame(doc["offers"])
    hold = pd.DataFrame(doc["holdout"])
    off["bought"] = [(c, p) in bought for c, p in zip(off.client_id, off["product"])]
    hold["bought"] = [(c, p) in bought for c, p in zip(hold.client_id, hold["product"])]
    res = {"scored_month": doc["scored_month"], "model_version": doc["model_version"],
           "offers": int(len(off)), "holdout_pairs": int(len(hold)), "purchases_in_window": int(len(buys))}
    # 1. A/B chính sách: đơn vị = KHÁCH (mua ít nhất một sản phẩm được chào)
    cl = off.groupby(["variant", "client_id"]).bought.any().reset_index()
    a, b = cl[cl.variant == "control"], cl[cl.variant == "treatment"]
    res["ab"] = {"control": {"clients": int(len(a)), "converted": int(a.bought.sum())},
                 "treatment": {"clients": int(len(b)), "converted": int(b.bought.sum())},
                 "test": two_proportion(int(a.bought.sum()), len(a), int(b.bought.sum()), len(b)) if len(a) and len(b) else None}
    # Gộp nhiều tháng: đơn vị 'khách@tháng' của CÙNG khách không độc lập -> CI bootstrap theo KHÁCH THẬT (cụm)
    rng0 = np.random.default_rng(seed)
    if len(a) and len(b) and cl.client_id.str.contains("@").any():
        cl["cluster"] = cl.client_id.map(cluster)
        agg = cl.groupby(["variant", "cluster"]).bought.agg(["sum", "size"])
        ga, gb = agg.loc["control"], agg.loc["treatment"]
        diffs = []
        for _ in range(n_boot):
            sa = ga.iloc[rng0.integers(0, len(ga), len(ga))].sum()
            sb = gb.iloc[rng0.integers(0, len(gb), len(gb))].sum()
            diffs.append(sb["sum"] / sb["size"] - sa["sum"] / sa["size"])
        res["ab"]["cluster_ci"] = [float(np.percentile(diffs, 2.5)), float(np.percentile(diffs, 97.5))]
        res["ab"]["clusters"] = int(cl.cluster.nunique())
    # 2. Gia tăng theo vị trí: tỉ lệ mua của cặp được chào / cặp holdout cùng hạng
    rng = np.random.default_rng(seed)
    rows = []
    for rank in sorted(off["rank"].unique()):
        o, h = off[off["rank"] == rank], hold[hold["rank"] == rank]
        if not len(h):
            continue
        ro, rh = o.bought.mean(), h.bought.mean()
        boots = []
        o, h = o.assign(cluster=o.client_id.map(cluster)), h.assign(cluster=h.client_id.map(cluster))
        oc, hc = o.cluster.unique(), h.cluster.unique()
        og, hg = o.groupby("cluster").bought.agg(["sum", "size"]), h.groupby("cluster").bought.agg(["sum", "size"])
        for _ in range(n_boot):          # bootstrap theo KHÁCH THẬT (các cặp / các tháng của một khách không độc lập)
            so = og.loc[rng.choice(oc, len(oc))].sum()
            sh = hg.loc[rng.choice(hc, len(hc))].sum()
            if sh["sum"] > 0:
                boots.append((so["sum"] / so["size"]) / (sh["sum"] / sh["size"]))
        rows.append({"rank": int(rank), "offered_pairs": int(len(o)), "offered_rate": float(ro),
                     "holdout_pairs": int(len(h)), "holdout_rate": float(rh), "holdout_buys": int(h.bought.sum()),
                     "holdout_clusters": int(len(hc)),
                     "lift": float(ro / rh) if rh > 0 else None,
                     "lift_ci": [float(np.percentile(boots, 2.5)), float(np.percentile(boots, 97.5))] if boots else None})
    res["incremental"] = rows
    # 3. Dự đoán trên holdout (không can thiệp): gợi ý hạng 1 có trúng sản phẩm khách tự mua
    h1 = hold[hold["rank"] == 1]
    buyers = set(buys.client_id.astype(str))
    hb = h1[h1.client_id.isin(buyers)]
    res["holdout_prediction"] = {"clients": int(h1.client_id.nunique()), "buyers": int(hb.client_id.nunique()),
                                 "hit@1_among_buyers": float(hb.bought.mean()) if len(hb) else None}
    return res


def pooled(docs: List[dict], buys: pd.DataFrame, first_only: bool = False) -> Tuple[dict, pd.DataFrame]:
    """Gộp NHIỀU lần chào (một lần mỗi tháng, recsys/v2/cycle.py) thành một phép đo: mỗi lời chào chỉ tính lượt mua
    trong [tháng chấm, tháng chấm kế tiếp), vì simulator luôn dùng danh sách chào mới nhất. Đơn vị = (khách, tháng):
    khách được gắn hậu tố '@YYYY-MM' để A/B và bootstrap không trộn hai tháng của cùng khách vào một cặp.
    Cùng tháng chấm nhiều lần thì lấy lần xuất sau cùng (đó là bản simulator đã đọc)."""
    by: Dict[str, dict] = {}
    for d in docs:
        by[str(d["scored_month"])[:10]] = d
    months = sorted(by)
    b = buys.copy()
    b["m"] = b["acquired_month"].astype(str).str[:10]
    offers, hold, parts = [], [], []
    seen: set = set()                  # first_only: mỗi khách chỉ tính ở tháng ĐẦU TIÊN có trong danh sách (chống thiên
    for i, m in enumerate(months):     # lệch chọn mẫu động: khách holdout không mua nên cặp xu hướng thấp lặp lại mỗi tháng)
        keep = None
        if first_only:
            cur = {str(o["client_id"]) for o in by[m]["offers"] + by[m]["holdout"]}
            keep = cur - seen
            seen |= cur
        end = months[i + 1] if i + 1 < len(months) else "9999-12-31"
        tag = f"@{m[:7]}"
        offers += [{**o, "client_id": f"{o['client_id']}{tag}"} for o in by[m]["offers"]
                   if keep is None or str(o["client_id"]) in keep]
        hold += [{**o, "client_id": f"{o['client_id']}{tag}"} for o in by[m]["holdout"]
                 if keep is None or str(o["client_id"]) in keep]
        w = b[(b["m"] >= m) & (b["m"] < end)]
        parts.append(pd.DataFrame({"client_id": w["client_id"].astype(str) + tag, "product": w["product"],
                                   "acquired_month": w["acquired_month"]}))
    doc = {"scored_month": f"{months[0]} .. {months[-1]} ({len(months)} lần chào)",
           "model_version": ", ".join(sorted({str(d["model_version"]) for d in by.values()})),
           "offers": offers, "holdout": hold, "months": months}
    return doc, pd.concat(parts, ignore_index=True) if parts else buys.iloc[:0]


def to_md(r: dict, truth_uplift: float) -> str:
    ab = r["ab"]
    t = ab["test"] or {}
    pct = lambda v: "-" if v is None else f"{v:.2%}"  # noqa: E731
    L = [f"# Đánh giá online trên vòng phản hồi khép kín ({time.strftime('%Y-%m-%d')})", "",
         f"Lần chấm {r['scored_month']}, mô hình `{r['model_version']}`: {r['offers']:,} lời chào, "
         f"{r['holdout_pairs']:,} gợi ý thuộc nhóm holdout (không chào). {r['purchases_in_window']:,} lượt mua trong cửa sổ. "
         "Lượt mua do simulator core banking sinh, đi qua sourcing -> silver -> gold như dữ liệu thật "
         "(sinh bởi `python -m recsys.v2.online_loop`).", "",
         "## 1. A/B chính sách (đơn vị: khách)", "",
         "| Nhóm | Khách được chào | Khách mua sản phẩm được chào | Tỉ lệ |", "|---|---:|---:|---:|",
         f"| control (độ phổ biến) | {ab['control']['clients']:,} | {ab['control']['converted']:,} | "
         f"{pct(ab['control']['converted'] / max(ab['control']['clients'], 1))} |",
         f"| treatment (v2) | {ab['treatment']['clients']:,} | {ab['treatment']['converted']:,} | "
         f"{pct(ab['treatment']['converted'] / max(ab['treatment']['clients'], 1))} |", "",
         (f"Chênh lệch {t.get('diff', 0):+.4f}, CI 95% [{t['ci'][0]:+.4f}; {t['ci'][1]:+.4f}], p = {t['p_value']:.4g}."
          if t else "Chưa đủ dữ liệu."),
         (f"Gộp nhiều tháng: đơn vị là khách × tháng; CI bootstrap theo KHÁCH THẬT ({ab['clusters']:,} khách): "
          f"[{ab['cluster_ci'][0]:+.4f}; {ab['cluster_ci'][1]:+.4f}]. Kiểm định z ở trên coi các tháng độc lập nên lạc quan hơn."
          if ab.get("cluster_ci") else ""), "",
         "## 2. Tác động gia tăng của việc chào (được chào / holdout, cùng hạng gợi ý)", "",
         "| Hạng | Cặp được chào | Tỉ lệ mua | Cặp holdout (khách, lượt mua) | Tỉ lệ mua | Hệ số (CI 95%, bootstrap theo khách thật) | Hệ số thật của simulator |",
         "|---:|---:|---:|---:|---:|---|---:|"]
    pos = {1: 1.0, 2: 0.6, 3: 0.4}
    for x in r["incremental"]:
        ci = f"[{x['lift_ci'][0]:.2f}; {x['lift_ci'][1]:.2f}]" if x["lift_ci"] else "-"
        lift = "-" if x["lift"] is None else f"{x['lift']:.2f}"
        hb = f" ({x.get('holdout_clusters', '-')}, {x.get('holdout_buys', '-')})"
        L.append(f"| {x['rank']} | {x['offered_pairs']:,} | {pct(x['offered_rate'])} | {x['holdout_pairs']:,}{hb} | "
                 f"{pct(x['holdout_rate'])} | {lift} {ci} | {1 + truth_uplift * pos.get(x['rank'], 0.3):.2f} |")
    hp = r["holdout_prediction"]
    L += ["", "Hệ số thật chỉ BIẾT được vì đây là thế giới giả lập: phép đo đúng khi hệ số ước lượng gần hệ số thật. "
          "Hạng có rất ít lượt mua ở holdout (dưới khoảng 10) thì tỉ số không ổn định, CI bootstrap không đáng tin.", "",
          "## 3. Dự đoán trên holdout (không can thiệp)", "",
          f"{hp['clients']:,} khách holdout, {hp['buyers']:,} khách có mua trong cửa sổ; gợi ý hạng 1 trúng sản phẩm khách "
          f"tự mua ở {pct(hp['hit@1_among_buyers'])} số khách có mua.", ""]
    return "\n".join(L)


def main(argv=None) -> int:
    sys.stdout.reconfigure(encoding="utf-8")
    ap = argparse.ArgumentParser()
    ap.add_argument("--window", type=int, default=2, help="so thang tinh luot mua tu thang cham")
    ap.add_argument("--uplift", type=float, default=1.5, help="UPLIFT that cua simulator (de so sanh)")
    ap.add_argument("--all", action="store_true", help="gop moi lan chao trong lich su (vong hang thang)")
    ap.add_argument("--first-only", action="store_true", help="--all: moi khach chi tinh lan chao dau tien")
    a = ap.parse_args(argv)
    from recsys.data import athena_df

    if a.all:
        docs = load_offer_history(latest_only=False)
        first = min(str(d["scored_month"])[:10] for d in docs)
        last = max(str(d["scored_month"])[:10] for d in docs)
        span = (int(last[:4]) - int(first[:4])) * 12 + int(last[5:7]) - int(first[5:7]) + a.window
        doc, buys = pooled(docs, athena_df(purchases_sql(first, span), use_cache=False), first_only=a.first_only)
        name = "online_loop_first" if a.first_only else "online_loop_all"
    else:
        doc = load_offer_history()[-1]
        buys = athena_df(purchases_sql(doc["scored_month"][:10], a.window), use_cache=False)
        name = "online_loop"
    res = evaluate(doc, buys)
    out = REPORTS / "corebank"
    (out / f"{name}.json").write_text(json.dumps(res, ensure_ascii=False, indent=1, default=float), encoding="utf-8")
    (out / f"{name}.md").write_text(to_md(res, a.uplift), encoding="utf-8")
    print(f"  bao cao {out / name}.md")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
