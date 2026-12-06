"""KG EMBEDDING THEO LÁT THỜI GIAN cho hệ gợi ý (docs/KE-HOACH-HOAN-THIEN.md P1-5, hướng O-C).

    python -m recsys.v2.kge          # corebank, ~5 phút -> reports/corebank/kge.{md,json}

Câu hỏi: KG có làm gợi ý CHÍNH XÁC hơn không, và tầng ONTOLOGY (taxonomy sản phẩm) đóng góp gì?
Thí nghiệm O10 trước (recsys/v2/graph.py) dùng đặc trưng đồ thị THỦ CÔNG và cho kết quả âm. Ở đây học biểu diễn
(embedding) của khách / sản phẩm / vị trí / tài khoản từ chính KG bằng TransE:

  bộ ba (từ track_a_onto, nguồn corebank):
    khách  -holds->       lớp sản phẩm (có ngày bắt đầu giữ)     cạnh có thời điểm
    khách  -locatedIn->   quận -partOf-> vùng                       tĩnh
    khách  -hasAccount->  tài khoản (holdsAccount, isAuthorizedOn)  có thời điểm
    lớp    -subClassOf->  lớp cha (TBox ontology)                   TẦNG ONTOLOGY: bật / tắt để đo đóng góp

  CHỐNG RÒ RỈ THỜI GIAN (điểm quan trọng nhất): embedding tĩnh học trên toàn bộ đồ thị đã "biết" khách sẽ mua gì
  -> nhãn lọt vào đặc trưng. Ở đây huấn luyện lại ở mỗi mốc 6 tháng chỉ trên cạnh có valid_from < mốc; dòng ở tháng m
  dùng embedding của mốc gần nhất <= m (mọi cạnh trong đó xảy ra trước m, nhãn là mua SAU m).

  đặc trưng: own_kge = -|| e_khách + r_holds - e_sản_phẩm || (độ hợp lý TransE của "khách giữ sản phẩm") cho từng
  sản phẩm, đưa vào mô hình multi-task dạng dài như own_* khác.

So sánh (cùng tập test thời gian, cùng tham số, 3 seed):
  base            không KG
  kge             + điểm TransE (đồ thị có taxonomy ontology)
  kge_no_onto     + điểm TransE (đồ thị BỎ cạnh subClassOf): đóng góp của tầng ontology = kge - kge_no_onto
  kg_only         xếp hạng CHỈ bằng điểm TransE (bộ gợi ý dự đoán liên kết thuần KG), so với độ phổ biến
"""

from __future__ import annotations

import json
import sys
import time
from dataclasses import replace
from typing import Dict, List, Tuple

import lightgbm  # noqa: F401
import numpy as np
import pandas as pd

ONTO = "track_a_onto"
SOURCE = "corebank"
_CID = "CAST(regexp_extract(c.natural_key, 'client_id=([0-9]+)', 1) AS integer)"
_CLIENT = (f"JOIN {ONTO}.entity c ON c.uid = {{col}} AND c.class_iri = 'fin:Customer' "
           f"AND c.source_system = '{SOURCE}'")

SQL_HOLD = f"""
SELECT {_CID} AS client_id, p.class_iri AS product, min(h.valid_from) AS since
FROM {ONTO}.triple h {_CLIENT.format(col='h.subject_uid')}
JOIN {ONTO}.triple o ON o.subject_uid = h.object_uid AND o.predicate_iri = 'fin:ofProduct'
JOIN {ONTO}.entity p ON p.uid = o.object_uid
WHERE h.predicate_iri = 'fin:hasHolding' AND h.source_dataset LIKE 'silver_{SOURCE}%'
GROUP BY 1, 2
"""
SQL_LOC = f"""
SELECT DISTINCT {_CID} AS client_id, d.label AS district, r.label AS region
FROM {ONTO}.triple l {_CLIENT.format(col='l.subject_uid')}
JOIN {ONTO}.entity d ON d.uid = l.object_uid AND d.class_iri = 'fin:District'
LEFT JOIN (SELECT k.start_uid, e.label FROM {ONTO}.closure k JOIN {ONTO}.entity e ON e.uid = k.node_uid
           AND e.class_iri = 'fin:Region' WHERE k.predicate_iri = 'fin:partOf') r ON r.start_uid = d.uid
WHERE l.predicate_iri = 'fin:locatedIn' AND l.source_dataset LIKE 'silver_{SOURCE}%'
"""
SQL_ACC = f"""
SELECT {_CID} AS client_id, a.object_uid AS account, min(a.valid_from) AS since
FROM {ONTO}.triple a {_CLIENT.format(col='a.subject_uid')}
WHERE a.predicate_iri IN ('fin:holdsAccount', 'fin:isAuthorizedOn') AND a.source_dataset LIKE 'silver_{SOURCE}%'
GROUP BY 1, 2
"""
REL = {"holds": 0, "locatedIn": 1, "partOf": 2, "hasAccount": 3, "subClassOf": 4}


def fetch(use_cache: bool = True) -> Dict[str, pd.DataFrame]:
    from recsys.data import athena_df

    g = {k: athena_df(s, use_cache=use_cache) for k, s in (("hold", SQL_HOLD), ("loc", SQL_LOC), ("acc", SQL_ACC))}
    for k in ("hold", "acc"):
        g[k]["since"] = pd.to_datetime(g[k]["since"])
    return g


def taxonomy_edges(tbox=None) -> List[Tuple[str, str]]:
    """(lớp con, lớp cha) của taxonomy SẢN PHẨM trong TBox (tầng ontology)."""
    from transforms.onto import tbox as T

    tb = tbox or T.load()
    anc = {r["class_iri"]: r for r in T.subclass_closure(tb)}
    prods = {r["class_iri"] for r in T.subclass_closure(tb) if r["ancestor_iri"] == "fin:Product"}
    return [(c["iri"], p) for c in tb["classes"] if c["iri"] in prods for p in c["parents"] if p.startswith("fin:")]


# --------------------------------------------------------------------------------------------- TransE
def train_transe(triples: np.ndarray, n_ent: int, n_rel: int, dim: int = 32, epochs: int = 100, lr: float = 0.01,
                 margin: float = 1.0, batch: int = 1024, seed: int = 0, init: Tuple[np.ndarray, np.ndarray] = None):
    """TransE (Bordes 2013): h + r ≈ t; hàm mất mát xếp hạng với mẫu âm thay đuôi ngẫu nhiên. Trả (E, R) numpy."""
    import torch

    torch.manual_seed(seed)
    rng = np.random.default_rng(seed)
    E = torch.nn.Embedding(n_ent, dim)
    R = torch.nn.Embedding(n_rel, dim)
    torch.nn.init.uniform_(E.weight, -6 / dim ** 0.5, 6 / dim ** 0.5)
    torch.nn.init.uniform_(R.weight, -6 / dim ** 0.5, 6 / dim ** 0.5)
    if init is not None:                                     # khởi động ấm từ mốc trước: embedding ổn định theo thời gian
        k = min(len(init[0]), n_ent)
        E.weight.data[:k] = torch.tensor(init[0][:k])
        R.weight.data[:] = torch.tensor(init[1])
    opt = torch.optim.Adam(list(E.parameters()) + list(R.parameters()), lr=lr)
    T = torch.tensor(triples, dtype=torch.long)
    for _ in range(epochs):
        perm = torch.tensor(rng.permutation(len(T)))
        for i in range(0, len(T), batch):
            b = T[perm[i:i + batch]]
            h, r, t = b[:, 0], b[:, 1], b[:, 2]
            t_neg = torch.tensor(rng.integers(0, n_ent, len(b)))
            with torch.no_grad():                            # chuẩn hoá thực thể về hình cầu đơn vị (bản gốc TransE)
                E.weight.data = torch.nn.functional.normalize(E.weight.data, dim=1)
            pos = (E(h) + R(r) - E(t)).norm(dim=1)
            neg = (E(h) + R(r) - E(t_neg)).norm(dim=1)
            loss = torch.relu(margin + pos - neg).mean()
            opt.zero_grad()
            loss.backward()
            opt.step()
    return E.weight.detach().numpy(), R.weight.detach().numpy()


def snapshot_triples(g: Dict[str, pd.DataFrame], cut: pd.Timestamp, ent: Dict[str, int], with_onto: bool,
                     loc: bool = True, acc: bool = True, shuffle_seed=None):
    """Bộ ba có hiệu lực TRƯỚC mốc `cut` (cạnh có thời điểm) + cạnh tĩnh.
    Ablation: loc / acc bật tắt cạnh vị trí / tài khoản; shuffle_seed xáo SẢN PHẨM của cạnh giữ (giữ số cạnh, thời
    điểm và phân bố sản phẩm, phá liên kết khách - sản phẩm)."""
    t = []
    h = g["hold"][g["hold"].since < cut]
    prods = h["product"].to_numpy()
    if shuffle_seed is not None:
        prods = np.random.default_rng(shuffle_seed).permutation(prods)
    t += [(ent[f"c:{c}"], REL["holds"], ent[p]) for c, p in zip(h.client_id, prods) if p in ent]
    if loc:
        for c, d, r in g["loc"][["client_id", "district", "region"]].itertuples(index=False):
            t.append((ent[f"c:{c}"], REL["locatedIn"], ent[f"d:{d}"]))
            if isinstance(r, str):
                t.append((ent[f"d:{d}"], REL["partOf"], ent[f"r:{r}"]))
    if acc:
        a = g["acc"][g["acc"].since < cut]
        t += [(ent[f"c:{c}"], REL["hasAccount"], ent[f"a:{x}"]) for c, x in zip(a.client_id, a.account)]
    if with_onto:
        t += [(ent[c], REL["subClassOf"], ent[p]) for c, p in taxonomy_edges() if c in ent and p in ent]
    return np.unique(np.array(t, dtype=np.int64), axis=0)


def entity_index(g, products: List[str]) -> Dict[str, int]:
    names = ([f"c:{c}" for c in sorted(set(g["loc"].client_id) | set(g["hold"].client_id) | set(g["acc"].client_id))]
             + [f"d:{d}" for d in sorted(g["loc"].district.unique())]
             + [f"r:{r}" for r in sorted(g["loc"].region.dropna().unique())]
             + [f"a:{a}" for a in sorted(g["acc"].account.unique())]
             + sorted(set(products) | set(g["hold"]["product"]) | {x for e in taxonomy_edges() for x in e}))
    return {n: i for i, n in enumerate(dict.fromkeys(names))}


def current_scores(client_ids, iris: List[str], dim: int = 32, seed: int = 0, use_cache: bool = False,
                   log=print) -> np.ndarray:
    """Điểm TransE HIỆN TẠI (KG đầy đủ: giữ SP, vị trí, tài khoản, taxonomy; mọi cạnh tới hôm nay) cho phương án dự
    phòng khi mô hình không chào được gì (serve.fallback). Dòng NaN = khách chưa có trên KG.
    Dùng KG đầy đủ vì ablation 12-06: chỉ biến thể này ổn định giữa các seed (Hit@1 0,549 ± 0,016)."""
    g = fetch(use_cache=use_cache)
    ent = entity_index(g, iris)
    tri = snapshot_triples(g, pd.Timestamp("2262-01-01"), ent, True)
    E, R = train_transe(tri, len(ent), len(REL), dim=dim, seed=seed)
    log(f"  KG hien tai: {len(tri):,} bo ba, {len(ent):,} thuc the")
    out = np.full((len(client_ids), len(iris)), np.nan)
    for i, c in enumerate(client_ids):
        k = ent.get(f"c:{c}")
        if k is not None:
            out[i] = [-np.linalg.norm(E[k] + R[REL["holds"]] - E[ent[iri]]) for iri in iris]
    return out


def kge_scores(ds, g, with_onto: bool = True, step_months: int = 6, dim: int = 32, seed: int = 0, log=print, **parts):
    """Điểm TransE (khách giữ sản phẩm) cho mọi dòng ds.df, theo embedding của mốc gần nhất <= tháng của dòng."""
    iris = [p.iri for p in ds.domain.products]
    ent = entity_index(g, iris)
    months = pd.to_datetime(ds.df[ds.month_col])
    first = months.min().to_period("M").to_timestamp()
    cuts = list(pd.date_range(first, months.max() + pd.offsets.MonthBegin(1), freq=f"{step_months}MS"))
    scores = np.full((len(ds.df), len(iris)), np.nan)
    init = None
    cid = ds.df[ds.id_col].astype(int).to_numpy()
    for k, cut in enumerate(cuts):
        hi = cuts[k + 1] if k + 1 < len(cuts) else months.max() + pd.offsets.MonthBegin(1)
        rows = np.flatnonzero((months >= cut) & (months < hi))
        if not len(rows):
            continue
        tri = snapshot_triples(g, cut, ent, with_onto, **parts)
        E, R = train_transe(tri, len(ent), len(REL), dim=dim, seed=seed, init=init)
        init = (E, R)
        ce = np.array([E[ent[f"c:{c}"]] if f"c:{c}" in ent else np.full(dim, np.nan) for c in cid[rows]])
        for j, iri in enumerate(iris):
            scores[rows, j] = -np.linalg.norm(ce + R[REL["holds"]] - E[ent[iri]], axis=1)
        log(f"    moc {cut:%Y-%m}: {len(tri):,} bo ba, {len(rows):,} dong")
    return scores


def with_kge(ds, scores: np.ndarray):
    df = ds.df.copy()
    own = {}
    for j, c in enumerate(ds.domain.codes):
        df[f"kge_{c}"] = scores[:, j]
        own[c] = {**ds.own.get(c, {}), "own_kge": f"kge_{c}"}
    return replace(ds, df=df, own=own)


# --------------------------------------------------------------------------------------------- thí nghiệm
ABLATION = {                                                  # tên -> tuỳ chọn snapshot_triples
    "full": {"with_onto": True},
    "no_taxonomy": {"with_onto": False},
    "taxonomy_holds_only": {"with_onto": True, "loc": False, "acc": False},
    "taxonomy_shuffled_holds": {"with_onto": True, "shuffle_seed": 0},
    "no_taxonomy_holds_only": {"with_onto": False, "loc": False, "acc": False},
}
ABLATION_VI = {"full": "Đầy đủ (giữ SP + vị trí + tài khoản + taxonomy)", "no_taxonomy": "Bỏ taxonomy",
               "taxonomy_holds_only": "Chỉ giữ SP + taxonomy (bỏ vị trí, tài khoản)",
               "taxonomy_shuffled_holds": "Taxonomy + cạnh giữ SP bị XÁO",
               "no_taxonomy_holds_only": "Chỉ giữ SP (bỏ taxonomy, vị trí, tài khoản)"}


def kg_only_scores(S: np.ndarray, pop: np.ndarray) -> np.ndarray:
    """Điểm TransE -> điểm xếp hạng: dòng thiếu embedding lùi về độ phổ biến, hoà điểm phá theo độ phổ biến
    (trước 12-06 dòng thiếu nhận -1e9 cho MỌI sản phẩm, argmax rơi vào cột đầu = khoản vay)."""
    out = S.copy()
    miss = np.isnan(out).any(1)
    out[miss] = pop
    return out + pop * 1e-6


def ablation(n_seeds: int = 3, log=print) -> dict:
    """A2 (review 12-06): 19 điểm Hit@1 của bộ gợi ý thuần KG đến từ đâu. Chỉ phần thuần KG, nhiều seed."""
    from . import evaluate as EV
    from .data import load, matrices
    from .run import REPORTS

    t0 = time.time()
    base = load("corebank")
    g = fetch()
    te_mask = (base.df["split"] == "test").to_numpy()
    te = base.split("test")
    Y, E = matrices(base, te)
    tr = base.split("train")
    Ytr, Etr = matrices(base, tr)
    pop = Ytr.sum(0) / np.maximum(Etr.sum(0), 1)
    buy = (Y * E).sum(1) > 0
    t_pop = np.argmax(np.where(E, np.tile(pop, (len(te), 1)), -np.inf), 1)[buy]
    res = {"variants": {}, "popularity": EV.ranking(Y, np.tile(pop, (len(te), 1)), E), "random": EV.random_ranking(Y, E)}
    for name, opt in ABLATION.items():
        runs = []
        for s in range(n_seeds):
            raw = kge_scores(base, g, seed=s, log=lambda *_: None, **opt)[te_mask]
            S = kg_only_scores(raw, pop)
            r = EV.ranking(Y, S, E)
            r["top1_differs_pop"] = float((np.argmax(np.where(E, S, -np.inf), 1)[buy] != t_pop).mean())
            r["missing_embedding"] = float(np.isnan(raw).any(1).mean())
            runs.append(r)
        res["variants"][name] = runs
        log(f"  {name}: hit@1 " + ", ".join(f"{x['hit@1']:.3f}" for x in runs))
    res["seconds"] = round(time.time() - t0, 1)
    out = REPORTS / "corebank"
    (out / "kge_ablation.json").write_text(json.dumps(res, ensure_ascii=False, indent=1, default=float), encoding="utf-8")
    L = [f"# Ablation bộ gợi ý thuần KG (corebank, {time.strftime('%Y-%m-%d')})", "",
         f"TransE theo lát 6 tháng, {n_seeds} seed mỗi biến thể; cùng tập test với `compare.md`. Dòng thiếu embedding lùi "
         "về độ phổ biến; hoà điểm phá theo độ phổ biến. Sinh bởi `python -m recsys.v2.kge --ablation`.", "",
         "| Biến thể | Hit@1 | MAP@3 | Hạng 1 khác độ phổ biến |", "|---|---:|---:|---:|"]
    for name, runs in res["variants"].items():
        L.append(f"| {ABLATION_VI[name]} | {_ms([x['hit@1'] for x in runs])} | {_ms([x['map@3'] for x in runs])} | "
                 f"{np.mean([x['top1_differs_pop'] for x in runs]):.1%} |")
    L.append(f"| Độ phổ biến | {res['popularity']['hit@1']:.4f} | {res['popularity']['map@3']:.4f} | 0% |")
    L.append(f"| Ngẫu nhiên | {res['random']['hit@1']:.4f} | {res['random']['map@3']:.4f} | - |")
    (out / "kge_ablation.md").write_text("\n".join(L) + "\n", encoding="utf-8")
    log(f"  bao cao {out / 'kge_ablation.md'} [{res['seconds']}s]")
    return res


def run(log=print, n_seeds: int = 3) -> dict:
    from recsys import metrics as M
    from recsys.metrics import table  # noqa: F401

    from . import evaluate as EV
    from .data import load, matrices
    from .model import Ranker
    from .run import REPORTS

    t0 = time.time()
    base = load("corebank")
    g = fetch()
    log(f"  KG: {len(g['hold']):,} canh giu san pham, {len(g['loc']):,} vi tri, {len(g['acc']):,} tai khoan; "
        f"{len(taxonomy_edges())} canh subClassOf")
    log("  embedding co ontology ...")
    S_on = kge_scores(base, g, with_onto=True, log=log)
    log("  embedding bo ontology ...")
    S_off = kge_scores(base, g, with_onto=False, log=log)
    variants = {"base": base, "kge": with_kge(base, S_on), "kge_no_onto": with_kge(base, S_off)}
    te_mask = (base.df["split"] == "test").to_numpy()
    te = base.split("test")
    Y, E = matrices(base, te)
    res = {"domain": "corebank", "kg": {"holds": len(g["hold"]), "loc": len(g["loc"]), "acc": len(g["acc"]),
                                       "taxonomy": len(taxonomy_edges())}, "variants": {}}
    for name, ds in variants.items():
        runs = []
        for s in range(n_seeds):
            m = Ranker.fit(ds, log=lambda *_: None, params={"seed": s})
            dte = ds.split("test")
            R_, P_ = m.rank_scores(ds, dte), m.predict(ds, dte)
            imp = m.booster.feature_importance("gain")
            runs.append({"ranking": EV.ranking(Y, R_, E),
                         "pr_auc": {c: M.per_product(Y[E[:, j], j], P_[E[:, j], j])["pr_auc"]
                                    for j, c in enumerate(base.domain.codes)},
                         "kge_gain_share": float(sum(v for f, v in zip(m.fcols, imp) if f == "own_kge") / max(imp.sum(), 1e-9))})
        res["variants"][name] = runs
        log(f"  {name}: MAP@3 " + ", ".join(f"{r['ranking']['map@3']:.4f}" for r in runs))
    # bộ gợi ý thuần KG: xếp sản phẩm theo điểm TransE; so với độ phổ biến và ngẫu nhiên
    tr = base.split("train")
    Ytr, Etr = matrices(base, tr)
    pop = Ytr.sum(0) / np.maximum(Etr.sum(0), 1)
    res["kg_only"] = {"kge": EV.ranking(Y, np.nan_to_num(S_on[te_mask], nan=-1e9), E),
                      "kge_no_onto": EV.ranking(Y, np.nan_to_num(S_off[te_mask], nan=-1e9), E),
                      "popularity": EV.ranking(Y, np.tile(pop, (len(te), 1)), E),
                      "random": EV.random_ranking(Y, E)}
    res["seconds"] = round(time.time() - t0, 1)
    out = REPORTS / "corebank"
    (out / "kge.json").write_text(json.dumps(res, ensure_ascii=False, indent=1, default=float), encoding="utf-8")
    (out / "kge.md").write_text(to_md(res, base.domain.codes), encoding="utf-8")
    log(f"  bao cao {out / 'kge.md'} [{res['seconds']}s]")
    return res


def _ms(v):
    return f"{np.mean(v):.4f} ± {np.std(v):.4f}"


def to_md(r: dict, codes) -> str:
    V = r["variants"]
    lab = {"base": "Không KG", "kge": "+ KG embedding", "kge_no_onto": "+ KG embedding, bỏ taxonomy ontology"}
    L = [f"# KG embedding theo lát thời gian cho hệ gợi ý (corebank, {time.strftime('%Y-%m-%d')})", "",
         f"Đồ thị: {r['kg']['holds']:,} cạnh giữ sản phẩm, {r['kg']['loc']:,} vị trí, {r['kg']['acc']:,} tài khoản, "
         f"{r['kg']['taxonomy']} cạnh subClassOf. TransE 32 chiều, huấn luyện lại mỗi 6 tháng chỉ trên cạnh trước mốc "
         "(chống rò rỉ). Sinh bởi `python -m recsys.v2.kge`.", "",
         "## 1. Mô hình chính + đặc trưng KG (3 seed)", "", "| Chỉ số | " + " | ".join(lab[k] for k in V) + " |",
         "|---|" + "---:|" * len(V)]
    for k in ("hit@1", "map@3", "ndcg@3"):
        L.append(f"| {k} | " + " | ".join(_ms([s["ranking"][k] for s in V[v]]) for v in V) + " |")
    for c in codes:
        L.append(f"| PR-AUC {c} | " + " | ".join(_ms([s["pr_auc"][c] for s in V[v]]) for v in V) + " |")
    L.append("| Tỉ trọng gain của own_kge | " + " | ".join(_ms([s["kge_gain_share"] for s in V[v]]) for v in V) + " |")
    k = r["kg_only"]
    L += ["", "## 2. Bộ gợi ý thuần KG (dự đoán liên kết, không mô hình hành vi)", "",
          "| Bộ xếp hạng | Hit@1 | MAP@3 |", "|---|---:|---:|"]
    names = {"kge": "TransE (có taxonomy)", "kge_no_onto": "TransE (bỏ taxonomy)", "popularity": "Độ phổ biến",
             "random": "Ngẫu nhiên"}
    L += [f"| {names[n]} | {x['hit@1']:.4f} | {x['map@3']:.4f} |" for n, x in k.items()]
    return "\n".join(L) + "\n"


if __name__ == "__main__":
    sys.stdout.reconfigure(encoding="utf-8")
    ablation() if "--ablation" in sys.argv else run()
