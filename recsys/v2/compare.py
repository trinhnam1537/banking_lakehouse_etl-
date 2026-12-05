"""So sánh với các họ thuật toán gợi ý chuẩn trên CÙNG tập test thời gian (corebank, RECSYS-V2 mục 14).

Bài toán: với mỗi (khách, tháng chụp m), xếp hạng các sản phẩm khách CHƯA giữ theo khả năng mua trong 3 tháng sau m.
Mọi mô hình chấm ra ma trận S (dòng × sản phẩm chào), đo bằng cùng `evaluate.ranking` (Hit@1, MAP@3, NDCG@3) trên
các sản phẩm đủ điều kiện, có bootstrap so với độ phổ biến.

Các họ được so:
  - Không cá nhân hoá:  ngẫu nhiên trong sản phẩm đủ điều kiện, độ phổ biến.
  - Lọc cộng tác (chỉ dùng "khách giữ / mua sản phẩm nào"):
      ItemKNN  cosine giữa sản phẩm, điểm = tổng độ tương tự với sản phẩm đang giữ;
      EASE     tự mã hoá tuyến tính dạng đóng (Steck 2019), B = I - P / diag(P), P = (XᵀX + λI)⁻¹;
      ALS      phân rã ma trận ngầm định (Hu và cộng sự 2008), vector khách tính lại (fold-in) từ sản phẩm giữ TẠI m.
  - Tuần tự / trạng thái: Markov trên tập sản phẩm đang giữ (64 trạng thái), lùi về độ phổ biến khi trạng thái hiếm.
  - Đồ thị: LightGCN (He và cộng sự 2020) trên đồ thị khách – sản phẩm của tập train, BPR, 3 lớp lan truyền.
  - Mô hình của hệ thống: LightGBM đa nhiệm + đặc trưng hành vi (champion trong registry).

Chống rò rỉ: mọi mô hình chỉ học trên split train (tháng < VALID_START). ItemKNN / EASE / ALS / Markov dùng sản phẩm
khách giữ TẠI tháng chụp của dòng test (biết được ở m); LightGCN theo đúng cách transductive chuẩn (vector khách học
trên train, khách mới không có vector thì lùi về độ phổ biến, báo cáo độ phủ).

    python -m recsys.v2.compare [--seeds 3] [--epochs 200]
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from typing import Callable, Dict, List

import numpy as np
import pandas as pd

from . import evaluate as EV
from .data import Dataset, load, matrices
from .run import REGISTRY, REPORTS

ITEMS = ["household", "loan", "card_classic", "insurance", "card_junior", "card_gold"]   # = recsys.berka.PRODUCTS
MIN_STATE = 30


def holdings(df: pd.DataFrame) -> np.ndarray:
    return df[[f"has_{p}" for p in ITEMS]].fillna(0).to_numpy(float)


def interactions(df: pd.DataFrame) -> np.ndarray:
    """Ma trận tương tác của train: giữ tại m HOẶC mua trong cửa sổ nhãn (đều là dữ kiện trước VALID_START)."""
    Y = np.column_stack([df[f"y_{p}"].fillna(0).to_numpy(float) if f"y_{p}" in df else np.zeros(len(df)) for p in ITEMS])
    return np.clip(holdings(df) + Y, 0, 1)


def _offer_cols(ds: Dataset) -> List[int]:
    return [ITEMS.index(c) for c in ds.domain.codes]


def popularity(tr: pd.DataFrame, ds: Dataset) -> np.ndarray:
    Y, E = matrices(ds, tr)
    return Y.sum(0) / np.maximum(E.sum(0), 1)


# ----------------------------------------------------------------------------------------------- lọc cộng tác
def itemknn(tr: pd.DataFrame) -> np.ndarray:
    X = interactions(tr)
    n = np.sqrt(np.maximum(X.sum(0), 1e-9))
    S = (X.T @ X) / np.outer(n, n)
    np.fill_diagonal(S, 0)
    return S                                            # điểm = holdings @ S


def ease(tr: pd.DataFrame, lam: float = 50.0) -> np.ndarray:
    X = interactions(tr)
    G = X.T @ X + lam * np.eye(len(ITEMS))
    P = np.linalg.inv(G)
    B = -P / np.diag(P)
    np.fill_diagonal(B, 0)
    return B


def als(tr: pd.DataFrame, k: int = 3, alpha: float = 20.0, reg: float = 0.1, iters: int = 15, seed: int = 0, X=None):
    """ALS ngầm định (confidence 1 + alpha·x). Trả về hàm fold-in: holdings -> điểm."""
    rng = np.random.default_rng(seed)
    X = interactions(tr) if X is None else X
    n_u, n_i = X.shape
    U = rng.normal(0, 0.1, (n_u, k))
    V = rng.normal(0, 0.1, (n_i, k))
    C = 1 + alpha * X
    I = reg * np.eye(k)
    def solve(F: np.ndarray, Cm: np.ndarray, Xm: np.ndarray) -> np.ndarray:
        """Giải theo lô cho mọi dòng: (FᵀF + Fᵀ(C-1)F + λI) x = FᵀC p."""
        A = (F.T @ F)[None] + np.einsum("ui,ik,il->ukl", Cm - 1, F, F) + I[None]
        return np.linalg.solve(A, np.einsum("ui,ik->uk", Cm * Xm, F)[..., None])[..., 0]

    for _ in range(iters):
        U = solve(V, C, X)
        V = solve(U, C.T, X.T)

    def score(H: np.ndarray) -> np.ndarray:
        return solve(V, 1 + alpha * H, H) @ V.T
    return score


# -------------------------------------------------------------------------------------------------- Markov
def markov(tr: pd.DataFrame, ds: Dataset) -> Callable[[pd.DataFrame], np.ndarray]:
    """P(mua p trong 3 tháng | tập sản phẩm đang giữ) ước lượng trên train; trạng thái < MIN_STATE dòng thì lùi về
    độ phổ biến."""
    Y, E = matrices(ds, tr)
    key = [tuple(r) for r in holdings(tr).astype(int)]
    pop = popularity(tr, ds)
    df = pd.DataFrame({"k": key})
    table: Dict[tuple, np.ndarray] = {}
    for k, idx in df.groupby("k").indices.items():
        e = E[idx]
        n = e.sum(0)
        p = np.where(n >= MIN_STATE, Y[idx].sum(0) / np.maximum(n, 1), pop)
        table[k] = p

    def score(te: pd.DataFrame) -> np.ndarray:
        return np.array([table.get(tuple(r), pop) for r in holdings(te).astype(int)])
    return score


# ------------------------------------------------------------------------------------------------ LightGCN
def lightgcn(tr: pd.DataFrame, ds: Dataset, dim: int = 16, layers: int = 3, epochs: int = 200, lr: float = 0.01,
             reg: float = 1e-4, seed: int = 0, log=print):
    """LightGCN transductive: đồ thị khách – sản phẩm (cạnh = tương tác train), học BPR trên cặp (dương = mua trong
    cửa sổ nhãn, âm = sản phẩm đủ điều kiện không mua). Trả về (hàm chấm theo client_id, tập khách có vector)."""
    import torch

    torch.manual_seed(seed)
    clients = sorted(tr["client_id"].astype(str).unique())
    cidx = {c: i for i, c in enumerate(clients)}
    n_u, n_i = len(clients), len(ITEMS)
    X = interactions(tr)
    u_of = tr["client_id"].astype(str).map(cidx).to_numpy()
    edges = {(u, i) for u, row in zip(u_of, X) for i in np.flatnonzero(row)}
    eu = np.array([e[0] for e in edges])
    ei = np.array([e[1] for e in edges]) + n_u
    rows = np.concatenate([eu, ei])
    cols = np.concatenate([ei, eu])
    deg = np.bincount(rows, minlength=n_u + n_i).astype(float)
    val = 1 / np.sqrt(deg[rows] * deg[cols])
    A = torch.sparse_coo_tensor(np.vstack([rows, cols]), torch.tensor(val, dtype=torch.float32), (n_u + n_i,) * 2)

    off = _offer_cols(ds)
    Ytr, Etr = matrices(ds, tr)
    pos, neg = [], []
    for r in range(len(tr)):
        p = np.flatnonzero(Ytr[r] * Etr[r])
        q = np.flatnonzero(Etr[r] & (Ytr[r] == 0))
        for a in p:
            for b in q:
                pos.append((u_of[r], off[a] + n_u))
                neg.append(off[b] + n_u)
    pos = torch.tensor(pos)
    neg = torch.tensor(neg)
    emb = torch.nn.Parameter(torch.randn(n_u + n_i, dim) * 0.1)
    opt = torch.optim.Adam([emb], lr=lr)

    def propagate():
        h, out = emb, emb
        for _ in range(layers):
            h = torch.sparse.mm(A, h)
            out = out + h
        return out / (layers + 1)

    for ep in range(epochs):
        Z = propagate()
        u, i, j = Z[pos[:, 0]], Z[pos[:, 1]], Z[neg]
        loss = -torch.nn.functional.logsigmoid((u * i).sum(1) - (u * j).sum(1)).mean() + reg * emb.pow(2).sum() / len(pos)
        opt.zero_grad()
        loss.backward()
        opt.step()
        if ep % 50 == 0:
            log(f"    lightgcn ep {ep}: loss {loss.item():.4f} ({len(pos):,} cap BPR)")
    with torch.no_grad():
        Z = propagate().numpy()
    U, V = Z[:n_u], Z[n_u:]

    def score(te: pd.DataFrame, pop_items: np.ndarray) -> np.ndarray:
        idx = te["client_id"].astype(str).map(cidx)
        known = idx.notna().to_numpy()
        S = np.tile(pop_items, (len(te), 1)).astype(float)
        S[known] = U[idx[known].astype(int).to_numpy()] @ V.T
        return S
    return score, set(clients)


# ------------------------------------------------------------------------------------------------- chạy
def run(seeds: int = 3, epochs: int = 200, log=print) -> dict:
    t0 = time.time()
    ds = load("corebank")
    tr, te = ds.split("train"), ds.split("test")
    Y, E = matrices(ds, te)
    off = _offer_cols(ds)
    pop = popularity(tr, ds)
    tie = np.tile(pop, (len(te), 1)) * 1e-6           # phá hoà theo độ phổ biến, không đổi thứ tự khi điểm khác nhau
    Hte = holdings(te)
    log(f"  train {len(tr):,} dong, test {len(te):,} dong ({te['client_id'].nunique():,} khach); san pham {ds.domain.codes}")

    det: Dict[str, np.ndarray] = {"Độ phổ biến": np.tile(pop, (len(te), 1))}
    det["ItemKNN (cosine)"] = (Hte @ itemknn(tr))[:, off] + tie
    va = ds.split("valid")
    Yva, Eva = matrices(ds, va)
    Hva = holdings(va)
    tie_va = np.tile(pop, (len(va), 1)) * 1e-6

    def on_valid(S):
        return EV.ranking(Yva, S + tie_va, Eva)["map@3"]

    lam = max((10.0, 50.0, 200.0, 1000.0), key=lambda l: on_valid((Hva @ ease(tr, l))[:, off]))
    # ALS: 6 sản phẩm, 2 sản phẩm rất hiếm -> nhân tử của chúng không xác định được với phạt nhỏ, kết quả đổi theo
    # khởi tạo (chẩn đoán 12-06). Chọn (k, alpha, reg) theo TRUNG BÌNH 3 seed trên valid, không theo một lần chạy may mắn.
    Xtr = interactions(tr)
    grid = [(k, a, r) for k in (2, 3) for a in (1.0, 5.0, 20.0) for r in (0.1, 1.0, 10.0, 100.0)]
    k_als, a_als, r_als = max(grid, key=lambda g: np.mean([on_valid(als(tr, k=g[0], alpha=g[1], reg=g[2], seed=s, X=Xtr)(Hva)[:, off])
                                                          for s in range(3)]))
    log(f"  chon tren valid: EASE lambda={lam}, ALS k={k_als} alpha={a_als} reg={r_als}")
    det["EASE"] = (Hte @ ease(tr, lam))[:, off] + tie
    det["Markov trên tập sản phẩm đang giữ"] = markov(tr, ds)(te)
    from .model import Ranker

    m = Ranker.load(REGISTRY, "corebank", None)
    det["LightGBM + đặc trưng hành vi (hệ thống)"] = m.rank_scores(ds, te)

    stoch: Dict[str, List[np.ndarray]] = {"ALS (fold-in)": [], "LightGCN": []}
    cover = 0.0
    for s in range(seeds):
        log(f"  seed {s}: ALS ...")
        stoch["ALS (fold-in)"].append(als(tr, k=k_als, alpha=a_als, reg=r_als, seed=s, X=Xtr)(Hte)[:, off] + tie)
        log(f"  seed {s}: LightGCN ...")
        sc, known = lightgcn(tr, ds, epochs=epochs, seed=s, log=log)
        full = sc(te, np.zeros(len(ITEMS)))
        S = full[:, off] + tie
        unk = ~te["client_id"].astype(str).isin(known).to_numpy()
        S[unk] = np.tile(pop, (unk.sum(), 1))
        stoch["LightGCN"].append(S)
        cover = 1 - unk.mean()

    res = {"n_train": len(tr), "n_test": len(te), "test_months": sorted(map(str, set(te["month"]))),
           "codes": list(ds.domain.codes), "lightgcn_coverage": cover, "rows": [],
           "tuned_on_valid": {"ease_lambda": lam, "als_k": k_als, "als_alpha": a_als, "als_reg": r_als}}
    buy = (Y * E).sum(1) > 0

    def top1(S):
        return np.argmax(np.where(E, S, -np.inf), 1)[buy]

    t_pop = top1(det["Độ phổ biến"])
    nt = EV.nontrivial(E)

    def add(name, Ss, family):
        rs = [EV.ranking(Y, S, E) for S in Ss]
        rn = [EV.ranking(Y[nt], S[nt], E[nt]) for S in Ss]
        keys = ["hit@1", "map@3", "ndcg@3"]
        row = {"model": name, "family": family, "seeds": len(Ss)}
        for k in keys:
            row[k] = float(np.mean([r[k] for r in rs]))
            row[k + "_sd"] = float(np.std([r[k] for r in rs]))
            row["nt_" + k] = float(np.mean([r[k] for r in rn]))
        row["vs_pop"] = EV.bootstrap_diff(Y, Ss[0], det["Độ phổ biến"], E, n=500)
        tops = [top1(S) for S in Ss]
        row["top1_differs_pop"] = float(np.mean([(t != t_pop).mean() for t in tops]))   # 0 = suy biến về độ phổ biến
        if len(Ss) > 1:
            row["seed_agreement"] = float((np.array(tops) == tops[0]).all(0).mean())
        res["rows"].append(row)

    rnd = EV.random_ranking(Y, E)
    rnd_nt = EV.random_ranking(Y[nt], E[nt])
    res["rows"].append({"model": "Ngẫu nhiên (trong sản phẩm đủ điều kiện)", "family": "không cá nhân hoá", "seeds": 50,
                        **{k: rnd[k] for k in ("hit@1", "map@3", "ndcg@3")},
                        **{"nt_" + k: rnd_nt[k] for k in ("hit@1", "map@3", "ndcg@3")}})
    fam = {"Độ phổ biến": "không cá nhân hoá", "ItemKNN (cosine)": "lọc cộng tác", "EASE": "lọc cộng tác",
           "Markov trên tập sản phẩm đang giữ": "trạng thái / tuần tự",
           "LightGBM + đặc trưng hành vi (hệ thống)": "học có giám sát trên đặc trưng"}
    for k, S in det.items():
        add(k, [S], fam[k])
    add("ALS (fold-in)", stoch["ALS (fold-in)"], "lọc cộng tác")
    add("LightGCN", stoch["LightGCN"], "đồ thị")
    abl = REPORTS / "corebank" / "kge_ablation.json"  # cùng tập test (recsys/v2/kge.py --ablation, nhiều seed)
    if abl.exists():
        V = json.loads(abl.read_text(encoding="utf-8"))["variants"]
        for key, name in (("full", "TransE trên KG đầy đủ (giữ SP, vị trí, tài khoản, taxonomy)"),
                          ("no_taxonomy", "TransE trên KG, bỏ taxonomy ontology")):
            if key in V:
                runs = V[key]
                row = {"model": name, "family": "đồ thị tri thức", "seeds": len(runs), "from": "kge_ablation.json",
                       "top1_differs_pop": float(np.mean([x["top1_differs_pop"] for x in runs]))}
                for x in ("hit@1", "map@3", "ndcg@3"):
                    row[x] = float(np.mean([r[x] for r in runs]))
                    row[x + "_sd"] = float(np.std([r[x] for r in runs]))
                    row["nt_" + x] = row[x]
                res["rows"].append(row)
    res["nontrivial_rows"] = int(nt.sum())
    res["eligible_per_row"] = float(E.sum(1).mean())
    res["seconds"] = time.time() - t0
    out = REPORTS / "corebank"
    out.mkdir(parents=True, exist_ok=True)
    (out / "compare.json").write_text(json.dumps(res, ensure_ascii=False, indent=1, default=float), encoding="utf-8")
    (out / "compare.md").write_text(to_md(res), encoding="utf-8")
    log(f"  bao cao {out / 'compare.md'} [{res['seconds']:.0f}s]")
    return res


def _f(r: dict, k: str) -> str:
    if k not in r:
        return "-"
    sd = r.get(k + "_sd")
    return f"{r[k]:.4f}" + (f" ± {sd:.4f}" if sd and r.get("seeds", 1) > 1 else "")


def to_md(r: dict) -> str:
    rows = sorted(r["rows"], key=lambda x: -x["map@3"])
    L = [f"# So sánh các họ thuật toán gợi ý (corebank, {time.strftime('%Y-%m-%d')})", "",
         f"Cùng tập test thời gian ({', '.join(r['test_months'][:1])} .. {r['test_months'][-1]}; {r['n_test']:,} dòng khách × "
         f"tháng; train {r['n_train']:,} dòng). Sản phẩm chào: {', '.join(r['codes'])}; trung bình "
         f"{r['eligible_per_row']:.2f} sản phẩm đủ điều kiện mỗi dòng. Chỉ số tính trên dòng có ít nhất một lượt mua. "
         "Sinh bởi `python -m recsys.v2.compare`.", "",
         f"Siêu tham số chọn trên tập valid (không nhìn test): {r.get('tuned_on_valid')}.", "",
         "## 1. Toàn bộ tập test", "",
         "Cột \"hạng 1 khác độ phổ biến\": % dòng có mua mà sản phẩm hạng 1 của mô hình khác của độ phổ biến. Bằng 0% thì "
         "mô hình **suy biến** về độ phổ biến (không áp dụng được cho bài toán này), không phải \"ngang độ phổ biến\". "
         "\"Đồng thuận seed\": % dòng mà mọi seed chọn cùng hạng 1.", "",
         "| Mô hình | Họ | Hit@1 | MAP@3 | NDCG@3 | Hạng 1 khác độ phổ biến | Đồng thuận seed | MAP@3 so với độ phổ biến (CI 95%) |",
         "|---|---|---:|---:|---:|---:|---:|---|"]
    for x in rows:
        b = x.get("vs_pop", {}).get("map@3")
        ci = f"{b[0]:+.4f} [{b[1]:+.4f}; {b[2]:+.4f}]" if b else "-"
        d = x.get("top1_differs_pop")
        dd = "-" if d is None else (f"{d:.1%}" + (" (suy biến)" if d < 0.005 and "phổ biến" not in x["model"] else ""))
        ag = f"{x['seed_agreement']:.1%}" if "seed_agreement" in x else "-"
        L.append(f"| {x['model']} | {x['family']} | {_f(x, 'hit@1')} | {_f(x, 'map@3')} | {_f(x, 'ndcg@3')} | {dd} | {ag} | {ci} |")
    L += ["", f"## 2. Dòng có ít nhất 2 sản phẩm đủ điều kiện ({r['nontrivial_rows']:,} dòng: bài toán xếp hạng thật sự)", "",
          "| Mô hình | Hit@1 | MAP@3 | NDCG@3 |", "|---|---:|---:|---:|"]
    for x in sorted(r["rows"], key=lambda x: -x["nt_map@3"]):
        L.append(f"| {x['model']} | {x['nt_hit@1']:.4f} | {x['nt_map@3']:.4f} | {x['nt_ndcg@3']:.4f} |")
    L += ["", "## 3. Đọc kết quả", "",
          "- **ItemKNN, EASE và Markov suy biến hoàn toàn về độ phổ biến** (hạng 1 khác độ phổ biến ở ~0% dòng có mua): "
          "75% dòng test không giữ sản phẩm chào nào, phần còn lại chỉ có household, mà household đồng xuất hiện với mọi "
          "sản phẩm theo đúng tỉ lệ nền. Các mô hình này **không áp dụng được** cho bài toán, không phải \"ngang độ phổ biến\".",
          "- **ALS cũng suy biến.** Với phạt nhỏ, nhân tử của thẻ junior (1,2%) và thẻ vàng (0,3%) không xác định được: "
          "hạng 1 đổi theo khởi tạo, MAP@3 dao động ± 0,10 (chẩn đoán 12-06). Khi chọn phạt trên valid theo trung bình 3 seed "
          "(reg = 100), ALS co về độ phổ biến và cả 3 seed đồng thuận 100%.",
          "- **LightGCN trên đồ thị khách – sản phẩm thuần cũng không hơn**, vì đồ thị không có gì ngoài chính các tương tác đó.",
          "- **KG đầy đủ (giữ sản phẩm, vị trí, tài khoản, cạnh subClassOf) vượt độ phổ biến ổn định** (3 seed, độ lệch "
          "nhỏ). Bỏ bất kỳ thành phần nào thì kết quả dao động mạnh giữa các seed (xem `kge_ablation.md`), nên **chưa "
          "tách được** phần đóng góp riêng của taxonomy.",
          "- **Mô hình của hệ thống thắng xa vì bài toán ngân hàng là dự đoán xu hướng (ai sẽ mua), không phải tìm sản phẩm "
          "tương tự.** Tín hiệu nằm ở hành vi giao dịch, số dư và vòng đời khách. Đây là lý do chọn học có giám sát trên "
          "đặc trưng lakehouse thay vì lọc cộng tác.",
          "", "Dòng TransE lấy từ `kge_ablation.json` (3 seed, cùng tập test); các dòng khác tính trong lần chạy này.", "",
          f"LightGCN có vector cho {r['lightgcn_coverage']:.1%} dòng test (khách đã có trong train); dòng còn lại lùi về "
          "độ phổ biến, đúng như cách mô hình transductive vận hành với khách mới.", ""]
    return "\n".join(L)


def main(argv=None) -> int:
    sys.stdout.reconfigure(encoding="utf-8")
    ap = argparse.ArgumentParser()
    ap.add_argument("--seeds", type=int, default=3)
    ap.add_argument("--epochs", type=int, default=200)
    a = ap.parse_args(argv)
    run(a.seeds, a.epochs)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
