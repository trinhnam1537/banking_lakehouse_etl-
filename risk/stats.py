"""Thống kê dùng chung cho hai thực nghiệm rủi ro: kiểm định ghép cặp theo fold, bootstrap, định dạng số."""

from __future__ import annotations

import math
from typing import Dict, Sequence

import numpy as np


def corrected_ttest(diff: Sequence[float], n_train: int, n_test: int) -> Dict[str, float]:
    """Corrected resampled t-test (Nadeau & Bengio 2003) cho chênh lệch ghép cặp trên k×r fold.

    Phương sai được nhân thêm n_test/n_train vì các tập học chồng lên nhau (t-test thường cho p quá nhỏ)."""
    from scipy import stats

    d = np.asarray(diff, dtype=float)
    j = len(d)
    if j < 2:
        return {"mean": float(d.mean()) if j else float("nan"), "t": float("nan"), "p": float("nan")}
    var = d.var(ddof=1)
    if var == 0:
        return {"mean": float(d.mean()), "t": float("inf") if d.mean() else 0.0, "p": 0.0 if d.mean() else 1.0}
    t = d.mean() / math.sqrt((1 / j + n_test / n_train) * var)
    p = 2 * stats.t.sf(abs(t), df=j - 1)
    return {"mean": float(d.mean()), "t": float(t), "p": float(p)}


def bootstrap_ci(values: np.ndarray, groups: np.ndarray, stat, n_boot: int = 1000, seed: int = 0, alpha: float = 0.05):
    """Khoảng tin cậy bootstrap theo NHÓM (vd theo ngày): lấy mẫu lại cả nhóm, giữ tương quan trong nhóm.

    `stat(idx)` nhận mảng chỉ số dòng và trả về một số."""
    rng = np.random.default_rng(seed)
    uniq = np.unique(groups)
    rows = {g: np.flatnonzero(groups == g) for g in uniq}
    out = []
    for _ in range(n_boot):
        pick = rng.choice(uniq, size=len(uniq), replace=True)
        out.append(stat(np.concatenate([rows[g] for g in pick])))
    lo, hi = np.nanpercentile(out, [100 * alpha / 2, 100 * (1 - alpha / 2)])
    return float(lo), float(hi)


def ms(vals: Sequence[float], nd: int = 4) -> str:
    """'0,7123 ± 0,0110' (mean ± std), dấu phẩy thập phân kiểu Việt."""
    v = np.asarray(vals, dtype=float)
    return f"{v.mean():.{nd}f} ± {v.std(ddof=1) if len(v) > 1 else 0:.{nd}f}".replace(".", ",")


def num(v: float, nd: int = 4) -> str:
    return "–" if v is None or (isinstance(v, float) and math.isnan(v)) else f"{v:.{nd}f}".replace(".", ",")


def pval(p: float) -> str:
    if p is None or math.isnan(p):
        return "–"
    return "< 0,001" if p < 0.001 else f"{p:.3f}".replace(".", ",")
