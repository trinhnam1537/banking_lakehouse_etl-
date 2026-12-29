"""Rủi ro tín dụng Berka: tại NGÀY GIẢI NGÂN, dự đoán khoản vay có vấn đề (Berka status B / D), so đặc trưng phẳng với
đặc trưng đọc từ đồ thị track_a_onto.

    F0  phẳng (silver_berka): điều khoản vay, tuổi tài khoản, số dư / dòng tiền / phạt lãi trước giải ngân, thuộc tính quận
    G1  sản phẩm đang giữ theo cây lớp ontology (hasHolding -> ofProduct, gộp lên lớp cha bằng subclass closure)
    G2  đồng sở hữu (holdsAccount / isAuthorizedOn)
    G3  mạng đối tác (transfersTo tới tài khoản ngoài) + liên đới với khoản vay đã KẾT THÚC trước mốc
    G4  vị trí trên đồ thị (locatedIn + closure partOf): tỉ lệ nợ xấu đã biết của quận / vùng

Chống rò rỉ: mọi cạnh, giao dịch và kết quả khoản vay khác chỉ dùng khi thời điểm < ngày giải ngân. Nhãn của chính
khoản vay (status) chỉ dùng làm y. Khoản đang chạy (C / D) chỉ biết kết quả ở cuối dữ liệu, nên KHÔNG dùng làm "đã biết".

    python -m risk.credit_berka --seeds 10 --out ../fingraph-docs/bao-cao/rui-ro
"""

from __future__ import annotations

import argparse
import json
import pathlib
from typing import Callable, Dict, List

import numpy as np
import pandas as pd

from .stats import corrected_ttest, ms, num, pval

ONTO = "track_a_onto"
DATE_EPOCH = pd.Timestamp("1993-01-01")
WINDOWS = (90, 180, 365)
TEMPORAL_CUT = pd.Timestamp("1997-01-01")
BAD_KNOWN, GOOD_KNOWN = "FINISHED_UNPAID", "FINISHED_PAID"
# Lớp cha dùng làm đặc trưng G1 (có trong ontology/fingraph.ttl); con của chúng gộp lên nhờ subclass closure.
G1_CLASSES = ("fin:CreditCard", "fin:ClassicCard", "fin:JuniorCard", "fin:GoldCard", "fin:CreditProduct",
              "fin:PaymentService", "fin:RecurringPayment", "fin:InsuranceProduct")


def _iri_col(iri: str) -> str:
    return "g1_has_" + iri.split(":", 1)[1].lower()


GROUPS: Dict[str, List[str]] = {
    "F0": (["amount", "duration_months", "monthly_payment", "payment_to_income", "acct_age_days", "age", "is_female",
            "stmt_weekly", "stmt_after_trans", "inhabitants", "urban_ratio", "avg_salary", "unemployment_96",
            "entrepreneurs_per_1000", "crimes_96", "n_all", "bal_last", "pen_all"]
           + [f"{m}_{w}" for w in WINDOWS for m in ("bal_min", "bal_avg", "bal_std", "neg", "n", "in", "out", "pen")]),
    "G1": [_iri_col(c) for c in G1_CLASSES] + ["g1_n_classes", "g1_days_since_first_card"],
    "G2": ["g2_has_disponent", "g2_n_clients_on_account", "g2_owner_n_accounts"],
    "G3": ["g3_n_partners", "g3_n_partner_banks", "g3_partner_degree_mean", "g3_n_neighbor_accounts",
           "g3_known_bad_neighbors", "g3_known_good_neighbors", "g3_known_bad_share"],
    "G4": ["g4_district_bad_rate", "g4_region_bad_rate", "g4_district_known"],
}
GRAPH = ("G1", "G2", "G3", "G4")
LABEL = "y"

# ------------------------------------------------------------------------------------------------ SQL
_W = ",\n  ".join(
    f"min(b) FILTER (WHERE dd <= {w}) AS bal_min_{w}, avg(b) FILTER (WHERE dd <= {w}) AS bal_avg_{w}, "
    f"stddev_samp(b) FILTER (WHERE dd <= {w}) AS bal_std_{w}, count_if(dd <= {w} AND b < 0) AS neg_{w}, "
    f"count_if(dd <= {w}) AS n_{w}, sum(CASE WHEN dd <= {w} AND dir = 'CREDIT' THEN amt ELSE 0 END) AS in_{w}, "
    f"sum(CASE WHEN dd <= {w} AND dir = 'DEBIT' THEN amt ELSE 0 END) AS out_{w}, "
    f"count_if(dd <= {w} AND p = 'PENALTY_INTEREST') AS pen_{w}" for w in WINDOWS)
_LIVE = "coalesce(ds_record_status, 'I') <> 'D'"

SQL_FLAT = f"""
WITH l AS (SELECT * FROM silver_berka.loan WHERE {_LIVE}),
o AS (SELECT account_id, min(client_id) AS client_id FROM silver_berka.disp WHERE is_owner AND {_LIVE} GROUP BY 1),
tr AS (SELECT l.loan_id, date_diff('day', t.trans_date, l.granted_date) AS dd, CAST(t.balance_after AS double) AS b,
              CAST(t.amount AS double) AS amt, t.direction AS dir, t.purpose AS p, t.trans_date
       FROM l JOIN silver_berka.trans t ON t.account_id = l.account_id AND t.trans_date < l.granted_date
       WHERE coalesce(t.ds_record_status, 'I') <> 'D'),
agg AS (SELECT loan_id, count(*) AS n_all, min_by(b, dd) AS bal_last, count_if(p = 'PENALTY_INTEREST') AS pen_all,
  {_W}
  FROM tr GROUP BY loan_id)
SELECT l.loan_id, l.account_id, o.client_id, l.granted_date, l.maturity_date, l.status_code,
       CASE WHEN l.is_problem_loan THEN 1 ELSE 0 END AS y,
       CAST(l.amount AS double) AS amount, l.duration_months, CAST(l.monthly_payment AS double) AS monthly_payment,
       date_diff('day', a.opened_date, l.granted_date) AS acct_age_days, a.statement_frequency,
       c.gender, date_diff('year', c.birth_date, l.granted_date) AS age,
       d.inhabitants, CAST(d.urban_ratio AS double) AS urban_ratio, d.avg_salary,
       CAST(d.unemployment_96 AS double) AS unemployment_96, d.entrepreneurs_per_1000, d.crimes_96,
       agg.n_all, agg.bal_last, agg.pen_all,
       {", ".join(f"agg.{m}_{w}" for w in WINDOWS for m in ("bal_min", "bal_avg", "bal_std", "neg", "n", "in", "out", "pen"))}
FROM l
JOIN silver_berka.account a ON a.account_id = l.account_id AND coalesce(a.ds_record_status, 'I') <> 'D'
JOIN o ON o.account_id = l.account_id
JOIN silver_berka.client c ON c.client_id = o.client_id AND coalesce(c.ds_record_status, 'I') <> 'D'
JOIN silver_berka.district d ON d.district_id = a.district_id AND coalesce(d.ds_record_status, 'I') <> 'D'
LEFT JOIN agg ON agg.loan_id = l.loan_id
"""

_ACC = (f"JOIN {ONTO}.entity a ON a.uid = {{col}} AND a.class_iri = 'fin:Account' AND a.source_system = 'berka' "
        f"AND a.natural_key LIKE 'account_id=%'")
_ACC_ID = "CAST(regexp_extract(a.natural_key, 'account_id=([0-9]+)', 1) AS integer)"
_CLI = f"JOIN {ONTO}.entity c ON c.uid = {{col}} AND c.class_iri = 'fin:Customer' AND c.source_system = 'berka'"
_CLI_ID = "CAST(regexp_extract(c.natural_key, 'client_id=([0-9]+)', 1) AS integer)"
_BERKA = "source_dataset LIKE 'silver_berka%'"

SQL_HOLD = f"""
SELECT {_CLI_ID} AS client_id, regexp_replace(p.natural_key, '^iri=', '') AS iri, h.valid_from AS acquired,
       regexp_extract(hh.natural_key, 'loan_id=([0-9]+)', 1) AS loan_id
FROM {ONTO}.triple h {_CLI.format(col='h.subject_uid')}
JOIN {ONTO}.entity hh ON hh.uid = h.object_uid
JOIN {ONTO}.triple o ON o.subject_uid = h.object_uid AND o.predicate_iri = 'fin:ofProduct'
JOIN {ONTO}.entity p ON p.uid = o.object_uid
WHERE h.predicate_iri = 'fin:hasHolding' AND h.{_BERKA}
"""

SQL_ACCESS = f"""
SELECT {_CLI_ID} AS client_id, {_ACC_ID} AS account_id, t.predicate_iri AS role, t.valid_from AS since
FROM {ONTO}.triple t {_CLI.format(col='t.subject_uid')} {_ACC.format(col='t.object_uid')}
WHERE t.predicate_iri IN ('fin:holdsAccount', 'fin:isAuthorizedOn') AND t.{_BERKA}
"""

SQL_PARTNER = f"""
SELECT {_ACC_ID} AS account_id, t.object_uid AS partner, t.valid_from AS month
FROM {ONTO}.triple t {_ACC.format(col='t.subject_uid')}
WHERE t.predicate_iri = 'fin:transfersTo' AND t.{_BERKA}
UNION ALL
SELECT {_ACC_ID} AS account_id, t.subject_uid AS partner, t.valid_from AS month
FROM {ONTO}.triple t {_ACC.format(col='t.object_uid')}
WHERE t.predicate_iri = 'fin:transfersTo' AND t.{_BERKA}
"""

SQL_PARTNER_BANK = f"SELECT subject_uid AS partner, object_uid AS bank FROM {ONTO}.triple WHERE predicate_iri = 'fin:atBank' AND {_BERKA}"

SQL_OUTCOME = f"""
SELECT CAST(regexp_extract(h.natural_key, 'loan_id=([0-9]+)', 1) AS integer) AS loan_id, {_ACC_ID} AS account_id,
       s.object_literal AS status, s.valid_from AS granted, s.valid_to AS maturity
FROM {ONTO}.entity h
JOIN {ONTO}.triple s ON s.subject_uid = h.uid AND s.predicate_iri = 'fin:holdingStatus'
JOIN {ONTO}.triple v ON v.subject_uid = h.uid AND v.predicate_iri = 'fin:viaAccount'
{_ACC.format(col='v.object_uid')}
WHERE h.class_iri = 'fin:ProductHolding' AND h.source_system = 'berka' AND h.natural_key LIKE 'product=fin:Loan|%'
"""

SQL_LOC = f"""
SELECT DISTINCT {_ACC_ID} AS account_id, d.label AS district, r.label AS region
FROM {ONTO}.triple l {_ACC.format(col='l.subject_uid')}
JOIN {ONTO}.entity d ON d.uid = l.object_uid AND d.class_iri = 'fin:District'
LEFT JOIN (SELECT k.start_uid, r.label FROM {ONTO}.closure k
           JOIN {ONTO}.entity r ON r.uid = k.node_uid AND r.class_iri = 'fin:Region'
           WHERE k.predicate_iri = 'fin:partOf') r ON r.start_uid = d.uid
WHERE l.predicate_iri = 'fin:locatedIn' AND l.{_BERKA}
"""

GRAPH_SQL = {"hold": SQL_HOLD, "access": SQL_ACCESS, "partner": SQL_PARTNER, "pbank": SQL_PARTNER_BANK,
             "outcome": SQL_OUTCOME, "loc": SQL_LOC}


def fetch(use_cache: bool = True) -> Dict[str, pd.DataFrame]:
    from recsys.data import athena_df

    out = {"flat": athena_df(SQL_FLAT, use_cache=use_cache)}
    out.update({k: athena_df(s, use_cache=use_cache) for k, s in GRAPH_SQL.items()})
    return out


# ------------------------------------------------------------------------------------------------ đặc trưng
def _dt(s: pd.Series) -> pd.Series:
    return pd.to_datetime(s, errors="coerce")


def flat_features(flat: pd.DataFrame) -> pd.DataFrame:
    d = flat.copy()
    d["granted_date"] = _dt(d["granted_date"])
    d["is_female"] = (d["gender"].astype(str).str.upper().str[0] == "F").astype(int)
    freq = d["statement_frequency"].astype(str).str.upper()
    d["stmt_weekly"] = (freq == "WEEKLY").astype(int)
    d["stmt_after_trans"] = freq.str.contains("TRANS").astype(int)
    d["payment_to_income"] = d["monthly_payment"] / (d["in_365"] / 12).replace(0, np.nan)
    return d


def g1_holdings(loans: pd.DataFrame, hold: pd.DataFrame, closure: List[Dict[str, str]]) -> pd.DataFrame:
    """Sản phẩm khách (chủ tài khoản vay) đã giữ TRƯỚC ngày giải ngân, gộp lên lớp cha. Bỏ chính khoản vay đang xét."""
    anc = pd.DataFrame(closure).rename(columns={"class_iri": "iri", "ancestor_iri": "anc"})[["iri", "anc"]]
    h = hold.rename(columns={"loan_id": "held_loan_id"}).copy()
    h["acquired"] = _dt(h["acquired"])
    m = loans[["loan_id", "client_id", "granted_date"]].merge(h, on="client_id")
    same = m["held_loan_id"].astype(str) == m["loan_id"].astype(str)
    m = m[(m["acquired"] < m["granted_date"]) & ~same]
    out = pd.DataFrame({"loan_id": loans["loan_id"]})
    if m.empty:
        for c in G1_CLASSES:
            out[_iri_col(c)] = 0
        out["g1_n_classes"], out["g1_days_since_first_card"] = 0, np.nan
        return out
    ma = m.merge(anc, on="iri", how="left")
    for c in G1_CLASSES:
        has = set(ma.loc[ma["anc"] == c, "loan_id"])
        out[_iri_col(c)] = out["loan_id"].isin(has).astype(int)
    out = out.merge(m.groupby("loan_id")["iri"].nunique().rename("g1_n_classes"), on="loan_id", how="left")
    cards = ma[ma["anc"] == "fin:CreditCard"].groupby("loan_id").agg(first=("acquired", "min"))
    out = out.merge(cards, on="loan_id", how="left")
    g = loans.set_index("loan_id")["granted_date"]
    out["g1_days_since_first_card"] = (out["loan_id"].map(g) - out["first"]).dt.days
    out["g1_n_classes"] = out["g1_n_classes"].fillna(0)
    return out.drop(columns=["first"])


def g2_coownership(loans: pd.DataFrame, access: pd.DataFrame) -> pd.DataFrame:
    a = access.copy()
    a["since"] = _dt(a["since"])
    m = loans[["loan_id", "account_id", "client_id", "granted_date"]]
    on_acc = m.merge(a, on="account_id", suffixes=("", "_a"))
    on_acc = on_acc[on_acc["since"] < on_acc["granted_date"]]
    disp = on_acc[on_acc["role"] == "fin:isAuthorizedOn"].groupby("loan_id").size()
    n_cli = on_acc.groupby("loan_id")["client_id_a"].nunique()
    own = m.merge(a, on="client_id", suffixes=("", "_a"))
    own = own[own["since"] < own["granted_date"]]
    n_acc = own.groupby("loan_id")["account_id_a"].nunique()
    out = pd.DataFrame({"loan_id": loans["loan_id"]})
    out["g2_has_disponent"] = out["loan_id"].map(disp).fillna(0).gt(0).astype(int)
    out["g2_n_clients_on_account"] = out["loan_id"].map(n_cli).fillna(0)
    out["g2_owner_n_accounts"] = out["loan_id"].map(n_acc).fillna(0)
    return out


def g3_partners(loans: pd.DataFrame, partner: pd.DataFrame, pbank: pd.DataFrame, outcome: pd.DataFrame) -> pd.DataFrame:
    """Đối tác (tài khoản ngoài) giao dịch với tài khoản vay trước mốc; liên đới qua đối tác chung với các tài khoản có
    khoản vay ĐÃ KẾT THÚC (đáo hạn) trước mốc. Mỗi phép so thời gian là '<' ngày giải ngân của khoản đang xét."""
    p = partner.copy()
    p["month"] = _dt(p["month"])
    m = loans[["loan_id", "account_id", "granted_date"]]
    mine = m.merge(p, on="account_id")
    mine = mine[mine["month"] < mine["granted_date"]][["loan_id", "account_id", "partner", "granted_date"]].drop_duplicates(
        ["loan_id", "partner"])
    out = pd.DataFrame({"loan_id": loans["loan_id"]})
    out["g3_n_partners"] = out["loan_id"].map(mine.groupby("loan_id").size()).fillna(0)
    b = mine.merge(pbank, on="partner", how="left")
    out["g3_n_partner_banks"] = out["loan_id"].map(b.groupby("loan_id")["bank"].nunique()).fillna(0)
    # bậc của đối tác = số tài khoản Berka khác đã giao dịch với nó trước mốc
    nb = mine.merge(p.rename(columns={"account_id": "nb_account", "month": "nb_month"}), on="partner")
    nb = nb[(nb["nb_account"] != nb["account_id"]) & (nb["nb_month"] < nb["granted_date"])]
    deg = nb.groupby(["loan_id", "partner"])["nb_account"].nunique().groupby("loan_id").mean()
    out["g3_partner_degree_mean"] = out["loan_id"].map(deg).fillna(0)
    nbs = nb[["loan_id", "nb_account", "granted_date"]].drop_duplicates(["loan_id", "nb_account"])
    out["g3_n_neighbor_accounts"] = out["loan_id"].map(nbs.groupby("loan_id").size()).fillna(0)
    oc = outcome.copy()
    oc["maturity"] = _dt(oc["maturity"])
    known = nbs.merge(oc.rename(columns={"account_id": "nb_account"}), on="nb_account")
    known = known[known["maturity"] < known["granted_date"]]
    bad = known[known["status"] == BAD_KNOWN].groupby("loan_id_x").size()
    good = known[known["status"] == GOOD_KNOWN].groupby("loan_id_x").size()
    out["g3_known_bad_neighbors"] = out["loan_id"].map(bad).fillna(0)
    out["g3_known_good_neighbors"] = out["loan_id"].map(good).fillna(0)
    tot = out["g3_known_bad_neighbors"] + out["g3_known_good_neighbors"]
    out["g3_known_bad_share"] = (out["g3_known_bad_neighbors"] / tot).where(tot > 0)
    return out


def g4_location(loans: pd.DataFrame, loc: pd.DataFrame, outcome: pd.DataFrame, prior_weight: float = 10.0) -> pd.DataFrame:
    """Tỉ lệ nợ xấu ĐÃ BIẾT (khoản đáo hạn trước mốc) của quận / vùng trên đồ thị, làm trơn về tỉ lệ chung đã biết."""
    lc = loc.drop_duplicates("account_id")
    m = loans[["loan_id", "account_id", "granted_date"]].merge(lc, on="account_id", how="left")
    oc = outcome.copy()
    oc["maturity"] = _dt(oc["maturity"])
    oc = oc[oc["status"].isin([BAD_KNOWN, GOOD_KNOWN])].merge(lc, on="account_id", how="left")
    oc["bad"] = (oc["status"] == BAD_KNOWN).astype(int)
    rows = []
    for r in m.itertuples(index=False):
        k = oc[oc["maturity"] < r.granted_date]
        base = k["bad"].mean() if len(k) else np.nan
        row = {"loan_id": r.loan_id}
        for lvl in ("district", "region"):
            s = k[k[lvl] == getattr(r, lvl)]["bad"]
            row[f"g4_{lvl}_bad_rate"] = ((s.sum() + prior_weight * base) / (len(s) + prior_weight)
                                         if not np.isnan(base) else np.nan)
            if lvl == "district":
                row["g4_district_known"] = len(s)
        rows.append(row)
    return pd.DataFrame(rows)


def build(g: Dict[str, pd.DataFrame], closure: List[Dict[str, str]] = None) -> pd.DataFrame:
    """Một dòng mỗi khoản vay: y, F0, G1..G4. `g` = kết quả fetch()."""
    if closure is None:
        from transforms.onto import tbox as T

        closure = T.subclass_closure(T.load())
    d = flat_features(g["flat"])
    loans = d[["loan_id", "account_id", "client_id", "granted_date"]]
    for part in (g1_holdings(loans, g["hold"], closure), g2_coownership(loans, g["access"]),
                 g3_partners(loans, g["partner"], g["pbank"], g["outcome"]), g4_location(loans, g["loc"], g["outcome"])):
        d = d.merge(part, on="loan_id", how="left")
    return d


# ------------------------------------------------------------------------------------------------ mô hình
def _models(seed: int) -> Dict[str, Callable]:
    from lightgbm import LGBMClassifier
    from sklearn.impute import SimpleImputer
    from sklearn.linear_model import LogisticRegression
    from sklearn.pipeline import make_pipeline
    from sklearn.preprocessing import StandardScaler

    return {
        "lgbm": lambda: LGBMClassifier(n_estimators=300, learning_rate=0.03, num_leaves=7, min_child_samples=15,
                                       subsample=0.8, subsample_freq=1, colsample_bytree=0.8, reg_lambda=1.0,
                                       random_state=seed, verbose=-1),
        "logreg": lambda: make_pipeline(SimpleImputer(strategy="median"), StandardScaler(),
                                        LogisticRegression(C=0.3, class_weight="balanced", max_iter=5000)),
    }


def usable(d: pd.DataFrame, cols: List[str]) -> List[str]:
    """Bỏ cột rỗng hoặc hằng (vd liên đới nợ xấu khi không có hàng xóm nào đã biết): không nhìn nhãn."""
    return [c for c in cols if d[c].nunique(dropna=True) > 1]


def variants() -> Dict[str, List[str]]:
    v = {"F0": GROUPS["F0"]}
    for k in GRAPH:
        v[f"F0+{k}"] = GROUPS["F0"] + GROUPS[k]
    v["F0+G*"] = GROUPS["F0"] + [c for k in GRAPH for c in GROUPS[k]]
    v["G* (chỉ đồ thị)"] = [c for k in GRAPH for c in GROUPS[k]]
    return v


def _scores(y, p) -> Dict[str, float]:
    from sklearn.metrics import average_precision_score, brier_score_loss, roc_auc_score

    return {"auc": roc_auc_score(y, p), "pr_auc": average_precision_score(y, p), "brier": brier_score_loss(y, p)}


def cross_validate(d: pd.DataFrame, seeds: int = 10, folds: int = 5, shuffle_label: bool = False, log=print) -> dict:
    """Lặp `seeds` lần 5-fold phân tầng; mọi biến thể và model dùng CÙNG các fold để so ghép cặp."""
    from sklearn.model_selection import StratifiedKFold

    y = d[LABEL].astype(int).to_numpy()
    if shuffle_label:
        y = np.random.default_rng(0).permutation(y)
    res: Dict[str, Dict[str, Dict[str, List[float]]]] = {}
    for s in range(seeds):
        for tr, te in StratifiedKFold(folds, shuffle=True, random_state=s).split(d, y):
            for vname, cols in variants().items():
                X = d[usable(d, cols)].astype("float64")
                for mname, mk in _models(s).items():
                    p = mk().fit(X.iloc[tr], y[tr]).predict_proba(X.iloc[te])[:, 1]
                    for k, v in _scores(y[te], p).items():
                        res.setdefault(mname, {}).setdefault(vname, {}).setdefault(k, []).append(float(v))
        log(f"  seed {s + 1}/{seeds}")
    n_test = len(d) // folds
    tests = {m: {v: {k: corrected_ttest(np.subtract(r[v][k], r["F0"][k]), len(d) - n_test, n_test)
                     for k in ("auc", "pr_auc")} for v in r if v != "F0"} for m, r in res.items()}
    return {"cv": res, "tests": tests}


def temporal(d: pd.DataFrame, cut: pd.Timestamp = TEMPORAL_CUT) -> dict:
    tr, te = d[d["granted_date"] < cut], d[d["granted_date"] >= cut]
    out = {"n_train": len(tr), "n_test": len(te), "pos_train": int(tr[LABEL].sum()), "pos_test": int(te[LABEL].sum()),
           "scores": {}}
    if tr[LABEL].nunique() < 2 or te[LABEL].nunique() < 2:
        return out
    for vname, cols in variants().items():
        cols = usable(d, cols)
        for mname, mk in _models(0).items():
            p = mk().fit(tr[cols].astype("float64"), tr[LABEL].astype(int).to_numpy()).predict_proba(
                te[cols].astype("float64"))[:, 1]
            out["scores"].setdefault(mname, {})[vname] = _scores(te[LABEL].astype(int).to_numpy(), p)
    return out


def importance(d: pd.DataFrame, top: int = 15) -> List[Dict[str, float]]:
    """Gain của LightGBM trên toàn bộ dữ liệu, biến thể F0+G* (chỉ để đọc, không để chọn đặc trưng)."""
    cols = usable(d, variants()["F0+G*"])
    m = _models(0)["lgbm"]().fit(d[cols].astype("float64"), d[LABEL].astype(int).to_numpy())
    gain = m.booster_.feature_importance("gain")
    s = pd.Series(gain / gain.sum(), index=cols).sort_values(ascending=False)
    grp = {c: k for k, cs in GROUPS.items() for c in cs}
    return [{"feature": f, "group": grp[f], "share": float(v)} for f, v in s.head(top).items()]


def run(seeds: int = 10, use_cache: bool = True, log=print) -> dict:
    g = fetch(use_cache)
    d = build(g)
    log(f"  {len(d)} khoan vay, {int(d[LABEL].sum())} co van de")
    r = {"n": len(d), "n_pos": int(d[LABEL].sum()), "status": d["status_code"].value_counts().to_dict(),
         "graph_coverage": {k: float((d[GROUPS[k]].fillna(0) != 0).any(axis=1).mean()) for k in GRAPH},
         "seeds": seeds, "dropped": [c for c in variants()["F0+G*"] if c not in usable(d, variants()["F0+G*"])]}
    r.update(cross_validate(d, seeds, log=log))
    r["shuffled"] = {m: {k: float(np.mean(v)) for k, v in x["F0+G*"].items()}
                     for m, x in cross_validate(d, 2, shuffle_label=True, log=lambda *_: None)["cv"].items()}
    r["temporal"] = temporal(d)
    r["importance"] = importance(d)
    return r


# ------------------------------------------------------------------------------------------------ báo cáo
def to_md(r: dict, day: str) -> str:
    L = [f"# Rủi ro tín dụng Berka: đặc trưng phẳng so với đặc trưng từ đồ thị tri thức ({day})", "",
         f"Bài toán: tại ngày giải ngân, dự đoán khoản vay có vấn đề (Berka status B: kết thúc chưa trả xong; D: đang "
         f"chạy và nợ quá hạn). {r['n']} khoản vay, {r['n_pos']} có vấn đề. Sinh bởi `python -m risk.credit_berka`.", "",
         "| Nhóm | Nguồn | Nội dung |", "|---|---|---|",
         "| F0 | silver_berka | Điều khoản vay, tuổi tài khoản, số dư / dòng tiền / phạt lãi 90-180-365 ngày trước giải ngân, thuộc tính quận |",
         "| G1 | track_a_onto | Sản phẩm đã giữ trước giải ngân, gộp lên lớp cha (subclass closure) |",
         "| G2 | track_a_onto | Đồng sở hữu: người được ủy quyền, số khách trên tài khoản, số tài khoản của chủ |",
         "| G3 | track_a_onto | Mạng đối tác `transfersTo` và liên đới với khoản vay đã đáo hạn trước mốc |",
         "| G4 | track_a_onto | Tỉ lệ nợ xấu đã biết của quận / vùng (`locatedIn`, `partOf`) |", "",
         "Tỉ lệ khoản vay có ít nhất một đặc trưng khác 0 trong nhóm: " +
         ", ".join(f"{k} {v:.0%}" for k, v in r["graph_coverage"].items()) + ". Cột rỗng hoặc hằng bị bỏ: " +
         (", ".join(f"`{c}`" for c in r.get("dropped", [])) or "không có") + ".", "",
         f"## 1. Kiểm định chéo ({r['seeds']} lần × 5 fold, cùng fold cho mọi biến thể)", ""]
    for m, res in r["cv"].items():
        L += [f"**{m}**", "", "| Biến thể | ROC-AUC | PR-AUC | Brier | Δ AUC so với F0 | p (AUC) | Δ PR-AUC | p (PR-AUC) |",
              "|---|---:|---:|---:|---:|---:|---:|---:|"]
        for v, s in res.items():
            t = r["tests"][m].get(v)
            dl = (f"{num(t['auc']['mean'], 4)} | {pval(t['auc']['p'])} | {num(t['pr_auc']['mean'], 4)} | "
                  f"{pval(t['pr_auc']['p'])}") if t else "– | – | – | –"
            L.append(f"| {v} | {ms(s['auc'])} | {ms(s['pr_auc'])} | {ms(s['brier'])} | {dl} |")
        L.append("")
    L += ["p: corrected resampled t-test (Nadeau–Bengio) trên chênh lệch ghép cặp theo fold.", "",
          "**Kiểm rò rỉ (xáo nhãn, F0+G\\*):** " + "; ".join(
              f"{m} AUC {num(x['auc'], 3)}" for m, x in r["shuffled"].items()) + " (kỳ vọng khoảng 0,5).", "",
          "## 2. Chia theo thời gian (giải ngân trước 1997 để học, từ 1997 để kiểm)", ""]
    t = r["temporal"]
    L.append(f"Học {t['n_train']} khoản ({t['pos_train']} có vấn đề), kiểm {t['n_test']} khoản ({t['pos_test']} có vấn đề).")
    L.append("")
    for m, res in t["scores"].items():
        L += [f"**{m}**", "", "| Biến thể | ROC-AUC | PR-AUC |", "|---|---:|---:|"]
        L += [f"| {v} | {num(s['auc'])} | {num(s['pr_auc'])} |" for v, s in res.items()]
        L.append("")
    L += ["## 3. Đặc trưng quan trọng (LightGBM, F0+G\\*, tỉ trọng gain)", "", "| Đặc trưng | Nhóm | Tỉ trọng |",
          "|---|---|---:|"]
    L += [f"| `{x['feature']}` | {x['group']} | {x['share']:.1%} |".replace(".", ",") for x in r["importance"]]
    L += ["", "## Giới hạn", "",
          f"- Mẫu nhỏ ({r['n_pos']} ca dương): độ lệch giữa các fold lớn, chỉ nên đọc chênh lệch kèm p.",
          "- Nhãn không cùng tầm nhìn: khoản A/B đã kết thúc, khoản C/D đang chạy tới cuối 1998 (khoản cấp muộn có ít thời "
          "gian để quá hạn). Phép chia theo thời gian cho thấy ảnh hưởng của điều này.",
          "- Liên đới (G3, G4) chỉ dùng khoản đã đáo hạn trước mốc nên rất thưa: Berka có ít khoản B và phần lớn đáo hạn "
          "sau 1997.",
          "- Thông tin của G1–G4 về nguyên tắc cũng có trong silver: đóng góp đo được là của các đặc trưng QUAN HỆ mà "
          "đồ thị cho truy vấn chung (cây lớp, đồng sở hữu, đối tác, phân cấp địa lý), không phải dữ liệu mới. "
          "F0 là bộ đặc trưng phẳng thông thường, không cố ý bỏ sót.",
          "- Bảng disp của Berka không có ngày: người được ủy quyền lấy `valid_from` = ngày mở tài khoản, nên G2 có thể "
          "chứa người được thêm SAU ngày giải ngân.",
          "- Đối tác ngoài gần như không dùng chung giữa các khách Berka, nên liên đới nợ xấu qua đối tác (G3) gần như "
          "rỗng: phần G3 đóng góp chủ yếu là số đối tác / ngân hàng đối tác."]
    return "\n".join(L) + "\n"


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description="Rủi ro tín dụng Berka: F0 phẳng so với đặc trưng đồ thị")
    ap.add_argument("--seeds", type=int, default=10)
    ap.add_argument("--no-cache", action="store_true")
    ap.add_argument("--out", default=None, help="thư mục ghi credit-berka.md / .json (vd ../fingraph-docs/bao-cao/rui-ro)")
    a = ap.parse_args(argv)
    r = run(a.seeds, use_cache=not a.no_cache)
    md = to_md(r, pd.Timestamp.today().strftime("%Y-%m-%d"))
    print(md)
    if a.out:
        out = pathlib.Path(a.out)
        out.mkdir(parents=True, exist_ok=True)
        (out / "credit-berka.md").write_text(md, encoding="utf-8")
        (out / "credit-berka.json").write_text(json.dumps(r, ensure_ascii=False, indent=1, default=str), encoding="utf-8")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
