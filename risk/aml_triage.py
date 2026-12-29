"""Lọc cảnh báo rửa tiền bằng ngữ cảnh đồ thị: xếp hạng lại gold.aml_alert, so cách xếp chỉ dựa trên luật (R0) với
cách thêm đặc trưng đọc từ track_a_onto (O1..O4). Nhãn: cảnh báo có ít nhất một giao dịch rửa tiền (IBM AML).

    R0  luật (gold): luật, mức, score, n_txn, n_edges, độ dài, số luật cùng bắn trên tài khoản, số cảnh báo trước đó
    O1  cùng chủ: tỉ lệ đối tác thuộc CÙNG pháp nhân (isHeldBy) với tài khoản bị cảnh báo
    O2  hồ sơ pháp nhân / ngân hàng: n_accounts, entity_type của Party, số tài khoản của ngân hàng (atBank)
    O3  quan hệ ổn định: tỉ lệ đối tác đã có cạnh transfersTo với tài khoản TRƯỚC cửa sổ cảnh báo (chỉ dùng valid_from)
    O4  gần vụ đã biết: tài khoản / chủ / đối tác dính vụ (involvedIn) đã KẾT THÚC trước cửa sổ cảnh báo

Chống rò rỉ: không dùng n_laundering, typologies, weight của transfersTo (tổng cả kỳ); mốc = đầu cửa sổ cảnh báo
(alert_from - (WINDOW_DAYS - 1)). Chia theo thời gian: học các ngày đầu, kiểm các ngày sau.

    python -m risk.aml_triage --out ../fingraph-docs/bao-cao/rui-ro
"""

from __future__ import annotations

import argparse
import json
import pathlib
from typing import Dict, List

import numpy as np
import pandas as pd

from .stats import bootstrap_ci, num

ONTO, GOLD = "track_a_onto", "track_a_gold"
WINDOW_DAYS = 3                       # khớp aml_detect.DEFAULTS["WINDOW_DAYS"]
TEST_FROM = pd.Timestamp("2023-01-10")
BUDGETS = (1000, 5000, 10000)
RULES = ("FAN_OUT", "FAN_IN", "CYCLE", "SCATTER_GATHER")
ETYPES = ("Partnership", "Sole Proprietorship", "Corporation", "Individual", "Country")
_Z = "regexp_replace({c}, '^0+(?=.)', '')"   # mã ngân hàng lệch số 0 đầu giữa các file (như mappings/aml.yml)
_AML = "source_dataset LIKE 'silver_aml%'"

SQL_FEATURES = f"""
WITH al AS (SELECT alert_id, {_Z.format(c='bank')} AS b, account AS a, alert_from,
                   date_add('day', -{WINDOW_DAYS - 1}, alert_from) AS ws
            FROM {GOLD}.aml_alert),
x AS (SELECT DISTINCT alert_id, {_Z.format(c='from_bank')} AS fb, from_account AS fa,
                      {_Z.format(c='to_bank')} AS tb, to_account AS ta FROM {GOLD}.aml_alert_txn),
ends AS (SELECT alert_id, fb AS cb, fa AS ca FROM x UNION SELECT alert_id, tb, ta FROM x),
cp AS (SELECT e.alert_id, e.cb, e.ca FROM ends e JOIN al ON al.alert_id = e.alert_id WHERE NOT (e.cb = al.b AND e.ca = al.a)),
ent AS (SELECT uid, regexp_extract(natural_key, '^bank_id=([^|]*)', 1) AS b,
               regexp_extract(natural_key, 'account_number=(.*)$', 1) AS a
        FROM {ONTO}.entity WHERE class_iri = 'fin:Account' AND source_system = 'aml'),
own AS (SELECT subject_uid AS acc, object_uid AS party FROM {ONTO}.triple WHERE predicate_iri = 'fin:isHeldBy' AND {_AML}),
party AS (SELECT uid, try_cast(element_at(attributes, 'n_accounts') AS integer) AS n_acc,
                 element_at(attributes, 'entity_type') AS etype
          FROM {ONTO}.entity WHERE class_iri = 'fin:Party' AND source_system = 'aml'),
acc_bank AS (SELECT subject_uid AS acc, object_uid AS bank FROM {ONTO}.triple WHERE predicate_iri = 'fin:atBank' AND {_AML}),
bank_size AS (SELECT bank, count(*) AS n FROM acc_bank GROUP BY bank),
rel AS (SELECT subject_uid AS s, object_uid AS o, valid_from AS f FROM {ONTO}.triple
        WHERE predicate_iri = 'fin:transfersTo' AND {_AML}),
known_acc AS (SELECT t.subject_uid AS acc, min(e.valid_to) AS known_from
              FROM {ONTO}.triple t JOIN {ONTO}.entity e ON e.uid = t.object_uid AND e.class_iri = 'fin:LaunderingAttempt'
              WHERE t.predicate_iri = 'fin:involvedIn' GROUP BY t.subject_uid),
known_party AS (SELECT o.party, min(k.known_from) AS known_from FROM known_acc k JOIN own o ON o.acc = k.acc GROUP BY o.party),
aa AS (SELECT al.alert_id, al.ws, e.uid AS acc, o.party, p.n_acc, p.etype, bs.n AS bank_n,
              ka.known_from AS acc_known, kp.known_from AS party_known
       FROM al LEFT JOIN ent e ON e.b = al.b AND e.a = al.a
       LEFT JOIN own o ON o.acc = e.uid LEFT JOIN party p ON p.uid = o.party
       LEFT JOIN acc_bank ab ON ab.acc = e.uid LEFT JOIN bank_size bs ON bs.bank = ab.bank
       LEFT JOIN known_acc ka ON ka.acc = e.uid LEFT JOIN known_party kp ON kp.party = o.party),
cf AS (SELECT cp.alert_id, ce.uid AS cuid, co.party AS cparty, cpp.n_acc AS c_n_acc, ck.known_from AS c_known,
              least(coalesce(r1.f, DATE '9999-12-31'), coalesce(r2.f, DATE '9999-12-31')) AS rel_from
       FROM cp JOIN aa ON aa.alert_id = cp.alert_id
       LEFT JOIN ent ce ON ce.b = cp.cb AND ce.a = cp.ca
       LEFT JOIN own co ON co.acc = ce.uid LEFT JOIN party cpp ON cpp.uid = co.party
       LEFT JOIN known_acc ck ON ck.acc = ce.uid
       LEFT JOIN rel r1 ON r1.s = aa.acc AND r1.o = ce.uid
       LEFT JOIN rel r2 ON r2.s = ce.uid AND r2.o = aa.acc)
SELECT aa.alert_id,
       count(cf.alert_id) AS n_cp,
       count_if(cf.cparty = aa.party) AS n_same_owner,
       count_if(cf.rel_from < aa.ws) AS n_known_rel,
       count_if(cf.c_known < aa.ws) AS n_cp_known_case,
       avg(cf.c_n_acc) AS cp_party_n_acc_mean,
       max(aa.n_acc) AS party_n_acc, max(aa.etype) AS etype, max(aa.bank_n) AS bank_n,
       max(CASE WHEN aa.acc_known < aa.ws THEN 1 ELSE 0 END) AS acct_known_case,
       max(CASE WHEN aa.party_known < aa.ws THEN 1 ELSE 0 END) AS owner_known_case,
       max(CASE WHEN aa.acc IS NULL THEN 0 ELSE 1 END) AS on_graph
FROM aa LEFT JOIN cf ON cf.alert_id = aa.alert_id
GROUP BY aa.alert_id
"""

SQL_ALERTS = (f"SELECT alert_id, rule, severity, alert_from, alert_date, {_Z.format(c='bank')} AS bank, account, score, "
              f"n_txn, n_edges, CASE WHEN n_laundering > 0 THEN 1 ELSE 0 END AS y FROM {GOLD}.aml_alert")

SQL_ATTEMPTS = f"""
SELECT DISTINCT t.alert_id, la.attempt_id
FROM {GOLD}.aml_alert_txn t
JOIN (SELECT DISTINCT attempt_id, txn_id FROM silver_aml.laundering_attempt
      WHERE coalesce(ds_record_status, 'I') <> 'D') la ON la.txn_id = t.txn_id
"""

GROUPS: Dict[str, List[str]] = {
    "R0": ([f"rule_{r.lower()}" for r in RULES] + ["sev_high", "score", "n_txn", "n_edges", "dur_days",
                                                    "n_rules_account", "n_prior_alerts"]),
    "O1": ["o1_same_owner_share", "o1_all_same_owner"],
    "O2": ["o2_party_n_acc", "o2_cp_party_n_acc_mean", "o2_bank_n"] + [f"o2_etype_{e.split()[0].lower()}" for e in ETYPES],
    "O3": ["o3_known_rel_share"],
    "O4": ["o4_acct_known_case", "o4_owner_known_case", "o4_cp_known_case_share"],
}
ONTO_GROUPS = ("O1", "O2", "O3", "O4")
LABEL = "y"


def fetch(use_cache: bool = True) -> Dict[str, pd.DataFrame]:
    from recsys.data import athena_df

    return {"alerts": athena_df(SQL_ALERTS, use_cache=use_cache), "feat": athena_df(SQL_FEATURES, use_cache=use_cache),
            "att": athena_df(SQL_ATTEMPTS, use_cache=use_cache)}


# ------------------------------------------------------------------------------------------------ đặc trưng
def rule_features(alerts: pd.DataFrame) -> pd.DataFrame:
    """R0 chỉ từ gold.aml_alert. n_rules_account: số luật khác nhau có cảnh báo chồng thời gian trên cùng tài khoản;
    n_prior_alerts: số cảnh báo của tài khoản đã KẾT THÚC trước khi cảnh báo này bắt đầu."""
    d = alerts.copy()
    d["alert_from"], d["alert_date"] = pd.to_datetime(d["alert_from"]), pd.to_datetime(d["alert_date"])
    for r in RULES:
        d[f"rule_{r.lower()}"] = (d["rule"] == r).astype(int)
    d["sev_high"] = (d["severity"] == "high").astype(int)
    d["dur_days"] = (d["alert_date"] - d["alert_from"]).dt.days
    k = d[["alert_id", "bank", "account", "rule", "alert_from", "alert_date"]]
    m = k.merge(k, on=["bank", "account"], suffixes=("", "_o"))
    over = m[(m["alert_from_o"] <= m["alert_date"]) & (m["alert_date_o"] >= m["alert_from"])]
    d["n_rules_account"] = d["alert_id"].map(over.groupby("alert_id")["rule_o"].nunique()).fillna(1)
    prior = m[m["alert_date_o"] < m["alert_from"]]
    d["n_prior_alerts"] = d["alert_id"].map(prior.groupby("alert_id").size()).fillna(0)
    return d


def onto_features(feat: pd.DataFrame) -> pd.DataFrame:
    f = feat.copy()
    n = f["n_cp"].replace(0, np.nan)
    f["o1_same_owner_share"] = f["n_same_owner"] / n
    f["o1_all_same_owner"] = ((f["n_cp"] > 0) & (f["n_same_owner"] == f["n_cp"])).astype(int)
    f["o2_party_n_acc"], f["o2_cp_party_n_acc_mean"], f["o2_bank_n"] = f["party_n_acc"], f["cp_party_n_acc_mean"], f["bank_n"]
    for e in ETYPES:
        f[f"o2_etype_{e.split()[0].lower()}"] = (f["etype"] == e).astype(int)
    f["o3_known_rel_share"] = f["n_known_rel"] / n
    f["o4_acct_known_case"], f["o4_owner_known_case"] = f["acct_known_case"], f["owner_known_case"]
    f["o4_cp_known_case_share"] = f["n_cp_known_case"] / n
    return f


def build(g: Dict[str, pd.DataFrame]) -> pd.DataFrame:
    d = rule_features(g["alerts"]).merge(onto_features(g["feat"]), on="alert_id", how="left")
    d[LABEL] = d[LABEL].astype(int)
    return d


# ------------------------------------------------------------------------------------------------ đánh giá xếp hạng
def ranking_metrics(y: np.ndarray, score: np.ndarray, att: Dict[str, set], ids: np.ndarray) -> Dict[str, float]:
    """Precision@k, PR-AUC, recall theo vụ tại ngân sách k, và số cảnh báo cần xem để giữ 90% số vụ bắt được."""
    from sklearn.metrics import average_precision_score

    order = np.argsort(-score, kind="stable")
    ys, idx = y[order], ids[order]
    out = {"n": len(y), "base_rate": float(y.mean()), "pr_auc": float(average_precision_score(y, score))}
    all_att = set().union(*[att.get(i, set()) for i in ids]) if len(ids) else set()
    seen, cover = set(), []
    for i in idx:
        seen |= att.get(i, set())
        cover.append(len(seen))
    cover = np.asarray(cover)
    for k in BUDGETS:
        kk = min(k, len(y))
        out[f"p@{k}"] = float(ys[:kk].mean())
        out[f"att_recall@{k}"] = float(cover[kk - 1] / len(all_att)) if all_att else float("nan")
    if all_att:
        k90 = int(np.searchsorted(cover, 0.9 * len(all_att)) + 1)
        out["alerts_for_90pct_attempts"] = k90
        out["share_alerts_for_90pct_attempts"] = k90 / len(y)
    out["n_attempts"] = len(all_att)
    return out


def _lgbm(seed: int):
    from lightgbm import LGBMClassifier

    return LGBMClassifier(n_estimators=400, learning_rate=0.05, num_leaves=31, min_child_samples=50, subsample=0.8,
                          subsample_freq=1, colsample_bytree=0.8, random_state=seed, verbose=-1)


def variants() -> Dict[str, List[str]]:
    v = {"R0": GROUPS["R0"]}
    for k in ONTO_GROUPS:
        v[f"R0+{k}"] = GROUPS["R0"] + GROUPS[k]
    v["R0+O*"] = GROUPS["R0"] + [c for k in ONTO_GROUPS for c in GROUPS[k]]
    # bỏ O2 (thuộc tính tĩnh của pháp nhân / ngân hàng, dễ mang dấu vết bộ sinh dữ liệu IBM): chỉ còn đặc trưng QUAN HỆ
    v["R0+O1+O3+O4"] = GROUPS["R0"] + [c for k in ("O1", "O3", "O4") for c in GROUPS[k]]
    v["O* (chỉ đồ thị)"] = [c for k in ONTO_GROUPS for c in GROUPS[k]]
    return v


def evaluate(d: pd.DataFrame, att_rows: pd.DataFrame, seeds: int = 3, n_boot: int = 300, log=print) -> dict:
    att = att_rows.groupby("alert_id")["attempt_id"].agg(set).to_dict()
    tr, te = d[d["alert_date"] < TEST_FROM], d[d["alert_date"] >= TEST_FROM].reset_index(drop=True)
    ids, y = te["alert_id"].to_numpy(), te[LABEL].to_numpy()
    res = {"n_train": len(tr), "n_test": len(te), "pos_train": int(tr[LABEL].sum()), "pos_test": int(y.sum()),
           "coverage_on_graph": float(d["on_graph"].fillna(0).mean()), "models": {}}
    # cách xếp hiện có: theo score của luật (cảnh báo mức high trước)
    res["models"]["Luật hiện tại (mức, score)"] = ranking_metrics(y, te["sev_high"] * 1e6 + te["score"].fillna(0),
                                                                  att, ids)
    preds = {}
    for vname, cols in variants().items():
        ps = []
        for s in range(seeds):
            m = _lgbm(s).fit(tr[cols].astype("float64"), tr[LABEL].to_numpy())
            ps.append(m.predict_proba(te[cols].astype("float64"))[:, 1])
        preds[vname] = np.mean(ps, axis=0)
        res["models"][vname] = ranking_metrics(y, preds[vname], att, ids)
        log(f"  {vname}: PR-AUC {res['models'][vname]['pr_auc']:.4f}")
    from sklearn.metrics import average_precision_score

    groups = te["bank"].astype(str) + ":" + te["account"].astype(str)
    diff = lambda ix: (average_precision_score(y[ix], preds["R0+O*"][ix])  # noqa: E731
                       - average_precision_score(y[ix], preds["R0"][ix]))
    res["pr_auc_diff_ci"] = bootstrap_ci(np.arange(len(y)), groups.to_numpy(), diff, n_boot=n_boot)
    res["rule_same_owner"] = same_owner_rule(te, att)
    # kiểm rò rỉ: học trên nhãn xáo thì PR-AUC phải về khoảng tỉ lệ nền
    cols = variants()["R0+O*"]
    yr = np.random.default_rng(0).permutation(tr[LABEL].to_numpy())
    ps = _lgbm(0).fit(tr[cols].astype("float64"), yr).predict_proba(te[cols].astype("float64"))[:, 1]
    res["shuffled_pr_auc"] = float(average_precision_score(y, ps))
    res["importance"] = importance(tr)
    return res


def same_owner_rule(te: pd.DataFrame, att: Dict[str, set]) -> dict:
    """Luật thuần ontology, không ML: bỏ cảnh báo mà MỌI đối tác cùng chủ (isHeldBy) với tài khoản bị cảnh báo."""
    drop = te["o1_all_same_owner"].fillna(0).astype(bool)
    kept_att = set().union(*[att.get(i, set()) for i in te.loc[~drop, "alert_id"]])
    all_att = set().union(*[att.get(i, set()) for i in te["alert_id"]])
    return {"removed": int(drop.sum()), "removed_share": float(drop.mean()), "removed_pos": int(te.loc[drop, LABEL].sum()),
            "precision_before": float(te[LABEL].mean()), "precision_after": float(te.loc[~drop, LABEL].mean()),
            "attempts_lost": len(all_att - kept_att), "attempts_total": len(all_att)}


def importance(tr: pd.DataFrame, top: int = 15) -> List[Dict[str, float]]:
    cols = variants()["R0+O*"]
    m = _lgbm(0).fit(tr[cols].astype("float64"), tr[LABEL].to_numpy())
    gain = m.booster_.feature_importance("gain")
    s = pd.Series(gain / gain.sum(), index=cols).sort_values(ascending=False)
    grp = {c: k for k, cs in GROUPS.items() for c in cs}
    return [{"feature": f, "group": grp[f], "share": float(v)} for f, v in s.head(top).items()]


def run(seeds: int = 3, use_cache: bool = True, log=print) -> dict:
    g = fetch(use_cache)
    d = build(g)
    log(f"  {len(d)} canh bao, {int(d[LABEL].sum())} co giao dich rua tien")
    r = {"n": len(d), "n_pos": int(d[LABEL].sum()), "by_rule": d.groupby("rule")[LABEL].agg(["size", "mean"]).to_dict("index"),
         "date_from": str(d["alert_date"].min().date()), "date_to": str(d["alert_date"].max().date()), "seeds": seeds}
    r.update(evaluate(d, g["att"], seeds, log=log))
    return r


# ------------------------------------------------------------------------------------------------ báo cáo
def _i(v) -> str:
    return f"{int(v):,}".replace(",", ".")


def _pct(v) -> str:
    return "–" if v is None or (isinstance(v, float) and np.isnan(v)) else f"{v:.1%}".replace(".", ",")


def to_md(r: dict, day: str) -> str:
    L = [f"# Lọc cảnh báo rửa tiền bằng ngữ cảnh đồ thị tri thức ({day})", "",
         f"{_i(r['n'])} cảnh báo của 4 luật (`gold.aml_alert`, {r['date_from']} – {r['date_to']}), {_i(r['n_pos'])} cảnh báo có "
         f"ít nhất một giao dịch rửa tiền (precision cấp cảnh báo {_pct(r['n_pos'] / r['n'])}). Học trên cảnh báo trước "
         f"{TEST_FROM.date()}, kiểm từ ngày đó: học {_i(r['n_train'])} ({_i(r['pos_train'])} dương), kiểm {_i(r['n_test'])} "
         f"({_i(r['pos_test'])} dương). {_pct(r['coverage_on_graph'])} tài khoản bị cảnh báo khớp được node trên đồ thị. "
         f"Sinh bởi `python -m risk.aml_triage`.", "",
         "| Nhóm | Nguồn | Nội dung |", "|---|---|---|",
         "| R0 | gold | Luật, mức, score, số giao dịch / cạnh, độ dài, số luật cùng bắn, số cảnh báo trước đó |",
         "| O1 | track_a_onto | Đối tác cùng pháp nhân (`isHeldBy`) |",
         "| O2 | track_a_onto | Hồ sơ pháp nhân (`n_accounts`, `entity_type`), cỡ ngân hàng (`atBank`) |",
         "| O3 | track_a_onto | Đối tác đã có `transfersTo` trước cửa sổ cảnh báo |",
         "| O4 | track_a_onto | Tài khoản / chủ / đối tác dính vụ (`involvedIn`) đã kết thúc trước cửa sổ |", "",
         f"## 1. Xếp hạng trên tập kiểm (LightGBM, trung bình {r['seeds']} seed)", "",
         "| Cách xếp | PR-AUC | P@1.000 | P@5.000 | P@10.000 | Vụ bắt được @1.000 | @5.000 | Cảnh báo cần xem để giữ 90% số vụ |",
         "|---|---:|---:|---:|---:|---:|---:|---:|"]
    for name, m in r["models"].items():
        k90 = (f"{_i(m['alerts_for_90pct_attempts'])} ({_pct(m['share_alerts_for_90pct_attempts'])})"
               if "alerts_for_90pct_attempts" in m else "–")
        L.append(f"| {name} | {num(m['pr_auc'])} | {_pct(m['p@1000'])} | {_pct(m['p@5000'])} | {_pct(m['p@10000'])} | "
                 f"{_pct(m['att_recall@1000'])} | {_pct(m['att_recall@5000'])} | {k90} |")
    lo, hi = r["pr_auc_diff_ci"]
    any_m = next(iter(r["models"].values()))
    L += ["", f"Tỉ lệ nền trên tập kiểm: {_pct(any_m['base_rate'])}; {_i(any_m['n_attempts'])} vụ IBM có giao dịch nằm "
          f"trong cảnh báo của tập kiểm. Chênh PR-AUC (R0+O\\* − R0), CI 95% bootstrap theo tài khoản: "
          f"[{num(lo)}; {num(hi)}]. Kiểm rò rỉ (học trên nhãn xáo, R0+O\\*): PR-AUC {num(r['shuffled_pr_auc'])} "
          f"(kỳ vọng xấp xỉ tỉ lệ nền).", "", "## 2. Luật thuần ontology: bỏ cảnh báo mà mọi đối tác cùng chủ", ""]
    s = r["rule_same_owner"]
    L += [f"Bỏ {_i(s['removed'])} cảnh báo ({_pct(s['removed_share'])} tập kiểm), trong đó {_i(s['removed_pos'])} cảnh báo "
          f"dương. Precision {_pct(s['precision_before'])} → {_pct(s['precision_after'])}; mất {_i(s['attempts_lost'])} / "
          f"{_i(s['attempts_total'])} vụ (vụ chỉ nằm trong các cảnh báo bị bỏ).", "",
          "## 3. Đặc trưng quan trọng (R0+O\\*, tỉ trọng gain trên tập học)", "", "| Đặc trưng | Nhóm | Tỉ trọng |",
          "|---|---|---:|"]
    L += [f"| `{x['feature']}` | {x['group']} | {_pct(x['share'])} |" for x in r["importance"]]
    L += ["", "## Giới hạn", "",
          "- O2 (số tài khoản của pháp nhân, cỡ ngân hàng) là thuộc tính tĩnh, mạnh nhất nhưng dễ phản ánh cách bộ sinh "
          "dữ liệu IBM tạo pháp nhân rửa tiền, chưa chắc khái quát sang ngân hàng thật. Dòng R0+O1+O3+O4 là kết quả "
          "chỉ dựa trên đặc trưng quan hệ.",
          "- IBM AML là dữ liệu tổng hợp, chỉ 16 ngày: lịch sử trước cửa sổ (O3, O4) ngắn, nhất là các ngày đầu.",
          "- O4 giả định vụ đã kết thúc thì đã được xác nhận. Ở ngân hàng thật, kết luận điều tra đến muộn hơn.",
          "- Nhãn cảnh báo dương khi có ÍT NHẤT một giao dịch rửa tiền; cảnh báo lớn (FAN_OUT nhiều giao dịch) dễ dương hơn.",
          "- Thông tin của O1–O4 cũng có ở silver_aml: đóng góp đo được là của các đặc trưng quan hệ (chủ sở hữu, lịch sử "
          "quan hệ, vụ đã biết) mà đồ thị cho truy vấn chung."]
    return "\n".join(L) + "\n"


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description="Xếp hạng lại cảnh báo rửa tiền bằng ngữ cảnh đồ thị")
    ap.add_argument("--seeds", type=int, default=3)
    ap.add_argument("--no-cache", action="store_true")
    ap.add_argument("--out", default=None, help="thư mục ghi aml-triage.md / .json")
    a = ap.parse_args(argv)
    r = run(a.seeds, use_cache=not a.no_cache)
    md = to_md(r, pd.Timestamp.today().strftime("%Y-%m-%d"))
    print(md)
    if a.out:
        out = pathlib.Path(a.out)
        out.mkdir(parents=True, exist_ok=True)
        (out / "aml-triage.md").write_text(md, encoding="utf-8")
        (out / "aml-triage.json").write_text(json.dumps(r, ensure_ascii=False, indent=1, default=str), encoding="utf-8")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
