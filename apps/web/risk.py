"""Rủi ro cho app nhân viên: cảnh báo rửa tiền (gold.aml_detect), màn điều tra một cảnh báo, tổng quan tuân thủ.

Mọi truy vấn chạy dưới persona analyst (Lake Formation quyết quyền). Tham số đi vào SQL chỉ qua danh sách trắng / regex.
Bảng gold chưa dựng (job chưa chạy) thì trả ready=False thay vì lỗi: trang nói rõ "chưa có số liệu"."""

from __future__ import annotations

import re
from typing import Any, Callable, Dict, List, Optional

from apps.portal import data as D

G, O = "track_a_gold", "track_a_onto"
RULES = {"FAN_OUT": "Chuyển đi nhiều nơi", "FAN_IN": "Nhận từ nhiều nơi", "CYCLE": "Tiền quay vòng",
         "SCATTER_GATHER": "Tán ra rồi gom lại", "ANY_RULE": "Bất kỳ luật nào", "MULTI_RULE_2": "Từ 2 luật trở lên"}
RULE_HELP = {"FAN_OUT": "Một tài khoản chuyển cho nhiều tài khoản khác nhau trong vài ngày",
             "FAN_IN": "Một tài khoản nhận từ nhiều tài khoản khác nhau trong vài ngày",
             "CYCLE": "Tiền quay về tài khoản xuất phát sau 2–3 bước chuyển",
             "SCATTER_GATHER": "Tiền tán qua nhiều trung gian rồi dồn về cùng một tài khoản"}
TYPOLOGY_VI = {"FAN-OUT": "Tán ra (fan-out)", "FAN-IN": "Gom vào (fan-in)", "CYCLE": "Vòng tròn", "SCATTER-GATHER": "Tán rồi gom",
               "GATHER-SCATTER": "Gom rồi tán", "BIPARTITE": "Hai phía", "STACK": "Chồng lớp", "RANDOM": "Ngẫu nhiên"}
SEVERITIES = ("high", "medium")
ALERT_ID = re.compile(r"^[0-9a-f]{16}$")
ACCOUNT = re.compile(r"^[0-9A-Za-z_-]{1,40}$")
MISSING = ("TABLE_NOT_FOUND", "does not exist", "not found")

ALERT_COLS = ("alert_id, rule, severity, alert_from, alert_date, bank, account, cp_bank, cp_account, score, n_txn, n_edges, "
              "first_ts, last_ts, currencies, n_laundering, typologies")
TXN_COLS = ("txn_id, event_ts, from_bank, from_account, to_bank, to_account, amount_paid, payment_currency, payment_format, "
            "is_laundering")

SQL_KPI = (f"SELECT (SELECT count(*) FROM {O}.entity WHERE class_iri = 'fin:LaunderingAttempt') AS cases, "
           f"(SELECT count(DISTINCT subject_uid) FROM {O}.triple WHERE predicate_iri = 'fin:involvedIn') AS accounts, "
           f"(SELECT count(*) FROM {O}.entity WHERE source_system = 'opensanctions' "
           f"AND contains(also_types, 'fin:SanctionedEntity')) AS sanctioned, "
           f"(SELECT count(*) FROM {O}.same_as_review) AS review_queue")
SQL_REVIEW_BANDS = (f"SELECT CASE WHEN confidence >= 0.8 THEN '0,8 – 0,9' WHEN confidence >= 0.7 THEN '0,7 – 0,8' "
                    f"ELSE '0,6 – 0,7' END AS band, count(*) AS pairs FROM {O}.same_as_review GROUP BY 1 ORDER BY 1 DESC")
SQL_AML_EVAL = ("SELECT rule, severity, n, n_laundering, tp, fp, fn, precision, recall, f1, alert_rate, n_alerts, eval_from, eval_to, "
                f"window_days, fan_min, sg_min, hub_max FROM {G}.aml_rule_eval_summary")
SQL_AML_TYPOLOGY = f"SELECT rule, typology, attempts, detected, recall FROM {G}.aml_rule_eval_typology"
SQL_ALERT_COUNTS = f"SELECT rule, severity, count(*) AS n, max(alert_date) AS last FROM {G}.aml_alert GROUP BY 1, 2"
SQL_CARD_HEADLINE = ("SELECT rule, n, n_fraud, tp, fp, fn, precision, recall, eval_from, eval_to FROM "
                     f"{G}.card_rule_eval_summary WHERE level = 'txn' AND severity = 'any' AND rule = 'ANY_RULE'")


def fnum(v: Any) -> Optional[float]:
    try:
        return None if v in (None, "") else float(v)
    except (TypeError, ValueError):
        return None


def inum(v: Any) -> Optional[int]:
    f = fnum(v)
    return None if f is None else int(f)


def missing(e: Exception) -> bool:
    return isinstance(e, D.QueryError) and any(m in str(e) for m in MISSING)


def sql_alerts(rule: Optional[str], severity: Optional[str], limit: int) -> str:
    where = []
    if rule:
        if rule not in RULE_HELP:
            raise ValueError("rule")
        where.append(f"rule = '{rule}'")
    if severity:
        if severity not in SEVERITIES:
            raise ValueError("severity")
        where.append(f"severity = '{severity}'")
    w = f" WHERE {' AND '.join(where)}" if where else ""
    return f"SELECT {ALERT_COLS} FROM {G}.aml_alert{w} ORDER BY alert_date DESC, score DESC, alert_id LIMIT {int(limit)}"


def sql_alert(alert_id: str) -> str:
    if not ALERT_ID.match(alert_id):
        raise ValueError("alert_id")
    return f"SELECT {ALERT_COLS} FROM {G}.aml_alert WHERE alert_id = '{alert_id}'"


def sql_alert_txn(rule: str, alert_id: str, limit: int = 500) -> str:
    if rule not in RULE_HELP or not ALERT_ID.match(alert_id):
        raise ValueError("alert")
    return (f"SELECT {TXN_COLS} FROM {G}.aml_alert_txn WHERE rule = '{rule}' AND alert_id = '{alert_id}' "      # rule: lọc phân vùng
            f"ORDER BY event_ts, txn_id LIMIT {int(limit)}")


def sql_accounts(keys: List[tuple]) -> Optional[str]:
    """Pháp nhân sở hữu các tài khoản trong cảnh báo (silver_aml.account, khoá ngân hàng + số tài khoản)."""
    ok = [(b, a) for b, a in keys if ACCOUNT.match(b or "") and ACCOUNT.match(a or "")][:200]
    if not ok:
        return None
    cond = " OR ".join(f"(bank_id = '{b}' AND account_number = '{a}')" for b, a in ok)
    return (f"SELECT DISTINCT bank_id, bank_name, account_number, entity_id, entity_name, entity_type "
            f"FROM silver_aml.account WHERE {cond}")


def alert_row(r: Dict[str, Any]) -> Dict[str, Any]:
    cp = f"{r['cp_bank']}:{r['cp_account']}" if r.get("cp_account") else None
    return {"id": r["alert_id"], "rule": r["rule"], "rule_label": RULES.get(r["rule"], r["rule"]), "severity": r["severity"],
            "from": str(r.get("alert_from") or "")[:10], "to": str(r.get("alert_date") or "")[:10],
            "account": f"{r['bank']}:{r['account']}", "counterpart": cp, "score": inum(r.get("score")),
            "n_txn": inum(r.get("n_txn")), "n_edges": inum(r.get("n_edges")), "first": r.get("first_ts"), "last": r.get("last_ts"),
            "currencies": r.get("currencies") or "", "n_laundering": inum(r.get("n_laundering")),
            "typologies": [TYPOLOGY_VI.get(t.strip(), t.strip()) for t in (r.get("typologies") or "").split(",") if t.strip()]}


def score_text(rule: str, score: Optional[int]) -> str:
    if score is None:
        return ""
    return {"FAN_OUT": f"{score} tài khoản nhận khác nhau", "FAN_IN": f"{score} tài khoản gửi khác nhau",
            "CYCLE": f"vòng {score} bước", "SCATTER_GATHER": f"{score} trung gian khác nhau"}.get(rule, str(score))


class Risk:
    """Gắn vào Service: dùng chung cache và persona."""

    def __init__(self, q: Callable[..., List[Dict[str, Any]]], ttl: float = 600, stale: float = 0,
                 run: Optional[Callable[..., List[Any]]] = None):
        self._q, self.ttl, self.stale = q, ttl, stale
        self.run = run or (lambda *fns: [f() for f in fns])      # Service truyền bản chạy song song

    def q(self, sql: str, **kw) -> List[Dict[str, Any]]:
        return self._q(sql, ttl=self.ttl, stale=self.stale, **kw)

    def _opt(self, sql: str, **kw) -> Optional[List[Dict[str, Any]]]:
        try:
            return self.q(sql, **kw)
        except D.QueryError as e:
            if missing(e):
                return None
            raise

    def alerts(self, rule: Optional[str], severity: Optional[str], limit: int = 200) -> Dict[str, Any]:
        sql = sql_alerts(rule, severity, limit)
        counts, rows = self.run(lambda: self._opt(SQL_ALERT_COUNTS), lambda: self._opt(sql, max_rows=limit))
        if counts is None or rows is None:
            return {"ready": False, "rows": [], "counts": [], "rules": RULE_HELP, "labels": {r: RULES[r] for r in RULE_HELP}}
        out = [{**alert_row(r), "score_text": score_text(r["rule"], inum(r.get("score")))} for r in rows]
        return {"ready": True, "rows": out, "rules": RULE_HELP, "labels": {r: RULES[r] for r in RULE_HELP},
                "counts": [{"rule": c["rule"], "label": RULES.get(c["rule"], c["rule"]), "severity": c["severity"], "n": inum(c["n"]),
                            "last": str(c.get("last") or "")[:10]} for c in counts]}

    def alert(self, alert_id: str) -> Optional[Dict[str, Any]]:
        a = self._opt(sql_alert(alert_id))
        if not a:
            return None
        head = alert_row(a[0])
        txn = [{"id": t["txn_id"], "ts": t["event_ts"], "from": f"{t['from_bank']}:{t['from_account']}",
                "to": f"{t['to_bank']}:{t['to_account']}", "amount": fnum(t["amount_paid"]), "currency": t["payment_currency"],
                "format": t["payment_format"], "laundering": str(t.get("is_laundering")).lower() == "true"}
               for t in self.q(sql_alert_txn(head["rule"], alert_id), max_rows=500)]
        keys = sorted({tuple(x.split(":", 1)) for t in txn for x in (t["from"], t["to"])})
        sql = sql_accounts(keys)
        owners = {}
        if sql:
            try:
                owners = {f"{r['bank_id']}:{r['account_number']}": {"bank": r.get("bank_name"), "entity": r.get("entity_name"),
                                                                    "entity_id": r.get("entity_id"), "type": r.get("entity_type")}
                          for r in self.q(sql, max_rows=500)}
            except D.QueryError as e:          # danh mục tài khoản là phần thêm: thiếu quyền / chưa có bảng thì vẫn điều tra được
                print(f"[risk] accounts: {str(e)[:160]}", flush=True)
        nodes = [{"id": k, **owners.get(k, {}), "main": k in (head["account"], head["counterpart"])} for k in
                 sorted({x for t in txn for x in (t["from"], t["to"])})]
        return {**head, "score_text": score_text(head["rule"], head["score"]), "rule_help": RULE_HELP.get(head["rule"], ""),
                "transactions": txn, "accounts": nodes}

    def compliance(self) -> Dict[str, Any]:
        def num(rows, *cols):
            return [{**r, **{c: fnum(r.get(c)) for c in cols}} for r in rows or []]

        kpi, aml, typ, card, bands = self.run(*[(lambda s=s: self._opt(s)) for s in
                                                (SQL_KPI, SQL_AML_EVAL, SQL_AML_TYPOLOGY, SQL_CARD_HEADLINE, SQL_REVIEW_BANDS)])
        kpi = kpi or []
        aml = num(aml, "n", "n_laundering", "tp", "fp", "fn", "precision", "recall", "f1", "alert_rate", "n_alerts",
                  "window_days", "fan_min", "sg_min", "hub_max")
        typ = num(typ, "attempts", "detected", "recall")
        card = num(card, "n", "n_fraud", "tp", "fp", "fn", "precision", "recall")
        bands = num(bands, "pairs")
        for r in aml:
            r["label"] = RULES.get(r["rule"], r["rule"])
            r["eval_from"], r["eval_to"] = str(r.get("eval_from") or "")[:10], str(r.get("eval_to") or "")[:10]
        for r in typ:
            r["label"] = RULES.get(r["rule"], r["rule"])
            r["typology_label"] = TYPOLOGY_VI.get(r["typology"], r["typology"])
        return {"kpi": {k: inum(v) for k, v in (kpi[0].items() if kpi else [])},
                "aml": aml, "typology": typ, "card": card[0] if card else None, "review_bands": bands}
