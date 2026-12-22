"""App web, mảng rủi ro: danh sách cảnh báo rửa tiền, màn điều tra, tổng quan tuân thủ. Không chạm AWS."""

import pytest

pytest.importorskip("fastapi")
pytest.importorskip("authlib")

from apps.portal import data as D                          # noqa: E402
from apps.web import risk as R                             # noqa: E402
from tests.web.test_web_api import client, env            # noqa: E402,F401  (fixture)

AID = "0123456789abcdef"
ALERT = {"alert_id": AID, "rule": "FAN_OUT", "severity": "high", "alert_from": "2022-09-02", "alert_date": "2022-09-03",
         "bank": "011", "account": "8000A", "cp_bank": None, "cp_account": None, "score": "12", "n_txn": "13", "n_edges": "12",
         "first_ts": "2022-09-01 10:00:00", "last_ts": "2022-09-03 09:00:00", "currencies": "US Dollar", "n_laundering": "13",
         "typologies": "FAN-OUT"}
TXN = [{"txn_id": f"t{i}", "event_ts": f"2022-09-0{1 + i % 3} 10:00:00", "from_bank": "011", "from_account": "8000A",
        "to_bank": "022", "to_account": f"9{i}", "amount_paid": "1500.5", "payment_currency": "US Dollar", "payment_format": "Wire",
        "is_laundering": "true"} for i in range(3)]


def lake(seen, missing=()):
    def run_sql(session, workgroup, sql, timeout_s=90, max_rows=1000):
        seen.append(sql)
        for t in missing:
            if t in sql:
                raise D.QueryError(f"TABLE_NOT_FOUND: line 1:1: Table 'awsdatacatalog.{t}' does not exist")
        if "aml_alert_txn" in sql:
            return TXN
        if "count(*) AS n, max(alert_date)" in sql:
            return [{"rule": "FAN_OUT", "severity": "high", "n": "4", "last": "2022-09-03"}]
        if "aml_alert" in sql:
            return [ALERT]
        if "silver_aml.account" in sql:
            return [{"bank_id": "011", "bank_name": "Bank A", "account_number": "8000A", "entity_id": "E1",
                     "entity_name": "Corporation #1", "entity_type": "Corporation"}]
        if "aml_rule_eval_summary" in sql:
            return [{"rule": "FAN_OUT", "severity": "any", "n": "1000", "n_laundering": "10", "tp": "6", "fp": "40", "fn": "4",
                     "precision": "0.13", "recall": "0.6", "f1": "0.21", "alert_rate": "0.046", "n_alerts": "12",
                     "eval_from": "2022-09-03", "eval_to": "2022-09-18", "window_days": "3", "fan_min": "5", "sg_min": "3", "hub_max": "50"}]
        if "aml_rule_eval_typology" in sql:
            return [{"rule": "ANY_RULE", "typology": "CYCLE", "attempts": "20", "detected": "15", "recall": "0.75"}]
        if "same_as_review GROUP BY" in sql:
            return [{"band": "0,8 – 0,9", "pairs": "7"}]
        if "fin:LaunderingAttempt" in sql:
            return [{"cases": "300", "accounts": "900", "sanctioned": "50", "review_queue": "7"}]
        return []
    return run_sql


def test_danh_sach_canh_bao_va_loc(env):
    seen = []
    env.mp.setattr(D, "run_sql", lake(seen))
    c = client(env)
    d = c.get("/api/aml/alerts?rule=FAN_OUT&severity=high").json()
    assert d["ready"] and d["rows"][0]["account"] == "011:8000A" and d["rows"][0]["score_text"] == "12 tài khoản nhận khác nhau"
    assert d["rows"][0]["typologies"] == ["Tán ra (fan-out)"] and d["counts"][0]["n"] == 4
    assert any("rule = 'FAN_OUT' AND severity = 'high'" in s for s in seen)
    # Tham số ngoài danh sách trắng không tới được SQL
    assert c.get("/api/aml/alerts?rule=X' OR 1=1 --").status_code == 422
    assert c.get("/api/aml/alerts?severity=low").status_code == 422


def test_chua_dung_bang_thi_noi_ro_khong_loi(env):
    env.mp.setattr(D, "run_sql", lake([], missing=("track_a_gold.aml_alert", "aml_rule_eval")))
    c = client(env)
    assert c.get("/api/aml/alerts").json() == {"ready": False, "rows": [], "counts": [], "rules": R.RULE_HELP,
                                                "labels": {r: R.RULES[r] for r in R.RULE_HELP}}
    assert c.get(f"/api/aml/alerts/{AID}").status_code == 404
    d = c.get("/api/compliance").json()
    assert d["aml"] == [] and d["typology"] == [] and d["kpi"]["cases"] == 300


def test_man_dieu_tra_mot_canh_bao(env):
    seen = []
    env.mp.setattr(D, "run_sql", lake(seen))
    audit = []
    env.mp.setattr("apps.portal.auth.audit", lambda user, event, **kw: audit.append((event, kw)))
    d = client(env).get(f"/api/aml/alerts/{AID}").json()
    assert d["rule_label"] == "Chuyển đi nhiều nơi" and d["n_txn"] == 13 and len(d["transactions"]) == 3
    assert d["transactions"][0] == {"id": "t0", "ts": "2022-09-01 10:00:00", "from": "011:8000A", "to": "022:90", "amount": 1500.5,
                                    "currency": "US Dollar", "format": "Wire", "laundering": True}
    main = [a for a in d["accounts"] if a["main"]]
    assert [a["id"] for a in main] == ["011:8000A"] and main[0]["entity"] == "Corporation #1" and len(d["accounts"]) == 4
    assert any("rule = 'FAN_OUT' AND alert_id = '0123456789abcdef'" in s for s in seen)      # lọc theo phân vùng rule
    assert audit == [("aml_alert_view", {"alert_id": AID, "rule": "FAN_OUT", "app": "web"})]


def test_ma_canh_bao_sai_dang_bi_chan(env):
    env.mp.setattr(D, "run_sql", lake([]))
    c = client(env)
    for bad in ("0123", "0123456789ABCDEF", "0123456789abcdeg"):
        assert c.get(f"/api/aml/alerts/{bad}").status_code == 422


def test_tong_quan_tuan_thu(env):
    env.mp.setattr(D, "run_sql", lake([]))
    d = client(env).get("/api/compliance").json()
    assert d["kpi"] == {"cases": 300, "accounts": 900, "sanctioned": 50, "review_queue": 7}
    assert d["aml"][0]["label"] == "Chuyển đi nhiều nơi" and d["aml"][0]["recall"] == 0.6 and d["aml"][0]["eval_to"] == "2022-09-18"
    assert d["typology"][0]["typology_label"] == "Vòng tròn" and d["review_bands"][0]["pairs"] == 7.0


def test_sql_chi_nhan_gia_tri_an_toan():
    with pytest.raises(ValueError):
        R.sql_alerts("DROP", None, 10)
    with pytest.raises(ValueError):
        R.sql_alert("x' OR '1'='1")
    assert R.sql_accounts([("011", "8000A"), ("x'; DROP", "1")]).count("bank_id = ") == 1
    assert R.sql_accounts([("bad'", "1")]) is None
