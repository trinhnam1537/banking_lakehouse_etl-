"""SQL bất đồng bộ (không giữ kết nối quá 60 giây của CloudFront), kiểu giá trị, chi phí quét, câu EXPLAIN/DESCRIBE/SHOW,
và kết quả kiểm chất lượng silver trong dòng lần chạy. Không chạm AWS."""

import time

import pytest

pytest.importorskip("fastapi")
pytest.importorskip("authlib")

from apps.portal import data as D           # noqa: E402
from apps.web import platform as PF          # noqa: E402
from apps.web import workspace as WS         # noqa: E402
from tests.web.test_web_api import H, client, env  # noqa: E402,F401


# ------------------------------------------------------------------ câu được chạy
@pytest.mark.parametrize("sql", ["EXPLAIN SELECT 1", "explain analyze select * from a.b", "DESCRIBE silver_cards.card_authorization",
                                 "SHOW CREATE TABLE silver_cards.card_authorization", "show tables in silver_cards",
                                 "SHOW PARTITIONS a.b", "show columns from a.b"])
def test_cau_meta_duoc_chay_khong_them_limit(sql):
    assert D.statement(sql) == sql


@pytest.mark.parametrize("sql", ["EXPLAIN DELETE FROM a.b", "SHOW GRANTS", "describe a.b; drop table a.b", "show create table a.b; select 1"])
def test_cau_meta_nguy_hiem_bi_chan(sql):
    with pytest.raises(ValueError):
        D.statement(sql)


def test_select_van_them_limit():
    assert D.statement("select 1 x").endswith("LIMIT 1000")


def test_kieu_gia_tri_theo_cot():
    assert D.typed("12", "bigint") == 12 and D.typed("1.5", "double") == 1.5 and D.typed("3.10", "decimal(10,2)") == 3.1
    assert D.typed("true", "boolean") is True and D.typed(None, "integer") is None and D.typed("abc", "integer") == "abc"
    assert D.typed("2026-01-01", "date") == "2026-01-01"


class FakeAthena:
    def __init__(self, state="SUCCEEDED", scanned=3 * 1024 ** 3, stype="DML", pages=None):
        self.state, self.scanned, self.stype, self.stopped = state, scanned, stype, []
        self.pages = pages or [{"ResultSet": {"ResultSetMetadata": {"ColumnInfo": [{"Name": "n", "Type": "bigint"}, {"Name": "s", "Type": "varchar"}]},
                                              "Rows": [{"Data": [{"VarCharValue": "n"}, {"VarCharValue": "s"}]},
                                                       {"Data": [{"VarCharValue": "10"}, {"VarCharValue": "a"}]},
                                                       {"Data": [{"VarCharValue": "9"}, {}]}]}}]

    def start_query_execution(self, **kw):
        self.sql = kw["QueryString"]
        return {"QueryExecutionId": "11111111-2222-3333-4444-555555555555"}

    def get_query_execution(self, **kw):
        return {"QueryExecution": {"Status": {"State": self.state}, "StatementType": self.stype,
                                   "Statistics": {"DataScannedInBytes": self.scanned, "EngineExecutionTimeInMillis": 900, "TotalExecutionTimeInMillis": 1000}}}

    def get_query_results(self, **kw):
        i = int(kw.get("NextToken") or 0)
        page = dict(self.pages[i])
        if i + 1 < len(self.pages):
            page["NextToken"] = str(i + 1)
        return page

    def stop_query_execution(self, **kw):
        self.stopped.append(kw["QueryExecutionId"])


class FakeSession:
    def __init__(self, athena):
        self.a = athena

    def client(self, name, **kw):
        assert name == "athena"
        return self.a


def test_trang_ket_qua_bo_dong_tieu_de_va_doi_kieu():
    p = D.sql_page(FakeSession(FakeAthena()), "q")
    assert p["columns"][0] == {"name": "n", "type": "bigint"} and p["rows"] == [[10, "a"], [9, None]] and p["next"] is None


def test_ddl_khong_co_dong_tieu_de():
    a = FakeAthena(pages=[{"ResultSet": {"ResultSetMetadata": {"ColumnInfo": [{"Name": "createtab_stmt", "Type": "string"}]},
                                         "Rows": [{"Data": [{"VarCharValue": "CREATE TABLE x"}]}]}}])
    assert D.sql_page(FakeSession(a), "q", header=False)["rows"] == [["CREATE TABLE x"]]


def test_chi_phi_quet_toi_thieu_10mb():
    assert D.sql_status(FakeSession(FakeAthena(scanned=0)), "q")["usd"] == round(10 * 1024 * 1024 / 1e12 * 5, 6)
    st = D.sql_status(FakeSession(FakeAthena()), "q")
    assert st["scanned_bytes"] == 3 * 1024 ** 3 and st["usd"] == round(3 * 1024 ** 3 / 1e12 * 5, 6)
    assert D.sql_status(FakeSession(FakeAthena(state="RUNNING")), "q")["usd"] is None


def test_csv_doc_het_cac_trang():
    page = lambda a, b: {"ResultSet": {"ResultSetMetadata": {"ColumnInfo": [{"Name": "n", "Type": "integer"}]},
                                       "Rows": ([{"Data": [{"VarCharValue": "n"}]}] if a == 0 else []) + [{"Data": [{"VarCharValue": str(i)}]} for i in range(a, b)]}}
    out = "".join(PF.csv_stream(FakeSession(FakeAthena(pages=[page(0, 3), page(3, 5)])), "q"))
    assert out.splitlines() == ["﻿n", "0", "1", "2", "3", "4"]
    assert len("".join(PF.csv_stream(FakeSession(FakeAthena(pages=[page(0, 3), page(3, 5)])), "q", limit=2)).splitlines()) == 3


def test_ma_truy_van_chi_nguoi_chay_xem_duoc():
    q = PF.Queries()
    q.add("a", "u1", None, "select 1")
    assert q.get("a", "u1") and q.get("a", "u2") is None and q.get("b", "u1") is None


# ------------------------------------------------------------------ API: POST trả mã ngay, GET hỏi trạng thái
def test_api_chay_bat_dong_bo(env, monkeypatch):
    a = FakeAthena()
    monkeypatch.setattr(PF.Sessions, "get", lambda self, p: FakeSession(a))
    c = client(env)
    r = c.post("/api/data/query", headers=H, json={"sql": "select n, s from t"})
    assert r.status_code == 200 and a.sql.endswith("LIMIT 100000")  # trần CSV: Tải CSV ra đủ kết quả
    qid = r.json()["qid"]
    st = c.get(f"/api/data/query/{qid}").json()
    assert st["state"] == "SUCCEEDED" and st["rows"] == [[10, "a"], [9, None]] and st["scanned_bytes"] == 3 * 1024 ** 3
    assert c.post(f"/api/data/query/{qid}/cancel", headers=H).status_code == 200 and a.stopped == [qid]
    assert c.get(f"/api/data/query/{qid}/csv").text.startswith("﻿n,s")
    other = client(env, claims={"sub": "khac", "email": "k@y.vn", "cognito:groups": ["staff"], "auth_time": time.time()})
    assert other.get(f"/api/data/query/{qid}").status_code == 404


# ------------------------------------------------------------------ chất lượng silver trong dòng lần chạy
def test_dong_lan_chay_silver_co_ket_qua_kiem_chat_luong():
    from decimal import Decimal

    r = WS.run_row({"run_key": "RUN#2026-12-26#r1", "status": "SUCCESS", "metrics": {
        "rows_in": Decimal(120), "rows_out": Decimal(110), "duplicate_keys": Decimal(10), "cast_errors": {"amt": Decimal(3), "x": Decimal(0)},
        "null_violations": {"card_token": Decimal(2)}, "warnings": ["ty le loi ep kieu amt 2.5%"], "inserted": Decimal(110)}})
    q = r["quality"]
    assert q["rows_in"] == 120 and q["cast_errors"] == {"amt": 3} and q["issues"] == 15 and q["written"] == {"inserted": 110}
    assert WS.run_row({"run_key": "RUN#x#r2", "metrics": {"files": 1}})["quality"] is None
