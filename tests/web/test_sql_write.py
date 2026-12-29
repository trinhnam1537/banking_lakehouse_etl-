"""Chế độ GHI của trang Dữ liệu: chặn câu nguy hiểm, xác thực lại, phiên riêng người bấm; trang chi tiết bảng. Không chạm AWS."""

import time

import pytest

from apps.web import sqlguard as SG


@pytest.mark.parametrize("sql,kind,target", [
    ("CREATE TABLE sandbox.t AS SELECT 1 x", "create_table", "sandbox.t"),
    ("create table if not exists \"sandbox\".\"t2\" (a int)", "create_table", "sandbox.t2"),
    ("INSERT INTO track_a_gold.x SELECT * FROM sandbox.t", "insert", "track_a_gold.x"),
    ("MERGE INTO silver_cards.card_authorization t USING sandbox.s s ON t.id = s.id WHEN MATCHED THEN UPDATE SET a = s.a", "merge", "silver_cards.card_authorization"),
    ("DELETE FROM sandbox.t WHERE x = 1", "delete", "sandbox.t"),
    ("OPTIMIZE silver_cards.card_authorization REWRITE DATA USING BIN_PACK", "optimize", "silver_cards.card_authorization"),
    ("VACUUM silver_cards.card_authorization", "vacuum", "silver_cards.card_authorization"),
    ("ALTER TABLE sandbox.t ADD COLUMNS (b string)", "alter", "sandbox.t"),
    ("DROP TABLE IF EXISTS sandbox.t", "drop_table", "sandbox.t"),
    ("create or replace view sandbox.v as select 1", "create_view", "sandbox.v"),
    ("SELECT * FROM a.b", "read", None),
])
def test_phan_loai(sql, kind, target):
    c = SG.classify(sql)
    assert c["kind"] == kind and c["target"] == target and c["blocked"] is None


@pytest.mark.parametrize("sql", ["DROP DATABASE silver_cards CASCADE", "drop schema x", "DROP TABLE silver_cards.card_authorization",
                                 "drop table t", "GRANT SELECT ON a.b TO x", "UNLOAD (SELECT 1) TO 's3://x/' WITH (format='PARQUET')",
                                 "DELETE FROM sandbox.t WHERE 1=1; DROP TABLE sandbox.t"])
def test_cau_bi_chan(sql):
    assert SG.classify(sql)["blocked"]
    with pytest.raises(ValueError):
        SG.check(sql)


def test_chuoi_va_chu_thich_khong_bi_tinh():
    assert SG.classify("INSERT INTO sandbox.t VALUES ('drop database x; grant')")["blocked"] is None
    assert SG.classify("-- drop database x\nINSERT INTO sandbox.t SELECT 1")["kind"] == "insert"


def test_delete_khong_where_phai_go_lai_ten_bang():
    c = SG.classify("DELETE FROM sandbox.t")
    assert c["confirm"] == "sandbox.t"
    with pytest.raises(ValueError):
        SG.check("DELETE FROM sandbox.t", "")
    assert SG.check("DELETE FROM sandbox.t", "sandbox.t")["kind"] == "delete"
    assert SG.classify("UPDATE sandbox.t SET a = 1")["confirm"] == "sandbox.t"


def test_policy_ghi_chi_workgroup_de_va_bucket_lake():
    from apps.web import workspace as WS

    p = WS.sql_write_policy("fingraph-dev")
    ath = p["Statement"][0]
    assert ath["Resource"].endswith("workgroup/fingraph-dev-data-engineer") and "athena:StartQueryExecution" in ath["Action"]
    acts = {a for st in p["Statement"] for a in ([st["Action"]] if isinstance(st["Action"], str) else st["Action"])}
    assert "glue:DeleteDatabase" not in acts and "lakeformation:GrantPermissions" not in acts and "s3:DeleteObject" in acts


pytest.importorskip("fastapi")
pytest.importorskip("authlib")

from apps.web import platform as PF                 # noqa: E402
from tests.web.test_sql_async import FakeAthena, FakeSession  # noqa: E402
from tests.web.test_web_api import H, client, env   # noqa: E402,F401


def platform_claims(fresh=True):
    return {"sub": "p1", "email": "p@y.vn", "cognito:groups": ["data-platform"], "auth_time": time.time() - (0 if fresh else 5 * 3600)}


def test_api_ghi_can_xac_thuc_lai_va_dung_phien_nguoi_bam(env, monkeypatch):
    from apps.web import workspace as WS

    a, who = FakeAthena(stype="DDL"), []
    monkeypatch.setattr(WS.Aws, "sql_writer", lambda self, w: who.append(w) or FakeSession(a))
    staff = client(env)
    assert staff.post("/api/data/query", headers=H, json={"sql": "CREATE TABLE sandbox.t AS SELECT 1 x", "mode": "write"}).status_code == 403
    old = client(env, claims=platform_claims(fresh=False))
    r = old.post("/api/data/query", headers=H, json={"sql": "CREATE TABLE sandbox.t AS SELECT 1 x", "mode": "write"})
    assert r.status_code == 403 and r.json()["detail"] == "stepup"
    c = client(env, claims=platform_claims())
    assert c.post("/api/data/query", headers=H, json={"sql": "DROP DATABASE sandbox", "mode": "write"}).status_code == 400
    assert c.post("/api/data/query", headers=H, json={"sql": "DELETE FROM sandbox.t", "mode": "write"}).status_code == 400
    r = c.post("/api/data/query", headers=H, json={"sql": "DELETE FROM sandbox.t", "mode": "write", "confirm": "sandbox.t"})
    assert r.status_code == 200 and r.json()["kind"] == "delete" and a.sql == "DELETE FROM sandbox.t" and who
    qid = r.json()["qid"]
    assert c.get(f"/api/data/query/{qid}").json()["state"] == "SUCCEEDED"


def test_che_do_doc_van_chan_cau_ghi(env):
    c = client(env, claims=platform_claims())
    assert c.post("/api/data/query", headers=H, json={"sql": "DELETE FROM sandbox.t WHERE a = 1"}).status_code == 400


def test_grant_lake_formation_ra_cot_bi_che():
    class LF:
        def list_permissions(self, **kw):
            return {"PrincipalResourcePermissions": [
                {"Principal": {"DataLakePrincipalIdentifier": "arn:aws:iam::1:role/fingraph-dev-analyst"}, "Permissions": ["SELECT"],
                 "Resource": {"TableWithColumns": {"DatabaseName": "d", "Name": "t", "ColumnWildcard": {"ExcludedColumnNames": ["dob", "zip"]}}}},
                {"Principal": {"DataLakePrincipalIdentifier": "arn:aws:iam::1:role/fingraph-dev-slv-glue"}, "Permissions": ["ALL"],
                 "Resource": {"Table": {"DatabaseName": "d", "Name": "t"}}}]}

    g = PF.table_grants(LF(), "d", "t")
    an = next(x for x in g if "analyst" in x["principal"])
    assert an["hidden"] == ["dob", "zip"] and an["label"].startswith("Nhân viên") and an["permissions"] == ["SELECT"]


def test_chi_tiet_bang_tu_glue():
    class Glue:
        def get_table(self, **kw):
            return {"Table": {"Name": "t", "TableType": "EXTERNAL_TABLE", "Parameters": {"table_type": "ICEBERG", "secret": "x"},
                              "StorageDescriptor": {"Columns": [{"Name": "a", "Type": "int"}], "Location": "s3://b/t"},
                              "PartitionKeys": []}}

    class S:
        def client(self, *a, **k):
            return Glue()

    d = PF.table_detail(S(), "silver_cards", "t")
    assert d["iceberg"] and d["columns"] == [{"name": "a", "type": "int", "comment": ""}] and "secret" not in d["properties"]
    with pytest.raises(ValueError):
        PF.table_detail(S(), "x;drop", "t")
