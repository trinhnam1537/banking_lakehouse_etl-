"""SQL editor ClickHouse: chặn câu không đọc / table function ra ngoài, tự LIMIT, đọc data frame của Grafana, API chỉ data-platform."""

import time

import pytest

from apps.web import clickhouse as CH


@pytest.mark.parametrize("sql", [
    "INSERT INTO rt.card_events VALUES (1)", "ALTER TABLE rt.card_events DELETE WHERE 1", "DROP TABLE rt.x", "TRUNCATE rt.x",
    "SELECT 1; SELECT 2", "SELECT * FROM url('http://169.254.169.254/latest/meta-data', CSV)", "SELECT * FROM s3('s3://b/k')",
    "select * from remote('10.0.0.5', system.one)", "SELECT * FROM file('/etc/passwd')", "SELECT 1 INTO OUTFILE '/tmp/x'",
    "SELECT 1 FORMAT JSONEachRow", "OPTIMIZE TABLE rt.card_events FINAL", "SYSTEM STOP MERGES", "", "   -- chỉ chú thích",
])
def test_chan(sql):
    with pytest.raises(CH.Rejected):
        CH.check_sql(sql)


def test_cho_doc_va_tu_them_limit():
    c = CH.check_sql("SELECT * FROM rt.card_events WHERE merchant = 'x; DROP TABLE y'")    # chữ trong chuỗi không tính
    assert c["limited"] and c["sql"].endswith(f"\nLIMIT {CH.MAX_ROWS + 1}")
    assert not CH.check_sql("SELECT * FROM rt.card_events LIMIT 5")["limited"]
    assert not CH.check_sql("select 1 limit 10 offset 5 settings max_threads = 1")["limited"]
    assert not CH.check_sql("SHOW TABLES FROM rt")["limited"]
    assert CH.check_sql("WITH a AS (SELECT 1) SELECT * FROM a;")["sql"].startswith("WITH a AS (SELECT 1) SELECT * FROM a\nLIMIT")
    assert CH.check_sql("SELECT url, count() FROM rt.t GROUP BY url")["kind"] == "select"           # cột tên url, không phải hàm
    assert CH.check_sql("SELECT * FROM system.tables WHERE engine LIKE '%MergeTree%'")["kind"] == "select"


FRAME = {"schema": {"fields": [{"name": "minute", "type": "time", "typeInfo": {"frame": "time.Time"}},
                               {"name": "rows", "type": "number", "typeInfo": {"frame": "uint64"}},
                               {"name": "card", "type": "string", "typeInfo": {"frame": "string", "nullable": True}}]},
         "data": {"values": [[1798282200000, 1798282260000], [120, 98], ["529999******4485", None]]}}


def test_doc_data_frame():
    t = CH.frames_to_table([FRAME])
    assert t["columns"] == [{"name": "minute", "type": "DateTime"}, {"name": "rows", "type": "uint64"}, {"name": "card", "type": "string"}]
    assert t["rows"][0] == ["2026-12-26T10:50:00.000Z", 120, "529999******4485"] and t["rows"][1][2] is None
    assert CH.frames_to_table([]) == {"columns": [], "rows": []}


class _R:
    def __init__(self, data, code=200):
        self.data, self.status_code, self.text = data, code, ""

    def json(self):
        return self.data


def test_query_qua_grafana_dung_nguoi_va_cat_dong():
    sent = []

    def post(url, json, headers, timeout):
        sent.append((url, json, headers))
        n = CH.MAX_ROWS + 1
        return _R({"results": {"A": {"frames": [{"schema": {"fields": [{"name": "x", "type": "number"}]}, "data": {"values": [list(range(n))]}}]}}})

    r = CH.query("http://10.0.0.9:3000", "de@x.vn", "SELECT number AS x FROM system.numbers", post=post)
    url, body, h = sent[0]
    assert url == "http://10.0.0.9:3000/grafana/api/ds/query" and h["X-WEBAUTH-USER"] == "de@x.vn"
    assert body["queries"][0]["datasource"]["uid"] == "clickhouse-rt" and body["queries"][0]["rawSql"].endswith("LIMIT 10001")
    assert r["state"] == "SUCCEEDED" and r["truncated"] and len(r["rows"]) == CH.MAX_ROWS


def test_loi_clickhouse_tra_ve_nguyen_van():
    post = lambda url, json, headers, timeout: _R({"results": {"A": {"error": "Code: 60. DB::Exception: Table rt.nope does not exist", "status": 400}}}, 400)  # noqa: E731
    r = CH.query("http://g", "u", "SELECT * FROM rt.nope", post=post)
    assert r["state"] == "FAILED" and "Code: 60" in r["error"]
    with pytest.raises(RuntimeError):
        CH.query("http://g", "u", "SELECT 1", post=lambda *a, **k: _R({"message": "Unauthorized"}, 401))


def test_schema():
    def post(url, json, headers, timeout):
        return _R({"results": {
            "T": {"frames": [{"schema": {"fields": [{"name": n} for n in ("name", "engine", "total_rows", "total_bytes", "sorting_key", "partition_key", "comment")]},
                              "data": {"values": [["card_events"], ["ReplacingMergeTree"], [90347], [10571953], ["trans_num"], [""], [""]]}}]},
            "C": {"frames": [{"schema": {"fields": [{"name": n} for n in ("table", "name", "type", "is_in_sorting_key", "is_in_partition_key", "comment")]},
                              "data": {"values": [["card_events", "card_events"], ["trans_num", "amt"], ["String", "Float64"], [1, 0], [0, 0], ["", ""]]}}]}}})

    s = CH.schema("http://g", "u", post=post)
    t = s["databases"][0]["tables"][0]
    assert t["name"] == "card_events" and t["rows"] == 90347 and [c["key"] for c in t["columns"]] == [True, False]


fastapi = pytest.importorskip("fastapi")
pytest.importorskip("authlib")
from apps.web import workspace as WS                 # noqa: E402
from tests.web.test_web_api import H, client, env    # noqa: E402,F401

PLATFORM = {"sub": "p1", "email": "de@x.vn", "cognito:groups": ["data-platform"]}


def test_api_chi_data_platform_va_bao_khi_may_tat(env, capsys):
    env.mp.setattr(WS.Aws, "read", lambda self: "READ")
    env.mp.setattr(WS, "kafka_instance", lambda s: {"id": "i-1", "state": "running", "ip": "10.0.0.9", "type": "t3.medium", "spot": True, "since": ""})
    calls = []
    env.mp.setattr(CH, "query", lambda base, user, sql: calls.append((base, user, sql)) or {"state": "SUCCEEDED", "rows": [[1]], "columns": []})
    assert client(env).post("/api/ch/query", headers=H, json={"sql": "SELECT 1"}).status_code == 403
    c = client(env, claims={**PLATFORM, "auth_time": time.time() - 3600})       # chỉ đọc: không cần đăng nhập lại
    assert c.post("/api/ch/query", headers=H, json={"sql": "SELECT 1"}).json()["state"] == "SUCCEEDED"
    assert calls == [("http://10.0.0.9:3000", "de@x.vn", "SELECT 1")] and '"action": "ch_sql"' in capsys.readouterr().out
    env.mp.setattr(CH, "query", lambda base, user, sql: (_ for _ in ()).throw(CH.Rejected("chỉ đọc")))
    r = c.post("/api/ch/query", headers=H, json={"sql": "DROP TABLE rt.x"})
    assert r.status_code == 400 and r.json()["detail"] == "chỉ đọc"


def test_api_may_tat(env):
    env.mp.setattr(WS.Aws, "read", lambda self: "READ")
    env.mp.setattr(WS, "kafka_instance", lambda s: None)
    c = client(env, claims={**PLATFORM, "auth_time": time.time()})
    assert c.post("/api/ch/query", headers=H, json={"sql": "SELECT 1"}).status_code == 409
