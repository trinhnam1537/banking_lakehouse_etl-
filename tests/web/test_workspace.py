"""Workspace (job, entry, streaming, truy cập AWS) và proxy Grafana / Console: logic thuần + boto giả, không chạm AWS."""

import io
import json
import time
from types import SimpleNamespace as NS

import pytest

from apps.web import proxy as PX
from apps.web import workspace as WS

pytest.importorskip("fastapi")
pytest.importorskip("authlib")


# ------------------------------------------------------------------ boto giả
class Table:
    def __init__(self, items=None, get=None):
        self.items, self.get, self.updates = items or [], get or {}, []

    def scan(self, **kw):
        return {"Items": self.items}

    def get_item(self, Key):
        return {"Item": self.get.get(tuple(Key.values()))} if tuple(Key.values()) in self.get else {}

    def update_item(self, **kw):
        self.updates.append(kw)


class Session:
    def __init__(self, tables=None, **clients):
        self.tables, self.clients = tables or {}, clients

    def resource(self, name, **kw):
        return NS(Table=lambda n: self.tables.setdefault(n, Table()))

    def client(self, name, **kw):
        return self.clients[name]


class Recorder:
    def __init__(self, **ret):
        self.calls, self.ret = [], ret

    def __getattr__(self, name):
        def call(**kw):
            self.calls.append((name, kw))
            r = self.ret.get(name, {})
            return r(**kw) if callable(r) else r
        return call


CFG = {"src": [{"job_name": "corebank_trans", "enabled": True, "source_type": "jdbc", "schedule_enabled": True,
                "schedule_expression": "cron(0 1 * * ? *)", "config": json.dumps({"target": {"dataset": "corebank/trans"}})},
               {"job_name": "cnb_rate", "enabled": False, "source_type": "api", "config": "{}"}],
       "slv": [{"job_name": "corebank_trans", "enabled": True, "writer": "simple", "source_dataset": "corebank/trans",
                "target_table": "silver_corebank.trans", "paused": True, "paused_by": "a@x.vn", "config": "{}"},
               {"job_name": "mo_coi", "enabled": True, "source_dataset": "khong/co", "config": "{}"}]}


# ------------------------------------------------------------------ đọc
def test_catalog_gop_src_slv_va_transform():
    runs = {"src.corebank_trans": [{"run_id": "r1", "status": "SUCCESS", "started_at": "2026-12-20T01:00:00+00:00"},
                                   {"run_id": "r2", "status": "FAILED", "started_at": "2026-12-21T01:00:00+00:00"}]}
    xfm = {"gold.aml_detect": [{"run_id": "jr_" + "a" * 64, "status": "RUNNING", "started_at": "2026-12-24T00:00:00+00:00"}]}
    rows = {r["id"]: r for r in WS.catalog_rows(CFG, runs, xfm, transforms=("gold.aml_detect", "gold.card_baseline"))}
    a = rows["src.corebank_trans"]
    assert a["last"]["run_id"] == "r2" and a["recent"] == ["SUCCESS", "FAILED"] and a["schedule_on"] and not a["paused"]
    assert rows["slv.corebank_trans"]["paused"] and rows["slv.corebank_trans"]["paused_by"] == "a@x.vn"
    assert not rows["src.cnb_rate"]["enabled"]
    assert rows["xfm.gold.aml_detect"]["running"] and rows["xfm.gold.card_baseline"]["last"] is None
    assert "fingraph-dev-gold-spark" in rows["xfm.gold.aml_detect"]["description"]


def test_entry_noi_nguon_silver_qua_dataset():
    v = WS.entries_view(CFG)
    e = {r["id"]: r for r in v["entries"]}
    assert e["slv.corebank_trans"]["upstream"] == ["src.corebank_trans"]
    assert e["src.corebank_trans"]["downstream"] == ["slv.corebank_trans"]
    assert e["src.corebank_trans"]["target"] == "landing/corebank/trans"
    assert v["summary"] == {"src": 2, "slv": 2, "disabled": 1, "orphans": 1}


def test_run_row_ghep_orch():
    r = WS.run_row({"run_key": "RUN#2026-12-24T01:00:00#abc", "status": "FAILED", "err": "Loi X\nTraceback...", "duration_seconds": "12"},
                   {"execution_arn": "arn:x", "glue_job": "fingraph-dev-src-jdbc", "glue_run_id": "jr_1", "trigger": {"type": "app", "user": "a@x.vn"}})
    assert (r["run_id"], r["error"], r["seconds"], r["glue_run_id"], r["by"], r["trigger"]) == ("abc", "Loi X", 12.0, "jr_1", "a@x.vn", "app")


def test_ten_job_transform():
    assert WS.transform_job("gold.aml_detect") == "fingraph-dev-gold-spark"
    assert WS.transform_job("onto.iceberg_maintenance") == "fingraph-dev-onto-iceberg-maintenance"


@pytest.mark.parametrize("jid", ["src.", "src.A", "xfm.gold.khong_co", "abc.x", "src.x;rm", "slv.x/../y"])
def test_job_id_la_bi_tu_choi(jid):
    with pytest.raises(LookupError):
        WS.check_job(jid)


def test_log_glue_tail():
    logs = Recorder(get_log_events={"events": [{"timestamp": 1766534400000, "message": "dong 1\n"}]})
    out = WS.run_logs(Session(logs=logs), "jr_" + "b" * 64, "error")
    assert out["lines"][0]["text"] == "dong 1" and logs.calls[0][1]["logGroupName"] == "/aws-glue/jobs/error"
    with pytest.raises(LookupError):
        WS.run_logs(Session(logs=logs), "../x", "output")


# ------------------------------------------------------------------ thao tác
def test_chay_transform_qua_glue_va_src_qua_trigger():
    glue = Recorder(start_job_run={"JobRunId": "jr_1"})
    assert WS.run_job(Session(glue=glue), "xfm.gold.aml_detect", "a@x.vn")["run_id"] == "jr_1"
    assert glue.calls[0][1] == {"JobName": "fingraph-dev-gold-spark", "Arguments": {"--TRANSFORM": "gold.aml_detect"}}

    payload = {"ok": True, "job_id": "src.a", "status": "STARTED", "run_id": "r9"}
    lam = Recorder(invoke=lambda **kw: {"Payload": io.BytesIO(json.dumps(payload).encode())})
    assert WS.run_job(Session(**{"lambda": lam}), "src.a", "a@x.vn")["run_id"] == "r9"
    ev = json.loads(lam.calls[0][1]["Payload"])
    assert lam.calls[0][1]["FunctionName"] == "fingraph-dev-trigger" and ev["trigger"] == {"type": "app", "user": "a@x.vn"}


def test_trigger_bo_qua_thi_bao_ro():
    lam = Recorder(invoke=lambda **kw: {"Payload": io.BytesIO(b'{"ok": true, "status": "SKIPPED", "reason": "enabled=false"}')})
    with pytest.raises(WS.Refused, match="enabled=false"):
        WS.run_job(Session(**{"lambda": lam}), "src.a", "a@x.vn")


def test_dung_lan_chay_src_bang_execution_cua_orch():
    log = Table(get={("a", "ORCH#r1"): {"execution_arn": "arn:aws:states:x:execution:fingraph-dev-job-runner:src-a-r1"}})
    read = Session(tables={"fingraph-dev-src-job-log": log})
    sfn = Recorder()
    WS.stop_run(Session(stepfunctions=sfn), read, "src.a", "r1")
    assert sfn.calls[0][1]["executionArn"].endswith("src-a-r1")
    with pytest.raises(WS.Refused):
        WS.stop_run(Session(stepfunctions=sfn), read, "src.a", "khong_co")


def test_tam_dung_chi_ghi_cot_paused():
    s = Session()
    WS.set_paused(s, "slv.corebank_trans", True, "a@x.vn", "bao tri nguon")
    WS.set_paused(s, "slv.corebank_trans", False, "a@x.vn")
    t = s.tables["fingraph-dev-slv-job-config"]
    on, off = t.updates
    assert on["ExpressionAttributeValues"][":b"] == "a@x.vn" and on["ConditionExpression"] == "attribute_exists(job_name)"
    assert set(on["UpdateExpression"].replace("SET", "").replace(" ", "").split(",")) == {
        "paused=:t", "paused_by=:b", "paused_at=:a", "paused_reason=:r"}
    assert off["UpdateExpression"] == "REMOVE paused, paused_by, paused_at, paused_reason"
    with pytest.raises(WS.Refused):
        WS.set_paused(s, "xfm.gold.aml_detect", True, "a@x.vn")


def test_lenh_streaming_chi_trong_danh_sach():
    ssm = Recorder(send_command={"Command": {"CommandId": "c" * 8 + "-" + "c" * 27}})
    WS.stream_command(Session(ssm=ssm), "i-1", "stop", "a@x.vn")
    assert ssm.calls[0][1]["Parameters"] == {"commands": ["/opt/fingraph/bin/streaming.sh stop"]}
    with pytest.raises(LookupError):
        WS.stream_command(Session(ssm=ssm), "i-1", "rm -rf /", "a@x.vn")


def test_may_kafka_tim_theo_tag_uu_tien_dang_chay():
    ec2 = Recorder(describe_instances={"Reservations": [{"Instances": [
        {"InstanceId": "i-old", "State": {"Name": "stopped"}, "LaunchTime": "2026-12-01"},
        {"InstanceId": "i-new", "State": {"Name": "running"}, "PrivateIpAddress": "10.0.1.5", "InstanceLifecycle": "spot", "LaunchTime": "2026-12-10"}]}]})
    k = WS.kafka_instance(Session(ec2=ec2))
    assert (k["id"], k["ip"], k["spot"]) == ("i-new", "10.0.1.5", True)
    assert ec2.calls[0][1]["Filters"][0] == {"Name": "tag:Name", "Values": ["fingraph-dev-kafka"]}


# ------------------------------------------------------------------ phiên AWS
def test_policy_thao_tac_hep():
    p = WS.operator_policy()
    assert len(json.dumps(p, separators=(",", ":"))) < 2048          # giới hạn session policy của STS
    acts = {a for s in p["Statement"] for a in ([s["Action"]] if isinstance(s["Action"], str) else s["Action"])}
    assert not any(a.startswith(("s3:", "iam:", "athena:")) for a in acts)
    ddb = next(s for s in p["Statement"] if s["Action"] == "dynamodb:UpdateItem")
    assert set(ddb["Condition"]["ForAllValues:StringEquals"]["dynamodb:Attributes"]) == {"job_name", *WS.PAUSE_ATTRS}
    c = WS.console_policy()
    s3 = [s for s in c["Statement"] if any(a.startswith("s3:") for a in ([s["Action"]] if isinstance(s["Action"], str) else s["Action"]))]
    # Console chỉ đọc code job + log Spark (tab Script, Spark UI của Glue), không đọc dữ liệu lake
    get = next(s for s in s3 if s["Action"] == "s3:GetObject")
    assert all(r.split(":::", 1)[1].split("/", 1)[1].startswith("_ops/") for r in get["Resource"])
    assert not any(k in r for r in get["Resource"] for k in ("/src", "/slv", "/gold", "/*/"))
    assert any("_ops/etl/" in r for r in get["Resource"])      # script bootstrap của job Spark nằm ở đây
    assert {s["Action"] for s in s3} == {"s3:GetObject", "s3:ListBucket"}
    assert "glue:RequestLogParsing" in c["Statement"][0]["Action"]
    assert len(__import__("json").dumps(c, separators=(",", ":"))) < 2048


def test_ten_phien_hop_le():
    assert WS.session_name("Nguyễn Văn A <a@x.vn>") == "Nguy-n-V-n-A--a@x.vn-"
    assert len(WS.session_name("x" * 200)) == 64 and WS.session_name("a") == "u-a"


def test_link_console_federation():
    seen = []

    class R(io.BytesIO):
        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

    def opener(url, timeout):
        seen.append(url)
        return R(b'{"SigninToken": "TOK"}')
    url = WS.console_url({"AccessKeyId": "AK", "SecretAccessKey": "SK", "SessionToken": "ST"}, "https://app.example", opener=opener)
    assert "Action=getSigninToken" in seen[0] and "SigninToken=TOK" in url and "Issuer=https%3A%2F%2Fapp.example" in url


# ------------------------------------------------------------------ proxy
def test_proxy_khong_cho_gia_danh_va_khong_lo_cookie_app():
    h = PX.request_headers({"X-WEBAUTH-USER": "admin", "Cookie": "__Host-fingraph=abc; grafana_session=g1", "Accept": "*/*",
                            "Host": "app.example", "Authorization": "Basic x"}, "a@x.vn", "grafana", "app.example")
    assert h["X-WEBAUTH-USER"] == "a@x.vn" and h["Cookie"] == "grafana_session=g1" and "Authorization" not in h
    assert h["Host"] == "app.example" and h["X-Forwarded-Prefix"] == "/grafana"
    c = PX.request_headers({"Cookie": "__Host-fingraph=abc"}, "a@x.vn", "kafka-console", "app.example")
    assert "Cookie" not in c and "X-WEBAUTH-USER" not in c


def test_upstream_tim_lai_ip_sau_ttl(monkeypatch):
    monkeypatch.delenv("FINGRAPH_GRAFANA_UPSTREAM", raising=False)
    ips = iter(["10.0.0.1", "10.0.0.2"])
    u = PX.Upstream(lambda: next(ips), ttl=0)
    assert u.base("grafana") == "http://10.0.0.1:3000"
    time.sleep(0.01)
    assert u.base("kafka-console") == "http://10.0.0.2:8080"
    monkeypatch.setenv("FINGRAPH_GRAFANA_UPSTREAM", "http://localhost:3000/")
    assert u.base("grafana") == "http://localhost:3000"


def test_console_policy_lake_formation_view_only():
    acts = [a for st in WS.console_policy()["Statement"] for a in ([st["Action"]] if isinstance(st["Action"], str) else st["Action"])]
    lf = {a for a in acts if a.startswith("lakeformation:")}
    assert "lakeformation:ListLFTags" in lf and "lakeformation:ListPermissions" in lf
    assert not lf & {"lakeformation:GetDataAccess", "lakeformation:GrantPermissions", "lakeformation:RevokePermissions"}
    assert lf == set(WS.LF_VIEW)
