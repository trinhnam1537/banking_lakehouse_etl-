"""Tài nguyên AWS cho trợ lý: danh mục đọc thật (giả lập boto3), link Console / lệnh CLI theo mẫu, chuỗi tài nguyên của job,
và bước app bỏ mọi link trong câu trả lời không có trong kết quả tool."""

import pytest

pytest.importorskip("fastapi")
pytest.importorskip("authlib")

from agent.tools import ToolError                # noqa: E402
from apps.web import assistant as AS             # noqa: E402
from apps.web import aws_links as AL             # noqa: E402
from apps.web import help as HP                  # noqa: E402
from apps.web import monitor as MN               # noqa: E402
from apps.web import ops_tools as OT             # noqa: E402

R, P, ACCT = "ap-southeast-1", "fingraph-dev", "123456789012"


class _Pager:
    def __init__(self, pages):
        self.pages = pages

    def paginate(self, **kw):
        return self.pages(kw) if callable(self.pages) else self.pages


class _Client:
    def __init__(self, pages=None, calls=None, boom=None):
        self._pages, self._calls, self._boom = pages or {}, calls or {}, boom

    def get_paginator(self, op):
        if self._boom:
            raise self._boom
        return _Pager(self._pages[op])

    def __getattr__(self, op):
        if op in self._calls:
            return lambda **kw: self._calls[op]
        raise AttributeError(op)


class _Session:
    def __init__(self, clients):
        self.clients = clients

    def client(self, svc, region_name=None):
        return self.clients[svc]


def _session(lambda_boom=None):
    return _Session({
        "sts": _Client(calls={"get_caller_identity": {"Account": ACCT}}),
        "stepfunctions": _Client({"list_state_machines": [{"stateMachines": [
            {"name": f"{P}-job-runner", "stateMachineArn": f"arn:aws:states:{R}:{ACCT}:stateMachine:{P}-job-runner", "type": "STANDARD"},
            {"name": "other-machine", "stateMachineArn": "arn:x", "type": "STANDARD"}]}]}),
        "lambda": _Client({"list_functions": [{"Functions": [{"FunctionName": f"{P}-trigger", "FunctionArn": "arn:lam", "Description": "trigger"}]}]},
                          boom=lambda_boom),
        "glue": _Client({"get_jobs": [{"Jobs": [{"Name": f"{P}-src-spark", "Command": {"Name": "glueetl"}}]}],
                         "get_triggers": [{"Triggers": [{"Name": f"{P}-silver-maint", "Type": "SCHEDULED", "Schedule": "cron(0 2 * * ? *)",
                                                          "Actions": [{"JobName": f"{P}-silver-iceberg-maintenance"}]}]}],
                         "get_crawlers": [{"Crawlers": []}], "list_workflows": [{"Workflows": []}]}),
        "dynamodb": _Client({"list_tables": [{"TableNames": [f"{P}-src-job-config", f"{P}-src-job-log", "khac"]}]}),
        "s3": _Client(calls={"list_buckets": {"Buckets": [{"Name": f"fingraph-lakehouse-dev-{ACCT}"}, {"Name": "cua-nguoi-khac"}]}}),
        "athena": _Client(calls={"list_work_groups": {"WorkGroups": [{"Name": f"{P}-data-engineer"}, {"Name": "primary"}]}}),
        "ec2": _Client({"describe_instances": [{"Reservations": [{"Instances": [
            {"InstanceId": "i-0abc", "InstanceType": "t3.medium", "State": {"Name": "running"}, "Tags": [{"Key": "Name", "Value": f"{P}-kafka"}]}]}]}]}),
        "logs": _Client({"describe_log_groups": lambda kw: [{"logGroups": [
            {"logGroupName": "/aws-glue/jobs/error", "arn": f"arn:aws:logs:{R}:{ACCT}:log-group:/aws-glue/jobs/error:*"}]}]
            if kw["logGroupNamePrefix"] == "/aws-glue/jobs" else [{"logGroups": []}]}),
        "scheduler": _Client({"list_schedules": [{"Schedules": [
            {"Name": "src-corebank_trans", "GroupName": f"{P}-jobs", "State": "ENABLED",
             "Arn": f"arn:aws:scheduler:{R}:{ACCT}:schedule/{P}-jobs/src-corebank_trans", "Target": {"Arn": f"arn:aws:lambda:{R}:{ACCT}:function:{P}-trigger"}},
            {"Name": f"{P}-recsys-weekly", "GroupName": "default", "State": "DISABLED", "Arn": "arn:sch:recsys"},
            {"Name": "cua-nguoi-khac", "GroupName": "default", "State": "ENABLED", "Arn": "arn:sch:x"}]}]},
            calls={"get_schedule": {"ScheduleExpression": "rate(15 minutes)", "ScheduleExpressionTimezone": "UTC"}}),
        "events": _Client({"list_rules": lambda kw: [{"Rules": [
            {"Name": f"{P}-job-succeeded", "Arn": f"arn:aws:events:{R}:{ACCT}:rule/{P}-job-succeeded", "State": "ENABLED",
             "EventPattern": "{}", "Description": "chain"}] if kw.get("NamePrefix") == P else []}]}),
    })


def test_danh_muc_chi_lay_tai_nguyen_cua_du_an_va_chiu_duoc_mot_loai_loi():
    inv = AL.collect(_session(lambda_boom=RuntimeError("AccessDenied")), P, R)
    names = {(i["kind"], i["name"]) for i in inv["items"]}
    assert ("state_machine", f"{P}-job-runner") in names and ("state_machine", "other-machine") not in names
    assert ("s3_bucket", f"fingraph-lakehouse-dev-{ACCT}") in names and ("s3_bucket", "cua-nguoi-khac") not in names
    assert ("athena_workgroup", "primary") not in names and ("dynamodb_table", "khac") not in names
    assert ("ec2_instance", "i-0abc") in names and ("log_group", "/aws-glue/jobs/error") in names
    assert "lambda" in inv["errors"] and inv["account"] == ACCT
    log = next(i for i in inv["items"] if i["kind"] == "log_group")
    assert not log["arn"].endswith(":*")


def test_link_console_dung_vung_va_mo_duoc_qua_app():
    for kind in AL.KINDS:
        url = AL.console(kind, "fingraph-dev-x", "arn:aws:states:ap-southeast-1:1:stateMachine:fingraph-dev-x", R)
        assert url and MN.console_destination_ok(url), kind
    assert AL.console("log_group", "/aws-glue/jobs/error", "", R).endswith("log-group/$252Faws-glue$252Fjobs$252Ferror")
    assert "#/statemachines/view/arn:aws:states:" in AL.console("state_machine", "m", "arn:aws:states:x", R)
    assert AL.cli("glue_job", "j", "", R)[0] == f"aws glue get-job --job-name j --region {R} --profile fg-de-mcp"


def test_lich_scheduler_va_rule_eventbridge():
    inv = AL.collect(_session(), P, R)
    sch = {i["name"]: i for i in inv["items"] if i["kind"] == "schedule"}
    assert set(sch) == {f"{P}-jobs/src-corebank_trans", f"default/{P}-recsys-weekly"}
    assert "rate(15 minutes) (UTC)" in sch[f"{P}-jobs/src-corebank_trans"]["detail"] and f"goi {P}-trigger" in sch[f"{P}-jobs/src-corebank_trans"]["detail"]
    r = AL.search(inv, "corebank", "schedule")["rows"][0]
    assert r["console"].endswith(f"#schedules/{P}-jobs/src-corebank_trans") and MN.console_destination_ok(r["console"])
    assert r["cli"][0] == f"aws scheduler get-schedule --group-name {P}-jobs --name src-corebank_trans --region {R} --profile fg-de-mcp"
    rule = AL.search(inv, "succeeded", "event_rule")["rows"][0]
    assert rule["console"].endswith(f"#/eventbus/default/rules/{P}-job-succeeded") and "theo su kien" in rule["detail"]
    assert AL.cli("event_rule", "r", "", R)[1].startswith("aws events list-targets-by-rule --rule r ")


def test_tim_theo_tu_khoa_va_loai():
    inv = AL.collect(_session(), P, R)
    out = AL.search(inv, "runner", None)
    assert out["count"] == 1 and out["rows"][0]["name"] == f"{P}-job-runner"
    assert out["rows"][0]["console"].startswith(f"https://{R}.console.aws.amazon.com/states/")
    assert all(r["kind"] == "dynamodb_table" for r in AL.search(inv, None, "dynamodb_table")["rows"])
    assert "note" in AL.search(inv, "khongcogi", None)
    trig = AL.search(inv, "maint", "glue_trigger")["rows"][0]
    assert "console_note" in trig and "cron(0 2" in trig["detail"]


def test_chuoi_tai_nguyen_cua_job_sourcing_va_transform():
    run = {"run_id": "r1", "status": "FAILED", "glue_job": f"{P}-src-spark", "glue_run_id": "jr_1",
           "execution_arn": f"arn:aws:states:{R}:{ACCT}:execution:{P}-job-runner:e1"}
    links = MN.links("src.corebank_trans", {"config_path": "sourcing_etl/sources/corebank/trans.yml"}, run, region=R)
    tables = {"src": (f"{P}-src-job-config", f"{P}-src-job-log"), "slv": (f"{P}-slv-job-config", f"{P}-slv-job-log")}
    out = AL.job_resources("src.corebank_trans", {"runs": [run]}, links, P, R, ACCT, tables, lambda n: f"{P}-gold-spark")
    kinds = [(r["kind"], r["name"]) for r in out["resources"]]
    assert ("lambda", f"{P}-trigger") in kinds and ("state_machine", f"{P}-job-runner") in kinds and ("glue_job", f"{P}-src-spark") in kinds
    assert out["links"]["sfn"].endswith(run["execution_arn"]) and "yaml" in out["links"]
    cmds = " ".join(c["cmd"] for c in out["commands"])
    assert '"job_id": "src.corebank_trans"' in cmds and '"dry_run": true' in cmds and "--log-stream-names jr_1" in cmds
    assert ("event_rule", f"{P}-job-succeeded") in kinds and out["schedule_note"].startswith("entry khong bat lich")
    on = AL.job_resources("src.corebank_trans", {"runs": [run], "schedule": "rate(15 minutes)", "schedule_on": True}, links, P, R, ACCT,
                          tables, lambda n: f"{P}-gold-spark")
    s = next(r for r in on["resources"] if r["kind"] == "schedule")
    assert s["name"] == f"{P}-jobs/src-corebank_trans" and "schedule_note" not in on
    paused = AL.job_resources("src.corebank_trans", {"runs": [], "schedule": "rate(15 minutes)", "schedule_on": True, "paused": True},
                              {}, P, R, ACCT, tables, lambda n: f"{P}-gold-spark")
    assert "tam dung" in paused["schedule_note"] and not any(r["kind"] == "schedule" for r in paused["resources"])
    x = AL.job_resources("xfm.gold.aml_detect", {"runs": []}, {}, P, R, ACCT, tables, lambda n: f"{P}-gold-spark")
    assert [r["name"] for r in x["resources"]][0] == f"{P}-gold-spark"
    assert "--TRANSFORM" in x["commands"][0]["cmd"] and "gold.aml_detect" in x["commands"][0]["cmd"]


def test_tool_giu_nguyen_link_va_can_tham_so():
    inv = AL.collect(_session(), P, R)
    ops = {"aws": lambda: inv, "job_aws": lambda j: {"job_id": j, "links": {"sfn": "https://x"}, "resources": []}}
    out = OT.run("aws_resources", {"query": "runner", "kind": None, "job_id": None}, ops, "u")
    assert out["rows"][0]["console"].startswith("https://") and out["cite_id"]
    j = OT.run("aws_resources", {"query": None, "kind": None, "job_id": "src.corebank_trans"}, ops, "u")
    assert j["links"] == {"sfn": "https://x"}
    with pytest.raises(OT.Refused):
        OT.run("aws_resources", {"query": None, "kind": None, "job_id": None}, ops, "u")
    with pytest.raises(OT.Refused):
        OT.run("aws_resources", {"query": None, "kind": None, "job_id": "rm -rf"}, ops, "u")
    assert "aws_resources" in OT.NAMES and "aws_resources" in HP.NAMES


def test_tro_ly_su_dung_che_do_nhan_vien_khong_tra_tai_nguyen():
    t = HP.HelpTools(None, "staff", catalog=lambda: [], explain=lambda e, s: {}, idx=HP.Index([]), aws=lambda a: {"rows": []}, persona="help")
    with pytest.raises(ToolError):
        t._dispatch("aws_resources", {"query": "x", "kind": None, "job_id": None})


def test_chi_giu_link_co_trong_ket_qua_tool():
    ok = "https://ap-southeast-1.console.aws.amazon.com/states/home?region=ap-southeast-1#/statemachines/view/arn:aws:states:x"
    seen = set()
    AS.urls_in({"rows": [{"console": ok}, {"path": "/jobs/src.corebank_trans"}]}, seen)
    pages = frozenset(p[0] for p in HP.PAGES)
    text = (f"Mở [job-runner]({ok}). Sai: [runner](https://ap-southeast-1.console.aws.amazon.com/states/home#/sai) và "
            f"https://evil.example/x. Trang [job](/jobs/src.corebank_trans), [giám sát](/giam-sat), [log](/aws-glue/jobs/error).\n"
            "```bash\naws logs tail /aws-glue/jobs/error https://khong-sua.example\n```")
    out, dropped = AS.verify_links(text, seen, pages)
    assert f"[job-runner]({ok})" in out and "[job](/jobs/src.corebank_trans)" in out and "[giám sát](/giam-sat)" in out
    assert "Sai: runner và" in out and "evil.example" not in out.split("```")[0] and " log." in out
    assert "https://khong-sua.example" in out and dropped == 3
