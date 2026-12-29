"""Tài nguyên AWS của dự án cho trợ lý AI (nhóm data-platform): tên, ARN, link AWS Console đúng trang, lệnh AWS CLI.

Danh mục đọc THẬT từ AWS (liệt kê theo tiền tố fingraph-<env>-, phiên chỉ đọc), không đoán tên. Link và lệnh dựng bằng mẫu
cố định trong file này; trợ lý chỉ được đưa link có trong kết quả tool, app kiểm lại mọi link trong câu trả lời
(apps/web/assistant.py: verify_links). Lệnh CLI dùng profile data engineer trên máy cá nhân (scripts/iam/assume-all.ps1)."""

from __future__ import annotations

import hashlib
import json
import re
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Callable, Dict, List, Optional, Tuple
from urllib.parse import quote

PROFILE = "fg-de-mcp"
MAX_ROWS = 15
KIND_VI = {
    "state_machine": "Step Functions state machine", "lambda": "Lambda function", "glue_job": "Glue job",
    "glue_trigger": "Glue trigger", "glue_crawler": "Glue crawler", "glue_workflow": "Glue workflow",
    "dynamodb_table": "DynamoDB table", "s3_bucket": "S3 bucket", "athena_workgroup": "Athena workgroup",
    "ec2_instance": "EC2 instance", "log_group": "CloudWatch log group",
    "schedule": "EventBridge Scheduler schedule", "event_rule": "EventBridge rule",
}
KINDS = tuple(KIND_VI)
# Mẫu link đã dùng trên các trang của app (bấm thử được); các loại còn lại dựng theo đường dẫn Console hiện hành.
TESTED = frozenset({"glue_job", "dynamodb_table", "log_group"})

# enum + null viết bằng anyOf: Bedrock / Haiku 4.5 từ chối {"type": ["string","null"], "enum": [...]} (400 "Enum value ... does not
# match declared type", sự cố 12-29); tests/web/test_assistant_ops.py kiểm mọi schema tool.
SPEC = {"name": "aws_resources", "strict": True,
        "description": "Tai nguyen AWS THAT cua du an (doc truc tiep tu AWS): ten, ARN, link AWS Console dung trang, lenh AWS CLI "
                       "(doc / kiem tra; voi job: ca lenh chay). Dung khi nguoi hoi xin link / ARN / lenh CLI cua Step Functions, "
                       "Lambda, Glue job / trigger / crawler, bang DynamoDB, bucket S3, workgroup Athena, may EC2, log group, lich chay "
                       "(EventBridge Scheduler: kind schedule, ten '<group>/<lich>', lich sourcing = <prefix>-jobs/src-<job>) va rule "
                       "EventBridge (kind event_rule, vd job-succeeded: job xong kich job sau). "
                       "job_id (src.x, slv.x, xfm.gold.x) tra them chuoi tai nguyen cua job do (trigger -> Step Functions -> Glue, "
                       "log, bang cau hinh, YAML) va link lan chay gan nhat. query: tu khoa ten (vd 'job-runner', 'trigger', "
                       "'corebank') hoac null; kind: loai hoac null.",
        "input_schema": {"type": "object", "additionalProperties": False, "required": ["query", "kind", "job_id"], "properties": {
            "query": {"type": ["string", "null"]}, "kind": {"anyOf": [{"type": "string", "enum": list(KINDS)}, {"type": "null"}]},
            "job_id": {"type": ["string", "null"]}}}}

RULES = """
19. Link / ARN / lenh AWS CLI: CHI lay tu ket qua tool aws_resources (hoac links trong job_detail), chep NGUYEN VAN, khong tu
   dung hay sua URL, khong doan ten tai nguyen. Dua link dang markdown [ten](url); lenh CLI trong khoi ```bash. Khong co trong
   ket qua thi noi khong tim thay va goi y tu khoa khac. Link AWS Console mo qua app (can xac thuc lai MFA). Lenh CLI chay
   bang profile data engineer (scripts/iam/assume-all.ps1); lenh chay / dung job nen lam tren app de co nhat ky va MFA.
"""

def rid(kind: str, name: str) -> str:
    return hashlib.md5(f"aws|{kind}|{name}".encode()).hexdigest()


def _log_path(name: str) -> str:
    """/aws-glue/jobs/error -> $252Faws-glue$252Fjobs$252Ferror (CloudWatch Console mã hoá hai lần, giống monitor.links)."""
    return quote(name, safe="").replace("%", "$25")


def _sched(name: str) -> Tuple[str, str]:
    """Tên schedule trong danh mục là '<group>/<tên>' (tên chỉ duy nhất trong group)."""
    g, _, n = name.partition("/")
    return (g, n) if n else ("default", g)


def console(kind: str, name: str, arn: str, region: str) -> Optional[str]:
    c = f"https://{region}.console.aws.amazon.com"
    n = quote(name, safe="")
    sg, sn = _sched(name)
    return {
        "state_machine": f"{c}/states/home?region={region}#/statemachines/view/{arn}",
        "lambda": f"{c}/lambda/home?region={region}#/functions/{n}",
        "glue_job": f"{c}/gluestudio/home?region={region}#/editor/job/{n}/runs",
        "glue_trigger": f"{c}/glue/home?region={region}#/v2/etl-configuration/triggers/view/{n}",
        "glue_crawler": f"{c}/glue/home?region={region}#/v2/data-catalog/crawlers/view/{n}",
        "glue_workflow": f"{c}/glue/home?region={region}#/v2/etl-configuration/workflows/view/{n}",
        "dynamodb_table": f"{c}/dynamodbv2/home?region={region}#item-explorer?table={n}",
        "s3_bucket": f"{c}/s3/buckets/{n}?region={region}",
        "athena_workgroup": f"{c}/athena/home?region={region}#/workgroups/details/{n}",
        "ec2_instance": f"{c}/ec2/home?region={region}#InstanceDetails:instanceId={n}",
        "log_group": f"{c}/cloudwatch/home?region={region}#logsV2:log-groups/log-group/{_log_path(name)}",
        "schedule": f"{c}/scheduler/home?region={region}#schedules/{quote(sg, safe='')}/{quote(sn, safe='')}",
        "event_rule": f"{c}/events/home?region={region}#/eventbus/default/rules/{n}",
    }.get(kind)


def cli(kind: str, name: str, arn: str, region: str, profile: str = PROFILE) -> List[str]:
    """Lệnh đọc / kiểm tra (không đổi gì). Tên log group bắt đầu bằng / : trong Git Bash đặt MSYS_NO_PATHCONV=1."""
    s = f" --region {region} --profile {profile}"
    sg, sn = _sched(name)
    return {
        "state_machine": [f"aws stepfunctions describe-state-machine --state-machine-arn {arn}{s}",
                          f"aws stepfunctions list-executions --state-machine-arn {arn} --max-results 10{s}"],
        "lambda": [f"aws lambda get-function --function-name {name}{s}", f"aws logs tail /aws/lambda/{name} --since 1h{s}"],
        "glue_job": [f"aws glue get-job --job-name {name}{s}", f"aws glue get-job-runs --job-name {name} --max-results 5{s}"],
        "glue_trigger": [f"aws glue get-trigger --name {name}{s}"],
        "glue_crawler": [f"aws glue get-crawler --name {name}{s}", f"aws glue get-crawler-metrics --crawler-name-list {name}{s}"],
        "glue_workflow": [f"aws glue get-workflow --name {name} --include-graph{s}"],
        "dynamodb_table": [f"aws dynamodb describe-table --table-name {name}{s}"],
        "s3_bucket": [f"aws s3 ls s3://{name}/{s}"],
        "athena_workgroup": [f"aws athena get-work-group --work-group {name}{s}"],
        "ec2_instance": [f"aws ec2 describe-instances --instance-ids {name}{s}"],
        "log_group": [f"aws logs tail {name} --since 1h{s}"],
        "schedule": [f"aws scheduler get-schedule --group-name {sg} --name {sn}{s}",
                     f"aws scheduler list-schedules --group-name {sg}{s}"],
        "event_rule": [f"aws events describe-rule --name {name}{s}", f"aws events list-targets-by-rule --rule {name}{s}"],
    }.get(kind, [])


def row(kind: str, name: str, arn: str, region: str, detail: str = "", profile: str = PROFILE) -> Dict[str, Any]:
    out = {"id": rid(kind, name), "kind": kind, "kind_vi": KIND_VI[kind], "name": name, "arn": arn, "detail": detail or None,
           "console": console(kind, name, arn, region), "cli": cli(kind, name, arn, region, profile)}
    if kind not in TESTED:
        out["console_note"] = "duong dan Console theo giao dien hien hanh, chua bam thu tren app"
    return out


# ------------------------------------------------------------------ đọc AWS

def _pages(client, op: str, key: str, **kw) -> List[Dict[str, Any]]:
    return [x for p in client.get_paginator(op).paginate(**kw) for x in p.get(key, [])]


def collect(session, prefix: str, region: str) -> Dict[str, Any]:
    """Liệt kê tài nguyên mang tiền tố của dự án. Mỗi loại đọc riêng: thiếu quyền một loại thì các loại khác vẫn có."""
    acct = session.client("sts", region_name=region).get_caller_identity()["Account"]
    env = prefix.split("-", 1)[1] if "-" in prefix else prefix
    arn = lambda svc, res: f"arn:aws:{svc}:{region}:{acct}:{res}"  # noqa: E731
    c = lambda svc: session.client(svc, region_name=region)  # noqa: E731

    def sfn():
        return [("state_machine", m["name"], m["stateMachineArn"], m.get("type", ""))
                for m in _pages(c("stepfunctions"), "list_state_machines", "stateMachines") if m["name"].startswith(prefix)]

    def lam():
        return [("lambda", f["FunctionName"], f["FunctionArn"], f.get("Description") or f.get("Runtime") or "")
                for f in _pages(c("lambda"), "list_functions", "Functions") if f["FunctionName"].startswith(prefix)]

    def glue_jobs():
        return [("glue_job", j["Name"], arn("glue", f"job/{j['Name']}"),
                 " · ".join(x for x in (j.get("Description") or "", j.get("Command", {}).get("Name", "")) if x))
                for j in _pages(c("glue"), "get_jobs", "Jobs") if j["Name"].startswith(prefix)]

    def glue_triggers():
        out = []
        for t in _pages(c("glue"), "get_triggers", "Triggers"):
            if t["Name"].startswith(prefix):
                acts = ", ".join(a.get("JobName") or a.get("CrawlerName") or "" for a in t.get("Actions") or [])
                out.append(("glue_trigger", t["Name"], arn("glue", f"trigger/{t['Name']}"),
                            " · ".join(x for x in (t.get("Type"), t.get("Schedule"), t.get("State"), acts and f"chay {acts}") if x)))
        return out

    def glue_crawlers():
        return [("glue_crawler", k["Name"], arn("glue", f"crawler/{k['Name']}"), k.get("DatabaseName") or "")
                for k in _pages(c("glue"), "get_crawlers", "Crawlers") if k["Name"].startswith(prefix)]

    def glue_workflows():
        return [("glue_workflow", n, arn("glue", f"workflow/{n}"), "")
                for n in _pages(c("glue"), "list_workflows", "Workflows") if n.startswith(prefix)]

    def ddb():
        return [("dynamodb_table", n, arn("dynamodb", f"table/{n}"), "")
                for n in _pages(c("dynamodb"), "list_tables", "TableNames") if n.startswith(prefix)]

    def s3():
        return [("s3_bucket", b["Name"], f"arn:aws:s3:::{b['Name']}", "")
                for b in c("s3").list_buckets().get("Buckets", []) if b["Name"].startswith("fingraph-") and f"-{env}" in b["Name"]]

    def athena():
        return [("athena_workgroup", w["Name"], arn("athena", f"workgroup/{w['Name']}"), w.get("Description") or w.get("State") or "")
                for w in c("athena").list_work_groups(MaxResults=50).get("WorkGroups", []) if w["Name"].startswith(prefix)]

    def ec2():
        out = []
        for r in _pages(c("ec2"), "describe_instances", "Reservations",
                        Filters=[{"Name": "tag:Name", "Values": [f"{prefix}*"]},
                                 {"Name": "instance-state-name", "Values": ["pending", "running", "stopping", "stopped"]}]):
            for i in r.get("Instances", []):
                name = next((t["Value"] for t in i.get("Tags", []) if t["Key"] == "Name"), "")
                out.append(("ec2_instance", i["InstanceId"], arn("ec2", f"instance/{i['InstanceId']}"),
                            f"{name} · {i.get('InstanceType')} · {i.get('State', {}).get('Name')}"))
        return out

    def logs():
        out = []
        for pre in (f"/aws/lambda/{prefix}", "/aws-glue/jobs", f"/aws/vendedlogs/states/{prefix}"):
            out += [("log_group", g["logGroupName"], g["arn"].removesuffix(":*"), f"giu {g['retentionInDays']} ngay" if g.get("retentionInDays") else "")
                    for g in _pages(c("logs"), "describe_log_groups", "logGroups", logGroupNamePrefix=pre)]
        return out

    def schedules():
        """List không trả biểu thức lịch: GetSchedule từng lịch của dự án (vài chục lịch; danh mục nhớ 10 phút)."""
        sc = c("scheduler")
        out = []
        for x in _pages(sc, "list_schedules", "Schedules")[:80]:
            g = x.get("GroupName") or "default"
            if not (g.startswith(prefix) or x["Name"].startswith(prefix)):
                continue
            target = (x.get("Target") or {}).get("Arn", "").rsplit(":", 1)[-1]
            try:
                d = sc.get_schedule(GroupName=g, Name=x["Name"])
                expr = f"{d.get('ScheduleExpression', '')} ({d.get('ScheduleExpressionTimezone') or 'UTC'})"
            except Exception:  # noqa: BLE001
                expr = ""
            out.append(("schedule", f"{g}/{x['Name']}", x["Arn"],
                        " · ".join(v for v in (expr, x.get("State"), target and f"goi {target}") if v)))
        return out

    def rules():
        out = []
        for r in _pages(c("events"), "list_rules", "Rules", NamePrefix=prefix):
            what = r.get("ScheduleExpression") or ("theo su kien" if r.get("EventPattern") else "")
            out.append(("event_rule", r["Name"], r["Arn"], " · ".join(v for v in (what, r.get("State"), r.get("Description") or "") if v)))
        return out

    readers: Dict[str, Callable[[], List[Tuple[str, str, str, str]]]] = {
        "state_machine": sfn, "lambda": lam, "glue_job": glue_jobs, "glue_trigger": glue_triggers, "glue_crawler": glue_crawlers,
        "glue_workflow": glue_workflows, "dynamodb_table": ddb, "s3_bucket": s3, "athena_workgroup": athena, "ec2_instance": ec2,
        "log_group": logs, "schedule": schedules, "event_rule": rules}
    items: List[Dict[str, str]] = []
    errors: Dict[str, str] = {}
    with ThreadPoolExecutor(6) as ex:
        futs = {k: ex.submit(f) for k, f in readers.items()}
        for k, f in futs.items():
            try:
                items += [{"kind": a, "name": b, "arn": d, "detail": e} for a, b, d, e in f.result()]
            except Exception as e:  # noqa: BLE001  (thiếu quyền / dịch vụ chưa bật: báo cho model, không hỏng cả danh mục)
                errors[k] = f"{type(e).__name__}: {str(e)[:160]}"
    return {"account": acct, "region": region, "items": items, "errors": errors}


# ------------------------------------------------------------------ tìm (thuần)

def _tokens(s: str) -> List[str]:
    return [t for t in re.split(r"[^a-z0-9]+", s.lower()) if t]


def search(inv: Dict[str, Any], query: Optional[str], kind: Optional[str], profile: str = PROFILE) -> Dict[str, Any]:
    q = _tokens(query or "")
    kind = kind if kind in KIND_VI else None
    scored = []
    for it in inv.get("items") or []:
        if kind and it["kind"] != kind:
            continue
        hay = f"{it['name']} {it.get('detail') or ''} {KIND_VI[it['kind']]}".lower()
        hit = sum(2 if t in _tokens(it["name"]) else 1 for t in q if t in hay)
        if q and not hit:
            continue
        scored.append((-hit, it["kind"], it["name"], it))
    scored.sort(key=lambda x: x[:3])
    rows = [row(it["kind"], it["name"], it["arn"], inv["region"], it.get("detail") or "", profile) for *_k, it in scored[:MAX_ROWS]]
    out: Dict[str, Any] = {"count": len(scored), "rows": rows}
    if len(scored) > MAX_ROWS:
        out["note"] = f"chi hien {MAX_ROWS}/{len(scored)}; loc them bang query / kind"
    if not scored:
        out["note"] = "khong co tai nguyen khop; thu tu khoa ngan hon (vd 'runner', 'trigger', ten nguon) hoac bo kind"
    if inv.get("errors"):
        out["unreadable_kinds"] = inv["errors"]
    return out


def job_resources(job_id: str, detail: Dict[str, Any], links: Dict[str, str], prefix: str, region: str, account: str,
                  tables: Dict[str, Tuple[str, str]], transform_job: Callable[[str], str], profile: str = PROFILE) -> Dict[str, Any]:
    """Chuỗi tài nguyên của một job, theo đúng đường chạy: src/slv = Lambda trigger -> Step Functions job-runner -> Glue job;
    transform = Glue job của tầng (--TRANSFORM). Tên trigger / runner là local của module orchestrator (repo hạ tầng)."""
    head, _, name = job_id.partition(".")
    a = lambda svc, res: f"arn:aws:{svc}:{region}:{account}:{res}"  # noqa: E731
    s = f" --region {region} --profile {profile}"
    res: List[Dict[str, Any]] = []
    cmds: List[Dict[str, str]] = []
    sched_note = None
    runs = detail.get("runs") or []
    glue = detail.get("glue_job") or next((r.get("glue_job") for r in runs if r.get("glue_job")), None)
    if head in ("src", "slv"):
        trig, runner = f"{prefix}-trigger", f"{prefix}-job-runner"
        res += [row("lambda", trig, a("lambda", f"function:{trig}"), region, "nhan yeu cau chay (lich, tay, job truoc), kiem khoa", profile),
                row("state_machine", runner, a("states", f"stateMachine:{runner}"), region, "chay Glue job .sync, ghi ORCH#, bao job sau", profile)]
        cfg_t, log_t = tables[head]
        res += [row("dynamodb_table", cfg_t, a("dynamodb", f"table/{cfg_t}"), region, f"cau hinh job (khoa job_name = {name})", profile),
                row("dynamodb_table", log_t, a("dynamodb", f"table/{log_t}"), region, "nhat ky chay RUN# / ORCH# / checkpoint CKPT#", profile)]
        chain = f"{prefix}-job-succeeded"
        res.append(row("event_rule", chain, a("events", f"rule/{chain}"), region,
                       "job xong (chain=true) -> trigger kich job sau, vd src -> slv", profile))
        if head == "src":
            # Tên do orchestrator/schedule_sync.py đặt: group <prefix>-jobs, lịch src-<job> (chỉ có khi entry bật lịch, không tạm dừng)
            sched = f"{prefix}-jobs/" + f"src-{name}"[:64]
            on = detail.get("schedule_on") and detail.get("schedule") and not detail.get("paused")
            if on:
                res.append(row("schedule", sched, a("scheduler", f"schedule/{sched}"), region,
                               f"lich {detail['schedule']} (UTC) -> goi {trig}", profile))
            else:
                sched_note = ("entry dang tam dung lich" if detail.get("paused") else "entry khong bat lich") + f": khong co schedule {sched}"
        payload = lambda extra: json.dumps({"job_id": job_id, **extra, "trigger": {"type": "manual", "user": "<ten-ban>"}})  # noqa: E731
        cmds += [{"label": "Chay thu (khong ghi du lieu)", "cmd": f"aws lambda invoke --function-name {trig} --cli-binary-format raw-in-base64-out "
                                                               f"--payload '{payload({'dry_run': True})}' out.json{s}"},
                 {"label": "Chay that (nen bam tren app: co MFA va nhat ky)", "cmd": f"aws lambda invoke --function-name {trig} "
                                                                                   f"--cli-binary-format raw-in-base64-out --payload '{payload({})}' out.json{s}"},
                 {"label": "Doc 5 lan chay gan nhat", "cmd": f"aws dynamodb query --table-name {log_t} --key-condition-expression "
                                                             f"\"job_name = :j AND begins_with(run_key, :r)\" --expression-attribute-values "
                                                             f"'{json.dumps({':j': {'S': name}, ':r': {'S': 'RUN#'}})}' --no-scan-index-forward --limit 5{s}"}]
    elif head == "xfm":
        glue = glue or transform_job(name)
        cmds.append({"label": "Chay transform (nen bam tren app)", "cmd": f"aws glue start-job-run --job-name {glue} --arguments "
                                                                        f"'{json.dumps({'--TRANSFORM': name})}'{s}"})
    if glue:
        res.append(row("glue_job", glue, a("glue", f"job/{glue}"), region, "Glue job chay logic" + (f" (--TRANSFORM {name})" if head == "xfm" else ""), profile))
        res += [row("log_group", g, a("logs", f"log-group:{g}"), region, "log Glue (stream = JobRunId)", profile)
                for g in ("/aws-glue/jobs/error", "/aws-glue/jobs/output")]
    last = runs[0] if runs else {}
    out = {"job_id": job_id, "resources": [{**r, "id": rid(r["kind"], f"{job_id}|{r['name']}")} for r in res], "commands": cmds,
           "last_run": {"run_id": last.get("run_id"), "status": last.get("status"), "started_at": last.get("started_at")} if last else None,
           "links": {k: v for k, v in links.items() if v}}
    if sched_note:
        out["schedule_note"] = sched_note
    if last.get("glue_run_id") and glue:
        out["commands"].append({"label": "Log loi lan chay gan nhat", "cmd": f"aws logs tail /aws-glue/jobs/error --log-stream-names "
                                                                             f"{last['glue_run_id']} --since 7d{s}"})
    return out

