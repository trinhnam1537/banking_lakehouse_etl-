"""Workspace của nhóm data-platform (kiểu Databricks): Job & luồng chạy, Entry cấu hình, Streaming, Truy cập AWS.

Mọi lời gọi AWS đi bằng role data-engineer, cắt bằng session policy theo việc:
- XEM (read_policy): danh sách job, nhật ký chạy, log Glue, cấu hình entry. Một phiên chung cho cả nhóm.
- THAO TÁC (operator_policy): chạy / dừng job, tạm dừng lịch, bật tắt streaming. Mỗi người một phiên,
  SourceIdentity = tên người bấm (CloudTrail ghi đích danh, phiên con không đổi được), chỉ cấp khi người đó
  vừa đăng nhập lại Cognito (mật khẩu + mã TOTP) trong FINGRAPH_STEPUP_MINUTES phút (login.operator).
- AWS CONSOLE (console_policy): link đăng nhập Console 1 giờ, đủ quyền của role data-engineer (12-27: không cắt thêm;
  trần quyền là IAM role + Lake Formation ở repo hạ tầng governance/iam.tf). Cần xác thực lại như THAO TÁC.
- TÌNH TRẠNG STREAMING (status_policy): gửi đúng một lệnh SSM cố định, chỉ đọc (STATE_SCRIPT), không cần đăng nhập lại.

Job chạy qua đúng một cửa như mọi nơi khác: Lambda trigger (src.* / slv.*) hoặc Glue job transforms (xfm.<tầng>.<tên>).
Code này không tạo, sửa, xoá định nghĩa job: đó là hạ tầng (Terraform) và entry YAML (git, CI đồng bộ).
"""

from __future__ import annotations

import datetime as dt
import json
import os
import re
import time
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Dict, List, Optional, Tuple

from apps.portal import data as D
from apps.web import platform as PF

LAYERS = {"src": "Nguồn", "slv": "Silver", "xfm": "Gold / pre-train / ontology"}
PAUSE_ATTRS = ("paused", "paused_by", "paused_at", "paused_reason")
STREAM_ACTIONS = ("status", "start", "stop")
JOB_ID = re.compile(r"^(src|slv)\.[a-z0-9_]{1,80}$|^xfm\.[a-z]+\.[a-z0-9_]{1,80}$")
RUN_ID = re.compile(r"^[A-Za-z0-9_-]{1,80}$")
GLUE_RUN = re.compile(r"^jr_[0-9a-f]{20,80}$")
EXEC_ARN = re.compile(r"^arn:aws:states:[a-z0-9-]+:\d{12}:execution:[A-Za-z0-9_-]{1,80}:[A-Za-z0-9_.-]{1,80}$")
COMMAND_ID = re.compile(r"^[0-9a-f-]{36}$")

try:                                           # Danh sách transform lấy từ đúng file Glue job đọc (image có transforms/main.py)
    from transforms.main import REGISTRY as _REG
    TRANSFORMS = tuple(sorted(_REG))
except Exception:  # noqa: BLE001
    TRANSFORMS = ()


class Refused(Exception):
    """Yêu cầu hợp lệ về cú pháp nhưng không làm được (job không có, entry tắt...): trả 409 kèm câu tiếng Việt."""


# ------------------------------------------------------------------ session policy

def read_policy(prefix: str = D.PREFIX) -> Dict[str, Any]:
    return {"Version": "2012-10-17", "Statement": [
        {"Effect": "Allow", "Resource": "*", "Action": [
            "glue:GetJob", "glue:GetJobs", "glue:GetJobRun", "glue:GetJobRuns", "glue:GetTable", "states:DescribeExecution",
            "states:GetExecutionHistory",
            "ec2:DescribeInstances", "ssm:GetCommandInvocation", "ssm:ListCommandInvocations"]},
        {"Effect": "Allow", "Action": ["dynamodb:Query", "dynamodb:Scan", "dynamodb:GetItem"],
         # + trạng thái cảnh báo của watchdog (sự cố đang mở ở trang Giám sát)
         "Resource": [f"arn:aws:dynamodb:*:*:table/{prefix}-*-job-*", f"arn:aws:dynamodb:*:*:table/{prefix}-ops-alert-state"]},
        {"Effect": "Allow", "Action": ["logs:GetLogEvents", "logs:FilterLogEvents", "logs:DescribeLogStreams"],
         "Resource": ["arn:aws:logs:*:*:log-group:/aws-glue/*", f"arn:aws:logs:*:*:log-group:/aws/lambda/{prefix}-*"]},
    ]}


def operator_policy(prefix: str = D.PREFIX) -> Dict[str, Any]:
    """Phần ghi tối thiểu. Bảng cấu hình: chỉ được đụng các cột tạm dừng (entry vẫn do YAML + CI quyết)."""
    p = read_policy(prefix)
    p["Statement"] += [
        {"Effect": "Allow", "Action": "lambda:InvokeFunction", "Resource": f"arn:aws:lambda:*:*:function:{prefix}-trigger"},
        {"Effect": "Allow", "Action": ["glue:StartJobRun", "glue:BatchStopJobRun"], "Resource": f"arn:aws:glue:*:*:job/{prefix}-*"},
        {"Effect": "Allow", "Action": "states:StopExecution", "Resource": f"arn:aws:states:*:*:execution:{prefix}-*:*"},
        {"Effect": "Allow", "Action": "dynamodb:UpdateItem", "Resource": f"arn:aws:dynamodb:*:*:table/{prefix}-*-job-config",
         "Condition": {"ForAllValues:StringEquals": {"dynamodb:Attributes": ["job_name", *PAUSE_ATTRS]},
                       "StringEqualsIfExists": {"dynamodb:ReturnValues": ["NONE"]}}},
        # Role DE chỉ cho AWS-RunShellScript trên đúng máy nguồn đã khai (ops_instance_ids); lệnh do app dựng từ danh sách cố định
        {"Effect": "Allow", "Action": "ssm:SendCommand",
         "Resource": ["arn:aws:ec2:*:*:instance/*", "arn:aws:ssm:*::document/AWS-RunShellScript"]},
    ]
    return p


def config_policy(prefix: str = D.PREFIX) -> Dict[str, Any]:
    """Hotfix entry YAML trên app: chỉ UpdateItem các cột cấu hình + dấu hotfix của bảng job_config (cột tạm dừng, lịch Terraform... không)."""
    from apps.web import entries as EN

    cols = sorted({"job_name", *EN.FIELDS["src"], *EN.FIELDS["slv"], *EN.MARKS})
    p = read_policy(prefix)
    p["Statement"].append(
        {"Effect": "Allow", "Action": "dynamodb:UpdateItem", "Resource": f"arn:aws:dynamodb:*:*:table/{prefix}-*-job-config",
         "Condition": {"ForAllValues:StringEquals": {"dynamodb:Attributes": cols},
                       "StringEqualsIfExists": {"dynamodb:ReturnValues": ["NONE"]}}})
    return p


def sql_write_policy(prefix: str = D.PREFIX) -> Dict[str, Any]:
    """Trang Dữ liệu, chế độ GHI: Athena trên workgroup data-engineer, catalog Glue, dữ liệu lake và kết quả Athena.
    Lake Formation (DE: ALL) quyết bảng nào; apps/web/sqlguard.py chặn DROP DATABASE / DROP TABLE ngoài sandbox / GRANT."""
    return {"Version": "2012-10-17", "Statement": [
        {"Effect": "Allow", "Resource": f"arn:aws:athena:*:*:workgroup/{prefix}-data-engineer", "Action": [
            "athena:StartQueryExecution", "athena:GetQueryExecution", "athena:GetQueryResults", "athena:StopQueryExecution",
            "athena:GetWorkGroup"]},
        {"Effect": "Allow", "Resource": "*", "Action": [
            "glue:GetDatabase", "glue:GetDatabases", "glue:GetTable", "glue:GetTables", "glue:GetPartition", "glue:GetPartitions",
            "glue:BatchGetPartition", "glue:CreateTable", "glue:UpdateTable", "glue:DeleteTable", "glue:CreateDatabase",
            "glue:CreatePartition", "glue:BatchCreatePartition", "glue:UpdatePartition", "glue:DeletePartition", "glue:BatchDeletePartition",
            "glue:BatchUpdatePartition", "lakeformation:GetDataAccess", "kms:Decrypt", "kms:GenerateDataKey"]},
        {"Effect": "Allow", "Action": ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:AbortMultipartUpload", "s3:ListMultipartUploadParts"],
         "Resource": [f"arn:aws:s3:::fingraph-lakehouse-{D.ENV}-*/*", f"arn:aws:s3:::fingraph-athena-results-{D.ENV}-*/*"]},
        {"Effect": "Allow", "Action": ["s3:ListBucket", "s3:GetBucketLocation"],
         "Resource": [f"arn:aws:s3:::fingraph-lakehouse-{D.ENV}-*", f"arn:aws:s3:::fingraph-athena-results-{D.ENV}-*"]},
    ]}


def console_policy(prefix: str = D.PREFIX) -> Dict[str, Any]:
    """AWS Console từ app: đúng quyền của role data-engineer (S3, Glue, Step Functions, Athena, Lake Formation admin, log...).
    12-27: trước đó cắt còn xem vận hành (S3 chỉ code job, LF 8 quyền xem) -> Console báo thiếu quyền ở S3 / Lake Formation /
    Step Functions. Session policy chỉ thu hẹp, không mở rộng được quyền role: Allow * = không cắt thêm. Mỗi lần mở vẫn
    là phiên riêng của người bấm (SourceIdentity), cần xác thực lại, ghi audit ws_aws_console."""
    return {"Version": "2012-10-17", "Statement": [{"Sid": "BangQuyenRoleDE", "Effect": "Allow", "Action": "*", "Resource": "*"}]}


def inventory_policy() -> Dict[str, Any]:
    """Danh mục tài nguyên cho trợ lý AI (apps/web/aws_links.py): chỉ các lệnh liệt kê, không đọc nội dung, không ghi."""
    return {"Version": "2012-10-17", "Statement": [{"Effect": "Allow", "Resource": "*", "Action": [
        "states:ListStateMachines", "lambda:ListFunctions", "glue:GetJobs", "glue:GetTriggers", "glue:GetCrawlers", "glue:ListWorkflows",
        "dynamodb:ListTables", "s3:ListAllMyBuckets", "athena:ListWorkGroups", "ec2:DescribeInstances", "logs:DescribeLogGroups",
        # GetSchedule: List của Scheduler không trả biểu thức lịch (role DE chỉ đọc được lịch / rule mang tiền tố dự án)
        "scheduler:ListSchedules", "scheduler:GetSchedule", "events:ListRules"]}]}


def status_policy(prefix: str = D.PREFIX) -> Dict[str, Any]:
    """Tình trạng streaming: read_policy + gửi lệnh SSM. App chỉ gửi STATE_SCRIPT (cố định, chỉ đọc), role DE giới hạn máy."""
    p = read_policy(prefix)
    p["Statement"].append({"Effect": "Allow", "Action": "ssm:SendCommand",
                           "Resource": ["arn:aws:ec2:*:*:instance/*", "arn:aws:ssm:*::document/AWS-RunShellScript"]})
    return p


def checkpoint_policy(prefix: str = D.PREFIX) -> Dict[str, Any]:
    """Sửa checkpoint (apps/web/checkpoints.py) và job streaming (apps/web/streamjobs.py): đọc ghi bảng src-job-log.
    App chỉ ghi run_key CKPT#... (mốc, CKPT#SEEK) và CONFIG#HOTFIX (cấu hình job stm.*)."""
    p = read_policy(prefix)
    p["Statement"].append({"Effect": "Allow", "Action": ["dynamodb:GetItem", "dynamodb:Query", "dynamodb:PutItem", "dynamodb:DeleteItem"],
                           "Resource": f"arn:aws:dynamodb:*:*:table/{prefix}-src-job-log"})
    return p


def session_name(who: str) -> str:
    """RoleSessionName / SourceIdentity: [\\w+=,.@-], 2-64 ký tự."""
    s = re.sub(r"[^\w+=,.@-]", "-", who, flags=re.ASCII)[:64]
    return s if len(s) >= 2 else f"u-{s}"


class Aws:
    """Phiên boto3 của workspace. Máy chủ: assume DE_ROLE_ARN kèm policy. Máy cá nhân: profile data engineer (đã MFA)."""

    def __init__(self, sessions: PF.Sessions):
        self.sessions = sessions

    def read(self):
        return self.sessions.scoped("ws-read", read_policy(), "fingraph-web-workspace")

    def operator(self, who: str):
        return self.sessions.scoped(f"ws-op:{who}", operator_policy(), session_name(who), source=session_name(who), ttl=15 * 60)

    def config(self, who: str):
        return self.sessions.scoped(f"ws-cfg:{who}", config_policy(), session_name(who), source=session_name(who), ttl=15 * 60)

    def sql_writer(self, who: str):
        return self.sessions.scoped(f"ws-sql:{who}", sql_write_policy(), session_name(who), source=session_name(who), ttl=15 * 60)

    def checkpoint(self, who: str):
        return self.sessions.scoped(f"ws-ckpt:{who}", checkpoint_policy(), session_name(who), source=session_name(who), ttl=15 * 60)

    def status(self):
        return self.sessions.scoped("ws-status", status_policy(), "fingraph-web-stream-status")

    def inventory(self):
        return self.sessions.scoped("ws-inventory", inventory_policy(), "fingraph-web-inventory")

    def console_credentials(self, who: str) -> Dict[str, str]:
        return self.sessions.credentials(console_policy(), session_name(who), source=session_name(who))


# ------------------------------------------------------------------ đọc: job, lần chạy, entry

def _num(v: Any) -> Optional[float]:
    return PF._f(v)


def _scan(table) -> List[Dict[str, Any]]:
    return PF._scan(table)


def _config(item: Dict[str, Any]) -> Dict[str, Any]:
    try:
        return json.loads(item.get("config") or "{}")
    except ValueError:
        return {}


def _first_line(err: Any, n: int = 300) -> str:
    return str(err or "").split("\nTraceback")[0].strip()[:n]


QUALITY_WRITE = ("inserted", "updated", "deleted", "unchanged")


def quality(metrics: Any) -> Optional[Dict[str, Any]]:
    """Kết quả kiểm chất lượng một lần chạy silver (silver/transform.TransformReport + số dòng writer ghi).
    issues = tổng trùng khoá + lỗi ép kiểu + null vi phạm; > 0 thì giao diện tô vàng."""
    m = metrics if isinstance(metrics, dict) else {}
    if "rows_in" not in m:
        return None
    casts = {k: int(_num(v) or 0) for k, v in (m.get("cast_errors") or {}).items() if _num(v)}
    nulls = {k: int(_num(v) or 0) for k, v in (m.get("null_violations") or {}).items() if _num(v)}
    dup = int(_num(m.get("duplicate_keys")) or 0)
    out = {"rows_in": int(_num(m.get("rows_in")) or 0), "rows_out": int(_num(m.get("rows_out")) or 0), "duplicate_keys": dup,
           "cast_errors": casts, "null_violations": nulls, "warnings": [str(w) for w in (m.get("warnings") or [])][:10],
           "written": {k: int(_num(m[k]) or 0) for k in QUALITY_WRITE if _num(m.get(k)) is not None}}
    out["issues"] = dup + sum(casts.values()) + sum(nulls.values())
    return out


def quality_trend(runs: List[Dict[str, Any]], append: bool = False) -> Dict[str, Any]:
    """Thuần. Xu hướng chất lượng qua các lần chạy silver (cũ trước mới sau): dòng ra, tỉ lệ trùng khoá / lỗi ép kiểu /
    null vi phạm trên số dòng vào (phần nghìn). Cờ: lần gần nhất ra ít hơn một nửa trung vị (chỉ writer snapshot / SCD2:
    writer append mỗi lần chỉ ghi lô của một manifest nên số dòng tự dao động), hoặc tỉ lệ vấn đề gấp đôi trung vị."""
    pts = []
    for r in sorted((r for r in runs if r.get("quality")), key=lambda r: str(r.get("started_at") or "")):
        q = r["quality"]
        base = max(q["rows_in"], 1)
        pts.append({"started_at": r.get("started_at"), "run_id": r.get("run_id"), "rows_in": q["rows_in"], "rows_out": q["rows_out"],
                    "dup_permille": q["duplicate_keys"] * 1000 / base, "cast_permille": sum(q["cast_errors"].values()) * 1000 / base,
                    "null_permille": sum(q["null_violations"].values()) * 1000 / base, "issues": q["issues"]})
    flags = []
    if len(pts) >= 4:
        def med(xs: List[float]) -> float:
            xs = sorted(xs)
            return xs[len(xs) // 2] if len(xs) % 2 else (xs[len(xs) // 2 - 1] + xs[len(xs) // 2]) / 2
        last, prev = pts[-1], pts[:-1]
        m_out = med([p["rows_out"] for p in prev])
        if not append and m_out > 0 and last["rows_out"] < 0.5 * m_out:
            flags.append(f"Lần gần nhất ra {last['rows_out']:,} dòng, dưới một nửa trung vị {m_out:,.0f}.")
        rate = lambda p: p["dup_permille"] + p["cast_permille"] + p["null_permille"]  # noqa: E731
        m_rate = med([rate(p) for p in prev])
        if rate(last) > max(2 * m_rate, 1.0):
            flags.append(f"Tỉ lệ vấn đề {rate(last):.1f}‰, gấp hơn hai lần trung vị {m_rate:.1f}‰.")
    return {"points": pts, "flags": flags}


def run_row(r: Dict[str, Any], orch: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    """Bản ghi RUN# (Glue job tự ghi) + ORCH# (điều phối) -> một dòng lần chạy."""
    key = str(r.get("run_key") or "")
    rid = str(r.get("run_id") or (key.split("#", 2)[2] if key.count("#") >= 2 else ""))
    o = orch or {}
    return {"run_id": rid, "status": r.get("status") or o.get("orch_status"), "started_at": r.get("started_at") or o.get("requested_at"),
            "ended_at": r.get("ended_at") or o.get("ended_at"), "seconds": _num(r.get("duration_seconds")),
            "records": _num(r.get("records_written")), "error": _first_line(r.get("err")),
            "glue_job": o.get("glue_job") or None, "glue_run_id": (r.get("glue_job_run_id") or o.get("glue_run_id") or None),
            "execution_arn": o.get("execution_arn") or None, "trigger": (o.get("trigger") or {}).get("type") if isinstance(o.get("trigger"), dict) else None,
            "by": (o.get("trigger") or {}).get("user") if isinstance(o.get("trigger"), dict) else None,
            "manifest": o.get("manifest") or None, "parent": _parent(o.get("trigger")),
            "quality": quality(r.get("metrics"))}


def _parent(trigger: Any) -> Optional[Dict[str, str]]:
    """ORCH#.trigger của lần silver do sourcing kích: {type: upstream, parent_job_id, parent_run_id}."""
    if isinstance(trigger, dict) and trigger.get("parent_job_id") and trigger.get("parent_run_id"):
        return {"job_id": str(trigger["parent_job_id"]), "run_id": str(trigger["parent_run_id"])}
    return None


def glue_row(j: Dict[str, Any]) -> Dict[str, Any]:
    st = j.get("StartedOn")
    en = j.get("CompletedOn")
    state = j.get("JobRunState")
    return {"run_id": j["Id"], "status": {"SUCCEEDED": "SUCCESS", "FAILED": "FAILED", "TIMEOUT": "FAILED", "ERROR": "FAILED",
                                           "STOPPED": "STOPPED", "RUNNING": "RUNNING", "STARTING": "RUNNING", "WAITING": "RUNNING",
                                           "STOPPING": "RUNNING"}.get(state, state),
            "started_at": st.isoformat() if isinstance(st, dt.datetime) else st, "ended_at": en.isoformat() if isinstance(en, dt.datetime) else en,
            "seconds": _num(j.get("ExecutionTime")), "records": None, "error": _first_line(j.get("ErrorMessage")),
            "glue_job": j.get("JobName"), "glue_run_id": j["Id"], "execution_arn": None, "trigger": j.get("TriggerName") and "glue",
            "by": None, "workers": j.get("NumberOfWorkers"), "worker_type": j.get("WorkerType"), "dpu_seconds": _num(j.get("DPUSeconds"))}


def transform_job(name: str, prefix: str = D.PREFIX) -> str:
    """gold.aml_detect -> fingraph-dev-gold-spark (modules/transforms: một Glue job mỗi tầng, --TRANSFORM chọn logic);
    <tầng>.iceberg_maintenance chạy trên job bảo trì riêng của tầng."""
    layer, _, rest = name.partition(".")
    return f"{prefix}-{layer}-iceberg-maintenance" if rest == "iceberg_maintenance" else f"{prefix}-{layer}-spark"


def deployed_glue_jobs(glue) -> Optional[set]:
    """Tên các Glue job đang có (None nếu không đọc được: khi đó không lọc gì)."""
    try:
        return {j["Name"] for p in glue.get_paginator("get_jobs").paginate() for j in p.get("Jobs", [])}
    except Exception as e:  # noqa: BLE001
        print(f"[ws] get_jobs: {type(e).__name__}", flush=True)
        return None


def live_transforms(glue, transforms=TRANSFORMS) -> List[str]:
    """Transform có Glue job thật. Transform có trong code nhưng hạ tầng chưa tạo job (vd. iceberg_maintenance khi
    chưa bật ở Terraform) bị ẩn: nút Chạy sẽ hỏng."""
    have = deployed_glue_jobs(glue)
    return [t for t in transforms if have is None or transform_job(t) in have]


def _glue_runs(glue, job_name: str, n: int = 100) -> List[Dict[str, Any]]:
    try:
        return glue.get_job_runs(JobName=job_name, MaxResults=min(n, 200)).get("JobRuns", [])
    except Exception as e:  # noqa: BLE001  (tầng chưa có job, vd. chưa bật ontology)
        print(f"[ws] get_job_runs {job_name}: {type(e).__name__}", flush=True)
        return []


def catalog_rows(configs: Dict[str, List[Dict[str, Any]]], runs: Dict[str, List[Dict[str, Any]]],
                 xfm_runs: Dict[str, List[Dict[str, Any]]], transforms=TRANSFORMS) -> List[Dict[str, Any]]:
    """Thuần (test được): một dòng mỗi job, lần chạy gần nhất trước."""
    out = []
    for layer, items in configs.items():
        for it in items:
            jid = f"{layer}.{it['job_name']}"
            rs = sorted(runs.get(jid, []), key=lambda r: str(r.get("started_at") or ""), reverse=True)
            out.append({
                "id": jid, "layer": layer, "layer_label": LAYERS[layer], "name": it["job_name"], "enabled": bool(it.get("enabled", True)),
                "kind": it.get("source_type") or it.get("writer") or "", "owner": it.get("owner") or "", "description": it.get("description") or "",
                "schedule": it.get("schedule_expression") or None, "schedule_on": bool(it.get("schedule_enabled")) and bool(it.get("schedule_expression")),
                "paused": bool(it.get("paused")), "paused_by": it.get("paused_by"), "paused_at": it.get("paused_at"),
                "target": it.get("target_table") or None, "last": rs[0] if rs else None, "running": any(r.get("status") == "RUNNING" for r in rs[:3]),
                "recent": [r.get("status") for r in reversed(rs[:5])],
            })
    for name in transforms:
        jid = f"xfm.{name}"
        rs = sorted(xfm_runs.get(name, []), key=lambda r: str(r.get("started_at") or ""), reverse=True)
        out.append({"id": jid, "layer": "xfm", "layer_label": LAYERS["xfm"], "name": name, "enabled": True, "kind": "spark",
                    "owner": "", "description": f"Glue job {transform_job(name)} --TRANSFORM {name}", "schedule": None, "schedule_on": False,
                    "paused": False, "paused_by": None, "paused_at": None, "target": None, "last": rs[0] if rs else None,
                    "running": any(r.get("status") == "RUNNING" for r in rs[:3]), "recent": [r.get("status") for r in reversed(rs[:5])]})
    return out


def _by_transform(glue_runs: List[Dict[str, Any]]) -> Dict[str, List[Dict[str, Any]]]:
    out: Dict[str, List[Dict[str, Any]]] = {}
    for j in glue_runs:
        t = (j.get("Arguments") or {}).get("--TRANSFORM")
        if t:
            out.setdefault(t, []).append(glue_row(j))
    return out


def _recent(table, job: str, limit: int = 20) -> List[Dict[str, Any]]:
    from boto3.dynamodb.conditions import Key

    r = table.query(KeyConditionExpression=Key("job_name").eq(job) & Key("run_key").begins_with("RUN#"), ScanIndexForward=False, Limit=limit,
                    ProjectionExpression="run_key, run_id, #s, started_at, ended_at, duration_seconds, records_written, err, glue_job_run_id, #m",
                    ExpressionAttributeNames={"#s": "status", "#m": "metrics"})
    return r.get("Items", [])


def _orch(table, job: str, limit: int = 30) -> Dict[str, Dict[str, Any]]:
    from boto3.dynamodb.conditions import Key

    r = table.query(KeyConditionExpression=Key("job_name").eq(job) & Key("run_key").begins_with("ORCH#"), ScanIndexForward=False, Limit=limit)
    return {str(i["run_key"])[5:]: i for i in r.get("Items", [])}


def configs(session) -> Dict[str, List[Dict[str, Any]]]:
    ddb = session.resource("dynamodb", region_name=D.REGION)
    return {layer: _scan(ddb.Table(cfg)) for layer, (cfg, _log) in PF.job_tables().items()}


def job_catalog(session) -> Dict[str, Any]:
    ddb = session.resource("dynamodb", region_name=D.REGION)
    glue = session.client("glue", region_name=D.REGION)
    cfgs = configs(session)
    logs = {layer: ddb.Table(log) for layer, (_c, log) in PF.job_tables().items()}
    live = live_transforms(glue)
    with ThreadPoolExecutor(12) as ex:
        futs = {f"{layer}.{it['job_name']}": ex.submit(_recent, logs[layer], it["job_name"], 5)
                for layer, items in cfgs.items() for it in items if it.get("enabled", True)}
        gfuts = [ex.submit(_glue_runs, glue, j) for j in sorted({transform_job(t) for t in live})]
        runs = {k: [run_row(r) for r in f.result()] for k, f in futs.items()}
        xfm = _by_transform([j for f in gfuts for j in f.result()])
    rows = catalog_rows(cfgs, runs, xfm, transforms=live)
    return {"jobs": rows, "layers": LAYERS, "summary": {
        "jobs": len(rows), "enabled": sum(r["enabled"] for r in rows), "scheduled": sum(r["schedule_on"] and not r["paused"] for r in rows),
        "paused": sum(r["paused"] for r in rows), "running": sum(r["running"] for r in rows),
        "failing": sum(bool(r["last"]) and r["last"]["status"] == "FAILED" for r in rows)}}


def _layer_tables(layer: str) -> Tuple[str, str]:
    return PF.job_tables()[layer]


def check_job(job_id: str) -> Tuple[str, str]:
    if not JOB_ID.match(job_id or ""):
        raise LookupError("Không có job này.")
    layer, name = job_id.split(".", 1)
    if layer == "xfm" and name not in TRANSFORMS:
        raise LookupError("Không có transform này.")
    return layer, name


def table_location(glue, table: Optional[str]) -> Optional[str]:
    """silver_corebank.card -> s3://.../track-a/silver_corebank.db/card (Glue Catalog). Không đọc được thì None."""
    if not table or "." not in table:
        return None
    db, _, t = table.partition(".")
    try:
        return glue.get_table(DatabaseName=db, Name=t)["Table"].get("StorageDescriptor", {}).get("Location") or None
    except Exception:  # noqa: BLE001
        return None


def job_paths(layer: str, dataset: Optional[str], target: Optional[str], bucket: Optional[str], location: Optional[str]) -> Dict[str, Optional[str]]:
    """Thuần. Đường dẫn S3 của một job: landing (raw), manifest, bảng silver."""
    b = f"s3://{bucket}" if bucket else None
    return {"landing": f"{b}/landing/{dataset}/" if b and dataset else None,
            "manifests": f"{b}/landing/_manifests/{dataset}/" if b and dataset else None,
            "silver_table": target if layer == "slv" else None, "silver": location if layer == "slv" else None}


def job_detail(session, job_id: str, bucket: Optional[str] = None) -> Dict[str, Any]:
    layer, name = check_job(job_id)
    if layer == "xfm":
        glue = session.client("glue", region_name=D.REGION)
        if name not in live_transforms(glue, [name]):
            raise LookupError(f"Transform {name} chưa có Glue job {transform_job(name)} trên AWS (hạ tầng chưa bật).")
        runs = _by_transform(_glue_runs(glue, transform_job(name), 200)).get(name, [])
        return {"id": job_id, "layer": layer, "layer_label": LAYERS[layer], "name": name, "glue_job": transform_job(name), "enabled": True,
                "config": None, "yaml": None, "runs": runs[:30], "paused": False}
    ddb = session.resource("dynamodb", region_name=D.REGION)
    cfg_t, log_t = _layer_tables(layer)
    item = ddb.Table(cfg_t).get_item(Key={"job_name": name}).get("Item")
    if not item:
        raise LookupError("Không có job này.")
    log = ddb.Table(log_t)
    with ThreadPoolExecutor(2) as ex:
        rf, of = ex.submit(_recent, log, name, 30), ex.submit(_orch, log, name, 40)
        recent, orch = rf.result(), of.result()
    runs = [run_row(r, orch.get(str(r.get("run_id") or ""))) for r in recent]
    seen = {r["run_id"] for r in runs}
    # Lần chạy đã kích nhưng Glue chưa kịp ghi RUN# (đang khởi động) hoặc hỏng trước khi ghi: lấy từ ORCH#
    runs += [run_row({"run_id": rid}, o) for rid, o in orch.items() if rid not in seen]
    runs.sort(key=lambda r: str(r.get("started_at") or ""), reverse=True)
    conf = _config(item)
    ds = dataset_of(conf) if layer == "src" else (item.get("source_dataset") or dataset_of(conf))
    target = item.get("target_table") or None
    loc = table_location(session.client("glue", region_name=D.REGION), target) if layer == "slv" else None
    return {"id": job_id, "layer": layer, "layer_label": LAYERS[layer], "name": name, "enabled": bool(item.get("enabled", True)),
            "dataset": ds, "paths": job_paths(layer, ds, target, bucket, loc),
            "kind": item.get("source_type") or item.get("writer") or "", "owner": item.get("owner") or "", "description": item.get("description") or "",
            "schedule": item.get("schedule_expression") or None, "schedule_on": bool(item.get("schedule_enabled")),
            "paused": bool(item.get("paused")), "paused_by": item.get("paused_by"), "paused_at": item.get("paused_at"),
            "paused_reason": item.get("paused_reason"), "target": item.get("target_table") or None, "config_sha": item.get("config_sha"),
            "config_path": item.get("config_path") or None,
            "config": conf, "yaml": to_yaml(conf), "runs": runs[:30], "quality_trend": quality_trend(runs[:30], append=str((conf.get("writer") or {}).get("mode") or "") in ("append", "delta"))
            if layer == "slv" else None}


def to_yaml(conf: Dict[str, Any]) -> str:
    try:
        import yaml

        return yaml.safe_dump(conf, allow_unicode=True, sort_keys=False, width=120)
    except Exception:  # noqa: BLE001
        return json.dumps(conf, ensure_ascii=False, indent=2)


def dataset_of(conf: Dict[str, Any]) -> Optional[str]:
    """Entry nguồn ghi ra dataset nào (target.dataset); entry silver đọc dataset nào (source.dataset)."""
    for k in ("target", "source"):
        v = conf.get(k)
        if isinstance(v, dict) and v.get("dataset"):
            return str(v["dataset"])
    return None


def entries_view(cfgs: Dict[str, List[Dict[str, Any]]]) -> Dict[str, Any]:
    """Thuần: entry + dòng chảy nguồn -> silver -> bảng (nối bằng dataset)."""
    rows, by_ds = [], {}
    for layer in ("src", "slv"):
        for it in cfgs.get(layer, []):
            conf = _config(it)
            ds = dataset_of(conf) if layer == "src" else (it.get("source_dataset") or dataset_of(conf))
            r = {"id": f"{layer}.{it['job_name']}", "layer": layer, "layer_label": LAYERS[layer], "name": it["job_name"],
                 "enabled": bool(it.get("enabled", True)), "kind": it.get("source_type") or it.get("writer") or "",
                 "owner": it.get("owner") or "", "description": it.get("description") or "", "dataset": ds,
                 "target": it.get("target_table") or (f"landing/{ds}" if layer == "src" and ds else None),
                 "schedule": it.get("schedule_expression") if it.get("schedule_enabled") else None, "paused": bool(it.get("paused")),
                 "domain": (ds or it["job_name"]).split("/")[0].split("_")[0], "upstream": [], "downstream": [],
                 "profile": (conf.get("runtime") or {}).get("profile") if layer == "src" else None,
                 "config_path": it.get("config_path") or None}
            rows.append(r)
            if layer == "src" and ds:
                by_ds.setdefault(ds, []).append(r)
    for r in rows:
        if r["layer"] == "slv" and r["dataset"]:
            for s in by_ds.get(r["dataset"], []):
                r["upstream"].append(s["id"])
                s["downstream"].append(r["id"])
    rows.sort(key=lambda r: (r["domain"], r["layer"], r["name"]))
    return {"entries": rows, "domains": sorted({r["domain"] for r in rows}),
            "summary": {"src": sum(r["layer"] == "src" for r in rows), "slv": sum(r["layer"] == "slv" for r in rows),
                        "disabled": sum(not r["enabled"] for r in rows), "orphans": sum(r["layer"] == "slv" and not r["upstream"] for r in rows)}}


# ------------------------------------------------------------------ log Glue của một lần chạy

def _when(s: Any) -> Optional[dt.datetime]:
    return PF._ts(s) if s else None


def find_glue_run(glue, glue_job: str, started_at: Any) -> Optional[str]:
    """Lần chạy src/slv đang chạy chưa có glue_run_id trong ORCH#: lấy lần chạy Glue khởi động gần thời điểm kích nhất (<= 15 phút)."""
    t = _when(started_at)
    if not glue_job or not t:
        return None
    best = None
    for j in _glue_runs(glue, glue_job, 50):
        st = j.get("StartedOn")
        if isinstance(st, dt.datetime):
            gap = abs((st.astimezone(dt.timezone.utc) - t).total_seconds())
            if gap <= 900 and (best is None or gap < best[0]):
                best = (gap, j["Id"])
    return best and best[1]


def run_logs(session, glue_run_id: str, stream: str = "output", limit: int = 300) -> Dict[str, Any]:
    if not GLUE_RUN.match(glue_run_id or "") or stream not in ("output", "error"):
        raise LookupError("Không có lần chạy này.")
    logs = session.client("logs", region_name=D.REGION)
    # Spark ghi /aws-glue/jobs/*, Python shell (src-shell) ghi /aws-glue/python-jobs/* (12-27: trước chỉ đọc nhóm đầu, log shell trống)
    for group in (f"/aws-glue/jobs/{stream}", f"/aws-glue/python-jobs/{stream}"):
        try:
            r = logs.get_log_events(logGroupName=group, logStreamName=glue_run_id, limit=min(limit, 1000), startFromHead=False)
        except Exception as e:  # noqa: BLE001  (Glue chưa tạo log stream: job đang khởi động)
            if type(e).__name__ == "ResourceNotFoundException" or "ResourceNotFound" in str(e):
                continue
            raise
        lines = [{"ts": dt.datetime.fromtimestamp(e["timestamp"] / 1000, dt.timezone.utc).isoformat(timespec="seconds"),
                  "text": e.get("message", "").rstrip()[:4000]} for e in r.get("events", [])]
        return {"glue_run_id": glue_run_id, "stream": stream, "group": group, "lines": lines, "note": None}
    return {"glue_run_id": glue_run_id, "stream": stream, "group": None, "lines": [], "note": "Chưa có log (job đang khởi động hoặc log đã hết hạn)."}


# ------------------------------------------------------------------ luồng Step Functions của một lần chạy

def sfn_url(arn: str, region: str = D.REGION) -> str:
    return f"https://{region}.console.aws.amazon.com/states/home?region={region}#/v2/executions/details/{arn}"


def _iso(t: Any) -> Optional[str]:
    if isinstance(t, dt.datetime):
        return t.astimezone(dt.timezone.utc).isoformat(timespec="seconds")
    return str(t) if t else None


def parse_history(events: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Thuần. Sự kiện GetExecutionHistory -> các bước (state) theo thứ tự: tên, kiểu, bắt đầu, kết thúc, giây, trạng thái, lỗi."""
    steps: List[Dict[str, Any]] = []

    def open_step() -> Optional[Dict[str, Any]]:
        return next((s for s in reversed(steps) if s["ended_at"] is None), None)
    for e in events:
        t, ts = str(e.get("type") or ""), e.get("timestamp")
        if t.endswith("StateEntered"):
            steps.append({"name": (e.get("stateEnteredEventDetails") or {}).get("name") or "?", "kind": t[: -len("StateEntered")],
                          "started_at": _iso(ts), "ended_at": None, "seconds": None, "status": "RUNNING", "error": None, "_t0": ts})
        elif t.endswith("StateExited"):
            name = (e.get("stateExitedEventDetails") or {}).get("name")
            s = next((x for x in reversed(steps) if x["name"] == name and x["ended_at"] is None), None)
            if s:
                s["ended_at"] = _iso(ts)
                if isinstance(ts, dt.datetime) and isinstance(s["_t0"], dt.datetime):
                    s["seconds"] = round((ts - s["_t0"]).total_seconds(), 1)
                if s["status"] == "RUNNING":
                    s["status"] = "SUCCEEDED"
        elif t.endswith(("Failed", "TimedOut", "Aborted")) and not t.startswith("Execution"):
            det = next((v for k, v in e.items() if k.endswith("EventDetails") and isinstance(v, dict)), {})
            s = open_step()
            if s:
                s["status"] = "FAILED"
                s["error"] = " · ".join(x for x in (det.get("error"), str(det.get("cause") or "")[:400]) if x) or t
        elif t == "TaskSucceeded":
            s = open_step()
            if s and s["status"] == "FAILED":          # thử lại (Retry) rồi thành công
                s["status"], s["error"] = "SUCCEEDED", f"thử lại sau lỗi: {s['error']}"
    for s in steps:
        s.pop("_t0", None)
    return steps


def execution_flow(session, arn: str, max_events: int = 1000) -> Dict[str, Any]:
    if not EXEC_ARN.match(arn or "") or f":execution:{D.PREFIX}-" not in arn:
        raise LookupError("Không có luồng điều phối này.")
    sfn = session.client("stepfunctions", region_name=D.REGION)
    d = sfn.describe_execution(executionArn=arn)
    events: List[Dict[str, Any]] = []
    kw: Dict[str, Any] = {"executionArn": arn, "maxResults": 500, "includeExecutionData": False}
    while len(events) < max_events:
        r = sfn.get_execution_history(**kw)
        events += r.get("events", [])
        if not r.get("nextToken"):
            break
        kw["nextToken"] = r["nextToken"]
    return {"arn": arn, "name": d.get("name"), "status": d.get("status"), "started_at": _iso(d.get("startDate")),
            "ended_at": _iso(d.get("stopDate")), "error": " · ".join(x for x in (d.get("error"), str(d.get("cause") or "")[:400]) if x) or None,
            "console": sfn_url(arn), "steps": parse_history(events)}


def chained_runs(session, parent_job_id: str, run_id: str, children: List[str], pages: int = 5) -> List[Dict[str, Any]]:
    """Lần chạy silver do lần sourcing này kích (ORCH#.trigger.parent_run_id), kèm link execution."""
    from boto3.dynamodb.conditions import Attr, Key

    _cfg, log_t = _layer_tables("slv")
    t = session.resource("dynamodb", region_name=D.REGION).Table(log_t)
    out: List[Dict[str, Any]] = []
    for cid in children[:10]:
        layer, name = check_job(cid)
        if layer != "slv":
            continue
        kw: Dict[str, Any] = {"KeyConditionExpression": Key("job_name").eq(name) & Key("run_key").begins_with("ORCH#"),
                              "FilterExpression": Attr("trigger.parent_run_id").eq(run_id) & Attr("trigger.parent_job_id").eq(parent_job_id)}
        for _ in range(pages):
            r = t.query(**kw)
            for o in r.get("Items", []):
                arn = o.get("execution_arn")
                out.append({"job_id": cid, "run_id": o.get("run_id") or str(o.get("run_key", ""))[5:], "status": o.get("run_status") or o.get("orch_status"),
                            "requested_at": o.get("requested_at"), "execution_arn": arn, "console": sfn_url(arn) if arn else None})
            if not r.get("LastEvaluatedKey"):
                break
            kw["ExclusiveStartKey"] = r["LastEvaluatedKey"]
    return sorted(out, key=lambda x: str(x.get("requested_at") or ""))


# ------------------------------------------------------------------ thao tác (phiên operator, có SourceIdentity)

def _invoke_trigger(session, event: Dict[str, Any]) -> Dict[str, Any]:
    lam = session.client("lambda", region_name=D.REGION)
    r = lam.invoke(FunctionName=f"{D.PREFIX}-trigger", InvocationType="RequestResponse", Payload=json.dumps(event).encode())
    body = json.loads(r["Payload"].read() or b"{}")
    if r.get("FunctionError"):
        raise RuntimeError(f"trigger: {str(body)[:300]}")
    return body


def run_job(session, job_id: str, who: str, dry_run: bool = False) -> Dict[str, Any]:
    layer, name = check_job(job_id)
    if layer == "xfm":
        if dry_run:
            raise Refused("Transform không có chế độ chạy thử.")
        glue = session.client("glue", region_name=D.REGION)
        try:
            rid = glue.start_job_run(JobName=transform_job(name), Arguments={"--TRANSFORM": name})["JobRunId"]
        except glue.exceptions.EntityNotFoundException:
            raise Refused(f"Chưa có Glue job {transform_job(name)} trên AWS (hạ tầng chưa bật): không chạy được.") from None
        return {"ok": True, "job_id": job_id, "status": "STARTED", "run_id": rid, "glue_run_id": rid}
    out = _invoke_trigger(session, {"job_id": job_id, "dry_run": dry_run, "trigger": {"type": "app", "user": who}})
    if not out.get("ok", False):
        raise Refused(f"Trigger từ chối: {out.get('error') or out.get('reason') or 'không rõ lý do'}")
    if out.get("status") in ("SKIPPED", "DUPLICATE"):
        raise Refused(f"Không chạy: {out.get('reason') or out['status']}")
    return {k: out.get(k) for k in ("ok", "job_id", "status", "run_id", "glue_job", "execution_arn", "etl_release", "notes")}


def validate_job(session, job_id: str) -> Dict[str, Any]:
    layer, _ = check_job(job_id)
    if layer == "xfm":
        raise Refused("Transform không có bước kiểm cấu hình.")
    return _invoke_trigger(session, {"job_id": job_id, "action": "validate"})


def stop_run(session, read_session, job_id: str, run_id: str) -> Dict[str, Any]:
    layer, name = check_job(job_id)
    if not RUN_ID.match(run_id or ""):
        raise LookupError("Không có lần chạy này.")
    if layer == "xfm":
        if not GLUE_RUN.match(run_id):
            raise LookupError("Không có lần chạy này.")
        r = session.client("glue", region_name=D.REGION).batch_stop_job_run(JobName=transform_job(name), JobRunIds=[run_id])
        if r.get("Errors"):
            raise Refused(f"Glue không dừng được: {r['Errors'][0].get('ErrorDetail', {}).get('ErrorMessage', '')}")
        return {"ok": True, "job_id": job_id, "run_id": run_id, "status": "STOPPING"}
    _cfg, log_t = _layer_tables(layer)
    orch = read_session.resource("dynamodb", region_name=D.REGION).Table(log_t).get_item(
        Key={"job_name": name, "run_key": f"ORCH#{run_id}"}).get("Item")
    arn = (orch or {}).get("execution_arn")
    if not arn:
        raise Refused("Lần chạy này không có luồng điều phối để dừng (đã xong hoặc chạy ngoài trigger).")
    # Dừng execution: Step Functions huỷ Glue job đang chạy (.sync) và bước dọn khoá chạy (lease)
    session.client("stepfunctions", region_name=D.REGION).stop_execution(executionArn=arn, error="StoppedFromApp",
                                                                         cause="Dừng từ app FinGraph")
    return {"ok": True, "job_id": job_id, "run_id": run_id, "status": "STOPPING"}


def set_paused(session, job_id: str, paused: bool, who: str, reason: str = "", now: Optional[dt.datetime] = None) -> Dict[str, Any]:
    """Tạm dừng LỊCH của entry (schedule-sync gỡ EventBridge Schedule; trigger bỏ lần gọi theo lịch). Chạy tay vẫn được.
    Thuộc tính paused* do app sở hữu: config_sync (CI) không ghi đè, nên tạm dừng giữ qua các lần deploy."""
    layer, name = check_job(job_id)
    if layer == "xfm":
        raise Refused("Transform không có lịch trong bảng cấu hình.")
    cfg_t, _log = _layer_tables(layer)
    t = session.resource("dynamodb", region_name=D.REGION).Table(cfg_t)
    at = (now or dt.datetime.now(dt.timezone.utc)).isoformat(timespec="seconds")
    try:
        if paused:
            t.update_item(Key={"job_name": name}, ConditionExpression="attribute_exists(job_name)", ReturnValues="NONE",
                          UpdateExpression="SET paused = :t, paused_by = :b, paused_at = :a, paused_reason = :r",
                          ExpressionAttributeValues={":t": True, ":b": who, ":a": at, ":r": (reason or "")[:300]})
        else:
            t.update_item(Key={"job_name": name}, ConditionExpression="attribute_exists(job_name)", ReturnValues="NONE",
                          UpdateExpression="REMOVE paused, paused_by, paused_at, paused_reason")
    except Exception as e:  # noqa: BLE001
        if "ConditionalCheckFailed" in type(e).__name__ or "ConditionalCheckFailed" in str(e):
            raise LookupError("Không có job này.") from e
        raise
    return {"ok": True, "job_id": job_id, "paused": paused, "by": who, "at": at}


# ------------------------------------------------------------------ streaming: máy nguồn (Redpanda, ClickHouse, Grafana)

def kafka_instance(session, prefix: str = D.PREFIX) -> Optional[Dict[str, Any]]:
    """Máy Kafka tìm theo tag Name (spot bị thay thì mã máy đổi, tag giữ nguyên)."""
    ec2 = session.client("ec2", region_name=D.REGION)
    r = ec2.describe_instances(Filters=[{"Name": "tag:Name", "Values": [f"{prefix}-kafka"]},
                                        {"Name": "instance-state-name", "Values": ["pending", "running", "stopping", "stopped"]}])
    ins = [i for res in r.get("Reservations", []) for i in res.get("Instances", [])]
    ins.sort(key=lambda i: str(i.get("LaunchTime")), reverse=True)          # mới nhất trước,
    ins.sort(key=lambda i: i["State"]["Name"] != "running")                 # rồi máy đang chạy lên đầu (sort ổn định)
    if not ins:
        return None
    i = ins[0]
    return {"id": i["InstanceId"], "state": i["State"]["Name"], "ip": i.get("PrivateIpAddress"), "type": i.get("InstanceType"),
            "spot": i.get("InstanceLifecycle") == "spot", "since": str(i.get("LaunchTime") or "")}


def stream_command(session, instance_id: str, action: str, who: str) -> Dict[str, Any]:
    if action not in STREAM_ACTIONS:
        raise LookupError("Không có thao tác này.")
    ssm = session.client("ssm", region_name=D.REGION)
    r = ssm.send_command(InstanceIds=[instance_id], DocumentName="AWS-RunShellScript", TimeoutSeconds=120,
                         Comment=f"fingraph app: streaming {action} ({who})"[:100],
                         Parameters={"commands": [f"/opt/fingraph/bin/streaming.sh {action}"]})
    return {"ok": True, "command_id": r["Command"]["CommandId"], "action": action}


# Tình trạng luồng (chỉ đọc, không tham số): unit systemd, container, ClickHouse, consumer lag. Mỗi dòng một bản ghi TSV có nhãn.
STATE_UNITS = ("fingraph-cards-stream.service", "fingraph-kafka-sink.timer", "fingraph-kafka-sink.service",
               "fingraph-stream-iceberg.service", "fingraph-stream-dynamo.timer", "fingraph-stream-dynamo.service",
               "fingraph-corebank-sim.service")
_CH_SQL = (
    "SELECT 'CHMV', count() FROM system.tables WHERE database = 'rt' AND name = 'mv_kafka_card_events';"
    "SELECT 'CHT', name, engine, total_rows, total_bytes FROM system.tables WHERE database = 'rt' "
    "AND (engine LIKE '%MergeTree%' OR engine IN ('Kafka', 'MaterializedView', 'View', 'RefreshableMaterializedView')) ORDER BY name;"
    "SELECT 'CHE', toString(max(event_ts)), toString(max(ingested_at)), countIf(ingested_at > now() - INTERVAL 5 MINUTE), "
    "countIf(ingested_at > now() - INTERVAL 1 HOUR), "
    "toInt64(ifNotFinite(quantileIf(0.95)(dateDiff('millisecond', toDateTime64(event_ts, 3), ingested_at), "
    "ingested_at > now() - INTERVAL 15 MINUTE), -1)) "
    "FROM rt.card_events;"
    "SELECT 'CHA', rule, severity, count(), toString(max(created_at)) FROM rt.card_alerts "
    "WHERE created_at > now() - INTERVAL 24 HOUR GROUP BY rule, severity ORDER BY 4 DESC;"
    "SELECT 'CHR', toString(created_at), rule, severity, cc_num_masked, amt, merchant FROM rt.card_alerts "
    "ORDER BY created_at DESC LIMIT 10"
)
STATE_SCRIPT = (
    "echo \"FLAG $([ -f /data/streaming/ENABLED ] && echo on || echo off) $(cat /data/streaming/ENABLED 2>/dev/null)\"; "
    f"for u in {' '.join(STATE_UNITS)}; do "
    "e=$(systemctl is-enabled \"$u\" 2>/dev/null); a=$(systemctl is-active \"$u\" 2>/dev/null); "
    "t=$(systemctl show -p ActiveEnterTimestamp --value \"$u\" 2>/dev/null | tr ' ' '_'); "
    "printf 'UNIT\\t%s\\t%s\\t%s\\t%s\\n' \"$u\" \"${e:-missing}\" \"${a:-unknown}\" \"$t\"; done; "
    "docker ps -a --format 'CTR\t{{.Names}}\t{{.State}}\t{{.Status}}' 2>/dev/null; "
    f"docker exec fingraph-clickhouse-1 clickhouse-client --multiquery --format TSV -q \"{_CH_SQL}\" 2>&1 | sed 's/^Code:/CHERR\tCode:/'; "
    "for g in $(/opt/fingraph/bin/rpk group list 2>/dev/null | awk 'NR>1{print $2}'); do "
    "/opt/fingraph/bin/rpk group describe \"$g\" 2>/dev/null | awk -v g=\"$g\" '/^STATE/{s=$2} /^TOTAL-LAG/{l=$2} "
    "END{printf \"LAG\\t%s\\t%s\\t%s\\n\", g, s, l}'; done"
)
UNIT_LABELS = {
    "fingraph-cards-stream.service": "Producer giao dịch thẻ → Redpanda",
    "fingraph-kafka-sink.timer": "kafka-sink: lịch 5 phút (Kafka → landing lake)",
    "fingraph-kafka-sink.service": "kafka-sink: lô đang chạy",
    "fingraph-stream-iceberg.service": "Kafka → Iceberg staging (stg_stream.card_events)",
    "fingraph-stream-dynamo.timer": "Iceberg → DynamoDB: lịch 1 phút",
    "fingraph-stream-dynamo.service": "Iceberg → DynamoDB: lô đang chạy",
    "fingraph-corebank-sim.service": "Mô phỏng corebank (Postgres)",
}


def _int(v: str) -> Optional[int]:
    try:
        return int(float(v))
    except (TypeError, ValueError):
        return None


def parse_stream_state(output: str) -> Dict[str, Any]:
    """Thuần. Kết quả STATE_SCRIPT -> job nào đang bật, container, ClickHouse (bảng, độ tươi, cảnh báo), lag từng group."""
    out: Dict[str, Any] = {"flag": None, "flag_since": None, "units": [], "containers": [], "groups": [],
                           "clickhouse": {"ingest_on": None, "tables": [], "events": None, "alerts_24h": [], "recent": [], "error": None}}
    ch = out["clickhouse"]
    for line in (output or "").splitlines():
        if line.startswith("FLAG "):
            p = line.split(" ", 2)
            out["flag"] = p[1] == "on" if len(p) > 1 else None
            out["flag_since"] = (p[2].strip() or None) if len(p) > 2 else None
            continue
        p = line.split("\t")
        tag = p[0]
        if tag == "UNIT" and len(p) >= 4:
            name, en, act = p[1], p[2], p[3]
            since = p[4].replace("_", " ").strip() if len(p) > 4 else ""
            if en in ("missing", "not-found") and act in ("inactive", "unknown"):
                continue            # unit chưa cài trên máy này
            timer = name.endswith(".timer")
            out["units"].append({"unit": name, "label": UNIT_LABELS.get(name, name), "enabled": en, "active": act,
                                 "on": act == "active" or (act in ("activating", "reloading")),
                                 "kind": "timer" if timer else "service", "since": since if act == "active" and since and since != "n/a" else None})
        elif tag == "CTR" and len(p) >= 4:
            out["containers"].append({"name": p[1], "state": p[2], "status": p[3], "on": p[2] == "running"})
        elif tag == "LAG" and len(p) >= 4:
            out["groups"].append({"group": p[1], "state": p[2] or None, "lag": _int(p[3])})
        elif tag == "CHMV" and len(p) >= 2:
            ch["ingest_on"] = _int(p[1]) == 1
        elif tag == "CHT" and len(p) >= 5:
            ch["tables"].append({"name": p[1], "engine": p[2], "rows": _int(p[3]), "bytes": _int(p[4])})
        elif tag == "CHE" and len(p) >= 6:
            z = lambda v: None if not v or v.startswith("1970-01-01") else v  # noqa: E731  (bảng rỗng: max() = 1970)
            ch["events"] = {"last_event_ts": z(p[1]), "last_ingested_at": z(p[2]), "rows_5m": _int(p[3]), "rows_1h": _int(p[4]),
                            "p95_latency_ms": _int(p[5]) if (_int(p[5]) or -1) >= 0 else None}
        elif tag == "CHA" and len(p) >= 5:
            ch["alerts_24h"].append({"rule": p[1], "severity": p[2], "count": _int(p[3]), "last_at": p[4]})
        elif tag == "CHR" and len(p) >= 7:
            ch["recent"].append({"created_at": p[1], "rule": p[2], "severity": p[3], "card": p[4], "amt": PF._f(p[5]), "merchant": p[6]})
        elif tag == "CHERR":
            ch["error"] = "\t".join(p[1:])[:300]
    ch["available"] = ch["ingest_on"] is not None
    return out


def run_script(session, instance_id: str, script: str, comment: str, wait_s: float = 25, sleep=time.sleep) -> str:
    """Gửi một lệnh cố định (app dựng, tham số đã kiểm) qua SSM, chờ xong, trả stdout."""
    ssm = session.client("ssm", region_name=D.REGION)
    cid = ssm.send_command(InstanceIds=[instance_id], DocumentName="AWS-RunShellScript", TimeoutSeconds=60,
                           Comment=comment[:100], Parameters={"commands": [script]})["Command"]["CommandId"]
    t0, gap = time.monotonic(), 0.5
    while True:
        sleep(gap)
        r = command_result(session, instance_id, cid)
        if r["done"]:
            break
        if time.monotonic() - t0 > wait_s:
            raise TimeoutError("Máy Kafka chưa trả lời lệnh (SSM).")
        gap = min(2.0, gap * 1.5)
    if r["status"] != "Success" and not r["output"]:
        raise RuntimeError(f"Lệnh trên máy Kafka lỗi: {r['status']} {r['error'][:200]}")
    return r["output"]


def stream_state(session, instance_id: str, wait_s: float = 25, sleep=time.sleep) -> Dict[str, Any]:
    """Gửi STATE_SCRIPT qua SSM rồi chờ kết quả (thường 2-4 giây)."""
    return parse_stream_state(run_script(session, instance_id, STATE_SCRIPT, "fingraph app: tinh trang streaming (chi doc)", wait_s, sleep))


def usage_command(session, instance_id: str, script: str, who: str) -> Dict[str, Any]:
    """Đo CPU từng job streaming (monitor.USAGE_SCRIPT, lệnh cố định, chỉ đọc /sys/fs/cgroup + docker ps)."""
    ssm = session.client("ssm", region_name=D.REGION)
    r = ssm.send_command(InstanceIds=[instance_id], DocumentName="AWS-RunShellScript", TimeoutSeconds=120,
                         Comment=f"fingraph app: do CPU streaming ({who})"[:100], Parameters={"commands": [script]})
    return {"ok": True, "command_id": r["Command"]["CommandId"]}


def command_result(session, instance_id: str, command_id: str) -> Dict[str, Any]:
    if not COMMAND_ID.match(command_id or ""):
        raise LookupError("Không có lệnh này.")
    ssm = session.client("ssm", region_name=D.REGION)
    try:
        r = ssm.get_command_invocation(CommandId=command_id, InstanceId=instance_id)
    except Exception as e:  # noqa: BLE001  (vừa gửi, SSM chưa có bản ghi)
        if "InvocationDoesNotExist" in type(e).__name__ or "InvocationDoesNotExist" in str(e):
            return {"status": "Pending", "done": False, "output": "", "error": ""}
        raise
    st = r.get("Status")
    return {"status": st, "done": st not in ("Pending", "InProgress", "Delayed"),
            "output": (r.get("StandardOutputContent") or "")[-6000:], "error": (r.get("StandardErrorContent") or "")[-2000:]}


# ------------------------------------------------------------------ AWS Console từ app (federation, 1 giờ)

FEDERATION = "https://signin.aws.amazon.com/federation"


def console_url(creds: Dict[str, str], issuer: str, destination: str = "", opener=urllib.request.urlopen) -> str:
    # 12-27: glue/home#/v2/etl-configuration/jobs tra 404; danh sach job nam o Glue Studio (cung kieu link monitor.links)
    dest = destination or f"https://{D.REGION}.console.aws.amazon.com/gluestudio/home?region={D.REGION}#/jobs"
    sess = json.dumps({"sessionId": creds["AccessKeyId"], "sessionKey": creds["SecretAccessKey"], "sessionToken": creds["SessionToken"]})
    with opener(f"{FEDERATION}?Action=getSigninToken&Session={urllib.parse.quote(sess)}", timeout=10) as r:
        token = json.loads(r.read())["SigninToken"]
    return f"{FEDERATION}?" + urllib.parse.urlencode({"Action": "login", "Issuer": issuer, "Destination": dest, "SigninToken": token})


# ------------------------------------------------------------------ sửa entry YAML (hotfix) / đồng bộ lại từ main

def config_item(session, job_id: str) -> Tuple[str, str, Any, Dict[str, Any]]:
    layer, name = check_job(job_id)
    if layer == "xfm":
        raise Refused("Transform không có entry YAML: sửa code trong transforms/ qua pull request.")
    table = session.resource("dynamodb", region_name=D.REGION).Table(_layer_tables(layer)[0])
    item = table.get_item(Key={"job_name": name}, ConsistentRead=True).get("Item")
    if not item:
        raise LookupError("Không có job này.")
    return layer, name, table, item
