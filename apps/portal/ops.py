"""Số liệu cho trang Vận hành hệ thống: lịch sử đọc bảng `ops.*` trong lake, hiện trạng hỏi AWS bằng role chỉ đọc."""

from __future__ import annotations

import datetime as dt
import os
from typing import Any, Dict, Iterable, List, Optional

LAYERS = {"source": "Nguồn", "silver": "Silver", "gold": "Gold", "pretrain": "Huấn luyện", "ontology": "Đồ thị tri thức",
          "ops": "Vận hành", "other": "Khác"}
MIN_WORKERS = 2                                          # Glue Spark không cho thấp hơn


def _days(n: int) -> int:
    return max(1, min(int(n), 400))


# ------------------------------------------------------------------ SQL trên lake

def sql_jobs_daily(days: int) -> str:
    return (f"SELECT CAST(date(started_at) AS varchar) AS day, layer, count(*) AS runs, count_if(state <> 'SUCCEEDED') AS failed, "
            f"sum(usd_est) AS usd FROM ops.job_run WHERE started_at >= current_date - INTERVAL '{_days(days)}' DAY "
            f"GROUP BY 1, 2 ORDER BY 1")


def sql_failures(days: int) -> str:
    return (f"SELECT CAST(started_at AS varchar) AS started_at, layer, entry, state, seconds, error FROM ops.job_run "
            f"WHERE state <> 'SUCCEEDED' AND started_at >= current_date - INTERVAL '{_days(days)}' DAY "
            f"ORDER BY started_at DESC LIMIT 100")


def sql_job_cost(days: int) -> str:
    """Bảng khối lượng × thời gian × chi phí của từng job: chỉ tính lần chạy thành công."""
    return (f"SELECT layer, entry, count(*) AS runs, approx_percentile(seconds, 0.5) AS p50_s, approx_percentile(seconds, 0.95) AS p95_s, "
            f"sum(records) AS records, sum(dpu_hours) AS dpu_hours, sum(usd_est) AS usd, max_by(seconds, started_at) AS last_s "
            f"FROM ops.job_run WHERE state = 'SUCCEEDED' AND started_at >= current_date - INTERVAL '{_days(days)}' DAY "
            f"GROUP BY 1, 2 ORDER BY usd DESC, p50_s DESC LIMIT 200")


def sql_spark(days: int) -> str:
    return (f"SELECT glue_job, entry, count(*) AS runs, max_by(workers, started_at) AS workers, "
            f"max_by(worker_type, started_at) AS worker_type, avg(cpu_avg) AS cpu_avg, max(cpu_max) AS cpu_max, "
            f"max(heap_max) AS heap_max, sum(coalesce(tasks_failed, 0)) AS tasks_failed, avg(read_gb) AS read_gb, "
            f"avg(write_gb) AS write_gb, avg(seconds) AS seconds FROM ops.spark_usage "
            f"WHERE started_at >= current_date - INTERVAL '{_days(days)}' DAY GROUP BY 1, 2 ORDER BY seconds DESC LIMIT 200")


def sql_cost(days: int) -> str:
    return (f"SELECT CAST(usage_date AS varchar) AS day, component, sum(cost_usd) AS usd FROM ops.cost_daily "
            f"WHERE usage_date >= current_date - INTERVAL '{_days(days)}' DAY GROUP BY 1, 2 ORDER BY 1")


SQL_COST_MONTH = ("SELECT CAST(date_trunc('month', usage_date) AS varchar) AS month, sum(cost_usd) AS usd, "
                  "CAST(max(usage_date) AS varchar) AS last_day FROM ops.cost_daily GROUP BY 1 ORDER BY 1 DESC LIMIT 13")
SQL_COST_RESOURCE = ("SELECT component, service, usage_type, resource_id, sum(cost_usd) AS usd FROM ops.cost_daily "
                     "WHERE usage_date >= date_trunc('month', current_date) GROUP BY 1, 2, 3, 4 HAVING sum(cost_usd) >= 0.01 "
                     "ORDER BY usd DESC LIMIT 100")
SQL_TABLES = ("SELECT db, table_name, rows, data_files, delete_files, size_mb, snapshots, CAST(last_write AS varchar) AS last_write, "
              "rows - lag(rows) OVER (PARTITION BY db, table_name ORDER BY snapshot_date) AS rows_delta, "
              "row_number() OVER (PARTITION BY db, table_name ORDER BY snapshot_date DESC) AS rn, "
              "CAST(snapshot_date AS varchar) AS snapshot_date FROM ops.table_health "
              "WHERE snapshot_date >= current_date - INTERVAL '14' DAY")
SQL_TABLES = f"SELECT * FROM ({SQL_TABLES}) WHERE rn = 1 ORDER BY db, table_name"


# ------------------------------------------------------------------ đọc số liệu thành kết luận

def spark_verdict(r: Dict[str, Any]) -> str:
    """Cấp dư hay thiếu máy: chỉ là gợi ý theo CPU, bộ nhớ và task lỗi của các lần chạy gần đây."""
    heap, cpu = float(r.get("heap_max") or 0), float(r.get("cpu_avg") or 0)
    workers, failed = int(float(r.get("workers") or 0)), int(float(r.get("tasks_failed") or 0))
    if heap >= 0.9 or failed > 0:
        return "Thiếu: nên tăng worker hoặc cỡ máy"
    if cpu >= 0.8:
        return "CPU kín: tăng worker sẽ nhanh hơn"
    if cpu < 0.3 and heap < 0.5:
        return "Dư: có thể giảm worker" if workers > MIN_WORKERS else "Nhẹ, đã ở cỡ nhỏ nhất"
    return "Vừa"


def table_flag(r: Dict[str, Any]) -> str:
    files, mb = float(r.get("data_files") or 0), float(r.get("size_mb") or 0)
    out = []
    if files >= 50 and mb / files < 8:
        out.append("nhiều file nhỏ")
    if float(r.get("delete_files") or 0) >= 10:
        out.append("cần gộp delete file")
    if float(r.get("rows") or 0) == 0:
        out.append("bảng rỗng")
    return ", ".join(out) or "ổn"


def forecast(spent: float, last_day: dt.date) -> float:
    """Ước tính cả tháng theo nhịp hiện tại. Ngày cuối có thể chưa đủ số liệu vì AWS báo chi phí trễ."""
    nxt = (last_day.replace(day=28) + dt.timedelta(days=4)).replace(day=1)
    return spent / last_day.day * (nxt - dt.timedelta(days=1)).day


def budget_usd() -> float:
    return float(os.environ.get("FINGRAPH_BUDGET_USD", "80"))


# ------------------------------------------------------------------ hiện trạng (AWS API, role chỉ đọc)

def machines(session, prefix: str) -> List[Dict[str, Any]]:
    r = session.client("ec2").describe_instances(Filters=[
        {"Name": "tag:Name", "Values": [f"{prefix}-*"]}, {"Name": "instance-state-name", "Values": ["pending", "running", "stopping", "stopped"]}])
    out = []
    for i in (x for y in r["Reservations"] for x in y["Instances"]):
        name = next((t["Value"] for t in i.get("Tags", []) if t["Key"] == "Name"), i["InstanceId"])
        out.append({"name": name.removeprefix(prefix + "-"), "state": i["State"]["Name"], "type": i["InstanceType"],
                    "id": i["InstanceId"], "since": i["LaunchTime"], "spot": i.get("InstanceLifecycle") == "spot"})
    return sorted(out, key=lambda x: x["name"])


def machine_cpu(session, ids: Iterable[str], hours: int = 24) -> Dict[str, List[Dict[str, Any]]]:
    ids = list(ids)
    if not ids:
        return {}
    now = dt.datetime.now(dt.timezone.utc)
    r = session.client("cloudwatch").get_metric_data(
        MetricDataQueries=[{"Id": f"c{n}", "MetricStat": {"Metric": {
            "Namespace": "AWS/EC2", "MetricName": "CPUUtilization", "Dimensions": [{"Name": "InstanceId", "Value": i}]},
            "Period": 900, "Stat": "Average"}} for n, i in enumerate(ids)],
        StartTime=now - dt.timedelta(hours=hours), EndTime=now, ScanBy="TimestampAscending")["MetricDataResults"]
    return {ids[int(x["Id"][1:])]: [{"t": t, "cpu": v} for t, v in zip(x["Timestamps"], x["Values"])] for x in r}


def alarms(session, prefix: str) -> List[Dict[str, Any]]:
    r = session.client("cloudwatch").describe_alarms(AlarmNamePrefix=prefix)["MetricAlarms"]
    return [{"name": a["AlarmName"].removeprefix(prefix + "-"), "state": a["StateValue"], "since": a.get("StateUpdatedTimestamp")}
            for a in r]


def recent_runs(session, prefix: str, per_job: int = 5, now: Optional[dt.datetime] = None) -> List[Dict[str, Any]]:
    """Lần chạy Glue trong 24 giờ qua và đang chạy (bảng ops.job_run chỉ cập nhật mỗi ngày một lần)."""
    glue, now = session.client("glue"), now or dt.datetime.now(dt.timezone.utc)
    names = [n for p in glue.get_paginator("list_jobs").paginate() for n in p["JobNames"] if n.startswith(prefix)]
    out = []
    for n in names:
        for r in glue.get_job_runs(JobName=n, MaxResults=per_job).get("JobRuns", []):
            if r["JobRunState"] in ("RUNNING", "STARTING", "WAITING") or now - r["StartedOn"] < dt.timedelta(days=1):
                a = r.get("Arguments") or {}
                out.append({"entry": a.get("--TRANSFORM") or a.get("--JOB_NAME") or n.removeprefix(prefix + "-"),
                            "state": r["JobRunState"], "started_at": r["StartedOn"], "seconds": r.get("ExecutionTime"),
                            "workers": r.get("NumberOfWorkers"), "error": (r.get("ErrorMessage") or "")[:160]})
    return sorted(out, key=lambda x: x["started_at"], reverse=True)
