"""Gom số liệu vận hành vào database `ops` (Iceberg), mỗi ngày một lần: job_run, spark_usage, cost_daily, table_health.

Nguồn: lịch sử Glue + nhật ký job DynamoDB, CloudWatch (chỉ giữ phút trong 15 ngày), CUR 2.0 trên S3, metadata Iceberg.
Chạy lại bao nhiêu lần cũng ra cùng kết quả (MERGE theo khoá; cost_daily dựng lại từ CUR). Một phần lỗi không làm mất phần khác.
"""

from __future__ import annotations

import datetime as dt
import re
from typing import Any, Dict, Iterable, List, Optional, Tuple

CATALOG = "glue_catalog"
USD_PER_DPU_HOUR = 0.44
DEFAULT_PREFIX = "fingraph-dev"

SCHEMAS = {
    "job_run": ("run_id string, engine string, layer string, entry string, glue_job string, state string, "
                "started_at timestamp, ended_at timestamp, seconds double, workers int, worker_type string, dpu_hours double, "
                "usd_est double, records bigint, bytes bigint, error string, etl_release string"),
    "spark_usage": ("run_id string, glue_job string, entry string, started_at timestamp, seconds double, workers int, "
                    "worker_type string, cpu_avg double, cpu_max double, heap_max double, driver_heap_max double, read_gb double, "
                    "write_gb double, tasks_ok bigint, tasks_failed bigint, points int"),
    "cost_daily": ("usage_date date, component string, service string, usage_type string, resource_id string, item_type string, "
                   "usage_amount double, cost_usd double"),
    "table_health": ("snapshot_date date, db string, table_name string, rows bigint, data_files bigint, delete_files bigint, "
                     "size_mb double, snapshots bigint, last_write timestamp"),
}
KEYS = {"job_run": ("run_id",), "spark_usage": ("run_id",), "table_health": ("snapshot_date", "db", "table_name")}
TERMINAL = {"SUCCEEDED", "FAILED", "TIMEOUT", "STOPPED", "ERROR"}


def _f(v: Any) -> float:
    try:
        return float(v)
    except (TypeError, ValueError):
        return 0.0


def _ts(v: Any) -> Optional[dt.datetime]:
    """datetime có múi giờ / chuỗi ISO -> datetime UTC không múi giờ (Spark chạy UTC)."""
    if not v:
        return None
    t = v if isinstance(v, dt.datetime) else dt.datetime.fromisoformat(str(v).replace("Z", "+00:00"))
    return t.astimezone(dt.timezone.utc).replace(tzinfo=None) if t.tzinfo else t


# ------------------------------------------------------------------ job_run

def log_index(items: Iterable[Dict[str, Any]], layer: str) -> Dict[str, Dict[str, Any]]:
    """run_id -> dòng RUN# của nhật ký job (src-job-log / slv-job-log)."""
    out = {}
    for i in items:
        if not str(i.get("run_key", "")).startswith("RUN#") or not i.get("run_id"):
            continue
        m = i.get("metrics") or {}
        out[str(i["run_id"])] = {
            "layer": layer, "entry": i.get("job_name", ""), "status": i.get("status", ""), "started_at": _ts(i.get("started_at")),
            "ended_at": _ts(i.get("ended_at")), "seconds": _f(i.get("duration_seconds")),
            "records": int(_f(i.get("records_written")) if layer == "source" else _f(m.get("rows_out"))),
            "bytes": int(_f(i.get("bytes_written"))), "error": str(i.get("err") or "")[:300]}
    return out


def layer_of(glue_job: str) -> str:
    for key, name in (("-src-", "source"), ("-slv-", "silver"), ("-gold-", "gold"), ("-pretrain-", "pretrain"),
                      ("-onto-", "ontology"), ("-ops-", "ops")):
        if key in glue_job:
            return name
    return "other"


def job_rows(glue_runs: Iterable[Dict[str, Any]], logs: Dict[str, Dict[str, Any]]) -> List[Tuple]:
    """Một dòng mỗi lần chạy Glue (kèm số bản ghi từ nhật ký), cộng các lần chạy ngoài Glue (kafka-sink trên máy nguồn)."""
    rows, matched = [], set()
    for r in glue_runs:
        state = r.get("JobRunState", "")
        if state not in TERMINAL:
            continue                                    # đang chạy: lần gom sau ghi, khi đã có kết quả
        a, sec = r.get("Arguments") or {}, _f(r.get("ExecutionTime"))
        log = logs.get(a.get("--RUN_ID", ""), {})
        if log:
            matched.add(a["--RUN_ID"])
        dpu_h = (_f(r["DPUSeconds"]) if r.get("DPUSeconds") else _f(r.get("MaxCapacity")) * sec) / 3600
        rows.append((r["Id"], "glue", layer_of(r["JobName"]), a.get("--TRANSFORM") or a.get("--JOB_NAME") or r["JobName"],
                     r["JobName"], state, _ts(r.get("StartedOn")), _ts(r.get("CompletedOn")), sec,
                     int(r.get("NumberOfWorkers") or 0), r.get("WorkerType") or "", dpu_h, dpu_h * USD_PER_DPU_HOUR,
                     log.get("records"), log.get("bytes"), (r.get("ErrorMessage") or log.get("error") or "")[:300],
                     a.get("--ETL_RELEASE", "")[:40]))
    for rid, log in logs.items():
        if rid in matched or log["status"] not in ("SUCCESS", "FAILED", "PARTIAL", "NO_DATA"):
            continue
        state = "FAILED" if log["status"] == "FAILED" else "SUCCEEDED"
        rows.append((rid, "host", log["layer"], log["entry"], "", state, log["started_at"], log["ended_at"], log["seconds"],
                     0, "", 0.0, 0.0, log["records"], log["bytes"], log["error"], ""))
    return rows


# ------------------------------------------------------------------ spark_usage

METRICS = (("cpu_avg", "glue.ALL.system.cpuSystemLoad", "gauge", "Average"),
           ("cpu_max", "glue.ALL.system.cpuSystemLoad", "gauge", "Maximum"),
           ("heap_max", "glue.ALL.jvm.heap.usage", "gauge", "Maximum"),
           ("driver_heap_max", "glue.driver.jvm.heap.usage", "gauge", "Maximum"),
           ("read_gb", "glue.ALL.s3.filesystem.read_bytes", "gauge", "Sum"),
           ("write_gb", "glue.ALL.s3.filesystem.write_bytes", "gauge", "Sum"),
           ("tasks_ok", "glue.driver.aggregate.numCompletedTasks", "count", "Sum"),
           ("tasks_failed", "glue.driver.aggregate.numFailedTasks", "count", "Sum"))


def metric_job_name(run: Dict[str, Any]) -> str:
    """Chiều JobName của metric là tham số --JOB_NAME nếu có (src / slv), không thì tên Glue job."""
    return (run.get("Arguments") or {}).get("--JOB_NAME") or run["JobName"]


def metric_period(started: dt.datetime, now: dt.datetime) -> int:
    """CloudWatch giữ 1 phút trong 15 ngày, 5 phút trong 63 ngày, 1 giờ trong 455 ngày."""
    age = (now - started).days
    return 60 if age < 15 else 300 if age < 63 else 3600


def combine(stat: str, values: List[float]) -> float:
    return max(values) if stat == "Maximum" else sum(values) if stat == "Sum" else sum(values) / len(values)


def usage_row(run: Dict[str, Any], series: Dict[str, List[float]]) -> Optional[Tuple]:
    if not any(series.values()):
        return None
    v = {n: combine(s, series[n]) if series.get(n) else None for n, _, _, s in METRICS}
    a = run.get("Arguments") or {}
    gb = lambda x: None if x is None else x / 1e9                                       # noqa: E731
    whole = lambda x: None if x is None else int(x)                                     # noqa: E731
    return (run["Id"], run["JobName"], a.get("--TRANSFORM") or a.get("--JOB_NAME") or run["JobName"], _ts(run["StartedOn"]),
            _f(run.get("ExecutionTime")), int(run.get("NumberOfWorkers") or 0), run.get("WorkerType") or "", v["cpu_avg"],
            v["cpu_max"], v["heap_max"], v["driver_heap_max"], gb(v["read_gb"]), gb(v["write_gb"]), whole(v["tasks_ok"]),
            whole(v["tasks_failed"]), max(len(x) for x in series.values()))


def fetch_usage(cw, run: Dict[str, Any], now: dt.datetime) -> Optional[Tuple]:
    start = run["StartedOn"].astimezone(dt.timezone.utc)
    period = metric_period(start, now)
    floor = dt.datetime.fromtimestamp(int(start.timestamp()) // period * period, dt.timezone.utc)
    dims = [{"Name": "JobName", "Value": metric_job_name(run)}, {"Name": "JobRunId", "Value": run["Id"]}]
    res = cw.get_metric_data(
        MetricDataQueries=[{"Id": f"m{i}", "MetricStat": {
            "Metric": {"Namespace": "Glue", "MetricName": m, "Dimensions": dims + [{"Name": "Type", "Value": t}]},
            "Period": period, "Stat": s}} for i, (_, m, t, s) in enumerate(METRICS)],
        StartTime=floor, EndTime=run["CompletedOn"] + dt.timedelta(seconds=max(period, 180)))["MetricDataResults"]
    by = {r["Id"]: r["Values"] for r in res}
    return usage_row(run, {n: by.get(f"m{i}", []) for i, (n, *_ ) in enumerate(METRICS)})


# ------------------------------------------------------------------ cost_daily

def component(service: str, usage_type: str, item_type: str = "Usage") -> str:
    """Dòng hoá đơn -> thành phần của hệ thống. Model Bedrock tính qua Marketplace nên mã dịch vụ là chuỗi ngẫu nhiên."""
    u = usage_type or ""
    if "TokenCount" in u or "Bedrock" in service:
        return "Trợ lý AI"
    if service == "AWSGlue":
        return "Job Glue"
    if service == "AmazonEC2":
        if "t4g." in u:
            return "Máy portal"
        if "SpotUsage" in u or "t3." in u:
            return "Máy nguồn (Kafka)"
        return "Ổ đĩa EC2" if "EBS" in u else "Mạng"
    return {"AmazonVPC": "Mạng", "AWSDataTransfer": "Mạng", "AmazonNeptune": "Neptune", "AmazonS3": "Lưu trữ S3",
            "AmazonAthena": "Truy vấn Athena", "AWSSecretsManager": "Secrets Manager", "awskms": "Secrets Manager",
            "AmazonDynamoDB": "DynamoDB", "AmazonCloudWatch": "CloudWatch", "AmazonCloudFront": "Cổng đăng nhập",
            "AmazonCognito": "Cổng đăng nhập", "AWSLambda": "Lambda"}.get(service, "Khác")


# ------------------------------------------------------------------ chạy trên Glue

def ident(x: str) -> str:
    if not re.match(r"^[a-z0-9_]+$", x):
        raise ValueError(f"ten khong hop le: {x!r}")
    return x


def upsert(spark, db: str, table: str, rows: List[Tuple]) -> int:
    fq = f"{CATALOG}.{ident(db)}.{ident(table)}"
    spark.sql(f"CREATE TABLE IF NOT EXISTS {fq} ({SCHEMAS[table]}) USING iceberg TBLPROPERTIES ('format-version'='2')")
    if rows:
        spark.createDataFrame(rows, SCHEMAS[table]).dropDuplicates(list(KEYS[table])).createOrReplaceTempView(f"new_{table}")
        on = " AND ".join(f"t.{k} = s.{k}" for k in KEYS[table])
        spark.sql(f"MERGE INTO {fq} t USING new_{table} s ON {on} WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *")
    return len(rows)


def scan(table) -> Iterable[Dict[str, Any]]:
    kw: Dict[str, Any] = {}
    while True:
        r = table.scan(**kw)
        yield from r["Items"]
        if "LastEvaluatedKey" not in r:
            return
        kw["ExclusiveStartKey"] = r["LastEvaluatedKey"]


def collect_jobs(spark, db: str, prefix: str) -> Tuple[int, List[Dict[str, Any]]]:
    import boto3

    glue, ddb = boto3.client("glue"), boto3.resource("dynamodb")
    logs = {**log_index(scan(ddb.Table(f"{prefix}-src-job-log")), "source"),
            **log_index(scan(ddb.Table(f"{prefix}-slv-job-log")), "silver")}
    names = [n for p in glue.get_paginator("list_jobs").paginate() for n in p["JobNames"] if n.startswith(prefix)]
    runs = [r for n in names for p in glue.get_paginator("get_job_runs").paginate(JobName=n) for r in p["JobRuns"]]
    return upsert(spark, db, "job_run", job_rows(runs, logs)), runs


def collect_spark(spark, db: str, runs: List[Dict[str, Any]], log=print) -> int:
    import boto3

    upsert(spark, db, "spark_usage", [])
    have = {r["run_id"] for r in spark.sql(f"SELECT run_id FROM {CATALOG}.{ident(db)}.spark_usage").collect()}
    cw, now, out, errors = boto3.client("cloudwatch"), dt.datetime.now(dt.timezone.utc), [], 0
    for r in runs:
        if r["Id"] in have or r.get("JobRunState") not in TERMINAL or not r.get("WorkerType") or not r.get("CompletedOn"):
            continue                                    # Python Shell không có WorkerType và không có chỉ số Spark
        try:
            row = fetch_usage(cw, r, now)
            if row:
                out.append(row)
        except Exception as e:  # noqa: BLE001  (một lần chạy lỗi không chặn các lần khác; lần gom sau thử lại)
            errors += 1
            log(f"[ops] spark_usage {r['Id']}: {type(e).__name__}: {str(e)[:120]}")
    if errors and not out:
        raise RuntimeError(f"khong doc duoc chi so Spark nao ({errors} loi)")
    return upsert(spark, db, "spark_usage", out)


def collect_cost(spark, db: str, df) -> int:
    from pyspark.sql import functions as F

    # Phân loại ở driver rồi join: UDF gọi component() lỗi trên Glue, vì etl.zip chỉ nằm trên sys.path của driver
    svc, use = F.coalesce("line_item_product_code", F.lit("")), F.coalesce("line_item_usage_type", F.lit(""))
    pairs = df.select(svc.alias("service"), use.alias("usage_type")).distinct().collect()
    comp = spark.createDataFrame([(r.service, r.usage_type, component(r.service, r.usage_type)) for r in pairs],
                                 "service string, usage_type string, component string")
    out = (df.select(F.to_date("line_item_usage_start_date").alias("usage_date"),
                     svc.alias("service"), use.alias("usage_type"),
                     F.coalesce("line_item_resource_id", F.lit("")).alias("resource_id"),
                     F.col("line_item_line_item_type").alias("item_type"),
                     F.col("line_item_usage_amount").cast("double").alias("usage_amount"),
                     F.col("line_item_unblended_cost").cast("double").alias("cost_usd"))
           .join(F.broadcast(comp), ["service", "usage_type"])
           .groupBy("usage_date", "component", "service", "usage_type", "resource_id", "item_type")
           .agg(F.sum("usage_amount").alias("usage_amount"), F.sum("cost_usd").alias("cost_usd")))
    fq = f"{CATALOG}.{ident(db)}.cost_daily"
    spark.sql(f"CREATE TABLE IF NOT EXISTS {fq} ({SCHEMAS['cost_daily']}) USING iceberg TBLPROPERTIES ('format-version'='2')")
    out.coalesce(1).writeTo(fq).overwrite(F.lit(True))          # AWS sửa lại hoá đơn các ngày trước: luôn dựng lại từ CUR
    return spark.table(fq).count()


def collect_tables(spark, db: str, databases: List[str], log=print) -> int:
    """Chỉ đọc metadata Iceberg (không quét dữ liệu): nhanh và gần như miễn phí."""
    from transforms.ops.iceberg_maintenance import iceberg_tables

    today, rows, skipped = dt.datetime.now(dt.timezone.utc).date(), [], 0
    for d in databases:
        for t in iceberg_tables(spark, d):
            fq = f"{CATALOG}.{ident(d)}.{ident(t)}"
            try:
                f = spark.sql(f"SELECT sum(CASE WHEN content = 0 THEN record_count END) AS n, "
                              f"count_if(content = 0) AS f, count_if(content <> 0) AS d, sum(file_size_in_bytes) AS b "
                              f"FROM {fq}.files").collect()[0]
                s = spark.sql(f"SELECT count(*) AS n, max(committed_at) AS t FROM {fq}.snapshots").collect()[0]
            except Exception as e:  # noqa: BLE001  (không phải Iceberg / không có quyền)
                skipped += 1
                log(f"[ops] bo qua {d}.{t}: {type(e).__name__}: {str(e)[:120]}")
                continue
            rows.append((today, d, t, int(f["n"] or 0), int(f["f"]), int(f["d"]), float(f["b"] or 0) / 2**20, int(s["n"]), s["t"]))
    if skipped and not rows:
        raise RuntimeError(f"khong doc duoc bang nao trong {databases}")
    return upsert(spark, db, "table_health", rows)


def run(spark, args: Dict[str, str]) -> Dict[str, Any]:
    db, prefix = args.get("OPS_DB", "ops"), args.get("NAME_PREFIX", DEFAULT_PREFIX)
    res: Dict[str, Any] = {}
    errors: List[str] = []
    runs: List[Dict[str, Any]] = []

    def step(name, fn):
        try:
            res[name] = fn()
        except Exception as e:  # noqa: BLE001  (phần khác vẫn phải được ghi; cuối cùng job vẫn báo FAILED)
            errors.append(f"{name}: {type(e).__name__}: {str(e)[:300]}")
            print(f"[ops] LOI {errors[-1]}")

    def jobs():
        n, got = collect_jobs(spark, db, prefix)
        runs.extend(got)
        return n

    step("job_run", jobs)
    step("spark_usage", lambda: collect_spark(spark, db, runs))
    if args.get("CUR_PATH"):
        step("cost_daily", lambda: collect_cost(spark, db, spark.read.parquet(args["CUR_PATH"])))
    dbs = [x for x in args.get("DATABASES", "").split(",") if x]
    if dbs:
        step("table_health", lambda: collect_tables(spark, db, dbs))
    if errors:
        raise RuntimeError("; ".join(errors))
    return res
