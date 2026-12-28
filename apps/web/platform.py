"""Khu kỹ thuật của app: danh mục dữ liệu + SQL theo vai trò, và giám sát nền tảng (job, streaming, chi phí, hạ tầng, bảng).

Quyền dữ liệu theo CHẾ ĐỘ đăng nhập, không theo lựa chọn trên giao diện:
- staff     -> role analyst (Lake Formation che cột, chỉ các database chính)
- platform  -> role data-engineer, nhưng phiên bị thu về CHỈ ĐỌC bằng session policy (máy chủ không có MFA của người dùng)
Giám sát đọc bằng role ops (chỉ số liệu vận hành, không có dữ liệu khách).
"""

from __future__ import annotations

import datetime as dt
import json
import os
import re
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Dict, List, Optional, Tuple

from apps.portal import data as D
from apps.portal import ops as O

# Phiên data engineer trên máy chủ: giao của quyền role và chính sách này -> chỉ đọc catalog, chạy SELECT qua Athena, đọc số liệu
READONLY_POLICY = {
    "Version": "2012-10-17",
    "Statement": [
        {"Effect": "Allow", "Resource": "*", "Action": [
            "athena:StartQueryExecution", "athena:GetQueryExecution", "athena:GetQueryResults", "athena:StopQueryExecution",
            "athena:GetWorkGroup", "glue:GetDatabase", "glue:GetDatabases", "glue:GetTable", "glue:GetTables",
            "glue:GetPartition", "glue:GetPartitions", "glue:BatchGetPartition", "lakeformation:GetDataAccess",
            "lakeformation:ListPermissions",
            "s3:GetObject", "s3:ListBucket", "s3:GetBucketLocation", "kms:Decrypt", "kms:GenerateDataKey"]},
        # Athena ghi kết quả truy vấn bằng quyền người gọi: chỉ vào bucket kết quả
        {"Effect": "Allow", "Action": ["s3:PutObject", "s3:AbortMultipartUpload"],
         "Resource": f"arn:aws:s3:::fingraph-athena-results-{D.ENV}-*/*"},
    ],
}

WIN, DRAW, LOSS, LIVE = "SUCCESS", "NO_DATA", "FAILED", "RUNNING"
LAYER_VI = {"src": "Nguồn", "slv": "Silver"}


def data_persona(mode: str) -> D.Persona:
    """Persona chạy trang Dữ liệu cho từng chế độ (không qua FINGRAPH_PERSONAS: chế độ đã quyết)."""
    e = os.environ.get
    if mode == "platform":
        return D.Persona("de", "Data engineer", e("FINGRAPH_PROFILE_DE", "fg-de-mcp"), f"{D.PREFIX}-data-engineer", ops=True)
    return D.Persona("analyst", "Nhân viên", e("FINGRAPH_PROFILE_ANALYST", "fg-analyst-mcp"), f"{D.PREFIX}-analyst")


class Sessions:
    """boto3 Session theo persona. Có DE_ROLE_ARN (máy chủ) thì phiên data engineer tự assume kèm session policy chỉ đọc."""

    def __init__(self):
        self._lock, self._cache = threading.Lock(), {}          # type: threading.Lock, Dict[str, Tuple[float, Any]]

    def get(self, p: D.Persona):
        import boto3

        with self._lock:
            hit = self._cache.get(p.key)
            if hit and hit[0] > time.time():
                return hit[1]
            role = os.environ.get("DE_ROLE_ARN") if p.key == "de" else None
            if role:
                c = boto3.client("sts", region_name=D.REGION).assume_role(
                    RoleArn=role, RoleSessionName="fingraph-web-readonly", Policy=json.dumps(READONLY_POLICY), DurationSeconds=3600)["Credentials"]
                s = boto3.Session(aws_access_key_id=c["AccessKeyId"], aws_secret_access_key=c["SecretAccessKey"],
                                  aws_session_token=c["SessionToken"], region_name=D.REGION)
                ttl = 50 * 60
            else:
                s, ttl = boto3.Session(profile_name=p.profile, region_name=D.REGION), 11 * 3600
            self._cache[p.key] = (time.time() + ttl, s)
            return s

    def _assume(self, policy: Dict[str, Any], name: str, source: Optional[str]) -> Optional[Dict[str, Any]]:
        """Assume DE_ROLE_ARN kèm session policy; None khi không có DE_ROLE_ARN (máy cá nhân dùng profile)."""
        import boto3

        role = os.environ.get("DE_ROLE_ARN")
        if not role:
            return None
        kw: Dict[str, Any] = {"RoleArn": role, "RoleSessionName": name, "DurationSeconds": 3600,
                              "Policy": json.dumps(policy, separators=(",", ":"))}
        if source:
            kw["SourceIdentity"] = source          # CloudTrail ghi đích danh người bấm; phiên con không xoá được
        return boto3.client("sts", region_name=D.REGION).assume_role(**kw)["Credentials"]

    def scoped(self, key: str, policy: Dict[str, Any], name: str, source: Optional[str] = None, ttl: int = 50 * 60):
        """Phiên role data-engineer cắt theo việc (apps/web/workspace.py). Máy cá nhân: profile data engineer."""
        import boto3

        with self._lock:
            hit = self._cache.get(key)
            if hit and hit[0] > time.time():
                return hit[1]
            c = self._assume(policy, name, source)
            if c is None:
                s, ttl = boto3.Session(profile_name=os.environ.get("FINGRAPH_PROFILE_DE", "fg-de-mcp"), region_name=D.REGION), 11 * 3600
            else:
                s = boto3.Session(aws_access_key_id=c["AccessKeyId"], aws_secret_access_key=c["SecretAccessKey"],
                                  aws_session_token=c["SessionToken"], region_name=D.REGION)
                ttl = min(ttl, 50 * 60)
            self._cache[key] = (time.time() + ttl, s)
            return s

    def credentials(self, policy: Dict[str, Any], name: str, source: Optional[str] = None) -> Dict[str, str]:
        """Credential tạm, không cache, cho link AWS Console."""
        import boto3

        c = self._assume(policy, name, source)
        if c is None:
            f = boto3.Session(profile_name=os.environ.get("FINGRAPH_PROFILE_DE", "fg-de-mcp")).get_credentials().get_frozen_credentials()
            if not f.token:
                raise ConnectionError("Profile máy cá nhân không có credential tạm: không tạo được link Console.")
            return {"AccessKeyId": f.access_key, "SecretAccessKey": f.secret_key, "SessionToken": f.token}
        return {k: c[k] for k in ("AccessKeyId", "SecretAccessKey", "SessionToken")}


# ------------------------------------------------------------------ danh mục dữ liệu

# Tầng của database trong danh mục (kiểu catalog > schema > bảng của Databricks), xếp theo dòng chảy dữ liệu.
LAYERS = (("bronze", "Bronze & staging"), ("silver", "Silver"), ("gold", "Gold"), ("pretrain", "Pre-train"),
          ("onto", "Ontology"), ("ops", "Vận hành"), ("sandbox", "Sandbox"), ("other", "Khác"))
_LAYER_DB = {"track_a_bronze": "bronze", "stg_stream": "bronze", "track_a_silver": "silver", "track_a_gold": "gold",
             "track_a_pretrain": "pretrain", "track_a_onto": "onto", "ops": "ops", "sandbox": "sandbox"}


def db_layer(name: str) -> str:
    if name in _LAYER_DB:
        return _LAYER_DB[name]
    if name.startswith("silver_"):
        return "silver"
    if name.startswith(("landing", "bronze", "stg_")):
        return "bronze"
    return "other"


def with_layers(dbs: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Gắn tầng cho từng database và xếp theo tầng rồi theo tên."""
    order = {k: i for i, (k, _) in enumerate(LAYERS)}
    label = dict(LAYERS)
    out = [{**d, "layer": db_layer(d["database"]), "layer_label": label[db_layer(d["database"])]} for d in dbs]
    return sorted(out, key=lambda d: (order[d["layer"]], d["database"]))


def catalog(session) -> List[Dict[str, Any]]:
    """database -> bảng -> cột mà role THẤY được (Glue trả metadata đã lọc theo grant DESCRIBE của Lake Formation)."""
    glue = session.client("glue", region_name=D.REGION)
    out = []
    for page in glue.get_paginator("get_databases").paginate():
        for db in page["DatabaseList"]:
            tables = []
            try:
                for tp in glue.get_paginator("get_tables").paginate(DatabaseName=db["Name"]):
                    for t in tp["TableList"]:
                        sd = t.get("StorageDescriptor") or {}
                        cols = [{"name": c["Name"], "type": c.get("Type", "")} for c in sd.get("Columns", [])]
                        cols += [{"name": c["Name"], "type": c.get("Type", ""), "partition": True} for c in t.get("PartitionKeys", [])]
                        tables.append({"name": t["Name"], "columns": cols, "updated": str(t.get("UpdateTime") or "")[:19],
                                       "format": (t.get("Parameters") or {}).get("table_type", "").lower() or None})
            except Exception as e:  # noqa: BLE001  (database thấy tên nhưng không được DESCRIBE bảng)
                print(f"[catalog] {db['Name']}: {type(e).__name__}", flush=True)
            out.append({"database": db["Name"], "description": db.get("Description") or "", "tables": sorted(tables, key=lambda x: x["name"])})
    return with_layers(out)


NAME = re.compile(r"^[a-z0-9_]{1,128}$")
ROLE_VI = {"analyst": "Nhân viên (analyst)", "data-engineer": "Data engineer", "customer": "Khách hàng", "slv-glue": "Job silver",
           "src-glue": "Job nguồn", "xfm-glue": "Job transform", "ops-viewer": "Giám sát (ops)", "recsys": "Huấn luyện recsys"}


def role_label(arn: str) -> str:
    name = arn.rsplit("/", 1)[-1]
    for k, v in ROLE_VI.items():
        if name.endswith(k) or f"-{k}" in name:
            return v
    return name


def table_grants(lf, db: str, table: str) -> List[Dict[str, Any]]:
    """Grant Lake Formation trên bảng: ai có quyền gì, cột nào bị che (ExcludedColumnNames) hoặc chỉ thấy cột nào."""
    out: Dict[str, Dict[str, Any]] = {}
    kw: Dict[str, Any] = {"Resource": {"Table": {"DatabaseName": db, "Name": table}}, "MaxResults": 100}
    while True:
        page = lf.list_permissions(**kw)
        for g in page.get("PrincipalResourcePermissions", []):
            who = g["Principal"]["DataLakePrincipalIdentifier"]
            row = out.setdefault(who, {"principal": who, "label": role_label(who), "permissions": set(), "hidden": [], "only": None})
            row["permissions"].update(g.get("Permissions", []))
            twc = g["Resource"].get("TableWithColumns")
            if twc:
                if "ColumnWildcard" in twc:
                    row["hidden"] = sorted(set(row["hidden"]) | set(twc["ColumnWildcard"].get("ExcludedColumnNames", [])))
                elif twc.get("ColumnNames"):
                    row["only"] = sorted(twc["ColumnNames"])
        if not page.get("NextToken"):
            break
        kw["NextToken"] = page["NextToken"]
    return sorted(({**r, "permissions": sorted(r["permissions"])} for r in out.values()), key=lambda r: r["label"])


SQL_SNAPSHOTS = ("SELECT CAST(committed_at AS varchar) AS committed_at, CAST(snapshot_id AS varchar) AS snapshot_id, operation, "
                 "summary['added-records'] AS added_records, summary['deleted-records'] AS deleted_records, "
                 "summary['total-records'] AS total_records, summary['total-data-files'] AS data_files, "
                 "summary['total-files-size'] AS files_size FROM \"{db}\".\"{t}$snapshots\" ORDER BY committed_at DESC LIMIT 20")


def table_detail(session, db: str, table: str) -> Dict[str, Any]:
    """Schema (cột role này thấy), vị trí, định dạng, thuộc tính. Không chạm dữ liệu."""
    if not NAME.match(db) or not NAME.match(table):
        raise ValueError("Tên database / bảng không hợp lệ")
    t = session.client("glue", region_name=D.REGION).get_table(DatabaseName=db, Name=table)["Table"]
    sd = t.get("StorageDescriptor") or {}
    params = t.get("Parameters") or {}
    cols = [{"name": c["Name"], "type": c.get("Type", ""), "comment": c.get("Comment") or ""} for c in sd.get("Columns", [])]
    parts = [{"name": c["Name"], "type": c.get("Type", ""), "comment": c.get("Comment") or "", "partition": True} for c in t.get("PartitionKeys", [])]
    fmt = (params.get("table_type") or "").lower() or ("view" if t.get("TableType") == "VIRTUAL_VIEW" else
                                                       (sd.get("SerdeInfo") or {}).get("SerializationLibrary", "").rsplit(".", 1)[-1].lower() or None)
    keep = ("table_type", "format", "write.format.default", "metadata_location", "classification", "write.target-file-size-bytes",
            "history.expire.max-snapshot-age-ms", "comment", "owner")
    return {"database": db, "table": table, "columns": cols + parts, "location": sd.get("Location"), "format": fmt,
            "kind": t.get("TableType"), "owner": t.get("Owner"), "created": str(t.get("CreateTime") or "")[:19],
            "updated": str(t.get("UpdateTime") or "")[:19], "description": t.get("Description") or params.get("comment") or "",
            "properties": {k: v for k, v in params.items() if k in keep}, "iceberg": fmt == "iceberg",
            "view_sql": t.get("ViewOriginalText") if t.get("TableType") == "VIRTUAL_VIEW" else None}


CSV_MAX = 100_000


class Queries:
    """qid -> người chạy, persona, câu SQL. Giữ 1 giờ (trong bộ nhớ: app chạy một tiến trình)."""

    def __init__(self, keep_s: float = 3600, max_items: int = 5000):
        self.keep, self.max, self.items, self.lock = keep_s, max_items, {}, threading.Lock()

    def add(self, qid: str, owner: str, persona: Optional[D.Persona], sql: str, session=None) -> None:
        """session: hàm trả phiên boto3 riêng (chế độ ghi: phiên của người bấm); None = phiên chung của persona."""
        with self.lock:
            now = time.time()
            if len(self.items) >= self.max:
                self.items = {k: v for k, v in self.items.items() if v["t0"] + self.keep > now}
            self.items[qid] = {"owner": owner, "persona": persona, "sql": sql, "t0": now, "session": session}

    def get(self, qid: str, owner: str) -> Optional[Dict[str, Any]]:
        q = self.items.get(qid)
        if not q or q["owner"] != owner or q["t0"] + self.keep < time.time():
            return None
        return q


def csv_stream(session, qid: str, header: bool = True, limit: int = CSV_MAX):
    """Sinh CSV (UTF-8 có BOM cho Excel) theo từng trang, không dồn cả kết quả vào bộ nhớ."""
    import csv
    import io

    token, n, first = None, 0, True
    while True:
        page = D.sql_page(session, qid, token, header=header)
        buf = io.StringIO()
        w = csv.writer(buf)
        if first:
            buf.write("\ufeff")
            w.writerow([c["name"] for c in page["columns"]])
            first = False
        for r in page["rows"][: max(0, limit - n)]:
            w.writerow(["" if v is None else v for v in r])
        n += len(page["rows"])
        yield buf.getvalue()
        token = page["next"]
        if not token or n >= limit:
            return


# ------------------------------------------------------------------ bảng xếp hạng job (nhật ký chạy trong DynamoDB, cập nhật tức thì)

def _ts(s: Any) -> Optional[dt.datetime]:
    try:
        t = dt.datetime.fromisoformat(str(s).replace("Z", "+00:00"))
    except ValueError:
        return None
    return t if t.tzinfo else t.replace(tzinfo=dt.timezone.utc)


def _f(v: Any) -> Optional[float]:
    try:
        return None if v in (None, "") else float(v)
    except (TypeError, ValueError):
        return None


def job_tables() -> Dict[str, Tuple[str, str]]:
    e = os.environ.get
    return {"src": (e("FINGRAPH_SRC_CONFIG_TABLE", f"{D.PREFIX}-src-job-config"), e("FINGRAPH_SRC_LOG_TABLE", f"{D.PREFIX}-src-job-log")),
            "slv": (e("FINGRAPH_SLV_CONFIG_TABLE", f"{D.PREFIX}-slv-job-config"), e("FINGRAPH_SLV_LOG_TABLE", f"{D.PREFIX}-slv-job-log"))}


def _scan(table) -> List[Dict[str, Any]]:
    out, kw = [], {}
    while True:
        r = table.scan(**kw)
        out.extend(r.get("Items", []))
        if "LastEvaluatedKey" not in r:
            return out
        kw["ExclusiveStartKey"] = r["LastEvaluatedKey"]


def _runs(table, job: str, since: dt.datetime, limit: int = 400) -> List[Dict[str, Any]]:
    from boto3.dynamodb.conditions import Key

    r = table.query(KeyConditionExpression=Key("job_name").eq(job) & Key("run_key").between(
        f"RUN#{since.isoformat(timespec='seconds')}", "RUN#~"), ScanIndexForward=False, Limit=limit,
        ProjectionExpression="run_key, #s, started_at, ended_at, duration_seconds, records_written, err",
        ExpressionAttributeNames={"#s": "status"})
    return r.get("Items", [])


def standings(rows_by_job: Dict[Tuple[str, str], Dict[str, Any]], runs_by_job: Dict[Tuple[str, str], List[Dict[str, Any]]],
              now: dt.datetime) -> Dict[str, Any]:
    """Thuần (không AWS) để test: thắng = SUCCESS, hoà = NO_DATA (chạy đúng nhưng không có dữ liệu mới), thua = FAILED."""
    table, daily = [], {}
    idle = 0
    for key, cfg in rows_by_job.items():
        layer, job = key
        runs = sorted(runs_by_job.get(key, []), key=lambda r: str(r.get("started_at") or r.get("run_key")))
        done = [r for r in runs if r.get("status") in (WIN, DRAW, LOSS)]
        for r in done:
            d = str(r.get("started_at") or "")[:10]
            if d:
                b = daily.setdefault(d, {"day": d, "win": 0, "draw": 0, "loss": 0})
                b[{"SUCCESS": "win", "NO_DATA": "draw", "FAILED": "loss"}[r["status"]]] += 1
        if not runs:
            idle += 1
            continue
        w = sum(r["status"] == WIN for r in done)
        d_ = sum(r["status"] == DRAW for r in done)
        lo = sum(r["status"] == LOSS for r in done)
        secs = sorted(x for x in (_f(r.get("duration_seconds")) for r in done if r["status"] != LOSS) if x is not None)
        streak, last = 0, done[-1]["status"] if done else None
        for r in reversed(done):
            if r["status"] != last:
                break
            streak += 1
        last_err = next((str(r.get("err") or "").split("\nTraceback")[0].strip()[:300] for r in reversed(done)
                         if r["status"] == LOSS and r.get("err")), "")
        last_at = _ts(runs[-1].get("started_at"))
        table.append({
            "layer": layer, "layer_label": LAYER_VI[layer], "job": job, "source_type": cfg.get("source_type") or "",
            "schedule": cfg.get("schedule_expression") if cfg.get("schedule_enabled") else None,
            "played": len(done), "win": w, "draw": d_, "loss": lo, "points": 3 * w + d_,
            "rate": (w + d_) / len(done) if done else None,
            "form": [r["status"] for r in done[-5:]],
            "running": any(r.get("status") == LIVE for r in runs),
            "streak": {"status": last, "n": streak} if last else None,
            "last_at": last_at.isoformat() if last_at else None,
            "hours_since": round((now - last_at).total_seconds() / 3600, 1) if last_at else None,
            "p50_s": secs[len(secs) // 2] if secs else None, "p95_s": secs[min(len(secs) - 1, int(len(secs) * 0.95))] if secs else None,
            "records": int(sum(_f(r.get("records_written")) or 0 for r in done)),
            "last_error": last_err,
        })
    # Xếp hạng: tỉ lệ không lỗi, rồi điểm, rồi số trận. Job đang thua liên tiếp lên mục "cần chú ý" riêng.
    table.sort(key=lambda r: (-(r["rate"] or 0), -r["points"], -r["played"], r["job"]))
    for i, r in enumerate(table, 1):
        r["rank"] = i
    played = sum(r["played"] for r in table)
    ok = sum(r["win"] + r["draw"] for r in table)
    attention = [r for r in table if r["form"] and r["form"][-1] == LOSS]
    return {"rows": table, "daily": [daily[k] for k in sorted(daily)], "idle_jobs": idle,
            "summary": {"jobs": len(table), "played": played, "rate": ok / played if played else None,
                        "loss": sum(r["loss"] for r in table), "attention": len(attention)},
            "attention": sorted(attention, key=lambda r: -(r["streak"] or {}).get("n", 0))}


def job_standings(session, days: int = 30, now: Optional[dt.datetime] = None) -> Dict[str, Any]:
    now = now or dt.datetime.now(dt.timezone.utc)
    since = now - dt.timedelta(days=max(1, min(days, 90)))
    ddb = session.resource("dynamodb", region_name=D.REGION)
    cfgs: Dict[Tuple[str, str], Dict[str, Any]] = {}
    logs = {}
    for layer, (cfg_t, log_t) in job_tables().items():
        logs[layer] = ddb.Table(log_t)
        for it in _scan(ddb.Table(cfg_t)):
            if it.get("enabled", True):
                cfgs[(layer, it["job_name"])] = it
    with ThreadPoolExecutor(12) as ex:
        futs = {k: ex.submit(_runs, logs[k[0]], k[1], since) for k in cfgs}
        runs = {k: f.result() for k, f in futs.items()}
    out = standings(cfgs, runs, now)
    out["days"] = days
    return out


# ------------------------------------------------------------------ streaming: luồng thẻ Kafka -> landing -> silver

def streaming_view(standing: Dict[str, Any], machines: Optional[List[Dict[str, Any]]], now: dt.datetime,
                   batches: List[Dict[str, Any]]) -> Dict[str, Any]:
    """Tình trạng luồng nóng từ những gì app đọc được: máy Kafka, các lô kafka-sink (RUN# 5 phút/lần) và silver nhận theo."""
    kafka = next((m for m in machines or [] if m["name"] == "kafka"), None)
    sink = [r for r in standing["rows"] if r["source_type"] == "kafka"]
    last = max((_ts(b.get("started_at")) for b in batches if b.get("started_at")), default=None)
    hourly: Dict[str, Dict[str, Any]] = {}
    for b in batches:
        t = _ts(b.get("started_at"))
        if t and now - t <= dt.timedelta(hours=24):
            h = t.strftime("%Y-%m-%dT%H:00")
            x = hourly.setdefault(h, {"hour": h, "records": 0, "batches": 0, "failed": 0})
            x["records"] += int(_f(b.get("records_written")) or 0)
            x["batches"] += 1
            x["failed"] += b.get("status") == LOSS
    age = (now - last).total_seconds() / 60 if last else None
    state = ("off" if not kafka or kafka["state"] != "running" else
             "flowing" if age is not None and age <= 15 else "idle")
    return {"state": state, "machine": kafka and {k: kafka[k] for k in ("state", "type", "spot")},
            "minutes_since_batch": round(age, 1) if age is not None else None,
            "hourly": [hourly[k] for k in sorted(hourly)], "jobs": sink,
            "records_24h": sum(h["records"] for h in hourly.values())}


def stream_batches(session, now: Optional[dt.datetime] = None) -> List[Dict[str, Any]]:
    now = now or dt.datetime.now(dt.timezone.utc)
    ddb = session.resource("dynamodb", region_name=D.REGION)
    cfg_t, log_t = job_tables()["src"]
    jobs = [it["job_name"] for it in _scan(ddb.Table(cfg_t)) if it.get("source_type") == "kafka" and it.get("enabled", True)]
    t = ddb.Table(log_t)
    return [r for j in jobs for r in _runs(t, j, now - dt.timedelta(hours=24), limit=600)]


STAGE_JOBS = (("stm.card_events_iceberg", "Kafka → Iceberg staging", "stg_stream.card_events", "fingraph-stream-iceberg"),
              ("stm.card_profile_dynamo", "Iceberg → DynamoDB", "stream-txn-state, stream-card-profile", "fingraph-stream-dynamo"))


def stage_view(runs: Dict[str, List[Dict[str, Any]]], now: dt.datetime) -> List[Dict[str, Any]]:
    """Luồng staging (12-26): mỗi job một dòng từ RUN# 24 giờ (sink ghi 10 phút/lần, dynamo ghi khi có việc). Thuần để test."""
    out = []
    for job, label, target, unit in STAGE_JOBS:
        rs = sorted(runs.get(job) or [], key=lambda r: str(r.get("run_key")), reverse=True)
        last = rs[0] if rs else None
        t = _ts(last.get("ended_at") or last.get("started_at")) if last else None
        age = max(0.0, (now - t).total_seconds() / 60) if t else None  # dong ho hai may lech vai giay
        m = (last or {}).get("metrics") or {}
        out.append({"id": job, "label": label, "target": target, "unit": unit,
                    "status": last and last.get("status"), "last_at": t and t.isoformat(),
                    "minutes_ago": round(age, 1) if age is not None else None,
                    "records_24h": sum(int(_f(r.get("records_written")) or 0) for r in rs),
                    "runs_24h": len(rs), "failed_24h": sum(r.get("status") == LOSS for r in rs),
                    "lag_seconds": _f(m.get("lag_seconds")), "err": (last or {}).get("err") or None,
                    "state": "off" if age is None or age > 20 else ("bad" if last.get("status") == LOSS else "ok")})
    return out


def stage_runs(session, now: Optional[dt.datetime] = None) -> Dict[str, List[Dict[str, Any]]]:
    from boto3.dynamodb.conditions import Key

    now = now or dt.datetime.now(dt.timezone.utc)
    t = session.resource("dynamodb", region_name=D.REGION).Table(job_tables()["src"][1])
    since = f"RUN#{(now - dt.timedelta(hours=24)).isoformat(timespec='seconds')}"
    return {job: t.query(KeyConditionExpression=Key("job_name").eq(job) & Key("run_key").between(since, "RUN#~"),
                         ScanIndexForward=False, Limit=600).get("Items", []) for job, *_ in STAGE_JOBS}


# ------------------------------------------------------------------ chi phí, hạ tầng, bảng (dùng lại apps.portal.ops)

def cost_view(month_rows: List[Dict[str, Any]], daily_rows: List[Dict[str, Any]]) -> Dict[str, Any]:
    cur = month_rows[0] if month_rows else None
    spent = _f(cur and cur.get("usd")) or 0.0
    fc = None
    if cur and cur.get("last_day"):
        fc = O.forecast(spent, dt.date.fromisoformat(str(cur["last_day"])[:10]))
    comp: Dict[str, float] = {}
    for r in daily_rows:
        comp[r["component"]] = comp.get(r["component"], 0.0) + (_f(r.get("usd")) or 0.0)
    return {"month": str(cur["month"])[:7] if cur else None, "spent": spent, "forecast": fc, "budget": O.budget_usd(),
            "months": [{"month": str(r["month"])[:7], "usd": _f(r.get("usd"))} for r in reversed(month_rows)],
            "components": sorted(({"component": k, "usd": v} for k, v in comp.items()), key=lambda x: -x["usd"]),
            "daily": [{"day": r["day"], "component": r["component"], "usd": _f(r.get("usd"))} for r in daily_rows]}


def tables_view(rows: List[Dict[str, Any]], spark: List[Dict[str, Any]]) -> Dict[str, Any]:
    t = [{"db": r["db"], "table": r["table_name"], "rows": _f(r.get("rows")), "rows_delta": _f(r.get("rows_delta")),
          "files": _f(r.get("data_files")), "size_mb": _f(r.get("size_mb")), "last_write": r.get("last_write"),
          "flag": O.table_flag(r)} for r in rows]
    s = [{"job": r["glue_job"], "entry": r["entry"], "runs": _f(r.get("runs")), "workers": _f(r.get("workers")),
          "worker_type": r.get("worker_type"), "cpu_avg": _f(r.get("cpu_avg")), "heap_max": _f(r.get("heap_max")),
          "seconds": _f(r.get("seconds")), "verdict": O.spark_verdict(r)} for r in spark]
    return {"tables": t, "spark": s}


# ------------------------------------------------------------------ chế độ khách: dữ liệu của chính mình qua role khách (LF lọc dòng)

def customer_persona(client_id: str) -> Optional[D.Persona]:
    """Mỗi khách một role có filter dòng của Lake Formation. FINGRAPH_CUSTOMER_PROFILES="2=fg-client2-mcp" (máy chủ: profile do entrypoint tạo)."""
    raw = os.environ.get("FINGRAPH_CUSTOMER_PROFILES", "2=fg-client2-mcp")
    pairs = dict(x.split("=", 1) for x in raw.split(",") if "=" in x)
    prof = pairs.get(str(client_id))
    if not prof:
        return None
    return D.Persona(f"customer_{client_id}", f"Khách {client_id}", prof, f"{D.PREFIX}-customer-client-{client_id}", customer=True)


def my_account(session, workgroup: str) -> Dict[str, Any]:
    def run(sql: str, n: int = 200):
        try:
            return D.run_sql(session, workgroup, sql, max_rows=n)
        except D.QueryError as e:
            print(f"[my] {e}", flush=True)
            return None
    with ThreadPoolExecutor(4) as ex:
        acc, bal, tr, ln = (ex.submit(run, q) for q in (D.SQL_MY_ACCOUNTS, D.SQL_MY_BALANCE, D.SQL_MY_TRANS, D.SQL_MY_LOANS))
        acc, bal, tr, ln = acc.result(), bal.result(), tr.result(), ln.result()
    if acc is None and tr is None:
        raise D.QueryError("Tài khoản của bạn chưa được cấp quyền xem dữ liệu. Hãy liên hệ ngân hàng.")
    return {"accounts": acc or [], "transactions": tr or [], "loans": ln or [],
            "balance": [{"month": str(r["month"])[:7], "end_balance": _f(r.get("end_balance")), "net": _f(r.get("net"))} for r in bal or []]}


# ------------------------------------------------------------ nhật ký truy cập: dòng [audit] trong CloudWatch của portal
AUDIT_LOG_GROUP = os.environ.get("FINGRAPH_AUDIT_LOG_GROUP") or "/" + D.PREFIX.replace("-", "/") + "/portal"
SENSITIVE = {"sql", "campaign_export", "mlops_approve", "mlops_rollback", "ws_job_run", "ws_job_stop", "ws_job_pause", "ws_job_resume",
             "ws_streaming_start", "ws_streaming_stop", "ws_aws_console"}     # việc chạm dữ liệu nhiều dòng hoặc đổi hệ thống
_NOT_DETAIL = {"ts", "user", "sub", "action", "app"}


def _parse_audit(m: str) -> Optional[Dict[str, Any]]:
    i = m.find("[audit] ")
    if i < 0:
        return None
    try:
        return json.loads(m[i + 8:])
    except ValueError:
        return None


def audit_events(session, since_ms: int, limit: int = 2000, group: str = AUDIT_LOG_GROUP) -> List[Dict[str, Any]]:
    """Dòng `[audit] {...}` (apps/portal/auth.py audit). Logs Insights chạy truy vấn phía AWS (vài giây);
    role chưa có quyền StartQuery thì lùi về FilterLogEvents (quét từng stream, chậm hơn nhiều)."""
    c = session.client("logs")
    try:
        qid = c.start_query(logGroupName=group, startTime=since_ms // 1000, endTime=int(time.time()) + 60, limit=min(limit, 10000),
                            queryString='fields @message | filter @message like "[audit]" | sort @timestamp desc')["queryId"]
        for _ in range(60):
            r = c.get_query_results(queryId=qid)
            if r["status"] in ("Complete", "Failed", "Cancelled", "Timeout"):
                break
            time.sleep(0.5)
        if r["status"] == "Complete":
            msgs = (next((f["value"] for f in row if f["field"] == "@message"), "") for row in r.get("results", []))
            return [e for e in map(_parse_audit, msgs) if e is not None]
    except Exception as e:  # noqa: BLE001
        print(f"[audit] insights: {type(e).__name__}: {str(e)[:120]}", flush=True)
    return _filter_audit(c, since_ms, limit, group)


def _filter_audit(c, since_ms: int, limit: int, group: str) -> List[Dict[str, Any]]:
    out: List[Dict[str, Any]] = []
    token = None
    while len(out) < limit:
        kw: Dict[str, Any] = {"logGroupName": group, "startTime": since_ms, "filterPattern": '"[audit]"', "limit": 1000}
        if token:
            kw["nextToken"] = token
        r = c.filter_log_events(**kw)
        out.extend(e for e in (_parse_audit(x.get("message", "")) for x in r.get("events", [])) if e is not None)
        token = r.get("nextToken")
        if not token:
            break
    return out


def audit_view(events: List[Dict[str, Any]], recent: int = 200) -> Dict[str, Any]:
    """Tổng hợp cho trang Giám sát: ai làm gì, bao nhiêu lần, việc nhạy cảm, 200 dòng mới nhất."""
    ev = sorted(events, key=lambda e: str(e.get("ts", "")), reverse=True)
    by_action: Dict[str, int] = {}
    people: Dict[str, Dict[str, Any]] = {}
    for e in ev:
        a, u = str(e.get("action", "?")), str(e.get("user", "?"))
        by_action[a] = by_action.get(a, 0) + 1
        p = people.setdefault(u, {"user": u, "events": 0, "sensitive": 0, "last": e.get("ts"), "actions": {}})
        p["events"] += 1
        p["sensitive"] += a in SENSITIVE
        p["actions"][a] = p["actions"].get(a, 0) + 1
    rows = [{"ts": e.get("ts"), "user": e.get("user"), "action": e.get("action"), "sensitive": e.get("action") in SENSITIVE,
             "detail": {k: v for k, v in e.items() if k not in _NOT_DETAIL}} for e in ev[:recent]]
    return {"total": len(ev), "people": len(people), "sensitive": sum(p["sensitive"] for p in people.values()),
            "by_action": sorted(({"action": k, "n": v} for k, v in by_action.items()), key=lambda r: -r["n"]),
            "by_user": sorted(people.values(), key=lambda p: -p["events"]), "rows": rows}
