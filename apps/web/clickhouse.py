"""SQL editor ClickHouse (realtime) trên app: đi qua Grafana, không mở cổng ClickHouse.

App gọi POST /grafana/api/ds/query trên datasource `clickhouse-rt` (repo hạ tầng: modules/kafka/realtime/grafana/provisioning),
gắn X-WEBAUTH-USER = người đang đăng nhập (đúng cơ chế auth proxy của apps/web/proxy.py; Grafana chỉ tin header này từ dải VPC).
Datasource dùng user ClickHouse `grafana`, profile `readonly_rt` (readonly=2, 30 giây, 256 MB mỗi truy vấn): ClickHouse tự chặn ghi.
App chặn thêm trước khi gửi: chỉ một câu đọc, không table function đọc ra ngoài (url, s3, remote, file...), không FORMAT / OUTFILE,
tự thêm LIMIT để trang không phải nhận cả bảng.
"""

from __future__ import annotations

import datetime as dt
import re
import time
from typing import Any, Callable, Dict, List, Optional

from apps.web import sqlguard as SG

DATASOURCE = {"type": "grafana-clickhouse-datasource", "uid": "clickhouse-rt"}
DATABASE = "rt"
MAX_ROWS = 10_000
READ = re.compile(r"^(select|with|show|describe|desc|explain|exists)\b", re.I)
# Table function đọc / ghi ra ngoài ClickHouse (mạng, S3, file, DB khác, lệnh shell): không cho từ app dù user chỉ đọc
OUTSIDE = re.compile(r"\b(url|urlCluster|s3|s3Cluster|gcs|azureBlobStorage|azureBlobStorageCluster|hdfs|hdfsCluster|file|fileCluster|"
                     r"remote|remoteSecure|cluster|clusterAllReplicas|mysql|postgresql|mongodb|redis|sqlite|jdbc|odbc|executable|"
                     r"input|deltaLake|hudi|iceberg|icebergS3|loop|merge)\s*\(", re.I)
TAIL_LIMIT = re.compile(r"\blimit\s+\d+(\s*,\s*\d+)?(\s+offset\s+\d+)?(\s+settings\b.*)?$", re.I)


class Rejected(ValueError):
    """Câu không được chạy (lý do tiếng Việt, trả 400)."""


def check_sql(sql: str, limit: int = MAX_ROWS) -> Dict[str, Any]:
    """Ném Rejected nếu không được chạy; trả {sql: câu gửi đi, kind, limited: có tự thêm LIMIT không}."""
    s = SG.clean(sql)
    if not s:
        raise Rejected("Câu lệnh trống.")
    if ";" in s:
        raise Rejected("Chỉ một câu lệnh mỗi lần.")
    m = READ.match(s)
    if not m:
        raise Rejected("ClickHouse trên app chỉ đọc: SELECT / WITH / SHOW / DESCRIBE / EXPLAIN. Ghi dữ liệu realtime đi qua luồng Kafka.")
    if OUTSIDE.search(s):
        raise Rejected("Không dùng table function đọc ra ngoài ClickHouse (url, s3, remote, file, mysql...). Chỉ truy vấn bảng trong ClickHouse.")
    if re.search(r"\binto\s+outfile\b", s, re.I) or re.search(r"\bformat\s+\w+\s*$", s, re.I):
        raise Rejected("Bỏ INTO OUTFILE / FORMAT: app tự lấy kết quả dạng bảng (tải CSV ở dưới kết quả).")
    kind = m.group(1).lower()
    body = re.sub(r";\s*$", "", (sql or "").strip())
    limited = kind in ("select", "with") and not TAIL_LIMIT.search(s)
    if limited:
        body = f"{body}\nLIMIT {limit + 1}"           # +1 để biết có bị cắt không
    return {"sql": body, "kind": kind, "limited": limited}


def _cell(v: Any, ftype: str) -> Any:
    if v is None:
        return None
    if ftype == "time" and isinstance(v, (int, float)):
        return dt.datetime.fromtimestamp(v / 1000, dt.timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")
    return v


def frames_to_table(frames: List[Dict[str, Any]]) -> Dict[str, Any]:
    """Thuần. Data frame của Grafana (cột theo cột) -> {columns:[{name,type}], rows (theo dòng)}."""
    if not frames:
        return {"columns": [], "rows": []}
    f = frames[0]
    fields = (f.get("schema") or {}).get("fields") or []
    values = (f.get("data") or {}).get("values") or []
    cols = [{"name": x.get("name") or f"c{i}", "type": ((x.get("typeInfo") or {}).get("frame") or x.get("type") or "").lstrip("*").replace("time.Time", "DateTime"),
             "_t": x.get("type") or ""} for i, x in enumerate(fields)]
    n = max((len(v) for v in values), default=0)
    rows = [[_cell(values[j][i] if j < len(values) and i < len(values[j]) else None, cols[j]["_t"]) for j in range(len(cols))] for i in range(n)]
    return {"columns": [{"name": c["name"], "type": c["type"]} for c in cols], "rows": rows}


def headers(user: str) -> Dict[str, str]:
    return {"Content-Type": "application/json", "X-WEBAUTH-USER": user, "X-WEBAUTH-EMAIL": user if "@" in user else "",
            "X-WEBAUTH-ROLE": "Editor"}


def ds_query(base: str, user: str, queries: Dict[str, str], post: Optional[Callable[..., Any]] = None,
             timeout: float = 35) -> Dict[str, Dict[str, Any]]:
    """Gửi nhiều câu (refId -> sql) trong một request; trả refId -> {columns, rows} hoặc {error}."""
    if post is None:
        import httpx

        post = httpx.post
    body = {"from": "now-1h", "to": "now", "queries": [
        {"refId": k, "datasource": DATASOURCE, "editorType": "sql", "queryType": "table", "format": 1, "rawSql": v}
        for k, v in queries.items()]}
    r = post(f"{base}/grafana/api/ds/query", json=body, headers=headers(user), timeout=timeout)
    try:
        data = r.json()
    except ValueError:
        data = {}
    results = data.get("results") or {}
    if not results:
        raise RuntimeError(f"Grafana trả {getattr(r, 'status_code', '?')}: {str(data.get('message') or getattr(r, 'text', ''))[:300]}")
    out = {}
    for k in queries:
        res = results.get(k) or {}
        out[k] = {"error": str(res["error"])[:1500]} if res.get("error") else frames_to_table(res.get("frames") or [])
    return out


def query(base: str, user: str, sql: str, limit: int = MAX_ROWS, post=None) -> Dict[str, Any]:
    c = check_sql(sql, limit)
    t0 = time.monotonic()
    res = ds_query(base, user, {"A": c["sql"]}, post=post)["A"]
    ms = round((time.monotonic() - t0) * 1000)
    if "error" in res:
        return {"state": "FAILED", "error": res["error"], "total_ms": ms, "sql": c["sql"]}
    rows = res["rows"]
    truncated = c["limited"] and len(rows) > limit
    return {"state": "SUCCEEDED", "columns": res["columns"], "rows": rows[:limit], "truncated": truncated, "total_ms": ms,
            "limit_added": c["limited"], "sql": c["sql"]}


SCHEMA_SQL = {
    "T": f"SELECT name, engine, total_rows, total_bytes, sorting_key, partition_key, comment FROM system.tables "
         f"WHERE database = '{DATABASE}' ORDER BY name",
    "C": f"SELECT table, name, type, is_in_sorting_key, is_in_partition_key, comment FROM system.columns "
         f"WHERE database = '{DATABASE}' ORDER BY table, position",
}


def schema(base: str, user: str, post=None) -> Dict[str, Any]:
    """Cây bảng / cột của database rt, cùng dạng với danh mục Athena (databases[].tables[].columns[])."""
    r = ds_query(base, user, SCHEMA_SQL, post=post)
    for k in r:
        if "error" in r[k]:
            raise RuntimeError(r[k]["error"])

    def recs(t):
        names = [c["name"] for c in t["columns"]]
        return [dict(zip(names, row)) for row in t["rows"]]

    cols: Dict[str, List[Dict[str, Any]]] = {}
    for c in recs(r["C"]):
        cols.setdefault(c["table"], []).append({"name": c["name"], "type": c["type"], "partition": bool(c.get("is_in_partition_key")),
                                                "key": bool(c.get("is_in_sorting_key"))})
    tables = [{"name": t["name"], "engine": t["engine"], "rows": t.get("total_rows"), "bytes": t.get("total_bytes"),
               "sorting_key": t.get("sorting_key") or None, "comment": t.get("comment") or None, "columns": cols.get(t["name"], [])}
              for t in recs(r["T"])]
    return {"engine": "clickhouse", "databases": [{"database": DATABASE, "tables": tables}]}
