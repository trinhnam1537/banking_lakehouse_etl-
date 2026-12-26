"""Cấu hình chung, lược đồ bảng staging, chuyển bản ghi Kafka -> dòng, ghi RUN# vào job_log.

Không import pyiceberg / pyarrow ở cấp module: test thuần và máy không có thư viện vẫn import được.
"""

from __future__ import annotations

import datetime as dt
import json
import os
import socket
import time
import uuid
from dataclasses import dataclass, field
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation
from typing import Any, Dict, List, Optional

# ---- cấu hình (biến môi trường trên máy nguồn: /opt/fingraph/.env + scripts/stream-job.sh repo hạ tầng) ----
TOPIC = "card.authorizations"
GROUP = "fingraph-src-stream-iceberg"  # ACL fingraph-lake-sink cho group tiền tố fingraph-src-
DATABASE = os.environ.get("STREAM_DATABASE", "stg_stream")
TABLE = "card_events"
SINK_JOB = "stm.card_events_iceberg"
DYNAMO_JOB = "stm.card_profile_dynamo"
OFFSETS_KEY = "fingraph.kafka.offsets"  # thuộc tính snapshot: {"<partition>": offset kế tiếp}
SEEK_KEY = "CKPT#SEEK"  # src-job-log, job_name = SINK_JOB: app yêu cầu đọc lại từ offset / thời điểm (apps/web/streamjobs.py)
RETENTION_DAYS = 7
SNAPSHOT_KEEP_HOURS = 24
LOG_TTL_DAYS = 14


def env(name: str, default: Optional[str] = None) -> str:
    v = os.environ.get(name, default)
    if v is None or v == "":
        raise SystemExit(f"Thiếu biến môi trường {name}")
    return v


def now() -> dt.datetime:
    return dt.datetime.now(dt.timezone.utc)


def iso(ts: Optional[dt.datetime] = None) -> str:
    return (ts or now()).isoformat(timespec="seconds")


# ---- lược đồ staging: KHÔNG có cột PII (tên, địa chỉ, nghề, ngày sinh chủ thẻ ở silver_cards, có che theo vai trò) ----
# (tên, kiểu, bắt buộc, ghi chú)
COLUMNS = (
    ("trans_num", "string", True, "Mã giao dịch (khoá)"),
    ("card_token", "string", False, "md5(số thẻ), nối silver_corebank.card"),
    ("cc_num_masked", "string", False, "Số thẻ đã che"),
    ("merchant", "string", False, "Đơn vị chấp nhận thẻ"),
    ("category", "string", False, "Nhóm ngành merchant"),
    ("amount", "decimal", False, "Số tiền (CZK)"),
    ("trans_ts", "timestamp", False, "Thời điểm giao dịch (giờ máy phát)"),
    ("unix_time", "long", False, "Thời điểm giao dịch, epoch giây"),
    ("city", "string", False, "Thành phố chủ thẻ"),
    ("state", "string", False, "Vùng"),
    ("lat", "double", False, "Vĩ độ chủ thẻ (làm tròn 4 số)"),
    ("lon", "double", False, "Kinh độ chủ thẻ"),
    ("merch_lat", "double", False, "Vĩ độ merchant"),
    ("merch_lon", "double", False, "Kinh độ merchant"),
    ("kafka_partition", "int", True, "Partition Kafka"),
    ("kafka_offset", "long", True, "Offset Kafka"),
    ("kafka_ts", "timestamptz", False, "Lúc Redpanda nhận bản ghi"),
    ("ingested_at", "timestamptz", True, "Lúc lô được ghi vào staging"),
)


def iceberg_schema():
    from pyiceberg.schema import Schema
    from pyiceberg.types import (DecimalType, DoubleType, IntegerType, LongType, NestedField, StringType,
                                 TimestampType, TimestamptzType)

    kinds = {"string": StringType(), "decimal": DecimalType(18, 2), "timestamp": TimestampType(), "long": LongType(),
             "double": DoubleType(), "int": IntegerType(), "timestamptz": TimestamptzType()}
    return Schema(*[NestedField(i + 1, n, kinds[k], required=req, doc=doc) for i, (n, k, req, doc) in enumerate(COLUMNS)])


def arrow_schema():
    import pyarrow as pa

    kinds = {"string": pa.string(), "decimal": pa.decimal128(18, 2), "timestamp": pa.timestamp("us"), "long": pa.int64(),
             "double": pa.float64(), "int": pa.int32(), "timestamptz": pa.timestamp("us", tz="UTC")}
    return pa.schema([pa.field(n, kinds[k], nullable=not req) for n, k, req, _ in COLUMNS])


def partition_spec():
    from pyiceberg.partitioning import PartitionField, PartitionSpec
    from pyiceberg.transforms import DayTransform

    ingested = [i + 1 for i, c in enumerate(COLUMNS) if c[0] == "ingested_at"][0]
    return PartitionSpec(PartitionField(source_id=ingested, field_id=1000, transform=DayTransform(), name="ingested_day"))


def _num(v: Any, cast=float) -> Any:
    try:
        return None if v is None or v == "" else cast(v)
    except (TypeError, ValueError):
        return None


def _amount(v: Any) -> Optional[Decimal]:
    try:
        return None if v is None or v == "" else Decimal(str(v)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
    except (InvalidOperation, ValueError):
        return None


def _ts(v: Any) -> Optional[dt.datetime]:
    try:
        return dt.datetime.strptime(str(v), "%Y-%m-%d %H:%M:%S") if v else None
    except ValueError:
        return None


def to_row(value: Optional[bytes], partition: int, offset: int, kafka_ts_ms: Optional[int],
           ingested_at: dt.datetime) -> Optional[Dict[str, Any]]:
    """Một bản ghi card.authorizations (JSON tên cột Sparkov) -> dòng staging; None = bản ghi hỏng (đếm, bỏ qua)."""
    try:
        e = json.loads(value or b"")
    except (ValueError, UnicodeDecodeError):
        return None
    if not isinstance(e, dict) or not e.get("trans_num"):
        return None
    return {
        "trans_num": str(e["trans_num"]), "card_token": e.get("card_token"), "cc_num_masked": e.get("cc_num"),
        "merchant": e.get("merchant"), "category": e.get("category"), "amount": _amount(e.get("amt")),
        "trans_ts": _ts(e.get("trans_date_trans_time")), "unix_time": _num(e.get("unix_time"), int),
        "city": e.get("city"), "state": e.get("state"), "lat": _num(e.get("lat")), "lon": _num(e.get("long")),
        "merch_lat": _num(e.get("merch_lat")), "merch_lon": _num(e.get("merch_long")),
        "kafka_partition": int(partition), "kafka_offset": int(offset),
        "kafka_ts": dt.datetime.fromtimestamp(kafka_ts_ms / 1000, dt.timezone.utc) if kafka_ts_ms else None,
        "ingested_at": ingested_at,
    }


def to_arrow(rows: List[Dict[str, Any]]):
    import pyarrow as pa

    return pa.Table.from_pylist(rows, schema=arrow_schema())


# ---- Iceberg: mở / tạo bảng ----

def catalog():
    """Glue Catalog (Lake Formation kiểm quyền trên GetTable / UpdateTable); file ghi thẳng S3 bằng instance role."""
    from pyiceberg.catalog import load_catalog

    region = env("AWS_REGION")
    return load_catalog("glue", **{"type": "glue", "glue.region": region, "s3.region": region})


def open_table(cat, location: Optional[str] = None):
    """Bảng staging; chưa có thì tạo (format v2, zstd). location mặc định: s3://<bucket>/track-a/stg_stream/card_events."""
    ident = f"{DATABASE}.{TABLE}"
    loc = location or f"s3://{env('S3_BUCKET')}/track-a/{DATABASE}/{TABLE}"
    return cat.create_table_if_not_exists(
        ident, schema=iceberg_schema(), location=loc, partition_spec=partition_spec(),
        properties={"format-version": "2", "write.parquet.compression-codec": "zstd",
                    "comment": "Staging giao dịch thẻ từ Kafka, chỉ append, giữ 7 ngày (streaming.iceberg_sink)"})


def snapshot_offsets(table) -> Dict[int, int]:
    """Offset kế tiếp từng partition theo snapshot MỚI NHẤT có ghi offset (append và cả delete dọn hạn)."""
    snaps = sorted(table.snapshots(), key=lambda s: (s.timestamp_ms, s.sequence_number or 0), reverse=True)
    for s in snaps:
        raw = (s.summary.additional_properties if s.summary else {}).get(OFFSETS_KEY)
        if raw:
            return {int(k): int(v) for k, v in json.loads(raw).items()}
    return {}


# ---- RUN# vào job_log (cùng khuôn sourcing.state: trang Workspace / Giám sát đọc được) ----

@dataclass
class Stats:
    records_read: int = 0
    records_written: int = 0
    rejected: int = 0
    batches: int = 0
    files_written: int = 0
    started: dt.datetime = field(default_factory=now)
    extra: Dict[str, Any] = field(default_factory=dict)


def _ddb(v: Any) -> Any:
    if isinstance(v, float):
        return Decimal(str(v))
    if isinstance(v, dict):
        return {k: _ddb(x) for k, x in v.items() if x is not None}
    if isinstance(v, list):
        return [_ddb(x) for x in v]
    return v


def run_item(job: str, stats: Stats, status: str, error: str = "", watermarks: Optional[Dict[str, Any]] = None,
             ended: Optional[dt.datetime] = None) -> Dict[str, Any]:
    ended = ended or now()
    rid = uuid.uuid4().hex[:12]
    return _ddb({
        "job_name": job, "run_key": f"RUN#{iso(stats.started)}#{rid}", "run_id": rid, "status": status,
        "started_at": iso(stats.started), "ended_at": iso(ended),
        "duration_seconds": round((ended - stats.started).total_seconds(), 2),
        "records_read": stats.records_read, "records_written": stats.records_written, "batches": stats.batches,
        "files_written": stats.files_written, "err": error[:4000],
        "watermarks": {str(k): str(v) for k, v in (watermarks or {}).items()},
        "metrics": {"rejected": stats.rejected, **stats.extra},
        "host": socket.gethostname(), "release": os.environ.get("ETL_RELEASE", ""),
        "expires_at": int(time.time()) + LOG_TTL_DAYS * 86400,
    })


def put_run(log_table, item: Dict[str, Any]) -> None:
    try:
        log_table.put_item(Item=item)
    except Exception as e:  # noqa: BLE001  (nhật ký hỏng không được làm dừng luồng)
        print(f"!! khong ghi duoc RUN# {item.get('job_name')}: {e}", flush=True)
