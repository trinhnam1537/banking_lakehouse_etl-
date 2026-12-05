"""Hai bảng DynamoDB: job_config (cấu hình tĩnh) và job_log (RUN#, CKPT#<iso>, CKPT#LATEST); PARTIAL sau mỗi N lô để backlog lớn vẫn tiến.
CKPT#LATEST cố ý không có TTL (expires_at) để mốc hiện hành sống mãi trong khi nhật ký tự dọn."""

from __future__ import annotations

import datetime as dt
import os
import socket
import time
import uuid
from dataclasses import dataclass, field
from decimal import Decimal
from typing import Any, Dict, List, Optional

import boto3
from boto3.dynamodb.conditions import Key

LOG_TTL_DAYS = 90
CKPT_LATEST_SK = "CKPT#LATEST"

# Ghi ảnh chụp tiến độ sau mỗi ngần này lô. Nhỏ quá thì tốn write; lớn quá
# thì job chết mất nhiều tiến độ. 20 lô ~ vài trăm nghìn bản ghi là cân bằng.
PARTIAL_EVERY_N_BATCHES = 20


def _now() -> dt.datetime:
    return dt.datetime.now(dt.timezone.utc)


def _iso(ts: Optional[dt.datetime] = None) -> str:
    return (ts or _now()).isoformat(timespec="seconds")


def _ttl(days: int = LOG_TTL_DAYS) -> int:
    return int(time.time()) + days * 86400


def _clean(node: Any) -> Any:
    """Chuẩn hoá kiểu cho DynamoDB: float -> Decimal, bỏ giá trị None."""
    if isinstance(node, float):
        return Decimal(str(node))
    if isinstance(node, dict):
        return {k: _clean(v) for k, v in node.items() if v is not None}
    if isinstance(node, list):
        return [_clean(v) for v in node]
    return node


def _plain(node: Any) -> Any:
    """Ngược lại: Decimal -> int/float để code Python dùng bình thường."""
    if isinstance(node, Decimal):
        return int(node) if node % 1 == 0 else float(node)
    if isinstance(node, dict):
        return {k: _plain(v) for k, v in node.items()}
    if isinstance(node, list):
        return [_plain(v) for v in node]
    return node


# ===================== BẢNG 1 — JOB CONFIG =====================


class JobConfigStore:
    """Đọc cấu hình job lúc chạy; git là nguồn chân lý, đừng sửa item bằng tay vì sẽ bị ghi đè."""

    def __init__(self, table_name: str, client=None):
        self.table_name = table_name
        self._table = (client or boto3.resource("dynamodb")).Table(table_name)

    @staticmethod
    def _decode(item: Dict[str, Any]) -> Dict[str, Any]:
        """Bóc `config` từ chuỗi JSON (lưu một chuỗi vì Terraform khó ghi map lồng DynamoDB); `enabled`, `schedule_expression` vẫn ở cấp cao nhất."""
        out = _plain(dict(item))
        raw = out.get("config")
        if isinstance(raw, str):
            import json

            try:
                out["config"] = json.loads(raw)
            except ValueError:
                out["config"] = {}
        return out

    def get(self, job_name: str) -> Optional[Dict[str, Any]]:
        item = self._table.get_item(Key={"job_name": job_name}).get("Item")
        return self._decode(item) if item else None

    def list_enabled(self) -> List[Dict[str, Any]]:
        """Mọi job đang bật (Scan: bảng chỉ vài chục item, không cần GSI)."""
        items: List[Dict[str, Any]] = []
        kwargs: Dict[str, Any] = {
            "FilterExpression": "enabled = :t",
            "ExpressionAttributeValues": {":t": True},
        }
        while True:
            resp = self._table.scan(**kwargs)
            items.extend(self._decode(i) for i in resp.get("Items", []))
            if "LastEvaluatedKey" not in resp:
                return items
            kwargs["ExclusiveStartKey"] = resp["LastEvaluatedKey"]

    def mark_dispatched(self, job_name: str, run_id: str) -> None:
        """Ghi thời điểm điều phối gần nhất (trạng thái điều phối, không phải kết quả chạy)."""
        self._table.update_item(
            Key={"job_name": job_name},
            UpdateExpression="SET last_dispatched_at = :t, last_dispatch_run_id = :r",
            ExpressionAttributeValues={":t": _iso(), ":r": run_id},
        )


# ===================== BẢNG 2 — JOB LOG (kiêm luôn checkpoint) =====================


@dataclass
class Checkpoint:
    """Mốc hiện hành từ `CKPT#LATEST`: map partition -> giá trị ("default" hoặc mỗi partition Kafka một khoá) trong một item."""

    job_name: str
    watermarks: Dict[str, str] = field(default_factory=dict)
    run_id: str = ""
    updated_at: str = ""
    source_status: str = ""  # SUCCESS hoac PARTIAL — lan ghi nao sinh ra moc nay

    def get(self, partition: str = "default") -> Optional[str]:
        return self.watermarks.get(partition)

    @property
    def is_empty(self) -> bool:
        return not self.watermarks


@dataclass
class RunStats:
    records_read: int = 0
    records_written: int = 0
    bytes_written: int = 0
    files_written: int = 0
    batches: int = 0
    pages_fetched: int = 0


class JobLogStore:
    def __init__(self, table_name: str, client=None):
        self.table_name = table_name
        self._table = (client or boto3.resource("dynamodb")).Table(table_name)

    @staticmethod
    def new_run_id() -> str:
        return uuid.uuid4().hex[:16]

    # ---------- checkpoint ----------

    def read_checkpoint(self, job_name: str) -> Checkpoint:
        """Một GetItem trên `CKPT#LATEST`, không phụ thuộc số lần chạy hỏng."""
        item = self._table.get_item(
            Key={"job_name": job_name, "run_key": CKPT_LATEST_SK}
        ).get("Item")
        if not item:
            return Checkpoint(job_name=job_name)
        return Checkpoint(
            job_name=job_name,
            watermarks={k: str(v) for k, v in (item.get("watermarks") or {}).items()},
            run_id=item.get("run_id", ""),
            updated_at=item.get("updated_at", ""),
            source_status=item.get("source_status", ""),
        )

    def advance_checkpoint(
        self, job_name: str, run_id: str, watermarks: Dict[str, str], status: str
    ) -> None:
        """Tiến mốc (CHỈ với PARTIAL/SUCCESS): ghi đè `CKPT#LATEST` + thêm `CKPT#<iso>` có TTL; MERGE map để không xoá mốc partition khác."""
        if status not in ("PARTIAL", "SUCCESS"):
            raise ValueError(f"advance_checkpoint chi nhan PARTIAL/SUCCESS, nhan '{status}'")

        current = self.read_checkpoint(job_name)
        merged = {**current.watermarks, **{k: str(v) for k, v in watermarks.items()}}
        now = _iso()

        self._table.put_item(Item=_clean({
            "job_name": job_name,
            "run_key": CKPT_LATEST_SK,
            "watermarks": merged,
            "run_id": run_id,
            "updated_at": now,
            "source_status": status,
            # KHONG co expires_at -> TTL khong dong toi
        }))

        # Khoa lich su chinh xac toi micro giay: nhieu anh chup PARTIAL trong
        # cung mot giay cua cung lan chay se ghi de len nhau neu chi toi giay.
        history_ts = _now().isoformat(timespec="microseconds")
        self._table.put_item(Item=_clean({
            "job_name": job_name,
            "run_key": f"CKPT#{history_ts}#{run_id}",
            "watermarks": merged,
            "run_id": run_id,
            "updated_at": now,
            "source_status": status,
            "expires_at": _ttl(),
        }))

    def reset_checkpoint(self, job_name: str) -> None:
        """Xoá mốc để buộc job kéo lại từ đầu."""
        self._table.delete_item(Key={"job_name": job_name, "run_key": CKPT_LATEST_SK})

    # ---------- vòng đời một lần chạy ----------

    def start_run(self, job_name: str, run_id: str, config_summary: Dict[str, Any]) -> str:
        """Ghi bản ghi RUNNING ngay lúc bắt đầu để job bị giết vì timeout vẫn để lại dấu vết."""
        run_key = f"RUN#{_iso()}#{run_id}"
        self._table.put_item(Item=_clean({
            "job_name": job_name,
            "run_key": run_key,
            "run_id": run_id,
            "status": "RUNNING",
            "started_at": _iso(),
            "host": socket.gethostname(),
            "glue_job_run_id": os.environ.get("GLUE_RUN_ID", ""),
            "config": config_summary,
            "expires_at": _ttl(),
        }))
        return run_key

    def finish_run(
        self,
        job_name: str,
        run_key: str,
        status: str,
        stats: RunStats,
        watermarks: Optional[Dict[str, str]] = None,
        error: str = "",
    ) -> None:
        started = dt.datetime.fromisoformat(run_key.split("#")[1])
        duration = (_now() - started).total_seconds()

        self._table.update_item(
            Key={"job_name": job_name, "run_key": run_key},
            UpdateExpression=(
                "SET #s = :s, ended_at = :e, duration_seconds = :d, "
                "records_read = :rr, records_written = :rw, bytes_written = :bw, "
                "files_written = :fw, batches = :b, err = :err, watermarks = :wm"
            ),
            # "status" la tu khoa danh rieng cua DynamoDB -> phai dat bi danh
            ExpressionAttributeNames={"#s": "status"},
            ExpressionAttributeValues=_clean({
                ":s": status,
                ":e": _iso(),
                ":d": Decimal(str(round(duration, 2))),
                ":rr": stats.records_read,
                ":rw": stats.records_written,
                ":bw": stats.bytes_written,
                ":fw": stats.files_written,
                ":b": stats.batches,
                ":err": error[:4000],  # DynamoDB gioi han 400KB moi item
                ":wm": watermarks or {},
            }),
        )

    def record_orch_result(
        self, job_name: str, run_id: str, status: str, manifest: Optional[str] = None
    ) -> bool:
        """Báo kết quả nghiệp vụ (dữ liệu, manifest) về `ORCH#<run_id>`; chỉ cập nhật khi item ĐÃ tồn tại, không thì trả False."""
        from botocore.exceptions import ClientError

        expr = "SET run_status = :s, run_finished_at = :t"
        values: Dict[str, Any] = {":s": status, ":t": _iso()}
        if manifest:
            expr += ", manifest = :m"
            values[":m"] = manifest
        try:
            self._table.update_item(
                Key={"job_name": job_name, "run_key": f"ORCH#{run_id}"},
                UpdateExpression=expr,
                ConditionExpression="attribute_exists(run_key)",
                ExpressionAttributeValues=values,
            )
            return True
        except ClientError as e:
            if e.response["Error"]["Code"] == "ConditionalCheckFailedException":
                return False
            raise

    def recent_runs(self, job_name: str, limit: int = 20) -> List[Dict[str, Any]]:
        resp = self._table.query(
            KeyConditionExpression=(
                Key("job_name").eq(job_name) & Key("run_key").begins_with("RUN#")
            ),
            ScanIndexForward=False,  # moi nhat truoc
            Limit=limit,
        )
        return [_plain(i) for i in resp.get("Items", [])]

    def last_success(self, job_name: str) -> Optional[Dict[str, Any]]:
        """Lần chạy thành công gần nhất, dùng khi điều tra sự cố."""
        for item in self.recent_runs(job_name, limit=100):
            if item.get("status") == "SUCCESS":
                return item
        return None
