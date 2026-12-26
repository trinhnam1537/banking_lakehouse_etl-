"""Checkpoint của job: xem, lùi về bản cũ, đặt tay, xoá (để kéo lại dữ liệu khi có sự cố).

Định dạng đúng như sourcing/state.py (bảng <prefix>-src-job-log):
- CKPT#LATEST: mốc hiện hành, `watermarks` = map partition -> giá trị ("default" cho nguồn thường, "0","1".. cho Kafka:
  offset của bản tin CUỐI đã xử lý, lần chạy sau đọc từ offset + 1, sourcing/readers/kafka.py). Không có TTL.
- CKPT#<iso micro>#<run_id>: lịch sử mỗi lần tiến mốc, TTL 90 ngày.
Riêng stm.card_profile_dynamo (streaming/dynamo_upsert.py) giữ một mốc `watermark` (ISO ingested_at) trong CKPT#LATEST.

An toàn:
- chỉ sửa khi job KHÔNG chạy được giữa chừng: job qua orchestrator phải đang tạm dừng lịch và không có lần chạy RUNNING;
  job chạy trên máy Kafka (kafka-sink: runtime.profile edge, stream-dynamo) phải tắt timer / service trước;
- ghi có điều kiện updated_at = bản đang xem (hai người không ghi đè nhau);
- mỗi thao tác thêm một bản lịch sử CKPT#<iso>#manual-<người> kèm mốc cũ: luôn lùi lại được.
"""

from __future__ import annotations

import datetime as dt
import json
import re
import time
from decimal import Decimal
from typing import Any, Dict, List, Optional

LATEST = "CKPT#LATEST"
TTL_DAYS = 90
EDGE_UNITS = ("fingraph-kafka-sink.timer", "fingraph-kafka-sink.service")
# Job streaming có checkpoint ở src-job-log (job_name = id đầy đủ)
STREAM = {"stm.card_profile_dynamo": {"type": "timestamp", "single": True,
                                      "units": ("fingraph-stream-dynamo.timer", "fingraph-stream-dynamo.service"),
                                      "note": "Mốc = ingested_at lớn nhất đã đẩy sang DynamoDB. Lùi mốc thì lần chạy sau đẩy lại "
                                              "(txn-state ghi đè theo trans_num, hồ sơ thẻ có điều kiện last_ts nên không lùi)."}}
CKPT_JOB = re.compile(r"^src\.[a-z0-9_]{1,80}$|^stm\.card_profile_dynamo$")
TOPIC = re.compile(r"^[A-Za-z0-9._-]{1,200}$")


class Refused(Exception):
    """Không làm được lúc này (job đang chạy, chưa tạm dừng, bản đã đổi): 409."""


def _now() -> dt.datetime:
    return dt.datetime.now(dt.timezone.utc)


def _plain(v: Any) -> Any:
    if isinstance(v, Decimal):
        return int(v) if v % 1 == 0 else float(v)
    if isinstance(v, dict):
        return {k: _plain(x) for k, x in v.items()}
    if isinstance(v, list):
        return [_plain(x) for x in v]
    return v


def _conf(item: Optional[Dict[str, Any]]) -> Dict[str, Any]:
    raw = (item or {}).get("config")
    if isinstance(raw, str):
        try:
            return json.loads(raw)
        except ValueError:
            return {}
    return raw if isinstance(raw, dict) else {}


def spec(job_id: str, item: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    """Thuần. Kiểu mốc + nơi chạy của job: quyết định cách kiểm, cách sửa và điều kiện an toàn."""
    if job_id in STREAM:
        s = STREAM[job_id]
        return {"job_name": job_id, "type": s["type"], "single": True, "runner": "kafka-machine", "units": list(s["units"]),
                "topic": None, "note": s["note"], "mode": "cdc1"}
    if not CKPT_JOB.match(job_id):
        raise LookupError("Job này không có checkpoint (silver chạy theo manifest: dùng Backfill).")
    c = _conf(item)
    cdc = c.get("cdc") or {}
    mode = str(cdc.get("mode") or "cdc1").lower()
    kafka = str(c.get("source_type") or "").lower() == "kafka"
    edge = str((c.get("runtime") or {}).get("profile") or "") == "edge"
    t = "offset" if kafka else str(cdc.get("watermark_type") or "timestamp")
    note = ("Mốc = offset bản tin CUỐI đã xử lý của từng partition; lần chạy sau đọc từ offset + 1. Xoá mốc: đọc lại từ "
            f"{(c.get('kafka') or {}).get('auto_offset_reset', 'earliest')} của topic." if kafka else
            f"Mốc = giá trị lớn nhất của cột {cdc.get('watermark_column') or '?'} đã kéo ({t}). Lần chạy sau lọc > mốc. Xoá mốc: kéo lại toàn bộ.")
    if mode == "cdc5":
        note = "Nguồn full snapshot (cdc5): mỗi lần chạy kéo lại toàn bộ, mốc không ảnh hưởng."
    return {"job_name": job_id.split(".", 1)[1], "type": t, "single": False, "runner": "kafka-machine" if edge else "orchestrator",
            "units": list(EDGE_UNITS) if edge else [], "topic": (c.get("kafka") or {}).get("topic") if kafka else None,
            "note": note, "mode": mode, "column": cdc.get("watermark_column")}


def _marks(item: Optional[Dict[str, Any]], single: bool) -> Dict[str, str]:
    if not item:
        return {}
    if single:
        return {"default": str(item["watermark"])} if item.get("watermark") else {}
    return {str(k): str(v) for k, v in (item.get("watermarks") or {}).items()}


def _row(item: Dict[str, Any], single: bool) -> Dict[str, Any]:
    i = _plain(item)
    return {"key": i["run_key"], "watermarks": _marks(i, single), "run_id": i.get("run_id"), "updated_at": i.get("updated_at"),
            "status": i.get("source_status") or ("MANUAL" if i.get("manual_by") else None), "by": i.get("manual_by"),
            "action": i.get("manual_action"), "previous": i.get("previous")}


def view(table, sp: Dict[str, Any], limit: int = 20) -> Dict[str, Any]:
    from boto3.dynamodb.conditions import Key

    name = sp["job_name"]
    latest = table.get_item(Key={"job_name": name, "run_key": LATEST}, ConsistentRead=True).get("Item")
    r = table.query(KeyConditionExpression=Key("job_name").eq(name) & Key("run_key").begins_with("CKPT#"), ScanIndexForward=False, Limit=limit + 1)
    hist = [_row(i, sp["single"]) for i in r.get("Items", []) if i["run_key"] != LATEST][:limit]
    return {"spec": sp, "latest": _row(latest, sp["single"]) if latest else None, "history": hist}


# ------------------------------------------------------------------ kiểm giá trị

def _parse_ts(v: str) -> dt.datetime:
    s = v.strip().replace(" ", "T")
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    t = dt.datetime.fromisoformat(s)
    return t if t.tzinfo else t.replace(tzinfo=dt.timezone.utc)


def normalize(sp: Dict[str, Any], marks: Dict[str, Any], current: Optional[Dict[str, str]] = None, only_back: bool = True) -> Dict[str, str]:
    """Thuần. Kiểm và chuẩn hoá mốc mới theo kiểu; only_back: không cho vượt mốc hiện tại (lùi để kéo lại, không bỏ qua dữ liệu)."""
    if not marks:
        raise ValueError("Chưa có mốc nào. Muốn kéo lại toàn bộ thì dùng Xoá checkpoint.")
    out: Dict[str, str] = {}
    cur = current or {}
    for k, v in marks.items():
        k, v = str(k).strip(), str(v if v is not None else "").strip()
        if not v:
            raise ValueError(f"Partition {k}: trống.")
        t = sp["type"]
        if t == "offset":
            if not k.isdigit():
                raise ValueError(f"Partition Kafka phải là số, nhận '{k}'.")
            if not re.fullmatch(r"-?\d+", v) or int(v) < -1:
                raise ValueError(f"Partition {k}: offset phải là số nguyên ≥ -1 (-1 = đọc lại từ offset 0).")
            v = str(int(v))
            if only_back and k in cur and int(v) > int(cur[k]):
                raise ValueError(f"Partition {k}: {v} vượt mốc hiện tại {cur[k]} (sẽ bỏ qua dữ liệu). Bỏ chọn 'chỉ lùi' nếu thật sự muốn.")
        elif t == "timestamp":
            try:
                ts = _parse_ts(v)
            except ValueError:
                raise ValueError(f"Partition {k}: '{v}' không phải thời điểm ISO (vd. 2026-12-26T10:00:00Z).") from None
            if ts > _now() + dt.timedelta(minutes=5):
                raise ValueError(f"Partition {k}: thời điểm ở tương lai.")
            if only_back and k in cur:
                try:
                    now_mark: Optional[dt.datetime] = _parse_ts(cur[k])
                except ValueError:
                    now_mark = None
                if now_mark and ts > now_mark:
                    raise ValueError(f"Partition {k}: {v} sau mốc hiện tại {cur[k]}. Bỏ chọn 'chỉ lùi' nếu thật sự muốn.")
            v = ts.isoformat()
        elif t == "int":
            if not re.fullmatch(r"-?\d+", v):
                raise ValueError(f"Partition {k}: mốc phải là số nguyên.")
            if only_back and k in cur and re.fullmatch(r"-?\d+", cur[k]) and int(v) > int(cur[k]):
                raise ValueError(f"Partition {k}: {v} vượt mốc hiện tại {cur[k]}.")
        out[k] = v
    if sp["single"]:
        if set(out) != {"default"}:
            raise ValueError("Job này chỉ có một mốc (default).")
    return out


# ------------------------------------------------------------------ điều kiện an toàn

def guard(sp: Dict[str, Any], item: Optional[Dict[str, Any]], recent: List[Dict[str, Any]], units: Optional[List[Dict[str, Any]]]) -> Optional[str]:
    """Thuần. None = được sửa; chuỗi = lý do chưa được (kèm việc cần làm)."""
    if any(str(r.get("status")) in ("RUNNING", "STARTING") for r in recent[:3]):
        return "Job đang có lần chạy RUNNING. Dừng lần chạy (hoặc chờ xong) rồi sửa mốc."
    if sp["runner"] == "kafka-machine":
        if units is None:
            return None            # máy Kafka tắt: không có gì đang chạy
        on = [u["unit"] for u in units if u["unit"] in sp["units"] and u.get("active") in ("active", "activating", "reloading")]
        if on:
            return f"Job chạy trên máy Kafka và đang bật ({', '.join(on)}). Tắt job ở Workspace › Streaming (hoặc tắt luồng) rồi sửa mốc."
        return None
    if not (item or {}).get("paused"):
        return "Tạm dừng lịch của job trước (nút Tạm dừng lịch), để lịch không chạy giữa lúc đang sửa mốc."
    return None


# ------------------------------------------------------------------ ghi

def _history(table, sp, marks: Dict[str, str], previous: Optional[Dict[str, str]], who: str, action: str, now: dt.datetime) -> None:
    item = {"job_name": sp["job_name"], "run_key": f"CKPT#{now.isoformat(timespec='microseconds')}#manual-{who}"[:1000],
            "watermarks": marks, "previous": previous or {}, "run_id": f"manual-{who}", "updated_at": now.isoformat(timespec="seconds"),
            "source_status": "MANUAL", "manual_by": who, "manual_action": action, "expires_at": int(time.time()) + TTL_DAYS * 86400}
    table.put_item(Item=item)


def _cond(expect: Optional[str]) -> Dict[str, Any]:
    if expect:
        return {"ConditionExpression": "updated_at = :e", "ExpressionAttributeValues": {":e": expect}}
    return {"ConditionExpression": "attribute_not_exists(run_key)"}


def _conflict(e: Exception) -> bool:
    return "ConditionalCheckFailed" in type(e).__name__ or "ConditionalCheckFailed" in str(e)


def write(table, sp: Dict[str, Any], marks: Dict[str, str], expect: Optional[str], who: str, action: str,
          now: Optional[dt.datetime] = None) -> Dict[str, Any]:
    now = now or _now()
    old = table.get_item(Key={"job_name": sp["job_name"], "run_key": LATEST}, ConsistentRead=True).get("Item")
    previous = _marks(_plain(old), sp["single"]) if old else None
    at = now.isoformat(timespec="seconds")
    if sp["single"]:
        item = {"job_name": sp["job_name"], "run_key": LATEST, "watermark": marks["default"], "updated_at": at, "rows": 0,
                "manual_by": who, "manual_action": action}
    else:
        item = {"job_name": sp["job_name"], "run_key": LATEST, "watermarks": marks, "run_id": f"manual-{who}", "updated_at": at,
                "source_status": "MANUAL", "manual_by": who, "manual_action": action}
    try:
        table.put_item(Item=item, **_cond(expect))
    except Exception as e:  # noqa: BLE001
        if _conflict(e):
            raise Refused("Checkpoint vừa đổi (job chạy hoặc người khác sửa). Tải lại rồi làm lại.") from None
        raise
    _history(table, sp, marks, previous, who, action, now)
    return {"ok": True, "action": action, "watermarks": marks, "previous": previous, "updated_at": at}


def reset(table, sp: Dict[str, Any], expect: Optional[str], who: str, now: Optional[dt.datetime] = None) -> Dict[str, Any]:
    now = now or _now()
    old = table.get_item(Key={"job_name": sp["job_name"], "run_key": LATEST}, ConsistentRead=True).get("Item")
    if not old:
        return {"ok": True, "action": "reset", "previous": None, "note": "Job chưa có checkpoint."}
    previous = _marks(_plain(old), sp["single"])
    try:
        table.delete_item(Key={"job_name": sp["job_name"], "run_key": LATEST}, **_cond(expect or str(old.get("updated_at") or "")))
    except Exception as e:  # noqa: BLE001
        if _conflict(e):
            raise Refused("Checkpoint vừa đổi (job chạy hoặc người khác sửa). Tải lại rồi làm lại.") from None
        raise
    _history(table, sp, {}, previous, who, "reset", now)
    return {"ok": True, "action": "reset", "previous": previous}


def history_marks(table, sp: Dict[str, Any], key: str) -> Dict[str, str]:
    if not key.startswith("CKPT#") or key == LATEST:
        raise LookupError("Không có bản checkpoint này.")
    it = table.get_item(Key={"job_name": sp["job_name"], "run_key": key}).get("Item")
    if not it:
        raise LookupError("Không có bản checkpoint này (có thể đã hết hạn 90 ngày).")
    m = _marks(_plain(it), sp["single"])
    if not m:
        m = {str(k): str(v) for k, v in (_plain(it).get("previous") or {}).items()} if it.get("manual_action") == "reset" else {}
    if not m:
        raise Refused("Bản này không có mốc để lùi về.")
    return m


# ------------------------------------------------------------------ Kafka: offset theo thời điểm (lệnh SSM cố định)

def offsets_script(topic: str, partitions: List[int], ts_ms: int) -> str:
    if not TOPIC.match(topic or ""):
        raise ValueError("Tên topic không hợp lệ.")
    ps = [int(p) for p in partitions]
    ts = int(ts_ms)
    lines = [f"timeout 8 /opt/fingraph/bin/rpk topic consume {topic} -p {p} -o @{ts} -n 1 -f 'OFF %p %o\\n' 2>/dev/null || echo 'OFF {p} none'"
             for p in ps]
    return "; ".join(lines)


def parse_offsets(output: str) -> Dict[str, Optional[int]]:
    """Thuần. 'OFF <p> <offset|none>' -> partition -> offset bản tin đầu tiên tại / sau thời điểm (None = chưa có tin nào sau đó)."""
    out: Dict[str, Optional[int]] = {}
    for line in (output or "").splitlines():
        p = line.split()
        if len(p) == 3 and p[0] == "OFF" and p[1].isdigit():
            if p[2].isdigit():
                out[p[1]] = int(p[2])
            else:
                out.setdefault(p[1], None)
    return out


def marks_for_time(found: Dict[str, Optional[int]], current: Dict[str, str]) -> Dict[str, str]:
    """Thuần. Offset bản tin đầu tiên sau thời điểm -> mốc (offset - 1: lần chạy sau đọc từ chính bản tin đó).
    Partition không có tin nào sau thời điểm: giữ mốc hiện tại."""
    out = {}
    for p, off in found.items():
        if off is not None:
            out[p] = str(off - 1)
        elif p in current:
            out[p] = current[p]
    return out
