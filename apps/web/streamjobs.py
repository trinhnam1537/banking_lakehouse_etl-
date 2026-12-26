"""Job streaming trên máy Kafka như job thật: flow, trạng thái từng unit, lần chạy, cấu hình YAML + hotfix, bật / tắt từng job,
kéo lại dữ liệu (lùi offset Kafka).

Nơi giữ mốc của từng job (khác nhau, nên cách kéo lại khác nhau):
- card_events_iceberg: offset Kafka trong snapshot Iceberg -> app ghi CKPT#SEEK (src-job-log) rồi khởi động lại service;
  streaming/iceberg_sink.py áp lúc assign, xoá sau lô đầu. Staging chỉ append: dòng kéo lại bị trùng, dynamo_upsert gộp theo trans_num.
- card_profile_dynamo: CKPT#LATEST.watermark (ingested_at) -> sửa ở panel Checkpoint (apps/web/checkpoints.py).
- clickhouse_ingest: offset của consumer group trong Redpanda -> tạm dừng ingest, `rpk group seek --to <ms>`, chạy lại.
  rt.card_events / rt.card_alerts là ReplacingMergeTree: bản kéo lại tự gộp.
- kafka_sink = job sourcing src.cards_authorizations (mốc offset trong CKPT#LATEST): trang job sourcing.
Mọi lệnh trên máy là chuỗi cố định app dựng (tên unit theo danh sách, số nguyên đã kiểm), gửi bằng SSM AWS-RunShellScript.
"""

from __future__ import annotations

import datetime as dt
import json
import time
from typing import Any, Dict, List, Optional

from streaming import config as SC

RT = "/opt/fingraph/realtime/clickhouse/sql"
CH = "cd /opt/fingraph && docker compose exec -T clickhouse clickhouse-client"
SEEK_KEY = "CKPT#SEEK"
HOTFIX_KEY = SC.HOTFIX_KEY

JOBS: Dict[str, Dict[str, Any]] = {
    "cards_producer": {
        "label": "Producer giao dịch thẻ", "kind": "service", "unit": "fingraph-cards-stream.service",
        "summary": "Mô phỏng giao dịch thẻ kiểu Sparkov, đẩy vào Redpanda (nguồn của cả luồng realtime).",
        "flow": [("sim", "Mô phỏng thẻ (simulators/cards/stream.py)"), ("topic", "Kafka card.authorizations")],
        "log_job": None, "config": None, "checkpoint": None,
    },
    "card_events_iceberg": {
        "label": "Kafka → Iceberg staging", "kind": "service", "unit": "fingraph-stream-iceberg.service",
        "summary": "Mỗi lô (60 giây hoặc 5.000 bản ghi) là một snapshot Iceberg mang offset Kafka: khởi động lại không mất, không trùng.",
        "flow": [("topic", "Kafka card.authorizations"), ("group", "group fingraph-src-stream-iceberg"),
                 ("table", "Iceberg stg_stream.card_events"), ("job", "→ card_profile_dynamo")],
        "log_job": "stm.card_events_iceberg", "config": "card_events_iceberg", "checkpoint": "seek",
        "topic": "card.authorizations", "group": "fingraph-src-stream-iceberg",
        "sql": "SELECT * FROM stg_stream.card_events ORDER BY ingested_at DESC LIMIT 100",
    },
    "card_profile_dynamo": {
        "label": "Iceberg → DynamoDB", "kind": "timer", "unit": "fingraph-stream-dynamo.timer", "service": "fingraph-stream-dynamo.service",
        "summary": "1 phút/lần đọc snapshot mới của staging, upsert trạng thái giao dịch (theo trans_num) và hồ sơ thẻ 1 giờ / 24 giờ.",
        "flow": [("table", "Iceberg stg_stream.card_events"), ("ddb", "DynamoDB stream-txn-state"), ("ddb", "DynamoDB stream-card-profile")],
        "log_job": "stm.card_profile_dynamo", "config": "card_profile_dynamo", "checkpoint": "ckpt",
    },
    "clickhouse_ingest": {
        "label": "Kafka → ClickHouse (luật gian lận)", "kind": "clickhouse", "unit": None,
        "summary": "Kafka engine + materialized view ghi rt.card_events; các MV luật bắn cảnh báo vào rt.card_alerts; Grafana đọc.",
        "flow": [("topic", "Kafka card.authorizations"), ("group", "group fingraph-rt-clickhouse"), ("ch", "ClickHouse rt.card_events"),
                 ("ch", "luật → rt.card_alerts"), ("grafana", "Grafana")],
        "log_job": None, "config": None, "checkpoint": "group", "topic": "card.authorizations", "group": "fingraph-rt-clickhouse",
        "sql": "SELECT * FROM rt.card_events ORDER BY ingested_at DESC LIMIT 100",
    },
    "kafka_sink": {
        "label": "Kafka → landing lake (kafka-sink)", "kind": "timer", "unit": "fingraph-kafka-sink.timer", "service": "fingraph-kafka-sink.service",
        "summary": "Job sourcing src.cards_authorizations chạy trên máy Kafka 5 phút/lần: ndjson.gz + manifest, kích silver. "
                   "Cấu hình YAML và checkpoint ở trang job sourcing.",
        "flow": [("topic", "Kafka card.authorizations"), ("landing", "landing/cards_authorizations"), ("job", "→ slv.cards_authorization")],
        "log_job": None, "config": None, "checkpoint": None, "source_job": "src.cards_authorizations",
    },
}
ACTIONS = {"service": ("start", "stop", "restart"), "timer": ("pause", "resume", "run_once"), "clickhouse": ("start", "stop")}


def check_job(job: str) -> Dict[str, Any]:
    if job not in JOBS:
        raise LookupError("Không có job streaming này.")
    return JOBS[job]


# ------------------------------------------------------------------ lệnh trên máy (cố định)

def control_script(job: str, action: str) -> str:
    j = check_job(job)
    if action not in ACTIONS[j["kind"]]:
        raise LookupError(f"Job {job} không có thao tác {action}.")
    if j["kind"] == "service":
        return f"systemctl {action} {j['unit']} && systemctl is-active {j['unit']} || true"
    if j["kind"] == "timer":
        return {"pause": f"systemctl disable --now {j['unit']}; systemctl is-enabled {j['unit']} || true",
                "resume": f"systemctl enable --now {j['unit']} && systemctl is-active {j['unit']}",
                "run_once": f"systemctl start --no-block {j['service']} && echo started"}[action]
    sql = "90_ingest.sql" if action == "start" else "00_pause_ingest.sql"
    return f"{CH} --multiquery < {RT}/{sql} && {CH} -q \"SELECT count() FROM system.tables WHERE database='rt' AND name='mv_kafka_card_events'\""


def clickhouse_seek_script(ts_ms: int) -> str:
    """Tạm dừng ingest, tách bảng Kafka (group không còn thành viên), seek group, gắn lại; bật lại ingest nếu trước đó đang bật."""
    ts = int(ts_ms)
    return (f"set -e; cd /opt/fingraph; ch() {{ docker compose exec -T clickhouse clickhouse-client \"$@\"; }}; "
            f"on=$(ch -q \"SELECT count() FROM system.tables WHERE database='rt' AND name='mv_kafka_card_events'\"); "
            f"ch --multiquery < {RT}/00_pause_ingest.sql; ch -q 'DETACH TABLE rt.kafka_card_authorizations'; sleep 3; "
            f"/opt/fingraph/bin/rpk group seek fingraph-rt-clickhouse --to {ts} --topics card.authorizations; "
            f"ch -q 'ATTACH TABLE rt.kafka_card_authorizations'; "
            f"if [ \"$on\" = 1 ]; then ch --multiquery < {RT}/90_ingest.sql; echo 'ingest: bat lai'; else echo 'ingest: van tat'; fi")


# ------------------------------------------------------------------ cấu hình (YAML + hotfix)

def _dump(raw: Dict[str, Any]) -> str:
    import yaml

    return yaml.safe_dump(raw, allow_unicode=True, sort_keys=False, width=120)


def config_view(job: str, log_table) -> Optional[Dict[str, Any]]:
    j = check_job(job)
    if not j["config"]:
        return None
    raw, path = SC.main_entry(j["config"])
    it = SC.hotfix_item(log_table, j["config"])
    eff, info = SC.effective(j["config"], log_table)
    hot = json.loads(it["config"]) if it and it.get("config") else None
    out = {"path": path, "main_yaml": _dump(raw), "main_sha": SC.sha(raw), "origin": info["origin"], "sha": info["sha"],
           "note": info.get("note"), "yaml": _dump(hot if info["origin"] == "hotfix" and hot else raw),
           "hotfix": {"by": it.get("by"), "at": it.get("at"), "base_sha": it.get("base_sha"), "stale": it.get("base_sha") != SC.sha(raw)} if it else None,
           "applies": "sau khi khởi động lại job" if j["kind"] == "service" else "ở lần chạy sau (timer)"}
    return out


def config_check(job: str, text: str) -> Dict[str, Any]:
    import yaml

    j = check_job(job)
    if not j["config"]:
        raise LookupError("Job này không có cấu hình YAML trên app.")
    try:
        raw = yaml.safe_load(text)
    except yaml.YAMLError as e:
        raise SC.ConfigError(f"YAML sai cú pháp: {getattr(e, 'problem', None) or e}") from None
    SC.validate(j["config"], raw)
    return {"ok": True, "raw": raw, "sha": SC.sha(raw)}


def config_save(job: str, text: str, expect_sha: str, log_table, who: str, now: Optional[dt.datetime] = None) -> Dict[str, Any]:
    """Ghi hotfix (CONFIG#HOTFIX). expect_sha = sha bản đang chạy lúc mở trình sửa: lệch thì từ chối (người khác vừa đổi)."""
    j = check_job(job)
    chk = config_check(job, text)
    cur = config_view(job, log_table)
    if expect_sha != cur["sha"]:
        raise SC.ConfigError("Cấu hình vừa được người khác (hoặc lần deploy) đổi. Tải lại rồi sửa trên bản mới.")
    if chk["sha"] == cur["main_sha"]:
        log_table.delete_item(Key={"job_name": j["log_job"], "run_key": HOTFIX_KEY})
        return {"ok": True, "origin": "main", "sha": chk["sha"], "old_sha": cur["sha"]}
    at = (now or dt.datetime.now(dt.timezone.utc)).isoformat(timespec="seconds")
    log_table.put_item(Item={"job_name": j["log_job"], "run_key": HOTFIX_KEY, "config": json.dumps(chk["raw"], ensure_ascii=False, default=str),
                             "sha": chk["sha"], "base_sha": cur["main_sha"], "by": who, "at": at})
    return {"ok": True, "origin": "hotfix", "sha": chk["sha"], "old_sha": cur["sha"], "applies": cur["applies"]}


def config_resync(job: str, log_table) -> Dict[str, Any]:
    j = check_job(job)
    if not j["config"]:
        raise LookupError("Job này không có cấu hình YAML trên app.")
    log_table.delete_item(Key={"job_name": j["log_job"], "run_key": HOTFIX_KEY})
    return {"ok": True, "origin": "main"}


# ------------------------------------------------------------------ kéo lại

def request_seek(log_table, who: str, offsets: Optional[Dict[str, int]] = None, timestamp_ms: Optional[int] = None,
                 now: Optional[dt.datetime] = None) -> Dict[str, Any]:
    """CKPT#SEEK cho card_events_iceberg; service đọc lúc khởi động lại (app gửi restart ngay sau)."""
    if bool(offsets) == (timestamp_ms is not None):
        raise ValueError("Chọn một: offset từng partition hoặc một thời điểm.")
    item: Dict[str, Any] = {"job_name": "stm.card_events_iceberg", "run_key": SEEK_KEY, "by": who,
                            "at": (now or dt.datetime.now(dt.timezone.utc)).isoformat(timespec="seconds"),
                            "expires_at": int(time.time()) + 86400}
    if offsets:
        clean = {}
        for k, v in offsets.items():
            if not str(k).isdigit() or int(v) < 0:
                raise ValueError(f"Partition {k}: offset phải là số nguyên ≥ 0.")
            clean[str(int(k))] = int(v)
        item["offsets"] = clean
    else:
        if int(timestamp_ms) > time.time() * 1000 + 60_000:
            raise ValueError("Thời điểm ở tương lai.")
        item["timestamp_ms"] = int(timestamp_ms)
    log_table.put_item(Item=item)
    return {k: v for k, v in item.items() if k not in ("job_name", "run_key", "expires_at")}


# ------------------------------------------------------------------ xem

def _plain(v: Any) -> Any:
    from decimal import Decimal

    if isinstance(v, Decimal):
        return int(v) if v % 1 == 0 else float(v)
    if isinstance(v, dict):
        return {k: _plain(x) for k, x in v.items()}
    if isinstance(v, list):
        return [_plain(x) for x in v]
    return v


def runs(log_table, log_job: Optional[str], limit: int = 20) -> List[Dict[str, Any]]:
    if not log_job:
        return []
    from boto3.dynamodb.conditions import Key

    r = log_table.query(KeyConditionExpression=Key("job_name").eq(log_job) & Key("run_key").begins_with("RUN#"), ScanIndexForward=False, Limit=limit)
    out = []
    for i in r.get("Items", []):
        i = _plain(i)
        out.append({"run_id": i.get("run_id"), "status": i.get("status"), "started_at": i.get("started_at"), "ended_at": i.get("ended_at"),
                    "seconds": i.get("duration_seconds"), "read": i.get("records_read"), "written": i.get("records_written"),
                    "batches": i.get("batches"), "error": (i.get("err") or None), "watermarks": i.get("watermarks") or {},
                    "metrics": i.get("metrics") or {}, "release": i.get("release")})
    return out


def unit_status(j: Dict[str, Any], state: Optional[Dict[str, Any]]) -> Dict[str, Any]:
    """Thuần. Trạng thái của job từ kết quả STATE_SCRIPT (workspace.stream_state)."""
    if not state or not state.get("available"):
        return {"on": False, "state": "máy tắt" if state is not None else "không rõ", "units": [], "lag": None}
    units = [u for u in state.get("units", []) if u["unit"] in (j.get("unit"), j.get("service"))]
    lag = next((g["lag"] for g in state.get("groups", []) if g["group"] == j.get("group")), None)
    if j["kind"] == "clickhouse":
        on = bool((state.get("clickhouse") or {}).get("ingest_on"))
        return {"on": on, "state": "đang đọc Kafka" if on else "ngừng đọc", "units": [], "lag": lag}
    main = next((u for u in units if u["unit"] == j["unit"]), None)
    on = bool(main and main["on"])
    label = ("lịch đang bật" if j["kind"] == "timer" else "đang chạy") if on else (main["active"] if main else "chưa cài")
    return {"on": on, "state": label, "units": units, "lag": lag}


def catalog(state: Optional[Dict[str, Any]]) -> List[Dict[str, Any]]:
    return [{"id": k, "label": j["label"], "kind": j["kind"], "summary": j["summary"], "source_job": j.get("source_job"),
             **unit_status(j, state)} for k, j in JOBS.items()]


def detail(job: str, log_table, state: Optional[Dict[str, Any]]) -> Dict[str, Any]:
    j = check_job(job)
    seek = log_table.get_item(Key={"job_name": "stm.card_events_iceberg", "run_key": SEEK_KEY}).get("Item") if j["checkpoint"] == "seek" else None
    rs = runs(log_table, j["log_job"])
    return {"id": job, "label": j["label"], "kind": j["kind"], "summary": j["summary"], "unit": j.get("unit"), "service": j.get("service"),
            "flow": [{"kind": k, "label": t} for k, t in j["flow"]], "topic": j.get("topic"), "group": j.get("group"),
            "actions": list(ACTIONS[j["kind"]]), "checkpoint": j["checkpoint"], "source_job": j.get("source_job"),
            "log_job": j["log_job"], "sql": j.get("sql"), "status": unit_status(j, state), "runs": rs,
            "offsets": next((r["watermarks"] for r in rs if r.get("watermarks")), None) if j["checkpoint"] == "seek" else None,
            "seek": _plain({k: v for k, v in seek.items() if k not in ("job_name", "run_key")}) if seek else None,
            "config": config_view(job, log_table)}
