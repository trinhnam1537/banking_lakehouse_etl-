"""Iceberg stg_stream.card_events -> DynamoDB, đọc tăng dần, upsert idempotent.

    python -m streaming.dynamo_upsert           # systemd timer fingraph-stream-dynamo, 1 phút sau lần trước xong

Mốc = `ingested_at` lớn nhất đã xử lý, lưu ở job_log `stm.card_profile_dynamo` / `CKPT#LATEST`. Mỗi lần đọc lại
2 phút chồng mốc (an toàn khi đồng hồ lệch); ghi lại cùng dòng không đổi kết quả.

  fingraph-<env>-stream-txn-state (PK trans_num)
      BatchWriteItem Put = upsert cả item. Trong lô gộp lấy bản mới nhất theo (ingested_at, offset).
  fingraph-<env>-stream-card-profile (PK card_token)
      UpdateItem SET (không ADD): cửa sổ 1 giờ / 24 giờ TÍNH LẠI từ staging cho mọi thẻ có giao dịch mới,
      nên chạy lại hay bản ghi đến muộn đều cho cùng kết quả. Điều kiện `as_of <= :as_of`: lần chạy cũ
      (chậm) không ghi đè lần chạy mới hơn.
"""

from __future__ import annotations

import argparse
import datetime as dt
import time
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
from typing import Any, Dict, Iterable, List, Optional, Set, Tuple

from . import common as C

OVERLAP = dt.timedelta(minutes=2)
FIRST_RUN = dt.timedelta(hours=24)
WINDOW = dt.timedelta(hours=25)  # staging cần đọc để tính cửa sổ 24 giờ theo giờ giao dịch (+1 giờ trễ)
MAX_ROWS = 200_000
TTL_DAYS = 30
TXN_FIELDS = ("trans_num", "card_token", "amount", "merchant", "category", "trans_ts", "kafka_partition", "kafka_offset",
              "ingested_at")
WINDOW_FIELDS = ("trans_num", "card_token", "amount", "merchant", "category", "trans_ts", "kafka_offset", "ingested_at")


def _iso(v: Any) -> Optional[str]:
    if v is None:
        return None
    if isinstance(v, dt.datetime):
        if v.tzinfo is None:
            return v.isoformat()
        return v.astimezone(dt.timezone.utc).isoformat()
    return str(v)


def _dec(v: Any) -> Optional[Decimal]:
    return None if v is None else Decimal(str(v))


def cap_rows(rows: List[Dict[str, Any]], max_rows: int = MAX_ROWS) -> Tuple[List[Dict[str, Any]], bool]:
    """Giữ tối đa max_rows nhưng KHÔNG cắt giữa một lô (cả lô cùng ingested_at), để mốc tiến đúng. Trả (dòng, còn sót)."""
    if len(rows) <= max_rows:
        return rows, False
    rows = sorted(rows, key=lambda r: r["ingested_at"])
    edge = rows[max_rows - 1]["ingested_at"]
    keep = [r for r in rows if r["ingested_at"] < edge] or [r for r in rows if r["ingested_at"] == edge]
    return keep, True


def latest_by_trans(rows: Iterable[Dict[str, Any]]) -> Dict[str, Dict[str, Any]]:
    out: Dict[str, Dict[str, Any]] = {}
    for r in rows:
        k = r["trans_num"]
        if k not in out or (r["ingested_at"], r["kafka_offset"]) > (out[k]["ingested_at"], out[k]["kafka_offset"]):
            out[k] = r
    return out


def txn_item(r: Dict[str, Any], now_s: Optional[float] = None) -> Dict[str, Any]:
    item = {"trans_num": r["trans_num"], "card_token": r.get("card_token"), "amount": _dec(r.get("amount")),
            "merchant": r.get("merchant"), "category": r.get("category"), "trans_ts": _iso(r.get("trans_ts")),
            "kafka_partition": r.get("kafka_partition"), "kafka_offset": r.get("kafka_offset"),
            "ingested_at": _iso(r.get("ingested_at")), "status": "AUTHORIZED",
            "expires_at": int((now_s or time.time()) + TTL_DAYS * 86400)}
    return {k: v for k, v in item.items() if v is not None}


def card_profiles(rows: Iterable[Dict[str, Any]], cards: Set[str], as_of: str,
                  now_s: Optional[float] = None) -> Dict[str, Dict[str, Any]]:
    """Hồ sơ từng thẻ trong `cards` từ các dòng staging (đã gộp trùng trans_num). Cửa sổ tính lùi từ giao dịch cuối của thẻ."""
    by_card: Dict[str, List[Dict[str, Any]]] = {}
    for r in latest_by_trans(r for r in rows if r.get("card_token") in cards and r.get("trans_ts")).values():
        by_card.setdefault(r["card_token"], []).append(r)
    out: Dict[str, Dict[str, Any]] = {}
    for card, txs in by_card.items():
        txs.sort(key=lambda r: (r["trans_ts"], r["trans_num"]))
        last = txs[-1]
        t = last["trans_ts"]
        day = [r for r in txs if r["trans_ts"] > t - dt.timedelta(hours=24)]
        hour = [r for r in day if r["trans_ts"] > t - dt.timedelta(hours=1)]
        amounts = [Decimal(str(r["amount"])) for r in day if r.get("amount") is not None]
        out[card] = {
            "last_ts": _iso(t), "last_trans_num": last["trans_num"], "last_amount": _dec(last.get("amount")),
            "last_merchant": last.get("merchant"), "last_category": last.get("category"),
            "cnt_1h": len(hour), "cnt_24h": len(day), "amt_24h": sum(amounts, Decimal("0")),
            "max_amt_24h": max(amounts) if amounts else Decimal("0"),
            "merchants_24h": len({r.get("merchant") for r in day}),
            "online_24h": sum(1 for r in day if str(r.get("category") or "").endswith("_net")),
            "as_of": as_of, "updated_at": C.iso(), "expires_at": int((now_s or time.time()) + TTL_DAYS * 86400),
        }
    return out


def update_args(card: str, prof: Dict[str, Any]) -> Dict[str, Any]:
    vals = {k: v for k, v in prof.items() if v is not None}
    names = {f"#{i}": k for i, k in enumerate(vals)}
    rev = {k: n for n, k in names.items()}
    return {
        "Key": {"card_token": card},
        "UpdateExpression": "SET " + ", ".join(f"{rev[k]} = :{i}" for i, k in enumerate(vals)),
        "ConditionExpression": f"attribute_not_exists({rev['as_of']}) OR {rev['as_of']} <= :{list(vals).index('as_of')}",
        "ExpressionAttributeNames": names,
        "ExpressionAttributeValues": {f":{i}": v for i, v in enumerate(vals.values())},
    }


# ---- đọc staging ----

def scan(table, after: dt.datetime, fields: Tuple[str, ...]) -> List[Dict[str, Any]]:
    from pyiceberg.expressions import GreaterThan

    return table.scan(row_filter=GreaterThan("ingested_at", after.isoformat()), selected_fields=fields).to_arrow().to_pylist()


def load_mark(log_table) -> Optional[dt.datetime]:
    item = log_table.get_item(Key={"job_name": C.DYNAMO_JOB, "run_key": "CKPT#LATEST"}).get("Item") or {}
    v = item.get("watermark")
    return dt.datetime.fromisoformat(v) if v else None


def save_mark(log_table, mark: dt.datetime, rows: int) -> None:
    log_table.put_item(Item={"job_name": C.DYNAMO_JOB, "run_key": "CKPT#LATEST", "watermark": mark.isoformat(),
                             "updated_at": C.iso(), "rows": rows})


def run(table, txn_table, profile_table, log_table, now: Optional[dt.datetime] = None, max_rows: int = MAX_ROWS,
        workers: int = 8, overlap: dt.timedelta = OVERLAP, first_run: dt.timedelta = FIRST_RUN,
        window: dt.timedelta = WINDOW) -> Tuple[str, C.Stats, Optional[dt.datetime]]:
    from botocore.exceptions import ClientError

    now = now or C.now()
    stats = C.Stats(started=now)
    mark = load_mark(log_table)
    rows = scan(table, (mark - overlap) if mark else now - first_run, TXN_FIELDS)
    if not rows:
        return "NO_DATA", stats, mark
    rows, more = cap_rows(rows, max_rows)
    stats.records_read = len(rows)
    new_mark = max(r["ingested_at"] for r in rows)

    txns = latest_by_trans(rows)
    with txn_table.batch_writer(overwrite_by_pkeys=["trans_num"]) as w:  # 25 item/request, tự gửi lại phần chưa xử lý
        for r in txns.values():
            w.put_item(Item=txn_item(r))
    cards = {r["card_token"] for r in txns.values() if r.get("card_token")}

    win_rows = scan(table, new_mark - window, WINDOW_FIELDS) if cards else []
    profiles = card_profiles(win_rows, cards, new_mark.isoformat())
    stale = 0

    def upsert(item: Tuple[str, Dict[str, Any]]) -> int:
        try:
            profile_table.update_item(**update_args(*item))
            return 0
        except ClientError as e:
            if e.response["Error"]["Code"] == "ConditionalCheckFailedException":
                return 1  # đã có bản mới hơn
            raise

    with ThreadPoolExecutor(max_workers=workers) as ex:
        stale = sum(ex.map(upsert, profiles.items()))

    save_mark(log_table, new_mark, len(rows))
    # Chỉ đếm giao dịch MỚI (sau mốc cũ): phần chồng 2 phút đọc lại không cộng vào "bản ghi 24 giờ"
    stats.records_written = sum(1 for r in txns.values() if mark is None or r["ingested_at"] > mark)
    stats.batches = 1
    stats.extra.update({"cards": len(profiles), "profiles_skipped_newer": stale, "backlog": more,
                        "lag_seconds": round((now - new_mark).total_seconds(), 1)})
    return "SUCCESS", stats, new_mark


def main(argv: Optional[List[str]] = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--max-rows", type=int, default=None, help="đè max_rows của YAML")
    a = ap.parse_args(argv)

    import boto3

    from . import config as SC

    ddb = boto3.resource("dynamodb", region_name=C.env("AWS_REGION"))
    log = ddb.Table(C.env("SRC_JOBLOG_TABLE"))
    cfg, info = SC.effective("card_profile_dynamo", log)
    global TTL_DAYS
    TTL_DAYS = cfg["ttl_days"]
    if info.get("note"):
        print(f"[stream-dynamo] cau hinh: {info['note']}", flush=True)
    table = C.catalog().load_table(f"{C.DATABASE}.{C.TABLE}")
    started = C.now()
    try:
        status, stats, mark = run(table, ddb.Table(C.env("STREAM_TXN_TABLE")), ddb.Table(C.env("STREAM_PROFILE_TABLE")),
                                  log, max_rows=a.max_rows or cfg["max_rows"], workers=cfg["workers"],
                                  overlap=dt.timedelta(minutes=cfg["overlap_minutes"]), first_run=dt.timedelta(hours=cfg["first_run_hours"]),
                                  window=dt.timedelta(hours=cfg["window_hours"]))
        stats.extra["config"] = {"origin": info["origin"], "sha": info["sha"][:12]}
    except Exception as e:  # noqa: BLE001
        C.put_run(log, C.run_item(C.DYNAMO_JOB, C.Stats(started=started), "FAILED", f"{type(e).__name__}: {e}"))
        raise
    print(f"[stream-dynamo] {status} doc={stats.records_read} giao_dich={stats.records_written} "
          f"the={stats.extra.get('cards', 0)} moc={mark and mark.isoformat()}", flush=True)
    if status != "NO_DATA":  # 1 phút/lần: chỉ ghi RUN# khi có việc, nhật ký không phình
        C.put_run(log, C.run_item(C.DYNAMO_JOB, stats, status, watermarks={"ingested_at": mark.isoformat()}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
