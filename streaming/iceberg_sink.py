"""Kafka card.authorizations -> Iceberg stg_stream.card_events, chỉ append, exactly-once phía lake.

    python -m streaming.iceberg_sink            # systemd fingraph-stream-iceberg (Restart=always)

Mỗi lô (60 giây hoặc 5.000 bản ghi) là MỘT snapshot Iceberg. Snapshot mang thuộc tính `fingraph.kafka.offsets`
= offset kế tiếp từng partition. Thứ tự: commit Iceberg trước, commit offset Kafka sau.
- Chết giữa hai bước: khởi động lại đọc offset từ snapshot cuối (không từ Kafka) -> không trùng, không mất.
- Bản ghi giao lại sau rebalance có offset < offset đã ghi -> bỏ qua.
Mỗi giờ: xoá dòng quá 7 ngày (theo phân vùng ngày, chỉ đổi metadata) và hết hạn snapshot cũ hơn 24 giờ.
Mỗi 10 phút: một dòng RUN# vào job_log (job stm.card_events_iceberg) cho trang Workspace / Giám sát.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import signal
import time
from typing import Any, Callable, Dict, List, Optional

from . import common as C


class Sink:
    def __init__(self, table, consumer=None, log_table=None, max_records: int = 5000, max_seconds: float = 60,
                 report_seconds: float = 600, housekeeping_seconds: float = 3600,
                 clock: Callable[[], dt.datetime] = C.now, seek: Optional[Dict[str, Any]] = None,
                 retention_days: int = C.RETENTION_DAYS, snapshot_keep_hours: int = C.SNAPSHOT_KEEP_HOURS):
        self.table, self.consumer, self.log = table, consumer, log_table
        self.max_records, self.max_seconds = max_records, max_seconds
        self.report_seconds, self.housekeeping_seconds = report_seconds, housekeeping_seconds
        self.clock = clock
        self.next: Dict[int, int] = C.snapshot_offsets(table)  # nguồn sự thật: offset đã vào lake
        self.buf: List[Dict[str, Any]] = []
        self.pending: Dict[int, int] = {}
        self.opened = time.monotonic()
        self.stats = C.Stats(started=clock())
        self.last_report = time.monotonic()
        self.last_housekeeping = 0.0
        self.error = ""
        self.retention_days, self.snapshot_keep_hours = retention_days, snapshot_keep_hours
        # Yêu cầu đọc lại (CKPT#SEEK): áp ở lần assign đầu, xoá sau lô Iceberg đầu tiên ghi xong
        self.seek = seek
        self.seek_applied = False

    # ---- Kafka ----
    def seek_offsets(self, consumer, partitions) -> Dict[int, int]:
        """CKPT#SEEK -> offset kế tiếp từng partition: {"offsets": {"0": 123}} hoặc {"timestamp_ms": ...} (offsets_for_times)."""
        s = self.seek or {}
        if s.get("offsets"):
            return {int(k): int(v) for k, v in s["offsets"].items()}
        if s.get("timestamp_ms") is not None:
            from confluent_kafka import TopicPartition

            want = [TopicPartition(C.TOPIC, p.partition, int(s["timestamp_ms"])) for p in partitions]
            got = consumer.offsets_for_times(want, timeout=20)
            # offset -1: không có tin nào từ thời điểm đó -> giữ vị trí hiện tại
            return {t.partition: t.offset for t in got if t.offset is not None and t.offset >= 0}
        return {}

    def on_assign(self, consumer, partitions) -> None:
        """Đặt vị trí đọc theo snapshot cuối (offset Kafka đã commit có thể chậm hơn nếu chết giữa hai bước).
        Có CKPT#SEEK chưa áp: đọc lại từ vị trí được yêu cầu (lùi cả self.next, nếu không add() bỏ qua vì tưởng đã ghi)."""
        if self.seek and not self.seek_applied:
            want = self.seek_offsets(consumer, partitions)
            for part, off in want.items():
                self.next[part] = off
            self.seek_applied = True
            print(f"SEEK theo yeu cau cua {self.seek.get('by', '?')}: {want}", flush=True)
        for p in partitions:
            if p.partition in self.next:
                p.offset = self.next[p.partition]
        consumer.assign(partitions)
        print(f"assign {[(p.partition, p.offset) for p in partitions]}", flush=True)

    def on_revoke(self, consumer, partitions) -> None:
        self.flush()

    def add(self, partition: int, offset: int, value: Optional[bytes], kafka_ts_ms: Optional[int]) -> None:
        self.stats.records_read += 1
        done = max(self.pending.get(partition, -1), self.next.get(partition, 0) - 1)
        if offset <= done:  # đã ghi ở lô trước (giao lại sau rebalance / khởi động lại)
            return
        self.pending[partition] = offset
        row = C.to_row(value, partition, offset, kafka_ts_ms, self.clock())
        if row is None:
            self.stats.rejected += 1
        else:
            self.buf.append(row)

    def due(self) -> bool:
        return len(self.buf) >= self.max_records or (bool(self.pending) and time.monotonic() - self.opened >= self.max_seconds)

    # ---- Iceberg ----
    def flush(self) -> int:
        """Một snapshot cho cả lô (kể cả lô toàn bản ghi hỏng: offset vẫn tiến). Trả số dòng đã ghi."""
        if not self.pending:
            self.opened = time.monotonic()
            return 0
        offsets = {**self.next, **{p: o + 1 for p, o in self.pending.items()}}
        props = {C.OFFSETS_KEY: json.dumps({str(k): v for k, v in sorted(offsets.items())})}
        n = len(self.buf)
        if self.buf:
            ingested = self.clock()
            for r in self.buf:  # cả lô một mốc ingested_at: dynamo_upsert đọc tăng dần theo mốc này
                r["ingested_at"] = ingested
            self._commit(lambda: self.table.append(C.to_arrow(self.buf), snapshot_properties=props))
            self.stats.files_written += 1
        else:
            self._commit(lambda: self.table.append(C.to_arrow([]), snapshot_properties=props))
        self.next = offsets
        self.stats.records_written += n
        self.stats.batches += 1
        self.buf, self.pending = [], {}
        self.opened = time.monotonic()
        self._commit_kafka(offsets)
        self._clear_seek()
        return n

    def _clear_seek(self) -> None:
        """Lô đầu sau SEEK đã vào lake: snapshot mang offset mới, khởi động lại đọc từ snapshot. Đánh dấu yêu cầu đã áp
        (role máy Kafka không có DeleteItem trên job_log; item tự hết hạn theo expires_at)."""
        if not (self.seek and self.seek_applied) or self.log is None:
            return
        try:
            self.log.update_item(Key={"job_name": C.SINK_JOB, "run_key": C.SEEK_KEY},
                                 UpdateExpression="SET applied_at = :t", ExpressionAttributeValues={":t": C.iso(self.clock())})
            self.stats.extra["seek"] = {k: v for k, v in self.seek.items() if k in ("offsets", "timestamp_ms", "by", "at")}
        except Exception as e:  # noqa: BLE001
            print(f"!! danh dau CKPT#SEEK loi: {e}", flush=True)
        self.seek = None

    def _commit(self, fn, attempts: int = 3) -> None:
        from pyiceberg.exceptions import CommitFailedException

        for i in range(attempts):
            try:
                return fn()
            except CommitFailedException:  # ai đó vừa sửa bảng (bảo trì): đọc lại metadata rồi thử lại
                if i == attempts - 1:
                    raise
                self.table.refresh()

    def _commit_kafka(self, offsets: Dict[int, int]) -> None:
        if self.consumer is None:
            return
        from confluent_kafka import TopicPartition

        try:
            self.consumer.commit(offsets=[TopicPartition(C.TOPIC, p, o) for p, o in offsets.items()], asynchronous=False)
        except Exception as e:  # noqa: BLE001  (lake đã có lô; khởi động lại vẫn đọc từ snapshot)
            print(f"!! commit offset Kafka loi (bo qua, lake da co lo): {e}", flush=True)

    def housekeeping(self) -> Dict[str, Any]:
        """Xoá dòng quá RETENTION_DAYS (cả phân vùng ngày -> chỉ đổi metadata) và hết hạn snapshot cũ."""
        from pyiceberg.expressions import LessThan

        now = self.clock()
        cutoff = (now - dt.timedelta(days=self.retention_days)).replace(hour=0, minute=0, second=0, microsecond=0)
        props = {C.OFFSETS_KEY: json.dumps({str(k): v for k, v in sorted(self.next.items())})}
        before = self.table.current_snapshot()
        self._commit(lambda: self.table.delete(delete_filter=LessThan("ingested_at", cutoff.isoformat()), snapshot_properties=props))
        deleted = self.table.current_snapshot() is not before and self.table.current_snapshot() is not None
        expired = 0
        old = now - dt.timedelta(hours=self.snapshot_keep_hours)
        cur = self.table.current_snapshot()
        ids = [s.snapshot_id for s in self.table.snapshots() if s.timestamp_ms < old.timestamp() * 1000
               and (cur is None or s.snapshot_id != cur.snapshot_id)]
        if ids:
            self.table.maintenance.expire_snapshots().by_ids(ids).commit()
            expired = len(ids)
        self.last_housekeeping = time.monotonic()
        return {"retention_cutoff": cutoff.isoformat(), "deleted": deleted, "snapshots_expired": expired}

    # ---- nhật ký ----
    def report(self, force: bool = False) -> None:
        if not force and time.monotonic() - self.last_report < self.report_seconds:
            return
        st = "FAILED" if self.error else ("SUCCESS" if self.stats.records_written else "NO_DATA")
        if self.log is not None:
            C.put_run(self.log, C.run_item(C.SINK_JOB, self.stats, st, self.error, self.next, self.clock()))
        print(f"[stream-iceberg] {st} doc={self.stats.records_read} ghi={self.stats.records_written} "
              f"hong={self.stats.rejected} lo={self.stats.batches} offset={self.next}", flush=True)
        self.stats, self.error = C.Stats(started=self.clock()), ""
        self.last_report = time.monotonic()

    def tick(self) -> None:
        if self.due():
            self.flush()
        if time.monotonic() - self.last_housekeeping >= self.housekeeping_seconds:
            try:
                self.stats.extra.update(self.housekeeping())
            except Exception as e:  # noqa: BLE001  (dọn hạn lỗi không chặn ghi)
                print(f"!! housekeeping loi: {e}", flush=True)
                self.stats.extra["housekeeping_error"] = str(e)[:300]
        self.report()


def kafka_consumer(group: str = C.GROUP):
    from confluent_kafka import Consumer

    conf = {"bootstrap.servers": C.env("KAFKA_BOOTSTRAP"), "group.id": group, "enable.auto.commit": False,
            "auto.offset.reset": "earliest", "client.id": "fingraph-stream-iceberg"}
    if os.environ.get("KAFKA_SASL_USERNAME"):
        conf.update({"security.protocol": "SASL_PLAINTEXT", "sasl.mechanism": "SCRAM-SHA-512",
                     "sasl.username": C.env("KAFKA_SASL_USERNAME"), "sasl.password": C.env("KAFKA_SASL_PASSWORD")})
    return Consumer(conf)


def main(argv: Optional[List[str]] = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--max-records", type=int, default=None, help="đè batch.max_records của YAML")
    ap.add_argument("--max-seconds", type=float, default=None)
    ap.add_argument("--report-seconds", type=float, default=None)
    a = ap.parse_args(argv)

    import boto3

    from . import config as SC

    table = C.open_table(C.catalog())
    log = boto3.resource("dynamodb", region_name=C.env("AWS_REGION")).Table(C.env("SRC_JOBLOG_TABLE"))
    cfg, info = SC.effective("card_events_iceberg", log)
    print(f"cau hinh {info['origin']} {info['sha'][:10]} ({info['path']}){' - ' + info['note'] if info.get('note') else ''}", flush=True)
    seek = log.get_item(Key={"job_name": C.SINK_JOB, "run_key": C.SEEK_KEY}).get("Item")
    seek = seek if seek and not seek.get("applied_at") else None
    consumer = kafka_consumer(cfg["group"])
    hk = cfg["housekeeping"]
    sink = Sink(table, consumer, log, a.max_records or cfg["batch"]["max_records"], a.max_seconds or cfg["batch"]["max_seconds"],
                a.report_seconds or cfg["report_seconds"], hk["every_seconds"], seek=seek,
                retention_days=hk["retention_days"], snapshot_keep_hours=hk["snapshot_keep_hours"])
    sink.stats.extra["config"] = {"origin": info["origin"], "sha": info["sha"][:12]}
    print(f"stg_stream.card_events: tiep tu tu offset {sink.next or '(chua co, doc tu offset Kafka / earliest)'}"
          f"{' | CO YEU CAU SEEK ' + str({k: v for k, v in seek.items() if k in ('offsets', 'timestamp_ms', 'by')}) if seek else ''}", flush=True)
    consumer.subscribe([cfg["topic"]], on_assign=sink.on_assign, on_revoke=sink.on_revoke)

    stop = {"now": False}
    signal.signal(signal.SIGTERM, lambda *_: stop.update(now=True))
    signal.signal(signal.SIGINT, lambda *_: stop.update(now=True))
    try:
        while not stop["now"]:
            for m in consumer.consume(num_messages=500, timeout=1.0):
                if m.error():
                    print(f"!! kafka: {m.error()}", flush=True)
                    continue
                ts_type, ts_ms = m.timestamp()
                sink.add(m.partition(), m.offset(), m.value(), ts_ms if ts_type else None)
            sink.tick()
    except Exception as e:  # noqa: BLE001
        sink.error = f"{type(e).__name__}: {e}"
        sink.report(force=True)
        raise
    finally:
        try:
            sink.flush()  # SIGTERM (streaming.sh stop / RuntimeMaxSec): ghi nốt lô đang gom
        finally:
            sink.report(force=True)
            consumer.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
