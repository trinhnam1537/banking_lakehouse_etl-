"""Luồng Kafka -> Iceberg staging -> DynamoDB: exactly-once phía lake, upsert idempotent, dọn hạn.

Iceberg thật (pyiceberg, catalog SQLite + file cục bộ thay Glue / S3), DynamoDB giả lập bằng moto.
"""

from __future__ import annotations

import datetime as dt
import json
from decimal import Decimal

import pytest

from streaming import common as C

pyiceberg = pytest.importorskip("pyiceberg")
pytest.importorskip("pyarrow")

UTC = dt.timezone.utc


def ev(n: int, card: str = "c1", ts: str = "2026-12-26 10:00:00", amt: float = 10.0, cat: str = "grocery_pos") -> bytes:
    return json.dumps({"trans_num": f"t{n}", "card_token": card, "cc_num": "529999******0001", "merchant": f"m{n % 3}",
                       "category": cat, "amt": amt, "trans_date_trans_time": ts, "unix_time": 1, "city": "Praha",
                       "state": "CZ", "lat": 50.1, "long": 14.4, "merch_lat": 50.0, "merch_long": 14.0,
                       "first": "PII", "dob": "1990-01-01"}).encode()


class Clock:
    def __init__(self, t: dt.datetime):
        self.t = t

    def __call__(self) -> dt.datetime:
        return self.t


@pytest.fixture
def table(tmp_path):
    from pyiceberg.catalog.sql import SqlCatalog

    # FsspecFileIO: PyArrowFileIO hiểu sai đường dẫn file:///C:/ trên Windows (CI Linux chạy được cả hai)
    cat = SqlCatalog("t", uri=f"sqlite:///{(tmp_path / 'cat.db').as_posix()}", warehouse=tmp_path.as_uri(),
                     **{"py-io-impl": "pyiceberg.io.fsspec.FsspecFileIO"})
    cat.create_namespace(C.DATABASE)
    return C.open_table(cat, location=(tmp_path / "card_events").as_uri())


# ---------------------------------------------------------------- chuyển bản ghi

def test_to_row_drops_pii_and_rejects_bad():
    at = dt.datetime(2026, 12, 26, tzinfo=UTC)
    r = C.to_row(ev(1, amt=12.345), 2, 7, 1_766_700_000_000, at)
    assert r["trans_num"] == "t1" and r["amount"] == Decimal("12.35") and r["kafka_partition"] == 2
    assert r["trans_ts"] == dt.datetime(2026, 12, 26, 10) and r["kafka_ts"].tzinfo is not None
    assert not {"first", "dob", "last", "street", "job"} & set(r)
    assert set(r) == {c[0] for c in C.COLUMNS}
    assert C.to_row(b"not json", 0, 1, None, at) is None
    assert C.to_row(b'{"amt": 1}', 0, 1, None, at) is None


# ---------------------------------------------------------------- sink

def test_sink_writes_snapshot_with_offsets_and_resumes(table):
    from streaming.iceberg_sink import Sink

    clock = Clock(dt.datetime(2026, 12, 26, 10, tzinfo=UTC))
    s = Sink(table, clock=clock, housekeeping_seconds=1e9)
    for o in range(3):
        s.add(0, o, ev(o), None)
    s.add(1, 0, b"broken", None)
    s.add(1, 1, ev(10), None)
    assert s.flush() == 4
    assert C.snapshot_offsets(table) == {0: 3, 1: 2}
    assert table.scan().to_arrow().num_rows == 4
    assert s.stats.rejected == 1

    # khởi động lại: đọc offset từ snapshot, bản ghi giao lại (offset cũ) bị bỏ qua
    s2 = Sink(table, clock=clock, housekeeping_seconds=1e9)
    assert s2.next == {0: 3, 1: 2}
    for o in range(5):
        s2.add(0, o, ev(o), None)
    assert s2.flush() == 2
    table.refresh()
    df = table.scan().to_arrow().to_pylist()
    assert sorted(r["trans_num"] for r in df) == ["t0", "t1", "t10", "t2", "t3", "t4"]
    assert C.snapshot_offsets(table) == {0: 5, 1: 2}


def test_on_assign_seeks_to_lake_offsets(table):
    from streaming.iceberg_sink import Sink

    s = Sink(table, housekeeping_seconds=1e9)
    s.add(0, 41, ev(1), None)
    s.flush()

    class P:
        def __init__(self, p):
            self.partition, self.offset = p, -1001

    class Cons:
        assigned = None

        def assign(self, parts):
            Cons.assigned = [(p.partition, p.offset) for p in parts]

    Sink(table, housekeeping_seconds=1e9).on_assign(Cons(), [P(0), P(1)])
    assert Cons.assigned == [(0, 42), (1, -1001)]  # partition chưa có trong lake: theo offset Kafka đã commit


def test_due_by_size_and_time(table, monkeypatch):
    from streaming import iceberg_sink as S

    s = S.Sink(table, max_records=2, max_seconds=60, housekeeping_seconds=1e9)
    assert not s.due()
    s.add(0, 0, ev(0), None)
    assert not s.due()
    s.add(0, 1, ev(1), None)
    assert s.due()
    s.flush()
    s.add(0, 2, ev(2), None)
    monkeypatch.setattr(S.time, "monotonic", lambda: s.opened + 61)
    assert s.due()


def test_housekeeping_drops_old_days_keeps_offsets(table):
    from streaming.iceberg_sink import Sink

    old = Clock(dt.datetime(2026, 12, 10, 8, tzinfo=UTC))
    s = Sink(table, clock=old, housekeeping_seconds=1e9)
    s.add(0, 0, ev(0), None)
    s.flush()
    old.t = dt.datetime(2026, 12, 26, 9, tzinfo=UTC)
    s.add(0, 1, ev(1), None)
    s.flush()
    out = s.housekeeping()
    table.refresh()
    assert [r["trans_num"] for r in table.scan().to_arrow().to_pylist()] == ["t1"]
    assert out["deleted"] is True
    assert C.snapshot_offsets(table) == {0: 2}  # snapshot xoá cũng mang offset: khởi động lại vẫn đúng


# ---------------------------------------------------------------- DynamoDB

def test_card_profiles_windows_and_dedup():
    from streaming.dynamo_upsert import card_profiles

    at = dt.datetime(2026, 12, 26, 11, tzinfo=UTC)
    base = {"card_token": "c1", "merchant": "m", "category": "shopping_net", "kafka_offset": 0, "ingested_at": at}
    rows = [
        {**base, "trans_num": "a", "trans_ts": dt.datetime(2026, 12, 25, 9), "amount": Decimal("5")},   # ngoài 24 giờ
        {**base, "trans_num": "b", "trans_ts": dt.datetime(2026, 12, 25, 12), "amount": Decimal("7")},
        {**base, "trans_num": "c", "trans_ts": dt.datetime(2026, 12, 26, 10, 30), "amount": Decimal("9"), "merchant": "x"},
        {**base, "trans_num": "c", "trans_ts": dt.datetime(2026, 12, 26, 10, 30), "amount": Decimal("9"), "merchant": "x",
         "kafka_offset": 1},  # trùng trans_num
        {**base, "card_token": "other", "trans_num": "z", "trans_ts": dt.datetime(2026, 12, 26, 10), "amount": Decimal("1")},
    ]
    p = card_profiles(rows, {"c1"}, at.isoformat())
    assert set(p) == {"c1"}
    c = p["c1"]
    assert (c["cnt_1h"], c["cnt_24h"], c["amt_24h"], c["max_amt_24h"]) == (1, 2, Decimal("16"), Decimal("9"))
    assert c["last_trans_num"] == "c" and c["merchants_24h"] == 2 and c["online_24h"] == 2


def test_cap_rows_never_splits_a_batch():
    from streaming.dynamo_upsert import cap_rows

    t1, t2 = dt.datetime(2026, 1, 1, tzinfo=UTC), dt.datetime(2026, 1, 2, tzinfo=UTC)
    rows = [{"ingested_at": t1}] * 3 + [{"ingested_at": t2}] * 3
    keep, more = cap_rows(rows, 4)
    assert len(keep) == 3 and more
    keep, more = cap_rows(rows[:3], 2)  # một lô lớn hơn giới hạn: lấy cả lô để mốc vẫn tiến
    assert len(keep) == 3 and more


@pytest.fixture
def ddb(monkeypatch):
    moto = pytest.importorskip("moto")
    import boto3

    monkeypatch.setenv("AWS_DEFAULT_REGION", "ap-southeast-1")
    for k in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY"):
        monkeypatch.setenv(k, "x")
    with moto.mock_aws():
        r = boto3.resource("dynamodb", region_name="ap-southeast-1")

        def mk(name, keys):
            schema = [{"AttributeName": k, "KeyType": t} for k, t in zip(keys, ("HASH", "RANGE"))]
            r.create_table(TableName=name, KeySchema=schema, BillingMode="PAY_PER_REQUEST",
                           AttributeDefinitions=[{"AttributeName": k, "AttributeType": "S"} for k in keys])
            return r.Table(name)

        yield mk("txn", ["trans_num"]), mk("prof", ["card_token"]), mk("log", ["job_name", "run_key"])


def test_dynamo_run_is_incremental_and_idempotent(table, ddb):
    from streaming.dynamo_upsert import run
    from streaming.iceberg_sink import Sink

    txn, prof, log = ddb
    clock = Clock(dt.datetime(2026, 12, 26, 10, tzinfo=UTC))
    s = Sink(table, clock=clock, housekeeping_seconds=1e9)
    s.add(0, 0, ev(0, "c1", "2026-12-26 09:00:00", 10), None)
    s.add(0, 1, ev(1, "c1", "2026-12-26 09:40:00", 20), None)
    s.add(1, 0, ev(2, "c2", "2026-12-26 09:50:00", 5), None)
    s.flush()

    st, stats, mark = run(table, txn, prof, log, now=dt.datetime(2026, 12, 26, 10, 1, tzinfo=UTC), workers=2)
    assert st == "SUCCESS" and stats.records_written == 3 and mark == clock.t
    assert txn.get_item(Key={"trans_num": "t1"})["Item"]["amount"] == Decimal("20")
    c1 = prof.get_item(Key={"card_token": "c1"})["Item"]
    assert (c1["cnt_1h"], c1["cnt_24h"], c1["amt_24h"]) == (2, 2, Decimal("30"))

    # chạy lại (mốc chồng 2 phút đọc lại cùng lô): kết quả không đổi, không cộng hai lần
    run(table, txn, prof, log, now=dt.datetime(2026, 12, 26, 10, 2, tzinfo=UTC), workers=2)
    assert prof.get_item(Key={"card_token": "c1"})["Item"]["cnt_24h"] == 2

    # lô mới cho c1: hồ sơ tính lại từ staging
    clock.t = dt.datetime(2026, 12, 26, 10, 5, tzinfo=UTC)
    s.add(0, 2, ev(3, "c1", "2026-12-26 10:04:00", 1), None)
    s.flush()
    st, stats, _ = run(table, txn, prof, log, now=dt.datetime(2026, 12, 26, 10, 6, tzinfo=UTC), workers=2)
    assert stats.records_read == 4  # lô mới + lô 10:00 đọc lại vì mốc chồng 2 phút
    assert stats.records_written == 1  # chỉ giao dịch mới được đếm
    c1 = prof.get_item(Key={"card_token": "c1"})["Item"]
    assert (c1["cnt_1h"], c1["cnt_24h"], c1["last_trans_num"]) == (2, 3, "t3")  # 09:00 đã ra khỏi cửa sổ 1 giờ

    # một lần chạy cũ đến muộn (as_of nhỏ hơn) không ghi đè hồ sơ mới
    from streaming.dynamo_upsert import update_args
    from botocore.exceptions import ClientError

    with pytest.raises(ClientError):
        prof.update_item(**update_args("c1", {"cnt_24h": 99, "as_of": "2026-12-26T09:00:00+00:00"}))
    assert prof.get_item(Key={"card_token": "c1"})["Item"]["cnt_24h"] == 3


def test_dynamo_run_no_data(table, ddb):
    from streaming.dynamo_upsert import run

    txn, prof, log = ddb
    st, _, mark = run(table, txn, prof, log, now=dt.datetime(2026, 12, 26, tzinfo=UTC))
    assert st == "NO_DATA" and mark is None


def test_run_item_shape():
    s = C.Stats(started=dt.datetime(2026, 12, 26, 10, tzinfo=UTC), records_written=3)
    it = C.run_item(C.SINK_JOB, s, "SUCCESS", watermarks={0: 5}, ended=dt.datetime(2026, 12, 26, 10, 10, tzinfo=UTC))
    assert it["run_key"].startswith("RUN#2026-12-26T10:00:00+00:00#") and it["duration_seconds"] == Decimal("600.0")
    assert it["watermarks"] == {"0": "5"} and it["expires_at"] > 0


# ---------------------------------------------------------------- kéo lại theo yêu cầu (CKPT#SEEK)

class _Log:
    def __init__(self):
        self.updated = []

    def update_item(self, Key, UpdateExpression, ExpressionAttributeValues):
        self.updated.append((Key, UpdateExpression))

    def put_item(self, Item):
        pass


class _P:
    def __init__(self, p, off=-1001):
        self.partition, self.offset = p, off


def test_seek_lui_offset_doc_lai_roi_xoa_yeu_cau(table):
    from streaming.iceberg_sink import Sink

    clock = Clock(dt.datetime(2026, 12, 26, 10, tzinfo=UTC))
    s = Sink(table, clock=clock, housekeeping_seconds=1e9)
    for o in range(5):
        s.add(0, o, ev(o), None)
    s.flush()
    assert C.snapshot_offsets(table) == {0: 5}

    log = _Log()
    s2 = Sink(table, log_table=log, clock=clock, housekeeping_seconds=1e9, seek={"offsets": {"0": 2}, "by": "de@x.vn"})

    class Cons:
        assigned = None

        def assign(self, parts):
            Cons.assigned = [(p.partition, p.offset) for p in parts]

    s2.on_assign(Cons(), [_P(0)])
    assert Cons.assigned == [(0, 2)] and s2.next[0] == 2
    for o in range(2, 5):                      # Kafka giao lại từ offset 2: không bị bỏ vì "đã ghi"
        s2.add(0, o, ev(o), None)
    assert s2.flush() == 3
    assert log.updated == [({"job_name": C.SINK_JOB, "run_key": C.SEEK_KEY}, "SET applied_at = :t")] and s2.seek is None
    assert C.snapshot_offsets(table) == {0: 5}
    s2.on_assign(Cons(), [_P(0)])               # rebalance sau đó: theo lake, không seek lại
    assert Cons.assigned == [(0, 5)]


def test_seek_theo_thoi_diem(table):
    from streaming.iceberg_sink import Sink

    class TP:
        def __init__(self, partition, offset):
            self.partition, self.offset = partition, offset

    class Cons:
        assigned = None

        def offsets_for_times(self, want, timeout):
            assert all(t.offset == 1_798_280_000_000 for t in want)
            return [TP(0, 7), TP(1, -1)]        # partition 1 không có tin sau thời điểm đó

        def assign(self, parts):
            Cons.assigned = [(p.partition, p.offset) for p in parts]

    pytest.importorskip("confluent_kafka")
    s = Sink(table, housekeeping_seconds=1e9, seek={"timestamp_ms": 1_798_280_000_000})
    s.next = {0: 20, 1: 30}
    s.on_assign(Cons(), [_P(0), _P(1)])
    assert Cons.assigned == [(0, 7), (1, 30)]
