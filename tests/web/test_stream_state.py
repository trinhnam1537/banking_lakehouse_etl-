"""Tình trạng streaming từ máy Kafka: lệnh cố định chỉ đọc, đọc kết quả thành job bật / tắt, ClickHouse, lag."""

import json
import time

import pytest

from apps.web import workspace as WS

T = "\t"
SAMPLE = "\n".join([
    "FLAG on 2026-12-26T05:30:00Z",
    T.join(["UNIT", "fingraph-cards-stream.service", "enabled", "active", "Sat_2026-12-26_05:30:01_UTC"]),
    T.join(["UNIT", "fingraph-kafka-sink.timer", "enabled", "active", "Sat_2026-12-26_05:30:01_UTC"]),
    T.join(["UNIT", "fingraph-kafka-sink.service", "static", "inactive", ""]),
    T.join(["UNIT", "fingraph-stream-iceberg.service", "missing", "unknown", ""]),      # chưa cài: bỏ
    T.join(["UNIT", "fingraph-corebank-sim.service", "static", "inactive", "n/a"]),
    T.join(["CTR", "fingraph-clickhouse-1", "running", "Up 6 hours (healthy)"]),
    T.join(["CTR", "fingraph-grafana-1", "exited", "Exited (1) 2 minutes ago"]),
    T.join(["CHMV", "1"]),
    T.join(["CHT", "card_events", "ReplacingMergeTree", "90347", "10571953"]),
    T.join(["CHT", "kafka_card_authorizations", "Kafka", "\\N", "\\N"]),
    T.join(["CHE", "2026-12-26 05:59:00", "2026-12-26 05:59:00.056", "120", "4000", "850"]),
    T.join(["CHA", "AMOUNT_SPIKE", "medium", "37", "2026-12-26 05:59:00.066"]),
    T.join(["CHR", "2026-12-26 05:59:00.066", "AMOUNT_SPIKE", "medium", "529999******4485", "1028.17", "Horáček v.o.s."]),
    T.join(["LAG", "fingraph-rt-clickhouse", "Stable", "12"]),
    T.join(["LAG", "fingraph-src-stream-iceberg", "Empty", ""]),
])


def test_doc_ket_qua_lenh_tinh_trang():
    d = WS.parse_stream_state(SAMPLE)
    assert d["flag"] is True and d["flag_since"] == "2026-12-26T05:30:00Z"
    units = {u["unit"]: u for u in d["units"]}
    assert "fingraph-stream-iceberg.service" not in units                       # chưa cài thì không hiện
    assert units["fingraph-cards-stream.service"]["on"] and units["fingraph-cards-stream.service"]["since"] == "Sat 2026-12-26 05:30:01 UTC"
    assert units["fingraph-kafka-sink.timer"]["kind"] == "timer" and not units["fingraph-kafka-sink.service"]["on"]
    assert units["fingraph-corebank-sim.service"]["since"] is None
    assert [c["on"] for c in d["containers"]] == [True, False]
    ch = d["clickhouse"]
    assert ch["available"] and ch["ingest_on"] is True and ch["error"] is None
    assert ch["tables"][0] == {"name": "card_events", "engine": "ReplacingMergeTree", "rows": 90347, "bytes": 10571953}
    assert ch["tables"][1]["rows"] is None
    assert ch["events"]["rows_5m"] == 120 and ch["events"]["p95_latency_ms"] == 850
    assert ch["alerts_24h"] == [{"rule": "AMOUNT_SPIKE", "severity": "medium", "count": 37, "last_at": "2026-12-26 05:59:00.066"}]
    assert ch["recent"][0]["amt"] == pytest.approx(1028.17) and ch["recent"][0]["card"].count("*") == 6
    assert d["groups"] == [{"group": "fingraph-rt-clickhouse", "state": "Stable", "lag": 12},
                           {"group": "fingraph-src-stream-iceberg", "state": "Empty", "lag": None}]


def test_bang_rong_va_clickhouse_loi():
    d = WS.parse_stream_state("FLAG off \n" + T.join(["CHE", "1970-01-01 00:00:00", "1970-01-01 00:00:00.000", "0", "0", "-1"])
                              + "\n" + T.join(["CHERR", "Code: 60. DB::Exception: Table rt.card_alerts does not exist"]))
    assert d["flag"] is False and d["flag_since"] is None
    ev = d["clickhouse"]["events"]
    assert ev["last_event_ts"] is None and ev["p95_latency_ms"] is None
    assert "Code: 60" in d["clickhouse"]["error"] and d["clickhouse"]["available"] is False
    assert WS.parse_stream_state("")["units"] == []


def test_lenh_co_dinh_chi_doc():
    s = WS.STATE_SCRIPT
    for bad in ("systemctl start", "systemctl stop", "systemctl enable", "systemctl disable", "rm ", "streaming.sh", "INSERT", "DROP", "ALTER"):
        assert bad not in s
    assert "is-enabled" in s and "clickhouse-client" in s and "rpk group describe" in s


def test_phien_tinh_trang_hep():
    p = WS.status_policy()
    acts = {a for st in p["Statement"] for a in ([st["Action"]] if isinstance(st["Action"], str) else st["Action"])}
    assert "ssm:SendCommand" in acts and not any(a.startswith(("s3:", "glue:Start", "lambda:", "dynamodb:Update")) for a in acts)
    assert len(json.dumps(p, separators=(",", ":"))) < 2048


class _Ssm:
    def __init__(self, states):
        self.states, self.sent = list(states), []

    def send_command(self, **kw):
        self.sent.append(kw)
        return {"Command": {"CommandId": "11111111-2222-3333-4444-555555555555"}}

    def get_command_invocation(self, **kw):
        st = self.states.pop(0) if len(self.states) > 1 else self.states[0]
        return {"Status": st, "StandardOutputContent": SAMPLE if st == "Success" else "", "StandardErrorContent": ""}


class _Sess:
    def __init__(self, ssm):
        self.ssm = ssm

    def client(self, name, region_name=None):
        return self.ssm


def test_gui_lenh_roi_cho_ket_qua():
    ssm = _Ssm(["InProgress", "InProgress", "Success"])
    d = WS.stream_state(_Sess(ssm), "i-1", sleep=lambda s: None)
    assert d["flag"] is True and ssm.sent[0]["Parameters"]["commands"] == [WS.STATE_SCRIPT]
    with pytest.raises(TimeoutError):
        t = iter(range(0, 1000, 10))
        orig = time.monotonic
        try:
            time.monotonic = lambda: float(next(t))
            WS.stream_state(_Sess(_Ssm(["InProgress"])), "i-1", wait_s=25, sleep=lambda s: None)
        finally:
            time.monotonic = orig
