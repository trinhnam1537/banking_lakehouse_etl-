"""Trang Giám sát › Streaming: hai job luồng staging (Kafka -> Iceberg -> DynamoDB) đọc từ RUN#."""

import datetime as dt

from apps.web import platform as PF

NOW = dt.datetime(2026, 12, 26, 12, tzinfo=dt.timezone.utc)


def run(minutes_ago, status="SUCCESS", n=100, lag=None):
    t = (NOW - dt.timedelta(minutes=minutes_ago)).isoformat(timespec="seconds")
    return {"run_key": f"RUN#{t}#x", "status": status, "started_at": t, "ended_at": t, "records_written": n,
            "metrics": {"lag_seconds": lag} if lag is not None else {}}


def test_stage_view_states_and_totals():
    rows = {r["id"]: r for r in PF.stage_view({
        "stm.card_events_iceberg": [run(30), run(5, n=40)],
        "stm.card_profile_dynamo": [run(2, "FAILED", 0), run(3, lag=70)],
    }, NOW)}
    sink, dyn = rows["stm.card_events_iceberg"], rows["stm.card_profile_dynamo"]
    assert sink["state"] == "ok" and sink["records_24h"] == 140 and sink["runs_24h"] == 2 and sink["minutes_ago"] == 5
    assert dyn["state"] == "bad" and dyn["failed_24h"] == 1


def test_stage_view_off_when_quiet():
    rows = PF.stage_view({"stm.card_events_iceberg": [run(45)]}, NOW)
    assert [r["state"] for r in rows] == ["off", "off"]
    assert rows[1]["last_at"] is None and rows[1]["records_24h"] == 0
