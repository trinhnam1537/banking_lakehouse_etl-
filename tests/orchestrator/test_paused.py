"""Tạm dừng lịch từ app (cột paused do app sở hữu): schedule-sync gỡ lịch, trigger bỏ lần chạy tự động, chạy tay vẫn được."""

from __future__ import annotations

from orchestrator import schedule_sync as S

from .conftest import Env


def test_paused_thi_khong_co_lich():
    item = {"enabled": True, "schedule_enabled": True, "schedule_expression": "cron(0 1 * * ? *)"}
    assert S.desired_expression(item) == "cron(0 1 * * ? *)"
    assert S.desired_expression({**item, "paused": True}) is None
    assert S.desired_expression({**item, "paused": False}) == "cron(0 1 * * ? *)"


def _pause(env: Env, name: str):
    env.ddb.Table(env.SRC_CFG).update_item(Key={"job_name": name}, UpdateExpression="SET paused = :t, paused_by = :b",
                                           ExpressionAttributeValues={":t": True, ":b": "a@x.vn"})


def test_paused_bo_qua_tick_lich_va_luong_sau(env: Env):
    env.seed_src("a")
    _pause(env, "a")
    for trig in ({"type": "schedule", "scheduled_time": "2026-12-24T01:00:00Z"}, {"type": "upstream"}):
        res = env.trigger.handle({"job_id": "src.a", "trigger": trig})
        assert res["status"] == "SKIPPED" and "a@x.vn" in res["reason"]
    assert env.sfn.started == []


def test_paused_van_chay_tay_va_tu_app(env: Env):
    env.seed_src("a")
    _pause(env, "a")
    assert env.trigger.handle({"job_id": "src.a"})["status"] == "STARTED"
    assert env.trigger.handle({"job_id": "src.a", "trigger": {"type": "app", "user": "a@x.vn"}})["status"] == "STARTED"
