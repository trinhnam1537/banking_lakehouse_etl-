"""Checkpoint: kiểu mốc theo entry, điều kiện an toàn, đặt / lùi / xoá có lịch sử và ghi có điều kiện, tra offset Kafka theo thời điểm."""

import datetime as dt
import json
import time

import pytest

from apps.web import checkpoints as CK


class CondFail(Exception):
    pass


CondFail.__name__ = "ConditionalCheckFailedException"


class Table:
    """DynamoDB giả: đủ get / put / delete có điều kiện updated_at / attribute_not_exists và query begins_with."""

    def __init__(self, items=()):
        self.items = {(i["job_name"], i["run_key"]): dict(i) for i in items}

    def get_item(self, Key, ConsistentRead=False):
        it = self.items.get((Key["job_name"], Key["run_key"]))
        return {"Item": dict(it)} if it else {}

    def _check(self, k, kw):
        cur = self.items.get(k)
        c = kw.get("ConditionExpression")
        if c == "attribute_not_exists(run_key)" and cur:
            raise CondFail()
        if c == "updated_at = :e" and (not cur or cur.get("updated_at") != kw["ExpressionAttributeValues"][":e"]):
            raise CondFail()

    def put_item(self, Item, **kw):
        k = (Item["job_name"], Item["run_key"])
        self._check(k, kw)
        self.items[k] = dict(Item)

    def delete_item(self, Key, **kw):
        k = (Key["job_name"], Key["run_key"])
        self._check(k, kw)
        self.items.pop(k, None)

    def query(self, KeyConditionExpression, ScanIndexForward=True, Limit=100, **_kw):
        job = KeyConditionExpression._values[0]._values[1]
        pre = KeyConditionExpression._values[1]._values[1]
        rows = sorted([v for (j, r), v in self.items.items() if j == job and r.startswith(pre)], key=lambda x: x["run_key"],
                      reverse=not ScanIndexForward)
        return {"Items": rows[:Limit]}


KAFKA = {"job_name": "cards_authorizations", "config": json.dumps({"source_type": "kafka", "runtime": {"profile": "edge"},
                                                                   "kafka": {"topic": "card.authorizations", "auto_offset_reset": "earliest"}})}
JDBC = {"job_name": "corebank_trans", "paused": True,
        "config": json.dumps({"source_type": "jdbc", "cdc": {"mode": "cdc1", "watermark_column": "trans_id", "watermark_type": "int"}})}


def _ckpt_items(job, marks, at="2026-12-26T11:00:00+00:00"):
    return [{"job_name": job, "run_key": "CKPT#LATEST", "watermarks": marks, "updated_at": at, "run_id": "r2", "source_status": "SUCCESS"},
            {"job_name": job, "run_key": "CKPT#2026-12-26T10:00:00.000001+00:00#r1", "watermarks": {"0": "100", "1": "200"},
             "updated_at": "2026-12-26T10:00:00+00:00", "run_id": "r1", "source_status": "SUCCESS"},
            {"job_name": job, "run_key": "RUN#2026-12-26T11:00:00+00:00#r2", "status": "SUCCESS"}]


def test_kieu_moc_theo_entry():
    k = CK.spec("src.cards_authorizations", KAFKA)
    assert (k["type"], k["runner"], k["topic"], k["job_name"]) == ("offset", "kafka-machine", "card.authorizations", "cards_authorizations")
    j = CK.spec("src.corebank_trans", JDBC)
    assert (j["type"], j["runner"], j["column"]) == ("int", "orchestrator", "trans_id")
    s = CK.spec("stm.card_profile_dynamo")
    assert s["single"] and s["type"] == "timestamp" and s["job_name"] == "stm.card_profile_dynamo"
    with pytest.raises(LookupError):
        CK.spec("slv.cards_authorization")


def test_dieu_kien_an_toan():
    j = CK.spec("src.corebank_trans", JDBC)
    assert CK.guard(j, {**JDBC, "paused": False}, [], None).startswith("Tạm dừng lịch")
    assert CK.guard(j, JDBC, [{"status": "RUNNING"}], None).startswith("Job đang có lần chạy")
    assert CK.guard(j, JDBC, [{"status": "SUCCESS"}], None) is None
    k = CK.spec("src.cards_authorizations", KAFKA)
    on = [{"unit": "fingraph-kafka-sink.timer", "active": "active"}]
    assert "fingraph-kafka-sink.timer" in CK.guard(k, KAFKA, [], on)
    assert CK.guard(k, KAFKA, [], [{"unit": "fingraph-kafka-sink.timer", "active": "inactive"}]) is None
    assert CK.guard(k, KAFKA, [], None) is None                       # máy Kafka tắt: không gì chạy


def test_kiem_gia_tri():
    k = CK.spec("src.cards_authorizations", KAFKA)
    assert CK.normalize(k, {"0": " 90 ", "1": "-1"}, {"0": "100", "1": "200"}) == {"0": "90", "1": "-1"}
    with pytest.raises(ValueError, match="vượt mốc"):
        CK.normalize(k, {"0": "150"}, {"0": "100"})
    assert CK.normalize(k, {"0": "150"}, {"0": "100"}, only_back=False) == {"0": "150"}
    for bad in ({"0": "abc"}, {"x": "1"}, {"0": "-5"}, {}):
        with pytest.raises(ValueError):
            CK.normalize(k, bad, {})
    s = CK.spec("stm.card_profile_dynamo")
    assert CK.normalize(s, {"default": "2026-12-26T10:00:00Z"}, {"default": "2026-12-26T11:00:00+00:00"}) == {"default": "2026-12-26T10:00:00+00:00"}
    with pytest.raises(ValueError, match="sau mốc"):
        CK.normalize(s, {"default": "2026-12-26T12:00:00Z"}, {"default": "2026-12-26T11:00:00+00:00"})
    with pytest.raises(ValueError, match="tương lai"):
        CK.normalize(s, {"default": (dt.datetime.now(dt.timezone.utc) + dt.timedelta(days=1)).isoformat()}, {}, only_back=False)
    with pytest.raises(ValueError):
        CK.normalize(s, {"0": "2026-12-26T10:00:00Z"}, {})


def test_dat_lui_xoa_co_lich_su_va_hoan_tac():
    t = Table(_ckpt_items("cards_authorizations", {"0": "300", "1": "400"}))
    sp = CK.spec("src.cards_authorizations", KAFKA)
    v = CK.view(t, sp)
    assert v["latest"]["watermarks"] == {"0": "300", "1": "400"} and [h["run_id"] for h in v["history"]] == ["r1"]
    out = CK.write(t, sp, {"0": "250", "1": "400"}, v["latest"]["updated_at"], "de@x.vn", "set")
    assert out["previous"] == {"0": "300", "1": "400"}
    v2 = CK.view(t, sp)
    assert v2["latest"]["watermarks"] == {"0": "250", "1": "400"} and v2["latest"]["by"] == "de@x.vn"
    manual = v2["history"][0]
    assert manual["action"] == "set" and manual["previous"] == {"0": "300", "1": "400"} and manual["key"].endswith("#manual-de@x.vn")
    with pytest.raises(CK.Refused):                                    # bản đang xem đã cũ (người khác / job vừa ghi)
        CK.write(t, sp, {"0": "1"}, v["latest"]["updated_at"], "b@x.vn", "set")
    old = next(h for h in v2["history"] if h["run_id"] == "r1")
    CK.write(t, sp, CK.history_marks(t, sp, old["key"]), v2["latest"]["updated_at"], "de@x.vn", "rewind")
    v3 = CK.view(t, sp)
    assert v3["latest"]["watermarks"] == {"0": "100", "1": "200"}
    CK.reset(t, sp, v3["latest"]["updated_at"], "de@x.vn")
    v4 = CK.view(t, sp)
    assert v4["latest"] is None and v4["history"][0]["action"] == "reset"
    assert CK.history_marks(t, sp, v4["history"][0]["key"]) == {"0": "100", "1": "200"}       # hoàn tác lần xoá
    with pytest.raises(LookupError):
        CK.history_marks(t, sp, "CKPT#LATEST")
    # chưa có mốc: ghi mới cần attribute_not_exists
    CK.write(t, sp, {"0": "5"}, None, "de@x.vn", "set")
    assert CK.view(t, sp)["latest"]["watermarks"] == {"0": "5"}


def test_mot_moc_cua_stream_dynamo():
    t = Table([{"job_name": "stm.card_profile_dynamo", "run_key": "CKPT#LATEST", "watermark": "2026-12-26T11:54:16+00:00",
                "updated_at": "2026-12-26T11:55:07+00:00", "rows": 120}])
    sp = CK.spec("stm.card_profile_dynamo")
    assert CK.view(t, sp)["latest"]["watermarks"] == {"default": "2026-12-26T11:54:16+00:00"}
    CK.write(t, sp, {"default": "2026-12-26T11:00:00+00:00"}, "2026-12-26T11:55:07+00:00", "de@x.vn", "set")
    it = t.items[("stm.card_profile_dynamo", "CKPT#LATEST")]
    assert it["watermark"] == "2026-12-26T11:00:00+00:00" and "watermarks" not in it    # đúng định dạng dynamo_upsert.load_mark đọc


def test_tra_offset_theo_thoi_diem():
    s = CK.offsets_script("card.authorizations", [0, 1], 1798285458683)
    assert "-o @1798285458683" in s and "-p 1" in s and s.count("rpk topic consume") == 2
    with pytest.raises(ValueError):
        CK.offsets_script("x; rm -rf /", [0], 1)
    found = CK.parse_offsets("OFF 0 294507\nOFF 1 none\nrác\n")
    assert found == {"0": 294507, "1": None}
    assert CK.marks_for_time(found, {"0": "295000", "1": "300885"}) == {"0": "294506", "1": "300885"}


fastapi = pytest.importorskip("fastapi")
pytest.importorskip("authlib")
from apps.web import workspace as WS                 # noqa: E402
from tests.web.test_web_api import H, client, env    # noqa: E402,F401

PLATFORM = {"sub": "p1", "email": "de@x.vn", "cognito:groups": ["data-platform"]}


def _wire(env, table, item):
    class Sess:
        def resource(self, *a, **k):
            class R:
                def Table(self, name):
                    return table
            return R()

    env.mp.setattr(WS.Aws, "read", lambda self: Sess())
    env.mp.setattr(WS.Aws, "checkpoint", lambda self, who: Sess())
    env.mp.setattr(WS, "config_item", lambda s, j: ("src", j[4:], None, item))
    env.mp.setattr(WS, "kafka_instance", lambda s: None)


def test_api_xem_duoc_nhung_sua_phai_dang_nhap_lai_va_tam_dung(env, capsys):
    t = Table(_ckpt_items("corebank_trans", {"default": "4680946"}))
    _wire(env, t, {**JDBC, "paused": False})
    assert client(env).get("/api/ws/jobs/src.corebank_trans/checkpoint").status_code == 403          # nhân viên
    c = client(env, claims={**PLATFORM, "auth_time": time.time() - 5 * 3600})
    v = c.get("/api/ws/jobs/src.corebank_trans/checkpoint").json()
    assert v["latest"]["watermarks"] == {"default": "4680946"} and v["blocked"].startswith("Tạm dừng lịch")
    body = {"action": "set", "watermarks": {"default": "4600000"}, "expect_updated_at": v["latest"]["updated_at"]}
    r = c.post("/api/ws/jobs/src.corebank_trans/checkpoint", headers=H, json=body)
    assert r.status_code == 403 and r.json()["detail"] == "stepup"
    c = client(env, claims={**PLATFORM, "auth_time": time.time() - 30})
    assert c.post("/api/ws/jobs/src.corebank_trans/checkpoint", headers=H, json=body).status_code == 409   # chưa tạm dừng
    _wire(env, t, JDBC)
    r = c.post("/api/ws/jobs/src.corebank_trans/checkpoint", headers=H, json=body)
    assert r.status_code == 200 and r.json()["previous"] == {"default": "4680946"}
    assert '"action": "ws_ckpt_set"' in capsys.readouterr().out
    assert c.post("/api/ws/jobs/src.corebank_trans/checkpoint", headers=H, json={**body, "watermarks": {"default": "x"}}).status_code in (400, 409)
    assert c.get("/api/ws/jobs/slv.cards_authorization/checkpoint").status_code in (404, 422)
