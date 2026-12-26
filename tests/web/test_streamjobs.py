"""Job streaming trên app: lệnh trên máy chỉ từ danh sách cố định, cấu hình YAML + hotfix có kiểm, kéo lại (SEEK / seek group)."""

import json
import time

import pytest

from apps.web import streamjobs as SJ
from streaming import config as SC
from tests.web.test_checkpoints import Table

STATE = {"available": True, "units": [
    {"unit": "fingraph-stream-iceberg.service", "on": True, "active": "active", "enabled": "enabled"},
    {"unit": "fingraph-stream-dynamo.timer", "on": False, "active": "inactive", "enabled": "disabled"}],
    "groups": [{"group": "fingraph-src-stream-iceberg", "state": "Stable", "lag": 12}],
    "clickhouse": {"ingest_on": True}}


def test_lenh_tren_may_chi_tu_danh_sach():
    assert SJ.control_script("card_events_iceberg", "restart").startswith("systemctl restart fingraph-stream-iceberg.service")
    assert "disable --now fingraph-stream-dynamo.timer" in SJ.control_script("card_profile_dynamo", "pause")
    assert "start --no-block fingraph-stream-dynamo.service" in SJ.control_script("card_profile_dynamo", "run_once")
    assert "00_pause_ingest.sql" in SJ.control_script("clickhouse_ingest", "stop")
    for job, act in (("card_events_iceberg", "pause"), ("clickhouse_ingest", "restart"), ("x; rm -rf /", "stop")):
        with pytest.raises(LookupError):
            SJ.control_script(job, act)
    s = SJ.clickhouse_seek_script(1_798_280_000_000)
    assert "rpk group seek fingraph-rt-clickhouse --to 1798280000000 --topics card.authorizations" in s
    assert s.index("DETACH") < s.index("group seek") < s.index("ATTACH") and "90_ingest.sql" in s
    with pytest.raises(ValueError):
        SJ.clickhouse_seek_script("1; reboot")


def test_trang_thai_tung_job():
    by = {j["id"]: j for j in SJ.catalog(STATE)}
    assert by["card_events_iceberg"]["on"] and by["card_events_iceberg"]["lag"] == 12
    assert not by["card_profile_dynamo"]["on"] and by["card_profile_dynamo"]["state"] == "inactive"
    assert by["clickhouse_ingest"]["on"]
    assert by["cards_producer"]["state"] == "chưa cài"
    assert all(j["state"] == "máy tắt" for j in SJ.catalog({}))


def test_hotfix_cau_hinh_co_kiem_va_khoa_lac_hau():
    log = Table()
    v = SJ.config_view("card_profile_dynamo", log)
    assert v["origin"] == "main" and v["path"] == "streaming_etl/jobs/card_profile_dynamo.yml" and v["hotfix"] is None
    new = v["yaml"].replace("workers: 8", "workers: 4")
    assert not SJ.config_check("card_profile_dynamo", new)["raw"]["workers"] == 8
    with pytest.raises(SC.ConfigError, match="người khác"):
        SJ.config_save("card_profile_dynamo", new, "sha-cu", log, "de@x.vn")
    out = SJ.config_save("card_profile_dynamo", new, v["sha"], log, "de@x.vn")
    assert out["origin"] == "hotfix"
    it = log.items[("stm.card_profile_dynamo", SC.HOTFIX_KEY)]
    assert it["base_sha"] == v["main_sha"] and json.loads(it["config"])["workers"] == 4
    cfg, info = SC.effective("card_profile_dynamo", log)
    assert cfg["workers"] == 4 and info["origin"] == "hotfix"
    v2 = SJ.config_view("card_profile_dynamo", log)
    assert v2["origin"] == "hotfix" and "workers: 4" in v2["yaml"] and v2["hotfix"]["by"] == "de@x.vn"
    # lưu lại đúng bản main = bỏ hotfix
    assert SJ.config_save("card_profile_dynamo", v["main_yaml"], v2["sha"], log, "de@x.vn")["origin"] == "main"
    assert ("stm.card_profile_dynamo", SC.HOTFIX_KEY) not in log.items
    with pytest.raises(SC.ConfigError, match="cú pháp"):
        SJ.config_check("card_profile_dynamo", "workers: [1,")
    with pytest.raises(SC.ConfigError, match="ngoài khoảng"):
        SJ.config_check("card_profile_dynamo", new.replace("workers: 4", "workers: 99"))
    with pytest.raises(LookupError):
        SJ.config_check("cards_producer", new)


def test_yeu_cau_seek():
    log = Table()
    r = SJ.request_seek(log, "de@x.vn", offsets={"0": 10, "2": 0})
    assert r["offsets"] == {"0": 10, "2": 0} and log.items[("stm.card_events_iceberg", "CKPT#SEEK")]["by"] == "de@x.vn"
    SJ.request_seek(log, "de@x.vn", timestamp_ms=int(time.time() * 1000) - 600_000)
    assert "offsets" not in log.items[("stm.card_events_iceberg", "CKPT#SEEK")]
    for kw in ({}, {"offsets": {"0": 1}, "timestamp_ms": 1}, {"offsets": {"0": -1}}, {"offsets": {"a": 1}},
               {"timestamp_ms": int(time.time() * 1000) + 3_600_000}):
        with pytest.raises(ValueError):
            SJ.request_seek(log, "de@x.vn", **kw)


def test_chi_tiet_job():
    log = Table([{"job_name": "stm.card_events_iceberg", "run_key": "RUN#2026-12-26T11:00:00+00:00#a", "run_id": "a", "status": "RUNNING",
                  "records_read": 10, "watermarks": {"0": "41"}, "metrics": {"rejected": 0}},
                 {"job_name": "stm.card_events_iceberg", "run_key": "CKPT#SEEK", "offsets": {"0": 5}, "by": "de@x.vn"}])
    d = SJ.detail("card_events_iceberg", log, STATE)
    assert d["status"]["on"] and d["runs"][0]["read"] == 10 and d["offsets"] == {"0": "41"}
    assert d["seek"]["offsets"] == {"0": 5} and d["config"]["origin"] == "main" and d["actions"] == ["start", "stop", "restart"]
    assert SJ.detail("clickhouse_ingest", log, None)["status"]["state"] == "không rõ"
    with pytest.raises(LookupError):
        SJ.detail("khong_co", log, STATE)
