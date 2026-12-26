"""Cấu hình job streaming: YAML trong code + hotfix (chỉ dùng khi còn khớp bản main)."""

import json

import pytest

from streaming import config as SC


def test_mini_yaml_trung_pyyaml():
    yaml = pytest.importorskip("yaml")
    for p in (SC.ROOT / SC.DIR).glob("*.yml"):
        t = p.read_text(encoding="utf-8")
        assert SC.mini_yaml(t) == yaml.safe_load(t), p.name


def test_yaml_trong_repo_hop_le():
    for j in SC.jobs():
        raw, path = SC.main_entry(j)
        assert path == f"streaming_etl/jobs/{j}.yml" and SC.validate(j, raw)["name"] == j


@pytest.mark.parametrize("change, msg", [
    ({"batch": {"max_records": 0, "max_seconds": 60}}, "ngoài khoảng"),
    ({"batch": {"max_records": "nhiều", "max_seconds": 60}}, "phải là số"),
    ({"topic": "aml.interbank.transfers"}, "topic"),
    ({"group": "khac"}, "fingraph-src-"),
    ({"name": "khac"}, "name"),
    ({"extra": 1}, "Khoá lạ"),
])
def test_kiem_loi(change, msg):
    raw, _ = SC.main_entry("card_events_iceberg")
    with pytest.raises(SC.ConfigError, match=msg):
        SC.validate("card_events_iceberg", {**raw, **change})


class _Log:
    def __init__(self, item=None):
        self.item = item

    def get_item(self, Key):
        assert Key == {"job_name": "stm.card_profile_dynamo", "run_key": SC.HOTFIX_KEY}
        return {"Item": self.item} if self.item else {}


def test_hotfix_chi_dung_khi_khop_main():
    raw, _ = SC.main_entry("card_profile_dynamo")
    hot = {**raw, "workers": 4}
    cfg, info = SC.effective("card_profile_dynamo", _Log({"config": json.dumps(hot), "base_sha": SC.sha(raw), "by": "de@x.vn"}))
    assert cfg["workers"] == 4 and info["origin"] == "hotfix" and info["by"] == "de@x.vn"
    cfg, info = SC.effective("card_profile_dynamo", _Log({"config": json.dumps(hot), "base_sha": "cu", "by": "de@x.vn"}))
    assert cfg["workers"] == raw["workers"] and info["origin"] == "main" and "main đã đổi" in info["note"]
    bad = {**raw, "workers": 999}
    cfg, info = SC.effective("card_profile_dynamo", _Log({"config": json.dumps(bad), "base_sha": SC.sha(raw)}))
    assert info["origin"] == "main" and "lỗi" in info["note"]
    assert SC.effective("card_profile_dynamo", None)[1]["origin"] == "main"
