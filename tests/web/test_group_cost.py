"""Chi phí theo nhóm nguồn + ô streaming (plan Phần 5)."""
import json

import pytest

pytest.importorskip("fastapi")

from apps.web import monitor as MN  # noqa: E402

CFGS = {
    "src": [
        {"job_name": "berka_account", "config_path": "sourcing_etl/sources/berka/berka_account.yml",
         "config": json.dumps({"target": {"dataset": "berka/account"}})},
        {"job_name": "cards_authorizations", "config_path": "sourcing_etl/sources/cards/cards_authorizations.yml",
         "config": json.dumps({"target": {"dataset": "cards/authorizations"}})},
        {"job_name": "corebank_loan", "config": json.dumps({"target": {"dataset": "corebank/loan"}})},  # chưa có config_path
    ],
    "slv": [
        {"job_name": "berka_account", "source_dataset": "berka/account", "config_path": "silver_etl/entries/berka/berka_account.yml"},
        # tên silver khác tên nguồn: vẫn vào nhóm của nguồn ghi dataset nó đọc
        {"job_name": "cards_authorization", "source_dataset": "cards/authorizations", "config_path": "silver_etl/entries/aml/x.yml"},
        {"job_name": "gleif_parent_entity", "source_dataset": "gleif/lei_records"},  # không có nguồn nào ghi dataset này
    ],
}


def test_source_groups_by_folder_then_dataset():
    src, slv = MN.source_groups(CFGS)
    assert src == {"berka_account": "berka", "cards_authorizations": "cards", "corebank_loan": "corebank"}
    assert slv == {"berka_account": "berka", "cards_authorization": "cards", "gleif_parent_entity": "gleif"}


@pytest.mark.parametrize("layer,entry,group", [
    ("source", "berka_account", "berka"),
    ("silver", "cards_authorization", "cards"),
    ("silver", "maintenance", MN.MAINTENANCE),
    ("gold", "gold.iceberg_maintenance", MN.MAINTENANCE),
    ("gold", "gold.aml_detect", "Gold / ontology"),
    ("ontology", "onto.build_graph", "Gold / ontology"),
    ("ops", "fingraph-dev-ops-spark", "Vận hành"),
    ("source", "khong_co", "Khác"),
])
def test_job_group(layer, entry, group):
    src, slv = MN.source_groups(CFGS)
    assert MN.job_group(layer, entry, src, slv) == group


def test_group_cost_totals_and_daily():
    job_cost = [
        {"layer": "source", "entry": "berka_account", "runs": 2, "usd": 0.1, "records": 1000},
        {"layer": "silver", "entry": "berka_account", "runs": 2, "usd": 0.3, "records": 1000},
        {"layer": "silver", "entry": "cards_authorization", "runs": 1, "usd": 0.2, "records": 0},
        {"layer": "gold", "entry": "gold.aml_detect", "runs": 1, "usd": 0.4, "records": None},
    ]
    daily = [{"day": "2026-12-01", "layer": "silver", "entry": "berka_account", "usd": 0.3},
             {"day": "2026-12-01", "layer": "source", "entry": "berka_account", "usd": 0.1},
             {"day": "2026-12-02", "layer": "gold", "entry": "gold.aml_detect", "usd": 0.4}]
    g = MN.group_cost(job_cost, daily, CFGS, top=1)
    by = {x["group"]: x for x in g["groups"]}
    assert by["berka"]["usd"] == pytest.approx(0.4) and by["berka"]["runs"] == 4 and by["berka"]["src"] == 1 and by["berka"]["slv"] == 1
    assert by["berka"]["usd_per_m_records"] == pytest.approx(0.4 / 2000 * 1e6)
    assert by["cards"]["usd_per_m_records"] is None              # 0 bản ghi: không chia
    assert sum(x["share"] for x in g["groups"]) == pytest.approx(1.0)
    assert g["glue_usd"] == pytest.approx(1.0)
    assert g["group_top"] == ["berka"] or g["group_top"] == ["Gold / ontology"]
    top = g["group_top"][0]
    d1 = next(d for d in g["group_daily"] if d["day"] == "2026-12-01")
    assert d1[top] + d1["Khác"] == pytest.approx(0.4)


USAGE = """A fingraph-cards-stream.service 1000000
A docker-abc.scope 5000000
A docker-def.scope 100
A sshd.service 10
B fingraph-cards-stream.service 4000000
B docker-abc.scope 11000000
B docker-def.scope 100
B sshd.service 10
B fingraph-kafka-sink.service 3000000
ID abc fingraph-clickhouse-1
ID def fingraph-redpanda-1
NPROC 2
"""


def test_parse_usage_rates_and_names():
    u = MN.parse_usage(USAGE, window_s=10)
    cap = 10 * 1e6 * 2
    assert u["cpu"]["fingraph-cards-stream.service"] == pytest.approx(3e6 / cap)
    assert u["cpu"]["fingraph-clickhouse-1"] == pytest.approx(6e6 / cap)
    assert u["cpu"]["fingraph-kafka-sink.service"] == pytest.approx(3e6 / cap)   # bắt đầu trong lúc đo
    assert "fingraph-redpanda-1" not in u["cpu"] and "sshd.service" not in u["cpu"]   # không dùng CPU
    assert u["nproc"] == 2


def test_stream_tiles_split_machine_cost():
    u = MN.parse_usage(USAGE, window_s=10)
    job_cost = [{"layer": "source", "entry": "cards_authorizations", "records": 2_000_000}]
    t = MN.stream_tiles(u, 2.0, job_cost, days=30)
    by = {x["id"]: x for x in t["tiles"]}
    assert by["clickhouse"]["usd_day"] == pytest.approx(2.0 * 0.3)
    assert by["redpanda"]["usd_day"] == 0.0 and by["redpanda"]["cpu"] is None
    assert by["kafka-sink"]["records"] == 2_000_000
    assert by["kafka-sink"]["usd_per_m_records"] == pytest.approx(2.0 * 0.15 * 30 / 2_000_000 * 1e6)
    total = sum(x["usd_day"] for x in t["tiles"]) + t["other"]["usd_day"] + t["idle"]["usd_day"]
    assert total == pytest.approx(2.0)                         # tổng các ô + phần còn lại = tiền máy


def test_stream_tiles_not_measured():
    t = MN.stream_tiles(None, 2.0, [], days=30)
    assert all(x["cpu"] is None and x["usd_day"] is None for x in t["tiles"]) and t["idle"] is None


def test_kafka_usd_day_skips_last_partial_day():
    rows = [{"day": "2026-12-01", "component": MN.KAFKA_COMPONENT, "usd": 1.0},
            {"day": "2026-12-02", "component": MN.KAFKA_COMPONENT, "usd": 3.0},
            {"day": "2026-12-03", "component": MN.KAFKA_COMPONENT, "usd": 0.1},
            {"day": "2026-12-02", "component": "Neptune", "usd": 9.0}]
    assert MN.kafka_usd_day(rows) == pytest.approx(2.0)
    assert MN.kafka_usd_day([]) is None


def test_usage_script_fixed_and_readonly():
    s = MN.USAGE_SCRIPT
    assert "/sys/fs/cgroup/system.slice" in s and "docker ps" in s
    for bad in ("rm ", "systemctl ", "docker exec", ">"):
        assert bad not in s.replace("2>", "")


def test_stream_tiles_uoc_tinh_job_theo_lo_khi_lo_luc_do():
    """kafka-sink lỡ lô trong 30 giây đo: ước tính 288 lần/ngày × 11 giây trên 2 nhân, trừ khỏi phần nhàn rỗi."""
    usage = {"cpu": {"fingraph-stream-iceberg.service": 0.10, "fingraph-clickhouse-1": 0.20}, "nproc": 2, "at": "2026-12-27T08:00:00+00:00"}
    batch = {"fingraph-kafka-sink.service": {"runs_day": 288, "p50_s": 11}}
    out = MN.stream_tiles(usage, 0.55, [], 30, batch)
    t = {x["id"]: x for x in out["tiles"]}
    est = 288 * 11 / 86400 / 2
    assert t["kafka-sink"]["estimated"] and abs(t["kafka-sink"]["cpu"] - est) < 1e-9
    assert abs(t["kafka-sink"]["usd_day"] - 0.55 * est) < 1e-9
    assert not t["stream-iceberg"]["estimated"] and t["stream-iceberg"]["usd_day"] == 0.55 * 0.10
    assert abs(out["idle"]["cpu"] - (1 - 0.30 - est)) < 1e-9
    # job theo lô bị lần đo bắt trúng (24 % trong 30 giây) vẫn tính theo thời gian chạy
    usage["cpu"]["fingraph-stream-dynamo.service"] = 0.24
    batch["fingraph-stream-dynamo.service"] = MN.batch_from_runs(
        [{"started_at": f"2026-12-27T07:{m:02d}:00+00:00", "ended_at": f"2026-12-27T07:{m:02d}:36+00:00"} for m in range(0, 60, 2)])
    assert abs(batch["fingraph-stream-dynamo.service"]["runs_day"] - 30 / (58 / 60) * 24) < 1e-6
    t = {x["id"]: x for x in MN.stream_tiles(usage, 0.55, [], 30, batch)["tiles"]}
    assert t["stream-dynamo"]["estimated"] and t["stream-dynamo"]["cpu"] < 0.24
    assert MN.stream_tiles(None, 0.55, [], 30, batch)["tiles"][1]["cpu"] is None     # chưa đo: không ước tính
