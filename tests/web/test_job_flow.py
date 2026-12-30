"""Flow bên trong một job (tab Flow): dựng từ entry YAML thật trong repo."""

from apps.web import lineage as LN
# ---------------------------------------------------------------- flow của một job

def _conf(path):
    import pathlib

    import yaml

    return yaml.safe_load((pathlib.Path(__file__).resolve().parents[2] / path).read_text(encoding="utf-8"))


def _entries(*pairs):
    import json

    from apps.web import workspace as WS

    cfgs = {"src": [], "slv": []}
    for layer, path in pairs:
        c = _conf(path)
        cfgs[layer].append({"job_name": c["name"], "config": json.dumps(c), "source_type": c.get("source_type"),
                            "target_table": f"{c['target']['database']}.{c['target']['table']}" if layer == "slv" else None})
    return WS.entries_view(cfgs)["entries"]


def test_flow_job_nguon_jdbc_toi_silver_va_trang_app():
    ents = _entries(("src", "sourcing_etl/sources/corebank/corebank_trans.yml"), ("slv", "silver_etl/entries/corebank/corebank_trans.yml"))
    f = LN.job_flow("src", "corebank_trans", _conf("sourcing_etl/sources/corebank/corebank_trans.yml"), ents)
    k = {s["kind"]: s for s in f["steps"]}
    assert [s["kind"] for s in f["steps"]] == ["source", "checkpoint", "run", "landing", "silver", "uses"]
    assert "bảng: core.trans" in k["source"]["lines"] and "secret_name: fingraph/src/corebank_pg" in k["source"]["lines"]
    assert k["checkpoint"]["tab"] == "checkpoint" and "cột trans_id (int)" in k["checkpoint"]["lines"][1]
    assert k["silver"]["links"][0]["job"] == "slv.corebank_trans"
    used = {x["label"] for x in k["uses"]["links"]}
    assert "silver_corebank.trans" in used and "gold.corebank_uc2" in used


def test_flow_kafka_va_silver_va_transform():
    f = LN.job_flow("src", "cards_authorizations", _conf("sourcing_etl/sources/cards/cards_authorizations.yml"), [])
    k = {s["kind"]: s for s in f["steps"]}
    assert "topic: card.authorizations" in k["source"]["lines"] and not any("sasl_password" in x for x in k["source"]["lines"])
    assert "offset từng partition" in k["checkpoint"]["lines"][1] and "máy Kafka" in k["run"]["lines"][0]
    s = LN.job_flow("slv", "berka_card", _conf("silver_etl/entries/berka/berka_card.yml"), [])
    assert [x["kind"] for x in s["steps"]] == ["landing", "transform", "quality", "table", "uses"]
    assert s["steps"][3]["links"][0] == {"label": "silver_berka.card", "table": "/du-lieu/bang/silver_berka/card",
                                         "sql": "SELECT * FROM silver_berka.card LIMIT 100"}
    x = LN.job_flow("xfm", "gold.aml_detect", {}, [])
    assert {lk["label"] for lk in x["steps"][-1]["links"]} >= {"Cảnh báo rửa tiền"} and "Tổng quan tuân thủ" not in {lk["label"] for lk in x["steps"][-1]["links"]}
