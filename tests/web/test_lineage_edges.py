"""Cạnh lineage mang bước, job, cấu hình, code và link (kế hoạch 01-2027 L1-L3, L6)."""
import json
import pathlib

import pytest

pytest.importorskip("fastapi")

from apps.web import lineage as LN  # noqa: E402
from apps.web import workspace as WS  # noqa: E402

ROOT = pathlib.Path(__file__).resolve().parents[2]

CFG = {
    "src": [{"job_name": "corebank_trans", "source_type": "jdbc", "config_path": "sourcing/entries/corebank_trans.yaml",
             "config": json.dumps({"source_type": "jdbc", "target": {"dataset": "corebank/trans"}, "runtime": {"profile": "src-vpc"}})},
            {"job_name": "kafka_card", "source_type": "kafka",
             "config": json.dumps({"source_type": "kafka", "target": {"dataset": "cards/auth"}, "runtime": {"profile": "edge"}})}],
    "slv": [{"job_name": "corebank_trans", "writer": "merge", "target_table": "silver_corebank.trans", "source_dataset": "corebank/trans",
             "config_path": "silver/entries/corebank_trans.yaml", "config": "{}"}],
}


@pytest.fixture()
def g():
    return LN.graph(WS.entries_view(CFG)["entries"], prefix="fingraph-dev", region="ap-southeast-1")


def edge(g, a, b):
    return next(e for e in g["edges"] if e["from"] == a and e["to"] == b)


def test_s2r_co_job_config_link(g):
    e = edge(g, "src:corebank_trans", "tbl:landing/corebank/trans")
    assert e["step"] == "s2r" and e["job"]["id"] == "src.corebank_trans" and e["job"]["glue_job"] == "fingraph-dev-src-vpc"
    assert e["config"]["table"] == "fingraph-dev-src-job-config" and e["config"]["path"] == "sourcing/entries/corebank_trans.yaml"
    hrefs = {lk["href"] for lk in e["links"]}
    assert "/jobs/src.corebank_trans?tab=config" in hrefs
    assert any("github.com" in h and h.endswith("sourcing/entries/corebank_trans.yaml") for h in hrefs)
    assert any("gluestudio" in h and "fingraph-dev-src-vpc" in h for h in hrefs)


def test_nguon_edge_khong_qua_glue(g):
    e = edge(g, "src:kafka_card", "tbl:landing/cards/auth")
    assert e["job"]["glue_job"] is None and "Kafka" in e["job"]["runner"]
    assert not any("gluestudio" in lk["href"] for lk in e["links"])


def test_r2s_hai_canh_cung_entry(g):
    a = edge(g, "tbl:landing/corebank/trans", "slv:corebank_trans")
    b = edge(g, "slv:corebank_trans", "tbl:silver_corebank.trans")
    assert a["step"] == b["step"] == "r2s"
    assert a["job"]["glue_job"] == "fingraph-dev-slv-spark" and a["config"]["table"] == "fingraph-dev-slv-job-config"


def test_transform_theo_tang(g):
    s2g = edge(g, "tbl:silver_corebank.client", "xfm:gold.corebank_customer_card")
    assert s2g["step"] == "s2g" and s2g["job"]["glue_job"] == "fingraph-dev-gold-spark"
    assert s2g["config"]["args"] == "--TRANSFORM gold.corebank_customer_card"
    g2p = edge(g, "xfm:pretrain.uc2_next_product", "tbl:track_a_pretrain.uc2_next_product")
    assert g2p["step"] == "g2p"
    bg = next(e for e in g["edges"] if e["to"] == "xfm:onto.build_graph")
    assert bg["step"] == "s2o" and bg["config"]["mapping"] == "transforms/onto/mappings.json"
    reco = edge(g, "xfm:recsys.weekly", "tbl:track_a_gold.reco_topk")
    assert reco["step"] == "reco" and reco["job"]["glue_job"] is None and reco["job"]["id"] is None


def test_moi_canh_co_buoc_va_link(g):
    for e in g["edges"]:
        assert e["step"] in LN.STEP_LABEL and e["step_label"] and e["links"], e


def test_file_code_transform_ton_tai():
    for name in LN.TRANSFORMS:
        assert (ROOT / LN.xfm_code(name)).exists(), name


def test_with_runs_gan_lan_chay(g):
    jobs = [{"id": "src.corebank_trans", "last": {"run_id": "r1", "status": "SUCCESS", "started_at": "2027-01-01T01:00:00Z",
                                                   "glue_job": "fingraph-dev-src-vpc", "glue_run_id": "jr_1"}},
            {"id": "xfm.gold.aml_detect", "last": None}]
    out = LN.with_runs(g, jobs)
    e = edge(out, "src:corebank_trans", "tbl:landing/corebank/trans")
    assert e["last_run"]["glue_run_id"] == "jr_1"
    assert "last_run" not in edge(out, "tbl:silver_aml.transfer", "xfm:gold.aml_detect")
    assert "last_run" not in edge(g, "src:corebank_trans", "tbl:landing/corebank/trans")   # không sửa đồ thị gốc (cache)


def test_around_giu_metadata(g):
    sub = LN.around(g, "tbl:silver_corebank.trans")
    assert sub["edges"] and all("step" in e for e in sub["edges"])
