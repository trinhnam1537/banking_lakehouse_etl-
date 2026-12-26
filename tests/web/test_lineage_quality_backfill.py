"""Review 12-26 P1.4 (dòng dữ liệu), P1.7 (xu hướng chất lượng), P1.8 (backfill trên app)."""
import datetime as dt

import pytest

pytest.importorskip("fastapi")

from apps.web import backfill as BK  # noqa: E402
from apps.web import lineage as LN  # noqa: E402
from apps.web import workspace as WS  # noqa: E402

# Bảng có trong Glue lúc chụp 12-26 (aws glue get-tables). Thêm bảng mới vào lineage thì thêm vào đây.
GLUE = {
    "silver_cards": "card_authorization chargeback", "silver_aml": "account label laundering_attempt transfer",
    "silver_santander": "customer_month", "silver_corebank": "account card client disp district loan reco_event standing_order trans",
    "silver_berka": "account card client disp district loan standing_order trans", "silver_opensanctions": "entity entity_change target",
    "silver_bank_marketing": "contact_additional contact_full", "silver_mbd": "client_split target_month",
    "track_a_gold": "aml_alert aml_alert_txn aml_rule_eval_summary aml_rule_eval_typology berka_client_month berka_product_event "
                    "card_category_baseline card_rule_eval_daily card_rule_eval_summary card_rule_eval_txn card_spend_baseline "
                    "corebank_client_month corebank_customer_card corebank_product_event reco_fallback reco_reason reco_score "
                    "reco_score_berka reco_topk reco_topk_berka",
    "track_a_pretrain": "uc2_next_product uc2_next_product_corebank uc2_next_product_corebank_live uc2_next_product_corebank_live_stats "
                        "uc2_next_product_corebank_stats uc2_next_product_santander uc2_next_product_santander_quality "
                        "uc2_next_product_santander_stats uc2_next_product_stats",
    "track_a_onto": "class closure concept entity product_transition property same_as same_as_review subclass triple",
}
KNOWN = {f"{db}.{t}" for db, ts in GLUE.items() for t in ts.split()}


def test_declared_tables_exist():
    declared = {t for io in LN.transforms().values() for t in io["reads"] + io["writes"]}
    declared |= {t for p in LN.APP_PAGES.values() for t in p["reads"]}
    assert declared - KNOWN == set()


def test_build_graph_reads_come_from_mapping():
    reads = LN.transforms()["onto.build_graph"]["reads"]
    assert "silver_corebank.client" in reads and "silver_opensanctions.entity" in reads
    assert LN.transforms(extra_onto_reads=[])["onto.build_graph"]["reads"] == []


ENTRIES = [
    {"id": "src.cards_authorizations", "layer": "src", "name": "cards_authorizations", "dataset": "cards/authorizations", "target": "landing/cards/authorizations"},
    {"id": "slv.cards_authorization", "layer": "slv", "name": "cards_authorization", "dataset": "cards/authorizations",
     "target": "silver_cards.card_authorization"},
    {"id": "slv.cards_chargeback", "layer": "slv", "name": "cards_chargeback", "dataset": "cards/chargebacks", "target": "silver_cards.chargeback"},
]


def test_graph_end_to_end_path():
    g = LN.graph(ENTRIES, LN.transforms(extra_onto_reads=[]))
    e = {(x["from"], x["to"]) for x in g["edges"]}
    path = ["src:cards_authorizations", "tbl:landing/cards/authorizations", "slv:cards_authorization", "tbl:silver_cards.card_authorization",
            "xfm:gold.card_fraud_eval", "tbl:track_a_gold.card_rule_eval_daily", "app:gian-lan"]
    assert all((a, b) in e for a, b in zip(path, path[1:]))
    kinds = {n["id"]: n for n in g["nodes"]}
    assert kinds["tbl:silver_cards.card_authorization"]["layer"] == "silver" and kinds["app:gian-lan"]["path"] == "/gian-lan"


def test_around_levels_and_unknown():
    g = LN.graph(ENTRIES, LN.transforms(extra_onto_reads=[]))
    a = LN.around(g, "tbl:silver_cards.card_authorization")
    lv = {n["id"]: n["level"] for n in a["nodes"]}
    assert lv["tbl:silver_cards.card_authorization"] == 0 and lv["slv:cards_authorization"] == -1 and lv["src:cards_authorizations"] == -3
    assert lv["xfm:gold.card_baseline"] == 1 and lv["app:gian-lan"] == 3
    assert "slv:cards_chargeback" not in lv                       # nhánh anh em không thuộc dòng của bảng này
    assert all(lv[x["to"]] - lv[x["from"]] == 1 for x in a["edges"])
    assert LN.around(g, "tbl:khong.co")["nodes"] == []


# ------------------------------------------------------------------ xu hướng chất lượng

def _run(day, rows_in, rows_out, dup=0, nulls=0):
    return {"run_id": day, "started_at": f"2026-12-{day:02d}T00:00:00Z",
            "quality": WS.quality({"rows_in": rows_in, "rows_out": rows_out, "duplicate_keys": dup, "null_violations": {"a": nulls} if nulls else {}})}


def test_quality_trend_points_and_flags():
    runs = [_run(d, 1000, 1000) for d in range(1, 6)] + [_run(6, 1000, 300, dup=10, nulls=20)]
    t = WS.quality_trend(list(reversed(runs)))            # job_detail đưa mới trước: hàm tự sắp lại
    assert [p["run_id"] for p in t["points"]] == [1, 2, 3, 4, 5, 6]
    assert t["points"][-1]["dup_permille"] == pytest.approx(10) and t["points"][-1]["null_permille"] == pytest.approx(20)
    assert len(t["flags"]) == 2
    assert len(WS.quality_trend(runs, append=True)["flags"]) == 1     # append: số dòng tự dao động, chỉ còn cờ tỉ lệ


def test_quality_trend_quiet_and_short():
    assert WS.quality_trend([_run(d, 1000, 990) for d in range(1, 8)])["flags"] == []
    assert WS.quality_trend([_run(1, 10, 1)])["flags"] == []        # < 4 điểm: chưa đủ để so
    assert WS.quality_trend([{"run_id": "x", "quality": None}])["points"] == []


# ------------------------------------------------------------------ backfill

def test_check_range_and_entry():
    BK.check_range(dt.date(2026, 12, 1), dt.date(2026, 12, 31), today=dt.date(2026, 12, 26))
    for d0, d1 in ((dt.date(2026, 12, 5), dt.date(2026, 12, 1)), (dt.date(2026, 11, 1), dt.date(2026, 12, 15)),
                   (dt.date(2026, 12, 27), dt.date(2026, 12, 27))):
        with pytest.raises(WS.Refused):
            BK.check_range(d0, d1, today=dt.date(2026, 12, 26))
    assert BK.entry_name("slv.cards_authorization") == "cards_authorization"
    with pytest.raises(WS.Refused):
        BK.entry_name("src.cards_authorizations")


def test_policies_scoped():
    r, w = BK.read_policy(), BK.run_policy()
    acts = lambda p: {a for s in p["Statement"] for a in ([s["Action"]] if isinstance(s["Action"], str) else s["Action"])}  # noqa: E731
    assert "lambda:InvokeFunction" not in acts(r) and "s3:PutObject" not in acts(r)
    assert {"lambda:InvokeFunction", "s3:PutObject", "glue:GetTable"} <= acts(w)
    put = next(s for s in w["Statement"] if s["Action"] == "s3:PutObject")
    assert put["Resource"].endswith("/_ops/backfill/*")


def _plan(n=2, missing=()):
    todo = [{"key": f"landing/_manifests/cards/authorizations/ingest_date=2026-12-0{i}/m{i}.json", "created_at": f"2026-12-0{i}T00:00:00",
             "records": 10 * i, "silver": "FAILED" if i == 1 else ""} for i in range(1, n + 1)]
    return {"entry": "cards_authorization", "dataset": "cards/authorizations", "target": "silver_cards.card_authorization",
            "writer": "append/delta", "from": "2026-12-01", "to": "2026-12-02", "mode": "pending", "manifests_total": n + 3,
            "todo": todo, "units": [{"manifest": m} for m in todo], "missing": {k: ["x"] for k in missing}}


def test_plan_view():
    v = BK.plan_view(_plan())
    assert v["todo"] == 2 and v["runs"] == 2 and v["records"] == 30 and v["missing"] == 0 and not v["scd2"]
    assert v["items"][0]["manifest"] == "m1.json" and v["items"][0]["silver"] == "FAILED"


class FakeAws:
    calls = []

    def __init__(self, *a, **k):
        pass

    def table_mark(self, db, table):
        return {"database": db, "table": table, "current_snapshot_id": 1}

    def save(self, entry, doc):
        FakeAws.calls.append(("save", len(doc["results"])))
        return "s3://b/_ops/backfill/x.json"

    def invoke(self, payload):
        FakeAws.calls.append(("invoke", payload))
        if payload.get("action") == "status":
            return {"results": [{"run": {"status": "SUCCEEDED"}}]}
        if payload["manifest"].endswith("m2.json") and FakeAws.fail_second:
            return {"results": [{"ok": True, "run_id": "r2", "status": "FAILED"}]}
        return {"results": [{"ok": True, "run_id": "r1", "status": "RUNNING"}]}


@pytest.fixture
def fake(monkeypatch):
    FakeAws.calls, FakeAws.fail_second = [], False
    monkeypatch.setattr(BK.BF, "Aws", FakeAws)
    monkeypatch.setattr(BK.BF, "build_plan", lambda aws, entry, d0, d1, rebuild, by_day: _plan())
    return FakeAws


def test_runs_sequential_success(fake):
    runs = BK.Runs()
    r = runs.start("cards_authorization", dt.date(2026, 12, 1), dt.date(2026, 12, 2), "nam", lambda: None, 2,
                   sleep=lambda s: None, background=False)
    r = runs.get(r["id"])
    assert r["state"] == "done" and [s["status"] for s in r["steps"]] == ["SUCCEEDED", "SUCCEEDED"]
    first = next(c[1] for c in fake.calls if c[0] == "invoke")
    assert first["force"] is True                                  # manifest FAILED trước đó: chạy lại có force
    assert r["before"]["current_snapshot_id"] == 1 and r["log"].endswith(".json")


def test_runs_stop_on_failure_and_plan_changed(fake):
    fake.fail_second = True
    runs = BK.Runs()
    r = runs.get(runs.start("cards_authorization", dt.date(2026, 12, 1), dt.date(2026, 12, 2), "nam", lambda: None, 2,
                            sleep=lambda s: None, background=False)["id"])
    assert r["state"] == "failed" and r["steps"][-1]["status"] == "FAILED" and "bước 2" in r["error"]
    r = runs.get(runs.start("cards_authorization", dt.date(2026, 12, 1), dt.date(2026, 12, 2), "nam", lambda: None, 5,
                            sleep=lambda s: None, background=False)["id"])
    assert r["state"] == "failed" and "Kế hoạch đã đổi" in r["error"] and r["steps"] == []


def test_runs_one_per_entry(fake):
    runs = BK.Runs()
    runs.items["x"] = {"id": "x", "entry": "cards_authorization", "state": "running", "started_at": "z"}
    with pytest.raises(WS.Refused):
        runs.start("cards_authorization", dt.date(2026, 12, 1), dt.date(2026, 12, 2), "nam", lambda: None, 2, background=False)
    assert runs.cancel("x", "nam")["state"] == "cancelling"
