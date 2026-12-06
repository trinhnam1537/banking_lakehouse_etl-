"""Vòng phản hồi (recsys/v2/online_loop.py, serve.offers_doc): holdout không được chào, phép đo gia tăng khôi phục được
hệ số thật khi biết trước, A/B tính theo khách."""

from __future__ import annotations

import pytest

pytest.importorskip("numpy")
pd = pytest.importorskip("pandas")
np = pytest.importorskip("numpy")


def _topk(n=6000):
    rows = []
    for c in range(1, n + 1):
        for r, p in ((1, "card_classic"), (2, "loan")):
            rows.append({"domain": "corebank", "client_id": str(c), "rank": r, "product": p,
                         "variant": "treatment" if c % 2 else "control", "scored_month": "2023-01-01",
                         "model_version": "v-test"})
    return pd.DataFrame(rows)


def test_offers_doc_bo_nhom_holdout_on_dinh():
    from recsys.v2 import serve as SV

    t = _topk()
    doc = SV.offers_doc(t)
    off = {o["client_id"] for o in doc["offers"]}
    hold = {o["client_id"] for o in doc["holdout"]}
    assert not off & hold and len(off | hold) == t.client_id.nunique()
    assert 0.07 < len(hold) / t.client_id.nunique() < 0.13              # ~10%
    assert {o["client_id"] for o in SV.offers_doc(t)["holdout"]} == hold    # băm ổn định giữa các lần chấm


def test_gia_tang_khoi_phuc_he_so_that():
    from recsys.v2 import online_loop as OL
    from recsys.v2 import serve as SV

    rng = np.random.default_rng(0)
    doc = SV.offers_doc(_topk(20000))
    base = {1: 0.06, 2: 0.03}
    truth = {1: 2.5, 2: 1.9}                     # 1 + 1,5 × vị trí (1,0 / 0,6)
    buys = []
    for o in doc["offers"]:
        if rng.random() < base[o["rank"]] * truth[o["rank"]]:
            buys.append((o["client_id"], o["product"], "2023-01-01"))
    for o in doc["holdout"]:
        if rng.random() < base[o["rank"]]:
            buys.append((o["client_id"], o["product"], "2023-01-01"))
    res = OL.evaluate(doc, pd.DataFrame(buys, columns=["client_id", "product", "acquired_month"]), n_boot=200)
    inc = {x["rank"]: x for x in res["incremental"]}
    for r, t in truth.items():
        assert inc[r]["lift_ci"][0] < t < inc[r]["lift_ci"][1], (r, inc[r])
    assert res["ab"]["treatment"]["clients"] + res["ab"]["control"]["clients"] == len({o["client_id"] for o in doc["offers"]})
    assert OL.to_md(res, 1.5).count("|") > 20


def test_tai_lieu_phuc_vu_gom_theo_khach_va_vi_sao_khong():
    import json

    from recsys.v2 import serve as SV

    t = _topk(40)
    t["product_label"], t["p_calibrated"], t["expected_value"] = "X", 0.1, 5.0
    t["headline_vi"], t["pitch"], t["rec_uid"] = "h", "p", "a" * 32
    r = pd.DataFrame([{"client_id": "1", "product": "card_classic", "ordinal": 1, "status": "shown",
                       "reason_type": "behaviour", "text_vi": "so du cao", "feature": "avg_balance_3m", "value": 1.0,
                       "evidence_uid": float("nan"), "evidence_kind": None},
                      {"client_id": "999", "product": "card_gold", "ordinal": 1, "status": "blocked",
                       "reason_type": "rule_block", "text_vi": "chua du", "feature": "avg_balance_3m", "value": -5.0,
                       "evidence_uid": "fin:rule", "evidence_kind": "rule"}])
    d = SV.serving_docs(t, r, [{"code": "loan"}])
    assert d["1"]["items"][0]["product"] == "card_classic" and d["1"]["items"][0]["reasons"][0]["evidence_uid"] is None
    assert d["999"]["items"] == [] and d["999"]["why_not"]["card_gold"][0]["type"] == "rule_block"
    assert d["__meta__"]["recommendations"] == len(t) and d["__catalog__"]["offers"][0]["code"] == "loan"
    json.dumps(d, allow_nan=False)                       # JSON hợp lệ (không NaN)


def test_nhat_ky_su_kien_qua_api_gui_dung_hop_dong(monkeypatch):
    from recsys.v2 import online as ON

    sent = []

    class FakeAPI:
        def __init__(self, url=None, profile=None):
            self.profile = profile

        def events(self, evs):
            sent.extend(evs)

    import recsys.v2.api_client as AC
    monkeypatch.setattr(AC, "RecoAPI", FakeAPI)
    log = ON.ApiEventLog("fg-analyst-mcp", "wg")
    log.write(ON.RecoEvent(client_id="874", product="card_classic", event_type="accept", variant="treatment",
                           model_version="v", surface="portal_rm"), rec_uid="a" * 32)
    assert sent == [{"client_id": "874", "event": "accept", "product": "card_classic", "rec_uid": "a" * 32,
                     "ts": sent[0]["ts"], "idempotency_key": sent[0]["idempotency_key"], "channel": "rm_portal"}]
    assert "silver_corebank.reco_event" in log.sql() and "AS event_type" in log.sql() and "GROUP BY event_id" in log.sql()


def test_gop_nhieu_lan_chao_tinh_dung_cua_so():
    from recsys.v2 import online_loop as OL

    d1 = {"scored_month": "2023-02-01", "model_version": "v", "offers": [{"client_id": "1", "product": "loan", "rank": 1,
                                                                        "variant": "treatment"}], "holdout": []}
    d2 = {"scored_month": "2023-04-01", "model_version": "v", "offers": [{"client_id": "1", "product": "loan", "rank": 1,
                                                                        "variant": "treatment"}],
          "holdout": [{"client_id": "2", "product": "loan", "rank": 1}]}
    buys = pd.DataFrame({"client_id": ["1", "1", "2"], "product": ["loan"] * 3,
                         "acquired_month": ["2023-03-01", "2023-05-01", "2023-04-01"]})
    doc, b = OL.pooled([d1, d2], buys)
    assert sorted(b.client_id) == ["1@2023-02", "1@2023-04", "2@2023-04"]
    assert len(doc["offers"]) == 2 and doc["holdout"][0]["client_id"] == "2@2023-04"


def test_du_phong_chi_cho_khach_khong_co_loi_chao_va_dung_luat():
    import pytest as _pt

    lgb = _pt.importorskip("lightgbm")  # noqa: F841
    from recsys.v2 import serve as SV
    from recsys.v2.config import COREBANK
    from recsys.v2.data import Dataset

    rows = []
    for c in ("1", "5", "9", "11"):
        r = {"client_id": c, "month": "2023-09-01", "avg_balance_3m": 0.0, "overdraft_3m": 0.0, "age": 40.0}
        r.update({f"elig_{p}": True for p in COREBANK.codes})
        rows.append(r)
    d = pd.DataFrame(rows)
    ds = Dataset(COREBANK, d, [], {})
    topk = pd.DataFrame({"client_id": ["1"]})
    pop = np.array([0.01, 0.02, 0.003, 0.003])
    kg = np.full((4, 4), np.nan)
    kg[2] = [0.0, -5.0, -5.0, -1.0]                    # khách 9 có trên KG, gần thẻ vàng nhất nhưng thẻ vàng bị luật chặn
    fb = SV.fallback(ds, d, topk, pop, kg, "v")
    got = dict(zip(fb.client_id, zip(fb["product"], fb.source)))
    assert "1" not in got                              # đã có lời chào
    assert all(p != "card_gold" for p, _ in got.values())   # luật số dư bình quân 3 tháng chặn thẻ vàng
    holdout = {c for c in ("5", "9", "11") if SV.in_holdout(c)}
    assert not holdout & set(got)                      # holdout không nhận gì
    if "9" in got:
        assert got["9"] == ("loan", "kg")              # KG xếp loan trước, loan qua luật thấu chi = 0
    for c in {"5", "11"} - holdout:
        assert got[c] == ("card_classic", "popularity")
