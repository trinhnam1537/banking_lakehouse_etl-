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
