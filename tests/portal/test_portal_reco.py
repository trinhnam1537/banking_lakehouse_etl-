"""Gợi ý trên màn hình nhân viên: ẩn holdout, hai nguồn dữ liệu cho cùng kết quả, phản hồi không mất và không đếm đôi."""

import datetime as dt

import pytest

pytest.importorskip("numpy")                # recsys.v2.online cần numpy (CI 3.9 không cài)

from apps.portal import data as D           # noqa: E402
from apps.portal import reco as RC          # noqa: E402
from recsys.v2.online import in_holdout     # noqa: E402

LABELS = {"loan": "Khoản vay", "card_gold": "Thẻ vàng"}
HOLD = next(str(i) for i in range(1, 500) if in_holdout(i))
FREE = next(str(i) for i in range(1, 500) if not in_holdout(i))
UID = "a" * 32


class FakeAPI:
    def __init__(self, doc, why=None, code=200):
        self.doc, self.why, self.code = doc, why or {}, code

    def recommendations(self, cid):
        return {"client_id": cid, "scored_month": "2023-10-01", "model_version": "v", "variant": "treatment", **self.doc}

    def call(self, method, path, body=None):
        return self.code, {"reasons": self.why.get(path.rsplit("/", 1)[1], [])}, 1.0


ITEM = {"rank": 1, "product": "loan", "label": "Khoản vay", "p": 0.1, "rec_uid": UID, "reasons": []}
ROW = {"rank": "1", "product": "loan", "product_label": "Khoản vay", "p_calibrated": "0.1", "headline_vi": "h", "pitch": "p",
       "rec_uid": UID, "variant": "treatment", "model_version": "v", "scored_month": "2023-10-01"}
WHY = [{"rec_uid": UID, "product": "loan", "status": "shown", "reason_type": "behaviour", "text_vi": "ly do"},
       {"rec_uid": None, "product": "card_gold", "status": "blocked", "reason_type": "rule_block", "text_vi": "chua du"}]


def test_khach_holdout_khong_co_loi_chao_o_ca_hai_nguon():
    v = RC.from_api(FakeAPI({"holdout": True, "items": []}, {"loan": [{"text": "x"}]}), HOLD, LABELS)
    assert v.holdout and v.items == [] and v.blocked == [] and v.fallback is None
    t = RC.from_tables([ROW], WHY, HOLD, LABELS)          # bảng gold VẪN có dòng của khách holdout
    assert t.holdout and t.items == [] and t.blocked == []


def test_hai_nguon_cho_cung_noi_dung():
    a = RC.from_api(FakeAPI({"items": [{**ITEM, "reasons": [{"type": "behaviour", "text": "ly do"}]}]},
                            {"card_gold": [{"text": "chua du"}]}), FREE, LABELS)
    b = RC.from_tables([ROW], WHY, FREE, LABELS)
    for v in (a, b):
        assert [(i["product"], i["rec_uid"], i["reasons"]) for i in v.items] == [
            ("loan", UID, [{"type": "behaviour", "text": "ly do"}])]
        assert v.blocked == [{"product": "card_gold", "label": "Thẻ vàng", "text": "chua du"}]


def test_khach_khong_co_ban_cham_va_api_loi():
    assert RC.from_api(FakeAPI({"items": []}, code=404), FREE, LABELS).known is False
    with pytest.raises(RuntimeError):
        RC.from_api(FakeAPI({"items": []}, code=500), FREE, LABELS)


class FakeLog:
    sql = "api"

    def __init__(self, fail=0):
        self.fail, self.sent = fail, []

    def write(self, ev, rec_uid=None):
        if self.fail:
            self.fail -= 1
            raise OSError("mat mang")
        self.sent.append((ev.event_id, ev.event_type, rec_uid))


def test_phan_hoi_loi_duoc_giu_va_gui_lai_cung_event_id():
    view = {"client_id": FREE, "variant": "treatment", "model_version": "v"}
    rec, log = RC.make_event(view, ITEM, "accept", "portal_rm", "analyst"), FakeLog(fail=1)
    left = RC.flush(log, [rec])
    assert len(left) == 1 and "mat mang" in left[0]["error"] and not log.sent
    assert RC.flush(log, left) == []
    assert log.sent == [(rec["event"].event_id, "accept", UID)]


def test_phan_hoi_goi_y_tham_khao_dung_fallback_uid():
    fb = {"product": "loan", "label": "Khoản vay", "source": "kg", "text": "", "fallback_uid": "b" * 32}
    r = RC.make_event({"client_id": FREE, "variant": None}, fb, "accept", "portal_rm", "analyst")
    assert r["uid"] == "b" * 32 and r["event"].p_shown is None


def test_chien_dich_bo_holdout_va_khach_vua_phan_hoi():
    rows = [{"client_id": str(i), "p_calibrated": "0.2", "expected_value": "10"} for i in range(1, 301)]
    out = RC.campaign_pool(rows, {(FREE, "loan"), (FREE, "card_gold")}, "loan")
    ids = {r["client_id"] for r in out["rows"]}
    assert FREE not in ids and HOLD not in ids and not any(in_holdout(i) for i in ids)
    assert out["cooldown"] == 1 and out["holdout"] == sum(in_holdout(i) for i in range(1, 301)) > 0
    assert len(ids) + out["cooldown"] + out["holdout"] == 300


def test_thoi_gian_cho_sau_phan_hoi():
    ev = [{"client_id": 1, "product": "loan", "event_type": "dismiss", "ts": "2026-12-01T08:00:00"},
          {"client_id": 1, "product": "loan", "event_type": "click", "ts": "2026-12-02T08:00:00"},
          {"client_id": 2, "product": "loan", "event_type": "dismiss", "ts": "2026-09-01T08:00:00"}]
    out = D.recent_feedback(ev, {"dismiss": 60, "accept": 180}, today=dt.date(2026, 12, 10))
    assert out == {("1", "loan"): {"event_type": "dismiss", "date": "2026-12-01"}}
