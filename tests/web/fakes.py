"""Dữ liệu giả dùng chung cho test app web (không chạm AWS)."""

from recsys.v2.online import in_holdout

UID = "a" * 32


class Log:
    sql = "api"

    def __init__(self):
        self.sent, self.down = [], False

    def read(self):
        return []

    def write(self, ev, rec_uid=None):
        if self.down:
            raise OSError("mat mang")
        self.sent.append((ev.client_id, ev.event_type, ev.event_id, rec_uid))


class API:
    down = False

    def _check(self):
        if self.down:
            raise OSError("mat mang")

    def health(self):
        self._check()
        return {"scored_month": "2023-10-01", "model_version": "v", "clients": 10, "recommendations": 7, "published_at": "2026-12-06"}

    def recommendations(self, cid):
        self._check()
        if in_holdout(cid):
            return {"holdout": True, "items": []}
        return {"holdout": False, "scored_month": "2023-10-01", "model_version": "v", "variant": "treatment", "items": [
            {"rank": 1, "product": "card_gold", "label": "Thẻ vàng", "p": 0.04, "rec_uid": UID, "pitch": "x",
             "reasons": [{"type": "behaviour", "text": "Số dư cao"}]}]}

    def call(self, method, path, body=None):
        return 200, {"reasons": [{"type": "already_held", "text": "Khách đã có"}]}, 1.0


def fake_sql(session, workgroup, sql, timeout_s=90, max_rows=1000):
    if "corebank_client_month" in sql:
        return [{"month": f"2023-0{m}-01", "gender": "M", "age": "54", "region": "Prague", "tenure_months": "9",
                 "end_balance": "100", "inflow": "5", "outflow": "4", "has_loan": "true"} for m in (1, 2)]
    if "reco_score" in sql:
        return [{"client_id": str(i), "p_calibrated": "0.1", "expected_value": "5", "scored_month": "2023-10-01",
                 "model_version": "v"} for i in range(1, 1501)][:max_rows]
    return []
