"""Simulator mua sản phẩm (vòng phản hồi, simulators/corebank/purchase.py): được chào thì mua nhiều hơn đúng hệ số,
không mua sản phẩm đang giữ, lời chào chỉ hiệu lực trong cửa sổ. Cursor giả: không cần Postgres."""

from __future__ import annotations

import datetime as dt
import json
import random
import sys
import types

import pytest

from simulators.corebank import purchase as PU

D0 = dt.date(2023, 2, 1)


class FakeCursor:
    def __init__(self, n=4000):
        self.n, self.sql = n, []
        self._rows, self._one = [], None

    def execute(self, sql, params=None):
        self.sql.append((sql, params))
        if "disp_type = 'OWNER'" in sql:
            self._rows = [(i, 10_000 + i, 20_000 + i, dt.date(1980, 1, 1)) for i in range(1, self.n + 1)]
        elif "FROM core.card k" in sql:
            self._rows = [(1, "gold")]                       # khách 1 đã có thẻ vàng
        elif "FROM core.loan WHERE status" in sql:
            self._rows = [(20_002,)]                          # khách 2 đang có khoản vay
        elif "max(loan_id)" in sql:
            self._one = (1,)

    def fetchall(self):
        return self._rows

    def fetchone(self):
        return self._one


class FakeBank:
    def __init__(self, n=4000, seed=0):
        self.cur, self.rng = FakeCursor(n), random.Random(seed)
        self.acc = {20_000 + i: {"bal": 30_000.0 + (i % 7) * 5_000, "district": 1, "card": False} for i in range(1, n + 1)}
        self.salary = {1: 12_000, 2: 9_000}
        self.next_card = 1


@pytest.fixture(autouse=True)
def fake_psycopg2(monkeypatch):
    """execute_values ghi vào cursor giả (psycopg2 có thể không có trên máy test)."""
    extras = types.ModuleType("psycopg2.extras")
    extras.execute_values = lambda cur, sql, rows, **kw: cur.sql.append((sql, rows))
    pkg = types.ModuleType("psycopg2")
    pkg.extras = extras
    monkeypatch.setitem(sys.modules, "psycopg2", pkg)
    monkeypatch.setitem(sys.modules, "psycopg2.extras", extras)
    seed = types.ModuleType("simulators.corebank.seed")
    seed.luhn_card = lambda k: f"4{k:015d}"
    monkeypatch.setitem(sys.modules, "simulators.corebank.seed", seed)


def test_he_so_chao_va_xac_suat_ngay():
    assert PU.offer_multiplier(None) == 1.0
    assert PU.offer_multiplier(("treatment", 1)) == pytest.approx(1 + PU.UPLIFT)
    assert PU.offer_multiplier(("control", 2)) == pytest.approx(1 + PU.UPLIFT * 0.6)
    # 30 ngày với xác suất ngày -> đúng xác suất tháng
    assert 1 - (1 - PU.daily_hazard(0.03)) ** 30 == pytest.approx(0.03)


def test_duoc_chao_mua_nhieu_hon_va_khong_mua_san_pham_dang_giu():
    bank = FakeBank()
    offers = {"start": D0, "end": D0 + dt.timedelta(days=60),
              "offers": {(str(i), "card_classic"): ("treatment", 1) for i in range(1, 2001)}}   # nửa đầu được chào
    pu = PU.Purchases(bank, offers=offers)
    bought = []
    for k in range(60):
        pu.day(D0 + dt.timedelta(days=k))
    for sql, rows in bank.cur.sql:
        if "INSERT INTO core.sim_purchase" in sql:
            bought += rows
    classic = [r for r in bought if r[2] == "card_classic"]
    offered = sum(1 for r in classic if r[3])
    organic = sum(1 for r in classic if not r[3])
    # được chào (nửa đầu) mua nhiều hơn rõ rệt: kỳ vọng ×(1 + UPLIFT) = ×2,5
    assert offered > 1.8 * organic, (offered, organic)
    assert all(r[4] == "treatment" and r[5] == 1 for r in classic if r[3])
    # khách 1 đã có thẻ vàng, khách 2 đang có khoản vay: không bao giờ mua lại
    assert not [r for r in bought if r[1] == 1 and r[2] == "card_gold"]
    assert not [r for r in bought if r[1] == 2 and r[2] == "loan"]
    # mỗi (khách, sản phẩm) mua tối đa một lần
    assert len({(r[1], r[2]) for r in bought}) == len(bought)


def test_loi_chao_chi_hieu_luc_trong_cua_so(tmp_path):
    doc = {"scored_month": "2023-01-01", "model_version": "v-test",
           "offers": [{"client_id": "7", "product": "loan", "rank": 1, "variant": "control"}]}
    f = tmp_path / "latest.json"
    f.write_text(json.dumps(doc), encoding="utf-8")
    o = PU.load_offers(path=str(f))
    assert o["offers"][("7", "loan")] == ("control", 1)
    assert o["start"] == dt.date(2023, 1, 1) and o["end"] == dt.date(2023, 3, 2)
    assert PU.load_offers(path=str(tmp_path / "khong_co.json")) == {}


def test_bucket_doc_tu_file_env_khi_bien_chua_export(tmp_path, monkeypatch):
    from simulators.corebank import purchase as P

    monkeypatch.delenv("S3_BUCKET", raising=False)
    f = tmp_path / ".env"
    f.write_text("AWS_REGION=ap-southeast-1\nS3_BUCKET=my-bucket\n", encoding="utf-8")
    assert P._bucket_from_env(str(f)) == "my-bucket"
    monkeypatch.setenv("S3_BUCKET", "env-bucket")
    assert P._bucket_from_env(str(f)) == "env-bucket"
