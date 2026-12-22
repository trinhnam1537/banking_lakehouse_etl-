"""Phát hiện rửa tiền theo kiểu hình (transforms/gold/aml_detect.py) trên Spark thật, bảng giả trong bộ nhớ."""

from __future__ import annotations

import datetime as dt

import pytest

from tests.silver.conftest import requires_spark
from tests.transforms.test_card_fraud_eval import Lake

pytestmark = requires_spark

P = {"WINDOW_DAYS": "3", "FAN_MIN": "4", "SG_MIN": "3", "HUB_MAX": "4"}


def _seed(spark, lake):
    rows, laund, att = [], set(), []
    n = [0]

    def tx(day, src, dst, bad=None):
        n[0] += 1
        tid = f"t{n[0]:03d}"
        ts = dt.datetime(2026, 1, day, 10, n[0] % 60, tzinfo=dt.timezone.utc)
        fb, fa = src.split(":")
        tb, ta = dst.split(":")
        rows.append((tid, ts, ts.date(), fb, fa, tb, ta, 100.0, "US Dollar", "Wire", src == dst))
        if bad:
            laund.add(tid)
            att.append((bad[0], bad[1], tid))
        return tid

    # FAN_OUT: F gửi cho 5 người ngày 5-7. Ngày 6 đủ 4 người nhận, ngày 7 đủ 5 -> hai ngày cảnh báo liên tiếp gộp làm một;
    # giao dịch ngày 5 vẫn thuộc cảnh báo (nằm trong cửa sổ)
    for i, d in enumerate((5, 5, 6, 6, 7)):
        tx(d, "1:F", f"2:r{i}", ("A-FO", "FAN-OUT"))
    # Âm: N gửi cho 4 người nhưng trải 8 ngày -> không cửa sổ 3 ngày nào đủ 4
    for i, d in enumerate((2, 4, 7, 9)):
        tx(d, "1:N", f"2:n{i}")
    # FAN_IN: 4 người dồn về Z ngày 8
    for i in range(4):
        tx(8, f"3:z{i}", "1:Z", ("A-FI", "FAN-IN"))
    # CYCLE 3 bước: X -> Y (ngày 10) -> W (11) -> X (12)
    tx(10, "4:X", "4:Y", ("A-CY", "CYCLE"))
    tx(11, "4:Y", "4:W", ("A-CY", "CYCLE"))
    tx(12, "4:W", "4:X", ("A-CY", "CYCLE"))
    # Âm: vòng khép quá trễ (ngày 14 -> 20, ngoài cửa sổ 3 ngày)
    tx(14, "5:P", "5:Q")
    tx(20, "5:Q", "5:P")
    # SCATTER_GATHER: S -> m0..m2 (ngày 15) -> T (ngày 16)
    for i in range(3):
        tx(15, "6:S", f"6:m{i}", ("A-SG", "SCATTER-GATHER"))
        tx(16, f"6:m{i}", "6:T", ("A-SG", "SCATTER-GATHER"))
    # Tự chuyển cho mình: bị loại
    tx(15, "7:A", "7:A")
    # Hub H: 5 đối tác khác nhau ngày 18 (> HUB_MAX = 4), mỗi chiều 3 (< FAN_MIN) -> không fan, không tham gia vòng:
    # H <-> V cùng ngày và V -> H hôm sau không báo CYCLE
    for a in ("8:h0", "8:h1", "8:V"):
        tx(18, a, "8:H")
    for b in ("8:k0", "8:k1", "8:V"):
        tx(18, "8:H", b)
    tx(19, "8:V", "8:H")

    lake.t["silver_aml.transfer"] = spark.createDataFrame(
        rows, "txn_id string, event_ts timestamp, event_date date, from_bank string, from_account string, to_bank string, "
              "to_account string, amount_paid double, payment_currency string, payment_format string, is_self_transfer boolean")
    lake.t["silver_aml.label"] = spark.createDataFrame([(r[0], r[0] in laund) for r in rows], "txn_id string, is_laundering boolean")
    lake.t["silver_aml.laundering_attempt"] = spark.createDataFrame(att, "attempt_id string, typology string, txn_id string")
    return rows, laund


@pytest.fixture(scope="module")
def result(spark):
    import transforms.gold.aml_detect as E

    lake = Lake(spark)
    mp = pytest.MonkeyPatch()
    mp.setattr(E, "table", lake.table)
    mp.setattr(E, "write_table", lake.write_table)
    rows, laund = _seed(spark, lake)
    out = E.run(spark, {**P, "EVAL_FROM": "2026-01-01", "EVAL_TO": "2026-01-31"})
    mp.undo()
    return lake, out, rows, laund


def test_ghi_du_bon_bang(result):
    _, out, _, _ = result
    assert set(out) == {"aml_alert", "aml_alert_txn", "aml_rule_eval_summary", "aml_rule_eval_typology"}
    assert out["aml_alert"] > 0


def test_moi_kieu_hinh_mot_canh_bao_dung_cho(result):
    lake, _, _, _ = result
    a = {(r["rule"], r["bank"], r["account"]): r.asDict() for r in lake.t["track_a_gold.aml_alert"].collect()}
    by_rule = {}
    for (rule, b, acc), r in a.items():
        by_rule.setdefault(rule, []).append(f"{b}:{acc}")
    assert by_rule["FAN_OUT"] == ["1:F"]                       # N trải 8 ngày: không báo
    assert by_rule["FAN_IN"] == ["1:Z"]
    assert by_rule["CYCLE"] == ["4:W"]                         # cạnh đóng vòng W -> X; P/Q quá trễ, H là hub
    assert by_rule["SCATTER_GATHER"] == ["6:S"]
    fo = a[("FAN_OUT", "1", "F")]
    assert (str(fo["alert_from"]), str(fo["alert_date"])) == ("2026-01-06", "2026-01-07")   # hai ngày liên tiếp gộp làm một
    assert fo["score"] == 5 and fo["n_txn"] == 5 and fo["n_laundering"] == 5 and fo["typologies"] == "FAN-OUT"
    cy = a[("CYCLE", "4", "W")]
    assert cy["score"] == 3 and (cy["cp_bank"], cy["cp_account"]) == ("4", "X") and cy["n_txn"] == 3
    sg = a[("SCATTER_GATHER", "6", "S")]
    assert (sg["cp_bank"], sg["cp_account"]) == ("6", "T") and sg["n_txn"] == 6 and sg["score"] == 3


def test_chi_so_danh_gia(result):
    lake, _, rows, laund = result
    s = {(r["rule"], r["severity"]): r.asDict() for r in lake.t["track_a_gold.aml_rule_eval_summary"].collect()}
    n_eval = sum(1 for r in rows if not r[-1])                 # bỏ giao dịch tự chuyển
    anyr = s[("ANY_RULE", "any")]
    assert anyr["n"] == n_eval and anyr["n_laundering"] == len(laund)
    assert anyr["tp"] == len(laund) and anyr["fp"] == 0 and anyr["recall"] == 1.0 and anyr["precision"] == 1.0
    assert s[("FAN_OUT", "any")]["tp"] == 5 and s[("FAN_OUT", "any")]["n_alerts"] == 1
    assert s[("CYCLE", "any")]["tp"] == 3
    assert s[("FAN_OUT", "high")]["tp"] == 0                   # 5 đối tác < 2 x FAN_MIN


def test_ty_le_phat_hien_theo_kieu_hinh(result):
    lake, _, _, _ = result
    t = {(r["rule"], r["typology"]): r.asDict() for r in lake.t["track_a_gold.aml_rule_eval_typology"].collect()}
    for typ in ("FAN-OUT", "FAN-IN", "CYCLE", "SCATTER-GATHER"):
        assert t[("ANY_RULE", typ)]["recall"] == 1.0
    assert t[("FAN_OUT", "FAN-OUT")]["detected"] == 1 and t[("FAN_OUT", "CYCLE")]["detected"] == 0


def test_giao_dich_cua_canh_bao_co_nhan_doi_chieu(result):
    lake, _, _, laund = result
    d = lake.t["track_a_gold.aml_alert_txn"].collect()
    assert {r["txn_id"] for r in d} == laund
    assert all(r["is_laundering"] for r in d)


def test_tham_so_sai_bi_tu_choi():
    import transforms.gold.aml_detect as E

    with pytest.raises(ValueError):
        E.params({"WINDOW_DAYS": "0"})
