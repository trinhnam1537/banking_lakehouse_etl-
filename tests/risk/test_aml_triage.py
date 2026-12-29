"""Lọc cảnh báo AML: đặc trưng luật, đặc trưng đồ thị, chỉ số xếp hạng, luật cùng chủ (dữ liệu giả, không chạm AWS)."""

import pytest

pytest.importorskip("sklearn")  # job Python 3.9 (Glue) không có numpy / sklearn
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402
from risk import aml_triage as A  # noqa: E402


def _alerts():
    return pd.DataFrame({
        "alert_id": ["a1", "a2", "a3", "a4"], "rule": ["FAN_OUT", "FAN_IN", "CYCLE", "FAN_OUT"],
        "severity": ["high", "medium", "high", "medium"],
        "alert_from": ["2023-01-01", "2023-01-02", "2023-01-05", "2023-01-05"],
        "alert_date": ["2023-01-03", "2023-01-02", "2023-01-05", "2023-01-06"],
        "bank": ["1", "1", "1", "2"], "account": ["X", "X", "X", "Y"],
        "score": [10, 5, 3, 8], "n_txn": [10, 6, 2, 9], "n_edges": [6, 6, 2, 8], "y": [0, 1, 0, 1]})


def test_r0_so_luat_chong_thoi_gian_va_canh_bao_truoc_do():
    d = A.rule_features(_alerts()).set_index("alert_id")
    assert d.loc["a1", "n_rules_account"] == 2          # a1 (01-01..01-03) chồng a2 (01-02) cùng tài khoản X
    assert d.loc["a3", "n_rules_account"] == 1
    assert d.loc["a3", "n_prior_alerts"] == 2           # a1, a2 kết thúc trước khi a3 bắt đầu
    assert d.loc["a1", "n_prior_alerts"] == 0
    assert d.loc["a1", "dur_days"] == 2 and d.loc["a1", "rule_fan_out"] == 1 and d.loc["a1", "sev_high"] == 1


def test_dac_trung_do_thi_theo_ti_le_doi_tac():
    feat = pd.DataFrame({"alert_id": ["a1", "a2"], "n_cp": [4, 2], "n_same_owner": [1, 2], "n_known_rel": [2, 0],
                         "n_cp_known_case": [0, 1], "cp_party_n_acc_mean": [3.0, 1.0], "party_n_acc": [5, 1],
                         "etype": ["Corporation", "Individual"], "bank_n": [100, 10], "acct_known_case": [0, 1],
                         "owner_known_case": [1, 1], "on_graph": [1, 1]})
    f = A.onto_features(feat).set_index("alert_id")
    assert f.loc["a1", "o1_same_owner_share"] == 0.25 and f.loc["a1", "o1_all_same_owner"] == 0
    assert f.loc["a2", "o1_all_same_owner"] == 1
    assert f.loc["a1", "o3_known_rel_share"] == 0.5 and f.loc["a2", "o4_cp_known_case_share"] == 0.5
    assert f.loc["a1", "o2_etype_corporation"] == 1 and f.loc["a2", "o2_etype_individual"] == 1


def test_khong_dung_nhan_lam_dac_trung():
    feats = {c for cs in A.GROUPS.values() for c in cs}
    assert not feats & {"y", "n_laundering", "typologies"}
    assert "weight" not in A.SQL_FEATURES                # transfersTo.weight là tổng cả kỳ: rò rỉ tương lai
    assert "ws" in A.SQL_FEATURES and "< aa.ws" in A.SQL_FEATURES


def test_chi_so_xep_hang_va_so_canh_bao_de_giu_90pct_vu():
    y = np.array([1, 0, 1, 0])
    ids = np.array(["a", "b", "c", "d"])
    att = {"a": {"v1"}, "c": {"v2"}}
    m = A.ranking_metrics(y, np.array([0.9, 0.8, 0.1, 0.2]), att, ids)
    assert m["p@1000"] == 0.5 and m["n_attempts"] == 2
    assert m["alerts_for_90pct_attempts"] == 4            # v2 nằm ở cảnh báo xếp cuối
    best = A.ranking_metrics(y, np.array([0.9, 0.1, 0.8, 0.2]), att, ids)
    assert best["alerts_for_90pct_attempts"] == 2 and best["pr_auc"] == 1.0


def test_luat_cung_chu_dem_vu_bi_mat():
    te = pd.DataFrame({"alert_id": ["a", "b", "c"], "o1_all_same_owner": [1, 0, 1], "y": [1, 1, 0]})
    r = A.same_owner_rule(te, {"a": {"v1"}, "b": {"v1", "v2"}, "c": set()})
    assert r["removed"] == 2 and r["removed_pos"] == 1
    assert r["attempts_lost"] == 0                        # v1 vẫn còn trong cảnh báo b
