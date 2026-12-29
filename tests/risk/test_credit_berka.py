"""Rủi ro tín dụng Berka: cắt thời gian và liên đới của đặc trưng đồ thị (dữ liệu giả, không chạm AWS)."""

import pytest

pytest.importorskip("sklearn")  # job Python 3.9 (Glue) không có numpy / sklearn
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402
from risk import credit_berka as C  # noqa: E402
from risk.stats import corrected_ttest  # noqa: E402

T = pd.Timestamp


def _loans():
    return pd.DataFrame({"loan_id": [1, 2], "account_id": [10, 20], "client_id": [100, 200],
                         "granted_date": [T("1996-06-01"), T("1997-06-01")]})


CLOSURE = [{"class_iri": "fin:ClassicCard", "ancestor_iri": a} for a in ("fin:ClassicCard", "fin:CreditCard")] + [
    {"class_iri": "fin:Loan", "ancestor_iri": a} for a in ("fin:Loan", "fin:CreditProduct")] + [
    {"class_iri": "fin:RecurringPayment", "ancestor_iri": a} for a in ("fin:RecurringPayment", "fin:PaymentService")]


def test_g1_chi_tinh_san_pham_giu_truoc_giai_ngan_va_bo_chinh_khoan_vay():
    hold = pd.DataFrame({"client_id": [100, 100, 100, 200],
                         "iri": ["fin:ClassicCard", "fin:Loan", "fin:RecurringPayment", "fin:ClassicCard"],
                         "acquired": ["1996-01-01", "1996-05-01", "1996-07-01", "1998-01-01"],
                         "loan_id": [None, "1", None, None]})
    out = C.g1_holdings(_loans(), hold, CLOSURE).set_index("loan_id")
    assert out.loc[1, "g1_has_creditcard"] == 1 and out.loc[1, "g1_has_classiccard"] == 1   # gộp lên lớp cha
    assert out.loc[1, "g1_has_creditproduct"] == 0          # chính khoản vay 1 không tính là "đã giữ"
    assert out.loc[1, "g1_has_paymentservice"] == 0         # SIPO bắt đầu SAU giải ngân
    assert out.loc[2, "g1_has_creditcard"] == 0             # thẻ của khách 200 cấp sau mốc
    assert out.loc[1, "g1_days_since_first_card"] == (T("1996-06-01") - T("1996-01-01")).days


def test_g2_dong_so_huu_theo_moc():
    access = pd.DataFrame({"client_id": [100, 101, 200, 201], "account_id": [10, 10, 20, 20],
                           "role": ["fin:holdsAccount", "fin:isAuthorizedOn", "fin:holdsAccount", "fin:isAuthorizedOn"],
                           "since": ["1995-01-01", "1995-01-01", "1996-01-01", "1998-01-01"]})
    out = C.g2_coownership(_loans(), access).set_index("loan_id")
    assert out.loc[1, "g2_has_disponent"] == 1 and out.loc[1, "g2_n_clients_on_account"] == 2
    assert out.loc[2, "g2_has_disponent"] == 0              # người được ủy quyền thêm sau mốc


def test_g3_lien_doi_chi_dung_khoan_da_dao_han_truoc_moc():
    partner = pd.DataFrame({"account_id": [10, 30, 40, 20, 30],
                            "partner": ["p1", "p1", "p1", "p2", "p2"],
                            "month": ["1996-01-01", "1995-03-01", "1995-04-01", "1997-01-01", "1996-12-01"]})
    pbank = pd.DataFrame({"partner": ["p1", "p2"], "bank": ["b1", "b2"]})
    outcome = pd.DataFrame({"loan_id": [3, 4], "account_id": [30, 40], "status": ["FINISHED_UNPAID", "FINISHED_UNPAID"],
                            "granted": ["1994-01-01", "1995-01-01"], "maturity": ["1996-01-01", "1997-01-01"]})
    out = C.g3_partners(_loans(), partner, pbank, outcome).set_index("loan_id")
    assert out.loc[1, "g3_n_partners"] == 1 and out.loc[1, "g3_n_neighbor_accounts"] == 2
    assert out.loc[1, "g3_known_bad_neighbors"] == 1        # tài khoản 40 đáo hạn 1997, SAU mốc 1996-06: chưa biết
    assert out.loc[2, "g3_known_bad_neighbors"] == 1        # khoản 2 (1997-06): hàng xóm 30 qua p2 đã đáo hạn
    assert out.loc[2, "g3_n_partner_banks"] == 1


def test_g4_ti_le_no_xau_da_biet_lam_tron():
    loc = pd.DataFrame({"account_id": [10, 20, 30, 40], "district": ["D1", "D1", "D1", "D2"], "region": ["R"] * 4})
    outcome = pd.DataFrame({"loan_id": [3, 4], "account_id": [30, 40], "status": ["FINISHED_UNPAID", "FINISHED_PAID"],
                            "granted": ["1990-01-01"] * 2, "maturity": ["1996-01-01", "1996-02-01"]})
    out = C.g4_location(_loans(), loc, outcome, prior_weight=2.0).set_index("loan_id")
    # chung đã biết = 1/2; quận D1 có 1 khoản xấu -> (1 + 2 * 0,5) / (1 + 2)
    assert out.loc[1, "g4_district_bad_rate"] == pytest.approx(2 / 3)
    assert out.loc[1, "g4_district_known"] == 1


def test_dac_trung_khong_chua_nhan_va_bo_cot_hang():
    feats = [c for k in C.GROUPS for c in C.GROUPS[k]]
    assert C.LABEL not in feats and "status_code" not in feats and "is_problem_loan" not in feats
    d = pd.DataFrame({"a": [1, 2, 3], "b": [1, 1, 1], "c": [np.nan] * 3})
    assert C.usable(d, ["a", "b", "c"]) == ["a"]


def test_corrected_ttest_rong_hon_ttest_thuong():
    from scipy import stats

    d = np.array([0.02, 0.03, 0.01, 0.04, 0.02, 0.03, 0.01, 0.02, 0.03, 0.02])
    p_naive = stats.ttest_1samp(d, 0).pvalue
    assert corrected_ttest(d, n_train=400, n_test=100)["p"] > p_naive
