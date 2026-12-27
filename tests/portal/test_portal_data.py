"""FinGraph Portal: SQL dựng an toàn và logic gợi ý baseline (không cần AWS, không cần streamlit)."""

import pytest

from apps.portal import data as D


def test_sql_builders_reject_injection():
    for bad in ["2 OR 1=1", "2; DROP TABLE x", "abc", "", "-1"]:
        with pytest.raises(ValueError):
            D.sql_client_history(bad)
        with pytest.raises(ValueError):
            D.sql_customer_uid(bad)


def test_sql_builders_use_int_and_expected_tables():
    s = D.sql_client_history(" 42 ")
    # trang 360 dùng cùng miền với bộ gợi ý (corebank, tháng live): hồ sơ và gợi ý không lệch thời điểm
    assert "client_id = 42" in s and "track_a_gold.corebank_client_month" in s
    assert "natural_key = 'client_id=42'" in D.sql_customer_uid(42) and "'corebank'" in D.sql_customer_uid(42)
    for q in (D.sql_reco_client(42), D.sql_reco_reasons(42), D.SQL_MY_RECO, D.SQL_MY_REASONS,
              D.sql_campaign("loan", 10)):
        assert "domain = 'corebank'" in q


def test_segment_rates_escapes_region_and_uses_train_only():
    s = D.sql_segment_rates("north ' OR '1'='1", 47.9)
    assert "north '' OR ''1''=''1" in s           # dấu nháy được nhân đôi
    assert "= 4" in s                               # nhóm tuổi 40-49
    assert s.count("split = 'train'") == 2          # không dùng nhãn tập test


PROFILE = {"has_loan": "true", "has_card_classic": "false", "has_card_junior": "false",
           "has_card_gold": "false", "has_insurance": "false", "has_household": "true"}


def test_recommend_skips_owned_and_ranks_by_segment_rate():
    rates = [
        {"product": "loan", "rate_seg": "0.9", "rate_all": "0.1", "n": "500"},          # đã có -> bỏ
        {"product": "card_classic", "rate_seg": "0.05", "rate_all": "0.02", "n": "500"},
        {"product": "insurance", "rate_seg": "0.08", "rate_all": "0.04", "n": "500"},
        {"product": "household", "rate_seg": "0.5", "rate_all": "0.3", "n": "500"},     # đã có -> bỏ
        {"product": "unknown", "rate_seg": "1", "rate_all": "1", "n": "500"},          # ngoài danh mục
    ]
    recs = D.recommend(PROFILE, rates, allowed=list(D.PRODUCTS))
    assert [r["product"] for r in recs] == ["insurance", "card_classic"]
    assert recs[0]["lift"] == pytest.approx(2.0)
    # mặc định không gợi ý insurance/household (nhãn lệch)
    assert [r["product"] for r in D.recommend(PROFILE, rates)] == ["card_classic"]
    assert recs[0]["basis"] == "nhóm tương tự"


def test_recommend_small_segment_falls_back_to_overall_rate():
    rates = [{"product": "card_gold", "rate_seg": "0.9", "rate_all": "0.01", "n": "5"},
             {"product": "insurance", "rate_seg": "0.03", "rate_all": "0.03", "n": "400"}]
    recs = D.recommend(PROFILE, rates, min_n=30, allowed=list(D.PRODUCTS))
    gold = next(r for r in recs if r["product"] == "card_gold")
    assert gold["score"] == pytest.approx(0.01)      # không tin nhóm 5 dòng
    assert gold["basis"].startswith("toàn bộ")
    assert recs[0]["product"] == "insurance"


def test_explain_error_messages():
    m = D.explain_error("COLUMN_NOT_FOUND: line 1:8: Column 'full_name' cannot be resolved or requester "
                        "is not authorized to access requested resources")
    assert "full_name" in m and "che" in m and "không có cột" in m
    m = D.explain_error("COLUMN_NOT_FOUND: line 1:8: Column 'committed_at' cannot be resolved or requester "
                        "is not authorized to access requested resources")
    assert "$snapshots" in m and "metadata" in m
    assert "không được đọc" in D.explain_error("Insufficient permissions to execute the query.")


def test_personas_profiles_overridable(monkeypatch):
    monkeypatch.setenv("FINGRAPH_PROFILE_ANALYST", "x-analyst")
    p = D.personas()
    assert p["analyst"].profile == "x-analyst"
    assert p["de"].graph and not p["analyst"].graph and p["customer"].customer
    assert p["customer"].workgroup.endswith("customer-client-2")


def test_readonly_sql():
    assert D.readonly_sql("SELECT * FROM silver_corebank.client") .endswith("LIMIT 1000")
    assert D.readonly_sql("with a as (select 1) select * from a limit 5;").endswith("limit 5")
    assert D.readonly_sql("SELECT 'drop table x' AS s").startswith("SELECT")   # từ khoá trong chuỗi: hợp lệ
    for bad in ["DROP TABLE x", "SELECT 1; DROP TABLE x", "INSERT INTO a SELECT 1",
                "WITH a AS (SELECT 1) DELETE FROM b", "", "show tables"]:
        with pytest.raises(ValueError):
            D.readonly_sql(bad)


# ------------------------------------------------------------------ hệ gợi ý v2
def test_sql_goi_y_chan_injection_va_chi_san_pham_hop_le():
    from apps.portal import data as D

    assert "client_id = '2'" in D.sql_reco_client("2")
    for bad in ("2' OR '1'='1", "-1", "abc"):
        with pytest.raises(ValueError):
            D.sql_reco_client(bad)
    assert "product = 'loan'" in D.sql_campaign("loan", 100) and "LIMIT 100" in D.sql_campaign("loan", 100)
    assert f"LIMIT {D.CAMPAIGN_MAX}" in D.sql_campaign("card_gold", 99999)
    with pytest.raises(ValueError):
        D.sql_campaign("loan' --", 10)
    assert "client_id =" not in D.SQL_MY_RECO and "client_id =" not in D.SQL_MY_REASONS   # LF lọc dòng, portal không
    assert "client_id" in D.SQL_MY_RECO          # sự kiện online ghi mã khách thật (không phải hằng số "me")


def test_nhat_ky_su_kien_goi_y_ghi_file(tmp_path, monkeypatch):
    pytest.importorskip("numpy")  # recsys.v2.online can numpy: chi cai o job 3.12 (recsys/requirements.txt)
    from apps.portal import data as D
    from recsys.v2.online import RecoEvent

    monkeypatch.setenv("FINGRAPH_RECO_EVENTS", str(tmp_path / "ev.jsonl"))
    D.reco_event_log().write(RecoEvent("2", "loan", "dismiss", "treatment", "v2-x", surface="portal_customer"))
    assert D.reco_event_log().read()[0]["event_type"] == "dismiss"


def test_hang_doi_cam_van_khach_luon_o_cot_dau():
    a = {"uid_a": "1", "label_a": "Khách 666", "source_a": "corebank", "uid_b": "2", "label_b": "X", "source_b": "opensanctions",
         "confidence": "0.8", "evidence": "name=exact;birth=no;country=no"}
    b = {"uid_a": "3", "label_a": "Y", "source_a": "opensanctions", "uid_b": "4", "label_b": "Khách 831", "source_b": "corebank",
         "confidence": "0.78", "evidence": "name=fuzzy:0.94;birth=year;country=yes"}
    r = D.review_rows([a, b])
    assert [(x["Khách"], x["Trùng tên với"], x["uid khách"]) for x in r] == [("Khách 666", "X", "1"), ("Khách 831", "Y", "4")]
    assert r[0]["Căn cứ"] == "tên khớp hoàn toàn; chưa khớp ngày sinh; chưa khớp quốc gia"
    assert r[1]["Căn cứ"] == "tên gần giống (0.94); chỉ khớp năm sinh; khớp quốc gia"
