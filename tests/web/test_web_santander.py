"""Trang Gợi ý trên Santander: rút báo cáo offline thật trong repo, đọc bảng thống kê, lỗi Athena không làm hỏng trang. Không chạm AWS."""

import pytest

from apps.portal import data as D
from apps.web import santander as ST


def test_bao_cao_that_rut_gon_du_cho_trang():
    r = ST.load_report()
    assert r is not None, "recsys/v2/reports/santander/offline.json phải có trong repo (image chép cả recsys/)"
    e = ST.summarize(r)
    champ = [x for x in e["ranking"] if x["champion"]]
    assert len(champ) == 1 and 0.5 < champ[0]["hit1"] < 1
    assert e["baseline"] == "kaggle_multiclass" and "map@3" in e["vs_baseline"]
    assert all(p["label"] != p["code"] for p in e["products"])          # đủ tên tiếng Việt cho 22 sản phẩm
    assert any(not p["reliable"] for p in e["products"])                # sản phẩm hiếm được đánh dấu
    assert {c["code"] for c in e["campaign"]} >= {"tjcr"} and e["importance"]


def test_trang_doc_thong_ke_va_chiu_loi_athena():
    rows = {ST.SQL_MONTHS: [{"month": "2016-05-01", "clients": "931453", "labeled": "0", "buyers": "0", "added": "0"}],
            ST.SQL_PRODUCTS: [{"product": "recibo", "added": "120000"}]}
    d = ST.page(lambda sql, **kw: rows[sql], {"model_version": "v", "ranking": []})
    assert d["months"][0]["clients"] == 931453 and d["added"][0]["label"] == "Ghi nợ tự động" and d["data_error"] is None

    def boom(sql, **kw):
        raise D.QueryError("Insufficient Lake Formation permission(s)")
    d = ST.page(boom, {"model_version": "v", "ranking": []})
    assert d["ready"] and d["eval"]["model_version"] == "v" and "Lake Formation" in d["data_error"]
