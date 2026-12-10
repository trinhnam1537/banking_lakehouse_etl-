"""Santander: entry silver chịu được lỗi của file gốc; nhãn = thêm mới tháng sau; bitmask không chứa tháng tương lai."""

from __future__ import annotations

import pytest

from tests.silver.conftest import requires_spark

from simulators.santander import synth
from transforms.pretrain import uc2_next_product_santander as P

BIT = {p: j for j, p in enumerate(P.PRODUCTS)}


def test_ma_san_pham_khop_file_nguon():
    assert [P.source_column(p) for p in P.PRODUCTS] == [synth.FLAGS[i] for i in range(24)]
    assert len(synth.HEADER) == 48


def _line(day, cid, held=(), **kw):
    row = dict(zip(synth.HEADER, [day, cid, "N", "ES", "H", " 35", "2010-01-01", "0", "     60", "1", "", "1.0", "A", "S", "N",
                                  "", "KHE", "N", "1", "28", "MADRID", "1", "1000.5", "02 - PARTICULARES", *["0"] * 24]))
    row.update({P.source_column(p): "1" for p in held})
    row.update(kw)
    return [row[h] for h in synth.HEADER]


@requires_spark
def test_silver_va_pretrain(spark, tmp_path):
    import csv

    from local.santander import read_silver

    rows = [
        _line("2015-01-28", 1, ["cco"]),
        _line("2015-02-28", 1, ["cco", "recibo"]),
        _line("2015-03-28", 1, ["cco"]),
        _line("2015-04-28", 1, ["cco", "recibo", "nomina"]),
        # khách 2 vắng tháng 2: tháng 1 không có nhãn; hồ sơ thiếu ghi "NA"
        _line("2015-01-28", 2, ind_nomina_ult1="NA", ind_nom_pens_ult1="NA", age=" NA", antiguedad="-999999", renta="NA"),
        _line("2015-03-28", 2, ["tjcr"], nomprov="CORUÑA, A", ind_nomina_ult1="1.0"),
        _line("2015-04-28", 2, ["tjcr"]),
    ]
    f = tmp_path / "train.csv"
    with open(f, "w", encoding="utf-8", newline="") as g:
        csv.writer(g).writerows([synth.HEADER, *rows])
    df, rep = read_silver(spark, f, min_rows=1)
    assert rep.rows_out == 7 and not any(rep.cast_errors.values())
    s = {(r.client_id, str(r.report_month)): r for r in df.collect()}
    na = s[(2, "2015-01-28")]
    assert (na.age, na.seniority_months, na.household_income, na.ind_nomina_ult1) == (None, None, None, None)
    assert s[(1, "2015-01-28")].age == 35 and s[(1, "2015-01-28")].customer_type == "1"
    assert s[(2, "2015-03-28")].province_name == "CORUÑA, A" and s[(2, "2015-03-28")].ind_nomina_ult1 is True

    ds = P.build(df, valid_start="2015-03-01", test_start="2015-04-01")
    d = {(r.client_id, r.midx): r for r in ds.collect()}
    assert d[(1, 0)].y_mask == 1 << BIT["recibo"] and d[(1, 1)].y_mask == 0
    assert d[(1, 1)].drop_mask == 1 << BIT["recibo"]
    assert d[(1, 2)].y_mask == (1 << BIT["recibo"]) | (1 << BIT["nomina"]) and d[(1, 2)].n_added == 2
    # lịch sử chỉ tới tháng m: recibo giữ ở tháng 1 và 3
    assert [d[(1, i)].hist_recibo for i in range(4)] == [0, 0b10, 0b10, 0b1010]
    assert [d[(1, i)].obs_mask for i in range(4)] == [1, 3, 7, 15]
    assert d[(2, 0)].y_mask is None and d[(2, 0)].split == "unlabeled"
    assert d[(2, 2)].obs_mask == 0b101 and d[(2, 2)].prev_is_active is None
    assert {d[(1, i)].split for i in range(4)} == {"train", "valid", "live"}

    st = {(str(r.month), r["product"]): r for r in P.product_stats(ds).collect()}
    assert (st[("2015-03-01", "recibo")].added, st[("2015-02-01", "recibo")].dropped) == (1, 1)
    assert st[("2015-01-01", "cco")].holders == 1 and st[("2015-01-01", "cco")].labeled == 1
    q = {r.column_name: r for r in P.quality_stats(ds).collect()}
    assert q["age"].nulls == 1 and q["age"].rows == 7


@requires_spark
def test_silver_van_bat_loi_ep_kieu_that(spark, tmp_path):
    import csv

    from silver.transform import QualityError

    from local.santander import read_silver

    f = tmp_path / "bad.csv"
    with open(f, "w", encoding="utf-8", newline="") as g:
        csv.writer(g).writerows([synth.HEADER, _line("2015-01-28", 1, age="abc")])
    with pytest.raises(QualityError, match="age"):
        read_silver(spark, f, min_rows=1)
