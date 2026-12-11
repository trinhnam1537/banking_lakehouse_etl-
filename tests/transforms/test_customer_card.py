"""Thẻ nhận diện khách: che tên đúng với học vị / danh xưng, không để lộ PII đầy đủ, mỗi khách một dòng."""

from __future__ import annotations

import datetime as dt

from tests.silver.conftest import requires_spark

from transforms.gold import corebank_customer_card as C

pytestmark = requires_spark


def test_che_ten_va_tai_khoan_dai_dien(spark):
    names = ["Denisa Dvořáková", "slečna Denisa Dvořáková", "RNDr. Matěj Procházka DiS.", "Martina Tomanová Ph.D.",
             "Ing. arch. Anna Procházková", "paní Milada Žáková", "Cher", None]
    client = spark.createDataFrame([(i, n, 7, "x@y.cz") for i, n in enumerate(names, 1)],
                                   "client_id int, full_name string, district_id int, email string")
    disp = spark.createDataFrame([(1, 30, False), (1, 20, True), (2, 5, True)], "client_id int, account_id int, is_owner boolean")
    acc = spark.createDataFrame([(30, dt.date(2010, 1, 1)), (20, dt.date(2015, 1, 1)), (5, dt.date(2012, 1, 1))],
                                "account_id int, opened_date date")
    dis = spark.createDataFrame([(7, "Hl.m. Praha", "Prague")], "district_id int, district_name string, region string")
    df = C.build(client, disp, acc, dis)
    assert not {"full_name", "email", "birth_date"} & set(df.columns)
    r = {x.client_id: x for x in df.collect()}
    assert len(r) == df.count() == 8
    assert [r[i].display_name for i in range(1, 9)] == ["Denisa D.", "Denisa D.", "Matěj P.", "Martina T.", "Anna P.", "Milada Ž.",
                                                        None, None]
    assert r[1].account_no == "0000000020" and r[2].account_no == "0000000005" and r[3].account_no is None   # ưu tiên chủ tài khoản
