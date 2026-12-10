"""GOLD thẻ nhận diện khách cho nhân viên: tên ĐÃ CHE (tên + chữ đầu của họ), số tài khoản, quận, vùng; một dòng mỗi khách.

Analyst không đọc được full_name của silver_corebank.client (Lake Formation). Che ở pipeline nên mọi ứng dụng nhận cùng một bản che,
và không có đường nào từ bảng này về họ tên đầy đủ, ngày sinh, địa chỉ, liên lạc."""

from __future__ import annotations

from typing import Dict

from ..common import current, table, write_table

HONORIFICS = ("pan", "paní", "slečna")


def masked_name(col):
    """'RNDr. Matěj Procházka DiS.' -> 'Matěj P.'. Bỏ học vị (từ có dấu chấm) và danh xưng; không đủ họ và tên thì NULL."""
    from pyspark.sql import functions as F

    words = F.filter(F.split(F.trim(col), r"\s+"),
                     lambda w: ~w.contains(".") & ~F.lower(w).isin(*HONORIFICS) & (F.length(w) > 0))
    return F.when(F.size(words) >= 2,
                  F.concat(words[0], F.lit(" "), F.substring(F.element_at(words, -1), 1, 1), F.lit(".")))


def build(client, disp, account, district):
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    # Một tài khoản đại diện: ưu tiên tài khoản khách làm chủ, rồi tài khoản mở sớm nhất
    w = Window.partitionBy("client_id").orderBy(F.col("is_owner").desc_nulls_last(), "opened_date", "account_id")
    acc = (disp.join(account.select("account_id", "opened_date"), "account_id", "left")
           .withColumn("_rn", F.row_number().over(w)).where("_rn = 1")
           .select("client_id", F.lpad(F.col("account_id").cast("string"), 10, "0").alias("account_no"),
                   F.col("is_owner").alias("is_account_owner"), F.col("opened_date").alias("account_opened")))
    return (client.join(acc, "client_id", "left")
            .join(district.select("district_id", "district_name", "region"), "district_id", "left")
            .select("client_id", masked_name(F.col("full_name")).alias("display_name"), "account_no", "is_account_owner",
                    "account_opened", "district_name", "region"))


def run(spark, args: Dict[str, str]) -> Dict[str, int]:
    src = args.get("COREBANK_SOURCE_DB", "silver_corebank")
    out_db = args.get("GOLD_DB", "track_a_gold")
    t = {n: current(table(spark, src, n), f"{n}_id") for n in ("client", "disp", "account", "district")}
    n = write_table(build(t["client"], t["disp"], t["account"], t["district"]), out_db, "corebank_customer_card",
                    comment="The nhan dien khach cho nhan vien: ten da che, so tai khoan, vung. Khong co PII day du")
    return {"corebank_customer_card": n}
