"""PRE-TRAIN UC2 "sản phẩm tiếp theo": dạng dài (khách, tháng m, sản phẩm chưa giữ), label = mua trong H tháng sau m.
Chống rò rỉ: đặc trưng <= cuối tháng m, chia tập theo thời gian, bỏ tháng có cửa sổ nhãn vượt dữ liệu / LABEL_END."""

from __future__ import annotations

from typing import Dict

from ..common import table, write_table
from ..gold.berka_uc2 import PRODUCTS

ID_COLS = ("client_id", "month", "month_end")


def run(spark, args: Dict[str, str]) -> Dict[str, int]:
    from pyspark.sql import functions as F

    gold = args.get("GOLD_DB", "track_a_gold")
    out_db = args.get("PRETRAIN_DB", "track_a_pretrain")
    horizon = int(args.get("HORIZON_MONTHS", "3"))
    min_tenure = int(args.get("MIN_TENURE", "3"))
    valid_start = args.get("VALID_START", "1997-07-01")
    test_start = args.get("TEST_START", "1998-01-01")
    version = args.get("FEATURE_VERSION", "v1")
    prefix = args.get("SOURCE_PREFIX", "berka")
    out_table = args.get("OUT_TABLE", "uc2_next_product")
    label_end = args.get("LABEL_END", "")

    cm = table(spark, gold, f"{prefix}_client_month")
    ev = table(spark, gold, f"{prefix}_product_event")
    last_month = cm.agg(F.max("month")).first()[0]
    if label_end:
        import datetime as _dt

        last_month = min(last_month, _dt.date.fromisoformat(label_end))
    print(f"  {prefix}: thang cuoi co nhan {last_month}, horizon {horizon}, valid tu {valid_start}, test tu {test_start}")

    snap = cm.where((F.add_months("month", horizon) <= F.lit(last_month))
                    & (F.col("tenure_months") >= min_tenure))
    acq = ev.groupBy("client_id").pivot("product", list(PRODUCTS)).agg(F.min("acquired_month"))
    snap = snap.join(acq.select("client_id", *[F.col(p).alias(f"acq_{p}") for p in PRODUCTS]),
                     "client_id", "left")

    feature_cols = [c for c in cm.columns if c not in ID_COLS]
    parts = []
    for p in PRODUCTS:
        acq_p = F.col(f"acq_{p}")
        parts.append(
            snap.where(~F.col(f"has_{p}"))
            .select(*ID_COLS, F.lit(p).alias("product"),
                    (acq_p.isNotNull() & (acq_p > F.col("month"))
                     & (acq_p <= F.add_months("month", horizon))).cast("int").alias("label"),
                    *feature_cols))
    ds = parts[0]
    for d in parts[1:]:
        ds = ds.unionByName(d)

    ds = (ds.withColumn("split", F.when(F.col("month") < F.lit(valid_start).cast("date"), "train")
                        .when(F.col("month") < F.lit(test_start).cast("date"), "valid").otherwise("test"))
          .withColumn("horizon_months", F.lit(horizon))
          .withColumn("feature_version", F.lit(version))
          .withColumn("built_at", F.current_timestamp()))

    n = write_table(ds, out_db, out_table, partition_by=["split"],
                    comment=f"UC2 next-product {prefix}: label = mua san pham trong {horizon} thang sau thang chup")
    stats = (spark.table(f"glue_catalog.{out_db}.{out_table}")
             .groupBy("split", "product")
             .agg(F.count("*").alias("rows"), F.sum("label").alias("positives"),
                  F.round(F.avg("label"), 5).alias("positive_rate"),
                  F.countDistinct("client_id").alias("clients"),
                  F.min("month").alias("from_month"), F.max("month").alias("to_month")))
    write_table(stats, out_db, f"{out_table}_stats", comment="Phan bo nhan theo split x san pham")
    for r in stats.orderBy("split", "product").collect():
        print(f"  {r['split']:<5} {r['product']:<13} rows={r['rows']:>7} pos={r['positives']:>5} "
              f"rate={r['positive_rate']}")
    return {out_table: n}
