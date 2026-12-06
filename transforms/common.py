"""Tiện ích dùng chung cho job gold/pre-train: đọc silver, ghi Iceberg."""

from __future__ import annotations

from typing import Iterable, Optional

CATALOG = "glue_catalog"  # khop spark.sql.catalog.glue_catalog trong --conf cua Glue job


def table(spark, db: str, name: str):
    return spark.table(f"{CATALOG}.{db}.{name}")


def current(df, key: str):
    """Bản hiện hành của bảng silver: lọc ds_is_current, bỏ 'D', rồi lấy bản mới nhất theo ds_etl_timestamp.
    Phải lọc ds_is_current TRƯỚC khi dedup, nếu không khoá SCD2 đã xoá "sống lại" (giống build_graph.current_view)."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    cols = set(df.columns)
    if "ds_is_current" in cols:
        df = df.where(F.col("ds_is_current"))
    if "ds_record_status" in cols:
        df = df.where(F.coalesce(F.col("ds_record_status"), F.lit("I")) != "D")
    if "ds_etl_timestamp" in cols:
        w = Window.partitionBy(key).orderBy(F.col("ds_etl_timestamp").desc())
        df = df.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")
    return df.drop(*[c for c in df.columns if c.startswith("ds_")])


def write_table(df, db: str, name: str, partition_by: Optional[Iterable] = None,
                comment: str = "") -> int:
    """Ghi đè toàn bộ bảng Iceberg (createOrReplace, idempotent); partition_by là tên cột hoặc transform Iceberg."""
    from pyspark.sql import functions as F

    full = f"{CATALOG}.{db}.{name}"
    w = (df.writeTo(full).using("iceberg")
         .tableProperty("format-version", "2")
         .tableProperty("write.parquet.compression-codec", "zstd"))
    if comment:
        w = w.tableProperty("comment", comment)
    if partition_by:
        w = w.partitionedBy(*[F.col(c) if isinstance(c, str) else c for c in partition_by])
    w.createOrReplace()
    n = df.sparkSession.table(full).count()
    print(f"  ghi {full}: {n} dong")
    return n
