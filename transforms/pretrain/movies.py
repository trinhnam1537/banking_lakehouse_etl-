"""PRE-TRAIN CineGraph: chia gold.movie_interaction theo THỜI GIAN TOÀN CỤC (không rò thông tin tương lai).

    train  ts <  VALID_START                       (mặc định: 12 tháng trước mốc cuối của MovieLens)
    valid  VALID_START <= ts < TEST_START          (6 tháng)
    test   ts >= TEST_START                        (6 tháng cuối, 2019-05 .. 2019-11)
Tương tác của APP luôn là train: chúng xảy ra sau khi MovieLens kết thúc (2026+), là dữ liệu mới cho vòng huấn luyện lại.
Bộ đo offline cố định trên MovieLens nên các vòng so được với nhau. Hiệu quả trên app đo online (CTR, like).
Xuất thêm Parquet (partition theo split) ở serving/cinegraph/pretrain/ cho job train trên Fargate."""

from __future__ import annotations

from typing import Dict

from ..common import CATALOG, table, write_table
from ..gold.movies import export_base


def months_before(ts, months: int) -> str:
    """Lùi `months` tháng, kẹp về ngày cuối tháng (31/12 lùi 6 tháng -> 30/06, không ném lỗi như datetime.replace)."""
    import calendar

    y, m = divmod(ts.year * 12 + ts.month - 1 - months, 12)
    return f"{y:04d}-{m + 1:02d}-{min(ts.day, calendar.monthrange(y, m + 1)[1]):02d}"


def build(F, inter, valid_start, test_start):
    ml = F.col("user_source") == "movielens"
    split = (F.when(~ml, "train").when(F.col("ts") < F.lit(valid_start).cast("timestamp"), "train")
             .when(F.col("ts") < F.lit(test_start).cast("timestamp"), "valid").otherwise("test"))
    return inter.withColumn("split", split)


def run(spark, args: Dict[str, str]) -> Dict[str, int]:
    from pyspark.sql import functions as F

    gold = args.get("GOLD_DB", "track_a_gold")
    out_db = args.get("PRETRAIN_DB", "track_a_pretrain")
    inter = table(spark, gold, "movie_interaction")
    end = inter.where("user_source = 'movielens'").agg(F.max("ts")).first()[0]
    valid_start = args.get("MOVIES_VALID_START") or months_before(end, 12)
    test_start = args.get("MOVIES_TEST_START") or months_before(end, 6)
    print(f"  moc cuoi MovieLens {end}: valid tu {valid_start}, test tu {test_start}")
    ds = build(F, inter, valid_start, test_start)
    n = write_table(ds, out_db, "movie_interaction_split", partition_by=["split"],
                    comment=f"CineGraph: chia theo thoi gian, valid >= {valid_start}, test >= {test_start}; app luon train")
    stats = (spark.table(f"{CATALOG}.{out_db}.movie_interaction_split").groupBy("split", "user_source")
             .agg(F.count("*").alias("n_rows"), F.countDistinct("user_key").alias("n_users"),
                  F.countDistinct("movie_id").alias("n_movies"),
                  F.sum(F.col("is_positive").cast("int")).alias("n_positive"),
                  F.min("ts").alias("min_ts"), F.max("ts").alias("max_ts"))
             .withColumn("valid_start", F.lit(valid_start)).withColumn("test_start", F.lit(test_start)))
    write_table(stats, out_db, "movie_split_stats", comment="CineGraph: so dong / nguoi dung / phim moi split")
    stats.orderBy("split", "user_source").show(truncate=False)

    export = export_base(args)
    if export:
        path = f"{export}/pretrain/interaction_split/"
        (spark.table(f"{CATALOG}.{out_db}.movie_interaction_split").repartition(32, "split")
         .write.mode("overwrite").partitionBy("split").parquet(path))
        spark.table(f"{CATALOG}.{out_db}.movie_split_stats").coalesce(1).write.mode("overwrite") \
            .parquet(f"{export}/pretrain/split_stats/")
        print(f"  xuat -> {path}")
    return {"movie_interaction_split": n}
