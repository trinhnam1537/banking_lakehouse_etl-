"""PRE-TRAIN UC2 Santander: một dòng (khách, tháng m), nhãn = sản phẩm THÊM MỚI ở tháng m+1 (0 -> 1), đúng định nghĩa bài Kaggle.

Lịch sử nén thành bitmask theo lịch: bit i của hist_<sp> = 1 nếu khách giữ sản phẩm ở tháng thứ i (0 = 2015-01). Mask chỉ
cộng dồn tới tháng m nên không thể lộ tương lai; recsys/santander.py giải mã thành lag / số tháng giữ / lần mở lại."""

from __future__ import annotations

from typing import Dict

from ..common import table, write_table

# Thứ tự cố định = chỉ số bit trong y_mask. Đổi thứ tự là đổi nghĩa của bảng đã ghi: chỉ được thêm vào cuối.
PRODUCTS = ("ahor", "aval", "cco", "cder", "cno", "ctju", "ctma", "ctop", "ctpp", "deco", "deme", "dela", "ecue", "fond",
            "hip", "plan", "pres", "reca", "tjcr", "valo", "viv", "nomina", "nom_pens", "recibo")
EPOCH = "2015-01-01"        # tháng 0 của bitmask; dữ liệu có 17 tháng nên vừa kiểu int
MAX_MONTHS = 31

PROFILE = ("employee_index", "residence_country", "sex", "age", "is_new_customer", "seniority_months", "primary_status",
           "customer_type", "relation_type", "is_resident", "is_foreign", "join_channel", "is_deceased", "province_code",
           "is_active", "household_income", "segment")


def source_column(code: str) -> str:
    """Mã ngắn -> cột silver (= mã nguồn, khớp skos:notation `santander:<cột>`)."""
    return f"ind_{code}_ult1" if code in ("nomina", "nom_pens", "recibo") else f"ind_{code}_fin_ult1"


def build(df, valid_start: str = "2016-03-01", test_start: str = "2016-04-01"):
    """silver customer_month -> bảng pre-train. `valid_start` / `test_start` là tháng ĐẶC TRƯNG (nhãn ở tháng sau)."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    w = Window.partitionBy("client_id").orderBy("midx")
    past = w.rowsBetween(Window.unboundedPreceding, Window.currentRow)

    def bit(cond, i):
        return F.when(cond, F.shiftleft(F.lit(1), i)).otherwise(F.lit(0))

    d = df.withColumn("month", F.trunc("report_month", "month")).withColumn(
        "midx", F.months_between("month", F.lit(EPOCH).cast("date")).cast("int"))
    # Cờ thiếu (nomina / nom_pens của khách mới) = không giữ
    held = {p: F.coalesce(F.col(source_column(p)), F.lit(False)) for p in PRODUCTS}
    held_mask = sum((bit(held[p], j) for j, p in enumerate(PRODUCTS)), F.lit(0))
    month_bit = F.expr("shiftleft(1, midx)")
    d = d.select("client_id", "month", "midx", *PROFILE, held_mask.alias("held_mask"), month_bit.alias("_mb"),
                 *[F.when(held[p], month_bit).otherwise(F.lit(0)).alias(f"_h_{p}") for p in PRODUCTS])

    prev_ok = F.lag("midx").over(w) == F.col("midx") - 1
    next_ok = F.lead("midx").over(w) == F.col("midx") + 1
    nxt = F.lead("held_mask").over(w)
    d = d.select(
        "client_id", "month", "midx", *PROFILE, "held_mask",
        F.when(prev_ok, F.lag("is_active").over(w)).alias("prev_is_active"),
        F.when(prev_ok, F.lag("relation_type").over(w)).alias("prev_relation_type"),
        F.sum("_mb").over(past).cast("int").alias("obs_mask"),
        *[F.sum(f"_h_{p}").over(past).cast("int").alias(f"hist_{p}") for p in PRODUCTS],
        # NULL khi khách vắng mặt ở tháng sau (không biết kết quả) hoặc là tháng cuối của dữ liệu
        F.when(next_ok, nxt.bitwiseAND(F.bitwise_not("held_mask"))).alias("y_mask"),
        F.when(next_ok, F.bitwise_not(nxt).bitwiseAND(F.col("held_mask"))).alias("drop_mask"))

    last = d.agg(F.max("month")).first()[0]
    split = (F.when(F.col("month") == F.lit(last), "live")            # chưa có nhãn: để chấm điểm
             .when(F.col("y_mask").isNull(), "unlabeled")
             .when(F.col("month") < F.lit(valid_start).cast("date"), "train")
             .when(F.col("month") < F.lit(test_start).cast("date"), "valid").otherwise("test"))
    # Hai khoá lấy mẫu tất định: theo KHÁCH (valid / test, đại diện) và theo DÒNG (bớt dòng không mua ở train)
    return (d.withColumn("n_added", F.bit_count("y_mask"))
            .withColumn("client_bucket", F.pmod(F.xxhash64("client_id"), F.lit(100)).cast("int"))
            .withColumn("row_bucket", F.pmod(F.xxhash64("client_id", "midx"), F.lit(1000)).cast("int"))
            .withColumn("split", split))


def product_stats(ds):
    """Theo tháng × sản phẩm: số khách giữ, số lượt thêm / bỏ ở tháng sau, tỉ lệ thêm trên khách đủ điều kiện."""
    from pyspark.sql import functions as F

    has = lambda col, j: F.sum(F.shiftright(F.col(col), j).bitwiseAND(F.lit(1)))  # noqa: E731
    structs = [F.struct(F.lit(p).alias("product"), F.col(f"h{j}").alias("holders"), F.col(f"a{j}").alias("added"),
                        F.col(f"d{j}").alias("dropped")) for j, p in enumerate(PRODUCTS)]
    lab = F.col("y_mask").isNotNull()
    g = ds.groupBy("month").agg(
        F.count("*").alias("clients"), F.sum(lab.cast("int")).alias("labeled"),
        F.sum((F.col("n_added") > 0).cast("int")).alias("buyers"),
        *[has("held_mask", j).alias(f"h{j}") for j in range(len(PRODUCTS))],
        *[has("y_mask", j).alias(f"a{j}") for j in range(len(PRODUCTS))],
        *[has("drop_mask", j).alias(f"d{j}") for j in range(len(PRODUCTS))])
    return g.select("month", "clients", "labeled", "buyers", F.explode(F.array(*structs)).alias("s")).select(
        "month", "clients", "labeled", "buyers", "s.*")


def quality_stats(ds):
    """Một dòng mỗi thuộc tính: số NULL và số giá trị khác nhau (đánh giá dữ liệu trước khi dùng làm đặc trưng)."""
    from pyspark.sql import functions as F

    cols = [*PROFILE, "y_mask"]
    r = ds.agg(F.count("*").alias("n"), *[F.sum(F.col(c).isNull().cast("int")).alias(f"nn_{c}") for c in cols],
               *[F.approx_count_distinct(c).alias(f"nd_{c}") for c in cols])
    return r.select("n", F.explode(F.array(*[
        F.struct(F.lit(c).alias("column_name"), F.col(f"nn_{c}").alias("nulls"), F.col(f"nd_{c}").alias("distinct_values"))
        for c in cols])).alias("s")).select(F.col("n").alias("rows"), "s.*")


def run(spark, args: Dict[str, str]) -> Dict[str, int]:
    from pyspark.sql import functions as F

    # SANTANDER_* riêng: SOURCE_DB / VALID_START / TEST_START trong DefaultArguments của Glue job là của Berka
    out_db = args.get("PRETRAIN_DB", "track_a_pretrain")
    out = args.get("SANTANDER_OUT_TABLE", "uc2_next_product_santander")
    if not out.replace("_", "").isalnum():
        raise ValueError("SANTANDER_OUT_TABLE chi gom chu, so, gach duoi")
    src = table(spark, args.get("SANTANDER_DB", "silver_santander"), "customer_month")
    # overwrite_table + duplicate_keys: fail -> mỗi (khách, tháng) đúng một dòng, không cần common.current()
    ds = build(src, args.get("SANTANDER_VALID_START", "2016-03-01"), args.get("SANTANDER_TEST_START", "2016-04-01"))
    n = write_table(ds.withColumn("built_at", F.current_timestamp()), out_db, out, partition_by=["split"],
                    comment="UC2 Santander: khach x thang, y_mask = san pham them moi thang sau; hist_* = bitmask thang giu")
    done = spark.table(f"glue_catalog.{out_db}.{out}")
    write_table(product_stats(done), out_db, f"{out}_stats", comment="Santander: khach giu / them / bo theo thang x san pham")
    write_table(quality_stats(done), out_db, f"{out}_quality", comment="Santander: NULL va so gia tri theo thuoc tinh")
    for r in done.groupBy("split").agg(F.count("*").alias("n"), F.sum((F.col("n_added") > 0).cast("int")).alias("b"),
                                       F.min("month").alias("f"), F.max("month").alias("t")).orderBy("f").collect():
        print(f"  {r['split']:<9} {r['f']}..{r['t']} rows={r['n']:>9} co_mua={r['b'] or 0}")
    return {out: n}
