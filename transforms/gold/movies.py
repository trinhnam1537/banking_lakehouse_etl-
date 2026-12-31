"""GOLD cho app CineGraph (môn Hệ gợi ý, TÁCH RIÊNG app FinGraph): danh mục phim, tương tác hợp nhất, người dùng.

    movie_catalog      MovieLens + TMDB (poster, mô tả) + thống kê rating + top tag genome + đếm tương tác app
                       Thống kê ở đây tính trên TOÀN BỘ dữ liệu (cả valid/test) -> CHỈ để hiển thị trên app; mô hình
                       phải tự tính thống kê phim trong cửa sổ học (cinerec), nếu không đánh giá offline bị rò nhãn.
    movie_interaction  phản hồi (user_key, movie_id): MovieLens rating + tín hiệu app quy về thang rating
    movie_user         người dùng MovieLens (thống kê) + người dùng app (hồ sơ onboarding, không PII)

Quy đổi tín hiệu app về thang rating (nhãn dương = rating >= 4, giống MovieLens):
    dislike -> 1.0 · open_detail -> 3.5 (tương tác yếu, KHÔNG dương) · like / play_click / watchlist -> 4.5 · rate r -> r
Một cặp (user, phim) chỉ giữ MỘT dòng: dislike thắng tất cả, rồi rating tự chấm, rồi tín hiệu mạnh nhất.
SERVING_EXPORT: xuất thêm Parquet ở serving/cinegraph/gold/ cho job train trên Fargate (đọc thẳng S3, không qua Athena)."""

from __future__ import annotations

from typing import Dict

from ..common import CATALOG, current, table, write_table

SIGNAL = {"open_detail": 3.5, "like": 4.5, "play_click": 4.5, "watchlist": 4.5}
POSITIVE = 4.0
TOP_TAGS = 10
RECENT_DAYS = 365
POSTER_BASE = "https://image.tmdb.org/t/p/w342"


def export_base(args: Dict[str, str]) -> str:
    """SERVING_EXPORT của job là s3://<bucket>/serving/realtime -> dùng s3://<bucket>/serving/cinegraph."""
    e = (args.get("CINE_EXPORT") or args.get("SERVING_EXPORT") or "").rstrip("/")
    if not e:
        return ""
    return e if e.endswith("/cinegraph") else e.rsplit("/", 1)[0] + "/cinegraph"


def app_interactions(F, events, feedback):
    """Sự kiện + trạng thái phản hồi của app -> (user_key, movie_id, rating, event_kind, ts), một dòng mỗi cặp."""
    ev = (events.where(F.col("user_id").isNotNull() & F.col("movie_id").isNotNull()
                       & F.col("event_type").isin("open_detail", "play_click"))
          .groupBy("user_id", "movie_id", "event_type").agg(F.max("occurred_at").alias("ts"))
          .select("user_id", "movie_id", F.col("event_type").alias("signal"), "ts"))
    fb = feedback.select(
        "user_id", "movie_id",
        F.when((F.col("kind") == "like") & (F.col("value") > 0), "like")
         .when((F.col("kind") == "like") & (F.col("value") < 0), "dislike")
         .when((F.col("kind") == "watchlist") & (F.col("value") > 0), "watchlist")
         .when(F.col("kind") == "rating", "rate").alias("signal"),
        F.col("value"), F.col("source_updated_at").alias("ts")).where(F.col("signal").isNotNull())
    allsig = ev.withColumn("value", F.lit(None).cast("double")).unionByName(fb)
    rating = F.when(F.col("signal") == "dislike", F.lit(1.0)).when(F.col("signal") == "rate", F.col("value"))
    for k, v in SIGNAL.items():
        rating = rating.when(F.col("signal") == k, F.lit(v))
    # Ưu tiên: dislike (3) > rate (2) > tín hiệu khác (1); cùng hạng thì rating cao hơn
    prio = F.when(F.col("signal") == "dislike", 3).when(F.col("signal") == "rate", 2).otherwise(1)
    from pyspark.sql import Window

    w = Window.partitionBy("user_id", "movie_id").orderBy(prio.desc(), F.col("rating").desc(), F.col("ts").desc())
    best = (allsig.withColumn("rating", rating.cast("double")).withColumn("_p", prio)
            .withColumn("_rn", F.row_number().over(w)).where("_rn = 1"))
    last = allsig.groupBy("user_id", "movie_id").agg(F.max("ts").alias("last_ts"))
    return (best.join(last, ["user_id", "movie_id"])
            .select(F.concat(F.lit("app:"), F.col("user_id").cast("string")).alias("user_key"),
                    F.lit("app").alias("user_source"), F.col("movie_id").cast("int"),
                    "rating", F.concat(F.lit("app_"), F.col("signal")).alias("event_kind"),
                    F.col("last_ts").alias("ts")))


def drop_simulated(F, app, users):
    """Bỏ tương tác của người dùng giả (cinerec.simulate): khẩu vị của họ mượn từ người dùng MovieLens, đưa vào train sẽ
    nhân đôi khẩu vị đó dưới khoá app:<id> và mô hình tự củng cố theo luồng mô phỏng. Người dùng chưa có trong
    app_user (CDC trễ) cũng bị bỏ ở vòng này: không biết có phải người dùng giả hay không."""
    real = (users.where(~F.coalesce(F.col("is_simulated"), F.lit(False)))
            .select(F.concat(F.lit("app:"), F.col("user_id").cast("string")).alias("user_key")).distinct())
    return app.join(real, "user_key", "left_semi")


def run(spark, args: Dict[str, str]) -> Dict[str, int]:
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    src = args.get("MOVIES_DB", "silver_movies")
    gold = args.get("GOLD_DB", "track_a_gold")
    export = export_base(args)

    ratings = table(spark, src, "ml_rating").drop("ds_partition_date")
    ml = ratings.select(F.concat(F.lit("ml:"), F.col("user_id").cast("string")).alias("user_key"),
                        F.lit("movielens").alias("user_source"), "movie_id", "rating",
                        F.lit("ml_rating").alias("event_kind"), F.col("rated_at").alias("ts"))
    try:
        # current() dedup theo MOT cot; feedback co khoa ghep -> gop thanh mot cot truoc
        fb = table(spark, src, "app_feedback")
        fb = current(fb.withColumn("_k", F.concat_ws("|", "user_id", "movie_id", "kind")), "_k").drop("_k")
        app = app_interactions(F, current(table(spark, src, "app_event"), "event_id"), fb)
    except Exception as e:  # bang app chua co (app chua chay lan nao) -> chi MovieLens
        print(f"  chua co su kien app ({type(e).__name__}): chi dung MovieLens")
        app = None
    if app is not None and args.get("INCLUDE_SIMULATED", "0") != "1":
        # NGOAI try: thieu app_user / doi schema thi job LOI, khong am tham bo het du lieu app that
        app = drop_simulated(F, app, current(table(spark, src, "app_user"), "user_id"))
    inter = ml if app is None else ml.unionByName(app)
    inter = inter.withColumn("is_positive", F.col("rating") >= F.lit(POSITIVE))
    n_inter = write_table(inter, gold, "movie_interaction", partition_by=["user_source"],
                          comment="CineGraph: phan hoi (user, phim) MovieLens + app quy ve thang rating; duong = rating >= 4")

    # ---- danh muc phim ----
    end_ts = ratings.agg(F.max("rated_at")).first()[0]
    stats = (spark.table(f"{CATALOG}.{gold}.movie_interaction").groupBy("movie_id").agg(
        F.count("*").alias("n_ratings"), F.avg("rating").alias("avg_rating"),
        F.sum(F.col("is_positive").cast("int")).alias("n_positive"),
        F.sum(F.when(F.col("ts") >= F.lit(end_ts) - F.expr(f"INTERVAL {RECENT_DAYS} DAYS"), 1).otherwise(0))
         .alias("n_recent"),
        F.sum(F.when(F.col("user_source") == "app", 1).otherwise(0)).alias("n_app")))
    glob = stats.agg((F.sum(F.col("avg_rating") * F.col("n_ratings")) / F.sum("n_ratings")).alias("m")).first()["m"]
    C = 50.0  # trong so tien nghiem (bayes average, kieu IMDb)
    gt = table(spark, src, "ml_genome_tag").select("tag_id", "tag")
    w = Window.partitionBy("movie_id").orderBy(F.col("relevance").desc())
    tags = (table(spark, src, "ml_genome_score").withColumn("_r", F.row_number().over(w)).where(f"_r <= {TOP_TAGS}")
            .join(gt, "tag_id").groupBy("movie_id")
            .agg(F.array_join(F.transform(F.array_sort(F.collect_list(F.struct(F.col("_r"), F.col("tag")))),
                                          lambda s: s["tag"]), "|").alias("top_tags")))
    tmdb = current(table(spark, src, "tmdb_movie"), "tmdb_id").select(
        "tmdb_id", "overview", "tagline", "poster_path", "release_date", "runtime_min", "original_language",
        "collection", "companies", F.col("vote_average").alias("tmdb_vote_average"),
        F.col("vote_count").alias("tmdb_vote_count"), F.col("genres").alias("tmdb_genres"))
    cat = (current(table(spark, src, "ml_movie"), "movie_id")
           .join(current(table(spark, src, "ml_link"), "movie_id").select("movie_id", "imdb_id", "tmdb_id"), "movie_id", "left")
           .join(tmdb, "tmdb_id", "left").join(stats, "movie_id", "left").join(tags, "movie_id", "left")
           .fillna({"n_ratings": 0, "n_positive": 0, "n_recent": 0, "n_app": 0, "top_tags": ""})
           .withColumn("bayes_rating", (F.col("n_ratings") * F.coalesce("avg_rating", F.lit(glob)) + F.lit(C * glob))
                       / (F.col("n_ratings") + F.lit(C)))
           .withColumn("poster_url", F.when(F.col("poster_path").isNotNull(), F.concat(F.lit(POSTER_BASE), "poster_path")))
           .withColumn("year", F.coalesce("year", F.year("release_date"))))
    n_cat = write_table(cat, gold, "movie_catalog",
                        comment="CineGraph: danh muc phim MovieLens + TMDB (poster, mo ta) + thong ke + top tag genome")

    # ---- nguoi dung ----
    mlu = (ratings.groupBy("user_id").agg(F.count("*").alias("n_ratings"), F.avg("rating").alias("avg_rating"),
                                         F.min("rated_at").alias("first_ts"), F.max("rated_at").alias("last_ts"))
           .select(F.concat(F.lit("ml:"), F.col("user_id").cast("string")).alias("user_key"),
                   F.lit("movielens").alias("user_source"), "n_ratings", "avg_rating", "first_ts", "last_ts",
                   F.lit(None).cast("int").alias("birth_year"), F.lit(None).cast("string").alias("gender"),
                   F.lit(None).cast("string").alias("favorite_genres"), F.lit(None).cast("string").alias("decades"),
                   F.lit(None).cast("string").alias("ab_group"), F.lit(False).alias("is_simulated")))
    users = mlu
    try:
        au = current(table(spark, src, "app_user"), "user_id")
        ai = spark.table(f"{CATALOG}.{gold}.movie_interaction").where("user_source = 'app'").groupBy("user_key").agg(
            F.count("*").alias("n_ratings"), F.avg("rating").alias("avg_rating"),
            F.min("ts").alias("first_ts"), F.max("ts").alias("last_ts"))
        appu = (au.select(F.concat(F.lit("app:"), F.col("user_id").cast("string")).alias("user_key"),
                          F.lit("app").alias("user_source"), "birth_year", "gender", "favorite_genres", "decades",
                          "ab_group", F.coalesce("is_simulated", F.lit(False)).alias("is_simulated"))
                .join(ai, "user_key", "left").fillna({"n_ratings": 0}))
        users = mlu.unionByName(appu)
    except Exception as e:
        print(f"  chua co nguoi dung app ({type(e).__name__})")
    n_user = write_table(users, gold, "movie_user", partition_by=["user_source"],
                         comment="CineGraph: nguoi dung MovieLens + app (ho so onboarding, khong PII)")

    if export:
        for name, files in (("movie_catalog", 1), ("movie_user", 4), ("movie_interaction", 32)):
            path = f"{export}/gold/{name}/"
            spark.table(f"{CATALOG}.{gold}.{name}").repartition(files).write.mode("overwrite").parquet(path)
            print(f"  xuat {name} -> {path}")
        path = f"{export}/gold/genome_score/"
        table(spark, src, "ml_genome_score").select("movie_id", "tag_id", "relevance").repartition(8) \
            .write.mode("overwrite").parquet(path)
        table(spark, src, "ml_genome_tag").select("tag_id", "tag").coalesce(1) \
            .write.mode("overwrite").parquet(f"{export}/gold/genome_tag/")
    return {"movie_interaction": n_inter, "movie_catalog": n_cat, "movie_user": n_user}
