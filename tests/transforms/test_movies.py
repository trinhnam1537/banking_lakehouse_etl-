"""CineGraph: tín hiệu app quy về thang rating (dislike thắng, rating tự chấm giữ nguyên); chia train/valid/test theo thời gian."""

from __future__ import annotations

import datetime as dt

from tests.silver.conftest import requires_spark

from transforms.gold import movies as G
from transforms.pretrain import movies as P


def test_export_base_tu_serving_export():
    assert G.export_base({"SERVING_EXPORT": "s3://b/serving/realtime"}) == "s3://b/serving/cinegraph"
    assert G.export_base({"CINE_EXPORT": "s3://b/x/cinegraph/"}) == "s3://b/x/cinegraph"
    assert G.export_base({}) == ""


@requires_spark
def test_tin_hieu_app(spark):
    from pyspark.sql import functions as F

    t = dt.datetime(2027, 1, 1, 10)
    ev = spark.createDataFrame([
        (1, 1, 10, "open_detail", t), (2, 1, 10, "play_click", t),       # user 1 phim 10: play_click -> 4.5
        (3, 1, 11, "open_detail", t),                                    # chi mo chi tiet -> 3.5, khong duong
        (4, 1, 12, "play_click", t), (5, 2, 10, "impression", t),        # impression bi bo
    ], "event_id long, user_id long, movie_id int, event_type string, occurred_at timestamp")
    fb = spark.createDataFrame([
        (1, 12, "like", -1.0, t),        # dislike thang play_click
        (2, 10, "rating", 3.0, t),       # rating tu cham giu nguyen
        (2, 13, "like", 1.0, t),
        (2, 14, "like", 0.0, t),         # bo like -> khong co tin hieu
    ], "user_id long, movie_id int, kind string, value double, source_updated_at timestamp")
    out = {(r.user_key, r.movie_id): (r.rating, r.event_kind)
           for r in G.app_interactions(F, ev, fb).collect()}
    assert out == {
        ("app:1", 10): (4.5, "app_play_click"),
        ("app:1", 11): (3.5, "app_open_detail"),
        ("app:1", 12): (1.0, "app_dislike"),
        ("app:2", 10): (3.0, "app_rate"),
        ("app:2", 13): (4.5, "app_like"),
    }


@requires_spark
def test_chia_theo_thoi_gian(spark):
    from pyspark.sql import functions as F

    rows = [("ml:1", "movielens", dt.datetime(2018, 1, 1)), ("ml:1", "movielens", dt.datetime(2019, 1, 1)),
            ("ml:2", "movielens", dt.datetime(2019, 8, 1)), ("app:1", "app", dt.datetime(2027, 1, 1))]
    df = spark.createDataFrame(rows, "user_key string, user_source string, ts timestamp")
    got = [r.split for r in P.build(F, df, "2018-11-21", "2019-05-21").orderBy("ts").collect()]
    assert got == ["train", "valid", "test", "train"]


def test_lui_thang_kep_ngay_cuoi():
    assert P.months_before(dt.datetime(2019, 11, 21), 6) == "2019-05-21"
    assert P.months_before(dt.datetime(2019, 11, 21), 12) == "2018-11-21"
    assert P.months_before(dt.datetime(2020, 12, 31), 6) == "2020-06-30"
    assert P.months_before(dt.datetime(2020, 3, 31), 1) == "2020-02-29"


@requires_spark
def test_bo_nguoi_dung_gia(spark):
    from pyspark.sql import functions as F

    app = spark.createDataFrame([("app:1", 10), ("app:2", 10), ("app:3", 10)], "user_key string, movie_id int")
    users = spark.createDataFrame([(1, False), (2, True)], "user_id long, is_simulated boolean")
    # app:2 la nguoi dung gia, app:3 chua co trong app_user -> ca hai bi bo
    assert [r.user_key for r in G.drop_simulated(F, app, users).collect()] == ["app:1"]
