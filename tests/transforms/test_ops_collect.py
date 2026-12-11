"""Gom số liệu vận hành: nối lần chạy với nhật ký, chỉ số Spark, phân loại chi phí. Phần Spark dùng phiên thật với Iceberg."""

import datetime as dt

import pytest

from tests.silver.conftest import requires_spark
from transforms.ops import collect as C

UTC = dt.timezone.utc
T0 = dt.datetime(2026, 12, 10, 1, 0, tzinfo=UTC)


def glue_run(i="jr_1", job="fingraph-dev-slv-spark", state="SUCCEEDED", args=None, **kw):
    return {"Id": i, "JobName": job, "JobRunState": state, "StartedOn": T0, "CompletedOn": T0 + dt.timedelta(seconds=90),
            "ExecutionTime": 90, "NumberOfWorkers": 2, "WorkerType": "G.1X", "DPUSeconds": 180.0, "MaxCapacity": 2.0,
            "Arguments": args if args is not None else {"--JOB_NAME": "corebank_loan", "--RUN_ID": "r1"}, **kw}


LOG = {"run_key": "RUN#x", "run_id": "r1", "job_name": "corebank_loan", "status": "SUCCESS", "duration_seconds": "52.7",
       "started_at": "2026-12-10T01:00:00+00:00", "ended_at": "2026-12-10T01:01:00+00:00", "metrics": {"rows_out": "284"}}


def rows(runs, logs):
    names = [x.split()[0] for x in C.SCHEMAS["job_run"].split(", ")]
    return [dict(zip(names, r)) for r in C.job_rows(runs, logs)]


def test_lan_chay_glue_noi_voi_nhat_ky_theo_run_id():
    r, = rows([glue_run()], C.log_index([LOG], "silver"))
    assert (r["entry"], r["layer"], r["records"], r["engine"]) == ("corebank_loan", "silver", 284, "glue")
    assert r["dpu_hours"] == pytest.approx(0.05) and r["usd_est"] == pytest.approx(0.022)
    assert r["started_at"] == dt.datetime(2026, 12, 10, 1, 0)           # UTC, không múi giờ


def test_lan_chay_ngoai_glue_van_co_va_khong_dem_doi():
    sink = {**LOG, "run_id": "r2", "job_name": "cards_authorizations", "records_written": "10", "bytes_written": "99"}
    out = rows([glue_run()], {**C.log_index([LOG], "silver"), **C.log_index([sink], "source")})
    assert [(r["run_id"], r["engine"], r["records"]) for r in out] == [("jr_1", "glue", 284), ("r2", "host", 10)]


def test_bo_qua_lan_dang_chay_va_dong_orch():
    assert rows([glue_run(state="RUNNING")], {}) == []
    assert C.log_index([{**LOG, "run_key": "ORCH#r1"}], "silver") == {}


def test_transform_la_ten_job_va_python_shell_tinh_theo_max_capacity():
    r, = rows([glue_run(job="fingraph-dev-onto-spark", args={"--TRANSFORM": "onto.derive"})], {})
    assert (r["entry"], r["layer"], r["records"]) == ("onto.derive", "ontology", None)
    r, = rows([glue_run(job="fingraph-dev-src-shell", DPUSeconds=None, MaxCapacity=0.0625, ExecutionTime=3600)], {})
    assert r["dpu_hours"] == pytest.approx(0.0625)


def test_ten_job_trong_metric_theo_tham_so_job_name():
    assert C.metric_job_name(glue_run()) == "corebank_loan"
    assert C.metric_job_name(glue_run(job="fingraph-dev-gold-spark", args={"--TRANSFORM": "gold.x"})) == "fingraph-dev-gold-spark"


def test_do_min_metric_theo_tuoi():
    now = T0 + dt.timedelta(days=100)
    assert [C.metric_period(now - dt.timedelta(days=d), now) for d in (1, 14, 15, 62, 63)] == [60, 60, 300, 300, 3600]


class CW:
    def __init__(self, values):
        self.values, self.kw = values, None

    def get_metric_data(self, **kw):
        self.kw = kw
        return {"MetricDataResults": [{"Id": q["Id"], "Values": self.values} for q in kw["MetricDataQueries"]]}


def test_chi_so_spark_gop_dung_kieu():
    cw = CW([0.2, 0.4])
    r = dict(zip([x.split()[0] for x in C.SCHEMAS["spark_usage"].split(", ")], C.fetch_usage(cw, glue_run(), T0)))
    assert r["cpu_avg"] == pytest.approx(0.3) and r["cpu_max"] == 0.4 and r["read_gb"] == pytest.approx(0.6e-9) and r["points"] == 2
    assert C.fetch_usage(CW([]), glue_run(), T0) is None               # chạy quá ngắn, CloudWatch không có điểm nào


@pytest.mark.parametrize("service,usage,want", [
    ("3jkxki7g66gt6v02m7pqlqyyx", "APS1-MP:APS1_OutputTokenCount_Global-Units", "Trợ lý AI"),
    ("AmazonEC2", "APS1-SpotUsage:t3.medium", "Máy nguồn (Kafka)"), ("AmazonEC2", "APS1-BoxUsage:t4g.small", "Máy portal"),
    ("AmazonEC2", "APS1-EBS:VolumeUsage.gp3", "Ổ đĩa EC2"), ("AWSGlue", "APS1-ETL-DPU-Hour", "Job Glue"),
    ("AmazonVPC", "APS1-PublicIPv4:InUseAddress", "Mạng"), ("DichVuMoi", "x", "Khác")])
def test_chi_phi_ve_thanh_phan(service, usage, want):
    assert C.component(service, usage) == want


def test_mot_phan_loi_thi_phan_khac_van_ghi_va_job_bao_loi(monkeypatch):
    done = []
    monkeypatch.setattr(C, "collect_jobs", lambda *a: (_ for _ in ()).throw(RuntimeError("hong")))
    monkeypatch.setattr(C, "collect_spark", lambda *a, **k: done.append("spark") or 0)
    monkeypatch.setattr(C, "collect_cost", lambda *a: done.append("cost") or 5)
    reader = type("R", (), {"read": type("P", (), {"parquet": staticmethod(lambda p: p)})})
    with pytest.raises(RuntimeError, match="job_run"):
        C.run(reader, {"CUR_PATH": "s3://x"})
    assert done == ["spark", "cost"]


# ------------------------------------------------------------------ Spark + Iceberg thật

@requires_spark
def test_ghi_iceberg_chay_lai_khong_trung(spark, monkeypatch):
    from transforms.ops import iceberg_maintenance as M

    monkeypatch.setattr(M, "iceberg_tables", lambda *a: ["job_run"])     # SHOW TABLES cua catalog tren dia khong chay tren Windows
    spark.sql("CREATE NAMESPACE IF NOT EXISTS glue_catalog.ops_t")
    for t in ("job_run", "table_health", "cost_daily"):
        spark.sql(f"DROP TABLE IF EXISTS glue_catalog.ops_t.{t}")
    logs = C.log_index([LOG], "silver")
    C.upsert(spark, "ops_t", "job_run", C.job_rows([glue_run(), glue_run("jr_2", args={})], logs))
    C.upsert(spark, "ops_t", "job_run", C.job_rows([glue_run(state="FAILED", ErrorMessage="x")], logs))      # gom lại: cập nhật
    got = {r.run_id: r for r in spark.table("glue_catalog.ops_t.job_run").collect()}
    assert set(got) == {"jr_1", "jr_2"} and got["jr_1"].state == "FAILED" and got["jr_1"].records == 284
    assert got["jr_2"].records is None

    assert C.collect_tables(spark, "ops_t", ["ops_t"]) == 1
    h, = spark.table("glue_catalog.ops_t.table_health").where("table_name = 'job_run'").collect()
    assert h.rows >= 2 and h.data_files >= 1 and h.snapshots >= 2 and h.last_write is not None

    import pyspark.sql.functions as F

    cols = {"line_item_usage_start_date": "2026-12-01 03:00:00", "line_item_product_code": "AWSGlue",
            "line_item_usage_type": "APS1-ETL-DPU-Hour", "line_item_line_item_type": "Usage", "line_item_resource_id": None,
            "line_item_usage_amount": 1.0, "line_item_unblended_cost": 0.44}
    df = spark.createDataFrame([tuple(cols.values())] * 2, ", ".join(
        f"{k} {'double' if 'amount' in k or 'cost' in k else 'string'}" for k in cols))
    df = df.withColumn("line_item_usage_start_date", F.to_timestamp("line_item_usage_start_date"))
    tax = (df.limit(1).withColumn("line_item_usage_type", F.lit(None).cast("string"))      # dòng thuế: không có usage_type
           .withColumn("line_item_line_item_type", F.lit("Tax")).withColumn("line_item_unblended_cost", F.lit(0.1)))

    def no_udf(*a, **k):
        raise AssertionError("worker Glue khong import duoc module transforms: khong dung UDF")

    monkeypatch.setattr(F, "udf", no_udf)
    for _ in range(2):
        assert C.collect_cost(spark, "ops_t", df.unionByName(tax)) == 2
    assert spark.table("glue_catalog.ops_t.cost_daily").where("item_type = 'Tax'").first().cost_usd == pytest.approx(0.1)
    c, = spark.table("glue_catalog.ops_t.cost_daily").where("item_type = 'Usage'").collect()
    assert (str(c.usage_date), c.component, c.resource_id) == ("2026-12-01", "Job Glue", "") and c.cost_usd == pytest.approx(0.88)
