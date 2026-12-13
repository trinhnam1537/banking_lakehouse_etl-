"""Santander trên máy, không cần AWS: train_ver2.csv -> (silver) -> (pre-train) parquet, dùng ĐÚNG entry silver và transform của Glue.

    python -m local.santander data/santander/train_ver2.csv            # hoặc file .zip tải từ Kaggle
Cần Java 17/21 + pyspark 3.5. Đầu ra ở data/santander/lake/: pretrain, stats, quality (parquet)."""

from __future__ import annotations

import argparse
import os
import pathlib
import sys
import time
import zipfile

REPO = pathlib.Path(__file__).resolve().parents[1]


def spark_session(work: pathlib.Path, memory: str = "6g", cores: str = "4"):
    """Mọi file tạm nằm cạnh dữ liệu (ổ C của máy thường không đủ chỗ cho shuffle)."""
    from pyspark.sql import SparkSession

    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    if os.name == "nt" and os.environ.get("HADOOP_HOME"):   # ghi parquet trên Windows cần hadoop.dll trong PATH
        os.environ["PATH"] = str(pathlib.Path(os.environ["HADOOP_HOME"]) / "bin") + os.pathsep + os.environ["PATH"]
    tmp = work / "_tmp"
    tmp.mkdir(parents=True, exist_ok=True)
    s = (SparkSession.builder.master(f"local[{cores}]").appName("santander-local")
         .config("spark.driver.memory", memory).config("spark.local.dir", str(tmp))
         .config("spark.driver.extraJavaOptions", f"-Djava.io.tmpdir={tmp.as_posix()}")
         .config("spark.sql.session.timeZone", "UTC").config("spark.sql.shuffle.partitions", "32")
         .config("spark.ui.enabled", "false").config("spark.ui.showConsoleProgress", "false").getOrCreate())
    s.sparkContext.setLogLevel("ERROR")
    return s


def check_encoding(csv_path: pathlib.Path) -> None:
    """Entry sourcing khai utf-8: dừng ngay nếu file thật không phải utf-8."""
    with open(csv_path, "rb") as f:
        tail = b""
        while chunk := f.read(1 << 24):
            data = tail + chunk
            cut = data.rfind(b"\n") + 1
            try:
                data[:cut].decode("utf-8")
            except UnicodeDecodeError as e:
                raise SystemExit(f"{csv_path.name} khong phai utf-8 ({e}): sua s3file.encoding trong santander_train.yml")
            tail = data[cut:]


def read_silver(spark, csv_path, min_rows=None):
    """CSV -> DataFrame silver qua silver.transform.build (ép kiểu + cổng chất lượng của entry)."""
    from pyspark.sql import functions as F

    from silver import extract as X
    from silver.config import load_all
    from silver.transform import build

    cfg = load_all(str(REPO / "silver_etl" / "entries"))["santander_customer_month"]
    if min_rows is not None:
        cfg.quality.min_rows = min_rows
    uri = "file:///" + pathlib.Path(csv_path).resolve().as_posix().lstrip("/")
    raw = spark.read.option("header", "true").option("encoding", "utf-8").option("inferSchema", "false").csv(uri)
    src = [c for c in cfg.columns if not c.expr]
    df = raw.select(*[F.col(f"`{c.source_path}`").alias(c.name) for c in src],
                    F.lit("2016-06-01T00:00:00+00:00").alias(X.INGEST_TS), F.lit("2016-06-01").alias(X.INGEST_DATE),
                    F.monotonically_increasing_id().alias(X.ORD))
    out, rep = build(spark, df, cfg, run_id="local", source_label=str(csv_path))
    return out, rep


def main(argv=None) -> int:
    from transforms.pretrain import uc2_next_product_santander as P

    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("csv")
    ap.add_argument("--out", default=str(REPO / "data" / "santander" / "lake"))
    ap.add_argument("--min-rows", type=int, default=None, help="ha nguong so dong cua entry (chi khi chay file tong hop)")
    ap.add_argument("--memory", default="6g")
    a = ap.parse_args(argv)
    src, out = pathlib.Path(a.csv), pathlib.Path(a.out)
    if not src.exists():
        raise SystemExit(f"Khong thay {src}. Cach tai: fingraph-docs/etl/RECSYS-SANTANDER.md muc 2")
    if src.suffix == ".zip":
        with zipfile.ZipFile(src) as z:
            name = next(n for n in z.namelist() if n.endswith(".csv"))
            if not (src.parent / pathlib.Path(name).name).exists():
                z.extract(name, src.parent)
        src = src.parent / name
    t0 = time.time()
    check_encoding(src)
    spark = spark_session(out, a.memory)
    mark = out / "SYNTHETIC"       # recsys không ghi registry / báo cáo chính thức từ dữ liệu giả
    mark.touch() if a.min_rows is not None else mark.unlink(missing_ok=True)
    df, rep = read_silver(spark, src, a.min_rows)
    print(f"silver: {rep.as_dict()} [{time.time() - t0:.0f}s]")

    def save(d, name, by=()):
        uri = "file:///" + (out / name).resolve().as_posix().lstrip("/")
        d.write.mode("overwrite").partitionBy(*by).parquet(uri)
        return spark.read.parquet(uri)

    ds = save(P.build(df), "pretrain", by=["split"])
    ds.groupBy("split").count().show()
    save(P.product_stats(ds).coalesce(1), "stats")
    save(P.quality_stats(ds).coalesce(1), "quality")
    spark.stop()
    print(f"xong -> {out} [{time.time() - t0:.0f}s]\nTiep: $env:SANTANDER_LAKE='{out}'; python -m recsys.v2.run all --domain santander")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
