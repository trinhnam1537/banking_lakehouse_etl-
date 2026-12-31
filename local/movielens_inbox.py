"""Đưa MovieLens-25M (GroupLens) + metadata TMDB (Kaggle "The Movies Dataset") vào landing/_inbox/ cho các entry s3file.

    python -m local.movielens_inbox --tmdb D:/download/movies_metadata.csv            # tải ml-25m.zip từ GroupLens
    python -m local.movielens_inbox --zip data/movielens/ml-25m.zip --only ratings    # dùng file zip đã tải

Vì sao không dùng httpfile: zip 262 MB vượt MAX_ZIP_BYTES (256 MB) của reader. Theo quy ước của framework, file lớn đi qua
_inbox rồi nạp bằng s3file / src-spark. Spark đọc CSV không bật multiLine và escape khác RFC 4180, nên script
chuyển từng CSV sang parquet. Mọi cột giữ dạng CHUỖI, đúng quy ước tầng raw (silver mới ép kiểu). Script đọc
theo luồng từng khối, nên RAM thấp.

TMDB: file Kaggle có ô mô tả xuống dòng; entry tmdb_movies đọc csv bằng reader Python (module csv xử lý đúng), nên
giữ nguyên file và chỉ nén gzip.
Đích: s3://$RAW_BUCKET/landing/_inbox/movielens/<bảng>/part-*.parquet, landing/_inbox/tmdb/movies_metadata/movies_metadata.csv.gz
Chạy lại thì ghi đè đúng các khoá đó (entry CDC5 đọc cả prefix)."""

from __future__ import annotations

import argparse
import gzip
import io
import os
import pathlib
import shutil
import sys
import tempfile
import zipfile

URL = "https://files.grouplens.org/datasets/movielens/ml-25m.zip"
TABLES = {  # bảng -> member trong zip
    "ratings": "ml-25m/ratings.csv",
    "movies": "ml-25m/movies.csv",
    "links": "ml-25m/links.csv",
    "tags": "ml-25m/tags.csv",
    "genome_tags": "ml-25m/genome-tags.csv",
    "genome_scores": "ml-25m/genome-scores.csv",
}
ROWS_PER_FILE = 5_000_000
PREFIX = "landing/_inbox"


def download(dest: pathlib.Path) -> pathlib.Path:
    """Windows thiếu CA gốc của files.grouplens.org (SEC_E_UNTRUSTED_ROOT) -> dùng kho certifi."""
    import ssl
    import urllib.request

    import certifi

    ctx = ssl.create_default_context(cafile=certifi.where())
    dest.parent.mkdir(parents=True, exist_ok=True)
    with urllib.request.urlopen(URL, context=ctx, timeout=120) as r, open(dest, "wb") as f:
        shutil.copyfileobj(r, f, 1 << 20)
    return dest


def csv_to_parquet(src, out_dir: pathlib.Path) -> list:
    """CSV (luồng byte) -> part-00000.parquet ... ; mọi cột string; trả danh sách file."""
    import pyarrow as pa
    import pyarrow.csv as pc
    import pyarrow.parquet as pq

    reader = pc.open_csv(src, read_options=pc.ReadOptions(block_size=64 << 20),
                         convert_options=pc.ConvertOptions(column_types=None, strings_can_be_null=False,
                                                           auto_dict_encode=False))
    names = reader.schema.names
    schema = pa.schema([(n, pa.string()) for n in names])
    files, writer, rows, part = [], None, 0, 0
    for batch in reader:
        batch = pa.RecordBatch.from_arrays([b.cast(pa.string()) for b in batch.columns], schema=schema)
        if writer is None or rows >= ROWS_PER_FILE:
            if writer:
                writer.close()
            path = out_dir / f"part-{part:05d}.parquet"
            writer, rows, part = pq.ParquetWriter(path, schema, compression="zstd"), 0, part + 1
            files.append(path)
        writer.write_batch(batch)
        rows += batch.num_rows
    if writer:
        writer.close()
    return files


def upload(s3, bucket: str, key_prefix: str, files: list) -> None:
    # Xoá phần cũ trước: lần trước có thể sinh nhiều part hơn (CDC5 đọc cả prefix)
    old = s3.list_objects_v2(Bucket=bucket, Prefix=key_prefix).get("Contents", [])
    for o in old:
        s3.delete_object(Bucket=bucket, Key=o["Key"])
    for f in files:
        s3.upload_file(str(f), bucket, key_prefix + pathlib.Path(f).name)


def main(argv=None) -> int:
    import boto3

    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--zip", help="ml-25m.zip đã tải; không khai thì tải từ GroupLens")
    ap.add_argument("--tmdb", help="movies_metadata.csv (Kaggle The Movies Dataset)")
    ap.add_argument("--only", nargs="*", choices=sorted(TABLES), help="chỉ một số bảng MovieLens")
    ap.add_argument("--skip-movielens", action="store_true")
    ap.add_argument("--bucket", default=os.environ.get("RAW_BUCKET", "fingraph-lakehouse-dev-439024108643"))
    a = ap.parse_args(argv)
    s3 = boto3.client("s3")
    work = pathlib.Path(tempfile.mkdtemp(prefix="movielens-"))
    try:
        if not a.skip_movielens:
            zpath = pathlib.Path(a.zip) if a.zip else download(work / "ml-25m.zip")
            with zipfile.ZipFile(zpath) as z:
                for table in a.only or TABLES:
                    out = work / table
                    out.mkdir()
                    with z.open(TABLES[table]) as src:
                        files = csv_to_parquet(src, out)
                    key = f"{PREFIX}/movielens/{table}/"
                    upload(s3, a.bucket, key, files)
                    print(f"{table}: {len(files)} file -> s3://{a.bucket}/{key}")
                    shutil.rmtree(out)
        if a.tmdb:
            gz = work / "movies_metadata.csv.gz"
            with open(a.tmdb, "rb") as f, gzip.open(gz, "wb") as g:
                shutil.copyfileobj(f, g, 1 << 20)
            key = f"{PREFIX}/tmdb/movies_metadata/"
            upload(s3, a.bucket, key, [gz])
            print(f"tmdb: -> s3://{a.bucket}/{key}")
    finally:
        shutil.rmtree(work, ignore_errors=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
