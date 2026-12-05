"""Script mọi Glue job profile chạy: tải etl.zip đúng release (ghim theo lần chạy) rồi gọi --ETL_MODULE; giữ nhỏ, ổn định, chạy được Python 3.9."""

import importlib
import os
import re
import sys

RELEASE_RE = re.compile(r"^[0-9a-f]{7,40}$")
DEFAULT_PREFIX = "_ops/etl/releases"


def arg(name, argv=None):
    """Đọc `--NAME value` từ tham số Glue (không dùng argparse: phải bỏ qua
    mọi tham số khác của Glue và của code ETL)."""
    argv = sys.argv if argv is None else argv
    flag = "--" + name
    for i, token in enumerate(argv):
        if token == flag and i + 1 < len(argv):
            value = argv[i + 1]
            return None if value in ("", "-") else value
    return None


def resolve_release(argv=None, ssm_client=None):
    release = arg("ETL_RELEASE", argv)
    if not release:
        param = arg("ETL_RELEASE_PARAM", argv)
        if not param:
            raise SystemExit("Thieu --ETL_RELEASE va --ETL_RELEASE_PARAM: khong biet chay ban code nao")
        if ssm_client is None:
            import boto3
            ssm_client = boto3.client("ssm")
        release = ssm_client.get_parameter(Name=param)["Parameter"]["Value"].strip()
        print("ETL_RELEASE tu SSM %s = %s" % (param, release))
    # Phien ban la mot phan cua khoa S3: chi nhan SHA hex, khong cho '../'
    if not RELEASE_RE.match(release):
        raise SystemExit("ETL_RELEASE khong hop le: %r (can commit SHA hex)" % release)
    return release


def fetch(release, argv=None, s3_client=None, tmp_dir="/tmp"):
    bucket = arg("ARTIFACT_BUCKET", argv)
    if not bucket:
        raise SystemExit("Thieu --ARTIFACT_BUCKET")
    prefix = (arg("ETL_ARTIFACT_PREFIX", argv) or DEFAULT_PREFIX).strip("/")
    key = "%s/%s/etl.zip" % (prefix, release)
    local = os.path.join(tmp_dir, "etl-%s.zip" % release)
    if s3_client is None:
        import boto3
        s3_client = boto3.client("s3")
    s3_client.download_file(bucket, key, local)
    print("Code ETL: s3://%s/%s" % (bucket, key))
    return local


def main(argv=None, ssm_client=None, s3_client=None, tmp_dir="/tmp"):
    release = resolve_release(argv, ssm_client)
    local = fetch(release, argv, s3_client, tmp_dir)
    if local not in sys.path:
        sys.path.insert(0, local)
    # Code ETL biết mình đang chạy bản nào (ghi vào log / RUN#)
    os.environ["ETL_RELEASE"] = release

    module_name = arg("ETL_MODULE", argv) or "sourcing.main"
    # transforms.main: job gold-spark / pretrain-spark (PySpark tu viet, khong YAML)
    if not re.match(r"^(sourcing|silver|transforms)\.[a-z_]+$", module_name):
        raise SystemExit("ETL_MODULE khong duoc phep: %r" % module_name)
    module = importlib.import_module(module_name)
    return module.main()


def finish(rc):
    """Kết thúc theo rc; thành công thì return thường vì Glue Spark coi mọi SystemExit (kể cả 0) là FAILED."""
    if rc:
        sys.exit(rc)


if __name__ == "__main__":
    finish(main())
