"""Trung tâm báo cáo (review 12-26 P1.6)."""
import datetime as dt
import io

import pytest

pytest.importorskip("fastapi")

from apps.web import reports as RP  # noqa: E402
from apps.web import workspace as WS  # noqa: E402


def test_image_reports_prefers_md(tmp_path):
    d = tmp_path / "recsys" / "v2" / "reports" / "corebank"
    d.mkdir(parents=True)
    (d / "offline.md").write_text("# a", encoding="utf-8")
    (d / "offline.json").write_text("{}", encoding="utf-8")
    (d / "kge.json").write_text("{}", encoding="utf-8")
    (tmp_path / "recsys" / "v2" / "run.py").write_text("x", encoding="utf-8")      # không phải báo cáo
    items = RP.image_reports(tmp_path)
    assert sorted(i["name"] for i in items) == ["kge.json", "offline.md"]
    assert items[0]["group"] == "corebank" and items[0]["id"].startswith("img:recsys/")


class FakeS3:
    def __init__(self, keys):
        self.keys = keys

    def list_objects_v2(self, Bucket, Prefix, **kw):
        return {"Contents": [{"Key": k, "Size": 10, "LastModified": dt.datetime(2026, 12, 1, tzinfo=dt.timezone.utc)}
                             for k in self.keys if k.startswith(Prefix)], "IsTruncated": False}

    def get_object(self, Bucket, Key):
        return {"Body": io.BytesIO(b"a,b\n1,2\n")}


def test_s3_reports_and_catalog():
    s3 = FakeS3(["_ops/benchmark/2026-11-18/benchmark.md", "_ops/benchmark/2026-11-18/x.parquet",
                 "_ops/cost/ce/ce.csv", "_ops/tables/khong.json"])
    items = RP.s3_reports(s3, "b")
    assert {i["id"] for i in items} == {"s3:_ops/benchmark/2026-11-18/benchmark.md", "s3:_ops/cost/ce/ce.csv"}
    c = RP.catalog(items)
    by = {x["name"]: x["count"] for x in c["categories"]}
    assert by["Benchmark Glue"] == 1 and by["Chi phí (Cost Explorer)"] == 1 and c["total"] == 2


def test_read_only_listed_and_size_cap(tmp_path):
    with pytest.raises(LookupError):
        RP.read(None)
    with pytest.raises(WS.Refused):
        RP.read({"id": "s3:_ops/cost/ce/x.csv", "size": RP.MAX_BYTES + 1})
    assert RP.read({"id": "s3:_ops/cost/ce/x.csv", "size": 8}, FakeS3([]), "b")["text"].startswith("a,b")


def test_policy_prefixes_only():
    p = RP.policy()
    get = next(s for s in p["Statement"] if s["Action"] == "s3:GetObject")
    assert all(any(k in r for k, _ in RP.S3_PREFIXES) for r in get["Resource"])
