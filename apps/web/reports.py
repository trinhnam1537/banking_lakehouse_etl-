"""Trung tâm báo cáo (review 12-26 P1.6): gom báo cáo đang nằm rải rác về một chỗ, theo loại.

  Trong image (đã commit, sinh bởi lệnh đánh giá):  recsys/**/reports/**  (mô hình gợi ý: offline, công bằng, drift, KGE...)
  Trên S3 (do job / script ghi):                    _ops/recsys/runs/   vòng gợi ý hằng tuần (retrain, drift, rollback)
                                                    _ops/benchmark/     benchmark Glue
                                                    _ops/cost/ce/       báo cáo Cost Explorer
                                                    _ops/backfill/      nhật ký + mốc rollback của backfill

Đọc chỉ trả file có trong danh sách (mã = nguồn + đường dẫn), tối đa 1 MB, kiểu văn bản (md, json, csv).
"""
from __future__ import annotations

import pathlib
from typing import Any, Dict, List, Optional, Tuple

from apps.portal import data as D
from apps.web import workspace as WS

ROOT = pathlib.Path(__file__).resolve().parents[2]
EXT = (".md", ".json", ".csv")
MAX_BYTES = 1_000_000
IMAGE_DIRS: Tuple[Tuple[str, str], ...] = (("recsys", "Mô hình gợi ý"),)
S3_PREFIXES: Tuple[Tuple[str, str], ...] = (
    ("_ops/recsys/runs/", "Vòng gợi ý hằng tuần"),
    ("_ops/benchmark/", "Benchmark Glue"),
    ("_ops/cost/ce/", "Chi phí (Cost Explorer)"),
    ("_ops/backfill/", "Backfill"),
)
CATEGORIES = [c for _, c in IMAGE_DIRS] + [c for _, c in S3_PREFIXES]


def policy(prefix: str = D.PREFIX) -> Dict[str, Any]:
    p = WS.read_policy(prefix)
    keys = [k for k, _ in S3_PREFIXES]
    p["Statement"] += [
        {"Effect": "Allow", "Action": "s3:ListBucket", "Resource": f"arn:aws:s3:::fingraph-lakehouse-{D.ENV}-*",
         "Condition": {"StringLike": {"s3:prefix": [f"{k}*" for k in keys]}}},
        {"Effect": "Allow", "Action": "s3:GetObject", "Resource": [f"arn:aws:s3:::fingraph-lakehouse-{D.ENV}-*/{k}*" for k in keys]},
    ]
    return p


def session(aws: WS.Aws):
    return aws.sessions.scoped("ws-reports", policy(), "fingraph-web-reports")


def _kind(name: str) -> str:
    return name.rsplit(".", 1)[-1].lower()


def image_reports(root: pathlib.Path = ROOT) -> List[Dict[str, Any]]:
    """Báo cáo trong image: file trong thư mục reports/ dưới recsys. Có bản .md thì ẩn .json cùng tên (md là bản đọc được)."""
    out = []
    for d, cat in IMAGE_DIRS:
        base = root / d
        if not base.is_dir():
            continue
        files = [p for p in base.rglob("*") if p.is_file() and p.suffix in EXT and "reports" in p.relative_to(base).parts]
        mds = {p.with_suffix("") for p in files if p.suffix == ".md"}
        for p in files:
            if p.suffix == ".json" and p.with_suffix("") in mds:
                continue
            rel = p.relative_to(root).as_posix()
            st = p.stat()
            group = "/".join(x for x in p.parent.relative_to(base).parts if x not in ("reports", "v2"))
            out.append({"id": f"img:{rel}", "category": cat, "name": p.name, "group": group,
                        "source": "image", "size": st.st_size, "modified": None, "kind": _kind(p.name)})
    return out


def s3_reports(s3, bucket: str) -> List[Dict[str, Any]]:
    out = []
    for prefix, cat in S3_PREFIXES:
        kw = {"Bucket": bucket, "Prefix": prefix}
        while True:
            r = s3.list_objects_v2(**kw)
            for o in r.get("Contents", []):
                k = o["Key"]
                if k.endswith(EXT):
                    rest = k[len(prefix):]
                    out.append({"id": f"s3:{k}", "category": cat, "name": rest.rsplit("/", 1)[-1],
                                "group": rest.rsplit("/", 1)[0] if "/" in rest else "", "source": "s3", "size": o.get("Size"),
                                "modified": o["LastModified"].isoformat(timespec="seconds") if o.get("LastModified") else None,
                                "kind": _kind(k)})
            if not r.get("IsTruncated"):
                break
            kw["ContinuationToken"] = r["NextContinuationToken"]
    return out


def catalog(items: List[Dict[str, Any]]) -> Dict[str, Any]:
    """Thuần. Nhóm theo loại, mới trước (S3 theo thời điểm sửa, image theo tên)."""
    by: Dict[str, List[Dict[str, Any]]] = {c: [] for c in CATEGORIES}
    for it in items:
        by.setdefault(it["category"], []).append(it)
    for v in by.values():
        v.sort(key=lambda i: (str(i.get("modified") or ""), i["group"], i["name"]), reverse=True)
    return {"categories": [{"name": c, "count": len(v), "items": v} for c, v in by.items()], "total": len(items)}


def read(item: Optional[Dict[str, Any]], s3=None, bucket: str = "", root: pathlib.Path = ROOT) -> Dict[str, Any]:
    """item lấy từ danh sách (không tin mã người dùng gửi): đọc nội dung văn bản."""
    if not item:
        raise LookupError("Không có báo cáo này.")
    if (item.get("size") or 0) > MAX_BYTES:
        raise WS.Refused(f"Báo cáo lớn hơn {MAX_BYTES // 1_000_000} MB: tải từ S3 / repo.")
    src, path = item["id"].split(":", 1)
    if src == "img":
        body = (root / path).read_bytes()
    else:
        body = s3.get_object(Bucket=bucket, Key=path)["Body"].read(MAX_BYTES + 1)
    return {**item, "text": body[:MAX_BYTES].decode("utf-8", errors="replace")}
