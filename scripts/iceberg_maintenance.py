"""Chạy bảo trì Iceberg cho mọi tầng và lập báo cáo trước / sau (persona data engineer).

    python scripts/iceberg_maintenance.py [--dry-run] [--layers silver,gold,pretrain,onto]

Kích 4 lần chạy Glue (mỗi tầng một job, đúng role ghi tầng đó), chờ xong, đọc dòng "[maint] ..." trong log driver
(/aws-glue/jobs/output) và ghi docs/iceberg-maintenance.md. Lịch hằng tuần: Glue trigger trong repo hạ tầng.
"""

from __future__ import annotations

import argparse
import json
import pathlib
import sys
import time

ROOT = pathlib.Path(__file__).resolve().parents[1]
SILVER_DBS = ["silver_corebank", "silver_cards", "silver_berka", "silver_aml", "silver_paysim", "silver_bank_marketing",
              "silver_mbd", "silver_fx", "silver_opensanctions"]
JOBS = {
    "silver": ("fingraph-dev-slv-spark", {"--MODE": "maintain", "--DATABASES": ",".join(SILVER_DBS),
                                          "--JOB_NAME": "maintenance"}),
    "gold": ("fingraph-dev-gold-spark", {"--TRANSFORM": "gold.iceberg_maintenance"}),
    "pretrain": ("fingraph-dev-pretrain-spark", {"--TRANSFORM": "pretrain.iceberg_maintenance"}),
    "onto": ("fingraph-dev-onto-spark", {"--TRANSFORM": "onto.iceberg_maintenance"}),
}


def _records(lines):
    """Bản ghi '[maint] {...}' / '[maint] TONG {...}'. Dòng dài bị CloudWatch tách thành nhiều sự kiện, nên ghép
    các sự kiện liên tiếp rồi giải mã từ mỗi dấu mốc; bản ghi hỏng thì bỏ qua (không làm hỏng cả báo cáo)."""
    dec = json.JSONDecoder()
    text = "".join(lines)
    tables, total = [], []
    i = 0
    while True:
        i = text.find("[maint] ", i)
        if i < 0:
            break
        j = i + len("[maint] ")
        is_total = text.startswith("TONG ", j)
        j = text.find("{", j)
        try:
            obj, end = dec.raw_decode(text, j)
            (total if is_total else tables).append(obj)
            i = end
        except ValueError:
            i = j + 1
    return tables, total


def run(layers, dry_run: bool, profile: str = "fg-de-mcp", collect=None) -> dict:
    import boto3

    s = boto3.Session(profile_name=profile, region_name="ap-southeast-1")
    glue, logs = s.client("glue"), s.client("logs")
    runs = dict(collect or {})
    for layer in ([] if collect else layers):
        job, args = JOBS[layer]
        args = {**args, **({"--DRY_RUN": "true"} if dry_run else {})}
        runs[layer] = (job, glue.start_job_run(JobName=job, Arguments=args, Timeout=120)["JobRunId"])
        print(f"  {layer}: {job} {runs[layer][1]}")
    out = {}
    for layer, (job, rid) in runs.items():
        while True:
            r = glue.get_job_run(JobName=job, RunId=rid)["JobRun"]
            if r["JobRunState"] not in ("STARTING", "RUNNING", "WAITING", "STOPPING"):
                break
            time.sleep(20)
        lines = []
        kw = {"logGroupName": "/aws-glue/jobs/output", "logStreamNames": [rid], "filterPattern": '"[maint]"'}
        while True:
            try:
                page = logs.filter_log_events(**kw)
            except logs.exceptions.ResourceNotFoundException:
                break
            lines += [e["message"] for e in page.get("events", [])]
            if "nextToken" not in page:
                break
            kw["nextToken"] = page["nextToken"]
        tables, total = _records(lines)
        out[layer] = {"job": job, "run": rid, "state": r["JobRunState"], "seconds": r.get("ExecutionTime"),
                      "dpu_hours": round(r.get("DPUSeconds", 0) / 3600, 3) if r.get("DPUSeconds") else None,
                      "summary": total[-1] if total else None, "tables": tables,
                      "error": r.get("ErrorMessage", "")[:300]}
        print(f"  {layer}: {r['JobRunState']} {r.get('ExecutionTime')} s; {out[layer]['summary']}")
    return out


def to_md(res: dict, dry_run: bool) -> str:
    L = [f"# Bảo trì Iceberg ({time.strftime('%Y-%m-%d')}){' (chỉ đo, DRY_RUN)' if dry_run else ''}", "",
         "Sinh bởi `python scripts/iceberg_maintenance.py`. Mỗi bảng: rewrite_data_files → rewrite_position_delete_files "
         "→ expire_snapshots (giữ 7 ngày, tối thiểu 5 bản) → remove_orphan_files (cũ hơn 3 ngày). Code: "
         "`transforms/ops/iceberg_maintenance.py`.", "",
         "| Tầng | Trạng thái | Bảng | File dữ liệu trước → sau | Delete file | Snapshot | Dung lượng MB | Bước lỗi | Thời gian |",
         "|---|---|---:|---|---|---|---|---:|---:|"]
    for layer, r in res.items():
        s = r["summary"] or {}
        f = lambda k: f"{s[k][0]:,} → {s[k][1]:,}" if s.get(k) else "-"  # noqa: E731
        L.append(f"| {layer} | {r['state']} | {s.get('maintained', '-')} | {f('data_files')} | {f('delete_files')} | "
                 f"{f('snapshots')} | {f('data_mb')} | {s.get('failed_steps', '-')} | {r['seconds']} s |")
    L += ["", "## Bảng thay đổi nhiều nhất (số file dữ liệu)", "", "| Bảng | File trước → sau | Cỡ file TB MB | Snapshot |",
          "|---|---|---|---|"]
    rows = [t for r in res.values() for t in r["tables"] if "after" in t]
    rows.sort(key=lambda t: t["before"]["data_files"] - t["after"]["data_files"], reverse=True)
    for t in rows[:15]:
        b, a = t["before"], t["after"]
        L.append(f"| `{t['table']}` | {b['data_files']:,} → {a['data_files']:,} | {b['avg_file_mb']} → {a['avg_file_mb']} | "
                 f"{b['snapshots']} → {a['snapshots']} |")
    bad = [(t["table"], s["step"], s.get("error", "")) for t in rows for s in t.get("steps", []) if not s["ok"]]
    if bad:
        L += ["", "## Bước lỗi", ""] + [f"- `{a}` {b}: {c}" for a, b, c in bad[:20]]
    return "\n".join(L) + "\n"


def main(argv=None) -> int:
    sys.stdout.reconfigure(encoding="utf-8")
    ap = argparse.ArgumentParser()
    ap.add_argument("--layers", default="silver,gold,pretrain,onto")
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--profile", default="fg-de-mcp")
    ap.add_argument("--collect", default="", help="doc lai log lan chay da xong: silver=jr_..,gold=jr_..")
    a = ap.parse_args(argv)
    col = {k: (JOBS[k][0], v) for k, v in (x.split("=", 1) for x in a.collect.split(",") if x)}
    res = run([x for x in a.layers.split(",") if x], a.dry_run, a.profile, collect=col)
    (ROOT / "docs" / "iceberg-maintenance.json").write_text(json.dumps(res, ensure_ascii=False, indent=1, default=str),
                                                            encoding="utf-8")
    (ROOT / "docs" / "iceberg-maintenance.md").write_text(to_md(res, a.dry_run), encoding="utf-8")
    print(f"  bao cao {ROOT / 'docs' / 'iceberg-maintenance.md'}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
