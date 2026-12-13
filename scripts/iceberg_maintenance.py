"""Chạy bảo trì Iceberg cho mọi tầng (persona DE), đo Athena trước / sau, ghi fingraph-docs/etl/iceberg-maintenance.md.

    python scripts/iceberg_maintenance.py [--dry-run] [--layers silver,gold,pretrain,onto] [--collect gold=jr_...]
"""

from __future__ import annotations

import argparse
import json
import os
import pathlib
import sys
import time

ROOT = pathlib.Path(__file__).resolve().parents[1]
def docs_dir() -> pathlib.Path:
    """Repo tai lieu fingraph-docs (thu muc etl/): bien FINGRAPH_DOCS, mac dinh nam canh repo code."""
    base = os.environ.get("FINGRAPH_DOCS") or str(ROOT.parent / "fingraph-docs")
    return pathlib.Path(base) / "etl"

SILVER_DBS = ["silver_corebank", "silver_cards", "silver_berka", "silver_aml", "silver_paysim", "silver_bank_marketing",
              "silver_mbd", "silver_fx", "silver_opensanctions"]
JOBS = {
    "silver": ("fingraph-dev-slv-spark", {"--MODE": "maintain", "--DATABASES": ",".join(SILVER_DBS),
                                          "--JOB_NAME": "maintenance"}),
    "gold": ("fingraph-dev-gold-spark", {"--TRANSFORM": "gold.iceberg_maintenance"}),
    "pretrain": ("fingraph-dev-pretrain-spark", {"--TRANSFORM": "pretrain.iceberg_maintenance"}),
    "onto": ("fingraph-dev-onto-spark", {"--TRANSFORM": "onto.iceberg_maintenance"}),
}
# Câu Athena cố định để đo trước / sau: bảng nhiều file nhỏ (kafka-sink), bảng lớn nhất của KG, bảng publish DELETE + INSERT
QUERIES = {
    "card_authorization": "SELECT category, count(*) AS n, sum(amount) AS s FROM silver_cards.card_authorization GROUP BY 1",
    "triple": "SELECT predicate, count(*) AS n FROM track_a_onto.triple GROUP BY 1",
    "reco_topk": "SELECT product, count(*) AS n, avg(p_calibrated) AS p FROM track_a_gold.reco_topk GROUP BY 1",
}
SUM_KEYS = ("rows", "data_files", "delete_files", "snapshots", "data_mb")


def _records(lines):
    """Bản ghi '[maint] {...}': dòng dài bị CloudWatch tách thành nhiều sự kiện nên ghép lại rồi giải mã."""
    dec = json.JSONDecoder()
    text = "".join(lines)
    tables, i = [], 0
    while True:
        i = text.find("[maint] ", i)
        if i < 0:
            break
        j = i + len("[maint] ")
        is_total = text.startswith("TONG ", j)
        j = text.find("{", j)
        try:
            obj, i = dec.raw_decode(text, j)
            if not is_total:
                tables.append(obj)
        except ValueError:
            i = j + 1
    return tables


def summarize(tables) -> dict:
    """Tổng của tầng tính từ dòng từng bảng (không dựa vào dòng TONG, có thể mất khi log bị cắt)."""
    done = [t for t in tables if "after" in t]
    s = {"tables": len(tables), "maintained": len(done), "skipped": sum("skipped" in t for t in tables),
         "failed_steps": sum(not x["ok"] for t in done for x in t.get("steps", []))}
    for k in SUM_KEYS:
        b = sum(t["before"].get(k, 0) for t in done)
        a = sum(t["after"].get(k, 0) for t in done)
        s[k] = [round(b, 1), round(a, 1)] if k == "data_mb" else [b, a]
    s["rows_match"] = all(t["before"].get("rows") == t["after"].get("rows") for t in done)
    return s


def athena_bench(session, workgroup: str = "fingraph-dev-data-engineer") -> dict:
    ath = session.client("athena")
    out = {}
    for name, sql in QUERIES.items():
        qid = ath.start_query_execution(QueryString=sql, WorkGroup=workgroup)["QueryExecutionId"]
        while True:
            q = ath.get_query_execution(QueryExecutionId=qid)["QueryExecution"]
            if q["Status"]["State"] in ("SUCCEEDED", "FAILED", "CANCELLED"):
                break
            time.sleep(1)
        st = q.get("Statistics", {})
        out[name] = {"state": q["Status"]["State"], "engine_ms": st.get("EngineExecutionTimeInMillis"),
                     "scanned_mb": round(st.get("DataScannedInBytes", 0) / 2**20, 2)}
    return out


def run(layers, dry_run: bool, profile: str = "fg-de-mcp", collect=None) -> dict:
    import boto3

    s = boto3.Session(profile_name=profile, region_name="ap-southeast-1")
    glue, logs = s.client("glue"), s.client("logs")
    res = {"athena_before": None if collect else athena_bench(s), "layers": {}}
    runs = dict(collect or {})
    for layer in ([] if collect else layers):
        job, args = JOBS[layer]
        args = {**args, **({"--DRY_RUN": "true"} if dry_run else {})}
        runs[layer] = (job, glue.start_job_run(JobName=job, Arguments=args, Timeout=120)["JobRunId"])
        print(f"  {layer}: {job} {runs[layer][1]}")
    for layer, (job, rid) in runs.items():
        while True:
            r = glue.get_job_run(JobName=job, RunId=rid)["JobRun"]
            if r["JobRunState"] not in ("STARTING", "RUNNING", "WAITING", "STOPPING"):
                break
            time.sleep(20)
        lines, kw = [], {"logGroupName": "/aws-glue/jobs/output", "logStreamNames": [rid]}
        while True:
            try:
                page = logs.filter_log_events(**kw)
            except logs.exceptions.ResourceNotFoundException:
                break
            lines += [e["message"] for e in page.get("events", [])]
            if "nextToken" not in page:
                break
            kw["nextToken"] = page["nextToken"]
        tables = _records(lines)
        summ = summarize(tables)
        state = r["JobRunState"]
        if state == "SUCCEEDED" and (not tables or (not dry_run and not summ["maintained"])):
            state = "FAILED (khong co bang nao)"
        res["layers"][layer] = {"job": job, "run": rid, "state": state, "seconds": r.get("ExecutionTime"),
                                "summary": summ, "tables": tables, "error": r.get("ErrorMessage", "")[:300]}
        print(f"  {layer}: {state} {r.get('ExecutionTime')} s; bang {summ['maintained']}/{summ['tables']}, "
              f"dong khop {summ['rows_match']}, buoc loi {summ['failed_steps']}")
    res["athena_after"] = None if collect else athena_bench(s)
    return res


def to_md(res: dict, dry_run: bool) -> str:
    L = [f"# Bảo trì Iceberg ({time.strftime('%Y-%m-%d')}){' (chỉ đo, DRY_RUN)' if dry_run else ''}", "",
         "Sinh bởi `python scripts/iceberg_maintenance.py`. Mỗi bảng: rewrite_data_files → rewrite_position_delete_files "
         "→ expire_snapshots (giữ 7 ngày, tối thiểu 5 bản) → remove_orphan_files (cũ hơn 3 ngày); số dòng phải khớp trước "
         "/ sau. Code: `transforms/ops/iceberg_maintenance.py`.", "",
         "| Tầng | Trạng thái | Bảng | Số dòng trước → sau | File dữ liệu | Delete file | Snapshot | MB | Bước lỗi | Thời gian |",
         "|---|---|---:|---|---|---|---|---|---:|---:|"]
    for layer, r in res["layers"].items():
        s = r["summary"]
        f = lambda k: f"{s[k][0]:,} → {s[k][1]:,}"  # noqa: E731
        rows = f("rows") + (" (khớp)" if s["rows_match"] else " **(LỆCH)**")
        L.append(f"| {layer} | {r['state']} | {s['maintained']}/{s['tables']} | {rows} | {f('data_files')} | "
                 f"{f('delete_files')} | {f('snapshots')} | {f('data_mb')} | {s['failed_steps']} | {r['seconds']} s |")
    if res.get("athena_before") and res.get("athena_after"):
        L += ["", "## Truy vấn Athena trước / sau (workgroup data engineer, một lần chạy mỗi câu)", "",
              "| Câu | Thời gian engine trước → sau (ms) | Dữ liệu quét trước → sau (MB) |", "|---|---|---|"]
        for k in QUERIES:
            b, a = res["athena_before"][k], res["athena_after"][k]
            L.append(f"| `{k}` | {b['engine_ms']} → {a['engine_ms']} | {b['scanned_mb']} → {a['scanned_mb']} |")
        L += ["", "Một lần chạy mỗi câu nên thời gian dao động theo tải Athena; lượng quét là chỉ số ổn định hơn. Nếu bảo "
              "trì đã chạy gần đây, chênh lệch nhỏ là kỳ vọng."]
    L += ["", "## Bảng thay đổi nhiều nhất (số file dữ liệu)", "", "| Bảng | Số dòng | File trước → sau | Cỡ file TB MB | Snapshot |",
          "|---|---:|---|---|---|"]
    rows = [t for r in res["layers"].values() for t in r["tables"] if "after" in t]
    rows.sort(key=lambda t: t["before"]["data_files"] - t["after"]["data_files"], reverse=True)
    for t in rows[:15]:
        b, a = t["before"], t["after"]
        L.append(f"| `{t['table']}` | {b.get('rows', 0):,} | {b['data_files']:,} → {a['data_files']:,} | "
                 f"{b['avg_file_mb']} → {a['avg_file_mb']} | {b['snapshots']} → {a['snapshots']} |")
    L += ["", "## Đánh đổi có chủ ý: `silver_cards.card_authorization`", "",
          "Bảng chia partition **theo ngày** và mỗi ngày rất ít dữ liệu, nên sau compaction file vẫn chỉ khoảng 0,3 MB: "
          "`rewrite_data_files` không gộp file qua ranh giới partition. Đổi sang `months(txn_date)` là partition evolution "
          "trên bảng đang có kafka-sink ghi mỗi 5 phút. Rủi ro (lần ghi đồng thời, câu truy vấn theo ngày đang dùng) không "
          "đáng trước hạn báo cáo, nên giữ nguyên và ghi là giới hạn đã biết. Với khối lượng thật (hàng triệu giao dịch / "
          "ngày), partition ngày lại là lựa chọn đúng."]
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
    (docs_dir() / "iceberg-maintenance.json").write_text(json.dumps(res, ensure_ascii=False, indent=1, default=str),
                                                            encoding="utf-8")
    (docs_dir() / "iceberg-maintenance.md").write_text(to_md(res, a.dry_run), encoding="utf-8")
    print(f"  bao cao {docs_dir() / 'iceberg-maintenance.md'}")
    bad = [k for k, r in res["layers"].items() if r["state"] != "SUCCEEDED" or not r["summary"]["rows_match"]]
    return 1 if bad else 0


if __name__ == "__main__":
    raise SystemExit(main())
