"""Đo thời gian phản hồi truy vấn (Reco API, DynamoDB, Athena) và so cấu hình Glue từ lịch sử chạy -> fingraph-docs/etl/PERF.md.

Chỉ đọc: không ghi dữ liệu, không chạy job Glue. Athena quét vài MB mỗi câu.
    python scripts/perf_bench.py --profile fg-de-mcp --runs 30 --athena-runs 8
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import math
import os
import pathlib
import statistics
import sys
import time
from collections import defaultdict
from typing import Callable, Dict, List

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))


def docs_dir() -> pathlib.Path:
    """Repo tai lieu fingraph-docs (thu muc etl/): bien FINGRAPH_DOCS, mac dinh nam canh repo code."""
    base = os.environ.get("FINGRAPH_DOCS") or str(ROOT.parent / "fingraph-docs")
    return pathlib.Path(base) / "etl"

REGION = "ap-southeast-1"
SERVING_TABLE = "fingraph-dev-reco-serving"
GLUE_USD_PER_DPU_HOUR = 0.44
DPU = {"G.1X": 1, "G.2X": 2, "G.4X": 4, "G.8X": 8, "Standard": 1, "G.025X": 0.25}

# Câu Athena đại diện cho từng kiểu truy cập; {cid} thay bằng mã khách mẫu
ATHENA = {
    "point_reco": ("Tra gợi ý 1 khách (Iceberg, gold)",
                   "SELECT product, p_calibrated FROM track_a_gold.reco_topk WHERE client_id = '{cid}'"),
    "point_customer360": ("Hồ sơ 360 một khách trên đồ thị (entity + triple)",
                          "SELECT t.predicate_iri, count(*) n FROM track_a_onto.entity e "
                          "JOIN track_a_onto.triple t ON t.subject_uid = e.uid "
                          "WHERE e.source_system = 'corebank' AND e.natural_key = 'client_id={cid}' GROUP BY 1"),
    "graph_2hop": ("Đồ thị 2 bước: vụ rửa tiền → tài khoản → chủ sở hữu",
                   "SELECT a.label case_label, o.object_uid owner FROM track_a_onto.entity a "
                   "JOIN track_a_onto.triple i ON i.object_uid = a.uid AND i.predicate_iri = 'fin:involvedIn' "
                   "JOIN track_a_onto.triple o ON o.subject_uid = i.subject_uid AND o.predicate_iri = 'fin:isHeldBy' "
                   "WHERE a.class_iri = 'fin:LaunderingAttempt' AND a.natural_key = 'attempt_id=HI-Medium-01062'"),
    # Tránh câu Athena trả lời bằng metadata Iceberg (count(*) theo cột phân vùng quét ~0 MB): buộc đọc cột dữ liệu
    "agg_graph": ("Tổng hợp toàn đồ thị: số đỉnh nguồn khác nhau theo quan hệ (8,4 triệu cạnh)",
                  "SELECT predicate_iri, approx_distinct(subject_uid) FROM track_a_onto.triple GROUP BY 1"),
    "agg_santander": ("Tổng hợp bảng lớn: Santander theo tháng × phân khúc (13,6 triệu dòng)",
                      "SELECT month, segment, count(*), avg(household_income), approx_distinct(client_id) "
                      "FROM track_a_pretrain.uc2_next_product_santander GROUP BY 1, 2"),
}


def pct(xs: List[float], p: float) -> float:
    """Phân vị theo hạng gần nhất (nearest-rank), không nội suy: với ít mẫu vẫn là một giá trị đo được thật."""
    s = sorted(xs)
    return s[max(0, math.ceil(p / 100 * len(s)) - 1)]


def summarize(name: str, xs: List[float], extra: Dict | None = None) -> Dict:
    r = {"name": name, "n": len(xs), "p50_ms": round(pct(xs, 50), 1), "p95_ms": round(pct(xs, 95), 1),
         "max_ms": round(max(xs), 1), "mean_ms": round(statistics.mean(xs), 1)}
    r.update(extra or {})
    print(f"  {name}: n={r['n']} p50={r['p50_ms']} ms p95={r['p95_ms']} ms max={r['max_ms']} ms")
    return r


def timed(fn: Callable, runs: int, warmup: int = 1) -> List[float]:
    for _ in range(warmup):
        fn()
    out = []
    for _ in range(runs):
        t = time.perf_counter()
        fn()
        out.append((time.perf_counter() - t) * 1000)
    return out


def bench_reco_api(session, url: str, cids: List[str], runs: int) -> List[Dict]:
    from recsys.v2.api_client import RecoAPI

    api = RecoAPI(url=url, profile=None)
    api.session = session
    first_ms = None
    t = time.perf_counter()
    code, _, _ = api.call("GET", f"/v1/recommendations/{cids[0]}")
    first_ms = (time.perf_counter() - t) * 1000
    if code != 200:
        raise RuntimeError(f"Reco API tra {code}")
    i = iter(range(10 ** 9))
    xs = timed(lambda: api.call("GET", f"/v1/recommendations/{cids[next(i) % len(cids)]}"), runs, warmup=0)
    return [summarize("Reco API (Lambda URL + DynamoDB), máy cá nhân → AWS", xs,
                      {"kind": "lookup", "first_call_ms": round(first_ms, 1)})]


def bench_dynamodb(session, cids: List[str], runs: int) -> List[Dict]:
    t = session.resource("dynamodb", region_name=REGION).Table(SERVING_TABLE)
    i = iter(range(10 ** 9))
    xs = timed(lambda: t.get_item(Key={"client_id": cids[next(i) % len(cids)]}), runs)
    return [summarize("DynamoDB GetItem, máy cá nhân → AWS", xs, {"kind": "lookup"})]


def bench_athena(session, workgroup: str, cid: str, runs: int, only: List[str] | None) -> List[Dict]:
    ath = session.client("athena", region_name=REGION)
    res = []
    for key, (label, sql) in ATHENA.items():
        if only and key not in only:
            continue
        total, engine, queue, scanned = [], [], [], []
        for k in range(runs + 1):  # lần đầu làm nóng, không tính
            t = time.perf_counter()
            qid = ath.start_query_execution(QueryString=sql.format(cid=cid), WorkGroup=workgroup)["QueryExecutionId"]
            while True:
                q = ath.get_query_execution(QueryExecutionId=qid)["QueryExecution"]
                if q["Status"]["State"] in ("SUCCEEDED", "FAILED", "CANCELLED"):
                    break
                time.sleep(0.2)
            wall = (time.perf_counter() - t) * 1000
            if q["Status"]["State"] != "SUCCEEDED":
                raise RuntimeError(f"{key}: {q['Status'].get('StateChangeReason')}")
            if k == 0:
                continue
            st = q["Statistics"]
            total.append(wall)
            engine.append(st.get("EngineExecutionTimeInMillis", 0))
            queue.append(st.get("QueryQueueTimeInMillis", 0))
            scanned.append(st.get("DataScannedInBytes", 0))
        r = summarize(f"Athena: {label}", total, {
            "kind": "lookup" if key.startswith("point") else "analytic", "key": key,
            "engine_p50_ms": round(pct(engine, 50)), "engine_p95_ms": round(pct(engine, 95)),
            "queue_p50_ms": round(pct(queue, 50)), "scanned_mb": round(statistics.median(scanned) / 2 ** 20, 2)})
        res.append(r)
    return res


def glue_configs(session, since_days: int) -> List[Dict]:
    """Cùng một transform chạy với cấu hình worker khác nhau trong lịch sử: so thời gian và chi phí."""
    g = session.client("glue", region_name=REGION)
    since = dt.datetime.now(dt.timezone.utc) - dt.timedelta(days=since_days)
    groups: Dict = defaultdict(list)
    for job in g.get_paginator("list_jobs").paginate().build_full_result()["JobNames"]:
        for page in g.get_paginator("get_job_runs").paginate(JobName=job):
            for r in page["JobRuns"]:
                if r["JobRunState"] != "SUCCEEDED" or r["StartedOn"] < since:
                    continue
                a = r.get("Arguments", {})
                what = a.get("--TRANSFORM") or a.get("--JOB_NAME") or a.get("--MODE") or ""
                wt, n = r.get("WorkerType", "Standard"), r.get("NumberOfWorkers") or 0
                groups[(job, what, wt, n)].append((r.get("ExecutionTime", 0), r["StartedOn"].date()))
    by_task: Dict = defaultdict(list)
    for (job, what, wt, n), runs in groups.items():
        by_task[(job, what)].append((wt, n, runs))
    rows = []
    for (job, what), cfgs in sorted(by_task.items()):
        if len(cfgs) < 2:
            continue  # chỉ một cấu hình: không có gì để so
        for wt, n, runs in sorted(cfgs, key=lambda c: (DPU.get(c[0], 1) * c[1])):
            secs, days = [x[0] for x in runs], [x[1] for x in runs]
            med = statistics.median(secs)
            dpu_h = DPU.get(wt, 1) * n * med / 3600
            rows.append({"job": job, "task": what, "worker": f"{n} × {wt}", "runs": len(secs), "median_s": round(med),
                         "dates": f"{min(days):%d-%m}..{max(days):%d-%m}",
                         "dpu_hours": round(dpu_h, 3), "usd": round(dpu_h * GLUE_USD_PER_DPU_HOUR, 3)})
    return rows


def render(meta: Dict, lat: List[Dict], glue: List[Dict]) -> str:
    md = [f"# Đo hiệu năng FinGraph ({meta['date']})", "",
          f"Sinh bởi `scripts/perf_bench.py` (persona `{meta['profile']}`, chỉ đọc). Đo từ máy cá nhân tới "
          f"`{REGION}`, nên mọi con số gồm cả độ trễ mạng Việt Nam → Singapore.",
          "Phân vị theo hạng gần nhất. Lần gọi đầu của mỗi loại là làm nóng, không tính.", "",
          "## 1. Thời gian phản hồi truy vấn", "",
          "| Truy vấn | Số lần | p50 (ms) | p95 (ms) | Lớn nhất (ms) | Athena engine p50 / p95 (ms) | Quét (MB) |",
          "|---|---:|---:|---:|---:|---|---:|"]
    for r in lat:
        eng = f"{r['engine_p50_ms']} / {r['engine_p95_ms']}" if "engine_p50_ms" in r else ""
        md.append(f"| {r['name']} | {r['n']} | {r['p50_ms']:,} | {r['p95_ms']:,} | {r['max_ms']:,} | {eng} | "
                  f"{r.get('scanned_mb', '')} |")
    api = next((r for r in lat if r["name"].startswith("Reco API")), None)
    if api:
        md += ["", f"Lần gọi Reco API đầu tiên (có thể dính khởi động lạnh của Lambda): {api['first_call_ms']:,} ms."]
    lk = [r for r in lat if r.get("kind") == "lookup"]
    if lk:
        md += ["", "## 2. So sánh công nghệ: tra gợi ý của một khách", "",
               "Cùng một câu hỏi \"khách X được gợi ý gì\", ba đường phục vụ:", "",
               "| Đường | p50 (ms) | p95 (ms) | Gấp mấy lần DynamoDB (p50) |", "|---|---:|---:|---:|"]
        base = next((r["p50_ms"] for r in lk if r["name"].startswith("DynamoDB")), None)
        for r in sorted(lk, key=lambda r: r["p50_ms"]):
            ratio = f"{r['p50_ms'] / base:.1f}" if base else ""
            md.append(f"| {r['name']} | {r['p50_ms']:,} | {r['p95_ms']:,} | {ratio} |")
        md += ["", "Đọc: DynamoDB cho tra cứu theo khoá (kênh khách, Reco API); Athena trên Iceberg cho phân tích và "
                   "truy vết (time travel, Lake Formation lọc dòng/cột), không dùng cho đường phản hồi tức thời."]
    if glue:
        md += ["", "## 3. So sánh cấu hình Glue (từ lịch sử chạy, không chạy thêm job)", "",
               f"Chỉ các transform từng chạy với ít nhất hai cấu hình worker. USD = DPU-giờ × {GLUE_USD_PER_DPU_HOUR}.", "",
               "**Không phải thí nghiệm có kiểm soát:** các cấu hình chạy ở những ngày khác nhau, dữ liệu vào có thể đã lớn lên "
               "(vd đồ thị 0,27 triệu node ngày 06-11, 3,4 triệu node từ 22-11). Đọc kèm cột Ngày; muốn kết luận về mở rộng "
               "ngang thì chạy cùng một bộ dữ liệu với nhiều cấu hình.", "",
               "| Job | Transform / bảng | Worker | Số lần | Ngày | Thời gian trung vị (s) | DPU-giờ | USD / lần |",
               "|---|---|---|---:|---|---:|---:|---:|"]
        for r in glue:
            md.append(f"| `{r['job']}` | `{r['task']}` | {r['worker']} | {r['runs']} | {r['dates']} | {r['median_s']:,} | "
                      f"{r['dpu_hours']} | {r['usd']} |")
    md += ["", "## 4. Độ trễ streaming", "",
           "Đo riêng bằng `scripts/stream-latency.ps1` (repo hạ tầng) khi streaming đang bật (cột `kafka_ts` = thời điểm Kafka nhận tin; "
           "thời điểm giao dịch trong simulator là đồng hồ mô phỏng nên không dùng để đo độ trễ)."]
    return "\n".join(md) + "\n"


def main(argv=None) -> int:
    import boto3

    ap = argparse.ArgumentParser()
    ap.add_argument("--profile", default="fg-de-mcp")
    ap.add_argument("--workgroup", default="fingraph-dev-data-engineer")
    ap.add_argument("--reco-url", default=os.environ.get("FINGRAPH_RECO_API_URL"))
    ap.add_argument("--cids", default="2,14624,3757,100,2500", help="khách mẫu (corebank)")
    ap.add_argument("--runs", type=int, default=30, help="số lần đo Reco API / DynamoDB")
    ap.add_argument("--athena-runs", type=int, default=8)
    ap.add_argument("--athena-only", default="", help="vd point_reco,graph_2hop")
    ap.add_argument("--glue-days", type=int, default=90)
    ap.add_argument("--skip", default="", help="api,dynamodb,athena,glue")
    ap.add_argument("--out", default=str(docs_dir() / "PERF.md"))
    a = ap.parse_args(argv)
    sys.stdout.reconfigure(encoding="utf-8")
    s = boto3.Session(profile_name=a.profile, region_name=REGION)
    cids, skip = a.cids.split(","), set(filter(None, a.skip.split(",")))
    lat: List[Dict] = []
    if "api" not in skip:
        print("Reco API")
        if not a.reco_url:  # persona không có lambda:GetFunctionUrlConfig
            raise SystemExit("Thieu --reco-url (terraform output reco_api, hoac FINGRAPH_RECO_API_URL); hoac --skip api")
        lat += bench_reco_api(s, a.reco_url, cids, a.runs)
    if "dynamodb" not in skip:
        print("DynamoDB")
        lat += bench_dynamodb(s, cids, a.runs)
    if "athena" not in skip:
        print("Athena")
        lat += bench_athena(s, a.workgroup, cids[0], a.athena_runs, list(filter(None, a.athena_only.split(","))))
    glue = [] if "glue" in skip else glue_configs(s, a.glue_days)
    meta = {"date": dt.date.today().isoformat(), "profile": a.profile}
    out = pathlib.Path(a.out)
    out.write_text(render(meta, lat, glue), encoding="utf-8")
    out.with_suffix(".json").write_text(json.dumps({"meta": meta, "latency": lat, "glue": glue}, ensure_ascii=False,
                                                   indent=1), encoding="utf-8")
    print(f"-> {out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
