"""Bảo trì bảng Iceberg (C1, review 12-06; SILVER-ARCHITECTURE.md mục 15 việc 3).

Vì sao cần: bảng silver ghi merge-on-read (delete file tích tụ), kafka-sink đẩy lô mỗi 5 phút (file nhỏ), gold và KG
ghi createOrReplace mỗi lần chạy (giữ mọi snapshot cũ). Không bảo trì thì Athena chậm và đắt dần, S3 phình theo số lần chạy.

Mỗi bảng, theo thứ tự:
  1. rewrite_data_files            gom file nhỏ (min-input-files, target-file-size-bytes)
  2. rewrite_position_delete_files gom delete file của merge-on-read
  3. expire_snapshots              bỏ snapshot cũ hơn RETAIN_DAYS, giữ tối thiểu RETAIN_LAST bản (time travel ngắn hạn)
  4. remove_orphan_files           xoá file không thuộc snapshot nào, cũ hơn ORPHAN_DAYS (an toàn với lần ghi đang chạy)
Đo số file dữ liệu, số delete file, dung lượng, số snapshot trước và sau; một bảng lỗi không làm hỏng cả job.

Chạy trong job của ĐÚNG tầng (Lake Formation: role nào ghi tầng nào):
  - gold / pretrain / onto: job transforms, --TRANSFORM <tầng>.iceberg_maintenance
  - silver: job slv-spark, --MODE maintain --DATABASES silver_corebank,...
Tham số: DATABASES (mặc định theo tầng), TABLES (lọc tên, tuỳ chọn), RETAIN_DAYS (7), RETAIN_LAST (5),
         ORPHAN_DAYS (3), TARGET_FILE_MB (128), MIN_INPUT_FILES (5), DRY_RUN (false: chỉ đo).
"""

from __future__ import annotations

import datetime as dt
import json
import re
import time
from typing import Any, Dict, List, Optional

CATALOG = "glue_catalog"
LAYER_DB = {"gold": ["track_a_gold"], "pretrain": ["track_a_pretrain"], "onto": ["track_a_onto"]}
NAME = re.compile(r"^[a-z0-9_]+$")


def _ident(x: str) -> str:
    if not NAME.match(x):
        raise ValueError(f"ten khong hop le: {x!r}")
    return x


def opts(args: Dict[str, str]) -> Dict[str, Any]:
    return {"retain_days": int(args.get("RETAIN_DAYS", "7")), "retain_last": int(args.get("RETAIN_LAST", "5")),
            "orphan_days": int(args.get("ORPHAN_DAYS", "3")), "target_mb": int(args.get("TARGET_FILE_MB", "128")),
            "min_input_files": int(args.get("MIN_INPUT_FILES", "5")),
            "dry_run": str(args.get("DRY_RUN", "false")).lower() in ("1", "true", "yes")}


def plan_sql(db: str, table: str, o: Dict[str, Any], now: Optional[dt.datetime] = None) -> List[str]:
    """Các câu CALL cho một bảng (tách riêng để test không cần Spark)."""
    now = now or dt.datetime.now(dt.timezone.utc)
    t = f"{_ident(db)}.{_ident(table)}"
    exp = (now - dt.timedelta(days=o["retain_days"])).strftime("%Y-%m-%d %H:%M:%S")
    orph = (now - dt.timedelta(days=o["orphan_days"])).strftime("%Y-%m-%d %H:%M:%S")
    size = o["target_mb"] * 1024 * 1024
    return [
        f"CALL {CATALOG}.system.rewrite_data_files(table => '{t}', options => map("
        f"'min-input-files', '{o['min_input_files']}', 'target-file-size-bytes', '{size}', 'partial-progress.enabled', 'true'))",
        f"CALL {CATALOG}.system.rewrite_position_delete_files(table => '{t}')",
        f"CALL {CATALOG}.system.expire_snapshots(table => '{t}', older_than => TIMESTAMP '{exp}', "
        f"retain_last => {o['retain_last']})",
        f"CALL {CATALOG}.system.remove_orphan_files(table => '{t}', older_than => TIMESTAMP '{orph}')",
    ]


def stats(spark, db: str, table: str) -> Dict[str, Any]:
    fq = f"{CATALOG}.{_ident(db)}.{_ident(table)}"
    r = spark.sql(f"SELECT content, count(*) AS n, coalesce(sum(file_size_in_bytes), 0) AS b FROM {fq}.files "
                  "GROUP BY content").collect()
    by = {int(x["content"]): (int(x["n"]), int(x["b"])) for x in r}
    snaps = spark.sql(f"SELECT count(*) AS n FROM {fq}.snapshots").collect()[0]["n"]
    data_n, data_b = by.get(0, (0, 0))
    return {"data_files": data_n, "data_mb": round(data_b / 2**20, 2),
            "delete_files": by.get(1, (0, 0))[0] + by.get(2, (0, 0))[0], "snapshots": int(snaps),
            "avg_file_mb": round(data_b / 2**20 / data_n, 3) if data_n else 0.0}


def iceberg_tables(spark, db: str) -> List[str]:
    out = []
    for r in spark.sql(f"SHOW TABLES IN {CATALOG}.{_ident(db)}").collect():
        name = r["tableName"]
        if NAME.match(name) and "_stage_" not in name:       # bảng tạm của serve.publish (external, không phải Iceberg)
            out.append(name)
    return out


def maintain(spark, databases: List[str], args: Dict[str, str], log=print) -> Dict[str, Any]:
    o = opts(args)
    only = {x for x in args.get("TABLES", "").split(",") if x}
    rows, t0 = [], time.monotonic()
    for db in databases:
        for table in iceberg_tables(spark, db):
            if only and table not in only:
                continue
            row: Dict[str, Any] = {"table": f"{db}.{table}"}
            t1 = time.monotonic()
            try:
                row["before"] = stats(spark, db, table)
            except Exception as e:  # noqa: BLE001  (không phải Iceberg / không có quyền: bỏ qua, ghi lý do)
                row["skipped"] = f"{type(e).__name__}: {str(e)[:160]}"
                rows.append(row)
                continue
            if not o["dry_run"]:
                row["steps"] = []
                for q in plan_sql(db, table, o):
                    step = q.split("system.")[1].split("(")[0]
                    try:
                        res = spark.sql(q).collect()
                        row["steps"].append({"step": step, "ok": True,
                                             "result": {k: (v if isinstance(v, (int, float, str)) else str(v))
                                                        for k, v in (res[0].asDict().items() if res else [])}})
                    except Exception as e:  # noqa: BLE001
                        row["steps"].append({"step": step, "ok": False, "error": str(e)[:200]})
                row["after"] = stats(spark, db, table)
            row["seconds"] = round(time.monotonic() - t1, 1)
            log(f"[maint] {json.dumps(row, ensure_ascii=False, default=str)}")
            rows.append(row)
    done = [r for r in rows if "after" in r]
    summary = {"tables": len(rows), "maintained": len(done), "skipped": sum("skipped" in r for r in rows),
               "failed_steps": sum(not s["ok"] for r in done for s in r["steps"]),
               "data_files": [sum(r["before"]["data_files"] for r in done), sum(r["after"]["data_files"] for r in done)],
               "delete_files": [sum(r["before"]["delete_files"] for r in done),
                                sum(r["after"]["delete_files"] for r in done)],
               "snapshots": [sum(r["before"]["snapshots"] for r in done), sum(r["after"]["snapshots"] for r in done)],
               "data_mb": [round(sum(r["before"]["data_mb"] for r in done), 1),
                           round(sum(r["after"]["data_mb"] for r in done), 1)],
               "seconds": round(time.monotonic() - t0, 1), "options": o}
    log(f"[maint] TONG {json.dumps(summary, ensure_ascii=False)}")
    return {"summary": summary, "tables": rows}


def run(spark, args: Dict[str, str]) -> Dict[str, Any]:
    """Điểm vào job transforms: <tầng>.iceberg_maintenance -> database mặc định theo tầng (--LAYER)."""
    layer = args.get("LAYER") or args.get("TRANSFORM", "gold.x").split(".")[0]
    dbs = [x for x in args.get("DATABASES", "").split(",") if x] or LAYER_DB.get(layer, [])
    if not dbs:
        raise SystemExit(f"khong biet database cho tang {layer!r}: truyen --DATABASES")
    return maintain(spark, dbs, args)["summary"]
