"""Bảo trì bảng Iceberg: rewrite_data_files → rewrite_position_delete_files → expire_snapshots → remove_orphan_files.

Chạy trong job của đúng tầng (gold / pretrain / onto: --TRANSFORM <tầng>.iceberg_maintenance; silver: --MODE maintain).
Đo file, delete file, snapshot và SỐ DÒNG trước / sau; số dòng lệch hoặc tầng không xử lý được bảng nào thì job FAILED.
Tham số: DATABASES, TABLES, RETAIN_DAYS (7), RETAIN_LAST (5), ORPHAN_DAYS (3), TARGET_FILE_MB (128), MIN_INPUT_FILES (5),
DRY_RUN (chỉ đo), CONCURRENT_WRITES (bảng vẫn đang được ghi trong lúc bảo trì, vd. stg_stream của luồng streaming).

CONCURRENT_WRITES (12-27): số dòng trước / sau đổi là chuyện bình thường (sink append mỗi phút, xoá dòng quá hạn mỗi giờ), nên thay
phép so bằng: mỗi snapshot `replace` mà lần bảo trì tạo ra phải có đúng số dòng của snapshot cha (gộp file không đổi dữ liệu).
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
            "dry_run": str(args.get("DRY_RUN", "false")).lower() in ("1", "true", "yes"),
            "concurrent": str(args.get("CONCURRENT_WRITES", "false")).lower() in ("1", "true", "yes")}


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
    rows = spark.sql(f"SELECT count(*) AS n FROM {fq}").collect()[0]["n"]
    data_n, data_b = by.get(0, (0, 0))
    return {"rows": int(rows), "data_files": data_n, "data_mb": round(data_b / 2**20, 2),
            "delete_files": by.get(1, (0, 0))[0] + by.get(2, (0, 0))[0], "snapshots": int(snaps),
            "avg_file_mb": round(data_b / 2**20 / data_n, 3) if data_n else 0.0}


def replace_checks(spark, db: str, table: str, since: str) -> List[Dict[str, Any]]:
    """Snapshot `replace` (rewrite_data_files / rewrite_position_delete_files) từ `since`: số dòng của nó và của snapshot cha."""
    fq = f"{CATALOG}.{_ident(db)}.{_ident(table)}"
    out = []
    for r in spark.sql(f"SELECT snapshot_id, parent_id FROM {fq}.snapshots WHERE operation = 'replace' "
                       f"AND committed_at >= TIMESTAMP '{since}' ORDER BY committed_at").collect():
        sid, parent = int(r["snapshot_id"]), r["parent_id"]
        if parent is None:
            continue
        n = spark.sql(f"SELECT count(*) AS n FROM {fq} VERSION AS OF {sid}").collect()[0]["n"]
        m = spark.sql(f"SELECT count(*) AS n FROM {fq} VERSION AS OF {int(parent)}").collect()[0]["n"]
        out.append({"snapshot": sid, "parent": int(parent), "rows": int(n), "parent_rows": int(m)})
    return out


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
                since = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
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
                if o["concurrent"]:          # bảng đang được ghi: so từng snapshot replace với snapshot cha
                    try:
                        checks = replace_checks(spark, db, table, since)
                    except Exception as e:  # noqa: BLE001
                        checks, row["steps"] = [], row["steps"] + [{"step": "replace_check", "ok": False, "error": str(e)[:200]}]
                    row["replace_checks"] = checks
                    bad = [c for c in checks if c["rows"] != c["parent_rows"]]
                    if bad:
                        row["steps"].append({"step": "replace_check", "ok": False,
                                             "error": f"snapshot {bad[0]['snapshot']}: {bad[0]['parent_rows']} -> {bad[0]['rows']} dong"})
                elif row["after"]["rows"] != row["before"]["rows"]:      # bảo trì không bao giờ được đổi dữ liệu
                    row["steps"].append({"step": "row_count_check", "ok": False,
                                         "error": f"so dong {row['before']['rows']} -> {row['after']['rows']}"})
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
    summary["rows"] = [sum(r["before"]["rows"] for r in done), sum(r["after"]["rows"] for r in done)]
    log(f"[maint] TONG {json.dumps(summary, ensure_ascii=False)}")
    if not rows or (not o["dry_run"] and not done):
        raise RuntimeError(f"khong bao tri duoc bang nao trong {databases} (sai ten database / bo loc TABLES?)")
    if summary["failed_steps"]:
        raise RuntimeError(f"{summary['failed_steps']} buoc loi (xem dong [maint] cua tung bang)")
    return {"summary": summary, "tables": rows}


def run(spark, args: Dict[str, str]) -> Dict[str, Any]:
    """Điểm vào job transforms: <tầng>.iceberg_maintenance -> database mặc định theo tầng (--LAYER)."""
    layer = args.get("LAYER") or args.get("TRANSFORM", "gold.x").split(".")[0]
    dbs = [x for x in args.get("DATABASES", "").split(",") if x] or LAYER_DB.get(layer, [])
    if not dbs:
        raise SystemExit(f"khong biet database cho tang {layer!r}: truyen --DATABASES")
    return maintain(spark, dbs, args)["summary"]
