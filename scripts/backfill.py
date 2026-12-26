"""Backfill silver từ landing: phát lại manifest THEO THỨ TỰ qua Lambda trigger, có ghi mốc để rollback.

    python scripts/backfill.py plan   --entry cards_authorization --from 2026-12-13
    python scripts/backfill.py run    --entry cards_authorization --from 2026-12-13            # chỉ manifest chưa xử lý
    python scripts/backfill.py run    --entry corebank_client --from 2026-12-01 --rebuild     # dựng lại từ ngày đó

Hai chế độ:
  mặc định (pending)  chạy các manifest CHƯA vào silver (TRIG# không SUCCESS/NO_DATA), cũ trước mới sau.
                      Dùng khi chuỗi kích silver hỏng / bị tắt (watchdog báo "backlog").
  --by-day            gộp: ngày nào MỌI manifest đều chưa xử lý thì chạy MỘT lần silver đọc cả partition
                      ngày (data_date) thay vì từng manifest (streaming 5 phút/lô: 288 lần Glue/ngày -> 1),
                      rồi đánh dấu các manifest đó đã xong (TRIG#) để chuỗi kích không áp trùng.
  --rebuild           hoàn tác silver từ ngày --from (REBUILD_FROM ở manifest đầu) rồi áp LẠI MỌI manifest
                      từ ngày đó theo thứ tự (force). Dùng khi: dữ liệu đến muộn làm SCD2 từ chối
                      (OutOfOrderError), sửa logic silver cần tính lại, hoặc nguồn gửi lại dữ liệu đã sửa.

Trước khi ghi, công cụ chụp mốc bảng đích (metadata_location + current-snapshot-id của Iceberg) vào
s3://<bucket>/_ops/backfill/<entry>/<thời điểm>.json để rollback (xem fingraph-docs BACKUP-BACKFILL.md).

Không backfill được khi file thô đã bị xoá (landing hết hạn): khi đó phải kéo lại từ nguồn (xem tài liệu).
Chạy tuần tự, mỗi manifest một lần Glue: tốn tiền Glue tương ứng (plan in ra số lần chạy trước).
"""

from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import sys
import time
from typing import Any, Dict, List, Optional

PREFIX = "fingraph-dev"
REGION = "ap-southeast-1"
MANIFEST_ROOT = "landing/_manifests"
DONE = ("SUCCESS", "NO_DATA")
TERMINAL = ("SUCCEEDED", "FAILED", "TIMED_OUT", "ABORTED", "SUCCESS", "NO_DATA", "DUPLICATE", "SKIPPED", "LOCKED")


def trigger_key(manifest: str) -> str:
    # = silver.state.trigger_key; viết lại để script không cần import silver (pyspark)
    return "TRIG#" + hashlib.sha256(manifest.encode("utf-8")).hexdigest()[:32]


class Aws:
    def __init__(self, profile: Optional[str], prefix: str, session=None, account: Optional[str] = None):
        """session: phiên boto3 có sẵn (app web, apps/web/backfill.py); không có thì mở theo profile."""
        import boto3
        from botocore.config import Config

        self.s = session or boto3.Session(profile_name=profile, region_name=REGION)
        self.prefix = prefix
        self.ddb = self.s.resource("dynamodb")
        self.s3 = self.s.client("s3")
        self.glue = self.s.client("glue")
        # Trigger đợi tối đa 840 s -> timeout đọc phải dài hơn
        self.lam = self.s.client("lambda", config=Config(read_timeout=960, retries={"max_attempts": 0}))
        acct = account or self.s.client("sts").get_caller_identity()["Account"]
        self.bucket = f"fingraph-lakehouse-{prefix.split('-')[-1]}-{acct}"

    # ---- cấu hình + trạng thái
    def entry(self, name: str) -> Dict[str, Any]:
        it = self.ddb.Table(f"{self.prefix}-slv-job-config").get_item(Key={"job_name": name}).get("Item")
        if not it:
            sys.exit(f"Khong thay entry silver '{name}' trong {self.prefix}-slv-job-config")
        cfg = it.get("config")
        return json.loads(cfg) if isinstance(cfg, str) else (cfg or {})

    def trig_status(self, name: str, keys: List[str]) -> Dict[str, str]:
        out: Dict[str, str] = {}
        table = f"{self.prefix}-slv-job-log"
        by = {trigger_key(k): k for k in keys}
        ids = list(by)
        for i in range(0, len(ids), 100):
            req = {table: {"Keys": [{"job_name": name, "run_key": r} for r in ids[i:i + 100]],
                           "ProjectionExpression": "run_key, #s", "ExpressionAttributeNames": {"#s": "status"}}}
            while req:
                r = self.ddb.meta.client.batch_get_item(RequestItems=req)
                for it in r["Responses"].get(table, []):
                    out[by[it["run_key"]]] = it.get("status", "")
                req = r.get("UnprocessedKeys") or None
        return out

    # ---- manifest
    def manifests(self, dataset: str, d0: dt.date, d1: dt.date) -> List[Dict[str, Any]]:
        out = []
        d = d0
        while d <= d1:
            kw = {"Bucket": self.bucket, "Prefix": f"{MANIFEST_ROOT}/{dataset}/ingest_date={d}/"}
            while True:
                r = self.s3.list_objects_v2(**kw)
                for o in r.get("Contents", []):
                    if o["Key"].endswith(".json"):
                        body = json.loads(self.s3.get_object(Bucket=self.bucket, Key=o["Key"])["Body"].read())
                        out.append({"key": o["Key"], "date": str(d), "created_at": body.get("created_at") or o["LastModified"].isoformat(),
                                    "records": body.get("records", 0), "files": body.get("files", []), "status": body.get("status", "")})
                if not r.get("IsTruncated"):
                    break
                kw["ContinuationToken"] = r["NextContinuationToken"]
            d += dt.timedelta(days=1)
        return sorted(out, key=lambda m: m["created_at"])

    def missing_files(self, m: Dict[str, Any]) -> List[str]:
        """File thô của manifest đã bị xoá chưa (landing hết hạn). Kiểm file đầu + cuối là đủ phát hiện."""
        from botocore.exceptions import ClientError

        miss = []
        for k in {m["files"][0], m["files"][-1]} if m["files"] else []:
            try:
                self.s3.head_object(Bucket=self.bucket, Key=k)
            except ClientError:
                miss.append(k)
        return miss

    # ---- mốc rollback
    def table_mark(self, db: str, table: str) -> Dict[str, Any]:
        try:
            t = self.glue.get_table(DatabaseName=db, Name=table)["Table"]
        except Exception as e:  # noqa: BLE001
            return {"error": f"khong doc duoc Glue table {db}.{table}: {e}"}
        loc = t.get("Parameters", {}).get("metadata_location", "")
        mark = {"database": db, "table": table, "metadata_location": loc}
        try:
            b, k = loc.replace("s3://", "").split("/", 1)
            meta = json.loads(self.s3.get_object(Bucket=b, Key=k)["Body"].read())
            mark["current_snapshot_id"] = meta.get("current-snapshot-id")
        except Exception as e:  # noqa: BLE001 — persona không đọc được metadata vẫn còn metadata_location
            mark["snapshot_error"] = str(e)[:200]
        return mark

    def mark_done(self, name: str, keys: List[str], run_id: str, label: str) -> None:
        """Manifest đã được một lần chạy theo ngày phủ: ghi TRIG# = SUCCESS để chuỗi kích sau này trả DUPLICATE."""
        t = self.ddb.Table(f"{self.prefix}-slv-job-log")
        now = dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")
        with t.batch_writer() as b:
            for k in keys:
                b.put_item(Item={"job_name": name, "run_key": trigger_key(k), "manifest": k, "run_id": run_id,
                                 "status": "SUCCESS", "claimed_at": now, "updated_at": now, "covered_by": label,
                                 "expires_at": int(time.time()) + 90 * 86400})

    def save(self, entry: str, doc: Dict[str, Any]) -> str:
        key = f"_ops/backfill/{entry}/{dt.datetime.now(dt.timezone.utc):%Y%m%dT%H%M%SZ}.json"
        self.s3.put_object(Bucket=self.bucket, Key=key, Body=json.dumps(doc, ensure_ascii=False, indent=1, default=str).encode())
        return f"s3://{self.bucket}/{key}"

    # ---- chạy
    def invoke(self, payload: Dict[str, Any]) -> Dict[str, Any]:
        r = self.lam.invoke(FunctionName=f"{self.prefix}-trigger", Payload=json.dumps(payload).encode())
        out = json.loads(r["Payload"].read() or b"{}")
        if r.get("FunctionError"):
            raise RuntimeError(f"Lambda trigger loi: {out}")
        return out


def first_result(out: Dict[str, Any]) -> Dict[str, Any]:
    res = out.get("results") or [out]
    return res[0] if res else {}


def _status_of(res: Dict[str, Any]) -> str:
    """Kết quả trigger: `status` là trạng thái Step Functions khi đợi xong; `run.status` (RUN# job_log)
    và `orch.run_status` là trạng thái của chính lần chạy silver. Ưu tiên cái nói rõ kết cục."""
    run = res.get("run") or {}
    orch = res.get("orch") or {}
    for s in (run.get("status"), orch.get("run_status"), res.get("status")):
        if s and s != "RUNNING":
            return str(s)
    return str(res.get("status") or run.get("status") or "RUNNING")


def wait_done(aws: Aws, job_id: str, run_id: str, res: Dict[str, Any], poll: int = 30, limit_min: int = 120) -> str:
    status = _status_of(res)
    t0 = time.time()
    while status not in TERMINAL:
        if time.time() - t0 > limit_min * 60:
            return "TIMEOUT_WAIT"
        time.sleep(poll)
        status = _status_of(first_result(aws.invoke({"job_id": job_id, "action": "status", "run_id": run_id})))
        print(f"     ... {status}")
    return status


def units_of(todo: List[Dict[str, Any]], all_mans: List[Dict[str, Any]], by_day: bool, rebuild: bool) -> List[Dict[str, Any]]:
    """Đơn vị chạy theo thứ tự: {"day": D, "manifests": [...]} hoặc {"manifest": m}."""
    if not by_day:
        return [{"manifest": m} for m in todo]
    done_days = {m["date"] for m in all_mans if m["silver"] in DONE} if not rebuild else set()
    out: List[Dict[str, Any]] = []
    for m in todo:
        if m["date"] in done_days:          # ngày đã có manifest vào silver: gộp sẽ áp trùng -> từng manifest
            out.append({"manifest": m})
        elif out and out[-1].get("day") == m["date"]:
            out[-1]["manifests"].append(m)
        else:
            out.append({"day": m["date"], "manifests": [m]})
    return out


def build_plan(aws: Aws, entry: str, d0: dt.date, d1: dt.date, rebuild: bool, by_day: bool = False) -> Dict[str, Any]:
    cfg = aws.entry(entry)
    dataset = (cfg.get("source") or {}).get("dataset")
    if not dataset:
        sys.exit(f"Entry {entry} khong co source.dataset")
    tgt = cfg.get("target") or {}
    writer = cfg.get("writer") or {}
    mans = aws.manifests(dataset, d0, d1)
    st = aws.trig_status(entry, [m["key"] for m in mans])
    for m in mans:
        m["silver"] = st.get(m["key"], "")
    todo = mans if rebuild else [m for m in mans if m["silver"] not in DONE]
    if by_day and not (cfg.get("technical") or {}).get("keys"):
        # Gộp đọc cả file của lần chạy chết giữa chừng; không có key thì dedup không khử được bản trùng
        print(f"!! {entry} khong khai technical.keys: bo --by-day, chay tung manifest")
        by_day = False
    missing = {m["key"]: aws.missing_files(m) for m in todo}
    return {"entry": entry, "dataset": dataset, "target": f"{tgt.get('database')}.{tgt.get('table')}",
            "units": units_of(todo, mans, by_day, rebuild),
            "writer": f"{writer.get('type')}/{writer.get('mode', 'snapshot' if writer.get('snapshot') else 'delta')}",
            "from": str(d0), "to": str(d1), "mode": "rebuild" if rebuild else "pending",
            "manifests_total": len(mans), "todo": todo, "missing": {k: v for k, v in missing.items() if v}}


def print_plan(p: Dict[str, Any]) -> None:
    print(f"Entry {p['entry']}  dataset {p['dataset']}  -> {p['target']}  (writer {p['writer']})")
    print(f"Khoang {p['from']} .. {p['to']}, che do {p['mode']}: {len(p['todo'])}/{p['manifests_total']} manifest se chay")
    recs = sum(int(m.get("records") or 0) for m in p["todo"])
    print(f"Tong ban ghi: {recs:,}  |  so lan Glue silver: {len(p['units'])} (chay tuan tu)")
    days = [u for u in p["units"] if "day" in u]
    if days:
        print("  gop theo ngay: " + ", ".join(f"{u['day']} ({len(u['manifests'])} manifest)" for u in days))
    for i, m in enumerate(p["todo"][:15], 1):
        print(f"  {i:>3}. {m['created_at'][:19]}  {int(m.get('records') or 0):>8,} ban ghi  silver={m['silver'] or '-'}  {m['key'].rsplit('/', 1)[-1]}")
    if len(p["todo"]) > 15:
        print(f"  ... va {len(p['todo']) - 15} manifest nua")
    if p["missing"]:
        print(f"\n!! {len(p['missing'])} manifest MAT FILE THO (landing het han): khong phat lai duoc tu landing.")
        print("   Phai keo lai tu nguon (fingraph-docs/ha-tang/BACKUP-BACKFILL.md, muc 'Keo lai tu nguon').")
    if p["mode"] == "pending" and p["writer"].startswith("scd2"):
        print("\nLuu y SCD2: neu manifest cu hon ban moi nhat trong bang, silver tu choi (OutOfOrderError) -> dung --rebuild.")


def cmd_run(aws: Aws, p: Dict[str, Any], yes: bool) -> int:
    if p["missing"]:
        print("Dung: co manifest mat file tho.")
        return 2
    if not p["todo"]:
        print("Khong co gi de chay.")
        return 0
    if not yes and input(f"Chay {len(p['todo'])} lan silver cho {p['entry']}? [y/N] ").strip().lower() != "y":
        return 1
    db, table = p["target"].split(".", 1)
    doc = {"plan": {k: v for k, v in p.items() if k not in ("todo", "units")}, "manifests": [m["key"] for m in p["todo"]],
           "before": aws.table_mark(db, table), "results": []}
    where = aws.save(p["entry"], doc)
    print(f"Moc truoc backfill: {doc['before']}\n  -> {where}")

    job_id = f"slv.{p['entry']}"
    rc = 0
    units = p["units"]
    for i, u in enumerate(units, 1):
        if "day" in u:
            payload = {"job_id": job_id, "data_date": u["day"], "wait_seconds": 840}
            label = f"ngay {u['day']} ({len(u['manifests'])} manifest)"
        else:
            m = u["manifest"]
            payload = {"job_id": job_id, "manifest": m["key"], "wait_seconds": 840,
                       "force": p["mode"] == "rebuild" or m["silver"] == "FAILED"}
            label = m["key"].rsplit("/", 1)[-1]
        if p["mode"] == "rebuild" and i == 1:
            payload["rebuild_from"] = p["from"]
        print(f"[{i}/{len(units)}] {label}  {'REBUILD_FROM ' + p['from'] if 'rebuild_from' in payload else ''}")
        res = first_result(aws.invoke(payload))
        if not res.get("ok", True) and not res.get("run_id"):
            status = f"ERROR {res.get('error')}"
        else:
            status = wait_done(aws, job_id, res.get("run_id", ""), res)
        print(f"     -> {status}")
        doc["results"].append({"unit": label, "run_id": res.get("run_id"), "status": status})
        ok = status in ("SUCCEEDED", "SUCCESS", "NO_DATA", "DUPLICATE")
        if ok and "day" in u:
            try:
                aws.mark_done(p["entry"], [m["key"] for m in u["manifests"]], res.get("run_id", ""), label)
            except Exception as e:  # noqa: BLE001 — persona thiếu quyền ghi slv-job-log
                print(f"     !! khong danh dau duoc TRIG# ({e}); watchdog se van bao ton dong cho ngay nay")
        if i % 10 == 0:
            aws.save(p["entry"], doc)
        if not ok:
            print(f"Dung o buoc {i}: {status}. Cac buoc sau CHUA chay (thu tu quan trong).")
            rc = 3
            break
    doc["after"] = aws.table_mark(db, table)
    where = aws.save(p["entry"], doc)
    print(f"Xong. Nhat ky: {where}")
    print("Rollback (neu can): CALL glue_catalog.system.rollback_to_snapshot("
          f"'{db}.{table}', {doc['before'].get('current_snapshot_id')}) — xem BACKUP-BACKFILL.md")
    print("Tang sau (gold/pretrain/onto) dung lai toan bo bang moi lan chay: chay lai transforms de nhan du lieu moi.")
    return rc


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("cmd", choices=["plan", "run"])
    ap.add_argument("--entry", required=True, help="Ten entry silver (khong co tien to slv.)")
    ap.add_argument("--from", dest="d0", required=True, help="Ngay ingest dau tien (YYYY-MM-DD)")
    ap.add_argument("--to", dest="d1", help="Ngay ingest cuoi (mac dinh hom nay)")
    ap.add_argument("--rebuild", action="store_true", help="Hoan tac silver tu --from roi ap lai moi manifest")
    ap.add_argument("--by-day", action="store_true", help="Gop manifest cung ngay thanh mot lan chay (data_date)")
    ap.add_argument("--profile", default="fg-de-mcp")
    ap.add_argument("--prefix", default=PREFIX)
    ap.add_argument("--yes", action="store_true", help="Khong hoi lai")
    a = ap.parse_args(argv)

    entry = a.entry.removeprefix("slv.")
    d0 = dt.date.fromisoformat(a.d0)
    d1 = dt.date.fromisoformat(a.d1) if a.d1 else dt.datetime.now(dt.timezone.utc).date()
    aws = Aws(a.profile, a.prefix)
    p = build_plan(aws, entry, d0, d1, a.rebuild, a.by_day)
    print_plan(p)
    return cmd_run(aws, p, a.yes) if a.cmd == "run" else 0


if __name__ == "__main__":
    sys.exit(main())
