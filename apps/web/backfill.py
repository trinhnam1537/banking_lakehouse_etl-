"""Backfill silver từ landing trên app (review 12-26 P1.8): dùng lại đúng scripts/backfill.py (có trong image).

  Lập kế hoạch  chỉ đọc: manifest nào trong khoảng ngày chưa vào silver, bao nhiêu bản ghi, mất file thô không.
  Chạy          chế độ pending (manifest chưa xử lý, cũ trước mới sau), cần step-up. Một luồng nền mỗi entry,
                mỗi manifest một lần Glue qua Lambda trigger; chụp mốc bảng đích trước / sau vào _ops/backfill/ để rollback.
                --rebuild (hoàn tác silver từ một ngày) và --by-day vẫn chỉ chạy từ máy (CLI): ghi đè silver, cần người xem từng bước.

Phiên AWS: role data-engineer cắt bằng session policy dưới đây. Luồng chạy lấy lại phiên mỗi lần gọi AWS
(phiên thao tác chỉ sống 15 phút, một đợt backfill có thể dài hơn).
"""
from __future__ import annotations

import datetime as dt
import importlib.util
import pathlib
import threading
import time
import uuid
from typing import Any, Callable, Dict, List, Optional

from apps.portal import data as D
from apps.web import workspace as WS

MAX_DAYS = 31
POLL_S = 30
_ROOT = pathlib.Path(__file__).resolve().parents[2]


def _load():
    spec = importlib.util.spec_from_file_location("fg_backfill", _ROOT / "scripts" / "backfill.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)  # type: ignore[union-attr]
    return mod


BF = _load()


# ------------------------------------------------------------------ session policy

def read_policy(prefix: str = D.PREFIX) -> Dict[str, Any]:
    """Lập kế hoạch: đọc manifest + file thô ở landing, trạng thái TRIG# trong job_log silver."""
    p = WS.read_policy(prefix)
    p["Statement"] += [
        {"Effect": "Allow", "Action": "s3:ListBucket", "Resource": f"arn:aws:s3:::fingraph-lakehouse-{D.ENV}-*",
         "Condition": {"StringLike": {"s3:prefix": ["landing/*"]}}},
        {"Effect": "Allow", "Action": "s3:GetObject", "Resource": f"arn:aws:s3:::fingraph-lakehouse-{D.ENV}-*/landing/*"},
        {"Effect": "Allow", "Action": "dynamodb:BatchGetItem", "Resource": f"arn:aws:dynamodb:*:*:table/{prefix}-slv-job-log"},
    ]
    return p


def run_policy(prefix: str = D.PREFIX) -> Dict[str, Any]:
    """Chạy: + kích silver qua Lambda trigger, chụp mốc Iceberg (Glue + metadata), ghi nhật ký _ops/backfill/."""
    p = read_policy(prefix)
    p["Statement"] += [
        {"Effect": "Allow", "Action": "lambda:InvokeFunction", "Resource": f"arn:aws:lambda:*:*:function:{prefix}-trigger"},
        {"Effect": "Allow", "Action": "glue:GetTable", "Resource": "*"},
        {"Effect": "Allow", "Action": "s3:GetObject", "Resource": f"arn:aws:s3:::fingraph-lakehouse-{D.ENV}-*/*/metadata/*"},
        {"Effect": "Allow", "Action": "s3:PutObject", "Resource": f"arn:aws:s3:::fingraph-lakehouse-{D.ENV}-*/_ops/backfill/*"},
    ]
    return p


def reader(aws: WS.Aws):
    return aws.sessions.scoped("ws-bf-read", read_policy(), "fingraph-web-backfill")


def runner(aws: WS.Aws, who: str):
    n = WS.session_name(who)
    return aws.sessions.scoped(f"ws-bf:{who}", run_policy(), n, source=n, ttl=15 * 60)


# ------------------------------------------------------------------ kế hoạch

def check_range(d0: dt.date, d1: dt.date, today: Optional[dt.date] = None) -> None:
    today = today or dt.date.today()
    if d1 < d0:
        raise WS.Refused("Ngày kết thúc trước ngày bắt đầu.")
    if (d1 - d0).days + 1 > MAX_DAYS:
        raise WS.Refused(f"Tối đa {MAX_DAYS} ngày mỗi lần; khoảng dài hơn chạy bằng scripts/backfill.py.")
    if d0 > today:
        raise WS.Refused("Ngày bắt đầu ở tương lai.")


def entry_name(job_id: str) -> str:
    layer, name = WS.check_job(job_id)
    if layer != "slv":
        raise WS.Refused("Backfill chỉ dành cho entry silver (phát lại manifest landing).")
    return name


def plan_view(p: Dict[str, Any], limit: int = 50) -> Dict[str, Any]:
    """Thuần. Kế hoạch của scripts/backfill.py -> JSON cho giao diện."""
    todo = p["todo"]
    return {"entry": p["entry"], "dataset": p["dataset"], "target": p["target"], "writer": p["writer"], "from": p["from"], "to": p["to"],
            "mode": p["mode"], "manifests_total": p["manifests_total"], "todo": len(todo), "runs": len(p["units"]),
            "records": sum(int(m.get("records") or 0) for m in todo), "missing": len(p["missing"]),
            "scd2": p["writer"].startswith("scd2"),
            "items": [{"created_at": str(m["created_at"])[:19], "records": int(m.get("records") or 0), "silver": m.get("silver") or None,
                       "manifest": m["key"].rsplit("/", 1)[-1], "missing": m["key"] in p["missing"]} for m in todo[:limit]]}


def build(session, entry: str, d0: dt.date, d1: dt.date) -> Dict[str, Any]:
    try:
        return BF.build_plan(BF.Aws(None, D.PREFIX, session=session), entry, d0, d1, rebuild=False, by_day=False)
    except SystemExit as e:              # script báo lỗi bằng sys.exit("...")
        raise WS.Refused(str(e.code)) from None


# ------------------------------------------------------------------ chạy (luồng nền)

class Runs:
    """Các đợt backfill trong tiến trình (một uvicorn). Mỗi entry tối đa một đợt đang chạy."""

    def __init__(self, keep: int = 50):
        self.items: Dict[str, Dict[str, Any]] = {}
        self.lock = threading.Lock()
        self.keep = keep

    def get(self, bid: str) -> Optional[Dict[str, Any]]:
        r = self.items.get(bid)
        return r and {k: v for k, v in r.items() if not k.startswith("_")}

    def recent(self, entry: Optional[str] = None) -> List[Dict[str, Any]]:
        rows = [self.get(k) for k, v in self.items.items() if entry is None or v["entry"] == entry]
        return sorted([r for r in rows if r], key=lambda r: r["started_at"], reverse=True)

    def cancel(self, bid: str, who: str) -> Dict[str, Any]:
        r = self.items.get(bid)
        if not r:
            raise LookupError("Không có đợt backfill này.")
        if r["state"] == "running":
            r["cancel_by"] = who
            r["state"] = "cancelling"
        return self.get(bid) or {}

    def start(self, entry: str, d0: dt.date, d1: dt.date, who: str, session: Callable[[], Any],
              expect_runs: int, sleep: Callable[[float], None] = time.sleep, background: bool = True) -> Dict[str, Any]:
        with self.lock:
            if any(v["entry"] == entry and v["state"] in ("running", "cancelling") for v in self.items.values()):
                raise WS.Refused(f"{entry} đang có một đợt backfill chạy.")
            bid = uuid.uuid4().hex[:12]
            self.items[bid] = {"id": bid, "entry": entry, "from": str(d0), "to": str(d1), "by": who, "state": "running",
                               "started_at": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"), "ended_at": None,
                               "total": expect_runs, "steps": [], "log": None, "error": None, "before": None, "after": None}
            for k in sorted(self.items, key=lambda k: self.items[k]["started_at"])[:-self.keep]:
                if self.items[k]["state"] not in ("running", "cancelling"):
                    self.items.pop(k)
        args = (bid, entry, d0, d1, session, expect_runs, sleep)
        if background:
            threading.Thread(target=self._run, args=args, daemon=True, name=f"backfill-{entry}").start()
        else:
            self._run(*args)
        return self.get(bid) or {}

    def _run(self, bid: str, entry: str, d0: dt.date, d1: dt.date, session: Callable[[], Any], expect_runs: int,
             sleep: Callable[[float], None]) -> None:
        r = self.items[bid]

        def aws():
            return BF.Aws(None, D.PREFIX, session=session())

        try:
            p = BF.build_plan(aws(), entry, d0, d1, rebuild=False, by_day=False)
            if p["missing"]:
                raise RuntimeError(f"{len(p['missing'])} manifest mất file thô: không phát lại được từ landing.")
            if len(p["units"]) != expect_runs:
                raise RuntimeError(f"Kế hoạch đã đổi ({len(p['units'])} lần chạy, lúc xem là {expect_runs}): lập lại kế hoạch.")
            r["total"] = len(p["units"])
            db, table = p["target"].split(".", 1)
            doc = {"plan": {k: v for k, v in p.items() if k not in ("todo", "units")}, "manifests": [m["key"] for m in p["todo"]],
                   "by": r["by"], "app": "web", "before": aws().table_mark(db, table), "results": []}
            r["before"] = doc["before"]
            r["log"] = aws().save(entry, doc)
            job_id = f"slv.{entry}"
            for i, u in enumerate(p["units"], 1):
                if r["state"] == "cancelling":
                    break
                m = u["manifest"]
                label = m["key"].rsplit("/", 1)[-1]
                step = {"n": i, "manifest": label, "records": int(m.get("records") or 0), "status": "RUNNING", "run_id": None}
                r["steps"].append(step)
                res = BF.first_result(aws().invoke({"job_id": job_id, "manifest": m["key"], "wait_seconds": 840,
                                                    "force": m["silver"] == "FAILED"}))
                step["run_id"] = res.get("run_id")
                if not res.get("ok", True) and not res.get("run_id"):
                    status = f"ERROR {res.get('error')}"
                else:
                    status, t0 = BF._status_of(res), time.time()
                    while status not in BF.TERMINAL:
                        if time.time() - t0 > 120 * 60:
                            status = "TIMEOUT_WAIT"
                            break
                        sleep(POLL_S)
                        status = BF._status_of(BF.first_result(aws().invoke({"job_id": job_id, "action": "status", "run_id": step["run_id"]})))
                        step["status"] = status
                step["status"] = status
                doc["results"].append({"unit": label, "run_id": step["run_id"], "status": status})
                if status not in ("SUCCEEDED", "SUCCESS", "NO_DATA", "DUPLICATE"):
                    r["error"] = f"Dừng ở bước {i}: {status}. Các bước sau chưa chạy (thứ tự quan trọng)."
                    break
            doc["after"] = aws().table_mark(db, table)
            r["after"] = doc["after"]
            r["log"] = aws().save(entry, doc)
            r["state"] = "failed" if r["error"] else ("cancelled" if r["state"] == "cancelling" else "done")
        except Exception as e:  # noqa: BLE001 — mọi lỗi hiện ở giao diện, không làm chết tiến trình
            r["error"] = f"{type(e).__name__}: {str(e)[:300]}"
            r["state"] = "failed"
        finally:
            r["ended_at"] = dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")
