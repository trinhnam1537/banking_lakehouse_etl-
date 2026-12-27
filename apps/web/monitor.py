"""Giám sát nền tảng (bản 2): mỗi tab trả lời một câu hỏi vận hành.

  Tổng quan        hệ thống có ổn không, cái gì cần xử lý ngay (sự cố đang mở, trạng thái từng tầng)
  Lần chạy         job nào lỗi, vì sao, chạy lại thế nào (sức khoẻ job, lần chạy gần nhất, nhóm lỗi)
  Độ tươi dữ liệu  bảng nào quá ngưỡng `alert.max_age_hours`, kẹt backlog, tăng trưởng bất thường
  Chi phí          tiền đi đâu, cái gì nên tắt
  Hiệu năng Spark  job nào chậm dần, cấp máy thừa / thiếu

Nguồn: nhật ký chạy DynamoDB (RUN# do job ghi, ORCH# do trigger ghi; cập nhật tức thì), lịch sử Glue (transform),
bảng trạng thái cảnh báo của watchdog (`<prefix>-ops-alert-state`), bảng ops.* trong lake (mỗi ngày).
Phần tính toán là hàm thuần (không gọi AWS) để test; phần đọc AWS dùng lại helper của workspace.
"""

from __future__ import annotations

import datetime as dt
import json
import os
import re
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Dict, Iterable, List, Optional, Tuple
from urllib.parse import quote

from apps.portal import data as D
from apps.portal import ops as O
from apps.web import platform as PF
from apps.web import workspace as WS

OK = ("SUCCESS", "NO_DATA", "PARTIAL")
FAILED, LIVE, STOPPED = "FAILED", "RUNNING", "STOPPED"
DONE = (*OK, FAILED, STOPPED)
LAYER_ORDER = ("src", "slv", "gold", "pretrain", "onto", "recsys", "ops")
LAYER_VI = {"src": "Nguồn", "slv": "Silver", "gold": "Gold", "pretrain": "Pre-train", "onto": "Ontology", "recsys": "Gợi ý",
            "ops": "Vận hành"}
KIND_VI = {"failed": "Lần chạy cuối bị lỗi", "stuck": "Chạy quá lâu, có thể đã chết", "stale": "Dữ liệu quá hạn tươi",
           "backlog": "Silver tồn manifest chưa xử lý", "nodata": "Luồng không có tin mới"}
DEFAULT_STUCK_MINUTES = 180            # giống watchdog
ORCH_STATUS = {"START_FAILED": FAILED}  # ORCH# không có RUN#: Step Functions không khởi động được thì Glue chưa kịp ghi gì
GITHUB_REPO = os.environ.get("FINGRAPH_GITHUB_REPO", "trinhnam1537/banking_lakehouse_etl-")
CONSOLE_PREFIX = f"https://{D.REGION}.console.aws.amazon.com/"


def alert_table() -> str:
    return os.environ.get("FINGRAPH_ALERT_STATE_TABLE", f"{D.PREFIX}-ops-alert-state")


# ------------------------------------------------------------------ tiện ích

def _ts(v: Any) -> Optional[dt.datetime]:
    return PF._ts(v) if v else None


def _iso(t: Optional[dt.datetime]) -> Optional[str]:
    return t.isoformat(timespec="seconds") if t else None


def _hours(a: Optional[dt.datetime], b: dt.datetime) -> Optional[float]:
    return round((b - a).total_seconds() / 3600, 2) if a else None


def _pct(values: List[float], q: float) -> Optional[float]:
    v = sorted(values)
    if not v:
        return None
    return v[min(len(v) - 1, int(round(q * (len(v) - 1))))]


def layer_of(job_id: str) -> str:
    """src.x / slv.x -> src / slv; xfm.gold.aml_detect -> gold (tầng của transform)."""
    head, _, rest = job_id.partition(".")
    return rest.split(".", 1)[0] if head == "xfm" else head


def _conf(cfg: Dict[str, Any]) -> Dict[str, Any]:
    return WS._config(cfg) if cfg.get("config") else {}


# ------------------------------------------------------------------ đường dẫn AWS Console / GitHub

def links(job_id: str, cfg: Dict[str, Any], run: Optional[Dict[str, Any]] = None, region: str = D.REGION,
          repo: str = GITHUB_REPO) -> Dict[str, str]:
    """Thuần. Config nằm trong YAML trên git (CI đồng bộ vào DynamoDB) nên nút sửa dẫn tới GitHub, không sửa thẳng bảng."""
    c = f"https://{region}.console.aws.amazon.com"
    head, _, name = job_id.partition(".")
    out: Dict[str, str] = {"workspace": f"/jobs/{job_id}"}
    path = cfg.get("config_path")
    if path:
        out["yaml"] = f"https://github.com/{repo}/blob/main/{quote(path)}"
        out["yaml_edit"] = f"https://github.com/{repo}/edit/main/{quote(path)}"
    elif head == "xfm":
        out["yaml"] = f"https://github.com/{repo}/blob/main/transforms/main.py"
    if head in ("src", "slv"):
        cfg_t, log_t = PF.job_tables()[head]
        out["ddb_config"] = f"{c}/dynamodbv2/home?region={region}#item-explorer?table={quote(cfg_t)}"
        out["ddb_log"] = f"{c}/dynamodbv2/home?region={region}#item-explorer?table={quote(log_t)}"
    run = run or {}
    gj = run.get("glue_job") or (WS.transform_job(name) if head == "xfm" else None)
    if gj:
        out["glue_job"] = f"{c}/gluestudio/home?region={region}#/editor/job/{quote(gj)}/runs"
    rid = run.get("glue_run_id")
    if gj and rid:
        out["glue_run"] = f"{c}/gluestudio/home?region={region}#/job/{quote(gj)}/run/{quote(rid)}"
        out["logs"] = (f"{c}/cloudwatch/home?region={region}#logsV2:log-groups/log-group/$252Faws-glue$252Fjobs$252Ferror"
                       f"/log-events/{quote(rid)}")
    if run.get("execution_arn"):
        out["sfn"] = f"{c}/states/home?region={region}#/v2/executions/details/{run['execution_arn']}"
    return out


def console_destination_ok(url: str) -> bool:
    """Chỉ cho mở Console tới đúng vùng của hệ thống (chặn chuyển hướng tuỳ ý qua federation)."""
    return isinstance(url, str) and len(url) <= 600 and url.startswith(CONSOLE_PREFIX)


# ------------------------------------------------------------------ đọc AWS

def _runs_since(table, job: str, since: dt.datetime, limit: int = 300) -> List[Dict[str, Any]]:
    from boto3.dynamodb.conditions import Key

    r = table.query(KeyConditionExpression=Key("job_name").eq(job) & Key("run_key").between(
        f"RUN#{since.isoformat(timespec='seconds')}", "RUN#~"), ScanIndexForward=False, Limit=limit,
        ProjectionExpression="run_key, run_id, #s, started_at, ended_at, duration_seconds, records_written, err, glue_job_run_id, #m",
        ExpressionAttributeNames={"#s": "status", "#m": "metrics"})
    return r.get("Items", [])


def merge_runs(run_items: List[Dict[str, Any]], orch: Dict[str, Dict[str, Any]], since: dt.datetime) -> List[Dict[str, Any]]:
    """Thuần: RUN# + ORCH# -> các lần chạy, mới nhất trước. Thêm các lần chỉ có ORCH# khởi động hỏng (START_FAILED)."""
    rows = [WS.run_row(r, orch.get(str(r.get("run_id") or str(r.get("run_key", "")).split("#", 2)[-1]))) for r in run_items]
    seen = {r["run_id"] for r in rows}
    for rid, o in orch.items():
        st = ORCH_STATUS.get(str(o.get("orch_status")))
        t = _ts(o.get("requested_at"))
        if rid not in seen and st and t and t >= since:
            row = WS.run_row({}, o)
            row.update(run_id=rid, status=st, error=WS._first_line(o.get("err")))
            rows.append(row)
    rows.sort(key=lambda r: str(r.get("started_at") or ""), reverse=True)
    return rows


def history(session, days: int, now: Optional[dt.datetime] = None) -> Dict[str, Any]:
    """Cấu hình + các lần chạy trong `days` ngày của mọi job: src/slv từ DynamoDB, transform từ Glue."""
    now = now or dt.datetime.now(dt.timezone.utc)
    since = now - dt.timedelta(days=max(1, min(days, 90)))
    ddb = session.resource("dynamodb", region_name=D.REGION)
    glue = session.client("glue", region_name=D.REGION)
    cfg_by_layer = WS.configs(session)
    logs = {layer: ddb.Table(log) for layer, (_c, log) in PF.job_tables().items()}
    cfgs: Dict[str, Dict[str, Any]] = {}
    for layer, items in cfg_by_layer.items():
        for it in items:
            if it.get("enabled", True):
                cfgs[f"{layer}.{it['job_name']}"] = it
    deployed = glue_jobs(glue)
    for t in WS.TRANSFORMS:
        # Transform có trong code nhưng chưa có Glue job (vd. iceberg-maintenance chưa bật ở hạ tầng): không hiện, tránh nút chạy hỏng
        if deployed is None or WS.transform_job(t) in deployed:
            cfgs[f"xfm.{t}"] = {"job_name": t, "enabled": True, "schedule_enabled": False}

    def one(jid: str) -> List[Dict[str, Any]]:
        layer, name = jid.split(".", 1)
        return merge_runs(_runs_since(logs[layer], name, since), WS._orch(logs[layer], name, 60), since)

    with ThreadPoolExecutor(12) as ex:
        futs = {jid: ex.submit(one, jid) for jid in cfgs if not jid.startswith("xfm.")}
        gfuts = [ex.submit(WS._glue_runs, glue, j, 200) for j in sorted({WS.transform_job(c["job_name"]) for k, c in cfgs.items()
                                                                          if k.startswith("xfm.")})]
        runs = {jid: f.result() for jid, f in futs.items()}
        xfm = WS._by_transform([j for f in gfuts for j in f.result()])
    for t, rs in xfm.items():
        if f"xfm.{t}" not in cfgs:
            continue
        runs[f"xfm.{t}"] = sorted((r for r in rs if (_ts(r.get("started_at")) or now) >= since),
                                  key=lambda r: str(r.get("started_at") or ""), reverse=True)
    return {"cfgs": cfgs, "runs": runs, "days": days, "now": now, "glue_jobs": sorted(deployed) if deployed is not None else None}


def glue_jobs(glue) -> Optional[set]:
    """Tên các Glue job đang có (None nếu không đọc được: khi đó không lọc gì)."""
    return WS.deployed_glue_jobs(glue)


def open_alerts(session) -> List[Dict[str, Any]]:
    """Cảnh báo dạng trạng thái của watchdog còn mở (state = ALERT). Bảng nhỏ (vài trăm item, TTL dọn) nên scan."""
    t = session.resource("dynamodb", region_name=D.REGION).Table(alert_table())
    return [i for i in PF._scan(t) if i.get("state") == "ALERT"]


# ------------------------------------------------------------------ sức khoẻ job

def job_health(cfgs: Dict[str, Dict[str, Any]], runs: Dict[str, List[Dict[str, Any]]], now: dt.datetime) -> List[Dict[str, Any]]:
    """Thuần. Một dòng mỗi job: lần cuối, chuỗi, tỉ lệ thành công, độ trễ, cờ bất thường. Job đang hỏng lên đầu."""
    out = []
    for jid, cfg in cfgs.items():
        rs = runs.get(jid, [])  # mới nhất trước
        done = [r for r in rs if r.get("status") in DONE]
        last, last_done = (rs[0] if rs else None), (done[0] if done else None)
        streak, streak_start = 0, None
        for r in done:
            if r.get("status") != last_done["status"]:
                break
            streak, streak_start = streak + 1, r.get("started_at")
        ok_runs = [r for r in done if r["status"] in OK]
        secs = [float(r["seconds"]) for r in ok_runs if r.get("seconds") is not None]
        p50, p95 = _pct(secs, 0.5), _pct(secs, 0.95)
        recs = [float(r["records"]) for r in done if r["status"] == "SUCCESS" and r.get("records") is not None]
        rec_med = _pct(recs, 0.5)
        last_ok = next((r for r in done if r["status"] in OK), None)
        last_ok_at = last_ok and (_ts(last_ok.get("ended_at")) or _ts(last_ok.get("started_at")))
        flags = []
        if last_done and last_done["status"] in OK and last_done.get("seconds") and p50 and len(secs) >= 5 \
                and float(last_done["seconds"]) > 2 * p50:
            flags.append({"kind": "slow", "text": f"Lần cuối chạy {float(last_done['seconds']) / p50:.1f}× trung vị"})
        if last_done and last_done["status"] == "SUCCESS" and rec_med and len(recs) >= 5 and last_done.get("records") is not None:
            n = float(last_done["records"])
            if n == 0:
                flags.append({"kind": "zero", "text": "Lần cuối ghi 0 bản ghi"})
            elif n < 0.5 * rec_med:
                flags.append({"kind": "drop", "text": f"Bản ghi giảm còn {n / rec_med:.0%} so với trung vị"})
        running = [r for r in rs[:5] if r.get("status") == LIVE]
        conf = _conf(cfg)
        alert = conf.get("alert") or {}
        timeout = int(((conf.get("runtime") or {}).get("timeout_minutes")) or 0)
        stuck_min = int(alert.get("stuck_minutes") or max(DEFAULT_STUCK_MINUTES, 2 * timeout))
        stuck = [r for r in running if (_hours(_ts(r.get("started_at")), now) or 0) * 60 > stuck_min]
        layer = layer_of(jid)
        out.append({
            "id": jid, "layer": layer, "layer_label": LAYER_VI.get(layer, layer), "name": jid.split(".", 1)[1],
            "kind": cfg.get("source_type") or cfg.get("writer") or ("spark" if jid.startswith("xfm.") else ""),
            "schedule": cfg.get("schedule_expression") or None,
            "schedule_on": bool(cfg.get("schedule_enabled")) and bool(cfg.get("schedule_expression")),
            "paused": bool(cfg.get("paused")), "paused_by": cfg.get("paused_by"), "target": cfg.get("target_table") or None,
            "max_age_hours": alert.get("max_age_hours"), "always": bool(alert.get("always")),
            "runs": len(done), "ok": len(ok_runs), "failed": sum(r["status"] == FAILED for r in done),
            "rate": len(ok_runs) / len(done) if done else None,
            "last": last, "last_status": last_done and last_done["status"], "streak": streak,
            "fail_since": streak_start if last_done and last_done["status"] == FAILED else None,
            "last_error": WS._first_line(last_done.get("error")) if last_done and last_done["status"] == FAILED else "",
            "last_ok_at": _iso(last_ok_at), "hours_since_ok": _hours(last_ok_at, now),
            "running": bool(running), "stuck": bool(stuck), "stuck_minutes": stuck_min,
            "p50_s": p50, "p95_s": p95, "records_median": rec_med, "flags": flags,
            "timeline": [r.get("status") for r in reversed(rs[:12])],
            "durations": [r.get("seconds") for r in reversed(ok_runs[:20])],
            "links": links(jid, cfg, last),
        })
    rank = {FAILED: 0}
    out.sort(key=lambda r: (rank.get(r["last_status"], 2) - (1 if r["stuck"] else 0), 0 if r["flags"] else 1,
                            r["rate"] if r["rate"] is not None else 2, LAYER_ORDER.index(r["layer"]) if r["layer"] in LAYER_ORDER else 9,
                            r["name"]))
    return out


def flat_runs(runs: Dict[str, List[Dict[str, Any]]], cfgs: Dict[str, Dict[str, Any]], limit: int = 400) -> List[Dict[str, Any]]:
    """Thuần: mọi lần chạy của mọi job, mới nhất trước, kèm link."""
    rows = []
    for jid, rs in runs.items():
        layer = layer_of(jid)
        for r in rs:
            rows.append({**r, "job_id": jid, "layer": layer, "layer_label": LAYER_VI.get(layer, layer), "name": jid.split(".", 1)[1],
                         "links": links(jid, cfgs.get(jid, {}), r)})
    rows.sort(key=lambda r: str(r.get("started_at") or ""), reverse=True)
    return rows[:limit]


# ------------------------------------------------------------------ nhóm lỗi

_SIG = [
    (re.compile(r"s3a?://\S+"), "<s3>"),
    (re.compile(r"arn:aws:\S+"), "<arn>"),
    (re.compile(r"(?:[A-Za-z]:)?(?:/[\w.\-]+){2,}"), "<path>"),
    (re.compile(r"\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b", re.I), "<id>"),
    (re.compile(r"\bjr_[0-9a-f]+\b"), "<glue-run>"),
    (re.compile(r"\b[0-9a-f]{12,}\b", re.I), "<id>"),
    (re.compile(r"\d{4}-\d{2}-\d{2}[T ][\d:.]+(?:Z|[+-]\d{2}:?\d{2})?"), "<time>"),
    (re.compile(r"'[^']{0,200}'|\"[^\"]{0,200}\""), "<str>"),
    (re.compile(r"\b\d+(?:\.\d+)?\b"), "N"),
    (re.compile(r"\s+"), " "),
]


def signature(err: str) -> str:
    """Thuần: bỏ phần thay đổi giữa các lần (id, số, đường dẫn, chuỗi) để gom các lỗi cùng nguyên nhân."""
    s = WS._first_line(err, 400)
    for rx, rep in _SIG:
        s = rx.sub(rep, s)
    return s.strip()[:180]


def error_groups(rows: Iterable[Dict[str, Any]], top: int = 20) -> List[Dict[str, Any]]:
    groups: Dict[str, Dict[str, Any]] = {}
    for r in rows:
        if r.get("status") != FAILED:
            continue
        sig = signature(r.get("error") or "") or "(không có thông báo lỗi)"
        g = groups.setdefault(sig, {"signature": sig, "sample": r.get("error") or "", "count": 0, "jobs": set(),
                                    "first": r.get("started_at"), "last": r.get("started_at"), "last_run": r})
        g["count"] += 1
        g["jobs"].add(r["job_id"])
        if str(r.get("started_at") or "") < str(g["first"] or "~"):
            g["first"] = r.get("started_at")
        if str(r.get("started_at") or "") > str(g["last"] or ""):
            g["last"], g["last_run"], g["sample"] = r.get("started_at"), r, r.get("error") or g["sample"]
    out = [{**g, "jobs": sorted(g["jobs"]), "last_run": {k: g["last_run"].get(k) for k in ("job_id", "run_id", "links")}}
           for g in groups.values()]
    out.sort(key=lambda g: str(g["last"] or ""), reverse=True)   # cùng số lần: nhóm mới gặp lên trước
    out.sort(key=lambda g: -g["count"])
    return out[:top]


# ------------------------------------------------------------------ sự cố đang mở, trạng thái tầng, xu hướng

def incidents(alerts: List[Dict[str, Any]], health: List[Dict[str, Any]], now: dt.datetime) -> List[Dict[str, Any]]:
    """Thuần. Gộp cảnh báo trạng thái của watchdog (stale / backlog / nodata) với job đang hỏng và job chạy quá lâu."""
    by_id = {h["id"]: h for h in health}
    out = []
    for h in health:
        if h["last_status"] == FAILED:
            since = h.get("fail_since") or (h["last"] or {}).get("started_at")
            out.append({"kind": "failed", "level": "bad", "job_id": h["id"], "name": h["name"], "layer": h["layer"],
                        "since": since, "hours": _hours(_ts(since), now), "streak": h["streak"],
                        "detail": h.get("last_error") or "", "links": h["links"], "can_run": True})
        if h["stuck"]:
            r = h["last"] or {}
            out.append({"kind": "stuck", "level": "bad", "job_id": h["id"], "name": h["name"], "layer": h["layer"],
                        "since": r.get("started_at"), "hours": _hours(_ts(r.get("started_at")), now), "streak": 1,
                        "detail": f"RUNNING quá {h['stuck_minutes']} phút: máy hoặc Glue có thể đã chết giữa chừng.",
                        "links": h["links"], "run_id": r.get("run_id"), "can_stop": True})
    for a in alerts:
        kind, _, job = str(a.get("alert_id") or "").partition("#")
        if kind not in KIND_VI or not job:
            continue
        h = by_id.get(job, {})
        out.append({"kind": kind, "level": "warn", "job_id": job, "name": job.split(".", 1)[-1], "layer": layer_of(job),
                    "since": a.get("since"), "hours": _hours(_ts(a.get("since")), now), "streak": None,
                    "detail": _alert_detail(kind, h), "links": h.get("links") or links(job, {}), "can_run": kind != "nodata"})
    for i in out:
        i["label"] = KIND_VI[i["kind"]]
    out.sort(key=lambda i: (0 if i["level"] == "bad" else 1, str(i.get("since") or "~")))
    return out


def _alert_detail(kind: str, h: Dict[str, Any]) -> str:
    if kind == "stale":
        age = h.get("hours_since_ok")
        return (f"Lần chạy tốt gần nhất {age:.0f} giờ trước, ngưỡng {h.get('max_age_hours')} giờ." if age is not None
                else "Chưa có lần chạy tốt nào trong kỳ.")
    if kind == "backlog":
        return "Có manifest landing mà silver chưa xử lý quá ngưỡng backlog_hours: chuỗi kích silver hỏng hoặc đang tắt."
    return "Sink chạy đều nhưng nhiều lần liền không có tin mới: producer có thể đã dừng."


def layer_strip(health: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    out = []
    for layer in LAYER_ORDER:
        hs = [h for h in health if h["layer"] == layer]
        if not hs:
            continue
        oks = [h["last_ok_at"] for h in hs if h["last_ok_at"]]
        out.append({"layer": layer, "label": LAYER_VI[layer], "jobs": len(hs),
                    "ok": sum(h["last_status"] in OK for h in hs), "failing": sum(h["last_status"] == FAILED for h in hs),
                    "running": sum(h["running"] for h in hs), "idle": sum(h["runs"] == 0 for h in hs),
                    "last_ok_at": max(oks) if oks else None})
    return out


def daily(rows: Iterable[Dict[str, Any]], days: int, now: dt.datetime) -> List[Dict[str, Any]]:
    """Thuần: số lần chạy xong, lỗi, tỉ lệ thành công mỗi ngày (UTC), đủ `days` ngày kể cả ngày không chạy."""
    out = {(now.date() - dt.timedelta(days=i)).isoformat(): {"day": (now.date() - dt.timedelta(days=i)).isoformat(),
                                                             "ok": 0, "failed": 0} for i in range(days)}
    for r in rows:
        d = str(r.get("started_at") or "")[:10]
        if d in out and r.get("status") in DONE:
            out[d]["ok" if r["status"] in OK else "failed"] += 1
    for v in out.values():
        n = v["ok"] + v["failed"]
        v["rate"] = v["ok"] / n if n else None
    return [out[k] for k in sorted(out)]


def rate_between(rows: Iterable[Dict[str, Any]], start: dt.datetime, end: dt.datetime) -> Dict[str, Any]:
    done = [r for r in rows if r.get("status") in DONE and (t := _ts(r.get("started_at"))) and start <= t < end]
    ok = sum(r["status"] in OK for r in done)
    return {"runs": len(done), "failed": len(done) - ok, "rate": ok / len(done) if done else None}


def kpis(rows: List[Dict[str, Any]], health: List[Dict[str, Any]], now: dt.datetime) -> Dict[str, Any]:
    h24, d7 = dt.timedelta(hours=24), dt.timedelta(days=7)
    return {"day": rate_between(rows, now - h24, now), "prev_day": rate_between(rows, now - 2 * h24, now - h24),
            "week": rate_between(rows, now - d7, now), "prev_week": rate_between(rows, now - 2 * d7, now - d7),
            "running": sum(h["running"] for h in health), "failing": sum(h["last_status"] == FAILED for h in health),
            "jobs": len(health), "idle": sum(h["runs"] == 0 for h in health)}


# ------------------------------------------------------------------ độ tươi dữ liệu

def freshness(health: List[Dict[str, Any]], cfgs: Dict[str, Dict[str, Any]]) -> Dict[str, Any]:
    """Thuần. So lần chạy tốt gần nhất với `alert.max_age_hours` (như watchdog: lịch tắt thì cũ là chủ ý, không tính)."""
    by_ds: Dict[str, List[str]] = {}
    for jid, cfg in cfgs.items():
        if jid.startswith("slv.") and cfg.get("source_dataset"):
            by_ds.setdefault(cfg["source_dataset"], []).append(jid)
    rows = []
    for h in health:
        if h["layer"] not in ("src", "slv"):
            continue
        cfg = cfgs.get(h["id"], {})
        ds = WS.dataset_of(_conf(cfg)) if h["layer"] == "src" else cfg.get("source_dataset")
        max_age = h["max_age_hours"]
        if not max_age:
            state = "none"
        elif not (h["schedule_on"] and not h["paused"]) and not h["always"]:
            state = "off"
        elif h["hours_since_ok"] is None or h["hours_since_ok"] > float(max_age):
            state = "late"
        else:
            state = "ok"
        rows.append({"id": h["id"], "name": h["name"], "layer": h["layer"], "layer_label": h["layer_label"],
                     "dataset": ds, "target": h["target"] or (f"landing/{ds}" if ds and h["layer"] == "src" else None),
                     "last_ok_at": h["last_ok_at"], "hours_since_ok": h["hours_since_ok"], "max_age_hours": max_age,
                     "left_hours": round(float(max_age) - h["hours_since_ok"], 1) if max_age and h["hours_since_ok"] is not None else None,
                     "state": state, "schedule": h["schedule"], "schedule_on": h["schedule_on"], "paused": h["paused"],
                     "downstream": by_ds.get(ds, []) if h["layer"] == "src" and ds else [], "links": h["links"]})
    order = {"late": 0, "ok": 1, "off": 2, "none": 3}
    # Trong cùng trạng thái: sắp hết hạn trước; không khai ngưỡng thì dữ liệu cũ nhất (hoặc chưa từng có) trước
    rows.sort(key=lambda r: (order[r["state"]], r["left_hours"] if r["left_hours"] is not None else 1e9,
                             -(r["hours_since_ok"] if r["hours_since_ok"] is not None else 1e9), r["name"]))
    tracked = [r for r in rows if r["state"] in ("ok", "late")]
    return {"rows": rows, "summary": {"tracked": len(tracked), "late": sum(r["state"] == "late" for r in rows),
                                      "ok_share": (sum(r["state"] == "ok" for r in tracked) / len(tracked)) if tracked else None,
                                      "off": sum(r["state"] == "off" for r in rows), "none": sum(r["state"] == "none" for r in rows)}}


def maintenance_job(db: str, transforms=None, deployed: Optional[Iterable[str]] = None) -> Optional[str]:
    """track_a_gold -> xfm.gold.iceberg_maintenance nếu transform đó có và Glue job của nó đã dựng
    (silver chưa có job bảo trì riêng)."""
    transforms = WS.TRANSFORMS if transforms is None else transforms
    deployed = None if deployed is None else set(deployed)
    for layer in ("pretrain", "gold", "onto"):
        t = f"{layer}.iceberg_maintenance"
        if layer in db and t in transforms and (deployed is None or WS.transform_job(t) in deployed):
            return f"xfm.{t}"
    return None


def table_rows(rows: List[Dict[str, Any]], deployed: Optional[Iterable[str]] = None) -> List[Dict[str, Any]]:
    """Bảng Iceberg (ops.table_health, mới nhất mỗi bảng): cờ dễ hiểu + gợi ý việc cần làm."""
    out = []
    for r in rows:
        files, mb = PF._f(r.get("data_files")) or 0, PF._f(r.get("size_mb")) or 0
        rows_n, delta = PF._f(r.get("rows")), PF._f(r.get("rows_delta"))
        flags = []
        if files >= 50 and mb / max(files, 1) < 8:
            flags.append({"kind": "small_files", "text": f"{int(files)} file, TB {mb / max(files, 1):.1f} MB/file",
                          "hint": "Chạy iceberg_maintenance của tầng (gộp file)"})
        if (PF._f(r.get("delete_files")) or 0) >= 10:
            flags.append({"kind": "deletes", "text": f"{int(PF._f(r.get('delete_files')) or 0)} delete file",
                          "hint": "Chạy iceberg_maintenance (rewrite position deletes)"})
        if (PF._f(r.get("snapshots")) or 0) >= 100:
            flags.append({"kind": "snapshots", "text": f"{int(PF._f(r.get('snapshots')) or 0)} snapshot",
                          "hint": "Chạy iceberg_maintenance (expire snapshots)"})
        if rows_n == 0:
            flags.append({"kind": "empty", "text": "Bảng rỗng", "hint": "Kiểm job ghi bảng"})
        elif delta is not None and delta < 0:
            flags.append({"kind": "shrink", "text": f"Giảm {int(-delta):,} dòng so với hôm trước", "hint": "Kiểm có ghi đè / xoá nhầm"})
        out.append({"db": r.get("db"), "table": r.get("table_name"), "rows": rows_n, "rows_delta": delta, "files": files, "size_mb": mb,
                    "snapshots": PF._f(r.get("snapshots")), "last_write": r.get("last_write"), "flags": flags,
                    "maintenance": maintenance_job(str(r.get("db") or ""), deployed=deployed)})
    out.sort(key=lambda t: (0 if t["flags"] else 1, t["db"], str(t["table"])))
    return out


# ------------------------------------------------------------------ chi phí

SQL_FAILED_COST = ("SELECT count(*) AS runs, sum(usd_est) AS usd, sum(dpu_hours) AS dpu_hours FROM ops.job_run "
                   "WHERE state <> 'SUCCEEDED' AND started_at >= current_date - INTERVAL '{days}' DAY")


def sql_failed_cost(days: int) -> str:
    return SQL_FAILED_COST.format(days=O._days(days))


def cost_insights(month_rows: List[Dict[str, Any]], daily_rows: List[Dict[str, Any]], resources: List[Dict[str, Any]],
                  job_cost: List[Dict[str, Any]], failed: List[Dict[str, Any]], machines: Optional[List[Dict[str, Any]]],
                  top_components: int = 5) -> Dict[str, Any]:
    """Thuần. Chi tiêu tháng + dự báo, chi phí ngày xếp chồng theo thành phần, tài nguyên / job tốn nhất, gợi ý tiết kiệm."""
    base = PF.cost_view(month_rows, daily_rows)
    comp_total: Dict[str, float] = {}
    for r in daily_rows:
        comp_total[r["component"]] = comp_total.get(r["component"], 0.0) + (PF._f(r.get("usd")) or 0.0)
    top = [c for c, _ in sorted(comp_total.items(), key=lambda x: -x[1])[:top_components]]
    days: Dict[str, Dict[str, Any]] = {}
    for r in daily_rows:
        d = days.setdefault(r["day"], {"day": r["day"], **{c: 0.0 for c in top}, "Khác": 0.0, "total": 0.0})
        k = r["component"] if r["component"] in top else "Khác"
        v = PF._f(r.get("usd")) or 0.0
        d[k] += v
        d["total"] += v
    series = [days[k] for k in sorted(days)]
    spike = None
    if len(series) >= 8:
        last, prev = series[-2], series[-9:-2]  # ngày cuối thường chưa đủ (AWS báo trễ ~1 ngày): so ngày áp chót
        avg = sum(x["total"] for x in prev) / len(prev)
        if avg > 0 and last["total"] > 1.5 * avg:
            spike = {"day": last["day"], "usd": last["total"], "avg7": avg, "ratio": last["total"] / avg}
    running = {m["id"]: m for m in machines or [] if m.get("state") == "running"}
    res = []
    for r in resources[:15]:
        rid = str(r.get("resource_id") or "")
        res.append({"component": r.get("component"), "service": r.get("service"), "usage_type": r.get("usage_type"),
                    "resource": rid.rsplit("/", 1)[-1].rsplit(":", 1)[-1] or "(dùng chung)", "usd": PF._f(r.get("usd")) or 0.0,
                    "running": True if rid.rsplit("/", 1)[-1] in running else None})
    jobs = [{"layer": r.get("layer"), "entry": r.get("entry"), "runs": int(PF._f(r.get("runs")) or 0), "usd": PF._f(r.get("usd")) or 0.0,
             "usd_per_run": (PF._f(r.get("usd")) or 0.0) / max(1, int(PF._f(r.get("runs")) or 0)), "p50_s": PF._f(r.get("p50_s")),
             "dpu_hours": PF._f(r.get("dpu_hours"))} for r in job_cost[:20]]
    f = failed[0] if failed else {}
    fail = {"runs": int(PF._f(f.get("runs")) or 0), "usd": PF._f(f.get("usd")) or 0.0, "dpu_hours": PF._f(f.get("dpu_hours")) or 0.0}
    tips = []
    if base["forecast"] is not None and base["forecast"] > base["budget"]:
        tips.append({"level": "bad", "text": f"Dự báo {base['forecast']:.0f} USD, vượt ngân sách {base['budget']:.0f} USD.",
                     "hint": f"Thành phần tốn nhất 30 ngày: {top[0] if top else '-'}."})
    elif base["forecast"] is not None and base["forecast"] >= 0.9 * base["budget"]:
        tips.append({"level": "warn", "text": f"Dự báo {base['forecast']:.1f} USD, sát ngân sách {base['budget']:.0f} USD "
                                              f"({base['forecast'] / base['budget']:.0%}).",
                     "hint": f"Thành phần tốn nhất 30 ngày: {top[0] if top else '-'}."})
    if res and base["spent"] and res[0]["usd"] >= 0.25 * base["spent"]:
        tips.append({"level": "warn", "text": f"{res[0]['resource']} ({res[0]['component']}) chiếm {res[0]['usd'] / base['spent']:.0%} "
                                              f"chi phí tháng ({res[0]['usd']:.2f} USD).",
                     "hint": "Nếu không dùng thường xuyên thì bật theo phiên (vd. Neptune: scripts/neptune-session.ps1 stop)."})
    if spike:
        tips.append({"level": "warn", "text": f"Ngày {spike['day']} tốn {spike['usd']:.2f} USD, gấp {spike['ratio']:.1f} lần TB 7 ngày trước.",
                     "hint": "Xem bảng tài nguyên tốn nhất để tìm thứ bật quên tắt."})
    if fail["usd"] >= 0.5:
        tips.append({"level": "warn", "text": f"{fail['runs']} lần chạy lỗi tốn {fail['usd']:.2f} USD ({fail['dpu_hours']:.1f} DPU-giờ).",
                     "hint": "Sửa nhóm lỗi lặp lại ở tab Lần chạy trước khi chạy lại hàng loạt."})
    for m in (machines or []):
        if m.get("state") == "running" and m.get("name") not in ("kafka",):
            tips.append({"level": "info", "text": f"Máy {m['name']} ({m.get('type')}) đang chạy.",
                         "hint": "Không dùng thì tắt bằng scripts/portal.ps1 stop (máy Kafka giữ Postgres nguồn: không tắt)."})
    return {**base, "components_top": top, "daily_stacked": series, "spike": spike, "resources": res, "jobs": jobs,
            "failed": fail, "tips": tips}


# ------------------------------------------------------------------ chi phí theo nhóm nguồn

SQL_JOB_COST_DAILY = ("SELECT CAST(date(started_at) AS varchar) AS day, layer, entry, sum(usd_est) AS usd FROM ops.job_run "
                      "WHERE started_at >= current_date - INTERVAL '{days}' DAY GROUP BY 1, 2, 3")
LAYER_GROUP = {"gold": "Gold / ontology", "ontology": "Gold / ontology", "pretrain": "Gold / ontology", "ops": "Vận hành"}
MAINTENANCE = "Bảo trì Iceberg"
_SRC_DIR = re.compile(r"sourcing_etl/sources/([^/]+)/")
_SLV_DIR = re.compile(r"silver_etl/entries/([^/]+)/")


def sql_job_cost_daily(days: int) -> str:
    return SQL_JOB_COST_DAILY.format(days=O._days(days))


def _domain(s: str) -> str:
    return s.split("/")[0].split("_")[0]


def source_groups(cfgs: Dict[str, List[Dict[str, Any]]]) -> Tuple[Dict[str, str], Dict[str, str]]:
    """Thuần. Nhóm nguồn = thư mục của entry trong sourcing_etl/sources/<nhóm>/. Entry silver vào nhóm của entry nguồn
    ghi ra dataset nó đọc (source_dataset); không nối được thì theo thư mục silver_etl/entries/<nhóm>/."""
    src: Dict[str, str] = {}
    by_ds: Dict[str, str] = {}
    for it in cfgs.get("src", []):
        conf = WS._config(it)
        ds = WS.dataset_of(conf)
        m = _SRC_DIR.search(str(it.get("config_path") or ""))
        g = m.group(1) if m else _domain(ds or it["job_name"])
        src[it["job_name"]] = g
        if ds:
            by_ds.setdefault(ds, g)
    slv: Dict[str, str] = {}
    for it in cfgs.get("slv", []):
        ds = it.get("source_dataset") or WS.dataset_of(WS._config(it))
        m = _SLV_DIR.search(str(it.get("config_path") or ""))
        slv[it["job_name"]] = by_ds.get(ds or "") or (m.group(1) if m else _domain(ds or it["job_name"]))
    return src, slv


def job_group(layer: str, entry: str, src: Dict[str, str], slv: Dict[str, str]) -> str:
    entry = str(entry or "")
    if entry == "maintenance" or entry.endswith("iceberg_maintenance"):
        return MAINTENANCE
    if layer == "source":
        return src.get(entry) or "Khác"
    if layer == "silver":
        return slv.get(entry) or "Khác"
    return LAYER_GROUP.get(layer, "Khác")


def group_cost(job_cost: List[Dict[str, Any]], job_daily: List[Dict[str, Any]], cfgs: Dict[str, List[Dict[str, Any]]],
               top: int = 6) -> Dict[str, Any]:
    """Thuần. Chi phí Glue gộp theo nhóm nguồn (berka, cards, corebank...): bảng + chuỗi ngày xếp chồng (top nhóm + Khác)."""
    src, slv = source_groups(cfgs)
    g: Dict[str, Dict[str, Any]] = {}
    for r in job_cost:
        k = job_group(str(r.get("layer") or ""), str(r.get("entry") or ""), src, slv)
        x = g.setdefault(k, {"group": k, "usd": 0.0, "runs": 0, "records": 0.0, "jobs": 0, "src": 0, "slv": 0})
        x["usd"] += PF._f(r.get("usd")) or 0.0
        x["runs"] += int(PF._f(r.get("runs")) or 0)
        x["records"] += PF._f(r.get("records")) or 0.0
        x["jobs"] += 1
        x["src"] += r.get("layer") == "source"
        x["slv"] += r.get("layer") == "silver"
    total = sum(x["usd"] for x in g.values())
    rows = sorted(g.values(), key=lambda x: (-x["usd"], x["group"]))
    for x in rows:
        x["usd_per_run"] = x["usd"] / x["runs"] if x["runs"] else None
        x["usd_per_m_records"] = x["usd"] / x["records"] * 1e6 if x["records"] else None
        x["share"] = x["usd"] / total if total else None
    names = [x["group"] for x in rows if x["usd"] > 0][:top]
    days: Dict[str, Dict[str, Any]] = {}
    for r in job_daily:
        k = job_group(str(r.get("layer") or ""), str(r.get("entry") or ""), src, slv)
        d = days.setdefault(str(r.get("day")), {"day": str(r.get("day")), **{n: 0.0 for n in names}, "Khác": 0.0})
        d[k if k in names else "Khác"] += PF._f(r.get("usd")) or 0.0
    return {"groups": rows, "group_top": names, "group_daily": [days[k] for k in sorted(days)], "glue_usd": total}


# ------------------------------------------------------------------ streaming: tiền từng job (chia tiền máy Kafka theo CPU)

KAFKA_COMPONENT = "Máy nguồn (Kafka)"
# (id, tên, cgroup trên máy: unit systemd hoặc tên container compose, loại, entry job_run để lấy số bản ghi)
STREAM_UNITS: Tuple[Tuple[str, str, str, str, Optional[str]], ...] = (
    ("cards-stream", "Producer giao dịch thẻ", "fingraph-cards-stream.service", "job", None),
    ("kafka-sink", "Kafka → lake (kafka-sink)", "fingraph-kafka-sink.service", "job", "cards_authorizations"),
    ("stream-iceberg", "Kafka → Iceberg staging", "fingraph-stream-iceberg.service", "job", None),
    ("stream-dynamo", "Iceberg → DynamoDB", "fingraph-stream-dynamo.service", "job", None),
    ("clickhouse", "ClickHouse: ingest + rule", "fingraph-clickhouse-1", "job", None),
    ("corebank-sim", "Mô phỏng corebank", "fingraph-corebank-sim.service", "job", None),
    ("redpanda", "Redpanda (broker)", "fingraph-redpanda-1", "shared", None),
    ("corebank-db", "Postgres corebank", "fingraph-corebank-db-1", "shared", None),
    ("grafana", "Grafana", "fingraph-grafana-1", "shared", None),
    ("console", "Redpanda Console", "fingraph-console-1", "shared", None),
)
# Job chạy theo lô (unit .service static, timer kích): lần đo 30 giây lúc trúng lô lúc lỡ -> luôn tính theo thời gian chạy (job_log)
STREAM_BATCH_JOBS = {"fingraph-kafka-sink.service": "src.cards_authorizations"}           # health 7 ngày (RUN# src-job-log)
STREAM_BATCH_STAGE = {"fingraph-stream-dynamo.service": "stm.card_profile_dynamo"}         # RUN# 24 giờ (PF.stage_runs)


def batch_from_runs(items: List[Dict[str, Any]]) -> Optional[Dict[str, float]]:
    """Thuần. RUN# (started_at, ended_at) -> số lần mỗi ngày (theo khoảng thời gian các lần chạy phủ) và trung vị giây mỗi lần."""
    secs, starts = [], []
    for it in items:
        try:
            a = dt.datetime.fromisoformat(str(it["started_at"]))
            b = dt.datetime.fromisoformat(str(it["ended_at"]))
        except (KeyError, ValueError):
            continue
        starts.append(a)
        secs.append(max(0.0, (b - a).total_seconds()))
    if len(secs) < 2:
        return None
    span_h = max((max(starts) - min(starts)).total_seconds() / 3600, 1 / 60)
    secs.sort()
    return {"runs_day": len(secs) / span_h * 24, "p50_s": secs[len(secs) // 2]}
USAGE_WINDOW_S = 30
# Lệnh cố định (không nhận tham số): đọc usage_usec của mọi cgroup dưới system.slice hai lần cách nhau 30 giây.
USAGE_SCRIPT = (
    "cd /sys/fs/cgroup/system.slice && snap() { for d in */; do f=\"$d/cpu.stat\"; [ -f \"$f\" ] && "
    "echo \"$1 ${d%/} $(awk '/^usage_usec/{print $2}' \"$f\")\"; done; }; "
    f"snap A; sleep {USAGE_WINDOW_S}; snap B; "
    "docker ps --no-trunc --format 'ID {{.ID}} {{.Names}}'; echo \"NPROC $(nproc)\""
)


def kafka_usd_day(daily_rows: List[Dict[str, Any]]) -> Optional[float]:
    """Tiền máy Kafka TB mỗi ngày trong kỳ (CUR, thành phần Máy nguồn); bỏ ngày cuối (AWS báo trễ, thường chưa đủ)."""
    per = {}
    for r in daily_rows:
        if r.get("component") == KAFKA_COMPONENT:
            per[str(r["day"])] = per.get(str(r["day"]), 0.0) + (PF._f(r.get("usd")) or 0.0)
    days = sorted(per)[:-1] if len(per) > 1 else sorted(per)
    return sum(per[d] for d in days) / len(days) if days else None


def parse_usage(output: str, window_s: float = USAGE_WINDOW_S) -> Dict[str, Any]:
    """Thuần. Kết quả USAGE_SCRIPT -> % CPU của cả máy theo cgroup (container đổi tên bằng docker ps)."""
    a: Dict[str, int] = {}
    b: Dict[str, int] = {}
    names: Dict[str, str] = {}
    nproc = 1
    for line in (output or "").splitlines():
        p = line.split()
        if len(p) == 3 and p[0] in ("A", "B") and p[2].isdigit():
            (a if p[0] == "A" else b)[p[1]] = int(p[2])
        elif len(p) == 3 and p[0] == "ID":
            names[f"docker-{p[1]}.scope"] = p[2]
        elif len(p) == 2 and p[0] == "NPROC" and p[1].isdigit():
            nproc = max(1, int(p[1]))
    cap = window_s * 1e6 * nproc
    cpu = {}
    for k, v in b.items():
        used = v - a[k] if k in a else v   # unit bắt đầu chạy trong lúc đo (vd. kafka-sink theo lô): tính từ 0
        if used > 0:
            cpu[names.get(k, k)] = used / cap
    return {"cpu": cpu, "nproc": nproc, "window_s": window_s}


def stream_tiles(usage: Optional[Dict[str, Any]], usd_day: Optional[float], job_cost: List[Dict[str, Any]],
                 days: int, batch: Optional[Dict[str, Dict[str, float]]] = None) -> Dict[str, Any]:
    """Thuần. Tiền từng job streaming: % CPU máy Kafka lúc đo, USD/ngày chia theo CPU, bản ghi và USD / 1 triệu bản ghi.
    Job theo lô bị lỡ lúc đo (batch: runs_day, p50_s) -> ước tính: thời gian chạy mỗi ngày trên một nhân / số nhân.
    Phần CPU còn lại (hệ điều hành, nhàn rỗi) vẫn tính tiền: hiện riêng để tổng khớp tiền máy."""
    rec = {str(r.get("entry")): PF._f(r.get("records")) for r in job_cost if r.get("layer") == "source"}
    cpu = (usage or {}).get("cpu") or {}
    nproc = (usage or {}).get("nproc") or 2
    batch = batch or {}
    tiles, used, est_total = [], 0.0, 0.0
    for sid, label, unit, kind, entry in STREAM_UNITS:
        c, est = cpu.get(unit), False
        b = batch.get(unit)
        if usage and b:
            c, est = min(1.0, b["runs_day"] * b["p50_s"] / 86400 / nproc), True
            est_total += c
        used += 0.0 if est else (c or 0.0)
        usd = usd_day * c if usage and usd_day is not None and c is not None else (0.0 if usage and usd_day is not None else None)
        n = rec.get(entry) if entry else None
        tiles.append({"id": sid, "label": label, "unit": unit, "kind": kind, "cpu": c if usage else None, "usd_day": usd, "estimated": est,
                      "records": n, "usd_per_m_records": (usd * days / n * 1e6) if usd and n else None})
    sampled = sum(v for k, v in cpu.items() if k not in batch)       # lần đo của job theo lô thay bằng ước tính
    other = max(0.0, sampled - used) if usage else None
    idle = max(0.0, 1.0 - sampled - est_total) if usage else None
    return {"tiles": tiles, "usd_day": usd_day, "measured_at": (usage or {}).get("at"), "window_s": (usage or {}).get("window_s"),
            "other": None if other is None else {"cpu": other, "usd_day": usd_day * other if usd_day is not None else None},
            "idle": None if idle is None else {"cpu": idle, "usd_day": usd_day * idle if usd_day is not None else None}}


# ------------------------------------------------------------------ hiệu năng Spark

def sql_spark_daily(days: int = 30) -> str:
    return (f"SELECT entry, glue_job, CAST(date(started_at) AS varchar) AS day, approx_percentile(seconds, 0.5) AS p50_s, "
            f"count(*) AS runs, sum(coalesce(tasks_failed, 0)) AS tasks_failed FROM ops.spark_usage "
            f"WHERE started_at >= current_date - INTERVAL '{O._days(days)}' DAY GROUP BY 1, 2, 3 ORDER BY 3")


def spark_view(summary: List[Dict[str, Any]], per_day: List[Dict[str, Any]], job_cost: List[Dict[str, Any]],
               today: Optional[dt.date] = None) -> Dict[str, Any]:
    """Thuần. Cấp máy (spark_verdict) + xu hướng: p50 7 ngày gần nhất so với p50 cả 30 ngày (> 1,3 lần = chậm dần)."""
    today = today or dt.date.today()
    cut = (today - dt.timedelta(days=7)).isoformat()
    by_entry: Dict[str, List[Dict[str, Any]]] = {}
    for r in per_day:
        by_entry.setdefault(str(r.get("entry")), []).append(r)
    cost = {str(r.get("entry")): r for r in job_cost}
    rows = []
    for r in summary:
        e = str(r.get("entry"))
        pts = sorted(by_entry.get(e, []), key=lambda x: str(x.get("day")))
        all_p = [PF._f(x.get("p50_s")) for x in pts if PF._f(x.get("p50_s")) is not None]
        recent = [PF._f(x.get("p50_s")) for x in pts if str(x.get("day")) >= cut and PF._f(x.get("p50_s")) is not None]
        base, now_p = _pct(all_p, 0.5), _pct(recent, 0.5)
        trend = (now_p / base) if base and now_p and len(all_p) >= 4 and recent else None
        c = cost.get(e, {})
        rows.append({"job": r.get("glue_job"), "entry": e, "runs": PF._f(r.get("runs")), "workers": PF._f(r.get("workers")),
                     "worker_type": r.get("worker_type"), "cpu_avg": PF._f(r.get("cpu_avg")), "heap_max": PF._f(r.get("heap_max")),
                     "tasks_failed": PF._f(r.get("tasks_failed")), "seconds": PF._f(r.get("seconds")),
                     "read_gb": PF._f(r.get("read_gb")), "write_gb": PF._f(r.get("write_gb")), "verdict": O.spark_verdict(r),
                     "trend": trend, "slower": bool(trend and trend > 1.3),
                     "series": [{"day": x.get("day"), "p50_s": PF._f(x.get("p50_s"))} for x in pts],
                     "usd": PF._f(c.get("usd")), "dpu_hours": PF._f(c.get("dpu_hours"))})
    rows.sort(key=lambda x: (0 if x["slower"] else 1, 0 if x["verdict"].startswith(("Thiếu", "CPU")) else 1, -(x["usd"] or 0)))
    return {"rows": rows, "summary": {"jobs": len(rows), "slower": sum(r["slower"] for r in rows),
                                      "under": sum(r["verdict"].startswith(("Thiếu", "CPU")) for r in rows),
                                      "over": sum(r["verdict"].startswith("Dư") for r in rows)}}


def jsonable(x: Any) -> Any:
    """Decimal của DynamoDB -> số; datetime -> ISO (FastAPI tự làm phần lớn, phần trong set / tuple thì không)."""
    return json.loads(json.dumps(x, default=lambda v: float(v) if type(v).__name__ == "Decimal" else str(v)))
