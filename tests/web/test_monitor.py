"""Giám sát nền tảng bản 2: các hàm thuần trong apps/web/monitor.py (không gọi AWS)."""

import datetime as dt
import json

import pytest

pytest.importorskip("fastapi")

from apps.web import monitor as MN  # noqa: E402

NOW = dt.datetime(2026, 12, 25, 12, 0, tzinfo=dt.timezone.utc)


def run(status, hours_ago, secs=60.0, records=100.0, err="", rid=None, **kw):
    t = NOW - dt.timedelta(hours=hours_ago)
    return {"run_id": rid or f"r{hours_ago}", "status": status, "started_at": t.isoformat(),
            "ended_at": (t + dt.timedelta(seconds=secs)).isoformat(), "seconds": secs, "records": records, "error": err,
            "glue_job": kw.get("glue_job"), "glue_run_id": kw.get("glue_run_id"), "execution_arn": kw.get("arn")}


def cfg(**kw):
    base = {"enabled": True, "schedule_enabled": True, "schedule_expression": "cron(0 18 * * ? *)"}
    alert = kw.pop("alert", None)
    if alert:
        base["config"] = json.dumps({"alert": alert, "target": {"dataset": kw.pop("dataset", "corebank/trans")}})
    return {**base, **kw}


# ------------------------------------------------------------------ sức khoẻ job

def test_job_dang_loi_len_dau_kem_chuoi_va_loi_dau_tien():
    cfgs = {"src.a": cfg(job_name="a"), "src.b": cfg(job_name="b")}
    runs = {"src.a": [run("SUCCESS", h) for h in (1, 25, 49)],
            "src.b": [run("FAILED", 1, err="Boom\nTraceback x"), run("FAILED", 25, err="Boom"), run("SUCCESS", 49)]}
    h = MN.job_health(cfgs, runs, NOW)
    assert [r["id"] for r in h] == ["src.b", "src.a"]
    b = h[0]
    assert b["last_status"] == "FAILED" and b["streak"] == 2 and b["rate"] == pytest.approx(1 / 3)
    assert b["fail_since"] == runs["src.b"][1]["started_at"]       # lần lỗi đầu tiên của chuỗi hiện tại
    assert b["last_error"] == "Boom"                               # chỉ dòng đầu, bỏ traceback
    assert b["hours_since_ok"] == pytest.approx(49, abs=0.1)
    assert b["timeline"] == ["SUCCESS", "FAILED", "FAILED"]          # cũ -> mới


def test_co_cham_bat_thuong_va_ban_ghi_bat_thuong():
    normal = [run("SUCCESS", h, secs=60, records=1000) for h in range(2, 8)]
    h = MN.job_health({"src.x": cfg(job_name="x")}, {"src.x": [run("SUCCESS", 1, secs=300, records=0), *normal]}, NOW)[0]
    assert {f["kind"] for f in h["flags"]} == {"slow", "zero"}
    h = MN.job_health({"src.x": cfg(job_name="x")}, {"src.x": [run("SUCCESS", 1, secs=70, records=300), *normal]}, NOW)[0]
    assert [f["kind"] for f in h["flags"]] == ["drop"]
    # NO_DATA không phải "0 bản ghi bất thường" (nguồn không có gì mới là chuyện bình thường)
    h = MN.job_health({"src.x": cfg(job_name="x")}, {"src.x": [run("NO_DATA", 1, secs=50, records=0), *normal]}, NOW)[0]
    assert h["flags"] == []


def test_job_chay_qua_lau_la_stuck_theo_timeout():
    c = cfg(job_name="x", config=json.dumps({"runtime": {"timeout_minutes": 120}}))
    h = MN.job_health({"src.x": c}, {"src.x": [run("RUNNING", 5)]}, NOW)[0]
    assert h["running"] and h["stuck"] and h["stuck_minutes"] == 240
    h = MN.job_health({"src.x": c}, {"src.x": [run("RUNNING", 1)]}, NOW)[0]
    assert h["running"] and not h["stuck"]


def test_job_chua_chay_lan_nao():
    h = MN.job_health({"slv.y": cfg(job_name="y")}, {}, NOW)[0]
    assert h["runs"] == 0 and h["rate"] is None and h["last"] is None and h["layer"] == "slv"


# ------------------------------------------------------------------ ORCH# không có RUN#

def test_merge_runs_giu_lan_khoi_dong_hong():
    since = NOW - dt.timedelta(days=7)
    items = [{"run_key": "RUN#2026-12-25T10:00:00+00:00#r1", "run_id": "r1", "status": "SUCCESS", "started_at": "2026-12-25T10:00:00+00:00"}]
    orch = {"r1": {"execution_arn": "arn:1", "trigger": {"type": "schedule"}},
            "r2": {"orch_status": "START_FAILED", "requested_at": "2026-12-25T11:00:00+00:00", "err": "AccessDenied: x"},
            "r3": {"orch_status": "START_FAILED", "requested_at": "2026-12-01T11:00:00+00:00"},   # ngoài kỳ
            "r4": {"orch_status": "STARTED", "requested_at": "2026-12-25T11:30:00+00:00"}}        # chưa có RUN#: bỏ qua
    rows = MN.merge_runs(items, orch, since)
    assert [(r["run_id"], r["status"]) for r in rows] == [("r2", "FAILED"), ("r1", "SUCCESS")]
    assert rows[0]["error"].startswith("AccessDenied") and rows[1]["execution_arn"] == "arn:1" and rows[1]["trigger"] == "schedule"


# ------------------------------------------------------------------ nhóm lỗi

def test_loi_chi_khac_id_duoc_gom_mot_nhom():
    a = MN.signature("Table s3://lake/x/part-0001.parquet not found for run jr_0123456789abcdef0123 at 2026-12-25T10:00:00Z")
    b = MN.signature("Table s3://lake/y/part-0099.parquet not found for run jr_ffffffffffffffffffff at 2026-12-24T09:00:00Z")
    assert a == b
    rows = [{"job_id": "src.a", "status": "FAILED", "error": "Timeout after 300 seconds", "started_at": "2026-12-25T01:00:00"},
            {"job_id": "src.b", "status": "FAILED", "error": "Timeout after 120 seconds", "started_at": "2026-12-25T02:00:00"},
            {"job_id": "src.a", "status": "FAILED", "error": "KeyError: 'amount'", "started_at": "2026-12-25T03:00:00"},
            {"job_id": "src.a", "status": "SUCCESS", "error": "", "started_at": "2026-12-25T04:00:00"}]
    g = MN.error_groups(rows)
    assert [x["count"] for x in g] == [2, 1]
    assert g[0]["jobs"] == ["src.a", "src.b"] and g[0]["first"] == "2026-12-25T01:00:00" and g[0]["last"] == "2026-12-25T02:00:00"
    assert g[0]["last_run"]["job_id"] == "src.b"


# ------------------------------------------------------------------ sự cố đang mở

def test_su_co_gop_watchdog_va_job_loi():
    cfgs = {"src.a": cfg(job_name="a", alert={"max_age_hours": 26}), "src.b": cfg(job_name="b")}
    h = MN.job_health(cfgs, {"src.a": [run("SUCCESS", 40)], "src.b": [run("FAILED", 2, err="Boom")]}, NOW)
    alerts = [{"alert_id": "stale#src.a", "state": "ALERT", "since": (NOW - dt.timedelta(hours=14)).isoformat()},
              {"alert_id": "backlog#slv.c", "state": "ALERT", "since": (NOW - dt.timedelta(hours=3)).isoformat()},
              {"alert_id": "fail#src.b#RUN#x"}]   # dạng sự kiện (once): không phải trạng thái mở
    inc = MN.incidents(alerts, h, NOW)
    assert [(i["kind"], i["job_id"], i["level"]) for i in inc] == [
        ("failed", "src.b", "bad"), ("stale", "src.a", "warn"), ("backlog", "slv.c", "warn")]
    assert inc[0]["detail"] == "Boom" and inc[0]["can_run"]
    assert "40 giờ" in inc[1]["detail"] and "26" in inc[1]["detail"]
    assert inc[2]["links"]["workspace"] == "/jobs/slv.c"


# ------------------------------------------------------------------ độ tươi

def test_do_tuoi_bo_qua_job_lich_tat():
    cfgs = {"src.late": cfg(job_name="late", alert={"max_age_hours": 26}),
            "src.fresh": cfg(job_name="fresh", alert={"max_age_hours": 26}, dataset="corebank/card"),
            "src.off": cfg(job_name="off", alert={"max_age_hours": 26}, schedule_enabled=False),
            "src.none": cfg(job_name="none"),
            "slv.card": {"enabled": True, "source_dataset": "corebank/card", "target_table": "track_a_silver.card"}}
    runs = {"src.late": [run("SUCCESS", 30)], "src.fresh": [run("SUCCESS", 2)], "src.off": [run("SUCCESS", 300)]}
    f = MN.freshness(MN.job_health(cfgs, runs, NOW), cfgs)
    st = {r["id"]: r["state"] for r in f["rows"]}
    assert st == {"src.late": "late", "src.fresh": "ok", "src.off": "off", "src.none": "none", "slv.card": "none"}
    assert f["rows"][0]["id"] == "src.late" and f["rows"][0]["left_hours"] == pytest.approx(-4, abs=0.1)
    fresh = next(r for r in f["rows"] if r["id"] == "src.fresh")
    assert fresh["downstream"] == ["slv.card"]                       # bảng nguồn trễ thì silver nào bị ảnh hưởng
    assert f["summary"] == {"tracked": 2, "late": 1, "ok_share": 0.5, "off": 1, "none": 2}


def test_bang_iceberg_co_goi_y_bao_tri():
    rows = MN.table_rows([
        {"db": "track_a_gold", "table_name": "t1", "rows": 10, "data_files": 200, "size_mb": 100, "delete_files": 0, "snapshots": 5},
        {"db": "track_a_silver", "table_name": "t2", "rows": 100, "rows_delta": -40, "data_files": 2, "size_mb": 50},
        {"db": "track_a_gold", "table_name": "t3", "rows": 100, "data_files": 2, "size_mb": 50}])
    assert [t["table"] for t in rows] == ["t1", "t2", "t3"]                    # có cờ lên trước
    assert rows[0]["flags"][0]["kind"] == "small_files" and rows[0]["maintenance"] == "xfm.gold.iceberg_maintenance"
    assert rows[1]["flags"][0]["kind"] == "shrink" and rows[1]["maintenance"] is None   # silver chưa có job bảo trì
    assert rows[2]["flags"] == []


# ------------------------------------------------------------------ xu hướng / KPI / tầng

def test_daily_du_ngay_va_kpi_so_ky_truoc():
    rows = [{"status": "SUCCESS", "started_at": (NOW - dt.timedelta(hours=h)).isoformat()} for h in (1, 2, 30)] + \
           [{"status": "FAILED", "started_at": (NOW - dt.timedelta(hours=3)).isoformat()}]
    d = MN.daily(rows, 3, NOW)
    assert [x["day"] for x in d] == ["2026-12-23", "2026-12-24", "2026-12-25"]
    assert d[-1] == {"day": "2026-12-25", "ok": 2, "failed": 1, "rate": pytest.approx(2 / 3)} and d[0]["rate"] is None
    k = MN.kpis(rows, [], NOW)
    assert k["day"]["runs"] == 3 and k["prev_day"]["runs"] == 1 and k["day"]["rate"] == pytest.approx(2 / 3)


def test_layer_strip_theo_thu_tu_tang():
    cfgs = {"slv.b": cfg(job_name="b"), "src.a": cfg(job_name="a"), "xfm.gold.x": {"job_name": "gold.x"}}
    h = MN.job_health(cfgs, {"src.a": [run("FAILED", 1)], "slv.b": [run("SUCCESS", 1)]}, NOW)
    s = MN.layer_strip(h)
    assert [(x["layer"], x["failing"], x["ok"], x["idle"]) for x in s] == [("src", 1, 0, 0), ("slv", 0, 1, 0), ("gold", 0, 0, 1)]


# ------------------------------------------------------------------ link

def test_link_github_va_console():
    l = MN.links("src.corebank_trans", {"config_path": "sourcing_etl/sources/corebank/corebank_trans.yml"},
                 {"glue_job": "fingraph-dev-src-spark", "glue_run_id": "jr_abc", "execution_arn": "arn:aws:states:x"},
                 region="ap-southeast-1", repo="o/r")
    assert l["yaml"] == "https://github.com/o/r/blob/main/sourcing_etl/sources/corebank/corebank_trans.yml"
    assert l["yaml_edit"].startswith("https://github.com/o/r/edit/main/")
    assert l["glue_run"].endswith("#/job/fingraph-dev-src-spark/run/jr_abc") and "jr_abc" in l["logs"]
    assert l["sfn"].endswith("/details/arn:aws:states:x") and "src-job-config" in l["ddb_config"]
    x = MN.links("xfm.gold.aml_detect", {}, None, region="ap-southeast-1", repo="o/r")
    assert x["glue_job"].endswith("/editor/job/fingraph-dev-gold-spark/runs") and x["yaml"].endswith("transforms/main.py")
    assert all(v.startswith(("https://ap-southeast-1.console.aws.amazon.com/", "https://github.com/", "/jobs/")) for v in l.values())


def test_chi_mo_console_trong_vung():
    assert MN.console_destination_ok(f"https://{MN.D.REGION}.console.aws.amazon.com/glue/home")
    assert not MN.console_destination_ok("https://evil.example.com/")
    assert not MN.console_destination_ok("https://us-east-1.console.aws.amazon.com/iam/home")


# ------------------------------------------------------------------ chi phí, Spark

def test_chi_phi_xep_chong_dot_bien_va_lan_loi_ton_tien():
    days = [f"2026-12-{d:02d}" for d in range(10, 20)]
    daily = [{"day": d, "component": c, "usd": u} for d in days for c, u in (("Glue", 1.0), ("EC2", 0.5), ("S3", 0.1))]
    daily = [r if not (r["day"] == "2026-12-18" and r["component"] == "Glue") else {**r, "usd": 6.0} for r in daily]
    out = MN.cost_insights([{"month": "2026-12-01", "usd": "40", "last_day": "2026-12-19"}], daily,
                           [{"component": "EC2", "service": "AmazonEC2", "usage_type": "BoxUsage", "resource_id": "i-1", "usd": 9}],
                           [{"layer": "gold", "entry": "aml_detect", "runs": 4, "usd": 2.0}],
                           [{"runs": 3, "usd": 1.2, "dpu_hours": 2.7}],
                           [{"id": "i-1", "name": "portal", "state": "running", "type": "t3.small"}], top_components=2)
    assert out["components_top"] == ["Glue", "EC2"] and set(out["daily_stacked"][0]) == {"day", "Glue", "EC2", "Khác", "total"}
    assert out["spike"]["day"] == "2026-12-18" and out["spike"]["ratio"] > 1.5     # so ngày áp chót (ngày cuối AWS báo chưa đủ)
    assert out["resources"][0]["running"] is True and out["jobs"][0]["usd_per_run"] == pytest.approx(0.5)
    kinds = " ".join(t["text"] for t in out["tips"])
    assert "gấp" in kinds and "3 lần chạy lỗi" in kinds and "portal" in kinds


def test_spark_cham_dan():
    per_day = [{"entry": "x", "day": f"2026-12-{d:02d}", "p50_s": 100} for d in range(1, 15)] + \
              [{"entry": "x", "day": f"2026-12-{d:02d}", "p50_s": 200} for d in range(20, 25)]
    v = MN.spark_view([{"glue_job": "j", "entry": "x", "runs": 19, "cpu_avg": 0.5, "heap_max": 0.5, "workers": 2}], per_day,
                      [{"entry": "x", "usd": 3.0}], today=dt.date(2026, 12, 25))
    r = v["rows"][0]
    assert r["slower"] and r["trend"] == pytest.approx(2.0) and r["usd"] == 3.0 and v["summary"]["slower"] == 1
