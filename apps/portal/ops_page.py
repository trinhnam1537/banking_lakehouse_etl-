"""Trang Vận hành hệ thống cho Data engineer, SA, người quản trị data lake: hiện trạng, job, Spark, chi phí, bảng dữ liệu."""

from __future__ import annotations

import datetime as dt
from typing import Callable

import pandas as pd
import streamlit as st

from apps.portal import ops as O

STATE_VI = {"running": "Đang chạy", "stopped": "Đã tắt", "pending": "Đang bật", "stopping": "Đang tắt", "OK": "Bình thường",
            "ALARM": "BÁO ĐỘNG", "INSUFFICIENT_DATA": "Chưa có số liệu", "SUCCEEDED": "Xong", "FAILED": "Lỗi", "RUNNING": "Đang chạy",
            "TIMEOUT": "Quá giờ", "STOPPED": "Bị dừng", "STARTING": "Đang khởi động", "WAITING": "Đang chờ", "ERROR": "Lỗi"}
LOCAL_TZ = dt.timezone(dt.timedelta(hours=7))


def _num(df: pd.DataFrame, *cols: str) -> pd.DataFrame:
    for c in cols:
        df[c] = pd.to_numeric(df[c], errors="coerce")
    return df


def _local(t) -> str:
    """UTC -> giờ Việt Nam, để người trực đọc được ngay."""
    if t is None or t == "":
        return ""
    if isinstance(t, str):
        t = dt.datetime.fromisoformat(t[:19])
    return (t if t.tzinfo else t.replace(tzinfo=dt.timezone.utc)).astimezone(LOCAL_TZ).strftime("%d/%m %H:%M")


def _live(title: str, fn: Callable, *args):
    """Một nguồn hỏng không làm mất phần còn lại của trang."""
    try:
        return fn(*args)
    except Exception as e:  # noqa: BLE001
        print(f"[ops] {title}: {type(e).__name__}: {e}", flush=True)
        st.warning(f"Chưa đọc được {title} ({type(e).__name__}).")
        return None


@st.cache_data(ttl=60, show_spinner="Đang hỏi AWS…")
def _snapshot(_session, prefix: str, what: str):
    return {"machines": O.machines, "alarms": O.alarms, "runs": O.recent_runs}[what](_session, prefix)


@st.cache_data(ttl=300, show_spinner=False)
def _cpu(_session, ids: tuple):
    return O.machine_cpu(_session, ids)


def _table(df: pd.DataFrame, names: dict, **cfg):
    st.dataframe(df[list(names)].rename(columns=names), width="stretch", hide_index=True, column_config=cfg)


def status(query, session, prefix, health):
    ms = _live("tình trạng máy", _snapshot, session, prefix, "machines")
    al = _live("báo động", _snapshot, session, prefix, "alarms")
    runs = _live("lần chạy job", _snapshot, session, prefix, "runs")
    h = _live("dịch vụ gợi ý", health)
    c = st.columns(4)
    if ms is not None:
        c[0].metric("Máy đang chạy", f"{sum(m['state'] == 'running' for m in ms)}/{len(ms)}")
    if al is not None:
        c[1].metric("Báo động", sum(a["state"] == "ALARM" for a in al))
    if runs is not None:
        bad = sum(r["state"] in ("FAILED", "TIMEOUT", "ERROR") for r in runs)
        c[2].metric("Job lỗi trong 24 giờ", f"{bad}/{len(runs)}")
    c[3].metric("Dịch vụ gợi ý", "Hoạt động" if h and h.get("ok") else "Không rõ")
    for a in al or []:
        if a["state"] == "ALARM":
            st.error(f"**{a['name']}** đang báo động từ {_local(a['since'])}.")
    if ms:
        st.subheader("Máy")
        df = pd.DataFrame([{**m, "state": STATE_VI.get(m["state"], m["state"]), "since": _local(m["since"]),
                            "spot": "spot" if m["spot"] else "theo giờ"} for m in ms])
        _table(df, {"name": "Máy", "state": "Trạng thái", "type": "Cỡ", "spot": "Giá", "since": "Bật từ", "id": "Mã"})
        cpu = _live("CPU của máy", _cpu, session, tuple(m["id"] for m in ms if m["state"] == "running")) or {}
        pts = [{"Giờ": p["t"].astimezone(LOCAL_TZ).replace(tzinfo=None), "Máy": m["name"], "CPU %": p["cpu"]}
               for m in ms for p in cpu.get(m["id"], [])]
        if pts:
            st.caption("CPU 24 giờ qua (%)")
            st.line_chart(pd.DataFrame(pts), x="Giờ", y="CPU %", color="Máy", height=200)
    if runs is not None:
        st.subheader("Job trong 24 giờ qua")
        if runs:
            df = pd.DataFrame([{**r, "state": STATE_VI.get(r["state"], r["state"]), "started_at": _local(r["started_at"])} for r in runs])
            _table(df, {"entry": "Job", "state": "Kết quả", "started_at": "Bắt đầu", "seconds": "Giây", "workers": "Worker", "error": "Lỗi"})
        else:
            st.info("Không có job nào chạy trong 24 giờ qua.")


def jobs(query, session, prefix, health):
    days = st.select_slider("Khoảng thời gian", [7, 14, 30, 60, 90], value=30, format_func=lambda d: f"{d} ngày")
    d = query(O.sql_jobs_daily(days))
    if d is None:
        return
    if d.empty:
        st.info("Chưa có lần chạy nào trong khoảng này.")
        return
    d = _num(d, "runs", "failed", "usd")
    c = st.columns(3)
    c[0].metric("Lần chạy", f"{int(d.runs.sum()):,}")
    c[1].metric("Tỉ lệ thành công", f"{1 - d.failed.sum() / d.runs.sum():.1%}")
    c[2].metric("Chi phí Glue ước tính", f"{d.usd.sum():,.2f} USD")
    d["layer"] = d["layer"].map(lambda x: O.LAYERS.get(x, x))
    st.bar_chart(d, x="day", y="runs", color="layer", x_label="Ngày", y_label="Lần chạy", height=230)
    st.subheader("Khối lượng × thời gian × chi phí từng job")
    j = query(O.sql_job_cost(days))
    if j is not None and not j.empty:
        j = _num(j, "runs", "p50_s", "p95_s", "records", "dpu_hours", "usd", "last_s")
        j["layer"] = j["layer"].map(lambda x: O.LAYERS.get(x, x))
        names = {"layer": "Tầng", "entry": "Job", "runs": "Lần chạy", "records": "Bản ghi", "p50_s": "Giây (trung vị)",
                 "p95_s": "Giây (chậm nhất 5%)", "last_s": "Giây (lần cuối)", "dpu_hours": "DPU-giờ", "usd": "USD"}
        f = st.column_config.NumberColumn
        _table(j, names, **{"Bản ghi": f(format="localized"), "Giây (trung vị)": f(format="%.0f"), "Giây (chậm nhất 5%)": f(format="%.0f"),
                            "Giây (lần cuối)": f(format="%.0f"), "DPU-giờ": f(format="%.2f"), "USD": f(format="%.2f")})
        st.caption("Chỉ tính lần chạy thành công. USD = DPU-giờ × 0,44. Job chạy trên máy nguồn (kafka-sink) không tốn tiền Glue.")
        st.download_button("Tải bảng (CSV)", j[list(names)].rename(columns=names).to_csv(index=False).encode("utf-8-sig"), "job_chi_phi.csv")
    e = query(O.sql_failures(days))
    if e is not None and not e.empty:
        st.subheader("Lần chạy không thành công")
        e["started_at"] = e["started_at"].map(_local)
        e["state"] = e["state"].map(lambda x: STATE_VI.get(x, x))
        _table(e, {"started_at": "Lúc", "entry": "Job", "state": "Kết quả", "error": "Lỗi"})


def spark(query, session, prefix, health):
    days = st.select_slider("Khoảng thời gian", [7, 14, 30, 60, 90], value=30, format_func=lambda d: f"{d} ngày", key="spark_days")
    d = query(O.sql_spark(days))
    if d is None:
        return
    if d.empty:
        st.info("Chưa có chỉ số Spark trong khoảng này.")
        return
    d = _num(d, "runs", "workers", "cpu_avg", "cpu_max", "heap_max", "tasks_failed", "read_gb", "write_gb", "seconds")
    d["verdict"] = [O.spark_verdict(r) for r in d.to_dict("records")]
    c = st.columns(3)
    c[0].metric("Job có chỉ số", len(d))
    c[1].metric("Đang cấp dư", int(d.verdict.str.startswith("Dư").sum()))
    c[2].metric("Đang thiếu", int(d.verdict.str.startswith("Thiếu").sum()))
    for k in ("cpu_avg", "cpu_max", "heap_max"):
        d[k] = d[k] * 100
    f = st.column_config
    _table(d, {"entry": "Job", "verdict": "Nhận xét", "workers": "Worker", "worker_type": "Cỡ", "cpu_avg": "CPU TB", "cpu_max": "CPU cao nhất",
               "heap_max": "Bộ nhớ cao nhất", "tasks_failed": "Task lỗi", "read_gb": "Đọc (GB)", "write_gb": "Ghi (GB)",
               "seconds": "Giây TB", "runs": "Lần chạy"},
           **{k: f.ProgressColumn(format="%.0f%%", min_value=0, max_value=100) for k in ("CPU TB", "CPU cao nhất", "Bộ nhớ cao nhất")},
           **{k: f.NumberColumn(format="%.2f") for k in ("Đọc (GB)", "Ghi (GB)")}, **{"Giây TB": f.NumberColumn(format="%.0f")})
    st.caption("Nhận xét dựa trên CPU, bộ nhớ và task lỗi. Job chạy dưới 1–2 phút chỉ có vài điểm đo nên đọc tham khảo. "
               "Glue không cho thấp hơn 2 worker.")


def cost(query, session, prefix, health):
    m = query(O.SQL_COST_MONTH)
    if m is None:
        return
    if m.empty:
        st.info("Chưa có số liệu chi phí.")
        return
    m = _num(m, "usd")
    last = dt.date.fromisoformat(m.last_day.iat[0][:10])
    spent, budget = float(m.usd.iat[0]), O.budget_usd()
    est = O.forecast(spent, last)
    c = st.columns(4)
    c[0].metric(f"Tháng {last:%m/%Y}", f"{spent:,.2f} USD")
    c[1].metric("Dự kiến cả tháng", f"{est:,.0f} USD")
    c[2].metric("Ngân sách", f"{budget:,.0f} USD", f"{est / budget:.0%} nếu giữ nhịp này", delta_color="off")
    c[3].metric("Tháng trước", f"{float(m.usd.iat[1]):,.2f} USD" if len(m) > 1 else "-")
    if est > budget:
        st.error("Giữ nhịp này thì tháng này sẽ vượt ngân sách.")
    st.caption(f"Số liệu hoá đơn AWS đến ngày {last:%d/%m}, gồm thuế. AWS báo chi phí trễ khoảng một ngày.")
    d = query(O.sql_cost(45))
    if d is not None and not d.empty:
        d = _num(d, "usd")
        st.subheader("Theo ngày và thành phần")
        st.bar_chart(d, x="day", y="usd", color="component", x_label="Ngày", y_label="USD", height=280)
        t = d.groupby("component", as_index=False).usd.sum().sort_values("usd", ascending=False)
        t["share"] = t.usd / t.usd.sum() * 100
        _table(t, {"component": "Thành phần", "usd": "USD (45 ngày)", "share": "Tỉ trọng"},
               **{"USD (45 ngày)": st.column_config.NumberColumn(format="%.2f"),
                  "Tỉ trọng": st.column_config.ProgressColumn(format="%.0f%%", min_value=0, max_value=100)})
    r = query(O.SQL_COST_RESOURCE)
    if r is not None and not r.empty:
        with st.expander("Chi tiết theo tài nguyên, tháng này"):
            _table(_num(r, "usd"), {"component": "Thành phần", "service": "Dịch vụ", "usage_type": "Loại sử dụng", "resource_id": "Tài nguyên",
                                    "usd": "USD"}, USD=st.column_config.NumberColumn(format="%.2f"))


def tables(query, session, prefix, health):
    d = query(O.SQL_TABLES)
    if d is None:
        return
    if d.empty:
        st.info("Chưa có số liệu bảng.")
        return
    d = _num(d, "rows", "data_files", "delete_files", "size_mb", "snapshots", "rows_delta")
    d["flag"] = [O.table_flag(r) for r in d.to_dict("records")]
    c = st.columns(4)
    c[0].metric("Bảng", len(d))
    c[1].metric("Dung lượng", f"{d.size_mb.sum() / 1024:,.1f} GB")
    c[2].metric("Số dòng", f"{d.rows.sum() / 1e6:,.1f} triệu")
    c[3].metric("Cần chú ý", int((d.flag != "ổn").sum()))
    db = st.selectbox("Database", ["Tất cả", *sorted(d.db.unique())])
    if st.checkbox("Chỉ hiện bảng cần chú ý"):
        d = d[d.flag != "ổn"]
    if db != "Tất cả":
        d = d[d.db == db]
    d["last_write"] = d["last_write"].map(_local)
    n = st.column_config.NumberColumn
    _table(d, {"db": "Database", "table_name": "Bảng", "flag": "Tình trạng", "last_write": "Ghi lần cuối", "rows": "Số dòng",
               "rows_delta": "Thay đổi", "size_mb": "MB", "data_files": "File", "delete_files": "Delete file", "snapshots": "Snapshot"},
           **{"Số dòng": n(format="localized"), "Thay đổi": n(format="localized", help="So với lần đo trước"), "MB": n(format="%.1f")})


SECTIONS = {"Hiện trạng": status, "Job": jobs, "Tài nguyên Spark": spark, "Chi phí": cost, "Bảng dữ liệu": tables}


def render(query: Callable, session, prefix: str, health: Callable):
    """query(sql) -> DataFrame | None, chạy dưới quyền ops; chỉ phần đang chọn mới truy vấn."""
    st.header("Vận hành hệ thống")
    name = st.segmented_control("Phần", list(SECTIONS), default="Hiện trạng", label_visibility="collapsed") or "Hiện trạng"
    if name == "Hiện trạng":
        st.caption("Hỏi trực tiếp AWS, làm mới mỗi phút. Giờ Việt Nam.")
    else:
        st.caption("Đọc từ bảng `ops` trong lakehouse, gom mỗi ngày một lần.")
    SECTIONS[name](query, session, prefix, health)
