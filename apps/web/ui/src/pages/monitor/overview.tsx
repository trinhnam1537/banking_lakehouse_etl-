// Tổng quan: hệ thống có ổn không, có gì cần xử lý ngay?
import { useQuery } from "@tanstack/react-query";
import { Link, useNavigate } from "react-router-dom";
import { get, type MonOverview } from "../../api";
import { Chart } from "../../charts";
import { dec, int, pct, when } from "../../format";
import { useOperate } from "../../operate";
import { Load, Notice, Stat, Tag } from "../../ui";
import { ago, Delta, dm, hoursSince, IncidentList, MON_KEYS, OpDone, usd } from "./common";

const rateText = (w: { runs: number; rate: number | null }) => (w.runs ? pct(w.rate, 1) : "–");

export function Overview() {
  const q = useQuery({ queryKey: ["mon", "overview"], queryFn: () => get<MonOverview>("/api/monitor/overview"), refetchInterval: 30_000 });
  const op = useOperate(MON_KEYS);
  const nav = useNavigate();
  return <Load q={q} lines={8}>{(d) => {
    const k = d.kpi, bad = d.incidents.filter((i) => i.level === "bad").length;
    const up = (d.machines ?? []).filter((m) => m.state === "running");
    const burn = d.cost && d.cost.budget ? d.cost.spent / d.cost.budget : null;
    const over = d.cost?.forecast != null && d.cost.forecast > d.cost.budget;
    const quiet = !k.day.runs && !k.week.runs;
    return <>
      <OpDone op={op} />
      {(d.alarms ?? []).filter((a) => a.state === "ALARM").map((a) => <Notice key={a.name} tone="bad" title={`CloudWatch đang báo: ${a.name}`}>từ {when(a.since)}</Notice>)}
      {over && <Notice tone="warn" title={`Dự báo vượt ngân sách tháng: ${usd(d.cost?.forecast)} / ${usd(d.cost?.budget, 0)}`}>
        Xem tab <Link to="/giam-sat/chi-phi">Chi phí</Link> để biết tài nguyên nào tốn nhất và nên tắt gì.</Notice>}
      <dl className="stats">
        <Stat label="Thành công 24 giờ" value={rateText(k.day)} sub={k.day.runs ? <>{int(k.day.runs)} lần chạy, {int(k.day.failed)} lỗi</> : "không có lần chạy nào"} />
        <Stat label="Thành công 7 ngày" value={rateText(k.week)} sub={k.week.runs ? <>{int(k.week.runs)} lần · <Delta now={k.week.rate == null ? null : k.week.rate * 100}
          before={k.prev_week.rate == null ? null : k.prev_week.rate * 100} d={1} /></> : "không có lần chạy nào"} />
        <Stat label="Sự cố đang mở" value={d.incidents.length ? <Tag tone={bad ? "bad" : "warn"}>{int(d.incidents.length)}</Tag> : "0"}
          sub={d.alerts_ok ? `${bad} lỗi · ${d.incidents.length - bad} cảnh báo watchdog` : "không đọc được trạng thái watchdog"} />
        <Stat label="Đang chạy" value={int(k.running)} sub={`${int(k.jobs)} job, ${int(k.idle)} không chạy trong 7 ngày`} />
        <Stat label="Dataset đạt ngưỡng tươi" value={d.freshness.tracked ? pct(d.freshness.ok_share, 0) : "–"}
          sub={d.freshness.tracked ? `${d.freshness.late} / ${d.freshness.tracked} quá hạn` : `chưa dataset nào có lịch bật kèm ngưỡng`} />
        {d.cost && <Stat label={`Chi phí tháng ${d.cost.month ?? ""}`} value={usd(d.cost.spent)}
          sub={<><span className="meter" role="meter" aria-valuenow={Math.round((burn ?? 0) * 100)} aria-valuemin={0} aria-valuemax={100} aria-label="Đã dùng ngân sách">
            <i className={over ? "over" : ""} style={{ width: `${Math.min(100, (burn ?? 0) * 100)}%` }} /></span> {pct(burn, 0)} ngân sách {usd(d.cost.budget, 0)}</>} />}
        <Stat label="Máy đang bật" value={d.machines ? int(up.length) : "–"} sub={up.map((m) => m.name).join(", ") || "không máy nào"} />
      </dl>

      <section className="panel">
        <h2>Cần xử lý</h2>
        <IncidentList items={d.incidents} op={op} empty={quiet
          ? <Notice title="Không có sự cố nào, nhưng cũng không có lần chạy nào trong 7 ngày">Lịch batch đang tắt (chạy tay). Chạy job trong Workspace, hoặc bật lại lịch bằng YAML.</Notice>
          : <Notice tone="good" title="Không có sự cố nào">Lần chạy cuối của mọi job đều ổn và watchdog không báo dataset nào quá hạn, tồn backlog hay thiếu tin.</Notice>} />
      </section>

      <section className="panel">
        <h2>Pipeline theo tầng</h2>
        <p className="note">Mỗi ô là một tầng của lakehouse, theo thứ tự dữ liệu chảy. Bấm vào để xem các job của tầng đó.</p>
        <ol className="layer-strip">{d.layers.map((l) => (
          <li key={l.layer}><Link to={`/giam-sat/lan-chay?layer=${l.layer}`} className={l.failing ? "bad" : l.running ? "run" : l.ok ? "ok" : "idle"}>
            <b>{l.label}</b>
            <span>{l.failing ? <Tag tone="bad">{l.failing} lỗi</Tag> : l.running ? <Tag tone="warn">{l.running} đang chạy</Tag> : l.ok ? <Tag tone="good">{l.ok} ổn</Tag> : <Tag>không chạy</Tag>}</span>
            <small>{int(l.jobs)} job{l.idle ? `, ${l.idle} không chạy 7 ngày` : ""}</small>
            <small>Tốt gần nhất: {ago(hoursSince(l.last_ok_at))}</small>
          </Link></li>))}</ol>
      </section>

      <section className="panel">
        {d.daily.some((r) => r.ok || r.failed)
          ? <Chart title="Lần chạy mỗi ngày (14 ngày, giờ UTC)" rows={d.daily} x="day" kind="stack" fmt={(v) => int(v)} xLabel={dm} totalLabel="Tổng lần chạy"
            series={[{ key: "ok", label: "Thành công / không có dữ liệu mới", color: "var(--s1)" }, { key: "failed", label: "Lỗi", color: "var(--bad)" }]}
            onPick={(r) => nav(`/giam-sat/lan-chay?day=${String(r.day)}${Number(r.failed) ? "&status=FAILED" : ""}&days=30`)}
            note={<>Bấm vào một cột để xem các lần chạy của ngày đó. Tỉ lệ thành công 14 ngày: {
              pct(d.daily.reduce((n, r) => n + r.ok, 0) / Math.max(1, d.daily.reduce((n, r) => n + r.ok + r.failed, 0)), 1)}.</>} />
          : <Notice title="Không có lần chạy nào trong 14 ngày">Biểu đồ trống vì lịch batch đang tắt; lần chạy tay sẽ hiện ở đây.</Notice>}
      </section>
      {d.reco_api === false && <Notice tone="warn" title="Reco API không trả lời">Kiểm Lambda gợi ý trong tab AWS của Workspace.</Notice>}
      <p className="note">Cập nhật {when(d.now)} · tự làm mới mỗi 30 giây. Chi phí {d.cost ? `dự báo ${usd(d.cost.forecast)} cả tháng` : "chưa đọc được"}{d.cost?.forecast != null ? ` (${dec((d.cost.forecast / d.cost.budget) * 100, 0)}% ngân sách)` : ""}.</p>
      {op.dialog}
    </>;
  }}</Load>;
}
