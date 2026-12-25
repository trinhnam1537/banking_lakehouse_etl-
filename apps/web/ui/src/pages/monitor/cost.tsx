// Chi phí: tiền đi đâu, cái gì nên tắt. Số liệu từ Cost and Usage Report (trễ khoảng một ngày).
import { useQuery } from "@tanstack/react-query";
import { useState } from "react";
import { Link } from "react-router-dom";
import { get, type MonCost } from "../../api";
import { Chart, type Series } from "../../charts";
import { dec, int, pct } from "../../format";
import { secs } from "../../operate";
import { Load, Notice, Stat, Tag } from "../../ui";
import { dm, usd } from "./common";

// Màu đi theo thành phần (thứ tự cố định theo tổng tiền kỳ này), "Khác" xám trung tính.
const SLOT = ["var(--s1)", "var(--s2)", "var(--s3)", "var(--s4)", "var(--s5)"];

export function Cost() {
  const [days, setDays] = useState(30);
  const q = useQuery({ queryKey: ["mon", "cost", days], queryFn: () => get<MonCost>(`/api/monitor/cost?days=${days}`) });
  return <Load q={q} lines={8}>{(d) => {
    const burn = d.budget ? d.spent / d.budget : null, over = d.forecast != null && d.forecast > d.budget;
    const series: Series[] = [...d.components_top.map((c, i) => ({ key: c, label: c, color: SLOT[i] })), { key: "Khác", label: "Khác", color: "var(--line-2)" }]
      .filter((s) => d.daily_stacked.some((r) => Number(r[s.key]) > 0));
    const known = d.resources.some((r) => r.running != null);
    const total = d.components.reduce((n, c) => n + c.usd, 0) || 1;
    return <>
      <dl className="stats">
        <Stat label={`Đã chi tháng ${d.month ?? ""}`} value={usd(d.spent)} sub={<><span className="meter" role="meter" aria-label="Đã dùng ngân sách" aria-valuenow={Math.round((burn ?? 0) * 100)} aria-valuemin={0} aria-valuemax={100}>
          <i className={over ? "over" : ""} style={{ width: `${Math.min(100, (burn ?? 0) * 100)}%` }} /></span> {pct(burn, 0)} ngân sách</>} />
        <Stat label="Dự báo cả tháng" value={over ? <Tag tone="bad">{usd(d.forecast)}</Tag> : usd(d.forecast)} sub={d.forecast != null ? `${pct(d.forecast / d.budget, 0)} ngân sách ${usd(d.budget, 0)}` : undefined} />
        <Stat label="Ngày tăng đột biến" value={d.spike ? `${dm(d.spike.day)}: ${usd(d.spike.usd)}` : "không có"} sub={d.spike ? `gấp ${dec(d.spike.ratio, 1)} lần TB 7 ngày trước (${usd(d.spike.avg7)})` : "so ngày gần nhất với TB 7 ngày trước"} />
        <Stat label="Lần chạy lỗi vẫn tốn" value={usd(d.failed.usd)} sub={`${int(d.failed.runs)} lần lỗi, ${dec(d.failed.dpu_hours, 1)} DPU-giờ trong ${days} ngày`} />
      </dl>

      {d.tips.length > 0 && <section className="panel"><h2>Nên làm gì</h2>
        <ul className="tips">{d.tips.map((t, i) => <li key={i} className={t.level}><Tag tone={t.level === "info" ? "plain" : t.level}>{t.level === "bad" ? "Cần làm" : t.level === "warn" ? "Nên xem" : "Gợi ý"}</Tag>
          <div><p>{t.text}</p><small>{t.hint}</small></div></li>)}</ul></section>}

      <section className="panel">
        <div className="filters"><label>Kỳ<select value={days} onChange={(e) => setDays(+e.target.value)}><option value={14}>14 ngày</option><option value={30}>30 ngày</option></select></label></div>
        {d.daily_stacked.length ? <Chart title={`Chi phí mỗi ngày theo thành phần (${days} ngày)`} rows={d.daily_stacked} x="day" kind="stack" series={series}
          fmt={(v) => usd(v)} axis={(v) => dec(v, v < 10 ? 1 : 0)} xLabel={dm} totalLabel="Cả ngày"
          note="AWS báo chi phí trễ khoảng một ngày: ngày gần nhất có thể chưa đủ. Rê chuột vào một cột để xem từng thành phần." />
          : <Notice title="Chưa có số liệu chi phí">Cost and Usage Report chưa có dữ liệu cho kỳ này.</Notice>}
      </section>

      <div className="grid2">
        <section className="panel"><h2>Thành phần ({days} ngày)</h2>
          <div className="scroll"><table>
            <thead><tr><th>Thành phần</th><th className="num">USD</th><th>Tỉ trọng</th></tr></thead>
            <tbody>{d.components.map((c) => <tr key={c.component}><td>{c.component}</td><td className="num">{dec(c.usd, 2)}</td>
              <td><span className="bar"><i style={{ width: `${(c.usd / total) * 100}%` }} /></span> {pct(c.usd / total, 0)}</td></tr>)}</tbody>
          </table></div></section>
        <section className="panel"><h2>Theo tháng</h2>
          <div className="scroll"><table>
            <thead><tr><th>Tháng</th><th className="num">USD</th></tr></thead>
            <tbody>{d.months.map((m) => <tr key={m.month}><td>{m.month}</td><td className="num">{dec(m.usd, 2)}</td></tr>)}</tbody>
          </table></div></section>
      </div>

      <section className="panel"><h2>Tài nguyên tốn nhất</h2>
        <p className="note">Từng máy, ổ đĩa, cụm Neptune… trong kỳ. Thứ đang chạy mà không dùng tới là chỗ tiết kiệm đầu tiên.</p>
        <div className="scroll"><table>
          <thead><tr><th>Tài nguyên</th><th>Thành phần</th><th>Loại sử dụng</th><th className="num">USD</th>{known && <th>Đang chạy</th>}</tr></thead>
          <tbody>{d.resources.map((r) => <tr key={`${r.resource}-${r.usage_type}`}><td><code>{r.resource || "(không gắn tài nguyên)"}</code></td><td>{r.component}<small>{r.service}</small></td>
            <td><small>{r.usage_type}</small></td><td className="num">{dec(r.usd, 2)}</td>
            {known && <td>{r.running == null ? <small>–</small> : r.running ? <Tag tone="warn">đang chạy</Tag> : <Tag>đã tắt</Tag>}</td>}</tr>)}</tbody>
        </table></div></section>

      <section className="panel"><h2>Chi phí theo job Glue</h2>
        <p className="note">Ước tính từ DPU-giờ của từng lần chạy (<code>ops.job_run</code>). Job tốn nhiều mỗi lần mà chạy dày là ứng viên giảm worker hoặc gộp lịch; xem tab <Link to="/giam-sat/spark">Hiệu năng Spark</Link>.</p>
        {d.jobs.length ? <div className="scroll"><table>
          <thead><tr><th>Job</th><th className="num">Lần chạy</th><th className="num">USD</th><th className="num">USD / lần</th><th className="num">DPU-giờ</th><th className="num">Thời gian p50</th></tr></thead>
          <tbody>{d.jobs.map((j) => <tr key={`${j.layer}-${j.entry}`}><td>{j.entry}<small>{j.layer}</small></td><td className="num">{int(j.runs)}</td><td className="num">{dec(j.usd, 2)}</td>
            <td className="num">{dec(j.usd_per_run, 3)}</td><td className="num">{dec(j.dpu_hours, 1)}</td><td className="num">{secs(j.p50_s)}</td></tr>)}</tbody>
        </table></div> : <Notice title="Không có lần chạy Glue nào trong kỳ." />}
      </section>
    </>;
  }}</Load>;
}
