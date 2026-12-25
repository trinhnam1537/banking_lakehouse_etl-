// Hiệu năng Spark: job nào chậm dần, cấp máy thừa hay thiếu. Số liệu từ ops.spark_usage (metric Glue của từng lần chạy).
import { useQuery } from "@tanstack/react-query";
import { get, type MonSpark } from "../../api";
import { dec, int, pct } from "../../format";
import { secs } from "../../operate";
import { Load, Notice, Stat, Tag } from "../../ui";
import { Sparkline, usd } from "./common";

const tone = (v: string) => (v.startsWith("Thiếu") || v.startsWith("CPU") || v.startsWith("Heap") ? "warn" : v.startsWith("Dư") ? "plain" : "good");

export function Spark() {
  const q = useQuery({ queryKey: ["mon", "spark"], queryFn: () => get<MonSpark>("/api/monitor/spark") });
  return <Load q={q} lines={6}>{(d) => <>
    <dl className="stats">
      <Stat label="Job Spark có số liệu" value={int(d.summary.jobs)} sub="14 ngày gần nhất" />
      <Stat label="Chậm dần" value={d.summary.slower ? <Tag tone="warn">{int(d.summary.slower)}</Tag> : "0"} sub="p50 7 ngày > 1,3 × p50 30 ngày" />
      <Stat label="Thiếu tài nguyên" value={d.summary.under ? <Tag tone="warn">{int(d.summary.under)}</Tag> : "0"} sub="CPU hoặc heap gần trần" />
      <Stat label="Cấp thừa" value={int(d.summary.over)} sub="CPU thấp: bớt worker để rẻ hơn" />
    </dl>
    <section className="panel">
      <h2>Từng job</h2>
      <p className="note">Thời gian chạy 30 ngày (trung vị mỗi ngày) ở cột xu hướng. Gợi ý cỡ máy dựa trên CPU trung bình và heap lớn nhất của driver / executor.</p>
      {d.rows.length ? <div className="scroll tall"><table>
        <thead><tr><th>Job</th><th className="num">Lần</th><th className="num">Worker</th><th className="num">CPU TB</th><th className="num">Heap max</th><th className="num">Task lỗi</th>
          <th className="num">Đọc / ghi GB</th><th className="num">Thời gian TB</th><th>Xu hướng 30 ngày</th><th className="num">USD · DPU-giờ</th><th>Gợi ý</th></tr></thead>
        <tbody>{d.rows.map((s) => <tr key={`${s.job}.${s.entry}`} className={s.slower ? "warn-row" : ""}>
          <td>{s.entry}<small>{s.job}</small></td><td className="num">{int(s.runs)}</td>
          <td className="num">{int(s.workers)} <small>{s.worker_type}</small></td>
          <td className="num">{pct(s.cpu_avg, 0)}</td><td className="num">{s.heap_max != null && s.heap_max > 0.85 ? <Tag tone="warn">{pct(s.heap_max, 0)}</Tag> : pct(s.heap_max, 0)}</td>
          <td className="num">{s.tasks_failed ? <Tag tone="bad">{int(s.tasks_failed)}</Tag> : int(s.tasks_failed)}</td>
          <td className="num">{dec(s.read_gb, 2)} / {dec(s.write_gb, 2)}</td><td className="num">{secs(s.seconds)}</td>
          <td><Sparkline v={s.series.map((p) => p.p50_s)} label={`Thời gian chạy theo ngày của ${s.entry}`} />
            {s.trend != null && <small className={s.slower ? "late" : ""}>{s.trend > 1 ? "+" : ""}{pct(s.trend - 1, 0)} so với 30 ngày</small>}</td>
          <td className="num">{usd(s.usd)}<small>{dec(s.dpu_hours, 1)} DPU-giờ</small></td>
          <td><Tag tone={tone(s.verdict)}>{s.verdict}</Tag></td>
        </tr>)}</tbody>
      </table></div> : <Notice title="Chưa có số liệu Spark">Job ops gom metric Glue mỗi ngày; số liệu có sau khi các job Spark chạy và ops chạy lần kế tiếp.</Notice>}
      <p className="note">Đổi cỡ máy bằng <code>number_of_workers</code> / <code>worker_type</code> trong YAML entry (menu ⋯ ở tab Lần chạy mở đúng file trên GitHub).</p>
    </section>
  </>}</Load>;
}
