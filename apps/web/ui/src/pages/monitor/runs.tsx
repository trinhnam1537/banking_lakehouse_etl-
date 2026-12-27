// Lần chạy: job nào lỗi, vì sao, chạy lại thế nào. Bộ lọc nằm trên URL để gửi link cho người khác.
import { useQuery } from "@tanstack/react-query";
import { Fragment, useState } from "react";
import { Link, useSearchParams } from "react-router-dom";
import { get, type ErrGroup, type JobHealth, type MonRun, type MonRuns } from "../../api";
import { int, pct, when } from "../../format";
import { QualityCell, secs, Status, useOperate } from "../../operate";
import { Load, Notice, Stat, Tag } from "../../ui";
import { ago, AwsRunLinks, LinkMenu, MON_KEYS, OpDone, runAsk, Sparkline, stopAsk, Timeline, type Op } from "./common";

const LAYERS: [string, string][] = [["src", "Nguồn"], ["slv", "Silver"], ["gold", "Gold"], ["pretrain", "Pre-train"], ["onto", "Ontology"], ["recsys", "Gợi ý"], ["ops", "Vận hành"]];
const STATES: [string, string][] = [["FAILED", "Lỗi"], ["RUNNING", "Đang chạy"], ["SUCCESS", "Thành công"], ["NO_DATA", "Không có dữ liệu mới"]];
const TRIGGER: Record<string, string> = { schedule: "lịch", upstream: "luồng trước", manual: "tay", app: "app", event: "sự kiện" };
const live = (s: string | null | undefined) => s === "RUNNING" || s === "STARTED";
const failed = (s: string | null | undefined) => s === "FAILED" || s === "START_FAILED";
const short = (iso: string | null | undefined) => (iso ? new Date(iso).toLocaleString("vi-VN", { day: "2-digit", month: "2-digit", hour: "2-digit", minute: "2-digit" }) : "–");
const canPause = (layer: string) => layer === "src" || layer === "slv";

function pauseAsk(op: Op, h: JobHealth) {
  if (h.paused) op.ask({ title: `Chạy lại ${h.name} theo lịch?`, action: "Tiếp tục lịch", path: `/api/ws/jobs/${h.id}/resume`, text: <p>Lịch {h.schedule ?? ""} được đặt lại trong vài giây.</p> });
  else op.ask({ title: `Tạm dừng chạy tự động ${h.name}?`, action: "Tạm dừng", path: `/api/ws/jobs/${h.id}/pause`, body: { reason: "tạm dừng từ trang Giám sát" },
    text: <p>Gỡ lịch và bỏ các lần kích từ luồng trước. Chạy tay vẫn được. Giữ qua các lần deploy cho tới khi có người bấm Tiếp tục.</p> });
}

export function Runs() {
  const [sp, setSp] = useSearchParams();
  const days = Number(sp.get("days") ?? 7), layer = sp.get("layer") ?? "", status = sp.get("status") ?? "", text = sp.get("q") ?? "", day = sp.get("day") ?? "";
  const set = (k: string, v: string) => setSp((p) => { const n = new URLSearchParams(p); if (v) n.set(k, v); else n.delete(k); return n; }, { replace: true });
  const q = useQuery({ queryKey: ["mon", "runs", days], queryFn: () => get<MonRuns>(`/api/monitor/runs?days=${days}`), refetchInterval: 30_000 });
  const op = useOperate(MON_KEYS);
  return <>
    <OpDone op={op} />
    <div className="filters">
      <label>Kỳ<select value={days} onChange={(e) => set("days", e.target.value === "7" ? "" : e.target.value)}>
        <option value={1}>24 giờ</option><option value={7}>7 ngày</option><option value={30}>30 ngày</option></select></label>
      <label>Tầng<select value={layer} onChange={(e) => set("layer", e.target.value)}><option value="">Tất cả</option>{LAYERS.map(([k, v]) => <option key={k} value={k}>{v}</option>)}</select></label>
      <label>Trạng thái<select value={status} onChange={(e) => set("status", e.target.value)}><option value="">Tất cả</option>{STATES.map(([k, v]) => <option key={k} value={k}>{v}</option>)}</select></label>
      <label>Tìm job<input value={text} onChange={(e) => set("q", e.target.value)} placeholder="vd. corebank" /></label>
      {day && <p className="chip">Ngày {day} <button type="button" className="link" onClick={() => set("day", "")} aria-label="Bỏ lọc ngày">✕</button></p>}
    </div>
    <Load q={q} lines={8}>{(d) => {
      const t = text.trim().toLowerCase();
      const okJob = (id: string, name: string, l: string) => (!layer || l === layer) && (!t || id.includes(t) || name.toLowerCase().includes(t));
      const health = d.health.filter((h) => okJob(h.id, h.name, h.layer)
        && (!status || (status === "RUNNING" ? h.running : status === "FAILED" ? failed(h.last_status) : h.last_status === status)));
      const runs = d.runs.filter((r) => okJob(r.job_id, r.name, r.layer) && (!day || (r.started_at ?? "").startsWith(day))
        && (!status || (status === "RUNNING" ? live(r.status) : status === "FAILED" ? failed(r.status) : r.status === status)));
      const s = d.summary, win = days === 1 ? s.day : s.week;
      return <>
        <dl className="stats">
          <Stat label={`Tỉ lệ thành công ${days === 1 ? "24 giờ" : "7 ngày"}`} value={win.runs ? pct(win.rate, 1) : "–"} sub={`${int(win.runs)} lần chạy xong, ${int(win.failed)} lỗi`} />
          <Stat label="Job đang lỗi" value={s.failing ? <Tag tone="bad">{int(s.failing)}</Tag> : "0"} sub="lần chạy cuối bị lỗi" />
          <Stat label="Đang chạy" value={int(s.running)} />
          <Stat label="Job không chạy trong kỳ" value={int(s.idle)} sub={`trên ${int(s.jobs)} job`} />
        </dl>
        <section className="panel">
          <h2>Sức khoẻ job ({health.length})</h2>
          <p className="note">Mỗi job một dòng, job đang lỗi lên đầu. Cờ <i>chậm</i> khi lần cuối chạy lâu hơn 2 lần trung vị; cờ bản ghi khi lần cuối ghi 0 dòng hoặc giảm quá nửa so với trung vị.</p>
          <HealthTable rows={health} runs={d.runs} op={op} />
        </section>
        <section className="panel">
          <h2>Lần chạy gần nhất ({runs.length}{d.total_runs > d.runs.length ? ` trong ${d.runs.length} mới nhất` : ""})</h2>
          <RunTable rows={runs} op={op} empty={d.total_runs ? "Không có lần chạy nào khớp bộ lọc." : `Không có lần chạy nào trong ${days === 1 ? "24 giờ" : `${days} ngày`}: lịch batch đang tắt, chạy tay trong Workspace.`} />
        </section>
        <section className="panel">
          <h2>Nhóm lỗi</h2>
          <p className="note">Thông báo lỗi được chuẩn hoá (bỏ số, mã lần chạy, đường dẫn) để gom các lỗi cùng gốc; sửa một nhóm thường xử lý được nhiều lần lỗi.</p>
          <ErrorGroups groups={d.errors.filter((g) => !layer || g.jobs.some((j) => j.startsWith(`${layer}.`)))} days={days} />
        </section>
      </>;
    }}</Load>
    {op.dialog}
  </>;
}

export function HealthTable({ rows, runs, op }: { rows: JobHealth[]; runs: MonRun[]; op: Op }) {
  const [open, setOpen] = useState<string | null>(null);
  if (!rows.length) return <Notice title="Không có job nào khớp bộ lọc." />;
  return <div className="scroll tall"><table className="health">
    <thead><tr><th>Job</th><th>Lần cuối</th><th>12 lần gần nhất</th><th className="num">Thành công</th><th className="num">p50 / p95</th>
      <th className="num">Bản ghi</th><th /></tr></thead>
    <tbody>{rows.map((h) => <Fragment key={h.id}>
      <tr className={failed(h.last_status) ? "bad-row" : h.stuck ? "warn-row" : ""}>
        <td><button type="button" className="link row-toggle" aria-expanded={open === h.id} onClick={() => setOpen(open === h.id ? null : h.id)}>{open === h.id ? "▾" : "▸"} <b title={h.target ?? undefined}>{h.name}</b></button>
          <small title={h.target ?? undefined}>{[h.layer_label, h.kind].filter(Boolean).join(" · ")}</small>
          <small>{h.paused ? <Tag tone="warn">lịch tạm dừng{h.paused_by ? ` bởi ${h.paused_by}` : ""}</Tag> : h.schedule_on && h.schedule ? <>lịch <code>{h.schedule}</code></> : h.schedule ? "lịch đang tắt" : "chạy tay / theo sự kiện"}</small>
          {h.flags.map((f) => <Tag key={f.kind} tone="warn">{f.text}</Tag>)}</td>
        <td>{h.running ? <Tag tone="warn">{h.stuck ? "treo?" : "đang chạy"}</Tag> : <Status s={h.last_status} />}
          <small>{short(h.last?.started_at)}{h.streak > 1 ? ` · ${failed(h.last_status) ? "lỗi" : "liên tiếp"} ${h.streak} lần` : ""}</small>
          {failed(h.last_status) && <small>tốt gần nhất {ago(h.hours_since_ok)}</small>}
          {h.last_error && <small className="err" title={h.last_error}>{h.last_error}</small>}</td>
        <td><Timeline t={h.timeline} /></td>
        <td className="num">{h.runs ? pct(h.rate, 0) : "–"}<small>{int(h.ok)} / {int(h.runs)}</small></td>
        <td className="num">{secs(h.p50_s)} / {secs(h.p95_s)}<Sparkline v={h.durations} label={`Thời gian các lần chạy gần nhất của ${h.name}`} /></td>
        <td className="num">{int(h.last?.records)}{h.records_median != null && <small>trung vị {int(h.records_median)}</small>}</td>
        <td className="actions">
          {h.running && h.last?.run_id
            ? <button type="button" onClick={() => stopAsk(op, h.id, h.last!.run_id, h.name)}>Dừng</button>
            : <button type="button" className={failed(h.last_status) ? "primary" : ""} onClick={() => runAsk(op, h.id, h.name, failed(h.last_status) ? "Chạy lại sau khi đã xem lỗi." : "Chạy ngay ngoài lịch.")}>
              {failed(h.last_status) ? "Chạy lại" : "Chạy"}</button>}
          {canPause(h.layer) && (h.schedule_on || h.paused) && <button type="button" onClick={() => pauseAsk(op, h)}>{h.paused ? "Tiếp tục" : "Tạm dừng"}</button>}
          <LinkMenu links={h.links} />
        </td>
      </tr>
      {open === h.id && <tr className="sub"><td colSpan={7}>
        <RunTable rows={runs.filter((r) => r.job_id === h.id).slice(0, 10)} op={op} compact empty="Không có lần chạy nào trong kỳ." />
        <p className="note"><Link to={h.links.workspace}>Xem đủ lần chạy, log và cấu hình trong Workspace →</Link></p>
      </td></tr>}
    </Fragment>)}</tbody>
  </table></div>;
}

export function RunTable({ rows, op, empty, compact }: { rows: MonRun[]; op: Op; empty: string; compact?: boolean }) {
  const [n, setN] = useState(60);
  if (!rows.length) return <Notice title={empty} />;
  return <>
    <div className={compact ? "scroll" : "scroll tall"}><table className="runs">
      <thead><tr><th>Bắt đầu</th>{!compact && <th>Job</th>}<th>Kết quả</th><th className="num">Thời gian</th><th className="num">Bản ghi</th><th>Chất lượng</th><th>Kích bởi</th><th>Lỗi</th><th /></tr></thead>
      <tbody>{rows.slice(0, n).map((r) => <tr key={`${r.job_id}-${r.run_id}`} className={failed(r.status) ? "bad-row" : ""}>
        <td>{when(r.started_at)}</td>
        {!compact && <td><Link to={r.links.workspace}>{r.name}</Link><small>{r.layer_label}</small></td>}
        <td><Status s={r.status} /></td>
        <td className="num">{secs(r.seconds)}</td><td className="num">{int(r.records)}</td>
        <td>{r.layer === "slv" ? <QualityCell q={r.quality} /> : <small>–</small>}</td>
        <td>{r.by ? `app: ${r.by}` : r.trigger ? TRIGGER[r.trigger] ?? r.trigger : "–"}</td>
        <td>{r.error ? <small className="err" title={r.error}>{r.error}</small> : null}</td>
        <td className="actions">
          {failed(r.status) && <button type="button" className="primary" onClick={() => runAsk(op, r.job_id, r.name, "Chạy lại sau lần lỗi này.")}>Chạy lại</button>}
          {live(r.status) && <button type="button" onClick={() => stopAsk(op, r.job_id, r.run_id, r.name)}>Dừng</button>}
          <Link className="button" to={`${r.links.workspace}?run=${encodeURIComponent(r.run_id)}`}>Log</Link>
          <AwsRunLinks links={r.links} />
          {!r.links.sfn && !r.links.glue_run && r.job_id === "src.cards_authorizations" && <small className="muted" title="kafka-sink chạy bằng systemd trên máy Kafka">máy Kafka</small>}
          <LinkMenu links={r.links} />
        </td>
      </tr>)}</tbody>
    </table></div>
    {rows.length > n && <p><button type="button" onClick={() => setN(n + 100)}>Xem thêm ({rows.length - n} lần nữa)</button></p>}
  </>;
}

function ErrorGroups({ groups, days }: { groups: ErrGroup[]; days: number }) {
  if (!groups.length) return <Notice tone="good" title={`Không có lần lỗi nào trong ${days === 1 ? "24 giờ" : `${days} ngày`}.`} />;
  return <div className="scroll"><table>
    <thead><tr><th>Lỗi (mẫu)</th><th className="num">Số lần</th><th>Job bị ảnh hưởng</th><th>Lần đầu · lần cuối</th><th /></tr></thead>
    <tbody>{groups.map((g) => <tr key={g.signature}>
      <td><code className="err-sample">{g.sample}</code></td>
      <td className="num"><Tag tone="bad">{int(g.count)}</Tag></td>
      <td>{g.jobs.map((j) => <Link key={j} to={`/jobs/${j}`} className="job-chip">{j}</Link>)}</td>
      <td>{when(g.first)}<small>{when(g.last)}</small></td>
      <td className="actions"><Link className="button" to={`${g.last_run.links.workspace}?run=${encodeURIComponent(g.last_run.run_id)}`}>Log lần cuối</Link></td>
    </tr>)}</tbody>
  </table></div>;
}

