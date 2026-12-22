// Giám sát nền tảng (nhóm data-platform): thay Grafana / Redpanda Console / trang Vận hành cũ bằng một trang trong app.
// Job đọc thẳng nhật ký chạy (DynamoDB) nên cập nhật tức thì; chi phí và sức khoẻ bảng đọc bảng ops.* trong lake (mỗi ngày).
import { useQuery } from "@tanstack/react-query";
import { useState } from "react";
import { NavLink, useParams } from "react-router-dom";
import { get, type Audit, type AuditRow, type Cost, type Infra, type Result, type Standing, type Standings, type Streaming, type Tables } from "../api";
import { Chart } from "../charts";
import { dec, int, pct, when } from "../format";
import { Load, Notice, Page, Stat, Tag } from "../ui";

const TABS = [["", "Tổng quan"], ["job", "Bảng xếp hạng job"], ["streaming", "Streaming"], ["chi-phi", "Chi phí"], ["bang", "Bảng & Spark"], ["nhat-ky", "Nhật ký truy cập"]] as const;
const RES: Record<Result, { label: string; mark: string; cls: string }> = {
  SUCCESS: { label: "Thành công", mark: "✓", cls: "win" }, NO_DATA: { label: "Chạy đúng, không có dữ liệu mới", mark: "–", cls: "draw" },
  FAILED: { label: "Lỗi", mark: "✕", cls: "loss" },
};
const usd = (v: number | null | undefined) => (v == null ? "–" : `${dec(v, 2)} USD`);
const secs = (v: number | null) => (v == null ? "–" : v < 90 ? `${dec(v, 0)} giây` : `${dec(v / 60, 1)} phút`);
const ago = (h: number | null) => (h == null ? "chưa chạy" : h < 1 ? `${Math.round(h * 60)} phút trước` : h < 48 ? `${dec(h, 0)} giờ trước` : `${dec(h / 24, 0)} ngày trước`);

/** 5 lần chạy gần nhất, cũ bên trái, mới nhất bên phải và có vòng như bảng xếp hạng bóng đá. */
export function Form({ form }: { form: Result[] }) {
  const pad = Array.from({ length: Math.max(0, 5 - form.length) });
  return (
    <span className="form" aria-label={`5 lần chạy gần nhất: ${form.map((f) => RES[f].label).join(", ") || "chưa có"}`}>
      {pad.map((_, i) => <i key={`p${i}`} className="none" />)}
      {form.map((f, i) => <i key={i} className={`${RES[f].cls}${i === form.length - 1 ? " last" : ""}`} title={RES[f].label}>{RES[f].mark}</i>)}
    </span>
  );
}

function Rate({ v }: { v: number | null }) {
  if (v == null) return <>–</>;
  return <Tag tone={v >= 0.98 ? "good" : v >= 0.9 ? "warn" : "bad"}>{pct(v, 0)}</Tag>;
}

function League({ rows, compact }: { rows: Standing[]; compact?: boolean }) {
  const [open, setOpen] = useState<string | null>(null);
  return (
    <div className="panel scroll tall"><table className="league">
      <thead><tr><th className="num">#</th><th>Job</th><th className="num" title="Số lần chạy xong trong kỳ">Trận</th><th className="num" title="Thành công">T</th>
        <th className="num" title="Chạy đúng nhưng không có dữ liệu mới">H</th><th className="num" title="Lỗi">B</th><th className="num">Tỉ lệ ổn</th>
        {!compact && <th className="num" title="3 điểm mỗi lần thành công, 1 điểm mỗi lần không có dữ liệu mới">Điểm</th>}
        <th>5 lần gần nhất</th><th>Lần cuối</th>{!compact && <><th className="num">Thời gian (p50)</th><th className="num">Dòng ghi</th></>}</tr></thead>
      <tbody>{rows.map((r) => {
        const k = `${r.layer}.${r.job}`;
        return [
          <tr key={k} className={r.form.at(-1) === "FAILED" ? "bad-row" : ""} onClick={() => setOpen(open === k ? null : k)}>
            <td className="num">{r.rank}</td>
            <td><b>{r.job}</b> <Tag>{r.layer_label}</Tag>{r.running && <> <Tag tone="warn">đang chạy</Tag></>}
              <small>{[r.source_type, r.schedule ? `lịch ${r.schedule}` : "chạy theo sự kiện / tay"].filter(Boolean).join(" · ")}</small></td>
            <td className="num">{r.played}</td><td className="num">{r.win}</td><td className="num">{r.draw}</td><td className="num">{r.loss}</td>
            <td className="num"><Rate v={r.rate} /></td>{!compact && <td className="num"><b>{r.points}</b></td>}
            <td><Form form={r.form} />{r.streak && r.streak.n >= 3 && <small>{r.streak.n} lần {RES[r.streak.status].label.toLowerCase()} liên tiếp</small>}</td>
            <td>{ago(r.hours_since)}<small>{when(r.last_at)}</small></td>
            {!compact && <><td className="num">{secs(r.p50_s)}<small>p95 {secs(r.p95_s)}</small></td><td className="num">{int(r.records)}</td></>}
          </tr>,
          open === k && r.last_error ? <tr key={`${k}-err`}><td /><td colSpan={compact ? 8 : 11}><Notice tone="bad" title="Lỗi gần nhất"><code>{r.last_error}</code></Notice></td></tr> : null,
        ];
      })}</tbody>
    </table></div>
  );
}

function Overview() {
  const jobs = useQuery({ queryKey: ["mon-jobs", 30], queryFn: () => get<Standings>("/api/monitor/jobs?days=30") });
  const infra = useQuery({ queryKey: ["mon-infra"], queryFn: () => get<Infra>("/api/monitor/infra") });
  const stream = useQuery({ queryKey: ["mon-stream"], queryFn: () => get<Streaming>("/api/monitor/streaming") });
  const cost = useQuery({ queryKey: ["mon-cost", 30], queryFn: () => get<Cost>("/api/monitor/cost?days=30") });
  const s = jobs.data?.summary, c = cost.data, ms = infra.data?.machines;
  return <>
    <dl className="stats">
      <Stat label="Tỉ lệ job ổn (30 ngày)" value={s ? pct(s.rate, 1) : "…"} sub={s ? `${int(s.played)} lần chạy, ${int(s.loss)} lỗi` : undefined} />
      <Stat label="Job cần chú ý" value={s ? int(s.attention) : "…"} sub="lần chạy cuối bị lỗi" />
      <Stat label="Luồng thẻ (streaming)" value={stream.data ? { flowing: "Đang chạy", idle: "Không có lô mới", off: "Đang tắt" }[stream.data.state] : "…"}
        sub={stream.data?.minutes_since_batch != null ? `lô cuối ${dec(stream.data.minutes_since_batch, 0)} phút trước` : undefined} />
      <Stat label="Chi phí tháng này" value={c ? usd(c.spent) : "…"} sub={c ? `dự báo ${usd(c.forecast)} / ngân sách ${usd(c.budget)}` : undefined} />
      <Stat label="Máy đang chạy" value={ms ? `${ms.filter((m) => m.state === "running").length}/${ms.length}` : "…"}
        sub={ms?.map((m) => `${m.name}: ${m.state === "running" ? "bật" : "tắt"}`).join(" · ")} />
      <Stat label="Reco API" value={infra.data ? (infra.data.reco_api == null ? "Không rõ" : infra.data.reco_api ? "Hoạt động" : "Lỗi") : "…"} />
    </dl>
    {infra.data?.alarms?.filter((a) => a.state === "ALARM").map((a) => <Notice key={a.name} tone="bad" title={`${a.name} đang báo động`}>Từ {when(a.since)}</Notice>)}
    {c && c.forecast != null && c.forecast > c.budget && <Notice tone="warn" title="Dự báo vượt ngân sách tháng">Xem tab Chi phí: thành phần tốn nhất là {c.components[0]?.component} ({usd(c.components[0]?.usd)}).</Notice>}
    <Load q={jobs} lines={5}>{(d) => <>
      <section className="panel">
        <Chart title="Lần chạy theo ngày" rows={d.daily} x="day" kind="bar" fmt={(v) => int(v)} xLabel={(x) => x.slice(8, 10) + "/" + x.slice(5, 7)}
          series={[{ key: "win", label: "Thành công", color: "var(--good)" }, { key: "draw", label: "Không có dữ liệu mới", color: "var(--line-2)" }, { key: "loss", label: "Lỗi", color: "var(--bad)" }]} />
      </section>
      <h2>Cần chú ý</h2>
      {d.attention.length ? <League rows={d.attention} compact /> : <Notice tone="good" title="Không job nào đang lỗi ở lần chạy cuối" />}
    </>}</Load>
  </>;
}

function JobsTab() {
  const [days, setDays] = useState(30), [layer, setLayer] = useState(""), [find, setFind] = useState("");
  const q = useQuery({ queryKey: ["mon-jobs", days], queryFn: () => get<Standings>(`/api/monitor/jobs?days=${days}`), placeholderData: (p) => p });
  return <>
    <div className="filters">
      <label>Kỳ<select value={days} onChange={(e) => setDays(+e.target.value)}>{[7, 30, 90].map((d) => <option key={d} value={d}>{d} ngày</option>)}</select></label>
      <label>Tầng<select value={layer} onChange={(e) => setLayer(e.target.value)}><option value="">Tất cả</option><option value="src">Nguồn</option><option value="slv">Silver</option></select></label>
      <label>Tìm job<input type="search" value={find} onChange={(e) => setFind(e.target.value)} placeholder="vd corebank" /></label>
    </div>
    <Load q={q} lines={8}>{(d) => {
      const rows = d.rows.filter((r) => (!layer || r.layer === layer) && (!find || r.job.includes(find.trim().toLowerCase())));
      return <>
        <p className="note">Xếp theo tỉ lệ ổn rồi tới điểm. T = thành công, H = chạy đúng nhưng nguồn không có dữ liệu mới, B = lỗi. Bấm một dòng để xem lỗi gần nhất.
          {d.idle_jobs > 0 && ` ${d.idle_jobs} job đã khai báo nhưng không chạy lần nào trong kỳ (lịch đang tắt).`}</p>
        <div className={q.isPlaceholderData ? "stale" : ""}><League rows={rows} /></div>
      </>;
    }}</Load>
  </>;
}

function StreamingTab() {
  const q = useQuery({ queryKey: ["mon-stream"], queryFn: () => get<Streaming>("/api/monitor/streaming"), refetchInterval: 60_000 });
  return <Load q={q} lines={6}>{(d) => <>
    {d.state === "flowing" ? <Notice tone="good" title="Luồng thẻ đang chạy">Kafka → kafka-sink (5 phút một lô) → landing → silver <code>cards_authorization</code>.</Notice>
      : d.state === "idle" ? <Notice tone="warn" title="Không có lô mới trong 15 phút">Máy Kafka đang bật nhưng luồng không đổ dữ liệu: streaming đang tắt (<code>streaming.sh stop</code>) hoặc kafka-sink lỗi. Xem bảng dưới.</Notice>
      : <Notice title="Máy Kafka đang tắt">Bật lại: <code>sudo /opt/fingraph/bin/streaming.sh start</code> trên máy Kafka (qua SSM).</Notice>}
    <dl className="stats">
      <Stat label="Bản ghi 24 giờ" value={int(d.records_24h)} />
      <Stat label="Lô 24 giờ" value={int(d.hourly.reduce((n, h) => n + h.batches, 0))} sub={`${int(d.hourly.reduce((n, h) => n + h.failed, 0))} lô lỗi`} />
      <Stat label="Lô cuối" value={d.minutes_since_batch == null ? "–" : `${dec(d.minutes_since_batch, 0)} phút trước`} />
      <Stat label="Máy Kafka" value={d.machine ? (d.machine.state === "running" ? "Đang chạy" : "Đã tắt") : "–"} sub={d.machine ? `${d.machine.type}${d.machine.spot ? " · spot" : ""}` : undefined} />
    </dl>
    {d.hourly.length > 0 && <section className="panel">
      <Chart title="Bản ghi mỗi giờ (24 giờ qua)" rows={d.hourly} x="hour" kind="bar" fmt={(v) => int(v)} xLabel={(x) => `${x.slice(11, 13)}h`}
        series={[{ key: "records", label: "Bản ghi", color: "var(--s1)" }]} />
    </section>}
    <h2>Job của luồng streaming</h2>
    {d.jobs.length ? <League rows={d.jobs} compact /> : <Notice title="Chưa có lần chạy nào trong 7 ngày" />}
    <p className="note">Topic, consumer lag và dashboard gian lận realtime (Redpanda Console, Grafana) chỉ mở qua SSM cho quản trị máy Kafka; số liệu ở trang này đủ để biết luồng có chảy, chảy bao nhiêu và có lỗi không.</p>
  </>}</Load>;
}

function CostTab() {
  const q = useQuery({ queryKey: ["mon-cost", 30], queryFn: () => get<Cost>("/api/monitor/cost?days=30") });
  return <Load q={q} lines={6}>{(d) => {
    const days = [...new Set(d.daily.map((r) => r.day))].sort().map((day) => ({ day, usd: d.daily.filter((r) => r.day === day).reduce((n, r) => n + (r.usd ?? 0), 0) }));
    const total = d.components.reduce((n, c) => n + c.usd, 0) || 1;
    return <>
      <dl className="stats">
        <Stat label={`Đã chi tháng ${d.month ?? ""}`} value={usd(d.spent)} />
        <Stat label="Dự báo cả tháng" value={usd(d.forecast)} sub={d.forecast != null ? `${pct(d.forecast / d.budget, 0)} ngân sách` : undefined} />
        <Stat label="Ngân sách" value={usd(d.budget)} />
      </dl>
      <section className="panel"><Chart title="Chi phí mỗi ngày (30 ngày)" rows={days} x="day" kind="bar" fmt={(v) => usd(v)} axis={(v) => dec(v, 0)}
        xLabel={(x) => x.slice(8, 10) + "/" + x.slice(5, 7)} series={[{ key: "usd", label: "USD", color: "var(--s2)" }]}
        note="AWS báo chi phí trễ khoảng một ngày: ngày gần nhất có thể chưa đủ." /></section>
      <div className="panel scroll"><table>
        <thead><tr><th>Thành phần (30 ngày)</th><th className="num">USD</th><th>Tỉ trọng</th></tr></thead>
        <tbody>{d.components.map((c) => <tr key={c.component}><td>{c.component}</td><td className="num">{dec(c.usd, 2)}</td>
          <td><span className="bar"><i style={{ width: `${(c.usd / total) * 100}%` }} /></span> {pct(c.usd / total, 0)}</td></tr>)}</tbody>
      </table></div>
    </>;
  }}</Load>;
}

function TablesTab() {
  const q = useQuery({ queryKey: ["mon-tables"], queryFn: () => get<Tables>("/api/monitor/tables") });
  return <Load q={q} lines={6}>{(d) => <>
    <h2>Sức khoẻ bảng Iceberg</h2>
    <div className="panel scroll tall"><table>
      <thead><tr><th>Bảng</th><th className="num">Dòng</th><th className="num">Thay đổi</th><th className="num">File</th><th className="num">MB</th><th>Ghi lần cuối</th><th>Nhận xét</th></tr></thead>
      <tbody>{d.tables.map((t) => <tr key={`${t.db}.${t.table}`}><td>{t.db}.<b>{t.table}</b></td><td className="num">{int(t.rows)}</td>
        <td className="num">{t.rows_delta == null ? "–" : `${t.rows_delta > 0 ? "+" : ""}${int(t.rows_delta)}`}</td><td className="num">{int(t.files)}</td>
        <td className="num">{dec(t.size_mb, 1)}</td><td>{when(t.last_write?.replace(" UTC", "Z").replace(" ", "T"))}</td>
        <td><Tag tone={t.flag === "ổn" ? "good" : "warn"}>{t.flag}</Tag></td></tr>)}</tbody>
    </table></div>
    <h2>Cỡ máy Spark (14 ngày)</h2>
    <div className="panel scroll"><table>
      <thead><tr><th>Job</th><th className="num">Lần</th><th className="num">Worker</th><th className="num">CPU TB</th><th className="num">Heap max</th><th className="num">Thời gian TB</th><th>Gợi ý</th></tr></thead>
      <tbody>{d.spark.map((s) => <tr key={`${s.job}.${s.entry}`}><td>{s.entry}<small>{s.job}</small></td><td className="num">{int(s.runs)}</td>
        <td className="num">{int(s.workers)} <small>{s.worker_type}</small></td><td className="num">{pct(s.cpu_avg, 0)}</td><td className="num">{pct(s.heap_max, 0)}</td>
        <td className="num">{secs(s.seconds)}</td><td><Tag tone={s.verdict.startsWith("Thiếu") || s.verdict.startsWith("CPU") ? "warn" : "plain"}>{s.verdict}</Tag></td></tr>)}</tbody>
    </table></div>
  </>}</Load>;
}

const ACTION: Record<string, string> = {
  login: "Đăng nhập", sql: "Chạy SQL", campaign_export: "Xuất danh sách chiến dịch", assistant: "Hỏi trợ lý AI",
  feedback: "Phản hồi gợi ý", mlops_approve: "Duyệt mô hình", mlops_rollback: "Quay lại mô hình cũ",
};
const act = (a: string) => ACTION[a] ?? a;
const brief = (r: AuditRow) => {
  const d = r.detail;
  if (r.action === "sql") return `${String(d.role ?? "")}: ${String(d.sql ?? "").slice(0, 140)}`;
  if (r.action === "campaign_export") return `${String(d.product ?? "")}, ${int(Number(d.rows ?? 0))} dòng`;
  if (r.action === "feedback") return `khách ${String(d.client_id ?? "")} · ${String(d.product ?? "")} · ${String(d.event ?? "")}`;
  if (r.action === "mlops_approve") return `${String(d.candidate ?? "")} thay ${String(d.replaces ?? "")}`;
  if (r.action === "mlops_rollback") return `về ${String(d.version ?? "")}`;
  return Object.entries(d).filter(([k]) => k !== "usage").map(([k, v]) => `${k}=${typeof v === "object" ? JSON.stringify(v) : String(v)}`).join(" · ");
};

function AuditTab() {
  const [days, setDays] = useState(7);
  const [who, setWho] = useState("");
  const [only, setOnly] = useState(false);
  const q = useQuery({ queryKey: ["mon-audit", days], queryFn: () => get<Audit>(`/api/monitor/audit?days=${days}`) });
  return <Load q={q} lines={6}>{(d) => {
    const rows = d.rows.filter((r) => (!who || r.user === who) && (!only || r.sensitive));
    return <>
      <div className="filters">
        <label>Khoảng <select value={days} onChange={(e) => setDays(+e.target.value)}>{[1, 7, 30].map((n) => <option key={n} value={n}>{n} ngày</option>)}</select></label>
        <label>Người <select value={who} onChange={(e) => setWho(e.target.value)}><option value="">Tất cả</option>{d.by_user.map((u) => <option key={u.user}>{u.user}</option>)}</select></label>
        <label><input type="checkbox" checked={only} onChange={(e) => setOnly(e.target.checked)} /> Chỉ việc nhạy cảm</label>
      </div>
      <div className="stats">
        <Stat label="Sự kiện" value={int(d.total)} /><Stat label="Người dùng" value={int(d.people)} />
        <Stat label="Việc nhạy cảm" value={int(d.sensitive)} sub="SQL, xuất danh sách, duyệt / quay lại mô hình" />
      </div>
      <h2>Theo người dùng</h2>
      <div className="panel scroll"><table>
        <thead><tr><th>Người dùng</th><th className="num">Sự kiện</th><th className="num">Nhạy cảm</th><th>Việc đã làm</th><th>Lần cuối</th></tr></thead>
        <tbody>{d.by_user.map((u) => <tr key={u.user}><td><button type="button" className="link" onClick={() => setWho(u.user)}>{u.user}</button></td>
          <td className="num">{int(u.events)}</td><td className="num">{u.sensitive ? <Tag tone="warn">{int(u.sensitive)}</Tag> : 0}</td>
          <td>{Object.entries(u.actions).map(([a, n]) => `${act(a)} ${n}`).join(" · ")}</td><td>{when(u.last)}</td></tr>)}</tbody>
      </table></div>
      <h2>Mới nhất{who ? ` của ${who}` : ""} ({rows.length} / {d.rows.length})</h2>
      {rows.length ? <div className="panel scroll tall"><table>
        <thead><tr><th>Lúc</th><th>Người</th><th>Việc</th><th>Chi tiết</th></tr></thead>
        <tbody>{rows.map((r, i) => <tr key={i}><td>{when(r.ts)}</td><td>{r.user}</td>
          <td>{r.sensitive ? <Tag tone="warn">{act(r.action)}</Tag> : act(r.action)}</td><td><small>{brief(r)}</small></td></tr>)}</tbody>
      </table></div> : <Notice title="Không có sự kiện trong khoảng này" />}
    </>;
  }}</Load>;
}

export function Monitor() {
  const { tab = "" } = useParams();
  return (
    <Page title="Giám sát nền tảng" lead="Job nguồn và silver, luồng streaming, chi phí, bảng dữ liệu. Số liệu job cập nhật tức thì từ nhật ký chạy.">
      <nav className="tabs" aria-label="Phần giám sát">{TABS.map(([to, label]) => <NavLink key={to} to={`/giam-sat${to ? `/${to}` : ""}`} end>{label}</NavLink>)}</nav>
      {tab === "job" ? <JobsTab /> : tab === "streaming" ? <StreamingTab /> : tab === "chi-phi" ? <CostTab /> : tab === "bang" ? <TablesTab /> : tab === "nhat-ky" ? <AuditTab /> : <Overview />}
    </Page>
  );
}
