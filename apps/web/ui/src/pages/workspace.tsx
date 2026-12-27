// Workspace của nhóm data-platform (kiểu Databricks): Job & luồng chạy, Entry, Streaming, Truy cập AWS.
// Xem thì vào là xem được. Việc có ghi trên AWS (chạy, dừng, tạm dừng lịch, bật tắt streaming, mở Console) đòi đăng nhập lại
// mã TOTP (đăng nhập Cognito hoặc khung xác thực lại) trong STEPUP phút: máy chủ trả 403 "stepup", trang mời xác thực lại ở cửa sổ riêng.
import { useMutation, useQuery } from "@tanstack/react-query";
import { useEffect, useMemo, useRef, useState } from "react";
import { Link, NavLink, useParams, useSearchParams } from "react-router-dom";
import { get, post, type WsAccess, type WsCommand, type WsEntries, type WsJob, type WsJobDetail, type WsJobs, type WsLogs, type WsPaths, type WsRun, type WsRunFlow, type WsStreaming } from "../api";
import { int, when } from "../format";
import { Load, Notice, Page, Stat, Tag } from "../ui";
import { CheckpointPanel } from "./checkpoint";
import { JobFlowPanel } from "./job-flow";
import { EntryEditor } from "./entry-editor";
import { StreamJobs } from "./stream-job";
import { chEditor, StreamState } from "./stream-state";
import { BackfillPanel, JobLineage, QualityTrendPanel } from "./job-extras";
import { OpError, QualityCell, secs, Status, STATUS, StepUp, useOperate } from "../operate";

const Dots = ({ recent }: { recent: (string | null)[] }) => (
  <span className="form" aria-label={`5 lần gần nhất: ${recent.map((r) => (r && STATUS[r]?.[0]) || r).join(", ") || "chưa có"}`}>
    {Array.from({ length: 5 - recent.length }, (_, i) => <i key={`p${i}`} className="none" />)}
    {recent.map((r, i) => <i key={i} className={r === "SUCCESS" ? "win" : r === "FAILED" ? "loss" : "draw"} title={(r && STATUS[r]?.[0]) || ""}>
      {r === "SUCCESS" ? "✓" : r === "FAILED" ? "✕" : r === "RUNNING" ? "…" : "–"}</i>)}
  </span>
);

export const TABS = [["/jobs", "Job & luồng chạy"], ["/entries", "Entry cấu hình"], ["/streaming", "Streaming"], ["/aws", "Truy cập AWS"]] as const;
const Tabs = () => <nav className="tabs" aria-label="Workspace">{TABS.map(([to, label]) => <NavLink key={to} to={to}>{label}</NavLink>)}</nav>;

// ---------------------------------------------------------------- Job & luồng chạy
export function Jobs() {
  const q = useQuery({ queryKey: ["ws", "jobs"], queryFn: () => get<WsJobs>("/api/ws/jobs"), refetchInterval: 30_000 });
  const [layer, setLayer] = useState("");
  const [text, setText] = useState("");
  const [only, setOnly] = useState("");
  return (
    <Page title="Job & luồng chạy" lead="Mọi job của lakehouse ở một chỗ: nguồn, silver, transform gold / pre-train / ontology. Bấm một job để xem lần chạy, log Glue và cấu hình, hoặc chạy ngay.">
      <Tabs />
      <Load q={q}>{(d) => {
        const rows = d.jobs.filter((j) => (!layer || j.layer === layer) && (!text || j.id.includes(text.trim().toLowerCase()))
          && (!only || (only === "failing" ? j.last?.status === "FAILED" : only === "paused" ? j.paused : only === "running" ? j.running : j.schedule_on && !j.paused)));
        return <>
          <dl className="stats">
            <Stat label="Job" value={int(d.summary.jobs)} sub={`${int(d.summary.enabled)} đang bật`} />
            <Stat label="Có lịch chạy" value={int(d.summary.scheduled)} sub={d.summary.paused ? `${int(d.summary.paused)} đang tạm dừng lịch` : "không job nào tạm dừng"} />
            <Stat label="Đang chạy" value={int(d.summary.running)} />
            <Stat label="Lần cuối lỗi" value={d.summary.failing ? <Tag tone="bad">{int(d.summary.failing)}</Tag> : "0"} />
          </dl>
          <div className="filters">
            <label>Tầng<select value={layer} onChange={(e) => setLayer(e.target.value)}><option value="">Tất cả</option>
              {Object.entries(d.layers).map(([k, v]) => <option key={k} value={k}>{v}</option>)}</select></label>
            <label>Lọc<select value={only} onChange={(e) => setOnly(e.target.value)}><option value="">Tất cả</option><option value="failing">Lần cuối lỗi</option>
              <option value="running">Đang chạy</option><option value="scheduled">Có lịch</option><option value="paused">Tạm dừng lịch</option></select></label>
            <label>Tìm<input value={text} onChange={(e) => setText(e.target.value)} placeholder="tên job, vd. corebank" /></label>
          </div>
          <JobTable rows={rows} />
        </>;
      }}</Load>
    </Page>
  );
}

function JobTable({ rows }: { rows: WsJob[] }) {
  if (!rows.length) return <Notice title="Không có job nào khớp bộ lọc." />;
  return (
    <div className="panel scroll tall"><table>
      <thead><tr><th>Job</th><th>Tầng</th><th>Lịch</th><th>5 lần gần nhất</th><th>Lần cuối</th><th className="num">Thời gian</th><th className="num">Dòng ghi</th></tr></thead>
      <tbody>{rows.map((j) => (
        <tr key={j.id} className={j.last?.status === "FAILED" ? "bad-row" : !j.enabled ? "stale" : ""}>
          <td><Link to={`/jobs/${j.id}`}><b>{j.name}</b></Link>{!j.enabled && <> <Tag>tắt</Tag></>}{j.running && <> <Tag tone="warn">đang chạy</Tag></>}
            <small>{[j.kind, j.target].filter(Boolean).join(" · ")}</small></td>
          <td>{j.layer_label}</td>
          <td>{j.paused ? <Tag tone="warn">tạm dừng</Tag> : j.schedule_on ? <code>{j.schedule}</code> : <small>theo sự kiện / tay</small>}
            {j.paused && j.paused_by && <small>bởi {j.paused_by}</small>}</td>
          <td><Dots recent={j.recent} /></td>
          <td><Status s={j.last?.status} /><small>{when(j.last?.started_at)}</small></td>
          <td className="num">{secs(j.last?.seconds)}</td><td className="num">{int(j.last?.records)}</td>
        </tr>))}</tbody>
    </table></div>
  );
}

/** Tab của trang job theo tầng: src có mốc, slv có chất lượng + backfill, transform không có entry YAML. */
export const jobTabs = (d: { layer: string }) => ([["flow", "Flow"], ["runs", "Lần chạy"],
  ...(d.layer !== "xfm" ? [["config", "Config & YAML"]] : []), ...(d.layer === "src" ? [["checkpoint", "Checkpoint"]] : []),
  ...(d.layer === "slv" ? [["quality", "Chất lượng"], ["backfill", "Backfill"]] : [])] as [string, string][]);

export function JobPage() {
  const { id = "" } = useParams();
  const q = useQuery({ queryKey: ["ws", "job", id], queryFn: () => get<WsJobDetail>(`/api/ws/jobs/${id}`),
    refetchInterval: (qq) => (qq.state.data?.runs.some((r) => r.status === "RUNNING" || r.status === "STARTED") ? 10_000 : 60_000) });
  const op = useOperate([["ws", "job", id], ["ws", "jobs"], ["ws", "cfg", id], ["ws", "flow", id], ["ws", "entries"], ["ws", "ckpt", id], ["mon"]]);
  const [sp, setSp] = useSearchParams();
  const [open, setOpen] = useState<string | null>(sp.get("run"));   // ?run=<id>: mở sẵn log lần chạy (link từ trang Giám sát)
  const runParam = sp.get("run");
  useEffect(() => { if (runParam) setOpen(runParam); }, [id, runParam]);   // link sang lần chạy cha / con (cùng component, đổi job)
  // Tab trong URL (?tab=) để gửi link đúng chỗ; ?run= mở thẳng tab Lần chạy
  const tab = sp.get("tab") ?? (sp.get("run") ? "runs" : "flow");
  const setTab = (t: string) => setSp((cur) => { const n = new URLSearchParams(cur); n.set("tab", t); n.delete("run"); return n; }, { replace: true });
  const reason = useRef("");
  const d = q.data;
  const pipe = d && d.layer !== "xfm";
  const actions = d && <>
    <button type="button" className="primary" disabled={!d.enabled} onClick={() => op.ask({ title: `Chạy ${d.name} ngay?`, action: "Chạy", path: `/api/ws/jobs/${id}/run`, body: { dry_run: false },
      text: <p>{pipe ? "Qua Lambda trigger như lịch chạy: khoá chống chạy trùng, ghi nhật ký, kích luồng sau khi xong." : `Glue job ${d.glue_job} với --TRANSFORM ${d.name}.`} Lần chạy được ghi tên bạn.</p> })}>Chạy ngay</button>
    {pipe && <button type="button" disabled={!d.enabled} onClick={() => op.ask({ title: `Chạy thử ${d.name}?`, action: "Chạy thử", path: `/api/ws/jobs/${id}/run`, body: { dry_run: true },
      text: <p>Đọc nguồn và kiểm dữ liệu nhưng không ghi lake, không kích luồng sau.</p> })}>Chạy thử</button>}
    {pipe && <button type="button" onClick={() => op.ask({ title: "Kiểm cấu hình entry?", action: "Kiểm", path: `/api/ws/jobs/${id}/validate`, text: <p>Trigger dựng lại tham số Glue từ cấu hình hiện tại, không chạy gì.</p> })}>Kiểm cấu hình</button>}
    {pipe && (d.paused
      ? <button type="button" onClick={() => op.ask({ title: "Chạy lại theo lịch?", action: "Tiếp tục lịch", path: `/api/ws/jobs/${id}/resume`, text: <p>Lịch {d.schedule ?? ""} được đặt lại trong vài giây.</p> })}>Tiếp tục lịch</button>
      : <button type="button" onClick={() => op.ask({ title: "Tạm dừng chạy tự động?", action: "Tạm dừng", path: `/api/ws/jobs/${id}/pause`, body: () => ({ reason: reason.current }),
        text: <><p>Gỡ lịch và bỏ các lần kích từ luồng trước. Chạy tay vẫn được. Tạm dừng giữ qua các lần deploy cho tới khi có người bấm Tiếp tục.</p>
          <label>Lý do<input defaultValue="" onChange={(e) => { reason.current = e.target.value; }} maxLength={300} placeholder="vd. nguồn đang bảo trì" /></label></> })}>Tạm dừng lịch</button>)}
  </>;
  return (
    <Page title={d ? d.name : "Job"} lead={d ? [d.layer_label, d.kind, d.description].filter(Boolean).join(" · ") : undefined} actions={actions}>
      <p><Link to="/jobs">← Tất cả job</Link></p>
      <OpError e={op.error} />
      {op.result && <Notice tone="good" title={`Đã gửi: ${String(op.result.status ?? "OK")}`}>{op.result.run_id ? <>Mã lần chạy <code>{String(op.result.run_id)}</code>.</> : null}
        {op.result.glue_args ? <pre className="code">{JSON.stringify(op.result.glue_args, null, 2)}</pre> : null}</Notice>}
      <Load q={q}>{(d) => <>
        {d.paused && <Notice tone="warn" title={`Lịch đang tạm dừng bởi ${d.paused_by ?? "?"}`}>{when(d.paused_at)}{d.paused_reason ? ` · ${d.paused_reason}` : ""}</Notice>}
        {!d.enabled && <Notice title="Entry đang tắt (enabled: false trong YAML)">Bật lại bằng cách sửa YAML trong repo ETL; CI đồng bộ khi merge.</Notice>}
        <dl className="stats">
          <Stat label="Lịch" value={d.schedule_on && d.schedule ? <code>{d.schedule}</code> : "Không có"} sub={d.layer === "xfm" ? "chạy tay hoặc theo vòng MLOps" : undefined} />
          <Stat label="Đích" value={d.target ?? (d.layer === "src" && d.dataset ? `landing/${d.dataset}` : null) ?? d.glue_job ?? "–"} />
          <Stat label="Chủ entry" value={d.owner || "–"} sub={d.config_sha ? `cấu hình ${d.config_sha.slice(0, 10)}` : undefined} />
        </dl>
        {d.paths && (d.paths.landing || d.paths.silver) && <section className="panel"><h2>Đường dẫn S3</h2><S3Paths p={d.paths} />
          <p className="note">Mở bằng Console từ app (Truy cập AWS, đủ quyền của role data engineer) hoặc truy vấn bảng qua SQL editor.</p></section>}
        <div className="tabs" role="tablist" aria-label="Phần của job">{jobTabs(d).map(([k, label]) =>
          <button key={k} type="button" role="tab" aria-selected={tab === k} className={tab === k ? "on" : ""} onClick={() => setTab(k)}>{label}</button>)}</div>
        {tab === "flow" && <><JobFlowPanel id={id} onTab={setTab} /><JobLineage layer={d.layer} name={d.name} /></>}
        {tab === "runs" && <section className="panel"><h2>Lần chạy</h2>
          {d.runs.length ? <div className="scroll"><table>
            <thead><tr><th>Bắt đầu</th><th>Kết quả</th><th className="num">Thời gian</th><th className="num">Dòng ghi</th>{d.layer === "slv" && <th>Chất lượng</th>}<th>Kích bởi</th><th /></tr></thead>
            <tbody>{d.runs.map((r) => [
              <tr key={r.run_id} className={r.status === "FAILED" ? "bad-row" : ""}>
                <td>{when(r.started_at)}<small><code>{r.run_id}</code></small></td>
                <td><Status s={r.status} />{r.error && <small>{r.error}</small>}</td>
                <td className="num">{secs(r.seconds)}</td><td className="num">{int(r.records ?? r.quality?.rows_out)}</td>
                {d.layer === "slv" && <td><QualityCell q={r.quality} /></td>}
                <td>{r.by ?? r.trigger ?? "–"}{r.workers ? <small>{r.workers} × {r.worker_type}</small> : null}</td>
                <td className="actions">
                  <button type="button" className="link" onClick={() => setOpen(open === r.run_id ? null : r.run_id)}>{open === r.run_id ? "Ẩn log" : "Log"}</button>
                  {(r.status === "RUNNING" || r.status === "STARTED") && <button type="button" className="link" onClick={() => op.ask({ title: "Dừng lần chạy này?", action: "Dừng",
                    path: `/api/ws/jobs/${id}/runs/${r.run_id}/stop`, text: <p>{d.layer === "xfm" ? "Glue dừng job đang chạy." : "Step Functions huỷ execution, Glue job dừng theo, khoá chạy được nhả."} Dữ liệu ghi dở không được commit.</p> })}>Dừng</button>}
                </td>
              </tr>,
              open === r.run_id ? <tr key={`${r.run_id}-log`}><td colSpan={d.layer === "slv" ? 7 : 6}><RunLogs id={id} run={r} /></td></tr> : null,
            ])}</tbody>
          </table></div> : <p>Chưa có lần chạy nào được ghi.</p>}
        </section>}
        {tab === "config" && pipe && <EntryEditor id={id} op={op} />}
        {tab === "checkpoint" && d.layer === "src" && <CheckpointPanel id={id} op={op} />}
        {tab === "quality" && d.layer === "slv" && (d.quality_trend ? <QualityTrendPanel t={d.quality_trend} />
          : <Notice title="Chưa có số liệu chất lượng">Mỗi lần chạy silver ghi số dòng vào / ra, lỗi ép kiểu, trùng khoá; tab này vẽ xu hướng khi đã có vài lần chạy.</Notice>)}
        {tab === "backfill" && d.layer === "slv" && <BackfillPanel id={id} op={op} />}
      </>}</Load>
      {op.dialog}
    </Page>
  );
}

function S3Paths({ p, run }: { p: WsPaths; run?: boolean }) {
  const rows: [string, string | null | undefined][] = [
    ["Raw (landing)", p.landing], [run ? "Manifest của lần chạy" : "Manifest", run ? p.manifest ?? p.manifests : p.manifests],
    ["Silver", p.silver ? `${p.silver}${p.silver_table ? `  (${p.silver_table})` : ""}` : p.silver_table]];
  return (
    <dl className="s3-paths">{rows.filter(([, v]) => v).map(([k, v]) => <div key={k}><dt>{k}</dt><dd><code>{v}</code>
      <button type="button" className="link" onClick={() => navigator.clipboard?.writeText(String(v).split("  (")[0])}>Chép</button></dd></div>)}</dl>
  );
}

/** Luồng Step Functions của lần chạy: các bước, lỗi, link Console; lần chạy cha (silver) hoặc con (sourcing -> silver). */
function RunFlow({ id, run }: { id: string; run: WsRun }) {
  const live = run.status === "RUNNING" || run.status === "STARTED";
  const q = useQuery({ queryKey: ["ws", "run-flow", id, run.run_id], queryFn: () => get<WsRunFlow>(`/api/ws/jobs/${id}/runs/${run.run_id}/flow`),
    refetchInterval: (qq) => (live || qq.state.data?.execution?.status === "RUNNING" || (id.startsWith("src.") && !qq.state.data?.children.length) ? 15_000 : false) });
  return (
    <Load q={q} lines={2}>{(f) => <div className="run-flow">
      <div className="actions"><b>Step Functions</b>
        {f.execution ? <><Status s={f.execution.status} /><a href={f.execution.console} target="_blank" rel="noopener">Mở execution trên AWS</a>
          <small><code>{f.execution.name}</code></small></> : <small>{f.note}</small>}</div>
      {f.execution?.error && <Notice tone="bad" title={f.execution.error} />}
      {!!f.execution?.steps.length && <ol className="sfn-steps">{f.execution.steps.map((s, i) => (
        <li key={i} className={s.status === "FAILED" ? "bad" : ""}><b>{s.name}</b><Status s={s.status} />{s.seconds != null && <small>{secs(s.seconds)}</small>}
          {s.error && <small className="err">{s.error}</small>}</li>))}</ol>}
      {f.parent && <p>Được kích bởi <Link to={`/jobs/${f.parent.job_id}?run=${f.parent.run_id}`}>{f.parent.job_id}</Link>, lần chạy <code>{f.parent.run_id}</code>.</p>}
      {id.startsWith("src.") && <div className="actions"><b>Raw → silver</b>
        {f.children.length ? f.children.map((c) => <span key={c.run_id} className="child-run">
          <Link to={`/jobs/${c.job_id}?run=${c.run_id}`}>{c.job_id}</Link> <Status s={c.status} />
          {c.console && <a href={c.console} target="_blank" rel="noopener">execution</a>}</span>)
          : <small>{live ? "Chờ sourcing xong để kích silver." : "Chưa thấy lần silver nào được kích từ lần chạy này (không có dữ liệu mới, chạy thử, hoặc tắt chain)."}</small>}</div>}
      {f.paths && <S3Paths p={f.paths} run />}
    </div>}</Load>
  );
}

function RunLogs({ id, run }: { id: string; run: WsRun }) {
  const [stream, setStream] = useState<"output" | "error">(run.status === "FAILED" ? "error" : "output");
  const live = run.status === "RUNNING" || run.status === "STARTED";
  const q = useQuery({ queryKey: ["ws", "log", id, run.run_id, stream], queryFn: () => get<WsLogs>(`/api/ws/jobs/${id}/runs/${run.run_id}/logs?stream=${stream}`),
    refetchInterval: live ? 10_000 : false });
  return (
    <div className="log">
      {!id.startsWith("xfm.") && <RunFlow id={id} run={run} />}
      <div className="actions"><b>Log Glue</b>
        {(["output", "error"] as const).map((s) => <button key={s} type="button" className={stream === s ? "primary" : ""} onClick={() => setStream(s)}>{s === "output" ? "Đầu ra" : "Lỗi / driver"}</button>)}
        {q.data?.glue_run_id && <small><code>{q.data.glue_run_id}</code>{q.data.group ? ` · ${q.data.group}` : ""}</small>}</div>
      <Load q={q} lines={2}>{(l) => l.lines.length ? <pre className="code">{l.lines.map((x) => `${x.ts.slice(11, 19)}  ${x.text}`).join("\n")}</pre> : <p>{l.note ?? "Không có dòng log nào."}</p>}</Load>
    </div>
  );
}

// ---------------------------------------------------------------- Entry
export function Entries() {
  const q = useQuery({ queryKey: ["ws", "entries"], queryFn: () => get<WsEntries>("/api/ws/entries") });
  const [domain, setDomain] = useState("");
  return (
    <Page title="Entry cấu hình" lead="Mỗi entry YAML là một job: entry nguồn đưa dữ liệu vào landing, entry silver đọc dataset đó và ghi bảng Iceberg. Dòng chảy nối hai bên bằng tên dataset.">
      <Tabs />
      <Load q={q}>{(d) => {
        const rows = d.entries.filter((e) => !domain || e.domain === domain);
        return <>
          <dl className="stats">
            <Stat label="Entry nguồn" value={int(d.summary.src)} /><Stat label="Entry silver" value={int(d.summary.slv)} />
            <Stat label="Đang tắt" value={int(d.summary.disabled)} />
            <Stat label="Silver chưa có nguồn" value={d.summary.orphans ? <Tag tone="warn">{int(d.summary.orphans)}</Tag> : "0"} sub="dataset không khớp entry nguồn nào" />
          </dl>
          <div className="filters"><label>Miền dữ liệu<select value={domain} onChange={(e) => setDomain(e.target.value)}><option value="">Tất cả</option>
            {d.domains.map((x) => <option key={x}>{x}</option>)}</select></label></div>
          <div className="panel scroll tall"><table>
            <thead><tr><th>Entry</th><th>Tầng</th><th>Dataset</th><th>Ghi ra</th><th>Lịch</th><th>Dòng chảy</th></tr></thead>
            <tbody>{rows.map((e) => (
              <tr key={e.id} className={e.enabled ? "" : "stale"}>
                <td><Link to={`/jobs/${e.id}`}><b>{e.name}</b></Link>{!e.enabled && <> <Tag>tắt</Tag></>}<small>{[e.kind, e.owner].filter(Boolean).join(" · ")}</small></td>
                <td>{e.layer_label}</td><td><code>{e.dataset ?? "–"}</code></td><td>{e.target ?? "–"}</td>
                <td>{e.paused ? <Tag tone="warn">tạm dừng</Tag> : e.schedule ? <code>{e.schedule}</code> : <small>theo sự kiện</small>}</td>
                <td>{e.upstream.map((u) => <Link key={u} to={`/jobs/${u}`}>← {u.slice(4)} </Link>)}{e.downstream.map((u) => <Link key={u} to={`/jobs/${u}`}>→ {u.slice(4)} </Link>)}
                  {e.layer === "slv" && !e.upstream.length && <Tag tone="warn">chưa có nguồn</Tag>}</td>
              </tr>))}</tbody>
          </table></div>
        </>;
      }}</Load>
    </Page>
  );
}

// ---------------------------------------------------------------- Streaming
export function Streaming() {
  const q = useQuery({ queryKey: ["ws", "streaming"], queryFn: () => get<WsStreaming>("/api/ws/streaming"), refetchInterval: 30_000 });
  const op = useOperate([["ws", "streaming"]]);
  const [cmd, setCmd] = useState<string | null>(null);
  useEffect(() => { if (op.result?.command_id) setCmd(String(op.result.command_id)); }, [op.result]);
  const c = useQuery({ queryKey: ["ws", "cmd", cmd], queryFn: () => get<WsCommand>(`/api/ws/streaming/commands/${cmd}`), enabled: !!cmd,
    refetchInterval: (qq) => (qq.state.data?.done ? false : 3_000) });
  const st = (a: string, title: string, text: string) => op.ask({ title, action: "Gửi lệnh", path: `/api/ws/streaming/${a}`, text: <p>{text}</p> });
  return (
    <Page title="Streaming" lead="Luồng thẻ realtime: producer → Redpanda → ClickHouse (luật gian lận) → Grafana, song song consumer ghi vào lake mỗi 5 phút.">
      <Tabs />
      <OpError e={op.error} />
      <Load q={q}>{(d) => {
        const on = d.machine?.state === "running";
        return <>
          <dl className="stats">
            <Stat label="Máy Kafka" value={d.machine ? <Tag tone={on ? "good" : "warn"}>{d.machine.state}</Tag> : <Tag tone="bad">không thấy</Tag>}
              sub={d.machine ? `${d.machine.type}${d.machine.spot ? " · spot" : ""} · ${d.machine.id}` : "chưa dựng máy"} />
          </dl>
          {!on && <Notice tone="warn" title="Máy Kafka đang tắt">Grafana, Redpanda Console và lệnh streaming dùng được khi máy chạy (runbook khởi động, mục 3).</Notice>}
          <div className="two">
            <section className="panel"><h2>Bật / tắt luồng</h2>
              <p>Hạ tầng (Redpanda, ClickHouse, Grafana) luôn chạy; lệnh chỉ bật tắt producer, consumer vào lake và ClickHouse đọc Kafka. Offset được giữ nên bật lại thì đọc tiếp.</p>
              <div className="actions">
                <button type="button" disabled={!on} onClick={() => st("status", "Xem tình trạng luồng?", "Hiện unit, lag từng consumer group, ClickHouse ingest.")}>Tình trạng</button>
                <button type="button" className="primary" disabled={!on} onClick={() => st("start", "Bật luồng streaming?", "Bật producer thẻ, consumer vào lake và ClickHouse đọc Kafka. Tốn thêm Glue cho các lô 5 phút.")}>Bật</button>
                <button type="button" disabled={!on} onClick={() => st("stop", "Tắt luồng streaming?", "Dừng producer và consumer. Dashboard realtime đứng yên cho tới khi bật lại.")}>Tắt</button>
              </div>
              {cmd && <Load q={c} lines={2}>{(r) => <><p><Status s={r.done ? (r.status === "Success" ? "SUCCESS" : "FAILED") : "RUNNING"} /> {r.status}</p>
                {(r.output || r.error) && <pre className="code">{r.output}{r.error && `\n${r.error}`}</pre>}</>}</Load>}
            </section>
            <section className="panel"><h2>Công cụ trên máy Kafka</h2>
              <p>Mở qua app bằng đăng nhập hiện tại (không cần SSM port forward). Chỉ nhóm data-platform.</p>
              <div className="actions">
                <a className={`button${on ? " primary" : " disabled"}`} href={d.grafana} target="_blank" rel="noopener">Grafana: gian lận realtime</a>
                <a className={`button${on ? "" : " disabled"}`} href={d.console} target="_blank" rel="noopener">Redpanda Console: topic, consumer lag</a>
                <Link className={`button${on ? "" : " disabled"}`} to={chEditor()}>ClickHouse: truy vấn SQL</Link>
              </div>
              <p className="note">Grafana đăng nhập bằng tên của bạn (auth proxy). Redpanda Console dùng user Kafka chỉ đọc.</p>
            </section>
          </div>
          <StreamJobs />
          {on && <StreamState />}
        </>;
      }}</Load>
      {op.dialog}
    </Page>
  );
}

// ---------------------------------------------------------------- Truy cập AWS
const actionsOf = (p: WsAccess["policies"]["read"]) => [...new Set(p.Statement.flatMap((s) => (Array.isArray(s.Action) ? s.Action : [s.Action])))];

export function Access() {
  const q = useQuery({ queryKey: ["ws", "access"], queryFn: () => get<WsAccess>("/api/ws/access"), refetchInterval: 30_000 });
  const [left, setLeft] = useState<number | null>(null);
  useEffect(() => {
    if (!q.data) return;
    const end = Date.now() + q.data.stepup_left * 1000;
    const t = setInterval(() => setLeft(Math.max(0, Math.round((end - Date.now()) / 1000))), 1000);
    setLeft(q.data.stepup_left);
    return () => clearInterval(t);
  }, [q.data]);
  const m = useMutation({ mutationFn: () => post<{ url: string }>("/api/ws/console"), onSuccess: (r) => { window.open(r.url, "_blank", "noopener"); } });
  const groups = useMemo(() => q.data && ([["read", "Xem (mọi người trong nhóm)"], ["operator", "Thao tác (sau khi xác thực lại)"], ["console", "AWS Console từ app"], ["status", "Tình trạng streaming (lệnh SSM cố định, chỉ đọc)"]] as const)
    .map(([k, label]) => ({ k, label, acts: actionsOf(q.data!.policies[k]) })), [q.data]);
  return (
    <Page title="Truy cập AWS" lead="App không giữ khoá AWS của ai. Máy chủ assume role data-engineer cho từng việc với quyền vừa đủ, gắn tên bạn vào phiên để CloudTrail ghi lại ai đã làm gì.">
      <Tabs />
      <Load q={q}>{(d) => <>
        <dl className="stats">
          <Stat label="Bạn" value={d.user} sub={`SourceIdentity: ${d.source_identity}`} />
          <Stat label="Role" value={d.role ? d.role.split("/").pop() : `profile ${d.profile}`} sub={d.role ? "assume từ máy portal, session policy theo việc" : "máy cá nhân"} />
          <Stat label="Được thao tác" value={d.can_operate && left ? <Tag tone="good">còn {Math.floor(left / 60)}:{String(left % 60).padStart(2, "0")}</Tag> : <Tag tone="warn">cần xác thực lại</Tag>}
            sub={d.signed_in_at ? `đăng nhập lúc ${when(new Date(d.signed_in_at * 1000).toISOString())}` : undefined} />
        </dl>
        {!(d.can_operate && left) && <StepUp minutes={d.stepup_minutes} />}
        <section className="panel"><h2>AWS Console</h2>
          <p>Mở Console 1 giờ bằng phiên của bạn: xem Glue job, Step Functions, log, máy, cảnh báo. Không mở được file dữ liệu trên S3 (dữ liệu chỉ đọc qua Athena với Lake Formation).</p>
          <div className="actions"><button type="button" className="primary" disabled={m.isPending} onClick={() => m.mutate()}>{m.isPending ? "Đang tạo link…" : "Mở AWS Console"}</button></div>
          <OpError e={m.error} />
        </section>
        <section className="panel"><h2>Quyền của từng loại phiên</h2>
          <div className="two">{groups?.map((g) => <div key={g.k}><h3>{g.label}</h3><ul className="checks">{g.acts.map((a) => <li key={a}><code>{a}</code></li>)}</ul></div>)}</div>
          <p className="note">Là giao của quyền role data-engineer và session policy: phiên không bao giờ rộng hơn role. Bảng cấu hình job chỉ ghi được các cột tạm dừng; lệnh trên máy Kafka chỉ là <code>streaming.sh status|start|stop</code>.</p>
        </section>
      </>}</Load>
    </Page>
  );
}
