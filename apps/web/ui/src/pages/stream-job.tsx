// Job streaming trên máy Kafka như job thật (apps/web/streamjobs.py): flow, trạng thái, bật / tắt từng job, cấu hình YAML + hotfix,
// kéo lại dữ liệu (lùi offset / thời điểm), lần chạy. Việc có ghi đòi đăng nhập lại (useOperate), lệnh trên máy là chuỗi cố định.
import { useMutation, useQuery } from "@tanstack/react-query";
import { useEffect, useState } from "react";
import { Link, useParams } from "react-router-dom";
import { get, post, type StmConfig, type WsStmJob, type WsStmJobs } from "../api";
import { int, when } from "../format";
import { OpError, secs, Status, useOperate } from "../operate";
import { Load, Notice, Page, Stat, Tag } from "../ui";
import { CheckpointPanel } from "./checkpoint";

const ACTION: Record<string, [string, string]> = {
  start: ["Chạy", "Bật lại job. Service đọc tiếp từ offset trong snapshot Iceberg cuối (không mất, không trùng)."],
  stop: ["Dừng", "Dừng job. Kafka giữ dữ liệu 7 ngày: bật lại trong khoảng đó thì đọc tiếp, không mất gì."],
  restart: ["Khởi động lại", "Nạp lại code của release hiện tại và cấu hình (main hoặc hotfix), đọc tiếp từ offset đã ghi."],
  pause: ["Tạm dừng lịch", "Tắt timer: không có lần chạy mới cho tới khi bật lại. Lần đang chạy (nếu có) chạy nốt."],
  resume: ["Bật lịch", "Bật lại timer: chạy mỗi phút, đọc từ mốc CKPT#LATEST."],
  run_once: ["Chạy một lần", "Chạy ngay một lần (không đợi lịch), đọc từ mốc CKPT#LATEST."],
};
const CH_ACTION: Record<string, string> = {
  start: "Tạo lại materialized view đọc Kafka (90_ingest.sql): ClickHouse đọc tiếp từ offset của group fingraph-rt-clickhouse.",
  stop: "Xoá materialized view đọc Kafka (00_pause_ingest.sql): dữ liệu và luật giữ nguyên, Kafka giữ offset để đọc tiếp.",
};

export function StreamJobs() {
  const q = useQuery({ queryKey: ["ws", "stm"], queryFn: () => get<WsStmJobs>("/api/ws/stream-jobs"), refetchInterval: 30_000 });
  return <section className="panel"><h2>Job streaming</h2>
    <Load q={q} lines={4}>{(d) => <div className="scroll"><table>
      <thead><tr><th>Job</th><th>Trạng thái</th><th className="num">Lag</th><th>Làm gì</th></tr></thead>
      <tbody>{d.jobs.map((j) => <tr key={j.id}>
        <td><Link to={j.source_job ? `/jobs/${j.source_job}` : `/streaming/${j.id}`}><b>{j.label}</b></Link>
          <small><code>{j.source_job ?? `stm.${j.id}`}</code></small></td>
        <td>{j.on ? <Tag tone="good">{j.state}</Tag> : <Tag tone={j.state === "máy tắt" ? "warn" : undefined}>{j.state}</Tag>}</td>
        <td className="num">{j.lag == null ? "–" : int(j.lag)}</td>
        <td><small>{j.summary}</small></td></tr>)}</tbody>
    </table></div>}</Load>
  </section>;
}

function Flow({ d }: { d: WsStmJob }) {
  const to = (k: string, label: string) => k === "table" ? "/du-lieu/bang/stg_stream/card_events" : k === "grafana" ? "/grafana/"
    : label.startsWith("→ ") ? (label.includes("slv.") ? `/jobs/${label.slice(2)}` : `/streaming/${label.slice(2)}`) : null;
  return <div className="pipe" role="list" aria-label="Luồng dữ liệu của job">{d.flow.map((n, i) => {
    const href = to(n.kind, n.label);
    const body = <><small>{n.kind}</small><b>{n.label.replace(/^→ /, "")}</b></>;
    return <div key={i} role="listitem" className={`pipe-node k-${n.kind}`}>
      {href ? href.startsWith("/grafana") ? <a href={href} target="_blank" rel="noopener">{body}</a> : <Link to={href}>{body}</Link> : body}</div>;
  })}</div>;
}

function ConfigPanel({ id, c, op }: { id: string; c: StmConfig; op: ReturnType<typeof useOperate> }) {
  const [text, setText] = useState<string | null>(null);
  const check = useMutation({ mutationFn: (y: string) => post<{ ok: boolean; sha?: string; error?: string }>(`/api/ws/stream-jobs/${id}/config/check`, { yaml: y }) });
  useEffect(() => { if (op.result && "origin" in op.result) { setText(null); check.reset(); } }, [op.result]);  // eslint-disable-line react-hooks/exhaustive-deps
  const editing = text != null;
  const same = check.data?.sha === c.sha;
  return <section className="panel"><h2>Cấu hình (YAML) {c.origin === "hotfix" ? <Tag tone="warn">Hotfix, lệch main</Tag> : <Tag tone="good">Đúng main</Tag>}</h2>
    {c.origin === "hotfix" && c.hotfix && <Notice tone="warn" title={`Đang chạy bản hotfix của ${c.hotfix.by ?? "?"} · ${when(c.hotfix.at)}`}>
      Lần deploy đổi <code>{c.path}</code> sẽ làm hotfix hết tác dụng. Muốn giữ thì đưa thay đổi vào file đó bằng pull request.</Notice>}
    {c.note && <Notice tone="warn" title={c.note} />}
    <div className="actions">
      {!editing && <button type="button" className="primary" onClick={() => setText(c.yaml)}>Sửa</button>}
      {editing && <>
        <button type="button" disabled={check.isPending} onClick={() => check.mutate(text)}>{check.isPending ? "Đang kiểm…" : "Kiểm tra"}</button>
        <button type="button" className="primary" disabled={!check.data?.ok || same} title={check.data ? "" : "Kiểm tra trước khi lưu"}
          onClick={() => op.ask({ title: "Lưu hotfix cấu hình?", action: "Lưu hotfix", path: `/api/ws/stream-jobs/${id}/config`, body: { yaml: text, expect_sha: c.sha },
            text: <><p>Ghi vào job_log (<code>CONFIG#HOTFIX</code>). Có hiệu lực <b>{c.applies}</b>.</p>
              <p>Bản trùng main thì app bỏ hotfix thay vì lưu.</p></> })}>Lưu hotfix</button>
        <button type="button" onClick={() => { setText(null); check.reset(); }}>Huỷ</button>
      </>}
      {c.origin === "hotfix" && <button type="button" onClick={() => op.ask({ title: "Bỏ hotfix, về bản main?", action: "Về main", path: `/api/ws/stream-jobs/${id}/config/resync`,
        text: <p>Xoá <code>CONFIG#HOTFIX</code>; job dùng <code>{c.path}</code> của release hiện tại ({c.applies}).</p> })}>Về bản main</button>}
      <small><code>{c.path}</code> · sha {c.sha.slice(0, 10)}{c.origin === "hotfix" ? ` (main ${c.main_sha.slice(0, 10)})` : ""}</small>
    </div>
    {editing ? <>
      <textarea className="code" rows={Math.min(30, text.split("\n").length + 2)} spellCheck={false} value={text} aria-label="Nội dung YAML"
        onChange={(e) => { setText(e.target.value); check.reset(); }} />
      {check.data && (check.data.ok ? same ? <Notice title="Không khác bản đang chạy." /> : <Notice tone="good" title="Hợp lệ (tên khoá, kiểu, khoảng giá trị)." />
        : <Notice tone="bad" title={check.data.error ?? "Không hợp lệ"} />)}
      {check.error && <Notice tone="bad" title={check.error.message} />}
    </> : <pre className="code">{c.yaml}</pre>}
  </section>;
}

function SeekPanel({ d, op }: { d: WsStmJob; op: ReturnType<typeof useOperate> }) {
  const parts = Object.keys(d.offsets ?? {}).length ? Object.keys(d.offsets ?? {}) : ["0", "1", "2"];
  const [mode, setMode] = useState<"time" | "offset">("time");
  const [at, setAt] = useState("");
  const [offs, setOffs] = useState<Record<string, string>>({});
  const iceberg = d.checkpoint === "seek";
  const iso = at ? new Date(at).toISOString() : "";
  const body = () => (mode === "time" || !iceberg ? { at: iso } : { offsets: Object.fromEntries(Object.entries(offs).filter(([, v]) => v !== "").map(([k, v]) => [k, Number(v)])) });
  const ok = mode === "time" || !iceberg ? !!at : Object.values(offs).some((v) => v !== "" && Number(v) >= 0);
  const pending = d.seek && !d.seek.applied_at;
  return <section className="panel"><h2>Kéo lại dữ liệu</h2>
    {iceberg ? <p>Mốc của job là offset Kafka lưu trong snapshot Iceberg cuối. Kéo lại: app ghi <code>CKPT#SEEK</code> vào job_log rồi khởi động lại service;
      job đọc từ vị trí mới, ghi xong lô đầu thì đánh dấu đã áp. Staging chỉ append nên dòng đọc lại sẽ trùng; bước DynamoDB gộp theo <code>trans_num</code>.</p>
      : <p>ClickHouse đọc Kafka bằng group <code>{d.group}</code>. Kéo lại: tạm dừng ingest, tách bảng Kafka, <code>rpk group seek --to</code>, gắn lại, bật lại ingest nếu
        trước đó đang bật. <code>rt.card_events</code> / <code>rt.card_alerts</code> là ReplacingMergeTree nên bản đọc lại tự gộp (sau merge; truy vấn dùng <code>FINAL</code> để thấy ngay).</p>}
    {pending && <Notice tone="warn" title={`Có yêu cầu kéo lại chưa áp của ${d.seek?.by ?? "?"} · ${when(d.seek?.at)}`}>
      {d.seek?.offsets ? Object.entries(d.seek.offsets).map(([k, v]) => `p${k} → ${int(v)}`).join(" · ") : `từ ${when(new Date(d.seek?.timestamp_ms ?? 0).toISOString())}`}.
      Job áp khi khởi động lại.</Notice>}
    {d.seek?.applied_at && <p className="note">Lần kéo lại gần nhất của {d.seek.by ?? "?"}: áp lúc {when(d.seek.applied_at)}.</p>}
    {iceberg && d.offsets && <p><small>Offset kế tiếp đang đọc (RUN# cuối): {Object.entries(d.offsets).map(([k, v]) => `p${k}: ${int(Number(v))}`).join(" · ")}</small></p>}
    <div className="backfill-form">
      {iceberg && <label>Lùi theo<select value={mode} onChange={(e) => setMode(e.target.value as "time" | "offset")}>
        <option value="time">thời điểm</option><option value="offset">offset từng partition</option></select></label>}
      {mode === "time" || !iceberg ? <label>Từ thời điểm (giờ máy bạn)<input type="datetime-local" value={at} onChange={(e) => setAt(e.target.value)} /></label>
        : parts.map((p) => <label key={p}>p{p}<input inputMode="numeric" value={offs[p] ?? ""} placeholder={d.offsets?.[p] ?? "offset"}
          onChange={(e) => setOffs({ ...offs, [p]: e.target.value.replace(/\D/g, "") })} /></label>)}
      <button type="button" className="primary" disabled={!ok || d.machine_state !== "running"} onClick={() => op.ask({
        title: "Kéo lại dữ liệu?", action: "Kéo lại", path: `/api/ws/stream-jobs/${d.id}/seek`, body,
        text: <><p>{mode === "time" || !iceberg ? `Đọc lại Kafka từ ${iso ? when(iso) : "?"} (${iso}).` : "Đọc lại từ các offset đã nhập (offset kế tiếp cần đọc)."}</p>
          <p>{iceberg ? "Service được khởi động lại ngay sau khi ghi yêu cầu." : "Ingest ClickHouse dừng vài giây trong lúc seek."} Kafka chỉ giữ 7 ngày: xa hơn thì đọc từ đầu topic.</p></> })}>Kéo lại</button>
    </div>
  </section>;
}

export function StreamJobPage() {
  const { job = "" } = useParams();
  const q = useQuery({ queryKey: ["ws", "stm", job], queryFn: () => get<WsStmJob>(`/api/ws/stream-jobs/${job}`), refetchInterval: 30_000 });
  const op = useOperate([["ws", "stm", job], ["ws", "stm"], ["ws", "stream-state"], ["ws", "ckpt", `stm.${job}`]]);
  const d = q.data;
  const on = d?.machine_state === "running";
  const actions = d && <>{d.actions.map((a) => <button key={a} type="button" disabled={!on || (d.status.on ? a === "start" || a === "resume" : a === "stop" || a === "pause")} className={a === (d.status.on ? "" : d.kind === "timer" ? "resume" : "start") ? "primary" : ""}
    onClick={() => op.ask({ title: `${ACTION[a][0]}: ${d.label}?`, action: ACTION[a][0], path: `/api/ws/stream-jobs/${d.id}/control`, body: { action: a },
      text: <p>{d.kind === "clickhouse" ? CH_ACTION[a] : ACTION[a][1]} Lệnh gửi qua SSM tới máy Kafka{d.unit ? <> (<code>{d.unit}</code>)</> : null}, ghi tên bạn.</p> })}>
    {ACTION[a][0]}</button>)}</>;
  return (
    <Page title={d ? d.label : "Job streaming"} lead={d?.summary} actions={actions}>
      <p><Link to="/streaming">← Streaming</Link></p>
      <OpError e={op.error} />
      {op.result && <Notice tone="good" title={`Đã làm: ${String(op.result.action ?? op.result.origin ?? "OK")}`}>
        {op.result.output ? <pre className="code">{String(op.result.output)}</pre> : null}</Notice>}
      <Load q={q}>{(d) => <>
        {!on && <Notice tone="warn" title="Máy Kafka đang tắt">Trạng thái và điều khiển dùng được khi máy chạy; cấu hình và lần chạy vẫn xem được.</Notice>}
        {d.source_job && <Notice title="Job sourcing chạy trên máy Kafka">Cấu hình YAML, checkpoint (offset từng partition) và lần chạy ở <Link to={`/jobs/${d.source_job}`}>trang job {d.source_job}</Link>.</Notice>}
        <dl className="stats">
          <Stat label="Trạng thái" value={d.status.on ? <Tag tone="good">{d.status.state}</Tag> : <Tag>{d.status.state}</Tag>}
            sub={d.unit ?? (d.kind === "clickhouse" ? "rt.mv_kafka_card_events" : undefined)} />
          {d.group && <Stat label="Consumer lag" value={d.status.lag == null ? "–" : int(d.status.lag)} sub={d.group} />}
          {d.config && <Stat label="Cấu hình" value={d.config.origin === "hotfix" ? <Tag tone="warn">hotfix</Tag> : "main"} sub={`sha ${d.config.sha.slice(0, 10)}`} />}
          {d.runs[0] && <Stat label="Lần ghi cuối" value={<Status s={d.runs[0].status} />} sub={when(d.runs[0].ended_at ?? d.runs[0].started_at)} />}
        </dl>
        <section className="panel"><h2>Flow</h2><Flow d={d} />
          {d.sql && <p><Link className="button" to={`/du-lieu?${d.kind === "clickhouse" ? "engine=ch&" : ""}sql=${encodeURIComponent(d.sql)}`}>Truy vấn dữ liệu đích</Link></p>}
        </section>
        {(d.checkpoint === "seek" || d.checkpoint === "group") && <SeekPanel d={d} op={op} />}
        {d.checkpoint === "ckpt" && <CheckpointPanel id={`stm.${d.id}`} op={op} />}
        {d.config && <ConfigPanel id={d.id} c={d.config} op={op} />}
        {d.log_job && <section className="panel"><h2>Lần chạy <small><code>{d.log_job}</code></small></h2>
          {d.runs.length ? <div className="scroll"><table>
            <thead><tr><th>Bắt đầu</th><th>Kết quả</th><th className="num">Thời gian</th><th className="num">Đọc</th><th className="num">Ghi</th><th className="num">Lô</th><th>Mốc</th></tr></thead>
            <tbody>{d.runs.map((r) => <tr key={r.run_id} className={r.status === "FAILED" ? "bad-row" : ""}>
              <td>{when(r.started_at)}<small><code>{r.run_id}</code>{r.release ? ` · ${r.release.slice(0, 7)}` : ""}</small></td>
              <td><Status s={r.status} />{r.error && <small>{r.error}</small>}</td>
              <td className="num">{secs(r.seconds)}</td><td className="num">{int(r.read)}</td><td className="num">{int(r.written)}</td><td className="num">{int(r.batches)}</td>
              <td><small>{Object.entries(r.watermarks).map(([k, v]) => `${k}: ${v}`).join(" · ") || "–"}</small></td></tr>)}</tbody>
          </table></div> : <p>Chưa có lần chạy nào được ghi.</p>}
          <p className="note">Service liên tục ghi một dòng RUNNING mỗi 10 phút (report_seconds) và một dòng khi dừng.</p>
        </section>}
      </>}</Load>
      {op.dialog}
    </Page>
  );
}
