// Dòng dữ liệu quanh một nút (bảng / entry / transform): cột theo khoảng cách, trái là nguồn, phải là nơi dùng.
// Dưới sơ đồ: từng đường dẫn (cạnh) theo bước s2r -> r2s -> s2g / g2p / s2o -> app, mở ra job, cấu hình, lần chạy, link.
import { useQuery } from "@tanstack/react-query";
import { useState } from "react";
import { Link } from "react-router-dom";
import { get, type Lineage as L, type LineageEdge, type LineageLink, type LineageNode } from "./api";
import { Load, Notice, Tag } from "./ui";

const KIND: Record<LineageNode["kind"], string> = { src: "Nguồn", slv: "Silver", table: "Bảng", transform: "Transform", app: "Trang app" };
const STEPS: LineageEdge["step"][] = ["s2r", "r2s", "s2g", "g2p", "s2o", "reco", "app"];
const LINK_KIND: Record<LineageLink["kind"], string> = { app: "App", aws: "AWS", git: "GitHub" };

function href(n: LineageNode): string | null {
  if (n.kind === "table") { const [db, t] = n.label.split("."); return t && !n.label.startsWith("landing/") ? `/du-lieu/bang/${db}/${t}` : null; }
  if (n.kind === "src" || n.kind === "slv") return n.entry ? `/jobs/${n.entry}` : null;
  if (n.kind === "transform") return n.job ? `/jobs/${n.job}` : null;
  return n.path ?? null;
}

const runTone = (s?: string | null) => (s === "SUCCESS" || s === "SUCCEEDED" ? "good" : s === "FAILED" || s === "ERROR" ? "bad" : s === "RUNNING" ? "warn" : "plain");

function EdgeLink({ l }: { l: LineageLink }) {
  const label = <><small>{LINK_KIND[l.kind]}</small> {l.label}</>;
  return l.kind === "app" ? <Link to={l.href}>{label}</Link> : <a href={l.href} target="_blank" rel="noreferrer noopener">{label}</a>;
}

function EdgeRow({ e, name }: { e: LineageEdge; name: (id: string) => string }) {
  const c = e.config, r = e.last_run;
  return <details className="lineage-edge">
    <summary><span>{name(e.from)} → {name(e.to)}</span>
      {e.job && <small>{e.job.label}{e.job.glue_job ? ` · ${e.job.glue_job}` : ""}</small>}
      {r?.status && <Tag tone={runTone(r.status)}>{r.status}</Tag>}
      {c?.enabled === false && <Tag tone="warn">tắt</Tag>}{c?.paused && <Tag tone="warn">tạm dừng</Tag>}</summary>
    <dl>
      {e.job && <><dt>Chạy bằng</dt><dd>{e.job.runner}{e.job.detail ? ` (${e.job.detail})` : ""}</dd></>}
      {e.job?.glue_job && <><dt>Glue job</dt><dd><code>{e.job.glue_job}</code></dd></>}
      {c?.table && <><dt>Cấu hình</dt><dd>DynamoDB <code>{c.table}</code>, {c.key}{c.path ? <>; YAML <code>{c.path}</code></> : ""}</dd></>}
      {c?.args && <><dt>Tham số</dt><dd><code>{c.args}</code> (điểm vào <code>{c.path}</code>)</dd></>}
      {c?.mapping && <><dt>Mapping</dt><dd><code>{c.mapping}</code></dd></>}
      {c?.schedule && <><dt>Lịch</dt><dd><code>{c.schedule}</code> (UTC)</dd></>}
      {e.code && <><dt>Code</dt><dd><code>{e.code}</code></dd></>}
      {r && <><dt>Lần chạy gần nhất</dt><dd>{r.status ?? "–"} · {r.started_at ?? "–"}{r.glue_run_id ? <> · <code>{r.glue_run_id}</code></> : ""}
        {e.job?.id && r.run_id ? <> · <Link to={`/jobs/${e.job.id}?run=${encodeURIComponent(r.run_id)}`}>xem log</Link></> : ""}</dd></>}
    </dl>
    {e.links.length > 0 && <ul className="lineage-links">{e.links.map((l) => <li key={l.href + l.label}><EdgeLink l={l} /></li>)}</ul>}
  </details>;
}

export function LineagePaths({ g }: { g: L }) {
  const [only, setOnly] = useState<string>("");
  const label = new Map(g.nodes.map((n) => [n.id, n.label]));
  const name = (id: string) => label.get(id) ?? id;
  const edges = only ? g.edges.filter((e) => e.step === only) : g.edges;
  const present = STEPS.filter((s) => g.edges.some((e) => e.step === s));
  const title = (s: string) => g.edges.find((e) => e.step === s)?.step_label ?? s;
  return <div className="lineage-paths">
    <h3>Đường dẫn ({edges.length})</h3>
    {present.length > 1 && <div className="seg" role="group" aria-label="Lọc theo bước">
      <button type="button" className={only ? "" : "on"} onClick={() => setOnly("")}>Tất cả</button>
      {present.map((s) => <button key={s} type="button" className={only === s ? "on" : ""} onClick={() => setOnly(s)}>{title(s)}</button>)}
    </div>}
    {STEPS.filter((s) => edges.some((e) => e.step === s)).map((s) => <section key={s}>
      <h4>{title(s)}</h4>
      {edges.filter((e) => e.step === s).map((e) => <EdgeRow key={`${e.from}>${e.to}`} e={e} name={name} />)}
    </section>)}
  </div>;
}

export function Lineage({ node }: { node: string }) {
  const q = useQuery({ queryKey: ["lineage", node], queryFn: () => get<L>(`/api/data/lineage?node=${encodeURIComponent(node)}`), staleTime: 300_000 });
  return <Load q={q} lines={4}>{(g) => {
    if (!g.nodes.length) return <Notice title="Chưa có trong sơ đồ dòng dữ liệu">Bảng không do entry silver hay transform đã khai nào ghi, và không trang app nào đọc.</Notice>;
    const levels = [...new Set(g.nodes.map((n) => n.level ?? 0))].sort((a, b) => a - b);
    const ins = (id: string) => g.edges.filter((e) => e.to === id).length, outs = (id: string) => g.edges.filter((e) => e.from === id).length;
    return <>
      <p className="note">Trái: dữ liệu đến từ đâu. Phải: ai dùng. Bấm một ô để mở bảng / job / trang; mở một đường dẫn bên dưới để xem
        job, Glue job, cấu hình và lần chạy của chặng đó. Transform khai trong <code>apps/web/lineage.py</code>; ontology lấy bảng đọc từ mapping.</p>
      <div className="lineage" role="list">{levels.map((lv) => <div key={lv} className="lineage-col">
        <h4>{lv < 0 ? `Nguồn ${-lv}` : lv === 0 ? "Đang xem" : `Dùng ${lv}`}</h4>
        {g.nodes.filter((n) => (n.level ?? 0) === lv).map((n) => {
          const to = href(n);
          const body = <><small>{KIND[n.kind]}{n.layer && n.kind === "table" ? ` · ${n.layer}` : ""}{n.enabled === false ? " · tắt" : ""}</small><b>{n.label}</b>
            <small>{ins(n.id) ? `← ${ins(n.id)}` : ""}{ins(n.id) && outs(n.id) ? " · " : ""}{outs(n.id) ? `${outs(n.id)} →` : ""}</small></>;
          return <div key={n.id} role="listitem" className={`lineage-node k-${n.kind}${n.id === g.center ? " center" : ""}`}>{to && n.id !== g.center ? <Link to={to}>{body}</Link> : body}</div>;
        })}
      </div>)}</div>
      <LineagePaths g={g} />
    </>;
  }}</Load>;
}

/** Cả hệ (không chọn nút): nhóm theo bước, lọc theo tên bảng / job. */
export function LineageAll() {
  const q = useQuery({ queryKey: ["lineage", "*"], queryFn: () => get<L>("/api/data/lineage"), staleTime: 300_000 });
  const [text, setText] = useState("");
  return <Load q={q} lines={6}>{(g) => {
    const t = text.trim().toLowerCase();
    const label = new Map(g.nodes.map((n) => [n.id, n.label.toLowerCase()]));
    const hit = (e: LineageEdge) => !t || [label.get(e.from), label.get(e.to), e.job?.label, e.job?.glue_job].some((s) => s?.toLowerCase().includes(t));
    return <>
      <p className="note">{g.nodes.length} nút, {g.edges.length} đường dẫn. Mỗi đường dẫn ghi job chạy nó, Glue job, cấu hình (DynamoDB + YAML, hoặc
        tham số <code>--TRANSFORM</code>) và lần chạy gần nhất.</p>
      <input type="search" placeholder="Lọc theo bảng, entry, transform, Glue job" value={text} onChange={(e) => setText(e.target.value)} aria-label="Lọc đường dẫn" />
      <LineagePaths g={{ ...g, edges: g.edges.filter(hit) }} />
    </>;
  }}</Load>;
}
