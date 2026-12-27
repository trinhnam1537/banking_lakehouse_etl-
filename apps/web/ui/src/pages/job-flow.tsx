// Tab Flow của trang job: các chặng dữ liệu đi qua job, dựng từ entry đang chạy (apps/web/lineage.py job_flow).
// Bấm một bảng thì mở trang bảng hoặc SQL editor; bấm job thì sang job đó; chặng có tab riêng (mốc, chất lượng) thì nhảy tab.
import { useQuery } from "@tanstack/react-query";
import { Link } from "react-router-dom";
import { get, type FlowLink, type JobFlow } from "../api";
import { Load } from "../ui";

const KIND: Record<string, string> = { source: "nguồn", checkpoint: "mốc", run: "chạy", landing: "landing", silver: "silver", uses: "dùng tiếp",
  transform: "biến đổi", quality: "chất lượng", table: "bảng" };

function FlowLinkItem({ l }: { l: FlowLink }) {
  const body = <><b>{l.label}</b>{l.detail ? <small>{l.detail}</small> : null}</>;
  return <li>
    {l.job ? <Link to={`/jobs/${l.job}`}>{body}</Link> : l.table ? <Link to={l.table}>{body}</Link> : l.path ? <Link to={l.path}>{body}</Link> : body}
    {l.sql && <Link className="flow-sql" to={`/du-lieu?sql=${encodeURIComponent(l.sql)}`} title={l.sql}>SQL</Link>}
  </li>;
}

export function JobFlowPanel({ id, onTab }: { id: string; onTab: (t: string) => void }) {
  const q = useQuery({ queryKey: ["ws", "flow", id], queryFn: () => get<JobFlow>(`/api/ws/jobs/${id}/flow`), staleTime: 30_000 });
  return <section className="panel"><h2>Flow</h2>
    <Load q={q} lines={3}>{(f) => <div className="pipe flow-steps" role="list" aria-label="Các chặng dữ liệu của job">{f.steps.map((s, i) =>
      <div key={i} role="listitem" className={`pipe-node k-${s.kind}`}>
        <small>{i + 1}. {KIND[s.kind] ?? s.kind}</small><b>{s.title}</b>
        {s.lines?.length ? <ul className="flow-lines">{s.lines.map((x) => <li key={x}>{x}</li>)}</ul> : null}
        {s.links?.length ? <ul className="flow-links">{s.links.map((l) => <FlowLinkItem key={l.label + (l.detail ?? "")} l={l} />)}</ul>
          : s.kind === "uses" ? <p className="note">Chưa có transform / trang nào khai là đọc bảng này.</p> : null}
        {s.query && <details><summary>Câu truy vấn nguồn</summary><pre className="code">{s.query}</pre></details>}
        {s.tab && <button type="button" className="link" onClick={() => onTab(s.tab!)}>{s.tab === "checkpoint" ? "Xem / sửa mốc →" : "Xem chất lượng →"}</button>}
      </div>)}</div>}</Load>
  </section>;
}
