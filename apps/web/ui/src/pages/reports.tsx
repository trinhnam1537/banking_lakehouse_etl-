// Trung tâm báo cáo: báo cáo mô hình gợi ý (trong image), vòng gợi ý tuần, benchmark, chi phí, backfill (S3).
import { useQuery } from "@tanstack/react-query";
import { useState } from "react";
import { useSearchParams } from "react-router-dom";
import { get, type ReportCatalog, type ReportDoc } from "../api";
import { int, when } from "../format";
import { Md } from "../md";
import { Load, Notice, Page, Tag } from "../ui";

function Csv({ text }: { text: string }) {
  const rows = text.trim().split(/\r?\n/).slice(0, 201).map((l) => l.split(","));
  const [head, ...body] = rows;
  return <div className="scroll"><table><thead><tr>{head.map((h, i) => <th key={i}>{h}</th>)}</tr></thead>
    <tbody>{body.map((r, i) => <tr key={i}>{r.map((c, j) => <td key={j}>{c}</td>)}</tr>)}</tbody></table>
    {text.trim().split(/\r?\n/).length > 201 && <p className="note">Hiện 200 dòng đầu.</p>}</div>;
}

function Doc({ id }: { id: string }) {
  const q = useQuery({ queryKey: ["report", id], queryFn: () => get<ReportDoc>(`/api/reports/item?id=${encodeURIComponent(id)}`), staleTime: 300_000 });
  return <Load q={q} lines={10}>{(d) => <section className="panel report-doc">
    <h2>{d.name} <Tag>{d.source === "s3" ? "S3" : "repo"}</Tag></h2>
    <p className="note"><code>{d.id.slice(d.id.indexOf(":") + 1)}</code>{d.modified ? ` · ${when(d.modified)}` : ""}</p>
    {d.kind === "md" ? <Md text={d.text} /> : d.kind === "csv" ? <Csv text={d.text} />
      : <pre className="code">{(() => { try { return JSON.stringify(JSON.parse(d.text), null, 2); } catch { return d.text; } })()}</pre>}
  </section>}</Load>;
}

export function ReportsPage() {
  const q = useQuery({ queryKey: ["reports"], queryFn: () => get<ReportCatalog>("/api/reports") });
  const [sp, setSp] = useSearchParams();
  const [filter, setFilter] = useState("");
  const open = sp.get("id");
  return <Page title="Báo cáo" lead="Báo cáo đánh giá mô hình, vòng gợi ý hằng tuần, benchmark, chi phí và nhật ký backfill ở một chỗ.">
    <Load q={q}>{(d) => d.total === 0 ? <Notice title="Chưa có báo cáo nào" /> : <div className="report-grid">
      <aside className="panel report-list">
        <input type="search" placeholder="Lọc theo tên" value={filter} onChange={(e) => setFilter(e.target.value)} />
        {d.categories.filter((c) => c.count).map((c) => {
          const items = c.items.filter((i) => !filter || `${i.group}/${i.name}`.toLowerCase().includes(filter.toLowerCase()));
          return items.length ? <details key={c.name} open={c.items.some((i) => i.id === open) || !!filter || d.categories.filter((x) => x.count).length <= 2}>
            <summary>{c.name} <small>{int(items.length)}</small></summary>
            <ul>{items.map((i) => <li key={i.id}><button type="button" className={`link${i.id === open ? " on" : ""}`} onClick={() => setSp({ id: i.id })}>
              <span>{i.name}</span>{i.group ? <small>{i.group}{i.modified ? ` · ${when(i.modified)}` : ""}</small> : null}</button></li>)}</ul>
          </details> : null;
        })}
      </aside>
      <div>{open ? <Doc id={open} /> : <Notice title="Chọn một báo cáo ở bên trái" />}</div>
    </div>}</Load>
  </Page>;
}
