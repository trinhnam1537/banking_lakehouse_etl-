// Dữ liệu tự phục vụ: danh mục (database -> bảng -> cột) mà VAI TRÒ của người đăng nhập thấy được, cạnh khung SQL.
// Không có nút đổi vai trò: nhân viên chạy bằng role analyst, nhóm data-platform bằng role data engineer (chỉ đọc).
import { useMutation, useQuery } from "@tanstack/react-query";
import { useMemo, useState } from "react";
import { useMe } from "../app";
import { get, post, type Catalog, type QueryResult } from "../api";
import { int } from "../format";
import { Load, Notice, Page, Tag } from "../ui";

const SAMPLE = "SELECT region, count(*) AS khach\nFROM track_a_gold.corebank_client_month\nWHERE month = (SELECT max(month) FROM track_a_gold.corebank_client_month)\nGROUP BY 1 ORDER BY 2 DESC";

function csv(r: QueryResult): string {
  const esc = (v: unknown) => { const s = v == null ? "" : String(v); return /[",\n]/.test(s) ? `"${s.replace(/"/g, '""')}"` : s; };
  return "﻿" + [r.columns.map(esc).join(","), ...r.rows.map((row) => r.columns.map((c) => esc(row[c])).join(","))].join("\n");
}

function Tree({ cat, onPick }: { cat: Catalog; onPick: (db: string, table: string) => void }) {
  const [find, setFind] = useState("");
  const f = find.trim().toLowerCase();
  const dbs = useMemo(() => cat.databases.map((d) => ({
    ...d, tables: d.tables.filter((t) => !f || `${d.database}.${t.name}`.includes(f) || t.columns.some((c) => c.name.toLowerCase().includes(f))),
  })).filter((d) => d.tables.length || (!f && !d.tables.length) || d.database.includes(f)), [cat, f]);
  const total = cat.databases.reduce((n, d) => n + d.tables.length, 0);
  return (
    <aside className="panel catalog" aria-label="Danh mục dữ liệu">
      <div><b>Danh mục</b> <small>{cat.databases.length} database · {int(total)} bảng</small></div>
      <input type="search" placeholder="Tìm bảng hoặc cột" value={find} onChange={(e) => setFind(e.target.value)} />
      <div className="tree">{dbs.map((d) => (
        <details key={d.database} open={!!f}>
          <summary><span>{d.database}</span><small>{d.tables.length}</small></summary>
          {!d.tables.length && <small className="note">Không được xem bảng nào trong database này.</small>}
          {d.tables.map((t) => (
            <details key={t.name} className="tbl">
              <summary><span>{t.name}</span><button type="button" className="link" onClick={(e) => { e.preventDefault(); onPick(d.database, t.name); }}>Truy vấn</button></summary>
              <ul>{t.columns.map((c) => <li key={c.name}><code>{c.name}</code><small>{c.type}{c.partition ? " · phân vùng" : ""}</small></li>)}</ul>
            </details>
          ))}
        </details>
      ))}</div>
    </aside>
  );
}

export function DataPage() {
  const me = useMe();
  const cat = useQuery({ queryKey: ["catalog"], queryFn: () => get<Catalog>("/api/data/catalog"), staleTime: 600_000 });
  const [sql, setSql] = useState(SAMPLE);
  const run = useMutation({ mutationFn: (s: string) => post<QueryResult>("/api/data/query", { sql: s }) });
  const pick = (db: string, t: string) => { const s = `SELECT *\nFROM ${db}.${t}\nLIMIT 100`; setSql(s); run.mutate(s); };
  const r = run.data;
  const href = useMemo(() => (r && r.rows.length ? URL.createObjectURL(new Blob([csv(r)], { type: "text/csv" })) : null), [r]);
  return (
    <Page title="Dữ liệu" lead={<>Bảng và cột bạn được phép đọc, theo vai trò của tài khoản. Chỉ chạy được <code>SELECT</code> / <code>WITH</code>, tối đa 1.000 dòng.</>}
      actions={<Tag tone={me.mode === "platform" ? "good" : "plain"}>{cat.data?.role ?? (me.mode === "platform" ? "Data engineer" : "Nhân viên")}</Tag>}>
      <div className="data">
        <Load q={cat} lines={8}>{(c) => <Tree cat={c} onPick={pick} />}</Load>
        <section className="panel sql">
          <label htmlFor="sql"><b>Câu truy vấn</b></label>
          <textarea id="sql" rows={8} spellCheck={false} value={sql} onChange={(e) => setSql(e.target.value)}
            onKeyDown={(e) => { if ((e.ctrlKey || e.metaKey) && e.key === "Enter") run.mutate(sql); }} />
          <div className="actions">
            <button type="button" className="primary" disabled={run.isPending || sql.trim().length < 6} onClick={() => run.mutate(sql)}>{run.isPending ? "Đang chạy…" : "Chạy (Ctrl+Enter)"}</button>
            {href && <a className="button" download="ket_qua.csv" href={href}>Tải CSV</a>}
            {r && <small>{int(r.rows.length)} dòng · {r.seconds} giây</small>}
          </div>
          {run.isError && <Notice tone="bad" title={run.error.message}>Cột bị che hoặc bảng không có quyền thì Lake Formation từ chối: bỏ cột đó, hoặc chọn bảng trong danh mục bên trái.</Notice>}
          {r?.truncated && <Notice tone="warn" title="Chỉ hiện 1.000 dòng đầu">Thêm điều kiện lọc hoặc gộp nhóm để xem phần còn lại.</Notice>}
          {r && (r.rows.length ? <div className="scroll tall"><table>
            <thead><tr>{r.columns.map((c) => <th key={c}>{c}</th>)}</tr></thead>
            <tbody>{r.rows.map((row, i) => <tr key={i}>{r.columns.map((c) => <td key={c}>{row[c] ?? <small>null</small>}</td>)}</tr>)}</tbody>
          </table></div> : <Notice title="Không có dòng nào" />)}
        </section>
      </div>
    </Page>
  );
}
