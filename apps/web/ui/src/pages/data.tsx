// Dữ liệu tự phục vụ: danh mục (database -> bảng -> cột) mà VAI TRÒ của người đăng nhập thấy được, cạnh khung SQL.
// Không có nút đổi vai trò: nhân viên chạy bằng role analyst, nhóm data-platform bằng role data engineer (chỉ đọc).
// Câu SQL chạy bất đồng bộ (CloudFront cắt yêu cầu ở 60 giây): gửi câu -> nhận mã -> hỏi trạng thái tới khi xong.
import { useMutation, useQuery } from "@tanstack/react-query";
import { useEffect, useMemo, useRef, useState } from "react";
import { useMe } from "../app";
import { get, post, type Catalog, type Cell, type QueryState } from "../api";
import { int } from "../format";
import { Load, Notice, Page, Tag } from "../ui";

const SAMPLE = "SELECT region, count(*) AS khach\nFROM track_a_gold.corebank_client_month\nWHERE month = (SELECT max(month) FROM track_a_gold.corebank_client_month)\nGROUP BY 1 ORDER BY 2 DESC";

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

const DONE = new Set(["SUCCEEDED", "FAILED", "CANCELLED"]);

function size(b: number): string {
  if (b < 1024 * 1024) return `${(b / 1024).toFixed(0)} KB`;
  if (b < 1024 ** 3) return `${(b / 1024 / 1024).toFixed(1)} MB`;
  return `${(b / 1024 ** 3).toFixed(2)} GB`;
}

function usd(v: number | null): string {
  if (v == null) return "–";
  return v < 0.01 ? `< 0,01 USD` : `${v.toFixed(3).replace(".", ",")} USD`;
}

function cmp(a: Cell, b: Cell): number {
  if (a == null) return b == null ? 0 : 1;
  if (b == null) return -1;
  if (typeof a === "number" && typeof b === "number") return a - b;
  return String(a).localeCompare(String(b), "vi", { numeric: true });
}

function Result({ st, rows, more, loading }: { st: QueryState; rows: Cell[][]; more?: () => void; loading: boolean }) {
  const [sort, setSort] = useState<{ i: number; desc: boolean } | null>(null);
  const cols = st.columns ?? [];
  const shown = useMemo(() => (sort ? [...rows].sort((x, y) => (sort.desc ? -1 : 1) * cmp(x[sort.i], y[sort.i])) : rows), [rows, sort]);
  if (!rows.length) return <Notice title="Không có dòng nào" />;
  const num = (t: string) => /int|double|float|real|decimal/.test(t);
  return <>
    <div className="scroll tall"><table className="result">
      <thead><tr>{cols.map((c, i) => <th key={i} className={num(c.type) ? "num" : ""}>
        <button type="button" className="link" title={`${c.type} · bấm để sắp xếp`}
          onClick={() => setSort(sort?.i === i ? (sort.desc ? null : { i, desc: true }) : { i, desc: false })}>
          {c.name}{sort?.i === i ? (sort.desc ? " ↓" : " ↑") : ""}</button><small>{c.type}</small></th>)}</tr></thead>
      <tbody>{shown.map((r, k) => <tr key={k}>{cols.map((c, i) => <td key={i} className={num(c.type) ? "num" : ""}>
        {r[i] == null ? <small>null</small> : typeof r[i] === "number" ? (r[i] as number).toLocaleString("vi-VN", { maximumFractionDigits: 6 }) : String(r[i])}</td>)}</tr>)}</tbody>
    </table></div>
    {more && <p><button type="button" disabled={loading} onClick={more}>{loading ? "Đang tải…" : "Tải thêm 1.000 dòng"}</button>
      <small> Sắp xếp chỉ áp trên {int(rows.length)} dòng đã tải; tải CSV để có toàn bộ (tối đa 100.000 dòng).</small></p>}
  </>;
}

export function DataPage() {
  const me = useMe();
  const cat = useQuery({ queryKey: ["catalog"], queryFn: () => get<Catalog>("/api/data/catalog"), staleTime: 600_000 });
  const [sql, setSql] = useState(SAMPLE);
  const [qid, setQid] = useState<string | null>(null);
  const [rows, setRows] = useState<Cell[][]>([]);
  const [next, setNext] = useState<string | null>(null);
  const tick = useRef(0);
  const start = useMutation({
    mutationFn: (s: string) => post<{ qid: string; sql: string }>("/api/data/query", { sql: s }),
    onSuccess: (r) => { tick.current = 0; setRows([]); setNext(null); setQid(r.qid); },
  });
  const st = useQuery({
    queryKey: ["sql", qid], enabled: !!qid, queryFn: () => get<QueryState>(`/api/data/query/${qid}`),
    refetchInterval: (q) => (q.state.data && DONE.has(q.state.data.state) ? false : Math.min(2000, 400 + 200 * tick.current++)),
    staleTime: Infinity, gcTime: 600_000,
  });
  const s = st.data;
  const running = !!qid && (!s || !DONE.has(s.state));
  useEffect(() => { if (s?.state === "SUCCEEDED" && s.rows) { setRows(s.rows); setNext(s.next ?? null); } }, [s]);
  // Rời trang hoặc chạy câu khác khi câu cũ chưa xong: huỷ ở Athena (không để chạy tiếp và tính tiền)
  const live = useRef<string | null>(null);
  useEffect(() => { live.current = running ? qid : null; }, [running, qid]);
  useEffect(() => () => { if (live.current) void post(`/api/data/query/${live.current}/cancel`, {}).catch(() => undefined); }, []);
  const cancel = useMutation({ mutationFn: () => post(`/api/data/query/${qid}/cancel`, {}), onSuccess: () => void st.refetch() });
  const more = useMutation({
    mutationFn: () => get<QueryState>(`/api/data/query/${qid}?token=${encodeURIComponent(next ?? "")}`),
    onSuccess: (p) => { setRows((r) => [...r, ...(p.rows ?? [])]); setNext(p.next ?? null); },
  });
  const run = (q: string) => {
    if (running && qid) void post(`/api/data/query/${qid}/cancel`, {}).catch(() => undefined);
    start.mutate(q);
  };
  const pick = (db: string, t: string) => { const q = `SELECT *\nFROM ${db}.${t}\nLIMIT 100`; setSql(q); run(q); };
  const err = start.error ?? st.error;
  return (
    <Page title="Dữ liệu" lead={<>Bảng và cột bạn được phép đọc, theo vai trò của tài khoản. Chạy được <code>SELECT</code> / <code>WITH</code> (tự thêm <code>LIMIT 1000</code> nếu thiếu),
      <code>EXPLAIN</code>, <code>DESCRIBE</code>, <code>SHOW CREATE TABLE</code>. Câu chạy lâu không bị cắt; rời trang thì câu đang chạy bị huỷ.</>}
      actions={<Tag tone={me.mode === "platform" ? "good" : "plain"}>{cat.data?.role ?? (me.mode === "platform" ? "Data engineer" : "Nhân viên")}</Tag>}>
      <div className="data">
        <Load q={cat} lines={8}>{(c) => <Tree cat={c} onPick={pick} />}</Load>
        <section className="panel sql">
          <label htmlFor="sql"><b>Câu truy vấn</b></label>
          <textarea id="sql" rows={8} spellCheck={false} value={sql} onChange={(e) => setSql(e.target.value)}
            onKeyDown={(e) => { if ((e.ctrlKey || e.metaKey) && e.key === "Enter") run(sql); }} />
          <div className="actions">
            <button type="button" className="primary" disabled={start.isPending || sql.trim().length < 6} onClick={() => run(sql)}>
              {running ? "Đang chạy…" : "Chạy (Ctrl+Enter)"}</button>
            {running && <button type="button" disabled={cancel.isPending} onClick={() => cancel.mutate()}>Huỷ</button>}
            {s?.state === "SUCCEEDED" && rows.length > 0 && <a className="button" href={`/api/data/query/${qid}/csv`}>Tải CSV</a>}
            {s && <small>{running ? `${s.state === "QUEUED" ? "Đang xếp hàng" : "Đang chạy"} · ${s.seconds} giây`
              : <>{s.state === "SUCCEEDED" && <>{int(rows.length)}{next ? "+" : ""} dòng · </>}{((s.total_ms ?? 0) / 1000).toFixed(1)} giây
                · quét {size(s.scanned_bytes)} · {usd(s.usd)}</>}</small>}
          </div>
          {err && <Notice tone="bad" title={err.message}>Cột bị che hoặc bảng không có quyền thì Lake Formation từ chối: bỏ cột đó, hoặc chọn bảng trong danh mục bên trái.</Notice>}
          {s?.state === "FAILED" && <Notice tone="bad" title="Athena báo lỗi">{s.error}</Notice>}
          {s?.state === "CANCELLED" && <Notice title="Đã huỷ truy vấn" />}
          {s?.state === "SUCCEEDED" && <Result st={s} rows={rows} loading={more.isPending} more={next ? () => more.mutate() : undefined} />}
          {s?.state === "SUCCEEDED" && s.usd != null && s.scanned_bytes > 1024 ** 3 && <Notice tone="warn" title={`Câu này quét ${size(s.scanned_bytes)}`}>
            Lọc theo cột phân vùng (đánh dấu "phân vùng" trong danh mục) hoặc chọn ít cột hơn để quét ít hơn.</Notice>}
        </section>
      </div>
    </Page>
  );
}
