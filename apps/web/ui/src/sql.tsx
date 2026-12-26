// Chạy SQL bất đồng bộ qua /api/data/query (CloudFront cắt yêu cầu ở 60 giây): gửi câu -> nhận mã -> hỏi trạng thái tới khi xong.
// Dùng chung cho trang Dữ liệu (SQL editor) và trang chi tiết bảng (xem trước, lịch sử snapshot).
import { useMutation, useQuery } from "@tanstack/react-query";
import { useEffect, useMemo, useRef, useState } from "react";
import { get, post, type Cell, type QueryState } from "./api";
import { int } from "./format";
import { Notice } from "./ui";

const DONE = new Set(["SUCCEEDED", "FAILED", "CANCELLED"]);
export type RunOpts = { mode?: "read" | "write"; confirm?: string };
export type Started = { qid: string; sql: string; kind?: string; target?: string };

export function size(b: number): string {
  if (b < 1024 * 1024) return `${(b / 1024).toFixed(0)} KB`;
  if (b < 1024 ** 3) return `${(b / 1024 / 1024).toFixed(1)} MB`;
  return `${(b / 1024 ** 3).toFixed(2)} GB`;
}

export function usd(v: number | null | undefined): string {
  if (v == null) return "–";
  return v < 0.01 ? "< 0,01 USD" : `${v.toFixed(3).replace(".", ",")} USD`;
}

export function useSql(onDone?: (s: QueryState, started: Started) => void) {
  const [started, setStarted] = useState<Started | null>(null);
  const [rows, setRows] = useState<Cell[][]>([]);
  const [next, setNext] = useState<string | null>(null);
  const tick = useRef(0);
  const qid = started?.qid ?? null;
  const start = useMutation({
    mutationFn: ({ sql, opts }: { sql: string; opts?: RunOpts }) => post<Started>("/api/data/query", { sql, ...opts }),
    onSuccess: (r) => { tick.current = 0; setRows([]); setNext(null); setStarted(r); },
  });
  const st = useQuery({
    queryKey: ["sql", qid], enabled: !!qid, queryFn: () => get<QueryState>(`/api/data/query/${qid}`),
    refetchInterval: (q) => (q.state.data && DONE.has(q.state.data.state) ? false : Math.min(2000, 400 + 200 * tick.current++)),
    staleTime: Infinity, gcTime: 600_000,
  });
  const s = st.data;
  const running = !!qid && (!s || !DONE.has(s.state));
  const reported = useRef<string | null>(null);
  useEffect(() => {
    if (!s || !started || !DONE.has(s.state) || reported.current === s.qid) return;
    reported.current = s.qid;
    if (s.state === "SUCCEEDED" && s.rows) { setRows(s.rows); setNext(s.next ?? null); }
    onDone?.(s, started);
  }, [s, started, onDone]);
  // Rời trang khi câu chưa xong: huỷ ở Athena (không để chạy tiếp và tính tiền)
  const live = useRef<string | null>(null);
  useEffect(() => { live.current = running ? qid : null; }, [running, qid]);
  useEffect(() => () => { if (live.current) void post(`/api/data/query/${live.current}/cancel`, {}).catch(() => undefined); }, []);
  const cancel = useMutation({ mutationFn: () => post(`/api/data/query/${qid}/cancel`, {}), onSuccess: () => void st.refetch() });
  const more = useMutation({
    mutationFn: () => get<QueryState>(`/api/data/query/${qid}?token=${encodeURIComponent(next ?? "")}`),
    onSuccess: (p) => { setRows((r) => [...r, ...(p.rows ?? [])]); setNext(p.next ?? null); },
  });
  const run = (sql: string, opts?: RunOpts) => {
    if (running && qid) void post(`/api/data/query/${qid}/cancel`, {}).catch(() => undefined);
    start.mutate({ sql, opts });
  };
  return { run, start, st, s, started, rows, next, running, cancel, more, qid, error: start.error ?? st.error };
}

export type Sql = ReturnType<typeof useSql>;

function cmp(a: Cell, b: Cell): number {
  if (a == null) return b == null ? 0 : 1;
  if (b == null) return -1;
  if (typeof a === "number" && typeof b === "number") return a - b;
  return String(a).localeCompare(String(b), "vi", { numeric: true });
}

const isNum = (t: string) => /int|double|float|real|decimal/.test(t);

export function ResultTable({ st, rows, more, loading }: { st: QueryState; rows: Cell[][]; more?: () => void; loading: boolean }) {
  const [sort, setSort] = useState<{ i: number; desc: boolean } | null>(null);
  const cols = st.columns ?? [];
  const shown = useMemo(() => (sort ? [...rows].sort((x, y) => (sort.desc ? -1 : 1) * cmp(x[sort.i], y[sort.i])) : rows), [rows, sort]);
  if (!rows.length) return <Notice title={st.statement_type === "DML" ? "Không có dòng nào" : "Đã chạy xong"} />;
  return <>
    <div className="scroll tall"><table className="result">
      <thead><tr>{cols.map((c, i) => <th key={i} className={isNum(c.type) ? "num" : ""}>
        <button type="button" className="link" title={`${c.type} · bấm để sắp xếp`}
          onClick={() => setSort(sort?.i === i ? (sort.desc ? null : { i, desc: true }) : { i, desc: false })}>
          {c.name}{sort?.i === i ? (sort.desc ? " ↓" : " ↑") : ""}</button><small>{c.type}</small></th>)}</tr></thead>
      <tbody>{shown.map((r, k) => <tr key={k}>{cols.map((c, i) => <td key={i} className={isNum(c.type) ? "num" : ""}>
        {r[i] == null ? <small>null</small> : typeof r[i] === "number" ? (r[i] as number).toLocaleString("vi-VN", { maximumFractionDigits: 6 }) : String(r[i])}</td>)}</tr>)}</tbody>
    </table></div>
    {more && <p><button type="button" disabled={loading} onClick={more}>{loading ? "Đang tải…" : "Tải thêm 1.000 dòng"}</button>
      <small> Sắp xếp chỉ áp trên {int(rows.length)} dòng đã tải; tải CSV để có toàn bộ (tối đa 100.000 dòng).</small></p>}
  </>;
}

/** Dòng trạng thái + kết quả + lỗi của một câu. */
export function SqlOutput({ q }: { q: Sql }) {
  const { s, rows, next, running, qid } = q;
  return <>
    <div className="actions">
      {running && <button type="button" disabled={q.cancel.isPending} onClick={() => q.cancel.mutate()}>Huỷ</button>}
      {s?.state === "SUCCEEDED" && rows.length > 0 && <a className="button" href={`/api/data/query/${qid}/csv`}>Tải CSV</a>}
      {s && <small>{running ? `${s.state === "QUEUED" ? "Đang xếp hàng" : "Đang chạy"} · ${s.seconds} giây`
        : <>{s.state === "SUCCEEDED" && <>{int(rows.length)}{next ? "+" : ""} dòng · </>}{((s.total_ms ?? 0) / 1000).toFixed(1)} giây
          · quét {size(s.scanned_bytes)} · {usd(s.usd)}</>}</small>}
    </div>
    {q.error && <Notice tone="bad" title={q.error.message}>Cột bị che hoặc bảng không có quyền thì Lake Formation từ chối: bỏ cột đó, hoặc chọn bảng trong danh mục bên trái.</Notice>}
    {s?.state === "FAILED" && <Notice tone="bad" title="Athena báo lỗi">{s.error}</Notice>}
    {s?.state === "CANCELLED" && <Notice title="Đã huỷ truy vấn" />}
    {s?.state === "SUCCEEDED" && <ResultTable st={s} rows={rows} loading={q.more.isPending} more={next ? () => q.more.mutate() : undefined} />}
    {s?.state === "SUCCEEDED" && s.scanned_bytes > 1024 ** 3 && <Notice tone="warn" title={`Câu này quét ${size(s.scanned_bytes)}`}>
      Lọc theo cột phân vùng hoặc chọn ít cột hơn để quét ít hơn.</Notice>}
  </>;
}
