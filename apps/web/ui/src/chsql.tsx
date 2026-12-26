// ClickHouse (realtime) trong SQL editor: POST /api/ch/query chạy đồng bộ (thường dưới 1 giây, ClickHouse cắt ở 30 giây).
// Kết quả dùng chung bảng với Athena (ResultTable); CSV tạo ngay trong trình duyệt từ các dòng đã nhận (tối đa 10.000).
import { useMutation } from "@tanstack/react-query";
import { post, type ChResult, type Cell, type QueryState } from "./api";
import { int } from "./format";
import { ResultTable } from "./sql";
import { Notice } from "./ui";

export function useCh(onDone?: (r: ChResult) => void) {
  const m = useMutation({ mutationFn: (sql: string) => post<ChResult>("/api/ch/query", { sql }), onSuccess: (r) => onDone?.(r) });
  return { run: (sql: string) => m.mutate(sql), m, running: m.isPending, r: m.data, error: m.error };
}
export type Ch = ReturnType<typeof useCh>;

const csvCell = (v: Cell) => (v == null ? "" : /[",\n]/.test(String(v)) ? `"${String(v).replace(/"/g, '""')}"` : String(v));

function download(r: ChResult) {
  const head = (r.columns ?? []).map((c) => csvCell(c.name)).join(",");
  const body = (r.rows ?? []).map((row) => row.map(csvCell).join(",")).join("\n");
  const url = URL.createObjectURL(new Blob(["﻿" + head + "\n" + body], { type: "text/csv;charset=utf-8" }));
  const a = document.createElement("a");
  a.href = url; a.download = `clickhouse-${new Date().toISOString().slice(0, 19).replace(/[:T]/g, "-")}.csv`; a.click();
  URL.revokeObjectURL(url);
}

export function ChOutput({ q }: { q: Ch }) {
  const r = q.r;
  return <>
    <div className="actions">
      {r?.state === "SUCCEEDED" && (r.rows?.length ?? 0) > 0 && <button type="button" onClick={() => download(r)}>Tải CSV</button>}
      {q.running ? <small>Đang chạy trên ClickHouse…</small>
        : r && <small>{r.state === "SUCCEEDED" && <>{int(r.rows?.length ?? 0)}{r.truncated ? "+" : ""} dòng · </>}{(r.total_ms / 1000).toFixed(2)} giây · ClickHouse realtime</small>}
    </div>
    {q.error && <Notice tone="bad" title={q.error.message} />}
    {r?.state === "FAILED" && <Notice tone="bad" title="ClickHouse báo lỗi"><pre className="code">{r.error}</pre></Notice>}
    {r?.state === "SUCCEEDED" && <ResultTable st={{ columns: r.columns, statement_type: "SELECT" } as unknown as QueryState} rows={r.rows ?? []} loading={false} />}
    {r?.truncated && <Notice tone="warn" title="Kết quả bị cắt ở 10.000 dòng">App tự thêm LIMIT. Thêm WHERE / GROUP BY, hoặc tự ghi LIMIT nhỏ hơn.</Notice>}
  </>;
}
