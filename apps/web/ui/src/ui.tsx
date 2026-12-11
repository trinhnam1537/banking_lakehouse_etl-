import { useQuery, type UseQueryResult } from "@tanstack/react-query";
import { useEffect, useRef, useState, type ReactNode } from "react";
import Markdown from "react-markdown";
import { useNavigate } from "react-router-dom";
import remarkGfm from "remark-gfm";
import { get, type Card } from "./api";

export function Page({ title, lead, actions, children }: { title: string; lead?: ReactNode; actions?: ReactNode; children: ReactNode }) {
  useEffect(() => { document.title = `${title} · FinGraph`; }, [title]);
  return (
    <>
      <header className="page-head"><div><h1>{title}</h1>{lead && <p>{lead}</p>}</div>{actions && <div className="actions">{actions}</div>}</header>
      {children}
    </>
  );
}

export const Stat = ({ label, value, sub }: { label: string; value: ReactNode; sub?: ReactNode }) =>
  <div className="stat"><dt>{label}</dt><dd>{value}</dd>{sub && <small>{sub}</small>}</div>;

export const Notice = ({ tone = "info", title, children }: { tone?: "info" | "warn" | "bad" | "good"; title?: string; children?: ReactNode }) =>
  <div className={`notice ${tone}`} role={tone === "bad" ? "alert" : "status"}>{title && <strong>{title}</strong>}{children && <div>{children}</div>}</div>;

export const Tag = ({ tone = "plain", children }: { tone?: "plain" | "good" | "warn" | "bad"; children: ReactNode }) => <span className={`tag ${tone}`}>{children}</span>;

export const Wait = ({ lines = 3, label = "Đang lấy dữ liệu" }: { lines?: number; label?: string }) =>
  <div className="wait" role="status" aria-label={label}>{Array.from({ length: lines }, (_, i) => <span key={i} style={{ width: `${92 - i * 17}%` }} />)}</div>;

/** Một chỗ xử lý đang tải / lỗi cho mọi trang. */
export function Load<T>({ q, children, lines }: { q: UseQueryResult<T, Error>; children: (d: T) => ReactNode; lines?: number }) {
  if (q.data !== undefined) return <>{children(q.data)}</>;
  if (q.isError) return <Notice tone="bad" title={q.error.message}><button type="button" className="link" onClick={() => q.refetch()}>Thử lại</button></Notice>;
  return <Wait lines={lines} />;
}

/** Markdown từ báo cáo / trợ lý: không mở link ngoài, không nạp ảnh. */
export const Md = ({ text, cite }: { text: string; cite?: (id: string, label: ReactNode) => ReactNode }) => (
  <div className="md">
    <Markdown remarkPlugins={[remarkGfm]} components={{
      a: ({ href, children }) => (cite && href?.startsWith("#nguon-") ? <>{cite(href.slice(7), children)}</> : <>{children}</>),
      img: () => null,
      table: ({ children }) => <div className="scroll"><table>{children}</table></div>,
    }}>{text}</Markdown>
  </div>
);

export function Confirm({ open, title, action, busy, onYes, onNo, children }: {
  open: boolean; title: string; action: string; busy?: boolean; onYes: () => void; onNo: () => void; children: ReactNode;
}) {
  const ref = useRef<HTMLDialogElement>(null);
  useEffect(() => { if (open) ref.current?.showModal(); else ref.current?.close(); }, [open]);
  return (
    <dialog ref={ref} onCancel={(e) => { e.preventDefault(); if (!busy) onNo(); }}>
      <h2>{title}</h2>{children}
      <div className="actions"><button type="button" onClick={onNo} disabled={busy}>Để sau</button>
        <button type="button" className="primary" onClick={onYes} disabled={busy}>{busy ? "Đang gửi…" : action}</button></div>
    </dialog>
  );
}

export const cardLine = (c: Card) => [c.account_no && `TK ${c.account_no}`, c.region, `KH ${c.client_id}`].filter(Boolean).join(" · ");

/** Tìm khách theo tên, số tài khoản hoặc mã. Phím mũi tên + Enter để chọn. */
export function CustomerSearch({ tab = "goi-y", autoFocus }: { tab?: string; autoFocus?: boolean }) {
  const [text, setText] = useState(""), [term, setTerm] = useState(""), [open, setOpen] = useState(false), [cur, setCur] = useState(0);
  const go = useNavigate();
  useEffect(() => { const t = setTimeout(() => { setTerm(text.trim()); setCur(0); }, 180); return () => clearTimeout(t); }, [text]);
  const q = useQuery({ queryKey: ["search", term], queryFn: () => get<Card[]>(`/api/customers?q=${encodeURIComponent(term)}`), enabled: open && !!term, placeholderData: (p) => p });
  const list = term ? q.data ?? [] : [];
  const pick = (c: Card) => { setText(""); setOpen(false); go(`/khach/${c.client_id}/${tab}`); };
  return (
    <div className="search" onBlur={(e) => { if (!e.currentTarget.contains(e.relatedTarget)) setOpen(false); }}>
      <input type="search" role="combobox" aria-expanded={open && !!term} aria-controls="kq-khach" aria-label="Tìm khách hàng" placeholder="Tìm khách theo tên, số tài khoản hoặc mã khách"
        value={text} autoFocus={autoFocus} maxLength={60} onFocus={() => setOpen(true)} onChange={(e) => { setText(e.target.value); setOpen(true); }}
        onKeyDown={(e) => {
          if (e.key === "ArrowDown") { e.preventDefault(); setCur((c) => Math.min(c + 1, list.length - 1)); }
          else if (e.key === "ArrowUp") { e.preventDefault(); setCur((c) => Math.max(c - 1, 0)); }
          else if (e.key === "Enter" && list[cur] && term === text.trim()) pick(list[cur]);
          else if (e.key === "Escape") setOpen(false);
        }} />
      {open && term && (
        <ul id="kq-khach" role="listbox">
          {list.map((c, i) => <li key={c.client_id} role="option" aria-selected={i === cur} onMouseEnter={() => setCur(i)} onMouseDown={(e) => { e.preventDefault(); pick(c); }}>
            <b>{c.name ?? `Khách ${c.client_id}`}</b><span>{cardLine(c)}</span></li>)}
          {!list.length && <li className="none">{q.isError ? q.error.message : q.isFetching ? "Đang tìm…" : "Không thấy khách nào. Thử số tài khoản hoặc mã khách."}</li>}
        </ul>
      )}
    </div>
  );
}
