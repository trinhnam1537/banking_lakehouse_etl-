// Mảnh dùng chung của các tab Giám sát: định dạng, menu link (Workspace / GitHub / AWS Console), danh sách sự cố, dải trạng thái, sparkline.
import { createContext, useContext, useEffect, useRef, useState, type ReactNode } from "react";
import { Link } from "react-router-dom";
import { post, type Incident, type MonLinks } from "../../api";
import { dec } from "../../format";
import { OpError, STATUS, useOperate } from "../../operate";
import { Notice, Tag } from "../../ui";

export const usd = (v: number | null | undefined, d = 2) => (v == null ? "–" : `${dec(v, d)} USD`);
/** Khoảng thời gian theo giờ: "35 phút", "5 giờ", "3 ngày". */
export const span = (h: number | null | undefined) =>
  h == null ? "–" : h < 1 ? `${Math.max(1, Math.round(h * 60))} phút` : h < 48 ? `${dec(h, 0)} giờ` : `${dec(h / 24, 0)} ngày`;
export const ago = (h: number | null | undefined) => (h == null ? "chưa có" : `${span(h)} trước`);
export const hoursSince = (iso: string | null | undefined) => (iso ? (Date.now() - new Date(iso).getTime()) / 3_600_000 : null);
export const dm = (day: string) => `${day.slice(8, 10)}/${day.slice(5, 7)}`;

export type Op = ReturnType<typeof useOperate>;
/** Các query của trang Giám sát làm mới sau khi chạy / dừng một job. */
export const MON_KEYS = [["mon"], ["ws", "jobs"]];

// ---------------------------------------------------------------- mở AWS Console đúng trang (liên kết đăng nhập 1 giờ, chỉ xem)
type ConsoleApi = { open: (destination: string) => void; busy: boolean };
const ConsoleCtx = createContext<ConsoleApi>({ open: () => undefined, busy: false });
/** Mở AWS Console đúng trang qua app (trong ConsoleProvider). */
export const useConsole = () => useContext(ConsoleCtx);

/** Bọc trang: link AWS trong bảng đi qua /api/ws/console (cần xác thực lại), lỗi hiện một chỗ trên đầu trang. */
export function ConsoleProvider({ children }: { children: ReactNode }) {
  const [error, setError] = useState<unknown>(null);
  const [busy, setBusy] = useState(false);
  const open = (destination: string) => {
    setError(null); setBusy(true);
    const w = window.open("", "_blank");      // mở tab ngay trong lúc bấm, kẻo trình duyệt chặn cửa sổ bật lên
    post<{ url: string }>("/api/ws/console", { destination })
      .then((r) => { if (w) { w.opener = null; w.location.href = r.url; } else window.location.assign(r.url); })
      .catch((e) => { w?.close(); setError(e); })
      .finally(() => setBusy(false));
  };
  return <ConsoleCtx.Provider value={{ open, busy }}>
    {error ? <div className="console-error"><OpError e={error} /><button type="button" className="link" onClick={() => setError(null)}>Ẩn</button></div> : null}
    {children}
  </ConsoleCtx.Provider>;
}

const AWS: [keyof MonLinks, string][] = [
  ["glue_run", "Lần chạy Glue gần nhất"], ["logs", "Log CloudWatch"], ["sfn", "Execution Step Functions"], ["glue_job", "Glue job"],
  ["ddb_config", "Cấu hình (DynamoDB job_config)"], ["ddb_log", "Nhật ký chạy (DynamoDB job_log)"],
];

/** Nút mở thẳng execution Step Functions / lần chạy Glue của một lần chạy (không phải vào menu ⋯). */
export function AwsRunLinks({ links }: { links: MonLinks }) {
  const { open, busy } = useContext(ConsoleCtx);
  const items: [keyof MonLinks, string, string][] = [["sfn", "Step Functions", "Mở execution Step Functions của lần chạy này (xác thực lại)"],
    ["glue_run", "Glue", "Mở lần chạy Glue (xác thực lại)"]];
  const has = items.filter(([k]) => links[k]);
  if (!has.length) return null;
  return <>{has.map(([k, t, title]) => <button key={k} type="button" className="link" title={title} disabled={busy} onClick={() => open(links[k] as string)}>{t} ↗</button>)}</>;
}

/** Menu ⋯: mở trong Workspace, YAML trên GitHub (sửa qua pull request), các trang AWS Console. */
export function LinkMenu({ links, label = "Liên kết" }: { links: MonLinks; label?: string }) {
  const { open, busy } = useContext(ConsoleCtx);
  const ref = useRef<HTMLDetailsElement>(null);
  const [at, setAt] = useState<{ top: number; right: number } | null>(null);
  const close = () => { if (ref.current) ref.current.open = false; };
  useEffect(() => {      // menu đặt cố định theo nút (bảng có thanh cuộn sẽ cắt menu tuyệt đối); cuộn trang thì đóng
    if (!at) return;
    const off = () => close();
    window.addEventListener("scroll", off, true); window.addEventListener("resize", off);
    return () => { window.removeEventListener("scroll", off, true); window.removeEventListener("resize", off); };
  }, [at]);
  const toggle = () => {
    const el = ref.current;
    if (!el?.open) { setAt(null); return; }
    const r = el.querySelector("summary")!.getBoundingClientRect();
    setAt({ top: Math.min(r.bottom + 4, window.innerHeight - 300), right: Math.max(8, window.innerWidth - r.right) });
  };
  const aws = AWS.filter(([k]) => links[k]);
  return (
    <details className="menu" ref={ref} onToggle={toggle} onBlur={(e) => { if (!e.currentTarget.contains(e.relatedTarget as Node)) close(); }}>
      <summary aria-label={label} title={label}>⋯</summary>
      <div role="menu" style={at ? { top: at.top, right: at.right } : undefined}>
        <Link role="menuitem" to={links.workspace} onClick={close}>Mở trong Workspace</Link>
        {links.yaml && <a role="menuitem" href={links.yaml} target="_blank" rel="noreferrer" onClick={close}>YAML trên GitHub ↗</a>}
        {links.yaml_edit && <a role="menuitem" href={links.yaml_edit} target="_blank" rel="noreferrer" onClick={close}>Sửa cấu hình (pull request) ↗</a>}
        {aws.length > 0 && <small>AWS Console (xác thực lại)</small>}
        {aws.map(([k, t]) => <button key={k} role="menuitem" type="button" disabled={busy} onClick={() => { close(); open(links[k] as string); }}>{t} ↗</button>)}
      </div>
    </details>
  );
}

// ---------------------------------------------------------------- dải trạng thái 12 lần chạy, sparkline thời gian chạy
const cell = (s: string) => (s === "SUCCESS" ? "ok" : s === "FAILED" || s === "START_FAILED" ? "bad" : s === "RUNNING" || s === "STARTED" ? "run" : "none");
const glyph: Record<string, string> = { ok: "", bad: "✕", run: "…", none: "–" };

export function Timeline({ t }: { t: string[] }) {
  if (!t.length) return <small>chưa chạy</small>;
  const said = t.map((s) => STATUS[s]?.[0] ?? s).join(", ");
  return <span className="tl" role="img" aria-label={`${t.length} lần gần nhất, cũ tới mới: ${said}`}>
    {t.map((s, i) => <i key={i} className={cell(s)} title={STATUS[s]?.[0] ?? s}>{glyph[cell(s)]}</i>)}
  </span>;
}

export function Sparkline({ v, label, w = 96, h = 24 }: { v: (number | null)[]; label: string; w?: number; h?: number }) {
  const pts = v.map((x, i) => [i, x] as const).filter((p): p is readonly [number, number] => typeof p[1] === "number");
  if (pts.length < 3) return <small>–</small>;
  const ys = pts.map((p) => p[1]), lo = Math.min(...ys), hi = Math.max(...ys), n = v.length - 1 || 1;
  const X = (i: number) => 3 + (i / n) * (w - 6), Y = (y: number) => h - 3 - (hi === lo ? 0.5 : (y - lo) / (hi - lo)) * (h - 6);
  const last = pts[pts.length - 1];
  return <svg className="spark" width={w} height={h} role="img" aria-label={label}>
    <polyline points={pts.map(([i, y]) => `${X(i)},${Y(y)}`).join(" ")} />
    <circle cx={X(last[0])} cy={Y(last[1])} r={2.5} />
  </svg>;
}

// ---------------------------------------------------------------- sự cố đang mở: lỗi, treo, watchdog (quá hạn tươi, backlog, không có tin)
const ICON: Record<Incident["kind"], string> = { failed: "✕", stuck: "⏱", stale: "⌛", backlog: "≡", nodata: "∅" };

export function runAsk(op: Op, job_id: string, name: string, why: string) {
  op.ask({ title: `Chạy lại ${name}?`, action: "Chạy lại", path: `/api/ws/jobs/${job_id}/run`, body: { dry_run: false },
    text: <p>{why} Lần chạy đi qua đúng đường của lịch (khoá chống chạy trùng, ghi nhật ký, kích luồng sau) và được ghi tên bạn.</p> });
}
export function stopAsk(op: Op, job_id: string, run_id: string, name: string) {
  op.ask({ title: `Dừng lần chạy của ${name}?`, action: "Dừng", path: `/api/ws/jobs/${job_id}/runs/${run_id}/stop`,
    text: <p>Huỷ execution / Glue job đang chạy. Dữ liệu ghi dở không được commit, khoá chạy được nhả để lần sau chạy được.</p> });
}

export function IncidentList({ items, op, empty }: { items: Incident[]; op: Op; empty: ReactNode }) {
  if (!items.length) return <div className="incident-none">{empty}</div>;
  return <ul className="incidents">{items.map((i) => (
    <li key={`${i.kind}-${i.job_id}`} className={`incident ${i.level}`}>
      <span className="ico" aria-hidden>{ICON[i.kind]}</span>
      <div className="what">
        <p><Tag tone={i.level}>{i.label}</Tag> <Link to={i.links.workspace}><b>{i.name}</b></Link> <small>{i.layer}</small></p>
        {i.detail && <p className="why">{i.detail}</p>}
        <small>{i.since ? `từ ${new Date(i.since).toLocaleString("vi-VN", { dateStyle: "short", timeStyle: "short" })}, đã ${span(i.hours)}` : ""}
          {i.streak && i.streak > 1 ? ` · lỗi ${i.streak} lần liên tiếp` : ""}</small>
      </div>
      <div className="actions">
        {i.can_run && <button type="button" className="primary" onClick={() => runAsk(op, i.job_id, i.name, i.kind === "backlog"
          ? "Silver đọc lại các manifest landing chưa xử lý." : i.kind === "stale" ? "Lấy dữ liệu mới về để bảng tươi lại." : "Chạy lại job sau khi đã xem lỗi.")}>Chạy lại</button>}
        {i.can_stop && i.run_id && <button type="button" onClick={() => stopAsk(op, i.job_id, i.run_id as string, i.name)}>Dừng</button>}
        <Link className="button" to={`${i.links.workspace}${i.run_id ? `?run=${i.run_id}` : ""}`}>Xem log</Link>
        <LinkMenu links={i.links} />
      </div>
    </li>))}</ul>;
}

/** Kết quả thao tác vừa gửi (hoặc lỗi), hiện trên đầu tab. */
export function OpDone({ op }: { op: Op }) {
  const r = op.result;
  return <>
    <OpError e={op.error} />
    {r && <Notice tone="good" title={`Đã gửi: ${String(r.status ?? "OK")}`}>{r.run_id ? <>Mã lần chạy <code>{String(r.run_id)}</code>. Bảng tự cập nhật khi job ghi nhật ký.</> : null}</Notice>}
  </>;
}

/** Ô số có so sánh kỳ trước: "↑ 3 điểm so với 7 ngày trước". */
export function Delta({ now, before, unit = "điểm", better = "up", d = 0 }: { now: number | null; before: number | null; unit?: string; better?: "up" | "down"; d?: number }) {
  if (now == null || before == null) return null;
  const diff = now - before;
  if (Math.abs(diff) < 10 ** -(d + 1)) return <>không đổi so với kỳ trước</>;
  const good = (diff > 0) === (better === "up");
  return <span className={good ? "up-good" : "up-bad"}>{diff > 0 ? "↑" : "↓"} {dec(Math.abs(diff), d)} {unit} so với kỳ trước</span>;
}
