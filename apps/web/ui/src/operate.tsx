// Thao tác ghi trên AWS dùng chung cho Workspace và Giám sát: hộp xác nhận, mời xác thực lại (step-up MFA), nhãn trạng thái lần chạy.
import { useMutation, useQueryClient } from "@tanstack/react-query";
import { useEffect, useRef, useState, type FormEvent, type MouseEvent, type ReactNode } from "react";
import { useLocation } from "react-router-dom";
import { ApiError, get, post, type Me, type Quality } from "./api";
import { dec, int } from "./format";
import { Confirm, Notice, Tag } from "./ui";

export type Tone = "good" | "warn" | "bad" | "plain";
export const STATUS: Record<string, [string, Tone]> = {
  SUCCESS: ["Thành công", "good"], NO_DATA: ["Không có dữ liệu mới", "plain"], FAILED: ["Lỗi", "bad"], RUNNING: ["Đang chạy", "warn"],
  STARTED: ["Đã kích", "warn"], STOPPED: ["Đã dừng", "plain"], SUCCEEDED: ["Thành công", "good"], START_FAILED: ["Không khởi động được", "bad"],
  ABORTED: ["Đã huỷ", "plain"], TIMED_OUT: ["Quá giờ", "bad"], PENDING_REDRIVE: ["Chờ chạy lại", "warn"],
};

export const Status = ({ s }: { s: string | null | undefined }) => {
  if (!s) return <Tag>chưa chạy</Tag>;
  const [label, tone] = STATUS[s] ?? [s, "plain" as Tone];
  return <Tag tone={tone}>{label}</Tag>;
};

export const secs = (v: number | null | undefined) => (v == null ? "–" : v < 90 ? `${dec(v, 0)} giây` : `${dec(v / 60, 1)} phút`);

// Xác thực lại trong cửa sổ riêng: trang đang làm (bộ lọc, SQL, hộp xác nhận) giữ nguyên. Cửa sổ mở /?stepup=totp (StepUpTotp):
// chỉ nhập mã 6 số của tài khoản đang đăng nhập. Không kiểm được bằng mã (máy chủ trả 409 "full") thì cửa sổ chuyển sang đăng nhập
// Cognito đầy đủ rồi quay về /?stepup=done. Xong thì báo qua BroadcastChannel (main.tsx) để mọi tab hỏi lại quyền, rồi tự đóng.
export const STEPUP_CHANNEL = "fingraph-stepup";
export const STEPUP_DONE = "/?stepup=done";
export const STEPUP_TOTP = "/?stepup=totp";
export const stepupUrl = (next: string) => `/auth/login?fresh=1&next=${encodeURIComponent(next)}`;

/** Mời xác thực lại (mã TOTP). Mở cửa sổ riêng; trình duyệt chặn popup thì chuyển cả trang sang đăng nhập đầy đủ rồi quay về đúng chỗ. */
export function StepUp({ minutes }: { minutes?: number }) {
  const { pathname, search } = useLocation();
  const [waiting, setWaiting] = useState(false);
  const fallback = stepupUrl(pathname + search);
  const open = (e: MouseEvent) => {
    e.preventDefault();
    const w = window.open(STEPUP_TOTP, "fingraph-stepup", "popup,width=440,height=420");
    if (w) setWaiting(true); else window.location.assign(fallback);
  };
  return (
    <Notice tone="warn" title="Cần xác thực lại trước khi thao tác trên AWS">
      Việc này thay đổi hệ thống thật nên app hỏi lại mã xác thực (TOTP) của bạn{minutes ? `, có hiệu lực ${minutes} phút` : ""}.
      Khung nhập mã mở ở cửa sổ riêng, trang này giữ nguyên và tự cập nhật khi xong.{" "}
      <a className="button primary" href={fallback} onClick={open}>{waiting ? "Mở lại cửa sổ xác thực" : "Xác thực lại"}</a>
    </Notice>
  );
}

/** Nội dung cửa sổ xác thực lại: một ô mã 6 số. Không phụ thuộc router (main.tsx dựng riêng). */
export function StepUpTotp({ onDone }: { onDone: () => void }) {
  const [me, setMe] = useState<Me | null>(null);
  const [code, setCode] = useState("");
  const [busy, setBusy] = useState(false);
  const [err, setErr] = useState("");
  const input = useRef<HTMLInputElement>(null);
  const full = () => window.location.assign(stepupUrl(STEPUP_DONE));
  useEffect(() => { get<Me>("/api/me").then(setMe).catch(() => full()); input.current?.focus(); }, []);
  const submit = async (e: FormEvent) => {
    e.preventDefault();
    if (!/^\d{6}$/.test(code) || busy) return;
    setBusy(true); setErr("");
    try { await post("/api/auth/stepup", { code }); onDone(); }
    catch (x) {
      if (x instanceof ApiError && x.status === 409) { full(); return; }
      setErr(x instanceof ApiError ? x.message : "Có lỗi, hãy thử lại."); setCode(""); input.current?.focus();
    } finally { setBusy(false); }
  };
  return (
    <form className="stepup-totp" onSubmit={submit}>
      <h1>Xác thực lại</h1>
      <p>Nhập mã 6 số trong ứng dụng xác thực của tài khoản <b>{me?.name ?? "…"}</b> để thao tác trên AWS.</p>
      <input ref={input} value={code} onChange={(e) => { const v = e.target.value.replace(/\D/g, "").slice(0, 6); setCode(v); setErr(""); }}
        inputMode="numeric" autoComplete="one-time-code" pattern="\d{6}" maxLength={6} placeholder="000000" aria-label="Mã xác thực 6 số" />
      {err && <p className="err" role="alert">{err}</p>}
      <button type="submit" className="primary" disabled={code.length !== 6 || busy}>{busy ? "Đang kiểm…" : "Xác nhận"}</button>
      <p className="note"><a href={stepupUrl(STEPUP_DONE)}>Đăng nhập đầy đủ (mật khẩu + mã)</a></p>
    </form>
  );
}

export const isStepUp = (e: unknown) => e instanceof ApiError && e.status === 403 && e.message === "stepup";
export const OpError = ({ e }: { e: unknown }) => (isStepUp(e) ? <StepUp /> : e ? <Notice tone="bad" title={(e as Error).message} /> : null);

export type Ask = { title: string; action: string; path: string; body?: unknown | (() => unknown); text: ReactNode };

export function useOperate(keys: unknown[][]) {
  const qc = useQueryClient();
  const [ask, setAsk] = useState<Ask | null>(null);
  const m = useMutation({
    mutationFn: (a: Ask) => post<Record<string, unknown>>(a.path, typeof a.body === "function" ? (a.body as () => unknown)() : a.body),
    onSuccess: () => { setAsk(null); keys.forEach((k) => void qc.invalidateQueries({ queryKey: k })); },
  });
  const dialog = (
    <Confirm open={!!ask} title={ask?.title ?? ""} action={ask?.action ?? ""} busy={m.isPending} onNo={() => { setAsk(null); m.reset(); }} onYes={() => ask && m.mutate(ask)}>
      {ask?.text}<OpError e={m.error} />
    </Confirm>
  );
  return { ask: (a: Ask) => { m.reset(); setAsk(a); }, dialog, result: m.data, error: ask ? null : m.error };
}



const LABEL_WRITE: Record<string, string> = { inserted: "thêm", updated: "sửa", deleted: "xoá", unchanged: "giữ" };

/** Ô "Chất lượng" của một lần chạy silver: luật chất lượng đã bắt gì (vào/ra, trùng khoá, lỗi ép kiểu, null vi phạm). */
export function QualityCell({ q }: { q?: Quality | null }) {
  if (!q) return <small>–</small>;
  const rows = [
    ...Object.entries(q.cast_errors).map(([c, n]) => [`Lỗi ép kiểu · ${c}`, n] as const),
    ...Object.entries(q.null_violations).map(([c, n]) => [`Null vi phạm · ${c}`, n] as const),
  ];
  const written = Object.entries(q.written).filter(([, n]) => n).map(([k, n]) => `${LABEL_WRITE[k] ?? k} ${int(n)}`).join(" · ");
  return <details className="quality">
    <summary>{q.issues || q.warnings.length ? <Tag tone="warn">{q.issues ? `${int(q.issues)} vấn đề` : "cảnh báo"}</Tag> : <Tag tone="good">đạt</Tag>}
      <small>{int(q.rows_in)} → {int(q.rows_out)}</small></summary>
    <div className="quality-pop">
      <table><tbody>
        <tr><td>Dòng vào → ra</td><td className="num">{int(q.rows_in)} → {int(q.rows_out)}</td></tr>
        <tr><td>Trùng khoá (đã gộp)</td><td className="num">{int(q.duplicate_keys)}</td></tr>
        {rows.map(([k, n]) => <tr key={k}><td>{k}</td><td className="num">{int(n)}</td></tr>)}
        {written && <tr><td>Đã ghi</td><td className="num">{written}</td></tr>}
      </tbody></table>
      {q.warnings.map((w, i) => <p key={i}><small>{w}</small></p>)}
    </div>
  </details>;
}
