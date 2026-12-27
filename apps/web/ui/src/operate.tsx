// Thao tác ghi trên AWS dùng chung cho Workspace và Giám sát: hộp xác nhận, mời xác thực lại (step-up MFA), nhãn trạng thái lần chạy.
import { useMutation, useQueryClient } from "@tanstack/react-query";
import { useState, type MouseEvent, type ReactNode } from "react";
import { useLocation } from "react-router-dom";
import { ApiError, post, type Quality } from "./api";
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

// Xác thực lại trong cửa sổ riêng: trang đang làm (bộ lọc, SQL, hộp xác nhận) giữ nguyên. Cửa sổ đó quay về /?stepup=done,
// báo qua BroadcastChannel (main.tsx) để mọi tab hỏi lại quyền, rồi tự đóng.
export const STEPUP_CHANNEL = "fingraph-stepup";
export const STEPUP_DONE = "/?stepup=done";
export const stepupUrl = (next: string) => `/auth/login?fresh=1&next=${encodeURIComponent(next)}`;

/** Mời đăng nhập lại (mật khẩu + TOTP). Mở cửa sổ riêng; trình duyệt chặn popup thì chuyển cả trang rồi quay về đúng chỗ. */
export function StepUp({ minutes }: { minutes?: number }) {
  const { pathname, search } = useLocation();
  const [waiting, setWaiting] = useState(false);
  const fallback = stepupUrl(pathname + search);
  const open = (e: MouseEvent) => {
    e.preventDefault();
    const w = window.open(stepupUrl(STEPUP_DONE), "fingraph-stepup", "popup,width=520,height=720");
    if (w) setWaiting(true); else window.location.assign(fallback);
  };
  return (
    <Notice tone="warn" title="Cần xác thực lại trước khi thao tác trên AWS">
      Việc này thay đổi hệ thống thật nên app chỉ cấp quyền khi bạn vừa đăng nhập bằng mật khẩu và mã xác thực{minutes ? ` (trong ${minutes} phút gần nhất)` : ""}.
      Đăng nhập mở ở cửa sổ riêng, trang này giữ nguyên và tự cập nhật khi xong.{" "}
      <a className="button primary" href={fallback} onClick={open}>{waiting ? "Mở lại cửa sổ xác thực" : "Xác thực lại"}</a>
    </Notice>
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
