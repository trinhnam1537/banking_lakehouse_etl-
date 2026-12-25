// Thao tác ghi trên AWS dùng chung cho Workspace và Giám sát: hộp xác nhận, mời xác thực lại (step-up MFA), nhãn trạng thái lần chạy.
import { useMutation, useQueryClient } from "@tanstack/react-query";
import { useState, type ReactNode } from "react";
import { useLocation } from "react-router-dom";
import { ApiError, post } from "./api";
import { dec } from "./format";
import { Confirm, Notice, Tag } from "./ui";

export type Tone = "good" | "warn" | "bad" | "plain";
export const STATUS: Record<string, [string, Tone]> = {
  SUCCESS: ["Thành công", "good"], NO_DATA: ["Không có dữ liệu mới", "plain"], FAILED: ["Lỗi", "bad"], RUNNING: ["Đang chạy", "warn"],
  STARTED: ["Đã kích", "warn"], STOPPED: ["Đã dừng", "plain"], SUCCEEDED: ["Thành công", "good"], START_FAILED: ["Không khởi động được", "bad"],
};

export const Status = ({ s }: { s: string | null | undefined }) => {
  if (!s) return <Tag>chưa chạy</Tag>;
  const [label, tone] = STATUS[s] ?? [s, "plain" as Tone];
  return <Tag tone={tone}>{label}</Tag>;
};

export const secs = (v: number | null | undefined) => (v == null ? "–" : v < 90 ? `${dec(v, 0)} giây` : `${dec(v / 60, 1)} phút`);

/** Mời đăng nhập lại (mật khẩu + TOTP) rồi quay về đúng trang. */
export function StepUp({ minutes }: { minutes?: number }) {
  const { pathname } = useLocation();
  return (
    <Notice tone="warn" title="Cần xác thực lại trước khi thao tác trên AWS">
      Việc này thay đổi hệ thống thật nên app chỉ cấp quyền khi bạn vừa đăng nhập bằng mật khẩu và mã xác thực{minutes ? ` (trong ${minutes} phút gần nhất)` : ""}.{" "}
      <a className="button primary" href={`/auth/login?fresh=1&next=${encodeURIComponent(pathname)}`}>Xác thực lại</a>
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

