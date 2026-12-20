// Phản hồi chưa gửi được: giữ trong trình duyệt theo người dùng, tự gửi lại. event_id cố định nên máy chủ không đếm hai lần.
import { ApiError, post, type EventType } from "./api";

/** demo: sự kiện từ trang mô phỏng app ngân hàng (kênh khách), ghi qua địa chỉ riêng. */
/** me: khách tự bấm trong chế độ khách (máy chủ lấy mã khách từ tài khoản, không từ cid). */
export type Pending = { cid: string; product: string; event: EventType; event_id: string; demo?: boolean; me?: boolean };
type Store = Pick<Storage, "getItem" | "setItem">;

let key = "fingraph-pending";
let store: Store | null = typeof localStorage === "undefined" ? null : localStorage;
const listeners = new Set<() => void>();
let items: Pending[] = [];

export function init(userId: string, s: Store | null = store): void {
  key = `fingraph-pending:${userId}`;
  store = s;
  try { items = JSON.parse(store?.getItem(key) ?? "[]"); } catch { items = []; }
  listeners.forEach((f) => f());
}
function save(next: Pending[]): void {
  items = next;
  try { store?.setItem(key, JSON.stringify(items)); } catch { /* bộ nhớ trình duyệt bị khoá: vẫn giữ trong phiên */ }
  listeners.forEach((f) => f());
}
export const snapshot = () => items;
export const subscribe = (f: () => void) => { listeners.add(f); return () => { listeners.delete(f); }; };
export const newId = () => Array.from(crypto.getRandomValues(new Uint8Array(16)), (b) => b.toString(16).padStart(2, "0")).join("");

/** Lỗi nên thử lại: mất mạng hoặc máy chủ lỗi. 4xx (trừ hết phiên) là lời chào đã đổi, gửi lại cũng vậy. */
export const retryable = (e: unknown) => !(e instanceof ApiError) || e.status === 0 || e.status === 401 || e.status >= 500;
export const target = (p: Pick<Pending, "cid" | "demo" | "me">) =>
  p.me ? "/api/my/offers/event" : p.demo ? `/api/demo/offers/${p.cid}/event` : `/api/customers/${p.cid}/feedback`;
const push = (p: Pending) => post(target(p), { product: p.product, event: p.event, event_id: p.event_id });

/** true: đã ghi. false: đang giữ để gửi lại. Ném lỗi khi lời chào không còn hiệu lực. */
export async function record(p: Omit<Pending, "event_id">, send = push): Promise<boolean> {
  const rec = { ...p, event_id: newId() };
  try { await send(rec); return true; }
  catch (e) {
    if (!retryable(e)) throw e;
    save([...items, rec]);
    return false;
  }
}

let busy = false;
export async function flush(send = push): Promise<number> {
  if (busy) return items.length;
  busy = true;
  try {
    for (const p of [...items]) {
      try { await send(p); } catch (e) { if (retryable(e)) continue; }
      save(items.filter((x) => x.event_id !== p.event_id));
    }
  } finally { busy = false; }
  return items.length;
}
