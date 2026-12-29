import { beforeEach, describe, expect, it } from "vitest";
import { ApiError, parseSse } from "./api";
import { ticks } from "./charts";
import { stripCites } from "./cite";
import * as P from "./pending";

const A = "a".repeat(32), B = "b".repeat(32);

describe("trích dẫn không hiện ra giao diện", () => {
  it("bỏ mã ở câu trả lời, không để lại khoảng trắng trước dấu câu", () => {
    expect(stripCites(`Có 1.404 khách [uid:${B}][metric:${A}]. Lag 0 [ops:${A}]\n| a [ref:${B}] |`)).toBe("Có 1.404 khách. Lag 0\n| a |");
  });
  it("bản nháp không lộ mã, kể cả mã đang viết dở; câu cuối giữ nguyên ngoặc thường", () => {
    expect(stripCites(`Có vay [uid:${A}] và [triple:abc1`, true)).toBe("Có vay và");
    expect(stripCites("Xem [mục 2] và [t", false)).toBe("Xem [mục 2] và [t");
  });
});

it("SSE: gói bị cắt ngang được ghép lại, bỏ qua nhịp giữ kết nối", () => {
  const a = parseSse(': cho\n\ndata: {"type":"text","text":"xin"}\n\ndata: {"type":"te');
  expect(a.events).toEqual([{ type: "text", text: "xin" }]);
  expect(parseSse(a.rest + 'xt","text":"!"}\n\n').events).toEqual([{ type: "text", text: "!" }]);
});

describe("phản hồi chờ gửi", () => {
  const mem = new Map<string, string>();
  const store = { getItem: (k: string) => mem.get(k) ?? null, setItem: (k: string, v: string) => void mem.set(k, v) };
  beforeEach(() => { mem.clear(); P.init("u", store); });

  it("mất mạng thì giữ lại, gửi lại cùng event_id, còn sau khi tải lại trang", async () => {
    let first = "";
    expect(await P.record({ cid: "3", product: "loan", event: "accept" }, async (p) => { first = p.event_id; throw new ApiError(503, "x"); })).toBe(false);
    P.init("u", store);
    const sent: string[] = [];
    expect(await P.flush(async (p) => { sent.push(p.event_id); })).toBe(0);
    expect(sent).toEqual([first]);
    expect(first).toMatch(/^[0-9a-f]{32}$/);
  });
  it("lời chào hết hiệu lực thì báo lỗi, không xếp hàng; người khác không thấy hàng chờ", async () => {
    await expect(P.record({ cid: "3", product: "loan", event: "accept" }, async () => { throw new ApiError(404, "x"); })).rejects.toThrow();
    expect(P.snapshot()).toEqual([]);
    await P.record({ cid: "3", product: "loan", event: "accept" }, async () => { throw new ApiError(0, "x"); });
    P.init("v", store);
    expect(P.snapshot()).toEqual([]);
  });
  it("sự kiện của trang demo đi đường kênh khách, không lẫn phản hồi của nhân viên", () => {
    expect(P.target({ cid: "7", demo: true })).toBe("/api/demo/offers/7/event");
    expect(P.target({ cid: "7" })).toBe("/api/customers/7/feedback");
  });
});

it("trục số tròn và phủ hết dữ liệu", () => {
  expect(ticks(0, 97)).toEqual([0, 25, 50, 75, 100]);
  const t = ticks(-1200, 45000);
  expect(t[0]).toBeLessThanOrEqual(-1200);
  expect(t.at(-1)).toBeGreaterThanOrEqual(45000);
});
