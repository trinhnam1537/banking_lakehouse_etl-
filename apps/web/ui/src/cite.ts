import type { Source } from "./api";

const CITE = /\[(?:uid|triple|metric|ops|ref):([0-9a-f]{32})\]/g;

/** "[uid:…]" thành số nhỏ bấm được, đánh số theo thứ tự xuất hiện. */
export function numberCites(text: string): { text: string; ids: string[] } {
  const ids: string[] = [];
  const out = text.replace(CITE, (_, id: string) => {
    if (!ids.includes(id)) ids.push(id);
    return `[${ids.indexOf(id) + 1}](#nguon-${id})`;
  });
  return { text: out, ids };
}
/** Bản nháp đang viết: bỏ trích dẫn (chưa kiểm) và phần trích dẫn còn dở ở cuối. */
export const stripCites = (text: string) => text.replace(CITE, "").replace(/\[(?:u|t|m|o|r)[a-z]*(?::[0-9a-f]*)?$/, "");
export const order = (ids: string[], sources: Source[]) => ids.map((id) => sources.find((s) => s.id === id)).filter((s): s is Source => !!s);
