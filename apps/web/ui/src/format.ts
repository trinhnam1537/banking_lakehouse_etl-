const n0 = new Intl.NumberFormat("vi-VN", { maximumFractionDigits: 0 });
export const int = (v?: number | null) => (v == null ? "–" : n0.format(v));
export const dec = (v: number | null | undefined, d = 1) => (v == null ? "–" : new Intl.NumberFormat("vi-VN", { minimumFractionDigits: d, maximumFractionDigits: d }).format(v));
export const pct = (v: number | null | undefined, d = 1) => (v == null ? "–" : `${dec(v * 100, d)}%`);
export const signed = (v: number, d = 4) => `${v > 0 ? "+" : ""}${dec(v, d)}`;
export const compact = (v: number) => {
  const a = Math.abs(v);
  return a >= 1e9 ? `${dec(v / 1e9, 1)} tỷ` : a >= 1e6 ? `${dec(v / 1e6, a >= 1e7 ? 0 : 1)} tr` : a >= 1e3 ? `${dec(v / 1e3, 0)}k` : dec(v, 0);
};
/** "2023-10" thành "10/2023", "2026-12-11" thành "11/12/2026". */
export const day = (s?: string | null) => (s ? s.slice(0, 10).split("-").reverse().join("/") : "–");
export const when = (iso?: string | null) => (iso ? new Date(iso).toLocaleString("vi-VN", { dateStyle: "short", timeStyle: "short" }) : "–");
