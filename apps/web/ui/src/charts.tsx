// Biểu đồ SVG nhỏ: một trục, đường 2px, cột mảnh, có rê chuột xem số và bảng số đi kèm.
import { useEffect, useId, useRef, useState, type ReactNode } from "react";

export type Series = { key: string; label: string; color: string };
type Row = Record<string, number | string | null>;

/** Vạch chia tròn số (1 / 2 / 2,5 / 5 × 10^n), khoảng 4 vạch, phủ hết dữ liệu. */
export function ticks(min: number, max: number, want = 4): number[] {
  const span = max - min || Math.abs(max) || 1, raw = span / want, mag = 10 ** Math.floor(Math.log10(raw));
  const step = [1, 2, 2.5, 5, 10].map((m) => m * mag).find((s) => s >= raw) ?? raw;
  const out: number[] = [];
  for (let i = Math.floor(min / step); ; i++) {
    out.push(+(i * step).toPrecision(12));
    if (out[out.length - 1] >= max) return out;
  }
}

function useWidth() {
  const ref = useRef<HTMLDivElement>(null);
  const [w, set] = useState(640);
  useEffect(() => {
    const o = new ResizeObserver(([e]) => set(Math.max(260, e.contentRect.width)));
    if (ref.current) o.observe(ref.current);
    return () => o.disconnect();
  }, []);
  return [ref, w] as const;
}

type Props = {
  title: string; note?: ReactNode; rows: Row[]; x: string; series: Series[]; kind: "line" | "bar" | "stack"; height?: number;
  fmt: (v: number) => string; axis?: (v: number) => string; domain?: [number, number]; xLabel?: (x: string) => string;
  /** Bấm vào một cột / điểm (vd. xem các lần lỗi của ngày đó). */
  onPick?: (row: Row) => void;
  /** Nhãn dòng tổng trong ô rê chuột của cột xếp chồng. */
  totalLabel?: string;
};

const sum = (r: Row, series: Series[]) => series.reduce((n, s) => n + (typeof r[s.key] === "number" ? (r[s.key] as number) : 0), 0);

export function Chart({ title, note, rows, x, series, kind, height = 210, fmt, axis = fmt, domain, xLabel = String, onPick, totalLabel = "Tổng" }: Props) {
  const [ref, width] = useWidth();
  const [at, setAt] = useState<number | null>(null);
  const [table, setTable] = useState(false);
  const id = useId();
  const vals = kind === "stack" ? rows.map((r) => sum(r, series))
    : rows.flatMap((r) => series.map((s) => r[s.key])).filter((v): v is number => typeof v === "number");
  if (!vals.length) return null;
  const t = domain ? ticks(domain[0], domain[1]) : ticks(Math.min(0, ...vals), Math.max(0, ...vals));
  const L = 52, R = 10, T = 8, B = 24, lo = t[0], hi = t[t.length - 1], W = width - L - R, H = height - T - B;
  const band = W / rows.length;
  const columns = kind !== "line";
  const px = (i: number) => L + (columns ? band * (i + 0.5) : rows.length > 1 ? (W * i) / (rows.length - 1) : W / 2);
  const py = (v: number) => T + H - ((v - lo) / (hi - lo)) * H;
  const every = Math.max(1, Math.ceil(rows.length / Math.max(2, Math.floor(W / 72))));
  const bw = kind === "stack" ? Math.max(3, Math.min(22, band - 6)) : Math.max(1.5, Math.min(12, (band - 4) / series.length - 2));
  const pick = (cx: number, box: DOMRect) => {
    const p = ((cx - box.left) / box.width) * width - L;
    return Math.max(0, Math.min(rows.length - 1, columns ? Math.floor(p / band) : Math.round((p / W) * (rows.length - 1))));
  };
  const move = (cx: number, box: DOMRect) => setAt(pick(cx, box));
  /** Cột xếp chồng: đoạn dưới cùng = series đầu; khe 2px màu nền giữa các đoạn; chỉ đầu cột bo tròn. */
  const stack = (r: Row, i: number) => {
    let acc = 0;
    const segs = series.map((s) => {
      const v = typeof r[s.key] === "number" ? (r[s.key] as number) : 0;
      const y0 = py(acc), y1 = py(acc + v);
      acc += v;
      return { s, v, y: y1, h: Math.max(0, y0 - y1) };
    }).filter((g) => g.v > 0);
    return segs.map((g, k) => {
      const top = k === segs.length - 1, h = Math.max(0, g.h - (k > 0 ? 2 : 0));   // khe 2px dưới mỗi đoạn trừ đoạn đáy
      return <rect key={`${i}${g.s.key}`} x={px(i) - bw / 2} y={g.y} width={bw} height={h} rx={top ? Math.min(4, bw / 2, h / 2) : 0} fill={g.s.color} />;
    });
  };
  const path = (k: string) => {
    let pen = false;
    return rows.map((r, i) => {
      const v = r[k];
      if (typeof v !== "number") { pen = false; return ""; }
      const c = `${pen ? "L" : "M"}${px(i).toFixed(1)} ${py(v).toFixed(1)}${pen ? "" : "h0"}`;      // h0: ngày đứng lẻ vẫn hiện thành một chấm
      pen = true;
      return c;
    }).join("");
  };
  const row = at === null ? null : rows[at];
  return (
    <figure className="chart" aria-labelledby={id}>
      <figcaption id={id}>
        <strong>{title}</strong>
        {series.length > 1 && <span className="legend">{series.map((s) => <span key={s.key}><i style={{ background: s.color }} />{s.label}</span>)}</span>}
        <button type="button" className="link" onClick={() => setTable(!table)}>{table ? "Xem biểu đồ" : "Xem bảng số"}</button>
      </figcaption>
      {table ? (
        <div className="scroll" style={{ maxHeight: height + 40 }}>
          <table><thead><tr><th>Kỳ</th>{series.map((s) => <th key={s.key} className="num">{s.label}</th>)}{kind === "stack" && <th className="num">{totalLabel}</th>}</tr></thead>
            <tbody>{[...rows].reverse().map((r) => <tr key={String(r[x])}><td>{xLabel(String(r[x]))}</td>
              {series.map((s) => <td key={s.key} className="num">{typeof r[s.key] === "number" ? fmt(r[s.key] as number) : "–"}</td>)}
              {kind === "stack" && <td className="num"><b>{fmt(sum(r, series))}</b></td>}</tr>)}</tbody></table>
        </div>
      ) : (
        <div className="plot" ref={ref}>
          <svg viewBox={`0 0 ${width} ${height}`} height={height} role="img" aria-label={title} style={onPick ? { cursor: "pointer" } : undefined}
            onPointerMove={(e) => move(e.clientX, e.currentTarget.getBoundingClientRect())} onPointerLeave={() => setAt(null)}
            onClick={onPick ? (e) => onPick(rows[pick(e.clientX, e.currentTarget.getBoundingClientRect())]) : undefined}>
            {t.map((v) => <g key={v}><line x1={L} x2={width - R} y1={py(v)} y2={py(v)} className={v === 0 ? "base" : "grid"} />
              <text x={L - 8} y={py(v) + 4} textAnchor="end">{axis(v)}</text></g>)}
            {rows.map((r, i) => (i % every === 0 && px(i) < width - R - 20 ? <text key={i} x={px(i)} y={height - 6} textAnchor="middle">{xLabel(String(r[x]))}</text> : null))}
            {at !== null && (kind === "line" ? <line x1={px(at)} x2={px(at)} y1={T} y2={T + H} className="cross" />
              : <rect x={px(at) - band / 2} y={T} width={band} height={H} className="hover" />)}
            {kind === "line" ? series.map((s) => <path key={s.key} d={path(s.key)} fill="none" stroke={s.color} strokeWidth="2" strokeLinejoin="round" strokeLinecap="round" />)
              : kind === "stack" ? rows.map((r, i) => stack(r, i))
              : rows.map((r, i) => series.map((s, j) => {
                const v = r[s.key];
                if (typeof v !== "number") return null;
                const x0 = px(i) - (series.length * (bw + 2) - 2) / 2 + j * (bw + 2), h = Math.abs(py(v) - py(0));
                return <rect key={`${i}${s.key}`} x={x0} y={v >= 0 ? py(v) : py(0)} width={bw} height={h} rx={Math.min(3, bw / 2, h / 2)} fill={s.color} />;
              }))}
            {row && kind === "line" && series.map((s) => typeof row[s.key] === "number" &&
              <circle key={s.key} cx={px(at!)} cy={py(row[s.key] as number)} r="4.5" fill={s.color} className="dot" />)}
          </svg>
          {row && (
            <div className="tip" style={px(at!) > width / 2 ? { right: width - px(at!) + 12 } : { left: px(at!) + 12 }}>
              <b>{xLabel(String(row[x]))}</b>
              {(kind === "stack" ? [...series].reverse() : series).map((s) => <span key={s.key}><i style={{ background: s.color }} />{s.label}<em>{typeof row[s.key] === "number" ? fmt(row[s.key] as number) : "–"}</em></span>)}
              {kind === "stack" && <span><i />{totalLabel}<em>{fmt(sum(row, series))}</em></span>}
              {onPick && <small>Bấm để xem chi tiết</small>}
            </div>
          )}
        </div>
      )}
      {note && <p className="note">{note}</p>}
    </figure>
  );
}
