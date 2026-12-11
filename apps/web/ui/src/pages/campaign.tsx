import { useQuery } from "@tanstack/react-query";
import { useEffect, useState } from "react";
import { Link } from "react-router-dom";
import { useMe } from "../app";
import { get, type Campaign as C } from "../api";
import { dec, int, pct } from "../format";
import { Load, Notice, Page, Stat } from "../ui";

const clamp = (v: string, lo: number, hi: number, dft: number) => (v.trim() === "" || isNaN(+v) ? dft : Math.min(hi, Math.max(lo, +v)));

export function Campaign() {
  const { products } = useMe(), [product, setProduct] = useState(products[0].code), [n, setN] = useState("200"), [cost, setCost] = useState("60");
  const [arg, setArg] = useState({ n: 200, cost: 60 });
  useEffect(() => {
    const t = setTimeout(() => setArg({ n: Math.round(clamp(n, 10, 5000, 200)), cost: clamp(cost, 0, 10000, 60) }), 350);
    return () => clearTimeout(t);
  }, [n, cost]);
  const path = `/api/campaign/${product}`, qs = `?n=${arg.n}&cost=${arg.cost}`;
  const q = useQuery({ queryKey: ["campaign", product, arg], queryFn: () => get<C>(path + qs), placeholderData: (p) => p });
  return (
    <Page title="Chiến dịch" lead="Chọn khách cho một sản phẩm, xếp theo khả năng nhận. Danh sách đã bỏ khách không đủ điều kiện, khách nhóm đối chứng và khách vừa phản hồi.">
      <div className="filters">
        <label>Sản phẩm<select value={product} onChange={(e) => setProduct(e.target.value)}>{products.map((p) => <option key={p.code} value={p.code}>{p.label}</option>)}</select></label>
        <label>Số khách liên hệ<input type="number" min={10} max={5000} step={50} value={n} onChange={(e) => setN(e.target.value)} /></label>
        <label>Chi phí một lần liên hệ (CZK)<input type="number" min={0} max={10000} value={cost} onChange={(e) => setCost(e.target.value)} /></label>
        <a className="button primary" href={`${path}/csv${qs}`} download>Tải danh sách (CSV)</a>
      </div>
      <Load q={q} lines={6}>{(d) => !d.available ? <Notice title="Không còn khách nào có thể liên hệ cho sản phẩm này" /> : <div className={q.isPlaceholderData ? "stale" : ""}>
        <dl className="stats">
          <Stat label="Khách có thể liên hệ" value={int(d.available)} sub={`đã loại ${int(d.holdout)} khách đối chứng, ${int(d.cooldown)} khách vừa phản hồi`} />
          <Stat label="Dự kiến nhận" value={`${dec(d.expected)} khách`} sub={d.lift != null ? `${d.lift >= 0 ? "+" : ""}${dec(d.lift * 100, 0)}% so với chọn ngẫu nhiên` : undefined} />
          <Stat label="Giá trị dự kiến" value={`${int(d.value)} CZK`} />
          <Stat label="Lãi trên chi phí" value={d.roi == null ? "–" : `${dec(d.roi)} lần`} />
        </dl>
        {d.available < arg.n && <Notice tone="warn" title={`Chỉ có ${int(d.available)} khách phù hợp, ít hơn ${int(arg.n)} khách bạn cần`} />}
        <div className="panel scroll tall"><table>
          <thead><tr><th>Khách hàng</th><th>Số tài khoản</th><th>Vùng</th><th className="num">Khả năng nhận</th><th className="num">Giá trị kỳ vọng (CZK)</th></tr></thead>
          <tbody>{d.rows.map((r) => <tr key={r.client_id}><td><Link to={`/khach/${r.client_id}/goi-y`}>{r.name ?? `Khách ${r.client_id}`}</Link></td><td>{r.account_no ?? "–"}</td><td>{r.region ?? "–"}</td>
            <td className="num">{pct(r.p, 2)}</td><td className="num">{int(r.expected_value)}</td></tr>)}</tbody>
        </table></div>
        <p className="note">{d.selected > d.rows.length && `Đang hiện ${int(d.rows.length)} trong ${int(d.selected)} khách, đủ danh sách ở file CSV. `}Giá trị sản phẩm và chi phí liên hệ là giả định.</p>
      </div>}</Load>
    </Page>
  );
}
