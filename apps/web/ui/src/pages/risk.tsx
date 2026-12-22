import { useQuery } from "@tanstack/react-query";
import { useState } from "react";
import { NavLink } from "react-router-dom";
import { get, type Fraud as F, type Match } from "../api";
import { Chart } from "../charts";
import { day, dec, int, pct } from "../format";
import { Load, Notice, Page, Stat } from "../ui";

export function Sanctions() {
  const [v, setV] = useState(0.7), [min, setMin] = useState(0.7);
  const q = useQuery({ queryKey: ["aml", min], queryFn: () => get<Match[]>(`/api/aml/sanctions?min_confidence=${min}`), placeholderData: (p) => p });
  return (
    <Page title="Trùng tên cấm vận" lead="Khách có tên giống đối tượng trong danh sách cấm vận. Đây chưa phải kết luận: cần người đối chiếu giấy tờ.">
      <div className="filters"><label>Độ giống tối thiểu: {dec(v, 2)}
        <input type="range" min={0.6} max={0.9} step={0.01} value={v} onChange={(e) => setV(+e.target.value)}
          onPointerUp={() => setMin(v)} onKeyUp={() => setMin(v)} onBlur={() => setMin(v)} /></label></div>
      <Load q={q} lines={6}>{(rows) => !rows.length ? <Notice title="Không có cặp nào từ mức này">Kéo thanh về bên trái để xem thêm.</Notice> :
        <div className={`panel scroll tall ${q.isPlaceholderData ? "stale" : ""}`}><table>
          <thead><tr><th>Khách</th><th>Trùng tên với</th><th className="num">Độ giống</th><th>Căn cứ</th><th>Nguồn khách</th><th>Mã tra trên đồ thị</th></tr></thead>
          <tbody>{rows.map((r) => <tr key={r.customer_uid + r.matched_uid}><td>{r.customer}</td><td>{r.matched}</td><td className="num">{dec(r.confidence, 2)}</td><td>{r.basis}</td><td>{r.source}</td>
            <td><code title={r.customer_uid}>{r.customer_uid.slice(0, 8)}</code> ~ <code title={r.matched_uid}>{r.matched_uid.slice(0, 8)}</code></td></tr>)}</tbody>
        </table></div>}</Load>
      <p className="note">Cần tìm đường liên hệ giữa hai thực thể: gửi hai mã cho data engineer, đồ thị điều tra chỉ bật theo phiên.
        Dòng tiền đáng ngờ giữa các tài khoản nằm ở trang <NavLink to="/canh-bao">Cảnh báo rửa tiền</NavLink>.</p>
    </Page>
  );
}

function Daily({ rows }: { rows: F["daily"] }) {
  const rules = [...new Map(rows.map((r) => [r.rule, r.label]))], [rule, setRule] = useState("ANY_RULE");
  const cur = rules.some(([r]) => r === rule) ? rule : rules[0]?.[0];
  if (!cur) return null;
  return (
    <section className="panel">
      <div className="filters"><label>Luật<select value={cur} onChange={(e) => setRule(e.target.value)}>{rules.map(([r, l]) => <option key={r} value={r}>{l}</option>)}</select></label></div>
      <Chart title="Chất lượng theo ngày, tính trên từng giao dịch" rows={rows.filter((r) => r.rule === cur)} x="date" kind="line" fmt={(v) => pct(v)} axis={(v) => pct(v, 0)}
        domain={[0, 1]} xLabel={(x) => day(x).slice(0, 5)}
        series={[{ key: "recall", label: "Bắt được", color: "var(--s1)" }, { key: "precision", label: "Báo đúng", color: "var(--s2)" }]}
        note="Bắt được: phần gian lận mà luật phát hiện. Báo đúng: phần cảnh báo thật sự là gian lận." />
    </section>
  );
}

export function Fraud() {
  const q = useQuery({ queryKey: ["fraud"], queryFn: () => get<F>("/api/fraud") });
  const [level, setLevel] = useState("txn"), [sev, setSev] = useState("any");
  return (
    <Page title="Gian lận thẻ" lead="Các luật cảnh báo bắt được bao nhiêu gian lận và báo nhầm bao nhiêu. Đo trên giao dịch mô phỏng.">
      <Load q={q} lines={6}>{(d) => {
        if (!d.summary.length) return <Notice title="Chưa có bảng đánh giá" />;
        const rows = d.summary.filter((r) => r.level === level && r.severity === sev), head = rows[0];
        return <>
          <div className="filters">
            <label>Đơn vị đánh giá<select value={level} onChange={(e) => setLevel(e.target.value)}><option value="txn">Từng giao dịch</option><option value="card_day">Thẻ theo ngày</option></select></label>
            <label>Mức cảnh báo<select value={sev} onChange={(e) => setSev(e.target.value)}><option value="any">Mọi mức</option><option value="high">Chỉ mức cao</option></select></label>
          </div>
          {!head ? <Notice title="Không có số liệu cho lựa chọn này" /> : <>
            <dl className="stats"><Stat label="Kỳ đánh giá" value={`${day(head.eval_from)} – ${day(head.eval_to)}`} /><Stat label="Số đơn vị" value={int(head.n)} />
              <Stat label="Trong đó gian lận" value={int(head.n_fraud)} sub={pct(head.n_fraud / head.n, 2)} /></dl>
            <div className="panel scroll"><table>
              <thead><tr><th>Luật</th><th className="num">Bắt được</th><th className="num">Báo đúng</th><th className="num">Gian lận bắt được</th><th className="num">Bỏ sót</th><th className="num">Báo nhầm</th></tr></thead>
              <tbody>{rows.map((r) => <tr key={r.rule}><td>{r.label}</td><td className="num">{pct(r.recall)}</td><td className="num">{pct(r.precision)}</td><td className="num">{int(r.tp)}</td><td className="num">{int(r.fn)}</td><td className="num">{int(r.fp)}</td></tr>)}</tbody>
            </table></div></>}
          <Daily rows={d.daily} />
        </>;
      }}</Load>
    </Page>
  );
}
