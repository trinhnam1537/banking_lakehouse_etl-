// Rửa tiền: danh sách cảnh báo theo kiểu hình, hồ sơ điều tra một cảnh báo, tổng quan tuân thủ.
import { useQuery } from "@tanstack/react-query";
import { useState } from "react";
import { NavLink, useParams } from "react-router-dom";
import { get, type AmlAccount, type AmlAlerts, type AmlCase, type AmlTxn, type Compliance as C } from "../api";
import { day, dec, int, pct, when } from "../format";
import { Load, Notice, Page, Stat, Tag } from "../ui";

const SEV: Record<string, [string, "bad" | "warn"]> = { high: ["Cao", "bad"], medium: ["Trung bình", "warn"] };
/** Athena trả "2022-09-01 10:00:00.000" (UTC): đổi sang ISO để trình duyệt nào cũng đọc được. */
// Athena trả "2023-01-01 00:00:00.000000 UTC": bỏ " UTC", cắt micro-giây về mili-giây rồi coi là giờ UTC
const utc = (s?: string | null) => {
  if (!s) return when(null);
  const t = s.trim().replace(/ UTC$/, "").replace(" ", "T").replace(/(\.\d{3})\d+/, "$1");
  return when(/Z$|[+-]\d\d:?\d\d$/.test(t) ? t : `${t}Z`);
};
const short = (acc: string) => acc.split(":")[1] ?? acc;
const span = (a: { from: string; to: string }) => (a.from === a.to ? day(a.to) : `${day(a.from)} – ${day(a.to)}`);
const NOT_READY = <Notice title="Chưa có cảnh báo">Bảng cảnh báo chưa được dựng. Data engineer chạy job <code>gold.aml_detect</code> để có số liệu.</Notice>;

export function Alerts() {
  const [rule, setRule] = useState(""), [sev, setSev] = useState("");
  const q = useQuery({ queryKey: ["aml-alerts", rule, sev], queryFn: () => get<AmlAlerts>(`/api/aml/alerts?rule=${rule}&severity=${sev}`), placeholderData: (p) => p });
  return (
    <Page title="Cảnh báo rửa tiền" lead="Tài khoản có dòng tiền giống các kiểu hình rửa tiền đã biết. Cảnh báo là điểm bắt đầu điều tra, chưa phải kết luận.">
      <Load q={q} lines={6}>{(d) => {
        if (!d.ready) return NOT_READY;
        const total = (r: string) => d.counts.filter((c) => c.rule === r).reduce((s, c) => s + c.n, 0);
        return <>
          <dl className="stats">{Object.entries(d.rules).map(([r, help]) => <Stat key={r} label={d.labels[r] ?? r} value={int(total(r))}
            sub={help} />)}</dl>
          <div className="filters">
            <label>Kiểu hình<select value={rule} onChange={(e) => setRule(e.target.value)}><option value="">Tất cả</option>
              {Object.keys(d.rules).map((r) => <option key={r} value={r}>{d.labels[r] ?? r}</option>)}</select></label>
            <label>Mức<select value={sev} onChange={(e) => setSev(e.target.value)}><option value="">Mọi mức</option><option value="high">Cao</option><option value="medium">Trung bình</option></select></label>
          </div>
          {!d.rows.length ? <Notice title="Không có cảnh báo nào với lựa chọn này" /> :
            <div className={`panel scroll tall ${q.isPlaceholderData ? "stale" : ""}`}><table>
              <thead><tr><th>Thời gian</th><th>Kiểu hình</th><th>Mức</th><th>Tài khoản</th><th>Dấu hiệu</th><th className="num">Giao dịch</th><th /></tr></thead>
              <tbody>{d.rows.map((a) => <tr key={a.id}><td>{span(a)}</td><td>{a.rule_label}</td><td><Tag tone={SEV[a.severity][1]}>{SEV[a.severity][0]}</Tag></td>
                <td><code title={a.account}>{a.account}</code>{a.counterpart && <> → <code title={a.counterpart}>{a.counterpart}</code></>}</td>
                <td>{a.score_text}</td><td className="num">{int(a.n_txn)}</td><td><NavLink to={`/canh-bao/${a.id}`}>Mở hồ sơ</NavLink></td></tr>)}</tbody>
            </table></div>}
          <p className="note">Danh sách hiện 200 cảnh báo mới nhất theo lựa chọn. Mỗi cảnh báo gộp các ngày liên tiếp của cùng một tài khoản.</p>
        </>;
      }}</Load>
    </Page>
  );
}

/** Sơ đồ dòng tiền: tài khoản chính ở giữa (một tài khoản) hoặc trên vòng tròn; cạnh gộp theo cặp, số trên cạnh là số giao dịch. */
function Flow({ accounts, txns }: { accounts: AmlAccount[]; txns: AmlTxn[] }) {
  if (accounts.length > 40) return <p className="note">Hồ sơ có {accounts.length} tài khoản, quá nhiều để vẽ: xem bảng giao dịch bên dưới.</p>;
  const W = 640, H = 420, cx = W / 2, cy = H / 2, R = 165, mains = accounts.filter((a) => a.main);
  const ring = mains.length === 1 ? accounts.filter((a) => !a.main) : accounts;
  const pos = new Map<string, [number, number]>();
  if (mains.length === 1) pos.set(mains[0].id, [cx, cy]);
  ring.forEach((a, i) => { const t = (2 * Math.PI * i) / ring.length - Math.PI / 2; pos.set(a.id, [cx + R * Math.cos(t), cy + R * Math.sin(t)]); });
  const edges = [...txns.reduce((m, t) => m.set(`${t.from}>${t.to}`, (m.get(`${t.from}>${t.to}`) ?? 0) + 1), new Map<string, number>())];
  const info = new Map(accounts.map((a) => [a.id, a]));
  return (
    <figure className="chart flow">
      <figcaption><strong>Dòng tiền giữa các tài khoản</strong><span className="legend"><span><i style={{ background: "var(--brand)" }} />Tài khoản bị cảnh báo</span></span></figcaption>
      <svg viewBox={`0 0 ${W} ${H}`} role="img" aria-label={`Sơ đồ ${accounts.length} tài khoản, ${edges.length} hướng chuyển tiền`}>
        <defs><marker id="mui-ten" viewBox="0 0 10 10" refX="10" refY="5" markerWidth="7" markerHeight="7" orient="auto-start-reverse"><path d="M0 0L10 5L0 10z" fill="var(--s1)" /></marker></defs>
        {edges.map(([k, n]) => {
          const [a, b] = k.split(">"), p = pos.get(a), q = pos.get(b);
          if (!p || !q) return null;
          const dx = q[0] - p[0], dy = q[1] - p[1], len = Math.hypot(dx, dy) || 1, r = 14;
          const x1 = p[0] + (dx / len) * r, y1 = p[1] + (dy / len) * r, x2 = q[0] - (dx / len) * (r + 2), y2 = q[1] - (dy / len) * (r + 2);
          return <g key={k}><line x1={x1} y1={y1} x2={x2} y2={y2} stroke="var(--s1)" strokeWidth={Math.min(1.5 + n * 0.5, 4)} markerEnd="url(#mui-ten)" />
            {n > 1 && <text x={(x1 + x2) / 2} y={(y1 + y2) / 2 - 4} textAnchor="middle" className="count">{n}</text>}</g>;
        })}
        {accounts.map((a) => {
          const [x, y] = pos.get(a.id)!, o = info.get(a.id);
          return <g key={a.id}><circle cx={x} cy={y} r="12" className={a.main ? "node main" : "node"} />
            <text x={x} y={y + 28} textAnchor="middle">{short(a.id)}</text>
            <title>{[a.id, o?.entity, o?.bank].filter(Boolean).join(" · ")}</title></g>;
        })}
      </svg>
    </figure>
  );
}

export function AlertCase() {
  const { id } = useParams();
  const q = useQuery({ queryKey: ["aml-alert", id], queryFn: () => get<AmlCase>(`/api/aml/alerts/${id}`), enabled: !!id });
  const c = q.data;
  return (
    <Page title={c ? `${c.rule_label}: ${c.account}` : "Hồ sơ cảnh báo"} lead={c ? `${c.rule_help}. Cảnh báo ${span(c)}.` : undefined}
      actions={<NavLink className="button" to="/canh-bao">Về danh sách</NavLink>}>
      <Load q={q} lines={8}>{(c) => {
        const owners = c.accounts.filter((a) => a.entity), total = c.transactions.length;
        const labelled = c.transactions.filter((t) => t.laundering).length;
        return <>
          <dl className="stats"><Stat label="Mức" value={<Tag tone={SEV[c.severity][1]}>{SEV[c.severity][0]}</Tag>} sub={c.score_text} />
            <Stat label="Giao dịch" value={int(c.n_txn)} sub={`${int(c.accounts.length)} tài khoản, ${int(c.n_edges)} cặp chuyển`} />
            <Stat label="Khoảng thời gian" value={utc(c.first)} sub={`đến ${utc(c.last)}`} />
            <Stat label="Đối chiếu nhãn" value={`${int(labelled)}/${int(total)}`} sub="giao dịch có nhãn rửa tiền (chỉ dữ liệu mô phỏng có)" /></dl>
          <div className="two">
            <div className="panel"><Flow accounts={c.accounts} txns={c.transactions} /></div>
            <div className="panel"><h2>Tài khoản liên quan</h2>
              {!owners.length ? <p className="note">Chưa tra được chủ tài khoản (danh mục tài khoản chưa có hoặc bạn không có quyền xem).</p> :
                <div className="scroll tall"><table><thead><tr><th>Tài khoản</th><th>Chủ sở hữu</th><th>Ngân hàng</th></tr></thead>
                  <tbody>{c.accounts.map((a) => <tr key={a.id}><td><code>{a.id}</code>{a.main && <> <Tag tone="bad">bị cảnh báo</Tag></>}</td>
                    <td>{a.entity ?? "–"}{a.type && <small> · {a.type}</small>}</td><td>{a.bank ?? "–"}</td></tr>)}</tbody></table></div>}
            </div>
          </div>
          <section className="panel"><h2>Giao dịch trong hồ sơ</h2>
            <div className="scroll tall"><table><thead><tr><th>Thời điểm</th><th>Từ</th><th>Đến</th><th className="num">Số tiền</th><th>Loại tiền</th><th>Hình thức</th><th>Nhãn</th></tr></thead>
              <tbody>{c.transactions.map((t) => <tr key={t.id}><td>{utc(t.ts)}</td><td><code>{t.from}</code></td><td><code>{t.to}</code></td>
                <td className="num">{dec(t.amount, 2)}</td><td>{t.currency}</td><td>{t.format}</td><td>{t.laundering ? <Tag tone="bad">rửa tiền</Tag> : "–"}</td></tr>)}</tbody></table></div>
            {total >= 500 && <p className="note">Chỉ hiện 500 giao dịch đầu tiên.</p>}
          </section>
          <p className="note">Nhãn rửa tiền chỉ có ở bộ dữ liệu mô phỏng IBM AML, dùng để đo chất lượng luật. Ở ngân hàng thật, kết luận do người điều tra đưa ra.</p>
        </>;
      }}</Load>
    </Page>
  );
}

export function Compliance() {
  const q = useQuery({ queryKey: ["compliance"], queryFn: () => get<C>("/api/compliance") });
  return (
    <Page title="Tổng quan tuân thủ" lead="Rửa tiền, cấm vận và gian lận thẻ trên một trang: hệ thống phát hiện được bao nhiêu và đúng tới đâu.">
      <Load q={q} lines={8}>{(d) => {
        const any = d.aml.filter((r) => r.severity === "any"), head = any.find((r) => r.rule === "ANY_RULE");
        const rules = ["FAN_OUT", "FAN_IN", "CYCLE", "SCATTER_GATHER", "ANY_RULE"].filter((r) => d.typology.some((t) => t.rule === r));
        const typs = [...new Map(d.typology.map((t) => [t.typology, t.typology_label]))].sort();
        const cell = (r: string, t: string) => d.typology.find((x) => x.rule === r && x.typology === t);
        return <>
          <dl className="stats">
            <Stat label="Vụ rửa tiền đã biết" value={int(d.kpi.cases)} sub={`${int(d.kpi.accounts)} tài khoản liên quan, trên đồ thị tri thức`} />
            <Stat label="Luật bắt được" value={head ? pct(head.recall) : "–"} sub={head ? `giao dịch rửa tiền; báo đúng ${pct(head.precision)}` : "chưa chạy đánh giá"} />
            <Stat label="Đối tượng cấm vận / PEP" value={int(d.kpi.sanctioned)} />
            <Stat label="Cặp trùng tên chờ duyệt" value={int(d.kpi.review_queue)} sub={<NavLink to="/aml">Xem danh sách</NavLink>} />
          </dl>
          <section className="panel"><h2>Luật phát hiện rửa tiền: đúng tới đâu</h2>
            {!any.length ? NOT_READY : <>
              <div className="scroll"><table><thead><tr><th>Luật</th><th className="num">Bắt được</th><th className="num">Báo đúng</th><th className="num">Bắt đúng</th>
                <th className="num">Bỏ sót</th><th className="num">Báo nhầm</th><th className="num">Số cảnh báo</th></tr></thead>
                <tbody>{any.map((r) => <tr key={r.rule}><td>{r.label}</td><td className="num">{pct(r.recall)}</td><td className="num">{pct(r.precision)}</td>
                  <td className="num">{int(r.tp)}</td><td className="num">{int(r.fn)}</td><td className="num">{int(r.fp)}</td><td className="num">{int(r.n_alerts)}</td></tr>)}</tbody></table></div>
              <p className="note">Đo trên {int(any[0].n)} giao dịch có nhãn ({int(any[0].n_laundering)} rửa tiền), {day(any[0].eval_from)} – {day(any[0].eval_to)}. Cửa sổ {any[0].window_days} ngày,
                tối thiểu {any[0].fan_min} đối tác cho luật chuyển / nhận nhiều nơi, {any[0].sg_min} trung gian cho luật tán rồi gom. Luật chỉ dùng dữ liệu tới ngày cảnh báo.</p>
            </>}
          </section>
          {typs.length > 0 && <section className="panel"><h2>Tỉ lệ vụ được phát hiện, theo kiểu hình</h2>
            <div className="scroll"><table><thead><tr><th>Kiểu hình (nhãn IBM)</th><th className="num">Số vụ</th>{rules.map((r) => <th key={r} className="num">{d.typology.find((t) => t.rule === r)?.label}</th>)}</tr></thead>
              <tbody>{typs.map(([t, label]) => <tr key={t}><td>{label}</td><td className="num">{int(cell(rules[0], t)?.attempts)}</td>
                {rules.map((r) => <td key={r} className="num">{pct(cell(r, t)?.recall)}</td>)}</tr>)}</tbody></table></div>
            <p className="note">Một vụ được tính là phát hiện khi có ít nhất một giao dịch của vụ nằm trong cảnh báo. Kiểu hình không có luật riêng (chồng lớp, hai phía, ngẫu nhiên) cho thấy giới hạn của cách tiếp cận theo luật.</p>
          </section>}
          <div className="two">
            <section className="panel"><h2>Sàng lọc cấm vận</h2>
              {!d.review_bands.length ? <p className="note">Không có cặp nào chờ duyệt.</p> :
                <table><thead><tr><th>Độ giống</th><th className="num">Cặp chờ duyệt</th></tr></thead>
                  <tbody>{d.review_bands.map((b) => <tr key={b.band}><td>{b.band}</td><td className="num">{int(b.pairs)}</td></tr>)}</tbody></table>}
              <p className="note">Khớp tự động khi độ giống từ 0,9; 0,6 – 0,9 vào hàng đợi cho người duyệt.</p>
            </section>
            <section className="panel"><h2>Gian lận thẻ</h2>
              {!d.card ? <p className="note">Chưa có bảng đánh giá.</p> : <>
                <dl className="stats"><Stat label="Bắt được" value={pct(d.card.recall)} sub={`${int(d.card.tp)} / ${int(d.card.n_fraud)} giao dịch gian lận`} />
                  <Stat label="Báo đúng" value={pct(d.card.precision)} sub={`${int(d.card.fp)} báo nhầm`} /></dl>
                <p className="note">Bất kỳ luật nào, từng giao dịch, {day(d.card.eval_from)} – {day(d.card.eval_to)}. <NavLink to="/gian-lan">Chi tiết từng luật</NavLink></p></>}
            </section>
          </div>
        </>;
      }}</Load>
    </Page>
  );
}
