import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { useEffect, useState } from "react";
import { NavLink, useParams } from "react-router-dom";
import { get, type Customer, type EventType, type GraphRow, type Offer, type Reco } from "../api";
import { Chart } from "../charts";
import { compact, day, int, pct } from "../format";
import { record } from "../pending";
import { Load, Notice, Page, Stat, Tag, cardLine } from "../ui";

const KEY = "fingraph-recent";
export const recentCustomers = (): { id: string; name: string }[] => { try { return JSON.parse(sessionStorage.getItem(KEY) ?? "[]"); } catch { return []; } };
const remember = (id: string, name: string) => { try { sessionStorage.setItem(KEY, JSON.stringify([{ id, name }, ...recentCustomers().filter((c) => c.id !== id)].slice(0, 5))); } catch { /* không bắt buộc */ } };

const ACTIONS: [EventType, string][] = [["accept", "Khách đồng ý"], ["dismiss", "Khách không quan tâm"], ["click", "Đã giới thiệu"]];

function OfferCard({ cid, offer, reco, soft }: { cid: string; offer: Offer; reco: Reco; soft?: boolean }) {
  const qc = useQueryClient(), done = reco.feedback[offer.product];
  const [held, setHeld] = useState<EventType | null>(null);
  const m = useMutation({
    mutationFn: (event: EventType) => record({ cid, product: offer.product, event }),
    onSuccess: (sent, event) => { if (sent) { setHeld(null); if (event !== "click") void qc.invalidateQueries({ queryKey: ["reco", cid] }); } else setHeld(event); },
  });
  const why = (offer.reasons ?? []).filter((r) => r.type !== "rule_pass"), ok = (offer.reasons ?? []).filter((r) => r.type === "rule_pass");
  return (
    <article className={soft ? "offer soft" : "offer"}>
      <header><h3>{soft ? `Tham khảo: ${offer.label}` : offer.label}</h3>
        {!soft && offer.p != null && <div className="chance" title="Xác suất khách nhận sản phẩm này, do mô hình ước tính"><b>{pct(offer.p)}</b> khả năng nhận</div>}</header>
      {soft ? <p>{offer.text} Đây không phải lời chào của mô hình, chỉ dùng khi khách chủ động hỏi.</p> : <>
        <ul>{(why.length ? why.map((r) => r.text) : [offer.headline ?? offer.label]).map((t) => <li key={t}>{t}</li>)}</ul>
        {ok.length > 0 && <p className="met">{ok.map((r) => <span key={r.text}>✓ {r.text}</span>)}</p>}
        {offer.pitch && <p className="pitch"><b>Cách mở lời</b> {offer.pitch}</p>}</>}
      {done ? <Notice tone="good" title={`Đã ghi: ${done.label} (${day(done.date)})`}>Không chào lại sản phẩm này trong {done.days} ngày.</Notice>
        : held && held !== "click" ? <Notice tone="warn" title="Phản hồi đang được giữ trên máy bạn">Sẽ tự gửi khi nối lại được.</Notice>
        : <div className="actions">{ACTIONS.map(([e, label]) => <button key={e} type="button" className={e === "accept" ? "primary" : ""} disabled={m.isPending} onClick={() => m.mutate(e)}>{label}</button>)}
            {m.isSuccess && m.variables === "click" && <span className="said">Đã ghi nhận.</span>}</div>}
      {m.isError && <Notice tone="bad" title={m.error.message} />}
    </article>
  );
}

const seen = new Set<string>();

function RecoTab({ cid }: { cid: string }) {
  const q = useQuery({ queryKey: ["reco", cid], queryFn: () => get<Reco>(`/api/customers/${cid}/reco`) });
  useEffect(() => {      // mỗi lời chào tính một lần hiển thị trong phiên
    for (const o of (q.data?.items ?? []).slice(0, 3)) {
      const k = `${cid}:${o.rec_uid}`;
      if (!seen.has(k)) { seen.add(k); record({ cid, product: o.product, event: "impression" }).catch(() => {}); }
    }
  }, [cid, q.data]);
  return (
    <Load q={q}>{(v) => {
      if (v.holdout) return <Notice tone="warn" title="Không chào khách này trong tháng">Khách thuộc nhóm đối chứng (10% khách) dùng để đo hiệu quả thật của gợi ý. Nếu khách tự hỏi về sản phẩm, hãy phục vụ bình thường.</Notice>;
      if (!v.known) return <Notice title="Khách này chưa có bản chấm">Kiểm tra lại mã khách, hoặc đợi lần chấm tháng sau.</Notice>;
      return (
        <div className="split">
          <div>
            {v.items.length > 0 && <p className="note">Gợi ý tháng {day(v.scored_month.slice(0, 7))}, theo thứ tự hệ gợi ý xếp. Bạn quyết định có chào hay không.</p>}
            {v.items.slice(0, 3).map((o) => <OfferCard key={o.product} cid={cid} offer={o} reco={v} />)}
            {!v.items.length && (v.fallback ? <OfferCard cid={cid} offer={v.fallback} reco={v} soft /> : <Notice title="Tháng này không có gợi ý cho khách" />)}
          </div>
          {v.blocked.length > 0 && <aside className="panel"><h2>Vì sao không chào sản phẩm khác</h2><dl className="why">{v.blocked.map((b, i) => <div key={i}><dt>{b.label}</dt><dd>{b.text}</dd></div>)}</dl></aside>}
        </div>
      );
    }}</Load>
  );
}

const KIND: Record<string, string> = { holding: "Đang giữ", holdsAccount: "Có tài khoản", isAuthorizedOn: "Được uỷ quyền", locatedIn: "Khu vực" };

function Graph({ cid }: { cid: string }) {
  const q = useQuery({ queryKey: ["graph", cid], queryFn: () => get<{ found: boolean; rows: GraphRow[] }>(`/api/customers/${cid}/graph`) });
  return (
    <Load q={q}>{(g) => !g.found ? <Notice title="Khách chưa có trên đồ thị tri thức" /> : !g.rows.length ? <Notice title="Chưa có quan hệ nào" /> :
      <div className="scroll"><table><thead><tr><th>Quan hệ</th><th>Đối tượng</th><th>Từ ngày</th><th>Đến ngày</th><th>Chi tiết</th></tr></thead>
        <tbody>{g.rows.map((r, i) => <tr key={i}><td>{KIND[r.kind] ?? r.kind}</td><td>{r.item_label}</td><td>{day(r.valid_from)}</td><td>{r.valid_to ? day(r.valid_to) : "nay"}</td><td>{r.detail ?? "–"}</td></tr>)}</tbody></table></div>}</Load>
  );
}

function ProfileTab({ cid, q }: { cid: string; q: ReturnType<typeof useCustomer> }) {
  const [graph, setGraph] = useState(false);
  return (
    <Load q={q} lines={5}>{(c) => <>
      <dl className="stats"><Stat label="Số dư" value={`${int(c.balance)} CZK`} sub={`cuối tháng ${day(c.month)}`} /><Stat label="Tuổi, giới tính" value={`${c.age}, ${c.gender}`} />
        <Stat label="Gắn bó" value={`${c.tenure_months} tháng`} sub={c.opened ? `mở tài khoản ${day(c.opened)}` : undefined} /><Stat label="Khu vực" value={c.district ?? c.region ?? "–"} sub={c.district ? c.region : undefined} /></dl>
      <p className="owned"><b>Đã từng sử dụng</b> {c.owned.length ? c.owned.map((o) => <Tag key={o}>{o}</Tag>) : "chưa có sản phẩm nào"}</p>
      <div className="two">
        <div className="panel"><Chart title="Số dư cuối tháng (CZK)" rows={c.history} x="month" kind="line" fmt={int} axis={compact} xLabel={day} series={[{ key: "balance", label: "Số dư", color: "var(--s1)" }]} /></div>
        <div className="panel"><Chart title="Dòng tiền 24 tháng gần nhất (CZK)" rows={c.history.slice(-24)} x="month" kind="bar" fmt={int} axis={compact} xLabel={day}
          series={[{ key: "inflow", label: "Tiền vào", color: "var(--s1)" }, { key: "outflow", label: "Tiền ra", color: "var(--s2)" }]} /></div>
      </div>
      <section className="panel"><h2>Quan hệ trên đồ thị tri thức</h2>{graph ? <Graph cid={cid} /> : <button type="button" onClick={() => setGraph(true)}>Tải quan hệ</button>}</section>
    </>}</Load>
  );
}

const useCustomer = (cid?: string) => useQuery({ queryKey: ["customer", cid], queryFn: () => get<Customer>(`/api/customers/${cid}`), enabled: !!cid });

export function CustomerPage() {
  const { cid, tab } = useParams(), q = useCustomer(cid), c = q.data;
  useEffect(() => { if (c) remember(c.client_id, c.name ?? `Khách ${c.client_id}`); }, [c]);
  if (!cid) {
    const r = recentCustomers();
    return <Page title="Tư vấn khách" lead="Tìm khách ở ô phía trên để xem nên chào gì và hồ sơ của khách.">{r.length > 0 && <section className="jobs">{r.map((x) => <NavLink key={x.id} to={`/khach/${x.id}/goi-y`}><b>{x.name}</b><span>KH {x.id}</span></NavLink>)}</section>}</Page>;
  }
  return (
    <Page title={c?.name ?? `Khách ${cid}`} lead={c ? cardLine(c) : undefined}>
      <div className="tabs"><NavLink to={`/khach/${cid}/goi-y`}>Nên chào gì</NavLink><NavLink to={`/khach/${cid}/ho-so`}>Hồ sơ 360</NavLink></div>
      {q.isError ? <Load q={q}>{() => null}</Load> : tab === "ho-so" ? <ProfileTab key={cid} cid={cid} q={q} /> : <RecoTab key={cid} cid={cid} />}
    </Page>
  );
}
