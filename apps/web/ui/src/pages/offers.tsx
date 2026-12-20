// Kênh số (demo): mô phỏng màn "Ưu đãi cho bạn" trong app ngân hàng của khách. Chỉ khách mẫu; khách thấy lời chào, lý do,
// không thấy xác suất hay câu mở lời của nhân viên. Mỗi lần bấm là một sự kiện kênh khách (customer_app) lên lake.
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { useEffect, useState } from "react";
import { useNavigate, useParams } from "react-router-dom";
import { get, type DemoClient, type DemoOffer, type DemoOffers, type EventType } from "../api";
import { record } from "../pending";
import { Load, Notice, Page } from "../ui";

const seen = new Set<string>();

function OfferTile({ cid, offer, me }: { cid: string; offer: DemoOffer; me?: boolean }) {
  const qc = useQueryClient();
  const [held, setHeld] = useState(false), [open, setOpen] = useState(false);
  const m = useMutation({
    mutationFn: (event: EventType) => record({ cid, product: offer.product, event, ...(me ? { me: true } : { demo: true }) }),
    onSuccess: (sent, event) => {
      if (!sent) { setHeld(true); return; }
      if (event === "click") setOpen(true);
      else void qc.invalidateQueries({ queryKey: ["demo-offers", me ? "me" : cid] });
    },
  });
  return (
    <article className="tile">
      <h3>{offer.label}</h3>
      {offer.headline && <p>{offer.headline}</p>}
      {open && offer.reasons.length > 0 && <div className="because"><b>Vì sao bạn thấy ưu đãi này</b>
        <ul>{offer.reasons.map((r) => <li key={r}>{r}</li>)}</ul></div>}
      {offer.accepted ? <Notice tone="good" title="Bạn đã đăng ký">Nhân viên ngân hàng sẽ liên hệ để hoàn tất.</Notice>
        : held ? <Notice tone="warn" title="Chưa gửi được">Ứng dụng sẽ tự gửi lại khi có mạng.</Notice>
        : <div className="actions">
            <button type="button" className="primary" disabled={m.isPending} onClick={() => m.mutate("accept")}>Đăng ký</button>
            {!open && <button type="button" disabled={m.isPending} onClick={() => m.mutate("click")}>Tìm hiểu</button>}
            <button type="button" className="link" disabled={m.isPending} onClick={() => m.mutate("dismiss")}>Ẩn ưu đãi này</button>
          </div>}
      {m.isError && <Notice tone="bad" title={m.error.message} />}
    </article>
  );
}

/** me: chế độ khách (ưu đãi của chính người đăng nhập); không có thì trang mô phỏng cho nhân viên. */
export function Phone({ cid, me }: { cid: string; me?: boolean }) {
  const q = useQuery({ queryKey: ["demo-offers", me ? "me" : cid], queryFn: () => get<DemoOffers>(me ? "/api/my/offers" : `/api/demo/offers/${cid}`) });
  useEffect(() => {      // mỗi ưu đãi tính một lần hiển thị trong phiên
    for (const o of q.data?.offers ?? []) {
      const k = `${cid}:${o.product}`;
      if (!o.accepted && !seen.has(k)) { seen.add(k); record({ cid, product: o.product, event: "impression", ...(me ? { me: true } : { demo: true }) }).catch(() => {}); }
    }
  }, [cid, me, q.data]);
  return (
    <div className="phone" aria-label="Màn hình app ngân hàng (mô phỏng)">
      <div className="phone-bar"><span>FinGraph Bank</span><span aria-hidden="true">● ● ●</span></div>
      <Load q={q}>{(d) => <>
        <p className="hello">Xin chào{d.name ? `, ${d.name}` : ""}</p>
        <h2>Ưu đãi dành cho bạn</h2>
        {d.offers.length ? d.offers.map((o) => <OfferTile key={o.product} cid={cid} offer={o} me={me} />)
          : <p className="note">Hiện chưa có ưu đãi phù hợp với bạn.</p>}
        <small>Gợi ý dựa trên giao dịch và sản phẩm bạn đang dùng. Ẩn một ưu đãi thì ngân hàng không chào lại sản phẩm đó trong 60 ngày.</small>
      </>}</Load>
    </div>
  );
}

export function Offers() {
  const { cid } = useParams();
  const go = useNavigate();
  const q = useQuery({ queryKey: ["demo-clients"], queryFn: () => get<DemoClient[]>("/api/demo/clients") });
  const first = q.data?.[0]?.client_id;
  useEffect(() => { if (!cid && first) go(`/uu-dai/${first}`, { replace: true }); }, [cid, first, go]);
  return (
    <Page title="Ưu đãi cho bạn (demo)" lead="Mô phỏng màn hình app ngân hàng của khách: không phải đăng nhập của khách thật. Mỗi lần bấm được ghi là phản hồi kênh app.">
      <Load q={q}>{(list) => !list.length ? <Notice title="Chưa có khách mẫu">Đặt biến FINGRAPH_DEMO_CLIENTS trên máy chủ (ví dụ "2,19,25").</Notice> : (
        <div className="demo">
          <label>Xem như khách
            <select value={cid ?? ""} onChange={(e) => go(`/uu-dai/${e.target.value}`)}>
              {list.map((c) => <option key={c.client_id} value={c.client_id}>{c.name ? `${c.name} (KH ${c.client_id})` : `Khách ${c.client_id}`}</option>)}
            </select>
          </label>
          {cid && <Phone key={cid} cid={cid} />}
        </div>
      )}</Load>
    </Page>
  );
}
