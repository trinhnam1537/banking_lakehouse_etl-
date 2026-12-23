// Gợi ý trên Santander: kết quả đánh giá offline của champion Santander (chưa phục vụ từng khách) và số liệu dữ liệu thật.
import { useQuery } from "@tanstack/react-query";
import { get, type Santander as S } from "../api";
import { compact, day, dec, int, pct, signed } from "../format";
import { Load, Notice, Page, Stat, Tag } from "../ui";

const month = (s: string) => day(s).slice(3);
const bar = (v: number | null | undefined, max: number) => <span className="bar"><i style={{ width: `${Math.min(100, ((v ?? 0) / (max || 1)) * 100)}%` }} /></span>;

export function Santander() {
  const q = useQuery({ queryKey: ["santander"], queryFn: () => get<S>("/api/santander"), staleTime: 30 * 60_000 });
  return (
    <Page title="Gợi ý trên Santander"
      lead="Cùng kiến trúc hệ gợi ý của ngân hàng, kiểm trên bộ dữ liệu ngân hàng thật Santander (Kaggle, 13,6 triệu dòng). Trang này là kết quả đánh giá; Santander chưa phục vụ gợi ý cho từng khách.">
      <Load q={q} lines={8}>{(d) => {
        const e = d.eval;
        if (!e) return <Notice tone="warn" title="Chưa có báo cáo đánh giá Santander trong bản app này" />;
        const champ = e.ranking.find((r) => r.champion), base = e.ranking.find((r) => r.key === e.baseline);
        const rnd = e.ranking.find((r) => r.key.startsWith("random"));
        const last = d.months.length ? d.months[d.months.length - 1] : null;
        const totalAdded = d.added.reduce((a, p) => a + (p.added ?? 0), 0);
        const top5 = d.added.slice(0, 5).reduce((a, p) => a + (p.added ?? 0), 0);
        const maxImp = Math.max(...e.importance.map((i) => i.share));
        const map3 = e.vs_baseline["map@3"];
        return <>
          <dl className="stats">
            <Stat label="Gợi ý đầu tiên đúng" value={pct(champ?.hit1)} sub={`ngẫu nhiên ${pct(e.random_hit1)}; phổ biến nhất ${pct(e.ranking.find((r) => r.key === "popularity")?.hit1)}`} />
            <Stat label="MAP@3" value={dec(champ?.map3, 3)} sub={base ? `kiểu Kaggle ${dec(base.map3, 3)}` : undefined} />
            <Stat label="Khách trong tập kiểm tra" value={int(e.n_test)} sub={`${int(e.buyers)} khách thêm sản phẩm ở tháng sau ${e.test_months.map(month).join(", ")}`} />
            <Stat label="Sản phẩm để chọn" value={dec(e.mean_eligible, 1)} sub="trung bình mỗi khách, trong 22 sản phẩm" />
          </dl>

          <section className="panel"><h2>So với các cách khác</h2>
            <div className="scroll"><table><thead><tr><th>Cách gợi ý</th><th className="num">Gợi ý đầu đúng</th><th className="num">MAP@3</th>
              <th className="num">Trúng trong 3 gợi ý</th><th className="num">MAP@7</th></tr></thead>
              <tbody>{e.ranking.filter((r) => r.key !== "v2 (xep theo raw, so sanh)").map((r) => <tr key={r.key}>
                <td>{r.champion ? <b>{r.model}</b> : r.model} {r.champion && <Tag tone="good">đang dùng</Tag>}<br /><small className="said">{r.note}</small></td>
                <td className="num">{pct(r.hit1)}</td><td className="num">{dec(r.map3, 3)}</td><td className="num">{pct(r.recall3)}</td><td className="num">{dec(r.map7, 3)}</td></tr>)}</tbody></table></div>
            <p className="note">Đo trên {int(e.buyers)} khách có thêm ít nhất một sản phẩm trong tháng kiểm tra; mô hình chỉ học từ các tháng trước đó.
              {map3?.diff != null && map3.lo != null && map3.hi != null && base && <> Mô hình của nhóm <b>thua cách làm kiểu Kaggle {dec(Math.abs(map3.diff), 4)} MAP@3</b> (khoảng tin cậy 95%: {signed(map3.lo)} đến {signed(map3.hi)}),
                đổi lại cho <b>xác suất mua đã hiệu chỉnh</b>: cần để chọn khách cho chiến dịch và tính giá trị kỳ vọng. Cách kiểu Kaggle chỉ cho biết "nếu khách mua thì mua gì".</>}
              {rnd && <> Ngẫu nhiên chỉ đúng {pct(rnd.hit1)}.</>}</p>
          </section>

          <div className="two">
            <section className="panel"><h2>Nhắm khách cho chiến dịch</h2>
              <table><thead><tr><th>Sản phẩm</th><th className="num">Liên hệ top 1%</th><th className="num">Mua thật</th><th className="num">Gấp ngẫu nhiên</th></tr></thead>
                <tbody>{e.campaign.map((c) => <tr key={c.code}><td>{c.label}</td><td className="num">{int(c.contacts)}</td><td className="num">{int(c.conversions)}</td>
                  <td className="num"><b>{dec(c.lift, 0)} lần</b></td></tr>)}</tbody></table>
              <p className="note">Liên hệ 1% khách có xác suất cao nhất, đếm số khách thật sự thêm sản phẩm đó tháng sau, so với chọn ngẫu nhiên cùng số khách.</p>
            </section>
            <section className="panel"><h2>Mô hình dựa vào gì</h2>
              <table><tbody>{e.importance.map((i) => <tr key={i.feature}><td>{i.feature}</td><td>{bar(i.share, maxImp)}</td><td className="num">{pct(i.share, 0)}</td></tr>)}</tbody></table>
              <p className="note">"Bỏ sản phẩm này từ bao lâu" chiếm phần lớn: nhiều lượt "mua" là <b>mở lại</b> sản phẩm cũ. Luật đơn giản "gợi ý lại thứ từng giữ" đã đúng {pct(e.ranking.find((r) => r.key === "repeat")?.hit1)}.
                Giới tính không đưa vào mô hình, chỉ dùng để đo chênh lệch giữa các nhóm.</p>
            </section>
          </div>

          <section className="panel"><h2>Từng sản phẩm</h2>
            <div className="scroll"><table><thead><tr><th>Sản phẩm</th><th className="num">Lượt thêm (kiểm tra)</th><th className="num">Phân biệt (AUC)</th>
              <th className="num">Top 1% gấp</th><th className="num">Sai số xác suất trước → sau hiệu chỉnh</th></tr></thead>
              <tbody>{e.products.map((p) => <tr key={p.code} className={p.reliable ? "" : "muted"}>
                <td>{p.label} <small className="said">{p.code}</small>{!p.reliable && <> <Tag tone="warn">quá ít lượt</Tag></>}</td>
                <td className="num">{int(p.positives)}</td><td className="num">{dec(p.auc, 3)}</td><td className="num">{p.reliable ? `${dec(p.lift1, 0)} lần` : "–"}</td>
                <td className="num">{pct(p.ece_before, 2)} → {pct(p.ece_after, 2)}</td></tr>)}</tbody></table></div>
            <p className="note">Sản phẩm dưới 10 lượt thêm trong tháng kiểm tra (gồm vay cá nhân, vay mua nhà) chưa đánh giá được. Vì vậy bài toán cho vay vẫn dùng dữ liệu core banking.</p>
          </section>

          <section className="panel"><h2>Dữ liệu thật trong lake</h2>
            {d.data_error ? <Notice tone="warn" title="Chưa đọc được bảng thống kê Santander">{d.data_error}</Notice> : <>
              <dl className="stats">
                <Stat label="Số tháng" value={int(d.months.length)} sub={d.months.length ? `${month(d.months[0].month)} – ${month(last!.month)}` : undefined} />
                <Stat label="Khách tháng cuối" value={compact(last?.clients ?? 0)} />
                <Stat label="Lượt thêm sản phẩm" value={compact(totalAdded)} sub={`5 sản phẩm đầu chiếm ${pct(totalAdded ? top5 / totalAdded : null, 0)}`} />
              </dl>
              <div className="two">
                <div className="scroll"><table><thead><tr><th>Tháng</th><th className="num">Khách</th><th className="num">Khách thêm sản phẩm</th><th className="num">Tỉ lệ</th></tr></thead>
                  <tbody>{d.months.map((m) => <tr key={m.month}><td>{month(m.month)}</td><td className="num">{int(m.clients)}</td><td className="num">{int(m.buyers)}</td>
                    <td className="num">{pct(m.clients && m.buyers != null ? m.buyers / m.clients : null)}</td></tr>)}</tbody></table></div>
                <div className="scroll"><table><thead><tr><th>Sản phẩm được thêm nhiều nhất</th><th className="num">Lượt</th></tr></thead>
                  <tbody>{d.added.slice(0, 10).map((p) => <tr key={p.code}><td>{p.label}</td><td className="num">{int(p.added)}</td></tr>)}</tbody></table></div>
              </div>
              <p className="note">Đọc từ <code>track_a_pretrain.uc2_next_product_santander_stats</code> (Athena) bằng quyền của bạn. Mỗi tháng chỉ vài phần trăm khách thêm sản phẩm.</p>
            </>}
          </section>
          <p className="note">Mô hình <code>{e.model_version}</code>. Chi tiết: tài liệu RECSYS-SANTANDER mục 6.</p>
        </>;
      }}</Load>
    </Page>
  );
}
