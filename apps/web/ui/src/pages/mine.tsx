// Chế độ khách: chỉ dữ liệu của chính người đăng nhập. Mã khách lấy từ tài khoản ở máy chủ, không truyền từ trình duyệt;
// dữ liệu tài khoản chạy bằng role của khách nên Lake Formation lọc dòng thêm một lớp.
import { useQuery } from "@tanstack/react-query";
import { useMe } from "../app";
import { get, type MyAccount } from "../api";
import { Chart } from "../charts";
import { day, dec, int } from "../format";
import { Load, Notice, Page } from "../ui";
import { Phone } from "./offers";

const money = (v: string | number | null | undefined) => (v == null || v === "" ? "–" : `${dec(+v, 0)} CZK`);

export function MyAccountPage() {
  const q = useQuery({ queryKey: ["my-account"], queryFn: () => get<MyAccount>("/api/my/account") });
  return (
    <Page title="Tài khoản của tôi" lead="Bạn chỉ thấy dữ liệu của chính mình.">
      <Load q={q} lines={6}>{(d) => <>
        <section className="panel"><h2>Tài khoản</h2>
          {d.accounts.length ? <table><thead><tr><th>Số tài khoản</th><th>Mở ngày</th><th>Sao kê</th></tr></thead>
            <tbody>{d.accounts.map((a) => <tr key={a.account_id}><td>{a.account_id}</td><td>{day(a.opened_date)}</td><td>{a.statement_frequency}</td></tr>)}</tbody></table>
            : <Notice title="Chưa có tài khoản" />}
        </section>
        {d.balance.length > 0 && <section className="panel">
          <Chart title="Số dư cuối tháng" rows={d.balance} x="month" kind="line" fmt={(v) => money(v)} axis={(v) => dec(v / 1000, 0) + "k"}
            xLabel={(x) => x.slice(5, 7) + "/" + x.slice(2, 4)} series={[{ key: "end_balance", label: "Số dư", color: "var(--s1)" }]} />
        </section>}
        <section className="panel"><h2>50 giao dịch gần nhất</h2>
          <div className="scroll tall"><table><thead><tr><th>Ngày</th><th>Loại</th><th className="num">Số tiền</th><th className="num">Số dư sau</th><th>Nội dung</th></tr></thead>
            <tbody>{d.transactions.map((t, i) => <tr key={i}><td>{day(t.trans_date)}</td><td>{t.direction === "CREDIT" ? "Tiền vào" : "Tiền ra"}<small>{t.operation_type}</small></td>
              <td className="num">{money(t.amount)}</td><td className="num">{money(t.balance_after)}</td><td>{t.purpose || "–"}</td></tr>)}</tbody></table></div>
        </section>
        {d.loans.length > 0 && <section className="panel"><h2>Khoản vay</h2>
          <table><thead><tr><th>Ngày giải ngân</th><th className="num">Số tiền</th><th className="num">Kỳ hạn</th><th className="num">Trả mỗi tháng</th><th>Tình trạng</th></tr></thead>
            <tbody>{d.loans.map((l) => <tr key={l.loan_id}><td>{day(l.granted_date)}</td><td className="num">{money(l.amount)}</td>
              <td className="num">{int(+l.duration_months)} tháng</td><td className="num">{money(l.monthly_payment)}</td><td>{l.loan_status}</td></tr>)}</tbody></table>
        </section>}
      </>}</Load>
    </Page>
  );
}

export function MyOffersPage() {
  const me = useMe();
  return (
    <Page title="Ưu đãi cho bạn" lead="Gợi ý dựa trên giao dịch và sản phẩm bạn đang dùng. Dữ liệu không chia sẻ cho bên thứ ba.">
      <div className="demo"><Phone cid={me.client_id ?? ""} me /></div>
    </Page>
  );
}
