import { useQuery } from "@tanstack/react-query";
import { Link } from "react-router-dom";
import { useMe } from "../app";
import { get, type Home } from "../api";
import { day, int } from "../format";
import { CustomerSearch, Load, Page, Stat } from "../ui";
import { recentCustomers } from "./customer";

const JOBS = [
  ["/chien-dich", "Lập danh sách chiến dịch", "Chọn khách cho một sản phẩm, ước tính kết quả, tải danh sách."],
  ["/tro-ly", "Hỏi trợ lý AI", "Trả lời từ dữ liệu bạn được xem, kèm nguồn."],
  ["/aml", "Rà soát trùng tên cấm vận", "Đối chiếu khách trùng tên với danh sách cấm vận."],
] as const;

export function HomePage() {
  const me = useMe(), recent = recentCustomers();
  const h = useQuery({ queryKey: ["home"], queryFn: () => get<Home>("/api/home") });
  return (
    <Page title="Trang chủ">
      <section className="hero"><h2>Bạn đang tư vấn cho khách nào?</h2><CustomerSearch autoFocus />
        {recent.length > 0 && <p>Vừa xem: {recent.map((c) => <Link key={c.id} to={`/khach/${c.id}/goi-y`}>{c.name}</Link>)}</p>}</section>
      <Load q={h} lines={2}>{(d) => !d.month ? null : <dl className="stats">
        <Stat label="Gợi ý của tháng" value={day(d.month)} /><Stat label="Khách đã chấm" value={int(d.clients)} />
        <Stat label="Gợi ý đã tạo" value={int(d.recommendations)} /><Stat label="Cập nhật ngày" value={day(d.published)} /></dl>}</Load>
      <section className="jobs">{JOBS.map(([to, t, s]) => <Link key={to} to={to}><b>{t}</b><span>{s}</span></Link>)}
        {me.can_approve && <Link to="/mo-hinh"><b>Duyệt mô hình</b><span>Xem báo cáo so sánh, duyệt hoặc quay về bản cũ.</span></Link>}</section>
    </Page>
  );
}
