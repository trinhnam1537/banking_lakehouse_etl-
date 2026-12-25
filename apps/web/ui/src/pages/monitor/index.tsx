// Giám sát nền tảng: mỗi tab trả lời một câu hỏi vận hành, thao tác (chạy lại, dừng, tạm dừng lịch) ngay tại chỗ.
// Danh mục job, log và cấu hình đầy đủ nằm ở Workspace > Job; hai trang link qua lại.
import { NavLink, useParams } from "react-router-dom";
import { Page } from "../../ui";
import { Audit } from "./audit";
import { ConsoleProvider } from "./common";
import { Cost } from "./cost";
import { Freshness } from "./freshness";
import { Overview } from "./overview";
import { Runs } from "./runs";
import { Spark } from "./spark";
import { Streaming } from "./streaming";

export const TABS = [
  ["", "Tổng quan", "Hệ thống có ổn không, có gì cần xử lý ngay?", Overview],
  ["lan-chay", "Lần chạy", "Job nào lỗi, vì sao, chạy lại thế nào?", Runs],
  ["do-tuoi", "Độ tươi dữ liệu", "Dataset nào cũ quá ngưỡng, silver nào kẹt backlog, bảng nào cần bảo trì?", Freshness],
  ["streaming", "Streaming", "Luồng thẻ có chảy không, chậm ở đâu?", Streaming],
  ["chi-phi", "Chi phí", "Tiền đi đâu, cái gì nên tắt?", Cost],
  ["spark", "Hiệu năng Spark", "Job nào chậm dần, cấp máy thừa hay thiếu?", Spark],
  ["nhat-ky", "Nhật ký truy cập", "Ai đã làm gì, nhất là các thao tác ghi trên AWS?", Audit],
] as const;

export function Monitor() {
  const { tab = "" } = useParams();
  const cur = TABS.find((t) => t[0] === tab) ?? TABS[0];
  const Body = cur[3];
  return (
    <Page title="Giám sát nền tảng" lead={cur[2]}>
      <nav className="tabs" aria-label="Phần giám sát">{TABS.map(([to, label]) => <NavLink key={to} to={`/giam-sat${to ? `/${to}` : ""}`} end>{label}</NavLink>)}</nav>
      <ConsoleProvider><Body /></ConsoleProvider>
    </Page>
  );
}
