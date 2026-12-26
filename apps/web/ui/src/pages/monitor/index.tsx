// Giám sát nền tảng: mỗi tab trả lời một câu hỏi vận hành, thao tác (chạy lại, dừng, tạm dừng lịch) ngay tại chỗ.
// Danh mục job, log và cấu hình đầy đủ nằm ở Workspace > Job; hai trang link qua lại.
import { useQueryClient } from "@tanstack/react-query";
import { useSyncExternalStore } from "react";
import { NavLink, useParams } from "react-router-dom";
import { when } from "../../format";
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

// Khoá React Query của từng tab (API trả `as_of`: số liệu có thể là bản cũ trong cache, bản mới đang làm ở nền)
const AS_OF: Record<string, string> = { "": "overview", "lan-chay": "runs", "do-tuoi": "fresh", streaming: "stream", "chi-phi": "cost", spark: "spark" };

function AsOf({ tab }: { tab: string }) {
  const qc = useQueryClient();
  const k = AS_OF[tab];
  const at = useSyncExternalStore(
    (cb) => qc.getQueryCache().subscribe(cb),
    () => (k ? qc.getQueriesData<{ as_of?: string }>({ queryKey: ["mon", k] }).map(([, d]) => d?.as_of ?? "").sort().pop() || null : null),
  );
  if (!at) return null;
  const min = Math.max(0, Math.round((Date.now() - new Date(at).getTime()) / 60_000));
  return <small className="as-of" title="Số liệu giữ trong cache; khi hết hạn trang hiện bản cũ ngay và lấy bản mới ở nền">Số liệu lúc {when(at)}{min >= 1 ? ` · ${min} phút trước` : ""}</small>;
}

export function Monitor() {
  const { tab = "" } = useParams();
  const cur = TABS.find((t) => t[0] === tab) ?? TABS[0];
  const Body = cur[3];
  return (
    <Page title="Giám sát nền tảng" lead={cur[2]}>
      <nav className="tabs" aria-label="Phần giám sát">{TABS.map(([to, label]) => <NavLink key={to} to={`/giam-sat${to ? `/${to}` : ""}`} end>{label}</NavLink>)}</nav>
      <AsOf tab={tab} />
      <ConsoleProvider><Body /></ConsoleProvider>
    </Page>
  );
}
