import { useQuery } from "@tanstack/react-query";
import { type ComponentType, createContext, lazy, Suspense, useContext, useEffect, useState, useSyncExternalStore } from "react";
import { NavLink, Navigate, Route, Routes, useLocation } from "react-router-dom";
import { ApiError, get, post, type Me, type Mode } from "./api";
import * as P from "./pending";
import { CustomerSearch, Notice, Wait } from "./ui";

// Mỗi trang một file JS, tải khi mở: khách hàng không phải tải mã đồ thị, SQL, giám sát của nhân viên.
const page = <M,>(load: () => Promise<M>, name: keyof M) =>
  lazy(() => load().then((m) => ({ default: m[name] as unknown as ComponentType })));
const AlertCase = page(() => import("./pages/aml"), "AlertCase");
const Alerts = page(() => import("./pages/aml"), "Alerts");
const Assistant = page(() => import("./pages/assistant"), "Assistant");
const LineagePage = page(() => import("./pages/lineage-page"), "LineagePage");
const HelpAssistant = page(() => import("./pages/assistant"), "HelpAssistant");
const Campaign = page(() => import("./pages/campaign"), "Campaign");
const CustomerPage = page(() => import("./pages/customer"), "CustomerPage");
const DataPage = page(() => import("./pages/data"), "DataPage");
const ReportsPage = page(() => import("./pages/reports"), "ReportsPage");
const TablePage = page(() => import("./pages/table"), "TablePage");
const HomePage = page(() => import("./pages/home"), "HomePage");
const MyAccountPage = page(() => import("./pages/mine"), "MyAccountPage");
const MyOffersPage = page(() => import("./pages/mine"), "MyOffersPage");
const Models = page(() => import("./pages/models"), "Models");
const Monitor = page(() => import("./pages/monitor"), "Monitor");
const Offers = page(() => import("./pages/offers"), "Offers");
const Fraud = page(() => import("./pages/risk"), "Fraud");
const Sanctions = page(() => import("./pages/risk"), "Sanctions");
const Santander = page(() => import("./pages/santander"), "Santander");
const Jobs = page(() => import("./pages/workspace"), "Jobs");
const JobPage = page(() => import("./pages/workspace"), "JobPage");
const Entries = page(() => import("./pages/workspace"), "Entries");
const Streaming = page(() => import("./pages/workspace"), "Streaming");
const Access = page(() => import("./pages/workspace"), "Access");
const StreamJobPage = page(() => import("./pages/stream-job"), "StreamJobPage");

const MeCtx = createContext<Me>(null!);
export const useMe = () => useContext(MeCtx);

type Group = { group: string; items: (readonly [string, string])[] };
const STAFF: Group[] = [
  { group: "Khách hàng", items: [["/", "Trang chủ"], ["/khach", "Tư vấn khách"], ["/tro-ly", "Trợ lý dữ liệu"]] },
  { group: "Marketing", items: [["/chien-dich", "Chiến dịch"], ["/mo-hinh", "Vòng đời mô hình"], ["/santander", "Gợi ý trên Santander"]] },
  { group: "Rủi ro", items: [["/canh-bao", "Cảnh báo rửa tiền"], ["/aml", "Trùng tên cấm vận"], ["/gian-lan", "Gian lận thẻ"]] },
  { group: "Phân tích", items: [["/du-lieu", "Dữ liệu (danh mục, SQL)"]] },
  { group: "Kênh số (demo)", items: [["/uu-dai", "Ưu đãi cho bạn"]] },
  { group: "Hỗ trợ", items: [["/huong-dan", "Trợ lý sử dụng"]] },
];
const PLATFORM: Group[] = [{ group: "Workspace", items: [["/tro-ly", "Trợ lý dữ liệu"], ["/jobs", "Job & luồng chạy"], ["/entries", "Entry cấu hình"], ["/streaming", "Streaming"], ["/aws", "Truy cập AWS"]] },
  { group: "Nền tảng dữ liệu", items: [["/giam-sat", "Giám sát"], ["/du-lieu", "Dữ liệu (danh mục, SQL)"], ["/du-lieu/dong-du-lieu", "Dòng dữ liệu"], ["/mo-hinh", "Vòng đời mô hình"], ["/bao-cao", "Báo cáo"]] },
  ...STAFF.map((g) => ({ ...g, items: g.items.filter(([to]) => !["/du-lieu", "/mo-hinh", "/tro-ly"].includes(to)) })).filter((g) => g.items.length)];
const CUSTOMER: Group[] = [{ group: "Ngân hàng của tôi", items: [["/", "Tài khoản của tôi"], ["/uu-dai", "Ưu đãi cho bạn"]] }];
export const navFor = (m: Mode): Group[] => (m === "platform" ? PLATFORM : m === "customer" ? CUSTOMER : STAFF);
const MODE_VI: Record<Mode, string> = { platform: "Nhóm data-platform", staff: "Nhân viên", customer: "Khách hàng" };

function SignIn({ why }: { why: string }) {
  const failed = new URLSearchParams(location.search).get("login") === "failed";
  return (
    <main className="signin"><div>
      <img src={new URL("./icon.svg", import.meta.url).href} alt="" width="44" height="44" /><h1>FinGraph</h1><p>Cổng dữ liệu cho nhân viên ngân hàng.</p>
      {why === "no_group" ? <Notice tone="warn" title="Tài khoản chưa được cấp quyền">Hãy liên hệ quản trị hệ thống để được thêm vào nhóm.</Notice>
        : why === "expired" ? <Notice title="Phiên đăng nhập đã hết hạn" />
        : why === "disabled" ? <Notice tone="warn" title="Tài khoản đã bị khoá">Hãy liên hệ quản trị hệ thống.</Notice>
        : failed ? <Notice tone="warn" title="Chưa đăng nhập được">Hãy thử lại từ nút bên dưới.</Notice> : null}
      <a className="button primary" href="/auth/login">Đăng nhập</a>
      <small>Dùng tài khoản nội bộ và mã xác thực trên điện thoại. Chưa có tài khoản: liên hệ quản trị hệ thống.</small>
    </div></main>
  );
}

function PendingBar() {
  const items = useSyncExternalStore(P.subscribe, P.snapshot);
  const [busy, setBusy] = useState(false);
  const send = async () => { setBusy(true); await P.flush(); setBusy(false); };
  useEffect(() => {
    void P.flush();
    const t = setInterval(() => void P.flush(), 60_000), on = () => void P.flush();
    window.addEventListener("online", on);
    return () => { clearInterval(t); window.removeEventListener("online", on); };
  }, []);
  const shown = items.filter((i) => i.event !== "impression").length;
  return shown ? <Notice tone="warn" title={`${shown} phản hồi chưa gửi được.`}>Trình duyệt đang giữ và tự gửi lại mỗi phút. <button type="button" className="link" disabled={busy} onClick={send}>Gửi ngay</button></Notice> : null;
}

export function App() {
  const me = useQuery({ queryKey: ["me"], queryFn: () => get<Me>("/api/me"), retry: (n, e) => n < 2 && !(e instanceof ApiError && e.status < 502) });
  const [menu, setMenu] = useState(false);
  const { pathname } = useLocation();
  useEffect(() => { setMenu(false); window.scrollTo(0, 0); }, [pathname]);
  useEffect(() => { if (me.data) P.init(me.data.id); }, [me.data?.id]);
  if (me.isError && me.error instanceof ApiError && me.error.status === 401) return <SignIn why={me.error.message} />;
  if (me.isError) return <main className="signin"><div><h1>FinGraph</h1><Notice tone="bad" title={me.error.message} /><button type="button" onClick={() => me.refetch()}>Thử lại</button></div></main>;
  if (!me.data) return <main className="signin"><div><h1>FinGraph</h1><Wait lines={2} /></div></main>;
  const u = me.data;
  const logout = async () => { location.href = (await post<{ url: string }>("/api/logout")).url; };
  return (
    <MeCtx.Provider value={u}>
      <div className="shell">
        <a className="skip" href="#noi-dung">Tới nội dung</a>
        <nav className={menu ? "side open" : "side"} aria-label="Chính">
          <div className="brand"><img src={new URL("./icon.svg", import.meta.url).href} alt="" width="28" height="28" />FinGraph</div>
          {navFor(u.mode).map((g) => <div key={g.group} className="group"><h2>{g.group}</h2>{g.items.map(([to, label]) => <NavLink key={to} to={to} end={to === "/" || to === "/du-lieu"}>{label}</NavLink>)}</div>)}
          <footer>
            <b title={u.name}>{u.name}</b><span>{MODE_VI[u.mode]}{u.mode === "customer" && u.client_id ? ` · KH ${u.client_id}` : ""}</span>
            {u.signed_in ? <button type="button" className="link" onClick={logout}>Đăng xuất</button> : <span>Cổng nội bộ, chưa đăng nhập</span>}
            <small>{u.mode === "customer" ? "Bạn chỉ thấy dữ liệu của chính mình." : "Dữ liệu cá nhân được che ở tầng dữ liệu."} Bản {u.release || "máy cá nhân"}</small>
          </footer>
        </nav>
        <div className="main">
          <div className="topbar"><button type="button" className="burger" aria-label="Mở menu" aria-expanded={menu} onClick={() => setMenu(!menu)}>☰</button>
            {u.mode !== "customer" && pathname !== "/" && !/^\/(uu-dai|du-lieu|giam-sat|santander|jobs|entries|streaming|aws|huong-dan)/.test(pathname) && <CustomerSearch tab={pathname.endsWith("/ho-so") ? "ho-so" : "goi-y"} />}</div>
          <main id="noi-dung">
            <PendingBar />
            <Suspense fallback={<Wait lines={4} />}>
            {u.mode === "customer" ? <Routes>
              <Route path="/" element={<MyAccountPage />} />
              <Route path="/uu-dai" element={<MyOffersPage />} />
              <Route path="*" element={<Navigate to="/" replace />} />
            </Routes> : <Routes>
              <Route path="/" element={<HomePage />} />
              <Route path="/du-lieu" element={<DataPage />} />
              <Route path="/bao-cao" element={<ReportsPage />} />
              <Route path="/du-lieu/bang/:db/:table" element={<TablePage />} />
              {u.mode === "platform" && <Route path="/du-lieu/dong-du-lieu" element={<LineagePage />} />}
              {u.mode === "platform" && <Route path="/giam-sat" element={<Monitor />} />}
              {u.mode === "platform" && <Route path="/giam-sat/:tab" element={<Monitor />} />}
              {u.mode === "platform" && <Route path="/jobs" element={<Jobs />} />}
              {u.mode === "platform" && <Route path="/jobs/:id" element={<JobPage />} />}
              {u.mode === "platform" && <Route path="/entries" element={<Entries />} />}
              {u.mode === "platform" && <Route path="/streaming" element={<Streaming />} />}
              {u.mode === "platform" && <Route path="/streaming/:job" element={<StreamJobPage />} />}
              {u.mode === "platform" && <Route path="/aws" element={<Access />} />}
              <Route path="/khach" element={<CustomerPage />} />
              <Route path="/khach/:cid" element={<Navigate to="goi-y" replace />} />
              <Route path="/khach/:cid/:tab" element={<CustomerPage />} />
              <Route path="/tro-ly" element={<Assistant />} />
              <Route path="/huong-dan" element={<HelpAssistant />} />
              <Route path="/mo-hinh" element={<Models />} />
              <Route path="/mo-hinh/:runId" element={<Models />} />
              <Route path="/chien-dich" element={<Campaign />} />
              <Route path="/santander" element={<Santander />} />
              <Route path="/canh-bao" element={<Alerts />} />
              <Route path="/canh-bao/:id" element={<AlertCase />} />
              <Route path="/aml" element={<Sanctions />} />
              <Route path="/gian-lan" element={<Fraud />} />
              <Route path="/uu-dai" element={<Offers />} />
              <Route path="/uu-dai/:cid" element={<Offers />} />
              <Route path="*" element={<Navigate to="/" replace />} />
            </Routes>}
            </Suspense>
          </main>
        </div>
      </div>
    </MeCtx.Provider>
  );
}
