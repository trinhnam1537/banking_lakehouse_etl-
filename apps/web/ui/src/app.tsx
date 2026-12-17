import { useQuery } from "@tanstack/react-query";
import { createContext, useContext, useEffect, useState, useSyncExternalStore } from "react";
import { NavLink, Navigate, Route, Routes, useLocation } from "react-router-dom";
import { ApiError, get, post, type Me } from "./api";
import * as P from "./pending";
import { CustomerSearch, Notice, Wait } from "./ui";
import { AlertCase, Alerts, Compliance } from "./pages/aml";
import { Assistant } from "./pages/assistant";
import { Campaign } from "./pages/campaign";
import { CustomerPage } from "./pages/customer";
import { HomePage } from "./pages/home";
import { Models } from "./pages/models";
import { Offers } from "./pages/offers";
import { Fraud, Sanctions } from "./pages/risk";

const MeCtx = createContext<Me>(null!);
export const useMe = () => useContext(MeCtx);

const NAV = [
  { group: "Khách hàng", items: [["/", "Trang chủ"], ["/khach", "Tư vấn khách"], ["/tro-ly", "Trợ lý AI"]] },
  { group: "Marketing", items: [["/chien-dich", "Chiến dịch"], ["/mo-hinh", "Vòng đời mô hình"]] },
  { group: "Rủi ro", items: [["/tuan-thu", "Tổng quan tuân thủ"], ["/canh-bao", "Cảnh báo rửa tiền"], ["/aml", "Trùng tên cấm vận"], ["/gian-lan", "Gian lận thẻ"]] },
  { group: "Kênh số (demo)", items: [["/uu-dai", "Ưu đãi cho bạn"]] },
] as const;

function SignIn({ why }: { why: string }) {
  const failed = new URLSearchParams(location.search).get("login") === "failed";
  return (
    <main className="signin"><div>
      <img src={new URL("./icon.svg", import.meta.url).href} alt="" width="44" height="44" /><h1>FinGraph</h1><p>Cổng dữ liệu cho nhân viên ngân hàng.</p>
      {why === "no_group" ? <Notice tone="warn" title="Tài khoản chưa được cấp quyền">Hãy liên hệ quản trị hệ thống để được thêm vào nhóm.</Notice>
        : why === "expired" ? <Notice title="Phiên đăng nhập đã hết hạn" />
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
        <nav className={menu ? "open" : ""} aria-label="Chính">
          <div className="brand"><img src={new URL("./icon.svg", import.meta.url).href} alt="" width="28" height="28" />FinGraph</div>
          {NAV.map((g) => <div key={g.group} className="group"><h2>{g.group}</h2>{g.items.map(([to, label]) => <NavLink key={to} to={to} end={to === "/"}>{label}</NavLink>)}</div>)}
          <footer>
            <b title={u.name}>{u.name}</b><span>{u.data_platform ? "Nhóm data-platform" : "Nhân viên"}</span>
            {u.signed_in ? <button type="button" className="link" onClick={logout}>Đăng xuất</button> : <span>Cổng nội bộ, chưa đăng nhập</span>}
            <small>Dữ liệu cá nhân được che ở tầng dữ liệu. Bản {u.release || "máy cá nhân"}</small>
          </footer>
        </nav>
        <div className="main">
          <div className="topbar"><button type="button" className="burger" aria-label="Mở menu" aria-expanded={menu} onClick={() => setMenu(!menu)}>☰</button>
            {pathname !== "/" && !pathname.startsWith("/uu-dai") && <CustomerSearch tab={pathname.endsWith("/ho-so") ? "ho-so" : "goi-y"} />}</div>
          <main id="noi-dung">
            <PendingBar />
            <Routes>
              <Route path="/" element={<HomePage />} />
              <Route path="/khach" element={<CustomerPage />} />
              <Route path="/khach/:cid" element={<Navigate to="goi-y" replace />} />
              <Route path="/khach/:cid/:tab" element={<CustomerPage />} />
              <Route path="/tro-ly" element={<Assistant />} />
              <Route path="/mo-hinh" element={<Models />} />
              <Route path="/mo-hinh/:runId" element={<Models />} />
              <Route path="/chien-dich" element={<Campaign />} />
              <Route path="/tuan-thu" element={<Compliance />} />
              <Route path="/canh-bao" element={<Alerts />} />
              <Route path="/canh-bao/:id" element={<AlertCase />} />
              <Route path="/aml" element={<Sanctions />} />
              <Route path="/gian-lan" element={<Fraud />} />
              <Route path="/uu-dai" element={<Offers />} />
              <Route path="/uu-dai/:cid" element={<Offers />} />
              <Route path="*" element={<Navigate to="/" replace />} />
            </Routes>
          </main>
        </div>
      </div>
    </MeCtx.Provider>
  );
}
