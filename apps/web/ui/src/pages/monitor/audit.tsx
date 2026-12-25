// Nhật ký truy cập: ai đã làm gì, nhất là các thao tác ghi trên AWS.
import { useQuery } from "@tanstack/react-query";
import { Link, useSearchParams } from "react-router-dom";
import { get, type Audit as AuditT, type AuditRow } from "../../api";
import { int, when } from "../../format";
import { Load, Notice, Stat, Tag } from "../../ui";

const ACTION: Record<string, string> = {
  login: "Đăng nhập", sql: "Chạy SQL", campaign_export: "Xuất danh sách chiến dịch", assistant: "Hỏi trợ lý AI",
  feedback: "Phản hồi gợi ý", aml_alert_view: "Xem hồ sơ cảnh báo AML", mlops_approve: "Duyệt mô hình", mlops_rollback: "Quay lại mô hình cũ",
  ws_job_run: "Chạy job", ws_job_stop: "Dừng lần chạy", ws_job_pause: "Tạm dừng lịch job", ws_job_resume: "Tiếp tục lịch job",
  ws_streaming_start: "Bật streaming", ws_streaming_stop: "Tắt streaming", ws_aws_console: "Mở AWS Console",
};
const act = (a: string) => ACTION[a] ?? a;
const s = (v: unknown) => (v == null ? "" : String(v));

function Detail({ r }: { r: AuditRow }) {
  const d = r.detail;
  if (r.action === "sql") return <>{s(d.role)}: {s(d.sql).slice(0, 140)}</>;
  if (r.action === "campaign_export") return <>{s(d.product)}, {int(Number(d.rows ?? 0))} dòng</>;
  if (r.action === "feedback") return <>khách {s(d.client_id)} · {s(d.product)} · {s(d.event)}</>;
  if (r.action === "mlops_approve") return <>{s(d.candidate)} thay {s(d.replaces)}</>;
  if (r.action === "mlops_rollback") return <>về {s(d.version)}</>;
  if (r.action.startsWith("ws_job_") && d.job_id) return <>
    <Link to={`/jobs/${s(d.job_id)}${d.run_id ? `?run=${encodeURIComponent(s(d.run_id))}` : ""}`}>{s(d.job_id)}</Link>
    {d.run_id ? <> · lần chạy <code>{s(d.run_id)}</code></> : null}{d.dry_run ? " · chạy thử" : ""}{d.reason ? ` · lý do: ${s(d.reason)}` : ""}</>;
  if (r.action.startsWith("ws_streaming_")) return <>máy {s(d.instance)}</>;
  if (r.action === "ws_aws_console") return <>{d.destination ? <code>{s(d.destination).replace(/^https:\/\/[^/]+/, "").slice(0, 120)}</code> : "trang chủ Console"}</>;
  return <>{Object.entries(d).filter(([k]) => k !== "usage" && k !== "app").map(([k, v]) => `${k}=${typeof v === "object" ? JSON.stringify(v) : String(v)}`).join(" · ")}</>;
}

export function Audit() {
  const [sp, setSp] = useSearchParams();
  const days = Number(sp.get("days") ?? 7), who = sp.get("who") ?? "", action = sp.get("action") ?? "", only = sp.get("only") === "1";
  const set = (k: string, v: string) => setSp((p) => { const n = new URLSearchParams(p); if (v) n.set(k, v); else n.delete(k); return n; }, { replace: true });
  const q = useQuery({ queryKey: ["mon", "audit", days], queryFn: () => get<AuditT>(`/api/monitor/audit?days=${days}`) });
  return <Load q={q} lines={6}>{(d) => {
    const rows = d.rows.filter((r) => (!who || r.user === who) && (!only || r.sensitive) && (!action || (action === "ws" ? r.action.startsWith("ws_") : r.action === action)));
    const actions = [...new Set(d.rows.map((r) => r.action))].sort();
    const ws = d.rows.filter((r) => r.action.startsWith("ws_")).length;
    return <>
      <div className="filters">
        <label>Khoảng<select value={days} onChange={(e) => set("days", e.target.value === "7" ? "" : e.target.value)}>{[1, 7, 30].map((n) => <option key={n} value={n}>{n} ngày</option>)}</select></label>
        <label>Người<select value={who} onChange={(e) => set("who", e.target.value)}><option value="">Tất cả</option>{d.by_user.map((u) => <option key={u.user}>{u.user}</option>)}</select></label>
        <label>Việc<select value={action} onChange={(e) => set("action", e.target.value)}><option value="">Tất cả</option><option value="ws">Mọi thao tác trên AWS (Workspace)</option>
          {actions.map((a) => <option key={a} value={a}>{act(a)}</option>)}</select></label>
        <label className="check"><input type="checkbox" checked={only} onChange={(e) => set("only", e.target.checked ? "1" : "")} /> Chỉ việc nhạy cảm</label>
      </div>
      <dl className="stats">
        <Stat label="Sự kiện" value={int(d.total)} /><Stat label="Người dùng" value={int(d.people)} />
        <Stat label="Việc nhạy cảm" value={int(d.sensitive)} sub="SQL, xuất danh sách, duyệt mô hình, thao tác AWS" />
        <Stat label="Thao tác trên AWS" value={int(ws)} sub="chạy / dừng / tạm dừng job, bật tắt streaming, mở Console" />
      </dl>
      <section className="panel"><h2>Theo người dùng</h2>
        <div className="scroll"><table>
          <thead><tr><th>Người dùng</th><th className="num">Sự kiện</th><th className="num">Nhạy cảm</th><th>Việc đã làm</th><th>Lần cuối</th></tr></thead>
          <tbody>{d.by_user.map((u) => <tr key={u.user}><td><button type="button" className="link" onClick={() => set("who", u.user)}>{u.user}</button></td>
            <td className="num">{int(u.events)}</td><td className="num">{u.sensitive ? <Tag tone="warn">{int(u.sensitive)}</Tag> : 0}</td>
            <td>{Object.entries(u.actions).map(([a, n]) => `${act(a)} ${n}`).join(" · ")}</td><td>{when(u.last)}</td></tr>)}</tbody>
        </table></div></section>
      <section className="panel"><h2>Mới nhất{who ? ` của ${who}` : ""} ({rows.length} / {d.rows.length})</h2>
        {rows.length ? <div className="scroll tall"><table>
          <thead><tr><th>Lúc</th><th>Người</th><th>Việc</th><th>Chi tiết</th></tr></thead>
          <tbody>{rows.map((r, i) => <tr key={i}><td>{when(r.ts)}</td><td>{r.user}</td>
            <td>{r.sensitive ? <Tag tone="warn">{act(r.action)}</Tag> : act(r.action)}</td><td><small><Detail r={r} /></small></td></tr>)}</tbody>
        </table></div> : <Notice title="Không có sự kiện nào khớp bộ lọc trong khoảng này." />}
      </section>
    </>;
  }}</Load>;
}
