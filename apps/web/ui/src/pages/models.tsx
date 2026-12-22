import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { useState, type ReactNode } from "react";
import { Link, useParams } from "react-router-dom";
import { useMe } from "../app";
import { get, post, type Online, type Overview, type Reports, type Run } from "../api";
import { day, dec, int, pct, signed, when } from "../format";
import { Md } from "../md";
import { Confirm, Load, Notice, Page, Stat, Tag } from "../ui";

type Tone = "good" | "warn" | "bad" | "plain";
const TONE: Record<string, Tone> = { cho_duyet: "warn", da_duyet: "good", loi_du_lieu: "bad" };
const EXEC: Record<string, [string, Tone]> = {
  RUNNING: ["Đang chạy", "warn"], SUCCEEDED: ["Xong", "good"], FAILED: ["Lỗi", "bad"], TIMED_OUT: ["Quá giờ", "bad"], ABORTED: ["Đã dừng", "bad"],
};
const KIND: Record<string, string> = { weekly: "Vòng hằng tuần", approve: "Duyệt mô hình", rollback: "Quay về bản cũ" };
const kind = (name: string) => KIND[name.split("-")[0]] ?? name;

type Ask = { title: string; action: string; path: string; body: ReactNode };

function Compare({ r }: { r: Run }) {
  return (
    <dl className="checks">
      {r.map3 && <div><dt>Chênh lệch MAP@3 so với bản đang dùng</dt>
        <dd>{signed(r.map3.diff)} <small>khoảng tin cậy 95%: {signed(r.map3.low)} đến {signed(r.map3.high)}</small></dd></div>}
      {r.checks.map((c) => <div key={c.key}><dt>{c.label}</dt><dd><Tag tone={c.ok ? "good" : "bad"}>{c.ok ? "✓ Đạt" : "✕ Không đạt"}</Tag></dd></div>)}
    </dl>
  );
}

function RunDetail({ id, onAsk, busy }: { id: string; onAsk: (a: Ask) => void; busy: boolean }) {
  const me = useMe();
  const q = useQuery({ queryKey: ["run", id], queryFn: () => get<Run>(`/api/mlops/runs/${encodeURIComponent(id)}`), staleTime: 15_000 });
  const approve = (r: Run) => onAsk({
    title: "Duyệt mô hình mới?", action: "Duyệt và đưa vào dùng", path: `/api/mlops/runs/${encodeURIComponent(id)}/approve`,
    body: <p><b>{r.candidate}</b> sẽ thay <b>{r.champion}</b>. Hệ thống chấm lại toàn bộ khách và đổi gợi ý trên mọi màn hình. Tên bạn được ghi vào nhật ký.</p>,
  });
  return (
    <section className="panel">
      <p><Link to="/mo-hinh">← Tất cả vòng chạy</Link></p>
      <Load q={q}>{(r) => <>
        <h2>{r.run_id} <Tag tone={TONE[r.status]}>{r.status_label}</Tag></h2>
        {r.data.errors.length > 0 && <Notice tone="bad" title="Dữ liệu không đạt, giữ gợi ý cũ">{r.data.errors.join("; ")}</Notice>}
        <dl className="stats">
          {r.data.month && <Stat label="Tháng dữ liệu" value={day(r.data.month.slice(0, 7))} sub={`${int(r.data.clients)} khách, tháng trước ${int(r.data.prev_clients)}`} />}
          {r.champion && <Stat label="Bản đang dùng lúc so sánh" value={r.champion} />}
          {r.candidate && <Stat label="Ứng viên" value={r.candidate} />}
          {r.version && <Stat label="Quay về" value={r.version} />}
          {r.by && <Stat label="Người quyết định" value={r.by} />}
        </dl>
        {r.candidate && <Compare r={r} />}
        {r.status === "cho_duyet" && (!r.ready
          ? <Notice tone="warn" title="Không duyệt được nữa">Mô hình đang dùng đã đổi sau khi so sánh. Cần huấn luyện và so sánh lại.</Notice>
          : me.can_approve
            ? <div className="actions"><button type="button" className="primary" disabled={busy} onClick={() => approve(r)}>Duyệt mô hình này</button>
              {busy && <span className="said">Đang có vòng khác chạy.</span>}</div>
            : <Notice title="Đang chờ người duyệt">Chỉ nhóm data-platform đã đăng nhập mới duyệt được.</Notice>)}
        {r.report ? <><h3>Báo cáo so sánh</h3><Md text={r.report.replace(/^\s*# .*\s+/, "")} /></>
          : !r.candidate && <p className="note">Vòng này không huấn luyện nên không có báo cáo.</p>}
      </>}</Load>
    </section>
  );
}

function OnlineResult() {
  const q = useQuery({ queryKey: ["online"], queryFn: () => get<Online>("/api/mlops/online") });
  const verdict = (o: Online) => !o.test ? "Cần ít nhất 100 khách mỗi nhóm mới so sánh được hai cách xếp hạng."
    : !o.test.split_ok ? "Chia nhóm bị lệch: không đọc kết quả so sánh."
    : `Khách đồng ý: theo độ phổ biến ${pct(o.test.control, 2)}, theo mô hình ${pct(o.test.treatment, 2)} (p = ${dec(o.test.p_value, 3)}).`;
  return (
    <section className="panel"><h2>Phản hồi của khách</h2>
      <Load q={q}>{(o) => !o.rows.length
        ? <p className="note">Chưa có phản hồi nào trong kho dữ liệu. Phản hồi mới xuất hiện sau lần nạp dữ liệu kế tiếp.</p> : <>
          <div className="scroll"><table>
            <thead><tr><th>Cách xếp hạng</th><th>Sản phẩm</th><th className="num">Hiển thị</th><th className="num">Đã giới thiệu</th><th className="num">Đồng ý</th><th className="num">Từ chối</th></tr></thead>
            <tbody>{o.rows.map((r, i) => <tr key={i}><td>{r.variant}</td><td>{r.product}</td><td className="num">{int(r.impression)}</td><td className="num">{int(r.click)}</td><td className="num">{int(r.accept)}</td><td className="num">{int(r.dismiss)}</td></tr>)}</tbody>
          </table></div>
          <p className="note">{verdict(o)} Phản hồi mới xuất hiện sau lần nạp dữ liệu kế tiếp.</p></>}</Load>
    </section>
  );
}

/** Báo cáo của bản đang phục vụ, đi kèm bản phát hành của app (như trang Giám sát gợi ý của portal). */
function ServingReports() {
  const q = useQuery({ queryKey: ["mlops-reports"], queryFn: () => get<Reports>("/api/mlops/reports"), staleTime: Infinity });
  const parts: [string, string | null | undefined][] = [["Báo cáo đánh giá mô hình", q.data?.offline], ["Báo cáo độ lệch dữ liệu", q.data?.drift]];
  if (q.isSuccess && !parts.some(([, t]) => t)) return null;
  return (
    <section className="panel"><h2>Đánh giá và độ lệch của bản đang phục vụ</h2>
      <Load q={q}>{() => <>{parts.filter(([, t]) => t).map(([title, t]) =>
        <details key={title} className="report"><summary>{title}</summary><Md text={t!.replace(/^\s*# .*\s+/, "")} /></details>)}
        <p className="note">Báo cáo đi kèm bản phát hành của app. Báo cáo của từng vòng huấn luyện mới nằm ở danh sách vòng chạy phía trên.</p></>}</Load>
    </section>
  );
}

function Everything({ o, busy, onAsk }: { o: Overview; busy: boolean; onAsk: (a: Ask) => void }) {
  const me = useMe();
  const back = (version: string) => onAsk({
    title: "Quay về bản cũ?", action: "Quay về bản này", path: `/api/mlops/versions/${encodeURIComponent(version)}/rollback`,
    body: <p><b>{version}</b> sẽ thay <b>{o.champion}</b> mà không qua so sánh mới. Dùng khi bản đang chạy có vấn đề. Hệ thống chấm lại toàn bộ khách. Tên bạn được ghi vào nhật ký.</p>,
  });
  return (
    <>
      {o.pending.map((r) => <Notice key={r.run_id} tone="warn" title={`Có mô hình chờ duyệt: ${r.candidate}`}>
        <Link to={`/mo-hinh/${r.run_id}`}>Xem báo cáo{me.can_approve ? " và duyệt" : ""}</Link></Notice>)}
      <section className="panel"><h2>Vòng chạy gần đây</h2>
        {!o.runs.length ? <p className="note">Chưa có vòng chạy nào.</p> : <div className="scroll"><table>
          <thead><tr><th>Vòng</th><th>Kết quả</th><th>Ứng viên</th><th className="num">MAP@3 so với bản đang dùng</th><th>Cập nhật</th></tr></thead>
          <tbody>{o.runs.map((r) => <tr key={r.run_id}><td><Link to={`/mo-hinh/${r.run_id}`}>{r.run_id}</Link></td><td><Tag tone={TONE[r.status]}>{r.status_label}</Tag></td>
            <td>{r.candidate ?? r.version ?? "–"}</td><td className="num">{r.map3 ? signed(r.map3.diff) : "–"}</td><td>{when(r.updated)}</td></tr>)}</tbody></table></div>}
      </section>
      <section className="panel"><h2>Các phiên bản</h2>
        <div className="scroll"><table>
          <thead><tr><th>Phiên bản</th><th>Huấn luyện</th><th className="num">Dòng huấn luyện</th><th className="num">Đúng ở hạng 1</th><th className="num">MAP@3</th><th>Trạng thái</th></tr></thead>
          <tbody>{o.versions.map((v) => <tr key={v.version}><td>{v.version}</td><td>{day(v.trained_at)}</td><td className="num">{int(v.rows)}</td><td className="num">{pct(v.hit1)}</td><td className="num">{dec(v.map3, 3)}</td>
            <td>{v.serving ? <Tag tone="good">Đang dùng</Tag> : v.can_return && me.can_approve ? <button type="button" disabled={busy} onClick={() => back(v.version)}>Quay về bản này</button> : v.can_return ? "Đã từng dùng" : "Chưa duyệt"}</td></tr>)}</tbody>
        </table></div>
        <p className="note">Mỗi lần huấn luyện đo trên một tập kiểm tra riêng nên không so trực tiếp các dòng với nhau. So sánh đúng nằm trong báo cáo của từng vòng. Các tháng gần đây do hệ thống mô phỏng sinh ra.</p>
      </section>
      <OnlineResult />
      <ServingReports />
      {o.executions.length > 0 && <section className="panel"><h2>Lịch sử chạy trên hệ thống</h2>
        <div className="scroll"><table><thead><tr><th>Việc</th><th>Trạng thái</th><th>Bắt đầu</th><th>Kết thúc</th></tr></thead>
          <tbody>{o.executions.map((e) => <tr key={e.name}><td>{kind(e.name)}<small>{e.name}</small></td><td><Tag tone={EXEC[e.status]?.[1]}>{EXEC[e.status]?.[0] ?? e.status}</Tag></td>
            <td>{when(e.started)}</td><td>{when(e.stopped)}</td></tr>)}</tbody></table></div></section>}
    </>
  );
}

export function Models() {
  const { runId } = useParams(), qc = useQueryClient(), [ask, setAsk] = useState<Ask | null>(null);
  const q = useQuery({
    queryKey: ["mlops"], queryFn: () => get<Overview>("/api/mlops"), staleTime: 15_000,
    refetchInterval: (s) => (s.state.data?.busy ? 10_000 : false),
  });
  const m = useMutation({
    mutationFn: (path: string) => post<{ name: string }>(path),
    onSuccess: () => { setAsk(null); void qc.invalidateQueries({ queryKey: ["mlops"] }); void qc.invalidateQueries({ queryKey: ["run"] }); },
  });
  const busy = q.data?.busy ?? null;
  return (
    <Page title="Vòng đời mô hình" lead="Mỗi tuần hệ thống nạp dữ liệu, chấm điểm và huấn luyện ứng viên khi có nhãn mới. Người duyệt quyết định có thay mô hình hay không.">
      {busy && <Notice tone="warn" title={`Đang chạy: ${kind(busy.name)}`}>Bắt đầu {when(busy.started)}. Trang tự cập nhật.</Notice>}
      {runId ? <RunDetail id={runId} onAsk={setAsk} busy={!!busy} /> : <Load q={q} lines={6}>{(o) => <Everything o={o} busy={!!busy} onAsk={setAsk} />}</Load>}
      <Confirm open={!!ask} title={ask?.title ?? ""} action={ask?.action ?? ""} busy={m.isPending} onNo={() => { setAsk(null); m.reset(); }} onYes={() => ask && m.mutate(ask.path)}>
        {ask?.body}{m.isError && <Notice tone="bad" title={m.error.message} />}
      </Confirm>
    </Page>
  );
}
