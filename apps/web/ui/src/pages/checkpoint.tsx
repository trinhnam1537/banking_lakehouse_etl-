// Checkpoint của job (apps/web/checkpoints.py): xem mốc hiện hành + lịch sử, lùi về bản cũ, đặt tay, tra offset Kafka theo thời điểm, xoá.
// Chỉ sửa được khi job không thể chạy giữa chừng (lịch tạm dừng / unit trên máy Kafka đã tắt); mỗi lần sửa thêm một bản lịch sử để hoàn tác.
import { useMutation, useQuery } from "@tanstack/react-query";
import { useState } from "react";
import { get, post, type CkAt, type CkRow, type WsCheckpoint } from "../api";
import { int, when } from "../format";
import type { useOperate } from "../operate";
import { Load, Notice, Tag } from "../ui";

const TYPE: Record<string, string> = { offset: "offset Kafka", timestamp: "thời điểm", int: "số nguyên", string: "chuỗi" };
const show = (t: string, v?: string) => (v == null ? "–" : t === "offset" ? int(Number(v)) : t === "timestamp" ? `${when(v)} (${v})` : v);
const marks = (m: Record<string, string>) => Object.entries(m).map(([k, v]) => (k === "default" ? v : `p${k}: ${v}`)).join(" · ") || "(trống)";

export function CheckpointPanel({ id, op }: { id: string; op: ReturnType<typeof useOperate> }) {
  const q = useQuery({ queryKey: ["ws", "ckpt", id], queryFn: () => get<WsCheckpoint>(`/api/ws/jobs/${id}/checkpoint`), refetchInterval: 30_000 });
  const [edit, setEdit] = useState<Record<string, string> | null>(null);
  const [back, setBack] = useState(true);
  const [at, setAt] = useState("");
  const look = useMutation({ mutationFn: (iso: string) => post<CkAt>(`/api/ws/jobs/${id}/checkpoint/at-time`, { at: iso }),
    onSuccess: (r) => setEdit((e) => ({ ...(e ?? {}), ...r.watermarks })) });
  return <section className="panel"><h2>Checkpoint</h2>
    <Load q={q} lines={3}>{(d) => {
      const sp = d.spec, cur = d.latest?.watermarks ?? {}, expect = d.latest?.updated_at ?? null;
      const keys = Object.keys(cur).length ? Object.keys(cur) : sp.single ? ["default"] : sp.type === "offset" ? ["0", "1", "2"] : ["default"];
      const ask = (title: string, action: string, body: object, text: string) =>
        op.ask({ title, action, path: `/api/ws/jobs/${id}/checkpoint`, body: { expect_updated_at: expect, ...body }, text: <p>{text}</p> });
      return <>
        <p>Mốc kiểu <b>{TYPE[sp.type] ?? sp.type}</b>{sp.column ? <> theo cột <code>{sp.column}</code></> : null}{sp.topic ? <> trên topic <code>{sp.topic}</code></> : null}
          {" · "}{sp.runner === "kafka-machine" ? <Tag>chạy trên máy Kafka ({sp.units.join(", ")})</Tag> : <Tag>qua orchestrator (Lambda → Step Functions)</Tag>}</p>
        <p className="note">{sp.note}</p>
        {d.blocked ? <Notice tone="warn" title="Chưa sửa được mốc">{d.blocked}</Notice>
          : <Notice tone="good" title="Job đang đứng yên: sửa được mốc">Sửa xong thì chạy lại job (Chạy ngay hoặc bật lại lịch / unit) để kéo dữ liệu từ mốc mới.</Notice>}
        <div className="scroll"><table>
          <thead><tr><th>Partition</th><th>Mốc hiện tại</th>{edit && <th>Mốc mới</th>}</tr></thead>
          <tbody>{keys.map((k) => <tr key={k}><td><code>{k}</code></td><td>{show(sp.type, cur[k])}</td>
            {edit && <td><input value={edit[k] ?? ""} onChange={(e) => setEdit({ ...edit, [k]: e.target.value })}
              placeholder={sp.type === "timestamp" ? "2026-12-26T10:00:00Z" : sp.type === "offset" ? "offset cuối đã xử lý" : "giá trị"} /></td>}</tr>)}</tbody>
        </table></div>
        {d.latest && <p><small>Ghi lúc {when(d.latest.updated_at)} · {d.latest.status ?? "–"}{d.latest.by ? ` · sửa tay bởi ${d.latest.by}` : ""}{d.latest.run_id ? ` · run ${d.latest.run_id}` : ""}</small></p>}
        {!d.latest && <p className="note">Chưa có checkpoint: lần chạy tới kéo từ đầu.</p>}
        <div className="actions">
          {!edit ? <button type="button" disabled={!!d.blocked} onClick={() => setEdit(Object.fromEntries(keys.map((k) => [k, cur[k] ?? ""])))}>Đặt mốc…</button> : <>
            <button type="button" className="primary" onClick={() => ask("Đặt checkpoint mới?", "Đặt mốc", { action: "set", watermarks: edit, only_back: back },
              `Lần chạy sau đọc từ: ${marks(edit)}. Mốc cũ (${marks(cur)}) được giữ trong lịch sử để hoàn tác.`)}>Lưu mốc</button>
            <label><input type="checkbox" checked={back} onChange={(e) => setBack(e.target.checked)} /> Chỉ cho lùi (không bỏ qua dữ liệu)</label>
            <button type="button" className="link" onClick={() => setEdit(null)}>Huỷ</button></>}
          <button type="button" className="danger" disabled={!!d.blocked || !d.latest} onClick={() => ask("Xoá checkpoint?", "Xoá",
            { action: "reset" }, "Lần chạy sau kéo lại TOÀN BỘ nguồn (Kafka: từ đầu topic còn giữ). Dữ liệu cũ ở landing sẽ trùng, silver khử trùng theo khoá. Mốc hiện tại được giữ trong lịch sử.")}>Xoá checkpoint</button>
        </div>
        {edit && sp.type === "offset" && <div className="actions">
          <label>Lùi tới thời điểm <input type="datetime-local" value={at} onChange={(e) => setAt(e.target.value)} /></label>
          <button type="button" disabled={!at || look.isPending} onClick={() => look.mutate(new Date(at).toISOString())}>{look.isPending ? "Đang tra…" : "Tra offset"}</button>
          {look.data && <small>Tra lúc {when(look.data.at)}: {Object.entries(look.data.found).map(([p, o]) => `p${p} → ${o == null ? "chưa có tin sau đó" : int(o)}`).join(" · ")} (mốc = offset − 1)</small>}
        </div>}
        {look.error && <Notice tone="bad" title={look.error.message} />}
        {edit && sp.type === "timestamp" && <p className="note">Nhập thời điểm ISO có múi giờ, vd. <code>{new Date(Date.now() - 3600_000).toISOString().slice(0, 19)}Z</code> (1 giờ trước).</p>}
        <h3>Lịch sử ({d.history.length})</h3>
        {d.history.length ? <div className="scroll"><table>
          <thead><tr><th>Lúc</th><th>Nguồn</th><th>Mốc</th><th /></tr></thead>
          <tbody>{d.history.map((h: CkRow) => <tr key={h.key}>
            <td>{when(h.updated_at)}</td>
            <td>{h.by ? <><Tag tone="warn">{h.action ?? "sửa tay"}</Tag> {h.by}</> : <>{h.status ?? "–"}<small>{h.run_id}</small></>}</td>
            <td><small>{h.action === "reset" ? <>xoá (trước đó: {marks(h.previous ?? {})})</> : marks(h.watermarks)}</small></td>
            <td className="actions"><button type="button" className="link" disabled={!!d.blocked}
              onClick={() => ask("Lùi về bản này?", "Lùi mốc", { action: "rewind", history_key: h.key },
                `Đặt lại mốc thành ${h.action === "reset" ? marks(h.previous ?? {}) : marks(h.watermarks)}. Lần chạy sau kéo lại phần dữ liệu từ mốc đó.`)}>Lùi về</button></td>
          </tr>)}</tbody></table></div> : <p className="note">Chưa có bản lịch sử nào.</p>}
      </>;
    }}</Load>
  </section>;
}
