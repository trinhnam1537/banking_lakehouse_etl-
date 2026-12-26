// Trang job: xu hướng chất lượng (silver), backfill (silver), dòng dữ liệu.
import { useMutation, useQuery } from "@tanstack/react-query";
import { useEffect, useState } from "react";
import { get, post, type BackfillPlan, type BackfillRun, type QualityTrend } from "../api";
import { Chart } from "../charts";
import { dec, int, when } from "../format";
import { Lineage } from "../lineage";
import { OpError, Status, type useOperate } from "../operate";
import { Notice, Stat, Tag } from "../ui";

const day = (s: string | number) => String(s).slice(5, 16).replace("T", " ");
const short = (v: number) => (v >= 1e6 ? `${dec(v / 1e6, 1)} tr` : v >= 1e3 ? `${dec(v / 1e3, 0)} N` : int(v));

export function QualityTrendPanel({ t }: { t: QualityTrend }) {
  if (t.points.length < 2) return null;
  const rows = t.points.map((p) => ({ ...p, at: p.started_at ?? p.run_id }));
  return <section className="panel"><h2>Xu hướng chất lượng ({t.points.length} lần chạy gần nhất)</h2>
    {t.flags.map((f) => <Notice key={f} tone="warn" title={f} />)}
    <div className="grid2">
      <Chart title="Dòng ra mỗi lần chạy" rows={rows} x="at" kind="bar" series={[{ key: "rows_out", label: "Dòng ra", color: "var(--s1)" }]}
        fmt={(v) => int(v)} axis={short} xLabel={day} />
      {t.points.every((p) => !p.issues) ? <Notice tone="good" title="Không có vấn đề nào">Không lần nào có trùng khoá, lỗi ép kiểu hay null vi phạm.</Notice> : <Chart title="Vấn đề trên 1.000 dòng vào (‰)" rows={rows} x="at" kind="line"
        series={[{ key: "dup_permille", label: "Trùng khoá", color: "var(--s2)" }, { key: "cast_permille", label: "Lỗi ép kiểu", color: "var(--s3)" },
          { key: "null_permille", label: "Null vi phạm", color: "var(--s4)" }]} fmt={(v) => `${dec(v, 2)}‰`} axis={(v) => dec(v, 1)} xLabel={day}
        note="Cờ vàng: lần gần nhất ra dưới một nửa trung vị (writer snapshot / SCD2), hoặc tỉ lệ vấn đề gấp đôi trung vị các lần trước." />}
    </div>
  </section>;
}

const iso = (d: Date) => d.toISOString().slice(0, 10);

export function BackfillPanel({ id, op }: { id: string; op: ReturnType<typeof useOperate> }) {
  const today = new Date();
  const [range, setRange] = useState({ from: iso(new Date(today.getTime() - 7 * 86400_000)), to: iso(today) });
  const plan = useMutation({ mutationFn: () => post<BackfillPlan>(`/api/ws/jobs/${id}/backfill/plan`, range) });
  const [bid, setBid] = useState<string | null>(null);
  useEffect(() => { const r = op.result as Partial<BackfillRun> | undefined; if (r?.id && r.entry) setBid(r.id); }, [op.result]);
  const run = useQuery({ queryKey: ["ws", "backfill", bid], queryFn: () => get<BackfillRun>(`/api/ws/backfill/${bid}`), enabled: !!bid,
    refetchInterval: (qq) => (qq.state.data && !["running", "cancelling"].includes(qq.state.data.state) ? false : 5_000) });
  const p = plan.data, r = run.data ?? p?.recent.find((x) => x.state === "running");
  return <section className="panel"><h2>Backfill từ landing</h2>
    <p className="note">Phát lại các manifest <b>chưa vào silver</b> trong khoảng ngày, cũ trước mới sau, mỗi manifest một lần Glue (như <code>scripts/backfill.py run</code>).
      Trước khi ghi, app chụp mốc snapshot Iceberg của bảng đích vào <code>_ops/backfill/</code> để rollback. Dựng lại từ một ngày (<code>--rebuild</code>) chỉ chạy từ máy.</p>
    <div className="backfill-form">
      <label>Từ ngày<input type="date" value={range.from} max={range.to} onChange={(e) => setRange({ ...range, from: e.target.value })} /></label>
      <label>Đến ngày<input type="date" value={range.to} min={range.from} onChange={(e) => setRange({ ...range, to: e.target.value })} /></label>
      <button type="button" onClick={() => plan.mutate()} disabled={plan.isPending}>{plan.isPending ? "Đang lập…" : "Lập kế hoạch"}</button>
      {p && p.runs > 0 && !p.missing && <button type="button" className="primary" disabled={!!r && ["running", "cancelling"].includes(r.state)}
        onClick={() => op.ask({ title: `Backfill ${p.entry}: ${p.runs} lần Glue?`, action: "Chạy backfill", path: `/api/ws/jobs/${id}/backfill`,
          body: { ...range, expect_runs: p.runs },
          text: <><p>{int(p.todo)} manifest, {int(p.records)} bản ghi, ghi vào <code>{p.target}</code> ({p.writer}). Chạy tuần tự ở nền; dừng ngay ở bước lỗi đầu tiên.</p>
            {p.scd2 && <p>Bảng SCD2: manifest cũ hơn bản mới nhất trong bảng sẽ bị từ chối (OutOfOrderError); khi đó cần <code>--rebuild</code> từ máy.</p>}</> })}>Chạy backfill</button>}
    </div>
    <OpError e={plan.error} />
    {p && <>
      <dl className="stats">
        <Stat label="Manifest cần chạy" value={`${int(p.todo)} / ${int(p.manifests_total)}`} sub={`${p.from} → ${p.to}`} />
        <Stat label="Bản ghi" value={int(p.records)} sub={`${int(p.runs)} lần Glue silver`} />
        <Stat label="Đích" value={<code>{p.target}</code>} sub={p.writer} />
        <Stat label="Mất file thô" value={p.missing ? <Tag tone="bad">{p.missing}</Tag> : "0"} sub={p.missing ? "landing hết hạn: kéo lại từ nguồn" : undefined} />
      </dl>
      {p.items.length > 0 && <div className="scroll"><table>
        <thead><tr><th>#</th><th>Tạo lúc</th><th>Manifest</th><th className="num">Bản ghi</th><th>Silver</th></tr></thead>
        <tbody>{p.items.map((m, i) => <tr key={m.manifest} className={m.missing ? "bad-row" : ""}><td>{i + 1}</td><td>{m.created_at}</td><td><code>{m.manifest}</code></td>
          <td className="num">{int(m.records)}</td><td>{m.silver ? <Status s={m.silver} /> : <small>chưa chạy</small>}</td></tr>)}</tbody>
      </table></div>}
      {p.runs === 0 && <Notice tone="good" title="Không có manifest nào cần chạy trong khoảng này." />}
    </>}
    {r && <div className="panel inset"><h3>Đợt {r.id}: <Status s={r.state === "done" ? "SUCCEEDED" : r.state === "failed" ? "FAILED" : r.state === "cancelled" ? "STOPPED" : "RUNNING"} />
      <small> {r.by} · {when(r.started_at)} · {r.steps.length}/{r.total} bước</small></h3>
      {r.error && <Notice tone="bad" title={r.error} />}
      {["running", "cancelling"].includes(r.state) && <button type="button" disabled={r.state === "cancelling"}
        onClick={() => op.ask({ title: "Dừng đợt backfill?", action: "Dừng", path: `/api/ws/backfill/${r.id}/cancel`, text: <p>Dừng sau manifest đang chạy; không cắt giữa một lần Glue.</p> })}>
        {r.state === "cancelling" ? "Đang dừng…" : "Dừng sau bước này"}</button>}
      <ol className="bf-steps">{r.steps.map((s) => <li key={s.n}><Status s={s.status} /> <code>{s.manifest}</code> <small>{int(s.records)} bản ghi{s.run_id ? ` · ${s.run_id}` : ""}</small></li>)}</ol>
      {r.log && <small>Nhật ký + mốc rollback: <code>{r.log}</code>{r.before?.current_snapshot_id != null ? ` · snapshot trước: ${String(r.before.current_snapshot_id)}` : ""}</small>}
    </div>}
  </section>;
}

export function JobLineage({ layer, name }: { layer: string; name: string }) {
  const node = layer === "xfm" ? `xfm:${name}` : `${layer}:${name}`;
  return <section className="panel"><h2>Dòng dữ liệu</h2><Lineage node={node} /></section>;
}
