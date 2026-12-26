// Độ tươi dữ liệu: dataset nào cũ quá ngưỡng, silver nào kẹt backlog, bảng Iceberg nào cần bảo trì.
import { useQuery } from "@tanstack/react-query";
import { useState } from "react";
import { Link } from "react-router-dom";
import { get, type FreshRow, type MonFresh, type TableHealth } from "../../api";
import { dec, int, pct, when } from "../../format";
import { useOperate } from "../../operate";
import { Load, Notice, Stat, Tag } from "../../ui";
import { ago, IncidentList, LinkMenu, MON_KEYS, OpDone, runAsk, span, type Op } from "./common";

const STATE: Record<FreshRow["state"], [string, "bad" | "good" | "plain" | "warn"]> = {
  late: ["Quá hạn", "bad"], ok: ["Đạt", "good"], off: ["Lịch tắt", "plain"], none: ["Không có ngưỡng", "plain"],
};
const lakeTime = (s: string | null) => (s ? when(s.replace(" UTC", "Z").replace(" ", "T")) : "–");

export function Freshness() {
  const q = useQuery({ queryKey: ["mon", "fresh"], queryFn: () => get<MonFresh>("/api/monitor/freshness") });
  const op = useOperate(MON_KEYS);
  const [pick, setAll] = useState<boolean | null>(null);
  return <Load q={q} lines={8}>{(d) => {
    const s = d.summary;
    // Chưa dataset nào có ngưỡng đang theo dõi (vd. lịch batch tắt khi demo): mặc định hiện hết, xem tuổi lần ghi cuối
    const all = pick ?? (s.tracked + s.late === 0);
    const shown = all ? d.rows : d.rows.filter((r) => r.state !== "none");
    return <>
      <OpDone op={op} />
      <dl className="stats">
        <Stat label="Dataset có ngưỡng và lịch bật" value={int(s.tracked)} sub={s.tracked ? `${pct(s.ok_share, 0)} đạt ngưỡng` : "lịch batch đang tắt"} />
        <Stat label="Quá hạn" value={s.late ? <Tag tone="bad">{int(s.late)}</Tag> : "0"} />
        <Stat label="Có ngưỡng nhưng lịch tắt" value={int(s.off)} sub="watchdog không báo khi lịch tắt" />
        <Stat label="Chưa đặt ngưỡng" value={int(s.none)} sub={<>đặt <code>alert.max_age_hours</code> trong YAML</>} />
      </dl>

      <section className="panel">
        <h2>Backlog silver và luồng không có tin</h2>
        <p className="note">Watchdog báo khi landing có manifest mà silver chưa xử lý quá <code>backlog_hours</code> (chuỗi kích silver hỏng hoặc đang tắt), hoặc luồng streaming trả NO_DATA quá <code>max_no_data_streak</code> lần.</p>
        {!d.alerts_ok && <Notice tone="warn" title="Không đọc được bảng trạng thái watchdog">Kiểm quyền đọc bảng ops-alert-state của role trong tab AWS của Workspace.</Notice>}
        <IncidentList items={d.backlog} op={op} empty={<Notice tone="good" title="Không silver nào tồn manifest chưa xử lý." />} />
        {d.backlog.some((b) => b.kind === "backlog") && <div className="hint">
          <p><b>Xử lý backlog nhiều lô</b> (chạy lại một lần chỉ đọc lô mới nhất): xem trước rồi phát lại các manifest theo thứ tự, gộp theo ngày cho luồng 5 phút một lô.</p>
          <pre className="code">{d.backlog.filter((b) => b.kind === "backlog").map((b) =>
            `python scripts/backfill.py plan --entry ${b.name} --from ${(b.since ?? "").slice(0, 10)} --by-day\npython scripts/backfill.py run  --entry ${b.name} --from ${(b.since ?? "").slice(0, 10)} --by-day`).join("\n\n")}</pre>
        </div>}
      </section>

      <section className="panel">
        <h2>Độ tươi từng dataset</h2>
        <p className="note">So lần ghi tốt gần nhất với ngưỡng <code>alert.max_age_hours</code> của entry. Dataset quá hạn lên đầu, kèm các silver đọc từ nó (bị ảnh hưởng theo).</p>
        <div className="filters"><label className="check"><input type="checkbox" checked={all} onChange={(e) => setAll(e.target.checked)} /> Hiện cả {int(s.none)} dataset chưa đặt ngưỡng</label></div>
        {shown.length ? <div className="scroll tall"><table>
          <thead><tr><th>Dataset</th><th>Trạng thái</th><th>Ghi tốt gần nhất</th><th className="num">Ngưỡng</th><th className="num">Còn lại / đã quá</th><th>Hạ nguồn</th><th /></tr></thead>
          <tbody>{shown.map((r) => <tr key={r.id} className={r.state === "late" ? "bad-row" : ""}>
            <td><Link to={r.links.workspace}><b>{r.dataset ?? r.name}</b></Link><small>{r.layer_label} · {r.name}{r.target ? ` → ${r.target}` : ""}</small></td>
            <td><Tag tone={STATE[r.state][1]}>{STATE[r.state][0]}</Tag>{r.paused && <small>tạm dừng</small>}
              {!r.schedule_on && r.schedule && <small>lịch {r.schedule} đang tắt</small>}</td>
            <td>{ago(r.hours_since_ok)}<small>{when(r.last_ok_at)}</small></td>
            <td className="num">{r.max_age_hours ? `${r.max_age_hours} giờ` : "–"}</td>
            <td className="num">{r.left_hours == null ? "–" : r.left_hours >= 0 ? `còn ${span(r.left_hours)}` : r.state === "late" ? <b className="late">quá {span(-r.left_hours)}</b> : <small>quá {span(-r.left_hours)} (lịch tắt)</small>}</td>
            <td>{r.downstream.length ? r.downstream.map((j) => <Link key={j} to={`/jobs/${j}`} className="job-chip">{j}</Link>) : <small>–</small>}</td>
            <td className="actions"><button type="button" className={r.state === "late" ? "primary" : ""} onClick={() => runAsk(op, r.id, r.name, "Lấy dữ liệu mới để dataset tươi lại.")}>Chạy</button>
              <LinkMenu links={r.links} /></td>
          </tr>)}</tbody>
        </table></div> : <Notice title="Chưa dataset nào có ngưỡng độ tươi">
          Thêm <code>alert.max_age_hours</code> vào YAML entry nguồn (vd. 26 cho job chạy hằng ngày) để watchdog và trang này theo dõi.</Notice>}
      </section>

      <section className="panel">
        <h2>Sức khoẻ bảng Iceberg</h2>
        <p className="note">Từ <code>ops.table_health</code> (job ops chụp hằng ngày). File nhỏ làm Athena / Spark đọc chậm và tốn tiền; snapshot tồn đọng làm metadata phình.</p>
        {d.tables == null ? <Notice tone="warn" title="Không đọc được ops.table_health">Job ops chưa chạy hoặc Athena lỗi; số liệu sẽ có sau lần chạy ops kế tiếp.</Notice>
          : <TableList rows={d.tables} op={op} />}
      </section>
      {op.dialog}
    </>;
  }}</Load>;
}

function TableList({ rows, op }: { rows: TableHealth[]; op: Op }) {
  const [only, setOnly] = useState(true);
  const shown = only ? rows.filter((t) => t.flags.length) : rows;
  const small = rows.filter((t) => t.flags.some((f) => f.kind === "small_files"));
  const layers = [...new Set(small.map((t) => t.db.split("_")[0]))].filter((l) => ["silver", "gold", "pretrain", "onto"].includes(l));
  return <>
    <div className="filters"><label className="check"><input type="checkbox" checked={only} onChange={(e) => setOnly(e.target.checked)} /> Chỉ bảng có cờ ({rows.filter((t) => t.flags.length).length} / {rows.length})</label></div>
    {shown.length ? <div className="scroll tall"><table>
      <thead><tr><th>Bảng</th><th className="num">Dòng</th><th className="num">Thay đổi 1 ngày</th><th className="num">File</th><th className="num">MB</th><th className="num">MB / file</th><th className="num">Snapshot</th><th>Ghi lần cuối</th><th>Cờ</th></tr></thead>
      <tbody>{shown.map((t) => <tr key={`${t.db}.${t.table}`}>
        <td>{t.db}.<b>{t.table}</b></td><td className="num">{int(t.rows)}</td>
        <td className="num">{t.rows_delta == null ? "–" : `${t.rows_delta > 0 ? "+" : ""}${int(t.rows_delta)}`}</td>
        <td className="num">{int(t.files)}</td><td className="num">{dec(t.size_mb, 1)}</td><td className="num">{t.files ? dec(t.size_mb / t.files, 1) : "–"}</td>
        <td className="num">{int(t.snapshots)}</td><td>{lakeTime(t.last_write)}</td>
        <td>{t.flags.length ? t.flags.map((f) => <span key={f.kind} className="flag"><Tag tone="warn">{f.text}</Tag>{f.hint && <small>{f.hint}</small>}</span>) : <Tag tone="good">ổn</Tag>}
          {t.maintenance && <button type="button" onClick={() => runAsk(op, t.maintenance as string, t.maintenance as string, `Gộp file nhỏ và dọn snapshot các bảng ${t.db}.`)}>Chạy bảo trì</button>}</td>
      </tr>)}</tbody>
    </table></div> : <Notice tone="good" title="Không bảng nào có cờ." />}
    {layers.length > 0 && <div className="hint">
      <p><b>Gộp file nhỏ, dọn snapshot</b>: job Glue bảo trì của các tầng chưa được dựng, nên chạy từ máy có credential DE (xem trước bằng <code>--dry-run</code>).</p>
      <pre className="code">{`python scripts/iceberg_maintenance.py --layers ${layers.join(",")} --dry-run\npython scripts/iceberg_maintenance.py --layers ${layers.join(",")}`}</pre>
    </div>}
  </>;
}
