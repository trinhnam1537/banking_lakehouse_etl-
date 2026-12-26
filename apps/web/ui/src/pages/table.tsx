// Chi tiết một bảng (kiểu Catalog Explorer): schema, cột bị che với ai (grant Lake Formation), số dòng / file / dung lượng và
// lịch sử snapshot Iceberg, job nào ghi bảng, xem trước vài dòng. Nhân viên chỉ thấy schema + xem trước (đã che cột).
import { useQuery } from "@tanstack/react-query";
import { useEffect, useState } from "react";
import { Link, useNavigate, useParams } from "react-router-dom";
import { useMe } from "../app";
import { get, type TableDetail } from "../api";
import { int, when } from "../format";
import { size, SqlOutput, useSql } from "../sql";
import { Load, Notice, Page, Stat, Tag } from "../ui";
import { Lineage } from "../lineage";

const TABS = [["cot", "Cột"], ["xem", "Xem trước"], ["lich-su", "Lịch sử"], ["quyen", "Quyền"], ["dong", "Dòng dữ liệu"], ["chi-tiet", "Chi tiết"]] as const;

export function TablePage() {
  const { db = "", table = "" } = useParams();
  const me = useMe();
  const platform = me.mode === "platform";
  const go = useNavigate();
  const [tab, setTab] = useState<string>("cot");
  const q = useQuery({ queryKey: ["table", db, table], queryFn: () => get<TableDetail>(`/api/data/table/${db}/${table}`), staleTime: 300_000 });
  const preview = useSql();
  const d = q.data;
  const cols = d?.columns.filter((c) => !c.partition).map((c) => c.name) ?? [];
  const previewSql = d ? `SELECT ${[...cols, ...d.columns.filter((c) => c.partition).map((c) => c.name)].map((c) => `"${c}"`).join(", ") || "*"}\nFROM "${db}"."${table}"\nLIMIT 50` : "";
  useEffect(() => { if (tab === "xem" && d && !preview.started) preview.run(previewSql); }, [tab, d]);  // eslint-disable-line react-hooks/exhaustive-deps
  const last = d?.snapshots?.[0];
  const hiddenBy = (col: string) => (d?.grants ?? []).filter((g) => g.hidden.includes(col) || (g.only && !g.only.includes(col))).map((g) => g.label);
  const shown = TABS.filter(([k]) => platform || (k !== "quyen" && k !== "lich-su" && k !== "dong"));
  return (
    <Page title={`${db}.${table}`} lead={d?.description || (d ? `${d.format ?? d.kind ?? ""} · ${d.location ?? ""}` : undefined)}
      actions={<><Link className="button" to="/du-lieu">← Danh mục</Link>
        <button type="button" className="primary" onClick={() => go(`/du-lieu?sql=${encodeURIComponent(previewSql)}`)}>Mở trong SQL</button></>}>
      <Load q={q} lines={6}>{(t) => <>
        <dl className="stats">
          <Stat label="Định dạng" value={t.format ?? t.kind ?? "–"} sub={t.iceberg ? "Iceberg: có snapshot, time travel" : undefined} />
          <Stat label="Số dòng" value={last?.total_records != null ? int(last.total_records) : "–"} sub={last ? `snapshot ${when(last.committed_at)}` : platform ? undefined : "nhóm nền tảng xem được"} />
          <Stat label="File dữ liệu" value={last?.data_files != null ? int(last.data_files) : "–"}
            sub={last?.files_size != null && last.data_files ? `${size(last.files_size)} · TB ${size(last.files_size / last.data_files)}/file` : undefined} />
          <Stat label="Cột" value={int(t.columns.length)} sub={`${t.columns.filter((c) => c.partition).length} cột phân vùng`} />
          {platform && <Stat label="Job ghi bảng này" value={t.writers?.length ? t.writers.map((w) => <Link key={w.id} to={`/jobs/${w.id}`} className="job-chip">{w.name}</Link>) : "–"}
            sub={t.writers && !t.writers.length ? "bảng do transform hoặc tay tạo" : undefined} />}
        </dl>
        <div className="tabs" role="tablist">{shown.map(([k, label]) =>
          <button key={k} type="button" role="tab" aria-selected={tab === k} className={tab === k ? "on" : ""} onClick={() => setTab(k)}>{label}</button>)}</div>
        {tab === "cot" && <section className="panel"><div className="scroll"><table>
          <thead><tr><th>Cột</th><th>Kiểu</th><th>Ghi chú</th>{platform && <th>Bị che với</th>}</tr></thead>
          <tbody>{t.columns.map((c) => { const h = platform ? hiddenBy(c.name) : []; return <tr key={c.name} className={h.length ? "warn-row" : ""}>
            <td><code>{c.name}</code>{c.partition && <Tag>phân vùng</Tag>}</td><td><small>{c.type}</small></td><td><small>{(c as { comment?: string }).comment}</small></td>
            {platform && <td>{h.length ? h.map((x) => <Tag key={x} tone="warn">{x}</Tag>) : <small>–</small>}</td>}</tr>; })}</tbody>
        </table></div>
          {platform && t.grants && t.grants.some((g) => g.hidden.length || g.only) && <p className="note">Cột tô vàng là dữ liệu cá nhân bị Lake Formation che với vai trò ghi bên phải: truy vấn có cột đó bằng vai trò ấy sẽ bị từ chối.</p>}
        </section>}
        {tab === "xem" && <section className="panel sql"><p className="note">50 dòng đầu, chỉ các cột vai trò của bạn được xem.</p><SqlOutput q={preview} /></section>}
        {tab === "lich-su" && <section className="panel">
          {!t.iceberg ? <Notice title="Bảng không phải Iceberg: không có lịch sử snapshot." />
            : t.snapshots_error ? <Notice tone="bad" title="Chưa đọc được snapshot">{t.snapshots_error}</Notice>
            : <div className="scroll"><table>
              <thead><tr><th>Lúc commit</th><th>Thao tác</th><th className="num">Thêm</th><th className="num">Xoá</th><th className="num">Tổng dòng</th><th className="num">File</th><th className="num">Dung lượng</th><th /></tr></thead>
              <tbody>{(t.snapshots ?? []).map((s) => <tr key={s.snapshot_id}>
                <td>{when(s.committed_at)}<small><code>{s.snapshot_id}</code></small></td><td>{s.operation}</td>
                <td className="num">{int(s.added_records)}</td><td className="num">{int(s.deleted_records)}</td><td className="num">{int(s.total_records)}</td>
                <td className="num">{int(s.data_files)}</td><td className="num">{s.files_size != null ? size(s.files_size) : "–"}</td>
                <td className="actions"><button type="button" className="link" onClick={() => go(`/du-lieu?sql=${encodeURIComponent(`SELECT count(*) AS dong\nFROM "${db}"."${table}" FOR VERSION AS OF ${s.snapshot_id}`)}`)}>Truy vấn tại đây</button></td>
              </tr>)}</tbody></table></div>}
        </section>}
        {tab === "quyen" && <section className="panel">
          {t.grants_error ? <Notice tone="bad" title="Chưa đọc được grant Lake Formation">{t.grants_error}</Notice>
            : <div className="scroll"><table>
              <thead><tr><th>Vai trò</th><th>Quyền</th><th>Cột bị che</th></tr></thead>
              <tbody>{(t.grants ?? []).map((g) => <tr key={g.principal}>
                <td>{g.label}<small><code>{g.principal.split("/").pop()}</code></small></td><td>{g.permissions.join(", ")}</td>
                <td>{g.hidden.length ? g.hidden.map((c) => <Tag key={c} tone="warn">{c}</Tag>) : g.only ? <small>chỉ thấy: {g.only.join(", ")}</small> : <small>không che</small>}</td>
              </tr>)}</tbody></table></div>}
          <p className="note">Grant cấp ở mức database (ví dụ data engineer: ALL trên mọi database) không liệt kê theo từng bảng. Quyền do Terraform quản (terraform/modules/governance/lakeformation.tf).</p>
        </section>}
        {tab === "dong" && <section className="panel"><Lineage node={`tbl:${db}.${table}`} /></section>}
        {tab === "chi-tiet" && <section className="panel"><table><tbody>
          <tr><td>Vị trí</td><td><code>{t.location ?? "–"}</code></td></tr>
          <tr><td>Loại</td><td>{t.kind} · {t.format}</td></tr>
          <tr><td>Chủ sở hữu</td><td>{t.owner ?? "–"}</td></tr>
          <tr><td>Tạo lúc</td><td>{when(t.created)}</td></tr><tr><td>Sửa lúc</td><td>{when(t.updated)}</td></tr>
          {Object.entries(t.properties).map(([k, v]) => <tr key={k}><td><code>{k}</code></td><td><small>{v}</small></td></tr>)}
        </tbody></table>{t.view_sql && <pre className="code">{t.view_sql}</pre>}</section>}
      </>}</Load>
    </Page>
  );
}
