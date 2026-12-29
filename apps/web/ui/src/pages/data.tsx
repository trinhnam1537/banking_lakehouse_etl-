// Dữ liệu tự phục vụ (kiểu Catalog Explorer + SQL editor của Databricks): danh mục mà VAI TRÒ của người đăng nhập thấy được,
// cạnh khung SQL nhiều tab, lịch sử, câu đã lưu. Nhân viên: role analyst, chỉ đọc. Nhóm data-platform: role data engineer,
// chế độ Đọc mặc định; chế độ Ghi (CREATE / INSERT / MERGE / UPDATE / DELETE / OPTIMIZE...) cần xác thực lại, có hộp xác nhận
// ghi rõ bảng đích, chặn DROP DATABASE / DROP TABLE ngoài sandbox / GRANT (apps/web/sqlguard.py).
import { useMutation, useQuery } from "@tanstack/react-query";
import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { Link, useSearchParams } from "react-router-dom";
import { useMe } from "../app";
import { get, post, type Catalog, type ChResult, type ChSchema, type QueryState } from "../api";
import { ChOutput, useCh } from "../chsql";
import { int, when } from "../format";
import { isStepUp, StepUp } from "../operate";
import { size, SqlOutput, useSql, type Started } from "../sql";
import { Confirm, Load, Notice, Page, Tag } from "../ui";
import { CH_SAMPLES, chExplore } from "./stream-state";

const SAMPLE = "SELECT region, count(*) AS khach\nFROM track_a_gold.corebank_client_month\nWHERE month = (SELECT max(month) FROM track_a_gold.corebank_client_month)\nGROUP BY 1 ORDER BY 2 DESC";

type Engine = "athena" | "clickhouse";
type Tab = { id: string; title: string; sql: string; engine?: Engine };
type Hist = { sql: string; at: string; state: string; scanned: number; rows: number; mode: string; seconds: number; engine?: Engine };
type Saved = { name: string; sql: string; at: string };
type Verdict = { kind: string | null; label: string | null; target: string | null; blocked: string | null; confirm: string | null };

function useStored<T>(key: string, init: T): [T, (v: T | ((o: T) => T)) => void] {
  const [v, setV] = useState<T>(() => { try { const s = localStorage.getItem(key); return s ? (JSON.parse(s) as T) : init; } catch { return init; } });
  const set = useCallback((x: T | ((o: T) => T)) => setV((o) => {
    const n = typeof x === "function" ? (x as (o: T) => T)(o) : x;
    try { localStorage.setItem(key, JSON.stringify(n)); } catch { /* đầy bộ nhớ trình duyệt: bỏ qua */ }
    return n;
  }), [key]);
  return [v, set];
}

const newId = () => Math.random().toString(36).slice(2, 9);
const titleOf = (sql: string) => sql.replace(/\s+/g, " ").trim().slice(0, 28) || "Câu mới";

// Danh mục ClickHouse cùng dạng với danh mục Athena để dùng chung cây
const chCatalog = (c: ChSchema): Catalog => ({ role: "ClickHouse realtime (chỉ đọc)", databases: c.databases.map((d) => ({
  database: d.database, description: "", tables: d.tables.map((t) => ({ name: t.name, updated: "", format: t.engine,
    columns: t.columns.map((x) => ({ name: x.name, type: x.type, partition: x.partition, comment: x.key ? "khoá sắp xếp" : "" })) })) })) } as unknown as Catalog);

function Tree({ cat, onPick, onInsert, ch = false }: { cat: Catalog; onPick: (db: string, table: string) => void; onInsert: (text: string) => void; ch?: boolean }) {
  const [find, setFind] = useState("");
  const f = find.trim().toLowerCase();
  const dbs = useMemo(() => cat.databases.map((d) => ({
    ...d, tables: d.tables.filter((t) => !f || `${d.database}.${t.name}`.includes(f) || t.columns.some((c) => c.name.toLowerCase().includes(f))),
  })).filter((d) => d.tables.length || (!f && !d.tables.length) || d.database.includes(f)), [cat, f]);
  const total = cat.databases.reduce((n, d) => n + d.tables.length, 0);
  // Tầng (bronze, silver, gold, pre-train, ontology...) là cấp trên cùng, backend đã xếp theo dòng chảy dữ liệu
  const layers = useMemo(() => {
    const out: { key: string; label: string; dbs: typeof dbs }[] = [];
    for (const d of dbs) {
      const key = d.layer ?? "", last = out[out.length - 1];
      if (last && last.key === key) last.dbs.push(d); else out.push({ key, label: d.layer_label ?? key, dbs: [d] });
    }
    return out;
  }, [dbs]);
  const db = (d: (typeof dbs)[number]) => (
        <details key={d.database} open={!!f}>
          <summary><span>{d.database}</span><small>{d.tables.length}</small></summary>
          {!d.tables.length && <small className="note">Không được xem bảng nào trong database này.</small>}
          {d.tables.map((t) => (
            <details key={t.name} className="tbl">
              <summary><span>{t.name}</span>
                <span className="tree-actions">
                  {ch ? <small>{t.format}</small> : <Link to={`/du-lieu/bang/${d.database}/${t.name}`} onClick={(e) => e.stopPropagation()}>Chi tiết</Link>}
                  <button type="button" className="link" onClick={(e) => { e.preventDefault(); onPick(d.database, t.name); }}>Truy vấn</button>
                </span></summary>
              <ul>{t.columns.map((c) => <li key={c.name}>
                <button type="button" className="link" title="Chèn tên cột vào câu" onClick={() => onInsert(c.name)}><code>{c.name}</code></button>
                <small>{c.type}{c.partition ? " · phân vùng" : ""}</small></li>)}</ul>
            </details>
          ))}
        </details>
  );
  return (
    <aside className="panel catalog" aria-label="Danh mục dữ liệu">
      <div><b>{ch ? "ClickHouse" : "Danh mục"}</b> <small>{layers.length > 1 ? `${layers.length} tầng · ` : ""}{cat.databases.length} database · {int(total)} bảng</small></div>
      <input type="search" placeholder="Tìm bảng hoặc cột" value={find} onChange={(e) => setFind(e.target.value)} />
      <div className="tree">{layers.length > 1 || layers[0]?.key
        ? layers.map((l) => (
          <details key={l.key} className="layer" open>
            <summary><span>{l.label}</span><small>{l.dbs.length} db · {int(l.dbs.reduce((n, d) => n + d.tables.length, 0))} bảng</small></summary>
            <div className="layer-dbs">{l.dbs.map(db)}</div>
          </details>))
        : dbs.map(db)}</div>
    </aside>
  );
}

export function DataPage() {
  const me = useMe();
  const platform = me.mode === "platform";
  const [sp, setSp] = useSearchParams();
  const cat = useQuery({ queryKey: ["catalog"], queryFn: () => get<Catalog>("/api/data/catalog"), staleTime: 600_000 });
  const [tabs, setTabs] = useStored<Tab[]>("fg-sql-tabs", [{ id: "t1", title: "Câu 1", sql: SAMPLE }]);
  const [active, setActive] = useStored<string>("fg-sql-active", "t1");
  const [hist, setHist] = useStored<Hist[]>("fg-sql-history", []);
  const [saved, setSaved] = useStored<Saved[]>("fg-sql-saved", []);
  const [mode, setMode] = useState<"read" | "write">("read");
  const [side, setSide] = useState<"none" | "history" | "saved">("none");
  const [ask, setAsk] = useState<{ sql: string; v: Verdict } | null>(null);
  const [typed, setTyped] = useState("");
  const area = useRef<HTMLTextAreaElement>(null);
  const tab = tabs.find((t) => t.id === active) ?? tabs[0];
  const setSql = (sql: string) => setTabs((ts) => ts.map((t) => (t.id === tab.id ? { ...t, sql } : t)));
  const isCh = platform && tab.engine === "clickhouse";
  const chCat = useQuery({ queryKey: ["ch-schema"], queryFn: () => get<ChSchema>("/api/ch/schema"), enabled: isCh, staleTime: 300_000 });
  const ch = useCh(useCallback((r: ChResult) => setHist((h) => [{
    sql: r.sql.replace(/\nLIMIT \d+$/, ""), at: new Date().toISOString(), state: r.state, scanned: 0, rows: r.rows?.length ?? 0, mode: "read",
    seconds: r.total_ms / 1000, engine: "clickhouse" as Engine }, ...h].slice(0, 50)), [setHist]));
  const setEngine = (engine: Engine) => setTabs((ts) => ts.map((t) => (t.id === tab.id
    ? { ...t, engine, sql: !t.sql.trim() || t.sql === SAMPLE || CH_SAMPLES.some(([, x]) => x === t.sql) ? (engine === "clickhouse" ? CH_SAMPLES[0][1] : SAMPLE) : t.sql } : t)));

  const onDone = useCallback((s: QueryState, st: Started) => setHist((h) => [{
    sql: st.sql, at: new Date().toISOString(), state: s.state, scanned: s.scanned_bytes, rows: s.rows?.length ?? 0,
    mode: st.kind ? "write" : "read", seconds: (s.total_ms ?? 0) / 1000,
  }, ...h].slice(0, 50)), [setHist]);
  const q = useSql(onDone);
  const classify = useMutation({ mutationFn: (sql: string) => post<Verdict>("/api/data/query/classify", { sql }) });

  // ?sql=... (từ trang chi tiết bảng: truy vấn tại snapshot, xem trước): mở tab mới với câu đó
  useEffect(() => {
    const s = sp.get("sql");
    if (!s) return;
    const id = newId();
    const engine: Engine = sp.get("engine") === "ch" ? "clickhouse" : "athena";
    setTabs((ts) => [...ts, { id, title: titleOf(s), sql: s, engine }]);
    setActive(id);
    setSp({}, { replace: true });
  }, [sp, setSp, setTabs, setActive]);

  const selected = () => {
    const el = area.current;
    if (el && el.selectionEnd > el.selectionStart) return el.value.slice(el.selectionStart, el.selectionEnd);
    return tab.sql;
  };
  const run = async () => {
    const sql = selected().trim();
    if (sql.length < 4) return;
    if (isCh) { ch.run(sql); return; }
    if (mode === "read") { q.run(sql); return; }
    const v = await classify.mutateAsync(sql);
    if (v.kind === "read" && !v.blocked) { q.run(sql); return; }
    setTyped("");
    setAsk({ sql, v });
  };
  const insert = (text: string) => {
    const el = area.current;
    if (!el) { setSql(tab.sql + text); return; }
    const a = el.selectionStart, b = el.selectionEnd;
    setSql(tab.sql.slice(0, a) + text + tab.sql.slice(b));
    requestAnimationFrame(() => { el.focus(); el.setSelectionRange(a + text.length, a + text.length); });
  };
  const pick = (db: string, t: string) => { const s = `SELECT *\nFROM ${db}.${t}\nLIMIT 100`; setSql(s); if (isCh) ch.run(s); else q.run(s); };
  const addTab = () => { const id = newId(); setTabs((ts) => [...ts, { id, title: `Câu ${ts.length + 1}`, sql: "", engine: tab.engine }]); setActive(id); };
  const closeTab = (id: string) => setTabs((ts) => {
    const rest = ts.filter((t) => t.id !== id);
    if (!rest.length) return [{ id: "t1", title: "Câu 1", sql: "" }];
    if (id === active) setActive(rest[0].id);
    return rest;
  });
  const save = () => {
    const name = window.prompt("Tên câu truy vấn", tab.title);
    if (name) setSaved((s) => [{ name, sql: tab.sql, at: new Date().toISOString() }, ...s.filter((x) => x.name !== name)].slice(0, 100));
  };
  const open = (sql: string, title?: string, engine?: Engine) => { const id = newId(); setTabs((ts) => [...ts, { id, title: title ?? titleOf(sql), sql, engine }]); setActive(id); };
  const stepup = isStepUp(q.error);

  return (
    <Page title="Dữ liệu" lead={<>Bảng và cột bạn được phép đọc, theo vai trò của tài khoản. Chạy được <code>SELECT</code> / <code>WITH</code> (tự thêm <code>LIMIT 100000</code>, hiện từng trang 1.000 dòng, Tải CSV ra hết),
      <code>EXPLAIN</code>, <code>DESCRIBE</code>, <code>SHOW</code>{platform && <>; chế độ <b>Ghi</b> cho <code>CREATE</code> / <code>INSERT</code> / <code>MERGE</code> / <code>UPDATE</code> / <code>DELETE</code> / <code>OPTIMIZE</code></>}.
      Câu chạy lâu không bị cắt; rời trang thì câu đang chạy bị huỷ.</>}
      actions={<Tag tone={platform ? "good" : "plain"}>{cat.data?.role ?? (platform ? "Data engineer" : "Nhân viên")}</Tag>}>
      <div className="data">
        {isCh ? <Load q={chCat} lines={8}>{(c) => <Tree ch cat={chCatalog(c)} onPick={pick} onInsert={insert} />}</Load>
          : <Load q={cat} lines={8}>{(c) => <Tree cat={c} onPick={pick} onInsert={insert} />}</Load>}
        <section className="panel sql">
          <div className="sql-tabs" role="tablist">
            {tabs.map((t) => <span key={t.id} className={t.id === tab.id ? "on" : ""}>
              <button type="button" role="tab" aria-selected={t.id === tab.id} onClick={() => setActive(t.id)}>{t.engine === "clickhouse" && <small>CH · </small>}{t.title}</button>
              <button type="button" className="x" aria-label={`Đóng ${t.title}`} onClick={() => closeTab(t.id)}>×</button></span>)}
            <button type="button" className="link" onClick={addTab}>+ Tab</button>
            <span className="grow" />
            <button type="button" className={side === "history" ? "link on" : "link"} onClick={() => setSide(side === "history" ? "none" : "history")}>Lịch sử ({hist.length})</button>
            <button type="button" className={side === "saved" ? "link on" : "link"} onClick={() => setSide(side === "saved" ? "none" : "saved")}>Đã lưu ({saved.length})</button>
          </div>
          {side === "history" && <div className="sql-side">{hist.length ? <table><tbody>{hist.map((h, i) => <tr key={i}>
            <td><code className="sql-line">{h.sql}</code><small>{when(h.at)} · {h.mode === "write" ? "ghi · " : ""}{h.state} · {int(h.rows)} dòng · quét {size(h.scanned)}</small></td>
            <td className="actions"><button type="button" className="link" onClick={() => open(h.sql, undefined, h.engine)}>Mở</button></td></tr>)}</tbody></table>
            : <p className="note">Chưa có câu nào. Lịch sử lưu trong trình duyệt này (50 câu gần nhất).</p>}
            {hist.length > 0 && <button type="button" className="link" onClick={() => setHist([])}>Xoá lịch sử</button>}</div>}
          {side === "saved" && <div className="sql-side">{saved.length ? <table><tbody>{saved.map((s) => <tr key={s.name}>
            <td><b>{s.name}</b><code className="sql-line">{s.sql}</code></td>
            <td className="actions"><button type="button" className="link" onClick={() => open(s.sql, s.name)}>Mở</button>
              <button type="button" className="link" onClick={() => setSaved((x) => x.filter((y) => y.name !== s.name))}>Xoá</button></td></tr>)}</tbody></table>
            : <p className="note">Chưa lưu câu nào. Bấm "Lưu câu" để giữ câu hay dùng (lưu trong trình duyệt này).</p>}</div>}
          <textarea ref={area} id="sql" rows={9} spellCheck={false} value={tab.sql} aria-label="Câu truy vấn"
            onChange={(e) => { setSql(e.target.value); if (tab.title.startsWith("Câu ")) setTabs((ts) => ts.map((t) => (t.id === tab.id ? { ...t, title: titleOf(e.target.value) } : t))); }}
            onKeyDown={(e) => { if ((e.ctrlKey || e.metaKey) && e.key === "Enter") void run(); }} />
          <div className="actions">
            <button type="button" className={mode === "write" && !isCh ? "danger" : "primary"} disabled={q.start.isPending || classify.isPending || ch.running || tab.sql.trim().length < 4}
              onClick={() => void run()}>{q.running || ch.running ? "Đang chạy…" : mode === "write" && !isCh ? "Chạy ở chế độ ghi" : "Chạy (Ctrl+Enter)"}</button>
            <button type="button" onClick={save} disabled={!tab.sql.trim()}>Lưu câu</button>
            {platform && <span className="seg" role="radiogroup" aria-label="Engine">
              <button type="button" role="radio" aria-checked={!isCh} className={!isCh ? "on" : ""} onClick={() => setEngine("athena")}>Athena (lake)</button>
              <button type="button" role="radio" aria-checked={isCh} className={isCh ? "on" : ""} onClick={() => setEngine("clickhouse")}>ClickHouse (realtime)</button></span>}
            {platform && !isCh && <span className="seg" role="radiogroup" aria-label="Chế độ">
              <button type="button" role="radio" aria-checked={mode === "read"} className={mode === "read" ? "on" : ""} onClick={() => setMode("read")}>Đọc</button>
              <button type="button" role="radio" aria-checked={mode === "write"} className={mode === "write" ? "on warn" : ""} onClick={() => setMode("write")}>Ghi</button></span>}
            <small>Bôi đen một đoạn để chỉ chạy đoạn đó.</small>
          </div>
          {isCh && <p className="note">ClickHouse realtime trên máy Kafka, database <code>rt</code>: chỉ đọc (tối đa 30 giây, 256 MB mỗi câu, tự thêm <code>LIMIT 10000</code>).
            Mẫu: {CH_SAMPLES.map(([label, sql]) => <button key={label} type="button" className="link" onClick={() => setSql(sql)}>{label}</button>)}
            · <a href={chExplore(tab.sql)} target="_blank" rel="noopener">Mở trong Grafana Explore</a></p>}
          {mode === "write" && !isCh && <Notice tone="warn" title="Chế độ ghi: thay đổi dữ liệu thật trong lake">
            Cần vừa xác thực lại (mật khẩu + mã TOTP) trong 60 phút gần nhất. Không xoá được database, không xoá bảng ngoài <code>sandbox</code>, không cấp quyền. Mỗi câu ghi vào nhật ký truy cập và CloudTrail kèm tên bạn.
            Thử nghiệm thì tạo bảng trong <code>sandbox</code>.</Notice>}
          {classify.error && <Notice tone="bad" title={classify.error.message} />}
          {isCh ? <ChOutput q={ch} /> : stepup ? <StepUp /> : <SqlOutput q={q} />}
          {q.started?.kind && q.s?.state === "SUCCEEDED" && <Notice tone="good" title={`Đã chạy: ${q.started.kind} ${q.started.target ?? ""}`} />}
        </section>
      </div>
      <Confirm open={!!ask} title={ask?.v.blocked ? "Không chạy được câu này" : `${ask?.v.label ?? "Ghi"}: ${ask?.v.target ?? ""}`}
        action={ask?.v.blocked ? "Đóng" : "Chạy"} busy={q.start.isPending}
        onNo={() => setAsk(null)}
        onYes={() => {
          if (!ask || ask.v.blocked) { setAsk(null); return; }
          if (ask.v.confirm && typed.trim().toLowerCase() !== ask.v.confirm.toLowerCase()) return;
          q.run(ask.sql, { mode: "write", confirm: typed.trim() });
          setAsk(null);
        }}>
        {ask?.v.blocked ? <Notice tone="bad" title={ask.v.blocked} /> : <>
          <p>Câu này <b>thay đổi dữ liệu</b> của <code>{ask?.v.target ?? "lake"}</code>, chạy bằng quyền data engineer dưới tên bạn.</p>
          <pre className="code">{ask?.sql}</pre>
          {ask?.v.confirm && <label>Không có <code>WHERE</code>: ảnh hưởng <b>cả bảng</b>. Gõ lại <code>{ask.v.confirm}</code> để xác nhận
            <input value={typed} onChange={(e) => setTyped(e.target.value)} autoFocus /></label>}
        </>}
      </Confirm>
    </Page>
  );
}
