// Tình trạng thật trên máy Kafka: job streaming nào đang bật, container, ClickHouse (bảng, độ tươi, cảnh báo), consumer lag.
// Lấy bằng một lệnh SSM cố định chỉ đọc (GET /api/ws/streaming/state), không cần đăng nhập lại; app nhớ 20 giây.
import { useQuery } from "@tanstack/react-query";
import { Link } from "react-router-dom";
import { get, type WsStreamState } from "../api";
import { dec, int, when } from "../format";
import { Load, Notice, Stat, Tag } from "../ui";

/** Unit systemd -> trang job (stream-job.tsx; kafka-sink là job sourcing src.cards_authorizations). */
const UNIT_PAGE: [string, string][] = [["fingraph-cards-stream", "/streaming/cards_producer"], ["fingraph-stream-iceberg", "/streaming/card_events_iceberg"],
  ["fingraph-stream-dynamo", "/streaming/card_profile_dynamo"], ["fingraph-kafka-sink", "/jobs/src.cards_authorizations"]];
const unitPage = (unit: string) => UNIT_PAGE.find(([p]) => unit.startsWith(`${p}.`))?.[1];

// Trình truy vấn ClickHouse = Grafana Explore trên datasource clickhouse-rt (user `grafana`, profile readonly_rt:
// chỉ đọc, 30 giây, 256 MB mỗi truy vấn). Đi qua proxy /grafana/ của app nên dùng đúng đăng nhập hiện tại.
export const CH_SAMPLES: [string, string][] = [
  ["Giao dịch mới nhất", "SELECT event_ts, trans_num, cc_num_masked, merchant, category, amt, city, ingested_at\nFROM rt.card_events\nORDER BY ingested_at DESC\nLIMIT 100"],
  ["Cảnh báo gian lận 1 giờ", "SELECT created_at, rule, severity, score, cc_num_masked, amt, merchant, detail\nFROM rt.card_alerts\nWHERE created_at > now() - INTERVAL 1 HOUR\nORDER BY created_at DESC\nLIMIT 200"],
  ["Thông lượng và độ trễ theo phút", "SELECT toStartOfMinute(ingested_at) AS minute, count() AS rows,\n  quantile(0.95)(dateDiff('millisecond', toDateTime64(event_ts, 3), ingested_at)) AS p95_ms\nFROM rt.card_events\nWHERE ingested_at > now() - INTERVAL 1 HOUR\nGROUP BY minute ORDER BY minute"],
  ["Consumer lag", "SELECT ts, grp, topic, partition, lag\nFROM rt.consumer_lag\nWHERE ts > now() - INTERVAL 30 MINUTE\nORDER BY ts DESC\nLIMIT 200"],
  ["Bảng trong rt", "SELECT name, engine, total_rows, formatReadableSize(total_bytes) AS size\nFROM system.tables WHERE database = 'rt' ORDER BY name"],
];
export const chEditor = (sql = CH_SAMPLES[0][1]) => `/du-lieu?engine=ch&sql=${encodeURIComponent(sql)}`;
export const chExplore = (sql = CH_SAMPLES[0][1]) => `/grafana/explore?schemaVersion=1&orgId=1&panes=${encodeURIComponent(JSON.stringify({
  ch: { datasource: "clickhouse-rt", range: { from: "now-1h", to: "now" },
    queries: [{ refId: "A", datasource: { type: "grafana-clickhouse-datasource", uid: "clickhouse-rt" }, editorType: "sql", queryType: "table", format: 1, rawSql: sql }] },
}))}`;

const utc = (s?: string | null) => (s ? `${s.replace(" ", "T")}Z` : null);   // ClickHouse trả giờ UTC không có Z
const mb = (b?: number | null) => (b == null ? "–" : b < 1e6 ? `${dec(b / 1e3, 0)} KB` : `${dec(b / 1e6, 1)} MB`);
const ago = (iso?: string | null) => {
  if (!iso) return "–";
  const m = (Date.now() - new Date(iso).getTime()) / 60_000;
  return m < 1 ? "vừa xong" : m < 90 ? `${dec(m, 0)} phút trước` : m < 48 * 60 ? `${dec(m / 60, 0)} giờ trước` : `${dec(m / 1440, 0)} ngày trước`;
};

export function StreamState({ compact = false }: { compact?: boolean }) {
  const q = useQuery({ queryKey: ["ws", "stream-state"], queryFn: () => get<WsStreamState>("/api/ws/streaming/state"), refetchInterval: 30_000 });
  return <Load q={q} lines={4}>{(d) => {
    if (!d.available) return <Notice tone="warn" title="Không đọc được tình trạng">Máy Kafka {d.machine_state ?? "không có"}: bật máy rồi tải lại.</Notice>;
    const ch = d.clickhouse, ev = ch.events, jobsOn = d.units.filter((u) => u.on).length;
    const lag = d.groups.reduce((n, g) => n + (g.lag ?? 0), 0);
    const alerts = ch.alerts_24h.reduce((n, a) => n + (a.count ?? 0), 0);
    return <>
      <dl className="stats">
        <Stat label="Luồng streaming" value={d.flag ? <Tag tone="good">Đang bật</Tag> : <Tag tone="warn">Đang tắt</Tag>}
          sub={d.flag ? `bật lúc ${when(d.flag_since)}` : "streaming.sh stop: producer và consumer dừng"} />
        <Stat label="Job đang chạy" value={`${jobsOn} / ${d.units.length}`} sub="unit systemd trên máy Kafka" />
        <Stat label="ClickHouse ingest" value={ch.ingest_on == null ? <Tag tone="bad">không đọc được</Tag> : ch.ingest_on ? <Tag tone="good">đang đọc Kafka</Tag> : <Tag tone="warn">ngừng đọc</Tag>}
          sub={ev ? `bản ghi cuối ${ago(utc(ev.last_ingested_at))}` : undefined} />
        <Stat label="Consumer lag" value={int(lag)} sub={`${d.groups.length} group · tin chưa đọc`} />
        <Stat label="Cảnh báo 24 giờ" value={int(alerts)} sub="luật gian lận trong ClickHouse" />
      </dl>
      <div className="two">
        <section className="panel"><h2>Job streaming</h2>
          <div className="scroll"><table>
            <thead><tr><th>Job</th><th>Trạng thái</th><th>Tự bật</th><th>Chạy từ</th></tr></thead>
            <tbody>{d.units.map((u) => <tr key={u.unit}>
              <td>{unitPage(u.unit) ? <Link to={unitPage(u.unit)!}>{u.label}</Link> : u.label}<br /><small><code>{u.unit}</code></small></td>
              <td>{u.on ? <Tag tone="good">{u.kind === "timer" ? "lịch đang bật" : "đang chạy"}</Tag>
                : <Tag tone={d.flag && u.kind !== "service" ? "bad" : "plain"}>{u.active}</Tag>}</td>
              <td>{u.enabled}</td><td>{u.since ? when(u.since) : "–"}</td></tr>)}</tbody>
          </table></div>
          <p className="note">Unit <code>.service</code> chạy theo lịch (<code>static</code>) chỉ "đang chạy" trong lúc xử lý một lô; xem lịch ở dòng <code>.timer</code>.</p>
          <h3>Container (luôn chạy)</h3>
          <p>{d.containers.map((c) => <Tag key={c.name} tone={c.on ? "good" : "bad"}>{c.name.replace(/^fingraph-|-1$/g, "")}: {c.status}</Tag>)}</p>
          <h3>Consumer group</h3>
          {d.groups.length ? <table><thead><tr><th>Group</th><th>Trạng thái</th><th className="num">Lag</th></tr></thead>
            <tbody>{d.groups.map((g) => <tr key={g.group}><td><code>{g.group}</code></td><td>{g.state ?? "–"}</td>
              <td className="num">{(g.lag ?? 0) > 1000 ? <Tag tone="warn">{int(g.lag)}</Tag> : int(g.lag)}</td></tr>)}</tbody></table>
            : <p className="note">Chưa có consumer group nào.</p>}
        </section>
        <section className="panel"><h2>ClickHouse (<code>rt</code>)</h2>
          <div className="actions">
            <Link className="button primary" to={chEditor()}>Truy vấn ClickHouse</Link>
            {CH_SAMPLES.slice(1).map(([label, sql]) => <Link key={label} className="button" to={chEditor(sql)}>{label}</Link>)}
          </div>
          <p className="note">Mở SQL editor của app (engine ClickHouse) với câu mẫu. Chỉ đọc: tối đa 30 giây, 256 MB mỗi truy vấn. Hoặc <a href={chExplore()} target="_blank" rel="noopener">Grafana Explore</a>.</p>
          {ch.error && <Notice tone="bad" title="ClickHouse báo lỗi">{ch.error}</Notice>}
          {ev && <dl className="stats">
            <Stat label="Sự kiện cuối" value={ago(utc(ev.last_event_ts))} sub={when(utc(ev.last_event_ts))} />
            <Stat label="Bản ghi 5 phút / 1 giờ" value={`${int(ev.rows_5m)} / ${int(ev.rows_1h)}`} />
            <Stat label="Độ trễ p95 (15 phút)" value={ev.p95_latency_ms == null ? "–" : `${dec(ev.p95_latency_ms / 1000, 1)} s`} sub="producer → ClickHouse" />
          </dl>}
          {!compact && <><h3>Bảng</h3>
            <div className="scroll"><table><thead><tr><th>Bảng</th><th className="num">Dòng</th><th className="num">Dung lượng</th></tr></thead>
              <tbody>{ch.tables.filter((t) => t.rows != null).map((t) => <tr key={t.name}><td><code>{t.name}</code></td>
                <td className="num">{int(t.rows)}</td><td className="num">{mb(t.bytes)}</td></tr>)}</tbody></table></div>
            <p><small>Luật, view và Kafka engine: </small>{ch.tables.filter((t) => t.rows == null).map((t) =>
              <Tag key={t.name}>{t.name}{t.name === "kafka_card_authorizations" ? (ch.ingest_on ? " · đang đọc" : " · ngừng đọc") : ""}</Tag>)}</p></>}
          <h3>Cảnh báo 24 giờ theo luật</h3>
          {ch.alerts_24h.length ? <table><thead><tr><th>Luật</th><th>Mức</th><th className="num">Số</th><th>Lần cuối</th></tr></thead>
            <tbody>{ch.alerts_24h.map((a) => <tr key={a.rule + a.severity}><td><code>{a.rule}</code></td>
              <td><Tag tone={a.severity === "high" ? "bad" : "warn"}>{a.severity}</Tag></td><td className="num">{int(a.count)}</td>
              <td>{when(utc(a.last_at))}</td></tr>)}</tbody></table> : <p className="note">Không có cảnh báo nào trong 24 giờ.</p>}
          {!compact && ch.recent.length > 0 && <><h3>10 cảnh báo mới nhất</h3>
            <div className="scroll"><table><thead><tr><th>Lúc</th><th>Luật</th><th>Thẻ</th><th className="num">Số tiền</th><th>Merchant</th></tr></thead>
              <tbody>{ch.recent.map((r, i) => <tr key={i}><td>{when(utc(r.created_at))}</td><td><code>{r.rule}</code></td><td>{r.card}</td>
                <td className="num">{dec(r.amt, 2)}</td><td>{r.merchant}</td></tr>)}</tbody></table></div></>}
        </section>
      </div>
      <p className="note">Đọc lúc {when(d.as_of)} từ máy Kafka (lệnh SSM chỉ đọc), tự làm mới 30 giây.</p>
    </>;
  }}</Load>;
}
