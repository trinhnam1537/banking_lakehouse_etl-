// Streaming: luồng thẻ có chảy không, chậm ở đâu. Bật / tắt và lệnh trên máy Kafka nằm ở Workspace > Streaming.
import { useQuery } from "@tanstack/react-query";
import { Link } from "react-router-dom";
import { get, type Streaming as StreamingT } from "../../api";
import { Chart } from "../../charts";
import { dec, int, when } from "../../format";
import { useOperate } from "../../operate";
import { Load, Notice, Stat, Tag } from "../../ui";
import { IncidentList, MON_KEYS, OpDone } from "./common";
import { HealthTable } from "./runs";
import { StreamState } from "../stream-state";

export function Streaming() {
  const q = useQuery({ queryKey: ["mon", "stream"], queryFn: () => get<StreamingT>("/api/monitor/streaming"), refetchInterval: 60_000 });
  const op = useOperate(MON_KEYS);
  return <Load q={q} lines={6}>{(d) => {
    const batches = d.hourly.reduce((n, h) => n + h.batches, 0), bad = d.hourly.reduce((n, h) => n + h.failed, 0);
    const last = d.jobs.find((j) => j.id.startsWith("src."))?.last_ok_at;
    return <>
      <OpDone op={op} />
      {d.state === "flowing" ? <Notice tone="good" title="Luồng thẻ đang chảy">Kafka → kafka-sink (5 phút một lô) → landing → silver <code>cards_authorization</code>.</Notice>
        : d.state === "idle" ? <Notice tone="warn" title="Máy Kafka bật nhưng không có lô mới trong 15 phút">
            Streaming đang tắt (<code>streaming.sh stop</code>) hoặc kafka-sink lỗi. Kiểm trạng thái unit và consumer lag ở <Link to="/streaming">Workspace › Streaming</Link>; lô thành công cuối {when(last)}.</Notice>
        : <Notice title="Máy Kafka đang tắt">Bật máy theo runbook khởi động, rồi bật luồng ở <Link to="/streaming">Workspace › Streaming</Link>.</Notice>}
      <dl className="stats">
        <Stat label="Bản ghi 24 giờ" value={int(d.records_24h)} />
        <Stat label="Lô 24 giờ" value={int(batches)} sub={bad ? <Tag tone="bad">{bad} lô lỗi</Tag> : "không lô nào lỗi"} />
        <Stat label="Độ trễ lô" value={d.minutes_since_batch == null ? "–" : `${dec(d.minutes_since_batch, 0)} phút`} sub="từ lô cuối tới giờ (bình thường dưới 10 phút)" />
        <Stat label="Máy Kafka" value={d.machine ? (d.machine.state === "running" ? "Đang chạy" : d.machine.state) : "–"} sub={d.machine ? `${d.machine.type}${d.machine.spot ? " · spot (có thể bị thu hồi)" : ""}` : undefined} />
      </dl>
      {d.machine?.state === "running" && <StreamState compact />}
      <section className="panel">
        <h2>Cần xử lý</h2>
        <IncidentList items={d.incidents} op={op} empty={<Notice tone="good" title="Không có sự cố nào của luồng streaming." />} />
      </section>
      <section className="panel">
        {d.hourly.length ? <Chart title="Bản ghi mỗi giờ (24 giờ qua)" rows={d.hourly} x="hour" kind="bar" fmt={(v) => int(v)} xLabel={(x) => `${x.slice(11, 13)}h`}
          series={[{ key: "records", label: "Bản ghi", color: "var(--s1)" }]} note="Cột thấp dần hoặc trống giữa chừng: producer chậm hoặc kafka-sink dừng." />
          : <Notice title="Không có lô nào trong 24 giờ">Biểu đồ thông lượng trống vì luồng đang tắt.</Notice>}
      </section>
      <section className="panel">
        <h2>Luồng staging: Kafka → Iceberg → DynamoDB</h2>
        <p className="muted">Bảng <code>stg_stream.card_events</code> chỉ append, giữ 7 ngày, không có cột cá nhân. DynamoDB: trạng thái từng giao dịch và hồ sơ thẻ (số giao dịch 1 giờ / 24 giờ) cho tra cứu tức thời.</p>
        <div className="scroll"><table className="runs">
          <thead><tr><th>Job</th><th>Ghi vào</th><th>Lần ghi cuối</th><th className="num">Bản ghi 24 giờ</th><th className="num">Độ trễ</th><th>Trạng thái</th></tr></thead>
          <tbody>{(d.stage ?? []).map((j) => <tr key={j.id}>
            <td><Link to={`/streaming/${j.id.replace(/^stm\./, "")}`}><b>{j.label}</b></Link><br /><small className="muted">{j.id} · {j.unit}</small></td>
            <td><code>{j.target}</code></td>
            <td>{j.last_at ? <>{when(j.last_at)}<br /><small className="muted">{dec(j.minutes_ago ?? 0, 0)} phút trước</small></> : "–"}</td>
            <td className="num">{int(j.records_24h)}</td>
            <td className="num">{j.lag_seconds == null ? "–" : `${dec(j.lag_seconds, 0)} giây`}</td>
            <td>{j.state === "ok" ? <Tag tone="good">đang chạy</Tag> : j.state === "bad" ? <span title={j.err ?? ""}><Tag tone="bad">lỗi</Tag></span> : <Tag>không chạy</Tag>}
              {j.failed_24h ? <small className="muted"> {j.failed_24h} lần lỗi / 24 giờ</small> : null}</td>
          </tr>)}</tbody>
        </table></div>
      </section>
      <section className="panel">
        <h2>Job của luồng (batch)</h2>
        <p className="note">Job ghi lô vào lake: kafka-sink (<code>src.cards_authorizations</code>, systemd trên máy Kafka, 5 phút/lần) và silver
          (<code>slv.cards_authorization</code>, Lambda → Step Functions → Glue). Mở một dòng để xem từng lần chạy và link Step Functions / Glue.
          Job chạy liên tục (producer, Kafka → Iceberg, Iceberg → DynamoDB, ClickHouse) ở bảng "Luồng staging" phía trên và trang <Link to="/streaming">Workspace › Streaming</Link>.</p>
        <HealthTable rows={d.jobs} runs={d.runs ?? []} op={op} />
      </section>
      <section className="panel">
        <h2>Xem sâu hơn</h2>
        <ul className="links">
          <li><a href="/grafana/" target="_blank" rel="noreferrer">Grafana ↗</a> <small>dashboard gian lận realtime, thông lượng Kafka</small></li>
          <li><a href="/kafka-console/" target="_blank" rel="noreferrer">Redpanda Console ↗</a> <small>topic, consumer group, lag từng partition</small></li>
          <li><Link to="/streaming">Workspace › Streaming</Link> <small>bật / tắt luồng, trạng thái unit, consumer lag (lệnh SSM, cần xác thực lại)</small></li>
        </ul>
      </section>
      {op.dialog}
    </>;
  }}</Load>;
}
