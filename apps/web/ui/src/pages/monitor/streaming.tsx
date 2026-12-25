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
        <h2>Job của luồng</h2>
        <HealthTable rows={d.jobs} runs={[]} op={op} />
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
