import { useQueryClient } from "@tanstack/react-query";
import { useEffect, useRef, useState, useSyncExternalStore } from "react";
import { useMe } from "../app";
import { ask, type AiEvent, type Source } from "../api";
import { numberCites, order, stripCites } from "../cite";
import { Md } from "../md";
import { Notice, Page } from "../ui";
import { recentCustomers } from "./customer";

type Turn = { q: string; steps: string[]; draft: string; text?: string; sources: Source[]; grounded?: boolean; error?: string };
type Kind = "data" | "help";

// Hội thoại nằm ngoài trang: đổi trang rồi quay lại vẫn còn, câu đang trả lời vẫn chạy tiếp. Mỗi trợ lý một hội thoại.
class Store {
  turns: Turn[] = [];
  stop: AbortController | null = null;
  subs = new Set<() => void>();
  constructor(readonly kind: Kind) {}
  set = (next: Turn[]) => { this.turns = next; this.subs.forEach((f) => f()); };
  last = (f: (t: Turn) => Turn) => this.set([...this.turns.slice(0, -1), f(this.turns[this.turns.length - 1])]);
  async run(q: string) {
    const ctl = new AbortController();
    this.stop = ctl;
    this.set([...this.turns, { q, steps: [], draft: "", sources: [] }]);
    const on = (e: AiEvent) => {
      if (this.stop !== ctl) return;
      this.last((t) => e.type === "text" ? { ...t, draft: t.draft + e.text } : e.type === "reset" ? { ...t, draft: "" }
        : e.type === "tool" ? { ...t, steps: t.steps.at(-1) === e.label ? t.steps : [...t.steps, e.label] }
        : e.type === "done" ? { ...t, text: e.text, sources: e.sources, grounded: e.grounded } : { ...t, error: e.text });
    };
    try { await ask(q, on, ctl.signal, this.kind === "help" ? "/api/help" : "/api/assistant"); }
    catch (e) { if (this.stop === ctl) this.last((t) => ({ ...t, error: ctl.signal.aborted ? "Đã dừng." : (e as Error).message })); }
    finally { if (this.stop === ctl) { this.stop = null; this.set([...this.turns]); } }
  }
}
const stores: Record<Kind, Store> = { data: new Store("data"), help: new Store("help") };

function Answer({ t, sql = false }: { t: Turn; sql?: boolean }) {
  if (t.error) return <Notice tone="bad" title={t.error} />;
  if (t.text === undefined) return (
    <div aria-live="polite">
      <ol className="steps">{t.steps.map((s, i) => <li key={i}>{s}</li>)}
        <li className="now">{t.draft ? "Đang viết, chưa kiểm trích dẫn" : t.steps.length ? "Đang xem kết quả" : "Đang tìm dữ liệu cần dùng"}</li></ol>
      {t.draft && <div className="draft"><Md text={stripCites(t.draft)} /></div>}
    </div>
  );
  const { text, ids } = numberCites(t.text), src = order(ids, t.sources);
  const jump = (id: string) => {
    const li = document.getElementById(`nguon-${id}`);
    li?.closest("details")?.setAttribute("open", "");
    li?.scrollIntoView({ block: "center", behavior: "smooth" });
  };
  return (
    <>
      {t.grounded === false && <Notice tone="warn" title="Câu trả lời không qua được kiểm tra trích dẫn">Đừng dùng làm căn cứ.</Notice>}
      <Md text={text} sql={sql} cite={(id, label) => {
        const s = src.find((x) => x.id === id);
        return <sup><a href={`#nguon-${id}`} title={s ? `${s.text} (${s.source})` : undefined} onClick={(e) => { e.preventDefault(); jump(id); }}>{label}</a></sup>;
      }} />
      {src.length > 0 && <details className="sources" open={src.length <= 4}><summary>{src.length} nguồn trong kho dữ liệu</summary>
        <ol>{src.map((s) => <li key={s.id} id={`nguon-${s.id}`}>{s.text}<small>{[s.source, s.tool].filter(Boolean).join(" · ")} · mã {s.id.slice(0, 8)}</small></li>)}</ol></details>}
    </>
  );
}

function Chat({ store, title, lead, samples, placeholder }: { store: Store; title: string; lead: string; samples: string[]; placeholder: string }) {
  const me = useMe(), qc = useQueryClient();
  const list = useSyncExternalStore((f) => { store.subs.add(f); return () => { store.subs.delete(f); }; }, () => store.turns);
  const [text, setText] = useState(""), end = useRef<HTMLDivElement>(null), busy = store.stop !== null;
  useEffect(() => { if (list.length) end.current?.scrollIntoView({ block: "end" }); }, [list.length, busy]);
  const send = (q: string) => {
    if (busy || q.trim().length < 3) return;
    setText("");
    void store.run(q.trim()).then(() => qc.invalidateQueries({ queryKey: ["me"] }));
  };
  return (
    <Page title={title} lead={lead}
      actions={list.length > 0 && !busy && <button type="button" onClick={() => store.set([])}>Xoá hội thoại</button>}>
      <div className="chat">
        {!list.length && <div className="jobs">{samples.map((s) => <button key={s} type="button" onClick={() => send(s)}>{s}</button>)}</div>}
        {list.map((t, i) => <article key={i}><h2>{t.q}</h2><Answer t={t} sql={store.kind === "help"} /></article>)}
        <div ref={end} />
      </div>
      <form className="ask" onSubmit={(e) => { e.preventDefault(); send(text); }}>
        <textarea value={text} rows={2} maxLength={1000} aria-label="Câu hỏi" placeholder={placeholder} onChange={(e) => setText(e.target.value)}
          onKeyDown={(e) => { if (e.key === "Enter" && !e.shiftKey && !e.nativeEvent.isComposing) { e.preventDefault(); send(text); } }} />
        {busy ? <button type="button" onClick={() => store.stop?.abort()}>Dừng</button>
          : <button className="primary" disabled={text.trim().length < 3 || (me.signed_in && me.ai_left === 0)}>Hỏi</button>}
        <small>{me.signed_in ? `Còn ${me.ai_left}/${me.ai_limit} câu hôm nay (dùng chung hai trợ lý). ` : ""}Thường mất 10–40 giây.</small>
      </form>
    </Page>
  );
}

export function Assistant() {
  const me = useMe(), ops = me.mode === "platform";
  const who = recentCustomers()[0]?.id ?? "874";
  const samples = ops
    ? ["Hôm nay hệ thống có ổn không? Job nào lỗi, vì sao?", "Luồng streaming thẻ có đang trễ không? Lag bao nhiêu?",
      "Checkpoint của src.corebank_trans đang ở mốc nào?", "Bảng silver nào đang quá hạn độ tươi, ảnh hưởng tới đâu?", `Khách ${who} nên được chào sản phẩm gì, vì sao?`]
    : [`Khách ${who} nên được chào sản phẩm gì, vì sao?`, `Vì sao không chào thẻ vàng cho khách ${who}?`, "Có bao nhiêu khách đang giữ sản phẩm tín dụng?"];
  return <Chat store={stores.data} title="Trợ lý dữ liệu" samples={samples}
    lead={ops
      ? "Hỏi về khách hàng lẫn vận hành: job, lần chạy lỗi, log, checkpoint, độ tươi bảng, streaming, SQL trên lake và ClickHouse. Trợ lý chỉ đọc; chạy, dừng, sửa checkpoint vẫn bấm trên trang Job. Mỗi câu hỏi là độc lập."
      : "Trả lời từ dữ liệu bạn được phép xem, kèm nguồn. Mỗi câu hỏi là độc lập: hãy nêu đủ mã khách trong từng câu."}
    placeholder={ops ? "Ví dụ: Vì sao src.corebank_trans lỗi lần chạy cuối?" : `Ví dụ: Khách ${who} đang giữ sản phẩm nào?`} />;
}

export function HelpAssistant() {
  const ops = useMe().mode === "platform";
  const samples = ops
    ? ["Muốn kéo lại dữ liệu của một job sourcing từ 3 ngày trước thì làm thế nào?", "Thêm một nguồn file Excel mới trên OneDrive cần những bước nào?",
      "Viết câu SQL ClickHouse xem số cảnh báo gian lận theo luật trong 1 giờ qua", "Job silver lỗi thì xem log ở đâu và chạy lại thế nào?"]
    : ["Dữ liệu giao dịch thẻ nằm ở bảng nào, có những cột gì?", "Viết giúp câu SQL đếm số khách theo vùng trên dữ liệu Berka",
      "Trang Cảnh báo rửa tiền dùng thế nào, mức cao và trung bình khác nhau ra sao?", "Làm sao tải kết quả truy vấn ra file CSV?"];
  return <Chat store={stores.help} title="Trợ lý sử dụng" samples={samples}
    lead="Hỏi cách dùng hệ thống: trang nào làm việc gì, quy trình thao tác, dữ liệu nằm ở bảng nào, nhờ viết hoặc sửa câu SQL. Trợ lý trả lời từ tài liệu và danh mục dữ liệu, không đọc dữ liệu; câu SQL được kiểm bằng EXPLAIN, bấm “Mở trong SQL editor” để tự chạy."
    placeholder={ops ? "Ví dụ: Lùi checkpoint của một job thế nào?" : "Ví dụ: Bảng nào có thông tin khoản vay?"} />;
}
