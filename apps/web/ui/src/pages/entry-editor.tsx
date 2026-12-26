// Sửa entry YAML trên app: kiểm như CI -> xem khác biệt -> lưu hotfix (xác thực lại) xuống bảng cấu hình; hoặc đồng bộ lại bản trên main.
// Main là nguồn sự thật: lần deploy sau CI ghi đè bản hotfix. Muốn giữ thay đổi thì mở pull request.
import { useMutation, useQuery } from "@tanstack/react-query";
import { useEffect, useState } from "react";
import { get, post, type WsConfig, type WsConfigCheck } from "../api";
import { when } from "../format";
import type { useOperate } from "../operate";
import { Load, Notice, Tag } from "../ui";

function Diff({ lines }: { lines: string[] }) {
  if (!lines.length) return <p className="note">Không khác.</p>;
  return <pre className="code diff">{lines.map((l, i) => <span key={i} className={l.startsWith("+") && !l.startsWith("+++") ? "add"
    : l.startsWith("-") && !l.startsWith("---") ? "del" : l.startsWith("@@") ? "hunk" : ""}>{l}{"\n"}</span>)}</pre>;
}

export function EntryEditor({ id, op }: { id: string; op: ReturnType<typeof useOperate> }) {
  const q = useQuery({ queryKey: ["ws", "cfg", id], queryFn: () => get<WsConfig>(`/api/ws/jobs/${id}/config`) });
  const [text, setText] = useState<string | null>(null);   // null = đang xem, chuỗi = đang sửa
  const check = useMutation({ mutationFn: (y: string) => post<WsConfigCheck>(`/api/ws/jobs/${id}/config/check`, { yaml: y }) });
  useEffect(() => { if (op.result && "sha" in op.result) { setText(null); check.reset(); void q.refetch(); } }, [op.result]);  // eslint-disable-line react-hooks/exhaustive-deps
  return <Load q={q} lines={6}>{(c) => {
    const editing = text != null;
    const save = () => op.ask({
      title: "Lưu hotfix cấu hình?", action: "Lưu hotfix", path: `/api/ws/jobs/${id}/config`, body: { yaml: text, expect_sha: c.sha ?? "" },
      text: <><p>Ghi thẳng bảng cấu hình: lần chạy tiếp theo của <b>{c.name}</b> đọc bản này.</p>
        <p>Lần deploy main sau, CI <b>ghi đè</b> bản hotfix bằng YAML trên main. Muốn giữ thì mở pull request.</p>
        {check.data?.warnings.map((w) => <Notice key={w} tone="warn" title={w} />)}</>,
    });
    const resync = () => op.ask({
      title: "Đồng bộ lại từ main?", action: "Đồng bộ lại", path: `/api/ws/jobs/${id}/config/resync`, body: { expect_sha: c.sha ?? "" },
      text: <p>Bỏ bản đang chạy, ghi lại YAML trên main (bản đóng gói trong lần deploy hiện tại).</p>,
    });
    return <section className="panel"><h2>Cấu hình (entry YAML)
      {c.origin === "hotfix" ? <Tag tone="warn">Hotfix, lệch main</Tag> : c.differs ? <Tag tone="warn">Lệch main</Tag> : <Tag tone="good">Đúng main</Tag>}</h2>
      {c.origin === "hotfix" && <Notice tone="warn" title={`Đang chạy bản hotfix của ${c.hotfix_by ?? "?"} · ${when(c.hotfix_at)}`}>
        Lần deploy main sau sẽ ghi đè. Đưa thay đổi vào <code>{c.path}</code> bằng pull request nếu muốn giữ.</Notice>}
      {c.differs && <details><summary>Khác biệt so với main ({c.diff_main.length} dòng)</summary><Diff lines={c.diff_main} /></details>}
      <div className="actions">
        {!editing && <button type="button" className="primary" onClick={() => setText(c.yaml)}>Sửa</button>}
        {editing && <>
          <button type="button" disabled={check.isPending} onClick={() => check.mutate(text)}>{check.isPending ? "Đang kiểm…" : "Kiểm tra"}</button>
          <button type="button" className="primary" disabled={!check.data?.changed || check.isPending} title={check.data ? "" : "Kiểm tra trước khi lưu"}
            onClick={save}>Lưu hotfix</button>
          <button type="button" onClick={() => { setText(null); check.reset(); }}>Huỷ</button>
        </>}
        {(c.differs || c.origin === "hotfix") && c.main_yaml && <button type="button" onClick={resync}>Đồng bộ lại từ main</button>}
        {c.github_edit && <a className="button" href={c.github_edit} target="_blank" rel="noreferrer">Mở pull request trên GitHub</a>}
        {c.path && <small><code>{c.path}</code> · sha {c.sha?.slice(0, 10)}</small>}
      </div>
      {editing ? <>
        <textarea className="code" rows={Math.min(40, Math.max(12, text.split("\n").length + 2))} spellCheck={false} value={text}
          onChange={(e) => { setText(e.target.value); check.reset(); }} aria-label="Nội dung YAML" />
        <p className="note">Lịch chạy (<code>schedule</code>) và cỡ máy (<code>runtime</code>) do Terraform đọc lúc apply: hotfix không đổi được hai khối này.</p>
        {check.error && <Notice tone="bad" title={check.error.message} />}
        {check.data && !check.data.changed && <Notice title="Không có thay đổi so với bản đang chạy." />}
        {check.data?.changed && <><Notice tone="good" title="Hợp lệ theo bộ kiểm của CI.">Khác biệt so với bản đang chạy:</Notice>
          {check.data.warnings.map((w) => <Notice key={w} tone="warn" title={w} />)}<Diff lines={check.data.diff} /></>}
      </> : <pre className="code">{c.yaml}</pre>}
    </section>;
  }}</Load>;
}
