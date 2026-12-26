// Dòng dữ liệu quanh một nút (bảng / entry / transform): cột theo khoảng cách, trái là nguồn, phải là nơi dùng.
import { useQuery } from "@tanstack/react-query";
import { Link } from "react-router-dom";
import { get, type Lineage as L, type LineageNode } from "./api";
import { Load, Notice } from "./ui";

const KIND: Record<LineageNode["kind"], string> = { src: "Nguồn", slv: "Silver", table: "Bảng", transform: "Transform", app: "Trang app" };

function href(n: LineageNode): string | null {
  if (n.kind === "table") { const [db, t] = n.label.split("."); return t && !n.label.startsWith("landing/") ? `/du-lieu/bang/${db}/${t}` : null; }
  if (n.kind === "src" || n.kind === "slv") return n.entry ? `/jobs/${n.entry}` : null;
  if (n.kind === "transform") return n.job ? `/jobs/${n.job}` : null;
  return n.path ?? null;
}

export function Lineage({ node }: { node: string }) {
  const q = useQuery({ queryKey: ["lineage", node], queryFn: () => get<L>(`/api/data/lineage?node=${encodeURIComponent(node)}`), staleTime: 300_000 });
  return <Load q={q} lines={4}>{(g) => {
    if (!g.nodes.length) return <Notice title="Chưa có trong sơ đồ dòng dữ liệu">Bảng không do entry silver hay transform đã khai nào ghi, và không trang app nào đọc.</Notice>;
    const levels = [...new Set(g.nodes.map((n) => n.level ?? 0))].sort((a, b) => a - b);
    const ins = (id: string) => g.edges.filter((e) => e.to === id).length, outs = (id: string) => g.edges.filter((e) => e.from === id).length;
    return <>
      <p className="note">Trái: dữ liệu đến từ đâu. Phải: ai dùng. Bấm một ô để mở bảng / job / trang. Transform khai tay trong <code>apps/web/lineage.py</code>;
        ontology lấy bảng đọc từ mapping.</p>
      <div className="lineage" role="list">{levels.map((lv) => <div key={lv} className="lineage-col">
        <h4>{lv < 0 ? `Nguồn ${-lv}` : lv === 0 ? "Đang xem" : `Dùng ${lv}`}</h4>
        {g.nodes.filter((n) => (n.level ?? 0) === lv).map((n) => {
          const to = href(n);
          const body = <><small>{KIND[n.kind]}{n.layer && n.kind === "table" ? ` · ${n.layer}` : ""}{n.enabled === false ? " · tắt" : ""}</small><b>{n.label}</b>
            <small>{ins(n.id) ? `← ${ins(n.id)}` : ""}{ins(n.id) && outs(n.id) ? " · " : ""}{outs(n.id) ? `${outs(n.id)} →` : ""}</small></>;
          return <div key={n.id} role="listitem" className={`lineage-node k-${n.kind}${n.id === g.center ? " center" : ""}`}>{to && n.id !== g.center ? <Link to={to}>{body}</Link> : body}</div>;
        })}
      </div>)}</div>
    </>;
  }}</Load>;
}
