// Tách riêng khỏi ui.tsx: react-markdown + remark-gfm chiếm phần lớn dung lượng, chỉ trợ lý và trang mô hình cần.
import type { ReactNode } from "react";
import Markdown from "react-markdown";
import { Link } from "react-router-dom";
import remarkGfm from "remark-gfm";

/** Markdown từ báo cáo / trợ lý: không mở link ngoài, không nạp ảnh. */
const textOf = (n: ReactNode): string => typeof n === "string" ? n : Array.isArray(n) ? n.map(textOf).join("") : "";

/** sql: khối ```sql / ```clickhouse có nút mở sang SQL editor (trợ lý sử dụng: người dùng tự chạy câu). */
export const Md = ({ text, cite, sql = false }: { text: string; cite?: (id: string, label: ReactNode) => ReactNode; sql?: boolean }) => (
  <div className="md">
    <Markdown remarkPlugins={[remarkGfm]} components={{
      code: ({ className, children }) => {
        const lang = /language-(\w+)/.exec(className ?? "")?.[1];
        const q = textOf(children).trim();
        if (!sql || !lang || !["sql", "clickhouse"].includes(lang) || !q) return <code className={className}>{children}</code>;
        const to = `/du-lieu?sql=${encodeURIComponent(q)}${lang === "clickhouse" ? "&engine=ch" : ""}`;
        return <><code className={className}>{children}</code><Link className="open-sql" to={to}>Mở trong SQL editor{lang === "clickhouse" ? " (ClickHouse)" : ""}</Link></>;
      },
      a: ({ href, children }) => (cite && href?.startsWith("#nguon-") ? <>{cite(href.slice(7), children)}</> : <>{children}</>),
      img: () => null,
      table: ({ children }) => <div className="scroll"><table>{children}</table></div>,
    }}>{text}</Markdown>
  </div>
);
