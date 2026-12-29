// Tách riêng khỏi ui.tsx: react-markdown + remark-gfm chiếm phần lớn dung lượng, chỉ trợ lý và trang mô hình cần.
import type { ReactNode } from "react";
import Markdown from "react-markdown";
import { Link } from "react-router-dom";
import remarkGfm from "remark-gfm";

/** Markdown từ báo cáo / trợ lý: không mở link ngoài, không nạp ảnh. */
const textOf = (n: ReactNode): string => typeof n === "string" ? n : Array.isArray(n) ? n.map(textOf).join("") : "";

const CONSOLE = /^https:\/\/[a-z0-9-]+\.console\.aws\.amazon\.com\//;
const GITHUB = /^https:\/\/github\.com\/trinhnam1537\//;

/** Link trong câu trả lời của trợ lý (server đã bỏ link không có trong kết quả tool): trang của app, AWS Console (mở qua app,
 *  xác thực lại), GitHub của dự án. Link khác và mọi link ở chỗ khác (báo cáo...) chỉ hiện chữ. */
function A({ href, children, onConsole }: { href?: string; children: ReactNode; onConsole?: (url: string) => void }) {
  if (!href) return <>{children}</>;
  if (href.startsWith("/") && !href.startsWith("//")) return <Link to={href}>{children}</Link>;
  if (CONSOLE.test(href) && onConsole) return <button type="button" className="link" title="Mở AWS Console qua app (xác thực lại)" onClick={() => onConsole(href)}>{children} ↗</button>;
  if (GITHUB.test(href)) return <a href={href} target="_blank" rel="noopener noreferrer">{children} ↗</a>;
  return <>{children}</>;
}

/** sql: khối ```sql / ```clickhouse có nút mở sang SQL editor (trợ lý sử dụng: người dùng tự chạy câu).
 *  links: hiện link (chỉ câu trả lời của trợ lý); onConsole mở link AWS Console qua /api/ws/console. */
export const Md = ({ text, sql = false, links = false, onConsole }: { text: string; sql?: boolean; links?: boolean; onConsole?: (url: string) => void }) => (
  <div className="md">
    <Markdown remarkPlugins={[remarkGfm]} components={{
      code: ({ className, children }) => {
        const lang = /language-(\w+)/.exec(className ?? "")?.[1];
        const q = textOf(children).trim();
        if (!sql || !lang || !["sql", "clickhouse"].includes(lang) || !q) return <code className={className}>{children}</code>;
        const to = `/du-lieu?sql=${encodeURIComponent(q)}${lang === "clickhouse" ? "&engine=ch" : ""}`;
        return <><code className={className}>{children}</code><Link className="open-sql" to={to}>Mở trong SQL editor{lang === "clickhouse" ? " (ClickHouse)" : ""}</Link></>;
      },
      a: ({ href, children }) => (links ? <A href={href} onConsole={onConsole}>{children}</A> : <>{children}</>),
      img: () => null,
      table: ({ children }) => <div className="scroll"><table>{children}</table></div>,
    }}>{text}</Markdown>
  </div>
);
