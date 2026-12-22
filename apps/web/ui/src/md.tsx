// Tách riêng khỏi ui.tsx: react-markdown + remark-gfm chiếm phần lớn dung lượng, chỉ trợ lý và trang mô hình cần.
import type { ReactNode } from "react";
import Markdown from "react-markdown";
import remarkGfm from "remark-gfm";

/** Markdown từ báo cáo / trợ lý: không mở link ngoài, không nạp ảnh. */
export const Md = ({ text, cite }: { text: string; cite?: (id: string, label: ReactNode) => ReactNode }) => (
  <div className="md">
    <Markdown remarkPlugins={[remarkGfm]} components={{
      a: ({ href, children }) => (cite && href?.startsWith("#nguon-") ? <>{cite(href.slice(7), children)}</> : <>{children}</>),
      img: () => null,
      table: ({ children }) => <div className="scroll"><table>{children}</table></div>,
    }}>{text}</Markdown>
  </div>
);
