import "@fontsource/be-vietnam-pro/400.css";
import "@fontsource/be-vietnam-pro/500.css";
import "@fontsource/be-vietnam-pro/600.css";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { createRoot } from "react-dom/client";
import { BrowserRouter } from "react-router-dom";
import { ApiError } from "./api";
import { App } from "./app";
import { STEPUP_CHANNEL, StepUpTotp } from "./operate";
import "./styles.css";

const client = new QueryClient({
  defaultOptions: {
    queries: {
      staleTime: 5 * 60_000, refetchOnWindowFocus: false,
      retry: (n, e) => n < 1 && !(e instanceof ApiError && e.status >= 400 && e.status < 500),
    },
  },
});
// Hết phiên ở bất kỳ lời gọi nào: hỏi lại /api/me để hiện màn đăng nhập
client.getQueryCache().subscribe((ev) => {
  if (ev.type === "updated" && ev.action.type === "error" && ev.query.queryKey[0] !== "me" && (ev.query.state.error as ApiError)?.status === 401)
    client.resetQueries({ queryKey: ["me"] });
});
const channel = typeof BroadcastChannel === "undefined" ? null : new BroadcastChannel(STEPUP_CHANNEL);
const root = document.getElementById("root")!;
const stepup = new URLSearchParams(window.location.search).get("stepup");
const finish = () => {
  // Cửa sổ xác thực lại (operate.tsx StepUp): phiên đã đổi, báo các tab còn lại rồi đóng
  channel?.postMessage("done");
  window.close();
  root.textContent = "Đã xác thực lại. Bạn có thể đóng cửa sổ này và quay lại trang đang làm.";
};
if (stepup === "done") {
  finish();
} else if (stepup === "totp") {
  const r = createRoot(root);
  r.render(<StepUpTotp onDone={() => { r.unmount(); finish(); }} />);
} else {
  // Tab khác vừa xác thực lại: cookie phiên dùng chung, hỏi lại mọi dữ liệu (quyền thao tác, thời gian còn lại)
  if (channel) channel.onmessage = () => client.invalidateQueries();
  createRoot(root).render(<QueryClientProvider client={client}><BrowserRouter><App /></BrowserRouter></QueryClientProvider>);
}
