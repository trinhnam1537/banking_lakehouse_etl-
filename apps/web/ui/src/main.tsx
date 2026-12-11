import "@fontsource/be-vietnam-pro/400.css";
import "@fontsource/be-vietnam-pro/500.css";
import "@fontsource/be-vietnam-pro/600.css";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { createRoot } from "react-dom/client";
import { BrowserRouter } from "react-router-dom";
import { ApiError } from "./api";
import { App } from "./app";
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
createRoot(document.getElementById("root")!).render(<QueryClientProvider client={client}><BrowserRouter><App /></BrowserRouter></QueryClientProvider>);
