import react from "@vitejs/plugin-react";
import { defineConfig } from "vite";

const api = "http://127.0.0.1:8600";      // uvicorn apps.web.main:app --port 8600

// assetsDir = static: CloudFront đã có sẵn luật cache + nén cho /static/*
export default defineConfig({
  plugins: [react()],
  build: { assetsDir: "static", assetsInlineLimit: 0, chunkSizeWarningLimit: 700 },
  server: { port: 5173, proxy: { "/api": api, "/auth": api } },
});
