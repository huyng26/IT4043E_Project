import react from "@vitejs/plugin-react";
import { defineConfig } from "vitest/config";

const api = { "/api": process.env.API_URL ?? "http://127.0.0.1:8000" };

export default defineConfig({
  plugins: [react()],
  server: { port: 5173, proxy: api },
  preview: { port: 8080, proxy: api },
  test: { environment: "jsdom", setupFiles: "./src/test-setup.ts", restoreMocks: true },
});
