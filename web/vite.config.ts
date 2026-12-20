import fs from "node:fs";
import path from "node:path";
import { defineConfig } from "vite";
import react from "@vitejs/plugin-react";

const apiTarget = process.env.VITE_API_TARGET || "http://127.0.0.1:6081";

const preserveDistGitkeep = () => ({
  name: "preserve-dist-gitkeep",
  closeBundle() {
    const outDir = path.resolve(__dirname, "dist");
    fs.mkdirSync(outDir, { recursive: true });
    fs.writeFileSync(
      path.join(outDir, ".gitkeep"),
      "# Keeps web/dist directory present for rust-embed on clean checkouts before `npm run build`.\n",
      "utf8",
    );
  },
});

export default defineConfig({
  plugins: [react(), preserveDistGitkeep()],
  server: {
    host: "0.0.0.0",
    port: 6082,
    proxy: {
      "/api": {
        target: apiTarget,
        changeOrigin: true,
      },
      "/metrics": {
        target: apiTarget,
        changeOrigin: true,
      },
      "/healthz": {
        target: apiTarget,
        changeOrigin: true,
      },
    },
  },
  build: {
    outDir: "dist",
    emptyOutDir: true,
    chunkSizeWarningLimit: 1600,
  },
});
