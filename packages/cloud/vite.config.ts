import { readFileSync } from "node:fs";
import path from "node:path";
import stylex from "@stylexjs/unplugin";
import react from "@vitejs/plugin-react";
import { defineConfig } from "vite";

const REPO_ROOT = path.resolve(import.meta.dirname, "../..");

const { paths } = (
  JSON.parse(readFileSync(path.join(REPO_ROOT, "tsconfig.json"), "utf8")) as {
    compilerOptions: { paths: Record<string, [string]> };
  }
).compilerOptions;

const SOURCE_ALIASES = Object.entries(paths).map(([name, [file]]) => ({
  find: new RegExp(`^${name.replace(/[/.]/g, "\\$&")}$`),
  replacement: path.join(REPO_ROOT, file),
}));

const proxyTarget = "http://127.0.0.1:8787";

export default defineConfig({
  base: "/",
  plugins: [
    stylex.vite({
      useCSSLayers: true,
      unstable_moduleResolution: { type: "commonJS", rootDir: REPO_ROOT },
    }),
    react(),
  ],
  resolve: { alias: SOURCE_ALIASES },
  build: {
    outDir: "dist",
    emptyOutDir: true,
    rollupOptions: {
      output: {
        manualChunks(id) {
          if (id.includes("node_modules/react") || id.includes("node_modules/scheduler")) return "vendor-react";
          if (id.includes("@base-ui/react")) return "vendor-baseui";
          if (id.includes("lucide-react")) return "vendor-icons";
        },
      },
    },
  },
  server: {
    port: 5190,
    host: "127.0.0.1",
    proxy: {
      "/api": { target: proxyTarget, ws: true },
      "/v1": proxyTarget,
      "/sync": { target: proxyTarget, ws: true },
      "/p": { target: proxyTarget, ws: true },
      "/projects": proxyTarget,
      "/integration.md": proxyTarget,
    },
  },
});
