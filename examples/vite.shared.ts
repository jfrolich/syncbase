import { readFileSync } from "node:fs";
import path from "node:path";
import stylex from "@stylexjs/unplugin";
import react from "@vitejs/plugin-react";
import { type UserConfig, defineConfig } from "vite";
import { syncbaseVitePlugin } from "../packages/vite/src/index.ts";

const REPO_ROOT = path.resolve(import.meta.dirname, "..");

/**
 * In this repository the `@syncbase/*` packages run from source, and the root tsconfig's `paths`
 * say where each name's source is. tsrs, Bun and Wrangler read them; Vite needs them as aliases.
 */
const { paths } = (
  JSON.parse(readFileSync(path.join(REPO_ROOT, "tsconfig.json"), "utf8")) as {
    compilerOptions: { paths: Record<string, [string]> };
  }
).compilerOptions;
const SOURCE_ALIASES = Object.entries(paths).map(([name, [file]]) => ({
  find: new RegExp(`^${name.replace(/[/.]/g, "\\$&")}$`),
  replacement: path.join(REPO_ROOT, file),
}));

/** Shared Vite config for the example apps: decorators, StyleX, React, the packages from source. */
export function exampleConfig({ port }: { port: number }): UserConfig {
  return defineConfig({
    base: "./",
    plugins: [
      syncbaseVitePlugin(),
      stylex.vite({
        useCSSLayers: true,
        unstable_moduleResolution: { type: "commonJS", rootDir: REPO_ROOT },
      }),
      react(),
    ],
    resolve: { alias: SOURCE_ALIASES },
    server: { port, host: "127.0.0.1" },
  });
}
