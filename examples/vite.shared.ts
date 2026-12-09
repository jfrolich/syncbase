import { readFileSync } from "node:fs";
import path from "node:path";
import stylex from "@stylexjs/unplugin";
import react from "@vitejs/plugin-react";
import ts from "typescript";
import { type Plugin, type UserConfig, defineConfig } from "vite";

const REPO_ROOT = path.resolve(import.meta.dirname, "..");

/**
 * Transform TypeScript Stage 3 decorators (`@model`, `@field`, `accessor`)
 * via TypeScript before StyleX, esbuild, and Rollup see them.
 */
function stage3DecoratorsPlugin(): Plugin {
  return {
    name: "syncbase-stage3-decorators",
    enforce: "pre",
    transform(code, id) {
      if (!/\.(ts|tsx)$/.test(id) || id.includes("node_modules")) return null;
      if (!code.includes("@")) return null;
      const out = ts.transpileModule(code, {
        fileName: id,
        compilerOptions: {
          target: ts.ScriptTarget.ES2022,
          module: ts.ModuleKind.ESNext,
          jsx: ts.JsxEmit.Preserve,
          useDefineForClassFields: true,
          sourceMap: true,
        },
      });
      return {
        code: out.outputText,
        map: out.sourceMapText ? JSON.parse(out.sourceMapText) : null,
      };
    },
  };
}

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
    // The engine host's worker entry (`syncbase.worker.ts`) imports the models: it needs the
    // decorator transform too.
    worker: { format: "es", plugins: () => [stage3DecoratorsPlugin()] },
    plugins: [
      stage3DecoratorsPlugin(),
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
