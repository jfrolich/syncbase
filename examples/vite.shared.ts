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

/** Workspace packages resolved straight to source (exact-match aliases). */
const WORKSPACE_ENTRIES: Record<string, string> = {
  "@syncbase/reactive": "packages/reactive/src/index.ts",
  "@syncbase/client": "packages/client/src/index.ts",
  "@syncbase/react": "packages/react/src/index.tsx",
  "@syncbase/cf": "packages/cf/src/index.ts",
  "@syncbase/runtime": "packages/runtime/src/index.ts",
  "@syncbase/wasm": "packages/wasm/src/index.ts",
  "@syncbase/ui": "packages/ui/src/index.ts",
  "@syncbase/ui/tokens.stylex": "packages/ui/src/tokens.stylex.ts",
  "@syncbase/ui/global.css": "packages/ui/src/global.css",
};

/** Shared Vite config for the example apps: decorators, StyleX, React, workspace aliases. */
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
    resolve: {
      alias: [
        ...Object.entries(WORKSPACE_ENTRIES).map(([name, file]) => ({
          find: new RegExp(`^${name.replace("/", "\\/")}$`),
          replacement: path.join(REPO_ROOT, file),
        })),
      ],
    },
    server: { port, host: "127.0.0.1" },
  });
}
