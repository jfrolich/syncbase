import { defineConfig, type Plugin } from "vite";
import react from "@vitejs/plugin-react";
import ts from "typescript";
import path from "node:path";

/**
 * Transform TypeScript Stage 3 decorators (`@model`, `@field`, `accessor`)
 * via TypeScript 5.9 before esbuild/Rollup sees them.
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

export default defineConfig({
  base: "./",
  plugins: [stage3DecoratorsPlugin(), react()],
  resolve: {
    alias: {
      "@syncbase/reactive": path.resolve(__dirname, "../../packages/reactive/src/index.ts"),
      "@syncbase/client": path.resolve(__dirname, "../../packages/client/src/index.ts"),
      "@syncbase/react": path.resolve(__dirname, "../../packages/react/src/index.tsx"),
      "@syncbase/cf": path.resolve(__dirname, "../../packages/cf/src/index.ts"),
      "@syncbase/wasm": path.resolve(__dirname, "../../packages/wasm/src/index.ts"),
    },
  },
  server: {
    port: 5179,
    host: "127.0.0.1",
  },
});
