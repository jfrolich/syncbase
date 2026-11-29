import ts from "typescript";

export interface SyncbaseVitePluginOptions {
  /** Additional regex filter for files to transform (default: `/\.(ts|tsx)$/`). */
  include?: RegExp;
}

/**
 * Vite plugin enabling TypeScript Stage 3 decorators (`@model`, `@field`,
 * `@belongsTo`, `@hasMany`, `@crdtField`, `accessor`) in Rollup/esbuild builds
 * without needing legacy `experimentalDecorators`.
 */
export function syncbaseVitePlugin(options?: SyncbaseVitePluginOptions) {
  const include = options?.include ?? /\.(ts|tsx)$/;

  return {
    name: "syncbase-stage3-decorators",
    enforce: "pre" as const,
    config() {
      return { worker: { format: "es" as const } };
    },
    transform(code: string, id: string) {
      if (!include.test(id) || id.includes("node_modules")) return null;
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

export default syncbaseVitePlugin;
