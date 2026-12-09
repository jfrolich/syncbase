import ts from "typescript";

export interface SyncbaseVitePluginOptions {
  /** Additional regex filter for files to transform (default: `/\.(ts|tsx)$/`). */
  include?: RegExp;
}

/** The decorator transform alone: what the app's own files and its workers' files both need. */
function stage3Decorators(options?: SyncbaseVitePluginOptions) {
  const include = options?.include ?? /\.(ts|tsx)$/;

  return {
    name: "syncbase-stage3-decorators",
    enforce: "pre" as const,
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

/**
 * Vite plugin enabling TypeScript Stage 3 decorators (`@model`, `@field`,
 * `@belongsTo`, `@hasMany`, `@crdtField`, `accessor`) in Rollup/esbuild builds
 * without needing legacy `experimentalDecorators`.
 *
 * Workers are built as ES modules and get the same transform: the engine host's worker
 * (`syncbase.worker.ts`) imports the app's models, and Vite builds workers with their own plugins.
 */
export function syncbaseVitePlugin(options?: SyncbaseVitePluginOptions) {
  return {
    ...stage3Decorators(options),
    config() {
      return { worker: { format: "es" as const, plugins: () => [stage3Decorators(options)] } };
    },
  };
}

export default syncbaseVitePlugin;
