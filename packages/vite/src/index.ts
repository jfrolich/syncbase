import { API, JsxEmit, ModuleKind, ScriptTarget } from "tsrs/async";

export interface SyncbaseVitePluginOptions {
  /** Additional regex filter for files to transform (default: `/\.(ts|tsx)$/`). */
  include?: RegExp;
}

const COMPILER_OPTIONS = {
  target: ScriptTarget.ES2022,
  module: ModuleKind.ESNext,
  jsx: JsxEmit.Preserve,
  useDefineForClassFields: true,
  sourceMap: true,
};

/** The decorator transform alone: what the app's own files and its workers' files both need. */
function stage3Decorators(options?: SyncbaseVitePluginOptions) {
  const include = options?.include ?? /\.(ts|tsx)$/;
  let api: API | null = null;

  return {
    name: "syncbase-stage3-decorators",
    enforce: "pre" as const,
    async transform(code: string, id: string) {
      if (!include.test(id) || id.includes("node_modules")) return null;
      if (!code.includes("@")) return null;
      api ??= new API();
      const out = await api.transpileModule(code, {
        fileName: id,
        compilerOptions: COMPILER_OPTIONS,
      });
      return {
        code: out.outputText,
        map: out.sourceMapText ? JSON.parse(out.sourceMapText) : null,
      };
    },
    async buildEnd() {
      if (!api) return;
      const current = api;
      api = null;
      await current.close();
    },
  };
}

/**
 * Vite plugin enabling TypeScript Stage 3 decorators (`@model`, `@field`,
 * `@belongsTo`, `@hasMany`, `@crdtField`, `accessor`) in Rollup/esbuild builds
 * without needing legacy `experimentalDecorators`.
 *
 * Uses `tsrs`'s async compiler API so apps can run any TypeScript version
 * (including TypeScript 7, which ships no JavaScript compiler API).
 *
 * Workers are built as ES modules and get the same transform: the engine host's worker
 * (`syncbase.worker.ts`) imports the app's models, and Vite builds workers with their own plugins.
 */
export function syncbaseVitePlugin(options?: SyncbaseVitePluginOptions) {
  const buildTime = Date.now();
  return {
    ...stage3Decorators(options),
    config() {
      return {
        define: { __SYNCBASE_BUILD_TIME__: JSON.stringify(buildTime) },
        worker: { format: "es" as const, plugins: () => [stage3Decorators(options)] },
      };
    },
  };
}

export default syncbaseVitePlugin;
