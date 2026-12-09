/** Helpers shared by the CLI commands. */

import path from "node:path";
import {
  type SchemaDefinition,
  type SchemaIR,
  compileSchemaToIR,
  parseSchemaFromTypeScript,
  readLockfile,
} from "@syncbase/schema";

export async function loadSchemaIRFromInput(
  inputPath: string,
  options: { version?: number; minClientVersion?: number } = {},
): Promise<SchemaIR> {
  const abs = path.resolve(inputPath);
  if (abs.endsWith(".json")) {
    return readLockfile(abs).ir;
  }

  // Prefer static TypeScript AST + TypeChecker parsing of @model classes (zero separate DSL needed!).
  try {
    return await parseSchemaFromTypeScript(abs, {
      version: options.version,
      minClientVersion: options.minClientVersion,
    });
  } catch (tsErr) {
    // Fallback for declarative `defineSchema(...)` modules without `@model` classes.
    const mod = (await import(abs)) as { default?: SchemaDefinition; schema?: SchemaDefinition };
    const def = mod.default ?? mod.schema;
    if (def && typeof def === "object" && "models" in def) {
      return compileSchemaToIR(def);
    }
    throw tsErr;
  }
}

export function parseFlags(args: string[]): Record<string, string> {
  const out: Record<string, string> = {};
  for (let i = 0; i < args.length; i++) {
    const a = args[i]!;
    if (a.startsWith("--")) {
      const k = a.slice(2);
      const v = args[i + 1];
      if (v && !v.startsWith("--")) {
        out[k] = v;
        i++;
      } else {
        out[k] = "true";
      }
    }
  }
  return out;
}
