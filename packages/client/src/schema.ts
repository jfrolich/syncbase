/**
 * The schema an app runs with: read from its `syncbase.lock.json` (written by `syncbase lock`
 * from the TypeScript types of the `@model` classes), or built from the classes' decorators.
 */
import { engineCrdtCodecName } from "./crdt.ts";
import { type ModelClass, buildSchemaDescriptor, modelSource, validateModelSources } from "./decorators.ts";
import type { FieldSchema, FieldType, LoadStrategy, ModelSchema, SchemaDescriptor } from "./types.ts";

/**
 * The models of a schema IR (`SchemaIR` of `@syncbase/schema`), as far as a client reads them.
 * Typed as loosely as `import lockfile from "./syncbase.lock.json"` types the file.
 */
export interface SchemaIRLike {
  readonly models: ReadonlyArray<{
    readonly name: string;
    readonly loadStrategy: string;
    readonly scope?: ModelSchema["scope"];
    readonly syncMode?: string;
    readonly allowedSyncGroupPrefixes?: readonly string[];
    readonly fields: ReadonlyArray<{
      readonly name: string;
      readonly kind: string;
      readonly indexed: boolean;
      readonly lazy?: boolean;
      readonly fullText?: boolean;
    }>;
    readonly indexes?: ReadonlyArray<{ readonly name: string; readonly fields: readonly string[] }>;
    readonly crdtFields: ReadonlyArray<{ readonly name: string; readonly codec: string; readonly lazy?: boolean }>;
  }>;
  readonly commands?: ReadonlyArray<{ readonly name: string }>;
}

/** A `syncbase.lock.json`, as far as a client reads it. */
export interface SchemaLockfileLike {
  readonly lockfileVersion: number;
  readonly schemaVersion: number;
  readonly ir: SchemaIRLike;
}

/** The `fieldType` a field of an IR kind is stored as. */
function fieldTypeOfKind(kind: string): FieldType {
  switch (kind) {
    case "int":
    case "float":
      return "number";
    case "bool":
      return "boolean";
    case "bytes":
      return "bytes";
    case "json":
      return "json";
    case "string":
    case "enum":
    case "ref":
      return "string";
    default:
      throw new Error(`Unknown field kind '${kind}' in the schema lockfile: it was written by a newer syncbase`);
  }
}

/**
 * The runtime `SchemaDescriptor` of a schema IR. For an IR parsed from `@model` classes whose
 * fields name their `type`, it is the descriptor `buildSchemaDescriptor` gives for those classes.
 */
export function schemaDescriptorOfIR(ir: SchemaIRLike): SchemaDescriptor {
  const models: SchemaDescriptor["models"] = {};
  for (const model of ir.models) {
    const fields: FieldSchema[] = model.fields.map((fld) => ({
      name: fld.name,
      fieldType: fieldTypeOfKind(fld.kind),
      indexed: fld.indexed,
      lazy: fld.lazy ?? false,
      ...(fld.fullText ? { fullText: true } : {}),
    }));
    for (const c of model.crdtFields) {
      fields.push({
        name: c.name,
        fieldType: "crdt",
        indexed: false,
        lazy: c.lazy ?? true,
        crdtCodec: engineCrdtCodecName(c.codec),
      });
    }
    models[model.name] = {
      name: model.name,
      ...modelSource({ ...model, loadStrategy: model.loadStrategy as LoadStrategy }),
      fields,
      indexes: (model.indexes ?? []).map((i) => ({ name: i.name, fields: [...i.fields] })),
      allowedSyncGroupPrefixes: [...(model.allowedSyncGroupPrefixes ?? [])],
    };
  }
  return validateModelSources({ models });
}

/** A short hash of a schema's JSON (FNV-1a): names a host, and the schema a replica was saved under. */
export function schemaFingerprint(schemaJson: string): string {
  let h = 0x811c9dc5;
  for (let i = 0; i < schemaJson.length; i++) {
    h ^= schemaJson.charCodeAt(i);
    h = Math.imul(h, 0x01000193) >>> 0;
  }
  return h.toString(36);
}

/**
 * Compatibility fingerprint shared between a tab and a host worker: schema version, schema
 * descriptor, host protocol version, and the sorted command names. Two builds with the same
 * key can rebind across a worker handover without reloading.
 */
export function hostCompatKey(params: {
  schemaVersion: number;
  schema: SchemaDescriptor;
  protocol: number;
  commands?: ReadonlyArray<string>;
}): string {
  const cmds = params.commands ? [...new Set(params.commands)].sort() : [];
  return schemaFingerprint(`${params.protocol}:${params.schemaVersion}:${JSON.stringify(params.schema)}:${cmds.join(",")}`);
}

/**
 * How a model's decorators differ from the lockfile's model, in what both state: the load
 * strategy, the fields, their indexes and the composite indexes. Not a field's type, which
 * only the lockfile knows, and not an index the lockfile has and the decorators lack: a
 * `@belongsTo` key declared as a plain `@field()` is indexed in the lockfile only.
 */
function modelMismatch(declared: ModelSchema, locked: ModelSchema | undefined): string | null {
  if (!locked) return "the lockfile has no such model";
  if (JSON.stringify(declared.scope) !== JSON.stringify(locked.scope) || declared.syncMode !== locked.syncMode) return "scope or syncMode differs from the lockfile";
  if (declared.loadStrategy !== locked.loadStrategy) {
    return `its loadStrategy is '${declared.loadStrategy}', the lockfile's '${locked.loadStrategy}'`;
  }
  const lockedFields = new Map(locked.fields.map((f) => [f.name, f]));
  const declaredNames = new Set(declared.fields.map((f) => f.name));
  for (const f of declared.fields) {
    const l = lockedFields.get(f.name);
    if (!l) return `the lockfile lacks the field '${f.name}'`;
    if (f.indexed && !l.indexed) return `'${f.name}' is indexed, in the lockfile it is not`;
    if (Boolean(f.fullText) !== Boolean(l.fullText)) return `'${f.name}' differs in fullText`;
    if (f.lazy !== l.lazy) return `'${f.name}' differs in lazy`;
  }
  const removed = locked.fields.find((f) => !declaredNames.has(f.name));
  if (removed) return `the class lacks the field '${removed.name}'`;
  const indexKey = (m: ModelSchema) => m.indexes.map((i) => `${i.name}(${i.fields.join(",")})`).sort().join(" ");
  if (indexKey(declared) !== indexKey(locked)) return "its composite indexes differ";
  return null;
}

/**
 * The schema and schema version an app runs with. With a `lockfile` they are the lockfile's, and
 * `models` are checked against it: a class changed since `syncbase lock` last ran is an error.
 * A changed type alone is not seen here (types do not exist at runtime); `syncbase lock --check`
 * sees it. Without a lockfile the schema is built from the classes' decorators.
 */
export function resolveSchema(options: {
  models?: readonly ModelClass[];
  lockfile?: SchemaLockfileLike;
  schemaVersion?: number;
}): { schema: SchemaDescriptor; schemaVersion: number } {
  const { models, lockfile } = options;
  if (!lockfile) {
    if (!models) throw new Error("A schema needs `models` or a `lockfile`");
    return { schema: buildSchemaDescriptor([...models]), schemaVersion: options.schemaVersion ?? 1 };
  }
  if (lockfile.lockfileVersion !== 1 || !lockfile.ir || !Array.isArray(lockfile.ir.models)) {
    throw new Error("`lockfile` is not a syncbase.lock.json this version reads: write it with 'syncbase lock'");
  }
  if (options.schemaVersion !== undefined && options.schemaVersion !== lockfile.schemaVersion) {
    throw new Error(
      `schemaVersion ${options.schemaVersion} is not the lockfile's (${lockfile.schemaVersion}): leave it out, the lockfile names the version`,
    );
  }
  const schema = schemaDescriptorOfIR(lockfile.ir);
  if (models) {
    const declared = buildSchemaDescriptor([...models]);
    for (const model of Object.values(declared.models)) {
      const mismatch = modelMismatch(model, schema.models[model.name]);
      if (mismatch) {
        throw new Error(`Model '${model.name}' changed since syncbase.lock.json was written (${mismatch}). Run 'syncbase lock'.`);
      }
    }
  }
  return { schema, schemaVersion: lockfile.schemaVersion };
}
