/**
 * Declarative TypeScript schema builder (`defineSchema`, `m`, `f`, `cmd`) and
 * canonical language-neutral `SchemaIR` compiler + breaking-change validator.
 *
 * One `syncbase/schema.ts` file compiles to `schema.ir.json` and emits
 * idiomatic TypeScript (`@model`), Swift (`@Observable`), Kotlin (`StateFlow`),
 * and Rust bindings.
 */

import {
  type CommandDefinition,
  type LoadStrategy,
  type ModelClass,
  type ModelSource,
  modelSource,
  type SchemaDescriptor,
  engineCrdtCodecName,
  getModelMeta,
  schemaDescriptorOfIR,
} from "@syncbase/client";

export type { LoadStrategy };

export type ScalarKind = "string" | "int" | "float" | "bool" | "bytes" | "json" | "enum" | "ref";

export type BuiltinCrdtKind = "yjs" | "fractional_order" | "pn_counter" | "lww_set";

/** A built-in codec, or the `name` of an app's own `CrdtCodec`. */
export type CrdtCodecKind = BuiltinCrdtKind | (string & {});

/** How a `hasMany` collection loads. */
export type HasManyLoad = "instant" | "partial";

export interface IndexIR {
  name: string;
  fields: string[];
}

export interface FieldDef {
  readonly kind: ScalarKind;
  readonly indexed: boolean;
  readonly optional: boolean;
  readonly lazy?: boolean;
  readonly fullText?: boolean;
  readonly defaultValue?: string | number | boolean | null;
  readonly enumValues?: readonly string[];
  readonly refModel?: string;
}

export interface CrdtDef {
  readonly codec: CrdtCodecKind;
  /** `false`: the document comes with the row (default: fetched on first read). */
  readonly lazy?: boolean;
}

export interface HasManyDef {
  readonly target: string;
  readonly foreignKey: string;
  readonly load?: HasManyLoad;
}

export interface ModelDef extends ModelSource {
  readonly loadStrategy: LoadStrategy;
  readonly syncGroups: readonly string[];
  readonly allowedSyncGroupPrefixes?: readonly string[];
  readonly fields: Record<string, FieldBuilder<any> | FieldDef>;
  readonly indexes?: readonly IndexIR[];
  readonly hasMany?: Record<string, HasManyDef>;
  readonly crdt?: Record<string, CrdtDef>;
}

export type CommandOpIR =
  | { kind: "increment"; field: string; byPayloadField: string }
  | { kind: "set"; field: string; fromPayloadField: string }
  | { kind: "setAdd"; field: string; fromPayloadField: string }
  | { kind: "setRemove"; field: string; fromPayloadField: string }
  | { kind: "append"; field: string; fromPayloadField: string }
  | { kind: "serverOnly" };

export interface CommandDef {
  readonly model: string;
  readonly payload: Record<string, FieldBuilder<any> | FieldDef>;
  readonly op?: CommandOpIR;
  readonly serverOnly?: boolean;
}

export type MigrationCastKind = "string" | "int" | "float" | "bool";

export type MigrationStepIR =
  | { kind: "addField"; model: string; field: string; defaultValue: string | number | boolean | null }
  | { kind: "renameField"; model: string; from: string; to: string }
  | { kind: "dropField"; model: string; field: string }
  | { kind: "castField"; model: string; field: string; toKind: MigrationCastKind }
  | { kind: "renameModel"; from: string; to: string }
  | { kind: "dropModel"; model: string }
  | { kind: "recomputeSyncGroups"; model: string; templates: string[] }
  | { kind: "reindex"; model: string };

export interface MigrationIR {
  fromVersion: number;
  toVersion: number;
  steps: MigrationStepIR[];
}

export interface SchemaDefinition {
  readonly version: number;
  /** Oldest client schema version allowed to sync with this server (default: 1). */
  readonly minClientVersion?: number;
  readonly models: Record<string, ModelDef>;
  readonly commands?: Record<string, CommandDef>;
  readonly migrations?: readonly MigrationIR[];
}

export class FieldBuilder<T extends ScalarKind = ScalarKind> {
  private _def: FieldDef;

  constructor(def: FieldDef & { kind: T }) {
    this._def = def;
  }

  indexed(): this {
    this._def = { ...this._def, indexed: true };
    return this;
  }

  fullText(): this {
    this._def = { ...this._def, fullText: true };
    return this;
  }

  /** Fetch the value on first read instead of with the row. */
  lazy(): this {
    this._def = { ...this._def, lazy: true };
    return this;
  }

  optional(): this {
    this._def = { ...this._def, optional: true };
    return this;
  }

  default(value: string | number | boolean | null): this {
    this._def = { ...this._def, defaultValue: value };
    return this;
  }

  toDef(): FieldDef {
    return this._def;
  }
}

export const f = {
  string: () => new FieldBuilder({ kind: "string", indexed: false, optional: false }),
  int: () => new FieldBuilder({ kind: "int", indexed: false, optional: false }),
  float: () => new FieldBuilder({ kind: "float", indexed: false, optional: false }),
  bool: () => new FieldBuilder({ kind: "bool", indexed: false, optional: false }),
  bytes: () => new FieldBuilder({ kind: "bytes", indexed: false, optional: false }),
  json: () => new FieldBuilder({ kind: "json", indexed: false, optional: false }),
  enum: <const T extends readonly [string, ...string[]]>(values: T) =>
    new FieldBuilder({
      kind: "enum",
      indexed: false,
      optional: false,
      enumValues: [...values],
    }),
  ref: (targetModel: string) =>
    new FieldBuilder({
      kind: "ref",
      indexed: true,
      optional: false,
      refModel: targetModel,
    }),
  crdt: (codec: CrdtCodecKind, options: { lazy?: boolean } = {}): CrdtDef => ({ codec, ...options }),
};

export const m = {
  model: (def: ModelSource & {
    loadStrategy?: LoadStrategy;
    syncGroups?: readonly string[];
    allowedSyncGroupPrefixes?: readonly string[];
    fields: Record<string, FieldBuilder<any> | FieldDef>;
    indexes?: readonly IndexIR[];
    hasMany?: Record<string, HasManyDef>;
    crdt?: Record<string, CrdtDef>;
  }): ModelDef => ({
    ...modelSource(def),
    syncGroups: def.syncGroups ?? [],
    allowedSyncGroupPrefixes: def.allowedSyncGroupPrefixes,
    fields: def.fields,
    indexes: def.indexes,
    hasMany: def.hasMany,
    crdt: def.crdt,
  }),
};

export const cmd = {
  for: (
    model: string,
    def: {
      payload: Record<string, FieldBuilder<any> | FieldDef>;
      op?: CommandOpIR;
      serverOnly?: boolean;
    },
  ): CommandDef => ({
    model,
    payload: def.payload,
    op: def.serverOnly ? { kind: "serverOnly" } : def.op ?? { kind: "serverOnly" },
    serverOnly: def.serverOnly,
  }),
  increment: (field: string, byPayloadField: string): CommandOpIR => ({
    kind: "increment",
    field,
    byPayloadField,
  }),
  set: (field: string, fromPayloadField: string): CommandOpIR => ({
    kind: "set",
    field,
    fromPayloadField,
  }),
  setAdd: (field: string, fromPayloadField: string): CommandOpIR => ({
    kind: "setAdd",
    field,
    fromPayloadField,
  }),
  setRemove: (field: string, fromPayloadField: string): CommandOpIR => ({
    kind: "setRemove",
    field,
    fromPayloadField,
  }),
  append: (field: string, fromPayloadField: string): CommandOpIR => ({
    kind: "append",
    field,
    fromPayloadField,
  }),
};

export const mig = {
  step: (
    fromVersion: number,
    toVersion: number,
    steps: MigrationStepIR[],
  ): MigrationIR => ({
    fromVersion,
    toVersion,
    steps,
  }),
  addField: (
    model: string,
    field: string,
    defaultValue: string | number | boolean | null,
  ): MigrationStepIR => ({
    kind: "addField",
    model,
    field,
    defaultValue,
  }),
  renameField: (model: string, from: string, to: string): MigrationStepIR => ({
    kind: "renameField",
    model,
    from,
    to,
  }),
  dropField: (model: string, field: string): MigrationStepIR => ({
    kind: "dropField",
    model,
    field,
  }),
  castField: (model: string, field: string, toKind: MigrationCastKind): MigrationStepIR => ({
    kind: "castField",
    model,
    field,
    toKind,
  }),
  renameModel: (from: string, to: string): MigrationStepIR => ({
    kind: "renameModel",
    from,
    to,
  }),
  dropModel: (model: string): MigrationStepIR => ({
    kind: "dropModel",
    model,
  }),
  recomputeSyncGroups: (model: string, templates: readonly string[]): MigrationStepIR => ({
    kind: "recomputeSyncGroups",
    model,
    templates: [...templates],
  }),
  reindex: (model: string): MigrationStepIR => ({
    kind: "reindex",
    model,
  }),
};

export function defineSchema(def: SchemaDefinition): SchemaDefinition {
  return def;
}

// --- Canonical language-neutral IR ---

export interface FieldIR {
  name: string;
  kind: ScalarKind;
  indexed: boolean;
  optional: boolean;
  /** Present when the value is fetched on first read instead of with the row. */
  lazy?: true;
  fullText?: boolean;
  defaultValue?: string | number | boolean | null;
  enumValues?: string[];
  refModel?: string;
}

export interface CrdtFieldIR {
  name: string;
  codec: CrdtCodecKind;
  /** Present when the document comes with the row; a CRDT field is otherwise fetched on first read. */
  lazy?: false;
}

export interface HasManyIR {
  name: string;
  target: string;
  foreignKey: string;
  load: HasManyLoad;
}

export interface ModelIR extends ModelSource {
  name: string;
  loadStrategy: LoadStrategy;
  syncGroups: string[];
  /** Present when the model restricts the group prefixes a row may carry. */
  allowedSyncGroupPrefixes?: string[];
  fields: FieldIR[];
  indexes?: IndexIR[];
  crdtFields: CrdtFieldIR[];
  hasMany: HasManyIR[];
}

export interface CommandIR {
  name: string;
  model: string;
  payload: FieldIR[];
  op: CommandOpIR;
}

export interface SchemaIR {
  irVersion: 1;
  schemaVersion: number;
  minClientVersion: number;
  schemaHash: string;
  models: ModelIR[];
  commands: CommandIR[];
  migrations: MigrationIR[];
}

function unwrapField(name: string, raw: FieldBuilder<any> | FieldDef): FieldIR {
  const d = raw instanceof FieldBuilder ? raw.toDef() : raw;
  return {
    name,
    kind: d.kind,
    indexed: d.indexed,
    optional: d.optional,
    ...(d.lazy ? { lazy: true as const } : {}),
    ...(d.fullText ? { fullText: true } : {}),
    ...(d.defaultValue !== undefined ? { defaultValue: d.defaultValue } : {}),
    ...(d.enumValues ? { enumValues: [...d.enumValues] } : {}),
    ...(d.refModel ? { refModel: d.refModel } : {}),
  };
}

function fnv1aHex(input: string): string {
  let h = 2166136261;
  for (let i = 0; i < input.length; i++) {
    h ^= input.charCodeAt(i);
    h = Math.imul(h, 16777619) >>> 0;
  }
  return h.toString(16).padStart(8, "0");
}

/**
 * Compile and strictly validate a `SchemaDefinition` into a canonical `SchemaIR`.
 * Throws descriptive errors for broken foreign keys, unindexed hasMany FKs,
 * unknown `{field}` syncGroup placeholders, or invalid command targets.
 */
export function compileSchemaToIR(def: SchemaDefinition): SchemaIR {
  if (!Number.isInteger(def.version) || def.version < 1) {
    throw new Error(`Schema version must be an integer >= 1 (got ${def.version})`);
  }
  const minClientVersion = def.minClientVersion ?? 1;
  if (!Number.isInteger(minClientVersion) || minClientVersion < 1 || minClientVersion > def.version) {
    throw new Error(
      `Schema minClientVersion must be an integer in [1, ${def.version}] (got ${minClientVersion})`,
    );
  }

  const modelNames = new Set(Object.keys(def.models));
  const models: ModelIR[] = [];

  for (const [modelName, mDef] of Object.entries(def.models)) {
    const fields = Object.entries(mDef.fields).map(([name, fd]) => unwrapField(name, fd));
    const fieldMap = new Map(fields.map((x) => [x.name, x]));

    // Validate `ref` targets
    for (const field of fields) {
      if (field.kind === "ref" && (!field.refModel || !modelNames.has(field.refModel))) {
        throw new Error(
          `Model '${modelName}.${field.name}' references unknown model '${field.refModel}'`,
        );
      }
      if (field.kind === "enum" && (!field.enumValues || field.enumValues.length === 0)) {
        throw new Error(`Enum field '${modelName}.${field.name}' must define at least one value`);
      }
    }

    // Validate `syncGroups` template placeholders `{fieldName}`
    for (const tpl of mDef.syncGroups) {
      for (const match of tpl.matchAll(/\{([A-Za-z0-9_]+)\}/g)) {
        const refField = match[1]!;
        if (refField !== "id" && !fieldMap.has(refField)) {
          throw new Error(
            `Model '${modelName}' syncGroup template '${tpl}' references unknown field '${refField}'`,
          );
        }
      }
    }

    const crdtFields: CrdtFieldIR[] = Object.entries(mDef.crdt ?? {}).map(([name, c]) => ({
      name,
      codec: crdtCodecKindOfName(c.codec),
      ...(c.lazy === false ? { lazy: false as const } : {}),
    }));

    const hasMany: HasManyIR[] = Object.entries(mDef.hasMany ?? {}).map(([name, rel]) => ({
      name,
      target: rel.target,
      foreignKey: rel.foreignKey,
      load: rel.load ?? "partial",
    }));

    const indexes: IndexIR[] = (mDef.indexes ?? []).map((idx) => {
      if (idx.fields.length === 0) {
        throw new Error(`Composite index '${modelName}.${idx.name}' must include at least one field`);
      }
      for (const fn of idx.fields) {
        if (!fieldMap.has(fn)) {
          throw new Error(
            `Composite index '${modelName}.${idx.name}' references unknown field '${fn}'`,
          );
        }
      }
      return { name: idx.name, fields: [...idx.fields] };
    });

    models.push({
      name: modelName,
      ...modelSource(mDef),
      syncGroups: [...mDef.syncGroups],
      ...(mDef.allowedSyncGroupPrefixes && mDef.allowedSyncGroupPrefixes.length > 0
        ? { allowedSyncGroupPrefixes: [...mDef.allowedSyncGroupPrefixes] }
        : {}),
      fields,
      ...(indexes.length > 0 ? { indexes } : {}),
      crdtFields,
      hasMany,
    });
  }

  schemaDescriptorOfIR({ models });
  // Validate hasMany relations across models
  const modelMap = new Map(models.map((x) => [x.name, x]));
  for (const model of models) {
    for (const rel of model.hasMany) {
      const target = modelMap.get(rel.target);
      if (!target) {
        throw new Error(
          `Relation '${model.name}.${rel.name}' targets unknown model '${rel.target}'`,
        );
      }
      const fkField = target.fields.find((x) => x.name === rel.foreignKey);
      if (!fkField) {
        throw new Error(
          `Relation '${model.name}.${rel.name}' references missing foreignKey '${rel.target}.${rel.foreignKey}'`,
        );
      }
      if (!fkField.indexed) {
        throw new Error(
          `Relation '${model.name}.${rel.name}' requires '${rel.target}.${rel.foreignKey}' to be indexed`,
        );
      }
    }
  }

  // Validate commands
  const commands: CommandIR[] = [];
  for (const [cmdName, cDef] of Object.entries(def.commands ?? {})) {
    const targetModel = modelMap.get(cDef.model);
    if (!targetModel) {
      throw new Error(`Command '${cmdName}' targets unknown model '${cDef.model}'`);
    }
    const payload = Object.entries(cDef.payload).map(([name, fd]) => unwrapField(name, fd));
    const payloadSet = new Set(payload.map((p) => p.name));
    const fieldSet = new Set(targetModel.fields.map((x) => x.name));
    const op = cDef.serverOnly ? ({ kind: "serverOnly" } as const) : (cDef.op ?? { kind: "serverOnly" });

    if (op.kind !== "serverOnly") {
      if (!fieldSet.has(op.field)) {
        throw new Error(`Command '${cmdName}' op targets unknown field '${cDef.model}.${op.field}'`);
      }
      const pField = op.kind === "increment" ? op.byPayloadField : op.fromPayloadField;
      if (!payloadSet.has(pField)) {
        throw new Error(`Command '${cmdName}' op references unknown payload field '${pField}'`);
      }
    }

    commands.push({
      name: cmdName,
      model: cDef.model,
      payload,
      op,
    });
  }

  // Validate declarative migrations
  const migrations: MigrationIR[] = [];
  for (const m of def.migrations ?? []) {
    if (!Number.isInteger(m.fromVersion) || m.fromVersion < 1) {
      throw new Error(`Migration fromVersion must be an integer >= 1 (got ${m.fromVersion})`);
    }
    if (!Number.isInteger(m.toVersion) || m.toVersion <= m.fromVersion) {
      throw new Error(
        `Migration toVersion (${m.toVersion}) must be > fromVersion (${m.fromVersion})`,
      );
    }
    if (m.toVersion > def.version) {
      throw new Error(
        `Migration toVersion (${m.toVersion}) exceeds schema version (${def.version})`,
      );
    }
    if (!m.steps || m.steps.length === 0) {
      throw new Error(`Migration v${m.fromVersion}->v${m.toVersion} must include at least one step`);
    }
    migrations.push({
      fromVersion: m.fromVersion,
      toVersion: m.toVersion,
      steps: m.steps.map((s) =>
        s.kind === "recomputeSyncGroups" ? { ...s, templates: [...s.templates] } : { ...s },
      ),
    });
  }
  migrations.sort((a, b) => a.fromVersion - b.fromVersion || a.toVersion - b.toVersion);

  const canonical = JSON.stringify({
    version: def.version,
    minClientVersion,
    models,
    commands,
    migrations,
  });
  return {
    irVersion: 1,
    schemaVersion: def.version,
    minClientVersion,
    schemaHash: fnv1aHex(canonical),
    models,
    commands,
    migrations,
  };
}

export interface SchemaDiffResult {
  compatible: boolean;
  breaking: string[];
  additive: string[];
}

/**
 * Compare two `SchemaIR` snapshots to catch accidental breaking changes in CI
 * or during `syncbase codegen` / `syncbase diff` unless `schemaVersion` was bumped.
 *
 * Catches:
 * - Removed models, fields, CRDT fields, or relations
 * - Field type changes or CRDT codec changes
 * - Removed enum values
 * - Dropped field indexes, dropped/modified composite indexes, or dropped full-text indexes
 * - Changed `syncGroups` routing templates
 * - Narrowing an optional field to required
 */
export function diffSchemaIR(prev: SchemaIR, next: SchemaIR): SchemaDiffResult {
  const breaking: string[] = [];
  const additive: string[] = [];
  const nextModels = new Map(next.models.map((x) => [x.name, x]));
  const prevModels = new Map(prev.models.map((x) => [x.name, x]));

  for (const pm of prev.models) {
    const nm = nextModels.get(pm.name);
    if (!nm) {
      breaking.push(`Removed model '${pm.name}'`);
      continue;
    }

    // `scope.load` only says what a client fetches first: the rows stay where they are.
    const source = ({ scope }: ModelIR) => JSON.stringify(scope && [scope.kind, scope.parent, scope.foreignKey]);
    if (source(pm) !== source(nm) || pm.syncMode !== nm.syncMode) {
      breaking.push(`Changed scope or syncMode on '${pm.name}'`);
    }
    // Check syncGroups routing templates
    const prevGroups = [...pm.syncGroups].sort();
    const nextGroups = [...nm.syncGroups].sort();
    if (
      prevGroups.length !== nextGroups.length ||
      prevGroups.some((g, i) => g !== nextGroups[i])
    ) {
      breaking.push(
        `Changed syncGroups templates on '${pm.name}': [${prevGroups.join(", ")}] -> [${nextGroups.join(", ")}]`,
      );
    }

    // Check fields, enum values, indexes, fullText, optionality
    const nextFields = new Map(nm.fields.map((x) => [x.name, x]));
    for (const pf of pm.fields) {
      const nf = nextFields.get(pf.name);
      if (!nf) {
        breaking.push(`Removed field '${pm.name}.${pf.name}'`);
        continue;
      }
      if (nf.kind !== pf.kind) {
        breaking.push(`Changed type of '${pm.name}.${pf.name}' from '${pf.kind}' to '${nf.kind}'`);
      }
      if (pf.optional && !nf.optional) {
        breaking.push(`Made optional field '${pm.name}.${pf.name}' required`);
      }
      if (pf.indexed && !nf.indexed) {
        breaking.push(`Dropped index on '${pm.name}.${pf.name}'`);
      } else if (!pf.indexed && nf.indexed) {
        additive.push(`Added index on '${pm.name}.${pf.name}'`);
      }
      if (pf.fullText && !nf.fullText) {
        breaking.push(`Dropped full-text index on '${pm.name}.${pf.name}'`);
      } else if (!pf.fullText && nf.fullText) {
        additive.push(`Added full-text index on '${pm.name}.${pf.name}'`);
      }
      if (pf.enumValues && pf.enumValues.length > 0) {
        const nextEnums = new Set(nf.enumValues ?? []);
        const removed = pf.enumValues.filter((v) => !nextEnums.has(v));
        if (removed.length > 0) {
          breaking.push(
            `Removed enum value(s) [${removed.join(", ")}] from '${pm.name}.${pf.name}'`,
          );
        }
        const prevEnums = new Set(pf.enumValues);
        const added = (nf.enumValues ?? []).filter((v) => !prevEnums.has(v));
        if (added.length > 0) {
          additive.push(`Added enum value(s) [${added.join(", ")}] to '${pm.name}.${pf.name}'`);
        }
      }
    }

    // Check composite indexes
    const prevIdxMap = new Map((pm.indexes ?? []).map((i) => [i.name, i]));
    const nextIdxMap = new Map((nm.indexes ?? []).map((i) => [i.name, i]));
    for (const [idxName, pIdx] of prevIdxMap) {
      const nIdx = nextIdxMap.get(idxName);
      if (!nIdx) {
        breaking.push(`Dropped composite index '${pm.name}.${idxName}'`);
      } else if (
        pIdx.fields.length !== nIdx.fields.length ||
        pIdx.fields.some((f, i) => f !== nIdx.fields[i])
      ) {
        breaking.push(
          `Changed composite index '${pm.name}.${idxName}' fields [${pIdx.fields.join(", ")}] -> [${nIdx.fields.join(", ")}]`,
        );
      }
    }
    for (const [idxName] of nextIdxMap) {
      if (!prevIdxMap.has(idxName)) {
        additive.push(`Added composite index '${pm.name}.${idxName}'`);
      }
    }

    // Check CRDT fields
    const nextCrdts = new Map(nm.crdtFields.map((x) => [x.name, x]));
    for (const pc of pm.crdtFields) {
      const nc = nextCrdts.get(pc.name);
      if (!nc) breaking.push(`Removed CRDT field '${pm.name}.${pc.name}'`);
      else if (nc.codec !== pc.codec) {
        breaking.push(
          `Changed CRDT codec of '${pm.name}.${pc.name}' from '${pc.codec}' to '${nc.codec}'`,
        );
      }
    }

    // Check hasMany relations
    const nextRels = new Map(nm.hasMany.map((r) => [r.name, r]));
    for (const pr of pm.hasMany) {
      const nr = nextRels.get(pr.name);
      if (!nr) {
        breaking.push(`Removed relation '${pm.name}.${pr.name}'`);
      } else if (nr.target !== pr.target || nr.foreignKey !== pr.foreignKey) {
        breaking.push(
          `Changed relation '${pm.name}.${pr.name}' from ${pr.target}.${pr.foreignKey} to ${nr.target}.${nr.foreignKey}`,
        );
      }
    }
  }

  for (const nm of next.models) {
    const pm = prevModels.get(nm.name);
    if (!pm) {
      additive.push(`Added model '${nm.name}'`);
      continue;
    }
    const prevFields = new Set(pm.fields.map((x) => x.name));
    for (const nf of nm.fields) {
      if (!prevFields.has(nf.name)) additive.push(`Added field '${nm.name}.${nf.name}'`);
    }
    const prevCrdts = new Set(pm.crdtFields.map((x) => x.name));
    for (const nc of nm.crdtFields) {
      if (!prevCrdts.has(nc.name)) additive.push(`Added CRDT field '${nm.name}.${nc.name}'`);
    }
  }

  const compatible = breaking.length === 0 || next.schemaVersion > prev.schemaVersion;
  return { compatible, breaking, additive };
}

export interface ExtractModelsOptions {
  version?: number;
  minClientVersion?: number;
  commands?: readonly CommandDefinition<any>[];
  migrations?: readonly MigrationIR[];
}

/**
 * The IR codec of a `CrdtCodec.name`: the built-in it names (the IR calls Yjs documents
 * `yjs`, the engine `yrs`), else the name itself.
 */
export function crdtCodecKindOfName(name: string): CrdtCodecKind {
  const engineName = engineCrdtCodecName(name);
  return engineName === "yrs" ? "yjs" : engineName;
}

/**
 * Extract a canonical `SchemaIR` directly from decorated TypeScript `@model`
 * classes (`@field`, `@belongsTo`, `@hasMany`, `@crdtField`) for TS-only apps
 * that want `diffSchemaIR`, CI schema checks, or cross-platform codegen without
 * duplicating a `defineSchema(...)` block.
 */
export function extractSchemaIRFromModels(
  models: readonly ModelClass[],
  options: ExtractModelsOptions = {},
): SchemaIR {
  const version = options.version ?? 1;
  const minClientVersion = options.minClientVersion ?? 1;
  const modelIRs: ModelIR[] = [];

  for (const ctor of models) {
    const meta = getModelMeta(ctor);
    const fields: FieldIR[] = [];
    const seen = new Set<string>();

    for (const fMeta of meta.fields.values()) {
      seen.add(fMeta.name);
      const kind: ScalarKind = fMeta.enumValues?.length
        ? "enum"
        : fMeta.type === "number"
          ? "float"
          : fMeta.type === "boolean"
            ? "bool"
            : fMeta.type === "json"
              ? "json"
              : fMeta.type === "bytes"
                ? "bytes"
                : "string";
      fields.push({
        name: fMeta.name,
        kind,
        indexed: fMeta.indexed,
        optional: fMeta.optional,
        ...(fMeta.lazy ? { lazy: true as const } : {}),
        ...(fMeta.fullText ? { fullText: true } : {}),
        ...(fMeta.enumValues?.length ? { enumValues: [...fMeta.enumValues] } : {}),
      });
    }

    for (const rel of meta.belongsTo.values()) {
      const targetName = getModelMeta(rel.target()).name;
      if (!seen.has(rel.foreignKey)) {
        seen.add(rel.foreignKey);
        fields.push({
          name: rel.foreignKey,
          kind: "ref",
          indexed: rel.indexed,
          optional: false,
          refModel: targetName,
        });
      }
    }

    const crdtFields: CrdtFieldIR[] = Array.from(meta.crdtFields.values()).map((c) => ({
      name: c.property,
      codec: crdtCodecKindOfName(c.codec.name),
      ...(c.lazy ? {} : { lazy: false as const }),
    }));

    const hasMany: HasManyIR[] = Array.from(meta.hasMany.values()).map((rel) => ({
      name: rel.property,
      target: getModelMeta(rel.target()).name,
      foreignKey: rel.foreignKey,
      load: rel.load === "instant" ? "instant" : "partial",
    }));

    const indexes: IndexIR[] = meta.indexes.map((i) => ({ name: i.name, fields: [...i.fields] }));

    modelIRs.push({
      name: meta.name,
      ...modelSource(meta),
      syncGroups: [...meta.syncGroupTemplates],
      ...(meta.allowedSyncGroupPrefixes.length > 0
        ? { allowedSyncGroupPrefixes: [...meta.allowedSyncGroupPrefixes] }
        : {}),
      fields,
      ...(indexes.length > 0 ? { indexes } : {}),
      crdtFields,
      hasMany,
    });
  }

  schemaDescriptorOfIR({ models: modelIRs });
  const commands: CommandIR[] = (options.commands ?? []).map((c) => ({
    name: c.name,
    model: c.model,
    payload: [],
    op: { kind: "serverOnly" },
  }));

  const migrations: MigrationIR[] = (options.migrations ?? []).map((mig) => ({
    fromVersion: mig.fromVersion,
    toVersion: mig.toVersion,
    steps: mig.steps.map((s) =>
      s.kind === "recomputeSyncGroups" ? { ...s, templates: [...s.templates] } : { ...s },
    ),
  }));

  const canonical = JSON.stringify({
    version,
    minClientVersion,
    models: modelIRs,
    commands,
    migrations,
  });

  return {
    irVersion: 1,
    schemaVersion: version,
    minClientVersion,
    schemaHash: fnv1aHex(canonical),
    models: modelIRs,
    commands,
    migrations,
  };
}

/**
 * Convert a compiled `SchemaIR` into the runtime `SchemaDescriptor` format
 * consumed by `SyncbaseEngine`, `WorkspaceSequencer`, and `compactWorkspaceR2`.
 * For an IR parsed from `@model` classes whose fields name their `type`, it is the
 * descriptor `buildSchemaDescriptor` gives for those classes.
 */
export function schemaIRToDescriptor(ir: SchemaIR): SchemaDescriptor {
  return schemaDescriptorOfIR(ir);
}
