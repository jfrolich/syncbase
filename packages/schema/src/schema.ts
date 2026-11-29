/**
 * Declarative TypeScript schema builder (`defineSchema`, `m`, `f`, `cmd`) and
 * canonical language-neutral `SchemaIR` compiler + breaking-change validator.
 *
 * One `syncbase/schema.ts` file compiles to `schema.ir.json` and emits
 * idiomatic TypeScript (`@model`), Swift (`@Observable`), Kotlin (`StateFlow`),
 * and Rust bindings.
 */

export type ScalarKind = "string" | "int" | "float" | "bool" | "json" | "enum" | "ref";

export type BuiltinCrdtKind = "yjs" | "fractional_order" | "pn_counter" | "lww_set";

export type LoadStrategy = "instant" | "partial";

export interface FieldDef {
  readonly kind: ScalarKind;
  readonly indexed: boolean;
  readonly optional: boolean;
  readonly defaultValue?: string | number | boolean | null;
  readonly enumValues?: readonly string[];
  readonly refModel?: string;
}

export interface CrdtDef {
  readonly codec: BuiltinCrdtKind;
}

export interface HasManyDef {
  readonly target: string;
  readonly foreignKey: string;
  readonly load?: LoadStrategy;
}

export interface ModelDef {
  readonly loadStrategy: LoadStrategy;
  readonly syncGroups: readonly string[];
  readonly fields: Record<string, FieldBuilder<any> | FieldDef>;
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

export interface SchemaDefinition {
  readonly version: number;
  readonly models: Record<string, ModelDef>;
  readonly commands?: Record<string, CommandDef>;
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
  crdt: (codec: BuiltinCrdtKind): CrdtDef => ({ codec }),
};

export const m = {
  model: (def: {
    loadStrategy?: LoadStrategy;
    syncGroups?: readonly string[];
    fields: Record<string, FieldBuilder<any> | FieldDef>;
    hasMany?: Record<string, HasManyDef>;
    crdt?: Record<string, CrdtDef>;
  }): ModelDef => ({
    loadStrategy: def.loadStrategy ?? "instant",
    syncGroups: def.syncGroups ?? [],
    fields: def.fields,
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

export function defineSchema(def: SchemaDefinition): SchemaDefinition {
  return def;
}

// --- Canonical language-neutral IR ---

export interface FieldIR {
  name: string;
  kind: ScalarKind;
  indexed: boolean;
  optional: boolean;
  defaultValue?: string | number | boolean | null;
  enumValues?: string[];
  refModel?: string;
}

export interface CrdtFieldIR {
  name: string;
  codec: BuiltinCrdtKind;
}

export interface HasManyIR {
  name: string;
  target: string;
  foreignKey: string;
  load: LoadStrategy;
}

export interface ModelIR {
  name: string;
  loadStrategy: LoadStrategy;
  syncGroups: string[];
  fields: FieldIR[];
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
  schemaHash: string;
  models: ModelIR[];
  commands: CommandIR[];
}

function unwrapField(name: string, raw: FieldBuilder<any> | FieldDef): FieldIR {
  const d = raw instanceof FieldBuilder ? raw.toDef() : raw;
  return {
    name,
    kind: d.kind,
    indexed: d.indexed,
    optional: d.optional,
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
      codec: c.codec,
    }));

    const hasMany: HasManyIR[] = Object.entries(mDef.hasMany ?? {}).map(([name, rel]) => ({
      name,
      target: rel.target,
      foreignKey: rel.foreignKey,
      load: rel.load ?? "partial",
    }));

    models.push({
      name: modelName,
      loadStrategy: mDef.loadStrategy,
      syncGroups: [...mDef.syncGroups],
      fields,
      crdtFields,
      hasMany,
    });
  }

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

  const canonical = JSON.stringify({ version: def.version, models, commands });
  return {
    irVersion: 1,
    schemaVersion: def.version,
    schemaHash: fnv1aHex(canonical),
    models,
    commands,
  };
}

export interface SchemaDiffResult {
  compatible: boolean;
  breaking: string[];
  additive: string[];
}

/**
 * Compare two `SchemaIR` snapshots to catch accidental breaking changes in CI
 * or during `syncbase codegen` unless `schemaVersion` was bumped.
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
    const nextFields = new Map(nm.fields.map((x) => [x.name, x]));
    for (const pf of pm.fields) {
      const nf = nextFields.get(pf.name);
      if (!nf) {
        breaking.push(`Removed field '${pm.name}.${pf.name}'`);
      } else if (nf.kind !== pf.kind) {
        breaking.push(`Changed type of '${pm.name}.${pf.name}' from '${pf.kind}' to '${nf.kind}'`);
      }
    }
    const nextCrdts = new Map(nm.crdtFields.map((x) => [x.name, x]));
    for (const pc of pm.crdtFields) {
      const nc = nextCrdts.get(pc.name);
      if (!nc) breaking.push(`Removed CRDT field '${pm.name}.${pc.name}'`);
      else if (nc.codec !== pc.codec) {
        breaking.push(`Changed CRDT codec of '${pm.name}.${pc.name}' from '${pc.codec}' to '${nc.codec}'`);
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
  }

  const compatible = breaking.length === 0 || next.schemaVersion > prev.schemaVersion;
  return { compatible, breaking, additive };
}
