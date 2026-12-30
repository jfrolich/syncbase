import { type CrdtCodec, engineCrdtCodecName } from "./crdt.ts";
import type { FieldType, IndexSchema, LoadStrategy, ModelSchema, ModelSource, SchemaDescriptor } from "./types.ts";

// Polyfill Symbol.metadata for browsers (Chrome/Safari/Firefox) that haven't shipped it natively yet,
// so TypeScript's emitted Stage 3 decorator helper always allocates a shared metadata object per class.
if (typeof Symbol === "function" && !(Symbol as { metadata?: symbol }).metadata) {
  Object.defineProperty(Symbol, "metadata", {
    value: Symbol.for("Symbol.metadata"),
    writable: false,
    enumerable: false,
    configurable: true,
  });
}
const METADATA_SYMBOL: symbol =
  (Symbol as { metadata?: symbol }).metadata ?? Symbol.for("Symbol.metadata");

export interface FieldMeta {
  name: string;
  type: FieldType;
  indexed: boolean;
  lazy: boolean;
  fullText: boolean;
  optional: boolean;
  enumValues?: string[];
  defaultValue?: () => unknown;
  /** @internal An `accessor` field's initializer value on an instance (what a row lacking the field shows). */
  readInitial?: (instance: object) => unknown;
  /** @internal No `type` option: `@model` takes the type from the field's initial value. */
  inferType?: boolean;
}

/** The field type of an initial value: `0` is a number, `[]` and `{}` are JSON, and so on. */
function fieldTypeOf(value: unknown): FieldType {
  if (typeof value === "number") return "number";
  if (typeof value === "boolean") return "boolean";
  if (value instanceof Uint8Array) return "bytes";
  if (typeof value === "object" && value !== null) return "json";
  return "string";
}

/**
 * Give each field declared without a `type` the type of its initial value, read from one
 * instance built without a store (`@field() accessor tokensUsed = 0` is a number). A field
 * whose instance cannot be built, or whose initial value is `undefined` or `null`, stays a string.
 */
function inferFieldTypes(target: ModelClass, fields: Map<string, FieldMeta>): void {
  const pending = [...fields.values()].filter((f) => f.inferType);
  if (pending.length === 0) return;
  let probe: Record<string, unknown> | null = null;
  try {
    probe = new target() as Record<string, unknown>;
  } catch {
    // A constructor that needs arguments: use the `default` options only.
  }
  for (const f of pending) {
    let value: unknown;
    try {
      value = probe ? (f.readInitial ? f.readInitial(probe) : probe[f.name]) : f.defaultValue?.();
    } catch {
      value = f.defaultValue?.();
    }
    f.type = fieldTypeOf(value);
    delete f.inferType;
  }
}

export interface BelongsToMeta {
  property: string;
  foreignKey: string;
  target: () => ModelClass;
  indexed: boolean;
  load: "lazy" | "eager";
}

export interface HasManyMeta {
  property: string;
  foreignKey: string;
  target: () => ModelClass;
  load: "partial" | "instant";
  pageSize?: number;
  orderBy?: string | readonly [string, "asc" | "desc"];
}

export interface CrdtFieldMeta {
  property: string;
  codec: CrdtCodec<any>;
  lazy: boolean;
}

export interface ModelMeta extends ModelSource {
  name: string;
  ctor: ModelClass;
  loadStrategy: LoadStrategy;
  fields: Map<string, FieldMeta>;
  belongsTo: Map<string, BelongsToMeta>;
  hasMany: Map<string, HasManyMeta>;
  crdtFields: Map<string, CrdtFieldMeta>;
  indexes: IndexSchema[];
  allowedSyncGroupPrefixes: string[];
  syncGroupTemplates: string[];
  syncGroupsFn?: (instance: any) => string[];
}

// eslint-disable-next-line @typescript-eslint/no-explicit-any
export type ModelClass<T = any> = new (...args: any[]) => T;

interface PendingClassMeta {
  fields: Map<string, FieldMeta>;
  belongsTo: Map<string, BelongsToMeta>;
  hasMany: Map<string, HasManyMeta>;
  crdtFields: Map<string, CrdtFieldMeta>;
}

const metadataKey = Symbol("syncbase.pendingMeta");
const classMetaMap = new WeakMap<Function, ModelMeta>();
let fallbackPendingMeta: PendingClassMeta | null = null;

function createEmptyPendingMeta(): PendingClassMeta {
  return {
    fields: new Map(),
    belongsTo: new Map(),
    hasMany: new Map(),
    crdtFields: new Map(),
  };
}

function ensurePendingMeta(metadataObj: Record<PropertyKey, unknown> | undefined): PendingClassMeta {
  if (!metadataObj) {
    if (!fallbackPendingMeta) {
      fallbackPendingMeta = createEmptyPendingMeta();
    }
    return fallbackPendingMeta;
  }
  let existing = metadataObj[metadataKey] as PendingClassMeta | undefined;
  if (!existing) {
    existing = createEmptyPendingMeta();
    metadataObj[metadataKey] = existing;
  }
  return existing;
}

function consumePendingMeta(metadataObj: Record<PropertyKey, unknown> | undefined): PendingClassMeta {
  if (!metadataObj) {
    const out = fallbackPendingMeta ?? createEmptyPendingMeta();
    fallbackPendingMeta = null;
    return out;
  }
  return ensurePendingMeta(metadataObj);
}

export function getModelMeta(ctor: Function): ModelMeta {
  const meta = classMetaMap.get(ctor);
  if (!meta) {
    throw new Error(
      `Model class '${ctor.name}' is not decorated with @model(). Add @model() to the class.`,
    );
  }
  return meta;
}

export function tryGetModelMeta(ctor: Function): ModelMeta | undefined {
  return classMetaMap.get(ctor);
}

/**
 * Build the serializable `SchemaDescriptor` passed to `syncbase-core` / `syncbase-wasm`
 * and the Cloudflare Sequencer DO.
 */
export function buildSchemaDescriptor(models: ModelClass[]): SchemaDescriptor {
  const descriptor: SchemaDescriptor = { models: {} };
  for (const ctor of models) {
    const meta = getModelMeta(ctor);
    const fields: ModelSchema["fields"] = [];
    const seen = new Set<string>();

    for (const f of meta.fields.values()) {
      seen.add(f.name);
      fields.push({
        name: f.name,
        fieldType: f.type,
        indexed: f.indexed,
        lazy: f.lazy,
        ...(f.fullText ? { fullText: true } : {}),
      });
    }
    for (const rel of meta.belongsTo.values()) {
      if (!seen.has(rel.foreignKey)) {
        seen.add(rel.foreignKey);
        fields.push({
          name: rel.foreignKey,
          fieldType: "string",
          indexed: rel.indexed,
          lazy: false,
        });
      }
    }
    for (const cf of meta.crdtFields.values()) {
      if (!seen.has(cf.property)) {
        seen.add(cf.property);
        fields.push({
          name: cf.property,
          fieldType: "crdt",
          indexed: false,
          lazy: cf.lazy,
          ...(cf.codec.name ? { crdtCodec: engineCrdtCodecName(cf.codec.name) } : {}),
        });
      }
    }

    descriptor.models[meta.name] = {
      name: meta.name,
      ...modelSource(meta),
      fields,
      indexes: meta.indexes.map((idx) => ({ name: idx.name, fields: [...idx.fields] })),
      allowedSyncGroupPrefixes: meta.allowedSyncGroupPrefixes,
    };
  }
  return validateModelSources(descriptor);
}

export function parseScopeKey(key: string): { kind: string; id: string } {
  const i = key.indexOf(":");
  const kind = key.slice(0, i), id = key.slice(i + 1);
  if (i < 1 || !/^[a-z][a-z0-9_-]{0,31}$/.test(kind) || !id || id.length > 256 || /[\x00-\x1f/\\]/.test(id)) {
    throw new Error("invalid scope key");
  }
  return { kind, id };
}

export function modelSource({ scope, syncMode, loadStrategy }: { scope?: ModelSource["scope"]; syncMode?: string; loadStrategy?: LoadStrategy }): ModelSource & { loadStrategy: LoadStrategy } {
  if (syncMode !== undefined && syncMode !== "query-only" && syncMode !== "server-only" && syncMode !== "sync") throw new Error("invalid syncMode");
  if (scope && syncMode === "query-only") throw new Error("scoped model cannot be query-only");
  if (scope?.load !== undefined && scope.load !== "partial") throw new Error("invalid scope load: only \"partial\"");
  if (scope?.load && (syncMode === "server-only" || (loadStrategy ?? "partial") !== "partial")) throw new Error("a scope with load \"partial\" needs a synced model with loadStrategy \"partial\"");
  if ((scope || syncMode === "query-only") && loadStrategy === "instant") throw new Error("scoped and query-only models cannot be instant");
  const serverOnly = syncMode === "server-only";
  if (serverOnly && loadStrategy !== undefined && loadStrategy !== "explicit") throw new Error("a server-only model has no loadStrategy: clients never load it");
  return {
    loadStrategy: loadStrategy ?? (serverOnly ? "explicit" : scope ? "partial" : syncMode === "query-only" ? "explicit" : "instant"),
    ...(scope && { scope: { kind: scope.kind, parent: scope.parent, foreignKey: scope.foreignKey, ...(scope.load && { load: scope.load }) } }),
    ...(syncMode && { syncMode }),
  };
}

export function validateModelSources(descriptor: SchemaDescriptor): SchemaDescriptor {
  const parents = new Map<string, string>();
  for (const model of Object.values(descriptor.models)) {
    if (!model.scope) continue;
    const { kind, parent, foreignKey } = model.scope;
    if (!/^[a-z][a-z0-9_-]{0,31}$/.test(kind)) throw new Error(`invalid scope kind: ${kind}`);
    const p = descriptor.models[parent];
    if (!p || p.scope || p.syncMode === "query-only" || p.syncMode === "server-only" || (parents.has(kind) && parents.get(kind) !== parent)) {
      throw new Error(`scope ${kind} requires one workspace parent`);
    }
    parents.set(kind, parent);
    if (!model.fields.some(f => f.name === foreignKey && f.indexed && f.fieldType === "string")) {
      throw new Error(`${model.name}.${foreignKey} scope foreignKey must be an indexed string`);
    }
  }
  return descriptor;
}

export interface ModelOptions<T = any> extends ModelSource {
  name?: string;
  /** When the model's rows are loaded (default `"instant"`: all of them, with the bootstrap). */
  loadStrategy?: LoadStrategy;
  indexes?: IndexSchema[];
  allowedSyncGroupPrefixes?: string[];
  /** Declarative form of `syncGroups`: `{field}` is replaced by the row's value. `syncGroups` wins when both are set. */
  syncGroupTemplates?: string[];
  syncGroups?: (instance: T) => string[];
}

/** The groups that templates give a row, as the engine's `eval_sync_groups` computes them. */
function templateSyncGroups(templates: readonly string[] = []): ModelMeta["syncGroupsFn"] {
  if (templates.length === 0) return undefined;
  return (row) => templates.map((t) => t.replace(/\{([A-Za-z0-9_]+)\}/g, (_, field: string) => String(row[field])));
}

/**
 * Stage 3 class decorator registering a `Model` subclass with runtime schema metadata.
 */
export function model<T = any>(options: ModelOptions<T> = {}) {
  const source = modelSource(options);
  return function <Ctor extends ModelClass<T>>(
    target: Ctor,
    context: ClassDecoratorContext<Ctor>,
  ): void {
    const metaObj = context.metadata as Record<PropertyKey, unknown> | undefined;
    const pending = consumePendingMeta(metaObj);
    const name = options.name ?? String(context.name ?? target.name);

    const modelMeta: ModelMeta = {
      name,
      ctor: target,
      ...source,
      fields: new Map(pending.fields),
      belongsTo: new Map(pending.belongsTo),
      hasMany: new Map(pending.hasMany),
      crdtFields: new Map(pending.crdtFields),
      indexes: (options.indexes ?? []).map((i) => ({ name: i.name, fields: [...i.fields] })),
      allowedSyncGroupPrefixes: options.allowedSyncGroupPrefixes ?? [],
      syncGroupTemplates: [...(options.syncGroupTemplates ?? [])],
      syncGroupsFn: options.syncGroups ?? templateSyncGroups(options.syncGroupTemplates),
    };
    classMetaMap.set(target, modelMeta);
    // Attach symbol lookup as well for environments inspecting metadata directly.
    (target as unknown as Record<PropertyKey, unknown>)[METADATA_SYMBOL] = modelMeta;
    // After registration: building the probe instance may read the model's metadata.
    inferFieldTypes(target, modelMeta.fields);
  };
}

export interface FieldOptions<T = unknown> {
  type?: FieldType;
  indexed?: boolean;
  lazy?: boolean;
  fullText?: boolean;
  optional?: boolean;
  enumValues?: readonly string[];
  default?: () => T;
}

/**
 * Stage 3 decorator supporting BOTH native `accessor` fields (`@field() accessor title = ""`)
 * and standard class fields (`@field() title!: string`).
 */
export function field<T = unknown>(options: FieldOptions<T> = {}) {
  return function (
    _target: unknown,
    context: ClassAccessorDecoratorContext<any, T> | ClassFieldDecoratorContext<any, T>,
  ): any {
    const propName = String(context.name);
    const metaObj = context.metadata as Record<PropertyKey, unknown> | undefined;
    const pending = ensurePendingMeta(metaObj);

    pending.fields.set(propName, {
      name: propName,
      type: options.type ?? "string",
      ...(options.type || options.enumValues ? {} : { inferType: true }),
      indexed: options.indexed ?? false,
      lazy: options.lazy ?? false,
      fullText: options.fullText ?? false,
      optional: options.optional ?? false,
      ...(options.enumValues ? { enumValues: [...options.enumValues] } : {}),
      defaultValue: options.default,
    });

    if (context.kind === "accessor") {
      const accessorTarget = _target as ClassAccessorDecoratorTarget<any, T>;
      // The initializer value is read from the accessor's own storage (writes go to the field's
      // signal, never there). Not from an `init` hook: Bun shares the module-level decorator
      // state of two decorated classes in one file, so `init` hooks can run with the other
      // class's field names.
      pending.fields.get(propName)!.readInitial = (instance) => {
        try {
          const v = accessorTarget.get.call(instance);
          return v !== undefined ? v : options.default?.();
        } catch {
          return options.default?.();
        }
      };
      return {
        get(this: any): T {
          if (!this._hasField(propName)) {
            let rawInit: T | undefined;
            try {
              rawInit = accessorTarget.get.call(this);
            } catch {
              rawInit = undefined;
            }
            const val = rawInit !== undefined ? rawInit : options.default?.();
            this._initField(propName, val);
          }
          return this._readField(propName) as T;
        },
        set(this: any, value: T): void {
          this._writeField(propName, value);
        },
      };
    }

    // Standard class field: install reactive getter/setter on instance right after construction.
    context.addInitializer(function (this: any) {
      const ownDesc = Object.getOwnPropertyDescriptor(this, propName);
      const initialVal = ownDesc?.value !== undefined ? ownDesc.value : options.default?.();
      if (initialVal !== undefined) {
        this._initField(propName, initialVal);
      }
      Object.defineProperty(this, propName, {
        configurable: true,
        enumerable: true,
        get() {
          return this._readField(propName);
        },
        set(val: T) {
          this._writeField(propName, val);
        },
      });
    });

    return (initialValue: T) => initialValue;
  };
}

export interface BelongsToOptions {
  foreignKey?: string;
  indexed?: boolean;
  load?: "lazy" | "eager";
}

/**
 * Stage 3 decorator declaring a many-to-one relation (`todo.team`).
 * Reading the property resolves the target model from `SyncedStore` (throwing a
 * React Suspense promise if lazy/unhydrated).
 */
export function belongsTo<T>(
  targetFactory: () => ModelClass<T>,
  options: BelongsToOptions = {},
) {
  return function (
    _target: unknown,
    context:
      | ClassAccessorDecoratorContext<any, T | undefined>
      | ClassFieldDecoratorContext<any, T | undefined>,
  ): any {
    const propName = String(context.name);
    const foreignKey = options.foreignKey ?? `${propName}Id`;
    const metaObj = context.metadata as Record<PropertyKey, unknown> | undefined;
    const pending = ensurePendingMeta(metaObj);

    pending.belongsTo.set(propName, {
      property: propName,
      foreignKey,
      target: targetFactory,
      indexed: options.indexed ?? true,
      load: options.load ?? "lazy",
    });

    if (context.kind === "accessor") {
      return {
        get(this: any): T | undefined {
          return this._readBelongsTo(propName);
        },
        set(this: any, value: T | undefined): void {
          this._writeBelongsTo(propName, value);
        },
      };
    }

    context.addInitializer(function (this: any) {
      Object.defineProperty(this, propName, {
        configurable: true,
        enumerable: false,
        get() {
          return this._readBelongsTo(propName);
        },
        set(value: T | undefined) {
          this._writeBelongsTo(propName, value);
        },
      });
    });

    return () => undefined;
  };
}

export interface HasManyOptions {
  foreignKey: string;
  load?: "partial" | "instant";
  /** Rows the collection loads at first and with each `loadMore()` (default `DEFAULT_PAGE_SIZE`). */
  pageSize?: number;
  /** The order of the collection's rows: a field of the target (ascending), or `[field, direction]`. Default: by id. */
  orderBy?: string | readonly [string, "asc" | "desc"];
}

/**
 * Stage 3 decorator declaring a one-to-many `ReactiveCollection<T>` (`team.todos`): a page of
 * the rows (`pageSize`, in `orderBy` order) with `hasMore`, `loadMore()` and `count`.
 * Reading `.items` loads the first page + React Suspense when not hydrated.
 */
export function hasMany<T>(
  targetFactory: () => ModelClass<T>,
  options: HasManyOptions,
) {
  return function (
    _target: unknown,
    context: ClassAccessorDecoratorContext<any, any> | ClassFieldDecoratorContext<any, any>,
  ): any {
    const propName = String(context.name);
    const metaObj = context.metadata as Record<PropertyKey, unknown> | undefined;
    const pending = ensurePendingMeta(metaObj);

    pending.hasMany.set(propName, {
      property: propName,
      foreignKey: options.foreignKey,
      target: targetFactory,
      load: options.load ?? "partial",
      ...(options.pageSize !== undefined ? { pageSize: options.pageSize } : {}),
      ...(options.orderBy !== undefined ? { orderBy: options.orderBy } : {}),
    });

    if (context.kind === "accessor") {
      return {
        get(this: any) {
          return this._readHasMany(propName);
        },
      };
    }

    context.addInitializer(function (this: any) {
      Object.defineProperty(this, propName, {
        configurable: true,
        enumerable: false,
        get() {
          return this._readHasMany(propName);
        },
      });
    });

    return () => undefined;
  };
}

export interface CrdtFieldOptions {
  lazy?: boolean;
}

/**
 * Stage 3 decorator declaring a commutative CRDT field (e.g. collaborative rich text).
 * Reading the property returns a `CrdtFieldController<TDoc>` whose updates merge
 * commutatively across concurrent editors and survive optimistic rebases.
 */
export function crdtField<TDoc>(
  codec: CrdtCodec<TDoc>,
  options: CrdtFieldOptions = {},
) {
  return function (
    _target: unknown,
    context: ClassAccessorDecoratorContext<any, any> | ClassFieldDecoratorContext<any, any>,
  ): any {
    const propName = String(context.name);
    const metaObj = context.metadata as Record<PropertyKey, unknown> | undefined;
    const pending = ensurePendingMeta(metaObj);

    pending.crdtFields.set(propName, {
      property: propName,
      codec,
      lazy: options.lazy ?? true,
    });

    if (context.kind === "accessor") {
      return {
        get(this: any) {
          return this._readCrdtField(propName);
        },
      };
    }

    context.addInitializer(function (this: any) {
      Object.defineProperty(this, propName, {
        configurable: true,
        enumerable: false,
        get() {
          return this._readCrdtField(propName);
        },
      });
    });

    return () => undefined;
  };
}
