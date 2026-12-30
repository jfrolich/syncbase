/**
 * Static TypeScript Compiler API schema parser (`parseSchemaFromTypeScript` /
 * `parseSchemaFromSource`).
 *
 * Parses ordinary Syncbase TypeScript `@model` / `@field` / `@belongsTo` /
 * `@hasMany` / `@crdtField` classes and `defineCommand<Payload>(...)` calls
 * directly using TypeScript's AST + TypeChecker — eliminating any need for a
 * separate schema DSL (`defineSchema(...)`) while preserving TypeScript types
 * that runtime decorators erase (string-literal union enums, `| null` / `?`
 * optionality, command payload interfaces, and `syncGroups` template literals).
 */

import { existsSync, statSync } from "node:fs";
import path from "node:path";
import { modelSource, schemaDescriptorOfIR } from "@syncbase/client";
import {
  type AutoAccessorPropertyDeclaration,
  type CallExpression,
  type ClassDeclaration,
  type Declaration,
  type Expression,
  type Node,
  type ObjectLiteralExpression,
  type PropertyDeclaration,
  type PropertyName,
  type SourceFile,
  SyntaxKind,
  type TypeNode,
} from "tsrs/ast";
import {
  isArrayLiteralExpression,
  isArrowFunction,
  isAsExpression,
  isAutoAccessorPropertyDeclaration,
  isBlock,
  isCallExpression,
  isClassDeclaration,
  isDecorator,
  isFunctionDeclaration,
  isFunctionExpression,
  isIdentifier,
  isLiteralTypeNode,
  isNonNullExpression,
  isNoSubstitutionTemplateLiteral,
  isNumericLiteral,
  isObjectLiteralExpression,
  isParenthesizedExpression,
  isParenthesizedTypeNode,
  isPrefixUnaryExpression,
  isPropertyAccessExpression,
  isPropertyAssignment,
  isPropertyDeclaration,
  isReturnStatement,
  isSatisfiesExpression,
  isShorthandPropertyAssignment,
  isSpreadAssignment,
  isSpreadElement,
  isStringLiteral,
  isTemplateExpression,
  isTypeAliasDeclaration,
  isTypeReferenceNode,
  isUnionTypeNode,
  isVariableDeclaration,
  isVariableStatement,
} from "tsrs/ast/is";
import {
  API,
  type Checker,
  ModuleKind,
  ModuleResolutionKind,
  type NumberLiteralType,
  type RawCompilerOptions,
  ScriptTarget,
  type StringLiteralType,
  SymbolFlags,
  type Type,
  TypeFlags,
} from "tsrs/async";
import { createFileSystemLayer } from "tsrs/fs";
import {
  type BuiltinCrdtKind,
  type CommandIR,
  type CrdtCodecKind,
  type CrdtFieldIR,
  type FieldIR,
  type HasManyIR,
  type IndexIR,
  type LoadStrategy,
  type MigrationIR,
  type ModelIR,
  type ScalarKind,
  type SchemaIR,
  crdtCodecKindOfName,
} from "./schema.ts";

const LOAD_STRATEGIES: readonly LoadStrategy[] = ["instant", "placeholder", "partial", "explicit", "local"];

export interface ParseTsSchemaOptions {
  /** Override schema version (falls back to `export const schemaVersion = N` or `1`). */
  version?: number;
  /** Override minClientVersion (falls back to `export const minClientVersion = N` or `1`). */
  minClientVersion?: number;
  /** Optional migrations to attach (falls back to `export const migrations = [...]` or `[]`). */
  migrations?: readonly MigrationIR[];
  /** Optional tsconfig.json path; auto-discovered upward from the entry file when omitted. */
  tsconfigPath?: string;
}

function fnv1aHex(input: string): string {
  let h = 2166136261;
  for (let i = 0; i < input.length; i++) {
    h ^= input.charCodeAt(i);
    h = Math.imul(h, 16777619) >>> 0;
  }
  return h.toString(16).padStart(8, "0");
}

function findNearestTsconfig(startFile: string): string | undefined {
  let dir = path.dirname(path.resolve(startFile));
  while (true) {
    const candidate = path.join(dir, "tsconfig.json");
    if (existsSync(candidate)) return candidate;
    const parent = path.dirname(dir);
    if (parent === dir) return undefined;
    dir = parent;
  }
}

const DEFAULT_COMPILER_OPTIONS: RawCompilerOptions = {
  target: ScriptTarget.ESNext,
  module: ModuleKind.ESNext,
  moduleResolution: ModuleResolutionKind.Bundler,
  strict: true,
  noEmit: true,
  skipLibCheck: true,
  lib: ["lib.es5.d.ts"],
  types: [],
};

let sharedApi: API | null = null;
let sharedInFlight = 0;
let sharedCloseTimer: ReturnType<typeof setTimeout> | null = null;
let sharedClosing: Promise<void> | null = null;
const parsedConfigCache = new Map<string, { mtimeMs: number; options: RawCompilerOptions }>();

async function loadCompilerOptions(
  api: API,
  entryFile: string,
  explicitTsconfig?: string,
): Promise<RawCompilerOptions> {
  const cfgPath = explicitTsconfig ?? findNearestTsconfig(entryFile);
  if (cfgPath && existsSync(cfgPath)) {
    const mtimeMs = statSync(cfgPath).mtimeMs;
    const cached = parsedConfigCache.get(cfgPath);
    if (cached && cached.mtimeMs === mtimeMs) return cached.options;
    const parsed = await api.parseConfigFile(cfgPath);
    if (parsed.errors.length === 0) {
      const options: RawCompilerOptions = {
        ...parsed.options,
        noEmit: true,
        skipLibCheck: true,
        lib: ["lib.es5.d.ts"],
        types: [],
      };
      parsedConfigCache.set(cfgPath, { mtimeMs, options });
      return options;
    }
  }
  return DEFAULT_COMPILER_OPTIONS;
}

async function withTsrsApi<T>(fn: (api: API) => Promise<T>): Promise<T> {
  if (sharedClosing) await sharedClosing;
  if (sharedCloseTimer !== null) {
    clearTimeout(sharedCloseTimer);
    sharedCloseTimer = null;
  }
  // Under Bun's `expect(promise).rejects/.resolves` matchers, stdio pipe events from `tsrs`'s
  // child process can sit unread until the next timer wakes the event loop (~1s per RPC).
  const wake = "Bun" in globalThis ? setInterval(() => {}, 1) : undefined;
  wake?.unref?.();
  sharedApi ??= new API();
  const api = sharedApi;
  sharedInFlight++;
  try {
    return await fn(api);
  } finally {
    sharedInFlight--;
    if (wake !== undefined) clearInterval(wake);
    if (sharedInFlight === 0 && sharedApi === api) {
      sharedCloseTimer = setTimeout(() => {
        sharedCloseTimer = null;
        if (sharedInFlight === 0 && sharedApi === api) {
          sharedApi = null;
          sharedClosing = api.close().finally(() => {
            sharedClosing = null;
          });
        }
      }, 250);
      sharedCloseTimer.unref?.();
    }
  }
}

/**
 * Parse one or more TypeScript files containing `@model` classes and
 * `defineCommand(...)` declarations into a canonical `SchemaIR`.
 */
export async function parseSchemaFromTypeScript(
  entryFiles: string | readonly string[],
  options: ParseTsSchemaOptions = {},
): Promise<SchemaIR> {
  const files = (Array.isArray(entryFiles) ? entryFiles : [entryFiles]).map((f) =>
    path.resolve(f),
  );
  if (files.length === 0) {
    throw new Error("parseSchemaFromTypeScript requires at least one TypeScript file");
  }
  for (const f of files) {
    if (!existsSync(f)) {
      throw new Error(`TypeScript schema file not found: ${f}`);
    }
  }

  return withTsrsApi(async (api) => {
    const compilerOptions = await loadCompilerOptions(api, files[0]!, options.tsconfigPath);
    const program = await api.createProgram(files, compilerOptions);
    try {
      const loaded = await Promise.all(files.map((f) => program.getSourceFile(f)));
      const sourceFiles = loaded.filter((sf): sf is SourceFile => sf !== undefined);
      return await extractSchemaFromProgram(program.getProject().checker, sourceFiles, options);
    } finally {
      await program.dispose();
    }
  });
}

/**
 * Parse an in-memory TypeScript source string into a canonical `SchemaIR`.
 * Useful for tests, playgrounds, and editor integrations.
 */
export async function parseSchemaFromSource(
  source: string,
  options: ParseTsSchemaOptions & { fileName?: string } = {},
): Promise<SchemaIR> {
  const fileName = path.resolve(options.fileName ?? "__syncbase_virtual_schema__.ts");
  return withTsrsApi(async (api) => {
    const snapshot = await api.createSnapshot({
      fileSystem: createFileSystemLayer([[fileName, source]]),
      createPrograms: [{ rootFiles: [fileName], compilerOptions: DEFAULT_COMPILER_OPTIONS }],
    });
    try {
      const program = snapshot.operation.createdPrograms[0];
      const sf = program ? await program.getSourceFile(fileName) : undefined;
      if (!program || !sf) {
        throw new Error("Failed to create in-memory TypeScript source file");
      }
      return await extractSchemaFromProgram(program.getProject().checker, [sf], options);
    } finally {
      await snapshot.dispose();
    }
  });
}

// ──────────────────── AST + TypeChecker Extraction ────────────────────

async function extractSchemaFromProgram(
  checker: Checker,
  sourceFiles: SourceFile[],
  options: ParseTsSchemaOptions,
): Promise<SchemaIR> {
  const models: ModelIR[] = [];
  const commands: CommandIR[] = [];
  const classToModelName = new Map<string, string>();
  const codecDecls = new Map<string, BuiltinCrdtKind>();

  let discoveredVersion: number | undefined;
  let discoveredMinClientVersion: number | undefined;
  let discoveredMigrations: MigrationIR[] | undefined;

  // Pass 1: discover @model class names, codec variable declarations, and optional version/migrations exports.
  for (const sf of sourceFiles) {
    sf.forEachChild((node) => {
      if (isClassDeclaration(node) && node.name) {
        const modelDec = findDecoratorCall(node, "model");
        if (modelDec) {
          const optsObj = getFirstObjectArg(modelDec);
          const explicitName = optsObj ? getStringProp(optsObj, "name") : undefined;
          classToModelName.set(node.name.text, explicitName ?? node.name.text);
        }
      }
      if (isVariableStatement(node)) {
        for (const decl of node.declarationList.declarations) {
          if (!isIdentifier(decl.name) || !decl.initializer) continue;
          const varName = decl.name.text;

          const inferredCodec = inferCrdtCodecFromExpr(decl.initializer, codecDecls);
          if (inferredCodec) {
            codecDecls.set(varName, inferredCodec);
          }

          if (varName === "schemaVersion" || varName === "SCHEMA_VERSION") {
            const n = evalStaticNumber(decl.initializer);
            if (n !== undefined && Number.isInteger(n) && n >= 1) discoveredVersion = n;
          } else if (varName === "minClientVersion" || varName === "MIN_CLIENT_VERSION") {
            const n = evalStaticNumber(decl.initializer);
            if (n !== undefined && Number.isInteger(n) && n >= 1) discoveredMinClientVersion = n;
          } else if (varName === "migrations" || varName === "MIGRATIONS") {
            const val = evalStaticJson(decl.initializer);
            if (Array.isArray(val)) discoveredMigrations = val as MigrationIR[];
          }
        }
      }
    });
  }

  // Pass 2: extract every @model class and every defineCommand(...) call.
  for (const sf of sourceFiles) {
    const topLevel: Node[] = [];
    sf.forEachChild((node) => {
      topLevel.push(node);
    });
    for (const node of topLevel) {
      if (isClassDeclaration(node) && node.name) {
        const modelDec = findDecoratorCall(node, "model");
        if (modelDec) {
          models.push(await extractModelIR(node, modelDec, checker, classToModelName, codecDecls));
        }
      }
      if (isVariableStatement(node)) {
        for (const decl of node.declarationList.declarations) {
          if (!decl.initializer) continue;
          const unwrapped = unwrapExpression(decl.initializer);
          if (isCallExpression(unwrapped) && getCallName(unwrapped) === "defineCommand") {
            const cmd = await extractCommandIR(unwrapped, checker);
            if (cmd) commands.push(cmd);
          }
        }
      }
    }
  }

  if (models.length === 0) {
    throw new Error(
      `No @model classes found in ${sourceFiles.map((s) => path.basename(s.fileName)).join(", ")}`,
    );
  }

  // A collection is loaded by its foreign key's index: `@hasMany` needs the key on the target, indexed.
  const modelByName = new Map(models.map((m) => [m.name, m]));
  for (const model of models) {
    for (const rel of model.hasMany) {
      const target = modelByName.get(rel.target);
      if (!target) {
        throw new Error(`Relation '${model.name}.${rel.name}' targets unknown model '${rel.target}'`);
      }
      const key = target.fields.find((f) => f.name === rel.foreignKey);
      if (!key) {
        throw new Error(
          `Relation '${model.name}.${rel.name}' references missing foreignKey '${rel.target}.${rel.foreignKey}'`,
        );
      }
      if (!key.indexed) {
        throw new Error(
          `Relation '${model.name}.${rel.name}' requires '${rel.target}.${rel.foreignKey}' to be indexed`,
        );
      }
    }
  }

  schemaDescriptorOfIR({ models });
  const version = options.version ?? discoveredVersion ?? 1;
  const minClientVersion = options.minClientVersion ?? discoveredMinClientVersion ?? 1;
  const migrations: MigrationIR[] = (options.migrations ?? discoveredMigrations ?? [])
    .map((mig) => ({
      fromVersion: mig.fromVersion,
      toVersion: mig.toVersion,
      steps: mig.steps.map((s) =>
        s.kind === "recomputeSyncGroups" ? { ...s, templates: [...s.templates] } : { ...s },
      ),
    }))
    .sort((a, b) => a.fromVersion - b.fromVersion || a.toVersion - b.toVersion);

  const canonical = JSON.stringify({
    version,
    minClientVersion,
    models,
    commands,
    migrations,
  });

  return {
    irVersion: 1,
    schemaVersion: version,
    minClientVersion,
    schemaHash: fnv1aHex(canonical),
    models,
    commands,
    migrations,
  };
}

async function extractModelIR(
  cls: ClassDeclaration,
  modelDec: CallExpression,
  checker: Checker,
  classToModelName: Map<string, string>,
  codecDecls: Map<string, BuiltinCrdtKind>,
): Promise<ModelIR> {
  const optsObj = getFirstObjectArg(modelDec);
  const className = cls.name?.text ?? "AnonymousModel";
  const modelName = (optsObj ? getStringProp(optsObj, "name") : undefined) ?? className;
  const rawStrategy = optsObj ? getStringProp(optsObj, "loadStrategy") : undefined;
  const loadStrategy = LOAD_STRATEGIES.find((s) => s === rawStrategy);
  const optsArg = modelDec.arguments[0];
  const scopeExpr = optsArg && (await findScope(optsArg, modelName, checker));
  const scope = scopeExpr ? {
    kind: getStringProp(scopeExpr, "kind") ?? "",
    parent: getStringProp(scopeExpr, "parent") ?? "",
    foreignKey: getStringProp(scopeExpr, "foreignKey") ?? "",
    ...(getStringProp(scopeExpr, "load") !== undefined && { load: getStringProp(scopeExpr, "load") as "partial" }),
  } : undefined;
  const allowedSyncGroupPrefixes =
    (optsObj ? getStringArrayProp(optsObj, "allowedSyncGroupPrefixes") : undefined) ?? [];

  // Extract syncGroups from either `syncGroupTemplates: [...]` or `syncGroups: (x) => [`team:${x.teamId}`]`.
  let syncGroups: string[] = [];
  if (optsObj) {
    const explicitTemplates = getStringArrayProp(optsObj, "syncGroupTemplates");
    if (explicitTemplates && explicitTemplates.length > 0) {
      syncGroups = explicitTemplates;
    } else {
      const fnExpr = getObjectProp(optsObj, "syncGroups");
      if (fnExpr) {
        syncGroups = extractSyncGroupTemplatesFromFn(fnExpr);
      }
    }
  }

  // Extract composite indexes from `indexes: [{ name, fields }]`.
  const indexes: IndexIR[] = [];
  if (optsObj) {
    const idxProp = getObjectProp(optsObj, "indexes");
    const evaluated = idxProp ? evalStaticJson(idxProp) : undefined;
    if (Array.isArray(evaluated)) {
      for (const item of evaluated) {
        if (
          item &&
          typeof item === "object" &&
          typeof (item as any).name === "string" &&
          Array.isArray((item as any).fields)
        ) {
          indexes.push({
            name: (item as any).name,
            fields: (item as any).fields.map(String),
          });
        }
      }
    }
  }

  const fields: FieldIR[] = [];
  const fieldByName = new Map<string, FieldIR>();
  const crdtFields: CrdtFieldIR[] = [];
  const hasMany: HasManyIR[] = [];
  const relations: Array<{ foreignKey: string; targetName: string; indexed: boolean; optional: boolean }> = [];

  for (const member of cls.members) {
    if (!isPropertyDeclaration(member) && !isAutoAccessorPropertyDeclaration(member)) {
      continue;
    }
    const propName = getPropertyName(member.name);
    if (!propName) continue;

    // 1. @field(...)
    const fieldDec = findDecoratorCall(member, "field");
    if (fieldDec) {
      const fOpts = getFirstObjectArg(fieldDec);
      const explicitType = fOpts ? getStringProp(fOpts, "type") : undefined;
      const explicitIndexed = fOpts ? getBoolProp(fOpts, "indexed") : undefined;
      const explicitLazy = fOpts ? getBoolProp(fOpts, "lazy") : undefined;
      const explicitFullText = fOpts ? getBoolProp(fOpts, "fullText") : undefined;
      const explicitOptional = fOpts ? getBoolProp(fOpts, "optional") : undefined;
      const explicitEnums = fOpts ? getStringArrayProp(fOpts, "enumValues") : undefined;

      // Resolve TS type from annotation, type argument on @field<T>(), or checker!
      const typeNode = member.type ?? fieldDec.typeArguments?.[0];
      const tsType = await resolveMemberTsType(member, fieldDec, checker);
      const hasExplicitTypeAnnotation = Boolean(typeNode);
      const mapped = await mapTsTypeToFieldKind(
        tsType,
        checker,
        explicitType,
        hasExplicitTypeAnnotation,
        typeNode,
      );

      const hasQuestionToken = member.postfixToken?.kind === SyntaxKind.QuestionToken;
      const optional =
        explicitOptional ?? hasQuestionToken ?? mapped.optional;
      const isOptional = Boolean(explicitOptional || hasQuestionToken || mapped.optional);

      let enumValues = explicitEnums ?? mapped.enumValues;
      let kind: ScalarKind = mapped.kind;
      if (enumValues && enumValues.length > 0) {
        kind = "enum";
      }

      // Extract default value from initializer or `default: () => <literal>`.
      let defaultValue = extractDefaultValue(member, fOpts);
      if (defaultValue === undefined && optional) {
        defaultValue = undefined;
      }

      const fieldIR: FieldIR = {
        name: propName,
        kind,
        indexed: Boolean(explicitIndexed),
        optional: isOptional,
        ...(explicitLazy ? { lazy: true as const } : {}),
        ...(explicitFullText ? { fullText: true } : {}),
        ...(defaultValue !== undefined ? { defaultValue } : {}),
        ...(enumValues && enumValues.length > 0 ? { enumValues } : {}),
      };
      fields.push(fieldIR);
      fieldByName.set(propName, fieldIR);
      continue;
    }

    // 2. @belongsTo(() => Target, { foreignKey, indexed }): resolved once every @field is known.
    const belongsToDec = findDecoratorCall(member, "belongsTo");
    if (belongsToDec) {
      const bOpts = getObjectArgAt(belongsToDec, 1);
      relations.push({
        foreignKey: (bOpts ? getStringProp(bOpts, "foreignKey") : undefined) ?? `${propName}Id`,
        targetName: resolveTargetModelName(belongsToDec.arguments[0], classToModelName),
        indexed: (bOpts ? getBoolProp(bOpts, "indexed") : undefined) ?? true,
        optional: member.postfixToken?.kind === SyntaxKind.QuestionToken,
      });
      continue;
    }

    // 3. @hasMany(() => Target, { foreignKey, load })
    const hasManyDec = findDecoratorCall(member, "hasMany");
    if (hasManyDec) {
      const targetName = resolveTargetModelName(hasManyDec.arguments[0], classToModelName);
      const hOpts = getObjectArgAt(hasManyDec, 1);
      const foreignKey = (hOpts ? getStringProp(hOpts, "foreignKey") : undefined) ?? `${modelName.toLowerCase()}Id`;
      const rawLoad = hOpts ? getStringProp(hOpts, "load") : undefined;
      hasMany.push({
        name: propName,
        target: targetName,
        foreignKey,
        load: rawLoad === "instant" ? "instant" : "partial",
      });
      continue;
    }

    // 4. @crdtField(codec)
    const crdtDec = findDecoratorCall(member, "crdtField");
    if (crdtDec) {
      const codecArg = crdtDec.arguments[0];
      const codecName = codecArg ? await resolveCrdtCodecName(codecArg, checker) : undefined;
      // A codec whose `name` cannot be read statically (declared without its source) is
      // guessed from what it is called.
      const codec: CrdtCodecKind =
        (codecName !== undefined ? crdtCodecKindOfName(codecName) : undefined) ??
        (codecArg ? inferCrdtCodecFromExpr(codecArg, codecDecls) : undefined) ??
        inferCrdtCodecFromTypeNode(member.type) ??
        "yjs";
      const cOpts = getObjectArgAt(crdtDec, 1);
      const lazy = cOpts ? getBoolProp(cOpts, "lazy") : undefined;
      crdtFields.push({ name: propName, codec, ...(lazy === false ? { lazy: false as const } : {}) });
      continue;
    }
  }

  // A relation's foreign key is the @field of that name wherever the class declares it, else a
  // field of its own after the declared ones: the order `buildSchemaDescriptor` gives them.
  for (const rel of relations) {
    const existing = fieldByName.get(rel.foreignKey);
    if (existing) {
      existing.kind = "ref";
      existing.refModel = rel.targetName;
      if (rel.indexed) existing.indexed = true;
    } else {
      const refField: FieldIR = {
        name: rel.foreignKey,
        kind: "ref",
        indexed: rel.indexed,
        optional: rel.optional,
        refModel: rel.targetName,
      };
      fields.push(refField);
      fieldByName.set(rel.foreignKey, refField);
    }
  }

  return {
    name: modelName,
    ...modelSource({ loadStrategy, scope, syncMode: optsObj ? getStringProp(optsObj, "syncMode") : undefined }),
    syncGroups,
    ...(allowedSyncGroupPrefixes.length > 0 ? { allowedSyncGroupPrefixes } : {}),
    fields,
    ...(indexes.length > 0 ? { indexes } : {}),
    crdtFields,
    hasMany,
  };
}

async function extractCommandIR(call: CallExpression, checker: Checker): Promise<CommandIR | null> {
  const optsObj = getFirstObjectArg(call);
  if (!optsObj) return null;
  const name = getStringProp(optsObj, "name");
  const model = getStringProp(optsObj, "model");
  if (!name || !model) return null;

  const payload: FieldIR[] = [];
  const payloadTypeNode = call.typeArguments?.[0];
  if (payloadTypeNode) {
    const payloadType = await checker.getTypeFromTypeNode(payloadTypeNode);
    for (const sym of await payloadType.getProperties()) {
      const decl = await (sym.valueDeclaration ?? sym.declarations[0])?.resolve();
      const propType = decl
        ? await checker.getTypeOfSymbolAtLocation(sym, decl)
        : await checker.getTypeOfSymbol(sym);
      const declTypeNode = decl && "type" in decl ? (decl.type as TypeNode | undefined) : undefined;
      const mapped = await mapTsTypeToFieldKind(propType, checker, undefined, false, declTypeNode);
      const isOpt = Boolean(sym.flags & SymbolFlags.Optional) || mapped.optional;
      payload.push({
        name: sym.name,
        kind: mapped.kind,
        indexed: false,
        optional: isOpt,
        ...(mapped.enumValues && mapped.enumValues.length > 0
          ? { enumValues: mapped.enumValues }
          : {}),
      });
    }
  }

  return {
    name,
    model,
    payload,
    op: { kind: "serverOnly" },
  };
}

// ──────────────────── TypeScript Type -> ScalarKind Mapping ────────────────────

async function resolveMemberTsType(
  member: PropertyDeclaration | AutoAccessorPropertyDeclaration,
  fieldDec: CallExpression,
  checker: Checker,
): Promise<Type> {
  if (member.type) {
    return checker.getTypeFromTypeNode(member.type);
  }
  if (fieldDec.typeArguments && fieldDec.typeArguments.length > 0) {
    return checker.getTypeFromTypeNode(fieldDec.typeArguments[0]!);
  }
  return checker.getTypeAtLocation(member);
}

/**
 * Collect string literal values in their source declaration order from a type node (or a type's
 * alias declaration). TypeScript 7 sorts union members canonically; this preserves the author's
 * enum order (e.g. `"triage" | "backlog" | "todo" | "done"`).
 */
async function collectStringLiteralOrder(
  typeNode: TypeNode | undefined,
  rawType: Type,
  checker: Checker,
): Promise<Map<string, number>> {
  const order = new Map<string, number>();
  const visited = new Set<number>();

  const walk = async (node: TypeNode | undefined): Promise<void> => {
    if (!node) return;
    if (isParenthesizedTypeNode(node)) {
      await walk(node.type);
      return;
    }
    if (isUnionTypeNode(node)) {
      for (const part of node.types) await walk(part);
      return;
    }
    if (isLiteralTypeNode(node) && isStringLiteral(node.literal)) {
      if (!order.has(node.literal.text)) order.set(node.literal.text, order.size);
      return;
    }
    if (isTypeReferenceNode(node)) {
      let sym = await checker.getSymbolAtLocation(node.typeName);
      if (sym && (sym.flags & SymbolFlags.Alias)) sym = await checker.getAliasedSymbol(sym);
      if (!sym || visited.has(sym.id)) return;
      visited.add(sym.id);
      for (const handle of sym.declarations) {
        const decl = await handle.resolve();
        if (decl && isTypeAliasDeclaration(decl)) await walk(decl.type);
      }
    }
  };

  if (typeNode) {
    await walk(typeNode);
  } else {
    const aliasSym = await rawType.getAliasSymbol();
    if (aliasSym) {
      visited.add(aliasSym.id);
      for (const handle of aliasSym.declarations) {
        const decl = await handle.resolve();
        if (decl && isTypeAliasDeclaration(decl)) await walk(decl.type);
      }
    }
  }
  return order;
}

async function mapTsTypeToFieldKind(
  rawType: Type,
  checker: Checker,
  explicitFieldType?: string,
  hasExplicitTypeAnnotation = false,
  typeNode?: TypeNode,
): Promise<{ kind: ScalarKind; optional: boolean; enumValues?: string[] }> {
  let optional = false;
  let effectiveType = rawType;

  if (rawType.isUnionType()) {
    const nonNullish: Type[] = [];
    for (const part of await rawType.getTypes()) {
      if (part.flags & (TypeFlags.Undefined | TypeFlags.Null)) {
        optional = true;
      } else {
        nonNullish.push(part);
      }
    }
    if (nonNullish.length === 1) {
      effectiveType = nonNullish[0]!;
    } else if (nonNullish.length > 1) {
      // Check if every remaining branch is a string literal -> enum!
      if (nonNullish.every((t) => t.isStringLiteralType())) {
        const enumValues = nonNullish.map((t) => (t as StringLiteralType).value);
        const order = await collectStringLiteralOrder(typeNode, rawType, checker);
        if (order.size > 0) {
          enumValues.sort((a, b) => (order.get(a) ?? Number.MAX_SAFE_INTEGER) - (order.get(b) ?? Number.MAX_SAFE_INTEGER));
        }
        return { kind: "enum", optional, enumValues };
      }
      // Check if boolean (true | false)
      if (nonNullish.every((t) => Boolean(t.flags & TypeFlags.BooleanLike))) {
        return { kind: "bool", optional };
      }
      // Check if all branches are integer numeric literals (e.g. `0 | 1 | 2 | 3 | 4`)
      if (nonNullish.every((t) => t.isNumberLiteralType())) {
        const allInts = nonNullish.every((t) => Number.isInteger((t as NumberLiteralType).value));
        return { kind: allInts ? "int" : "float", optional };
      }
      // Check if all branches are number-like
      if (nonNullish.every((t) => Boolean(t.flags & TypeFlags.NumberLike))) {
        return { kind: "float", optional };
      }
      // Check if all branches are string-like
      if (nonNullish.every((t) => Boolean(t.flags & TypeFlags.StringLike))) {
        return { kind: "string", optional };
      }
    }
  }

  if (explicitFieldType === "json") return { kind: "json", optional };
  if (explicitFieldType === "boolean") return { kind: "bool", optional };
  if (explicitFieldType === "number") return { kind: "float", optional };
  if (explicitFieldType === "bytes" || (await effectiveType.getSymbol())?.name === "Uint8Array") {
    return { kind: "bytes", optional };
  }

  if (effectiveType.isStringLiteralType()) {
    if (hasExplicitTypeAnnotation) {
      return { kind: "enum", optional, enumValues: [effectiveType.value] };
    }
    return { kind: "string", optional };
  }
  if (effectiveType.flags & TypeFlags.StringLike) {
    return { kind: "string", optional };
  }
  if (effectiveType.flags & TypeFlags.BooleanLike) {
    return { kind: "bool", optional };
  }
  if (effectiveType.flags & TypeFlags.NumberLike) {
    return { kind: "float", optional };
  }
  if ((await checker.isArrayType(effectiveType)) || (await checker.isTupleType(effectiveType))) {
    return { kind: "json", optional };
  }
  if (effectiveType.flags & TypeFlags.Object) {
    return { kind: "json", optional };
  }

  return { kind: "string", optional };
}

// ──────────────────── AST Helpers ────────────────────

function findDecoratorCall(
  node: { readonly modifiers?: readonly Node[] | undefined },
  name: string,
): CallExpression | undefined {
  const modifiers = node.modifiers;
  if (!modifiers) return undefined;
  for (const mod of modifiers) {
    if (!isDecorator(mod)) continue;
    const expr = mod.expression;
    if (isCallExpression(expr) && getCallName(expr) === name) {
      return expr;
    }
  }
  return undefined;
}

function getCallName(call: CallExpression): string | undefined {
  if (isIdentifier(call.expression)) return call.expression.text;
  if (isPropertyAccessExpression(call.expression)) return call.expression.name.text;
  return undefined;
}

function unwrapExpression(expr: Expression): Expression {
  let cur = expr;
  while (
    isParenthesizedExpression(cur) ||
    isAsExpression(cur) ||
    isSatisfiesExpression(cur) ||
    isNonNullExpression(cur)
  ) {
    cur = cur.expression;
  }
  return cur;
}

function getFirstObjectArg(call: CallExpression): ObjectLiteralExpression | undefined {
  return getObjectArgAt(call, 0);
}

function getObjectArgAt(
  call: CallExpression,
  idx: number,
): ObjectLiteralExpression | undefined {
  const arg = call.arguments[idx];
  if (!arg) return undefined;
  const unwrapped = unwrapExpression(arg);
  return isObjectLiteralExpression(unwrapped) ? unwrapped : undefined;
}

function getPropertyName(name: PropertyName): string | undefined {
  if (isIdentifier(name) || isStringLiteral(name) || isNumericLiteral(name)) {
    return name.text;
  }
  return undefined;
}

function getObjectProp(
  obj: ObjectLiteralExpression,
  key: string,
): Expression | undefined {
  for (const prop of obj.properties) {
    if (isPropertyAssignment(prop) && getPropertyName(prop.name) === key) {
      return prop.initializer;
    }
  }
  return undefined;
}

function getStringProp(obj: ObjectLiteralExpression, key: string): string | undefined {
  const expr = getObjectProp(obj, key);
  if (!expr) return undefined;
  const u = unwrapExpression(expr);
  if (isStringLiteral(u) || isNoSubstitutionTemplateLiteral(u)) return u.text;
  return undefined;
}

function getBoolProp(obj: ObjectLiteralExpression, key: string): boolean | undefined {
  const expr = getObjectProp(obj, key);
  if (!expr) return undefined;
  const u = unwrapExpression(expr);
  if (u.kind === SyntaxKind.TrueKeyword) return true;
  if (u.kind === SyntaxKind.FalseKeyword) return false;
  return undefined;
}

function getStringArrayProp(obj: ObjectLiteralExpression, key: string): string[] | undefined {
  const expr = getObjectProp(obj, key);
  if (!expr) return undefined;
  const val = evalStaticJson(expr);
  if (Array.isArray(val) && val.every((x) => typeof x === "string")) {
    return val as string[];
  }
  return undefined;
}

function evalStaticNumber(expr: Expression): number | undefined {
  const u = unwrapExpression(expr);
  if (isNumericLiteral(u)) return Number(u.text);
  if (
    isPrefixUnaryExpression(u) &&
    u.operator === SyntaxKind.MinusToken &&
    isNumericLiteral(u.operand)
  ) {
    return -Number(u.operand.text);
  }
  return undefined;
}

function evalStaticPrimitive(
  expr: Expression,
): string | number | boolean | null | undefined {
  const u = unwrapExpression(expr);
  if (isStringLiteral(u) || isNoSubstitutionTemplateLiteral(u)) return u.text;
  if (u.kind === SyntaxKind.TrueKeyword) return true;
  if (u.kind === SyntaxKind.FalseKeyword) return false;
  if (u.kind === SyntaxKind.NullKeyword) return null;
  return evalStaticNumber(u);
}

function evalStaticJson(expr: Expression): unknown {
  const prim = evalStaticPrimitive(expr);
  if (prim !== undefined) return prim;
  const u = unwrapExpression(expr);
  if (isArrayLiteralExpression(u)) {
    const out: unknown[] = [];
    for (const el of u.elements) {
      if (isSpreadElement(el)) return undefined;
      const v = evalStaticJson(el);
      if (v === undefined) return undefined;
      out.push(v);
    }
    return out;
  }
  if (isObjectLiteralExpression(u)) {
    const out: Record<string, unknown> = {};
    for (const prop of u.properties) {
      if (!isPropertyAssignment(prop)) return undefined;
      const k = getPropertyName(prop.name);
      if (!k) return undefined;
      const v = evalStaticJson(prop.initializer);
      if (v === undefined) return undefined;
      out[k] = v;
    }
    return out;
  }
  return undefined;
}

function extractDefaultValue(
  member: PropertyDeclaration | AutoAccessorPropertyDeclaration,
  fOpts?: ObjectLiteralExpression,
): string | number | boolean | null | undefined {
  if (member.initializer) {
    const lit = evalStaticPrimitive(member.initializer);
    if (lit !== undefined) return lit;
  }
  if (fOpts) {
    const defFn = getObjectProp(fOpts, "default");
    if (defFn) {
      const u = unwrapExpression(defFn);
      if (isArrowFunction(u) && !isBlock(u.body)) {
        return evalStaticPrimitive(u.body);
      }
    }
  }
  return undefined;
}

function resolveTargetModelName(
  arg: Expression | undefined,
  classToModelName: Map<string, string>,
): string {
  if (!arg) return "Unknown";
  const u = unwrapExpression(arg);
  if (isArrowFunction(u) && !isBlock(u.body)) {
    const body = unwrapExpression(u.body);
    if (isIdentifier(body)) {
      return classToModelName.get(body.text) ?? body.text;
    }
  }
  if (isIdentifier(u)) {
    return classToModelName.get(u.text) ?? u.text;
  }
  if (isStringLiteral(u)) return u.text;
  return "Unknown";
}

/**
 * The `name` of the `CrdtCodec` an expression evaluates to, read from its source: an object
 * literal's `name`, through the variables, imports and factory functions (`createYjsCodec(Y)`)
 * that lead to it. `undefined` when the source does not say (a declaration file, a computed name).
 */
async function resolveCrdtCodecName(expr: Expression, checker: Checker, depth = 0): Promise<string | undefined> {
  if (depth > 8) return undefined;
  const u = unwrapExpression(expr);
  if (isObjectLiteralExpression(u)) return getStringProp(u, "name");
  if (isIdentifier(u) || isPropertyAccessExpression(u)) {
    const decl = await resolveValueDeclaration(u, checker);
    return decl && isVariableDeclaration(decl) && decl.initializer
      ? resolveCrdtCodecName(decl.initializer, checker, depth + 1)
      : undefined;
  }
  if (isCallExpression(u)) {
    const decl = await resolveValueDeclaration(u.expression, checker);
    const fn =
      decl && isVariableDeclaration(decl) && decl.initializer ? unwrapExpression(decl.initializer) : decl;
    if (!fn || !(isFunctionDeclaration(fn) || isArrowFunction(fn) || isFunctionExpression(fn))) {
      return undefined;
    }
    if (!fn.body) return undefined;
    if (!isBlock(fn.body)) return resolveCrdtCodecName(fn.body, checker, depth + 1);
    const returned = fn.body.statements.filter(isReturnStatement);
    return returned.length === 1 && returned[0]!.expression
      ? resolveCrdtCodecName(returned[0]!.expression, checker, depth + 1)
      : undefined;
  }
  return undefined;
}

/** The object literal an expression is, or the variables and imports it names lead to. */
async function resolveObjectLiteral(expr: Expression, checker: Checker, depth = 0): Promise<ObjectLiteralExpression | undefined> {
  const u = unwrapExpression(expr);
  if (isObjectLiteralExpression(u)) return u;
  if (depth > 8 || !(isIdentifier(u) || isPropertyAccessExpression(u))) return undefined;
  const decl = await resolveValueDeclaration(u, checker);
  return decl && (isVariableDeclaration(decl) || isPropertyAssignment(decl)) && decl.initializer
    ? resolveObjectLiteral(decl.initializer, checker, depth + 1)
    : undefined;
}

/** The `scope` of a model's options, also one they spread. Throws when the source does not say what it is. */
async function findScope(options: Expression, modelName: string, checker: Checker): Promise<ObjectLiteralExpression | undefined> {
  const literal = await resolveObjectLiteral(options, checker);
  if (!literal) {
    const type = await checker.getTypeAtLocation(options);
    if (!(await type.getProperties()).some((p) => p.name === "scope")) return undefined;
    throw new Error(`The scope of '${modelName}' must be an object literal, or a variable set to one`);
  }
  for (const prop of [...literal.properties].reverse()) {
    if (isSpreadAssignment(prop)) {
      const spread = await findScope(prop.expression, modelName, checker);
      if (spread) return spread;
    } else if (prop.name && getPropertyName(prop.name) === "scope") {
      const value = isPropertyAssignment(prop) ? prop.initializer : isShorthandPropertyAssignment(prop) && isIdentifier(prop.name) ? prop.name : undefined;
      const scope = value && (await resolveObjectLiteral(value, checker));
      if (!scope) throw new Error(`The scope of '${modelName}' must be an object literal, or a variable set to one`);
      return scope;
    }
  }
  return undefined;
}

async function resolveValueDeclaration(node: Expression, checker: Checker): Promise<Declaration | undefined> {
  let symbol = isShorthandPropertyAssignment(node.parent)
    ? await checker.getShorthandAssignmentValueSymbol(node.parent)
    : await checker.getSymbolAtLocation(node);
  if (symbol && (symbol.flags & SymbolFlags.Alias)) symbol = await checker.getAliasedSymbol(symbol);
  const handle = symbol?.valueDeclaration ?? symbol?.declarations[0];
  return handle ? await handle.resolve() : undefined;
}

function inferCrdtCodecFromExpr(
  expr: Expression,
  codecDecls: Map<string, BuiltinCrdtKind>,
): BuiltinCrdtKind | undefined {
  const u = unwrapExpression(expr);
  if (isIdentifier(u)) {
    const known = codecDecls.get(u.text);
    if (known) return known;
    const lower = u.text.toLowerCase();
    if (lower.includes("pncounter") || lower.includes("pn_counter")) return "pn_counter";
    if (lower.includes("lwwset") || lower.includes("lww_set")) return "lww_set";
    if (lower.includes("fractional")) return "fractional_order";
    if (lower.includes("yjs") || lower.includes("yrs")) return "yjs";
  }
  if (isCallExpression(u)) {
    const name = (getCallName(u) ?? "").toLowerCase();
    if (name.includes("yjs") || name.includes("yrs")) return "yjs";
    if (name.includes("pncounter")) return "pn_counter";
    if (name.includes("lwwset")) return "lww_set";
    if (name.includes("fractional")) return "fractional_order";
  }
  return undefined;
}

function inferCrdtCodecFromTypeNode(typeNode: TypeNode | undefined): BuiltinCrdtKind | undefined {
  if (!typeNode) return undefined;
  const text = typeNode.getText().toLowerCase();
  if (text.includes("pncounter")) return "pn_counter";
  if (text.includes("lwwset")) return "lww_set";
  if (text.includes("fractional")) return "fractional_order";
  if (text.includes("y.doc") || text.includes("ydoc") || text.includes("yrs")) return "yjs";
  return undefined;
}

/**
 * Infer declarative `{field}` sync-group templates from an AST function like:
 * `syncGroups: (issue: Issue) => (issue.teamId ? [`team:${issue.teamId}`] : [])`
 * or `syncGroups: (i) => [`team:${i.teamId}`, "global"]`.
 */
function extractSyncGroupTemplatesFromFn(fnExpr: Expression): string[] {
  const u = unwrapExpression(fnExpr);
  if (!isArrowFunction(u) && !isFunctionExpression(u)) {
    const arr = evalStaticJson(u);
    if (Array.isArray(arr) && arr.every((x) => typeof x === "string")) {
      return arr as string[];
    }
    return [];
  }

  const param = u.parameters[0];
  const paramName = param && isIdentifier(param.name) ? param.name.text : undefined;
  const found = new Set<string>();

  const visit = (node: Node) => {
    if (isNoSubstitutionTemplateLiteral(node) || isStringLiteral(node)) {
      // Only include standalone string literals inside an array literal (not conditional test values).
      if (node.parent && isArrayLiteralExpression(node.parent)) {
        found.add(node.text);
      }
      return;
    }
    if (isTemplateExpression(node)) {
      let tpl = node.head.text;
      let valid = true;
      for (const span of node.templateSpans) {
        const inner = unwrapExpression(span.expression);
        if (
          isPropertyAccessExpression(inner) &&
          isIdentifier(inner.expression) &&
          (!paramName || inner.expression.text === paramName)
        ) {
          tpl += `{${inner.name.text}}${span.literal.text}`;
        } else {
          valid = false;
          break;
        }
      }
      if (valid) found.add(tpl);
      return;
    }
    node.forEachChild(visit);
  };

  visit(u.body);
  return Array.from(found);
}
