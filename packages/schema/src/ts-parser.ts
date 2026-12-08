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

import { existsSync } from "node:fs";
import path from "node:path";
import ts from "typescript";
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

const LOAD_STRATEGIES: readonly LoadStrategy[] = ["instant", "placeholder", "lazy", "partial", "explicit", "local"];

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

function loadCompilerOptions(entryFile: string, explicitTsconfig?: string): ts.CompilerOptions {
  const cfgPath = explicitTsconfig ?? findNearestTsconfig(entryFile);
  if (cfgPath && existsSync(cfgPath)) {
    const read = ts.readConfigFile(cfgPath, ts.sys.readFile);
    if (!read.error) {
      const parsed = ts.parseJsonConfigFileContent(read.config, ts.sys, path.dirname(cfgPath));
      return {
        ...parsed.options,
        noEmit: true,
        skipLibCheck: true,
      };
    }
  }
  return {
    target: ts.ScriptTarget.ESNext,
    module: ts.ModuleKind.ESNext,
    moduleResolution: ts.ModuleResolutionKind.Bundler,
    strict: true,
    noEmit: true,
    skipLibCheck: true,
  };
}

/**
 * Parse one or more TypeScript files containing `@model` classes and
 * `defineCommand(...)` declarations into a canonical `SchemaIR`.
 */
export function parseSchemaFromTypeScript(
  entryFiles: string | readonly string[],
  options: ParseTsSchemaOptions = {},
): SchemaIR {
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

  const compilerOptions = loadCompilerOptions(files[0]!, options.tsconfigPath);
  const program = ts.createProgram(files, compilerOptions);
  const sourceFiles = files
    .map((f) => program.getSourceFile(f))
    .filter((sf): sf is ts.SourceFile => sf !== undefined);

  return extractSchemaFromProgram(program, sourceFiles, options);
}

/**
 * Parse an in-memory TypeScript source string into a canonical `SchemaIR`.
 * Useful for tests, playgrounds, and editor integrations.
 */
export function parseSchemaFromSource(
  source: string,
  options: ParseTsSchemaOptions & { fileName?: string } = {},
): SchemaIR {
  const fileName = path.resolve(options.fileName ?? "__syncbase_virtual_schema__.ts");
  const compilerOptions: ts.CompilerOptions = {
    target: ts.ScriptTarget.ESNext,
    module: ts.ModuleKind.ESNext,
    moduleResolution: ts.ModuleResolutionKind.Bundler,
    strict: true,
    noEmit: true,
    skipLibCheck: true,
  };
  const baseHost = ts.createCompilerHost(compilerOptions);
  const origGetSourceFile = baseHost.getSourceFile.bind(baseHost);
  const origFileExists = baseHost.fileExists.bind(baseHost);
  const origReadFile = baseHost.readFile.bind(baseHost);

  baseHost.getSourceFile = (name, languageVersion, onError, shouldCreate) => {
    if (path.resolve(name) === fileName) {
      return ts.createSourceFile(name, source, languageVersion, true);
    }
    return origGetSourceFile(name, languageVersion, onError, shouldCreate);
  };
  baseHost.fileExists = (name) => path.resolve(name) === fileName || origFileExists(name);
  baseHost.readFile = (name) => (path.resolve(name) === fileName ? source : origReadFile(name));

  const program = ts.createProgram([fileName], compilerOptions, baseHost);
  const sf = program.getSourceFile(fileName);
  if (!sf) {
    throw new Error("Failed to create in-memory TypeScript source file");
  }
  return extractSchemaFromProgram(program, [sf], options);
}

// ──────────────────── AST + TypeChecker Extraction ────────────────────

function extractSchemaFromProgram(
  program: ts.Program,
  sourceFiles: ts.SourceFile[],
  options: ParseTsSchemaOptions,
): SchemaIR {
  const checker = program.getTypeChecker();
  const models: ModelIR[] = [];
  const commands: CommandIR[] = [];
  const classToModelName = new Map<string, string>();
  const codecDecls = new Map<string, BuiltinCrdtKind>();

  let discoveredVersion: number | undefined;
  let discoveredMinClientVersion: number | undefined;
  let discoveredMigrations: MigrationIR[] | undefined;

  // Pass 1: discover @model class names, codec variable declarations, and optional version/migrations exports.
  for (const sf of sourceFiles) {
    ts.forEachChild(sf, (node) => {
      if (ts.isClassDeclaration(node) && node.name) {
        const modelDec = findDecoratorCall(node, "model");
        if (modelDec) {
          const optsObj = getFirstObjectArg(modelDec);
          const explicitName = optsObj ? getStringProp(optsObj, "name") : undefined;
          classToModelName.set(node.name.text, explicitName ?? node.name.text);
        }
      }
      if (ts.isVariableStatement(node)) {
        for (const decl of node.declarationList.declarations) {
          if (!ts.isIdentifier(decl.name) || !decl.initializer) continue;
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
    ts.forEachChild(sf, (node) => {
      if (ts.isClassDeclaration(node) && node.name) {
        const modelDec = findDecoratorCall(node, "model");
        if (modelDec) {
          models.push(extractModelIR(node, modelDec, checker, classToModelName, codecDecls));
        }
      }
      if (ts.isVariableStatement(node)) {
        for (const decl of node.declarationList.declarations) {
          if (!decl.initializer) continue;
          const unwrapped = unwrapExpression(decl.initializer);
          if (ts.isCallExpression(unwrapped) && getCallName(unwrapped) === "defineCommand") {
            const cmd = extractCommandIR(unwrapped, checker);
            if (cmd) commands.push(cmd);
          }
        }
      }
    });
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

function extractModelIR(
  cls: ts.ClassDeclaration,
  modelDec: ts.CallExpression,
  checker: ts.TypeChecker,
  classToModelName: Map<string, string>,
  codecDecls: Map<string, BuiltinCrdtKind>,
): ModelIR {
  const optsObj = getFirstObjectArg(modelDec);
  const className = cls.name?.text ?? "AnonymousModel";
  const modelName = (optsObj ? getStringProp(optsObj, "name") : undefined) ?? className;
  const rawStrategy = optsObj ? getStringProp(optsObj, "loadStrategy") : undefined;
  const loadStrategy = LOAD_STRATEGIES.find((s) => s === rawStrategy) ?? "partial";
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
    if (!ts.isPropertyDeclaration(member) && !ts.isAutoAccessorPropertyDeclaration(member)) {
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
      const tsType = resolveMemberTsType(member, fieldDec, checker);
      const hasExplicitTypeAnnotation = Boolean(
        member.type || (fieldDec.typeArguments && fieldDec.typeArguments.length > 0),
      );
      const mapped = mapTsTypeToFieldKind(
        tsType,
        checker,
        explicitType,
        hasExplicitTypeAnnotation,
      );

      const optional =
        explicitOptional ?? Boolean(member.questionToken) ?? mapped.optional;
      const isOptional = Boolean(explicitOptional || member.questionToken || mapped.optional);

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
        optional: Boolean(member.questionToken),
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
      const codecName = codecArg ? resolveCrdtCodecName(codecArg, checker) : undefined;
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
    loadStrategy,
    syncGroups,
    ...(allowedSyncGroupPrefixes.length > 0 ? { allowedSyncGroupPrefixes } : {}),
    fields,
    ...(indexes.length > 0 ? { indexes } : {}),
    crdtFields,
    hasMany,
  };
}

function extractCommandIR(call: ts.CallExpression, checker: ts.TypeChecker): CommandIR | null {
  const optsObj = getFirstObjectArg(call);
  if (!optsObj) return null;
  const name = getStringProp(optsObj, "name");
  const model = getStringProp(optsObj, "model");
  if (!name || !model) return null;

  const payload: FieldIR[] = [];
  const payloadTypeNode = call.typeArguments?.[0];
  if (payloadTypeNode) {
    const payloadType = checker.getTypeFromTypeNode(payloadTypeNode);
    for (const sym of payloadType.getProperties()) {
      const decl = sym.valueDeclaration ?? sym.declarations?.[0];
      const propType = decl ? checker.getTypeOfSymbolAtLocation(sym, decl) : checker.getAnyType();
      const mapped = mapTsTypeToFieldKind(propType, checker);
      const isOpt = Boolean(sym.flags & ts.SymbolFlags.Optional) || mapped.optional;
      payload.push({
        name: sym.getName(),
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

function resolveMemberTsType(
  member: ts.PropertyDeclaration | ts.AutoAccessorPropertyDeclaration,
  fieldDec: ts.CallExpression,
  checker: ts.TypeChecker,
): ts.Type {
  if (member.type) {
    return checker.getTypeFromTypeNode(member.type);
  }
  if (fieldDec.typeArguments && fieldDec.typeArguments.length > 0) {
    return checker.getTypeFromTypeNode(fieldDec.typeArguments[0]!);
  }
  return checker.getTypeAtLocation(member);
}

function mapTsTypeToFieldKind(
  rawType: ts.Type,
  checker: ts.TypeChecker,
  explicitFieldType?: string,
  hasExplicitTypeAnnotation = false,
): { kind: ScalarKind; optional: boolean; enumValues?: string[] } {
  let optional = false;
  let effectiveType = rawType;

  if (rawType.isUnion()) {
    const nonNullish: ts.Type[] = [];
    for (const part of rawType.types) {
      if (part.flags & (ts.TypeFlags.Undefined | ts.TypeFlags.Null)) {
        optional = true;
      } else {
        nonNullish.push(part);
      }
    }
    if (nonNullish.length === 1) {
      effectiveType = nonNullish[0]!;
    } else if (nonNullish.length > 1) {
      // Check if every remaining branch is a string literal -> enum!
      if (nonNullish.every((t) => t.isStringLiteral())) {
        const enumValues = nonNullish.map((t) => (t as ts.StringLiteralType).value);
        return { kind: "enum", optional, enumValues };
      }
      // Check if boolean (true | false)
      if (nonNullish.every((t) => Boolean(t.flags & ts.TypeFlags.BooleanLike))) {
        return { kind: "bool", optional };
      }
      // Check if all branches are integer numeric literals (e.g. `0 | 1 | 2 | 3 | 4`)
      if (nonNullish.every((t) => t.isNumberLiteral())) {
        const allInts = nonNullish.every((t) => Number.isInteger((t as ts.NumberLiteralType).value));
        return { kind: allInts ? "int" : "float", optional };
      }
      // Check if all branches are number-like
      if (nonNullish.every((t) => Boolean(t.flags & ts.TypeFlags.NumberLike))) {
        return { kind: "float", optional };
      }
      // Check if all branches are string-like
      if (nonNullish.every((t) => Boolean(t.flags & ts.TypeFlags.StringLike))) {
        return { kind: "string", optional };
      }
    }
  }

  if (explicitFieldType === "json") return { kind: "json", optional };
  if (explicitFieldType === "boolean") return { kind: "bool", optional };
  if (explicitFieldType === "number") return { kind: "float", optional };
  if (explicitFieldType === "bytes" || effectiveType.getSymbol()?.getName() === "Uint8Array") {
    return { kind: "bytes", optional };
  }

  if (effectiveType.isStringLiteral()) {
    if (hasExplicitTypeAnnotation) {
      return { kind: "enum", optional, enumValues: [effectiveType.value] };
    }
    return { kind: "string", optional };
  }
  if (effectiveType.flags & ts.TypeFlags.StringLike) {
    return { kind: "string", optional };
  }
  if (effectiveType.flags & ts.TypeFlags.BooleanLike) {
    return { kind: "bool", optional };
  }
  if (effectiveType.flags & ts.TypeFlags.NumberLike) {
    return { kind: "float", optional };
  }
  if (checker.isArrayType(effectiveType) || checker.isTupleType(effectiveType)) {
    return { kind: "json", optional };
  }
  if (effectiveType.flags & ts.TypeFlags.Object) {
    return { kind: "json", optional };
  }

  return { kind: "string", optional };
}

// ──────────────────── AST Helpers ────────────────────

function findDecoratorCall(node: ts.HasDecorators, name: string): ts.CallExpression | undefined {
  const decorators = ts.getDecorators(node);
  if (!decorators) return undefined;
  for (const dec of decorators) {
    const expr = dec.expression;
    if (ts.isCallExpression(expr) && getCallName(expr) === name) {
      return expr;
    }
  }
  return undefined;
}

function getCallName(call: ts.CallExpression): string | undefined {
  if (ts.isIdentifier(call.expression)) return call.expression.text;
  if (ts.isPropertyAccessExpression(call.expression)) return call.expression.name.text;
  return undefined;
}

function unwrapExpression(expr: ts.Expression): ts.Expression {
  let cur = expr;
  while (
    ts.isParenthesizedExpression(cur) ||
    ts.isAsExpression(cur) ||
    ts.isSatisfiesExpression(cur) ||
    ts.isNonNullExpression(cur)
  ) {
    cur = cur.expression;
  }
  return cur;
}

function getFirstObjectArg(call: ts.CallExpression): ts.ObjectLiteralExpression | undefined {
  return getObjectArgAt(call, 0);
}

function getObjectArgAt(
  call: ts.CallExpression,
  idx: number,
): ts.ObjectLiteralExpression | undefined {
  const arg = call.arguments[idx];
  if (!arg) return undefined;
  const unwrapped = unwrapExpression(arg);
  return ts.isObjectLiteralExpression(unwrapped) ? unwrapped : undefined;
}

function getPropertyName(name: ts.PropertyName): string | undefined {
  if (ts.isIdentifier(name) || ts.isStringLiteral(name) || ts.isNumericLiteral(name)) {
    return name.text;
  }
  return undefined;
}

function getObjectProp(
  obj: ts.ObjectLiteralExpression,
  key: string,
): ts.Expression | undefined {
  for (const prop of obj.properties) {
    if (ts.isPropertyAssignment(prop) && getPropertyName(prop.name) === key) {
      return prop.initializer;
    }
  }
  return undefined;
}

function getStringProp(obj: ts.ObjectLiteralExpression, key: string): string | undefined {
  const expr = getObjectProp(obj, key);
  if (!expr) return undefined;
  const u = unwrapExpression(expr);
  if (ts.isStringLiteral(u) || ts.isNoSubstitutionTemplateLiteral(u)) return u.text;
  return undefined;
}

function getBoolProp(obj: ts.ObjectLiteralExpression, key: string): boolean | undefined {
  const expr = getObjectProp(obj, key);
  if (!expr) return undefined;
  const u = unwrapExpression(expr);
  if (u.kind === ts.SyntaxKind.TrueKeyword) return true;
  if (u.kind === ts.SyntaxKind.FalseKeyword) return false;
  return undefined;
}

function getStringArrayProp(obj: ts.ObjectLiteralExpression, key: string): string[] | undefined {
  const expr = getObjectProp(obj, key);
  if (!expr) return undefined;
  const val = evalStaticJson(expr);
  if (Array.isArray(val) && val.every((x) => typeof x === "string")) {
    return val as string[];
  }
  return undefined;
}

function evalStaticNumber(expr: ts.Expression): number | undefined {
  const u = unwrapExpression(expr);
  if (ts.isNumericLiteral(u)) return Number(u.text);
  if (
    ts.isPrefixUnaryExpression(u) &&
    u.operator === ts.SyntaxKind.MinusToken &&
    ts.isNumericLiteral(u.operand)
  ) {
    return -Number(u.operand.text);
  }
  return undefined;
}

function evalStaticPrimitive(
  expr: ts.Expression,
): string | number | boolean | null | undefined {
  const u = unwrapExpression(expr);
  if (ts.isStringLiteral(u) || ts.isNoSubstitutionTemplateLiteral(u)) return u.text;
  if (u.kind === ts.SyntaxKind.TrueKeyword) return true;
  if (u.kind === ts.SyntaxKind.FalseKeyword) return false;
  if (u.kind === ts.SyntaxKind.NullKeyword) return null;
  return evalStaticNumber(u);
}

function evalStaticJson(expr: ts.Expression): unknown {
  const prim = evalStaticPrimitive(expr);
  if (prim !== undefined) return prim;
  const u = unwrapExpression(expr);
  if (ts.isArrayLiteralExpression(u)) {
    const out: unknown[] = [];
    for (const el of u.elements) {
      if (ts.isSpreadElement(el)) return undefined;
      const v = evalStaticJson(el);
      if (v === undefined) return undefined;
      out.push(v);
    }
    return out;
  }
  if (ts.isObjectLiteralExpression(u)) {
    const out: Record<string, unknown> = {};
    for (const prop of u.properties) {
      if (!ts.isPropertyAssignment(prop)) return undefined;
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
  member: ts.PropertyDeclaration | ts.AutoAccessorPropertyDeclaration,
  fOpts?: ts.ObjectLiteralExpression,
): string | number | boolean | null | undefined {
  if (member.initializer) {
    const lit = evalStaticPrimitive(member.initializer);
    if (lit !== undefined) return lit;
  }
  if (fOpts) {
    const defFn = getObjectProp(fOpts, "default");
    if (defFn) {
      const u = unwrapExpression(defFn);
      if (ts.isArrowFunction(u) && !ts.isBlock(u.body)) {
        return evalStaticPrimitive(u.body);
      }
    }
  }
  return undefined;
}

function resolveTargetModelName(
  arg: ts.Expression | undefined,
  classToModelName: Map<string, string>,
): string {
  if (!arg) return "Unknown";
  const u = unwrapExpression(arg);
  if (ts.isArrowFunction(u) && !ts.isBlock(u.body)) {
    const body = unwrapExpression(u.body);
    if (ts.isIdentifier(body)) {
      return classToModelName.get(body.text) ?? body.text;
    }
  }
  if (ts.isIdentifier(u)) {
    return classToModelName.get(u.text) ?? u.text;
  }
  if (ts.isStringLiteral(u)) return u.text;
  return "Unknown";
}

/**
 * The `name` of the `CrdtCodec` an expression evaluates to, read from its source: an object
 * literal's `name`, through the variables, imports and factory functions (`createYjsCodec(Y)`)
 * that lead to it. `undefined` when the source does not say (a declaration file, a computed name).
 */
function resolveCrdtCodecName(expr: ts.Expression, checker: ts.TypeChecker, depth = 0): string | undefined {
  if (depth > 8) return undefined;
  const u = unwrapExpression(expr);
  if (ts.isObjectLiteralExpression(u)) return getStringProp(u, "name");
  if (ts.isIdentifier(u) || ts.isPropertyAccessExpression(u)) {
    const decl = resolveValueDeclaration(u, checker);
    return decl && ts.isVariableDeclaration(decl) && decl.initializer
      ? resolveCrdtCodecName(decl.initializer, checker, depth + 1)
      : undefined;
  }
  if (ts.isCallExpression(u)) {
    const decl = resolveValueDeclaration(u.expression, checker);
    const fn =
      decl && ts.isVariableDeclaration(decl) && decl.initializer ? unwrapExpression(decl.initializer) : decl;
    if (!fn || !(ts.isFunctionDeclaration(fn) || ts.isArrowFunction(fn) || ts.isFunctionExpression(fn))) {
      return undefined;
    }
    if (!fn.body) return undefined;
    if (!ts.isBlock(fn.body)) return resolveCrdtCodecName(fn.body, checker, depth + 1);
    const returned = fn.body.statements.filter(ts.isReturnStatement);
    return returned.length === 1 && returned[0]!.expression
      ? resolveCrdtCodecName(returned[0]!.expression, checker, depth + 1)
      : undefined;
  }
  return undefined;
}

function resolveValueDeclaration(node: ts.Expression, checker: ts.TypeChecker): ts.Declaration | undefined {
  let symbol = checker.getSymbolAtLocation(node);
  if (symbol && symbol.flags & ts.SymbolFlags.Alias) symbol = checker.getAliasedSymbol(symbol);
  return symbol?.valueDeclaration ?? symbol?.declarations?.[0];
}

function inferCrdtCodecFromExpr(
  expr: ts.Expression,
  codecDecls: Map<string, BuiltinCrdtKind>,
): BuiltinCrdtKind | undefined {
  const u = unwrapExpression(expr);
  if (ts.isIdentifier(u)) {
    const known = codecDecls.get(u.text);
    if (known) return known;
    const lower = u.text.toLowerCase();
    if (lower.includes("pncounter") || lower.includes("pn_counter")) return "pn_counter";
    if (lower.includes("lwwset") || lower.includes("lww_set")) return "lww_set";
    if (lower.includes("fractional")) return "fractional_order";
    if (lower.includes("yjs") || lower.includes("yrs")) return "yjs";
  }
  if (ts.isCallExpression(u)) {
    const name = (getCallName(u) ?? "").toLowerCase();
    if (name.includes("yjs") || name.includes("yrs")) return "yjs";
    if (name.includes("pncounter")) return "pn_counter";
    if (name.includes("lwwset")) return "lww_set";
    if (name.includes("fractional")) return "fractional_order";
  }
  return undefined;
}

function inferCrdtCodecFromTypeNode(typeNode: ts.TypeNode | undefined): BuiltinCrdtKind | undefined {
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
function extractSyncGroupTemplatesFromFn(fnExpr: ts.Expression): string[] {
  const u = unwrapExpression(fnExpr);
  if (!ts.isArrowFunction(u) && !ts.isFunctionExpression(u)) {
    const arr = evalStaticJson(u);
    if (Array.isArray(arr) && arr.every((x) => typeof x === "string")) {
      return arr as string[];
    }
    return [];
  }

  const param = u.parameters[0];
  const paramName = param && ts.isIdentifier(param.name) ? param.name.text : undefined;
  const found = new Set<string>();

  const visit = (node: ts.Node) => {
    if (ts.isNoSubstitutionTemplateLiteral(node) || ts.isStringLiteral(node)) {
      // Only include standalone string literals inside an array literal (not conditional test values).
      if (node.parent && ts.isArrayLiteralExpression(node.parent)) {
        found.add(node.text);
      }
      return;
    }
    if (ts.isTemplateExpression(node)) {
      let tpl = node.head.text;
      let valid = true;
      for (const span of node.templateSpans) {
        const inner = unwrapExpression(span.expression);
        if (
          ts.isPropertyAccessExpression(inner) &&
          ts.isIdentifier(inner.expression) &&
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
    ts.forEachChild(node, visit);
  };

  visit(u.body);
  return Array.from(found);
}
