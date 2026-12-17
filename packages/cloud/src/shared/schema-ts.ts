import type { FieldSchema, ModelSchema, SchemaDescriptor } from "./types.ts";
import { parseSchema } from "./schema.ts";

function quote(value: string): string {
  return JSON.stringify(value);
}

const CRDT_CODEC_META = {
  yrs: { expr: "yjsCodec", docType: "Y.Doc" },
  pn_counter: { expr: "PnCounterCrdtCodec", docType: "PnCounterDoc" },
  lww_set: { expr: "LwwSetCrdtCodec", docType: "LwwSetDoc" },
  fractional_order: { expr: "FractionalOrderCrdtCodec", docType: "FractionalOrderDoc" },
} as const;

type CrdtCodecKey = keyof typeof CRDT_CODEC_META;

function toCrdtCodecKey(codec?: string): CrdtCodecKey {
  return codec && codec in CRDT_CODEC_META ? (codec as CrdtCodecKey) : "yrs";
}

function formatFieldDeclaration(field: FieldSchema): string {
  if (field.fieldType === "crdt") {
    const codec = toCrdtCodecKey(field.crdtCodec);
    const meta = CRDT_CODEC_META[codec];
    const dec = field.lazy ? `@crdtField(${meta.expr}, { lazy: true })` : `@crdtField(${meta.expr})`;
    return `  ${dec} accessor ${field.name}!: CrdtFieldController<${meta.docType}>;`;
  }

  const opts: string[] = [];
  if (field.indexed) opts.push("indexed: true");
  if (field.fullText) opts.push("fullText: true");
  if (field.lazy) opts.push("lazy: true");
  const dec = opts.length > 0 ? `@field({ ${opts.join(", ")} })` : "@field()";

  switch (field.fieldType) {
    case "string":
      return `  ${dec} accessor ${field.name} = "";`;
    case "number":
      return `  ${dec} accessor ${field.name} = 0;`;
    case "boolean":
      return `  ${dec} accessor ${field.name} = false;`;
    case "bytes":
      return `  ${dec} accessor ${field.name}: Uint8Array = new Uint8Array();`;
    case "json":
      return `  ${dec} accessor ${field.name}: Record<string, unknown> = {};`;
  }
}

/** Formats a canonical SchemaDescriptor into idiomatic Syncbase `@model` TypeScript classes. */
export function formatSchemaTs(schema: SchemaDescriptor, _version = 1): string {
  const models = Object.values(schema.models);
  const usedCodecs = new Set<CrdtCodecKey>();
  for (const model of models) {
    for (const field of model.fields) {
      if (field.fieldType === "crdt") usedCodecs.add(toCrdtCodecKey(field.crdtCodec));
    }
  }

  const lines: string[] = [];
  if (usedCodecs.has("yrs")) {
    lines.push('import * as Y from "yjs";');
  }

  const clientImports = ["Model", "model", "field"];
  if (usedCodecs.size > 0) {
    clientImports.push("crdtField");
    if (usedCodecs.has("yrs")) clientImports.push("createYjsCodec");
    if (usedCodecs.has("pn_counter")) clientImports.push("PnCounterCrdtCodec", "type PnCounterDoc");
    if (usedCodecs.has("lww_set")) clientImports.push("LwwSetCrdtCodec", "type LwwSetDoc");
    if (usedCodecs.has("fractional_order")) clientImports.push("FractionalOrderCrdtCodec", "type FractionalOrderDoc");
    clientImports.push("type CrdtFieldController");
  }

  const singleLineImport = `import { ${clientImports.join(", ")} } from "@syncbase/client";`;
  if (singleLineImport.length <= 64) {
    lines.push(singleLineImport);
  } else {
    const mid = Math.ceil(clientImports.length / 2);
    lines.push("import {");
    lines.push(`  ${clientImports.slice(0, mid).join(", ")},`);
    lines.push(`  ${clientImports.slice(mid).join(", ")},`);
    lines.push('} from "@syncbase/client";');
  }

  if (usedCodecs.has("yrs")) {
    lines.push("");
    lines.push("const yjsCodec = createYjsCodec(Y);");
  }

  for (const model of models) {
    lines.push("");
    const hasExtras =
      model.loadStrategy !== "instant" ||
      model.indexes.length > 0 ||
      (model.allowedSyncGroupPrefixes?.length ?? 0) > 0;

    if (!hasExtras) {
      lines.push(`@model({ name: ${quote(model.name)} })`);
    } else {
      lines.push("@model({");
      lines.push(`  name: ${quote(model.name)},`);
      lines.push(`  loadStrategy: ${quote(model.loadStrategy)},`);
      if (model.indexes.length > 0) {
        lines.push("  indexes: [");
        for (const idx of model.indexes) {
          lines.push(`    { name: ${quote(idx.name)}, fields: [${idx.fields.map(quote).join(", ")}] },`);
        }
        lines.push("  ],");
      }
      if (model.allowedSyncGroupPrefixes && model.allowedSyncGroupPrefixes.length > 0) {
        lines.push(`  allowedSyncGroupPrefixes: [${model.allowedSyncGroupPrefixes.map(quote).join(", ")}],`);
      }
      lines.push("})");
    }

    lines.push(`export class ${model.name} extends Model {`);
    for (const field of model.fields) {
      lines.push(formatFieldDeclaration(field));
    }
    lines.push("}");
  }

  return `${lines.join("\n")}\n`;
}

type TokenKind = "ident" | "string" | "number" | "punct" | "eof";
interface Token {
  kind: TokenKind;
  value: string;
  line: number;
  col: number;
}

function tokenize(source: string): Token[] {
  const tokens: Token[] = [];
  let i = 0;
  let line = 1;
  let col = 1;

  const advance = () => {
    const ch = source[i++]!;
    if (ch === "\n") {
      line++;
      col = 1;
    } else {
      col++;
    }
    return ch;
  };

  while (i < source.length) {
    const ch = source[i]!;
    if (/\s/.test(ch)) {
      advance();
      continue;
    }
    if (ch === "/" && source[i + 1] === "/") {
      while (i < source.length && source[i] !== "\n") advance();
      continue;
    }
    if (ch === "/" && source[i + 1] === "*") {
      const startLine = line;
      const startCol = col;
      advance();
      advance();
      let closed = false;
      while (i < source.length) {
        if (source[i] === "*" && source[i + 1] === "/") {
          advance();
          advance();
          closed = true;
          break;
        }
        advance();
      }
      if (!closed) throw new Error(`Line ${startLine}, col ${startCol}: Unterminated block comment`);
      continue;
    }
    if (ch === '"' || ch === "'" || ch === "`") {
      const startLine = line;
      const startCol = col;
      const delim = advance();
      let out = "";
      let closed = false;
      while (i < source.length) {
        const c = advance();
        if (c === delim) {
          closed = true;
          break;
        }
        if (delim === "`" && c === "$" && source[i] === "{") {
          out += "${";
          advance();
          let depth = 1;
          while (i < source.length && depth > 0) {
            const inner = advance();
            out += inner;
            if (inner === "{") depth++;
            else if (inner === "}") depth--;
          }
          continue;
        }
        if (c === "\\") {
          if (i >= source.length) break;
          const esc = advance();
          if (esc === "n") out += "\n";
          else if (esc === "r") out += "\r";
          else if (esc === "t") out += "\t";
          else out += esc;
        } else {
          out += c;
        }
      }
      if (!closed) throw new Error(`Line ${startLine}, col ${startCol}: Unterminated string literal`);
      tokens.push({ kind: "string", value: out, line: startLine, col: startCol });
      continue;
    }
    if (/[0-9]/.test(ch) || (ch === "-" && /[0-9]/.test(source[i + 1] ?? ""))) {
      const startLine = line;
      const startCol = col;
      let raw = advance();
      while (i < source.length && /[0-9._]/.test(source[i]!)) raw += advance();
      tokens.push({ kind: "number", value: raw.replaceAll("_", ""), line: startLine, col: startCol });
      continue;
    }
    if (/[A-Za-z_$]/.test(ch)) {
      const startLine = line;
      const startCol = col;
      let raw = advance();
      while (i < source.length && /[A-Za-z0-9_$]/.test(source[i]!)) raw += advance();
      tokens.push({ kind: "ident", value: raw, line: startLine, col: startCol });
      continue;
    }
    if ("{}[]():,.;=<>@|&!?*+-/".includes(ch)) {
      tokens.push({ kind: "punct", value: ch, line, col });
      advance();
      continue;
    }
    throw new Error(`Line ${line}, col ${col}: Unexpected character ${JSON.stringify(ch)}`);
  }

  tokens.push({ kind: "eof", value: "", line, col });
  return tokens;
}

type ScalarFieldType = Exclude<FieldSchema["fieldType"], "crdt">;

function normalizeScalarType(raw: string, tok: Token): ScalarFieldType {
  if (raw === "string") return "string";
  if (raw === "number" || raw === "int" || raw === "float") return "number";
  if (raw === "boolean" || raw === "bool") return "boolean";
  if (raw === "bytes") return "bytes";
  if (raw === "json") return "json";
  throw new Error(`Line ${tok.line}, col ${tok.col}: Unknown field type '${raw}'`);
}

function resolveCrdtCodec(name: string, codecAliases: Map<string, CrdtCodecKey>, tok: Token): CrdtCodecKey {
  const aliased = codecAliases.get(name);
  if (aliased) return aliased;
  const lower = name.toLowerCase();
  if (lower === "yrs" || lower === "yjs" || lower === "yjscodec" || lower === "yrscodec" || lower === "simpletextcrdtcodec") {
    return "yrs";
  }
  if (lower === "pn_counter" || lower === "pncountercrdtcodec" || lower === "pncounter") return "pn_counter";
  if (lower === "lww_set" || lower === "lwwsetcrdtcodec" || lower === "lwwset") return "lww_set";
  if (lower === "fractional_order" || lower === "fractionalordercrdtcodec" || lower === "fractionalorder") {
    return "fractional_order";
  }
  throw new Error(
    `Line ${tok.line}, col ${tok.col}: Unknown CRDT codec '${name}' (expected yjsCodec, PnCounterCrdtCodec, LwwSetCrdtCodec, FractionalOrderCrdtCodec, or "yrs" | "pn_counter" | "lww_set" | "fractional_order")`,
  );
}

class BaseParser {
  protected pos = 0;
  constructor(protected readonly tokens: Token[]) {}

  protected peek(offset = 0): Token {
    return this.tokens[Math.min(this.pos + offset, this.tokens.length - 1)]!;
  }

  protected next(): Token {
    const t = this.peek();
    if (this.pos < this.tokens.length - 1) this.pos++;
    return t;
  }

  protected fail(tok: Token, msg: string): never {
    throw new Error(`Line ${tok.line}, col ${tok.col}: ${msg}`);
  }

  protected expectPunct(value: string): Token {
    const t = this.peek();
    if (t.kind !== "punct" || t.value !== value) this.fail(t, `Expected '${value}', got '${t.value || "end of input"}'`);
    return this.next();
  }

  protected matchPunct(value: string): boolean {
    const t = this.peek();
    if (t.kind === "punct" && t.value === value) {
      this.next();
      return true;
    }
    return false;
  }

  protected matchIdent(value: string): boolean {
    const t = this.peek();
    if (t.kind === "ident" && t.value === value) {
      this.next();
      return true;
    }
    return false;
  }

  protected isPunct(value: string, offset = 0): boolean {
    const t = this.peek(offset);
    return t.kind === "punct" && t.value === value;
  }

  protected parsePropertyName(): string {
    const t = this.peek();
    if (t.kind === "ident" || t.kind === "string") {
      this.next();
      return t.value;
    }
    this.fail(t, `Expected property name, got '${t.value || "end of input"}'`);
  }

  protected parseStringLiteral(): string {
    const t = this.peek();
    if (t.kind !== "string") this.fail(t, `Expected string literal, got '${t.value || "end of input"}'`);
    this.next();
    return t.value;
  }

  protected parseBooleanLiteral(): boolean {
    const t = this.peek();
    if (t.kind === "ident" && (t.value === "true" || t.value === "false")) {
      this.next();
      return t.value === "true";
    }
    this.fail(t, `Expected boolean literal, got '${t.value || "end of input"}'`);
  }

  protected parseStringArray(): string[] {
    this.expectPunct("[");
    const items: string[] = [];
    while (!this.isPunct("]")) {
      if (this.peek().kind === "eof") this.fail(this.peek(), "Unterminated array");
      items.push(this.parseStringLiteral());
      if (!this.matchPunct(",")) break;
    }
    this.expectPunct("]");
    return items;
  }

  protected parseIndexes(): Array<{ name: string; fields: string[] }> {
    this.expectPunct("[");
    const indexes: Array<{ name: string; fields: string[] }> = [];
    while (!this.isPunct("]")) {
      if (this.peek().kind === "eof") this.fail(this.peek(), "Unterminated indexes array");
      this.expectPunct("{");
      let name = "";
      let fields: string[] = [];
      while (!this.isPunct("}")) {
        if (this.peek().kind === "eof") this.fail(this.peek(), "Unterminated index object");
        const keyTok = this.peek();
        const key = this.parsePropertyName();
        this.expectPunct(":");
        if (key === "name") name = this.parseStringLiteral();
        else if (key === "fields") fields = this.parseStringArray();
        else this.fail(keyTok, `Unknown index property '${key}'`);
        if (!this.matchPunct(",")) break;
      }
      this.expectPunct("}");
      indexes.push({ name, fields });
      if (!this.matchPunct(",")) break;
    }
    this.expectPunct("]");
    return indexes;
  }

  protected skipBalanced(open: string, close: string) {
    const start = this.expectPunct(open);
    let depth = 1;
    while (depth > 0 && this.peek().kind !== "eof") {
      const t = this.next();
      if (t.kind === "punct" && t.value === open) depth++;
      else if (t.kind === "punct" && t.value === close) depth--;
    }
    if (depth !== 0) this.fail(start, `Unterminated '${open}'`);
  }

  protected skipBalancedExpr(stopPuncts: Set<string>) {
    let paren = 0;
    let brace = 0;
    let bracket = 0;
    let angle = 0;
    while (this.peek().kind !== "eof") {
      const t = this.peek();
      if (paren === 0 && brace === 0 && bracket === 0 && angle === 0 && t.kind === "punct" && stopPuncts.has(t.value)) {
        break;
      }
      this.next();
      if (t.kind === "punct") {
        if (t.value === "(") paren++;
        else if (t.value === ")") paren = Math.max(0, paren - 1);
        else if (t.value === "{") brace++;
        else if (t.value === "}") brace = Math.max(0, brace - 1);
        else if (t.value === "[") bracket++;
        else if (t.value === "]") bracket = Math.max(0, bracket - 1);
        else if (t.value === "<") angle++;
        else if (t.value === ">" && angle > 0) angle--;
      }
    }
  }
}

class ClassSchemaParser extends BaseParser {
  private readonly typeAliases = new Map<string, ScalarFieldType>();
  private readonly codecAliases = new Map<string, CrdtCodecKey>();

  parseDocument(): SchemaDescriptor {
    const models: Record<string, ModelSchema> = {};

    while (this.peek().kind !== "eof") {
      if (this.matchPunct(";")) continue;

      if (this.peek().kind === "ident" && this.peek().value === "import") {
        this.skipImport();
        continue;
      }

      if (this.isPunct("@")) {
        const model = this.parseDecoratedClass();
        if (model) {
          if (models[model.name]) {
            this.fail(this.peek(), `Duplicate model '${model.name}'`);
          }
          models[model.name] = model;
        }
        continue;
      }

      const exported = this.matchIdent("export");
      if (this.peek().kind === "ident" && this.peek().value === "type") {
        this.parseTypeAlias();
        continue;
      }
      if (this.peek().kind === "ident" && this.peek().value === "interface") {
        this.skipInterface();
        continue;
      }
      if (
        this.peek().kind === "ident" &&
        (this.peek().value === "const" || this.peek().value === "let" || this.peek().value === "var")
      ) {
        this.parseTopLevelVar();
        continue;
      }
      if (this.peek().kind === "ident" && this.peek().value === "function") {
        this.skipFunction();
        continue;
      }
      if (this.peek().kind === "ident" && this.peek().value === "class") {
        const classTok = this.next();
        const name = this.peek().kind === "ident" ? this.peek().value : "(anonymous)";
        this.fail(classTok, `Class '${name}' is missing a @model(...) decorator`);
      }
      if (exported && this.peek().kind === "ident" && this.peek().value === "default") {
        this.fail(this.peek(), "Expected @model(...) class declaration or defineSchema({ ... })");
      }

      this.fail(this.peek(), `Unexpected top-level token '${this.peek().value || "end of input"}'`);
    }

    return parseSchema({ models });
  }

  private skipImport() {
    this.next(); // import
    while (this.peek().kind !== "eof") {
      const t = this.next();
      if (t.kind === "punct" && t.value === ";") break;
      if (t.kind === "string") {
        this.matchPunct(";");
        break;
      }
    }
  }

  private parseTypeAlias() {
    this.next(); // type
    const nameTok = this.next();
    if (nameTok.kind !== "ident") this.fail(nameTok, "Expected type alias name");
    if (this.isPunct("<")) this.skipBalanced("<", ">");
    this.expectPunct("=");
    const inferred = this.parseTypeExprToScalar(new Set([";"]));
    if (inferred) this.typeAliases.set(nameTok.value, inferred);
    this.matchPunct(";");
  }

  private skipInterface() {
    this.next(); // interface
    while (this.peek().kind !== "eof" && !this.isPunct("{")) this.next();
    if (this.isPunct("{")) this.skipBalanced("{", "}");
  }

  private skipFunction() {
    this.next(); // function
    while (this.peek().kind !== "eof" && !this.isPunct("{")) this.next();
    if (this.isPunct("{")) this.skipBalanced("{", "}");
  }

  private parseTopLevelVar() {
    this.next(); // const/let/var
    const nameTok = this.next();
    if (nameTok.kind !== "ident") this.fail(nameTok, "Expected variable name");
    if (this.matchPunct(":")) {
      this.skipBalancedExpr(new Set(["=", ";"]));
    }
    if (this.matchPunct("=")) {
      const initStart = this.peek();
      if (initStart.kind === "ident") {
        if (initStart.value === "createYjsCodec") this.codecAliases.set(nameTok.value, "yrs");
        else if (initStart.value === "PnCounterCrdtCodec") this.codecAliases.set(nameTok.value, "pn_counter");
        else if (initStart.value === "LwwSetCrdtCodec") this.codecAliases.set(nameTok.value, "lww_set");
        else if (initStart.value === "FractionalOrderCrdtCodec") this.codecAliases.set(nameTok.value, "fractional_order");
      }
      this.skipTopLevelInit();
    }
    this.matchPunct(";");
  }

  private skipTopLevelInit() {
    let paren = 0;
    let brace = 0;
    let bracket = 0;
    let prevLine = this.peek().line;
    while (this.peek().kind !== "eof") {
      const t = this.peek();
      if (paren === 0 && brace === 0 && bracket === 0) {
        if (t.kind === "punct" && t.value === ";") break;
        if (
          t.line > prevLine &&
          (this.isPunct("@") ||
            (t.kind === "ident" &&
              (t.value === "export" ||
                t.value === "import" ||
                t.value === "class" ||
                t.value === "type" ||
                t.value === "interface" ||
                t.value === "const" ||
                t.value === "let" ||
                t.value === "var" ||
                t.value === "function")))
        ) {
          break;
        }
      }
      this.next();
      prevLine = t.line;
      if (t.kind === "punct") {
        if (t.value === "(") paren++;
        else if (t.value === ")") paren = Math.max(0, paren - 1);
        else if (t.value === "{") brace++;
        else if (t.value === "}") brace = Math.max(0, brace - 1);
        else if (t.value === "[") bracket++;
        else if (t.value === "]") bracket = Math.max(0, bracket - 1);
      }
    }
  }

  private parseDecoratedClass(): ModelSchema | null {
    let modelOpts: {
      name?: string;
      loadStrategy: ModelSchema["loadStrategy"];
      indexes: Array<{ name: string; fields: string[] }>;
      allowedSyncGroupPrefixes: string[];
    } | null = null;

    while (this.isPunct("@")) {
      this.next(); // @
      const decTok = this.next();
      if (decTok.kind !== "ident") this.fail(decTok, "Expected decorator name after '@'");
      if (this.isPunct("<")) this.skipBalanced("<", ">");
      if (decTok.value === "model") {
        modelOpts = this.parseModelDecoratorArgs();
      } else if (this.isPunct("(")) {
        this.skipBalanced("(", ")");
      }
    }

    this.matchIdent("export");
    this.matchIdent("default");
    this.matchIdent("abstract");
    const classTok = this.peek();
    if (!this.matchIdent("class")) {
      this.fail(classTok, "Expected 'class' declaration after @model(...)");
    }

    const classNameTok = this.next();
    if (classNameTok.kind !== "ident") this.fail(classNameTok, "Expected class name");

    if (this.isPunct("<")) this.skipBalanced("<", ">");
    if (this.matchIdent("extends")) {
      while (this.peek().kind !== "eof" && !this.isPunct("{") && !(this.peek().kind === "ident" && this.peek().value === "implements")) {
        this.next();
      }
    }
    if (this.matchIdent("implements")) {
      while (this.peek().kind !== "eof" && !this.isPunct("{")) this.next();
    }

    const fields = this.parseClassBody();
    if (!modelOpts) return null;

    return {
      name: modelOpts.name || classNameTok.value,
      loadStrategy: modelOpts.loadStrategy,
      fields,
      indexes: modelOpts.indexes,
      allowedSyncGroupPrefixes: modelOpts.allowedSyncGroupPrefixes,
    };
  }

  private parseModelDecoratorArgs(): {
    name?: string;
    loadStrategy: ModelSchema["loadStrategy"];
    indexes: Array<{ name: string; fields: string[] }>;
    allowedSyncGroupPrefixes: string[];
  } {
    let name: string | undefined;
    let loadStrategy: ModelSchema["loadStrategy"] = "instant";
    let indexes: Array<{ name: string; fields: string[] }> = [];
    let allowedSyncGroupPrefixes: string[] = [];

    if (!this.matchPunct("(")) {
      return { name, loadStrategy, indexes, allowedSyncGroupPrefixes };
    }
    if (this.matchPunct(")")) {
      return { name, loadStrategy, indexes, allowedSyncGroupPrefixes };
    }

    this.expectPunct("{");
    while (!this.isPunct("}")) {
      if (this.peek().kind === "eof") this.fail(this.peek(), "Unterminated @model({ ... }) options");
      const keyTok = this.peek();
      const key = this.parsePropertyName();
      this.expectPunct(":");
      if (key === "name") {
        name = this.parseStringLiteral();
      } else if (key === "loadStrategy") {
        loadStrategy = this.parseStringLiteral() as ModelSchema["loadStrategy"];
      } else if (key === "indexes") {
        indexes = this.parseIndexes();
      } else if (key === "allowedSyncGroupPrefixes") {
        allowedSyncGroupPrefixes = this.parseStringArray();
      } else if (key === "syncGroups" || key === "syncGroupTemplates") {
        this.skipBalancedExpr(new Set([",", "}"]));
      } else {
        this.fail(keyTok, `Unknown @model option '${key}'`);
      }
      if (!this.matchPunct(",")) break;
    }
    this.expectPunct("}");
    this.matchPunct(",");
    this.expectPunct(")");
    return { name, loadStrategy, indexes, allowedSyncGroupPrefixes };
  }

  private parseClassBody(): FieldSchema[] {
    this.expectPunct("{");
    const fields: FieldSchema[] = [];

    while (!this.isPunct("}")) {
      if (this.peek().kind === "eof") this.fail(this.peek(), "Unterminated class body");
      if (this.matchPunct(";")) continue;

      let fieldDec: {
        kind: "field";
        explicitType?: ScalarFieldType;
        indexed: boolean;
        fullText: boolean;
        lazy: boolean;
      } | {
        kind: "crdt";
        crdtCodec: CrdtCodecKey;
        lazy: boolean;
      } | {
        kind: "relation";
      } | null = null;

      while (this.isPunct("@")) {
        this.next(); // @
        const decTok = this.next();
        if (decTok.kind !== "ident") this.fail(decTok, "Expected decorator name after '@'");
        if (this.isPunct("<")) this.skipBalanced("<", ">");

        if (decTok.value === "field") {
          fieldDec = this.parseFieldDecoratorArgs();
        } else if (decTok.value === "crdtField") {
          fieldDec = this.parseCrdtFieldDecoratorArgs();
        } else if (decTok.value === "belongsTo" || decTok.value === "hasMany") {
          if (this.isPunct("(")) this.skipBalanced("(", ")");
          fieldDec = { kind: "relation" };
        } else {
          if (this.isPunct("(")) this.skipBalanced("(", ")");
        }
      }

      // Skip optional member modifiers
      while (
        this.peek().kind === "ident" &&
        ["public", "private", "protected", "readonly", "override", "static", "async", "get", "set", "accessor"].includes(
          this.peek().value,
        )
      ) {
        // Don't consume a field literally named "get"/"set" if immediately followed by `:`, `=`, `!`, `?`, `;`
        const nextTok = this.peek(1);
        if (
          (this.peek().value === "get" || this.peek().value === "set") &&
          nextTok.kind === "punct" &&
          [":", "=", "!", "?", ";"].includes(nextTok.value)
        ) {
          break;
        }
        this.next();
      }

      const memberNameTok = this.peek();
      const memberName = this.parsePropertyName();

      // Method declaration inside class: skip cleanly
      if (this.isPunct("(") || this.isPunct("<")) {
        if (this.isPunct("<")) this.skipBalanced("<", ">");
        if (this.isPunct("(")) this.skipBalanced("(", ")");
        if (this.matchPunct(":")) this.skipBalancedExpr(new Set(["{", ";"]));
        if (this.isPunct("{")) this.skipBalanced("{", "}");
        this.matchPunct(";");
        continue;
      }

      this.matchPunct("!");
      this.matchPunct("?");

      let typeFromAnnotation: ScalarFieldType | null = null;
      if (this.matchPunct(":")) {
        typeFromAnnotation = this.parseTypeExprToScalar(new Set(["=", ";", "}"]));
      }

      let typeFromInit: ScalarFieldType | null = null;
      if (this.matchPunct("=")) {
        typeFromInit = this.parseInitExprToScalar();
      }

      this.matchPunct(";");

      if (!fieldDec || fieldDec.kind === "relation") continue;

      if (fieldDec.kind === "crdt") {
        fields.push({
          name: memberName,
          fieldType: "crdt",
          indexed: false,
          lazy: fieldDec.lazy,
          crdtCodec: fieldDec.crdtCodec,
        });
      } else {
        const fieldType: ScalarFieldType =
          fieldDec.explicitType ?? typeFromAnnotation ?? typeFromInit ?? "string";
        const out: FieldSchema = {
          name: memberName,
          fieldType,
          indexed: fieldDec.indexed,
          lazy: fieldDec.lazy,
          ...(fieldDec.fullText ? { fullText: true } : {}),
        };
        if (out.fullText && out.fieldType !== "string") {
          this.fail(memberNameTok, `Field '${memberName}' uses fullText: true which requires a string field`);
        }
        fields.push(out);
      }
    }

    this.expectPunct("}");
    return fields;
  }

  private parseFieldDecoratorArgs(): {
    kind: "field";
    explicitType?: ScalarFieldType;
    indexed: boolean;
    fullText: boolean;
    lazy: boolean;
  } {
    let explicitType: ScalarFieldType | undefined;
    let indexed = false;
    let fullText = false;
    let lazy = false;

    if (!this.matchPunct("(")) return { kind: "field", explicitType, indexed, fullText, lazy };
    if (this.matchPunct(")")) return { kind: "field", explicitType, indexed, fullText, lazy };

    this.expectPunct("{");
    while (!this.isPunct("}")) {
      if (this.peek().kind === "eof") this.fail(this.peek(), "Unterminated @field({ ... }) options");
      const keyTok = this.peek();
      const key = this.parsePropertyName();
      this.expectPunct(":");
      if (key === "type") {
        const valTok = this.peek();
        explicitType = normalizeScalarType(this.parseStringLiteral(), valTok);
      } else if (key === "indexed") {
        indexed = this.parseBooleanLiteral();
      } else if (key === "fullText") {
        fullText = this.parseBooleanLiteral();
      } else if (key === "lazy") {
        lazy = this.parseBooleanLiteral();
      } else if (key === "optional" || key === "default" || key === "enumValues") {
        this.skipBalancedExpr(new Set([",", "}"]));
      } else {
        this.fail(keyTok, `Unknown @field option '${key}'`);
      }
      if (!this.matchPunct(",")) break;
    }
    this.expectPunct("}");
    this.matchPunct(",");
    this.expectPunct(")");
    return { kind: "field", explicitType, indexed, fullText, lazy };
  }

  private parseCrdtFieldDecoratorArgs(): { kind: "crdt"; crdtCodec: CrdtCodecKey; lazy: boolean } {
    this.expectPunct("(");
    const codecTok = this.peek();
    let crdtCodec: CrdtCodecKey;

    if (codecTok.kind === "string") {
      this.next();
      crdtCodec = resolveCrdtCodec(codecTok.value, this.codecAliases, codecTok);
    } else if (codecTok.kind === "ident") {
      this.next();
      if (codecTok.value === "createYjsCodec") {
        if (this.isPunct("(")) this.skipBalanced("(", ")");
        crdtCodec = "yrs";
      } else {
        crdtCodec = resolveCrdtCodec(codecTok.value, this.codecAliases, codecTok);
      }
    } else {
      this.fail(codecTok, "Expected CRDT codec in @crdtField(...)");
    }

    let lazy = false;
    if (this.matchPunct(",") && !this.isPunct(")")) {
      this.expectPunct("{");
      while (!this.isPunct("}")) {
        if (this.peek().kind === "eof") this.fail(this.peek(), "Unterminated @crdtField options");
        const keyTok = this.peek();
        const key = this.parsePropertyName();
        this.expectPunct(":");
        if (key === "lazy") lazy = this.parseBooleanLiteral();
        else this.fail(keyTok, `Unknown @crdtField option '${key}'`);
        if (!this.matchPunct(",")) break;
      }
      this.expectPunct("}");
      this.matchPunct(",");
    }
    this.expectPunct(")");
    return { kind: "crdt", crdtCodec, lazy };
  }

  private parseTypeExprToScalar(stopPuncts: Set<string>): ScalarFieldType | null {
    const start = this.pos;
    this.skipBalancedExpr(stopPuncts);
    const slice = this.tokens.slice(start, this.pos);
    return this.classifyTypeTokens(slice);
  }

  private classifyTypeTokens(slice: Token[]): ScalarFieldType | null {
    if (slice.length === 0) return null;
    // Split top-level union members by `|`
    const parts: Token[][] = [];
    let current: Token[] = [];
    let depth = 0;
    for (const t of slice) {
      if (t.kind === "punct" && (t.value === "(" || t.value === "[" || t.value === "{" || t.value === "<")) depth++;
      else if (t.kind === "punct" && (t.value === ")" || t.value === "]" || t.value === "}" || t.value === ">")) {
        depth = Math.max(0, depth - 1);
      }
      if (depth === 0 && t.kind === "punct" && t.value === "|") {
        if (current.length > 0) parts.push(current);
        current = [];
        continue;
      }
      current.push(t);
    }
    if (current.length > 0) parts.push(current);

    // Filter out null / undefined branches
    const nonNull = parts.filter((p) => !(p.length === 1 && p[0]!.kind === "ident" && (p[0]!.value === "null" || p[0]!.value === "undefined")));
    if (nonNull.length === 0) return "json";

    const kinds = new Set<ScalarFieldType>();
    for (const part of nonNull) {
      const k = this.classifySingleType(part);
      if (k) kinds.add(k);
    }
    if (kinds.size === 1) return [...kinds][0]!;
    if (kinds.size > 1) return "json";
    return null;
  }

  private classifySingleType(part: Token[]): ScalarFieldType | null {
    // Strip leading `readonly` or wrapping parentheses
    let tokens = part;
    while (tokens.length > 0 && tokens[0]!.kind === "ident" && tokens[0]!.value === "readonly") {
      tokens = tokens.slice(1);
    }
    if (tokens.length >= 2 && tokens[0]!.kind === "punct" && tokens[0]!.value === "(" && tokens[tokens.length - 1]!.kind === "punct" && tokens[tokens.length - 1]!.value === ")") {
      return this.classifyTypeTokens(tokens.slice(1, -1));
    }
    if (tokens.length === 0) return null;

    // Array suffix `T[]` or tuple `[...]` or inline object `{ ... }`
    if (tokens.length >= 2 && tokens[tokens.length - 2]!.kind === "punct" && tokens[tokens.length - 2]!.value === "[" && tokens[tokens.length - 1]!.kind === "punct" && tokens[tokens.length - 1]!.value === "]") {
      return "json";
    }
    if (tokens[0]!.kind === "punct" && (tokens[0]!.value === "{" || tokens[0]!.value === "[")) return "json";
    if (tokens[0]!.kind === "string") return "string";
    if (tokens[0]!.kind === "number") return "number";

    if (tokens[0]!.kind === "ident") {
      const name = tokens[0]!.value;
      if (name === "string") return "string";
      if (name === "number" || name === "bigint") return "number";
      if (name === "boolean" || name === "true" || name === "false") return "boolean";
      if (name === "Uint8Array" || name === "ArrayBuffer") return "bytes";
      if (name === "Record" || name === "Array" || name === "ReadonlyArray" || name === "unknown" || name === "any" || name === "object") {
        return "json";
      }
      const aliased = this.typeAliases.get(name);
      if (aliased) return aliased;
    }
    return null;
  }

  private parseInitExprToScalar(): ScalarFieldType | null {
    const start = this.pos;
    let paren = 0;
    let brace = 0;
    let bracket = 0;
    let prevLine = this.peek().line;
    while (this.peek().kind !== "eof") {
      const t = this.peek();
      if (paren === 0 && brace === 0 && bracket === 0) {
        if (t.kind === "punct" && (t.value === ";" || t.value === "}")) break;
        if (t.line > prevLine && (this.isPunct("@") || (t.kind === "ident" && t.value === "accessor"))) break;
      }
      this.next();
      prevLine = t.line;
      if (t.kind === "punct") {
        if (t.value === "(") paren++;
        else if (t.value === ")") paren = Math.max(0, paren - 1);
        else if (t.value === "{") brace++;
        else if (t.value === "}") brace = Math.max(0, brace - 1);
        else if (t.value === "[") bracket++;
        else if (t.value === "]") bracket = Math.max(0, bracket - 1);
      }
    }

    const slice = this.tokens.slice(start, this.pos);
    const first = slice[0];
    if (!first) return null;
    if (first.kind === "string") return "string";
    if (first.kind === "number") return "number";
    if (first.kind === "punct" && (first.value === "-" || first.value === "+") && slice[1]?.kind === "number") return "number";
    if (first.kind === "ident" && (first.value === "true" || first.value === "false")) return "boolean";
    if (first.kind === "ident" && first.value === "new" && slice[1]?.kind === "ident" && (slice[1].value === "Uint8Array" || slice[1].value === "ArrayBuffer")) {
      return "bytes";
    }
    if (first.kind === "ident" && first.value === "Date" && slice[1]?.value === "." && slice[2]?.value === "now") {
      return "number";
    }
    if (first.kind === "punct" && (first.value === "{" || first.value === "[")) return "json";
    if (first.kind === "ident" && first.value === "null") return "json";
    return null;
  }
}

/** Backwards-compatible parser for `defineSchema({ version, models: { ... } })` blocks. */
class DefineSchemaParser extends BaseParser {
  private skipTypeAssertions() {
    while (this.peek().kind === "ident" && (this.peek().value === "as" || this.peek().value === "satisfies")) {
      this.next();
      if (this.peek().kind === "ident") {
        this.next();
        while (this.matchPunct(".")) {
          if (this.peek().kind === "ident") this.next();
        }
      }
      if (this.isPunct("<")) this.skipBalanced("<", ">");
    }
  }

  private skipImports() {
    while (this.peek().kind === "ident" && this.peek().value === "import") {
      this.next();
      while (this.peek().kind !== "eof") {
        const t = this.next();
        if (t.kind === "punct" && t.value === ";") break;
        if (t.kind === "string") {
          this.matchPunct(";");
          break;
        }
      }
    }
  }

  parseDocument(): SchemaDescriptor {
    this.skipImports();
    if (this.matchIdent("export")) {
      if (!this.matchIdent("default")) {
        if (this.matchIdent("const") || this.matchIdent("let") || this.matchIdent("var")) {
          const nameTok = this.next();
          if (nameTok.kind !== "ident") this.fail(nameTok, "Expected variable name after export const");
          if (this.matchPunct(":")) this.skipBalancedExpr(new Set(["="]));
          this.expectPunct("=");
        }
      }
    } else if (this.matchIdent("const") || this.matchIdent("let") || this.matchIdent("var")) {
      const nameTok = this.next();
      if (nameTok.kind !== "ident") this.fail(nameTok, "Expected variable name");
      this.expectPunct("=");
    }

    let rootObj: Record<string, unknown>;
    if (this.matchIdent("defineSchema")) {
      this.expectPunct("(");
      rootObj = this.parseRootObject();
      this.expectPunct(")");
    } else if (this.isPunct("{")) {
      rootObj = this.parseRootObject();
    } else {
      this.fail(this.peek(), "Expected @model(...) class declaration or defineSchema({ ... })");
    }

    this.skipTypeAssertions();
    this.matchPunct(";");
    if (this.peek().kind !== "eof") {
      this.fail(this.peek(), `Unexpected trailing token '${this.peek().value}'`);
    }
    return parseSchema({ models: rootObj.models ?? {} });
  }

  private parseRootObject(): Record<string, unknown> {
    this.expectPunct("{");
    const out: Record<string, unknown> = {};
    while (!this.isPunct("}")) {
      if (this.peek().kind === "eof") this.fail(this.peek(), "Unterminated schema object");
      const keyTok = this.peek();
      const key = this.parsePropertyName();
      this.expectPunct(":");
      if (key === "models") out.models = this.parseModelsMap();
      else if (key === "version" || key === "minClientVersion") {
        const num = this.next();
        if (num.kind !== "number") this.fail(num, `Expected number for '${key}'`);
        out[key] = Number(num.value);
      } else if (key === "commands" || key === "migrations") {
        this.skipBalancedExpr(new Set([",", "}"]));
      } else {
        this.fail(keyTok, `Unknown top-level schema property '${key}'`);
      }
      if (!this.matchPunct(",")) break;
    }
    this.expectPunct("}");
    return out;
  }

  private parseModelsMap(): Record<string, ModelSchema> {
    this.expectPunct("{");
    const models: Record<string, ModelSchema> = {};
    while (!this.isPunct("}")) {
      if (this.peek().kind === "eof") this.fail(this.peek(), "Unterminated models map");
      const modelTok = this.peek();
      const modelName = this.parsePropertyName();
      this.expectPunct(":");
      if (models[modelName]) this.fail(modelTok, `Duplicate model '${modelName}'`);
      models[modelName] = this.parseModelCall(modelName);
      if (!this.matchPunct(",")) break;
    }
    this.expectPunct("}");
    return models;
  }

  private parseModelCall(modelName: string): ModelSchema {
    let wrapped = false;
    if (this.peek().kind === "ident" && this.peek().value === "m") {
      this.next();
      this.expectPunct(".");
      if (!this.matchIdent("model")) this.fail(this.peek(), "Expected m.model(...)");
      this.expectPunct("(");
      wrapped = true;
    } else if (this.matchIdent("model")) {
      this.expectPunct("(");
      wrapped = true;
    }

    this.expectPunct("{");
    let loadStrategy: ModelSchema["loadStrategy"] = "instant";
    const scalarFields: FieldSchema[] = [];
    const crdtFields: FieldSchema[] = [];
    let indexes: Array<{ name: string; fields: string[] }> = [];
    let allowedSyncGroupPrefixes: string[] = [];

    while (!this.isPunct("}")) {
      if (this.peek().kind === "eof") this.fail(this.peek(), `Unterminated model '${modelName}'`);
      const keyTok = this.peek();
      const key = this.parsePropertyName();
      this.expectPunct(":");
      if (key === "loadStrategy") loadStrategy = this.parseStringLiteral() as ModelSchema["loadStrategy"];
      else if (key === "fields") scalarFields.push(...this.parseFieldsMap(false));
      else if (key === "crdt") crdtFields.push(...this.parseFieldsMap(true));
      else if (key === "indexes") indexes = this.parseIndexes();
      else if (key === "allowedSyncGroupPrefixes") allowedSyncGroupPrefixes = this.parseStringArray();
      else if (key === "relations" || key === "syncGroups") this.skipBalancedExpr(new Set([",", "}"]));
      else this.fail(keyTok, `Unknown property '${key}' on model '${modelName}'`);
      if (!this.matchPunct(",")) break;
    }
    this.expectPunct("}");
    if (wrapped) {
      this.matchPunct(",");
      this.expectPunct(")");
    }

    return {
      name: modelName,
      loadStrategy,
      fields: [...scalarFields, ...crdtFields],
      indexes,
      allowedSyncGroupPrefixes,
    };
  }

  private parseFieldsMap(expectCrdt: boolean): FieldSchema[] {
    this.expectPunct("{");
    const fields: FieldSchema[] = [];
    while (!this.isPunct("}")) {
      if (this.peek().kind === "eof") this.fail(this.peek(), "Unterminated fields block");
      const name = this.parsePropertyName();
      this.expectPunct(":");
      fields.push(this.parseFieldBuilder(name, expectCrdt));
      if (!this.matchPunct(",")) break;
    }
    this.expectPunct("}");
    return fields;
  }

  private parseFieldBuilder(name: string, expectCrdt: boolean): FieldSchema {
    if (this.matchIdent("f")) this.expectPunct(".");
    const fnTok = this.next();
    if (fnTok.kind !== "ident") this.fail(fnTok, `Expected field builder (f.string(), f.number(), ...) for '${name}'`);
    this.expectPunct("(");

    let fieldType: FieldSchema["fieldType"];
    let crdtCodec: FieldSchema["crdtCodec"];
    let indexed = false;
    let lazy = false;
    let fullText = false;

    if (fnTok.value === "crdt" || fnTok.value === "yjs") {
      fieldType = "crdt";
      if (fnTok.value === "yjs") {
        crdtCodec = "yrs";
      } else {
        const codecTok = this.peek();
        crdtCodec = resolveCrdtCodec(this.parseStringLiteral(), new Map(), codecTok);
      }
      if (this.matchPunct(",") && !this.isPunct(")")) {
        this.expectPunct("{");
        while (!this.isPunct("}")) {
          const optKey = this.parsePropertyName();
          this.expectPunct(":");
          if (optKey === "lazy") lazy = this.parseBooleanLiteral();
          else this.skipBalancedExpr(new Set([",", "}"]));
          if (!this.matchPunct(",")) break;
        }
        this.expectPunct("}");
      }
      this.expectPunct(")");
    } else if (fnTok.value === "string" || fnTok.value === "enum" || fnTok.value === "ref") {
      fieldType = "string";
      if (fnTok.value === "ref") indexed = true;
      this.skipBalancedExpr(new Set([")"]));
      this.expectPunct(")");
    } else if (fnTok.value === "number" || fnTok.value === "int" || fnTok.value === "float") {
      fieldType = "number";
      this.skipBalancedExpr(new Set([")"]));
      this.expectPunct(")");
    } else if (fnTok.value === "boolean" || fnTok.value === "bool") {
      fieldType = "boolean";
      this.skipBalancedExpr(new Set([")"]));
      this.expectPunct(")");
    } else if (fnTok.value === "bytes") {
      fieldType = "bytes";
      this.skipBalancedExpr(new Set([")"]));
      this.expectPunct(")");
    } else if (fnTok.value === "json") {
      fieldType = "json";
      this.skipBalancedExpr(new Set([")"]));
      this.expectPunct(")");
    } else {
      this.fail(fnTok, `Unknown field builder 'f.${fnTok.value}()'`);
    }

    while (this.matchPunct(".")) {
      const modTok = this.next();
      if (modTok.kind !== "ident") this.fail(modTok, "Expected modifier name after '.'");
      this.expectPunct("(");
      this.skipBalancedExpr(new Set([")"]));
      this.expectPunct(")");
      if (modTok.value === "indexed") indexed = true;
      else if (modTok.value === "fullText") fullText = true;
      else if (modTok.value === "lazy") lazy = true;
      else if (modTok.value !== "optional" && modTok.value !== "default") {
        this.fail(modTok, `Unknown field modifier '.${modTok.value}()'`);
      }
    }

    if (expectCrdt && fieldType !== "crdt") {
      this.fail(fnTok, `Field '${name}' in crdt block must use f.crdt(...)`);
    }

    return {
      name,
      fieldType,
      indexed,
      lazy,
      ...(fullText ? { fullText: true } : {}),
      ...(crdtCodec ? { crdtCodec } : {}),
    };
  }
}

/**
 * Parses Syncbase TypeScript schema source (`@model` / `@field` / `@crdtField` classes,
 * or `defineSchema(...)` as fallback) into a validated SchemaDescriptor.
 */
export function parseSchemaTs(source: string): SchemaDescriptor {
  const tokens = tokenize(source);
  const usesClassSyntax = tokens.some(
    (t, idx) =>
      (t.kind === "punct" && t.value === "@" && tokens[idx + 1]?.kind === "ident") ||
      (t.kind === "ident" && t.value === "class"),
  );
  const usesDefineSchema = tokens.some((t) => t.kind === "ident" && t.value === "defineSchema");
  if (!usesClassSyntax && (usesDefineSchema || (tokens[0]?.kind === "punct" && tokens[0].value === "{"))) {
    return new DefineSchemaParser(tokens).parseDocument();
  }
  return new ClassSchemaParser(tokens).parseDocument();
}
