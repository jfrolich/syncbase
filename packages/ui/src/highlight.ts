export type HighlightKind =
  | "plain"
  | "keyword"
  | "type"
  | "string"
  | "number"
  | "comment"
  | "property"
  | "function"
  | "punctuation";

export interface HighlightToken {
  kind: HighlightKind;
  text: string;
}

type Lang = "ts" | "json" | "shell" | "md" | "plain";

export function detectLanguage(hint?: string): Lang {
  if (!hint) return "plain";
  const lower = hint.toLowerCase();
  if (/(typescript|\bts\b|javascript|\bjs\b|tsx|jsx)/.test(lower)) return "ts";
  if (/\bjson\b/.test(lower)) return "json";
  if (/(curl|\bsh\b|bash|shell|\bcli\b|zsh)/.test(lower)) return "shell";
  if (/(markdown|\bmd\b)/.test(lower)) return "md";
  return "plain";
}

const TS_KEYWORDS = new Set([
  "import", "export", "default", "from", "const", "let", "var", "function", "return",
  "async", "await", "if", "else", "for", "of", "in", "while", "switch", "case", "break",
  "continue", "try", "catch", "finally", "throw", "new", "typeof", "keyof", "as",
  "satisfies", "extends", "implements", "interface", "type", "enum", "class", "accessor",
  "readonly", "public", "private", "protected", "true", "false", "null", "undefined", "void",
]);

const TS_TYPES = new Set([
  "string", "number", "boolean", "unknown", "any", "never", "object", "symbol", "bigint",
  "Uint8Array", "ArrayBuffer", "Record", "Partial", "Required", "Pick", "Omit", "Promise",
  "Map", "Set", "Date", "Error", "Response", "Request", "Headers",
]);

function push(out: HighlightToken[], kind: HighlightKind, text: string) {
  if (!text) return;
  const last = out[out.length - 1];
  if (last && last.kind === kind) last.text += text;
  else out.push({ kind, text });
}

function tokenizeJson(code: string): HighlightToken[] {
  const out: HighlightToken[] = [];
  let i = 0;
  const len = code.length;
  while (i < len) {
    const ch = code[i]!;
    if (/\s/.test(ch)) {
      let j = i + 1;
      while (j < len && /\s/.test(code[j]!)) j++;
      push(out, "plain", code.slice(i, j));
      i = j;
      continue;
    }
    if (ch === '"') {
      let j = i + 1;
      while (j < len) {
        if (code[j] === "\\") {
          j += 2;
          continue;
        }
        if (code[j] === '"') {
          j++;
          break;
        }
        j++;
      }
      let k = j;
      while (k < len && (code[k] === " " || code[k] === "\t")) k++;
      push(out, code[k] === ":" ? "property" : "string", code.slice(i, j));
      i = j;
      continue;
    }
    if (ch === "-" || (ch >= "0" && ch <= "9")) {
      const m = code.slice(i).match(/^-?(?:0|[1-9]\d*)(?:\.\d+)?(?:[eE][+-]?\d+)?/);
      if (m) {
        push(out, "number", m[0]);
        i += m[0].length;
        continue;
      }
    }
    if (code.startsWith("true", i) || code.startsWith("false", i) || code.startsWith("null", i)) {
      const word = code.startsWith("true", i) ? "true" : code.startsWith("false", i) ? "false" : "null";
      if (!/[A-Za-z0-9_$]/.test(code[i + word.length] ?? "")) {
        push(out, "keyword", word);
        i += word.length;
        continue;
      }
    }
    if ("{}[]:,".includes(ch)) {
      push(out, "punctuation", ch);
      i++;
      continue;
    }
    push(out, "plain", ch);
    i++;
  }
  return out;
}

function tokenizeTs(code: string): HighlightToken[] {
  const out: HighlightToken[] = [];
  let i = 0;
  const len = code.length;
  while (i < len) {
    const ch = code[i]!;
    if (/\s/.test(ch)) {
      let j = i + 1;
      while (j < len && /\s/.test(code[j]!)) j++;
      push(out, "plain", code.slice(i, j));
      i = j;
      continue;
    }
    if (ch === "/" && code[i + 1] === "/") {
      let j = i + 2;
      while (j < len && code[j] !== "\n") j++;
      push(out, "comment", code.slice(i, j));
      i = j;
      continue;
    }
    if (ch === "/" && code[i + 1] === "*") {
      let j = i + 2;
      while (j < len && !(code[j] === "*" && code[j + 1] === "/")) j++;
      if (j < len) j += 2;
      push(out, "comment", code.slice(i, j));
      i = j;
      continue;
    }
    if (ch === '"' || ch === "'" || ch === "`") {
      let j = i + 1;
      while (j < len) {
        if (code[j] === "\\") {
          j += 2;
          continue;
        }
        if (code[j] === ch) {
          j++;
          break;
        }
        j++;
      }
      push(out, "string", code.slice(i, j));
      i = j;
      continue;
    }
    if ((ch >= "0" && ch <= "9") || (ch === "-" && code[i + 1] && code[i + 1]! >= "0" && code[i + 1]! <= "9")) {
      const m = code.slice(i).match(/^-?(?:0x[0-9a-fA-F_]+|\d[\d_]*(?:\.[\d_]+)?(?:[eE][+-]?\d+)?)/);
      if (m) {
        push(out, "number", m[0]);
        i += m[0].length;
        continue;
      }
    }
    if (ch === "@" && /[A-Za-z_$]/.test(code[i + 1] ?? "")) {
      let j = i + 2;
      while (j < len && /[A-Za-z0-9_$]/.test(code[j]!)) j++;
      push(out, "function", code.slice(i, j));
      i = j;
      continue;
    }
    if (/[A-Za-z_$]/.test(ch)) {
      let j = i + 1;
      while (j < len && /[A-Za-z0-9_$]/.test(code[j]!)) j++;
      const word = code.slice(i, j);
      let k = j;
      while (k < len && (code[k] === " " || code[k] === "\t")) k++;
      const next = code[k];
      if (TS_KEYWORDS.has(word)) {
        push(out, "keyword", word);
      } else if (TS_TYPES.has(word) || (/^[A-Z][A-Za-z0-9_]*$/.test(word) && next !== ":")) {
        push(out, "type", word);
      } else if (next === "(") {
        push(out, "function", word);
      } else if (next === ":" && code[k + 1] !== ":") {
        push(out, "property", word);
      } else {
        push(out, "plain", word);
      }
      i = j;
      continue;
    }
    if ("{}[]().,:;+-=<>!&|?*/".includes(ch)) {
      push(out, "punctuation", ch);
      i++;
      continue;
    }
    push(out, "plain", ch);
    i++;
  }
  return out;
}

function tokenizeShell(code: string): HighlightToken[] {
  const out: HighlightToken[] = [];
  let i = 0;
  const len = code.length;
  let lineStart = true;
  while (i < len) {
    const ch = code[i]!;
    if (ch === "\n") {
      push(out, "plain", ch);
      lineStart = true;
      i++;
      continue;
    }
    if (ch === " " || ch === "\t" || ch === "\r") {
      push(out, "plain", ch);
      i++;
      continue;
    }
    if (ch === "#") {
      let j = i + 1;
      while (j < len && code[j] !== "\n") j++;
      push(out, "comment", code.slice(i, j));
      lineStart = false;
      i = j;
      continue;
    }
    if (ch === "'" || ch === '"') {
      let j = i + 1;
      while (j < len) {
        if (ch === '"' && code[j] === "\\") {
          j += 2;
          continue;
        }
        if (code[j] === ch) {
          j++;
          break;
        }
        j++;
      }
      push(out, "string", code.slice(i, j));
      lineStart = false;
      i = j;
      continue;
    }
    if (ch === "$") {
      const m = code.slice(i).match(/^\$(?:\{[A-Za-z0-9_]+\}|[A-Za-z_][A-Za-z0-9_]*)/);
      if (m) {
        push(out, "property", m[0]);
        lineStart = false;
        i += m[0].length;
        continue;
      }
    }
    if (ch === "-" && /[A-Za-z-]/.test(code[i + 1] ?? "")) {
      let j = i + 1;
      while (j < len && /[A-Za-z0-9_-]/.test(code[j]!)) j++;
      push(out, "keyword", code.slice(i, j));
      lineStart = false;
      i = j;
      continue;
    }
    if (ch === "\\" && code[i + 1] === "\n") {
      push(out, "punctuation", "\\");
      i++;
      continue;
    }
    let j = i + 1;
    while (j < len && !/[\s'"\\]/.test(code[j]!)) j++;
    const word = code.slice(i, j);
    if (lineStart) push(out, "function", word);
    else if (/^https?:\/\/|^wss?:\/\//.test(word)) push(out, "type", word);
    else push(out, "plain", word);
    lineStart = false;
    i = j;
  }
  return out;
}

function tokenizeMarkdown(code: string): HighlightToken[] {
  const out: HighlightToken[] = [];
  const lines = code.split("\n");
  lines.forEach((line, idx) => {
    if (/^#{1,6}\s/.test(line)) {
      push(out, "keyword", line);
    } else if (line.includes("`")) {
      const parts = line.split(/(`[^`]*`)/g);
      for (const p of parts) {
        if (p.startsWith("`") && p.endsWith("`")) push(out, "string", p);
        else push(out, "plain", p);
      }
    } else {
      push(out, "plain", line);
    }
    if (idx < lines.length - 1) push(out, "plain", "\n");
  });
  return out;
}

export function tokenizeCode(code: string, language?: string): HighlightToken[] {
  let lang = detectLanguage(language);
  if (lang === "plain") {
    const trimmed = code.trimStart();
    if ((trimmed.startsWith("{") || trimmed.startsWith("[")) && trimmed.includes('":')) {
      lang = "json";
    }
  }
  switch (lang) {
    case "ts":
      return tokenizeTs(code);
    case "json":
      return tokenizeJson(code);
    case "shell":
      return tokenizeShell(code);
    case "md":
      return tokenizeMarkdown(code);
    default:
      return [{ kind: "plain", text: code }];
  }
}
