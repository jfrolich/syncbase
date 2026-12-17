import * as stylex from "@stylexjs/stylex";
import { Check, Copy } from "lucide-react";
import { type ComponentProps, useEffect, useMemo, useRef, useState } from "react";
import { Button } from "./button.tsx";
import { Badge } from "./feedback.tsx";
import { type HighlightKind, tokenizeCode } from "./highlight.ts";
import { type WithXStyle, cssLength } from "./sx.ts";
import { color, font, motion, radius, shadow, text } from "./tokens.stylex.ts";

const DARK = "@media (prefers-color-scheme: dark)";

function HighlightedCode({ code, language, wrap }: { code: string; language?: string; wrap?: boolean }) {
  const tokens = useMemo(() => tokenizeCode(code, language), [code, language]);
  return (
    <code {...stylex.props(styles.code, wrap && styles.codeWrap)}>
      {tokens.map((tok, i) =>
        tok.kind === "plain" ? (
          tok.text
        ) : (
          <span key={i} {...stylex.props(tokenStyles[tok.kind])}>
            {tok.text}
          </span>
        ),
      )}
    </code>
  );
}

export interface CodeBlockProps extends Omit<ComponentProps<"div">, "className" | "style" | "children">, WithXStyle {
  code: string;
  language?: string;
  lineNumbers?: boolean;
  wrap?: boolean;
  maxHeight?: number | string;
}

export function CodeBlock({
  code,
  language,
  lineNumbers,
  wrap = false,
  maxHeight = 360,
  xstyle,
  ...rest
}: CodeBlockProps) {
  const [feedback, setFeedback] = useState<"Copied" | "Copy failed" | null>(null);
  useEffect(() => {
    if (!feedback) return;
    const timer = setTimeout(() => setFeedback(null), 1800);
    return () => clearTimeout(timer);
  }, [feedback]);

  async function copy() {
    try {
      await navigator.clipboard.writeText(code);
      setFeedback("Copied");
    } catch {
      setFeedback("Copy failed");
    }
  }

  return (
    <div {...rest} {...stylex.props(styles.block, xstyle)}>
      <div {...stylex.props(styles.toolbar)}>
        {language && <Badge mono>{language}</Badge>}
        <span role="status" {...stylex.props(styles.status)}>
          {feedback}
        </span>
        <Button size="sm" variant="ghost" iconOnly aria-label="Copy code" onClick={copy}>
          {feedback === "Copied" ? <Check size={14} /> : <Copy size={14} />}
        </Button>
      </div>
      <pre tabIndex={0} {...stylex.props(styles.pre, wrap && styles.preWrap, dynamic.height(cssLength(maxHeight)))}>
        {lineNumbers && (
          <span aria-hidden {...stylex.props(styles.numbers)}>
            {code
              .split("\n")
              .map((_, i) => i + 1)
              .join("\n")}
          </span>
        )}
        <HighlightedCode code={code} language={language} wrap={wrap} />
      </pre>
    </div>
  );
}

export interface CodeEditorProps
  extends Omit<ComponentProps<"textarea">, "className" | "style" | "value" | "onChange">, WithXStyle {
  value: string;
  onValueChange: (value: string) => void;
  language?: string;
  minHeight?: number | string;
}

/** Live syntax-highlighted code editor built from a synchronized transparent textarea over highlighted code. */
export function CodeEditor({
  value,
  onValueChange,
  language = "ts",
  rows = 12,
  minHeight,
  placeholder,
  xstyle,
  ...rest
}: CodeEditorProps) {
  const preRef = useRef<HTMLPreElement>(null);
  const [focused, setFocused] = useState(false);

  const height = minHeight ?? Math.max(112, rows * 21 + 20);
  const displayValue = value.endsWith("\n") ? `${value} ` : value;

  return (
    <div {...stylex.props(styles.editorWrap, focused && styles.editorFocused, dynamic.minHeight(cssLength(height)), xstyle)}>
      <pre ref={preRef} aria-hidden {...stylex.props(styles.editorLayer, styles.editorPre)}>
        {value ? (
          <HighlightedCode code={displayValue} language={language} />
        ) : (
          <span {...stylex.props(styles.editorPlaceholder)}>{placeholder ?? ""}</span>
        )}
      </pre>
      <textarea
        {...rest}
        rows={rows}
        value={value}
        placeholder=""
        spellCheck={false}
        autoCapitalize="off"
        autoCorrect="off"
        onFocus={(e) => {
          setFocused(true);
          rest.onFocus?.(e);
        }}
        onBlur={(e) => {
          setFocused(false);
          rest.onBlur?.(e);
        }}
        onScroll={(e) => {
          if (preRef.current) {
            preRef.current.scrollTop = e.currentTarget.scrollTop;
            preRef.current.scrollLeft = e.currentTarget.scrollLeft;
          }
          rest.onScroll?.(e);
        }}
        onKeyDown={(e) => {
          if (e.key === "Tab" && !e.shiftKey) {
            e.preventDefault();
            const el = e.currentTarget;
            const start = el.selectionStart;
            const end = el.selectionEnd;
            const next = `${value.slice(0, start)}  ${value.slice(end)}`;
            onValueChange(next);
            requestAnimationFrame(() => {
              el.selectionStart = el.selectionEnd = start + 2;
            });
          }
          rest.onKeyDown?.(e);
        }}
        onChange={(e) => onValueChange(e.currentTarget.value)}
        {...stylex.props(styles.editorLayer, styles.editorInput)}
      />
    </div>
  );
}

const dynamic = stylex.create({
  height: (maxHeight: string) => ({ maxHeight }),
  minHeight: (minHeight: string) => ({ minHeight }),
});

const tokenStyles = stylex.create<Record<Exclude<HighlightKind, "plain">, Record<string, unknown>>>({
  keyword: { color: { default: "#8b35a8", [DARK]: "#d490eb" }, fontWeight: 500 },
  type: { color: { default: "#0e6b78", [DARK]: "#64d2e0" } },
  string: { color: { default: "#1c7a49", [DARK]: "#6dd69f" } },
  number: { color: { default: "#c44b0c", [DARK]: "#ff9561" } },
  property: { color: { default: "#22559c", [DARK]: "#7eb6ff" } },
  function: { color: { default: "#a64d00", [DARK]: "#f5b864" } },
  comment: { color: { default: "#8a867f", [DARK]: "#75716a" }, fontStyle: "italic" },
  punctuation: { color: { default: "#73706a", [DARK]: "#8f8b85" } },
});

const styles = stylex.create({
  block: {
    minWidth: 0,
    backgroundColor: color.sunken,
    borderWidth: 1,
    borderStyle: "solid",
    borderColor: color.border,
    borderRadius: radius.lg,
    color: color.textSecondary,
    fontSize: text.sm,
  },
  toolbar: { display: "flex", alignItems: "center", gap: 6, padding: "6px 8px 0 12px" },
  status: { marginLeft: "auto", color: color.textMuted, fontSize: text.xs, fontFamily: font.sans },
  pre: {
    display: "flex",
    margin: 0,
    padding: "8px 12px 12px",
    overflow: "auto",
    fontFamily: font.mono,
    fontVariantNumeric: "tabular-nums",
    lineHeight: 1.65,
    tabSize: 2,
    outlineColor: color.borderFocus,
    outlineOffset: -2,
  },
  preWrap: { whiteSpace: "pre-wrap", overflowWrap: "anywhere" },
  numbers: { userSelect: "none", textAlign: "right", color: color.textMuted, marginRight: 16, flexShrink: 0 },
  code: { fontFamily: font.mono },
  codeWrap: { minWidth: 0, whiteSpace: "pre-wrap", overflowWrap: "anywhere" },
  editorWrap: {
    position: "relative",
    width: "100%",
    minWidth: 0,
    borderRadius: radius.md,
    backgroundColor: color.raised,
    boxShadow: shadow.inset,
    overflow: "hidden",
    transitionProperty: "box-shadow",
    transitionDuration: motion.fast,
  },
  editorFocused: {
    boxShadow: `0 0 0 1px ${color.borderFocus}, 0 0 0 3px ${color.accentSoft}, inset 0 1px 2px rgba(20, 18, 15, 0.05)`,
  },
  editorLayer: {
    margin: 0,
    padding: "10px 12px",
    fontFamily: font.mono,
    fontSize: text.sm,
    lineHeight: 1.6,
    letterSpacing: 0,
    tabSize: 2,
    whiteSpace: "pre",
    overflowWrap: "normal",
    wordBreak: "normal",
    fontVariantNumeric: "tabular-nums",
    boxSizing: "border-box",
  },
  editorPre: {
    position: "absolute",
    inset: 0,
    overflow: "hidden",
    pointerEvents: "none",
    color: color.text,
  },
  editorPlaceholder: {
    color: color.textFaint,
  },
  editorInput: {
    position: "relative",
    display: "block",
    width: "100%",
    height: "100%",
    minHeight: "inherit",
    borderWidth: 0,
    borderStyle: "none",
    backgroundColor: "transparent",
    color: "transparent",
    WebkitTextFillColor: "transparent",
    caretColor: color.text,
    outline: "none",
    resize: "vertical",
    overflow: "auto",
  },
});
