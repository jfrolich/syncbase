const whole = new Intl.NumberFormat("en-US", { maximumFractionDigits: 0 });

/** `480,000` (cells: the header names the currency). */
export const amount = (n: number) => (n < 0 ? `−${whole.format(-n)}` : whole.format(n));

/** `$480,000`. */
export const money = (n: number) => (n < 0 ? `−$${whole.format(-n)}` : `$${whole.format(n)}`);

/** `$3.42M`, `$871.4K`. */
export function compact(n: number): string {
  const a = Math.abs(n);
  const sign = n < 0 ? "−" : "";
  if (a >= 1_000_000) return `${sign}$${(a / 1_000_000).toFixed(2)}M`;
  if (a >= 10_000) return `${sign}$${(a / 1_000).toFixed(1)}K`;
  return `${sign}$${whole.format(a)}`;
}

/** `+$42,500`, `−$18,135`. */
export const signedMoney = (n: number) => `${n > 0 ? "+" : n < 0 ? "−" : "±"}$${whole.format(Math.abs(n))}`;

/** What typing into a quarter cell means. */
export type AmountEdit =
  | { kind: "set"; value: number }
  | { kind: "delta"; delta: number }
  | { kind: "percent"; percent: number };

/**
 * `48000`, `48k`, `$1.2m` set the cell; `+5k` and `-2000` add to it (an `adjustQuarter` command);
 * `+10%`, `-15%` or `10%` scale it (a `scaleRow` command). Commands compose with other people's edits.
 */
export function parseAmount(raw: string): AmountEdit | null {
  const s = raw.trim().replace(/[$,\s_]/g, "").replace(/[−–]/g, "-").toLowerCase();
  const m = /^([+-])?(\d*\.?\d+)(k|m|%)?$/.exec(s);
  if (!m) return null;
  const [, sign, digits, suffix] = m;
  const n = Number(digits) * (suffix === "k" ? 1_000 : suffix === "m" ? 1_000_000 : 1);
  if (suffix === "%") return { kind: "percent", percent: sign === "-" ? -n : n };
  if (sign) return { kind: "delta", delta: Math.round(sign === "-" ? -n : n) };
  return { kind: "set", value: Math.round(n) };
}

export function timeAgo(ts: number): string {
  const s = Math.max(1, Math.round((Date.now() - ts) / 1000));
  if (s < 60) return "just now";
  const m = Math.round(s / 60);
  if (m < 60) return `${m}m ago`;
  const h = Math.round(m / 60);
  if (h < 24) return `${h}h ago`;
  return `${Math.round(h / 24)}d ago`;
}
