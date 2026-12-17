import * as stylex from "@stylexjs/stylex";
import { color } from "./tokens.stylex.ts";

export type WorkflowState = "triage" | "backlog" | "todo" | "progress" | "review" | "done" | "canceled";

const stateColor = stylex.create({
  triage: { color: color.warning },
  backlog: { color: color.stateBacklog },
  todo: { color: color.stateTodo },
  progress: { color: color.stateProgress },
  review: { color: color.stateReview },
  done: { color: color.stateDone },
  canceled: { color: color.stateCanceled },
});

const styles = stylex.create({
  icon: { flexShrink: 0, display: "block" },
});

/** Linear-style workflow state glyph: dashed ring, ring, partial pie, check, cross. */
export function StatusIcon({ state, size = 14 }: { state: WorkflowState; size?: number }) {
  const r = 5.25;
  const c = 2 * Math.PI * r;
  const ring = <circle cx="7" cy="7" r="6" fill="none" stroke="currentColor" strokeWidth="1.5" />;
  let body: React.ReactNode;
  switch (state) {
    case "backlog":
    case "triage":
      body = (
        <circle
          cx="7"
          cy="7"
          r="6"
          fill="none"
          stroke="currentColor"
          strokeWidth="1.5"
          strokeDasharray="1.4 1.75"
        />
      );
      break;
    case "todo":
      body = ring;
      break;
    case "progress":
    case "review": {
      const fraction = state === "progress" ? 0.5 : 0.75;
      body = (
        <>
          {ring}
          <circle
            cx="7"
            cy="7"
            r={r / 2}
            fill="none"
            stroke="currentColor"
            strokeWidth={r}
            strokeDasharray={`${(c / 2) * fraction} ${c}`}
            transform="rotate(-90 7 7)"
          />
        </>
      );
      break;
    }
    case "done":
      body = (
        <>
          <circle cx="7" cy="7" r="6.75" fill="currentColor" />
          <path
            d="M4.4 7.2 6.2 9l3.5-3.7"
            fill="none"
            stroke="var(--sb-icon-contrast, #fff)"
            strokeWidth="1.5"
            strokeLinecap="round"
            strokeLinejoin="round"
          />
        </>
      );
      break;
    case "canceled":
      body = (
        <>
          <circle cx="7" cy="7" r="6.75" fill="currentColor" />
          <path
            d="M5 5l4 4M9 5 5 9"
            fill="none"
            stroke="var(--sb-icon-contrast, #fff)"
            strokeWidth="1.5"
            strokeLinecap="round"
          />
        </>
      );
      break;
  }
  return (
    <svg
      width={size}
      height={size}
      viewBox="0 0 14 14"
      aria-hidden
      {...stylex.props(styles.icon, stateColor[state])}
    >
      {body}
    </svg>
  );
}

const prio = stylex.create({
  bars: { color: color.textMuted },
  urgent: { color: color.warning },
  none: { color: color.textFaint },
});

/** Linear priority glyph: 0 none, 1 urgent, 2 high, 3 medium, 4 low. */
export function PriorityIcon({ priority, size = 14 }: { priority: 0 | 1 | 2 | 3 | 4; size?: number }) {
  if (priority === 0) {
    return (
      <svg width={size} height={size} viewBox="0 0 14 14" aria-hidden {...stylex.props(styles.icon, prio.none)}>
        <rect x="2" y="6.25" width="2.5" height="1.5" rx="0.6" fill="currentColor" />
        <rect x="5.75" y="6.25" width="2.5" height="1.5" rx="0.6" fill="currentColor" />
        <rect x="9.5" y="6.25" width="2.5" height="1.5" rx="0.6" fill="currentColor" />
      </svg>
    );
  }
  if (priority === 1) {
    return (
      <svg width={size} height={size} viewBox="0 0 14 14" aria-hidden {...stylex.props(styles.icon, prio.urgent)}>
        <rect x="1" y="1" width="12" height="12" rx="3" fill="currentColor" />
        <path d="M7 3.8v3.7" stroke="var(--sb-icon-contrast, #fff)" strokeWidth="1.6" strokeLinecap="round" />
        <circle cx="7" cy="9.9" r="0.95" fill="var(--sb-icon-contrast, #fff)" />
      </svg>
    );
  }
  const filled = priority === 2 ? 3 : priority === 3 ? 2 : 1;
  return (
    <svg width={size} height={size} viewBox="0 0 14 14" aria-hidden {...stylex.props(styles.icon, prio.bars)}>
      {[0, 1, 2].map((i) => (
        <rect
          key={i}
          x={1.5 + i * 4}
          y={9 - i * 3}
          width="3"
          height={3.5 + i * 3}
          rx="0.8"
          fill="currentColor"
          opacity={i < filled ? 1 : 0.28}
        />
      ))}
    </svg>
  );
}

/** Syncbase mark: two offset arcs meeting, a nod to a converging sync. */
export function SyncbaseMark({ size = 18 }: { size?: number }) {
  return (
    <svg width={size} height={size} viewBox="0 0 18 18" aria-hidden {...stylex.props(styles.icon)}>
      <rect width="18" height="18" rx="5" fill={color.accent} />
      <path
        d="M5.2 10.4a3.9 3.9 0 0 1 6.9-3.6M12.8 7.6a3.9 3.9 0 0 1-6.9 3.6"
        fill="none"
        stroke="#fff"
        strokeWidth="1.6"
        strokeLinecap="round"
      />
      <circle cx="12.4" cy="6.4" r="1.1" fill="#fff" />
      <circle cx="5.6" cy="11.6" r="1.1" fill="#fff" />
    </svg>
  );
}
