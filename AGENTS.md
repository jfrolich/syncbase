# Repository Guidance

## Keep Documentation in Sync

- Any change to public API, behavior, wire protocol or limits must update `website/content/docs.md` in the same change, plus `website/content/architecture.md` and `README.md` where relevant. Keep the website's HTML pages and Markdown twins consistent when both describe the changed behavior.

## The Engine

- The engine is written in Blood (`blood/`): it is `@syncbase/wasm`, the server and the library behind Swift and Kotlin.
- Check a change to it with `bun run test:blood`, which runs its tests and compares it on random work with the version that the branch started from. Both must give the same answers, except where your change means to differ: check that nothing else does. Narrow it while you iterate, e.g. `bun run test:blood engine --seeds 50`.
- After a change in `blood/core`, `blood/yjs` or `blood/wasm*`, run `scripts/build-wasm.sh` and commit `packages/wasm/pkg`.
- `blood/README.md` says how to install, build and test it, and lists its known limits.

## Ordering in Apps and Examples

- Order user-sorted lists with fractional indexes, never integer positions: an indexed string field set from `fractionalKeyBetween(prevKey, nextKey)` (`@syncbase/client`), or a `FractionalOrderCrdtCodec` field for a small set ordered by one parent. See "Ordering lists" in `website/content/docs.md`.

## Critical-Path Test Budget (< 10s)

- Every critical-path check MUST finish in single-digit seconds (< 10s): `bun run test` and `bun run typecheck`.
- After adding or modifying tests, run the affected critical-path command and check its wall-clock time. If your change pushes `bun run test` to 10s or above, trim fixture sizes, replace real sleeps, or move randomized/exhaustive cases out of the critical path before finishing.
- During iteration, target single files with `bun run test <path>`, then run the full critical-path suite to confirm the budget still holds.

## Separating Fuzzing, Simulation, and Formal Verification

- Keep property-based tests (`fast-check`), fuzz loops, randomized network/fault/chaos simulations, exhaustive crash-matrix sweeps, scale/soak tests, and formal model checks out of the critical path; run them explicitly when changing the subsystems they cover or when asked.
- TypeScript: put fuzz, property-based, simulation, and exhaustive suites in `*.fuzz.ts` (or `*.fuzz.tsx`) so default `*.test.{ts,tsx}` discovery skips them while `bun run typecheck` still checks them. Keep deterministic unit and regression tests in `*.test.ts`.
- Formal specifications (`specs/syncbase.qnt` and `*.formal.ts` conformance suites): keep Quint verification outside `bun run test`.

## Explicit Verification Commands

- Critical path (default agent loop): `bun run test`, `bun run typecheck`.
- TypeScript fuzz/property/simulation suites: `bun run test:fuzz:ts` (pass substring filters to narrow, e.g. `bun run test:fuzz:ts row-codec network-sim`).
- The engine: `bun run test:blood` (parts `check fuzz engine yjs server ffi`, `--seeds N`, `--fuzz SECONDS`, `--base COMMIT`).
- Quint formal verification: `bun run test:formal` (override sample depth with `QUINT_MAX_SAMPLES` / `QUINT_MAX_STEPS`).
- Full suite (critical path + fuzz + formal): `bun run test:all`.

## Keeping New Critical-Path Tests Fast

- Configure short test overrides for retry, reconnect, debounce, or lease intervals (e.g. `reconnectBaseDelayMs`, `retryBaseDelayMs`, `delayMs`, `SYNCBASE_LEASE_RENEW_MS`) or expire timestamps directly in the test store instead of sleeping on production timeouts.
- Reuse immutable read-only fixtures across tests in a file when setup takes more than ~20ms.
- Test CLI parsing, output, and non-signal paths in-process via `runCli(...)`; spawn child processes only when testing OS signals or process exit behavior.
- In `packages/node` cluster tests, keep WAL-mode-agnostic tests on the default `follower` mode and run both `follower` and `epoch` only for behaviors that differ by WAL mode.
