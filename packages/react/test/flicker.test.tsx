/**
 * The React rules of RFC 0004 section 10.4, end to end on a store whose engine host runs
 * in process: every test records the DOM after each React commit (a `Profiler` around the
 * app) and asserts the exact sequence of committed screens. No screen may be empty between
 * two results, show the Suspense fallback after the first paint, or show an older query's
 * result after a newer one.
 *
 * The host's messages to the tab pass a gate (`gatedHost`), so a test decides when the host's
 * answer lands, and can land a server batch in the middle of a transition.
 */
import { afterEach, beforeEach, describe, expect, test } from "bun:test";
import { Profiler, Suspense, act, startTransition, useDeferredValue, useState } from "react";
import { createRoot } from "react-dom/client";
import {
  type InMemoryServerBackend,
  InMemorySyncHub,
  Model,
  type RustWasmModule,
  belongsTo,
  type ServerBatch,
  type SharedPortLike,
  SyncedStore,
  type SyncbaseHostConnection,
  createInProcessHost,
  field,
  model,
} from "@syncbase/client";
import { loadSyncbaseWasm } from "../../wasm/src/index.ts";
import {
  QUERY_PENDING_DELAY_MS,
  SyncbaseProvider,
  usePreload,
  useQuery,
  useQueryPending,
  useSyncbase,
} from "../src/index.tsx";
import { installMinimalDom } from "./minimal-dom.ts";

@model({ name: "Person", loadStrategy: "instant" })
class Person extends Model {
  @field() accessor name = "";
}

@model({ name: "Ticket", loadStrategy: "instant", indexes: [{ name: "team_status", fields: ["teamId", "status"] }] })
class Ticket extends Model {
  @field() accessor title = "";
  @field({ indexed: true }) accessor status = "todo";
  @field({ indexed: true }) accessor teamId = "";
  @field({ type: "number", indexed: true }) accessor sortOrder = 0;
  @field() accessor ownerId = "";
  @belongsTo(() => Person, { foreignKey: "ownerId", load: "eager" }) accessor owner!: Person | undefined;
}

const wasm = (await loadSyncbaseWasm()) as unknown as RustWasmModule;

/** A server that hands out sequence numbers: writes are echoed, batches are broadcast. */
function scriptedServer() {
  let seq = 0;
  const log: ServerBatch["events"] = [];
  const backend: InMemoryServerBackend = {
    async submitMutations(_u, _g, mutations) {
      const events = mutations.map((m) => ({ seq: ++seq, clientEventId: m.clientEventId, op: m.op }));
      log.push(...events);
      return { events, rejected: [], headSeq: seq };
    },
    async fetchBootstrap() {
      return { rows: [], headSeq: 0 };
    },
    async fetchPartial() {
      return { rows: [], firstSeq: seq };
    },
    async fetchDelta(afterSeq) {
      return { events: log.filter((e) => e.seq > afterSeq), rejected: [], headSeq: seq };
    },
  };
  const hub = new InMemorySyncHub(backend);
  return {
    hub,
    /** A server batch of puts and patches from another client. */
    batch(ops: Array<{ id: string; fields: Record<string, unknown>; put?: boolean; model?: string }>) {
      const events = ops.map((o) => ({
        seq: ++seq,
        clientEventId: null,
        op: o.put
          ? { op: "put" as const, model: o.model ?? "Ticket", id: o.id, fields: o.fields as Record<string, never>, syncGroups: [] }
          : { op: "patch" as const, model: o.model ?? "Ticket", id: o.id, fields: o.fields as Record<string, never> },
      }));
      log.push(...events);
      hub._broadcast({ events, rejected: [], headSeq: seq });
    },
  };
}

/**
 * A host connection whose messages to the tab wait while `gate.closed`: the host has
 * answered, the tab has not received it yet.
 */
function gatedHost(conn: SyncbaseHostConnection) {
  const gate = {
    closed: false,
    queue: [] as Array<() => void>,
    close() {
      gate.closed = true;
    },
    open() {
      gate.closed = false;
      for (const deliver of gate.queue.splice(0)) deliver();
    },
  };
  const connection: SyncbaseHostConnection = {
    ...(conn.upstream !== undefined ? { upstream: conn.upstream } : {}),
    ...(conn.dbName !== undefined ? { dbName: conn.dbName } : {}),
    connect: () => {
      const inner = conn.connect();
      const listeners = new Set<(ev: { data: unknown }) => void>();
      inner.addEventListener("message", (ev) => {
        const deliver = () => {
          for (const l of listeners) l(ev);
        };
        if (gate.closed) gate.queue.push(deliver);
        else deliver();
      });
      const port: SharedPortLike = {
        postMessage: (d, t) => inner.postMessage(d, t),
        addEventListener: (_t, l) => listeners.add(l),
        removeEventListener: (_t, l) => listeners.delete(l),
      };
      return port;
    },
  };
  return { gate, connection };
}

async function setup() {
  const server = scriptedServer();
  const host = createInProcessHost({
    models: [Person, Ticket],
    wasm,
    transport: server.hub.createTransport(),
    opfsOptions: { getOpfsRoot: async () => null },
  });
  const { gate, connection } = gatedHost(host);
  const store = new SyncedStore({ models: [Person, Ticket], host: connection });
  await store.connect();
  // Team A: a1..a3 (todo), a4 (done); team B: b1, b2; team C: c1.
  server.batch([
    { id: "a1", put: true, fields: { title: "A one", status: "todo", teamId: "A", sortOrder: 1 } },
    { id: "a2", put: true, fields: { title: "A two", status: "todo", teamId: "A", sortOrder: 2 } },
    { id: "a3", put: true, fields: { title: "A three", status: "todo", teamId: "A", sortOrder: 3 } },
    { id: "a4", put: true, fields: { title: "A four", status: "done", teamId: "A", sortOrder: 4 } },
    { id: "b1", put: true, fields: { title: "B one", status: "todo", teamId: "B", sortOrder: 1 } },
    { id: "b2", put: true, fields: { title: "B two", status: "todo", teamId: "B", sortOrder: 2 } },
    { id: "c1", put: true, fields: { title: "C one", status: "todo", teamId: "C", sortOrder: 1 } },
  ]);
  await host.settled();
  await store.settled();
  /** Wait until the host answered everything, the gate still closed. */
  const hostAnswered = async () => {
    for (let i = 0; i < 5; i++) {
      await host.settled();
      await new Promise((r) => setTimeout(r, 0));
    }
  };
  return { server, host, gate, store, hostAnswered };
}

/** Open (not done) tickets of a team, optionally matching a title prefix. */
const openTickets = (s: SyncedStore, teamId: string, q = "") => {
  const query = s.query(Ticket).where("teamId", teamId).whereNe("status", "done");
  if (q) query.wherePrefix("title", q);
  return query.orderBy("sortOrder").limit(50);
};

function Fallback() {
  return <span>FALLBACK</span>;
}

function List({ teamId, q }: { teamId: string; q: string }) {
  const items = useQuery((s) => openTickets(s, teamId, q).all());
  return (
    <ul>
      {items.length === 0 ? "EMPTY" : items.map((t) => <li key={t.id}>{`[${t.title}:${t.status}]`}</li>)}
    </ul>
  );
}

/** Renders the app inside a recorder: `screens` is the DOM after each commit, repeats folded. */
function mount(store: SyncedStore, ui: React.ReactNode) {
  const dom = installMinimalDom();
  const container = dom.document.createElement("div");
  const root = createRoot(container as unknown as Element);
  const screens: string[] = [];
  const record = () => {
    const now = container.textContent;
    if (screens[screens.length - 1] !== now) screens.push(now);
  };
  const render = () =>
    act(async () => {
      root.render(
        <SyncbaseProvider store={store}>
          <Profiler id="app" onRender={record}>
            <Suspense fallback={<Fallback />}>{ui}</Suspense>
          </Profiler>
        </SyncbaseProvider>,
      );
    });
  return {
    container,
    screens,
    render,
    /** Screens committed since `from`. */
    since(from: number) {
      return screens.slice(from);
    },
    async unmount() {
      await act(async () => root.unmount());
      dom.cleanup();
    },
  };
}

let uncached: string[] = [];
const consoleError = console.error;
beforeEach(() => {
  uncached = [];
  console.error = (...args: unknown[]) => {
    const msg = args.map(String).join(" ");
    if (msg.includes("uncached promise")) uncached.push(msg);
    consoleError(...args);
  };
});
afterEach(() => {
  console.error = consoleError;
  expect(uncached, "React warned about an uncached promise").toEqual([]);
});

const A = "[A one:todo][A two:todo][A three:todo]";

describe("RFC 0004 section 10.4: committed screens", () => {
  test("rule 1 and 5: a field edit paints in the same commit from the patch layer; the host's echo adds no screen", async () => {
    const { store, gate, hostAnswered } = await setup();
    await store.preload(openTickets(store, "A"));
    const app = mount(store, <List teamId="A" q="" />);
    await app.render();
    expect(app.screens).toEqual([A]);

    gate.close();
    const t = store.get(Ticket, "a2")!;
    // Synchronous act: the edit renders before any host message arrives.
    act(() => {
      t.title = "A two edited";
      void t.save();
    });
    expect(app.container.textContent).toBe("[A one:todo][A two edited:todo][A three:todo]");
    await hostAnswered();
    await act(async () => {
      gate.open();
      await store.settled();
    });
    expect(app.screens).toEqual([A, "[A one:todo][A two edited:todo][A three:todo]"]);
    await app.unmount();
  });

  test("rule 2: a status change that removes a row keeps the list until the host's result, which arrives as one transition", async () => {
    const { store, gate, hostAnswered } = await setup();
    await store.preload(openTickets(store, "A"));
    const app = mount(store, <List teamId="A" q="" />);
    await app.render();
    gate.close();
    act(() => {
      const t = store.get(Ticket, "a1")!;
      t.status = "done";
      void t.save();
    });
    // The patch layer shows the new status at once; membership is the host's.
    expect(app.container.textContent).toBe("[A one:done][A two:todo][A three:todo]");
    await hostAnswered();
    await act(async () => {
      gate.open();
      await store.settled();
    });
    expect(app.screens).toEqual([A, "[A one:done][A two:todo][A three:todo]", "[A two:todo][A three:todo]"]);
    await app.unmount();
  });

  test("rule 3 and 4: a route change to an uncached view in a transition keeps the previous screen, with a server batch landing meanwhile", async () => {
    const { store, server, gate, hostAnswered } = await setup();
    await store.preload(openTickets(store, "A"));
    let go!: (team: string) => void;
    function App() {
      const [team, setTeam] = useState("A");
      go = setTeam;
      return <List teamId={team} q="" />;
    }
    const app = mount(store, <App />);
    await app.render();
    const from = app.screens.length;

    gate.close();
    await act(async () => {
      startTransition(() => go("B"));
    });
    // A server batch for both views lands while the transition waits for B.
    server.batch([
      { id: "a3", fields: { title: "A three v2" } },
      { id: "b1", fields: { title: "B one v2" } },
    ]);
    await hostAnswered();
    expect(app.container.textContent).toBe(A);
    await act(async () => {
      gate.open();
      await store.settled();
    });
    const seen = app.since(from);
    // Either the batch painted on A first, or React folded it into the route change: never an
    // empty list, a fallback, or B before its result.
    expect(seen.filter((x) => x !== "[A one:todo][A two:todo][A three v2:todo]")).toEqual(["[B one v2:todo][B two:todo]"]);
    expect(app.screens.some((x) => x.includes("FALLBACK") || x.includes("EMPTY"))).toBe(false);
    await app.unmount();
  });

  test("rule 4: the same route change to a preloaded view commits without waiting for the host, also with a server batch in flight", async () => {
    const { store, server, gate } = await setup();
    await store.preload(openTickets(store, "A"));
    await store.preload(openTickets(store, "B"));
    let go!: (team: string) => void;
    function App() {
      const [team, setTeam] = useState("A");
      go = setTeam;
      return <List teamId={team} q="" />;
    }
    const app = mount(store, <App />);
    await app.render();
    gate.close();
    server.batch([{ id: "b2", fields: { title: "B two v2" } }]);
    await act(async () => {
      startTransition(() => go("B"));
    });
    // Cached: B shows with nothing from the host received.
    expect(app.container.textContent).toBe("[B one:todo][B two:todo]");
    await act(async () => {
      gate.open();
      await store.settled();
    });
    expect(app.screens).toEqual([A, "[B one:todo][B two:todo]", "[B one:todo][B two v2:todo]"]);
    await app.unmount();
  });

  test("rule 3: a search box typed quickly never paints an older query's result after a newer one", async () => {
    const { store, server, gate, hostAnswered } = await setup();
    server.batch([
      { id: "a5", put: true, fields: { title: "Apple", status: "todo", teamId: "A", sortOrder: 5 } },
      { id: "a6", put: true, fields: { title: "Apricot", status: "todo", teamId: "A", sortOrder: 6 } },
      { id: "a7", put: true, fields: { title: "Banana", status: "todo", teamId: "A", sortOrder: 7 } },
    ]);
    await store.settled();
    await store.preload(openTickets(store, "A"));
    let type!: (q: string) => void;
    function Search() {
      const [q, setQ] = useState("");
      type = setQ;
      // Each keystroke is a new query key, rendered as a transition (useDeferredValue).
      const deferred = useDeferredValue(q);
      return <List teamId="A" q={deferred} />;
    }
    const app = mount(store, <Search />);
    await app.render();
    const all = app.screens[app.screens.length - 1]!;

    // Keystrokes land faster than the host answers; the answers then arrive out of step.
    gate.close();
    await act(async () => type("A"));
    await hostAnswered();
    await act(async () => type("Ap"));
    // A server batch renames an "Ap" match while the queries are in flight.
    server.batch([{ id: "a5", fields: { title: "Apple v2" } }]);
    await hostAnswered();
    await act(async () => type("Apr"));
    await hostAnswered();
    expect(app.container.textContent).toBe(all);
    await act(async () => {
      gate.open();
      await store.settled();
    });
    const after = app.since(app.screens.indexOf(all) + 1);
    expect(after[after.length - 1]).toBe("[Apricot:todo]");
    // Results only move forward: no "A" or "Ap" screen after the "Apr" one, none empty.
    const rank = (x: string) => (x === "[Apricot:todo]" ? 3 : x === "[Apple v2:todo][Apricot:todo]" ? 2 : x.startsWith("[A one") ? 1 : 0);
    for (let i = 1; i < after.length; i++) expect(rank(after[i]!)).toBeGreaterThanOrEqual(rank(after[i - 1]!));
    expect(app.screens.some((x) => x.includes("FALLBACK") || x.includes("EMPTY"))).toBe(false);
    await app.unmount();
  });

  test("rule 5: a field edit paints at once while a route change waits for the host (urgent, not entangled with the transition)", async () => {
    const { store, gate, hostAnswered } = await setup();
    await store.preload(openTickets(store, "A"));
    let go!: (team: string) => void;
    function App() {
      const [team, setTeam] = useState("A");
      go = setTeam;
      return <List teamId={team} q="" />;
    }
    const app = mount(store, <App />);
    await app.render();
    gate.close();
    await act(async () => {
      startTransition(() => go("B"));
    });
    await act(async () => {
      const t = store.get(Ticket, "a1")!;
      t.title = "A one edited";
      void t.save();
    });
    expect(app.container.textContent).toBe("[A one edited:todo][A two:todo][A three:todo]");
    // A row the tab deletes leaves the list at once, too.
    await act(async () => {
      void store.get(Ticket, "a3")!.delete();
    });
    expect(app.container.textContent).toBe("[A one edited:todo][A two:todo]");
    await hostAnswered();
    await act(async () => {
      gate.open();
      await store.settled();
    });
    expect(app.screens).toEqual([
      A,
      "[A one edited:todo][A two:todo][A three:todo]",
      "[A one edited:todo][A two:todo]",
      "[B one:todo][B two:todo]",
    ]);
    await app.unmount();
  });

  test("rule 1: a host update that brings a row whose relation is not cached keeps the screen (it renders as a transition)", async () => {
    const { store, server, gate, hostAnswered } = await setup();
    await store.preload(openTickets(store, "A"));
    function Owned() {
      const items = useQuery((s) => openTickets(s, "A").all());
      return <ul>{items.map((t) => <li key={t.id}>{`[${t.title}${t.ownerId ? `@${t.owner?.name}` : ""}]`}</li>)}</ul>;
    }
    const app = mount(store, <Owned />);
    await app.render();
    gate.close();
    // Another client adds a person and a ticket owned by them; the tab holds neither.
    server.batch([
      { id: "p1", model: "Person", put: true, fields: { name: "Pia" } },
      { id: "a0", put: true, fields: { title: "A zero", status: "todo", teamId: "A", sortOrder: 0, ownerId: "p1" } },
    ]);
    await hostAnswered();
    await act(async () => {
      gate.open();
      await store.settled();
    });
    await act(async () => {
      await store.settled();
    });
    expect(app.screens).toEqual(["[A one][A two][A three]", "[A zero@Pia][A one][A two][A three]"]);
    await app.unmount();
  });

  test("rule 4: the fallback shows only on a first mount outside a transition with nothing cached", async () => {
    const { store } = await setup();
    const app = mount(store, <List teamId="C" q="" />);
    await app.render();
    await act(async () => {
      await store.settled();
    });
    expect(app.screens).toEqual(["FALLBACK", "[C one:todo]"]);
    await app.unmount();
  });
});

describe("useQueryPending and usePreload", () => {
  test("useQueryPending stays false through a quick round trip and turns true only after 150 ms of waiting", async () => {
    const { store, gate, hostAnswered } = await setup();
    await store.preload(openTickets(store, "A"));
    function Row() {
      const s = useSyncbase();
      const q = openTickets(s, "A");
      const items = useQuery(() => q.all());
      const pending = useQueryPending(q);
      return <p>{`${items.length}${pending ? " pending" : ""}`}</p>;
    }
    const app = mount(store, <Row />);
    await app.render();
    // A quick write: the host answers within the delay, nothing flashes.
    await act(async () => {
      const t = store.get(Ticket, "a1")!;
      t.status = "done";
      void t.save();
      await store.settled();
    });
    expect(app.screens).toEqual(["3", "2"]);
    // A slow host: the indicator shows after the delay, and goes with the answer.
    gate.close();
    await act(async () => {
      const t = store.get(Ticket, "a2")!;
      t.status = "done";
      void t.save();
      await new Promise((r) => setTimeout(r, QUERY_PENDING_DELAY_MS / 2));
    });
    expect(app.container.textContent).toBe("2");
    await act(async () => {
      await new Promise((r) => setTimeout(r, QUERY_PENDING_DELAY_MS));
    });
    expect(app.container.textContent).toBe("2 pending");
    await hostAnswered();
    await act(async () => {
      gate.open();
      await store.settled();
    });
    expect(app.screens).toEqual(["3", "2", "2 pending", "1"]);
    await app.unmount();
  });

  test("usePreload makes the next view's first render synchronous", async () => {
    const { store } = await setup();
    await store.preload(openTickets(store, "A"));
    function Menu() {
      usePreload((s) => [openTickets(s, "B"), openTickets(s, "C")]);
      return <p>menu</p>;
    }
    const app = mount(store, <Menu />);
    await app.render();
    await act(async () => {
      await store.settled();
    });
    expect(store.queryStatus(openTickets(store, "B"))).toBe("ready");
    expect(store.queryStatus(openTickets(store, "C"))).toBe("ready");
    expect(openTickets(store, "C").all().map((t) => t.title)).toEqual(["C one"]);
    await app.unmount();
  });
});
