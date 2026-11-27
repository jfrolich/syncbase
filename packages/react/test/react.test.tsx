import { describe, expect, test } from "bun:test";
import { Suspense } from "react";
import { renderToReadableStream } from "react-dom/server";
import {
  type CrdtFieldController,
  type InMemoryServerBackend,
  InMemorySyncHub,
  MemoryLocalEngine,
  Model,
  type ReactiveCollection,
  SimpleTextCrdtCodec,
  type SimpleTextDoc,
  SyncedStore,
  buildSchemaDescriptor,
  crdtField,
  field,
  hasMany,
  model,
} from "@syncbase/client";
import {
  SyncbaseProvider,
  observer,
  useCollection,
  useCrdt,
  useQuery,
} from "../src/index.tsx";

@model({ name: "Team", loadStrategy: "instant" })
class Team extends Model {
  @field() accessor name = "";
  @hasMany(() => Todo, { foreignKey: "teamId" }) accessor todos!: ReactiveCollection<Todo>;
}

@model({ name: "Todo", loadStrategy: "partial" })
class Todo extends Model {
  @field() accessor title = "";
  @field({ indexed: true }) accessor teamId = "";
  @crdtField(SimpleTextCrdtCodec) accessor body!: CrdtFieldController<SimpleTextDoc>;
}

async function renderStreamToString(element: React.ReactElement): Promise<string> {
  const stream = await renderToReadableStream(element);
  await stream.allReady;
  return await new Response(stream).text();
}

describe("@syncbase/react with React 19 Suspense", () => {
  test("observer() and useCollection() suspend while partial slice hydrates and resolve with data", async () => {
    const schema = buildSchemaDescriptor([Team, Todo]);
    const serverEngine = new MemoryLocalEngine(schema);
    await serverEngine.applyServerBatch({
      headSeq: 2,
      rejected: [],
      events: [
        {
          seq: 1,
          clientEventId: null,
          op: { op: "put", model: "Team", id: "eng", fields: { name: "Engineering" }, syncGroups: [] },
        },
        {
          seq: 2,
          clientEventId: null,
          op: {
            op: "put",
            model: "Todo",
            id: "t1",
            fields: { title: "Ship Suspense", teamId: "eng" },
            syncGroups: [],
          },
        },
      ],
    });

    const backend: InMemoryServerBackend = {
      async submitMutations() {
        return { events: [], rejected: [], headSeq: 2 };
      },
      async fetchBootstrap() {
        return { rows: serverEngine.scanModel("Team"), headSeq: 2 };
      },
      async fetchPartial({ model: m, indexName, keyValue }) {
        await new Promise((r) => setTimeout(r, 15));
        return { rows: serverEngine.scanIndex(m, indexName, keyValue), firstSeq: 2 };
      },
      async fetchDelta() {
        return { events: [], rejected: [], headSeq: 2 };
      },
    };

    const hub = new InMemorySyncHub(backend);
    const store = new SyncedStore({ models: [Team, Todo], transport: hub.createTransport() });
    await store.connect();
    const team = store.get(Team, "eng")!;

    // 1. Linear/MobX-style observer() component reading `team.todos.items` directly.
    const ObservedTodoList = observer(({ team: t }: { team: Team }) => (
      <ul>
        {t.todos.items.map((todo) => (
          <li key={todo.id}>{todo.title}</li>
        ))}
      </ul>
    ));

    // 2. Explicit hook-based component using `useCollection()` + `useQuery()`.
    function HookTodoCount({ team: t }: { team: Team }) {
      const items = useCollection(t.todos);
      const teamName = useQuery((s) => s.get(Team, t.id)?.name ?? "");
      return (
        <div>
          {teamName}:{items.length}
        </div>
      );
    }

    const html = await renderStreamToString(
      <SyncbaseProvider store={store}>
        <Suspense fallback={<span>Loading...</span>}>
          <ObservedTodoList team={team} />
          <HookTodoCount team={team} />
        </Suspense>
      </SyncbaseProvider>,
    );

    expect(html).toContain("Ship Suspense");
    expect(html).toContain("Engineering");
    expect(html).toContain("1");
  });

  test("useCrdt() renders live CRDT document text", async () => {
    const store = new SyncedStore({ models: [Team, Todo] });
    const todo = store.create(Todo, { title: "Doc", teamId: "eng" }, { id: "d1" });
    await todo.save();
    todo.body.doc.append("c1", "Rich text works", 1);

    function DocViewer({ item }: { item: Todo }) {
      const { doc } = useCrdt<SimpleTextDoc>(item, "body");
      return <article>{doc.toString()}</article>;
    }

    const html = await renderStreamToString(
      <SyncbaseProvider store={store}>
        <DocViewer item={todo} />
      </SyncbaseProvider>,
    );
    expect(html).toContain("Rich text works");
  });
});
