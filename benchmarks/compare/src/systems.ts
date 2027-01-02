/**
 * One adapter per database. Every adapter answers the same questions with the
 * same result (the returned number is checked across systems), through the
 * interface an application would use: SQL over the wire protocol for Postgres
 * and MySQL, `POST /sync/query` | `/sync/aggregate` | `/sync/mutate` for a
 * Syncbase server, and in-process calls for SQLite and the embedded Syncbase
 * engine.
 */

import { Database } from "bun:sqlite";
import { SQL, type Subprocess } from "bun";
import { existsSync, mkdirSync, readdirSync, rmSync, statSync, writeFileSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import {
  type MutationOp,
  type QuerySpec,
  type RustWasmModule,
  SYNCBASE_BINARY_MIME,
  type ScalarValue,
  decodeWire,
  encodeWire,
} from "../../../packages/client/src/index.ts";
import { RustEngine } from "../../../packages/runtime/src/rust-engine.ts";
import { loadSyncbaseWasm } from "../../../packages/wasm/src/index.ts";
import { ALL_TEAM_GROUPS, type Issue, MODEL, SCHEMA, WORKSPACE_ID } from "./dataset.ts";

export interface System {
  readonly name: string;
  /** How it was run: version, settings that matter for the numbers. */
  describe(): Promise<string>;
  /** Empty database with the schema and its indexes. */
  reset(): Promise<void>;
  /** One transaction (one commit) of new rows. */
  insert(rows: Issue[]): Promise<void>;
  /** After the bulk load: whatever makes the data settled (statistics, compaction). */
  settle(): Promise<void>;
  /** Write what is only in memory to the store's files now, for a system that otherwise decides when itself. */
  checkpoint?(): Promise<void>;
  /** One row by primary key. Returns rows found. */
  get(id: string): Promise<number>;
  /** `teamId = ?`, first 50 in primary-key order. */
  teamPage(team: string): Promise<number>;
  /** `teamId = ? AND status = ?`, newest 50 by `createdAt`. */
  teamStatusNewest(team: string, status: string): Promise<number>;
  /** `createdAt BETWEEN ? AND ?`, first 50 by `createdAt`. */
  createdRange(from: number, to: number): Promise<number>;
  /** Number of rows of a team. */
  countTeam(team: string): Promise<number>;
  /** Rows per status over the whole table. Returns the sum of the counts. */
  countByStatus(): Promise<number>;
  /** Top 10 by relevance of the rows whose description has every word. */
  search(words: string[]): Promise<number>;
  /** The same, within one team. */
  searchInTeam(words: string[], team: string): Promise<number>;
  /** Change one field of one row. */
  setStatus(id: string, status: string): Promise<void>;
  /** Bytes on disk (or in memory, for the embedded engines). */
  storageBytes(): Promise<number>;
  close(): Promise<void>;
}

function dirBytes(dir: string): number {
  let total = 0;
  let entries: import("node:fs").Dirent[];
  try {
    entries = readdirSync(dir, { withFileTypes: true });
  } catch {
    return 0;
  }
  for (const e of entries) {
    const p = path.join(dir, e.name);
    if (e.isDirectory()) total += dirBytes(p);
    else if (e.isFile()) total += statSync(p).size;
  }
  return total;
}

// ---------------------------------------------------------------------------
// Postgres and MySQL
// ---------------------------------------------------------------------------

const COLUMNS = "id, title, description, team_id, status, priority, assignee_id, created_at";
const sqlRow = (r: Issue) => ({
  id: r.id,
  title: r.title,
  description: r.description,
  team_id: r.teamId,
  status: r.status,
  priority: r.priority,
  assignee_id: r.assigneeId,
  created_at: r.createdAt,
});

const SECONDARY_INDEXES = [
  "CREATE INDEX issue_team ON issue (team_id)",
  "CREATE INDEX issue_status ON issue (status)",
  "CREATE INDEX issue_priority ON issue (priority)",
  "CREATE INDEX issue_assignee ON issue (assignee_id)",
  "CREATE INDEX issue_created ON issue (created_at)",
  "CREATE INDEX issue_team_status_created ON issue (team_id, status, created_at)",
];

export function postgres(url: string, opts: { asyncCommit?: boolean } = {}): System {
  const sql = new SQL({ url, max: 32 });
  const tsquery = (words: string[]) => words.join(" & ");
  return {
    name: opts.asyncCommit ? "postgres (synchronous_commit=off)" : "postgres",
    async describe() {
      const [v] = await sql`SELECT version() AS v, current_setting('shared_buffers') AS sb, current_setting('synchronous_commit') AS sc`;
      return `${String(v.v).split(" on ")[0]}, shared_buffers ${v.sb}, synchronous_commit ${v.sc}, tsvector('simple') + GIN, ts_rank`;
    },
    async reset() {
      await sql`DROP TABLE IF EXISTS issue`;
      await sql.unsafe(`CREATE TABLE issue (
        id text PRIMARY KEY, title text NOT NULL, description text NOT NULL, team_id text NOT NULL,
        status text NOT NULL, priority int NOT NULL, assignee_id text NOT NULL, created_at bigint NOT NULL,
        title_tsv tsvector GENERATED ALWAYS AS (to_tsvector('simple', title)) STORED,
        description_tsv tsvector GENERATED ALWAYS AS (to_tsvector('simple', description)) STORED)`);
      for (const ddl of SECONDARY_INDEXES) await sql.unsafe(ddl);
      await sql.unsafe("CREATE INDEX issue_title_fts ON issue USING gin (title_tsv)");
      await sql.unsafe("CREATE INDEX issue_description_fts ON issue USING gin (description_tsv)");
      // Server-wide and reloaded: the pool's open connections take it too (`ALTER DATABASE` reaches new ones only).
      await sql.unsafe(`ALTER SYSTEM ${opts.asyncCommit ? "SET synchronous_commit = off" : "RESET synchronous_commit"}`);
      await sql.unsafe("SELECT pg_reload_conf()");
    },
    async insert(rows) {
      await sql`INSERT INTO issue ${sql(rows.map(sqlRow))}`;
    },
    async settle() {
      await sql.unsafe("VACUUM ANALYZE issue");
      await sql.unsafe("CHECKPOINT");
    },
    async get(id) {
      return (await sql.unsafe(`SELECT ${COLUMNS} FROM issue WHERE id = $1`, [id])).length;
    },
    async teamPage(team) {
      return (await sql.unsafe(`SELECT ${COLUMNS} FROM issue WHERE team_id = $1 ORDER BY id LIMIT 50`, [team])).length;
    },
    async teamStatusNewest(team, status) {
      return (
        await sql.unsafe(
          `SELECT ${COLUMNS} FROM issue WHERE team_id = $1 AND status = $2 ORDER BY created_at DESC LIMIT 50`,
          [team, status],
        )
      ).length;
    },
    async createdRange(from, to) {
      return (
        await sql.unsafe(
          `SELECT ${COLUMNS} FROM issue WHERE created_at BETWEEN $1 AND $2 ORDER BY created_at LIMIT 50`,
          [from, to],
        )
      ).length;
    },
    async countTeam(team) {
      const [r] = await sql.unsafe("SELECT count(*)::int AS n FROM issue WHERE team_id = $1", [team]);
      return r.n;
    },
    async countByStatus() {
      const rows = await sql.unsafe("SELECT status, count(*)::int AS n FROM issue GROUP BY status");
      return rows.reduce((a: number, r: { n: number }) => a + r.n, 0);
    },
    async search(words) {
      return (
        await sql.unsafe(
          `SELECT ${COLUMNS}, ts_rank(description_tsv, q) AS score FROM issue, to_tsquery('simple', $1) q
           WHERE description_tsv @@ q ORDER BY score DESC LIMIT 10`,
          [tsquery(words)],
        )
      ).length;
    },
    async searchInTeam(words, team) {
      return (
        await sql.unsafe(
          `SELECT ${COLUMNS}, ts_rank(description_tsv, q) AS score FROM issue, to_tsquery('simple', $1) q
           WHERE description_tsv @@ q AND team_id = $2 ORDER BY score DESC LIMIT 10`,
          [tsquery(words), team],
        )
      ).length;
    },
    async setStatus(id, status) {
      await sql.unsafe("UPDATE issue SET status = $1 WHERE id = $2", [status, id]);
    },
    async storageBytes() {
      const [r] = await sql`SELECT pg_total_relation_size('issue')::float8 AS n`;
      return r.n;
    },
    async close() {
      await sql.close();
    },
  };
}

export function mysql(url: string, opts: { relaxedFlush?: boolean } = {}): System {
  const sql = new SQL({ url, max: 32 });
  const boolean = (words: string[]) => words.map((w) => `+${w}`).join(" ");
  return {
    name: opts.relaxedFlush ? "mysql (flush_log_at_trx_commit=2)" : "mysql",
    async describe() {
      const [v] = await sql.unsafe(
        "SELECT version() AS v, @@innodb_buffer_pool_size AS bp, @@innodb_flush_log_at_trx_commit AS fl, @@sync_binlog AS sb, @@log_bin AS lb",
      );
      return `MySQL ${v.v}, InnoDB buffer pool ${Math.round(Number(v.bp) / 2 ** 20)} MB, innodb_flush_log_at_trx_commit ${v.fl}, binlog ${Number(v.lb) ? `on (sync_binlog ${v.sb})` : "off"}, FULLTEXT (boolean mode)`;
    },
    async reset() {
      await sql.unsafe("DROP TABLE IF EXISTS issue");
      await sql.unsafe(`CREATE TABLE issue (
        id varchar(32) PRIMARY KEY, title text NOT NULL, description text NOT NULL, team_id varchar(32) NOT NULL,
        status varchar(32) NOT NULL, priority int NOT NULL, assignee_id varchar(32) NOT NULL, created_at bigint NOT NULL,
        FULLTEXT KEY issue_title_fts (title), FULLTEXT KEY issue_description_fts (description)
      ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin`);
      for (const ddl of SECONDARY_INDEXES) await sql.unsafe(ddl);
      await sql.unsafe(`SET GLOBAL innodb_flush_log_at_trx_commit = ${opts.relaxedFlush ? 2 : 1}`);
    },
    async insert(rows) {
      await sql`INSERT INTO issue ${sql(rows.map(sqlRow))}`;
    },
    async settle() {
      await sql.unsafe("ANALYZE TABLE issue");
    },
    async get(id) {
      return (await sql.unsafe(`SELECT ${COLUMNS} FROM issue WHERE id = ?`, [id])).length;
    },
    async teamPage(team) {
      return (await sql.unsafe(`SELECT ${COLUMNS} FROM issue WHERE team_id = ? ORDER BY id LIMIT 50`, [team])).length;
    },
    async teamStatusNewest(team, status) {
      return (
        await sql.unsafe(
          `SELECT ${COLUMNS} FROM issue WHERE team_id = ? AND status = ? ORDER BY created_at DESC LIMIT 50`,
          [team, status],
        )
      ).length;
    },
    async createdRange(from, to) {
      return (
        await sql.unsafe(
          `SELECT ${COLUMNS} FROM issue WHERE created_at BETWEEN ? AND ? ORDER BY created_at LIMIT 50`,
          [from, to],
        )
      ).length;
    },
    async countTeam(team) {
      const [r] = await sql.unsafe("SELECT count(*) AS n FROM issue WHERE team_id = ?", [team]);
      return Number(r.n);
    },
    async countByStatus() {
      const rows = await sql.unsafe("SELECT status, count(*) AS n FROM issue GROUP BY status");
      return rows.reduce((a: number, r: { n: number | bigint }) => a + Number(r.n), 0);
    },
    async search(words) {
      const q = boolean(words);
      return (
        await sql.unsafe(
          `SELECT ${COLUMNS}, MATCH(description) AGAINST (? IN BOOLEAN MODE) AS score FROM issue
           WHERE MATCH(description) AGAINST (? IN BOOLEAN MODE) ORDER BY score DESC LIMIT 10`,
          [q, q],
        )
      ).length;
    },
    async searchInTeam(words, team) {
      const q = boolean(words);
      return (
        await sql.unsafe(
          `SELECT ${COLUMNS}, MATCH(description) AGAINST (? IN BOOLEAN MODE) AS score FROM issue
           WHERE MATCH(description) AGAINST (? IN BOOLEAN MODE) AND team_id = ? ORDER BY score DESC LIMIT 10`,
          [q, q, team],
        )
      ).length;
    },
    async setStatus(id, status) {
      await sql.unsafe("UPDATE issue SET status = ? WHERE id = ?", [status, id]);
    },
    async storageBytes() {
      const [r] = await sql.unsafe(
        "SELECT data_length + index_length AS n FROM information_schema.tables WHERE table_schema = database() AND table_name = 'issue'",
      );
      // The FULLTEXT auxiliary tables are separate InnoDB tables.
      const [fts] = await sql.unsafe(
        "SELECT COALESCE(SUM(file_size), 0) AS n FROM information_schema.innodb_tablespaces WHERE name LIKE CONCAT(database(), '/fts_%')",
      );
      return Number(r.n) + Number(fts.n);
    },
    async close() {
      await sql.close();
    },
  };
}

// ---------------------------------------------------------------------------
// SQLite (in process)
// ---------------------------------------------------------------------------

export function sqlite(dir: string): System {
  let db!: Database;
  const file = path.join(dir, "bench.sqlite");
  const stmts: Record<string, ReturnType<Database["query"]>> = {};
  const q = (text: string) => (stmts[text] ??= db.query(text));
  const match = (words: string[]) => `description : (${words.join(" AND ")})`;
  const cols = COLUMNS.split(", ").map((c) => `i.${c}`).join(", ");
  return {
    name: "sqlite (in process)",
    async describe() {
      return `SQLite ${(db.query("SELECT sqlite_version() AS v").get() as { v: string }).v} via bun:sqlite, WAL, synchronous=FULL, FTS5 (bm25)`;
    },
    async reset() {
      db?.close();
      rmSync(dir, { recursive: true, force: true });
      mkdirSync(dir, { recursive: true });
      for (const k of Object.keys(stmts)) delete stmts[k];
      db = new Database(file);
      db.exec("PRAGMA journal_mode = WAL; PRAGMA synchronous = FULL; PRAGMA cache_size = -262144;");
      db.exec(`CREATE TABLE issue (
        id text PRIMARY KEY, title text NOT NULL, description text NOT NULL, team_id text NOT NULL,
        status text NOT NULL, priority int NOT NULL, assignee_id text NOT NULL, created_at int NOT NULL)`);
      for (const ddl of SECONDARY_INDEXES) db.exec(ddl);
      db.exec("CREATE VIRTUAL TABLE issue_fts USING fts5(title, description, content='issue', content_rowid='rowid')");
      db.exec(`CREATE TRIGGER issue_ai AFTER INSERT ON issue BEGIN
        INSERT INTO issue_fts(rowid, title, description) VALUES (new.rowid, new.title, new.description); END`);
    },
    async insert(rows) {
      const ins = q("INSERT INTO issue VALUES (?, ?, ?, ?, ?, ?, ?, ?)");
      db.transaction(() => {
        for (const r of rows) ins.run(r.id, r.title, r.description, r.teamId, r.status, r.priority, r.assigneeId, r.createdAt);
      })();
    },
    async settle() {
      db.exec("ANALYZE; PRAGMA wal_checkpoint(TRUNCATE);");
    },
    async get(id) {
      return q(`SELECT ${COLUMNS} FROM issue WHERE id = ?`).all(id).length;
    },
    async teamPage(team) {
      return q(`SELECT ${COLUMNS} FROM issue WHERE team_id = ? ORDER BY id LIMIT 50`).all(team).length;
    },
    async teamStatusNewest(team, status) {
      return q(`SELECT ${COLUMNS} FROM issue WHERE team_id = ? AND status = ? ORDER BY created_at DESC LIMIT 50`).all(team, status)
        .length;
    },
    async createdRange(from, to) {
      return q(`SELECT ${COLUMNS} FROM issue WHERE created_at BETWEEN ? AND ? ORDER BY created_at LIMIT 50`).all(from, to).length;
    },
    async countTeam(team) {
      return (q("SELECT count(*) AS n FROM issue WHERE team_id = ?").get(team) as { n: number }).n;
    },
    async countByStatus() {
      return (q("SELECT status, count(*) AS n FROM issue GROUP BY status").all() as { n: number }[]).reduce((a, r) => a + r.n, 0);
    },
    async search(words) {
      return q(
        `SELECT ${cols}, -bm25(issue_fts) AS score FROM issue_fts JOIN issue i ON i.rowid = issue_fts.rowid
         WHERE issue_fts MATCH ? ORDER BY bm25(issue_fts) LIMIT 10`,
      ).all(match(words)).length;
    },
    async searchInTeam(words, team) {
      return q(
        `SELECT ${cols}, -bm25(issue_fts) AS score FROM issue_fts JOIN issue i ON i.rowid = issue_fts.rowid
         WHERE issue_fts MATCH ? AND i.team_id = ? ORDER BY bm25(issue_fts) LIMIT 10`,
      ).all(match(words), team).length;
    },
    async setStatus(id, status) {
      q("UPDATE issue SET status = ? WHERE id = ?").run(status, id);
    },
    async storageBytes() {
      return dirBytes(dir);
    },
    async close() {
      db?.close();
    },
  };
}

// ---------------------------------------------------------------------------
// Syncbase
// ---------------------------------------------------------------------------

const fieldsOf = (r: Issue): Record<string, ScalarValue> => ({
  title: r.title,
  description: r.description,
  teamId: r.teamId,
  status: r.status,
  priority: r.priority,
  assigneeId: r.assigneeId,
  createdAt: r.createdAt,
});

const eq = (field: string, value: string | number) => ({ type: "eq" as const, field, value });
const textAll = (words: string[]) => ({ type: "text" as const, field: "description", query: words.join(" ") });
const BY_SCORE = [{ field: "_score", direction: "desc" as const }];

/** The queries of the benchmark as `QuerySpec`s (the server and the embedded engine run the same ones). */
const SPECS = {
  get: (id: string): QuerySpec => ({ model: MODEL, filter: eq("_id", id), limit: 1 }),
  teamPage: (team: string): QuerySpec => ({ model: MODEL, filter: eq("teamId", team), sort: [{ field: "_id" }], limit: 50 }),
  teamStatusNewest: (team: string, status: string): QuerySpec => ({
    model: MODEL,
    filter: { type: "and", clauses: [eq("teamId", team), eq("status", status)] },
    sort: [{ field: "createdAt", direction: "desc" }],
    limit: 50,
  }),
  createdRange: (from: number, to: number): QuerySpec => ({
    model: MODEL,
    filter: { type: "range", field: "createdAt", gte: from, lte: to },
    sort: [{ field: "createdAt" }],
    limit: 50,
  }),
  teamFilter: (team: string): QuerySpec => ({ model: MODEL, filter: eq("teamId", team) }),
  countByStatus: (): QuerySpec => ({
    model: MODEL,
    aggregate: { groups: [{ name: "status", field: "status", form: "value" }], measures: [{ name: "n", kind: "countAll" }] },
  }),
  search: (words: string[]): QuerySpec => ({ model: MODEL, filter: textAll(words), sort: BY_SCORE, limit: 10 }),
  searchInTeam: (words: string[], team: string): QuerySpec => ({
    model: MODEL,
    filter: { type: "and", clauses: [textAll(words), eq("teamId", team)] },
    sort: BY_SCORE,
    limit: 10,
  }),
};

/**
 * A Syncbase server in a child process (`syncbase-server.ts`), over HTTP with
 * JSON bodies as `HttpTransport` sends them. The caller is in every team's
 * sync group, so every query also filters by sync group.
 */
export function syncbaseServer(dataDir: string): System {
  return syncbaseOverHttp(dataDir, {
    name: "syncbase server",
    spawn: () => ["bun", path.join(import.meta.dir, "syncbase-server.ts"), dataDir],
    describe: (state) =>
      `\`createClusterSyncbaseServer\` defaults (what \`syncbase serve\` runs): one replica, follower WAL, objects in a local directory, WASM engine on Bun ${Bun.version}; ${state}`,
  });
}

const NATIVE_SERVER = path.resolve(import.meta.dir, "../../../target/syncbase-server");

/**
 * The native server (`blood/server`, built in `blood/` with
 * `blood build server-main --release --lto full -o ../target/syncbase-server`) in a child process, over the
 * same HTTP contract: JSON bodies, or `SBW1` both ways with `binary`.
 */
export function syncbaseNative(dataDir: string, opts: { binary?: boolean; ws?: boolean } = {}): System {
  const schemaFile = `${dataDir}.schema.json`;
  return syncbaseOverHttp(dataDir, {
    name: opts.ws ? "syncbase native (WebSocket)" : opts.binary ? "syncbase native (SBW1)" : "syncbase native",
    binary: opts.binary || opts.ws,
    ws: opts.ws,
    spawn: () => {
      if (!existsSync(NATIVE_SERVER)) throw new Error(`${NATIVE_SERVER} is missing: run \`blood build server-main --release --lto full -o ../target/syncbase-server\` in blood/`);
      writeFileSync(schemaFile, JSON.stringify(SCHEMA));
      return [NATIVE_SERVER, "--dev-auth", "--data-dir", dataDir, "--schema", schemaFile];
    },
    describe: (state) =>
      `native \`syncbase-server\` (Blood, ${os.cpus().length} processors), group-committed local WAL (fdatasync per group), segments and index files in a local directory, ${opts.ws ? `${WS_SOCKETS} WebSockets (\`/sync/ws\`) with SBW1 frames, requests matched to answers by \`id\`` : `${opts.binary ? "SBW1" : "JSON"} bodies`}; ${state}`,
  });
}

interface ServerProcess {
  name: string;
  /** The command line of the server; it prints `listening <url>` and takes driver commands on stdin. */
  spawn(): string[];
  /** The system's description, given the server's answer to `describe`. */
  describe(state: string): string;
  /** `SBW1` request and response bodies instead of JSON. */
  binary?: boolean;
  /** Queries and mutations as `id`-tagged frames over `/sync/ws` instead of HTTP requests. */
  ws?: boolean;
}

/** Sockets of a WebSocket system; concurrent calls take them in turn. */
const WS_SOCKETS = 16;

/**
 * `WS_SOCKETS` connections to `/sync/ws` answering `{ type, id, ... }` frames with `result` or
 * `error`. They subscribe to no live view, so the numbers are request/response over a socket, not fan-out.
 */
async function openSockets(url: string) {
  const pending = new Map<number, { resolve(v: unknown): void; reject(e: Error): void }>();
  let nextId = 0;
  let turn = 0;
  const qs = new URLSearchParams({ user: "bench", workspace: WORKSPACE_ID, groups: ALL_TEAM_GROUPS.join(",") });
  const sockets = await Promise.all(
    Array.from({ length: WS_SOCKETS }, (_, i) => {
      const ws = new WebSocket(`${url.replace(/^http/, "ws")}/sync/ws?${qs}&clientId=bench-${i}`);
      ws.binaryType = "arraybuffer";
      ws.onmessage = (ev) => {
        if (typeof ev.data === "string") return; // frames before the server saw our first SBW1 frame
        const msg = decodeWire<{ type: string; id?: number; result?: unknown; error?: string }>(new Uint8Array(ev.data as ArrayBuffer));
        const call = msg.id === undefined ? undefined : pending.get(msg.id);
        if (!call) return; // live batches and acknowledgements
        pending.delete(msg.id!);
        if (msg.type === "result") call.resolve(msg.result);
        else call.reject(new Error(`ws ${msg.type}: ${msg.error}`));
      };
      return new Promise<WebSocket>((resolve, reject) => {
        ws.onopen = () => {
          // A request/response client: subscribed to no live view, so commits are not fanned out to it.
          ws.send(encodeWire({ type: "hello", clientId: `bench-${i}`, userId: "bench", syncGroups: ALL_TEAM_GROUPS, lastSeq: 0, subscriptions: [1] }));
          resolve(ws);
        };
        ws.onerror = () => reject(new Error("WebSocket failed to open"));
      });
    }),
  );
  return {
    call<T>(type: string, body: object): Promise<T> {
      const id = ++nextId;
      const ws = sockets[turn++ % sockets.length]!;
      return new Promise<T>((resolve, reject) => {
        pending.set(id, { resolve: resolve as (v: unknown) => void, reject });
        ws.send(encodeWire({ type, id, ...body }));
      });
    },
    close() {
      for (const ws of sockets) ws.close();
    },
  };
}

function syncbaseOverHttp(dataDir: string, proc: ServerProcess): System {
  let child: Subprocess<"pipe", "pipe", "inherit"> | null = null;
  let url = "";
  let lines: AsyncGenerator<string> | null = null;
  let localSeq = 0;
  const run = crypto.randomUUID().slice(0, 8);
  const headers = {
    "content-type": proc.binary ? SYNCBASE_BINARY_MIME : "application/json",
    ...(proc.binary ? { accept: SYNCBASE_BINARY_MIME } : {}),
    "x-user": "bench",
    "x-workspace": WORKSPACE_ID,
    "x-groups": ALL_TEAM_GROUPS.join(","),
  };

  async function* readLines(stream: ReadableStream<Uint8Array>): AsyncGenerator<string> {
    const decoder = new TextDecoder();
    const reader = stream.getReader();
    let buffered = "";
    for (;;) {
      const { done, value } = await reader.read();
      if (done) return;
      buffered += decoder.decode(value, { stream: true });
      let nl: number;
      while ((nl = buffered.indexOf("\n")) >= 0) {
        yield buffered.slice(0, nl);
        buffered = buffered.slice(nl + 1);
      }
    }
  }
  async function expectLine(prefix: string): Promise<string> {
    for (;;) {
      const next = await lines!.next();
      if (next.done) throw new Error(`syncbase server exited before "${prefix}"`);
      if (next.value.startsWith(prefix)) return next.value.slice(prefix.length).trim();
    }
  }
  async function command(name: string): Promise<string> {
    child!.stdin.write(`${name}\n`);
    await child!.stdin.flush();
    return expectLine(`${name} `);
  }
  let sockets: Awaited<ReturnType<typeof openSockets>> | null = null;
  async function post<T>(pathname: string, body: object): Promise<T> {
    if (sockets) return sockets.call<T>(pathname.slice("/sync/".length), body);
    const res = await fetch(url + pathname, {
      method: "POST",
      headers,
      body: proc.binary ? encodeWire(body) : JSON.stringify(body),
    });
    if (res.status !== 200) throw new Error(`${pathname} ${res.status}: ${(await res.text()).slice(0, 300)}`);
    return proc.binary ? decodeWire<T>(new Uint8Array(await res.arrayBuffer())) : ((await res.json()) as T);
  }
  const query = async (spec: QuerySpec) => (await post<{ hits: unknown[] }>("/sync/query", { spec })).hits.length;
  const aggregate = async (spec: QuerySpec) =>
    (await post<{ groups: Array<{ columns: { n: number } }> }>("/sync/aggregate", { spec })).groups.reduce(
      (a, g) => a + g.columns.n,
      0,
    );
  async function mutate(ops: MutationOp[]): Promise<void> {
    const res = await post<{ rejected?: unknown[] }>("/sync/mutate", {
      mutations: ops.map((op) => ({ localSeq: ++localSeq, clientEventId: `${run}-${localSeq}`, op })),
    });
    if (res.rejected?.length) throw new Error(`rejected: ${JSON.stringify(res.rejected[0])}`);
  }

  return {
    name: proc.name,
    async describe() {
      return proc.describe(await command("describe"));
    },
    async reset() {
      sockets?.close();
      sockets = null;
      if (child) {
        child.kill("SIGTERM");
        await child.exited;
      }
      rmSync(dataDir, { recursive: true, force: true });
      mkdirSync(dataDir, { recursive: true });
      child = Bun.spawn(proc.spawn(), {
        stdin: "pipe",
        stdout: "pipe",
        stderr: "inherit",
      });
      lines = readLines(child.stdout);
      url = await expectLine("listening ");
      if (proc.ws) sockets = await openSockets(url);
    },
    insert: (rows) =>
      mutate(rows.map((r) => ({ op: "put", model: MODEL, id: r.id, fields: fieldsOf(r), syncGroups: r.syncGroups }))),
    async settle() {
      await command("settle");
    },
    async checkpoint() {
      await command("flush");
    },
    get: (id) => query(SPECS.get(id)),
    teamPage: (team) => query(SPECS.teamPage(team)),
    teamStatusNewest: (team, status) => query(SPECS.teamStatusNewest(team, status)),
    createdRange: (from, to) => query(SPECS.createdRange(from, to)),
    // As a client's count view asks: the server refuses `limit: 0`, so one row and its total.
    countTeam: async (team) =>
      (await post<{ total: number }>("/sync/query", { spec: { ...SPECS.teamFilter(team), limit: 1, includeTotal: true } })).total,
    countByStatus: () => aggregate(SPECS.countByStatus()),
    search: (words) => query(SPECS.search(words)),
    searchInTeam: (words, team) => query(SPECS.searchInTeam(words, team)),
    setStatus: (id, status) => mutate([{ op: "patch", model: MODEL, id, fields: { status } }]),
    async storageBytes() {
      return dirBytes(dataDir);
    },
    async close() {
      sockets?.close();
      sockets = null;
      if (!child) return;
      child.kill("SIGTERM");
      await child.exited;
      child = null;
    },
  };
}

/**
 * The engine in this process, as a client (or a server's hot rows)
 * holds its data: rows in memory, queries answered locally. Writes are
 * confirmed server batches; nothing is written to disk.
 */
export function syncbaseEmbedded(): System {
  let engine!: RustEngine;
  let seq = 0;
  let wasm!: RustWasmModule;
  const count = (spec: QuerySpec) =>
    engine.aggregate!(spec).groups.reduce((a, g) => a + Number(g.columns.n), 0);
  const hits = (spec: QuerySpec) => (engine.query!(spec) as { hits: unknown[] }).hits.length;
  async function apply(ops: MutationOp[]): Promise<void> {
    const events = ops.map((op) => ({ seq: ++seq, clientEventId: `e-${seq}`, userId: "bench", op, timestamp: 0 }));
    await engine.applyServerBatch({ events, headSeq: seq, rejected: [], rebootstrapRequired: false } as never);
  }
  return {
    name: "syncbase engine (in process)",
    async describe() {
      return `engine as WASM on Bun ${Bun.version}, rows in memory (no disk), the store a client queries locally`;
    },
    async reset() {
      wasm = (await loadSyncbaseWasm()) as unknown as RustWasmModule;
      (engine as RustEngine | undefined)?.raw.free?.();
      engine = new RustEngine(wasm, SCHEMA);
      seq = 0;
    },
    insert: (rows) =>
      apply(rows.map((r) => ({ op: "put", model: MODEL, id: r.id, fields: fieldsOf(r), syncGroups: r.syncGroups }))),
    async settle() {},
    get: async (id) => (engine.get(MODEL, id) ? 1 : 0),
    teamPage: async (team) => hits(SPECS.teamPage(team)),
    teamStatusNewest: async (team, status) => hits(SPECS.teamStatusNewest(team, status)),
    createdRange: async (from, to) => hits(SPECS.createdRange(from, to)),
    countTeam: async (team) => engine.countQuery!(SPECS.teamFilter(team)),
    countByStatus: async () => count(SPECS.countByStatus()),
    search: async (words) => hits(SPECS.search(words)),
    searchInTeam: async (words, team) => hits(SPECS.searchInTeam(words, team)),
    setStatus: (id, status) => apply([{ op: "patch", model: MODEL, id, fields: { status } }]),
    async storageBytes() {
      return 0;
    },
    async close() {
      (engine as RustEngine | undefined)?.raw.free?.();
    },
  };
}
