/**
 * RFC 0002 Phase 6: optional low-latency `WalStore`s on an external database,
 * for multi-node deployments that already run one.
 *
 * Both stores keep one row or item per committed batch plus a fence record
 * per workspace. `recover(epoch)` raises the fence to `epoch`; an append from
 * an older epoch is rejected in the same atomic step that would have stored
 * it, so a stale owner gets `"fenced"` and can never slip a batch in after
 * the new owner has read the log.
 *
 * Appends may be pipelined. `recover` therefore returns only the batches that
 * are contiguous in `seq` from the trimmed/flushed point: a batch past a hole
 * was never acknowledged.
 *
 * The drivers are passed in (`PgPoolLike`, `DynamoDbClientLike`); this module
 * imports none. `MockPgPool` and `MockDynamoDbClient` implement exactly the
 * statements and expressions used here, for the conformance suite.
 */

import type { WalBatch, WalStore } from "./host-adapters.ts";
import { WalFencedError, walJsonParse, walJsonStringify } from "./epoch-wal.ts";

/** The hot tail after a cursor: contiguous from the oldest batch still stored, which a trim may have moved past `afterSeq`. */
function tailAfter(batches: WalBatch[], afterSeq: number): WalBatch[] {
  const wanted = batches.filter((b) => b.lastSeq > afterSeq);
  if (wanted.length === 0) return [];
  const oldest = Math.min(...wanted.map((b) => b.firstSeq));
  return contiguousAfter(wanted, Math.max(afterSeq, oldest - 1));
}

/** Batches contiguous in `seq` after `afterSeq`, dropping duplicates and everything past the first hole. */
function contiguousAfter(batches: WalBatch[], afterSeq: number): WalBatch[] {
  const sorted = batches.slice().sort((a, b) => a.firstSeq - b.firstSeq || a.epoch - b.epoch || a.batchNum - b.batchNum);
  const out: WalBatch[] = [];
  let last = afterSeq;
  for (const b of sorted) {
    if (b.lastSeq <= last) continue;
    if (b.firstSeq > last + 1) break;
    out.push(b);
    last = b.lastSeq;
  }
  return out;
}

// -----------------------------------------------------------------------------
// Postgres
// -----------------------------------------------------------------------------

export interface PgQueryResultLike<R = Record<string, unknown>> {
  rows: R[];
  rowCount?: number | null;
}

/**
 * Minimal Postgres driver interface (RFC 0001 section 7.4): `pg.Pool`, a
 * Hyperdrive-backed client and `@neondatabase/serverless` all satisfy it.
 * Each `query` call must run as its own statement in autocommit at
 * `READ COMMITTED` (the Postgres default).
 */
export interface PgPoolLike {
  query<R = Record<string, unknown>>(text: string, params?: unknown[]): Promise<PgQueryResultLike<R>>;
}

/** Schema of the Postgres WAL. Run once per database; every statement is idempotent. */
export const POSTGRES_WAL_DDL = `
CREATE TABLE IF NOT EXISTS sb_wal_fence (
  workspace_key  TEXT    PRIMARY KEY,
  epoch          BIGINT  NOT NULL,
  trimmed_seq    BIGINT  NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS sb_wal (
  workspace_key  TEXT    NOT NULL,
  epoch          BIGINT  NOT NULL,
  batch_num      BIGINT  NOT NULL,
  batch_id       TEXT    NOT NULL,
  first_seq      BIGINT  NOT NULL,
  last_seq       BIGINT  NOT NULL,
  batch_json     TEXT    NOT NULL,
  created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (workspace_key, epoch, batch_num)
);

CREATE INDEX IF NOT EXISTS sb_wal_last_seq ON sb_wal (workspace_key, last_seq);
`;

/**
 * The statements `PostgresWalStore` runs. `append` locks the fence row
 * `FOR SHARE`, so it waits for a concurrent fence raise and then sees the new
 * epoch; `fence` updates that row, so it waits for every append in flight.
 */
export const POSTGRES_WAL_SQL = {
  ensureFence: `INSERT INTO sb_wal_fence (workspace_key, epoch, trimmed_seq) VALUES ($1, $2::bigint, 0)
ON CONFLICT (workspace_key) DO NOTHING`,
  append: `WITH fence AS (
  SELECT epoch FROM sb_wal_fence WHERE workspace_key = $1 FOR SHARE
)
INSERT INTO sb_wal (workspace_key, epoch, batch_num, batch_id, first_seq, last_seq, batch_json)
SELECT $1, $2::bigint, $3::bigint, $4, $5::bigint, $6::bigint, $7 FROM fence WHERE fence.epoch <= $2::bigint
ON CONFLICT (workspace_key, epoch, batch_num) DO NOTHING
RETURNING batch_id`,
  check: `SELECT
  (SELECT epoch FROM sb_wal_fence WHERE workspace_key = $1) AS fence_epoch,
  (SELECT batch_id FROM sb_wal WHERE workspace_key = $1 AND epoch = $2::bigint AND batch_num = $3::bigint) AS batch_id`,
  fence: `INSERT INTO sb_wal_fence (workspace_key, epoch, trimmed_seq) VALUES ($1, $2::bigint, 0)
ON CONFLICT (workspace_key) DO UPDATE SET epoch = GREATEST(sb_wal_fence.epoch, EXCLUDED.epoch)
RETURNING epoch, trimmed_seq`,
  read: `SELECT batch_json FROM sb_wal
WHERE workspace_key = $1 AND epoch <= $2::bigint AND last_seq > $3::bigint
ORDER BY first_seq, epoch, batch_num`,
  markTrimmed: `INSERT INTO sb_wal_fence (workspace_key, epoch, trimmed_seq) VALUES ($1, 0, $2::bigint)
ON CONFLICT (workspace_key) DO UPDATE SET trimmed_seq = GREATEST(sb_wal_fence.trimmed_seq, EXCLUDED.trimmed_seq)`,
  trim: `DELETE FROM sb_wal WHERE workspace_key = $1 AND last_seq <= $2::bigint`,
} as const;

export interface ExternalWalOptions {
  /** Attempts for an append whose outcome is unknown (default 4). */
  retryAttempts?: number;
  now?: () => number;
}

export class PostgresWalStore implements WalStore {
  readonly pool: PgPoolLike;
  readonly workspaceKey: string;
  private readonly _opts: ExternalWalOptions;

  constructor(pool: PgPoolLike, workspaceKey: string, options: ExternalWalOptions = {}) {
    this.pool = pool;
    this.workspaceKey = workspaceKey;
    this._opts = options;
  }

  /** Create the tables (idempotent). */
  async ensureSchema(): Promise<void> {
    for (const statement of POSTGRES_WAL_DDL.split(";")) {
      if (statement.trim()) await this.pool.query(statement);
    }
  }

  async append(epoch: number, batchNum: number, batch: WalBatch): Promise<"ok" | "fenced"> {
    const stored: WalBatch = { ...batch, epoch, batchNum, createdAtMs: batch.createdAtMs ?? (this._opts.now ?? Date.now)() };
    const params = [this.workspaceKey, epoch, batchNum, batch.batchId, batch.firstSeq, batch.lastSeq, walJsonStringify(stored)];
    const attempts = this._opts.retryAttempts ?? 4;
    let lastError: unknown;
    for (let attempt = 1; attempt <= attempts; attempt++) {
      try {
        const res = await this.pool.query<{ batch_id: string }>(POSTGRES_WAL_SQL.append, params);
        if (res.rows.length > 0) return "ok";
      } catch (err) {
        lastError = err; // the insert may have committed: the check below decides
      }
      const check = await this.pool.query<{ fence_epoch: unknown; batch_id: string | null }>(POSTGRES_WAL_SQL.check, [
        this.workspaceKey,
        epoch,
        batchNum,
      ]);
      const row = check.rows[0];
      if (row?.batch_id != null) return row.batch_id === batch.batchId ? "ok" : "fenced";
      if (row?.fence_epoch == null) {
        // First write of a workspace that was never recovered: create its fence and try again.
        await this.pool.query(POSTGRES_WAL_SQL.ensureFence, [this.workspaceKey, epoch]);
        continue;
      }
      if (Number(row.fence_epoch) > epoch) return "fenced";
    }
    throw lastError ?? new Error(`could not append WAL batch ${batchNum} of epoch ${epoch}`);
  }

  async recover(epoch: number, _manifestEpoch: number, flushedSeq: number): Promise<WalBatch[]> {
    const fence = await this.pool.query<{ epoch: unknown; trimmed_seq: unknown }>(POSTGRES_WAL_SQL.fence, [
      this.workspaceKey,
      epoch,
    ]);
    const row = fence.rows[0];
    if (row && Number(row.epoch) > epoch) {
      throw new WalFencedError(`WAL of ${this.workspaceKey} is fenced at epoch ${Number(row.epoch)}`);
    }
    const start = Math.max(flushedSeq, Number(row?.trimmed_seq ?? 0));
    const res = await this.pool.query<{ batch_json: string }>(POSTGRES_WAL_SQL.read, [this.workspaceKey, epoch, start]);
    return contiguousAfter(
      res.rows.map((r) => walJsonParse<WalBatch>(r.batch_json)),
      start,
    );
  }

  async trim(upToSeq: number): Promise<void> {
    // The watermark first: a recovery between the two statements must not mistake the hole for a lost batch.
    await this.pool.query(POSTGRES_WAL_SQL.markTrimmed, [this.workspaceKey, upToSeq]);
    await this.pool.query(POSTGRES_WAL_SQL.trim, [this.workspaceKey, upToSeq]);
  }

  async readFrom(afterSeq: number): Promise<WalBatch[]> {
    const res = await this.pool.query<{ batch_json: string }>(POSTGRES_WAL_SQL.read, [
      this.workspaceKey,
      Number.MAX_SAFE_INTEGER,
      afterSeq,
    ]);
    return tailAfter(res.rows.map((r) => walJsonParse<WalBatch>(r.batch_json)), afterSeq);
  }
}

interface MockPgRow {
  workspace_key: string;
  epoch: number;
  batch_num: number;
  batch_id: string;
  first_seq: number;
  last_seq: number;
  batch_json: string;
}

/**
 * In-memory `PgPoolLike` that understands exactly `POSTGRES_WAL_SQL` and
 * `POSTGRES_WAL_DDL`, each statement applied atomically. It checks the
 * store's logic, not the SQL text: that needs a real Postgres.
 */
export class MockPgPool implements PgPoolLike {
  readonly fences = new Map<string, { epoch: number; trimmed_seq: number }>();
  readonly rows: MockPgRow[] = [];
  queries: string[] = [];
  private readonly _faults: Array<{ sql: string; when: "before" | "after"; times: number }> = [];

  /** Make the next `times` runs of `sql` throw, before or after the statement is applied. */
  failNext(sql: string, when: "before" | "after", times = 1): void {
    this._faults.push({ sql, when, times });
  }

  async query<R = Record<string, unknown>>(text: string, params: unknown[] = []): Promise<PgQueryResultLike<R>> {
    this.queries.push(text);
    const fault = this._faults.find((f) => f.sql === text);
    if (fault && --fault.times <= 0) this._faults.splice(this._faults.indexOf(fault), 1);
    if (fault?.when === "before") throw new Error("mock pg: connection lost before the statement ran");
    const rows = this.run(text, params);
    if (fault?.when === "after") throw new Error("mock pg: connection lost after the statement ran");
    return { rows: rows as R[], rowCount: rows.length };
  }

  private run(text: string, p: unknown[]): unknown[] {
    const ws = p[0] as string;
    const num = (i: number) => Number(p[i]);
    switch (text) {
      case POSTGRES_WAL_SQL.ensureFence:
        if (!this.fences.has(ws)) this.fences.set(ws, { epoch: num(1), trimmed_seq: 0 });
        return [];
      case POSTGRES_WAL_SQL.append: {
        const fence = this.fences.get(ws);
        if (!fence || fence.epoch > num(1)) return [];
        if (this.rows.some((r) => r.workspace_key === ws && r.epoch === num(1) && r.batch_num === num(2))) return [];
        this.rows.push({
          workspace_key: ws,
          epoch: num(1),
          batch_num: num(2),
          batch_id: p[3] as string,
          first_seq: num(4),
          last_seq: num(5),
          batch_json: p[6] as string,
        });
        return [{ batch_id: p[3] }];
      }
      case POSTGRES_WAL_SQL.check: {
        const row = this.rows.find((r) => r.workspace_key === ws && r.epoch === num(1) && r.batch_num === num(2));
        // BIGINT comes back as a string from node-postgres.
        return [{ fence_epoch: this.fences.has(ws) ? String(this.fences.get(ws)!.epoch) : null, batch_id: row?.batch_id ?? null }];
      }
      case POSTGRES_WAL_SQL.fence: {
        const fence = this.fences.get(ws) ?? { epoch: 0, trimmed_seq: 0 };
        fence.epoch = Math.max(fence.epoch, num(1));
        this.fences.set(ws, fence);
        return [{ epoch: String(fence.epoch), trimmed_seq: String(fence.trimmed_seq) }];
      }
      case POSTGRES_WAL_SQL.read:
        return this.rows
          .filter((r) => r.workspace_key === ws && r.epoch <= num(1) && r.last_seq > num(2))
          .sort((a, b) => a.first_seq - b.first_seq || a.epoch - b.epoch || a.batch_num - b.batch_num)
          .map((r) => ({ batch_json: r.batch_json }));
      case POSTGRES_WAL_SQL.markTrimmed: {
        const fence = this.fences.get(ws) ?? { epoch: 0, trimmed_seq: 0 };
        fence.trimmed_seq = Math.max(fence.trimmed_seq, num(1));
        this.fences.set(ws, fence);
        return [];
      }
      case POSTGRES_WAL_SQL.trim: {
        for (let i = this.rows.length - 1; i >= 0; i--) {
          const r = this.rows[i]!;
          if (r.workspace_key === ws && r.last_seq <= num(1)) this.rows.splice(i, 1);
        }
        return [];
      }
      default:
        if (/^\s*CREATE (TABLE|INDEX) IF NOT EXISTS sb_wal/.test(text)) return [];
        throw new Error(`MockPgPool: unsupported statement: ${text.slice(0, 60)}`);
    }
  }
}

// -----------------------------------------------------------------------------
// DynamoDB
// -----------------------------------------------------------------------------

export type DynamoDbItem = Record<string, unknown>;

interface DynamoDbExpression {
  ConditionExpression?: string;
  ExpressionAttributeNames?: Record<string, string>;
  ExpressionAttributeValues?: Record<string, unknown>;
}

export interface DynamoDbPutInput extends DynamoDbExpression {
  TableName: string;
  Item: DynamoDbItem;
}

export interface DynamoDbQueryInput {
  TableName: string;
  KeyConditionExpression: string;
  ExpressionAttributeNames?: Record<string, string>;
  ExpressionAttributeValues: Record<string, unknown>;
  ConsistentRead?: boolean;
  ExclusiveStartKey?: DynamoDbItem;
  Limit?: number;
}

export interface DynamoDbBatchWriteInput {
  RequestItems: Record<string, Array<{ DeleteRequest?: { Key: DynamoDbItem }; PutRequest?: { Item: DynamoDbItem } }>>;
}

export interface DynamoDbTransactWriteInput {
  TransactItems: Array<{
    Put?: DynamoDbPutInput;
    ConditionCheck?: DynamoDbExpression & { TableName: string; Key: DynamoDbItem; ConditionExpression: string };
    Delete?: DynamoDbExpression & { TableName: string; Key: DynamoDbItem };
  }>;
}

/**
 * Minimal DynamoDB interface with plain JavaScript values, the shape of the
 * AWS SDK v3 document client (`put`, `query`, `batchWrite`, `transactWrite`).
 * A failed condition must reject with an error named
 * `ConditionalCheckFailedException`; a cancelled transaction with one named
 * `TransactionCanceledException` carrying `CancellationReasons[].Code`.
 */
export interface DynamoDbClientLike {
  putItem(input: DynamoDbPutInput): Promise<unknown>;
  query(input: DynamoDbQueryInput): Promise<{ Items?: DynamoDbItem[]; LastEvaluatedKey?: DynamoDbItem }>;
  batchWrite(input: DynamoDbBatchWriteInput): Promise<{ UnprocessedItems?: DynamoDbBatchWriteInput["RequestItems"] } | void>;
  transactWrite(input: DynamoDbTransactWriteInput): Promise<unknown>;
}

const pad10 = (n: number) => String(n).padStart(10, "0");

/** Partition key of a workspace's WAL items (RFC 0001 section 8.1 layout). */
export function dynamoWalPartitionKey(workspaceKey: string): string {
  return `WS#${workspaceKey}#WAL`;
}

export function dynamoWalBatchSortKey(epoch: number, batchNum: number): string {
  return `B#${pad10(epoch)}#${pad10(batchNum)}`;
}

const FENCE_SK = "FENCE";
const TRIM_SK = "TRIM";

function errorName(err: unknown): string {
  return (err as { name?: string } | null)?.name ?? "";
}

/**
 * `WalStore` on one DynamoDB table (`PK`, `SK` string keys). A batch is one
 * item, so it must fit DynamoDB's 400 KB item limit; keep the owner's batch
 * byte cap below that.
 *
 * An append is a two-item transaction: a condition check that the fence item
 * still allows this epoch, and a put of the batch with
 * `attribute_not_exists(SK)`.
 */
export class DynamoDbWalStore implements WalStore {
  readonly client: DynamoDbClientLike;
  readonly tableName: string;
  readonly workspaceKey: string;
  private readonly _pk: string;
  private readonly _opts: ExternalWalOptions;

  constructor(client: DynamoDbClientLike, tableName: string, workspaceKey: string, options: ExternalWalOptions = {}) {
    this.client = client;
    this.tableName = tableName;
    this.workspaceKey = workspaceKey;
    this._pk = dynamoWalPartitionKey(workspaceKey);
    this._opts = options;
  }

  async append(epoch: number, batchNum: number, batch: WalBatch): Promise<"ok" | "fenced"> {
    const stored: WalBatch = { ...batch, epoch, batchNum, createdAtMs: batch.createdAtMs ?? (this._opts.now ?? Date.now)() };
    const sk = dynamoWalBatchSortKey(epoch, batchNum);
    const attempts = this._opts.retryAttempts ?? 4;
    let lastError: unknown;
    for (let attempt = 1; attempt <= attempts; attempt++) {
      try {
        await this.client.transactWrite({
          TransactItems: [
            {
              ConditionCheck: {
                TableName: this.tableName,
                Key: { PK: this._pk, SK: FENCE_SK },
                ConditionExpression: "attribute_exists(PK) AND #e <= :e",
                ExpressionAttributeNames: { "#e": "epoch" },
                ExpressionAttributeValues: { ":e": epoch },
              },
            },
            {
              Put: {
                TableName: this.tableName,
                Item: {
                  PK: this._pk,
                  SK: sk,
                  epoch,
                  batchNum,
                  batchId: batch.batchId,
                  firstSeq: batch.firstSeq,
                  lastSeq: batch.lastSeq,
                  batchJson: walJsonStringify(stored),
                },
                ConditionExpression: "attribute_not_exists(SK)",
              },
            },
          ],
        });
        return "ok";
      } catch (err) {
        lastError = err;
      }
      // Cancelled, or the outcome is unknown: the stored items decide.
      const existing = await this.getItem(sk);
      if (existing) return existing.batchId === batch.batchId ? "ok" : "fenced";
      const fence = await this.getItem(FENCE_SK);
      if (!fence) {
        // First write of a workspace that was never recovered.
        await this.putIf({ PK: this._pk, SK: FENCE_SK, epoch }, "attribute_not_exists(PK)");
        continue;
      }
      if (Number(fence.epoch) > epoch) return "fenced";
      // A transaction conflict, a lost connection, or a fence that was just created: try again.
    }
    throw lastError ?? new Error(`could not append WAL batch ${batchNum} of epoch ${epoch}`);
  }

  async recover(epoch: number, _manifestEpoch: number, flushedSeq: number): Promise<WalBatch[]> {
    const raised = await this.putIf(
      { PK: this._pk, SK: FENCE_SK, epoch },
      "attribute_not_exists(PK) OR #e <= :e",
      { "#e": "epoch" },
      { ":e": epoch },
    );
    if (!raised) throw new WalFencedError(`WAL of ${this.workspaceKey} is fenced above epoch ${epoch}`);
    const trimmed = Number((await this.getItem(TRIM_SK))?.trimmedSeq ?? 0);
    const start = Math.max(flushedSeq, trimmed);
    const batches = (await this.batchItems())
      .filter((i) => Number(i.epoch) <= epoch && Number(i.lastSeq) > start)
      .map((i) => walJsonParse<WalBatch>(i.batchJson as string));
    return contiguousAfter(batches, start);
  }

  async trim(upToSeq: number): Promise<void> {
    await this.putIf(
      { PK: this._pk, SK: TRIM_SK, trimmedSeq: upToSeq },
      "attribute_not_exists(PK) OR #t < :t",
      { "#t": "trimmedSeq" },
      { ":t": upToSeq },
    );
    const doomed = (await this.batchItems()).filter((i) => Number(i.lastSeq) <= upToSeq);
    for (let i = 0; i < doomed.length; i += 25) {
      let requests = doomed.slice(i, i + 25).map((item) => ({ DeleteRequest: { Key: { PK: item.PK, SK: item.SK } } }));
      for (let attempt = 0; requests.length > 0 && attempt < 8; attempt++) {
        const res = await this.client.batchWrite({ RequestItems: { [this.tableName]: requests } });
        requests = ((res && res.UnprocessedItems?.[this.tableName]) ?? []) as typeof requests;
      }
      if (requests.length > 0) throw new Error("DynamoDB kept returning unprocessed WAL deletes");
    }
  }

  async readFrom(afterSeq: number): Promise<WalBatch[]> {
    const batches = (await this.batchItems())
      .filter((i) => Number(i.lastSeq) > afterSeq)
      .map((i) => walJsonParse<WalBatch>(i.batchJson as string));
    return tailAfter(batches, afterSeq);
  }

  /** Conditional put. `false` when the condition failed. */
  private async putIf(
    item: DynamoDbItem,
    condition: string,
    names?: Record<string, string>,
    values?: Record<string, unknown>,
  ): Promise<boolean> {
    try {
      await this.client.putItem({
        TableName: this.tableName,
        Item: item,
        ConditionExpression: condition,
        ...(names ? { ExpressionAttributeNames: names } : {}),
        ...(values ? { ExpressionAttributeValues: values } : {}),
      });
      return true;
    } catch (err) {
      if (errorName(err) === "ConditionalCheckFailedException") return false;
      throw err;
    }
  }

  private async getItem(sk: string): Promise<DynamoDbItem | null> {
    const res = await this.client.query({
      TableName: this.tableName,
      KeyConditionExpression: "PK = :pk AND SK = :sk",
      ExpressionAttributeValues: { ":pk": this._pk, ":sk": sk },
      ConsistentRead: true,
    });
    return res.Items?.[0] ?? null;
  }

  private async batchItems(): Promise<DynamoDbItem[]> {
    const out: DynamoDbItem[] = [];
    let startKey: DynamoDbItem | undefined;
    do {
      const res = await this.client.query({
        TableName: this.tableName,
        KeyConditionExpression: "PK = :pk AND begins_with(SK, :sk)",
        ExpressionAttributeValues: { ":pk": this._pk, ":sk": "B#" },
        ConsistentRead: true,
        ...(startKey ? { ExclusiveStartKey: startKey } : {}),
      });
      out.push(...(res.Items ?? []));
      startKey = res.LastEvaluatedKey;
    } while (startKey);
    return out;
  }
}

class MockDynamoError extends Error {
  CancellationReasons?: Array<{ Code: string }>;
  constructor(name: string, reasons?: Array<{ Code: string }>) {
    super(name);
    this.name = name;
    if (reasons) this.CancellationReasons = reasons;
  }
}

/**
 * In-memory `DynamoDbClientLike`. It evaluates the condition and key
 * expressions this module uses (`attribute_exists`, `attribute_not_exists`,
 * `<`, `<=`, `=`, `begins_with`, joined by `AND` / `OR`), applies each call
 * atomically, and pages `query` results by `pageSize`.
 */
export class MockDynamoDbClient implements DynamoDbClientLike {
  /** Items per `query` page (default: no paging). */
  pageSize = 0;
  calls = { putItem: 0, query: 0, batchWrite: 0, transactWrite: 0 };
  private readonly _tables = new Map<string, Map<string, DynamoDbItem>>();
  private readonly _faults: Array<{ op: keyof MockDynamoDbClient["calls"]; when: "before" | "after"; times: number }> = [];

  /** Make the next `times` calls of `op` throw, before or after they are applied. */
  failNext(op: keyof MockDynamoDbClient["calls"], when: "before" | "after", times = 1): void {
    this._faults.push({ op, when, times });
  }

  items(tableName: string): DynamoDbItem[] {
    return Array.from(this.table(tableName).values());
  }

  private table(name: string): Map<string, DynamoDbItem> {
    let t = this._tables.get(name);
    if (!t) {
      t = new Map();
      this._tables.set(name, t);
    }
    return t;
  }

  private static keyOf(item: DynamoDbItem): string {
    return `${String(item.PK)}\u0000${String(item.SK)}`;
  }

  private async faulty<T>(op: keyof MockDynamoDbClient["calls"], fn: () => T): Promise<T> {
    this.calls[op]++;
    const fault = this._faults.find((f) => f.op === op);
    if (fault && --fault.times <= 0) this._faults.splice(this._faults.indexOf(fault), 1);
    if (fault?.when === "before") throw new MockDynamoError("NetworkingError");
    const result = fn();
    if (fault?.when === "after") throw new MockDynamoError("NetworkingError");
    return result;
  }

  private static check(item: DynamoDbItem | undefined, expr: DynamoDbExpression): boolean {
    if (!expr.ConditionExpression) return true;
    const name = (token: string) => expr.ExpressionAttributeNames?.[token] ?? token;
    const atom = (text: string): boolean => {
      const t = text.trim();
      let m = /^attribute_(not_)?exists\((\S+)\)$/.exec(t);
      if (m) {
        const exists = item !== undefined && item[name(m[2]!)] !== undefined;
        return m[1] ? !exists : exists;
      }
      m = /^(\S+)\s*(<=|<|=)\s*(:\S+)$/.exec(t);
      if (m) {
        const left = item?.[name(m[1]!)];
        const right = expr.ExpressionAttributeValues?.[m[3]!];
        if (left === undefined || right === undefined) return false;
        if (m[2] === "=") return left === right;
        return m[2] === "<" ? (left as number) < (right as number) : (left as number) <= (right as number);
      }
      throw new Error(`MockDynamoDbClient: unsupported condition: ${t}`);
    };
    return expr.ConditionExpression.split(/\s+OR\s+/).some((clause) => clause.split(/\s+AND\s+/).every(atom));
  }

  putItem(input: DynamoDbPutInput): Promise<unknown> {
    return this.faulty("putItem", () => {
      const table = this.table(input.TableName);
      const key = MockDynamoDbClient.keyOf(input.Item);
      if (!MockDynamoDbClient.check(table.get(key), input)) throw new MockDynamoError("ConditionalCheckFailedException");
      table.set(key, { ...input.Item });
      return {};
    });
  }

  query(input: DynamoDbQueryInput): Promise<{ Items?: DynamoDbItem[]; LastEvaluatedKey?: DynamoDbItem }> {
    return this.faulty("query", () => {
      const v = input.ExpressionAttributeValues;
      const m = /^PK = (:\w+)(?: AND (?:SK = (:\w+)|begins_with\(SK, (:\w+)\)))?$/.exec(input.KeyConditionExpression.trim());
      if (!m) throw new Error(`MockDynamoDbClient: unsupported key condition: ${input.KeyConditionExpression}`);
      const pk = v[m[1]!];
      let items = Array.from(this.table(input.TableName).values()).filter((i) => i.PK === pk);
      if (m[2]) items = items.filter((i) => i.SK === v[m[2]!]);
      if (m[3]) items = items.filter((i) => String(i.SK).startsWith(String(v[m[3]!])));
      items.sort((a, b) => (String(a.SK) < String(b.SK) ? -1 : 1));
      if (input.ExclusiveStartKey) {
        const after = String(input.ExclusiveStartKey.SK);
        items = items.filter((i) => String(i.SK) > after);
      }
      const limit = input.Limit ?? (this.pageSize > 0 ? this.pageSize : items.length);
      const page = items.slice(0, limit).map((i) => ({ ...i }));
      const last = page[page.length - 1];
      return {
        Items: page,
        ...(items.length > page.length && last ? { LastEvaluatedKey: { PK: last.PK, SK: last.SK } } : {}),
      };
    });
  }

  batchWrite(input: DynamoDbBatchWriteInput): Promise<{ UnprocessedItems?: DynamoDbBatchWriteInput["RequestItems"] }> {
    return this.faulty("batchWrite", () => {
      for (const [tableName, requests] of Object.entries(input.RequestItems)) {
        if (requests.length > 25) throw new MockDynamoError("ValidationException");
        const table = this.table(tableName);
        for (const r of requests) {
          if (r.DeleteRequest) table.delete(MockDynamoDbClient.keyOf(r.DeleteRequest.Key));
          if (r.PutRequest) table.set(MockDynamoDbClient.keyOf(r.PutRequest.Item), { ...r.PutRequest.Item });
        }
      }
      return {};
    });
  }

  transactWrite(input: DynamoDbTransactWriteInput): Promise<unknown> {
    return this.faulty("transactWrite", () => {
      const reasons = input.TransactItems.map((t) => {
        const op = t.Put ?? t.ConditionCheck ?? t.Delete!;
        const key = MockDynamoDbClient.keyOf(t.Put ? t.Put.Item : (t.ConditionCheck ?? t.Delete!).Key);
        return { Code: MockDynamoDbClient.check(this.table(op.TableName).get(key), op) ? "None" : "ConditionalCheckFailed" };
      });
      if (reasons.some((r) => r.Code !== "None")) throw new MockDynamoError("TransactionCanceledException", reasons);
      for (const t of input.TransactItems) {
        if (t.Put) this.table(t.Put.TableName).set(MockDynamoDbClient.keyOf(t.Put.Item), { ...t.Put.Item });
        if (t.Delete) this.table(t.Delete.TableName).delete(MockDynamoDbClient.keyOf(t.Delete.Key));
      }
      return {};
    });
  }
}
