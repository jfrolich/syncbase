/* tslint:disable */
/* eslint-disable */

/**
 * Stateful Rust database engine exposed to both browser OPFS Workers and
 * Cloudflare Durable Objects / Workers.
 */
export class WasmEngine {
    free(): void;
    [Symbol.dispose](): void;
    /**
     * Drop the running job and what it wrote (a flush keeps its frozen
     * memtable for the next flush).
     */
    abandonJob(): void;
    /**
     * Grouped aggregate over the named fork overlay.
     */
    aggregateInOverlayJson(overlay: string, spec_json: string, filter_json?: string | null): string;
    /**
     * Grouped aggregate (`QuerySpec.aggregate`) over the optimistic view:
     * JSON `AggregateResult`.
     */
    aggregateJson(spec_json: string, filter_json?: string | null): string;
    applyLocalToOverlay(name: string, client_event_id: string, op_json: string): string;
    applyLocal(client_event_id: string, op_json: string): string;
    applyServerBatch(batch_json: string, completions?: Uint8Array | number[] | null): string;
    /**
     * Start merging snapshot rows (a rows frame) in slices (`ingestStep`).
     * The frame is taken by value: one copy in WebAssembly memory, not two
     * (RFC 0004 section 10.8).
     */
    beginHydrate(rows: Uint8Array | number[], head_seq?: bigint | null): void;
    /**
     * Start a load (`SyncbaseEngine::begin_load`): an empty engine to fill beside this one, and
     * then to give to `finishLoad`, or to `discardLoad`. Begin it before fetching.
     */
    beginLoad(): WasmEngine;
    /**
     * Start applying a server batch in slices (`ingestStep`); an engine
     * host does this for a large batch so queries run between slices.
     */
    beginServerBatch(batch_json: string): void;
    /**
     * Whether a load begun at `token` may go on: `false` after a clear, a purge or another load.
     */
    checkLoad(token: bigint): boolean;
    /**
     * Whether rows fetched since `token` may go in: `false` after a clear, a purge or a load, or
     * when the server took away too many rows to remember. A row that it took away meanwhile stays
     * out by itself.
     */
    checkRead(token: bigint): boolean;
    /**
     * Fold the replay log into one checkpoint of the whole memtable
     * (`SyncbaseEngine::checkpoint_memtable`).
     */
    checkpointMemtable(): void;
    /**
     * Forget everything saved: the rows, what they cover and the pending writes, which
     * `takeDroppedWrites` reports. Drafts keep theirs.
     */
    clear(): void;
    commitAuthoritative(client_event_id: string | null | undefined, op_json: string): string;
    compactAll(tombstone_watermark: bigint): string | undefined;
    /**
     * Every row of a bootstrap of the groups `groupsJson` is in.
     */
    complete(groups_json: string): void;
    /**
     * The hello named the groups `givenJson` of those asked for: the rows of others go. Returns
     * whether the host must load again (`SyncbaseEngine::lacks_groups`).
     */
    confirmGroups(asked_json: string, given_json: string): boolean;
    countIndex(model: string, index_name: string, key_value: string, filter_json?: string | null): number;
    /**
     * Number of rows matching `spec.filter` in the named fork overlay.
     */
    countQueryInOverlayJson(overlay: string, spec_json: string, filter_json?: string | null): number;
    /**
     * Number of rows matching `spec.filter` over the optimistic view.
     */
    countQueryJson(spec_json: string, filter_json?: string | null): number;
    /**
     * The rows of this list are all in; it is the one used last.
     */
    coverSlice(model: string, index: string, key: string): void;
    /**
     * What the replica holds (`Coverage` JSON).
     */
    coverage(): string;
    /**
     * Whether an answer for the groups `givenJson` covers all that the replica holds. One that
     * covers fewer must not go in (`SyncbaseEngine::covers_groups`).
     */
    coversGroups(given_json: string): boolean;
    createOverlay(name: string, from_optimistic: boolean): void;
    /**
     * `Coverage::cursors` (JSON).
     */
    cursors(): string;
    discardLoad(): void;
    discardOverlay(name: string): boolean;
    /**
     * Forget that the lists `slicesJson` (`[model, index, key][]`) are whole; their rows stay.
     */
    dropSlices(slices_json: string): void;
    /**
     * Kind of the job the engine wants next when none runs (`flush` of a
     * frozen memtable, `indexMerge`, `checkpoint`), if any.
     */
    dueJob(): string | undefined;
    /**
     * Durably evict exact rows (`keysJson`: JSON `RowKey[]`); returns affected rows JSON.
     */
    evictRows(keys_json: string): string;
    /**
     * `EXPLAIN` / `EXPLAIN ANALYZE` over the named fork overlay.
     */
    explainInOverlayJson(overlay: string, spec_json: string, filter_json: string | null | undefined, analyze: boolean): string;
    /**
     * `EXPLAIN` (or `EXPLAIN ANALYZE` when `analyze`) over the optimistic
     * view: JSON `ExplainReport` plus a rendered `text` field.
     */
    explainJson(spec_json: string, filter_json: string | null | undefined, analyze: boolean): string;
    /**
     * All confirmed rows as a rows frame (`syncbase_core::encode_rows`).
     */
    exportConfirmedRows(include_tombstones?: boolean | null): Uint8Array;
    /**
     * The bytes of one stored object.
     */
    exportObject(key: string): Uint8Array;
    exportSegment(segment_id: string): Uint8Array;
    /**
     * Show the rows of `load` instead of this engine's, in one step. Throws `stale: …` when a
     * clear, a purge or another load came in between.
     */
    finishLoad(load: WasmEngine): void;
    /**
     * Flush the confirmed memtable into an immutable segment and return its
     * JSON metadata (call `exportSegment(id)` to persist bytes to OPFS or R2).
     */
    flushL0(): string | undefined;
    getConfirmed(model: string, id: string): Uint8Array | undefined;
    getInOverlay(name: string, model: string, id: string): Uint8Array | undefined;
    /**
     * Confirmed row (no overlays) including tombstones, in the row codec.
     */
    getRawConfirmed(model: string, id: string): Uint8Array | undefined;
    get(model: string, id: string): Uint8Array | undefined;
    /**
     * `Coverage::groups` (JSON), or `undefined` before the first bootstrap is whole.
     */
    groups(): string | undefined;
    headSeq(): bigint;
    /**
     * Whether the rows of this list are all in.
     */
    holdsSlice(model: string, index: string, key: string): boolean;
    /**
     * Merge snapshot rows (`rows`: a rows frame, `syncbase_core::encode_rows`)
     * into confirmed state; returns affected rows JSON.
     */
    hydrateRows(rows: Uint8Array | number[], head_seq?: bigint | null): string;
    importSegment(segment_id: string, level: number, bytes: Uint8Array | number[]): string;
    /**
     * Apply slices of at most `maxSlice` events or rows of the ingest
     * begun last until about `budgetMs` passed (at least one slice).
     * Returns how many rows the slices changed once it is done (a row two
     * slices change counts twice), else `undefined`: the rows themselves
     * reach live tabs as updates. On an error the ingest ends (the slices
     * before it stay applied).
     */
    ingestStep(budget_ms: number, max_slice: number): number | undefined;
    /**
     * The instant models of this schema (JSON) whose rows the replica does not hold whole.
     */
    instantModels(): string;
    /**
     * Whether the replica is a whole bootstrap with every instant model of this schema.
     */
    isComplete(): boolean;
    /**
     * Kind of the running job, if any.
     */
    jobKind(): string | undefined;
    /**
     * Whether the host must load, to hold the groups `askedJson` of those it is `givenJson`
     * (`SyncbaseEngine::lacks_groups`).
     */
    lacksGroups(asked_json: string, given_json: string): boolean;
    listOverlays(): string;
    /**
     * The host asks the server for the subscription again: its page gets no
     * shorter by a server's change until the answer, or `liveUnanswered`.
     */
    liveAsked(tab: number, sub_id: number): void;
    /**
     * Connect tab `tab` (a port); a known id starts over.
     */
    liveConnect(tab: number): void;
    liveDisconnect(tab: number): void;
    /**
     * The subscription's rows are local: the engine answers it from now on.
     */
    liveGoLocal(tab: number, sub_id: number): void;
    /**
     * Whether `tab` has an update to take (`liveTakeUpdate`).
     */
    liveHasUpdate(tab: number): boolean;
    /**
     * Rows `tab` is tracked as holding: JSON `[view | null, RowKey][]`.
     */
    liveHeldRows(tab: number): string;
    /**
     * The subscription's rows are not local yet: no answer until
     * `liveRemoteAnswer` or `liveGoLocal` (RFC 0004 section 6.8). Returns
     * whether it waits (point reads and named overlays never do).
     */
    liveHoldRemote(tab: number, sub_id: number): boolean;
    /**
     * The tab shows a result for the subscription already, from the host
     * before this one: it keeps that until an answer, `liveGoLocal`, or a
     * write that changes the result. Returns whether it does (point reads
     * and named overlays never do).
     */
    liveKeep(tab: number, sub_id: number): boolean;
    /**
     * The replica holds a part of the rows the subscription reads and the
     * server has not answered it yet: the engine runs it on that part, and
     * sends no empty first result, until `liveWindowAnswer` (RFC 0004
     * section 6.8). Returns whether it does (point reads and named overlays
     * never do).
     */
    liveLocalFirst(tab: number, sub_id: number): boolean;
    /**
     * `mutate`: apply an optimistic write once (see
     * `LiveTable::mutate`). Returns the pending mutation JSON to forward
     * to the server, or `undefined` (a re-send or a reject).
     */
    liveMutate(tab: number, local_seq: bigint, client_event_id: string, op_json: string, overlay?: string | null): string | undefined;
    /**
     * `read` (`keysJson`: `RowKey[]`), answered in the next update.
     */
    liveRead(tab: number, req_id: number, view: string | null | undefined, keys_json: string): void;
    /**
     * Refuse a write of a tab, as `liveMutate` does one the engine cannot apply.
     */
    liveReject(tab: number, local_seq: bigint, client_event_id: string, error: string): void;
    /**
     * `release` (`keysJson`: `RowKey[]`) of rows in `view` (none: default).
     */
    liveRelease(tab: number, view: string | null | undefined, keys_json: string): void;
    /**
     * The server's answer for a waiting subscription: `resultJson` a
     * `SubResult` (wire), `rows` a rows frame of the rows it names.
     * Returns whether it was taken (`false`: gone, or local already).
     */
    liveRemoteAnswer(tab: number, sub_id: number, result_json: string, rows: Uint8Array | number[]): boolean;
    /**
     * A fresh run of a subscription request (`SubResult` JSON), what a
     * differential compares live results with.
     */
    liveRunFresh(request_json: string): string;
    /**
     * Bound on the rows a tab is tracked as holding.
     */
    liveSetMaxHeldRows(n: number): void;
    /**
     * Footprint counters (`LiveStats` JSON); `reset` clears them after.
     */
    liveStats(reset: boolean): string;
    /**
     * `subscribe` (`SubscribeRequest` JSON); the result comes with the
     * next `liveTakeUpdate(tab)`.
     */
    liveSubscribe(tab: number, request_json: string): void;
    /**
     * The update frame of `tab` (re-runs its marked subscriptions), or
     * `undefined` when nothing changed for it. With `budgetMs`, it stops
     * re-running subscriptions after about that long (at least one runs)
     * and `liveHasUpdate(tab)` says another part follows.
     */
    liveTakeUpdate(tab: number, budget_ms?: number | null): Uint8Array | undefined;
    /**
     * The server did not answer: the subscription shows what the engine gives.
     */
    liveUnanswered(tab: number, sub_id: number): void;
    liveUnsubscribe(tab: number, sub_id: number): void;
    /**
     * The rows of the server's answer are in the replica, which holds a
     * part of the rows the subscription reads (a window): the engine runs
     * it, with the server's `factsJson` (a `SubResult`: `count`,
     * `aggregate`, `total`, `hasNext`, `nextCursor`). Returns whether it
     * was taken.
     */
    liveWindowAnswer(tab: number, sub_id: number, facts_json: string): boolean;
    manifestJson(): string;
    /**
     * Rows in the active memtable (back-pressure of a host).
     */
    memtableRows(): number;
    missingModels(): string;
    constructor(schema_json: string);
    /**
     * Open a store saved with `storedManifestJson` and the objects of
     * `storedObjectKeys` (`keysJson`, and their bytes in `blobs` in that
     * order): nothing is decoded or indexed again (RFC 0004 section 10.6).
     */
    static openStored(schema_json: string, manifest_json: string, keys_json: string, blobs: Array<any>): WasmEngine;
    /**
     * The writes of the draft `name` (JSON array).
     */
    overlayPending(name: string): string;
    /**
     * `clientEventId`s of the default view's pending writes (JSON array).
     */
    pendingClientEventIds(): string;
    /**
     * Pending optimistic mutations of the default overlay as JSON.
     */
    pendingMutations(): string;
    /**
     * Changes with `pendingMutations`.
     */
    pendingVersion(): number;
    promoteOverlay(name: string): string;
    /**
     * Durably evict confirmed rows outside `allowedGroupsJson` (a JSON string
     * array); returns affected rows JSON.
     */
    purgeUnauthorizedRows(allowed_groups_json: string): string;
    /**
     * Declarative query over the named fork overlay `overlay` (query frame).
     */
    queryInOverlay(overlay: string, spec_json: string, filter_json?: string | null): Uint8Array;
    /**
     * Declarative query (`QuerySpec` JSON) over the optimistic view, as a
     * query frame (see [`query_frame`]).
     */
    query(spec_json: string, filter_json?: string | null): Uint8Array;
    /**
     * Take before fetching rows, and ask `checkRead` before they go in.
     */
    readToken(): bigint;
    /**
     * Release about `max` items of memory finished jobs left; true when
     * nothing is left.
     */
    reclaimStep(max: number): boolean;
    /**
     * Register a command (`JsCommand`): writes and server events naming it
     * expand through `apply`, and pending ones re-expand on every rebase.
     */
    registerCommand(name: string, apply: Function): void;
    replaceScopeConfirmed(models_json: string, scope_id: string, rows: Uint8Array | number[]): string;
    /**
     * This engine was filled with the rows of a replica that covered this (`Coverage` JSON).
     */
    restoreCoverage(coverage_json: string): void;
    scanIndexInOverlay(name: string, model: string, index_name: string, key_value: string, filter_json?: string | null): Uint8Array;
    /**
     * Ordered range scan over a single-field or composite (`\x1f`-joined)
     * index across segments, memtable, and optimistic overlay.
     */
    scanIndexRange(model: string, index_name: string, min_key: string | null | undefined, max_key: string | null | undefined, inclusive_min: boolean, inclusive_max: boolean, limit: number | null | undefined, descending: boolean, filter_json?: string | null): Uint8Array;
    scanIndex(model: string, index_name: string, key_value: string, filter_json?: string | null): Uint8Array;
    scanModelInOverlay(name: string, model: string, filter_json?: string | null): Uint8Array;
    scanModel(model: string, filter_json?: string | null): Uint8Array;
    scanRangeInOverlay(name: string, model: string, start_id?: string | null, end_id?: string | null, limit?: number | null, filter_json?: string | null): Uint8Array;
    scanRange(model: string, start_id?: string | null, end_id?: string | null, limit?: number | null, filter_json?: string | null): Uint8Array;
    scanSyncGroupInOverlay(name: string, sync_group: string, model?: string | null): Uint8Array;
    scanSyncGroup(sync_group: string, model?: string | null): Uint8Array;
    schemaVersion(): number;
    /**
     * Budget of the decoded-block cache in decompressed bytes (0 turns it
     * off; default `syncbase_core::DEFAULT_BLOCK_CACHE_BYTES`).
     */
    setBlockCacheBytes(bytes: number): void;
    /**
     * How far the rows follow the server (`Cursors` JSON).
     */
    setCursors(cursors_json: string): void;
    /**
     * Leave due jobs to the host (`true`) instead of running them inside
     * the write that made them due.
     */
    setDeferJobs(defer: boolean): void;
    /**
     * What the host keeps beside its rows, saved with them.
     */
    setNote(note: string): void;
    /**
     * A client host's partial copy of the server's rows
     * (`SyncbaseEngine::set_replica`): a patch of a row it does not hold
     * makes an incomplete row no read shows until a put or a hydration.
     */
    setReplica(replica: boolean): void;
    /**
     * Keep in-memory rows without postings (`true`) or with them
     * (`false`, the default); queries fail without them
     * (`SyncbaseEngine::set_rows_only`).
     */
    setRowsOnly(rows_only: boolean): void;
    setSchemaVersion(version: number): void;
    /**
     * Keep no WAL and no replay log (`SyncbaseEngine::set_unlogged`): for
     * a store saved and reopened from its flushed state only.
     */
    setUnlogged(unlogged: boolean): void;
    /**
     * `Coverage::slices` (JSON): the lists held whole.
     */
    slices(): string;
    /**
     * Start a resumable job (RFC 0004 section 10.3): `kind` is `flush`,
     * `checkpoint`, `compact` (`arg`: tombstone watermark), `indexMerge`
     * (`arg`: 1 to merge every run), `evict` (`keysJson`: `RowKey[]`) or
     * `due` (whatever `dueJob` names). Returns false when there is nothing
     * to do; throws when a job runs already.
     */
    startJob(kind: string, arg?: number | null, keys_json?: string | null): boolean;
    /**
     * One step of the running job, of about `budgetMs` milliseconds
     * (`performance.now`). Returns JSON `{ state: "idle" | "running" |
     * "done", kind?, phase?, segment?, affected? }` (`phase`: where the step
     * started, for step-length diagnostics); an eviction's publishing step
     * re-runs affected live subscriptions like `evictRows`.
     */
    stepJob(budget_ms: number): string;
    /**
     * The manifest a saved store reopens with (`openStored`): the flushed state, or `undefined`
     * when that is not a whole replica (flush first).
     */
    storedManifestJson(): string | undefined;
    /**
     * The objects that manifest names (JSON array of keys).
     */
    storedObjectKeys(): string;
    /**
     * Unconfirmed writes the engine gave up since the last call, each with its reason
     * (`DroppedWrite[]` JSON), or `undefined`.
     */
    takeDroppedWrites(): string | undefined;
    /**
     * Rows of two partitions with one ID met since the last call (`IdClash[]` JSON), or
     * `undefined`.
     */
    takeIdClashes(): string | undefined;
    /**
     * JSON of the rows the last finished job changed (an eviction's), once.
     */
    takeJobAffected(): string;
    /**
     * Rows of `models` (a JSON array) that no slice of `slices` (`[model, index, key]`) holds, as
     * JSON row keys, the ones that changed last first.
     */
    uncoveredRows(models_json: string, slices_json: string): string;
}

/**
 * An engine manifest (`indexExecutorManifest` JSON) parsed once, for every
 * execution over one version of a storage root's manifest.
 */
export class WasmExecutorManifest {
    free(): void;
    [Symbol.dispose](): void;
    constructor(manifest_json: string);
}

/**
 * Trailers and footers of immutable index files and segments, shared by
 * the executions and merges of one storage root. Never stale.
 */
export class WasmFooterCache {
    free(): void;
    [Symbol.dispose](): void;
    clear(): void;
    /**
     * `segment_footer_bytes`: keep at most about this many decoded bytes of
     * segment footers, dropping the ones used longest ago (absent or 0:
     * keep all). A segment footer lists every data block of its segment, so
     * a store with small blocks has large ones: megabytes each, where a
     * Worker isolate has 128 MB. Index footers are always kept: every query
     * of a model reads all of them.
     */
    constructor(segment_footer_bytes?: number | null);
    /**
     * Drop entries of objects not in `live_keys_json` (objects no manifest
     * names any more).
     */
    retain(live_keys_json: string): void;
    /**
     * Objects with a cached footer.
     */
    size(): number;
}

/**
 * A resumable index query, count or aggregate (RFC 0003 section 9.1)
 * over one or more partitions (storage roots) of a workspace: construct,
 * `addPartition` for each (a workspace without partitions is one), then
 * `step` until done. Requested keys are `"<i>:<key>"`, `i` the position of
 * the partition in `addPartition` order and `key` a segment id or
 * `index/<id>.sbidx` under that partition's root. `step` returns
 * `["need", requestsJson]` or `["done", resultJson]` (a `QueryResult`,
 * `AggregateResult` or count, the wire shapes of the other query exports).
 */
export class WasmIndexExecution {
    free(): void;
    [Symbol.dispose](): void;
    /**
     * Keep the footers partition `i` read in `cache` (its root's).
     */
    absorbInto(i: number, cache: WasmFooterCache): void;
    /**
     * `addPartition` for a host that keeps what it read: `manifest` parsed
     * once per manifest version, and `shared` (decoded blocks and lists)
     * under `namespace`, which names the partition's storage root: object
     * keys are unique within a root only.
     */
    addPartitionCached(id: string, manifest: WasmExecutorManifest, tail_json: string, cache: WasmFooterCache, shared: WasmReadCaches, namespace: string): void;
    /**
     * `addPartitionCached` with the partition's unflushed rows in `tail`,
     * the `WasmTail` of the queried model the host keeps for this root.
     */
    addPartitionTail(id: string, manifest: WasmExecutorManifest, tail: WasmTail, cache: WasmFooterCache, shared: WasmReadCaches, namespace: string): void;
    /**
     * Add a partition: `manifest_json` from `indexExecutorManifest`,
     * `tail_json` its unflushed rows (`TailRow[]`: `{ key, row,
     * flushedDocId, flushedLens }`), `cache` the footer cache of its root.
     */
    addPartition(id: string, manifest_json: string, tail_json: string, cache: WasmFooterCache): void;
    /**
     * `IndexExplain` JSON plus its rendered `text`: dry before the first
     * step, with the I/O counters once done.
     */
    explainJson(): string;
    /**
     * `kind`: `"query"`, `"aggregate"` or `"count"`; `limits_json`
     * defaults to `QueryLimits::default()`.
     */
    constructor(kind: string, schema_json: string, spec_json: string, sync_filter_json?: string | null, limits_json?: string | null);
    /**
     * Finish a query or aggregate with the JSON text of its HTTP response
     * instead of the wire result: `{ ...fromWireQueryResult(result),
     * headSeq }` (or `fromWireAggregateResult`) exactly as `JSON.stringify`
     * writes it, bytes as `{"__u8":[...]}`. A count stays a number.
     */
    setClientJson(head_seq: number): void;
    /**
     * `setClientJson` with the `SBW1` bytes of the response
     * (`encodeWire` of the same object, a `Uint8Array`) instead.
     */
    setClientWire(head_seq: number): void;
    step(requests_json: string, blobs: Array<any>): Array<any>;
}

/**
 * A resumable index merge (`IndexMergeSpec` JSON). `step` returns
 * `["need", requestsJson]`, `["output", metaJson, bytes]` (upload, then
 * `step` with nothing) or `["done", statsJson]`.
 */
export class WasmIndexMerge {
    free(): void;
    [Symbol.dispose](): void;
    /**
     * Keep the footers this merge read in `cache`.
     */
    absorbInto(cache: WasmFooterCache): void;
    /**
     * `{ rounds, requests, bytes, peakBlockBytes, deletedIds }`.
     */
    ioJson(): string;
    constructor(spec_json: string, cache: WasmFooterCache);
    step(requests_json: string, blobs: Array<any>): Array<any>;
}

/**
 * Sorted runs of a reindex (RFC 0003 section 8.3).
 */
export class WasmIndexRunBuilder {
    free(): void;
    [Symbol.dispose](): void;
    /**
     * Add flushed rows: `[RowKey, RowState, docId | null][]`.
     */
    add(rows_json: string): void;
    isFull(): boolean;
    constructor(schema_json: string, budget_bytes?: number | null);
    /**
     * `{ stats, nextDocId, docs, runs }`.
     */
    resultJson(): string;
    /**
     * `[metaJson, bytes]`, or `undefined` when nothing is buffered.
     */
    takeRun(id: string): any;
}

/**
 * Decoded index blocks, posting lists, row ids and data blocks of immutable
 * index files and segments, kept across the executions of a host (the
 * server query path): a query whose lists are here asks for no bytes and
 * decodes nothing. One instance serves every storage root, each under the
 * namespace `addPartitionCached` names, within one budget. Never stale.
 */
export class WasmReadCaches {
    free(): void;
    [Symbol.dispose](): void;
    /**
     * `budget_bytes` bounds what is kept ([`ReadCaches::pooled`]): up to a
     * quarter each for decoded index blocks and posting lists, the rest for
     * decoded data blocks (least recently used out first).
     */
    constructor(budget_bytes: number);
}

/**
 * A resumable, streaming row merge (`RowMergeSpec` JSON). `step` returns
 * `["need", requestsJson]`, `["output", metaJson, bytes]` (upload, then
 * `step` with nothing) or `["done", statsJson]`.
 */
export class WasmRowMerge {
    free(): void;
    [Symbol.dispose](): void;
    /**
     * `{ rounds, requests, bytes, peakWindowBytes }`.
     */
    ioJson(): string;
    constructor(spec_json: string);
    step(requests_json: string, blobs: Array<any>): Array<any>;
}

/**
 * The unflushed rows of one model in one storage root, indexed for queries
 * and kept between them: `update` with the rows as they are now indexes
 * only the ones that changed, and an execution reads the rows as they were
 * when it was given the tail. Bound to the schema it was made with.
 */
export class WasmTail {
    free(): void;
    [Symbol.dispose](): void;
    /**
     * Change only the rows named: `removed_json` (`RowKey[]`; empty for
     * none) leave, then `upserts_json` (`TailRow[]`) are added or replace
     * the rows of their keys. `update` with every row held afterwards
     * would hold the same.
     */
    apply(upserts_json: string, removed_json: string): void;
    constructor(schema_json: string, model: string);
    /**
     * Hold exactly the rows of `tail_json` (`TailRow[]`, as `addPartition`
     * takes them; empty for none).
     */
    update(tail_json: string): void;
}

/**
 * Stateless range-read helper: probe a segment footer's key Bloom filter
 * (`lanes`, `seed`) for `(model, id)`. Returns `false` when the segment
 * definitely does not contain the key.
 */
export function bloomMayContainKey(lanes: Uint32Array | number[], seed: bigint, model: string, id: string): boolean;

/**
 * Stateless helper for Cloudflare Workers / Compactors: build an immutable
 * segment blob from a JSON array of `[RowKey, RowState]` pairs.
 */
export function buildSegmentFromRows(schema_json: string, rows_json: string, segment_id: string, level: number, block_size?: number | null): Uint8Array;

/**
 * Stateless helper: build a schema-versioned immutable segment blob from
 * `[RowKey, RowState]` pairs.
 */
export function buildSegmentFromRowsWithVersion(schema_json: string, rows_json: string, segment_id: string, level: number, block_size: number | null | undefined, schema_version: number): Uint8Array;

/**
 * Diagnostics: check every index invariant over whole objects (`keys[i]`
 * holds `blobs[i]`; keys are segment ids and `index/<id>.sbidx`). Returns
 * the JSON report, throws the first violation.
 */
export function checkIndexInvariants(schema_json: string, manifest_json: string, exact: boolean, keys_json: string, blobs: Array<any>): string;

/**
 * Stateless streaming k-way compaction over multiple segment blobs.
 */
export function compactSegmentBlobs(schema_json: string, blobs: Uint8Array[], tombstone_watermark: bigint, out_segment_id: string, target_level: number): Uint8Array;

/**
 * Stateless streaming compaction with forward schema migrations & index backfill.
 */
export function compactSegmentBlobsWithMigrations(schema_json: string, blobs: Uint8Array[], tombstone_watermark: bigint, out_segment_id: string, target_level: number, target_schema_version: number, migrations_json: string): Uint8Array;

/**
 * Stateless range-read helper: verify CRC32, LZ4-decompress when the footer
 * entry is `compressed`, and decode one data block range into
 * `[RowKey, RowState, docId | null][]` (segment v6 stores a document id per
 * row). Pass the footer's `version` to read older segments (defaults to the
 * current version).
 */
export function decodeDataBlockBytes(block_bytes: Uint8Array | number[], expected_crc32: number, compressed?: boolean | null, version?: number | null): string;

/**
 * Stateless helper: decode a segment's footer (verifying CRC32) and return JSON.
 */
export function decodeSegmentFooter(segment_bytes: Uint8Array | number[]): string;

/**
 * Stateless range-read helper: verify CRC32 and decode footer range bytes.
 */
export function decodeSegmentFooterBytes(footer_bytes: Uint8Array | number[], expected_crc32: number): string;

/**
 * Stateless range-read helper: decode the last 32 bytes (trailer) of an R2/OPFS segment.
 */
export function decodeSegmentTrailer(trailer32: Uint8Array | number[]): string;

/**
 * Evaluate a declarative `SchemaIR` command op (`CommandIR` or its `op`) against
 * the current row's JSON fields (or `null`) and the payload. Returns the JSON
 * object of fields to patch, or `null` for `serverOnly` commands.
 */
export function evalDeclarativeCommand(cmd_ir_json: string, current_row_json: string | null | undefined, payload_json: string): string;

/**
 * Interpolate `{field}` sync-group templates from a JSON row object.
 * Takes a JSON array of templates and returns a JSON array of group ids.
 */
export function evalSyncGroups(templates_json: string, row_json: string): string;

/**
 * The number of full-text tokens of `text` before deduplication: a field's
 * length in BM25 (`tokenize_full_text_counts`).
 */
export function fullTextLength(text: string): number;

/**
 * [`index_after_job`]: `{ runs, levels }` after a job wrote `outputs`.
 */
export function indexAfterJob(index_json: string, levels_json: string, job_json: string, outputs_json: string): string;

/**
 * [`index_after_reindex`]: `{ runs, levels }` of a reindex's outputs.
 */
export function indexAfterReindex(index_json: string, outputs_json: string): string;

/**
 * [`apply_update`]: the index a consolidation's swap writes over `current`.
 */
export function indexApplyUpdate(current_json: string, update_json: string): string;

/**
 * One consolidation (RFC 0003 section 8.1). `rows_json` is
 * `[RowKey, RowState, oldRowState | null, oldDocId | null][]`: every row
 * written (system rows included) with its flushed version and the largest
 * id stored with it. Returns `[segmentBytes, indexFileBytes | undefined,
 * json]`, `json` = `{ update: IndexUpdate, docIds: (number | null)[] }`
 * (`docIds` per input row: the id its versions carry after this write).
 */
export function indexConsolidate(schema_json: string, index_json: string, fingerprint: string, rows_json: string, segment_id: string, index_file_id: string, schema_version: number, block_size?: number | null): Array<any>;

/**
 * [`executor_manifest`]: the engine manifest `WasmIndexExecution` and
 * `checkIndexInvariants` read. `segments_json` is every row segment
 * (`SegmentMeta[]`), `levels_json` the object `index.levels` names (or
 * `null`).
 */
export function indexExecutorManifest(segments_json: string, index_json: string, levels_json: string, flushed_seq: number, schema_version: number): string;

/**
 * [`index_job_due`]: whether a step is due, from `manifest.json` alone.
 */
export function indexJobDue(index_json: string, options_json: string): boolean;

/**
 * [`job_merge_spec`]: the merge spec of a job over the index's runs.
 */
export function indexJobMergeSpec(job_json: string, index_json: string, levels_json: string, schema_json: string, id_prefix: string, max_file_bytes: number, read_ahead_bytes?: number | null): string;

/**
 * [`pick_index_job`]: JSON `RunJob` or `null`. `levels_json` is the object
 * `index.levels` names, or `null`.
 */
export function indexPickJob(index_json: string, levels_json: string, options_json: string): string;

/**
 * [`rebase_index`]: JSON `ServerIndex`, or `null` when `current` changed
 * other than by gaining runs from consolidation (the job must be aborted).
 * `runs_json` is the `runs` of `indexAfterJob` / `indexAfterReindex`,
 * `replaced_json` the ids of the runs the step read as inputs.
 * `reindex_json` (`{ stats, nextDocId, schema }`) marks a reindex.
 */
export function indexRebase(base_json: string, current_json: string, runs_json: string, replaced_json: string, new_levels?: string | null, reindex_json?: string | null): string;

/**
 * The merge spec joining reindex runs (`chains_json`: `IndexFileMeta[][]`).
 */
export function indexRunsMergeSpec(chains_json: string, schema_json: string, id_prefix: string, max_file_bytes: number, read_ahead_bytes?: number | null): string;

/**
 * [`schema_fingerprint`]: changes when indexed or full-text fields,
 * declared indexes, analyzers or the schema version change.
 */
export function indexSchemaFingerprint(schema_json: string, schema_version: number): string;

/**
 * Merge full-state `SBW1` updates of a built-in CRDT codec (`pn_counter`,
 * `lww_set`, `fractional_order`) into one compacted state, byte-identical to
 * the TS codec's `mergeUpdates`.
 */
export function mergeBuiltinCrdt(codec_name: string, updates: Uint8Array[]): Uint8Array;

/**
 * Join two row states in the row codec (`RowState::merge_from`: commutative,
 * associative, idempotent). The server merges the versions of a row that
 * several segments, runs or partitions hold with it.
 */
export function mergeRowStates(a: Uint8Array | number[], b: Uint8Array | number[]): Uint8Array;

/**
 * Stateless helper: upgrade a single offline `MutationOp` via declarative `MigrationIR[]`.
 */
export function migratePendingOpJson(op_json: string, from_version: number, to_version: number, migrations_json: string): string;

/**
 * Stateless helper: run declarative `MigrationIR[]` steps over a rows frame
 * (`encode_rows`), returning the frame of the rows they keep, in order. The
 * only interpreter of declarative migrations (`MigrationRegistry` in
 * TypeScript calls it, RFC 0004 section 10.10).
 */
export function migrateRowsFrame(rows: Uint8Array | number[], from_version: number, to_version: number, migrations_json: string): Uint8Array;

/**
 * Stateless helper: decode all rows from a complete segment blob as
 * `[RowKey, RowState, docId | null][]`.
 */
export function readAllSegmentRows(segment_bytes: Uint8Array | number[]): string;

/**
 * 30-bit FNV-1a subscription hash matching Linear's compact subscription key.
 */
export function subscription_hash(model: string, index_name: string, key_value: string): number;

/**
 * Lowercased, deduplicated, sorted full-text tokens (JSON string array),
 * identical to the tokens indexed for `fullText` fields.
 */
export function tokenizeFullText(text: string): string;

export type InitInput = RequestInfo | URL | Response | BufferSource | WebAssembly.Module;

export interface InitOutput {
    readonly memory: WebAssembly.Memory;
    readonly __wbg_wasmengine_free: (a: number, b: number) => void;
    readonly __wbg_wasmexecutormanifest_free: (a: number, b: number) => void;
    readonly __wbg_wasmfootercache_free: (a: number, b: number) => void;
    readonly __wbg_wasmindexexecution_free: (a: number, b: number) => void;
    readonly __wbg_wasmindexmerge_free: (a: number, b: number) => void;
    readonly __wbg_wasmindexrunbuilder_free: (a: number, b: number) => void;
    readonly __wbg_wasmreadcaches_free: (a: number, b: number) => void;
    readonly __wbg_wasmrowmerge_free: (a: number, b: number) => void;
    readonly __wbg_wasmtail_free: (a: number, b: number) => void;
    readonly bloomMayContainKey: (a: number, b: number, c: bigint, d: number, e: number, f: number, g: number) => number;
    readonly buildSegmentFromRows: (a: number, b: number, c: number, d: number, e: number, f: number, g: number, h: number) => [number, number, number];
    readonly buildSegmentFromRowsWithVersion: (a: number, b: number, c: number, d: number, e: number, f: number, g: number, h: number, i: number) => [number, number, number];
    readonly checkIndexInvariants: (a: number, b: number, c: number, d: number, e: number, f: number, g: number, h: any) => [number, number, number, number];
    readonly compactSegmentBlobs: (a: number, b: number, c: number, d: number, e: bigint, f: number, g: number, h: number) => [number, number, number];
    readonly compactSegmentBlobsWithMigrations: (a: number, b: number, c: number, d: number, e: bigint, f: number, g: number, h: number, i: number, j: number, k: number) => [number, number, number];
    readonly decodeDataBlockBytes: (a: number, b: number, c: number, d: number, e: number) => [number, number, number, number];
    readonly decodeSegmentFooter: (a: number, b: number) => [number, number, number, number];
    readonly decodeSegmentFooterBytes: (a: number, b: number, c: number) => [number, number, number, number];
    readonly decodeSegmentTrailer: (a: number, b: number) => [number, number, number, number];
    readonly evalDeclarativeCommand: (a: number, b: number, c: number, d: number, e: number, f: number) => [number, number, number, number];
    readonly evalSyncGroups: (a: number, b: number, c: number, d: number) => [number, number, number, number];
    readonly fullTextLength: (a: number, b: number) => number;
    readonly indexAfterJob: (a: number, b: number, c: number, d: number, e: number, f: number, g: number, h: number) => [number, number, number, number];
    readonly indexAfterReindex: (a: number, b: number, c: number, d: number) => [number, number, number, number];
    readonly indexApplyUpdate: (a: number, b: number, c: number, d: number) => [number, number, number, number];
    readonly indexConsolidate: (a: number, b: number, c: number, d: number, e: number, f: number, g: number, h: number, i: number, j: number, k: number, l: number, m: number, n: number) => [number, number, number];
    readonly indexExecutorManifest: (a: number, b: number, c: number, d: number, e: number, f: number, g: number, h: number) => [number, number, number, number];
    readonly indexJobDue: (a: number, b: number, c: number, d: number) => [number, number, number];
    readonly indexJobMergeSpec: (a: number, b: number, c: number, d: number, e: number, f: number, g: number, h: number, i: number, j: number, k: number, l: number, m: number) => [number, number, number, number];
    readonly indexPickJob: (a: number, b: number, c: number, d: number, e: number, f: number) => [number, number, number, number];
    readonly indexRebase: (a: number, b: number, c: number, d: number, e: number, f: number, g: number, h: number, i: number, j: number, k: number, l: number) => [number, number, number, number];
    readonly indexRunsMergeSpec: (a: number, b: number, c: number, d: number, e: number, f: number, g: number, h: number, i: number) => [number, number, number, number];
    readonly indexSchemaFingerprint: (a: number, b: number, c: number) => [number, number, number, number];
    readonly mergeBuiltinCrdt: (a: number, b: number, c: number, d: number) => [number, number, number];
    readonly mergeRowStates: (a: number, b: number, c: number, d: number) => [number, number, number];
    readonly migratePendingOpJson: (a: number, b: number, c: number, d: number, e: number, f: number) => [number, number, number, number];
    readonly migrateRowsFrame: (a: number, b: number, c: number, d: number, e: number, f: number) => [number, number, number, number];
    readonly readAllSegmentRows: (a: number, b: number) => [number, number, number, number];
    readonly subscription_hash: (a: number, b: number, c: number, d: number, e: number, f: number) => number;
    readonly tokenizeFullText: (a: number, b: number) => [number, number, number, number];
    readonly wasmengine_abandonJob: (a: number) => void;
    readonly wasmengine_aggregateInOverlayJson: (a: number, b: number, c: number, d: number, e: number, f: number, g: number) => [number, number, number, number];
    readonly wasmengine_aggregateJson: (a: number, b: number, c: number, d: number, e: number) => [number, number, number, number];
    readonly wasmengine_applyLocal: (a: number, b: number, c: number, d: number, e: number) => [number, number, number, number];
    readonly wasmengine_applyLocalToOverlay: (a: number, b: number, c: number, d: number, e: number, f: number, g: number) => [number, number, number, number];
    readonly wasmengine_applyServerBatch: (a: number, b: number, c: number, d: number, e: number) => [number, number, number, number];
    readonly wasmengine_beginHydrate: (a: number, b: number, c: number, d: number, e: bigint) => [number, number];
    readonly wasmengine_beginLoad: (a: number) => number;
    readonly wasmengine_beginServerBatch: (a: number, b: number, c: number) => [number, number];
    readonly wasmengine_checkLoad: (a: number, b: bigint) => number;
    readonly wasmengine_checkRead: (a: number, b: bigint) => number;
    readonly wasmengine_checkpointMemtable: (a: number) => [number, number];
    readonly wasmengine_clear: (a: number) => [number, number];
    readonly wasmengine_commitAuthoritative: (a: number, b: number, c: number, d: number, e: number) => [number, number, number, number];
    readonly wasmengine_compactAll: (a: number, b: bigint) => [number, number, number, number];
    readonly wasmengine_complete: (a: number, b: number, c: number) => [number, number];
    readonly wasmengine_confirmGroups: (a: number, b: number, c: number, d: number, e: number) => [number, number, number];
    readonly wasmengine_countIndex: (a: number, b: number, c: number, d: number, e: number, f: number, g: number, h: number, i: number) => [number, number, number];
    readonly wasmengine_countQueryInOverlayJson: (a: number, b: number, c: number, d: number, e: number, f: number, g: number) => [number, number, number];
    readonly wasmengine_countQueryJson: (a: number, b: number, c: number, d: number, e: number) => [number, number, number];
    readonly wasmengine_coverSlice: (a: number, b: number, c: number, d: number, e: number, f: number, g: number) => [number, number];
    readonly wasmengine_coverage: (a: number) => [number, number, number, number];
    readonly wasmengine_coversGroups: (a: number, b: number, c: number) => [number, number, number];
    readonly wasmengine_createOverlay: (a: number, b: number, c: number, d: number) => [number, number];
    readonly wasmengine_cursors: (a: number) => [number, number, number, number];
    readonly wasmengine_discardLoad: (a: number) => void;
    readonly wasmengine_discardOverlay: (a: number, b: number, c: number) => number;
    readonly wasmengine_dropSlices: (a: number, b: number, c: number) => [number, number];
    readonly wasmengine_dueJob: (a: number) => [number, number];
    readonly wasmengine_evictRows: (a: number, b: number, c: number) => [number, number, number, number];
    readonly wasmengine_explainInOverlayJson: (a: number, b: number, c: number, d: number, e: number, f: number, g: number, h: number) => [number, number, number, number];
    readonly wasmengine_explainJson: (a: number, b: number, c: number, d: number, e: number, f: number) => [number, number, number, number];
    readonly wasmengine_exportConfirmedRows: (a: number, b: number) => [number, number, number, number];
    readonly wasmengine_exportObject: (a: number, b: number, c: number) => [number, number, number];
    readonly wasmengine_exportSegment: (a: number, b: number, c: number) => [number, number, number];
    readonly wasmengine_finishLoad: (a: number, b: number) => [number, number];
    readonly wasmengine_flushL0: (a: number) => [number, number, number, number];
    readonly wasmengine_get: (a: number, b: number, c: number, d: number, e: number) => [number, number, number, number];
    readonly wasmengine_getConfirmed: (a: number, b: number, c: number, d: number, e: number) => [number, number, number, number];
    readonly wasmengine_getInOverlay: (a: number, b: number, c: number, d: number, e: number, f: number, g: number) => [number, number, number, number];
    readonly wasmengine_getRawConfirmed: (a: number, b: number, c: number, d: number, e: number) => [number, number, number, number];
    readonly wasmengine_groups: (a: number) => [number, number, number, number];
    readonly wasmengine_headSeq: (a: number) => bigint;
    readonly wasmengine_holdsSlice: (a: number, b: number, c: number, d: number, e: number, f: number, g: number) => number;
    readonly wasmengine_hydrateRows: (a: number, b: number, c: number, d: number, e: bigint) => [number, number, number, number];
    readonly wasmengine_importSegment: (a: number, b: number, c: number, d: number, e: number, f: number) => [number, number, number, number];
    readonly wasmengine_ingestStep: (a: number, b: number, c: number) => [number, number, number];
    readonly wasmengine_instantModels: (a: number) => [number, number, number, number];
    readonly wasmengine_isComplete: (a: number) => number;
    readonly wasmengine_jobKind: (a: number) => [number, number];
    readonly wasmengine_lacksGroups: (a: number, b: number, c: number, d: number, e: number) => [number, number, number];
    readonly wasmengine_listOverlays: (a: number) => [number, number, number, number];
    readonly wasmengine_liveAsked: (a: number, b: number, c: number) => void;
    readonly wasmengine_liveConnect: (a: number, b: number) => void;
    readonly wasmengine_liveDisconnect: (a: number, b: number) => void;
    readonly wasmengine_liveGoLocal: (a: number, b: number, c: number) => void;
    readonly wasmengine_liveHasUpdate: (a: number, b: number) => number;
    readonly wasmengine_liveHeldRows: (a: number, b: number) => [number, number, number, number];
    readonly wasmengine_liveHoldRemote: (a: number, b: number, c: number) => number;
    readonly wasmengine_liveKeep: (a: number, b: number, c: number) => number;
    readonly wasmengine_liveLocalFirst: (a: number, b: number, c: number) => number;
    readonly wasmengine_liveMutate: (a: number, b: number, c: bigint, d: number, e: number, f: number, g: number, h: number, i: number) => [number, number, number, number];
    readonly wasmengine_liveRead: (a: number, b: number, c: number, d: number, e: number, f: number, g: number) => [number, number];
    readonly wasmengine_liveReject: (a: number, b: number, c: bigint, d: number, e: number, f: number, g: number) => void;
    readonly wasmengine_liveRelease: (a: number, b: number, c: number, d: number, e: number, f: number) => [number, number];
    readonly wasmengine_liveRemoteAnswer: (a: number, b: number, c: number, d: number, e: number, f: number, g: number) => [number, number, number];
    readonly wasmengine_liveRunFresh: (a: number, b: number, c: number) => [number, number, number, number];
    readonly wasmengine_liveSetMaxHeldRows: (a: number, b: number) => void;
    readonly wasmengine_liveStats: (a: number, b: number) => [number, number, number, number];
    readonly wasmengine_liveSubscribe: (a: number, b: number, c: number, d: number) => [number, number];
    readonly wasmengine_liveTakeUpdate: (a: number, b: number, c: number, d: number) => [number, number, number, number];
    readonly wasmengine_liveUnanswered: (a: number, b: number, c: number) => void;
    readonly wasmengine_liveUnsubscribe: (a: number, b: number, c: number) => void;
    readonly wasmengine_liveWindowAnswer: (a: number, b: number, c: number, d: number, e: number) => [number, number, number];
    readonly wasmengine_manifestJson: (a: number) => [number, number, number, number];
    readonly wasmengine_memtableRows: (a: number) => number;
    readonly wasmengine_missingModels: (a: number) => [number, number, number, number];
    readonly wasmengine_new: (a: number, b: number) => [number, number, number];
    readonly wasmengine_openStored: (a: number, b: number, c: number, d: number, e: number, f: number, g: any) => [number, number, number];
    readonly wasmengine_overlayPending: (a: number, b: number, c: number) => [number, number, number, number];
    readonly wasmengine_pendingClientEventIds: (a: number) => [number, number, number, number];
    readonly wasmengine_pendingMutations: (a: number) => [number, number, number, number];
    readonly wasmengine_pendingVersion: (a: number) => number;
    readonly wasmengine_promoteOverlay: (a: number, b: number, c: number) => [number, number, number, number];
    readonly wasmengine_purgeUnauthorizedRows: (a: number, b: number, c: number) => [number, number, number, number];
    readonly wasmengine_query: (a: number, b: number, c: number, d: number, e: number) => [number, number, number, number];
    readonly wasmengine_queryInOverlay: (a: number, b: number, c: number, d: number, e: number, f: number, g: number) => [number, number, number, number];
    readonly wasmengine_readToken: (a: number) => bigint;
    readonly wasmengine_reclaimStep: (a: number, b: number) => number;
    readonly wasmengine_registerCommand: (a: number, b: number, c: number, d: any) => void;
    readonly wasmengine_replaceScopeConfirmed: (a: number, b: number, c: number, d: number, e: number, f: number, g: number) => [number, number, number, number];
    readonly wasmengine_restoreCoverage: (a: number, b: number, c: number) => [number, number];
    readonly wasmengine_scanIndex: (a: number, b: number, c: number, d: number, e: number, f: number, g: number, h: number, i: number) => [number, number, number, number];
    readonly wasmengine_scanIndexInOverlay: (a: number, b: number, c: number, d: number, e: number, f: number, g: number, h: number, i: number, j: number, k: number) => [number, number, number, number];
    readonly wasmengine_scanIndexRange: (a: number, b: number, c: number, d: number, e: number, f: number, g: number, h: number, i: number, j: number, k: number, l: number, m: number, n: number, o: number) => [number, number, number, number];
    readonly wasmengine_scanModel: (a: number, b: number, c: number, d: number, e: number) => [number, number, number, number];
    readonly wasmengine_scanModelInOverlay: (a: number, b: number, c: number, d: number, e: number, f: number, g: number) => [number, number, number, number];
    readonly wasmengine_scanRange: (a: number, b: number, c: number, d: number, e: number, f: number, g: number, h: number, i: number, j: number) => [number, number, number, number];
    readonly wasmengine_scanRangeInOverlay: (a: number, b: number, c: number, d: number, e: number, f: number, g: number, h: number, i: number, j: number, k: number, l: number) => [number, number, number, number];
    readonly wasmengine_scanSyncGroup: (a: number, b: number, c: number, d: number, e: number) => [number, number, number, number];
    readonly wasmengine_scanSyncGroupInOverlay: (a: number, b: number, c: number, d: number, e: number, f: number, g: number) => [number, number, number, number];
    readonly wasmengine_schemaVersion: (a: number) => number;
    readonly wasmengine_setBlockCacheBytes: (a: number, b: number) => void;
    readonly wasmengine_setCursors: (a: number, b: number, c: number) => [number, number];
    readonly wasmengine_setDeferJobs: (a: number, b: number) => void;
    readonly wasmengine_setNote: (a: number, b: number, c: number) => [number, number];
    readonly wasmengine_setReplica: (a: number, b: number) => [number, number];
    readonly wasmengine_setRowsOnly: (a: number, b: number) => void;
    readonly wasmengine_setSchemaVersion: (a: number, b: number) => [number, number];
    readonly wasmengine_setUnlogged: (a: number, b: number) => void;
    readonly wasmengine_slices: (a: number) => [number, number, number, number];
    readonly wasmengine_startJob: (a: number, b: number, c: number, d: number, e: number, f: number, g: number) => [number, number, number];
    readonly wasmengine_stepJob: (a: number, b: number) => [number, number, number, number];
    readonly wasmengine_storedManifestJson: (a: number) => [number, number, number, number];
    readonly wasmengine_storedObjectKeys: (a: number) => [number, number, number, number];
    readonly wasmengine_takeDroppedWrites: (a: number) => [number, number, number, number];
    readonly wasmengine_takeIdClashes: (a: number) => [number, number, number, number];
    readonly wasmengine_takeJobAffected: (a: number) => [number, number, number, number];
    readonly wasmengine_uncoveredRows: (a: number, b: number, c: number, d: number, e: number) => [number, number, number, number];
    readonly wasmexecutormanifest_new: (a: number, b: number) => [number, number, number];
    readonly wasmfootercache_clear: (a: number) => void;
    readonly wasmfootercache_new: (a: number) => number;
    readonly wasmfootercache_retain: (a: number, b: number, c: number) => [number, number];
    readonly wasmfootercache_size: (a: number) => number;
    readonly wasmindexexecution_absorbInto: (a: number, b: number, c: number) => void;
    readonly wasmindexexecution_addPartition: (a: number, b: number, c: number, d: number, e: number, f: number, g: number, h: number) => [number, number];
    readonly wasmindexexecution_addPartitionCached: (a: number, b: number, c: number, d: number, e: number, f: number, g: number, h: number, i: number, j: number) => [number, number];
    readonly wasmindexexecution_addPartitionTail: (a: number, b: number, c: number, d: number, e: number, f: number, g: number, h: number, i: number) => [number, number];
    readonly wasmindexexecution_explainJson: (a: number) => [number, number, number, number];
    readonly wasmindexexecution_new: (a: number, b: number, c: number, d: number, e: number, f: number, g: number, h: number, i: number, j: number) => [number, number, number];
    readonly wasmindexexecution_setClientJson: (a: number, b: number) => void;
    readonly wasmindexexecution_setClientWire: (a: number, b: number) => void;
    readonly wasmindexexecution_step: (a: number, b: number, c: number, d: any) => [number, number, number];
    readonly wasmindexmerge_absorbInto: (a: number, b: number) => void;
    readonly wasmindexmerge_ioJson: (a: number) => [number, number, number, number];
    readonly wasmindexmerge_new: (a: number, b: number, c: number) => [number, number, number];
    readonly wasmindexmerge_step: (a: number, b: number, c: number, d: any) => [number, number, number];
    readonly wasmindexrunbuilder_add: (a: number, b: number, c: number) => [number, number];
    readonly wasmindexrunbuilder_isFull: (a: number) => number;
    readonly wasmindexrunbuilder_new: (a: number, b: number, c: number, d: number) => [number, number, number];
    readonly wasmindexrunbuilder_resultJson: (a: number) => [number, number, number, number];
    readonly wasmindexrunbuilder_takeRun: (a: number, b: number, c: number) => [number, number, number];
    readonly wasmreadcaches_new: (a: number) => number;
    readonly wasmrowmerge_ioJson: (a: number) => [number, number, number, number];
    readonly wasmrowmerge_new: (a: number, b: number) => [number, number, number];
    readonly wasmrowmerge_step: (a: number, b: number, c: number, d: any) => [number, number, number];
    readonly wasmtail_apply: (a: number, b: number, c: number, d: number, e: number) => [number, number];
    readonly wasmtail_new: (a: number, b: number, c: number, d: number) => [number, number, number];
    readonly wasmtail_update: (a: number, b: number, c: number) => [number, number];
    readonly __wbindgen_malloc: (a: number, b: number) => number;
    readonly __wbindgen_realloc: (a: number, b: number, c: number, d: number) => number;
    readonly __wbindgen_free: (a: number, b: number, c: number) => void;
    readonly __wbindgen_exn_store: (a: number) => void;
    readonly __externref_table_alloc: () => number;
    readonly __wbindgen_externrefs: WebAssembly.Table;
    readonly __externref_table_dealloc: (a: number) => void;
    readonly __externref_drop_slice: (a: number, b: number) => void;
    readonly __wbindgen_start: () => void;
}

export type SyncInitInput = BufferSource | WebAssembly.Module;

/**
 * Instantiates the given `module`, which can either be bytes or
 * a precompiled `WebAssembly.Module`.
 *
 * @param {{ module: SyncInitInput }} module - Passing `SyncInitInput` directly is deprecated.
 *
 * @returns {InitOutput}
 */
export function initSync(module: { module: SyncInitInput } | SyncInitInput): InitOutput;

/**
 * If `module_or_path` is {RequestInfo} or {URL}, makes a request and
 * for everything else, calls `WebAssembly.instantiate` directly.
 *
 * @param {{ module_or_path: InitInput | Promise<InitInput> }} module_or_path - Passing `InitInput` directly is deprecated.
 *
 * @returns {Promise<InitOutput>}
 */
export default function __wbg_init (module_or_path?: { module_or_path: InitInput | Promise<InitInput> } | InitInput | Promise<InitInput>): Promise<InitOutput>;
