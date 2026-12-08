import { Signal, signal } from "@syncbase/reactive";
import type { CrdtFieldState } from "./types.ts";

/**
 * Pluggable CRDT codec interface allowing Yjs, Loro, Automerge, or any custom
 * CRDT engine to back `@crdtField(codec)` properties on Syncbase models.
 */
export interface CrdtCodec<TDoc = unknown> {
  readonly name: string;
  createDoc(): TDoc;
  applyUpdate(doc: TDoc, update: Uint8Array): void;
  encodeState(doc: TDoc): Uint8Array;
  mergeUpdates(updates: Uint8Array[]): Uint8Array;
  /** Subscribe to local edits emitted by the CRDT doc (returning an unsubscribe fn). */
  onLocalUpdate?(doc: TDoc, listener: (update: Uint8Array) => void): () => void;
  /**
   * Applying a state that overlaps what the doc has is a merge (Yjs): a new checkpoint is
   * applied to the live doc, so an editor bound to it stays bound. Without it the controller
   * builds a new doc from the checkpoint.
   */
  readonly mergesState?: boolean;
}

/**
 * The name the engine knows a codec by (`FieldSchema.crdtCodec`): a built-in codec's name as
 * the Rust core spells it, else the codec's own name. `pn-counter` is `pn_counter`, and a Yjs
 * codec is `yrs`, the implementation that folds its updates on compaction.
 */
export function engineCrdtCodecName(codecName: string): string {
  const canonical = codecName.trim().toLowerCase().replace(/-/g, "_");
  if (canonical === "yjs" || canonical === "yrs") return "yrs";
  if (canonical === "pn_counter" || canonical === "lww_set" || canonical === "fractional_order") return canonical;
  return codecName;
}

/**
 * Reactive controller attached to a single `(model, id, field)` CRDT value.
 * Merges confirmed checkpoints + server updates + optimistic local updates
 * commutatively so concurrent rich-text edits never overwrite each other.
 */
export class CrdtFieldController<TDoc = unknown> {
  readonly codec: CrdtCodec<TDoc>;
  private _doc: TDoc;
  private readonly _version: Signal<number>;
  private readonly _onEmitLocal: (update: Uint8Array) => void;
  /** Updates applied to the doc, by content (`bytesKey`): a local edit the host echoes back, or a relayed one the server confirms, is not applied again. */
  private _appliedKeys = new Set<string>();
  /** Update and checkpoint byte arrays already looked at: a held update (the same array in every later row) costs one lookup, not a hash of its bytes. */
  private _seen = new WeakSet<Uint8Array>();
  /** Updates applied to the doc (tests and stats). */
  appliedUpdates = 0;
  private _suppressLocal = false;
  private _unsubscribeDoc?: () => void;

  constructor(
    codec: CrdtCodec<TDoc>,
    onEmitLocal: (update: Uint8Array) => void,
    options?: { onWatched?: () => void; onUnwatched?: () => void },
  ) {
    this.codec = codec;
    this._onEmitLocal = onEmitLocal;
    this._doc = codec.createDoc();
    this._version = signal(0, {
      onWatched: options?.onWatched,
      onUnwatched: options?.onUnwatched,
    });
    this.attachDocListener();
  }

  /** Reactive document getter — tracks version so React components re-render on edits. */
  get doc(): TDoc {
    this._version.get();
    return this._doc;
  }

  get version(): number {
    return this._version.get();
  }

  /** Internal version signal used by React tracking proxies & `Model._hydrateFromRow`. */
  get _versionSignal(): Signal<number> {
    return this._version;
  }

  peekDoc(): TDoc {
    return this._doc;
  }

  /** Commit a binary CRDT update locally and queue it for sync. */
  commitUpdate(update: Uint8Array): void {
    const key = bytesKey(update);
    this._suppressLocal = true;
    try {
      if (!this._appliedKeys.has(key)) {
        this.codec.applyUpdate(this._doc, update);
        this.appliedUpdates++;
        this._appliedKeys.add(key);
      }
    } finally {
      this._suppressLocal = false;
    }
    this._version.bump();
    this._onEmitLocal(update);
  }

  /**
   * Apply an unconfirmed peer CRDT delta relayed directly by a Fan-out or Document DO
   * for sub-frame collaborative typing, without queuing a local write or mutating seq.
   */
  applyEphemeralUpdate(update: Uint8Array): void {
    const key = bytesKey(update);
    if (this._appliedKeys.has(key)) return;
    this._suppressLocal = true;
    try {
      this.codec.applyUpdate(this._doc, update);
      this.appliedUpdates++;
      this._appliedKeys.add(key);
    } finally {
      this._suppressLocal = false;
    }
    this._version.bump();
  }

  /**
   * Synchronize this CRDT doc from materialized engine state (checkpoint + ordered updates).
   * Called after initial hydration and for every new version of the row. Applies only what the
   * doc lacks; an update or checkpoint array seen before costs one lookup (a host-backed store
   * keeps held updates as the same arrays across row versions, RFC 0004 section 8.6), so a
   * remote edit costs what its update costs, whatever the document's size.
   */
  syncFromState(state: CrdtFieldState | undefined): void {
    if (!state) return;
    this._suppressLocal = true;
    try {
      let changed = false;
      // A new compacted checkpoint: merged into the doc an editor may be bound to, or (a codec
      // whose updates do not merge with state they overlap) a new doc built from it.
      const cp = state.checkpoint;
      if (cp.length > 0 && !this._seen.has(cp)) {
        this._seen.add(cp);
        const cpKey = `cp:${bytesKey(cp)}`;
        if (!this._appliedKeys.has(cpKey) && this.codec.mergesState) {
          this.codec.applyUpdate(this._doc, cp);
          this.appliedUpdates++;
          this._appliedKeys.add(cpKey);
          changed = true;
        } else if (!this._appliedKeys.has(cpKey)) {
          this._unsubscribeDoc?.();
          this._doc = this.codec.createDoc();
          this._appliedKeys.clear();
          this._seen = new WeakSet([cp]);
          this.codec.applyUpdate(this._doc, cp);
          this.appliedUpdates++;
          this._appliedKeys.add(cpKey);
          this.attachDocListener();
          changed = true;
        }
      }
      for (const u of state.updates) {
        if (this._seen.has(u.bytes)) continue;
        this._seen.add(u.bytes);
        const key = bytesKey(u.bytes);
        if (!this._appliedKeys.has(key)) {
          this.codec.applyUpdate(this._doc, u.bytes);
          this.appliedUpdates++;
          this._appliedKeys.add(key);
          changed = true;
        }
      }
      if (changed) {
        this._version.bump();
      }
    } finally {
      this._suppressLocal = false;
    }
  }

  encodeSnapshot(): Uint8Array {
    return this.codec.encodeState(this._doc);
  }

  dispose(): void {
    this._unsubscribeDoc?.();
  }

  private attachDocListener(): void {
    if (this.codec.onLocalUpdate) {
      this._unsubscribeDoc = this.codec.onLocalUpdate(this._doc, (update) => {
        if (this._suppressLocal) return;
        // Applied by the editor: the host's echo of it is not applied again.
        this._appliedKeys.add(bytesKey(update));
        this._version.bump();
        this._onEmitLocal(update);
      });
    }
  }
}

function bytesKey(bytes: Uint8Array): string {
  let out = `${bytes.length}:`;
  const limit = Math.min(bytes.length, 32);
  for (let i = 0; i < limit; i++) {
    out += bytes[i]!.toString(16).padStart(2, "0");
  }
  // Include simple FNV checksum of full payload to prevent prefix collisions.
  let h = 0x811c9dc5;
  for (let i = 0; i < bytes.length; i++) {
    h ^= bytes[i]!;
    h = Math.imul(h, 0x01000193) >>> 0;
  }
  return `${out}:${h.toString(16)}`;
}

/**
 * Built-in zero-dependency commutative text/operation-set CRDT document for
 * testing, demos, and lightweight rich-text prototyping.
 *
 * Production apps using Yjs can wrap `Y.Doc` in ~10 lines implementing `CrdtCodec<Y.Doc>`:
 *   `{ name: 'yjs', createDoc: () => new Y.Doc(), applyUpdate: Y.applyUpdate, encodeState: Y.encodeStateAsUpdate, mergeUpdates: Y.mergeUpdates, onLocalUpdate: ... }`
 */
export interface SimpleTextOp {
  id: string;
  ts: number;
  clientId: string;
  kind: "append" | "delete";
  text?: string;
  targetId?: string;
}

export class SimpleTextDoc {
  private readonly ops = new Map<string, SimpleTextOp>();
  private readonly deleted = new Set<string>();
  private readonly listeners = new Set<(update: Uint8Array) => void>();

  append(clientId: string, text: string, ts = Date.now(), opId?: string): Uint8Array {
    const id = opId ?? `${ts}:${clientId}:${this.ops.size}`;
    const op: SimpleTextOp = { id, ts, clientId, kind: "append", text };
    const encoded = encodeOps([op]);
    this.applyOps([op]);
    for (const l of this.listeners) l(encoded);
    return encoded;
  }

  deleteOp(clientId: string, targetId: string, ts = Date.now()): Uint8Array {
    const id = `del:${ts}:${clientId}:${targetId}`;
    const op: SimpleTextOp = { id, ts, clientId, kind: "delete", targetId };
    const encoded = encodeOps([op]);
    this.applyOps([op]);
    for (const l of this.listeners) l(encoded);
    return encoded;
  }

  applyOps(incoming: SimpleTextOp[]): void {
    for (const op of incoming) {
      if (op.kind === "delete" && op.targetId) {
        this.deleted.add(op.targetId);
      }
      this.ops.set(op.id, op);
    }
  }

  allOps(): SimpleTextOp[] {
    return Array.from(this.ops.values());
  }

  toString(): string {
    return Array.from(this.ops.values())
      .filter((o) => o.kind === "append" && !this.deleted.has(o.id))
      .sort((a, b) => a.ts - b.ts || a.id.localeCompare(b.id))
      .map((o) => o.text ?? "")
      .join("");
  }

  subscribe(listener: (update: Uint8Array) => void): () => void {
    this.listeners.add(listener);
    return () => this.listeners.delete(listener);
  }
}

function encodeOps(ops: SimpleTextOp[]): Uint8Array {
  return new TextEncoder().encode(JSON.stringify(ops));
}

function decodeOps(bytes: Uint8Array): SimpleTextOp[] {
  if (bytes.length === 0) return [];
  return JSON.parse(new TextDecoder().decode(bytes)) as SimpleTextOp[];
}

export const SimpleTextCrdtCodec: CrdtCodec<SimpleTextDoc> = {
  name: "simple-text-crdt",
  createDoc: () => new SimpleTextDoc(),
  applyUpdate: (doc, update) => {
    doc.applyOps(decodeOps(update));
  },
  encodeState: (doc) => encodeOps(doc.allOps()),
  mergeUpdates: (updates) => {
    const doc = new SimpleTextDoc();
    for (const u of updates) {
      doc.applyOps(decodeOps(u));
    }
    return encodeOps(doc.allOps());
  },
  onLocalUpdate: (doc, listener) => doc.subscribe(listener),
};
