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
  private _appliedKeys = new Set<string>();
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
    const key = `local:${bytesKey(update)}`;
    this._suppressLocal = true;
    try {
      if (!this._appliedKeys.has(key)) {
        this.codec.applyUpdate(this._doc, update);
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
    const key = `relay:${bytesKey(update)}`;
    if (this._appliedKeys.has(key)) return;
    this._suppressLocal = true;
    try {
      this.codec.applyUpdate(this._doc, update);
      this._appliedKeys.add(key);
    } finally {
      this._suppressLocal = false;
    }
    this._version.bump();
  }

  /**
   * Synchronize this CRDT doc from materialized engine state (checkpoint + ordered updates).
   * Called after initial hydration or after an optimistic rebase.
   */
  syncFromState(state: CrdtFieldState | undefined): void {
    if (!state) return;
    this._suppressLocal = true;
    try {
      // Rebuild cleanly if a new compacted checkpoint arrived.
      const cpKey = state.checkpoint.length > 0 ? `cp:${bytesKey(state.checkpoint)}` : "";
      if (cpKey && !this._appliedKeys.has(cpKey)) {
        this._unsubscribeDoc?.();
        this._doc = this.codec.createDoc();
        this._appliedKeys.clear();
        this.codec.applyUpdate(this._doc, state.checkpoint);
        this._appliedKeys.add(cpKey);
        this.attachDocListener();
      }
      let changed = false;
      for (const u of state.updates) {
        const key = `u:${u.seq}:${bytesKey(u.bytes)}`;
        if (!this._appliedKeys.has(key)) {
          this.codec.applyUpdate(this._doc, u.bytes);
          this._appliedKeys.add(key);
          changed = true;
        }
      }
      if (changed || cpKey) {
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
