import { autorun, untrack } from "@syncbase/reactive";
import type { CrdtCodec } from "./crdt.ts";
import type { AwarenessFrame } from "./types.ts";

/**
 * Minimal structural interface for the `yjs` package so `@syncbase/client`
 * has zero runtime dependency on Yjs while offering first-class integration.
 */
export interface YjsDocLike {
  on(event: "update", listener: (update: Uint8Array, origin: unknown) => void): void;
  off(event: "update", listener: (update: Uint8Array, origin: unknown) => void): void;
}

export interface YjsModuleLike<TDoc extends YjsDocLike = YjsDocLike> {
  Doc: new () => TDoc;
  applyUpdate(doc: TDoc, update: Uint8Array, origin?: unknown): void;
  encodeStateAsUpdate(doc: TDoc): Uint8Array;
  mergeUpdates(updates: Uint8Array[]): Uint8Array;
}

const REMOTE_ORIGIN = Symbol("syncbase.yjs.remote");

/**
 * Create a `CrdtCodec<Y.Doc>` backed by Yjs for `@crdtField(yjsCodec)` fields.
 */
export function createYjsCodec<TDoc extends YjsDocLike>(
  Y: YjsModuleLike<TDoc>,
): CrdtCodec<TDoc> {
  return {
    name: "yjs",
    // Yjs updates and states merge: a checkpoint lands in the live doc an editor is bound to.
    mergesState: true,
    createDoc: () => new Y.Doc(),
    applyUpdate: (doc, update) => {
      if (update.byteLength === 0) return;
      Y.applyUpdate(doc, update, REMOTE_ORIGIN);
    },
    encodeState: (doc) => Y.encodeStateAsUpdate(doc),
    mergeUpdates: (updates) => {
      const nonEmpty = updates.filter((u) => u.byteLength > 0);
      if (nonEmpty.length === 0) return new Uint8Array(0);
      if (nonEmpty.length === 1) return nonEmpty[0]!;
      return Y.mergeUpdates(nonEmpty);
    },
    onLocalUpdate: (doc, listener) => {
      const handler = (update: Uint8Array, origin: unknown) => {
        if (origin === REMOTE_ORIGIN) return;
        listener(update);
      };
      doc.on("update", handler);
      return () => doc.off("update", handler);
    },
  };
}

/** One client's shared editor state, e.g. `{ user: { name, color }, cursor: { anchor, head } }`. */
export type YjsAwarenessState = Record<string, unknown>;

export interface YjsAwarenessChange {
  added: number[];
  updated: number[];
  removed: number[];
}

type YjsAwarenessListener = (change: YjsAwarenessChange, origin: unknown) => void;

/** The part of `SyncedStore` the awareness adapter uses. */
export interface YjsAwarenessTransport {
  readonly clientId: string;
  setAwareness(channel: string, payload: Uint8Array | null): void;
  awareness(channel: string): Map<string, AwarenessFrame>;
}

export interface YjsAwarenessOptions {
  /** At most one cursor update is sent per this many milliseconds; the latest one always goes out. */
  throttleMs?: number;
}

/**
 * The Yjs `Awareness` interface (the one `y-protocols` providers expose) on top of a syncbase
 * awareness channel, so editor bindings that draw remote cursors work with a
 * `@crdtField(yjsCodec)` document and no Yjs provider:
 *
 * ```ts
 * const awareness = createYjsAwareness(store, `doc:${issue.id}`, doc);
 * CollaborationCaret.configure({ provider: { awareness }, user: { name, color } });
 * // when the editor goes away
 * awareness.destroy();
 * ```
 *
 * States are keyed by Yjs client id, as editor bindings expect. Who a state belongs to is
 * what the sender wrote in it; `userIdOf(clientID)` is the user the server saw it come from.
 */
export class SyncbaseYjsAwareness {
  readonly doc: { readonly clientID: number };
  readonly clientID: number;
  /** Every known state by Yjs client id, this client's included. */
  readonly states = new Map<number, YjsAwarenessState>();

  readonly channel: string;

  private readonly _store: YjsAwarenessTransport;
  private readonly _throttleMs: number;
  private readonly _listeners = {
    change: new Set<YjsAwarenessListener>(),
    update: new Set<YjsAwarenessListener>(),
  };
  /** The frame each remote state came from: a new frame object means a new state. */
  private readonly _remote = new Map<number, AwarenessFrame>();
  private _local: YjsAwarenessState | null = null;
  private _lastSentAt = 0;
  private _sendTimer: ReturnType<typeof setTimeout> | null = null;
  private _stopWatching: (() => void) | null;

  constructor(
    store: YjsAwarenessTransport,
    channel: string,
    doc: { readonly clientID: number },
    options: YjsAwarenessOptions = {},
  ) {
    this._store = store;
    this.channel = channel;
    this.doc = doc;
    this.clientID = doc.clientID;
    this._throttleMs = options.throttleMs ?? 50;
    this._stopWatching = autorun(() => {
      const frames = store.awareness(channel);
      untrack(() => this.applyFrames(frames));
    });
  }

  getStates(): Map<number, YjsAwarenessState> {
    return this.states;
  }

  getLocalState(): YjsAwarenessState | null {
    return this._local;
  }

  /** `null` removes this client from the channel. */
  setLocalState(state: YjsAwarenessState | null): void {
    if (!this._stopWatching) return;
    const had = this._local !== null;
    this._local = state;
    if (state === null) {
      if (!had) return;
      this.states.delete(this.clientID);
      this.cancelSend();
      this._store.setAwareness(this.channel, null);
      this.emit({ added: [], updated: [], removed: [this.clientID] }, "local");
      return;
    }
    this.states.set(this.clientID, state);
    this.scheduleSend();
    this.emit(
      had
        ? { added: [], updated: [this.clientID], removed: [] }
        : { added: [this.clientID], updated: [], removed: [] },
      "local",
    );
  }

  setLocalStateField(field: string, value: unknown): void {
    this.setLocalState({ ...this._local, [field]: value });
  }

  /** The user the server saw this client's state come from, or `undefined` for an unknown client. */
  userIdOf(clientID: number): string | undefined {
    return this._remote.get(clientID)?.userId;
  }

  on(event: "change" | "update", listener: YjsAwarenessListener): void {
    this._listeners[event]?.add(listener);
  }

  off(event: "change" | "update", listener: YjsAwarenessListener): void {
    this._listeners[event]?.delete(listener);
  }

  /** Leave the channel and stop listening. */
  destroy(): void {
    if (!this._stopWatching) return;
    this.setLocalState(null);
    this._stopWatching();
    this._stopWatching = null;
    this._listeners.change.clear();
    this._listeners.update.clear();
  }

  private applyFrames(frames: Map<string, AwarenessFrame>): void {
    const next = new Map<number, { frame: AwarenessFrame; state: YjsAwarenessState }>();
    for (const frame of frames.values()) {
      if (frame.clientId === this._store.clientId) continue;
      const decoded = decodeAwarenessFrame(frame);
      // A peer cannot speak for this client.
      if (!decoded || decoded.id === this.clientID) continue;
      next.set(decoded.id, { frame, state: decoded.state });
    }
    const change: YjsAwarenessChange = { added: [], updated: [], removed: [] };
    for (const id of this._remote.keys()) {
      if (next.has(id)) continue;
      this._remote.delete(id);
      this.states.delete(id);
      change.removed.push(id);
    }
    for (const [id, { frame, state }] of next) {
      const known = this._remote.get(id);
      if (known === frame) continue;
      (known ? change.updated : change.added).push(id);
      this._remote.set(id, frame);
      this.states.set(id, state);
    }
    if (change.added.length + change.updated.length + change.removed.length > 0) {
      this.emit(change, "remote");
    }
  }

  private emit(change: YjsAwarenessChange, origin: unknown): void {
    for (const listener of [...this._listeners.change]) listener(change, origin);
    for (const listener of [...this._listeners.update]) listener(change, origin);
  }

  private scheduleSend(): void {
    if (this._sendTimer !== null) return;
    const wait = this._lastSentAt + this._throttleMs - Date.now();
    if (wait <= 0) {
      this.send();
      return;
    }
    this._sendTimer = setTimeout(() => {
      this._sendTimer = null;
      this.send();
    }, wait);
  }

  private cancelSend(): void {
    if (this._sendTimer !== null) clearTimeout(this._sendTimer);
    this._sendTimer = null;
  }

  private send(): void {
    if (this._local === null) return;
    this._lastSentAt = Date.now();
    this._store.setAwareness(
      this.channel,
      new TextEncoder().encode(JSON.stringify({ id: this.clientID, state: this._local })),
    );
  }
}

export function createYjsAwareness(
  store: YjsAwarenessTransport,
  channel: string,
  doc: { readonly clientID: number },
  options?: YjsAwarenessOptions,
): SyncbaseYjsAwareness {
  return new SyncbaseYjsAwareness(store, channel, doc, options);
}

type DecodedAwareness = { id: number; state: YjsAwarenessState } | null;
/** A frame is immutable, so it is parsed once however often the channel changes. */
const decodedFrames = new WeakMap<AwarenessFrame, { value: DecodedAwareness }>();

function decodeAwarenessFrame(frame: AwarenessFrame): DecodedAwareness {
  let cached = decodedFrames.get(frame);
  if (!cached) {
    cached = { value: decodeAwarenessPayload(frame.payload) };
    decodedFrames.set(frame, cached);
  }
  return cached.value;
}

function decodeAwarenessPayload(payload: Uint8Array): DecodedAwareness {
  try {
    const value = JSON.parse(new TextDecoder().decode(payload)) as { id?: unknown; state?: unknown };
    if (typeof value.id !== "number" || typeof value.state !== "object" || value.state === null) return null;
    return { id: value.id, state: value.state as YjsAwarenessState };
  } catch {
    return null;
  }
}
