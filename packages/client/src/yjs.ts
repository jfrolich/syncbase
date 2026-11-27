import type { CrdtCodec } from "./crdt.ts";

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
