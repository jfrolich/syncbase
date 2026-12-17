import {
  createYjsCodec, FractionalOrderCrdtCodec, LwwSetCrdtCodec, PnCounterCrdtCodec,
  type CrdtCodec, type CrdtFieldState,
} from "@syncbase/client";
import * as Y from "yjs";

const yjs = createYjsCodec(Y);

function restore<T>(codec: CrdtCodec<T>, state?: CrdtFieldState) {
  const doc = codec.createDoc();
  if (state) {
    codec.applyUpdate(doc, state.checkpoint);
    for (const { bytes } of state.updates) codec.applyUpdate(doc, bytes);
  }
  return doc;
}

export function inspectCrdt(kind: string, state?: CrdtFieldState) {
  switch (kind) {
    case "pn_counter": {
      const doc = restore(PnCounterCrdtCodec, state);
      return { kind, value: doc.value, increment: (client: string, by: number) => doc.increment(client, by) } as const;
    }
    case "lww_set": {
      const doc = restore(LwwSetCrdtCodec, state);
      return { kind, items: doc.values(), add: (item: string) => doc.add(item), remove: (item: string) => doc.remove(item) } as const;
    }
    case "fractional_order": {
      const doc = restore(FractionalOrderCrdtCodec, state);
      const items = doc.orderedIds();
      return { kind, items, append(item: string) {
        doc.moveBetween(item, items.filter(id => id !== item).at(-1) ?? null, null);
        return FractionalOrderCrdtCodec.encodeState(doc);
      } } as const;
    }
    case "yrs": {
      const doc = restore(yjs, state);
      const roots = [...doc.share.keys()];
      const key = roots.includes("content") || !roots.length ? "content" : roots[0]!;
      const text = doc.getText(key);
      const value = text.toString();
      // An arbitrary Yjs document may contain maps, embeds or formatting. Don't flatten them.
      if (Object.keys(text.getAttributes()).length || text.length !== value.length || text.toDelta().some((part: { insert: unknown; attributes?: unknown }) =>
        typeof part.insert !== "string" || part.attributes)) return { kind: "metadata", roots } as const;
      return { kind, key, value, edit(next: string) {
        const before = Y.encodeStateVector(doc);
        doc.transact(() => {
          text.delete(0, text.length);
          text.insert(0, next);
        });
        return Y.encodeStateAsUpdate(doc, before);
      } } as const;
    }
    default: throw Error(`Unknown codec: ${kind}`);
  }
}
