/**
 * React Native / Expo runtime adapters for `@syncbase/client`.
 *
 * - `createKeyValueOpfsRoot`: plugs MMKV, AsyncStorage, or Expo FileSystem into an engine
 *   host (`createInProcessHost({ opfsOptions: { getOpfsRoot } })`) as the directory its
 *   replica, segments and `pending.sbw1` live in.
 * - `attachReactNativeLifecycle`: disconnects cleanly on iOS/Android backgrounding
 *   and catches up (`fetchDelta` / `performRebootstrap`) immediately on foreground
 *   resume or network recovery.
 */

import type { OpfsDirectoryHandleLike, OpfsFileHandleLike, SyncedStore } from "@syncbase/client";

/** Minimal binary or string KV backend (matches MMKV, AsyncStorage, SecureStore, Expo SQLite). */
export interface KeyValueBackend {
  getBytes?(key: string): Uint8Array | null | Promise<Uint8Array | null>;
  setBytes?(key: string, value: Uint8Array): void | Promise<void>;
  getString?(key: string): string | null | Promise<string | null>;
  setString?(key: string, value: string): void | Promise<void>;
  delete(key: string): void | Promise<void>;
}

function toBase64(bytes: Uint8Array): string {
  let bin = "";
  for (let i = 0; i < bytes.length; i++) bin += String.fromCharCode(bytes[i]!);
  return btoa(bin);
}

function fromBase64(str: string): Uint8Array {
  const bin = atob(str);
  const out = new Uint8Array(bin.length);
  for (let i = 0; i < bin.length; i++) out[i] = bin.charCodeAt(i);
  return out;
}

/**
 * An OPFS-shaped directory tree over a key-value store: each file is one key
 * (`syncbase:<name>:<path>`), and the key `syncbase:<name>:` lists the files (for removing
 * a directory). Pass it as the engine host's `getOpfsRoot`.
 */
export function createKeyValueOpfsRoot(backend: KeyValueBackend, name: string): OpfsDirectoryHandleLike {
  const prefix = `syncbase:${name}:`;
  const read = async (key: string): Promise<Uint8Array | null> => {
    if (backend.getBytes) return (await backend.getBytes(key)) ?? null;
    if (backend.getString) {
      const b64 = await backend.getString(key);
      return b64 === null || b64 === undefined ? null : fromBase64(b64);
    }
    throw new Error("KeyValueBackend must implement getBytes or getString");
  };
  const write = async (key: string, bytes: Uint8Array): Promise<void> => {
    if (backend.setBytes) await backend.setBytes(key, bytes);
    else if (backend.setString) await backend.setString(key, toBase64(bytes));
    else throw new Error("KeyValueBackend must implement setBytes or setString");
  };
  let index: Promise<Set<string>> | null = null;
  const files = () =>
    (index ??= read(prefix).then((b) => new Set<string>(b && b.length > 0 ? JSON.parse(new TextDecoder().decode(b)) : [])));
  const saveIndex = async (set: Set<string>) => write(prefix, new TextEncoder().encode(JSON.stringify([...set])));

  const dir = (path: string): OpfsDirectoryHandleLike => ({
    async getDirectoryHandle(child) {
      return dir(`${path}${child}/`);
    },
    async getFileHandle(child, opts) {
      const file = `${path}${child}`;
      if (!opts?.create && !(await files()).has(file)) {
        throw Object.assign(new Error(`Not found: ${file}`), { name: "NotFoundError" });
      }
      const handle: OpfsFileHandleLike = {
        async createWritable() {
          const chunks: Uint8Array[] = [];
          return {
            async write(data: Uint8Array) {
              chunks.push(new Uint8Array(data));
            },
            async close() {
              const bytes = new Uint8Array(chunks.reduce((n, c) => n + c.length, 0));
              let at = 0;
              for (const c of chunks) {
                bytes.set(c, at);
                at += c.length;
              }
              await write(prefix + file, bytes);
              const set = await files();
              if (!set.has(file)) {
                set.add(file);
                await saveIndex(set);
              }
            },
          };
        },
        async getFile() {
          const bytes = (await read(prefix + file)) ?? new Uint8Array();
          return { arrayBuffer: async () => bytes.slice().buffer };
        },
      };
      return handle;
    },
    async removeEntry(child) {
      const target = `${path}${child}`;
      const set = await files();
      let changed = false;
      for (const file of [...set]) {
        if (file !== target && !file.startsWith(`${target}/`)) continue;
        await backend.delete(prefix + file);
        set.delete(file);
        changed = true;
      }
      if (changed) await saveIndex(set);
    },
  });
  return dir("");
}

export type AppStateStatus = "active" | "background" | "inactive" | string;

export interface AppStateLike {
  addEventListener(
    type: "change",
    listener: (nextState: AppStateStatus) => void,
  ): { remove(): void };
}

export interface NetInfoLike {
  addEventListener(
    listener: (state: { isConnected?: boolean | null }) => void,
  ): () => void;
}

/**
 * Bridge React Native `AppState` and `@react-native-community/netinfo` to a
 * `SyncedStore` so iOS/Android background suspension flushes its host's replica cleanly
 * and foreground resume immediately catches up missed deltas.
 */
export function attachReactNativeLifecycle(
  store: SyncedStore,
  adapters: { appState?: AppStateLike; netInfo?: NetInfoLike },
): () => void {
  const cleanups: Array<() => void> = [];
  let wasBackground = false;

  if (adapters.appState) {
    const sub = adapters.appState.addEventListener("change", (next) => {
      if (next === "background") {
        wasBackground = true;
        void store.flushPersistence().finally(() => {
          store.disconnect();
        });
      } else if (next === "active" && wasBackground) {
        wasBackground = false;
        void store.connect().catch(() => {});
      }
    });
    cleanups.push(() => sub.remove());
  }

  if (adapters.netInfo) {
    let prevConnected: boolean | null = null;
    const unsub = adapters.netInfo.addEventListener((state) => {
      const connected = Boolean(state.isConnected);
      if (connected && prevConnected === false) {
        void store.connect().catch(() => {});
      }
      prevConnected = connected;
    });
    cleanups.push(unsub);
  }

  return () => {
    for (const fn of cleanups) fn();
  };
}
