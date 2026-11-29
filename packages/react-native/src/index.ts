/**
 * React Native / Expo runtime adapters for `@syncbase/client`.
 *
 * - `createKeyValuePersistence`: plugs MMKV, AsyncStorage, or Expo FileSystem
 *   into `SyncedStore({ persistence })` using compact `SBW1` binary snapshots.
 * - `attachReactNativeLifecycle`: disconnects cleanly on iOS/Android backgrounding
 *   and catches up (`fetchDelta` / `performRebootstrap`) immediately on foreground
 *   resume or network recovery.
 */

import {
  type PersistedStoreSnapshot,
  type SyncPersistence,
  type SyncedStore,
  decodeWire,
  encodeWire,
} from "@syncbase/client";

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

export function createKeyValuePersistence(
  backend: KeyValueBackend,
  name: string,
  backendLabel = "rn-kv",
): SyncPersistence {
  const key = `syncbase:snapshot:${name}`;
  return {
    backendName: backendLabel,
    async load(): Promise<PersistedStoreSnapshot | null> {
      try {
        let bytes: Uint8Array | null = null;
        if (backend.getBytes) {
          bytes = await backend.getBytes(key);
        } else if (backend.getString) {
          const b64 = await backend.getString(key);
          bytes = b64 ? fromBase64(b64) : null;
        }
        return bytes && bytes.length > 0 ? decodeWire<PersistedStoreSnapshot>(bytes) : null;
      } catch {
        return null;
      }
    },
    async save(snapshot: PersistedStoreSnapshot): Promise<void> {
      const bytes = encodeWire(snapshot);
      if (backend.setBytes) {
        await backend.setBytes(key, bytes);
      } else if (backend.setString) {
        await backend.setString(key, toBase64(bytes));
      } else {
        throw new Error("KeyValueBackend must implement setBytes or setString");
      }
    },
    async clear(): Promise<void> {
      await backend.delete(key);
    },
  };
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
 * `SyncedStore` so iOS/Android background suspension flushes persistence cleanly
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
