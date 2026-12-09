// The server-side packages, as a Worker or a Node server imports them.
import { WorkspaceSequencer, createSyncbaseWorker } from "@syncbase/cf";
import { Signal } from "@syncbase/reactive";
import { WorkspaceFanout } from "@syncbase/runtime";
import { defineSchema } from "@syncbase/schema";
import { initSyncbaseWasmSync } from "@syncbase/wasm";
import wasmModule from "@syncbase/wasm/syncbase_wasm_bg.wasm";

export const used = [WorkspaceSequencer, WorkspaceFanout, createSyncbaseWorker, Signal, defineSchema, initSyncbaseWasmSync(wasmModule)];
