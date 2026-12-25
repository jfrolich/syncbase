/* @ts-self-types="./syncbase_wasm.d.ts" */

/**
 * Stateful Rust database engine exposed to both browser OPFS Workers and
 * Cloudflare Durable Objects / Workers.
 */
export class WasmEngine {
    static __wrap(ptr) {
        const obj = Object.create(WasmEngine.prototype);
        obj.__wbg_ptr = ptr;
        WasmEngineFinalization.register(obj, obj.__wbg_ptr, obj);
        return obj;
    }
    __destroy_into_raw() {
        const ptr = this.__wbg_ptr;
        this.__wbg_ptr = 0;
        WasmEngineFinalization.unregister(this);
        return ptr;
    }
    free() {
        const ptr = this.__destroy_into_raw();
        wasm.__wbg_wasmengine_free(ptr, 0);
    }
    /**
     * Drop the running job and what it wrote (a flush keeps its frozen
     * memtable for the next flush).
     */
    abandonJob() {
        wasm.wasmengine_abandonJob(this.__wbg_ptr);
    }
    /**
     * Grouped aggregate over the named fork overlay.
     * @param {string} overlay
     * @param {string} spec_json
     * @param {string | null} [filter_json]
     * @returns {string}
     */
    aggregateInOverlayJson(overlay, spec_json, filter_json) {
        let deferred5_0;
        let deferred5_1;
        try {
            let ptr0, len0, ptr1, len1, ptr2, len2;
            try {
                ptr0 = passStringToWasm0(overlay, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
                len0 = WASM_VECTOR_LEN;
                ptr1 = passStringToWasm0(spec_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
                len1 = WASM_VECTOR_LEN;
                ptr2 = isLikeNone(filter_json) ? 0 : passStringToWasm0(filter_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
                len2 = WASM_VECTOR_LEN;
            } catch (e) {
                if (ptr2) { wasm.__wbindgen_free(ptr2, len2 * 1, 1); }
                if (ptr1) { wasm.__wbindgen_free(ptr1, len1 * 1, 1); }
                if (ptr0) { wasm.__wbindgen_free(ptr0, len0 * 1, 1); }
                throw e;
            }
            const ret = wasm.wasmengine_aggregateInOverlayJson(this.__wbg_ptr, ptr0, len0, ptr1, len1, ptr2, len2);
            var ptr4 = ret[0];
            var len4 = ret[1];
            if (ret[3]) {
                ptr4 = 0; len4 = 0;
                throw takeFromExternrefTable0(ret[2]);
            }
            deferred5_0 = ptr4;
            deferred5_1 = len4;
            return getStringFromWasm0(ptr4, len4);
        } finally {
            wasm.__wbindgen_free(deferred5_0, deferred5_1, 1);
        }
    }
    /**
     * Grouped aggregate (`QuerySpec.aggregate`) over the optimistic view:
     * JSON `AggregateResult`.
     * @param {string} spec_json
     * @param {string | null} [filter_json]
     * @returns {string}
     */
    aggregateJson(spec_json, filter_json) {
        let deferred4_0;
        let deferred4_1;
        try {
            let ptr0, len0, ptr1, len1;
            try {
                ptr0 = passStringToWasm0(spec_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
                len0 = WASM_VECTOR_LEN;
                ptr1 = isLikeNone(filter_json) ? 0 : passStringToWasm0(filter_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
                len1 = WASM_VECTOR_LEN;
            } catch (e) {
                if (ptr1) { wasm.__wbindgen_free(ptr1, len1 * 1, 1); }
                if (ptr0) { wasm.__wbindgen_free(ptr0, len0 * 1, 1); }
                throw e;
            }
            const ret = wasm.wasmengine_aggregateJson(this.__wbg_ptr, ptr0, len0, ptr1, len1);
            var ptr3 = ret[0];
            var len3 = ret[1];
            if (ret[3]) {
                ptr3 = 0; len3 = 0;
                throw takeFromExternrefTable0(ret[2]);
            }
            deferred4_0 = ptr3;
            deferred4_1 = len3;
            return getStringFromWasm0(ptr3, len3);
        } finally {
            wasm.__wbindgen_free(deferred4_0, deferred4_1, 1);
        }
    }
    /**
     * @param {string} name
     * @param {string} client_event_id
     * @param {string} op_json
     * @returns {string}
     */
    applyLocalToOverlay(name, client_event_id, op_json) {
        let deferred5_0;
        let deferred5_1;
        try {
            let ptr0, len0, ptr1, len1, ptr2, len2;
            try {
                ptr0 = passStringToWasm0(name, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
                len0 = WASM_VECTOR_LEN;
                ptr1 = passStringToWasm0(client_event_id, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
                len1 = WASM_VECTOR_LEN;
                ptr2 = passStringToWasm0(op_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
                len2 = WASM_VECTOR_LEN;
            } catch (e) {
                if (ptr2) { wasm.__wbindgen_free(ptr2, len2 * 1, 1); }
                if (ptr1) { wasm.__wbindgen_free(ptr1, len1 * 1, 1); }
                if (ptr0) { wasm.__wbindgen_free(ptr0, len0 * 1, 1); }
                throw e;
            }
            const ret = wasm.wasmengine_applyLocalToOverlay(this.__wbg_ptr, ptr0, len0, ptr1, len1, ptr2, len2);
            var ptr4 = ret[0];
            var len4 = ret[1];
            if (ret[3]) {
                ptr4 = 0; len4 = 0;
                throw takeFromExternrefTable0(ret[2]);
            }
            deferred5_0 = ptr4;
            deferred5_1 = len4;
            return getStringFromWasm0(ptr4, len4);
        } finally {
            wasm.__wbindgen_free(deferred5_0, deferred5_1, 1);
        }
    }
    /**
     * @param {string} client_event_id
     * @param {string} op_json
     * @returns {string}
     */
    applyLocal(client_event_id, op_json) {
        let deferred4_0;
        let deferred4_1;
        try {
            let ptr0, len0, ptr1, len1;
            try {
                ptr0 = passStringToWasm0(client_event_id, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
                len0 = WASM_VECTOR_LEN;
                ptr1 = passStringToWasm0(op_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
                len1 = WASM_VECTOR_LEN;
            } catch (e) {
                if (ptr1) { wasm.__wbindgen_free(ptr1, len1 * 1, 1); }
                if (ptr0) { wasm.__wbindgen_free(ptr0, len0 * 1, 1); }
                throw e;
            }
            const ret = wasm.wasmengine_applyLocal(this.__wbg_ptr, ptr0, len0, ptr1, len1);
            var ptr3 = ret[0];
            var len3 = ret[1];
            if (ret[3]) {
                ptr3 = 0; len3 = 0;
                throw takeFromExternrefTable0(ret[2]);
            }
            deferred4_0 = ptr3;
            deferred4_1 = len3;
            return getStringFromWasm0(ptr3, len3);
        } finally {
            wasm.__wbindgen_free(deferred4_0, deferred4_1, 1);
        }
    }
    /**
     * @param {string} batch_json
     * @param {Uint8Array | number[] | null} [completions]
     * @returns {string}
     */
    applyServerBatch(batch_json, completions) {
        let deferred4_0;
        let deferred4_1;
        try {
            let ptr0, len0, ptr1, len1;
            try {
                ptr0 = passStringToWasm0(batch_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
                len0 = WASM_VECTOR_LEN;
                ptr1 = isLikeNone(completions) ? 0 : passArray8ToWasm0(completions, wasm.__wbindgen_malloc);
                len1 = WASM_VECTOR_LEN;
            } catch (e) {
                if (ptr1) { wasm.__wbindgen_free(ptr1, len1 * 1, 1); }
                if (ptr0) { wasm.__wbindgen_free(ptr0, len0 * 1, 1); }
                throw e;
            }
            const ret = wasm.wasmengine_applyServerBatch(this.__wbg_ptr, ptr0, len0, ptr1, len1);
            var ptr3 = ret[0];
            var len3 = ret[1];
            if (ret[3]) {
                ptr3 = 0; len3 = 0;
                throw takeFromExternrefTable0(ret[2]);
            }
            deferred4_0 = ptr3;
            deferred4_1 = len3;
            return getStringFromWasm0(ptr3, len3);
        } finally {
            wasm.__wbindgen_free(deferred4_0, deferred4_1, 1);
        }
    }
    /**
     * Start merging snapshot rows (a rows frame) in slices (`ingestStep`).
     * The frame is taken by value: one copy in WebAssembly memory, not two
     * (RFC 0004 section 10.8).
     * @param {Uint8Array | number[]} rows
     * @param {bigint | null} [head_seq]
     */
    beginHydrate(rows, head_seq) {
        const val2 = BigInt.asIntN(64, (isLikeNone(head_seq) ? BigInt(0) : head_seq));
        const ptr0 = passArray8ToWasm0(rows, wasm.__wbindgen_malloc);
        const len0 = WASM_VECTOR_LEN;
        const ret = wasm.wasmengine_beginHydrate(this.__wbg_ptr, ptr0, len0, !isLikeNone(head_seq), val2);
        if (ret[1]) {
            throw takeFromExternrefTable0(ret[0]);
        }
    }
    /**
     * Start a load (`SyncbaseEngine::begin_load`): an empty engine to fill beside this one, and
     * then to give to `finishLoad`, or to `discardLoad`. Begin it before fetching.
     * @returns {WasmEngine}
     */
    beginLoad() {
        const ret = wasm.wasmengine_beginLoad(this.__wbg_ptr);
        return WasmEngine.__wrap(ret);
    }
    /**
     * Start applying a server batch in slices (`ingestStep`); an engine
     * host does this for a large batch so queries run between slices.
     * @param {string} batch_json
     */
    beginServerBatch(batch_json) {
        const ptr0 = passStringToWasm0(batch_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
        const len0 = WASM_VECTOR_LEN;
        const ret = wasm.wasmengine_beginServerBatch(this.__wbg_ptr, ptr0, len0);
        if (ret[1]) {
            throw takeFromExternrefTable0(ret[0]);
        }
    }
    /**
     * Whether a load begun at `token` may go on: `false` after a clear, a purge or another load.
     * @param {bigint} token
     * @returns {boolean}
     */
    checkLoad(token) {
        const ret = wasm.wasmengine_checkLoad(this.__wbg_ptr, token);
        return ret !== 0;
    }
    /**
     * Whether rows fetched since `token` may go in: `false` after a clear, a purge or a load, or
     * when the server took away too many rows to remember. A row that it took away meanwhile stays
     * out by itself.
     * @param {bigint} token
     * @returns {boolean}
     */
    checkRead(token) {
        const ret = wasm.wasmengine_checkRead(this.__wbg_ptr, token);
        return ret !== 0;
    }
    /**
     * Fold the replay log into one checkpoint of the whole memtable
     * (`SyncbaseEngine::checkpoint_memtable`).
     */
    checkpointMemtable() {
        const ret = wasm.wasmengine_checkpointMemtable(this.__wbg_ptr);
        if (ret[1]) {
            throw takeFromExternrefTable0(ret[0]);
        }
    }
    /**
     * Forget everything saved: the rows, what they cover and the pending writes, which
     * `takeDroppedWrites` reports. Drafts keep theirs.
     */
    clear() {
        const ret = wasm.wasmengine_clear(this.__wbg_ptr);
        if (ret[1]) {
            throw takeFromExternrefTable0(ret[0]);
        }
    }
    /**
     * @param {string | null | undefined} client_event_id
     * @param {string} op_json
     * @returns {string}
     */
    commitAuthoritative(client_event_id, op_json) {
        let deferred4_0;
        let deferred4_1;
        try {
            let ptr0, len0, ptr1, len1;
            try {
                ptr0 = isLikeNone(client_event_id) ? 0 : passStringToWasm0(client_event_id, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
                len0 = WASM_VECTOR_LEN;
                ptr1 = passStringToWasm0(op_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
                len1 = WASM_VECTOR_LEN;
            } catch (e) {
                if (ptr1) { wasm.__wbindgen_free(ptr1, len1 * 1, 1); }
                if (ptr0) { wasm.__wbindgen_free(ptr0, len0 * 1, 1); }
                throw e;
            }
            const ret = wasm.wasmengine_commitAuthoritative(this.__wbg_ptr, ptr0, len0, ptr1, len1);
            var ptr3 = ret[0];
            var len3 = ret[1];
            if (ret[3]) {
                ptr3 = 0; len3 = 0;
                throw takeFromExternrefTable0(ret[2]);
            }
            deferred4_0 = ptr3;
            deferred4_1 = len3;
            return getStringFromWasm0(ptr3, len3);
        } finally {
            wasm.__wbindgen_free(deferred4_0, deferred4_1, 1);
        }
    }
    /**
     * @param {bigint} tombstone_watermark
     * @returns {string | undefined}
     */
    compactAll(tombstone_watermark) {
        const ret = wasm.wasmengine_compactAll(this.__wbg_ptr, tombstone_watermark);
        if (ret[3]) {
            throw takeFromExternrefTable0(ret[2]);
        }
        let v1;
        if (ret[0] !== 0) {
            v1 = getStringFromWasm0(ret[0], ret[1]);
            wasm.__wbindgen_free(ret[0], ret[1] * 1, 1);
        }
        return v1;
    }
    /**
     * Every row of a bootstrap of the groups `groupsJson` is in.
     * @param {string} groups_json
     */
    complete(groups_json) {
        const ptr0 = passStringToWasm0(groups_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
        const len0 = WASM_VECTOR_LEN;
        const ret = wasm.wasmengine_complete(this.__wbg_ptr, ptr0, len0);
        if (ret[1]) {
            throw takeFromExternrefTable0(ret[0]);
        }
    }
    /**
     * The hello named the groups `givenJson` of those asked for: the rows of others go. Returns
     * whether the host must load again (`SyncbaseEngine::lacks_groups`).
     * @param {string} asked_json
     * @param {string} given_json
     * @returns {boolean}
     */
    confirmGroups(asked_json, given_json) {
        let ptr0, len0, ptr1, len1;
        try {
            ptr0 = passStringToWasm0(asked_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len0 = WASM_VECTOR_LEN;
            ptr1 = passStringToWasm0(given_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len1 = WASM_VECTOR_LEN;
        } catch (e) {
            if (ptr1) { wasm.__wbindgen_free(ptr1, len1 * 1, 1); }
            if (ptr0) { wasm.__wbindgen_free(ptr0, len0 * 1, 1); }
            throw e;
        }
        const ret = wasm.wasmengine_confirmGroups(this.__wbg_ptr, ptr0, len0, ptr1, len1);
        if (ret[2]) {
            throw takeFromExternrefTable0(ret[1]);
        }
        return ret[0] !== 0;
    }
    /**
     * @param {string} model
     * @param {string} index_name
     * @param {string} key_value
     * @param {string | null} [filter_json]
     * @returns {number}
     */
    countIndex(model, index_name, key_value, filter_json) {
        let ptr0, len0, ptr1, len1, ptr2, len2, ptr3, len3;
        try {
            ptr0 = passStringToWasm0(model, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len0 = WASM_VECTOR_LEN;
            ptr1 = passStringToWasm0(index_name, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len1 = WASM_VECTOR_LEN;
            ptr2 = passStringToWasm0(key_value, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len2 = WASM_VECTOR_LEN;
            ptr3 = isLikeNone(filter_json) ? 0 : passStringToWasm0(filter_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len3 = WASM_VECTOR_LEN;
        } catch (e) {
            if (ptr3) { wasm.__wbindgen_free(ptr3, len3 * 1, 1); }
            if (ptr2) { wasm.__wbindgen_free(ptr2, len2 * 1, 1); }
            if (ptr1) { wasm.__wbindgen_free(ptr1, len1 * 1, 1); }
            if (ptr0) { wasm.__wbindgen_free(ptr0, len0 * 1, 1); }
            throw e;
        }
        const ret = wasm.wasmengine_countIndex(this.__wbg_ptr, ptr0, len0, ptr1, len1, ptr2, len2, ptr3, len3);
        if (ret[2]) {
            throw takeFromExternrefTable0(ret[1]);
        }
        return ret[0] >>> 0;
    }
    /**
     * Number of rows matching `spec.filter` in the named fork overlay.
     * @param {string} overlay
     * @param {string} spec_json
     * @param {string | null} [filter_json]
     * @returns {number}
     */
    countQueryInOverlayJson(overlay, spec_json, filter_json) {
        let ptr0, len0, ptr1, len1, ptr2, len2;
        try {
            ptr0 = passStringToWasm0(overlay, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len0 = WASM_VECTOR_LEN;
            ptr1 = passStringToWasm0(spec_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len1 = WASM_VECTOR_LEN;
            ptr2 = isLikeNone(filter_json) ? 0 : passStringToWasm0(filter_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len2 = WASM_VECTOR_LEN;
        } catch (e) {
            if (ptr2) { wasm.__wbindgen_free(ptr2, len2 * 1, 1); }
            if (ptr1) { wasm.__wbindgen_free(ptr1, len1 * 1, 1); }
            if (ptr0) { wasm.__wbindgen_free(ptr0, len0 * 1, 1); }
            throw e;
        }
        const ret = wasm.wasmengine_countQueryInOverlayJson(this.__wbg_ptr, ptr0, len0, ptr1, len1, ptr2, len2);
        if (ret[2]) {
            throw takeFromExternrefTable0(ret[1]);
        }
        return ret[0] >>> 0;
    }
    /**
     * Number of rows matching `spec.filter` over the optimistic view.
     * @param {string} spec_json
     * @param {string | null} [filter_json]
     * @returns {number}
     */
    countQueryJson(spec_json, filter_json) {
        let ptr0, len0, ptr1, len1;
        try {
            ptr0 = passStringToWasm0(spec_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len0 = WASM_VECTOR_LEN;
            ptr1 = isLikeNone(filter_json) ? 0 : passStringToWasm0(filter_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len1 = WASM_VECTOR_LEN;
        } catch (e) {
            if (ptr1) { wasm.__wbindgen_free(ptr1, len1 * 1, 1); }
            if (ptr0) { wasm.__wbindgen_free(ptr0, len0 * 1, 1); }
            throw e;
        }
        const ret = wasm.wasmengine_countQueryJson(this.__wbg_ptr, ptr0, len0, ptr1, len1);
        if (ret[2]) {
            throw takeFromExternrefTable0(ret[1]);
        }
        return ret[0] >>> 0;
    }
    /**
     * The rows of this list are all in; it is the one used last.
     * @param {string} model
     * @param {string} index
     * @param {string} key
     */
    coverSlice(model, index, key) {
        let ptr0, len0, ptr1, len1, ptr2, len2;
        try {
            ptr0 = passStringToWasm0(model, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len0 = WASM_VECTOR_LEN;
            ptr1 = passStringToWasm0(index, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len1 = WASM_VECTOR_LEN;
            ptr2 = passStringToWasm0(key, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len2 = WASM_VECTOR_LEN;
        } catch (e) {
            if (ptr2) { wasm.__wbindgen_free(ptr2, len2 * 1, 1); }
            if (ptr1) { wasm.__wbindgen_free(ptr1, len1 * 1, 1); }
            if (ptr0) { wasm.__wbindgen_free(ptr0, len0 * 1, 1); }
            throw e;
        }
        const ret = wasm.wasmengine_coverSlice(this.__wbg_ptr, ptr0, len0, ptr1, len1, ptr2, len2);
        if (ret[1]) {
            throw takeFromExternrefTable0(ret[0]);
        }
    }
    /**
     * What the replica holds (`Coverage` JSON).
     * @returns {string}
     */
    coverage() {
        let deferred2_0;
        let deferred2_1;
        try {
            const ret = wasm.wasmengine_coverage(this.__wbg_ptr);
            var ptr1 = ret[0];
            var len1 = ret[1];
            if (ret[3]) {
                ptr1 = 0; len1 = 0;
                throw takeFromExternrefTable0(ret[2]);
            }
            deferred2_0 = ptr1;
            deferred2_1 = len1;
            return getStringFromWasm0(ptr1, len1);
        } finally {
            wasm.__wbindgen_free(deferred2_0, deferred2_1, 1);
        }
    }
    /**
     * Whether an answer for the groups `givenJson` covers all that the replica holds. One that
     * covers fewer must not go in (`SyncbaseEngine::covers_groups`).
     * @param {string} given_json
     * @returns {boolean}
     */
    coversGroups(given_json) {
        const ptr0 = passStringToWasm0(given_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
        const len0 = WASM_VECTOR_LEN;
        const ret = wasm.wasmengine_coversGroups(this.__wbg_ptr, ptr0, len0);
        if (ret[2]) {
            throw takeFromExternrefTable0(ret[1]);
        }
        return ret[0] !== 0;
    }
    /**
     * @param {string} name
     * @param {boolean} from_optimistic
     */
    createOverlay(name, from_optimistic) {
        const val2 = +from_optimistic;
        const ptr0 = passStringToWasm0(name, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
        const len0 = WASM_VECTOR_LEN;
        const ret = wasm.wasmengine_createOverlay(this.__wbg_ptr, ptr0, len0, val2);
        if (ret[1]) {
            throw takeFromExternrefTable0(ret[0]);
        }
    }
    /**
     * `Coverage::cursors` (JSON).
     * @returns {string}
     */
    cursors() {
        let deferred2_0;
        let deferred2_1;
        try {
            const ret = wasm.wasmengine_cursors(this.__wbg_ptr);
            var ptr1 = ret[0];
            var len1 = ret[1];
            if (ret[3]) {
                ptr1 = 0; len1 = 0;
                throw takeFromExternrefTable0(ret[2]);
            }
            deferred2_0 = ptr1;
            deferred2_1 = len1;
            return getStringFromWasm0(ptr1, len1);
        } finally {
            wasm.__wbindgen_free(deferred2_0, deferred2_1, 1);
        }
    }
    discardLoad() {
        const ptr = this.__destroy_into_raw();
        wasm.wasmengine_discardLoad(ptr);
    }
    /**
     * @param {string} name
     * @returns {boolean}
     */
    discardOverlay(name) {
        const ptr0 = passStringToWasm0(name, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
        const len0 = WASM_VECTOR_LEN;
        const ret = wasm.wasmengine_discardOverlay(this.__wbg_ptr, ptr0, len0);
        return ret !== 0;
    }
    /**
     * Forget that the lists `slicesJson` (`[model, index, key][]`) are whole; their rows stay.
     * @param {string} slices_json
     */
    dropSlices(slices_json) {
        const ptr0 = passStringToWasm0(slices_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
        const len0 = WASM_VECTOR_LEN;
        const ret = wasm.wasmengine_dropSlices(this.__wbg_ptr, ptr0, len0);
        if (ret[1]) {
            throw takeFromExternrefTable0(ret[0]);
        }
    }
    /**
     * Kind of the job the engine wants next when none runs (`flush` of a
     * frozen memtable, `indexMerge`, `checkpoint`), if any.
     * @returns {string | undefined}
     */
    dueJob() {
        const ret = wasm.wasmengine_dueJob(this.__wbg_ptr);
        let v1;
        if (ret[0] !== 0) {
            v1 = getStringFromWasm0(ret[0], ret[1]);
            wasm.__wbindgen_free(ret[0], ret[1] * 1, 1);
        }
        return v1;
    }
    /**
     * Durably evict exact rows (`keysJson`: JSON `RowKey[]`); returns affected rows JSON.
     * @param {string} keys_json
     * @returns {string}
     */
    evictRows(keys_json) {
        let deferred3_0;
        let deferred3_1;
        try {
            const ptr0 = passStringToWasm0(keys_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            const len0 = WASM_VECTOR_LEN;
            const ret = wasm.wasmengine_evictRows(this.__wbg_ptr, ptr0, len0);
            var ptr2 = ret[0];
            var len2 = ret[1];
            if (ret[3]) {
                ptr2 = 0; len2 = 0;
                throw takeFromExternrefTable0(ret[2]);
            }
            deferred3_0 = ptr2;
            deferred3_1 = len2;
            return getStringFromWasm0(ptr2, len2);
        } finally {
            wasm.__wbindgen_free(deferred3_0, deferred3_1, 1);
        }
    }
    /**
     * `EXPLAIN` / `EXPLAIN ANALYZE` over the named fork overlay.
     * @param {string} overlay
     * @param {string} spec_json
     * @param {string | null | undefined} filter_json
     * @param {boolean} analyze
     * @returns {string}
     */
    explainInOverlayJson(overlay, spec_json, filter_json, analyze) {
        let deferred6_0;
        let deferred6_1;
        try {
            const val4 = +analyze;
            let ptr0, len0, ptr1, len1, ptr2, len2;
            try {
                ptr0 = passStringToWasm0(overlay, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
                len0 = WASM_VECTOR_LEN;
                ptr1 = passStringToWasm0(spec_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
                len1 = WASM_VECTOR_LEN;
                ptr2 = isLikeNone(filter_json) ? 0 : passStringToWasm0(filter_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
                len2 = WASM_VECTOR_LEN;
            } catch (e) {
                if (ptr2) { wasm.__wbindgen_free(ptr2, len2 * 1, 1); }
                if (ptr1) { wasm.__wbindgen_free(ptr1, len1 * 1, 1); }
                if (ptr0) { wasm.__wbindgen_free(ptr0, len0 * 1, 1); }
                throw e;
            }
            const ret = wasm.wasmengine_explainInOverlayJson(this.__wbg_ptr, ptr0, len0, ptr1, len1, ptr2, len2, val4);
            var ptr5 = ret[0];
            var len5 = ret[1];
            if (ret[3]) {
                ptr5 = 0; len5 = 0;
                throw takeFromExternrefTable0(ret[2]);
            }
            deferred6_0 = ptr5;
            deferred6_1 = len5;
            return getStringFromWasm0(ptr5, len5);
        } finally {
            wasm.__wbindgen_free(deferred6_0, deferred6_1, 1);
        }
    }
    /**
     * `EXPLAIN` (or `EXPLAIN ANALYZE` when `analyze`) over the optimistic
     * view: JSON `ExplainReport` plus a rendered `text` field.
     * @param {string} spec_json
     * @param {string | null | undefined} filter_json
     * @param {boolean} analyze
     * @returns {string}
     */
    explainJson(spec_json, filter_json, analyze) {
        let deferred5_0;
        let deferred5_1;
        try {
            const val3 = +analyze;
            let ptr0, len0, ptr1, len1;
            try {
                ptr0 = passStringToWasm0(spec_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
                len0 = WASM_VECTOR_LEN;
                ptr1 = isLikeNone(filter_json) ? 0 : passStringToWasm0(filter_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
                len1 = WASM_VECTOR_LEN;
            } catch (e) {
                if (ptr1) { wasm.__wbindgen_free(ptr1, len1 * 1, 1); }
                if (ptr0) { wasm.__wbindgen_free(ptr0, len0 * 1, 1); }
                throw e;
            }
            const ret = wasm.wasmengine_explainJson(this.__wbg_ptr, ptr0, len0, ptr1, len1, val3);
            var ptr4 = ret[0];
            var len4 = ret[1];
            if (ret[3]) {
                ptr4 = 0; len4 = 0;
                throw takeFromExternrefTable0(ret[2]);
            }
            deferred5_0 = ptr4;
            deferred5_1 = len4;
            return getStringFromWasm0(ptr4, len4);
        } finally {
            wasm.__wbindgen_free(deferred5_0, deferred5_1, 1);
        }
    }
    /**
     * All confirmed rows as a rows frame (`syncbase_core::encode_rows`).
     * @param {boolean | null} [include_tombstones]
     * @returns {Uint8Array}
     */
    exportConfirmedRows(include_tombstones) {
        const ret = wasm.wasmengine_exportConfirmedRows(this.__wbg_ptr, isLikeNone(include_tombstones) ? 0xFFFFFF : include_tombstones ? 1 : 0);
        if (ret[3]) {
            throw takeFromExternrefTable0(ret[2]);
        }
        var v1 = getArrayU8FromWasm0(ret[0], ret[1]).slice();
        wasm.__wbindgen_free(ret[0], ret[1] * 1, 1);
        return v1;
    }
    /**
     * The bytes of one stored object.
     * @param {string} key
     * @returns {Uint8Array}
     */
    exportObject(key) {
        const ptr0 = passStringToWasm0(key, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
        const len0 = WASM_VECTOR_LEN;
        const ret = wasm.wasmengine_exportObject(this.__wbg_ptr, ptr0, len0);
        if (ret[2]) {
            throw takeFromExternrefTable0(ret[1]);
        }
        return takeFromExternrefTable0(ret[0]);
    }
    /**
     * @param {string} segment_id
     * @returns {Uint8Array}
     */
    exportSegment(segment_id) {
        const ptr0 = passStringToWasm0(segment_id, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
        const len0 = WASM_VECTOR_LEN;
        const ret = wasm.wasmengine_exportSegment(this.__wbg_ptr, ptr0, len0);
        if (ret[2]) {
            throw takeFromExternrefTable0(ret[1]);
        }
        return takeFromExternrefTable0(ret[0]);
    }
    /**
     * Show the rows of `load` instead of this engine's, in one step. Throws `stale: …` when a
     * clear, a purge or another load came in between.
     * @param {WasmEngine} load
     */
    finishLoad(load) {
        _assertClass(load, WasmEngine);
        var ptr0 = load.__destroy_into_raw();
        const ret = wasm.wasmengine_finishLoad(this.__wbg_ptr, ptr0);
        if (ret[1]) {
            throw takeFromExternrefTable0(ret[0]);
        }
    }
    /**
     * Flush the confirmed memtable into an immutable segment and return its
     * JSON metadata (call `exportSegment(id)` to persist bytes to OPFS or R2).
     * @returns {string | undefined}
     */
    flushL0() {
        const ret = wasm.wasmengine_flushL0(this.__wbg_ptr);
        if (ret[3]) {
            throw takeFromExternrefTable0(ret[2]);
        }
        let v1;
        if (ret[0] !== 0) {
            v1 = getStringFromWasm0(ret[0], ret[1]);
            wasm.__wbindgen_free(ret[0], ret[1] * 1, 1);
        }
        return v1;
    }
    /**
     * @param {string} model
     * @param {string} id
     * @returns {Uint8Array | undefined}
     */
    getConfirmed(model, id) {
        let ptr0, len0, ptr1, len1;
        try {
            ptr0 = passStringToWasm0(model, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len0 = WASM_VECTOR_LEN;
            ptr1 = passStringToWasm0(id, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len1 = WASM_VECTOR_LEN;
        } catch (e) {
            if (ptr1) { wasm.__wbindgen_free(ptr1, len1 * 1, 1); }
            if (ptr0) { wasm.__wbindgen_free(ptr0, len0 * 1, 1); }
            throw e;
        }
        const ret = wasm.wasmengine_getConfirmed(this.__wbg_ptr, ptr0, len0, ptr1, len1);
        if (ret[3]) {
            throw takeFromExternrefTable0(ret[2]);
        }
        let v3;
        if (ret[0] !== 0) {
            v3 = getArrayU8FromWasm0(ret[0], ret[1]).slice();
            wasm.__wbindgen_free(ret[0], ret[1] * 1, 1);
        }
        return v3;
    }
    /**
     * @param {string} name
     * @param {string} model
     * @param {string} id
     * @returns {Uint8Array | undefined}
     */
    getInOverlay(name, model, id) {
        let ptr0, len0, ptr1, len1, ptr2, len2;
        try {
            ptr0 = passStringToWasm0(name, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len0 = WASM_VECTOR_LEN;
            ptr1 = passStringToWasm0(model, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len1 = WASM_VECTOR_LEN;
            ptr2 = passStringToWasm0(id, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len2 = WASM_VECTOR_LEN;
        } catch (e) {
            if (ptr2) { wasm.__wbindgen_free(ptr2, len2 * 1, 1); }
            if (ptr1) { wasm.__wbindgen_free(ptr1, len1 * 1, 1); }
            if (ptr0) { wasm.__wbindgen_free(ptr0, len0 * 1, 1); }
            throw e;
        }
        const ret = wasm.wasmengine_getInOverlay(this.__wbg_ptr, ptr0, len0, ptr1, len1, ptr2, len2);
        if (ret[3]) {
            throw takeFromExternrefTable0(ret[2]);
        }
        let v4;
        if (ret[0] !== 0) {
            v4 = getArrayU8FromWasm0(ret[0], ret[1]).slice();
            wasm.__wbindgen_free(ret[0], ret[1] * 1, 1);
        }
        return v4;
    }
    /**
     * Confirmed row (no overlays) including tombstones, in the row codec.
     * @param {string} model
     * @param {string} id
     * @returns {Uint8Array | undefined}
     */
    getRawConfirmed(model, id) {
        let ptr0, len0, ptr1, len1;
        try {
            ptr0 = passStringToWasm0(model, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len0 = WASM_VECTOR_LEN;
            ptr1 = passStringToWasm0(id, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len1 = WASM_VECTOR_LEN;
        } catch (e) {
            if (ptr1) { wasm.__wbindgen_free(ptr1, len1 * 1, 1); }
            if (ptr0) { wasm.__wbindgen_free(ptr0, len0 * 1, 1); }
            throw e;
        }
        const ret = wasm.wasmengine_getRawConfirmed(this.__wbg_ptr, ptr0, len0, ptr1, len1);
        if (ret[3]) {
            throw takeFromExternrefTable0(ret[2]);
        }
        let v3;
        if (ret[0] !== 0) {
            v3 = getArrayU8FromWasm0(ret[0], ret[1]).slice();
            wasm.__wbindgen_free(ret[0], ret[1] * 1, 1);
        }
        return v3;
    }
    /**
     * @param {string} model
     * @param {string} id
     * @returns {Uint8Array | undefined}
     */
    get(model, id) {
        let ptr0, len0, ptr1, len1;
        try {
            ptr0 = passStringToWasm0(model, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len0 = WASM_VECTOR_LEN;
            ptr1 = passStringToWasm0(id, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len1 = WASM_VECTOR_LEN;
        } catch (e) {
            if (ptr1) { wasm.__wbindgen_free(ptr1, len1 * 1, 1); }
            if (ptr0) { wasm.__wbindgen_free(ptr0, len0 * 1, 1); }
            throw e;
        }
        const ret = wasm.wasmengine_get(this.__wbg_ptr, ptr0, len0, ptr1, len1);
        if (ret[3]) {
            throw takeFromExternrefTable0(ret[2]);
        }
        let v3;
        if (ret[0] !== 0) {
            v3 = getArrayU8FromWasm0(ret[0], ret[1]).slice();
            wasm.__wbindgen_free(ret[0], ret[1] * 1, 1);
        }
        return v3;
    }
    /**
     * `Coverage::groups` (JSON), or `undefined` before the first bootstrap is whole.
     * @returns {string | undefined}
     */
    groups() {
        const ret = wasm.wasmengine_groups(this.__wbg_ptr);
        if (ret[3]) {
            throw takeFromExternrefTable0(ret[2]);
        }
        let v1;
        if (ret[0] !== 0) {
            v1 = getStringFromWasm0(ret[0], ret[1]);
            wasm.__wbindgen_free(ret[0], ret[1] * 1, 1);
        }
        return v1;
    }
    /**
     * @returns {bigint}
     */
    headSeq() {
        const ret = wasm.wasmengine_headSeq(this.__wbg_ptr);
        return BigInt.asUintN(64, ret);
    }
    /**
     * Whether the rows of this list are all in.
     * @param {string} model
     * @param {string} index
     * @param {string} key
     * @returns {boolean}
     */
    holdsSlice(model, index, key) {
        let ptr0, len0, ptr1, len1, ptr2, len2;
        try {
            ptr0 = passStringToWasm0(model, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len0 = WASM_VECTOR_LEN;
            ptr1 = passStringToWasm0(index, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len1 = WASM_VECTOR_LEN;
            ptr2 = passStringToWasm0(key, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len2 = WASM_VECTOR_LEN;
        } catch (e) {
            if (ptr2) { wasm.__wbindgen_free(ptr2, len2 * 1, 1); }
            if (ptr1) { wasm.__wbindgen_free(ptr1, len1 * 1, 1); }
            if (ptr0) { wasm.__wbindgen_free(ptr0, len0 * 1, 1); }
            throw e;
        }
        const ret = wasm.wasmengine_holdsSlice(this.__wbg_ptr, ptr0, len0, ptr1, len1, ptr2, len2);
        return ret !== 0;
    }
    /**
     * Merge snapshot rows (`rows`: a rows frame, `syncbase_core::encode_rows`)
     * into confirmed state; returns affected rows JSON.
     * @param {Uint8Array | number[]} rows
     * @param {bigint | null} [head_seq]
     * @returns {string}
     */
    hydrateRows(rows, head_seq) {
        let deferred4_0;
        let deferred4_1;
        try {
            const val2 = BigInt.asIntN(64, (isLikeNone(head_seq) ? BigInt(0) : head_seq));
            const ptr0 = passArray8ToWasm0(rows, wasm.__wbindgen_malloc);
            const len0 = WASM_VECTOR_LEN;
            const ret = wasm.wasmengine_hydrateRows(this.__wbg_ptr, ptr0, len0, !isLikeNone(head_seq), val2);
            var ptr3 = ret[0];
            var len3 = ret[1];
            if (ret[3]) {
                ptr3 = 0; len3 = 0;
                throw takeFromExternrefTable0(ret[2]);
            }
            deferred4_0 = ptr3;
            deferred4_1 = len3;
            return getStringFromWasm0(ptr3, len3);
        } finally {
            wasm.__wbindgen_free(deferred4_0, deferred4_1, 1);
        }
    }
    /**
     * @param {string} segment_id
     * @param {number} level
     * @param {Uint8Array | number[]} bytes
     * @returns {string}
     */
    importSegment(segment_id, level, bytes) {
        let deferred5_0;
        let deferred5_1;
        try {
            const val3 = +level;
            let ptr0, len0, ptr1, len1;
            try {
                ptr0 = passStringToWasm0(segment_id, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
                len0 = WASM_VECTOR_LEN;
                ptr1 = passArray8ToWasm0(bytes, wasm.__wbindgen_malloc);
                len1 = WASM_VECTOR_LEN;
            } catch (e) {
                if (ptr1) { wasm.__wbindgen_free(ptr1, len1 * 1, 1); }
                if (ptr0) { wasm.__wbindgen_free(ptr0, len0 * 1, 1); }
                throw e;
            }
            const ret = wasm.wasmengine_importSegment(this.__wbg_ptr, ptr0, len0, val3, ptr1, len1);
            var ptr4 = ret[0];
            var len4 = ret[1];
            if (ret[3]) {
                ptr4 = 0; len4 = 0;
                throw takeFromExternrefTable0(ret[2]);
            }
            deferred5_0 = ptr4;
            deferred5_1 = len4;
            return getStringFromWasm0(ptr4, len4);
        } finally {
            wasm.__wbindgen_free(deferred5_0, deferred5_1, 1);
        }
    }
    /**
     * Apply slices of at most `maxSlice` events or rows of the ingest
     * begun last until about `budgetMs` passed (at least one slice).
     * Returns how many rows the slices changed once it is done (a row two
     * slices change counts twice), else `undefined`: the rows themselves
     * reach live tabs as updates. On an error the ingest ends (the slices
     * before it stay applied).
     * @param {number} budget_ms
     * @param {number} max_slice
     * @returns {number | undefined}
     */
    ingestStep(budget_ms, max_slice) {
        const ret = wasm.wasmengine_ingestStep(this.__wbg_ptr, budget_ms, max_slice);
        if (ret[2]) {
            throw takeFromExternrefTable0(ret[1]);
        }
        return ret[0] === Number.MAX_SAFE_INTEGER ? undefined : ret[0];
    }
    /**
     * The instant models of this schema (JSON) whose rows the replica does not hold whole.
     * @returns {string}
     */
    instantModels() {
        let deferred2_0;
        let deferred2_1;
        try {
            const ret = wasm.wasmengine_instantModels(this.__wbg_ptr);
            var ptr1 = ret[0];
            var len1 = ret[1];
            if (ret[3]) {
                ptr1 = 0; len1 = 0;
                throw takeFromExternrefTable0(ret[2]);
            }
            deferred2_0 = ptr1;
            deferred2_1 = len1;
            return getStringFromWasm0(ptr1, len1);
        } finally {
            wasm.__wbindgen_free(deferred2_0, deferred2_1, 1);
        }
    }
    /**
     * Whether the replica is a whole bootstrap with every instant model of this schema.
     * @returns {boolean}
     */
    isComplete() {
        const ret = wasm.wasmengine_isComplete(this.__wbg_ptr);
        return ret !== 0;
    }
    /**
     * Kind of the running job, if any.
     * @returns {string | undefined}
     */
    jobKind() {
        const ret = wasm.wasmengine_jobKind(this.__wbg_ptr);
        let v1;
        if (ret[0] !== 0) {
            v1 = getStringFromWasm0(ret[0], ret[1]);
            wasm.__wbindgen_free(ret[0], ret[1] * 1, 1);
        }
        return v1;
    }
    /**
     * Whether the host must load, to hold the groups `askedJson` of those it is `givenJson`
     * (`SyncbaseEngine::lacks_groups`).
     * @param {string} asked_json
     * @param {string} given_json
     * @returns {boolean}
     */
    lacksGroups(asked_json, given_json) {
        let ptr0, len0, ptr1, len1;
        try {
            ptr0 = passStringToWasm0(asked_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len0 = WASM_VECTOR_LEN;
            ptr1 = passStringToWasm0(given_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len1 = WASM_VECTOR_LEN;
        } catch (e) {
            if (ptr1) { wasm.__wbindgen_free(ptr1, len1 * 1, 1); }
            if (ptr0) { wasm.__wbindgen_free(ptr0, len0 * 1, 1); }
            throw e;
        }
        const ret = wasm.wasmengine_lacksGroups(this.__wbg_ptr, ptr0, len0, ptr1, len1);
        if (ret[2]) {
            throw takeFromExternrefTable0(ret[1]);
        }
        return ret[0] !== 0;
    }
    /**
     * @returns {string}
     */
    listOverlays() {
        let deferred2_0;
        let deferred2_1;
        try {
            const ret = wasm.wasmengine_listOverlays(this.__wbg_ptr);
            var ptr1 = ret[0];
            var len1 = ret[1];
            if (ret[3]) {
                ptr1 = 0; len1 = 0;
                throw takeFromExternrefTable0(ret[2]);
            }
            deferred2_0 = ptr1;
            deferred2_1 = len1;
            return getStringFromWasm0(ptr1, len1);
        } finally {
            wasm.__wbindgen_free(deferred2_0, deferred2_1, 1);
        }
    }
    /**
     * The host asks the server for the subscription again: its page gets no
     * shorter by a server's change until the answer, or `liveUnanswered`.
     * @param {number} tab
     * @param {number} sub_id
     */
    liveAsked(tab, sub_id) {
        wasm.wasmengine_liveAsked(this.__wbg_ptr, tab, sub_id);
    }
    /**
     * Connect tab `tab` (a port); a known id starts over.
     * @param {number} tab
     */
    liveConnect(tab) {
        wasm.wasmengine_liveConnect(this.__wbg_ptr, tab);
    }
    /**
     * @param {number} tab
     */
    liveDisconnect(tab) {
        wasm.wasmengine_liveDisconnect(this.__wbg_ptr, tab);
    }
    /**
     * The subscription's rows are local: the engine answers it from now on.
     * @param {number} tab
     * @param {number} sub_id
     */
    liveGoLocal(tab, sub_id) {
        wasm.wasmengine_liveGoLocal(this.__wbg_ptr, tab, sub_id);
    }
    /**
     * Whether `tab` has an update to take (`liveTakeUpdate`).
     * @param {number} tab
     * @returns {boolean}
     */
    liveHasUpdate(tab) {
        const ret = wasm.wasmengine_liveHasUpdate(this.__wbg_ptr, tab);
        return ret !== 0;
    }
    /**
     * Rows `tab` is tracked as holding: JSON `[view | null, RowKey][]`.
     * @param {number} tab
     * @returns {string}
     */
    liveHeldRows(tab) {
        let deferred2_0;
        let deferred2_1;
        try {
            const ret = wasm.wasmengine_liveHeldRows(this.__wbg_ptr, tab);
            var ptr1 = ret[0];
            var len1 = ret[1];
            if (ret[3]) {
                ptr1 = 0; len1 = 0;
                throw takeFromExternrefTable0(ret[2]);
            }
            deferred2_0 = ptr1;
            deferred2_1 = len1;
            return getStringFromWasm0(ptr1, len1);
        } finally {
            wasm.__wbindgen_free(deferred2_0, deferred2_1, 1);
        }
    }
    /**
     * The subscription's rows are not local yet: no answer until
     * `liveRemoteAnswer` or `liveGoLocal` (RFC 0004 section 6.8). Returns
     * whether it waits (point reads and named overlays never do).
     * @param {number} tab
     * @param {number} sub_id
     * @returns {boolean}
     */
    liveHoldRemote(tab, sub_id) {
        const ret = wasm.wasmengine_liveHoldRemote(this.__wbg_ptr, tab, sub_id);
        return ret !== 0;
    }
    /**
     * The tab shows a result for the subscription already, from the host
     * before this one: it keeps that until an answer, `liveGoLocal`, or a
     * write that changes the result. Returns whether it does (point reads
     * and named overlays never do).
     * @param {number} tab
     * @param {number} sub_id
     * @returns {boolean}
     */
    liveKeep(tab, sub_id) {
        const ret = wasm.wasmengine_liveKeep(this.__wbg_ptr, tab, sub_id);
        return ret !== 0;
    }
    /**
     * The replica holds a part of the rows the subscription reads and the
     * server has not answered it yet: the engine runs it on that part, and
     * sends no empty first result, until `liveWindowAnswer` (RFC 0004
     * section 6.8). Returns whether it does (point reads and named overlays
     * never do).
     * @param {number} tab
     * @param {number} sub_id
     * @returns {boolean}
     */
    liveLocalFirst(tab, sub_id) {
        const ret = wasm.wasmengine_liveLocalFirst(this.__wbg_ptr, tab, sub_id);
        return ret !== 0;
    }
    /**
     * `mutate`: apply an optimistic write once (see
     * `LiveTable::mutate`). Returns the pending mutation JSON to forward
     * to the server, or `undefined` (a re-send or a reject).
     * @param {number} tab
     * @param {bigint} local_seq
     * @param {string} client_event_id
     * @param {string} op_json
     * @param {string | null} [overlay]
     * @returns {string | undefined}
     */
    liveMutate(tab, local_seq, client_event_id, op_json, overlay) {
        const val4 = +tab;
        const val5 = BigInt.asIntN(64, local_seq);
        let ptr0, len0, ptr1, len1, ptr2, len2;
        try {
            ptr0 = passStringToWasm0(client_event_id, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len0 = WASM_VECTOR_LEN;
            ptr1 = passStringToWasm0(op_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len1 = WASM_VECTOR_LEN;
            ptr2 = isLikeNone(overlay) ? 0 : passStringToWasm0(overlay, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len2 = WASM_VECTOR_LEN;
        } catch (e) {
            if (ptr2) { wasm.__wbindgen_free(ptr2, len2 * 1, 1); }
            if (ptr1) { wasm.__wbindgen_free(ptr1, len1 * 1, 1); }
            if (ptr0) { wasm.__wbindgen_free(ptr0, len0 * 1, 1); }
            throw e;
        }
        const ret = wasm.wasmengine_liveMutate(this.__wbg_ptr, val4, val5, ptr0, len0, ptr1, len1, ptr2, len2);
        if (ret[3]) {
            throw takeFromExternrefTable0(ret[2]);
        }
        let v6;
        if (ret[0] !== 0) {
            v6 = getStringFromWasm0(ret[0], ret[1]);
            wasm.__wbindgen_free(ret[0], ret[1] * 1, 1);
        }
        return v6;
    }
    /**
     * `read` (`keysJson`: `RowKey[]`), answered in the next update.
     * @param {number} tab
     * @param {number} req_id
     * @param {string | null | undefined} view
     * @param {string} keys_json
     */
    liveRead(tab, req_id, view, keys_json) {
        const val3 = +tab;
        const val4 = +req_id;
        let ptr0, len0, ptr1, len1;
        try {
            ptr0 = isLikeNone(view) ? 0 : passStringToWasm0(view, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len0 = WASM_VECTOR_LEN;
            ptr1 = passStringToWasm0(keys_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len1 = WASM_VECTOR_LEN;
        } catch (e) {
            if (ptr1) { wasm.__wbindgen_free(ptr1, len1 * 1, 1); }
            if (ptr0) { wasm.__wbindgen_free(ptr0, len0 * 1, 1); }
            throw e;
        }
        const ret = wasm.wasmengine_liveRead(this.__wbg_ptr, val3, val4, ptr0, len0, ptr1, len1);
        if (ret[1]) {
            throw takeFromExternrefTable0(ret[0]);
        }
    }
    /**
     * Refuse a write of a tab, as `liveMutate` does one the engine cannot apply.
     * @param {number} tab
     * @param {bigint} local_seq
     * @param {string} client_event_id
     * @param {string} error
     */
    liveReject(tab, local_seq, client_event_id, error) {
        const val3 = +tab;
        const val4 = BigInt.asIntN(64, local_seq);
        let ptr0, len0, ptr1, len1;
        try {
            ptr0 = passStringToWasm0(client_event_id, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len0 = WASM_VECTOR_LEN;
            ptr1 = passStringToWasm0(error, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len1 = WASM_VECTOR_LEN;
        } catch (e) {
            if (ptr1) { wasm.__wbindgen_free(ptr1, len1 * 1, 1); }
            if (ptr0) { wasm.__wbindgen_free(ptr0, len0 * 1, 1); }
            throw e;
        }
        wasm.wasmengine_liveReject(this.__wbg_ptr, val3, val4, ptr0, len0, ptr1, len1);
    }
    /**
     * `release` (`keysJson`: `RowKey[]`) of rows in `view` (none: default).
     * @param {number} tab
     * @param {string | null | undefined} view
     * @param {string} keys_json
     */
    liveRelease(tab, view, keys_json) {
        const val3 = +tab;
        let ptr0, len0, ptr1, len1;
        try {
            ptr0 = isLikeNone(view) ? 0 : passStringToWasm0(view, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len0 = WASM_VECTOR_LEN;
            ptr1 = passStringToWasm0(keys_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len1 = WASM_VECTOR_LEN;
        } catch (e) {
            if (ptr1) { wasm.__wbindgen_free(ptr1, len1 * 1, 1); }
            if (ptr0) { wasm.__wbindgen_free(ptr0, len0 * 1, 1); }
            throw e;
        }
        const ret = wasm.wasmengine_liveRelease(this.__wbg_ptr, val3, ptr0, len0, ptr1, len1);
        if (ret[1]) {
            throw takeFromExternrefTable0(ret[0]);
        }
    }
    /**
     * The server's answer for a waiting subscription: `resultJson` a
     * `SubResult` (wire), `rows` a rows frame of the rows it names.
     * Returns whether it was taken (`false`: gone, or local already).
     * @param {number} tab
     * @param {number} sub_id
     * @param {string} result_json
     * @param {Uint8Array | number[]} rows
     * @returns {boolean}
     */
    liveRemoteAnswer(tab, sub_id, result_json, rows) {
        const val3 = +tab;
        const val4 = +sub_id;
        let ptr0, len0, ptr1, len1;
        try {
            ptr0 = passStringToWasm0(result_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len0 = WASM_VECTOR_LEN;
            ptr1 = passArray8ToWasm0(rows, wasm.__wbindgen_malloc);
            len1 = WASM_VECTOR_LEN;
        } catch (e) {
            if (ptr1) { wasm.__wbindgen_free(ptr1, len1 * 1, 1); }
            if (ptr0) { wasm.__wbindgen_free(ptr0, len0 * 1, 1); }
            throw e;
        }
        const ret = wasm.wasmengine_liveRemoteAnswer(this.__wbg_ptr, val3, val4, ptr0, len0, ptr1, len1);
        if (ret[2]) {
            throw takeFromExternrefTable0(ret[1]);
        }
        return ret[0] !== 0;
    }
    /**
     * A fresh run of a subscription request (`SubResult` JSON), what a
     * differential compares live results with.
     * @param {string} request_json
     * @returns {string}
     */
    liveRunFresh(request_json) {
        let deferred3_0;
        let deferred3_1;
        try {
            const ptr0 = passStringToWasm0(request_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            const len0 = WASM_VECTOR_LEN;
            const ret = wasm.wasmengine_liveRunFresh(this.__wbg_ptr, ptr0, len0);
            var ptr2 = ret[0];
            var len2 = ret[1];
            if (ret[3]) {
                ptr2 = 0; len2 = 0;
                throw takeFromExternrefTable0(ret[2]);
            }
            deferred3_0 = ptr2;
            deferred3_1 = len2;
            return getStringFromWasm0(ptr2, len2);
        } finally {
            wasm.__wbindgen_free(deferred3_0, deferred3_1, 1);
        }
    }
    /**
     * Bound on the rows a tab is tracked as holding.
     * @param {number} n
     */
    liveSetMaxHeldRows(n) {
        wasm.wasmengine_liveSetMaxHeldRows(this.__wbg_ptr, n);
    }
    /**
     * Footprint counters (`LiveStats` JSON); `reset` clears them after.
     * @param {boolean} reset
     * @returns {string}
     */
    liveStats(reset) {
        let deferred2_0;
        let deferred2_1;
        try {
            const ret = wasm.wasmengine_liveStats(this.__wbg_ptr, reset);
            var ptr1 = ret[0];
            var len1 = ret[1];
            if (ret[3]) {
                ptr1 = 0; len1 = 0;
                throw takeFromExternrefTable0(ret[2]);
            }
            deferred2_0 = ptr1;
            deferred2_1 = len1;
            return getStringFromWasm0(ptr1, len1);
        } finally {
            wasm.__wbindgen_free(deferred2_0, deferred2_1, 1);
        }
    }
    /**
     * `subscribe` (`SubscribeRequest` JSON); the result comes with the
     * next `liveTakeUpdate(tab)`.
     * @param {number} tab
     * @param {string} request_json
     */
    liveSubscribe(tab, request_json) {
        const val2 = +tab;
        const ptr0 = passStringToWasm0(request_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
        const len0 = WASM_VECTOR_LEN;
        const ret = wasm.wasmengine_liveSubscribe(this.__wbg_ptr, val2, ptr0, len0);
        if (ret[1]) {
            throw takeFromExternrefTable0(ret[0]);
        }
    }
    /**
     * The update frame of `tab` (re-runs its marked subscriptions), or
     * `undefined` when nothing changed for it. With `budgetMs`, it stops
     * re-running subscriptions after about that long (at least one runs)
     * and `liveHasUpdate(tab)` says another part follows.
     * @param {number} tab
     * @param {number | null} [budget_ms]
     * @returns {Uint8Array | undefined}
     */
    liveTakeUpdate(tab, budget_ms) {
        const ret = wasm.wasmengine_liveTakeUpdate(this.__wbg_ptr, tab, !isLikeNone(budget_ms), isLikeNone(budget_ms) ? 0 : budget_ms);
        if (ret[3]) {
            throw takeFromExternrefTable0(ret[2]);
        }
        let v1;
        if (ret[0] !== 0) {
            v1 = getArrayU8FromWasm0(ret[0], ret[1]).slice();
            wasm.__wbindgen_free(ret[0], ret[1] * 1, 1);
        }
        return v1;
    }
    /**
     * The server did not answer: the subscription shows what the engine gives.
     * @param {number} tab
     * @param {number} sub_id
     */
    liveUnanswered(tab, sub_id) {
        wasm.wasmengine_liveUnanswered(this.__wbg_ptr, tab, sub_id);
    }
    /**
     * @param {number} tab
     * @param {number} sub_id
     */
    liveUnsubscribe(tab, sub_id) {
        wasm.wasmengine_liveUnsubscribe(this.__wbg_ptr, tab, sub_id);
    }
    /**
     * The rows of the server's answer are in the replica, which holds a
     * part of the rows the subscription reads (a window): the engine runs
     * it, with the server's `factsJson` (a `SubResult`: `count`,
     * `aggregate`, `total`, `hasNext`, `nextCursor`). Returns whether it
     * was taken.
     * @param {number} tab
     * @param {number} sub_id
     * @param {string} facts_json
     * @returns {boolean}
     */
    liveWindowAnswer(tab, sub_id, facts_json) {
        const val2 = +tab;
        const val3 = +sub_id;
        const ptr0 = passStringToWasm0(facts_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
        const len0 = WASM_VECTOR_LEN;
        const ret = wasm.wasmengine_liveWindowAnswer(this.__wbg_ptr, val2, val3, ptr0, len0);
        if (ret[2]) {
            throw takeFromExternrefTable0(ret[1]);
        }
        return ret[0] !== 0;
    }
    /**
     * @returns {string}
     */
    manifestJson() {
        let deferred2_0;
        let deferred2_1;
        try {
            const ret = wasm.wasmengine_manifestJson(this.__wbg_ptr);
            var ptr1 = ret[0];
            var len1 = ret[1];
            if (ret[3]) {
                ptr1 = 0; len1 = 0;
                throw takeFromExternrefTable0(ret[2]);
            }
            deferred2_0 = ptr1;
            deferred2_1 = len1;
            return getStringFromWasm0(ptr1, len1);
        } finally {
            wasm.__wbindgen_free(deferred2_0, deferred2_1, 1);
        }
    }
    /**
     * Rows in the active memtable (back-pressure of a host).
     * @returns {number}
     */
    memtableRows() {
        const ret = wasm.wasmengine_memtableRows(this.__wbg_ptr);
        return ret >>> 0;
    }
    /**
     * @returns {string}
     */
    missingModels() {
        let deferred2_0;
        let deferred2_1;
        try {
            const ret = wasm.wasmengine_missingModels(this.__wbg_ptr);
            var ptr1 = ret[0];
            var len1 = ret[1];
            if (ret[3]) {
                ptr1 = 0; len1 = 0;
                throw takeFromExternrefTable0(ret[2]);
            }
            deferred2_0 = ptr1;
            deferred2_1 = len1;
            return getStringFromWasm0(ptr1, len1);
        } finally {
            wasm.__wbindgen_free(deferred2_0, deferred2_1, 1);
        }
    }
    /**
     * @param {string} schema_json
     */
    constructor(schema_json) {
        const ptr0 = passStringToWasm0(schema_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
        const len0 = WASM_VECTOR_LEN;
        const ret = wasm.wasmengine_new(ptr0, len0);
        if (ret[2]) {
            throw takeFromExternrefTable0(ret[1]);
        }
        this.__wbg_ptr = ret[0];
        WasmEngineFinalization.register(this, this.__wbg_ptr, this);
        return this;
    }
    /**
     * Open a store saved with `storedManifestJson` and the objects of
     * `storedObjectKeys` (`keysJson`, and their bytes in `blobs` in that
     * order): nothing is decoded or indexed again (RFC 0004 section 10.6).
     * @param {string} schema_json
     * @param {string} manifest_json
     * @param {string} keys_json
     * @param {Array<any>} blobs
     * @returns {WasmEngine}
     */
    static openStored(schema_json, manifest_json, keys_json, blobs) {
        let ptr0, len0, ptr1, len1, ptr2, len2;
        try {
            ptr0 = passStringToWasm0(schema_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len0 = WASM_VECTOR_LEN;
            ptr1 = passStringToWasm0(manifest_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len1 = WASM_VECTOR_LEN;
            ptr2 = passStringToWasm0(keys_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len2 = WASM_VECTOR_LEN;
        } catch (e) {
            if (ptr2) { wasm.__wbindgen_free(ptr2, len2 * 1, 1); }
            if (ptr1) { wasm.__wbindgen_free(ptr1, len1 * 1, 1); }
            if (ptr0) { wasm.__wbindgen_free(ptr0, len0 * 1, 1); }
            throw e;
        }
        const ret = wasm.wasmengine_openStored(ptr0, len0, ptr1, len1, ptr2, len2, blobs);
        if (ret[2]) {
            throw takeFromExternrefTable0(ret[1]);
        }
        return WasmEngine.__wrap(ret[0]);
    }
    /**
     * The writes of the draft `name` (JSON array).
     * @param {string} name
     * @returns {string}
     */
    overlayPending(name) {
        let deferred3_0;
        let deferred3_1;
        try {
            const ptr0 = passStringToWasm0(name, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            const len0 = WASM_VECTOR_LEN;
            const ret = wasm.wasmengine_overlayPending(this.__wbg_ptr, ptr0, len0);
            var ptr2 = ret[0];
            var len2 = ret[1];
            if (ret[3]) {
                ptr2 = 0; len2 = 0;
                throw takeFromExternrefTable0(ret[2]);
            }
            deferred3_0 = ptr2;
            deferred3_1 = len2;
            return getStringFromWasm0(ptr2, len2);
        } finally {
            wasm.__wbindgen_free(deferred3_0, deferred3_1, 1);
        }
    }
    /**
     * `clientEventId`s of the default view's pending writes (JSON array).
     * @returns {string}
     */
    pendingClientEventIds() {
        let deferred2_0;
        let deferred2_1;
        try {
            const ret = wasm.wasmengine_pendingClientEventIds(this.__wbg_ptr);
            var ptr1 = ret[0];
            var len1 = ret[1];
            if (ret[3]) {
                ptr1 = 0; len1 = 0;
                throw takeFromExternrefTable0(ret[2]);
            }
            deferred2_0 = ptr1;
            deferred2_1 = len1;
            return getStringFromWasm0(ptr1, len1);
        } finally {
            wasm.__wbindgen_free(deferred2_0, deferred2_1, 1);
        }
    }
    /**
     * Pending optimistic mutations of the default overlay as JSON.
     * @returns {string}
     */
    pendingMutations() {
        let deferred2_0;
        let deferred2_1;
        try {
            const ret = wasm.wasmengine_pendingMutations(this.__wbg_ptr);
            var ptr1 = ret[0];
            var len1 = ret[1];
            if (ret[3]) {
                ptr1 = 0; len1 = 0;
                throw takeFromExternrefTable0(ret[2]);
            }
            deferred2_0 = ptr1;
            deferred2_1 = len1;
            return getStringFromWasm0(ptr1, len1);
        } finally {
            wasm.__wbindgen_free(deferred2_0, deferred2_1, 1);
        }
    }
    /**
     * Changes with `pendingMutations`.
     * @returns {number}
     */
    pendingVersion() {
        const ret = wasm.wasmengine_pendingVersion(this.__wbg_ptr);
        return ret;
    }
    /**
     * @param {string} name
     * @returns {string}
     */
    promoteOverlay(name) {
        let deferred3_0;
        let deferred3_1;
        try {
            const ptr0 = passStringToWasm0(name, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            const len0 = WASM_VECTOR_LEN;
            const ret = wasm.wasmengine_promoteOverlay(this.__wbg_ptr, ptr0, len0);
            var ptr2 = ret[0];
            var len2 = ret[1];
            if (ret[3]) {
                ptr2 = 0; len2 = 0;
                throw takeFromExternrefTable0(ret[2]);
            }
            deferred3_0 = ptr2;
            deferred3_1 = len2;
            return getStringFromWasm0(ptr2, len2);
        } finally {
            wasm.__wbindgen_free(deferred3_0, deferred3_1, 1);
        }
    }
    /**
     * Durably evict confirmed rows outside `allowedGroupsJson` (a JSON string
     * array); returns affected rows JSON.
     * @param {string} allowed_groups_json
     * @returns {string}
     */
    purgeUnauthorizedRows(allowed_groups_json) {
        let deferred3_0;
        let deferred3_1;
        try {
            const ptr0 = passStringToWasm0(allowed_groups_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            const len0 = WASM_VECTOR_LEN;
            const ret = wasm.wasmengine_purgeUnauthorizedRows(this.__wbg_ptr, ptr0, len0);
            var ptr2 = ret[0];
            var len2 = ret[1];
            if (ret[3]) {
                ptr2 = 0; len2 = 0;
                throw takeFromExternrefTable0(ret[2]);
            }
            deferred3_0 = ptr2;
            deferred3_1 = len2;
            return getStringFromWasm0(ptr2, len2);
        } finally {
            wasm.__wbindgen_free(deferred3_0, deferred3_1, 1);
        }
    }
    /**
     * Declarative query over the named fork overlay `overlay` (query frame).
     * @param {string} overlay
     * @param {string} spec_json
     * @param {string | null} [filter_json]
     * @returns {Uint8Array}
     */
    queryInOverlay(overlay, spec_json, filter_json) {
        let ptr0, len0, ptr1, len1, ptr2, len2;
        try {
            ptr0 = passStringToWasm0(overlay, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len0 = WASM_VECTOR_LEN;
            ptr1 = passStringToWasm0(spec_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len1 = WASM_VECTOR_LEN;
            ptr2 = isLikeNone(filter_json) ? 0 : passStringToWasm0(filter_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len2 = WASM_VECTOR_LEN;
        } catch (e) {
            if (ptr2) { wasm.__wbindgen_free(ptr2, len2 * 1, 1); }
            if (ptr1) { wasm.__wbindgen_free(ptr1, len1 * 1, 1); }
            if (ptr0) { wasm.__wbindgen_free(ptr0, len0 * 1, 1); }
            throw e;
        }
        const ret = wasm.wasmengine_queryInOverlay(this.__wbg_ptr, ptr0, len0, ptr1, len1, ptr2, len2);
        if (ret[3]) {
            throw takeFromExternrefTable0(ret[2]);
        }
        var v4 = getArrayU8FromWasm0(ret[0], ret[1]).slice();
        wasm.__wbindgen_free(ret[0], ret[1] * 1, 1);
        return v4;
    }
    /**
     * Declarative query (`QuerySpec` JSON) over the optimistic view, as a
     * query frame (see [`query_frame`]).
     * @param {string} spec_json
     * @param {string | null} [filter_json]
     * @returns {Uint8Array}
     */
    query(spec_json, filter_json) {
        let ptr0, len0, ptr1, len1;
        try {
            ptr0 = passStringToWasm0(spec_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len0 = WASM_VECTOR_LEN;
            ptr1 = isLikeNone(filter_json) ? 0 : passStringToWasm0(filter_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len1 = WASM_VECTOR_LEN;
        } catch (e) {
            if (ptr1) { wasm.__wbindgen_free(ptr1, len1 * 1, 1); }
            if (ptr0) { wasm.__wbindgen_free(ptr0, len0 * 1, 1); }
            throw e;
        }
        const ret = wasm.wasmengine_query(this.__wbg_ptr, ptr0, len0, ptr1, len1);
        if (ret[3]) {
            throw takeFromExternrefTable0(ret[2]);
        }
        var v3 = getArrayU8FromWasm0(ret[0], ret[1]).slice();
        wasm.__wbindgen_free(ret[0], ret[1] * 1, 1);
        return v3;
    }
    /**
     * Take before fetching rows, and ask `checkRead` before they go in.
     * @returns {bigint}
     */
    readToken() {
        const ret = wasm.wasmengine_readToken(this.__wbg_ptr);
        return BigInt.asUintN(64, ret);
    }
    /**
     * Release about `max` items of memory finished jobs left; true when
     * nothing is left.
     * @param {number} max
     * @returns {boolean}
     */
    reclaimStep(max) {
        const ret = wasm.wasmengine_reclaimStep(this.__wbg_ptr, max);
        return ret !== 0;
    }
    /**
     * Register a command (`JsCommand`): writes and server events naming it
     * expand through `apply`, and pending ones re-expand on every rebase.
     * @param {string} name
     * @param {Function} apply
     */
    registerCommand(name, apply) {
        const ptr0 = passStringToWasm0(name, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
        const len0 = WASM_VECTOR_LEN;
        wasm.wasmengine_registerCommand(this.__wbg_ptr, ptr0, len0, apply);
    }
    /**
     * @param {string} models_json
     * @param {string} scope_id
     * @param {Uint8Array | number[]} rows
     * @returns {string}
     */
    replaceScopeConfirmed(models_json, scope_id, rows) {
        let deferred5_0;
        let deferred5_1;
        try {
            let ptr0, len0, ptr1, len1, ptr2, len2;
            try {
                ptr0 = passStringToWasm0(models_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
                len0 = WASM_VECTOR_LEN;
                ptr1 = passStringToWasm0(scope_id, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
                len1 = WASM_VECTOR_LEN;
                ptr2 = passArray8ToWasm0(rows, wasm.__wbindgen_malloc);
                len2 = WASM_VECTOR_LEN;
            } catch (e) {
                if (ptr2) { wasm.__wbindgen_free(ptr2, len2 * 1, 1); }
                if (ptr1) { wasm.__wbindgen_free(ptr1, len1 * 1, 1); }
                if (ptr0) { wasm.__wbindgen_free(ptr0, len0 * 1, 1); }
                throw e;
            }
            const ret = wasm.wasmengine_replaceScopeConfirmed(this.__wbg_ptr, ptr0, len0, ptr1, len1, ptr2, len2);
            var ptr4 = ret[0];
            var len4 = ret[1];
            if (ret[3]) {
                ptr4 = 0; len4 = 0;
                throw takeFromExternrefTable0(ret[2]);
            }
            deferred5_0 = ptr4;
            deferred5_1 = len4;
            return getStringFromWasm0(ptr4, len4);
        } finally {
            wasm.__wbindgen_free(deferred5_0, deferred5_1, 1);
        }
    }
    /**
     * This engine was filled with the rows of a replica that covered this (`Coverage` JSON).
     * @param {string} coverage_json
     */
    restoreCoverage(coverage_json) {
        const ptr0 = passStringToWasm0(coverage_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
        const len0 = WASM_VECTOR_LEN;
        const ret = wasm.wasmengine_restoreCoverage(this.__wbg_ptr, ptr0, len0);
        if (ret[1]) {
            throw takeFromExternrefTable0(ret[0]);
        }
    }
    /**
     * @param {string} name
     * @param {string} model
     * @param {string} index_name
     * @param {string} key_value
     * @param {string | null} [filter_json]
     * @returns {Uint8Array}
     */
    scanIndexInOverlay(name, model, index_name, key_value, filter_json) {
        let ptr0, len0, ptr1, len1, ptr2, len2, ptr3, len3, ptr4, len4;
        try {
            ptr0 = passStringToWasm0(name, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len0 = WASM_VECTOR_LEN;
            ptr1 = passStringToWasm0(model, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len1 = WASM_VECTOR_LEN;
            ptr2 = passStringToWasm0(index_name, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len2 = WASM_VECTOR_LEN;
            ptr3 = passStringToWasm0(key_value, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len3 = WASM_VECTOR_LEN;
            ptr4 = isLikeNone(filter_json) ? 0 : passStringToWasm0(filter_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len4 = WASM_VECTOR_LEN;
        } catch (e) {
            if (ptr4) { wasm.__wbindgen_free(ptr4, len4 * 1, 1); }
            if (ptr3) { wasm.__wbindgen_free(ptr3, len3 * 1, 1); }
            if (ptr2) { wasm.__wbindgen_free(ptr2, len2 * 1, 1); }
            if (ptr1) { wasm.__wbindgen_free(ptr1, len1 * 1, 1); }
            if (ptr0) { wasm.__wbindgen_free(ptr0, len0 * 1, 1); }
            throw e;
        }
        const ret = wasm.wasmengine_scanIndexInOverlay(this.__wbg_ptr, ptr0, len0, ptr1, len1, ptr2, len2, ptr3, len3, ptr4, len4);
        if (ret[3]) {
            throw takeFromExternrefTable0(ret[2]);
        }
        var v6 = getArrayU8FromWasm0(ret[0], ret[1]).slice();
        wasm.__wbindgen_free(ret[0], ret[1] * 1, 1);
        return v6;
    }
    /**
     * Ordered range scan over a single-field or composite (`\x1f`-joined)
     * index across segments, memtable, and optimistic overlay.
     * @param {string} model
     * @param {string} index_name
     * @param {string | null | undefined} min_key
     * @param {string | null | undefined} max_key
     * @param {boolean} inclusive_min
     * @param {boolean} inclusive_max
     * @param {number | null | undefined} limit
     * @param {boolean} descending
     * @param {string | null} [filter_json]
     * @returns {Uint8Array}
     */
    scanIndexRange(model, index_name, min_key, max_key, inclusive_min, inclusive_max, limit, descending, filter_json) {
        const val6 = +inclusive_min;
        const val7 = +inclusive_max;
        const val8 = +(isLikeNone(limit) ? Number.MAX_SAFE_INTEGER : (limit) >>> 0);
        const val9 = +descending;
        let ptr0, len0, ptr1, len1, ptr2, len2, ptr3, len3, ptr4, len4;
        try {
            ptr0 = passStringToWasm0(model, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len0 = WASM_VECTOR_LEN;
            ptr1 = passStringToWasm0(index_name, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len1 = WASM_VECTOR_LEN;
            ptr2 = isLikeNone(min_key) ? 0 : passStringToWasm0(min_key, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len2 = WASM_VECTOR_LEN;
            ptr3 = isLikeNone(max_key) ? 0 : passStringToWasm0(max_key, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len3 = WASM_VECTOR_LEN;
            ptr4 = isLikeNone(filter_json) ? 0 : passStringToWasm0(filter_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len4 = WASM_VECTOR_LEN;
        } catch (e) {
            if (ptr4) { wasm.__wbindgen_free(ptr4, len4 * 1, 1); }
            if (ptr3) { wasm.__wbindgen_free(ptr3, len3 * 1, 1); }
            if (ptr2) { wasm.__wbindgen_free(ptr2, len2 * 1, 1); }
            if (ptr1) { wasm.__wbindgen_free(ptr1, len1 * 1, 1); }
            if (ptr0) { wasm.__wbindgen_free(ptr0, len0 * 1, 1); }
            throw e;
        }
        const ret = wasm.wasmengine_scanIndexRange(this.__wbg_ptr, ptr0, len0, ptr1, len1, ptr2, len2, ptr3, len3, val6, val7, val8, val9, ptr4, len4);
        if (ret[3]) {
            throw takeFromExternrefTable0(ret[2]);
        }
        var v10 = getArrayU8FromWasm0(ret[0], ret[1]).slice();
        wasm.__wbindgen_free(ret[0], ret[1] * 1, 1);
        return v10;
    }
    /**
     * @param {string} model
     * @param {string} index_name
     * @param {string} key_value
     * @param {string | null} [filter_json]
     * @returns {Uint8Array}
     */
    scanIndex(model, index_name, key_value, filter_json) {
        let ptr0, len0, ptr1, len1, ptr2, len2, ptr3, len3;
        try {
            ptr0 = passStringToWasm0(model, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len0 = WASM_VECTOR_LEN;
            ptr1 = passStringToWasm0(index_name, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len1 = WASM_VECTOR_LEN;
            ptr2 = passStringToWasm0(key_value, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len2 = WASM_VECTOR_LEN;
            ptr3 = isLikeNone(filter_json) ? 0 : passStringToWasm0(filter_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len3 = WASM_VECTOR_LEN;
        } catch (e) {
            if (ptr3) { wasm.__wbindgen_free(ptr3, len3 * 1, 1); }
            if (ptr2) { wasm.__wbindgen_free(ptr2, len2 * 1, 1); }
            if (ptr1) { wasm.__wbindgen_free(ptr1, len1 * 1, 1); }
            if (ptr0) { wasm.__wbindgen_free(ptr0, len0 * 1, 1); }
            throw e;
        }
        const ret = wasm.wasmengine_scanIndex(this.__wbg_ptr, ptr0, len0, ptr1, len1, ptr2, len2, ptr3, len3);
        if (ret[3]) {
            throw takeFromExternrefTable0(ret[2]);
        }
        var v5 = getArrayU8FromWasm0(ret[0], ret[1]).slice();
        wasm.__wbindgen_free(ret[0], ret[1] * 1, 1);
        return v5;
    }
    /**
     * @param {string} name
     * @param {string} model
     * @param {string | null} [filter_json]
     * @returns {Uint8Array}
     */
    scanModelInOverlay(name, model, filter_json) {
        let ptr0, len0, ptr1, len1, ptr2, len2;
        try {
            ptr0 = passStringToWasm0(name, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len0 = WASM_VECTOR_LEN;
            ptr1 = passStringToWasm0(model, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len1 = WASM_VECTOR_LEN;
            ptr2 = isLikeNone(filter_json) ? 0 : passStringToWasm0(filter_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len2 = WASM_VECTOR_LEN;
        } catch (e) {
            if (ptr2) { wasm.__wbindgen_free(ptr2, len2 * 1, 1); }
            if (ptr1) { wasm.__wbindgen_free(ptr1, len1 * 1, 1); }
            if (ptr0) { wasm.__wbindgen_free(ptr0, len0 * 1, 1); }
            throw e;
        }
        const ret = wasm.wasmengine_scanModelInOverlay(this.__wbg_ptr, ptr0, len0, ptr1, len1, ptr2, len2);
        if (ret[3]) {
            throw takeFromExternrefTable0(ret[2]);
        }
        var v4 = getArrayU8FromWasm0(ret[0], ret[1]).slice();
        wasm.__wbindgen_free(ret[0], ret[1] * 1, 1);
        return v4;
    }
    /**
     * @param {string} model
     * @param {string | null} [filter_json]
     * @returns {Uint8Array}
     */
    scanModel(model, filter_json) {
        let ptr0, len0, ptr1, len1;
        try {
            ptr0 = passStringToWasm0(model, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len0 = WASM_VECTOR_LEN;
            ptr1 = isLikeNone(filter_json) ? 0 : passStringToWasm0(filter_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len1 = WASM_VECTOR_LEN;
        } catch (e) {
            if (ptr1) { wasm.__wbindgen_free(ptr1, len1 * 1, 1); }
            if (ptr0) { wasm.__wbindgen_free(ptr0, len0 * 1, 1); }
            throw e;
        }
        const ret = wasm.wasmengine_scanModel(this.__wbg_ptr, ptr0, len0, ptr1, len1);
        if (ret[3]) {
            throw takeFromExternrefTable0(ret[2]);
        }
        var v3 = getArrayU8FromWasm0(ret[0], ret[1]).slice();
        wasm.__wbindgen_free(ret[0], ret[1] * 1, 1);
        return v3;
    }
    /**
     * @param {string} name
     * @param {string} model
     * @param {string | null} [start_id]
     * @param {string | null} [end_id]
     * @param {number | null} [limit]
     * @param {string | null} [filter_json]
     * @returns {Uint8Array}
     */
    scanRangeInOverlay(name, model, start_id, end_id, limit, filter_json) {
        const val6 = +(isLikeNone(limit) ? Number.MAX_SAFE_INTEGER : (limit) >>> 0);
        let ptr0, len0, ptr1, len1, ptr2, len2, ptr3, len3, ptr4, len4;
        try {
            ptr0 = passStringToWasm0(name, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len0 = WASM_VECTOR_LEN;
            ptr1 = passStringToWasm0(model, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len1 = WASM_VECTOR_LEN;
            ptr2 = isLikeNone(start_id) ? 0 : passStringToWasm0(start_id, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len2 = WASM_VECTOR_LEN;
            ptr3 = isLikeNone(end_id) ? 0 : passStringToWasm0(end_id, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len3 = WASM_VECTOR_LEN;
            ptr4 = isLikeNone(filter_json) ? 0 : passStringToWasm0(filter_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len4 = WASM_VECTOR_LEN;
        } catch (e) {
            if (ptr4) { wasm.__wbindgen_free(ptr4, len4 * 1, 1); }
            if (ptr3) { wasm.__wbindgen_free(ptr3, len3 * 1, 1); }
            if (ptr2) { wasm.__wbindgen_free(ptr2, len2 * 1, 1); }
            if (ptr1) { wasm.__wbindgen_free(ptr1, len1 * 1, 1); }
            if (ptr0) { wasm.__wbindgen_free(ptr0, len0 * 1, 1); }
            throw e;
        }
        const ret = wasm.wasmengine_scanRangeInOverlay(this.__wbg_ptr, ptr0, len0, ptr1, len1, ptr2, len2, ptr3, len3, val6, ptr4, len4);
        if (ret[3]) {
            throw takeFromExternrefTable0(ret[2]);
        }
        var v7 = getArrayU8FromWasm0(ret[0], ret[1]).slice();
        wasm.__wbindgen_free(ret[0], ret[1] * 1, 1);
        return v7;
    }
    /**
     * @param {string} model
     * @param {string | null} [start_id]
     * @param {string | null} [end_id]
     * @param {number | null} [limit]
     * @param {string | null} [filter_json]
     * @returns {Uint8Array}
     */
    scanRange(model, start_id, end_id, limit, filter_json) {
        const val5 = +(isLikeNone(limit) ? Number.MAX_SAFE_INTEGER : (limit) >>> 0);
        let ptr0, len0, ptr1, len1, ptr2, len2, ptr3, len3;
        try {
            ptr0 = passStringToWasm0(model, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len0 = WASM_VECTOR_LEN;
            ptr1 = isLikeNone(start_id) ? 0 : passStringToWasm0(start_id, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len1 = WASM_VECTOR_LEN;
            ptr2 = isLikeNone(end_id) ? 0 : passStringToWasm0(end_id, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len2 = WASM_VECTOR_LEN;
            ptr3 = isLikeNone(filter_json) ? 0 : passStringToWasm0(filter_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len3 = WASM_VECTOR_LEN;
        } catch (e) {
            if (ptr3) { wasm.__wbindgen_free(ptr3, len3 * 1, 1); }
            if (ptr2) { wasm.__wbindgen_free(ptr2, len2 * 1, 1); }
            if (ptr1) { wasm.__wbindgen_free(ptr1, len1 * 1, 1); }
            if (ptr0) { wasm.__wbindgen_free(ptr0, len0 * 1, 1); }
            throw e;
        }
        const ret = wasm.wasmengine_scanRange(this.__wbg_ptr, ptr0, len0, ptr1, len1, ptr2, len2, val5, ptr3, len3);
        if (ret[3]) {
            throw takeFromExternrefTable0(ret[2]);
        }
        var v6 = getArrayU8FromWasm0(ret[0], ret[1]).slice();
        wasm.__wbindgen_free(ret[0], ret[1] * 1, 1);
        return v6;
    }
    /**
     * @param {string} name
     * @param {string} sync_group
     * @param {string | null} [model]
     * @returns {Uint8Array}
     */
    scanSyncGroupInOverlay(name, sync_group, model) {
        let ptr0, len0, ptr1, len1, ptr2, len2;
        try {
            ptr0 = passStringToWasm0(name, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len0 = WASM_VECTOR_LEN;
            ptr1 = passStringToWasm0(sync_group, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len1 = WASM_VECTOR_LEN;
            ptr2 = isLikeNone(model) ? 0 : passStringToWasm0(model, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len2 = WASM_VECTOR_LEN;
        } catch (e) {
            if (ptr2) { wasm.__wbindgen_free(ptr2, len2 * 1, 1); }
            if (ptr1) { wasm.__wbindgen_free(ptr1, len1 * 1, 1); }
            if (ptr0) { wasm.__wbindgen_free(ptr0, len0 * 1, 1); }
            throw e;
        }
        const ret = wasm.wasmengine_scanSyncGroupInOverlay(this.__wbg_ptr, ptr0, len0, ptr1, len1, ptr2, len2);
        if (ret[3]) {
            throw takeFromExternrefTable0(ret[2]);
        }
        var v4 = getArrayU8FromWasm0(ret[0], ret[1]).slice();
        wasm.__wbindgen_free(ret[0], ret[1] * 1, 1);
        return v4;
    }
    /**
     * @param {string} sync_group
     * @param {string | null} [model]
     * @returns {Uint8Array}
     */
    scanSyncGroup(sync_group, model) {
        let ptr0, len0, ptr1, len1;
        try {
            ptr0 = passStringToWasm0(sync_group, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len0 = WASM_VECTOR_LEN;
            ptr1 = isLikeNone(model) ? 0 : passStringToWasm0(model, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len1 = WASM_VECTOR_LEN;
        } catch (e) {
            if (ptr1) { wasm.__wbindgen_free(ptr1, len1 * 1, 1); }
            if (ptr0) { wasm.__wbindgen_free(ptr0, len0 * 1, 1); }
            throw e;
        }
        const ret = wasm.wasmengine_scanSyncGroup(this.__wbg_ptr, ptr0, len0, ptr1, len1);
        if (ret[3]) {
            throw takeFromExternrefTable0(ret[2]);
        }
        var v3 = getArrayU8FromWasm0(ret[0], ret[1]).slice();
        wasm.__wbindgen_free(ret[0], ret[1] * 1, 1);
        return v3;
    }
    /**
     * @returns {number}
     */
    schemaVersion() {
        const ret = wasm.wasmengine_schemaVersion(this.__wbg_ptr);
        return ret >>> 0;
    }
    /**
     * Budget of the decoded-block cache in decompressed bytes (0 turns it
     * off; default `syncbase_core::DEFAULT_BLOCK_CACHE_BYTES`).
     * @param {number} bytes
     */
    setBlockCacheBytes(bytes) {
        wasm.wasmengine_setBlockCacheBytes(this.__wbg_ptr, bytes);
    }
    /**
     * How far the rows follow the server (`Cursors` JSON).
     * @param {string} cursors_json
     */
    setCursors(cursors_json) {
        const ptr0 = passStringToWasm0(cursors_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
        const len0 = WASM_VECTOR_LEN;
        const ret = wasm.wasmengine_setCursors(this.__wbg_ptr, ptr0, len0);
        if (ret[1]) {
            throw takeFromExternrefTable0(ret[0]);
        }
    }
    /**
     * Leave due jobs to the host (`true`) instead of running them inside
     * the write that made them due.
     * @param {boolean} defer
     */
    setDeferJobs(defer) {
        wasm.wasmengine_setDeferJobs(this.__wbg_ptr, defer);
    }
    /**
     * What the host keeps beside its rows, saved with them.
     * @param {string} note
     */
    setNote(note) {
        const ptr0 = passStringToWasm0(note, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
        const len0 = WASM_VECTOR_LEN;
        const ret = wasm.wasmengine_setNote(this.__wbg_ptr, ptr0, len0);
        if (ret[1]) {
            throw takeFromExternrefTable0(ret[0]);
        }
    }
    /**
     * A client host's partial copy of the server's rows
     * (`SyncbaseEngine::set_replica`): a patch of a row it does not hold
     * makes an incomplete row no read shows until a put or a hydration.
     * @param {boolean} replica
     */
    setReplica(replica) {
        const ret = wasm.wasmengine_setReplica(this.__wbg_ptr, replica);
        if (ret[1]) {
            throw takeFromExternrefTable0(ret[0]);
        }
    }
    /**
     * Keep in-memory rows without postings (`true`) or with them
     * (`false`, the default); queries fail without them
     * (`SyncbaseEngine::set_rows_only`).
     * @param {boolean} rows_only
     */
    setRowsOnly(rows_only) {
        wasm.wasmengine_setRowsOnly(this.__wbg_ptr, rows_only);
    }
    /**
     * @param {number} version
     */
    setSchemaVersion(version) {
        const ret = wasm.wasmengine_setSchemaVersion(this.__wbg_ptr, version);
        if (ret[1]) {
            throw takeFromExternrefTable0(ret[0]);
        }
    }
    /**
     * Keep no WAL and no replay log (`SyncbaseEngine::set_unlogged`): for
     * a store saved and reopened from its flushed state only.
     * @param {boolean} unlogged
     */
    setUnlogged(unlogged) {
        wasm.wasmengine_setUnlogged(this.__wbg_ptr, unlogged);
    }
    /**
     * `Coverage::slices` (JSON): the lists held whole.
     * @returns {string}
     */
    slices() {
        let deferred2_0;
        let deferred2_1;
        try {
            const ret = wasm.wasmengine_slices(this.__wbg_ptr);
            var ptr1 = ret[0];
            var len1 = ret[1];
            if (ret[3]) {
                ptr1 = 0; len1 = 0;
                throw takeFromExternrefTable0(ret[2]);
            }
            deferred2_0 = ptr1;
            deferred2_1 = len1;
            return getStringFromWasm0(ptr1, len1);
        } finally {
            wasm.__wbindgen_free(deferred2_0, deferred2_1, 1);
        }
    }
    /**
     * Start a resumable job (RFC 0004 section 10.3): `kind` is `flush`,
     * `checkpoint`, `compact` (`arg`: tombstone watermark), `indexMerge`
     * (`arg`: 1 to merge every run), `evict` (`keysJson`: `RowKey[]`) or
     * `due` (whatever `dueJob` names). Returns false when there is nothing
     * to do; throws when a job runs already.
     * @param {string} kind
     * @param {number | null} [arg]
     * @param {string | null} [keys_json]
     * @returns {boolean}
     */
    startJob(kind, arg, keys_json) {
        const val3 = +(isLikeNone(arg) ? 0 : arg);
        let ptr0, len0, ptr1, len1;
        try {
            ptr0 = passStringToWasm0(kind, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len0 = WASM_VECTOR_LEN;
            ptr1 = isLikeNone(keys_json) ? 0 : passStringToWasm0(keys_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len1 = WASM_VECTOR_LEN;
        } catch (e) {
            if (ptr1) { wasm.__wbindgen_free(ptr1, len1 * 1, 1); }
            if (ptr0) { wasm.__wbindgen_free(ptr0, len0 * 1, 1); }
            throw e;
        }
        const ret = wasm.wasmengine_startJob(this.__wbg_ptr, ptr0, len0, !isLikeNone(arg), val3, ptr1, len1);
        if (ret[2]) {
            throw takeFromExternrefTable0(ret[1]);
        }
        return ret[0] !== 0;
    }
    /**
     * One step of the running job, of about `budgetMs` milliseconds
     * (`performance.now`). Returns JSON `{ state: "idle" | "running" |
     * "done", kind?, phase?, segment?, affected? }` (`phase`: where the step
     * started, for step-length diagnostics); an eviction's publishing step
     * re-runs affected live subscriptions like `evictRows`.
     * @param {number} budget_ms
     * @returns {string}
     */
    stepJob(budget_ms) {
        let deferred2_0;
        let deferred2_1;
        try {
            const ret = wasm.wasmengine_stepJob(this.__wbg_ptr, budget_ms);
            var ptr1 = ret[0];
            var len1 = ret[1];
            if (ret[3]) {
                ptr1 = 0; len1 = 0;
                throw takeFromExternrefTable0(ret[2]);
            }
            deferred2_0 = ptr1;
            deferred2_1 = len1;
            return getStringFromWasm0(ptr1, len1);
        } finally {
            wasm.__wbindgen_free(deferred2_0, deferred2_1, 1);
        }
    }
    /**
     * The manifest a saved store reopens with (`openStored`): the flushed state, or `undefined`
     * when that is not a whole replica (flush first).
     * @returns {string | undefined}
     */
    storedManifestJson() {
        const ret = wasm.wasmengine_storedManifestJson(this.__wbg_ptr);
        if (ret[3]) {
            throw takeFromExternrefTable0(ret[2]);
        }
        let v1;
        if (ret[0] !== 0) {
            v1 = getStringFromWasm0(ret[0], ret[1]);
            wasm.__wbindgen_free(ret[0], ret[1] * 1, 1);
        }
        return v1;
    }
    /**
     * The objects that manifest names (JSON array of keys).
     * @returns {string}
     */
    storedObjectKeys() {
        let deferred2_0;
        let deferred2_1;
        try {
            const ret = wasm.wasmengine_storedObjectKeys(this.__wbg_ptr);
            var ptr1 = ret[0];
            var len1 = ret[1];
            if (ret[3]) {
                ptr1 = 0; len1 = 0;
                throw takeFromExternrefTable0(ret[2]);
            }
            deferred2_0 = ptr1;
            deferred2_1 = len1;
            return getStringFromWasm0(ptr1, len1);
        } finally {
            wasm.__wbindgen_free(deferred2_0, deferred2_1, 1);
        }
    }
    /**
     * Unconfirmed writes the engine gave up since the last call, each with its reason
     * (`DroppedWrite[]` JSON), or `undefined`.
     * @returns {string | undefined}
     */
    takeDroppedWrites() {
        const ret = wasm.wasmengine_takeDroppedWrites(this.__wbg_ptr);
        if (ret[3]) {
            throw takeFromExternrefTable0(ret[2]);
        }
        let v1;
        if (ret[0] !== 0) {
            v1 = getStringFromWasm0(ret[0], ret[1]);
            wasm.__wbindgen_free(ret[0], ret[1] * 1, 1);
        }
        return v1;
    }
    /**
     * Rows of two partitions with one ID met since the last call (`IdClash[]` JSON), or
     * `undefined`.
     * @returns {string | undefined}
     */
    takeIdClashes() {
        const ret = wasm.wasmengine_takeIdClashes(this.__wbg_ptr);
        if (ret[3]) {
            throw takeFromExternrefTable0(ret[2]);
        }
        let v1;
        if (ret[0] !== 0) {
            v1 = getStringFromWasm0(ret[0], ret[1]);
            wasm.__wbindgen_free(ret[0], ret[1] * 1, 1);
        }
        return v1;
    }
    /**
     * JSON of the rows the last finished job changed (an eviction's), once.
     * @returns {string}
     */
    takeJobAffected() {
        let deferred2_0;
        let deferred2_1;
        try {
            const ret = wasm.wasmengine_takeJobAffected(this.__wbg_ptr);
            var ptr1 = ret[0];
            var len1 = ret[1];
            if (ret[3]) {
                ptr1 = 0; len1 = 0;
                throw takeFromExternrefTable0(ret[2]);
            }
            deferred2_0 = ptr1;
            deferred2_1 = len1;
            return getStringFromWasm0(ptr1, len1);
        } finally {
            wasm.__wbindgen_free(deferred2_0, deferred2_1, 1);
        }
    }
    /**
     * Rows of `models` (a JSON array) that no slice of `slices` (`[model, index, key]`) holds, as
     * JSON row keys, the ones that changed last first.
     * @param {string} models_json
     * @param {string} slices_json
     * @returns {string}
     */
    uncoveredRows(models_json, slices_json) {
        let deferred4_0;
        let deferred4_1;
        try {
            let ptr0, len0, ptr1, len1;
            try {
                ptr0 = passStringToWasm0(models_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
                len0 = WASM_VECTOR_LEN;
                ptr1 = passStringToWasm0(slices_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
                len1 = WASM_VECTOR_LEN;
            } catch (e) {
                if (ptr1) { wasm.__wbindgen_free(ptr1, len1 * 1, 1); }
                if (ptr0) { wasm.__wbindgen_free(ptr0, len0 * 1, 1); }
                throw e;
            }
            const ret = wasm.wasmengine_uncoveredRows(this.__wbg_ptr, ptr0, len0, ptr1, len1);
            var ptr3 = ret[0];
            var len3 = ret[1];
            if (ret[3]) {
                ptr3 = 0; len3 = 0;
                throw takeFromExternrefTable0(ret[2]);
            }
            deferred4_0 = ptr3;
            deferred4_1 = len3;
            return getStringFromWasm0(ptr3, len3);
        } finally {
            wasm.__wbindgen_free(deferred4_0, deferred4_1, 1);
        }
    }
}
if (Symbol.dispose) WasmEngine.prototype[Symbol.dispose] = WasmEngine.prototype.free;

/**
 * An engine manifest (`indexExecutorManifest` JSON) parsed once, for every
 * execution over one version of a storage root's manifest.
 */
export class WasmExecutorManifest {
    __destroy_into_raw() {
        const ptr = this.__wbg_ptr;
        this.__wbg_ptr = 0;
        WasmExecutorManifestFinalization.unregister(this);
        return ptr;
    }
    free() {
        const ptr = this.__destroy_into_raw();
        wasm.__wbg_wasmexecutormanifest_free(ptr, 0);
    }
    /**
     * @param {string} manifest_json
     */
    constructor(manifest_json) {
        const ptr0 = passStringToWasm0(manifest_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
        const len0 = WASM_VECTOR_LEN;
        const ret = wasm.wasmexecutormanifest_new(ptr0, len0);
        if (ret[2]) {
            throw takeFromExternrefTable0(ret[1]);
        }
        this.__wbg_ptr = ret[0];
        WasmExecutorManifestFinalization.register(this, this.__wbg_ptr, this);
        return this;
    }
}
if (Symbol.dispose) WasmExecutorManifest.prototype[Symbol.dispose] = WasmExecutorManifest.prototype.free;

/**
 * Trailers and footers of immutable index files and segments, shared by
 * the executions and merges of one storage root. Never stale.
 */
export class WasmFooterCache {
    __destroy_into_raw() {
        const ptr = this.__wbg_ptr;
        this.__wbg_ptr = 0;
        WasmFooterCacheFinalization.unregister(this);
        return ptr;
    }
    free() {
        const ptr = this.__destroy_into_raw();
        wasm.__wbg_wasmfootercache_free(ptr, 0);
    }
    clear() {
        wasm.wasmfootercache_clear(this.__wbg_ptr);
    }
    /**
     * `segment_footer_bytes`: keep at most about this many decoded bytes of
     * segment footers, dropping the ones used longest ago (absent or 0:
     * keep all). A segment footer lists every data block of its segment, so
     * a store with small blocks has large ones: megabytes each, where a
     * Worker isolate has 128 MB. Index footers are always kept: every query
     * of a model reads all of them.
     * @param {number | null} [segment_footer_bytes]
     */
    constructor(segment_footer_bytes) {
        const ret = wasm.wasmfootercache_new(isLikeNone(segment_footer_bytes) ? Number.MAX_SAFE_INTEGER : (segment_footer_bytes) >>> 0);
        this.__wbg_ptr = ret;
        WasmFooterCacheFinalization.register(this, this.__wbg_ptr, this);
        return this;
    }
    /**
     * Drop entries of objects not in `live_keys_json` (objects no manifest
     * names any more).
     * @param {string} live_keys_json
     */
    retain(live_keys_json) {
        const ptr0 = passStringToWasm0(live_keys_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
        const len0 = WASM_VECTOR_LEN;
        const ret = wasm.wasmfootercache_retain(this.__wbg_ptr, ptr0, len0);
        if (ret[1]) {
            throw takeFromExternrefTable0(ret[0]);
        }
    }
    /**
     * Objects with a cached footer.
     * @returns {number}
     */
    size() {
        const ret = wasm.wasmfootercache_size(this.__wbg_ptr);
        return ret >>> 0;
    }
}
if (Symbol.dispose) WasmFooterCache.prototype[Symbol.dispose] = WasmFooterCache.prototype.free;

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
    __destroy_into_raw() {
        const ptr = this.__wbg_ptr;
        this.__wbg_ptr = 0;
        WasmIndexExecutionFinalization.unregister(this);
        return ptr;
    }
    free() {
        const ptr = this.__destroy_into_raw();
        wasm.__wbg_wasmindexexecution_free(ptr, 0);
    }
    /**
     * Keep the footers partition `i` read in `cache` (its root's).
     * @param {number} i
     * @param {WasmFooterCache} cache
     */
    absorbInto(i, cache) {
        _assertClass(cache, WasmFooterCache);
        wasm.wasmindexexecution_absorbInto(this.__wbg_ptr, i, cache.__wbg_ptr);
    }
    /**
     * `addPartition` for a host that keeps what it read: `manifest` parsed
     * once per manifest version, and `shared` (decoded blocks and lists)
     * under `namespace`, which names the partition's storage root: object
     * keys are unique within a root only.
     * @param {string} id
     * @param {WasmExecutorManifest} manifest
     * @param {string} tail_json
     * @param {WasmFooterCache} cache
     * @param {WasmReadCaches} shared
     * @param {string} namespace
     */
    addPartitionCached(id, manifest, tail_json, cache, shared, namespace) {
        _assertClass(manifest, WasmExecutorManifest);
        _assertClass(cache, WasmFooterCache);
        _assertClass(shared, WasmReadCaches);
        let ptr0, len0, ptr1, len1, ptr2, len2;
        try {
            ptr0 = passStringToWasm0(id, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len0 = WASM_VECTOR_LEN;
            ptr1 = passStringToWasm0(tail_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len1 = WASM_VECTOR_LEN;
            ptr2 = passStringToWasm0(namespace, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len2 = WASM_VECTOR_LEN;
        } catch (e) {
            if (ptr2) { wasm.__wbindgen_free(ptr2, len2 * 1, 1); }
            if (ptr1) { wasm.__wbindgen_free(ptr1, len1 * 1, 1); }
            if (ptr0) { wasm.__wbindgen_free(ptr0, len0 * 1, 1); }
            throw e;
        }
        const ret = wasm.wasmindexexecution_addPartitionCached(this.__wbg_ptr, ptr0, len0, manifest.__wbg_ptr, ptr1, len1, cache.__wbg_ptr, shared.__wbg_ptr, ptr2, len2);
        if (ret[1]) {
            throw takeFromExternrefTable0(ret[0]);
        }
    }
    /**
     * `addPartitionCached` with the partition's unflushed rows in `tail`,
     * the `WasmTail` of the queried model the host keeps for this root.
     * @param {string} id
     * @param {WasmExecutorManifest} manifest
     * @param {WasmTail} tail
     * @param {WasmFooterCache} cache
     * @param {WasmReadCaches} shared
     * @param {string} namespace
     */
    addPartitionTail(id, manifest, tail, cache, shared, namespace) {
        _assertClass(manifest, WasmExecutorManifest);
        _assertClass(tail, WasmTail);
        _assertClass(cache, WasmFooterCache);
        _assertClass(shared, WasmReadCaches);
        let ptr0, len0, ptr1, len1;
        try {
            ptr0 = passStringToWasm0(id, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len0 = WASM_VECTOR_LEN;
            ptr1 = passStringToWasm0(namespace, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len1 = WASM_VECTOR_LEN;
        } catch (e) {
            if (ptr1) { wasm.__wbindgen_free(ptr1, len1 * 1, 1); }
            if (ptr0) { wasm.__wbindgen_free(ptr0, len0 * 1, 1); }
            throw e;
        }
        const ret = wasm.wasmindexexecution_addPartitionTail(this.__wbg_ptr, ptr0, len0, manifest.__wbg_ptr, tail.__wbg_ptr, cache.__wbg_ptr, shared.__wbg_ptr, ptr1, len1);
        if (ret[1]) {
            throw takeFromExternrefTable0(ret[0]);
        }
    }
    /**
     * Add a partition: `manifest_json` from `indexExecutorManifest`,
     * `tail_json` its unflushed rows (`TailRow[]`: `{ key, row,
     * flushedDocId, flushedLens }`), `cache` the footer cache of its root.
     * @param {string} id
     * @param {string} manifest_json
     * @param {string} tail_json
     * @param {WasmFooterCache} cache
     */
    addPartition(id, manifest_json, tail_json, cache) {
        _assertClass(cache, WasmFooterCache);
        let ptr0, len0, ptr1, len1, ptr2, len2;
        try {
            ptr0 = passStringToWasm0(id, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len0 = WASM_VECTOR_LEN;
            ptr1 = passStringToWasm0(manifest_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len1 = WASM_VECTOR_LEN;
            ptr2 = passStringToWasm0(tail_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len2 = WASM_VECTOR_LEN;
        } catch (e) {
            if (ptr2) { wasm.__wbindgen_free(ptr2, len2 * 1, 1); }
            if (ptr1) { wasm.__wbindgen_free(ptr1, len1 * 1, 1); }
            if (ptr0) { wasm.__wbindgen_free(ptr0, len0 * 1, 1); }
            throw e;
        }
        const ret = wasm.wasmindexexecution_addPartition(this.__wbg_ptr, ptr0, len0, ptr1, len1, ptr2, len2, cache.__wbg_ptr);
        if (ret[1]) {
            throw takeFromExternrefTable0(ret[0]);
        }
    }
    /**
     * `IndexExplain` JSON plus its rendered `text`: dry before the first
     * step, with the I/O counters once done.
     * @returns {string}
     */
    explainJson() {
        let deferred2_0;
        let deferred2_1;
        try {
            const ret = wasm.wasmindexexecution_explainJson(this.__wbg_ptr);
            var ptr1 = ret[0];
            var len1 = ret[1];
            if (ret[3]) {
                ptr1 = 0; len1 = 0;
                throw takeFromExternrefTable0(ret[2]);
            }
            deferred2_0 = ptr1;
            deferred2_1 = len1;
            return getStringFromWasm0(ptr1, len1);
        } finally {
            wasm.__wbindgen_free(deferred2_0, deferred2_1, 1);
        }
    }
    /**
     * `kind`: `"query"`, `"aggregate"` or `"count"`; `limits_json`
     * defaults to `QueryLimits::default()`.
     * @param {string} kind
     * @param {string} schema_json
     * @param {string} spec_json
     * @param {string | null} [sync_filter_json]
     * @param {string | null} [limits_json]
     */
    constructor(kind, schema_json, spec_json, sync_filter_json, limits_json) {
        let ptr0, len0, ptr1, len1, ptr2, len2, ptr3, len3, ptr4, len4;
        try {
            ptr0 = passStringToWasm0(kind, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len0 = WASM_VECTOR_LEN;
            ptr1 = passStringToWasm0(schema_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len1 = WASM_VECTOR_LEN;
            ptr2 = passStringToWasm0(spec_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len2 = WASM_VECTOR_LEN;
            ptr3 = isLikeNone(sync_filter_json) ? 0 : passStringToWasm0(sync_filter_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len3 = WASM_VECTOR_LEN;
            ptr4 = isLikeNone(limits_json) ? 0 : passStringToWasm0(limits_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len4 = WASM_VECTOR_LEN;
        } catch (e) {
            if (ptr4) { wasm.__wbindgen_free(ptr4, len4 * 1, 1); }
            if (ptr3) { wasm.__wbindgen_free(ptr3, len3 * 1, 1); }
            if (ptr2) { wasm.__wbindgen_free(ptr2, len2 * 1, 1); }
            if (ptr1) { wasm.__wbindgen_free(ptr1, len1 * 1, 1); }
            if (ptr0) { wasm.__wbindgen_free(ptr0, len0 * 1, 1); }
            throw e;
        }
        const ret = wasm.wasmindexexecution_new(ptr0, len0, ptr1, len1, ptr2, len2, ptr3, len3, ptr4, len4);
        if (ret[2]) {
            throw takeFromExternrefTable0(ret[1]);
        }
        this.__wbg_ptr = ret[0];
        WasmIndexExecutionFinalization.register(this, this.__wbg_ptr, this);
        return this;
    }
    /**
     * Finish a query or aggregate with the JSON text of its HTTP response
     * instead of the wire result: `{ ...fromWireQueryResult(result),
     * headSeq }` (or `fromWireAggregateResult`) exactly as `JSON.stringify`
     * writes it, bytes as `{"__u8":[...]}`. A count stays a number.
     * @param {number} head_seq
     */
    setClientJson(head_seq) {
        wasm.wasmindexexecution_setClientJson(this.__wbg_ptr, head_seq);
    }
    /**
     * `setClientJson` with the `SBW1` bytes of the response
     * (`encodeWire` of the same object, a `Uint8Array`) instead.
     * @param {number} head_seq
     */
    setClientWire(head_seq) {
        wasm.wasmindexexecution_setClientWire(this.__wbg_ptr, head_seq);
    }
    /**
     * @param {string} requests_json
     * @param {Array<any>} blobs
     * @returns {Array<any>}
     */
    step(requests_json, blobs) {
        const ptr0 = passStringToWasm0(requests_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
        const len0 = WASM_VECTOR_LEN;
        const ret = wasm.wasmindexexecution_step(this.__wbg_ptr, ptr0, len0, blobs);
        if (ret[2]) {
            throw takeFromExternrefTable0(ret[1]);
        }
        return takeFromExternrefTable0(ret[0]);
    }
}
if (Symbol.dispose) WasmIndexExecution.prototype[Symbol.dispose] = WasmIndexExecution.prototype.free;

/**
 * A resumable index merge (`IndexMergeSpec` JSON). `step` returns
 * `["need", requestsJson]`, `["output", metaJson, bytes]` (upload, then
 * `step` with nothing) or `["done", statsJson]`.
 */
export class WasmIndexMerge {
    __destroy_into_raw() {
        const ptr = this.__wbg_ptr;
        this.__wbg_ptr = 0;
        WasmIndexMergeFinalization.unregister(this);
        return ptr;
    }
    free() {
        const ptr = this.__destroy_into_raw();
        wasm.__wbg_wasmindexmerge_free(ptr, 0);
    }
    /**
     * Keep the footers this merge read in `cache`.
     * @param {WasmFooterCache} cache
     */
    absorbInto(cache) {
        _assertClass(cache, WasmFooterCache);
        wasm.wasmindexmerge_absorbInto(this.__wbg_ptr, cache.__wbg_ptr);
    }
    /**
     * `{ rounds, requests, bytes, peakBlockBytes, deletedIds }`.
     * @returns {string}
     */
    ioJson() {
        let deferred2_0;
        let deferred2_1;
        try {
            const ret = wasm.wasmindexmerge_ioJson(this.__wbg_ptr);
            var ptr1 = ret[0];
            var len1 = ret[1];
            if (ret[3]) {
                ptr1 = 0; len1 = 0;
                throw takeFromExternrefTable0(ret[2]);
            }
            deferred2_0 = ptr1;
            deferred2_1 = len1;
            return getStringFromWasm0(ptr1, len1);
        } finally {
            wasm.__wbindgen_free(deferred2_0, deferred2_1, 1);
        }
    }
    /**
     * @param {string} spec_json
     * @param {WasmFooterCache} cache
     */
    constructor(spec_json, cache) {
        _assertClass(cache, WasmFooterCache);
        const ptr0 = passStringToWasm0(spec_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
        const len0 = WASM_VECTOR_LEN;
        const ret = wasm.wasmindexmerge_new(ptr0, len0, cache.__wbg_ptr);
        if (ret[2]) {
            throw takeFromExternrefTable0(ret[1]);
        }
        this.__wbg_ptr = ret[0];
        WasmIndexMergeFinalization.register(this, this.__wbg_ptr, this);
        return this;
    }
    /**
     * @param {string} requests_json
     * @param {Array<any>} blobs
     * @returns {Array<any>}
     */
    step(requests_json, blobs) {
        const ptr0 = passStringToWasm0(requests_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
        const len0 = WASM_VECTOR_LEN;
        const ret = wasm.wasmindexmerge_step(this.__wbg_ptr, ptr0, len0, blobs);
        if (ret[2]) {
            throw takeFromExternrefTable0(ret[1]);
        }
        return takeFromExternrefTable0(ret[0]);
    }
}
if (Symbol.dispose) WasmIndexMerge.prototype[Symbol.dispose] = WasmIndexMerge.prototype.free;

/**
 * Sorted runs of a reindex (RFC 0003 section 8.3).
 */
export class WasmIndexRunBuilder {
    __destroy_into_raw() {
        const ptr = this.__wbg_ptr;
        this.__wbg_ptr = 0;
        WasmIndexRunBuilderFinalization.unregister(this);
        return ptr;
    }
    free() {
        const ptr = this.__destroy_into_raw();
        wasm.__wbg_wasmindexrunbuilder_free(ptr, 0);
    }
    /**
     * Add flushed rows: `[RowKey, RowState, docId | null][]`.
     * @param {string} rows_json
     */
    add(rows_json) {
        const ptr0 = passStringToWasm0(rows_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
        const len0 = WASM_VECTOR_LEN;
        const ret = wasm.wasmindexrunbuilder_add(this.__wbg_ptr, ptr0, len0);
        if (ret[1]) {
            throw takeFromExternrefTable0(ret[0]);
        }
    }
    /**
     * @returns {boolean}
     */
    isFull() {
        const ret = wasm.wasmindexrunbuilder_isFull(this.__wbg_ptr);
        return ret !== 0;
    }
    /**
     * @param {string} schema_json
     * @param {number | null} [budget_bytes]
     */
    constructor(schema_json, budget_bytes) {
        const val2 = +(isLikeNone(budget_bytes) ? 0 : budget_bytes);
        const ptr0 = passStringToWasm0(schema_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
        const len0 = WASM_VECTOR_LEN;
        const ret = wasm.wasmindexrunbuilder_new(ptr0, len0, !isLikeNone(budget_bytes), val2);
        if (ret[2]) {
            throw takeFromExternrefTable0(ret[1]);
        }
        this.__wbg_ptr = ret[0];
        WasmIndexRunBuilderFinalization.register(this, this.__wbg_ptr, this);
        return this;
    }
    /**
     * `{ stats, nextDocId, docs, runs }`.
     * @returns {string}
     */
    resultJson() {
        let deferred2_0;
        let deferred2_1;
        try {
            const ret = wasm.wasmindexrunbuilder_resultJson(this.__wbg_ptr);
            var ptr1 = ret[0];
            var len1 = ret[1];
            if (ret[3]) {
                ptr1 = 0; len1 = 0;
                throw takeFromExternrefTable0(ret[2]);
            }
            deferred2_0 = ptr1;
            deferred2_1 = len1;
            return getStringFromWasm0(ptr1, len1);
        } finally {
            wasm.__wbindgen_free(deferred2_0, deferred2_1, 1);
        }
    }
    /**
     * `[metaJson, bytes]`, or `undefined` when nothing is buffered.
     * @param {string} id
     * @returns {any}
     */
    takeRun(id) {
        const ptr0 = passStringToWasm0(id, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
        const len0 = WASM_VECTOR_LEN;
        const ret = wasm.wasmindexrunbuilder_takeRun(this.__wbg_ptr, ptr0, len0);
        if (ret[2]) {
            throw takeFromExternrefTable0(ret[1]);
        }
        return takeFromExternrefTable0(ret[0]);
    }
}
if (Symbol.dispose) WasmIndexRunBuilder.prototype[Symbol.dispose] = WasmIndexRunBuilder.prototype.free;

/**
 * Decoded index blocks, posting lists, row ids and data blocks of immutable
 * index files and segments, kept across the executions of a host (the
 * server query path): a query whose lists are here asks for no bytes and
 * decodes nothing. One instance serves every storage root, each under the
 * namespace `addPartitionCached` names, within one budget. Never stale.
 */
export class WasmReadCaches {
    __destroy_into_raw() {
        const ptr = this.__wbg_ptr;
        this.__wbg_ptr = 0;
        WasmReadCachesFinalization.unregister(this);
        return ptr;
    }
    free() {
        const ptr = this.__destroy_into_raw();
        wasm.__wbg_wasmreadcaches_free(ptr, 0);
    }
    /**
     * `budget_bytes` bounds what is kept ([`ReadCaches::pooled`]): up to a
     * quarter each for decoded index blocks and posting lists, the rest for
     * decoded data blocks (least recently used out first).
     * @param {number} budget_bytes
     */
    constructor(budget_bytes) {
        const ret = wasm.wasmreadcaches_new(budget_bytes);
        this.__wbg_ptr = ret;
        WasmReadCachesFinalization.register(this, this.__wbg_ptr, this);
        return this;
    }
}
if (Symbol.dispose) WasmReadCaches.prototype[Symbol.dispose] = WasmReadCaches.prototype.free;

/**
 * A resumable, streaming row merge (`RowMergeSpec` JSON). `step` returns
 * `["need", requestsJson]`, `["output", metaJson, bytes]` (upload, then
 * `step` with nothing) or `["done", statsJson]`.
 */
export class WasmRowMerge {
    __destroy_into_raw() {
        const ptr = this.__wbg_ptr;
        this.__wbg_ptr = 0;
        WasmRowMergeFinalization.unregister(this);
        return ptr;
    }
    free() {
        const ptr = this.__destroy_into_raw();
        wasm.__wbg_wasmrowmerge_free(ptr, 0);
    }
    /**
     * `{ rounds, requests, bytes, peakWindowBytes }`.
     * @returns {string}
     */
    ioJson() {
        let deferred2_0;
        let deferred2_1;
        try {
            const ret = wasm.wasmrowmerge_ioJson(this.__wbg_ptr);
            var ptr1 = ret[0];
            var len1 = ret[1];
            if (ret[3]) {
                ptr1 = 0; len1 = 0;
                throw takeFromExternrefTable0(ret[2]);
            }
            deferred2_0 = ptr1;
            deferred2_1 = len1;
            return getStringFromWasm0(ptr1, len1);
        } finally {
            wasm.__wbindgen_free(deferred2_0, deferred2_1, 1);
        }
    }
    /**
     * @param {string} spec_json
     */
    constructor(spec_json) {
        const ptr0 = passStringToWasm0(spec_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
        const len0 = WASM_VECTOR_LEN;
        const ret = wasm.wasmrowmerge_new(ptr0, len0);
        if (ret[2]) {
            throw takeFromExternrefTable0(ret[1]);
        }
        this.__wbg_ptr = ret[0];
        WasmRowMergeFinalization.register(this, this.__wbg_ptr, this);
        return this;
    }
    /**
     * @param {string} requests_json
     * @param {Array<any>} blobs
     * @returns {Array<any>}
     */
    step(requests_json, blobs) {
        const ptr0 = passStringToWasm0(requests_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
        const len0 = WASM_VECTOR_LEN;
        const ret = wasm.wasmrowmerge_step(this.__wbg_ptr, ptr0, len0, blobs);
        if (ret[2]) {
            throw takeFromExternrefTable0(ret[1]);
        }
        return takeFromExternrefTable0(ret[0]);
    }
}
if (Symbol.dispose) WasmRowMerge.prototype[Symbol.dispose] = WasmRowMerge.prototype.free;

/**
 * The unflushed rows of one model in one storage root, indexed for queries
 * and kept between them: `update` with the rows as they are now indexes
 * only the ones that changed, and an execution reads the rows as they were
 * when it was given the tail. Bound to the schema it was made with.
 */
export class WasmTail {
    __destroy_into_raw() {
        const ptr = this.__wbg_ptr;
        this.__wbg_ptr = 0;
        WasmTailFinalization.unregister(this);
        return ptr;
    }
    free() {
        const ptr = this.__destroy_into_raw();
        wasm.__wbg_wasmtail_free(ptr, 0);
    }
    /**
     * Change only the rows named: `removed_json` (`RowKey[]`; empty for
     * none) leave, then `upserts_json` (`TailRow[]`) are added or replace
     * the rows of their keys. `update` with every row held afterwards
     * would hold the same.
     * @param {string} upserts_json
     * @param {string} removed_json
     */
    apply(upserts_json, removed_json) {
        let ptr0, len0, ptr1, len1;
        try {
            ptr0 = passStringToWasm0(upserts_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len0 = WASM_VECTOR_LEN;
            ptr1 = passStringToWasm0(removed_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len1 = WASM_VECTOR_LEN;
        } catch (e) {
            if (ptr1) { wasm.__wbindgen_free(ptr1, len1 * 1, 1); }
            if (ptr0) { wasm.__wbindgen_free(ptr0, len0 * 1, 1); }
            throw e;
        }
        const ret = wasm.wasmtail_apply(this.__wbg_ptr, ptr0, len0, ptr1, len1);
        if (ret[1]) {
            throw takeFromExternrefTable0(ret[0]);
        }
    }
    /**
     * @param {string} schema_json
     * @param {string} model
     */
    constructor(schema_json, model) {
        let ptr0, len0, ptr1, len1;
        try {
            ptr0 = passStringToWasm0(schema_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len0 = WASM_VECTOR_LEN;
            ptr1 = passStringToWasm0(model, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len1 = WASM_VECTOR_LEN;
        } catch (e) {
            if (ptr1) { wasm.__wbindgen_free(ptr1, len1 * 1, 1); }
            if (ptr0) { wasm.__wbindgen_free(ptr0, len0 * 1, 1); }
            throw e;
        }
        const ret = wasm.wasmtail_new(ptr0, len0, ptr1, len1);
        if (ret[2]) {
            throw takeFromExternrefTable0(ret[1]);
        }
        this.__wbg_ptr = ret[0];
        WasmTailFinalization.register(this, this.__wbg_ptr, this);
        return this;
    }
    /**
     * Hold exactly the rows of `tail_json` (`TailRow[]`, as `addPartition`
     * takes them; empty for none).
     * @param {string} tail_json
     */
    update(tail_json) {
        const ptr0 = passStringToWasm0(tail_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
        const len0 = WASM_VECTOR_LEN;
        const ret = wasm.wasmtail_update(this.__wbg_ptr, ptr0, len0);
        if (ret[1]) {
            throw takeFromExternrefTable0(ret[0]);
        }
    }
}
if (Symbol.dispose) WasmTail.prototype[Symbol.dispose] = WasmTail.prototype.free;

/**
 * Stateless range-read helper: probe a segment footer's key Bloom filter
 * (`lanes`, `seed`) for `(model, id)`. Returns `false` when the segment
 * definitely does not contain the key.
 * @param {Uint32Array | number[]} lanes
 * @param {bigint} seed
 * @param {string} model
 * @param {string} id
 * @returns {boolean}
 */
export function bloomMayContainKey(lanes, seed, model, id) {
    const val4 = BigInt.asIntN(64, seed);
    let ptr0, len0, ptr1, len1, ptr2, len2;
    try {
        ptr0 = passArray32ToWasm0(lanes, wasm.__wbindgen_malloc);
        len0 = WASM_VECTOR_LEN;
        ptr1 = passStringToWasm0(model, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
        len1 = WASM_VECTOR_LEN;
        ptr2 = passStringToWasm0(id, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
        len2 = WASM_VECTOR_LEN;
    } catch (e) {
        if (ptr2) { wasm.__wbindgen_free(ptr2, len2 * 1, 1); }
        if (ptr1) { wasm.__wbindgen_free(ptr1, len1 * 1, 1); }
        if (ptr0) { wasm.__wbindgen_free(ptr0, len0 * 4, 4); }
        throw e;
    }
    const ret = wasm.bloomMayContainKey(ptr0, len0, val4, ptr1, len1, ptr2, len2);
    return ret !== 0;
}

/**
 * Stateless helper for Cloudflare Workers / Compactors: build an immutable
 * segment blob from a JSON array of `[RowKey, RowState]` pairs.
 * @param {string} schema_json
 * @param {string} rows_json
 * @param {string} segment_id
 * @param {number} level
 * @param {number | null} [block_size]
 * @returns {Uint8Array}
 */
export function buildSegmentFromRows(schema_json, rows_json, segment_id, level, block_size) {
    const val4 = +level;
    const val5 = +(isLikeNone(block_size) ? Number.MAX_SAFE_INTEGER : (block_size) >>> 0);
    let ptr0, len0, ptr1, len1, ptr2, len2;
    try {
        ptr0 = passStringToWasm0(schema_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
        len0 = WASM_VECTOR_LEN;
        ptr1 = passStringToWasm0(rows_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
        len1 = WASM_VECTOR_LEN;
        ptr2 = passStringToWasm0(segment_id, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
        len2 = WASM_VECTOR_LEN;
    } catch (e) {
        if (ptr2) { wasm.__wbindgen_free(ptr2, len2 * 1, 1); }
        if (ptr1) { wasm.__wbindgen_free(ptr1, len1 * 1, 1); }
        if (ptr0) { wasm.__wbindgen_free(ptr0, len0 * 1, 1); }
        throw e;
    }
    const ret = wasm.buildSegmentFromRows(ptr0, len0, ptr1, len1, ptr2, len2, val4, val5);
    if (ret[2]) {
        throw takeFromExternrefTable0(ret[1]);
    }
    return takeFromExternrefTable0(ret[0]);
}

/**
 * Stateless helper: build a schema-versioned immutable segment blob from
 * `[RowKey, RowState]` pairs.
 * @param {string} schema_json
 * @param {string} rows_json
 * @param {string} segment_id
 * @param {number} level
 * @param {number | null | undefined} block_size
 * @param {number} schema_version
 * @returns {Uint8Array}
 */
export function buildSegmentFromRowsWithVersion(schema_json, rows_json, segment_id, level, block_size, schema_version) {
    const val4 = +level;
    const val5 = +(isLikeNone(block_size) ? Number.MAX_SAFE_INTEGER : (block_size) >>> 0);
    const val6 = +schema_version;
    let ptr0, len0, ptr1, len1, ptr2, len2;
    try {
        ptr0 = passStringToWasm0(schema_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
        len0 = WASM_VECTOR_LEN;
        ptr1 = passStringToWasm0(rows_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
        len1 = WASM_VECTOR_LEN;
        ptr2 = passStringToWasm0(segment_id, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
        len2 = WASM_VECTOR_LEN;
    } catch (e) {
        if (ptr2) { wasm.__wbindgen_free(ptr2, len2 * 1, 1); }
        if (ptr1) { wasm.__wbindgen_free(ptr1, len1 * 1, 1); }
        if (ptr0) { wasm.__wbindgen_free(ptr0, len0 * 1, 1); }
        throw e;
    }
    const ret = wasm.buildSegmentFromRowsWithVersion(ptr0, len0, ptr1, len1, ptr2, len2, val4, val5, val6);
    if (ret[2]) {
        throw takeFromExternrefTable0(ret[1]);
    }
    return takeFromExternrefTable0(ret[0]);
}

/**
 * Diagnostics: check every index invariant over whole objects (`keys[i]`
 * holds `blobs[i]`; keys are segment ids and `index/<id>.sbidx`). Returns
 * the JSON report, throws the first violation.
 * @param {string} schema_json
 * @param {string} manifest_json
 * @param {boolean} exact
 * @param {string} keys_json
 * @param {Array<any>} blobs
 * @returns {string}
 */
export function checkIndexInvariants(schema_json, manifest_json, exact, keys_json, blobs) {
    let deferred6_0;
    let deferred6_1;
    try {
        const val4 = +exact;
        let ptr0, len0, ptr1, len1, ptr2, len2;
        try {
            ptr0 = passStringToWasm0(schema_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len0 = WASM_VECTOR_LEN;
            ptr1 = passStringToWasm0(manifest_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len1 = WASM_VECTOR_LEN;
            ptr2 = passStringToWasm0(keys_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len2 = WASM_VECTOR_LEN;
        } catch (e) {
            if (ptr2) { wasm.__wbindgen_free(ptr2, len2 * 1, 1); }
            if (ptr1) { wasm.__wbindgen_free(ptr1, len1 * 1, 1); }
            if (ptr0) { wasm.__wbindgen_free(ptr0, len0 * 1, 1); }
            throw e;
        }
        const ret = wasm.checkIndexInvariants(ptr0, len0, ptr1, len1, val4, ptr2, len2, blobs);
        var ptr5 = ret[0];
        var len5 = ret[1];
        if (ret[3]) {
            ptr5 = 0; len5 = 0;
            throw takeFromExternrefTable0(ret[2]);
        }
        deferred6_0 = ptr5;
        deferred6_1 = len5;
        return getStringFromWasm0(ptr5, len5);
    } finally {
        wasm.__wbindgen_free(deferred6_0, deferred6_1, 1);
    }
}

/**
 * Stateless streaming k-way compaction over multiple segment blobs.
 * @param {string} schema_json
 * @param {Uint8Array[]} blobs
 * @param {bigint} tombstone_watermark
 * @param {string} out_segment_id
 * @param {number} target_level
 * @returns {Uint8Array}
 */
export function compactSegmentBlobs(schema_json, blobs, tombstone_watermark, out_segment_id, target_level) {
    const val4 = BigInt.asIntN(64, tombstone_watermark);
    const val5 = +target_level;
    let ptr0, len0, ptr1, len1, ptr2, len2;
    try {
        ptr0 = passStringToWasm0(schema_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
        len0 = WASM_VECTOR_LEN;
        ptr1 = passArrayJsValueToWasm0(blobs, wasm.__wbindgen_malloc);
        len1 = WASM_VECTOR_LEN;
        ptr2 = passStringToWasm0(out_segment_id, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
        len2 = WASM_VECTOR_LEN;
    } catch (e) {
        if (ptr2) { wasm.__wbindgen_free(ptr2, len2 * 1, 1); }
        if (ptr1) { wasm.__externref_drop_slice(ptr1, len1); wasm.__wbindgen_free(ptr1, len1 * 4, 4); }
        if (ptr0) { wasm.__wbindgen_free(ptr0, len0 * 1, 1); }
        throw e;
    }
    const ret = wasm.compactSegmentBlobs(ptr0, len0, ptr1, len1, val4, ptr2, len2, val5);
    if (ret[2]) {
        throw takeFromExternrefTable0(ret[1]);
    }
    return takeFromExternrefTable0(ret[0]);
}

/**
 * Stateless streaming compaction with forward schema migrations & index backfill.
 * @param {string} schema_json
 * @param {Uint8Array[]} blobs
 * @param {bigint} tombstone_watermark
 * @param {string} out_segment_id
 * @param {number} target_level
 * @param {number} target_schema_version
 * @param {string} migrations_json
 * @returns {Uint8Array}
 */
export function compactSegmentBlobsWithMigrations(schema_json, blobs, tombstone_watermark, out_segment_id, target_level, target_schema_version, migrations_json) {
    const val5 = BigInt.asIntN(64, tombstone_watermark);
    const val6 = +target_level;
    const val7 = +target_schema_version;
    let ptr0, len0, ptr1, len1, ptr2, len2, ptr3, len3;
    try {
        ptr0 = passStringToWasm0(schema_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
        len0 = WASM_VECTOR_LEN;
        ptr1 = passArrayJsValueToWasm0(blobs, wasm.__wbindgen_malloc);
        len1 = WASM_VECTOR_LEN;
        ptr2 = passStringToWasm0(out_segment_id, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
        len2 = WASM_VECTOR_LEN;
        ptr3 = passStringToWasm0(migrations_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
        len3 = WASM_VECTOR_LEN;
    } catch (e) {
        if (ptr3) { wasm.__wbindgen_free(ptr3, len3 * 1, 1); }
        if (ptr2) { wasm.__wbindgen_free(ptr2, len2 * 1, 1); }
        if (ptr1) { wasm.__externref_drop_slice(ptr1, len1); wasm.__wbindgen_free(ptr1, len1 * 4, 4); }
        if (ptr0) { wasm.__wbindgen_free(ptr0, len0 * 1, 1); }
        throw e;
    }
    const ret = wasm.compactSegmentBlobsWithMigrations(ptr0, len0, ptr1, len1, val5, ptr2, len2, val6, val7, ptr3, len3);
    if (ret[2]) {
        throw takeFromExternrefTable0(ret[1]);
    }
    return takeFromExternrefTable0(ret[0]);
}

/**
 * Stateless range-read helper: verify CRC32, LZ4-decompress when the footer
 * entry is `compressed`, and decode one data block range into
 * `[RowKey, RowState, docId | null][]` (segment v6 stores a document id per
 * row). Pass the footer's `version` to read older segments (defaults to the
 * current version).
 * @param {Uint8Array | number[]} block_bytes
 * @param {number} expected_crc32
 * @param {boolean | null} [compressed]
 * @param {number | null} [version]
 * @returns {string}
 */
export function decodeDataBlockBytes(block_bytes, expected_crc32, compressed, version) {
    let deferred5_0;
    let deferred5_1;
    try {
        const val2 = +expected_crc32;
        const val3 = +(isLikeNone(version) ? Number.MAX_SAFE_INTEGER : (version) >>> 0);
        const ptr0 = passArray8ToWasm0(block_bytes, wasm.__wbindgen_malloc);
        const len0 = WASM_VECTOR_LEN;
        const ret = wasm.decodeDataBlockBytes(ptr0, len0, val2, isLikeNone(compressed) ? 0xFFFFFF : compressed ? 1 : 0, val3);
        var ptr4 = ret[0];
        var len4 = ret[1];
        if (ret[3]) {
            ptr4 = 0; len4 = 0;
            throw takeFromExternrefTable0(ret[2]);
        }
        deferred5_0 = ptr4;
        deferred5_1 = len4;
        return getStringFromWasm0(ptr4, len4);
    } finally {
        wasm.__wbindgen_free(deferred5_0, deferred5_1, 1);
    }
}

/**
 * Stateless helper: decode a segment's footer (verifying CRC32) and return JSON.
 * @param {Uint8Array | number[]} segment_bytes
 * @returns {string}
 */
export function decodeSegmentFooter(segment_bytes) {
    let deferred3_0;
    let deferred3_1;
    try {
        const ptr0 = passArray8ToWasm0(segment_bytes, wasm.__wbindgen_malloc);
        const len0 = WASM_VECTOR_LEN;
        const ret = wasm.decodeSegmentFooter(ptr0, len0);
        var ptr2 = ret[0];
        var len2 = ret[1];
        if (ret[3]) {
            ptr2 = 0; len2 = 0;
            throw takeFromExternrefTable0(ret[2]);
        }
        deferred3_0 = ptr2;
        deferred3_1 = len2;
        return getStringFromWasm0(ptr2, len2);
    } finally {
        wasm.__wbindgen_free(deferred3_0, deferred3_1, 1);
    }
}

/**
 * Stateless range-read helper: verify CRC32 and decode footer range bytes.
 * @param {Uint8Array | number[]} footer_bytes
 * @param {number} expected_crc32
 * @returns {string}
 */
export function decodeSegmentFooterBytes(footer_bytes, expected_crc32) {
    let deferred4_0;
    let deferred4_1;
    try {
        const val2 = +expected_crc32;
        const ptr0 = passArray8ToWasm0(footer_bytes, wasm.__wbindgen_malloc);
        const len0 = WASM_VECTOR_LEN;
        const ret = wasm.decodeSegmentFooterBytes(ptr0, len0, val2);
        var ptr3 = ret[0];
        var len3 = ret[1];
        if (ret[3]) {
            ptr3 = 0; len3 = 0;
            throw takeFromExternrefTable0(ret[2]);
        }
        deferred4_0 = ptr3;
        deferred4_1 = len3;
        return getStringFromWasm0(ptr3, len3);
    } finally {
        wasm.__wbindgen_free(deferred4_0, deferred4_1, 1);
    }
}

/**
 * Stateless range-read helper: decode the last 32 bytes (trailer) of an R2/OPFS segment.
 * @param {Uint8Array | number[]} trailer32
 * @returns {string}
 */
export function decodeSegmentTrailer(trailer32) {
    let deferred3_0;
    let deferred3_1;
    try {
        const ptr0 = passArray8ToWasm0(trailer32, wasm.__wbindgen_malloc);
        const len0 = WASM_VECTOR_LEN;
        const ret = wasm.decodeSegmentTrailer(ptr0, len0);
        var ptr2 = ret[0];
        var len2 = ret[1];
        if (ret[3]) {
            ptr2 = 0; len2 = 0;
            throw takeFromExternrefTable0(ret[2]);
        }
        deferred3_0 = ptr2;
        deferred3_1 = len2;
        return getStringFromWasm0(ptr2, len2);
    } finally {
        wasm.__wbindgen_free(deferred3_0, deferred3_1, 1);
    }
}

/**
 * Evaluate a declarative `SchemaIR` command op (`CommandIR` or its `op`) against
 * the current row's JSON fields (or `null`) and the payload. Returns the JSON
 * object of fields to patch, or `null` for `serverOnly` commands.
 * @param {string} cmd_ir_json
 * @param {string | null | undefined} current_row_json
 * @param {string} payload_json
 * @returns {string}
 */
export function evalDeclarativeCommand(cmd_ir_json, current_row_json, payload_json) {
    let deferred5_0;
    let deferred5_1;
    try {
        let ptr0, len0, ptr1, len1, ptr2, len2;
        try {
            ptr0 = passStringToWasm0(cmd_ir_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len0 = WASM_VECTOR_LEN;
            ptr1 = isLikeNone(current_row_json) ? 0 : passStringToWasm0(current_row_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len1 = WASM_VECTOR_LEN;
            ptr2 = passStringToWasm0(payload_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len2 = WASM_VECTOR_LEN;
        } catch (e) {
            if (ptr2) { wasm.__wbindgen_free(ptr2, len2 * 1, 1); }
            if (ptr1) { wasm.__wbindgen_free(ptr1, len1 * 1, 1); }
            if (ptr0) { wasm.__wbindgen_free(ptr0, len0 * 1, 1); }
            throw e;
        }
        const ret = wasm.evalDeclarativeCommand(ptr0, len0, ptr1, len1, ptr2, len2);
        var ptr4 = ret[0];
        var len4 = ret[1];
        if (ret[3]) {
            ptr4 = 0; len4 = 0;
            throw takeFromExternrefTable0(ret[2]);
        }
        deferred5_0 = ptr4;
        deferred5_1 = len4;
        return getStringFromWasm0(ptr4, len4);
    } finally {
        wasm.__wbindgen_free(deferred5_0, deferred5_1, 1);
    }
}

/**
 * Interpolate `{field}` sync-group templates from a JSON row object.
 * Takes a JSON array of templates and returns a JSON array of group ids.
 * @param {string} templates_json
 * @param {string} row_json
 * @returns {string}
 */
export function evalSyncGroups(templates_json, row_json) {
    let deferred4_0;
    let deferred4_1;
    try {
        let ptr0, len0, ptr1, len1;
        try {
            ptr0 = passStringToWasm0(templates_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len0 = WASM_VECTOR_LEN;
            ptr1 = passStringToWasm0(row_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len1 = WASM_VECTOR_LEN;
        } catch (e) {
            if (ptr1) { wasm.__wbindgen_free(ptr1, len1 * 1, 1); }
            if (ptr0) { wasm.__wbindgen_free(ptr0, len0 * 1, 1); }
            throw e;
        }
        const ret = wasm.evalSyncGroups(ptr0, len0, ptr1, len1);
        var ptr3 = ret[0];
        var len3 = ret[1];
        if (ret[3]) {
            ptr3 = 0; len3 = 0;
            throw takeFromExternrefTable0(ret[2]);
        }
        deferred4_0 = ptr3;
        deferred4_1 = len3;
        return getStringFromWasm0(ptr3, len3);
    } finally {
        wasm.__wbindgen_free(deferred4_0, deferred4_1, 1);
    }
}

/**
 * The number of full-text tokens of `text` before deduplication: a field's
 * length in BM25 (`tokenize_full_text_counts`).
 * @param {string} text
 * @returns {number}
 */
export function fullTextLength(text) {
    const ptr0 = passStringToWasm0(text, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
    const len0 = WASM_VECTOR_LEN;
    const ret = wasm.fullTextLength(ptr0, len0);
    return ret >>> 0;
}

/**
 * [`index_after_job`]: `{ runs, levels }` after a job wrote `outputs`.
 * @param {string} index_json
 * @param {string} levels_json
 * @param {string} job_json
 * @param {string} outputs_json
 * @returns {string}
 */
export function indexAfterJob(index_json, levels_json, job_json, outputs_json) {
    let deferred6_0;
    let deferred6_1;
    try {
        let ptr0, len0, ptr1, len1, ptr2, len2, ptr3, len3;
        try {
            ptr0 = passStringToWasm0(index_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len0 = WASM_VECTOR_LEN;
            ptr1 = passStringToWasm0(levels_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len1 = WASM_VECTOR_LEN;
            ptr2 = passStringToWasm0(job_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len2 = WASM_VECTOR_LEN;
            ptr3 = passStringToWasm0(outputs_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len3 = WASM_VECTOR_LEN;
        } catch (e) {
            if (ptr3) { wasm.__wbindgen_free(ptr3, len3 * 1, 1); }
            if (ptr2) { wasm.__wbindgen_free(ptr2, len2 * 1, 1); }
            if (ptr1) { wasm.__wbindgen_free(ptr1, len1 * 1, 1); }
            if (ptr0) { wasm.__wbindgen_free(ptr0, len0 * 1, 1); }
            throw e;
        }
        const ret = wasm.indexAfterJob(ptr0, len0, ptr1, len1, ptr2, len2, ptr3, len3);
        var ptr5 = ret[0];
        var len5 = ret[1];
        if (ret[3]) {
            ptr5 = 0; len5 = 0;
            throw takeFromExternrefTable0(ret[2]);
        }
        deferred6_0 = ptr5;
        deferred6_1 = len5;
        return getStringFromWasm0(ptr5, len5);
    } finally {
        wasm.__wbindgen_free(deferred6_0, deferred6_1, 1);
    }
}

/**
 * [`index_after_reindex`]: `{ runs, levels }` of a reindex's outputs.
 * @param {string} index_json
 * @param {string} outputs_json
 * @returns {string}
 */
export function indexAfterReindex(index_json, outputs_json) {
    let deferred4_0;
    let deferred4_1;
    try {
        let ptr0, len0, ptr1, len1;
        try {
            ptr0 = passStringToWasm0(index_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len0 = WASM_VECTOR_LEN;
            ptr1 = passStringToWasm0(outputs_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len1 = WASM_VECTOR_LEN;
        } catch (e) {
            if (ptr1) { wasm.__wbindgen_free(ptr1, len1 * 1, 1); }
            if (ptr0) { wasm.__wbindgen_free(ptr0, len0 * 1, 1); }
            throw e;
        }
        const ret = wasm.indexAfterReindex(ptr0, len0, ptr1, len1);
        var ptr3 = ret[0];
        var len3 = ret[1];
        if (ret[3]) {
            ptr3 = 0; len3 = 0;
            throw takeFromExternrefTable0(ret[2]);
        }
        deferred4_0 = ptr3;
        deferred4_1 = len3;
        return getStringFromWasm0(ptr3, len3);
    } finally {
        wasm.__wbindgen_free(deferred4_0, deferred4_1, 1);
    }
}

/**
 * [`apply_update`]: the index a consolidation's swap writes over `current`.
 * @param {string} current_json
 * @param {string} update_json
 * @returns {string}
 */
export function indexApplyUpdate(current_json, update_json) {
    let deferred4_0;
    let deferred4_1;
    try {
        let ptr0, len0, ptr1, len1;
        try {
            ptr0 = passStringToWasm0(current_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len0 = WASM_VECTOR_LEN;
            ptr1 = passStringToWasm0(update_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len1 = WASM_VECTOR_LEN;
        } catch (e) {
            if (ptr1) { wasm.__wbindgen_free(ptr1, len1 * 1, 1); }
            if (ptr0) { wasm.__wbindgen_free(ptr0, len0 * 1, 1); }
            throw e;
        }
        const ret = wasm.indexApplyUpdate(ptr0, len0, ptr1, len1);
        var ptr3 = ret[0];
        var len3 = ret[1];
        if (ret[3]) {
            ptr3 = 0; len3 = 0;
            throw takeFromExternrefTable0(ret[2]);
        }
        deferred4_0 = ptr3;
        deferred4_1 = len3;
        return getStringFromWasm0(ptr3, len3);
    } finally {
        wasm.__wbindgen_free(deferred4_0, deferred4_1, 1);
    }
}

/**
 * One consolidation (RFC 0003 section 8.1). `rows_json` is
 * `[RowKey, RowState, oldRowState | null, oldDocId | null][]`: every row
 * written (system rows included) with its flushed version and the largest
 * id stored with it. Returns `[segmentBytes, indexFileBytes | undefined,
 * json]`, `json` = `{ update: IndexUpdate, docIds: (number | null)[] }`
 * (`docIds` per input row: the id its versions carry after this write).
 * @param {string} schema_json
 * @param {string} index_json
 * @param {string} fingerprint
 * @param {string} rows_json
 * @param {string} segment_id
 * @param {string} index_file_id
 * @param {number} schema_version
 * @param {number | null} [block_size]
 * @returns {Array<any>}
 */
export function indexConsolidate(schema_json, index_json, fingerprint, rows_json, segment_id, index_file_id, schema_version, block_size) {
    const val7 = +schema_version;
    const val8 = +(isLikeNone(block_size) ? Number.MAX_SAFE_INTEGER : (block_size) >>> 0);
    let ptr0, len0, ptr1, len1, ptr2, len2, ptr3, len3, ptr4, len4, ptr5, len5;
    try {
        ptr0 = passStringToWasm0(schema_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
        len0 = WASM_VECTOR_LEN;
        ptr1 = passStringToWasm0(index_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
        len1 = WASM_VECTOR_LEN;
        ptr2 = passStringToWasm0(fingerprint, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
        len2 = WASM_VECTOR_LEN;
        ptr3 = passStringToWasm0(rows_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
        len3 = WASM_VECTOR_LEN;
        ptr4 = passStringToWasm0(segment_id, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
        len4 = WASM_VECTOR_LEN;
        ptr5 = passStringToWasm0(index_file_id, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
        len5 = WASM_VECTOR_LEN;
    } catch (e) {
        if (ptr5) { wasm.__wbindgen_free(ptr5, len5 * 1, 1); }
        if (ptr4) { wasm.__wbindgen_free(ptr4, len4 * 1, 1); }
        if (ptr3) { wasm.__wbindgen_free(ptr3, len3 * 1, 1); }
        if (ptr2) { wasm.__wbindgen_free(ptr2, len2 * 1, 1); }
        if (ptr1) { wasm.__wbindgen_free(ptr1, len1 * 1, 1); }
        if (ptr0) { wasm.__wbindgen_free(ptr0, len0 * 1, 1); }
        throw e;
    }
    const ret = wasm.indexConsolidate(ptr0, len0, ptr1, len1, ptr2, len2, ptr3, len3, ptr4, len4, ptr5, len5, val7, val8);
    if (ret[2]) {
        throw takeFromExternrefTable0(ret[1]);
    }
    return takeFromExternrefTable0(ret[0]);
}

/**
 * [`executor_manifest`]: the engine manifest `WasmIndexExecution` and
 * `checkIndexInvariants` read. `segments_json` is every row segment
 * (`SegmentMeta[]`), `levels_json` the object `index.levels` names (or
 * `null`).
 * @param {string} segments_json
 * @param {string} index_json
 * @param {string} levels_json
 * @param {number} flushed_seq
 * @param {number} schema_version
 * @returns {string}
 */
export function indexExecutorManifest(segments_json, index_json, levels_json, flushed_seq, schema_version) {
    let deferred7_0;
    let deferred7_1;
    try {
        const val4 = +flushed_seq;
        const val5 = +schema_version;
        let ptr0, len0, ptr1, len1, ptr2, len2;
        try {
            ptr0 = passStringToWasm0(segments_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len0 = WASM_VECTOR_LEN;
            ptr1 = passStringToWasm0(index_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len1 = WASM_VECTOR_LEN;
            ptr2 = passStringToWasm0(levels_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len2 = WASM_VECTOR_LEN;
        } catch (e) {
            if (ptr2) { wasm.__wbindgen_free(ptr2, len2 * 1, 1); }
            if (ptr1) { wasm.__wbindgen_free(ptr1, len1 * 1, 1); }
            if (ptr0) { wasm.__wbindgen_free(ptr0, len0 * 1, 1); }
            throw e;
        }
        const ret = wasm.indexExecutorManifest(ptr0, len0, ptr1, len1, ptr2, len2, val4, val5);
        var ptr6 = ret[0];
        var len6 = ret[1];
        if (ret[3]) {
            ptr6 = 0; len6 = 0;
            throw takeFromExternrefTable0(ret[2]);
        }
        deferred7_0 = ptr6;
        deferred7_1 = len6;
        return getStringFromWasm0(ptr6, len6);
    } finally {
        wasm.__wbindgen_free(deferred7_0, deferred7_1, 1);
    }
}

/**
 * [`index_job_due`]: whether a step is due, from `manifest.json` alone.
 * @param {string} index_json
 * @param {string} options_json
 * @returns {boolean}
 */
export function indexJobDue(index_json, options_json) {
    let ptr0, len0, ptr1, len1;
    try {
        ptr0 = passStringToWasm0(index_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
        len0 = WASM_VECTOR_LEN;
        ptr1 = passStringToWasm0(options_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
        len1 = WASM_VECTOR_LEN;
    } catch (e) {
        if (ptr1) { wasm.__wbindgen_free(ptr1, len1 * 1, 1); }
        if (ptr0) { wasm.__wbindgen_free(ptr0, len0 * 1, 1); }
        throw e;
    }
    const ret = wasm.indexJobDue(ptr0, len0, ptr1, len1);
    if (ret[2]) {
        throw takeFromExternrefTable0(ret[1]);
    }
    return ret[0] !== 0;
}

/**
 * [`job_merge_spec`]: the merge spec of a job over the index's runs.
 * @param {string} job_json
 * @param {string} index_json
 * @param {string} levels_json
 * @param {string} schema_json
 * @param {string} id_prefix
 * @param {number} max_file_bytes
 * @param {number | null} [read_ahead_bytes]
 * @returns {string}
 */
export function indexJobMergeSpec(job_json, index_json, levels_json, schema_json, id_prefix, max_file_bytes, read_ahead_bytes) {
    let deferred9_0;
    let deferred9_1;
    try {
        const val6 = +max_file_bytes;
        const val7 = +(isLikeNone(read_ahead_bytes) ? 0 : read_ahead_bytes);
        let ptr0, len0, ptr1, len1, ptr2, len2, ptr3, len3, ptr4, len4;
        try {
            ptr0 = passStringToWasm0(job_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len0 = WASM_VECTOR_LEN;
            ptr1 = passStringToWasm0(index_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len1 = WASM_VECTOR_LEN;
            ptr2 = passStringToWasm0(levels_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len2 = WASM_VECTOR_LEN;
            ptr3 = passStringToWasm0(schema_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len3 = WASM_VECTOR_LEN;
            ptr4 = passStringToWasm0(id_prefix, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len4 = WASM_VECTOR_LEN;
        } catch (e) {
            if (ptr4) { wasm.__wbindgen_free(ptr4, len4 * 1, 1); }
            if (ptr3) { wasm.__wbindgen_free(ptr3, len3 * 1, 1); }
            if (ptr2) { wasm.__wbindgen_free(ptr2, len2 * 1, 1); }
            if (ptr1) { wasm.__wbindgen_free(ptr1, len1 * 1, 1); }
            if (ptr0) { wasm.__wbindgen_free(ptr0, len0 * 1, 1); }
            throw e;
        }
        const ret = wasm.indexJobMergeSpec(ptr0, len0, ptr1, len1, ptr2, len2, ptr3, len3, ptr4, len4, val6, !isLikeNone(read_ahead_bytes), val7);
        var ptr8 = ret[0];
        var len8 = ret[1];
        if (ret[3]) {
            ptr8 = 0; len8 = 0;
            throw takeFromExternrefTable0(ret[2]);
        }
        deferred9_0 = ptr8;
        deferred9_1 = len8;
        return getStringFromWasm0(ptr8, len8);
    } finally {
        wasm.__wbindgen_free(deferred9_0, deferred9_1, 1);
    }
}

/**
 * [`pick_index_job`]: JSON `RunJob` or `null`. `levels_json` is the object
 * `index.levels` names, or `null`.
 * @param {string} index_json
 * @param {string} levels_json
 * @param {string} options_json
 * @returns {string}
 */
export function indexPickJob(index_json, levels_json, options_json) {
    let deferred5_0;
    let deferred5_1;
    try {
        let ptr0, len0, ptr1, len1, ptr2, len2;
        try {
            ptr0 = passStringToWasm0(index_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len0 = WASM_VECTOR_LEN;
            ptr1 = passStringToWasm0(levels_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len1 = WASM_VECTOR_LEN;
            ptr2 = passStringToWasm0(options_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len2 = WASM_VECTOR_LEN;
        } catch (e) {
            if (ptr2) { wasm.__wbindgen_free(ptr2, len2 * 1, 1); }
            if (ptr1) { wasm.__wbindgen_free(ptr1, len1 * 1, 1); }
            if (ptr0) { wasm.__wbindgen_free(ptr0, len0 * 1, 1); }
            throw e;
        }
        const ret = wasm.indexPickJob(ptr0, len0, ptr1, len1, ptr2, len2);
        var ptr4 = ret[0];
        var len4 = ret[1];
        if (ret[3]) {
            ptr4 = 0; len4 = 0;
            throw takeFromExternrefTable0(ret[2]);
        }
        deferred5_0 = ptr4;
        deferred5_1 = len4;
        return getStringFromWasm0(ptr4, len4);
    } finally {
        wasm.__wbindgen_free(deferred5_0, deferred5_1, 1);
    }
}

/**
 * [`rebase_index`]: JSON `ServerIndex`, or `null` when `current` changed
 * other than by gaining runs from consolidation (the job must be aborted).
 * `runs_json` is the `runs` of `indexAfterJob` / `indexAfterReindex`,
 * `replaced_json` the ids of the runs the step read as inputs.
 * `reindex_json` (`{ stats, nextDocId, schema }`) marks a reindex.
 * @param {string} base_json
 * @param {string} current_json
 * @param {string} runs_json
 * @param {string} replaced_json
 * @param {string | null} [new_levels]
 * @param {string | null} [reindex_json]
 * @returns {string}
 */
export function indexRebase(base_json, current_json, runs_json, replaced_json, new_levels, reindex_json) {
    let deferred8_0;
    let deferred8_1;
    try {
        let ptr0, len0, ptr1, len1, ptr2, len2, ptr3, len3, ptr4, len4, ptr5, len5;
        try {
            ptr0 = passStringToWasm0(base_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len0 = WASM_VECTOR_LEN;
            ptr1 = passStringToWasm0(current_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len1 = WASM_VECTOR_LEN;
            ptr2 = passStringToWasm0(runs_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len2 = WASM_VECTOR_LEN;
            ptr3 = passStringToWasm0(replaced_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len3 = WASM_VECTOR_LEN;
            ptr4 = isLikeNone(new_levels) ? 0 : passStringToWasm0(new_levels, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len4 = WASM_VECTOR_LEN;
            ptr5 = isLikeNone(reindex_json) ? 0 : passStringToWasm0(reindex_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len5 = WASM_VECTOR_LEN;
        } catch (e) {
            if (ptr5) { wasm.__wbindgen_free(ptr5, len5 * 1, 1); }
            if (ptr4) { wasm.__wbindgen_free(ptr4, len4 * 1, 1); }
            if (ptr3) { wasm.__wbindgen_free(ptr3, len3 * 1, 1); }
            if (ptr2) { wasm.__wbindgen_free(ptr2, len2 * 1, 1); }
            if (ptr1) { wasm.__wbindgen_free(ptr1, len1 * 1, 1); }
            if (ptr0) { wasm.__wbindgen_free(ptr0, len0 * 1, 1); }
            throw e;
        }
        const ret = wasm.indexRebase(ptr0, len0, ptr1, len1, ptr2, len2, ptr3, len3, ptr4, len4, ptr5, len5);
        var ptr7 = ret[0];
        var len7 = ret[1];
        if (ret[3]) {
            ptr7 = 0; len7 = 0;
            throw takeFromExternrefTable0(ret[2]);
        }
        deferred8_0 = ptr7;
        deferred8_1 = len7;
        return getStringFromWasm0(ptr7, len7);
    } finally {
        wasm.__wbindgen_free(deferred8_0, deferred8_1, 1);
    }
}

/**
 * The merge spec joining reindex runs (`chains_json`: `IndexFileMeta[][]`).
 * @param {string} chains_json
 * @param {string} schema_json
 * @param {string} id_prefix
 * @param {number} max_file_bytes
 * @param {number | null} [read_ahead_bytes]
 * @returns {string}
 */
export function indexRunsMergeSpec(chains_json, schema_json, id_prefix, max_file_bytes, read_ahead_bytes) {
    let deferred7_0;
    let deferred7_1;
    try {
        const val4 = +max_file_bytes;
        const val5 = +(isLikeNone(read_ahead_bytes) ? 0 : read_ahead_bytes);
        let ptr0, len0, ptr1, len1, ptr2, len2;
        try {
            ptr0 = passStringToWasm0(chains_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len0 = WASM_VECTOR_LEN;
            ptr1 = passStringToWasm0(schema_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len1 = WASM_VECTOR_LEN;
            ptr2 = passStringToWasm0(id_prefix, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len2 = WASM_VECTOR_LEN;
        } catch (e) {
            if (ptr2) { wasm.__wbindgen_free(ptr2, len2 * 1, 1); }
            if (ptr1) { wasm.__wbindgen_free(ptr1, len1 * 1, 1); }
            if (ptr0) { wasm.__wbindgen_free(ptr0, len0 * 1, 1); }
            throw e;
        }
        const ret = wasm.indexRunsMergeSpec(ptr0, len0, ptr1, len1, ptr2, len2, val4, !isLikeNone(read_ahead_bytes), val5);
        var ptr6 = ret[0];
        var len6 = ret[1];
        if (ret[3]) {
            ptr6 = 0; len6 = 0;
            throw takeFromExternrefTable0(ret[2]);
        }
        deferred7_0 = ptr6;
        deferred7_1 = len6;
        return getStringFromWasm0(ptr6, len6);
    } finally {
        wasm.__wbindgen_free(deferred7_0, deferred7_1, 1);
    }
}

/**
 * [`schema_fingerprint`]: changes when indexed or full-text fields,
 * declared indexes, analyzers or the schema version change.
 * @param {string} schema_json
 * @param {number} schema_version
 * @returns {string}
 */
export function indexSchemaFingerprint(schema_json, schema_version) {
    let deferred4_0;
    let deferred4_1;
    try {
        const val2 = +schema_version;
        const ptr0 = passStringToWasm0(schema_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
        const len0 = WASM_VECTOR_LEN;
        const ret = wasm.indexSchemaFingerprint(ptr0, len0, val2);
        var ptr3 = ret[0];
        var len3 = ret[1];
        if (ret[3]) {
            ptr3 = 0; len3 = 0;
            throw takeFromExternrefTable0(ret[2]);
        }
        deferred4_0 = ptr3;
        deferred4_1 = len3;
        return getStringFromWasm0(ptr3, len3);
    } finally {
        wasm.__wbindgen_free(deferred4_0, deferred4_1, 1);
    }
}

/**
 * Merge full-state `SBW1` updates of a built-in CRDT codec (`pn_counter`,
 * `lww_set`, `fractional_order`) into one compacted state, byte-identical to
 * the TS codec's `mergeUpdates`.
 * @param {string} codec_name
 * @param {Uint8Array[]} updates
 * @returns {Uint8Array}
 */
export function mergeBuiltinCrdt(codec_name, updates) {
    let ptr0, len0, ptr1, len1;
    try {
        ptr0 = passStringToWasm0(codec_name, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
        len0 = WASM_VECTOR_LEN;
        ptr1 = passArrayJsValueToWasm0(updates, wasm.__wbindgen_malloc);
        len1 = WASM_VECTOR_LEN;
    } catch (e) {
        if (ptr1) { wasm.__externref_drop_slice(ptr1, len1); wasm.__wbindgen_free(ptr1, len1 * 4, 4); }
        if (ptr0) { wasm.__wbindgen_free(ptr0, len0 * 1, 1); }
        throw e;
    }
    const ret = wasm.mergeBuiltinCrdt(ptr0, len0, ptr1, len1);
    if (ret[2]) {
        throw takeFromExternrefTable0(ret[1]);
    }
    return takeFromExternrefTable0(ret[0]);
}

/**
 * Join two row states in the row codec (`RowState::merge_from`: commutative,
 * associative, idempotent). The server merges the versions of a row that
 * several segments, runs or partitions hold with it.
 * @param {Uint8Array | number[]} a
 * @param {Uint8Array | number[]} b
 * @returns {Uint8Array}
 */
export function mergeRowStates(a, b) {
    let ptr0, len0, ptr1, len1;
    try {
        ptr0 = passArray8ToWasm0(a, wasm.__wbindgen_malloc);
        len0 = WASM_VECTOR_LEN;
        ptr1 = passArray8ToWasm0(b, wasm.__wbindgen_malloc);
        len1 = WASM_VECTOR_LEN;
    } catch (e) {
        if (ptr1) { wasm.__wbindgen_free(ptr1, len1 * 1, 1); }
        if (ptr0) { wasm.__wbindgen_free(ptr0, len0 * 1, 1); }
        throw e;
    }
    const ret = wasm.mergeRowStates(ptr0, len0, ptr1, len1);
    if (ret[2]) {
        throw takeFromExternrefTable0(ret[1]);
    }
    return takeFromExternrefTable0(ret[0]);
}

/**
 * Stateless helper: upgrade a single offline `MutationOp` via declarative `MigrationIR[]`.
 * @param {string} op_json
 * @param {number} from_version
 * @param {number} to_version
 * @param {string} migrations_json
 * @returns {string}
 */
export function migratePendingOpJson(op_json, from_version, to_version, migrations_json) {
    let deferred6_0;
    let deferred6_1;
    try {
        const val3 = +from_version;
        const val4 = +to_version;
        let ptr0, len0, ptr1, len1;
        try {
            ptr0 = passStringToWasm0(op_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len0 = WASM_VECTOR_LEN;
            ptr1 = passStringToWasm0(migrations_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            len1 = WASM_VECTOR_LEN;
        } catch (e) {
            if (ptr1) { wasm.__wbindgen_free(ptr1, len1 * 1, 1); }
            if (ptr0) { wasm.__wbindgen_free(ptr0, len0 * 1, 1); }
            throw e;
        }
        const ret = wasm.migratePendingOpJson(ptr0, len0, val3, val4, ptr1, len1);
        var ptr5 = ret[0];
        var len5 = ret[1];
        if (ret[3]) {
            ptr5 = 0; len5 = 0;
            throw takeFromExternrefTable0(ret[2]);
        }
        deferred6_0 = ptr5;
        deferred6_1 = len5;
        return getStringFromWasm0(ptr5, len5);
    } finally {
        wasm.__wbindgen_free(deferred6_0, deferred6_1, 1);
    }
}

/**
 * Stateless helper: run declarative `MigrationIR[]` steps over a rows frame
 * (`encode_rows`), returning the frame of the rows they keep, in order. The
 * only interpreter of declarative migrations (`MigrationRegistry` in
 * TypeScript calls it, RFC 0004 section 10.10).
 * @param {Uint8Array | number[]} rows
 * @param {number} from_version
 * @param {number} to_version
 * @param {string} migrations_json
 * @returns {Uint8Array}
 */
export function migrateRowsFrame(rows, from_version, to_version, migrations_json) {
    const val3 = +from_version;
    const val4 = +to_version;
    let ptr0, len0, ptr1, len1;
    try {
        ptr0 = passArray8ToWasm0(rows, wasm.__wbindgen_malloc);
        len0 = WASM_VECTOR_LEN;
        ptr1 = passStringToWasm0(migrations_json, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
        len1 = WASM_VECTOR_LEN;
    } catch (e) {
        if (ptr1) { wasm.__wbindgen_free(ptr1, len1 * 1, 1); }
        if (ptr0) { wasm.__wbindgen_free(ptr0, len0 * 1, 1); }
        throw e;
    }
    const ret = wasm.migrateRowsFrame(ptr0, len0, val3, val4, ptr1, len1);
    if (ret[3]) {
        throw takeFromExternrefTable0(ret[2]);
    }
    var v5 = getArrayU8FromWasm0(ret[0], ret[1]).slice();
    wasm.__wbindgen_free(ret[0], ret[1] * 1, 1);
    return v5;
}

/**
 * Stateless helper: decode all rows from a complete segment blob as
 * `[RowKey, RowState, docId | null][]`.
 * @param {Uint8Array | number[]} segment_bytes
 * @returns {string}
 */
export function readAllSegmentRows(segment_bytes) {
    let deferred3_0;
    let deferred3_1;
    try {
        const ptr0 = passArray8ToWasm0(segment_bytes, wasm.__wbindgen_malloc);
        const len0 = WASM_VECTOR_LEN;
        const ret = wasm.readAllSegmentRows(ptr0, len0);
        var ptr2 = ret[0];
        var len2 = ret[1];
        if (ret[3]) {
            ptr2 = 0; len2 = 0;
            throw takeFromExternrefTable0(ret[2]);
        }
        deferred3_0 = ptr2;
        deferred3_1 = len2;
        return getStringFromWasm0(ptr2, len2);
    } finally {
        wasm.__wbindgen_free(deferred3_0, deferred3_1, 1);
    }
}

/**
 * 30-bit FNV-1a subscription hash matching Linear's compact subscription key.
 * @param {string} model
 * @param {string} index_name
 * @param {string} key_value
 * @returns {number}
 */
export function subscription_hash(model, index_name, key_value) {
    let ptr0, len0, ptr1, len1, ptr2, len2;
    try {
        ptr0 = passStringToWasm0(model, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
        len0 = WASM_VECTOR_LEN;
        ptr1 = passStringToWasm0(index_name, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
        len1 = WASM_VECTOR_LEN;
        ptr2 = passStringToWasm0(key_value, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
        len2 = WASM_VECTOR_LEN;
    } catch (e) {
        if (ptr2) { wasm.__wbindgen_free(ptr2, len2 * 1, 1); }
        if (ptr1) { wasm.__wbindgen_free(ptr1, len1 * 1, 1); }
        if (ptr0) { wasm.__wbindgen_free(ptr0, len0 * 1, 1); }
        throw e;
    }
    const ret = wasm.subscription_hash(ptr0, len0, ptr1, len1, ptr2, len2);
    return ret >>> 0;
}

/**
 * Lowercased, deduplicated, sorted full-text tokens (JSON string array),
 * identical to the tokens indexed for `fullText` fields.
 * @param {string} text
 * @returns {string}
 */
export function tokenizeFullText(text) {
    let deferred3_0;
    let deferred3_1;
    try {
        const ptr0 = passStringToWasm0(text, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
        const len0 = WASM_VECTOR_LEN;
        const ret = wasm.tokenizeFullText(ptr0, len0);
        var ptr2 = ret[0];
        var len2 = ret[1];
        if (ret[3]) {
            ptr2 = 0; len2 = 0;
            throw takeFromExternrefTable0(ret[2]);
        }
        deferred3_0 = ptr2;
        deferred3_1 = len2;
        return getStringFromWasm0(ptr2, len2);
    } finally {
        wasm.__wbindgen_free(deferred3_0, deferred3_1, 1);
    }
}
function __wbg_get_imports() {
    const import0 = {
        __proto__: null,
        __wbg___wbindgen_debug_string_f249a2a76caa9a55: function(arg0, arg1) {
            const ret = debugString(arg1);
            const ptr1 = passStringToWasm0(ret, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            const len1 = WASM_VECTOR_LEN;
            getDataViewMemory0().setInt32((arg0 >>> 0) + 4 * 1, len1, true);
            getDataViewMemory0().setInt32((arg0 >>> 0) + 4 * 0, ptr1, true);
        },
        __wbg___wbindgen_is_function_741ff2bb612836f5: function(arg0) {
            const ret = typeof(arg0) === 'function';
            return ret;
        },
        __wbg___wbindgen_is_object_8b968c3ab8e96595: function(arg0) {
            const val = arg0;
            const ret = typeof(val) === 'object' && val !== null;
            return ret;
        },
        __wbg___wbindgen_is_undefined_be5b34249ff1fc15: function(arg0) {
            const ret = arg0 === undefined;
            return ret;
        },
        __wbg___wbindgen_number_get_934b640d0889af78: function(arg0, arg1) {
            const obj = arg1;
            const ret = typeof(obj) === 'number' ? obj : undefined;
            getDataViewMemory0().setFloat64((arg0 >>> 0) + 8 * 1, isLikeNone(ret) ? 0 : ret, true);
            getDataViewMemory0().setInt32((arg0 >>> 0) + 4 * 0, !isLikeNone(ret), true);
        },
        __wbg___wbindgen_string_get_7ce8eee7fd327545: function(arg0, arg1) {
            const obj = arg1;
            const ret = typeof(obj) === 'string' ? obj : undefined;
            var ptr1 = isLikeNone(ret) ? 0 : passStringToWasm0(ret, wasm.__wbindgen_malloc, wasm.__wbindgen_realloc);
            var len1 = WASM_VECTOR_LEN;
            getDataViewMemory0().setInt32((arg0 >>> 0) + 4 * 1, len1, true);
            getDataViewMemory0().setInt32((arg0 >>> 0) + 4 * 0, ptr1, true);
        },
        __wbg___wbindgen_throw_4c88d8bf264fd984: function(arg0, arg1) {
            throw new Error(getStringFromWasm0(arg0, arg1));
        },
        __wbg_apply_bfe2b07b146427e2: function() { return handleError(function (arg0, arg1, arg2) {
            const ret = arg0.apply(arg1, arg2);
            return ret;
        }, arguments); },
        __wbg_call_40b008ba32f73991: function() { return handleError(function (arg0, arg1) {
            const ret = arg0.call(arg1);
            return ret;
        }, arguments); },
        __wbg_delete_611d12a81cb1d9e7: function(arg0, arg1) {
            const ret = arg0.delete(arg1);
            return ret;
        },
        __wbg_done_57e08d0be6e30c02: function(arg0) {
            const ret = arg0.done;
            return ret;
        },
        __wbg_get_2080c49015e35254: function() { return handleError(function (arg0, arg1) {
            const ret = Reflect.get(arg0, arg1);
            return ret;
        }, arguments); },
        __wbg_get_57b93e4469e51558: function(arg0, arg1) {
            const ret = arg0.get(arg1);
            return ret;
        },
        __wbg_get_d7176cfb76d71114: function(arg0, arg1) {
            const ret = arg0[arg1 >>> 0];
            return ret;
        },
        __wbg_instanceof_Uint8Array_d7aeb0dcb3108fea: function(arg0) {
            let result;
            try {
                result = arg0 instanceof Uint8Array;
            } catch (_) {
                result = false;
            }
            const ret = result;
            return ret;
        },
        __wbg_keys_5d87df9d239310ce: function(arg0) {
            const ret = arg0.keys();
            return ret;
        },
        __wbg_length_186163212ffe79c3: function(arg0) {
            const ret = arg0.length;
            return ret;
        },
        __wbg_length_b03a0fabb109b1e9: function(arg0) {
            const ret = arg0.length;
            return ret;
        },
        __wbg_new_13de428334042d26: function(arg0) {
            const ret = new Uint8Array(arg0);
            return ret;
        },
        __wbg_new_37eb45aaf5eeb820: function() {
            const ret = new Array();
            return ret;
        },
        __wbg_new_7075786089b89c5e: function() {
            const ret = new Map();
            return ret;
        },
        __wbg_new_from_slice_b8daf545a41c6aa0: function(arg0, arg1) {
            const ret = new Uint8Array(getArrayU8FromWasm0(arg0, arg1));
            return ret;
        },
        __wbg_next_af5ac6a08bb0a717: function() { return handleError(function (arg0) {
            const ret = arg0.next();
            return ret;
        }, arguments); },
        __wbg_now_463ac581d2fc7ea3: function() {
            const ret = Date.now();
            return ret;
        },
        __wbg_of_41bbc931cc6fa107: function(arg0, arg1, arg2, arg3) {
            const ret = Array.of(arg0, arg1, arg2, arg3);
            return ret;
        },
        __wbg_prototypesetcall_13162965d1fe7aa3: function(arg0, arg1, arg2) {
            Uint8Array.prototype.set.call(getArrayU8FromWasm0(arg0, arg1), arg2);
        },
        __wbg_push_c9f4893fc209f768: function(arg0, arg1) {
            const ret = arg0.push(arg1);
            return ret;
        },
        __wbg_set_8282f7e0d2d01336: function(arg0, arg1, arg2) {
            const ret = arg0.set(arg1, arg2);
            return ret;
        },
        __wbg_static_accessor_GLOBAL_THIS_003ee833af9699fc: function() {
            const ret = typeof globalThis === 'undefined' ? undefined : globalThis;
            return isLikeNone(ret) ? 0 : addToExternrefTable0(ret);
        },
        __wbg_static_accessor_GLOBAL_e4293fb22cbe77da: function() {
            const ret = typeof global === 'undefined' ? undefined : global;
            return isLikeNone(ret) ? 0 : addToExternrefTable0(ret);
        },
        __wbg_static_accessor_SELF_53bb20457401453d: function() {
            const ret = typeof self === 'undefined' ? undefined : self;
            return isLikeNone(ret) ? 0 : addToExternrefTable0(ret);
        },
        __wbg_static_accessor_WINDOW_b5e0810bfecb7feb: function() {
            const ret = typeof window === 'undefined' ? undefined : window;
            return isLikeNone(ret) ? 0 : addToExternrefTable0(ret);
        },
        __wbg_subarray_58f388a9247ac0bb: function(arg0, arg1, arg2) {
            const ret = arg0.subarray(arg1 >>> 0, arg2 >>> 0);
            return ret;
        },
        __wbg_value_e0f328965e184931: function(arg0) {
            const ret = arg0.value;
            return ret;
        },
        __wbindgen_generic_0000000000000001: function(arg0, arg1) {
            // Cast intrinsic for `Ref(String) -> Externref`.
            const ret = getStringFromWasm0(arg0, arg1);
            return ret;
        },
        __wbindgen_init_externref_table: function() {
            const table = wasm.__wbindgen_externrefs;
            table.set(0, undefined);
            table.set(1024, undefined);
            table.set(1025, null);
            table.set(1026, true);
            table.set(1027, false);
        },
    };
    return {
        __proto__: null,
        "./syncbase_wasm_bg.js": import0,
    };
}

const WasmEngineFinalization = (typeof FinalizationRegistry === 'undefined')
    ? { register: () => {}, unregister: () => {} }
    : new FinalizationRegistry(ptr => wasm.__wbg_wasmengine_free(ptr, 1));
const WasmExecutorManifestFinalization = (typeof FinalizationRegistry === 'undefined')
    ? { register: () => {}, unregister: () => {} }
    : new FinalizationRegistry(ptr => wasm.__wbg_wasmexecutormanifest_free(ptr, 1));
const WasmFooterCacheFinalization = (typeof FinalizationRegistry === 'undefined')
    ? { register: () => {}, unregister: () => {} }
    : new FinalizationRegistry(ptr => wasm.__wbg_wasmfootercache_free(ptr, 1));
const WasmIndexExecutionFinalization = (typeof FinalizationRegistry === 'undefined')
    ? { register: () => {}, unregister: () => {} }
    : new FinalizationRegistry(ptr => wasm.__wbg_wasmindexexecution_free(ptr, 1));
const WasmIndexMergeFinalization = (typeof FinalizationRegistry === 'undefined')
    ? { register: () => {}, unregister: () => {} }
    : new FinalizationRegistry(ptr => wasm.__wbg_wasmindexmerge_free(ptr, 1));
const WasmIndexRunBuilderFinalization = (typeof FinalizationRegistry === 'undefined')
    ? { register: () => {}, unregister: () => {} }
    : new FinalizationRegistry(ptr => wasm.__wbg_wasmindexrunbuilder_free(ptr, 1));
const WasmReadCachesFinalization = (typeof FinalizationRegistry === 'undefined')
    ? { register: () => {}, unregister: () => {} }
    : new FinalizationRegistry(ptr => wasm.__wbg_wasmreadcaches_free(ptr, 1));
const WasmRowMergeFinalization = (typeof FinalizationRegistry === 'undefined')
    ? { register: () => {}, unregister: () => {} }
    : new FinalizationRegistry(ptr => wasm.__wbg_wasmrowmerge_free(ptr, 1));
const WasmTailFinalization = (typeof FinalizationRegistry === 'undefined')
    ? { register: () => {}, unregister: () => {} }
    : new FinalizationRegistry(ptr => wasm.__wbg_wasmtail_free(ptr, 1));

function addToExternrefTable0(obj) {
    const idx = wasm.__externref_table_alloc();
    wasm.__wbindgen_externrefs.set(idx, obj);
    return idx;
}

function _assertClass(instance, klass) {
    if (!(instance instanceof klass)) {
        throw new Error(`expected instance of ${klass.name}`);
    }
}

function debugString(val) {
    switch (typeof val) {
        // primitive types
        case 'number':
        case 'boolean':
        case 'undefined':
        return `${val}`;
        case 'string':
        return JSON.stringify(val);
        case 'bigint':
        return `${val}n`;
        case 'symbol':
        return val.description !== undefined
            ? `Symbol(${val.description})`
            : 'Symbol';
        case 'function':
        return typeof val.name === 'string' && val.name !== ''
            ? `Function(${val.name})`
            : 'Function';
        case 'object': {
            if (val === null) {
                return 'null';
            }
            // objects
            if (Array.isArray(val)) {
                return '[' + Array.from(val, debugString).join(', ') + ']';
            }
            // errors
            if (val instanceof Error) {
                return `${val.name}: ${val.message}\n${val.stack}`;
            }

            const toStringOutput = toString.call(val);
            // Test for built-in
            const className = /\[object ([^\]]+)\]/.exec(toStringOutput)?.[1];

            // Failed to match the standard '[object ClassName]'
            if (className === undefined) {
                return toStringOutput;
            }
            if (className === 'Object') {
                // we're a user defined class or Object
                // JSON.stringify avoids problems with cycles, and is generally much
                // easier than looping through ownProperties of `val`.
                try {
                    return 'Object(' + JSON.stringify(val) + ')';
                } catch (_) {
                    return 'Object';
                }
            }
            // TODO we could test for more things here, like `Set`s and `Map`s.
            return className;
        }
        // Per MDN: 'This list of values is exhaustive.'
        // https://developer.mozilla.org/en-US/docs/Web/JavaScript/Reference/Operators/typeof#description
    }
}

function getArrayU8FromWasm0(ptr, len) {
    ptr = ptr >>> 0;
    return getUint8ArrayMemory0().subarray(ptr / 1, ptr / 1 + len);
}

let cachedDataViewMemory0 = null;
function getDataViewMemory0() {
    if (cachedDataViewMemory0 === null || cachedDataViewMemory0.buffer.detached === true || (cachedDataViewMemory0.buffer.detached === undefined && cachedDataViewMemory0.buffer !== wasm.memory.buffer)) {
        cachedDataViewMemory0 = new DataView(wasm.memory.buffer);
    }
    return cachedDataViewMemory0;
}

function getStringFromWasm0(ptr, len) {
    ptr = ptr >>> 0;
    return decodeText(getUint8ArrayMemory0().subarray(ptr, ptr + len));
}

let cachedUint32ArrayMemory0 = null;
function getUint32ArrayMemory0() {
    if (cachedUint32ArrayMemory0 === null || cachedUint32ArrayMemory0.byteLength === 0) {
        cachedUint32ArrayMemory0 = new Uint32Array(wasm.memory.buffer);
    }
    return cachedUint32ArrayMemory0;
}

let cachedUint8ArrayMemory0 = null;
function getUint8ArrayMemory0() {
    if (cachedUint8ArrayMemory0 === null || cachedUint8ArrayMemory0.byteLength === 0) {
        cachedUint8ArrayMemory0 = new Uint8Array(wasm.memory.buffer);
    }
    return cachedUint8ArrayMemory0;
}

function handleError(f, args) {
    try {
        return f.apply(this, args);
    } catch (e) {
        const idx = addToExternrefTable0(e);
        wasm.__wbindgen_exn_store(idx);
    }
}

function isLikeNone(x) {
    return x === undefined || x === null;
}

function passArray32ToWasm0(arg, malloc) {
    const ptr = malloc(arg.length * 4, 4) >>> 0;
    getUint32ArrayMemory0().set(arg, ptr / 4);
    WASM_VECTOR_LEN = arg.length;
    return ptr;
}

function passArray8ToWasm0(arg, malloc) {
    const ptr = malloc(arg.length * 1, 1) >>> 0;
    getUint8ArrayMemory0().set(arg, ptr / 1);
    WASM_VECTOR_LEN = arg.length;
    return ptr;
}

function passArrayJsValueToWasm0(array, malloc) {
    const ptr = malloc(array.length * 4, 4) >>> 0;
    for (let i = 0; i < array.length; i++) {
        const add = addToExternrefTable0(array[i]);
        getDataViewMemory0().setUint32(ptr + 4 * i, add, true);
    }
    WASM_VECTOR_LEN = array.length;
    return ptr;
}

function passStringToWasm0(arg, malloc, realloc) {
    if (realloc === undefined) {
        const buf = cachedTextEncoder.encode(arg);
        const ptr = malloc(buf.length, 1) >>> 0;
        getUint8ArrayMemory0().subarray(ptr, ptr + buf.length).set(buf);
        WASM_VECTOR_LEN = buf.length;
        return ptr;
    }

    let len = arg.length;
    let ptr = malloc(len, 1) >>> 0;

    const mem = getUint8ArrayMemory0();

    let offset = 0;

    for (; offset < len; offset++) {
        const code = arg.charCodeAt(offset);
        if (code > 0x7F) break;
        mem[ptr + offset] = code;
    }
    if (offset !== len) {
        if (offset !== 0) {
            arg = arg.slice(offset);
        }
        ptr = realloc(ptr, len, len = offset + arg.length * 3, 1) >>> 0;
        const view = getUint8ArrayMemory0().subarray(ptr + offset, ptr + len);
        const ret = cachedTextEncoder.encodeInto(arg, view);

        offset += ret.written;
        ptr = realloc(ptr, len, offset, 1) >>> 0;
    }

    WASM_VECTOR_LEN = offset;
    return ptr;
}

function takeFromExternrefTable0(idx) {
    const value = wasm.__wbindgen_externrefs.get(idx);
    wasm.__externref_table_dealloc(idx);
    return value;
}

let cachedTextDecoder = new TextDecoder('utf-8', { ignoreBOM: true });
cachedTextDecoder.decode();
const MAX_SAFARI_DECODE_BYTES = 2146435072;
let numBytesDecoded = 0;
function decodeText(bytes) {
    numBytesDecoded += bytes.length;
    if (numBytesDecoded >= MAX_SAFARI_DECODE_BYTES) {
        cachedTextDecoder = new TextDecoder('utf-8', { ignoreBOM: true });
        cachedTextDecoder.decode();
        numBytesDecoded = bytes.length;
    }
    return cachedTextDecoder.decode(bytes);
}

const cachedTextEncoder = new TextEncoder();

if (!('encodeInto' in cachedTextEncoder)) {
    cachedTextEncoder.encodeInto = function (arg, view) {
        const buf = cachedTextEncoder.encode(arg);
        view.set(buf);
        return {
            read: arg.length,
            written: buf.length
        };
    };
}

let WASM_VECTOR_LEN = 0;

let wasmModule, wasmInstance, wasm;
function __wbg_finalize_init(instance, module) {
    wasmInstance = instance;
    wasm = instance.exports;
    wasmModule = module;
    cachedDataViewMemory0 = null;
    cachedUint32ArrayMemory0 = null;
    cachedUint8ArrayMemory0 = null;
    wasm.__wbindgen_start();
    return wasm;
}

async function __wbg_load(module, imports) {
    if (typeof Response === 'function' && module instanceof Response) {
        if (!module.ok) {
            throw new Error(`failed to fetch Wasm: ${module.status} ${module.statusText} fetching '${module.url}'`);
        }

        if (typeof WebAssembly.instantiateStreaming === 'function') {
            try {
                return await WebAssembly.instantiateStreaming(module, imports);
            } catch (e) {
                const validResponse = expectedResponseType(module.type);

                if (validResponse && module.headers.get('Content-Type') !== 'application/wasm') {
                    console.warn("`WebAssembly.instantiateStreaming` failed because your server does not serve Wasm with `application/wasm` MIME type. Falling back to `WebAssembly.instantiate` which is slower. Original error:\n", e);

                } else { throw e; }
            }
        }

        const bytes = await module.arrayBuffer();
        return await WebAssembly.instantiate(bytes, imports);
    } else {
        const instance = await WebAssembly.instantiate(module, imports);

        if (instance instanceof WebAssembly.Instance) {
            return { instance, module };
        } else {
            return instance;
        }
    }

    function expectedResponseType(type) {
        switch (type) {
            case 'basic': case 'cors': case 'default': return true;
        }
        return false;
    }
}

function initSync(module) {
    if (wasm !== undefined) return wasm;


    if (module !== undefined) {
        if (Object.getPrototypeOf(module) === Object.prototype) {
            ({module} = module)
        } else {
            console.warn('using deprecated parameters for `initSync()`; pass a single object instead')
        }
    }

    const imports = __wbg_get_imports();
    if (!(module instanceof WebAssembly.Module)) {
        module = new WebAssembly.Module(module);
    }
    const instance = new WebAssembly.Instance(module, imports);
    return __wbg_finalize_init(instance, module);
}

let __wbg_init_promise;
async function __wbg_init(module_or_path) {
    if (wasm !== undefined) return wasm;
    if (__wbg_init_promise === undefined) {
        __wbg_init_promise = __wbg_init_once(module_or_path);
        __wbg_init_promise.catch(() => { __wbg_init_promise = undefined; });
    }
    return __wbg_init_promise;
}

async function __wbg_init_once(module_or_path) {

    if (module_or_path !== undefined) {
        if (Object.getPrototypeOf(module_or_path) === Object.prototype) {
            ({module_or_path} = module_or_path)
        } else {
            console.warn('using deprecated parameters for the initialization function; pass a single object instead')
        }
    }

    if (module_or_path === undefined) {
        module_or_path = new URL('syncbase_wasm_bg.wasm', import.meta.url);
    }
    const imports = __wbg_get_imports();

    if (typeof module_or_path === 'string' || (typeof Request === 'function' && module_or_path instanceof Request) || (typeof URL === 'function' && module_or_path instanceof URL)) {
        module_or_path = fetch(module_or_path);
    }

    const { instance, module } = await __wbg_load(await module_or_path, imports);

    return __wbg_finalize_init(instance, module);
}

export { initSync, __wbg_init as default };
