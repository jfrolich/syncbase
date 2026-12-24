package dev.syncbase

import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.update
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import okhttp3.HttpUrl
import okhttp3.HttpUrl.Companion.toHttpUrl
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.Response
import okhttp3.WebSocket
import okhttp3.WebSocketListener
import okio.ByteString
import okio.ByteString.Companion.toByteString
import org.json.JSONArray
import org.json.JSONObject
import uniffi.syncbase_ffi.FfiException
import uniffi.syncbase_ffi.SyncbaseNativeEngine
import uniffi.syncbase_ffi.YrsDocument
import uniffi.syncbase_ffi.clientMutationsFromEngine
import uniffi.syncbase_ffi.decodeWireJson
import uniffi.syncbase_ffi.encodeWireJson
import uniffi.syncbase_ffi.engineBatchFromServer
import uniffi.syncbase_ffi.engineRowsFromServer
import uniffi.syncbase_ffi.subscriptionHash
import java.io.Closeable
import java.io.IOException
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap
import kotlin.math.min

enum class SyncbaseConnectionState {
    DISCONNECTED,
    CONNECTING,
    CONNECTED,
    RECONNECTING,
}

data class SyncbaseClientConfig(
    val baseUrl: String,
    val schemaJson: String,
    val userId: String,
    val token: String? = null,
    val syncGroups: List<String> = emptyList(),
    val storageDir: String? = null,
    val schemaVersion: UInt = 1u,
    /** The wait before the first attempt to reconnect is twice this; it doubles up to 64 times it. */
    val reconnectBaseDelayMs: Long = 250,
)

/** A write the server refused: the replica dropped it and shows the server's value again. */
data class SyncbaseRejection(val clientEventId: String, val reason: String)

/** The server answered a sync request with an error. `426`: it needs a newer client schema. */
class SyncbaseHttpException(val status: Int, val path: String, val body: String) :
    IOException("$path failed ($status): ${body.take(300)}")

/**
 * Reactive Kotlin `StateFlow` wrapper around the Rust `yrs::Doc` FFI bridge,
 * wire-compatible with Yjs v1 clients on web and iOS.
 */
class YrsTextDocument(
    val fieldName: String = "content",
    initialUpdate: ByteArray? = null,
    var onLocalUpdate: ((ByteArray) -> Unit)? = null,
) {
    private val doc: YrsDocument = if (initialUpdate != null && initialUpdate.isNotEmpty()) {
        YrsDocument.fromUpdate(initialUpdate)
    } else {
        YrsDocument()
    }

    private val _text = MutableStateFlow(doc.getText(fieldName))
    val text: StateFlow<String> = _text.asStateFlow()

    fun setText(value: String) {
        val update = doc.setText(fieldName, value)
        _text.value = value
        onLocalUpdate?.invoke(update)
    }

    fun insert(index: UInt, chunk: String) {
        val update = doc.insertText(fieldName, index, chunk)
        _text.value = doc.getText(fieldName)
        onLocalUpdate?.invoke(update)
    }

    fun delete(index: UInt, length: UInt) {
        val update = doc.deleteText(fieldName, index, length)
        _text.value = doc.getText(fieldName)
        onLocalUpdate?.invoke(update)
    }

    fun applyRemoteUpdate(update: ByteArray) {
        doc.applyUpdate(update)
        _text.value = doc.getText(fieldName)
    }

    fun encodeStateAsUpdate(): ByteArray = doc.encodeStateAsUpdate()
    fun encodeStateVector(): ByteArray = doc.encodeStateVector()
    fun encodeDiff(remoteStateVector: ByteArray): ByteArray = doc.encodeDiff(remoteStateVector)
}

/**
 * Native Kotlin/Android Syncbase client powered by the precompiled Rust
 * `syncbase-ffi` storage engine (`SBSEG001` segments + optimistic overlay +
 * `SBW1` wire codec + `yrs`) and OkHttp WebSockets + Kotlin `StateFlow`.
 */
class SyncbaseClient(
    val config: SyncbaseClientConfig,
    private val httpClient: OkHttpClient = OkHttpClient(),
) : Closeable {
    val clientId: String = UUID.randomUUID().toString()

    private val engine: SyncbaseNativeEngine = SyncbaseNativeEngine.open(
        schemaJson = config.schemaJson,
        storageDir = config.storageDir,
    ).also {
        it.setSchemaVersion(config.schemaVersion)
    }

    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.IO)
    private val activeSubscriptions = ConcurrentHashMap.newKeySet<UInt>()

    /** Each model of the schema, and whether the bootstrap carries it whole (`instant`, the default). */
    private val models: Map<String, Boolean> = JSONObject(config.schemaJson).optJSONObject("models")?.let { all ->
        all.keys().asSequence().associateWith { all.getJSONObject(it).optString("loadStrategy", "instant") == "instant" }
    } ?: emptyMap()

    /**
     * The model hash (`subscriptionHash(model, "*", "")`) of each instant model: a subscription
     * set names them, or the server filters their events out once the set is non-empty
     * (RFC 0004 section 8.9).
     */
    private val instantModelHashes: Set<UInt> by lazy {
        models.filterValues { it }.keys.map { subscriptionHash(it, "*", "") }.toSet()
    }

    private val _connectionState = MutableStateFlow(SyncbaseConnectionState.DISCONNECTED)
    val connectionState: StateFlow<SyncbaseConnectionState> = _connectionState.asStateFlow()

    private val _headSeq = MutableStateFlow(engine.headSeq())
    val headSeq: StateFlow<ULong> = _headSeq.asStateFlow()

    private val _revision = MutableStateFlow(0L)
    val revision: StateFlow<Long> = _revision.asStateFlow()

    private val _pendingCount = MutableStateFlow(countPending())

    /** Local writes the server has not confirmed yet. */
    val pendingCount: StateFlow<Int> = _pendingCount.asStateFlow()

    private val _rejections = MutableStateFlow(emptyList<SyncbaseRejection>())

    /** Writes the server rejected, oldest first. */
    val rejections: StateFlow<List<SyncbaseRejection>> = _rejections.asStateFlow()

    private val _lastError = MutableStateFlow<String?>(null)

    /** The last sync error (cleared by the next connection). */
    val lastError: StateFlow<String?> = _lastError.asStateFlow()

    @Volatile
    private var webSocket: WebSocket? = null

    @Volatile
    private var disposed = false

    /** Held by what brings server state into the replica: bootstraps, catch-ups and frames, in order. */
    private val ingest = Mutex()

    /** The writes this connection has carried. Its lock also orders local writes and sends. */
    private val sent = mutableSetOf<String>()

    /**
     * Load the server's state (a bootstrap, or the changes since the saved replica's head), then
     * stay connected over the WebSocket. Throws if the first connection fails; one that is lost
     * later is made again until [close].
     */
    suspend fun connect() = withContext(Dispatchers.IO) {
        disposed = false
        dropSocket()
        _connectionState.value = SyncbaseConnectionState.CONNECTING
        try {
            if (engine.headSeq() == 0uL) fetchBootstrap() else catchUpDelta()
            openWebSocket()
        } catch (e: Throwable) {
            dropSocket()
            _connectionState.value = SyncbaseConnectionState.DISCONNECTED
            _lastError.value = e.toString()
            throw e
        }
    }

    override fun close() {
        disposed = true
        dropSocket()
        _connectionState.value = SyncbaseConnectionState.DISCONNECTED
    }

    private fun dropSocket() {
        val ws = webSocket
        webSocket = null
        ws?.close(1000, "client closed")
    }

    private fun countPending(): Int = JSONArray(engine.pendingMutationsJson()).length()

    /** The replica changed: observers read it again. */
    private fun changed() {
        _headSeq.value = engine.headSeq()
        _pendingCount.value = countPending()
        _revision.update { it + 1 }
    }

    // --- Local Indexed & Full-Text Queries ---

    fun getRaw(model: String, id: String): String? = engine.get(model, id)

    fun scanModelRaw(model: String): String = engine.scanModel(model)

    fun scanIndexRaw(model: String, indexName: String, keyValue: String): String =
        engine.scanIndex(model, indexName, keyValue)

    fun scanIndexRangeRaw(
        model: String,
        indexName: String,
        minKey: String? = null,
        maxKey: String? = null,
        inclusiveMin: Boolean = true,
        inclusiveMax: Boolean = true,
        limit: UInt? = null,
        descending: Boolean = false,
    ): String = engine.scanIndexRange(
        model = model,
        indexName = indexName,
        minKey = minKey,
        maxKey = maxKey,
        inclusiveMin = inclusiveMin,
        inclusiveMax = inclusiveMax,
        limit = limit,
        descending = descending,
    )

    fun searchFullTextRaw(
        model: String,
        fieldName: String,
        query: String,
        limit: UInt? = null,
    ): String = engine.searchFullText(model, fieldName, query, limit)

    // --- Declarative Queries ---
    //
    // `specJson` is a `QuerySpec`; `filterJson` an optional `SyncFilter`
    // (`null` = trusted). Results use the same JSON shapes as the web client.
    // The `*InOverlay` variants read the named fork overlay `overlay`.

    /** `QueryResult` JSON (`hits`, `hasNext`, optional `total` / `nextCursor`). */
    fun queryJson(specJson: String, filterJson: String? = null): String =
        engine.queryJson(specJson, filterJson)

    fun queryInOverlayJson(overlay: String, specJson: String, filterJson: String? = null): String =
        engine.queryInOverlayJson(overlay, specJson, filterJson)

    /** Number of rows matching `spec.filter`. */
    fun countQueryJson(specJson: String, filterJson: String? = null): ULong =
        engine.countQueryJson(specJson, filterJson)

    fun countQueryInOverlayJson(overlay: String, specJson: String, filterJson: String? = null): ULong =
        engine.countQueryInOverlayJson(overlay, specJson, filterJson)

    /** `AggregateResult` JSON for a spec with `aggregate` set. */
    fun aggregateJson(specJson: String, filterJson: String? = null): String =
        engine.aggregateJson(specJson, filterJson)

    fun aggregateInOverlayJson(overlay: String, specJson: String, filterJson: String? = null): String =
        engine.aggregateInOverlayJson(overlay, specJson, filterJson)

    /**
     * `ExplainReport` JSON plus a rendered `text`; `analyze` also executes the
     * query and reports `actual` counters.
     */
    fun explainJson(specJson: String, filterJson: String? = null, analyze: Boolean = false): String =
        engine.explainJson(specJson, filterJson, analyze)

    fun explainInOverlayJson(
        overlay: String,
        specJson: String,
        filterJson: String? = null,
        analyze: Boolean = false,
    ): String = engine.explainInOverlayJson(overlay, specJson, filterJson, analyze)

    suspend fun mutate(opJson: String): String = withContext(Dispatchers.IO) {
        val eventId = "$clientId:${UUID.randomUUID()}"
        val res = synchronized(sent) { engine.applyLocal(eventId, opJson) }
        changed()
        runCatching { flushPendingMutations() }
        res
    }

    fun flushL0(): String? = engine.flushL0()

    // Named overlays: forks / drafts sharing the confirmed base. Writes stay
    // local to the overlay (never sent to the server) until `promoteOverlay`
    // moves them into the default optimistic overlay.

    /** Create the named overlay [name]: empty, or a copy of the current optimistic edits. */
    fun createOverlay(name: String, fromOptimistic: Boolean = false) {
        engine.createOverlay(name, fromOptimistic)
        changed()
    }

    /** Names of the named overlays, sorted. */
    fun listOverlays(): List<String> = engine.listOverlays()

    /** Apply [opJson] (a `MutationOp`) to overlay [name] only. Returns `{"pending", "affected"}` JSON. */
    fun mutateInOverlay(name: String, opJson: String): String {
        val eventId = "$clientId:${UUID.randomUUID()}"
        val res = engine.applyLocalToOverlay(name, eventId, opJson)
        changed()
        return res
    }

    /**
     * Move overlay [name]'s mutations into the default optimistic overlay, remove
     * the overlay, and push them to the server. Returns `{"pending", "affected"}` JSON.
     */
    suspend fun promoteOverlay(name: String): String = withContext(Dispatchers.IO) {
        val res = synchronized(sent) { engine.promoteOverlay(name) }
        changed()
        runCatching { flushPendingMutations() }
        res
    }

    /** Drop overlay [name] and its edits. Returns whether it existed. */
    fun discardOverlay(name: String): Boolean {
        val existed = engine.discardOverlay(name)
        changed()
        return existed
    }

    fun subscribe(model: String, indexName: String, keyValue: String) {
        val hash = subscriptionHash(model, indexName, keyValue)
        if (activeSubscriptions.add(hash)) {
            connected()?.let { sendSubscriptions(it) }
        }
    }

    // --- HTTP & WebSocket Sync ---

    /** The URL of `sync/<path>` with the query parameters that every request has. */
    private fun url(path: String): HttpUrl.Builder =
        "${config.baseUrl.trimEnd('/')}/sync/$path".toHttpUrl().newBuilder()
            .addQueryParameter("schemaVersion", config.schemaVersion.toString())
            .apply {
                // Only a server with `--dev-auth` asks the client for its groups.
                if (config.syncGroups.isNotEmpty()) addQueryParameter("groups", config.syncGroups.joinToString(","))
            }

    /** GET `sync/<path>`: the answer as JSON. */
    private fun fetch(path: String, url: HttpUrl): JSONObject {
        val req = Request.Builder()
            .url(url)
            .header("Accept", SBW1_MIME)
            .header("x-syncbase-schema-version", config.schemaVersion.toString())
            .header("x-user", config.userId)
        if (config.token != null) req.header("Authorization", "Bearer ${config.token}")
        httpClient.newCall(req.build()).execute().use { resp ->
            val bytes = resp.body?.bytes() ?: ByteArray(0)
            val binary = resp.header("Content-Type").orEmpty().contains(SBW1_MIME)
            val text = if (binary) decodeWireJson(bytes) else bytes.toString(Charsets.UTF_8)
            if (!resp.isSuccessful) throw SyncbaseHttpException(resp.code, "sync/$path", text)
            return JSONObject(text)
        }
    }

    /** Load every row of the instant models. */
    suspend fun fetchBootstrap() = withContext(Dispatchers.IO) { ingest.withLock { bootstrap() } }

    private fun bootstrap() {
        val answer = fetch("bootstrap", url("bootstrap").build())
        val rows = answer.getJSONArray("rows")
        val head = answer.getLong("headSeq").toULong()
        val engineRows = engineRowsFromServer(rows.toString())
        // Local writes wait: one that came after `pending` was read would be lost.
        synchronized(sent) {
            // A replica that is too old to catch up: rows that the bootstrap does not carry were
            // deleted, or this user may not see them any more, and nothing else will say so. (Of
            // partial models it carries none.)
            val pending = JSONArray(engine.pendingMutationsJson()).objects()
            val gone = if (engine.headSeq() > 0uL) missingFrom(rows, pending) else JSONArray()
            evict(gone)
            engine.hydrateRows(engineRows, head)
            if (gone.length() > 0) {
                // The pending writes went with their rows: the server decides about them, not we.
                for (m in pending) {
                    val id = m.getString("clientEventId")
                    try {
                        engine.applyLocal(id, m.getJSONObject("op").toString())
                    } catch (e: FfiException) {
                        _rejections.update { it + SyncbaseRejection(id, e.message.orEmpty()) }
                    }
                }
            }
            // The answers to those sent before may be among what the replica skipped.
            sent.clear()
            sendPending()
        }
        changed()
    }

    /** The keys of the replica that are not among [rows], and all that [pending] writes touch. */
    private fun missingFrom(rows: JSONArray, pending: List<JSONObject>): JSONArray {
        fun key(o: JSONObject) = o.getString("model") to o.getString("id")
        val keys = mutableSetOf<Pair<String, String>>()
        for (model in models.keys) {
            val stored = JSONArray(engine.scanModel(model))
            for (i in 0 until stored.length()) keys += key(stored.getJSONArray(i).getJSONObject(0))
        }
        for (row in rows.objects()) keys -= key(row.getJSONObject("key"))
        fun visit(op: JSONObject) {
            if (op.has("model") && op.has("id")) keys += key(op)
            op.optJSONArray("ops")?.objects()?.forEach { visit(it) }
        }
        for (m in pending) visit(m.getJSONObject("op"))
        return JSONArray(keys.map { (model, id) -> JSONObject(mapOf("model" to model, "id" to id)) })
    }

    /** Fetch the changes since the replica's head, page by page. */
    suspend fun catchUpDelta() = withContext(Dispatchers.IO) { ingest.withLock { catchUp() } }

    private fun catchUp() {
        while (true) {
            val page = fetch(
                "delta",
                url("delta")
                    .addQueryParameter("lastSeq", engine.headSeq().toString())
                    .addQueryParameter("limit", "250")
                    .build(),
            )
            if (page.optBoolean("rebootstrapRequired")) return bootstrap()
            applyBatch(page)
            if (!page.optBoolean("hasMore")) return
        }
    }

    /** Apply a server batch: a `delta` frame or a `/sync/delta` page. */
    internal fun applyBatch(batch: JSONObject) {
        val late = isPast(batch)
        engineBatchFromServer(batch.toString(), engine.headSeq())?.let { engine.applyServerBatch(it) }
        // Rows that left this user's groups. After the events, which may have changed them before.
        if (!late) evict(batch.optJSONArray("evictedKeys"))
        for (r in batch.optJSONArray("rejected")?.objects().orEmpty()) {
            val refused = SyncbaseRejection(r.getString("clientEventId"), r.optString("reason"))
            _rejections.update { list -> list + refused }
        }
        changed()
    }

    /**
     * Whether a catch-up has already gone past [msg]: it brought the evictions too, and a row
     * that [msg] says is lost may have come back since.
     */
    private fun isPast(msg: JSONObject) = msg.has("headSeq") && msg.optLong("headSeq") < engine.headSeq().toLong()

    private fun evict(keys: JSONArray?) {
        if (keys != null && keys.length() > 0) engine.evictRows(keys.toString())
    }

    /**
     * Send the pending writes that this connection has not carried yet. Without a connection
     * they wait for the next one; the server acknowledges those it had already.
     */
    suspend fun flushPendingMutations() = withContext(Dispatchers.IO) { synchronized(sent) { sendPending() } }

    /** Runs with the lock of [sent] held. */
    private fun sendPending() {
        val ws = connected() ?: return
        val fresh = JSONArray(clientMutationsFromEngine(engine.pendingMutationsJson())).objects()
            .filter { it.getString("clientEventId") !in sent }
        if (fresh.isEmpty()) return
        // The server sends a connection only the events it subscribes to, its own included:
        // subscribe to a row of a partial model by id, so that the confirmation comes back.
        val ids = fresh.map { it.getJSONObject("op") }
            .filter { models[it.optString("model")] == false && it.has("id") }
            .map { subscriptionHash(it.getString("model"), "id", it.getString("id")) }
        if (activeSubscriptions.addAll(ids)) sendSubscriptions(ws)
        if (ws.send(frame("mutate", "mutations" to JSONArray(fresh)))) {
            fresh.mapTo(sent) { it.getString("clientEventId") }
        }
    }

    private fun connected(): WebSocket? =
        webSocket.takeIf { _connectionState.value == SyncbaseConnectionState.CONNECTED }

    private fun frame(type: String, vararg entries: Pair<String, Any>): ByteString =
        encodeWireJson(JSONObject(mapOf("type" to type, *entries)).toString()).toByteString()

    private fun subscriptions() = JSONArray((activeSubscriptions + instantModelHashes).sorted().map { it.toLong() })

    private fun sendSubscriptions(ws: WebSocket) {
        ws.send(frame("subscribe", "subscriptions" to subscriptions()))
    }

    /** Connect the WebSocket; returns once it is open and has the pending writes. */
    private suspend fun openWebSocket() {
        val url = url("ws")
            .addQueryParameter("clientId", clientId)
            .addQueryParameter("user", config.userId)
            .addQueryParameter("lastSeq", engine.headSeq().toString())
            .apply { if (config.token != null) addQueryParameter("token", config.token) }
            .build()
        val opened = CompletableDeferred<Unit>()
        // Done once `webSocket` is this one: its frames and its end may come sooner.
        val current = CompletableDeferred<Unit>()
        dropSocket()
        val ws = httpClient.newWebSocket(
            Request.Builder().url(url).build(),
            object : WebSocketListener() {
                override fun onOpen(webSocket: WebSocket, response: Response) {
                    // The server answers a binary hello in `SBW1` frames from then on.
                    webSocket.send(
                        frame(
                            "hello",
                            "clientId" to clientId,
                            "userId" to config.userId,
                            "syncGroups" to JSONArray(config.syncGroups),
                            "lastSeq" to engine.headSeq().toLong(),
                            "subscriptions" to subscriptions(),
                            "schemaVersion" to config.schemaVersion.toLong(),
                        ),
                    )
                    opened.complete(Unit)
                }

                // Frames wait on the reader's thread, so that they are applied in order.
                override fun onMessage(webSocket: WebSocket, bytes: ByteString) =
                    onFrame(webSocket) { decodeWireJson(bytes.toByteArray()) }

                override fun onMessage(webSocket: WebSocket, text: String) = onFrame(webSocket) { text }

                private fun onFrame(webSocket: WebSocket, text: () -> String) = runBlocking {
                    current.await()
                    ingest.withLock {
                        if (this@SyncbaseClient.webSocket !== webSocket) return@withLock
                        try {
                            receive(JSONObject(text()))
                        } catch (e: IOException) {
                            // A catch-up failed: a new connection begins with one.
                            webSocket.cancel()
                            lost(webSocket, e.toString())
                        } catch (e: Exception) {
                            _lastError.value = e.toString()
                        }
                    }
                }

                override fun onClosing(webSocket: WebSocket, code: Int, reason: String) {
                    webSocket.close(1000, null)
                    ended(webSocket, "closed by the server ($code)")
                }

                override fun onFailure(webSocket: WebSocket, t: Throwable, response: Response?) {
                    if (!opened.completeExceptionally(t)) ended(webSocket, t.toString())
                }

                private fun ended(webSocket: WebSocket, why: String) = runBlocking {
                    current.await()
                    lost(webSocket, why)
                }
            },
        )
        webSocket = ws
        current.complete(Unit)
        opened.await()
        synchronized(sent) {
            if (disposed) dropSocket()
            if (webSocket !== ws) return
            sent.clear()
            _connectionState.value = SyncbaseConnectionState.CONNECTED
            _lastError.value = null
            sendSubscriptions(ws)
        }
        flushPendingMutations()
    }

    /** Runs with [ingest] held. */
    internal fun receive(msg: JSONObject) {
        when (msg.optString("type")) {
            "delta" -> {
                val batch = msg.optJSONObject("batch") ?: return
                // The stream skipped events (`prevSeq` past our head): fetch them first.
                if (batch.optLong("prevSeq") > engine.headSeq().toLong()) catchUp()
                applyBatch(batch)
            }
            "evict" -> {
                if (isPast(msg)) return
                evict(msg.optJSONArray("keys"))
                changed()
            }
            "revoke" -> {
                val groups = msg.optJSONArray("removedGroups") ?: return
                val removed = (0 until groups.length()).map { groups.getString(it) }.toSet()
                engine.purgeUnauthorizedRows(config.syncGroups.filterNot { it in removed })
                changed()
            }
            "upgrade_required" -> {
                close()
                _lastError.value = "upgrade required: ${msg.optString("reason")}"
            }
        }
    }

    /** The connection [ws] is gone: catch up and connect again until that works. */
    private fun lost(ws: WebSocket, why: String) {
        synchronized(sent) {
            if (webSocket !== ws) return
            webSocket = null
            _connectionState.value = SyncbaseConnectionState.RECONNECTING
            _lastError.value = why
        }
        scope.launch {
            var attempt = 0
            while (true) {
                attempt = min(attempt + 1, 6)
                delay(config.reconnectBaseDelayMs shl attempt)
                // Closed, or connected again by a call of `connect`.
                if (_connectionState.value != SyncbaseConnectionState.RECONNECTING) return@launch
                try {
                    catchUpDelta()
                    openWebSocket()
                    return@launch
                } catch (e: Exception) {
                    _lastError.value = e.toString()
                    if (e is SyncbaseHttpException && e.status == 426) return@launch close()
                }
            }
        }
    }

    // With what Android's own `org.json` has, which is less than the library's.
    private fun JSONArray.objects(): List<JSONObject> = (0 until length()).map { getJSONObject(it) }

    companion object {
        private const val SBW1_MIME = "application/x-syncbase-bin"
    }
}
