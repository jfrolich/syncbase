package dev.syncbase

import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import okhttp3.HttpUrl.Companion.toHttpUrl
import okhttp3.MediaType.Companion.toMediaType
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.RequestBody.Companion.toRequestBody
import okhttp3.Response
import okhttp3.WebSocket
import okhttp3.WebSocketListener
import okio.ByteString
import okio.ByteString.Companion.toByteString
import org.json.JSONObject
import uniffi.syncbase_ffi.SyncbaseNativeEngine
import uniffi.syncbase_ffi.YrsDocument
import uniffi.syncbase_ffi.decodeWireJson
import uniffi.syncbase_ffi.encodeWireJson
import uniffi.syncbase_ffi.subscriptionHash
import java.io.Closeable
import java.util.UUID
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
)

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
    private val activeSubscriptions = mutableSetOf<UInt>()

    /**
     * The model hash (`subscriptionHash(model, "*", "")`) of each instant model: the bootstrap
     * carries them whole, so a subscription set names them, or the server filters their events
     * out once the set is non-empty (RFC 0004 section 8.9).
     */
    private val instantModelHashes: Set<UInt> by lazy {
        val models = JSONObject(config.schemaJson).optJSONObject("models") ?: return@lazy emptySet()
        models.keys().asSequence()
            .filter { models.optJSONObject(it)?.optString("loadStrategy") == "instant" }
            .map { subscriptionHash(it, "*", "") }
            .toSet()
    }

    private val _connectionState = MutableStateFlow(SyncbaseConnectionState.DISCONNECTED)
    val connectionState: StateFlow<SyncbaseConnectionState> = _connectionState.asStateFlow()

    private val _headSeq = MutableStateFlow(engine.headSeq())
    val headSeq: StateFlow<ULong> = _headSeq.asStateFlow()

    private val _revision = MutableStateFlow(0L)
    val revision: StateFlow<Long> = _revision.asStateFlow()

    @Volatile
    private var webSocket: WebSocket? = null

    @Volatile
    private var disposed = false

    private var reconnectAttempt = 0

    suspend fun connect() = withContext(Dispatchers.IO) {
        disposed = false
        _connectionState.value = SyncbaseConnectionState.CONNECTING
        if (_headSeq.value == 0uL) {
            fetchBootstrap()
        } else {
            catchUpDelta()
        }
        openWebSocket()
        flushPendingMutations()
    }

    override fun close() {
        disposed = true
        webSocket?.close(1000, "client closed")
        webSocket = null
        _connectionState.value = SyncbaseConnectionState.DISCONNECTED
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
        val res = engine.applyLocal(eventId, opJson)
        _revision.value += 1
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
        _revision.value += 1
    }

    /** Names of the named overlays, sorted. */
    fun listOverlays(): List<String> = engine.listOverlays()

    /** Apply [opJson] (a `MutationOp`) to overlay [name] only. Returns `{"pending", "affected"}` JSON. */
    fun mutateInOverlay(name: String, opJson: String): String {
        val eventId = "$clientId:${UUID.randomUUID()}"
        val res = engine.applyLocalToOverlay(name, eventId, opJson)
        _revision.value += 1
        return res
    }

    /**
     * Move overlay [name]'s mutations into the default optimistic overlay, remove
     * the overlay, and push them to the server. Returns `{"pending", "affected"}` JSON.
     */
    suspend fun promoteOverlay(name: String): String = withContext(Dispatchers.IO) {
        val res = engine.promoteOverlay(name)
        _revision.value += 1
        runCatching { flushPendingMutations() }
        res
    }

    /** Drop overlay [name] and its edits. Returns whether it existed. */
    fun discardOverlay(name: String): Boolean {
        val existed = engine.discardOverlay(name)
        _revision.value += 1
        return existed
    }

    fun subscribe(model: String, indexName: String, keyValue: String) {
        val hash = subscriptionHash(model, indexName, keyValue)
        if (activeSubscriptions.add(hash)) {
            sendSubscriptions()
        }
    }

    // --- HTTP & WebSocket Sync ---

    private fun baseRequestBuilder(url: String): Request.Builder {
        val b = Request.Builder()
            .url(url)
            .header("Accept", SBW1_MIME)
            .header("x-syncbase-schema-version", config.schemaVersion.toString())
        if (config.token != null) {
            b.header("Authorization", "Bearer ${config.token}")
        } else {
            b.header("x-syncbase-user", config.userId)
        }
        return b
    }

    private fun decodeResponseBody(resp: Response): String {
        val bytes = resp.body?.bytes() ?: ByteArray(0)
        val ct = resp.header("Content-Type") ?: ""
        return if (ct.contains(SBW1_MIME)) {
            decodeWireJson(bytes)
        } else {
            bytes.toString(Charsets.UTF_8)
        }
    }

    suspend fun fetchBootstrap() = withContext(Dispatchers.IO) {
        val url = "${config.baseUrl.trimEnd('/')}/sync/bootstrap".toHttpUrl().newBuilder()
            .addQueryParameter("groups", config.syncGroups.joinToString(","))
            .addQueryParameter("schemaVersion", config.schemaVersion.toString())
            .build()
        httpClient.newCall(baseRequestBuilder(url.toString()).get().build()).execute().use { resp ->
            val json = JSONObject(decodeResponseBody(resp))
            val rowsJson = json.getJSONArray("rows").toString()
            val seq = json.optLong("headSeq", 0L).toULong()
            engine.hydrateRows(rowsJson, seq)
            _headSeq.value = engine.headSeq()
            _revision.value += 1
        }
    }

    suspend fun catchUpDelta() = withContext(Dispatchers.IO) {
        val url = "${config.baseUrl.trimEnd('/')}/sync/delta".toHttpUrl().newBuilder()
            .addQueryParameter("afterSeq", _headSeq.value.toString())
            .addQueryParameter("groups", config.syncGroups.joinToString(","))
            .build()
        httpClient.newCall(baseRequestBuilder(url.toString()).get().build()).execute().use { resp ->
            val batchJson = decodeResponseBody(resp)
            engine.applyServerBatch(batchJson)
            _headSeq.value = engine.headSeq()
            _revision.value += 1
        }
    }

    suspend fun flushPendingMutations() = withContext(Dispatchers.IO) {
        val pendingJson = engine.pendingMutationsJson()
        if (pendingJson == "[]") return@withContext
        val ws = webSocket
        if (ws != null && _connectionState.value == SyncbaseConnectionState.CONNECTED) {
            val wire = encodeWireJson("{\"type\":\"mutate\",\"mutations\":$pendingJson}")
            ws.send(wire.toByteString())
            return@withContext
        }
        val wire = encodeWireJson("{\"mutations\":$pendingJson}")
        val req = baseRequestBuilder("${config.baseUrl.trimEnd('/')}/sync/mutate")
            .post(wire.toRequestBody(SBW1_MIME.toMediaType()))
            .build()
        httpClient.newCall(req).execute().use { resp ->
            engine.applyServerBatch(decodeResponseBody(resp))
            _headSeq.value = engine.headSeq()
            _revision.value += 1
        }
    }

    private fun sendSubscriptions() {
        val ws = webSocket ?: return
        if (_connectionState.value != SyncbaseConnectionState.CONNECTED) return
        val list = (activeSubscriptions + instantModelHashes).sorted().joinToString(",")
        val wire = encodeWireJson("{\"type\":\"subscribe\",\"subscriptions\":[$list]}")
        ws.send(wire.toByteString())
    }

    private fun openWebSocket() {
        val wsBase = config.baseUrl
            .trimEnd('/')
            .replaceFirst("https://", "wss://")
            .replaceFirst("http://", "ws://")
        val url = "$wsBase/sync/ws".toHttpUrl().newBuilder()
            .addQueryParameter("clientId", clientId)
            .addQueryParameter("userId", config.userId)
            .addQueryParameter("lastSeq", _headSeq.value.toString())
            .addQueryParameter("groups", config.syncGroups.joinToString(","))
            .addQueryParameter("schemaVersion", config.schemaVersion.toString())
            .addQueryParameter("wire", "sbw1")
            .apply { if (config.token != null) addQueryParameter("token", config.token) }
            .build()

        webSocket = httpClient.newWebSocket(
            Request.Builder().url(url).build(),
            object : WebSocketListener() {
                override fun onOpen(webSocket: WebSocket, response: Response) {
                    reconnectAttempt = 0
                    _connectionState.value = SyncbaseConnectionState.CONNECTED
                    sendSubscriptions()
                }

                override fun onMessage(webSocket: WebSocket, bytes: ByteString) {
                    handleIncomingFrame(decodeWireJson(bytes.toByteArray()))
                }

                override fun onMessage(webSocket: WebSocket, text: String) {
                    handleIncomingFrame(text)
                }

                override fun onClosed(webSocket: WebSocket, code: Int, reason: String) {
                    if (!disposed) scheduleReconnect()
                }

                override fun onFailure(webSocket: WebSocket, t: Throwable, response: Response?) {
                    if (!disposed) scheduleReconnect()
                }
            },
        )
    }

    private fun handleIncomingFrame(jsonStr: String) {
        val obj = JSONObject(jsonStr)
        when (obj.optString("type")) {
            "delta" -> {
                val batch = obj.optJSONObject("batch") ?: return
                engine.applyServerBatch(batch.toString())
                _headSeq.value = engine.headSeq()
                _revision.value += 1
            }
            "revoke" -> {
                val removedArr = obj.optJSONArray("removedGroups") ?: return
                val removed = (0 until removedArr.length()).map { removedArr.getString(it) }.toSet()
                val allowed = config.syncGroups.filterNot { it in removed }
                engine.purgeUnauthorizedRows(allowed)
                _revision.value += 1
            }
            "evict" -> {
                val keys = obj.optJSONArray("keys") ?: return
                engine.evictRows(keys.toString())
                _revision.value += 1
            }
        }
    }

    private fun scheduleReconnect() {
        _connectionState.value = SyncbaseConnectionState.RECONNECTING
        reconnectAttempt = min(reconnectAttempt + 1, 6)
        val delayMs = 250L * (1L shl reconnectAttempt)
        scope.launch {
            delay(delayMs)
            if (disposed) return@launch
            runCatching { catchUpDelta() }
            openWebSocket()
            runCatching { flushPendingMutations() }
        }
    }

    companion object {
        private const val SBW1_MIME = "application/vnd.syncbase.wire+bin"
    }
}
