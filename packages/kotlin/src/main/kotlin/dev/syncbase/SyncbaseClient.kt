package dev.syncbase

import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.Deferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.TimeoutCancellationException
import kotlinx.coroutines.async
import kotlinx.coroutines.cancel
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.delay
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.job
import kotlinx.coroutines.launch
import kotlinx.coroutines.suspendCancellableCoroutine
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import okhttp3.Call
import okhttp3.Callback
import okhttp3.HttpUrl
import okhttp3.HttpUrl.Companion.toHttpUrl
import okhttp3.MediaType.Companion.toMediaType
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.RequestBody.Companion.toRequestBody
import okhttp3.Response
import okhttp3.WebSocket
import okhttp3.WebSocketListener
import okio.ByteString
import okio.ByteString.Companion.encodeUtf8
import okio.ByteString.Companion.toByteString
import org.json.JSONArray
import org.json.JSONObject
import uniffi.syncbase_ffi.FfiException
import uniffi.syncbase_ffi.ReplicaSlice
import uniffi.syncbase_ffi.SyncbaseNativeEngine
import uniffi.syncbase_ffi.YrsDocument
import uniffi.syncbase_ffi.clientQueryResultFromEngine
import uniffi.syncbase_ffi.clientRowsFromEngine
import uniffi.syncbase_ffi.decodeWireJson
import uniffi.syncbase_ffi.encodeWireJson
import uniffi.syncbase_ffi.engineBatchFromServer
import uniffi.syncbase_ffi.engineOpFromClient
import uniffi.syncbase_ffi.engineQuerySpecFromClient
import uniffi.syncbase_ffi.engineRowsFromServer
import uniffi.syncbase_ffi.evalSyncGroups
import uniffi.syncbase_ffi.schemaJsonFromLockfile
import uniffi.syncbase_ffi.subscriptionHash
import java.io.Closeable
import java.io.File
import java.io.FileOutputStream
import java.io.IOException
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong
import kotlin.coroutines.resume
import kotlin.coroutines.resumeWithException
import kotlin.math.min
import kotlin.random.Random

enum class SyncbaseConnectionState {
    DISCONNECTED,
    CONNECTING,
    CONNECTED,
    RECONNECTING,
}

data class SyncbaseClientConfig(
    /** The server's root, under which it serves `sync/`. */
    val baseUrl: String,
    val schemaJson: String,
    val userId: String,
    val token: String? = null,
    /** The sync groups to sync: `null` is every one the user has, an empty list only rows without a group. */
    val syncGroups: List<String>? = null,
    val storageDir: String? = null,
    val schemaVersion: UInt = 1u,
    /** Each model's sync group templates (`"board:{boardId}"`): `create` fills a row's groups from them. */
    val syncGroupTemplates: Map<String, List<String>> = emptyMap(),
    /**
     * The lockfile's commands (`ir.commands` JSON): one declared with ops shows them at once, a
     * `serverOnly` one shows when the server's result arrives.
     */
    val commandsJson: String? = null,
    /**
     * The partition of a new row, by its model, fields and sync groups: set it when the server
     * splits the workspace by sync group, field or a custom rule, so writes must name theirs.
     * Edits take the partition of the row the replica holds.
     */
    val partitionOf: ((model: String, fields: JSONObject, syncGroups: List<String>) -> String?)? = null,
) {
    companion object {
        /** The schema, its version, commands and sync group templates from the app's `syncbase.lock.json`. */
        fun fromLockfile(
            baseUrl: String,
            lockfileJson: String,
            userId: String,
            token: String? = null,
            syncGroups: List<String>? = null,
            storageDir: String? = null,
            partitionOf: ((model: String, fields: JSONObject, syncGroups: List<String>) -> String?)? = null,
        ): SyncbaseClientConfig {
            val lock = JSONObject(lockfileJson)
            val ir = lock.getJSONObject("ir")
            return SyncbaseClientConfig(
                baseUrl = baseUrl,
                schemaJson = schemaJsonFromLockfile(lockfileJson),
                userId = userId,
                token = token,
                syncGroups = syncGroups,
                storageDir = storageDir,
                schemaVersion = lock.optInt("schemaVersion", 1).toUInt(),
                syncGroupTemplates = ir.getJSONArray("models").objects()
                    .associate { it.getString("name") to (it.optJSONArray("syncGroups")?.strings() ?: emptyList()) }
                    .filterValues { it.isNotEmpty() },
                commandsJson = ir.optJSONArray("commands")?.toString(),
                partitionOf = partitionOf,
            )
        }
    }
}

/** A write the server refused: the replica dropped it and shows the server's value again. */
data class SyncbaseRejection(val clientEventId: String, val reason: String)

/**
 * One ID that live rows of two partitions share: IDs must be unique across the workspace. The
 * replica shows the row of the partition whose name sorts first.
 */
data class SyncbaseIdClash(val model: String, val id: String, val shown: String, val hidden: String)

/** `retryAfterMs`: the wait the server asked for. */
class SyncbaseHttpException(val status: Int, path: String, body: String, val retryAfterMs: Long? = null) :
    IOException("$path failed ($status): ${body.take(300)}")

/**
 * The server answered for fewer sync groups than the replica holds, so the answer is not used and the
 * client connects again: the hello tells whether the user lost one.
 */
internal class ShortAnswerException(path: String) :
    IOException("$path: the user's access changed since the last connection: connect to load these rows")

internal class ClosedByServerException(message: String) : IOException(message)

/** The data saved in `storageDir` is another user's: [SyncbaseClient.clear] of the directory first deletes it. */
class SyncbaseOtherUserException :
    IOException("the saved data is another user's: delete it with SyncbaseClient.clear(storageDir) before this user opens it")

/** The server no longer speaks to this version of the app's schema. */
class SyncbaseUpgradeRequiredException(reason: String) : IOException("upgrade required: $reason")

/**
 * Reactive Kotlin `StateFlow` wrapper around the engine's Yjs document,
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
 * Native Kotlin/Android Syncbase client: the native engine (`blood/ffi`) as the local replica,
 * synced with a Syncbase server over HTTP and a WebSocket as `packages/swift` does.
 *
 * Reads come from the replica; `revision` changes whenever they may. Writes apply at once
 * (optimistically) and go to the server; its answer confirms them (`pendingCount` drops) or
 * rejects them (`rejections`), and other clients' writes arrive live.
 */
class SyncbaseClient(
    val config: SyncbaseClientConfig,
    httpClient: OkHttpClient = OkHttpClient(),
) : Closeable {
    val clientId: String = UUID.randomUUID().toString()

    private val http = httpClient.newBuilder().pingInterval(PING_MS, TimeUnit.MILLISECONDS).build()

    private val engine: SyncbaseNativeEngine

    init {
        validateGroups(config.syncGroups.orEmpty())
        require(config.userId.isNotEmpty()) { "a client needs the ID of its user" }
        config.storageDir?.let {
            // What was left without a user is nobody's.
            if (owner(it) == null) clear(it)
            claim(it, config.userId)
        }
        engine = SyncbaseNativeEngine.openWithCommands(
            schemaJson = config.schemaJson,
            storageDir = config.storageDir,
            commandsJson = config.commandsJson,
            handled = emptyList(),
            handler = null,
        )
        engine.setSchemaVersion(config.schemaVersion)
    }

    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.IO)

    /**
     * The model hash (`subscriptionHash(model, "*", "")`) of each instant model: the bootstrap
     * carries them whole, so a subscription set names them, or the server filters their events
     * out once the set is non-empty (RFC 0004 section 8.9).
     */
    private val instantModelHashes: Set<UInt> by lazy {
        engine.instantModels().map { subscriptionHash(it, "*", "") }.toSet()
    }

    /**
     * What the server is asked to follow of partial models: the lists the app loaded, and single
     * rows (index `id`) that writes changed or a saved replica holds. Guarded by itself.
     */
    private val followed = LinkedHashSet(engine.heldSlices())

    /** The lists being loaded. Guarded by `followed`. */
    private val loading = HashMap<ReplicaSlice, Deferred<Unit>>()

    /** Held by work that changes the confirmed rows (bootstraps, catch-ups, batches, loads), one at a time. */
    private val replica = Mutex()

    /** One WebSocket and the frames it received that were not read yet. */
    private class Link : WebSocketListener() {
        lateinit var socket: WebSocket

        /** The last pending write this connection carried: the ones after it are to be sent. */
        var sentThrough = 0uL
        private val frames = Channel<Pair<Int, JSONObject>>(Channel.UNLIMITED)
        private val waiting = AtomicLong()

        /** The next frame. Throws once the connection is lost and every frame before that was read. */
        suspend fun next(): JSONObject {
            val (size, frame) = frames.receive()
            waiting.addAndGet(-size.toLong())
            return frame
        }

        override fun onMessage(webSocket: WebSocket, bytes: ByteString) = add(webSocket, bytes.size) { decodeWireJson(bytes.toByteArray()) }

        override fun onMessage(webSocket: WebSocket, text: String) = add(webSocket, text.length) { text }

        override fun onClosing(webSocket: WebSocket, code: Int, reason: String) =
            end(webSocket, ClosedByServerException("the server closed the connection ($code $reason)"))

        override fun onFailure(webSocket: WebSocket, t: Throwable, response: Response?) = end(webSocket, t)

        private fun add(from: WebSocket, size: Int, decode: () -> String) {
            // Changes that pile up (during a long bootstrap) are read from the server again, in pages.
            if (waiting.addAndGet(size.toLong()) > MAX_WAITING_BYTES) return end(from, IOException("too many unread changes"))
            try {
                frames.trySend(size to JSONObject(decode()))
            } catch (e: Exception) {
                end(from, e)
            }
        }

        private fun end(of: WebSocket, cause: Throwable) {
            frames.close(cause)
            of.cancel()
        }
    }

    /** The open connection, once the replica caught up on it. */
    @Volatile
    private var link: Link? = null

    /** A connection is being made: its hello may name the subscriptions already. */
    @Volatile
    private var opening: CompletableDeferred<Unit>? = null

    /** Held by a [clear], and by a [connect] while it takes the `storageDir`. */
    private val owning = Mutex()

    /** [clear] ran and no [connect] since: nothing loads. */
    @Volatile
    private var cleared = false

    /** The sync groups the open connection's hello named. */
    @Volatile
    private var granted: List<String>? = null

    /** Keeps the client connected; `null` when disconnected. Guarded by `this`. */
    private var connection: Job? = null

    /** There may be writes to send. */
    private val wake = Channel<Unit>(Channel.CONFLATED)

    private val lastAckId = AtomicInteger()
    private val subscribeAcks = ConcurrentHashMap<Int, CompletableDeferred<Unit>>()

    private val _connectionState = MutableStateFlow(SyncbaseConnectionState.DISCONNECTED)
    val connectionState: StateFlow<SyncbaseConnectionState> = _connectionState.asStateFlow()

    private val _headSeq = MutableStateFlow(engine.headSeq())
    val headSeq: StateFlow<ULong> = _headSeq.asStateFlow()

    private val _partitionSeqs = MutableStateFlow(heldPartitions())
    val partitionSeqs: StateFlow<Map<String, Long>> = _partitionSeqs.asStateFlow()

    private val _revision = MutableStateFlow(0L)

    /** Changes whenever the replica does. */
    val revision: StateFlow<Long> = _revision.asStateFlow()

    private val _pendingCount = MutableStateFlow(engine.pendingCount().toInt())

    /** Local writes the server has not confirmed yet. */
    val pendingCount: StateFlow<Int> = _pendingCount.asStateFlow()

    private val _rejections = MutableStateFlow(dropped())

    /**
     * Writes the server rejected, and unconfirmed ones this client dropped: with a row it lost
     * access to, in [clear], or as an older version of the app's schema made them. Oldest first.
     */
    val rejections: StateFlow<List<SyncbaseRejection>> = _rejections.asStateFlow()

    private val _idClashes = MutableStateFlow(emptyList<SyncbaseIdClash>())

    /** IDs two partitions share, as met since this client opened (up to 100). */
    val idClashes: StateFlow<List<SyncbaseIdClash>> = _idClashes.asStateFlow()

    private val _lastError = MutableStateFlow<Throwable?>(null)

    /**
     * The last sync error, cleared by the next successful connection. When the server closed the
     * connection, that is not enough: a write it cannot commit ends each new one soon. Then it
     * stays until the server confirms a write or a connection lasted 30 seconds.
     */
    val lastError: StateFlow<Throwable?> = _lastError.asStateFlow()

    /** The connections in a row that failed or ended before one was [proven]. */
    @Volatile
    private var failures = 0

    /** Why the server closed the last connection, until a later one is [proven]. */
    @Volatile
    private var ended: ClosedByServerException? = null

    /** The server confirmed a write on the open connection, or it lasted. */
    private fun proven() {
        failures = 0
        if (ended != null && _lastError.value === ended) _lastError.value = null
        ended = null
    }

    // --- Connection ---

    /**
     * Load the server's state (a bootstrap, or the changes since the saved replica's head), then
     * stay connected until [disconnect]. Throws when the first connection fails.
     */
    suspend fun connect() {
        val opened = CompletableDeferred<Unit>()
        val next = scope.launch(start = CoroutineStart.LAZY) { stayConnected(opened) }
        val previous = synchronized(this) {
            _connectionState.value = SyncbaseConnectionState.CONNECTING
            connection.also { connection = next }
        }
        try {
            previous?.cancelAndJoin()
            owning.withLock {
                // A clear, a disconnect or another connect came meanwhile: the folder is not this one's to take.
                if (synchronized(this) { connection !== next }) throw IOException("disconnected")
                if (cleared) config.storageDir?.let { claim(it, config.userId) }
                cleared = false
            }
            next.start()
            next.invokeOnCompletion { opened.completeExceptionally(IOException("disconnected")) }
            opened.await()
        } catch (e: Throwable) {
            next.cancel()
            setState(next, SyncbaseConnectionState.DISCONNECTED)
            throw e
        }
    }

    /** Go offline: the replica stays readable, and writes wait for the next [connect]. */
    fun disconnect() {
        synchronized(this) {
            connection?.cancel()
            connection = null
            _connectionState.value = SyncbaseConnectionState.DISCONNECTED
        }
    }

    /**
     * Forget everything saved, for example when the user signs out: the rows and the unsent writes,
     * which [rejections] reports. The client is offline after it, and loads and writes nothing until
     * [connect]. Another user may open the `storageDir` now. A [connect] made meanwhile waits for it.
     */
    suspend fun clear() = owning.withLock {
        val open = synchronized(this) { connection.also { disconnect() } }
        open?.join()
        cleared = true
        withContext(Dispatchers.IO) {
            config.storageDir?.let { remove(it, "owner") }
            engine.clear()
        }
        synchronized(followed) { followed.clear() }
        changed()
    }

    /** Disconnect for good and free the engine. */
    override fun close() {
        disconnect()
        scope.cancel()
        engine.close()
    }

    private fun setState(of: Job, state: SyncbaseConnectionState) = synchronized(this) {
        if (connection === of) _connectionState.value = state
    }

    private suspend fun stayConnected(opened: CompletableDeferred<Unit>) {
        val self = currentCoroutineContext().job
        failures = 0
        while (true) {
            try {
                runConnection {
                    _lastError.value = ended
                    setState(self, SyncbaseConnectionState.CONNECTED)
                    opened.complete(Unit)
                }
            } catch (e: Exception) {
                currentCoroutineContext().ensureActive()
                _lastError.value = e
                if (e is ClosedByServerException) ended = e
                if (e is SyncbaseUpgradeRequiredException || !opened.isCompleted && e !is ShortAnswerException) {
                    setState(self, SyncbaseConnectionState.DISCONNECTED)
                    opened.completeExceptionally(e)
                    return
                }
            }
            setState(self, SyncbaseConnectionState.RECONNECTING)
            failures = min(failures + 1, 6)
            // Random, so that clients which lost one server do not come back together.
            delay(((250L shl failures) * Random.nextDouble(0.5, 1.0)).toLong())
        }
    }

    /** One connection, from the hello to its loss, which throws. `opened` runs once the replica caught up. */
    private suspend fun runConnection(opened: () -> Unit) = coroutineScope {
        replica.withLock { if (!engine.isComplete()) bootstrap() }
        val ready = CompletableDeferred<Unit>()
        opening = ready
        val link = openSocket()
        try {
            send(link, JSONObject().apply {
                put("type", "hello")
                put("clientId", clientId)
                put("userId", config.userId)
                putOpt("syncGroups", config.syncGroups?.let { JSONArray(it) })
                put("lastSeq", engine.headSeq().toLong())
                put("partitionSeqs", JSONObject(heldPartitions()))
                put("subscriptions", subscriptions())
                put("schemaVersion", config.schemaVersion.toLong())
            })
            // Its answer comes also from a server that sends no `hello_ack`.
            send(link, JSONObject().put("type", "subscribe").put("subscriptions", subscriptions()).put("ackId", 0))
            val early = mutableListOf<JSONObject>()
            val ack = try {
                withTimeout(ANSWER_MS) { awaitHelloAck(link, early) }
            } catch (_: TimeoutCancellationException) {
                // A cancellation would pass for the caller's own.
                throw IOException("the server did not answer the hello")
            }
            replica.withLock {
                val vector = ack.optJSONObject("partitionSeqs")?.seqs()
                val lost = vector != null && !vector.keys.containsAll(heldPartitions().keys)
                // The user may have lost or gained groups since the replica was saved.
                val given = ack.givenGroups()
                granted = given
                val lacks = JSONObject(engine.confirmGroups(given)).getBoolean("lacks")
                changed()
                // Which data the server has: another ID than that of the rows says that it lost theirs.
                val ids = ack.optJSONObject("dataIds")?.toString()
                if (lost || lacks || (ids != null && isOfOtherData(ids))) bootstrap()
                // The rows are of that data now, also where a bootstrap does not say of which it is.
                if (ids != null && dataIds(ids) != dataIds(engine.note())) engine.setNote(ids)
                // A server that is behind this replica lost its newest events: only an answer without a target says so.
                val head = if (ack.has("headSeq")) ack.getLong("headSeq") else null
                val startedOver = vector == null && head != null && head < engine.headSeq().toLong()
                catchUp(if (startedOver) null else head, vector)
            }
            early.forEach { receive(it) }
            this@SyncbaseClient.link = link
            ready.complete(Unit)
            opened()
            launch {
                delay(PROVEN_MS)
                proven()
            }
            launch {
                while (true) {
                    sendPending(link)
                    wake.receive()
                }
            }
            while (true) receive(link.next())
        } finally {
            this@SyncbaseClient.link = null
            granted = null
            link.socket.cancel()
            // The next hello carries the whole set: nobody waits for an answer of this connection.
            ready.complete(Unit)
            subscribeAcks.values.forEach { it.complete(Unit) }
        }
    }

    private suspend fun awaitHelloAck(link: Link, early: MutableList<JSONObject>): JSONObject {
        while (true) {
            val frame = link.next()
            when (frame.optString("type")) {
                "hello_ack" -> return frame
                "upgrade_required" -> throw SyncbaseUpgradeRequiredException(frame.optString("reason"))
                "subscribed" -> if (frame.optJSONArray("capabilities")?.strings()?.contains("hello_ack") != true) return frame
                else -> early.add(frame)
            }
        }
    }

    private fun openSocket(): Link {
        val url = url("sync/ws").newBuilder()
            .apply { groupsParam.forEach { (k, v) -> addQueryParameter(k, v) } }
            .addQueryParameter("clientId", clientId)
            .addQueryParameter("lastSeq", engine.headSeq().toString())
            .addQueryParameter("schemaVersion", config.schemaVersion.toString())
            .addQueryParameter("user", config.userId)
            .apply { config.token?.let { addQueryParameter("token", it) } }
            .build()
        return Link().also { it.socket = http.newWebSocket(Request.Builder().url(url).build(), it) }
    }

    private fun send(link: Link, message: JSONObject) {
        if (!link.socket.send(encodeWireJson(message.toString()).toByteString())) throw IOException("the connection is closed")
    }

    // --- HTTP ---

    private fun url(path: String): HttpUrl = "${config.baseUrl.trimEnd('/')}/$path".toHttpUrl()

    /**
     * `read`, for 10 seconds again when it fails for the moment: the server restarts, is busy or builds an index.
     * Offline it fails at once. Not for the reads of a connection that is being made: that is itself made again.
     */
    private suspend fun <T> retried(read: suspend () -> T): T {
        val end = System.nanoTime() + 10_000_000_000
        var wait = 250L
        while (true) {
            try {
                return read()
            } catch (e: IOException) {
                val passing = when (e) {
                    is SyncbaseHttpException -> e.status in setOf(429, 502, 503, 504)
                    is ShortAnswerException, is SyncbaseUpgradeRequiredException -> false
                    else -> connectionState.value == SyncbaseConnectionState.CONNECTED
                }
                val pause = maxOf((e as? SyncbaseHttpException)?.retryAfterMs ?: 0, (wait * Random.nextDouble(0.5, 1.0)).toLong())
                if (!passing || cleared || System.nanoTime() + pause * 1_000_000 > end) throw e
                delay(pause)
                wait = minOf(wait * 2, 4000)
            }
        }
    }

    /** `wholeMs`: a limit for the whole request. Without one, only silence ends it (OkHttp's read timeout). */
    private suspend fun fetch(
        path: String,
        query: Map<String, String> = emptyMap(),
        body: JSONObject? = null,
        wholeMs: Long = 0,
    ): JSONObject {
        val url = url(path).newBuilder().apply { (groupsParam + query).forEach { (k, v) -> addQueryParameter(k, v) } }.build()
        val request = Request.Builder().url(url)
            .header("Accept", "$SBW1_MIME;stream=1")
            .header("x-syncbase-schema-version", config.schemaVersion.toString())
            .header("x-user", headerValue(config.userId))
            .apply {
                config.token?.let { header("Authorization", "Bearer $it") }
                body?.let { post(it.toString().encodeUtf8().toRequestBody("application/json".toMediaType())) }
            }
            .build()
        val call = http.newCall(request)
        if (wholeMs > 0) call.timeout().timeout(wholeMs, TimeUnit.MILLISECONDS)
        return suspendCancellableCoroutine { done ->
            done.invokeOnCancellation { call.cancel() }
            call.enqueue(object : Callback {
                override fun onFailure(call: Call, e: IOException) = done.resumeWithException(e)

                override fun onResponse(call: Call, response: Response) {
                    val result = runCatching { response.use { decode(path, it) } }
                    result.fold({ done.resume(it) }, { done.resumeWithException(it) })
                }
            })
        }
    }

    private fun decode(path: String, response: Response): JSONObject {
        val bytes = response.body?.bytes() ?: ByteArray(0)
        if (response.code == 426) throw SyncbaseUpgradeRequiredException(bytes.toString(Charsets.UTF_8))
        if (!response.isSuccessful) {
            throw SyncbaseHttpException(response.code, path, bytes.toString(Charsets.UTF_8), response.header("Retry-After")?.toLongOrNull()?.times(1000))
        }
        val binary = response.header("Content-Type")?.contains(SBW1_MIME) == true
        return JSONObject(if (binary) decodeWireJson(bytes) else bytes.toString(Charsets.UTF_8))
    }

    /** Which of the groups asked for the user has, as the server says in an answer. */
    private fun JSONObject.givenGroups() = optJSONArray("syncGroups")?.strings() ?: config.syncGroups.orEmpty()

    /** Refuse an answer that covers fewer sync groups than `target` holds, and connect again. */
    private fun JSONObject.checked(path: String, target: SyncbaseNativeEngine): JSONObject {
        if (target.coversGroups(givenGroups())) return this
        link?.let {
            synchronized(this@SyncbaseClient) { if (connection != null) _connectionState.value = SyncbaseConnectionState.RECONNECTING }
            it.socket.cancel()
        }
        throw ShortAnswerException(path)
    }

    /** `groups` is for `syncbase-server --dev-auth`, which takes the user's groups from the client. */
    private val groupsParam get() =
        config.syncGroups?.joinToString(",")?.let { mapOf("syncGroups" to it, "groups" to it) }.orEmpty()

    // --- Sync (every function below runs with `replica` held) ---

    /**
     * Replace the confirmed rows with the server's: the instant models, and the rows of partial ones
     * held here. In one step once all are read, so a failed read or a killed app leaves the old ones.
     */
    private suspend fun bootstrap() = engine.beginLoad().use { load ->
        val instant = fetch("sync/bootstrap")
        // It covers the groups the connection's hello named and no more: one the user got since may send
        // no events here, so the next hello must load it again.
        val granted = granted
        if (granted != null && !instant.givenGroups().containsAll(granted)) throw ShortAnswerException("sync/bootstrap")
        load.loadSnapshot(
            engineRowsFromServer(instant.getJSONArray("rows").toString()),
            instant.getLong("headSeq").toULong(),
            (instant.optJSONObject("partitionSeqs") ?: JSONObject()).toString(),
            granted ?: instant.givenGroups(),
        )
        load.setNote((instant.optJSONObject("dataIds") ?: JSONObject()).toString())
        val slices = synchronized(followed) { (followed + engine.heldSlices()).toList() }
        fetchSlices(slices, load)
        // The lists were read after the bootstrap: with the changes between, no commit shows in part.
        if (slices.isNotEmpty()) catchUp(null, target = load)
        engine.finishLoad(load)
        changed()
    }

    /** Fetch the rows of `slices` into the replica, or the engine of a load. */
    private suspend fun fetchSlices(slices: List<ReplicaSlice>, target: SyncbaseNativeEngine) =
        slices.chunked(SLICES_PER_REQUEST).forEach { part ->
            val token = target.readToken()
            // After the token, which a clear from here on makes stale.
            if (cleared) throw IOException("the replica was cleared: connect before loading rows")
            val requests = part.map {
                JSONObject().put("model", it.model).put("indexName", it.index).put("keyValue", it.key)
                    .putOpt("syncGroups", config.syncGroups?.let { JSONArray(it) })
            }
            val results = fetch("sync/partial-batch", body = JSONObject().put("requests", JSONArray(requests))).getJSONArray("results").objects()
            part.zip(results) { slice, answer ->
                val rows = answer.checked("sync/partial-batch", target).getJSONArray("rows")
                target.hydrateSlice(slice, engineRowsFromServer(rows.toString()), token)
            }
        }

    /**
     * Read the server's changes in pages until `target` (the replica, or the engine of a load) covers
     * `vector`, or `head` without partitions, or all of them.
     */
    private suspend fun catchUp(head: Long?, vector: Map<String, Long>? = null, target: SyncbaseNativeEngine = engine) {
        fun covered() = when {
            vector != null -> heldPartitions(target).let { held -> vector.all { (pid, seq) -> (held[pid] ?: 0) >= seq } }
            else -> head != null && target.headSeq().toLong() >= head
        }
        var replaced = false
        while (!covered()) {
            val before = heldPartitions(target)
            val from = target.headSeq().toLong()
            val query = mutableMapOf<String, String>()
            query["lastSeq"] = from.toString()
            query["limit"] = DELTA_PAGE.toString()
            if (vector != null || before.isNotEmpty()) query["partitionSeqs"] = JSONObject(before).toString()
            if (head != null) {
                query["through"] = JSONObject().put("headSeq", head).putOpt("partitionSeqs", vector?.let { JSONObject(it) }).toString()
            }
            // Servers refuse a URL over about 16 KB, so a large set goes in the body.
            val hashes = subscriptions()
            val body = if (hashes.length() > 500) JSONObject().put("subscriptions", hashes) else null
            if (body == null) query["subscriptions"] = hashes.join(",")
            val page = fetch("sync/delta", query, body, wholeMs = ANSWER_MS)
            val behind = before.isEmpty() && page.optLong("headSeq", from) < from
            if (behind || page.optBoolean("rebootstrapRequired") || (page.optJSONArray("rebootstrapPartitions")?.length() ?: 0) > 0) {
                if (replaced || target !== engine) throw IOException("the server asked for a second bootstrap")
                replaced = true
                bootstrap()
                if (head == null && vector == null) return
            } else {
                applyBatch(page.checked("sync/delta", target), target)
                if (!page.optBoolean("hasMore") && head == null && vector == null) return
            }
            if (covered()) return
            val held = heldPartitions(target)
            val progress = if (held.isEmpty()) target.headSeq().toLong() > from else held.any { (pid, seq) -> seq > (before[pid] ?: 0) }
            if (!progress) throw IOException("sync/delta made no progress after $from $before")
        }
    }

    /** Apply a server batch (a `delta` frame or a `/sync/delta` page). */
    private fun applyBatch(batch: JSONObject, target: SyncbaseNativeEngine = engine) {
        engineBatchFromServer(batch.toString(), target.headSeq())?.let { target.applyServerBatch(it) }
        val refused = batch.optJSONArray("rejected")?.objects().orEmpty()
            .map { SyncbaseRejection(it.getString("clientEventId"), it.optString("reason")) }
        changed(refused)
    }

    /** A live batch, after the changes it says came before it. */
    private suspend fun applyLive(batch: JSONObject) {
        val durable = batch.optLong("durableSeq", -1)
        if (durable > engine.headSeq().toLong()) catchUp(durable)
        // A frame sent before its events are durable may be taken back: they come again when they are.
        if (durable >= 0 && durable < batch.optLong("headSeq")) return
        val vector = batch.optJSONObject("prevPartitionSeqs")?.seqs()
        val head = if (batch.has("prevSeq")) batch.getLong("prevSeq") else vector?.values?.maxOrNull() ?: 0
        val held = heldPartitions()
        if (vector != null && vector.any { (pid, seq) -> (held[pid] ?: 0) < seq }) catchUp(head, vector)
        else if (head > engine.headSeq().toLong()) catchUp(head)
        val waiting = engine.pendingCount()
        applyBatch(batch)
        if (engine.pendingCount() < waiting) proven()
    }

    private suspend fun receive(frame: JSONObject) {
        when (frame.optString("type")) {
            "delta" -> frame.optJSONObject("batch")?.let { replica.withLock { applyLive(it) } }
            "subscribed" -> subscribeAcks.remove(frame.optInt("ackId"))?.complete(Unit)
            "revoke" -> granted?.let {
                // "all": the server closes this connection too. The next one asks for the same groups again.
                val allowed = if (frame.opt("removedGroups") == "all") emptyList()
                    else it - frame.optJSONArray("removedGroups")?.strings().orEmpty().toSet()
                granted = allowed
                replica.withLock { engine.purgeUnauthorizedRows(allowed) }
                changed()
            }
            "upgrade_required" -> throw SyncbaseUpgradeRequiredException(frame.optString("reason"))
        }
    }

    /** The engine's note, or what a server sends: the ID of its data by partition, "" without partitions. */
    private fun dataIds(json: String): Map<String, String> =
        if (json.isEmpty()) emptyMap() else JSONObject(json).run { keys().asSequence().associateWith { getString(it) } }

    /** Whether the replica has rows of data that the server no longer has. */
    private fun isOfOtherData(ids: String): Boolean {
        val (held, partitions) = dataIds(engine.note()) to heldPartitions()
        return dataIds(ids).any { (pid, id) -> id != held[pid] && (if (pid.isEmpty()) engine.headSeq().toLong() else partitions[pid] ?: 0) > 0 }
    }

    private fun heldPartitions(of: SyncbaseNativeEngine = engine): Map<String, Long> = JSONObject(of.partitionSeqs()).seqs()

    /** Writes the engine gave up since the last call. */
    private fun dropped() = JSONArray(engine.takeDroppedWrites()).objects()
        .map { SyncbaseRejection(it.getString("clientEventId"), it.getString("error")) }

    /** The replica changed: update what the app observes. */
    @Synchronized
    private fun changed(refused: List<SyncbaseRejection> = emptyList()) {
        _headSeq.value = engine.headSeq()
        _partitionSeqs.value = heldPartitions()
        _pendingCount.value = engine.pendingCount().toInt()
        val dropped = dropped()
        if (refused.isNotEmpty() || dropped.isNotEmpty()) _rejections.value += refused + dropped
        for (clash in JSONArray(engine.takeIdClashes()).objects()) {
            val key = clash.getJSONObject("key")
            val found = SyncbaseIdClash(key.getString("model"), key.getString("id"), clash.getString("shown"), clash.getString("hidden"))
            val known = _idClashes.value
            if (known.size < 100 && known.none { it.model == found.model && it.id == found.id }) _idClashes.value = known + found
        }
        _revision.value += 1
    }

    // --- Subscriptions & partial loading ---

    /**
     * Instant models (held whole), loaded slices and rows written here: the server sends this
     * client the events of these and filters out the rest.
     */
    private fun subscriptions(): JSONArray {
        val hashes = instantModelHashes + synchronized(followed) { followed.map { subscriptionHash(it.model, it.index, it.key) } }
        return JSONArray(hashes.map { it.toLong() }.sorted())
    }

    /** Send the subscription set; returns once the server filters by it. Without a connection, the next hello carries it. */
    private suspend fun syncSubscriptions() {
        opening?.await()
        val link = link ?: return
        val ackId = lastAckId.incrementAndGet()
        val answered = CompletableDeferred<Unit>()
        subscribeAcks[ackId] = answered
        val sent = runCatching { send(link, JSONObject().put("type", "subscribe").put("subscriptions", subscriptions()).put("ackId", ackId)) }.isSuccess
        // A connection lost meanwhile answers nothing.
        if (sent && this.link === link) answered.await()
        subscribeAcks.remove(ackId)
    }

    /**
     * Load a partial model's slice (`/sync/partial`): every row of `model` whose index `index` is
     * `value`, kept current from then on.
     */
    suspend fun loadSlice(model: String, index: String, value: String) {
        val slice = ReplicaSlice(model, index, value)
        synchronized(followed) {
            loading[slice] ?: if (followed.add(slice)) scope.async { load(slice) }.also { loading[slice] = it } else null
        }?.await()
    }

    private suspend fun load(slice: ReplicaSlice) {
        try {
            while (true) {
                try {
                    // Subscribed first: an event committed after the rows were read arrives live, and
                    // waits for them (`replica`). Again each time, for the case that `clear` emptied the set.
                    synchronized(followed) { followed.add(slice) }
                    syncSubscriptions()
                    retried {
                        replica.withLock {
                            fetchSlices(listOf(slice), engine)
                            changed()
                        }
                    }
                    return
                } catch (_: FfiException.Stale) {
                    // Cleared meanwhile: again if it connected since.
                } catch (e: ShortAnswerException) {
                    val state = connectionState.first { it == SyncbaseConnectionState.CONNECTED || it == SyncbaseConnectionState.DISCONNECTED }
                    if (state == SyncbaseConnectionState.DISCONNECTED) throw e
                }
            }
        } catch (e: Throwable) {
            // Unless a bootstrap brought it meanwhile.
            synchronized(followed) { if (slice !in engine.heldSlices()) followed.remove(slice) }
            throw e
        } finally {
            synchronized(followed) { loading.remove(slice) }
        }
    }

    // --- Reads ---

    /** A row as the replica holds it now: `{model, id, fields, crdt}` with plain values, or `null`. */
    fun row(model: String, id: String): JSONObject? {
        val row = engine.get(model, id) ?: return null
        val key = JSONObject().put("model", model).put("id", id)
        return JSONArray(clientRowsFromEngine("[[$key,$row]]")).getJSONObject(0)
    }

    /** Run a query (the web client's `QuerySpec`, plain values) on the replica: `{rows, hasNext, total?}`. */
    fun query(spec: JSONObject): JSONObject =
        JSONObject(clientQueryResultFromEngine(engine.queryJson(engineQuerySpecFromClient(spec.toString()), null), spec.getString("model")))

    // --- Writes ---

    /** Create (or replace) a row. Its sync groups default to the model's templates. Returns the write's `clientEventId`. */
    fun create(model: String, id: String, fields: Map<String, Any?>, syncGroups: List<String>? = null): String {
        val values = json(fields) as JSONObject
        val groups = syncGroups ?: config.syncGroupTemplates[model]?.let {
            JSONArray(evalSyncGroups(JSONArray(it).toString(), JSONObject(values.toString()).put("id", id).toString())).strings()
        }
        return write(op("put", model, id).put("fields", values).put("syncGroups", JSONArray(groups.orEmpty())))
    }

    /**
     * Set some fields of a row (last writer wins per field). `partition`: where the row is, when
     * writes must name it (`SyncbaseClientConfig.partitionOf`) and the replica does not hold the row.
     */
    fun update(model: String, id: String, fields: Map<String, Any?>, partition: String? = null): String =
        write(op("patch", model, id).put("fields", json(fields)).putOpt("partition", partition))

    fun delete(model: String, id: String, partition: String? = null): String =
        write(op("delete", model, id).putOpt("partition", partition))

    /** Send one of the app's commands: the server runs it, and its result is the one that commits. */
    fun runCommand(name: String, model: String, id: String, payload: Any?, partition: String? = null): String =
        write(op("command", model, id).put("name", name).put("payload", json(payload)).putOpt("partition", partition))

    private fun op(kind: String, model: String, id: String) = JSONObject().put("op", kind).put("model", model).put("id", id)

    /** Apply a client `MutationOp` (the web client's shape, plain values) and send it. Returns its `clientEventId`. */
    fun write(op: JSONObject): String {
        checkWritable()
        val clientEventId = newEventId()
        engine.applyLocal(clientEventId, engineOp(op))
        changed()
        wake.trySend(Unit)
        return clientEventId
    }

    /** After a clear a write would be nobody's. */
    private fun checkWritable() = check(!cleared) { "the replica was cleared: connect before writing" }

    private fun newEventId() = "$clientId:${UUID.randomUUID()}"

    /** A client `MutationOp` as the engine takes it, with what finds its partition when it must name one. */
    private fun engineOp(op: JSONObject): String {
        validateGroups(op)
        val partitionOf = config.partitionOf ?: return engineOpFromClient(op.toString())
        val route = JSONObject().putOpt("partition", op.opt("partition"))
        if (op.getString("op") == "put") {
            val groups = op.optJSONArray("syncGroups")?.strings().orEmpty()
            route.putOpt("dataPartition", partitionOf(op.getString("model"), op.optJSONObject("fields") ?: JSONObject(), groups))
        }
        return engineOpFromClient(JSONObject(op.toString()).put("route", route).toString())
    }

    /** Send the pending writes this connection has not carried: all of them after a reconnect (the server acknowledges ones it has). */
    private suspend fun sendPending(link: Link) {
        while (true) {
            val next = JSONObject(engine.nextWrites(link.sentThrough))
            val mutations = next.getJSONArray("mutations")
            if (mutations.length() == 0) return
            // The server sends a connection only the events it subscribes to, its own included: a
            // row of a partial model is subscribed by id, so the write's confirmation comes back.
            // Nothing is taken from the queue before the wait, so a later write cannot overtake it.
            val rows = next.getJSONArray("rows").objects().map { ReplicaSlice(it.getString("model"), "id", it.getString("id")) }
            if (synchronized(followed) { followed.addAll(rows) }) {
                syncSubscriptions()
                continue
            }
            // OkHttp closes a socket with more than 16 MB waiting.
            while (link.socket.queueSize() > MAX_QUEUED_BYTES) delay(10)
            link.sentThrough = next.getLong("through").toULong()
            send(link, JSONObject().put("type", "mutate").put("mutations", mutations))
        }
    }

    // --- Engine JSON ---
    //
    // The engine's own shapes (`{"t": "I64", "v": 3}` values). `specJson` is a `QuerySpec`;
    // `filterJson` an optional `SyncFilter` (`null` = trusted). The `*InOverlay` variants read the
    // named fork overlay `overlay`.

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

    /** Apply an engine `MutationOp` and send it. Returns `{"pending", "affected"}` JSON. */
    fun mutate(opJson: String): String {
        checkWritable()
        val res = engine.applyLocal(newEventId(), opJson)
        changed()
        wake.trySend(Unit)
        return res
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

    /** Apply [opJson] (an engine `MutationOp`) to overlay [name] only. Returns `{"pending", "affected"}` JSON. */
    fun mutateInOverlay(name: String, opJson: String): String {
        val res = engine.applyLocalToOverlay(name, newEventId(), opJson)
        changed()
        return res
    }

    /** Apply a client `MutationOp`, as [write] takes, to overlay [name] only. Returns its `clientEventId`. */
    fun write(op: JSONObject, inOverlay: String): String {
        val clientEventId = newEventId()
        engine.applyLocalToOverlay(inOverlay, clientEventId, engineOp(op))
        changed()
        return clientEventId
    }

    /**
     * Move overlay [name]'s mutations into the default optimistic overlay, remove
     * the overlay, and send them to the server. Returns `{"pending", "affected"}` JSON.
     */
    fun promoteOverlay(name: String): String {
        checkWritable()
        val res = engine.promoteOverlay(name)
        changed()
        wake.trySend(Unit)
        return res
    }

    /** Drop overlay [name] and its edits. Returns whether it existed. */
    fun discardOverlay(name: String): Boolean {
        val existed = engine.discardOverlay(name)
        changed()
        return existed
    }

    companion object {
        private const val SBW1_MIME = "application/x-syncbase-bin"

        /** How long the server may take to answer a hello, or a page of `/sync/delta`. */
        private const val ANSWER_MS = 10_000L
        private const val PING_MS = 20_000L
        private const val PROVEN_MS = 30_000L
        private const val DELTA_PAGE = 250
        private const val SLICES_PER_REQUEST = 100
        private const val MAX_WAITING_BYTES = 16L shl 20
        private const val MAX_QUEUED_BYTES = 1L shl 20

        /**
         * Delete everything a client saved in [storageDir], whoever's it is, so that any user may open
         * it. No client may use the directory.
         */
        fun clear(storageDir: String) {
            // Rows without an owner count as deleted, so the owner goes first.
            for (name in listOf("owner", "wal", "objects")) remove(storageDir, name)
        }

        private fun remove(dir: String, name: String) {
            if (!File(dir, name).deleteRecursively()) throw IOException("cannot delete $dir/$name")
        }

        /** The user whose data [dir] holds. The file is there before any row or write. */
        private fun owner(dir: String): String? = File(dir, "owner").takeIf { it.exists() }?.readText()

        private fun claim(dir: String, user: String) {
            owner(dir)?.let { return if (it == user) Unit else throw SyncbaseOtherUserException() }
            File(dir).mkdirs()
            val new = File(dir, "owner.new")
            FileOutputStream(new).use {
                it.write(user.encodeToByteArray())
                it.fd.sync()
            }
            if (!new.renameTo(File(dir, "owner"))) throw IOException("cannot write to $dir")
        }
    }
}

/** Text as UTF-8 in which every byte outside `!` to `~`, and `%`, is written `%XX`. */
private fun headerValue(text: String) = text.encodeToByteArray().joinToString("") {
    if (it in 0x21..0x7e && it != '%'.code.toByte()) it.toInt().toChar().toString() else "%%%02X".format(it)
}

private fun validateGroups(groups: List<String>) =
    require(groups.none { it.isEmpty() || it.contains(",") }) { "Sync group names must be non-empty and cannot contain commas" }

private fun validateGroups(op: JSONObject) {
    op.optJSONArray("syncGroups")?.let { validateGroups(it.strings()) }
    op.optJSONArray("ops")?.objects()?.forEach { validateGroups(it) }
}

/** A Kotlin value as JSON: bytes as `{"$bytes": [..]}`. */
private fun json(value: Any?): Any = when (value) {
    null -> JSONObject.NULL
    is ByteArray -> JSONObject().put("\$bytes", JSONArray(value.map { it.toInt() and 0xff }))
    is Map<*, *> -> JSONObject().also { out -> value.forEach { (k, v) -> out.put(k.toString(), json(v)) } }
    is Iterable<*> -> JSONArray().also { out -> value.forEach { out.put(json(it)) } }
    else -> value
}

private fun JSONArray.objects(): List<JSONObject> = List(length()) { getJSONObject(it) }

private fun JSONArray.strings(): List<String> = List(length()) { getString(it) }

/** A `partitionSeqs` vector. */
private fun JSONObject.seqs(): Map<String, Long> = keys().asSequence().associateWith { getLong(it) }
