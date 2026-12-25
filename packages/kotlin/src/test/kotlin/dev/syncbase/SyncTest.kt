package dev.syncbase

import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeoutOrNull
import org.json.JSONArray
import org.json.JSONObject
import java.io.Closeable
import java.io.File
import java.net.HttpURLConnection
import java.net.URI
import java.nio.file.Files
import java.util.Base64
import java.util.concurrent.TimeUnit
import javax.crypto.Mac
import javax.crypto.spec.SecretKeySpec
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue
import kotlin.test.fail

/** The client against the server that `scripts/test-kotlin.sh` builds (`SYNCBASE_SERVER`). */
class SyncTest {
    private val schema = """{"models":{
        "Issue":{"name":"Issue","loadStrategy":"instant","fields":[{"name":"title","fieldType":"string"},{"name":"n","fieldType":"number"}]},
        "Note":{"name":"Note","loadStrategy":"partial","fields":[{"name":"text","fieldType":"string"}]}}}"""

    /** A server and its directory; [start] runs it again after [stop]. */
    private inner class Server(vararg val auth: String = arrayOf("--dev-auth")) : Closeable {
        private val dir: File = Files.createTempDirectory("syncbase-kotlin-sync-").toFile()
        private var process: Process? = null
        private var writes = 0
        lateinit var url: String

        init {
            File(dir, "schema.json").writeText(schema)
            start("0")
        }

        fun start(port: String = url.substringAfterLast(":")) {
            val exe = System.getenv("SYNCBASE_SERVER") ?: fail("SYNCBASE_SERVER names no server: run scripts/test-kotlin.sh")
            val p = ProcessBuilder(exe, "--schema", "$dir/schema.json", "--data-dir", "$dir/data", "--port", port, *auth)
                .redirectError(ProcessBuilder.Redirect.INHERIT).start()
            process = p
            val line = p.inputStream.bufferedReader().readLine() ?: fail("the server did not start")
            url = line.removePrefix("listening ")
        }

        fun stop() {
            val p = process ?: return
            process = null
            p.destroy()
            if (!p.waitFor(10, TimeUnit.SECONDS)) p.destroyForcibly().waitFor()
        }

        /** POST as another user, who may see groups `a` and `b`. */
        fun post(path: String, body: String): JSONObject {
            val c = URI("$url$path").toURL().openConnection() as HttpURLConnection
            c.requestMethod = "POST"
            c.doOutput = true
            for ((k, v) in mapOf("x-user" to "peer", "x-groups" to "a,b", "content-type" to "application/json")) c.setRequestProperty(k, v)
            c.outputStream.use { it.write(body.toByteArray()) }
            assertEquals(200, c.responseCode)
            return JSONObject(c.inputStream.bufferedReader().readText())
        }

        /** Commit these ops together. */
        fun commit(vararg ops: String) {
            val all = ops.joinToString(",") { """{"clientEventId":"peer${writes++}","op":$it}""" }
            assertEquals(0, post("/sync/mutate", """{"mutations":[$all]}""").getJSONArray("rejected").length())
        }

        /** The title of a row as the server has it. */
        fun title(id: String): Any =
            post("/sync/partial?model=Issue&index=id&value=$id", "{}").getJSONArray("rows").getJSONObject(0)
                .getJSONObject("row").getJSONObject("fields").getJSONObject("title").get("value")

        override fun close() {
            stop()
            dir.deleteRecursively()
        }
    }

    private fun put(id: String, group: String = "a", title: String = "t$id") =
        """{"op":"put","model":"Issue","id":"$id","fields":{"title":"$title","n":1},"syncGroups":["$group"]}"""

    /** Moves a row from group `a` to `b`. */
    private fun move(id: String) = """{"op":"patch","model":"Issue","id":"$id","fields":{},"syncGroups":["b"]}"""

    /** An op of this client, in the engine's form. */
    private fun mine(id: String, title: String, model: String = "Issue", field: String = "title") =
        """{"op":"put","model":"$model","id":"$id","fields":{"$field":{"t":"String","v":"$title"}},"sync_groups":["a"]}"""

    private fun client(url: String, token: String? = null) =
        SyncbaseClient(SyncbaseClientConfig(url, schema, "me", token, listOf("a"), reconnectBaseDelayMs = 20))

    private fun SyncbaseClient.titles(model: String = "Issue", field: String = "title"): Map<String, String> {
        val rows = JSONArray(scanModelRaw(model))
        return (0 until rows.length()).associate {
            val (key, row) = rows.getJSONArray(it).let { r -> r.getJSONObject(0) to r.getJSONObject(1) }
            val value = row.getJSONObject("fields").optJSONObject(field)?.getJSONObject("value")?.getJSONObject("data")
            key.getString("id") to value?.optString("v").orEmpty()
        }
    }

    private suspend fun <T> eventually(want: T, get: () -> T) {
        withTimeoutOrNull(10_000) { while (get() != want) delay(5) }
        assertEquals(want, get())
    }

    @Test
    fun bootstrapsHearsOthersAndWrites() = runBlocking {
        Server().use { server ->
            server.commit(put("1"), put("hidden", "b"))
            client(server.url).use { c ->
                c.mutate(mine("early", "before it connects"))
                c.connect()
                assertEquals(SyncbaseConnectionState.CONNECTED, c.connectionState.value)
                eventually(0) { c.pendingCount.value }
                assertEquals(mapOf("1" to "t1", "early" to "before it connects"), c.titles())
                assertEquals("before it connects", server.title("early"))

                server.commit(put("2"))
                eventually("t2") { c.titles()["2"] }
                server.commit("""{"op":"patch","model":"Issue","id":"2","fields":{"title":"changed"}}""")
                eventually("changed") { c.titles()["2"] }
                server.commit("""{"op":"delete","model":"Issue","id":"2"}""")
                eventually(setOf("1", "early")) { c.titles().keys }

                // Its own event comes back for a row of a partial model too.
                c.mutate(mine("n", "note", "Note", "text"))
                eventually(0) { c.pendingCount.value }
                assertEquals(mapOf("n" to "note"), c.titles("Note", "text"))

                assertEquals(emptyList(), c.rejections.value)
                assertEquals(null, c.lastError.value)
            }
        }
    }

    @Test
    fun aRefusedWriteIsRolledBackAndReported() = runBlocking {
        Server().use { server ->
            server.commit(put("1"))
            client(server.url).use { c ->
                c.connect()
                // Not one of this user's groups.
                c.mutate(mine("1", "stolen").replace("[\"a\"]", "[\"b\"]"))
                eventually(1) { c.rejections.value.size }
                assertEquals(mapOf("1" to "t1"), c.titles())
                assertEquals(0, c.pendingCount.value)
            }
        }
    }

    @Test
    fun rowsThatLeaveTheGroupsGoOnEveryPath() = runBlocking {
        Server().use { server ->
            for (id in 1..6) server.commit(put("$id"))
            client(server.url).use { c ->
                c.connect()
                // Alone: an `evict` frame.
                server.commit(move("1"))
                eventually(setOf("2", "3", "4", "5", "6")) { c.titles().keys }
                // With an event for this client: `evictedKeys` of the live batch.
                server.commit(move("2"), put("7"))
                eventually(setOf("3", "4", "5", "6", "7")) { c.titles().keys }

                // While it is away: `evictedKeys` of `/sync/delta`.
                server.stop()
                eventually(SyncbaseConnectionState.RECONNECTING) { c.connectionState.value }
                server.start()
                server.commit(move("3"), put("8"))
                eventually(setOf("4", "5", "6", "7", "8")) { c.titles().keys }

                // Away for longer than the server's log goes back: a new bootstrap, which names
                // only what is there.
                eventually(SyncbaseConnectionState.CONNECTED) { c.connectionState.value }
                server.stop()
                eventually(SyncbaseConnectionState.RECONNECTING) { c.connectionState.value }
                c.close()
                c.mutate(mine("9", "offline"))
                c.mutate("""{"op":"patch","model":"Issue","id":"5","fields":{"title":{"t":"String","v":"offline"}}}""")
                server.start()
                server.commit(move("4"), """{"op":"delete","model":"Issue","id":"6"}""")
                assertEquals("ok", server.post("/_admin/flush", "").getString("result"))
                server.stop()
                server.start()
                c.connect()
                eventually(0) { c.pendingCount.value }
                assertEquals(mapOf("5" to "offline", "7" to "t7", "8" to "t8", "9" to "offline"), c.titles())
                assertEquals("offline", server.title("9"))
                assertEquals(emptyList(), c.rejections.value)
            }
        }
    }

    @Test
    fun aGapInTheStreamIsFilled() = runBlocking {
        Server().use { server ->
            server.commit(put("1"))
            client(server.url).use { c ->
                c.fetchBootstrap()
                server.commit(put("2"))
                // What the server sends to a client that missed something.
                c.receive(JSONObject("""{"type":"delta","batch":{"events":[],"rejected":[],"headSeq":0,"prevSeq":2}}"""))
                assertEquals(setOf("1", "2"), c.titles().keys)
            }
        }
    }

    @Test
    fun framesOfOtherServersAndLateOnesLeaveTheRightRows() {
        fun put(seq: Int, id: String) =
            """{"seq":$seq,"clientEventId":"e$seq","op":${put(id)},"syncGroups":["a"]}"""
        fun evict(seq: Int, head: Int, id: String) =
            JSONObject("""{"type":"evict","keys":[{"model":"Issue","id":"$id"}],"seq":$seq,"headSeq":$head}""")
        client("http://127.0.0.1:1").use { c ->
            // As servers sent it that did not put the rows in the batch, and as others still do.
            c.receive(JSONObject("""{"type":"delta","batch":{"events":[${put(1, "x")},${put(3, "y")}],"rejected":[],"headSeq":3,"prevSeq":0}}"""))
            c.receive(evict(2, 3, "x"))
            assertEquals(setOf("y"), c.titles().keys)

            // The row left with 4 and came back with 5. A catch-up brought both; the frames follow.
            c.applyBatch(JSONObject("""{"events":[${put(5, "y")}],"rejected":[],"headSeq":5,"hasMore":false}"""))
            c.receive(evict(4, 4, "y"))
            c.receive(JSONObject("""{"type":"delta","batch":{"events":[],"rejected":[],"headSeq":4,"prevSeq":3,"evictedKeys":[{"model":"Issue","id":"y"}]}}"""))
            assertEquals(setOf("y"), c.titles().keys)

            c.receive(JSONObject("""{"type":"revoke","removedGroups":["a"]}"""))
            assertEquals(emptySet(), c.titles().keys)
        }
    }

    @Test
    fun aTokenIsEnoughAndABadOneFails() = runBlocking {
        val base64 = Base64.getUrlEncoder().withoutPadding()
        val claims = """{"sub":"me","workspaceId":"w","syncGroups":["a"]}"""
        val data = listOf("""{"alg":"HS256"}""", claims).joinToString(".") { base64.encodeToString(it.toByteArray()) }
        val mac = Mac.getInstance("HmacSHA256").apply { init(SecretKeySpec("secret".toByteArray(), "HmacSHA256")) }
        val token = "$data.${base64.encodeToString(mac.doFinal(data.toByteArray()))}"
        Server("--jwt-secret", "secret").use { server ->
            client(server.url, token).use { a ->
                client(server.url, token).use { b ->
                    a.connect()
                    b.connect()
                    a.mutate(mine("1", "from a"))
                    eventually(mapOf("1" to "from a")) { b.titles() }
                }
            }
            client(server.url, "x$token").use { c ->
                assertEquals(401, assertFailsWith<SyncbaseHttpException> { c.connect() }.status)
                assertEquals(SyncbaseConnectionState.DISCONNECTED, c.connectionState.value)
            }
        }
    }

    @Test
    fun writesFromManyThreadsArriveOnceAndInOrder() = runBlocking {
        Server().use { server ->
            client(server.url).use { c ->
                c.connect()
                val writers = (0 until 4).map { w ->
                    async(Dispatchers.IO) { for (n in 1..50) c.mutate(mine("w$w", "$n")) }
                }
                delay(20)
                server.stop()
                server.start()
                writers.forEach { it.await() }
                eventually(0) { c.pendingCount.value }
                for (w in 0 until 4) assertEquals("50", server.title("w$w"))
                assertEquals((0 until 4).associate { "w$it" to "50" }, c.titles())
                assertTrue(c.rejections.value.isEmpty())
                assertEquals(200uL, c.headSeq.value)
            }
        }
    }
}
