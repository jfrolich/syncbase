package dev.syncbase

import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.joinAll
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeoutOrNull
import okhttp3.OkHttpClient
import org.json.JSONArray
import org.json.JSONObject
import uniffi.syncbase_ffi.FfiException
import java.io.File
import java.io.IOException
import java.net.HttpURLConnection
import java.net.URI
import java.nio.file.Files
import java.util.UUID
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.CountDownLatch
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue
import kotlin.system.measureTimeMillis

/** Clients against the servers `scripts/native-test-server.ts` runs. */
class SyncbaseSyncTest {
    private val clients = mutableListOf<SyncbaseClient>()

    @AfterTest
    fun closeClients() = clients.forEach { it.close() }

    private fun post(url: String): JSONObject {
        val server = System.getenv("SYNCBASE_TEST_SERVER") ?: error("run scripts/test-kotlin.sh: it starts the server of these tests")
        val http = URI("$server$url").toURL().openConnection() as HttpURLConnection
        http.requestMethod = "POST"
        return JSONObject(http.inputStream.reader().readText())
    }

    private inner class Workspace(kind: String) {
        private val made = post("/new/$kind")
        private val version = if (kind == "standalone") 2u else 1u
        val split = kind == "partitioned"

        fun control(action: String) = post("/${made.getInt("id")}/$action")

        fun client(
            user: String,
            groups: List<String>? = listOf("team:a", "team:b"),
            storageDir: String? = null,
            version: UInt = this.version,
            paths: MutableList<String> = mutableListOf(),
            /** Runs with the path of each answer before the client gets it. */
            answered: (String) -> Unit = {},
        ): SyncbaseClient = SyncbaseClient(
            SyncbaseClientConfig(
                baseUrl = made.getString("url"),
                schemaJson = made.getString("schemaJson"),
                userId = user,
                syncGroups = groups,
                storageDir = storageDir,
                schemaVersion = version,
                commandsJson = """[{"name":"vote","model":"Task","op":{"kind":"serverOnly"}}]""",
                partitionOf = if (split) { _, fields, _ -> fields.optString("home").ifEmpty { null } } else null,
            ),
            OkHttpClient.Builder().addInterceptor {
                paths.add(it.request().url.encodedPath)
                it.proceed(it.request()).also { answer -> answered(answer.request.url.encodedPath) }
            }.build(),
        ).also { clients.add(it) }
    }

    private fun id() = UUID.randomUUID().toString()

    private fun SyncbaseClient.value(model: String, id: String, field: String): Any? = row(model, id)?.getJSONObject("fields")?.opt(field)

    private fun SyncbaseClient.task(title: String, id: String = id(), group: String = "team:a", home: String = "p1"): String {
        create("Task", id, mapOf("title" to title, "home" to home, "votes" to 0), listOf(group))
        return id
    }

    private fun SyncbaseClient.card(title: String, list: String): String = id().also {
        create("Card", it, mapOf("title" to title, "list" to list, "home" to "p1"), listOf("team:a"))
    }

    private fun SyncbaseClient.count(model: String): Int = query(JSONObject().put("model", model)).getJSONArray("rows").length()

    private suspend fun until(what: String, done: () -> Boolean) {
        withTimeoutOrNull(10_000) {
            while (!done()) delay(10)
            true
        } ?: error("timed out waiting: $what; ${clients.map { listOf(it.config.userId, it.connectionState.value, it.headSeq.value, it.pendingCount.value, it.lastError.value) }}")
    }

    private fun sync(kind: String = "standalone", run: suspend Workspace.() -> Unit) = runBlocking { Workspace(kind).run() }

    @Test
    fun `writes apply at once, reach other clients and are confirmed or refused`() = sync {
        val ann = client("ann")
        val bob = client("bob")
        val early = ann.task("made offline")
        assertEquals("made offline", ann.value("Task", early, "title"))
        assertEquals(1, ann.pendingCount.value)
        ann.connect()
        until("the offline write is confirmed") { ann.pendingCount.value == 0 }
        bob.connect()
        assertEquals("made offline", bob.value("Task", early, "title"))

        bob.update("Task", early, mapOf("title" to "renamed"))
        ann.runCommand("vote", "Task", early, 2)
        ann.runCommand("vote", "Task", early, 3)
        until("both see both") {
            listOf(ann, bob).all { it.value("Task", early, "title") == "renamed" && it.value("Task", early, "votes") == 5 }
        }

        val refused = ann.update("Task", early, mapOf("title" to "forbidden"))
        until("the server refuses it") { ann.rejections.value.isNotEmpty() }
        assertEquals(listOf(SyncbaseRejection(refused, "forbidden title")), ann.rejections.value)
        assertEquals("renamed", ann.value("Task", early, "title"))

        ann.delete("Task", early)
        until("it is gone for both") { ann.pendingCount.value == 0 && bob.row("Task", early) == null }
    }

    @Test
    fun `a client reads what it missed in pages, and sends any number of waiting writes`() = sync {
        val paths = CopyOnWriteArrayList<String>()
        val ann = client("ann")
        val bob = client("bob", paths = paths)
        bob.task("first")
        bob.connect()
        until("confirmed") { bob.pendingCount.value == 0 }
        bob.disconnect()
        repeat(303) { ann.task("task $it") }
        ann.connect()
        until("confirmed") { ann.pendingCount.value == 0 }
        paths.clear()
        bob.connect()
        assertEquals(304, bob.count("Task"))
        // 303 events of at most 250 a page, and no bootstrap.
        assertEquals(List(2) { "/sync/delta" }, paths.filter { it != "/sync/ws" })

        // A server takes 500 writes in one message.
        ann.disconnect()
        repeat(1_203) { ann.task("more $it") }
        ann.connect()
        until("all are confirmed") { ann.pendingCount.value == 0 }
        assertEquals(emptyList(), ann.rejections.value)
        until("bob has them") { bob.count("Task") == 1_507 }
    }

    @Test
    fun `a client too far behind takes a new snapshot, without rows deleted meanwhile`() = sync {
        val ann = client("ann")
        val bob = client("bob")
        val kept = ann.task("kept")
        val gone = ann.task("gone")
        val (listed, written) = List(2) { ann.card("card $it", if (it == 0) "todo" else "done") }
        ann.connect()
        until("confirmed") { ann.pendingCount.value == 0 }
        bob.connect()
        bob.loadSlice("Card", "list", "todo")
        bob.update("Card", written, mapOf("title" to "by bob"))
        until("confirmed") { bob.pendingCount.value == 0 }
        bob.disconnect()
        val waiting = bob.update("Task", kept, mapOf("title" to "written offline"))
        ann.delete("Task", gone)
        ann.update("Card", listed, mapOf("title" to "changed"))
        ann.update("Card", written, mapOf("list" to "later"))
        until("confirmed") { ann.pendingCount.value == 0 }
        control("flush")
        ann.task("after")
        until("confirmed") { ann.pendingCount.value == 0 }
        bob.connect()
        assertNull(bob.row("Task", gone))
        assertEquals("changed", bob.value("Card", listed, "title"))
        assertEquals("later", bob.value("Card", written, "list"))
        assertEquals("written offline", bob.value("Task", kept, "title"))
        until("the waiting write arrives") { ann.value("Task", kept, "title") == "written offline" }
        until("confirmed") { bob.pendingCount.value == 0 }
        assertTrue(bob.rejections.value.none { it.clientEventId == waiting })
    }

    @Test
    fun `clients reconnect by themselves and send what waited`() = sync {
        val ann = client("ann")
        val bob = client("bob")
        ann.connect()
        bob.connect()
        control("cut")
        until("both noticed") { listOf(ann, bob).all { it.connectionState.value == SyncbaseConnectionState.RECONNECTING } }
        val (a, b) = ann.task("from ann") to bob.task("from bob")
        until("both have both") { listOf(ann, bob).all { it.row("Task", a) != null && it.row("Task", b) != null && it.pendingCount.value == 0 } }
        assertEquals(SyncbaseConnectionState.CONNECTED, ann.connectionState.value)
        assertNull(ann.lastError.value)
    }

    @Test
    fun `a client whose connections keep ending waits longer each time and says why`() = sync {
        val ann = client("ann")
        ann.connect()
        val waits = (1..3).map {
            control("cut")
            until("noticed") { ann.connectionState.value == SyncbaseConnectionState.RECONNECTING }
            assertContains(ann.lastError.value!!.message!!, "owner changed")
            measureTimeMillis { until("back") { ann.connectionState.value == SyncbaseConnectionState.CONNECTED } }
        }
        assertTrue(waits[2] >= 900, "$waits")
        // It stays until a connection has proven itself: an app that shows it does not flicker.
        assertContains(ann.lastError.value!!.message!!, "owner changed")
        ann.task("works again")
        until("confirmed") { ann.pendingCount.value == 0 && ann.lastError.value == null }
        control("cut")
        until("noticed") { ann.connectionState.value == SyncbaseConnectionState.RECONNECTING }
        val short = measureTimeMillis { until("back") { ann.connectionState.value == SyncbaseConnectionState.CONNECTED } }
        assertTrue(short < 900, "$short")
    }

    @Test
    fun `a connect that meets a clear waits for it, or ends with it`() = sync {
        val dir = Files.createTempDirectory("syncbase-kotlin-sync-").toFile()
        try {
            val bob = client("bob", storageDir = dir.path)
            repeat(20) { run ->
                coroutineScope {
                    bob.connect()
                    // Every IO thread is busy, so the clear is not done when the app connects again.
                    val hold = CountDownLatch(1)
                    val busy = List(64) { launch(Dispatchers.IO) { hold.await() } }
                    val clear = launch(start = CoroutineStart.UNDISPATCHED) { bob.clear() }
                    val connect = launch(start = CoroutineStart.UNDISPATCHED) { bob.connect() }
                    hold.countDown()
                    joinAll(clear, connect, *busy.toTypedArray())
                    assertEquals("bob", File(dir, "owner").readText())

                    // A connect from before the clear must not take the folder again.
                    val late = async(Dispatchers.Default, CoroutineStart.UNDISPATCHED) { runCatching { bob.connect() } }
                    delay(run % 8L)
                    bob.clear()
                    late.await()
                    assertFalse(File(dir, "owner").exists())
                }
            }
        } finally {
            dir.deleteRecursively()
        }
    }

    @Test
    fun `a reopened client goes on from its saved replica`() = sync {
        val dir = Files.createTempDirectory("syncbase-kotlin-sync-").toFile()
        try {
            val ann = client("ann")
            ann.connect()
            val old = ann.task("old")
            until("confirmed") { ann.pendingCount.value == 0 }
            client("bob", storageDir = dir.path).run {
                connect()
                close()
                clients.remove(this)
            }
            val new = ann.task("new")
            until("confirmed") { ann.pendingCount.value == 0 }
            val paths = CopyOnWriteArrayList<String>()
            val bob = client("bob", storageDir = dir.path, paths = paths)
            assertEquals("old", bob.value("Task", old, "title"))
            bob.connect()
            assertEquals("new", bob.value("Task", new, "title"))
            assertTrue("/sync/bootstrap" !in paths, "$paths")
        } finally {
            dir.deleteRecursively()
        }
    }

    @Test
    fun `an edit made before the app was killed is sent when it runs again`() = sync {
        val dir = Files.createTempDirectory("syncbase-kotlin-killed-").toFile()
        try {
            val ann = client("ann")
            ann.connect()
            val task = ann.task("old")
            until("confirmed") { ann.pendingCount.value == 0 }
            val bob = client("bob", storageDir = dir.path)
            bob.connect()
            bob.disconnect()
            bob.update("Task", task, mapOf("title" to "by bob"))
            bob.runCommand("vote", "Task", task, 2)
            // `bob` is not closed: a killed app closes nothing.
            val again = client("bob", storageDir = dir.path)
            assertEquals(2, again.pendingCount.value)
            assertEquals("by bob", again.value("Task", task, "title"))
            again.connect()
            until("ann has both") { ann.value("Task", task, "title") == "by bob" && ann.value("Task", task, "votes") == 2 }
            until("confirmed") { again.pendingCount.value == 0 }
        } finally {
            dir.deleteRecursively()
        }
    }

    @Test
    fun `clear and a new schema version drop unsent edits and report them`() = sync {
        val dir = Files.createTempDirectory("syncbase-kotlin-cleared-").toFile()
        try {
            var answered: (String) -> Unit = {}
            val bob = client("bob", storageDir = dir.path, answered = { answered(it) })
            val task = bob.task("saved")
            val card = bob.card("saved", "todo")
            bob.connect()
            until("confirmed") { bob.pendingCount.value == 0 }
            bob.loadSlice("Card", "list", "todo")
            bob.disconnect()
            val unsent = bob.update("Task", task, mapOf("title" to "unsent"))
            bob.createOverlay("draft", fromOptimistic = true)
            // The clear comes while the rows of a list are on their way.
            answered = { runBlocking { bob.clear() } }
            assertContains(assertFailsWith<IOException> { bob.loadSlice("Card", "list", "done") }.message!!, "connect before")
            answered = {}
            assertContains(assertFailsWith<IOException> { bob.loadSlice("Card", "list", "todo") }.message!!, "connect before")
            assertEquals(listOf(unsent), bob.rejections.value.map { it.clientEventId })
            assertEquals(emptyList(), bob.listOverlays(), "the draft held the unsent edit")
            assertNull(bob.row("Task", task))

            // The next user of the device, on the same directory.
            val carol = client("carol", storageDir = dir.path)
            assertEquals(0, carol.pendingCount.value)
            assertNull(carol.row("Task", task))
            carol.connect()
            assertEquals("saved", carol.value("Task", task, "title"))
            assertNull(carol.row("Card", card), "the list of the last user")
            carol.disconnect()
            val old = carol.update("Task", task, mapOf("title" to "of version 2"))
            val updated = client("carol", storageDir = dir.path, version = 3u)
            assertEquals(0, updated.pendingCount.value)
            assertEquals(listOf(old), updated.rejections.value.map { it.clientEventId })
            assertEquals("saved", updated.value("Task", task, "title"))
        } finally {
            dir.deleteRecursively()
        }
    }

    @Test
    fun `what a client saved is only for its user, until it is cleared`() = sync {
        val dir = Files.createTempDirectory("syncbase-kotlin-users-").toFile()
        try {
            val name = "zoë+1 100%"
            val zoe = client(name, storageDir = dir.path)
            zoe.connect()
            val task = zoe.task("saved")
            until("confirmed") { zoe.pendingCount.value == 0 }
            zoe.disconnect()
            zoe.update("Task", task, mapOf("title" to "unsent"))
            assertContains(assertFailsWith<SyncbaseOtherUserException> { client("carol", storageDir = dir.path) }.message!!, "clear")
            assertEquals(1, client(name, storageDir = dir.path).pendingCount.value)

            // Cleared for the refused user, without a client.
            SyncbaseClient.clear(dir.path)
            val carol = client("carol", storageDir = dir.path)
            assertEquals(listOf(0, 0), listOf(carol.count("Task"), carol.pendingCount.value))
            carol.connect()
            assertEquals("saved", carol.value("Task", task, "title"))

            // Cleared by the client itself: it saves nothing before it connects, and not once the next user came.
            carol.clear()
            assertFailsWith<IllegalStateException> { carol.task("nobody's") }
            client("dan", storageDir = dir.path).task("of dan")
            assertFailsWith<SyncbaseOtherUserException> { carol.connect() }
            assertFailsWith<IllegalStateException> { carol.task("nobody's") }
            assertEquals(1, client("dan", storageDir = dir.path).pendingCount.value)

            // The app was killed after it deleted the owner, before the rest.
            java.io.File(dir, "owner").delete()
            assertEquals(0, client("eve", storageDir = dir.path).pendingCount.value)
        } finally {
            dir.deleteRecursively()
        }
    }

    private fun answered(kind: String) = sync(kind) {
        val ann = client("ann")
        ann.connect()
        val bob = client("bob")
        bob.connect()
        val hidden = id().also { ann.create("Card", it, mapOf("title" to "hidden", "list" to "todo", "home" to "p2"), listOf("team:b")) }
        until("confirmed") { ann.pendingCount.value == 0 }
        control("groups?user=bob&groups=team:a&once=partial-batch")
        bob.loadSlice("Card", "list", "todo")
        assertNotNull(bob.row("Card", hidden))

        bob.disconnect()
        val missed = ann.task("missed", group = "team:b", home = "p2")
        until("confirmed") { ann.pendingCount.value == 0 }
        control("groups?user=bob&groups=team:a&once=delta")
        bob.connect()
        assertNotNull(bob.row("Task", missed))
    }

    @Test
    fun `an answer that covers fewer groups than the connection is not used`() = answered("standalone")

    @Test
    fun `an answer that covers fewer groups than the connection is not used, with partitions`() = answered("partitioned")

    private fun reopened(kind: String) = sync(kind) {
        val dir = Files.createTempDirectory("syncbase-kotlin-groups-").toFile()
        try {
            val ann = client("ann")
            ann.connect()
            val task = ann.task("a")
            val secret = ann.task("b", group = "team:b", home = "p2")
            val (changed, deleted, moved) = List(3) { ann.card("card $it", "todo") }
            until("confirmed") { ann.pendingCount.value == 0 }
            fun bob(paths: MutableList<String> = mutableListOf()) = client("bob", storageDir = dir.path, paths = paths)
            val written = bob().run {
                connect()
                loadSlice("Card", "list", "todo")
                val written = card("by bob", "done")
                until("confirmed") { pendingCount.value == 0 }
                assertNotNull(row("Task", secret))
                close()
                clients.remove(this)
                written
            }
            ann.update("Card", changed, mapOf("title" to "changed"))
            ann.update("Card", written, mapOf("title" to "changed"), partition = if (split) "p1" else null)
            ann.delete("Card", deleted)
            ann.write(JSONObject().put("op", "patch").put("model", "Card").put("id", moved).put("fields", JSONObject()).put("syncGroups", JSONArray(listOf("team:b"))))
            until("confirmed") { ann.pendingCount.value == 0 }
            control("groups?user=bob&groups=team:a")

            bob().run {
                assertNotNull(row("Task", secret), "offline it shows what it saved")
                connect()
                assertNull(row("Task", secret))
                assertNotNull(row("Task", task))
                assertNull(row("Card", deleted))
                assertNull(row("Card", moved))
                assertEquals(listOf("changed", "changed"), listOf(changed, written).map { value("Card", it, "title") })
                // The list is still followed.
                val entered = ann.card("entered", "todo")
                until("a row that enters it arrives") { row("Card", entered) != null }
                close()
                clients.remove(this)
            }
            control("groups?user=bob&groups=team:a,team:b")
            bob().run {
                connect()
                assertNotNull(row("Task", secret))
                assertNotNull(row("Card", moved), "the lists come with the rows of the new group")
                assertNull(row("Card", deleted))
            }
        } finally {
            dir.deleteRecursively()
        }
    }

    @Test
    fun `a reopened client shows what the user may see now`() = reopened("standalone")

    @Test
    fun `a reopened client shows what the user may see now, with partitions`() = reopened("partitioned")

    @Test
    fun `loading a list twice waits for its rows both times`() = sync {
        val ann = client("ann")
        ann.connect()
        val card = ann.card("card", "todo")
        until("confirmed") { ann.pendingCount.value == 0 }
        val bob = client("bob")
        bob.connect()
        coroutineScope {
            repeat(2) {
                launch {
                    bob.loadSlice("Card", "list", "todo")
                    assertNotNull(bob.row("Card", card))
                }
            }
        }
    }

    @Test
    fun `loading a list goes on when a request for it is lost`() = sync {
        val ann = client("ann")
        ann.connect()
        val card = ann.card("card", "todo")
        until("confirmed") { ann.pendingCount.value == 0 }
        var lose = 0
        val paths = CopyOnWriteArrayList<String>()
        val bob = client("bob", paths = paths) { if (lose > 0) { lose--; throw IOException("lost") } }
        bob.connect()
        paths.clear()
        lose = 2
        bob.loadSlice("Card", "list", "todo")
        assertNotNull(bob.row("Card", card))
        assertEquals(3, paths.size)
    }

    @Test
    fun `a partial model loads by slice, and rows written here stay current`() = sync {
        val ann = client("ann")
        val bob = client("bob")
        val todo = ann.card("todo", "todo")
        val done = ann.card("done", "done")
        ann.connect()
        until("confirmed") { ann.pendingCount.value == 0 }
        bob.connect()
        assertNull(bob.row("Card", todo))
        bob.loadSlice("Card", "list", "todo")
        assertEquals("todo", bob.value("Card", todo, "title"))
        assertNull(bob.row("Card", done))
        val entered = ann.card("entered", "todo")
        until("a row that enters the slice arrives") { bob.row("Card", entered) != null }

        // In no slice bob loaded: the confirmation comes all the same, and so do later changes.
        val own = bob.card("bob's", "later")
        until("confirmed") { bob.pendingCount.value == 0 }
        until("it is stored") { runBlocking { ann.loadSlice("Card", "list", "later") }; ann.row("Card", own) != null }
        ann.update("Card", own, mapOf("title" to "ann's"))
        until("bob sees the change") { bob.value("Card", own, "title") == "ann's" }
    }

    private fun allGroups(kind: String) = sync(kind) {
        val ann = client("ann")
        val every = client("bob", groups = null)
        val public = client("carl", groups = emptyList())
        val open = id()
        ann.create("Task", open, mapOf("title" to "for everyone", "home" to "p1"), emptyList())
        ann.task("a")
        ann.connect()
        until("confirmed") { ann.pendingCount.value == 0 }
        every.connect()
        public.connect()
        val later = ann.task("b", group = "team:b", home = "p2")
        until("a client that names no groups follows all the user has") { every.row("Task", later) != null }
        assertEquals(3, every.count("Task"))
        assertEquals(1, public.count("Task"))
        assertNotNull(public.row("Task", open))
        control("revoke?user=bob&group=team:b")
        until("the rows of a group taken away leave") { every.count("Task") == 2 }
    }

    @Test
    fun `a client that names no groups syncs all the user has, and one that asks for none the public rows`() = allGroups("standalone")

    @Test
    fun `a client that names no groups syncs all the user has, with partitions`() = allGroups("partitioned")

    @Test
    fun `rows leave with the groups that gave access to them`() = sync {
        val ann = client("ann")
        val onlyA = client("bob", groups = listOf("team:a"))
        val bob = client("carl")
        val moved = ann.task("moved")
        val b = ann.task("b", group = "team:b")
        ann.connect()
        until("confirmed") { ann.pendingCount.value == 0 }
        onlyA.connect()
        bob.connect()
        assertEquals(1, onlyA.count("Task"))
        ann.write(JSONObject().put("op", "patch").put("model", "Task").put("id", moved).put("fields", JSONObject()).put("syncGroups", JSONArray(listOf("team:b"))))
        until("it leaves the client without team:b") { onlyA.row("Task", moved) == null }
        assertNotNull(bob.row("Task", b))
        control("revoke?user=carl&group=team:b")
        until("the rows of a group taken away leave") { bob.count("Task") == 0 }
        assertEquals(2, ann.count("Task"))
        control("disconnect?user=ann")
        until("all rows leave") { ann.count("Task") == 0 }
        until("the server still accepts ann: they come back") { ann.count("Task") == 2 }
        control("disconnect?user=ann&refuse=1")
        until("the server refuses ann") { ann.count("Task") == 0 && ann.lastError.value.toString().contains("401") }
    }

    @Test
    fun `connecting fails for a user or a schema the server refuses`() = sync {
        val outsider = client("outsider")
        assertEquals(401, assertFailsWith<SyncbaseHttpException> { outsider.connect() }.status)
        assertEquals(SyncbaseConnectionState.DISCONNECTED, outsider.connectionState.value)
        val old = client("ann", version = 1u)
        assertFailsWith<SyncbaseUpgradeRequiredException> { old.connect() }
        assertEquals(SyncbaseConnectionState.DISCONNECTED, old.connectionState.value)
    }

    @Test
    fun `every write names its partition, and each partition has its own cursor`() = sync("partitioned") {
        val ann = client("ann")
        val bob = client("bob", groups = listOf("team:a"))
        ann.connect()
        bob.connect()
        val one = ann.task("one", home = "p1")
        repeat(3) { ann.task("two $it", home = "p2") }
        until("confirmed") { ann.pendingCount.value == 0 }
        assertEquals(mapOf("p1" to 1L, "p2" to 3L), ann.partitionSeqs.value)
        until("bob has them") { bob.partitionSeqs.value == ann.partitionSeqs.value && bob.count("Task") == 4 }

        // An edit goes where the row is.
        bob.update("Task", one, mapOf("title" to "edited"))
        ann.runCommand("vote", "Task", one, 4)
        until("both see both") { listOf(ann, bob).all { it.value("Task", one, "title") == "edited" && it.value("Task", one, "votes") == 4 } }
        val far = ann.card("far", "todo")
        until("confirmed") { ann.pendingCount.value == 0 }
        assertContains(assertFailsWith<FfiException> { bob.update("Card", far, mapOf("title" to "x")) }.message!!, "partition_required")
        bob.update("Card", far, mapOf("title" to "named"), partition = "p1")
        until("ann sees it") { ann.value("Card", far, "title") == "named" }

        // Moved out of bob's group while he is away, in the partition that is behind.
        bob.disconnect()
        ann.write(JSONObject().put("op", "patch").put("model", "Task").put("id", one).put("fields", JSONObject()).put("syncGroups", JSONArray(listOf("team:b"))))
        repeat(300) { ann.task("more $it", home = if (it % 3 == 0) "p1" else "p2") }
        until("confirmed") { ann.pendingCount.value == 0 }
        bob.connect()
        assertNull(bob.row("Task", one))
        assertEquals(303, bob.count("Task"))
        assertEquals(ann.partitionSeqs.value, bob.partitionSeqs.value)
        assertEquals(emptyList(), ann.rejections.value + bob.rejections.value)
    }

    @Test
    fun aClientFollowsAServerThatStartedOver() = runBlocking {
        val workspace = Workspace("standalone")
        val ann = workspace.client("ann")
        ann.connect()
        repeat(5) { ann.task("t$it") }
        until("the writes") { ann.pendingCount.value == 0 }
        workspace.control("reset")
        until("the empty workspace") { ann.connectionState.value == SyncbaseConnectionState.CONNECTED && ann.count("Task") == 0 }
        val bob = workspace.client("bob")
        bob.connect()
        bob.task("new")
        until("its first write") { ann.count("Task") == 1 }
        // Its number of writes says nothing if it has as many as ann saw, or more, when she is back.
        for (writes in listOf(1, 3)) {
            ann.disconnect()
            workspace.control("reset")
            val cat = workspace.client("cat$writes")
            cat.connect()
            repeat(writes) { cat.task("$writes: $it") }
            until("the writes") { cat.pendingCount.value == 0 }
            ann.connect()
            assertEquals(writes.toULong(), ann.headSeq.value)
            assertEquals(cat.scanModelRaw("Task"), ann.scanModelRaw("Task"))
        }
    }
}
