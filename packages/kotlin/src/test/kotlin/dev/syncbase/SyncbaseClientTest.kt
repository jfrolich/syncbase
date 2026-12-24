package dev.syncbase

import org.json.JSONArray
import org.json.JSONObject
import uniffi.syncbase_ffi.SyncbaseNativeEngine
import uniffi.syncbase_ffi.decodeWireJson
import uniffi.syncbase_ffi.encodeWireJson
import java.nio.file.Files
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertTrue

class SyncbaseClientTest {
    private val schemaJson = """
        {
          "models": {
            "Issue": {
              "name": "Issue",
              "fields": [
                { "name": "title", "fieldType": "string", "fullText": true },
                { "name": "priority", "fieldType": "number", "indexed": true },
                { "name": "status", "fieldType": "string", "indexed": true }
              ]
            }
          }
        }
    """.trimIndent()

    @Test
    fun nativeEnginePersistsAcrossReopenAndQueries() {
        val dir = Files.createTempDirectory("syncbase-kotlin-test-").toFile()
        try {
            val putOp = JSONObject(
                mapOf(
                    "op" to "put",
                    "model" to "Issue",
                    "id" to "69737300-0000-0000-0000-000000000000",
                    "fields" to mapOf(
                        "title" to mapOf("t" to "String", "v" to "Kotlin durability verification"),
                        "priority" to mapOf("t" to "I64", "v" to 1),
                        "status" to mapOf("t" to "String", "v" to "open"),
                    ),
                    "sync_groups" to listOf("team:core"),
                ),
            )
            val serverBatch = JSONObject(
                mapOf(
                    "events" to listOf(
                        mapOf(
                            "seq" to 1,
                            "clientEventId" to "ev-1",
                            "op" to putOp,
                        ),
                    ),
                    "headSeq" to 1,
                ),
            ).toString()

            SyncbaseNativeEngine.open(schemaJson, dir.absolutePath).use { engine ->
                engine.setSchemaVersion(1u)
                engine.applyServerBatch(serverBatch)
                assertEquals(1uL, engine.headSeq())
                engine.flushL0()
                val fetched = engine.get("Issue", "69737300-0000-0000-0000-000000000000")
                assertNotNull(fetched)
                assertTrue(fetched.contains("Kotlin durability verification"))
            }

            // Reopen from disk and confirm confirmed row persistence + full-text query parity.
            SyncbaseNativeEngine.open(schemaJson, dir.absolutePath).use { reopened ->
                reopened.setSchemaVersion(1u)
                assertEquals(1uL, reopened.headSeq())
                val fetched = reopened.get("Issue", "69737300-0000-0000-0000-000000000000")
                assertNotNull(fetched)
                assertTrue(fetched.contains("Kotlin durability verification"))

                val fts = JSONArray(reopened.searchFullText("Issue", "title", "durability", 10u))
                assertEquals(1, fts.length())
            }
        } finally {
            dir.deleteRecursively()
        }
    }

    @Test
    fun yrsTextDocumentsConvergeAcrossConcurrentEdits() {
        val a = YrsTextDocument()
        val b = YrsTextDocument()
        a.setText("hello")
        b.applyRemoteUpdate(a.encodeStateAsUpdate())
        assertEquals("hello", b.text.value)

        a.insert(5u, " world")
        b.insert(0u, "say: ")

        val diffA = a.encodeStateAsUpdate()
        val diffB = b.encodeStateAsUpdate()
        a.applyRemoteUpdate(diffB)
        b.applyRemoteUpdate(diffA)

        assertEquals(a.text.value, b.text.value)
        assertTrue(a.text.value.contains("hello"))
        assertTrue(a.text.value.contains("world"))
        assertTrue(a.text.value.contains("say:"))
    }

    @Test
    fun sbw1WireCodecRoundTrips() {
        val payload = """{"events":[{"id":"e1","seq":1}],"headSeq":1}"""
        val encoded = encodeWireJson(payload)
        val decoded = JSONObject(decodeWireJson(encoded))
        assertEquals(1, decoded.getInt("headSeq"))
        assertEquals("e1", decoded.getJSONArray("events").getJSONObject(0).getString("id"))
    }
}
