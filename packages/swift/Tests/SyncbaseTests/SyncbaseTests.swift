import Foundation
import XCTest
@testable import Syncbase
import SyncbaseFFI

/// A row ID for a test, from a short name: the name in hex, as `packages/client/test/rid.ts` makes it.
private func rid(_ name: String) -> String {
    let hex = name.utf8.map { String(format: "%02x", $0) }.joined().padding(toLength: 32, withPad: "0", startingAt: 0)
    let parts = [0 ..< 8, 8 ..< 12, 12 ..< 16, 16 ..< 20, 20 ..< 32]
    return parts.map { String(Array(hex)[$0]) }.joined(separator: "-")
}

final class SyncbaseTests: XCTestCase {
    private static let schemaJSON = """
    {
      "models": {
        "Issue": {
          "name": "Issue",
          "fields": [
            { "name": "title", "fieldType": "string", "fullText": true },
            { "name": "priority", "fieldType": "number", "indexed": true },
            { "name": "status", "fieldType": "string", "indexed": true },
            { "name": "teamId", "fieldType": "string", "indexed": true }
          ],
          "indexes": [
            { "name": "team_status", "fields": ["teamId", "status"] }
          ]
        }
      }
    }
    """

    private static let scopedSchemaJSON = """
    { "models": { "Message": { "name": "Message", "scope": { "kind": "chat", "field": "chatId" },
      "fields": [{ "name": "chatId", "fieldType": "string", "indexed": true }, { "name": "text", "fieldType": "string" }], "indexes": [] } } }
    """

    private func jsonObject(_ text: String) throws -> [String: Any] {
        let obj = try JSONSerialization.jsonObject(with: Data(text.utf8))
        return try XCTUnwrap(obj as? [String: Any])
    }

    private func putOp(
        id: String,
        title: String,
        priority: Int,
        status: String,
        team: String,
        syncGroups: [String]
    ) throws -> String {
        let obj: [String: Any] = [
            "op": "put",
            "model": "Issue",
            "id": rid(id),
            "fields": [
                "title": ["t": "String", "v": title],
                "priority": ["t": "I64", "v": priority],
                "status": ["t": "String", "v": status],
                "teamId": ["t": "String", "v": team],
            ],
            "sync_groups": syncGroups,
        ]
        let data = try JSONSerialization.data(withJSONObject: obj)
        return String(decoding: data, as: UTF8.self)
    }

    private func patchOp(id: String, fields: [String: Any]) throws -> String {
        let obj: [String: Any] = [
            "op": "patch",
            "model": "Issue",
            "id": rid(id),
            "fields": fields,
        ]
        let data = try JSONSerialization.data(withJSONObject: obj)
        return String(decoding: data, as: UTF8.self)
    }

    private func serverBatch(events: [[String: Any]], headSeq: Int) throws -> String {
        let data = try JSONSerialization.data(withJSONObject: [
            "events": events,
            "headSeq": headSeq,
        ])
        return String(decoding: data, as: UTF8.self)
    }

    private func makeTempDir() throws -> URL {
        let url = FileManager.default.temporaryDirectory
            .appendingPathComponent("syncbase-swift-tests-\(UUID().uuidString)", isDirectory: true)
        try FileManager.default.createDirectory(at: url, withIntermediateDirectories: true)
        addTeardownBlock {
            try? FileManager.default.removeItem(at: url)
        }
        return url
    }

    @MainActor
    func testHandshakeDeadlineCoversRepairAndBufferedGap() async throws {
        let session = URLSessionConfiguration.ephemeral
        session.protocolClasses = [StubServer.self]
        session.timeoutIntervalForRequest = 2
        let client = try SyncbaseClient(config: SyncbaseClientConfig(baseURL: URL(string: "http://stub.test/")!,
            schemaJSON: Self.schemaJSON, userId: "me"), session: URLSession(configuration: session))
        try await client.hydrate(body: Data(#"{"rows":[],"headSeq":0}"#.utf8), setHead: true)
        let ack = #"{"type":"hello_ack","headSeq":0}"#
        let gap = #"{"type":"delta","batch":{"prevSeq":2,"headSeq":3,"events":[]}}"#
        for messages in [[#"{"type":"hello_ack","headSeq":1}"#], [gap, ack]] {
            StubServer.requests = []
            do {
                try await client.openSocket(ScriptedSocket(messages), deadline: .milliseconds(80))
                XCTFail("accepted a stalled handshake")
            } catch {
                XCTAssertTrue(error is CancellationError || (error as? URLError)?.code == .cancelled)
            }
            XCTAssertEqual(StubServer.requests.count, 1)
            XCTAssertNotEqual(client.connectionState, .connected)
            XCTAssertEqual(client.headSeq, 0)
            client.disconnect()
        }
        StubServer.failDelta = true
        defer { StubServer.failDelta = false }
        do {
            try await client.openSocket(ScriptedSocket([gap, ack]))
            XCTFail("accepted a failed gap repair")
        } catch {
            XCTAssertEqual((error as? URLError)?.code, .cannotConnectToHost)
        }
        XCTAssertNotEqual(client.connectionState, .connected)
        client.disconnect()
        try await client.openSocket(ScriptedSocket([ack]))
        XCTAssertEqual(client.connectionState, .connected)
        client.disconnect()
    }

    @MainActor
    func testReconnectNowFindsADeadConnectionAndEndsTheBackoff() async throws {
        // Every new connection asks for a token first, and gets none.
        let (asked, ask) = AsyncStream<Void>.makeStream()
        let client = try SyncbaseClient(config: SyncbaseClientConfig(baseURL: URL(string: "http://stub.test/")!,
            schemaJSON: Self.schemaJSON, userId: "me", tokenProvider: { ask.yield(); throw URLError(.notConnectedToInternet) }))
        try await client.hydrate(body: Data(#"{"rows":[],"headSeq":0}"#.utf8), setHead: true)
        let ack = #"{"type":"hello_ack","headSeq":0}"#
        // A connection that answers stays.
        try await client.openSocket(ScriptedSocket([ack]))
        client.reconnectNow(patience: .milliseconds(200), limit: .milliseconds(200))
        try await Task.sleep(for: .milliseconds(400))
        XCTAssertEqual(client.connectionState, .connected)

        // One that takes what is sent and says nothing does not.
        try await client.openSocket(ScriptedSocket([ack], answers: false))
        client.reconnectNow(patience: .milliseconds(100), limit: .milliseconds(100))
        try await Task.sleep(for: .milliseconds(200))
        XCTAssertEqual(client.connectionState, .reconnecting)

        // The third wait is one of a second or more. It ends when asked.
        var tries = asked.makeAsyncIterator()
        await tries.next()
        await tries.next()
        try await Task.sleep(for: .milliseconds(50))
        let start = ContinuousClock.now
        client.reconnectNow()
        await tries.next()
        XCTAssertLessThan(start.duration(to: .now), .milliseconds(300))
        client.disconnect()
    }

    @MainActor
    func testReconnectNowAlsoChecksTheConnectionOfAScope() async throws {
        let (asked, ask) = AsyncStream<Void>.makeStream()
        let client = try SyncbaseClient(config: SyncbaseClientConfig(baseURL: URL(string: "http://stub.test/")!,
            schemaJSON: Self.scopedSchemaJSON, userId: "me", tokenProvider: { ask.yield(); throw URLError(.notConnectedToInternet) }))
        let scope = try client.openScope("chat:\(rid("c1"))")
        try await scope.hydrate(body: Data(#"{"rows":[],"headSeq":0}"#.utf8), setHead: true)
        let ack = #"{"type":"hello_ack","headSeq":0}"#
        try await scope.openSocket(ScriptedSocket([ack]))
        client.reconnectNow(patience: .milliseconds(100), limit: .milliseconds(100))
        try await Task.sleep(for: .milliseconds(200))
        XCTAssertEqual(scope.connectionState, .connected)

        try await scope.openSocket(ScriptedSocket([ack], answers: false))
        let start = ContinuousClock.now
        client.reconnectNow(patience: .milliseconds(100), limit: .milliseconds(100))
        // It is made again at once: the shortest backoff would be 250 ms.
        var tries = asked.makeAsyncIterator()
        await tries.next()
        XCTAssertLessThan(start.duration(to: .now), .milliseconds(300))
        XCTAssertEqual(scope.connectionState, .reconnecting)
        client.disconnect()
    }

    @MainActor
    func testReconnectNowMakesLostConnectionsAgainWithoutAsking() async throws {
        let (asked, ask) = AsyncStream<Void>.makeStream()
        let client = try SyncbaseClient(config: SyncbaseClientConfig(baseURL: URL(string: "http://stub.test/")!,
            schemaJSON: Self.schemaJSON, userId: "me", tokenProvider: { ask.yield(); throw URLError(.notConnectedToInternet) }))
        try await client.hydrate(body: Data(#"{"rows":[],"headSeq":0}"#.utf8), setHead: true)
        let ack = #"{"type":"hello_ack","headSeq":0}"#
        var tries = asked.makeAsyncIterator()

        // A second connection is tried while the silent one still has time.
        try await client.openSocket(ScriptedSocket([ack], answers: false))
        client.reconnectNow(patience: .milliseconds(50), limit: .seconds(20))
        await tries.next()
        XCTAssertEqual(client.connectionState, .connected)

        // One that was just begun is not lost, whoever says so.
        try await client.openSocket(ScriptedSocket([ack]))
        let fresh = await client.reconnectNow(lost: true).value
        XCTAssertEqual(fresh, true)
        XCTAssertEqual(client.connectionState, .connected)

        // An older one is, also when it would have answered.
        try await Task.sleep(for: .milliseconds(1050))
        let start = ContinuousClock.now
        let alive = client.reconnectNow(lost: true)
        XCTAssertEqual(client.connectionState, .reconnecting)
        await tries.next()
        XCTAssertLessThan(start.duration(to: .now), .milliseconds(200))
        let answered = await alive.value
        XCTAssertEqual(answered, true)
        client.disconnect()
    }

    @MainActor
    func testATokenThatEndedIsNotUsed() {
        func jwt(_ claims: String) -> String { "e30.\(Data(claims.utf8).base64EncodedString().replacingOccurrences(of: "=", with: "")).sig" }
        let now = Date(timeIntervalSince1970: 1000)
        XCTAssertTrue(SyncbaseClient.hasEnded(jwt(#"{"exp":1000}"#), at: now))
        XCTAssertFalse(SyncbaseClient.hasEnded(jwt(#"{"exp":1001}"#), at: now))
        XCTAssertFalse(SyncbaseClient.hasEnded(jwt(#"{"sub":"me"}"#), at: now))
        XCTAssertFalse(SyncbaseClient.hasEnded("a.b.c", at: now))
        XCTAssertFalse(SyncbaseClient.hasEnded("opaque", at: now))
    }

    @MainActor
    func testSnapshotDuringRepairPausesHandshakeDeadline() async throws {
        let session = URLSessionConfiguration.ephemeral
        session.protocolClasses = [StubServer.self]
        let client = try SyncbaseClient(config: SyncbaseClientConfig(baseURL: URL(string: "http://stub.test/")!,
            schemaJSON: Self.schemaJSON, userId: "me"), session: URLSession(configuration: session))
        StubServer.snapshotDelay = 0.4
        defer { StubServer.snapshotDelay = nil }
        try await client.openSocket(ScriptedSocket([#"{"type":"hello_ack","headSeq":1}"#]), deadline: .milliseconds(200))
        XCTAssertEqual(client.connectionState, .connected)
        XCTAssertEqual(client.headSeq, 1)
        client.disconnect()
    }

    @MainActor
    func testManyOfflineWritesFitTheServersLimits() async throws {
        let session = URLSessionConfiguration.ephemeral
        session.protocolClasses = [StubServer.self]
        let lockfile = URL(fileURLWithPath: #filePath).deletingLastPathComponent()
            .appendingPathComponent("../../../../examples/linear/syncbase.lock.json")
        let client = try SyncbaseClient(config: SyncbaseClientConfig(baseURL: URL(string: "http://stub.test/")!,
            lockfile: try Data(contentsOf: lockfile), userId: "me", syncGroups: ["team:eng"]), session: URLSession(configuration: session))
        try await client.hydrate(body: Data(#"{"rows":[],"headSeq":0}"#.utf8), setHead: true)
        var written: [String] = []
        for i in 0 ..< 501 {
            written.append(try client.write(["op": "patch", "model": "Issue", "id": rid("w\(i)"), "fields": ["title": "t"]]))
        }
        let socket = ScriptedSocket([#"{"type":"hello_ack","headSeq":0}"#])
        try await client.openSocket(socket)
        for _ in 0 ..< 500 { if await socket.mutates.joined().count >= 501 { break }; try await Task.sleep(for: .milliseconds(10)) }
        let sent = await socket.mutates
        XCTAssertEqual(sent.map(\.count), [500, 1])
        XCTAssertEqual(Array(sent.joined()), written)

        // Each written row is followed by id: the next catch-up names them in its body, not its URL.
        client.disconnect()
        StubServer.requests = []
        try? await client.openSocket(ScriptedSocket([#"{"type":"hello_ack","headSeq":1}"#]), deadline: .milliseconds(200))
        XCTAssertEqual(StubServer.requests.first?["method"] as? String, "POST")
        XCTAssertFalse(try XCTUnwrap(StubServer.requests.first?["url"] as? String).contains("subscriptions"))
        client.disconnect()
    }

    @MainActor
    func testDisconnectCancelsInitialLoad() async throws {
        let session = URLSessionConfiguration.ephemeral
        session.protocolClasses = [StubServer.self]
        let client = try SyncbaseClient(config: SyncbaseClientConfig(baseURL: URL(string: "http://stub.test/")!,
            schemaJSON: Self.schemaJSON, userId: "me"), session: URLSession(configuration: session))
        let started = expectation(description: "bootstrap started")
        StubServer.bootstrapStarted = started
        defer { StubServer.bootstrapStarted = nil }
        let connecting = Task { try await client.connect() }
        await XCTWaiter.fulfillment(of: [started], timeout: 2)
        client.disconnect()
        try await connecting.value
        XCTAssertEqual(client.connectionState, .disconnected)
        XCTAssertNil(client.lastError)
    }

    func testNativeEngineQueriesCostModelAuthAndOverlays() throws {
        let dir = try makeTempDir()
        let engine = try SyncbaseNativeEngine.open(
            schemaJson: Self.schemaJSON,
            storageDir: dir.path
        )

        // Seed 40 confirmed rows into an on-disk v5 segment, plus 20 in memtable:
        // 3 "rare" (i % 20 == 0), 15 "mid" (i % 4 == 1), 42 "common";
        // odd rows belong to team:design, even rows to team:eng.
        func statusFor(_ i: Int) -> String {
            if i % 20 == 0 { return "rare" }
            if i % 4 == 1 { return "mid" }
            return "common"
        }

        func makeEvents(_ range: Range<Int>) throws -> [[String: Any]] {
            try range.map { i in
                let team = i % 2 == 0 ? "eng" : "design"
                let opStr = try putOp(
                    id: String(format: "iss-%03d", i),
                    title: i % 10 == 0 ? "syncbase planner milestone" : "routine backlog item",
                    priority: i,
                    status: statusFor(i),
                    team: team,
                    syncGroups: ["team:\(team)"]
                )
                let opObj = try jsonObject(opStr)
                return [
                    "seq": i + 1,
                    "clientEventId": NSNull(),
                    "op": opObj,
                ]
            }
        }

        _ = try engine.applyServerBatch(batchJson: try serverBatch(events: makeEvents(0..<40), headSeq: 40))
        XCTAssertNotNil(try engine.flushL0())
        _ = try engine.applyServerBatch(batchJson: try serverBatch(events: makeEvents(40..<60), headSeq: 60))
        XCTAssertEqual(engine.headSeq(), 60)

        // 1. IndexExplain: dry vs analyzed explain reports selection and rendered text.
        let rareSpec = """
        {
          "model": "Issue",
          "filter": { "type": "eq", "field": "status", "value": { "t": "String", "v": "rare" } },
          "sort": [{ "field": "priority", "direction": "desc" }],
          "limit": 4
        }
        """
        let rareExplain = try jsonObject(try engine.explainJson(specJson: rareSpec, filterJson: nil, analyze: true))
        XCTAssertEqual(rareExplain["done"] as? Bool, true)
        let rareSelection = try XCTUnwrap(rareExplain["selection"] as? String)
        XCTAssertTrue(rareSelection.contains("Candidates"), "expected Candidates selection, got \(rareSelection)")
        let rareText = try XCTUnwrap(rareExplain["text"] as? String)
        XCTAssertTrue(rareText.hasPrefix("explain Issue (analyzed)"))

        let commonSpec = """
        {
          "model": "Issue",
          "filter": { "type": "eq", "field": "status", "value": { "t": "String", "v": "common" } },
          "sort": [{ "field": "priority", "direction": "desc" }],
          "limit": 4
        }
        """
        let commonExplain = try jsonObject(try engine.explainJson(specJson: commonSpec, filterJson: nil, analyze: false))
        XCTAssertEqual(commonExplain["done"] as? Bool, false)
        let commonText = try XCTUnwrap(commonExplain["text"] as? String)
        XCTAssertTrue(commonText.hasPrefix("explain Issue (dry)"))

        // 2. Selective __ord: range query explains cleanly when analyzed.
        let rangeSpec = """
        {
          "model": "Issue",
          "filter": { "type": "range", "field": "priority", "gte": { "t": "I64", "v": 55 } },
          "sort": [{ "field": "priority", "direction": "asc" }],
          "limit": 3
        }
        """
        let rangeExplain = try jsonObject(try engine.explainJson(specJson: rangeSpec, filterJson: nil, analyze: true))
        XCTAssertEqual(rangeExplain["done"] as? Bool, true)
        XCTAssertNotNil(rangeExplain["selection"] as? String)

        // 3. Keyset pagination across two pages of the range query (55..59 -> [55,56,57], [58,59]).
        let page1 = try jsonObject(try engine.queryJson(specJson: rangeSpec, filterJson: nil))
        let hits1 = try XCTUnwrap(page1["hits"] as? [[String: Any]])
        XCTAssertEqual(hits1.map { $0["id"] as? String }, ["iss-055", "iss-056", "iss-057"].map(rid))
        XCTAssertEqual(page1["hasNext"] as? Bool, true)
        let cursor = try XCTUnwrap(page1["nextCursor"])

        let page2SpecObj: [String: Any] = [
            "model": "Issue",
            "filter": ["type": "range", "field": "priority", "gte": ["t": "I64", "v": 55]],
            "sort": [["field": "priority", "direction": "asc"]],
            "limit": 3,
            "after": cursor,
        ]
        let page2Spec = String(decoding: try JSONSerialization.data(withJSONObject: page2SpecObj), as: UTF8.self)
        let page2 = try jsonObject(try engine.queryJson(specJson: page2Spec, filterJson: nil))
        let hits2 = try XCTUnwrap(page2["hits"] as? [[String: Any]])
        XCTAssertEqual(hits2.map { $0["id"] as? String }, ["iss-058", "iss-059"].map(rid))
        XCTAssertEqual(page2["hasNext"] as? Bool, false)

        // 4. SyncFilter authorization: eng user sees only even rows (30 of 60).
        let engFilter = #"{"syncGroups":["team:eng"],"subscriptions":[]}"#
        let allSpec = #"{"model":"Issue"}"#
        XCTAssertEqual(try engine.countQueryJson(specJson: allSpec, filterJson: nil), 60)
        XCTAssertEqual(try engine.countQueryJson(specJson: allSpec, filterJson: engFilter), 30)

        // 5. Full-text BM25 query & grouped aggregate.
        let textSpec = """
        {
          "model": "Issue",
          "filter": { "type": "text", "field": "title", "query": "planner" },
          "sort": [{ "field": "_score", "direction": "desc" }]
        }
        """
        XCTAssertEqual(try engine.countQueryJson(specJson: textSpec, filterJson: nil), 6)

        let aggSpec = """
        {
          "model": "Issue",
          "aggregate": {
            "groupBy": [{ "name": "status", "kind": "value", "field": "status" }],
            "measures": [{ "name": "n", "kind": "countAll" }]
          }
        }
        """
        let agg = try jsonObject(try engine.aggregateJson(specJson: aggSpec, filterJson: engFilter))
        let groups = try XCTUnwrap(agg["groups"] as? [[String: Any]])
        let totalFromGroups = groups.reduce(0) { acc, g in
            let cols = g["columns"] as? [String: Any]
            let nObj = cols?["n"] as? [String: Any]
            return acc + (nObj?["v"] as? Int ?? 0)
        }
        XCTAssertEqual(totalFromGroups, 30)
    }

    @MainActor
    func testSwiftClientNamedOverlayLifecycleAndErrors() async throws {
        let dir = try makeTempDir()
        let config = SyncbaseClientConfig(
            baseURL: URL(string: "http://127.0.0.1:1")!,
            schemaJSON: Self.schemaJSON,
            userId: "user-1",
            syncGroups: ["team:eng"],
            storageDirectory: dir
        )
        let client = try SyncbaseClient(config: config)
        let rev0 = client.revision

        // Optimistic mutation on the default overlay.
        _ = try await client.mutate(opJSON: try putOp(
            id: "i-opt",
            title: "Optimistic issue",
            priority: 5,
            status: "todo",
            team: "eng",
            syncGroups: ["team:eng"]
        ))
        XCTAssertGreaterThan(client.revision, rev0)
        XCTAssertEqual(try client.countQueryJson(specJSON: #"{"model":"Issue"}"#), 1)

        // Create both a clean draft overlay and a fork cloned from optimistic edits.
        try client.createOverlay(name: "draft", fromOptimistic: false)
        try client.createOverlay(name: "fork", fromOptimistic: true)
        XCTAssertEqual(try client.listOverlays(), ["draft", "fork"])

        // Fork sees i-opt; clean draft does not.
        XCTAssertEqual(try client.countQueryInOverlayJson(overlay: "fork", specJSON: #"{"model":"Issue"}"#), 1)
        XCTAssertEqual(try client.countQueryInOverlayJson(overlay: "draft", specJSON: #"{"model":"Issue"}"#), 0)

        // Mutate inside draft overlay: visible in draft, invisible in default and fork.
        _ = try client.mutateInOverlay(name: "draft", opJSON: try putOp(
            id: "i-draft",
            title: "Draft proposal",
            priority: 10,
            status: "todo",
            team: "eng",
            syncGroups: ["team:eng"]
        ))
        let draftSpec = #"{"model":"Issue","select":["_id","title"]}"#
        let draftRes = try jsonObject(try client.queryInOverlayJson(overlay: "draft", specJSON: draftSpec))
        let draftHits = try XCTUnwrap(draftRes["hits"] as? [[String: Any]])
        XCTAssertEqual(draftHits.map { $0["id"] as? String }, ["i-draft"].map(rid))
        XCTAssertEqual(try client.countQueryJson(specJSON: #"{"model":"Issue"}"#), 1)

        // Aggregate + explain in overlay work.
        let aggSpec = #"{"model":"Issue","aggregate":{"measures":[{"name":"n","kind":"countAll"}]}}"#
        let draftAgg = try jsonObject(try client.aggregateInOverlayJson(overlay: "draft", specJSON: aggSpec))
        let draftGroups = try XCTUnwrap(draftAgg["groups"] as? [[String: Any]])
        let nVal = ((draftGroups[0]["columns"] as? [String: Any])?["n"] as? [String: Any])?["v"] as? Int
        XCTAssertEqual(nVal, 1)

        let draftExplain = try jsonObject(try client.explainInOverlayJson(
            overlay: "draft",
            specJSON: #"{"model":"Issue","limit":2}"#,
            analyze: true
        ))
        XCTAssertNotNil(draftExplain["text"] as? String)

        // A typed patch in the fork reads back through a typed query there, and not outside it.
        try client.write(["op": "patch", "model": "Issue", "id": rid("i-opt"), "fields": ["title": "Forked title"]], inOverlay: "fork")
        let titles = { (rows: [SyncbaseRow]) in rows.map { $0["title"]?.stringValue } }
        XCTAssertEqual(titles(try client.rows(SyncbaseQuery("Issue"), inOverlay: "fork")), ["Forked title"])
        XCTAssertEqual(titles(try client.rows(SyncbaseQuery("Issue"))), ["Optimistic issue"])

        // Discard fork (true first time, false second time).
        XCTAssertTrue(try client.discardOverlay(name: "fork"))
        XCTAssertFalse(try client.discardOverlay(name: "fork"))
        XCTAssertEqual(try client.listOverlays(), ["draft"])

        // Promote draft into default optimistic overlay.
        _ = try await client.promoteOverlay(name: "draft")
        XCTAssertEqual(try client.listOverlays(), [])
        XCTAssertEqual(try client.countQueryJson(specJSON: #"{"model":"Issue"}"#), 2)

        // Patch promoted row via a new draft and verify isolation before discard.
        try client.createOverlay(name: "scratch", fromOptimistic: false)
        _ = try client.mutateInOverlay(name: "scratch", opJSON: try patchOp(
            id: "i-draft",
            fields: ["title": ["t": "String", "v": "Scratch edit"]]
        ))
        XCTAssertTrue(try client.discardOverlay(name: "scratch"))

        // Error paths: empty name, duplicate name, missing overlay, invalid JSON.
        XCTAssertThrowsError(try client.createOverlay(name: "")) { err in
            XCTAssertTrue(err is FfiError)
        }
        try client.createOverlay(name: "dup")
        XCTAssertThrowsError(try client.createOverlay(name: "dup")) { err in
            XCTAssertTrue(err is FfiError)
        }
        XCTAssertThrowsError(try client.queryInOverlayJson(overlay: "missing", specJSON: #"{"model":"Issue"}"#)) { err in
            XCTAssertTrue(err is FfiError)
        }
        XCTAssertThrowsError(try client.queryJson(specJSON: "{bad json")) { err in
            XCTAssertTrue(err is FfiError)
        }
    }

    // MARK: - Public API over the server's JSON shapes

    private struct Node: SyncbaseModel {
        static let modelName = "CanvasNode"
        let id: String
        var y: Double
        var text: String
    }

    /// A `CanvasNode` as `/sync/bootstrap` sends it.
    private func serverNode(_ id: String, y: Int, seq: Int) -> [String: Any] {
        let f = { (v: Any) -> [String: Any] in ["seq": seq, "kind": "scalar", "value": v] }
        return [
            "key": ["model": "CanvasNode", "id": rid(id)],
            "row": [
                "fields": ["boardId": f("main"), "y": f(y), "x": f(0), "text": f("orig"), "kind": f("sticky")],
                "deletedAt": NSNull(), "recreatedSeq": seq, "syncGroupsSeq": seq,
                "syncGroups": ["board:main"], "updatedSeq": seq,
            ] as [String: Any],
        ]
    }

    @MainActor
    func testPartitionRestartAndEviction() async throws {
        let root = FileManager.default.temporaryDirectory.appendingPathComponent(UUID().uuidString)
        defer { try? FileManager.default.removeItem(at: root) }
        let file = URL(fileURLWithPath: #filePath).deletingLastPathComponent()
            .appendingPathComponent("../../../../examples/canvas/syncbase.lock.json")
        let config = try SyncbaseClientConfig(baseURL: URL(string: "http://127.0.0.1:1/")!,
            lockfile: Data(contentsOf: file), userId: "me", storageDirectory: root)
        do {
            let client = try SyncbaseClient(config: config)
            let boot: [String: Any] = ["rows": [serverNode("b", y: 100, seq: 5), serverNode("lost", y: 200, seq: 4)],
                                       "headSeq": 1000, "partitionSeqs": ["A": 1000, "B": 5]]
            _ = try await client.hydrate(body: JSONSerialization.data(withJSONObject: boot), setHead: true)
        }
        do {
            let client = try SyncbaseClient(config: config)
            XCTAssertEqual(client.partitionSeqs, ["A": 1000, "B": 5])
            try await client.applyBatch(["events": [["seq": 6, "partitionId": "B", "op":
                ["op": "patch", "model": "CanvasNode", "id": rid("b"), "fields": ["y": 123]]]],
                "headSeq": 1000, "partitionSeqs": ["A": 1000, "B": 6],
                "evictedKeys": [["model": "CanvasNode", "id": rid("lost"), "partitionId": "B", "seq": 6] as [String: Any]]])
        }
        let client = try SyncbaseClient(config: config)
        XCTAssertEqual(client.partitionSeqs, ["A": 1000, "B": 6])
        XCTAssertEqual(client.get(Node.self, id: rid("b"))?.y, 123)
        XCTAssertNil(client.row("CanvasNode", rid("lost")))
    }

    @MainActor
    func testInvalidGroupNames() throws {
        let file = URL(fileURLWithPath: #filePath).deletingLastPathComponent()
            .appendingPathComponent("../../../../examples/canvas/syncbase.lock.json")
        for group in ["A,B", ""] {
            let config = try SyncbaseClientConfig(baseURL: URL(string: "http://stub.test/")!,
                lockfile: Data(contentsOf: file), userId: "me", syncGroups: [group])
            XCTAssertThrowsError(try SyncbaseClient(config: config))
        }
    }

    @MainActor
    func testRowIdsMustBeLowercaseUUIDs() throws {
        let file = URL(fileURLWithPath: #filePath).deletingLastPathComponent()
            .appendingPathComponent("../../../../examples/canvas/syncbase.lock.json")
        let client = try SyncbaseClient(config: SyncbaseClientConfig(baseURL: URL(string: "http://stub.test/")!,
            lockfile: Data(contentsOf: file), userId: "me"))
        // `uuidString` is uppercase.
        for id in ["n1", "A0B1C2D3-0000-4000-8000-000000000000"] {
            XCTAssertThrowsError(try client.create("CanvasNode", id: id, fields: ["boardId": "main"], syncGroups: [])) { error in
                XCTAssertTrue(String(describing: error).contains("must be a UUID"), "\(error)")
            }
            XCTAssertNil(client.row("CanvasNode", id))
        }
        XCTAssertEqual(client.pendingCount, 0)
        try client.create("CanvasNode", id: UUID().uuidString.lowercased(), fields: ["boardId": "main"], syncGroups: [])
        XCTAssertEqual(client.pendingCount, 1)
    }

    @MainActor
    func testClashingIdsAndSourceLocalEvictions() async throws {
        let file = URL(fileURLWithPath: #filePath).deletingLastPathComponent()
            .appendingPathComponent("../../../../examples/canvas/syncbase.lock.json")
        let client = try SyncbaseClient(config: SyncbaseClientConfig(baseURL: URL(string: "http://stub.test/")!,
            lockfile: Data(contentsOf: file), userId: "me"))
        func page(_ pid: String, _ seq: Int, _ op: String) -> [String: Any] {
            let mutation: [String: Any] = ["model": "CanvasNode", "id": rid("a"), "op": op,
                "fields": ["y": seq, "x": 0, "kind": "sticky", "text": "orig", "boardId": "main"] as [String: Any]]
            return ["headSeq": seq, "partitionId": pid, "events": [["seq": seq, "op": mutation]]]
        }
        try await client.applyBatch(page("A", 4, "put"))
        XCTAssertEqual(client.idClashes, [])
        for (seq, op) in [(900, "patch"), (901, "put")] {
            try await client.applyBatch(page("B", seq, op))
            XCTAssertEqual(client.get(Node.self, id: rid("a"))?.y, 4)
        }
        XCTAssertEqual(client.partitionSeqs, ["A": 4, "B": 901])
        XCTAssertEqual(client.idClashes, [SyncbaseIdClash(model: "CanvasNode", id: rid("a"), shown: "A", hidden: "B")])
        var node = serverNode("a", y: 42, seq: 70)
        var row = try XCTUnwrap(node["row"] as? [String: Any])
        row["partition"] = "A"
        node["row"] = row
        _ = try await client.hydrate(body: JSONSerialization.data(withJSONObject: ["rows": [node]]), setHead: false)
        func eviction(_ pid: String, _ seq: Int) -> [String: Any] {
            ["model": "CanvasNode", "id": rid("a"), "partitionId": pid, "seq": seq]
        }
        try await client.applyBatch(["headSeq": 1001, "partitionSeqs": ["A": 69, "B": 1001],
            "evictedKeys": [eviction("A", 6), eviction("B", 1001)]])
        XCTAssertEqual(client.get(Node.self, id: rid("a"))?.y, 42)
        try await client.applyBatch(["headSeq": 1001, "partitionSeqs": ["A": 71, "B": 1001],
            "evictedKeys": [eviction("A", 71)]])
        XCTAssertNil(client.row("CanvasNode", rid("a")))
    }

    /// A row that goes keeps its pending edits until the server answers. A revoke drops and reports them.
    @MainActor
    func testPendingWritesOutliveTheirRowUntilTheServerAnswers() async throws {
        let file = URL(fileURLWithPath: #filePath).deletingLastPathComponent()
            .appendingPathComponent("../../../../examples/canvas/syncbase.lock.json")
        let client = try SyncbaseClient(config: SyncbaseClientConfig(baseURL: URL(string: "http://stub.test/")!,
            lockfile: Data(contentsOf: file), userId: "me", syncGroups: ["board:main", "board:other"]))
        func bootstrap(_ nodes: [[String: Any]], _ head: Int) async throws {
            _ = try await client.hydrate(body: JSONSerialization.data(withJSONObject: ["rows": nodes, "headSeq": head] as [String: Any]), setHead: true)
        }
        let tracker = client.trackChanges()
        XCTAssertTrue(tracker.take().reset)
        try await bootstrap([serverNode("moved", y: 1, seq: 1), serverNode("absent", y: 1, seq: 1)], 1)
        XCTAssertTrue(tracker.take().reset)
        let edits = try ["moved", "absent"].map { try client.update("CanvasNode", id: rid($0), fields: ["y": .int(2)]) }
        XCTAssertEqual(tracker.take().rows, ["CanvasNode": [rid("moved"): .refresh, rid("absent"): .refresh]])
        try await client.applyBatch(["headSeq": 2, "events": [], "evictedKeys": [["model": "CanvasNode", "id": rid("moved"), "seq": 2] as [String: Any]]])
        XCTAssertEqual(tracker.take().rows["CanvasNode"]?[rid("moved")], .refresh)
        try await bootstrap([], 3)
        XCTAssertTrue(tracker.take().reset)
        XCTAssertNil(client.row("CanvasNode", rid("moved")))
        XCTAssertNil(client.row("CanvasNode", rid("absent")))
        let sent = try await client.nextWrites(after: 0)["mutations"] as? [[String: Any]]
        XCTAssertEqual(sent?.compactMap { $0["clientEventId"] as? String }, edits)
        try await client.applyBatch(["headSeq": 3, "events": [], "ackedClientEventIds": [edits[1]],
            "rejected": [["clientEventId": edits[0], "reason": "forbidden"]]])
        XCTAssertEqual(client.pendingCount, 0)
        XCTAssertEqual(client.rejections.map(\.clientEventId), [edits[0]])

        try await bootstrap([serverNode("revoked", y: 1, seq: 4)], 4)
        let lost = try client.update("CanvasNode", id: rid("revoked"), fields: ["y": .int(2)])
        try await client.openSocket(ScriptedSocket([#"{"type":"hello_ack","headSeq":4}"#, #"{"type":"revoke","removedGroups":["board:main"]}"#]))
        for _ in 0 ..< 400 where client.rejections.count < 2 { try await Task.sleep(for: .milliseconds(5)) }
        XCTAssertEqual(client.rejections.map(\.clientEventId), [edits[0], lost])
        XCTAssertEqual(client.pendingCount, 0)
        client.disconnect()
    }

    @MainActor
    func testWritesNameTheirPartition() async throws {
        let file = URL(fileURLWithPath: #filePath).deletingLastPathComponent()
            .appendingPathComponent("../../../../examples/canvas/syncbase.lock.json")
        let client = try SyncbaseClient(config: SyncbaseClientConfig(baseURL: URL(string: "http://stub.test/")!,
            lockfile: Data(contentsOf: file), userId: "me", partitionOf: { _, fields, _ in fields["boardId"]?.stringValue }))
        var node = serverNode("held", y: 1, seq: 3)
        var row = try XCTUnwrap(node["row"] as? [String: Any])
        row["partition"] = "B"
        node["row"] = row
        _ = try await client.hydrate(body: JSONSerialization.data(withJSONObject: ["rows": [node]]), setHead: false)
        try client.create("CanvasNode", id: rid("new"), fields: ["boardId": .string("A"), "y": .int(1)], syncGroups: [])
        try client.update("CanvasNode", id: rid("new"), fields: ["y": .int(2)])
        try client.update("CanvasNode", id: rid("held"), fields: ["y": .int(3)])
        try client.delete("CanvasNode", id: rid("far"), partition: "C")
        XCTAssertThrowsError(try client.delete("CanvasNode", id: rid("far2"))) { error in
            XCTAssertTrue(String(describing: error).contains("partition_required"))
        }
        let sent = (try await client.nextWrites(after: 0)["mutations"] as? [[String: Any]])?.compactMap { ($0["op"] as? [String: Any])?["partition"] as? String }
        XCTAssertEqual(sent, ["A", "A", "B", "C"])
    }

    @MainActor
    func testPartitionPatchAfterPartialHydrationUsesSourceClock() async throws {
        let file = URL(fileURLWithPath: #filePath).deletingLastPathComponent()
            .appendingPathComponent("../../../../examples/canvas/syncbase.lock.json")
        let client = try SyncbaseClient(config: SyncbaseClientConfig(baseURL: URL(string: "http://stub.test/")!,
            lockfile: Data(contentsOf: file), userId: "me"))
        let boot: [String: Any] = ["rows": [], "headSeq": 1000, "partitionSeqs": ["A": 5, "B": 1000]]
        _ = try await client.hydrate(body: JSONSerialization.data(withJSONObject: boot), setHead: true)
        var node = serverNode("a", y: 42, seq: 70)
        var row = try XCTUnwrap(node["row"] as? [String: Any])
        row["partition"] = "A"
        node["row"] = row
        let page = try JSONSerialization.data(withJSONObject: ["rows": [node], "headSeq": 70] as [String: Any])
        _ = try await client.hydrate(body: page, setHead: false)
        XCTAssertEqual(client.headSeq, 1000)
        XCTAssertEqual(client.partitionSeqs, ["A": 5, "B": 1000])
        try await client.applyBatch(["events": [["seq": 6, "partitionId": "A", "op": ["op": "patch",
            "model": "CanvasNode", "id": rid("a"), "fields": ["y": 99]]]], "headSeq": 1000, "partitionSeqs": ["A": 6]])
        XCTAssertEqual(client.get(Node.self, id: rid("a"))?.y, 42)
        _ = try await client.hydrate(body: page, setHead: false)
        XCTAssertEqual(client.get(Node.self, id: rid("a"))?.y, 42)
        XCTAssertEqual(client.partitionSeqs, ["A": 6, "B": 1000])
        try await client.applyBatch(["events": [["seq": 71, "partitionId": "A", "op": ["op": "patch",
            "model": "CanvasNode", "id": rid("a"), "fields": ["y": 123]]]], "headSeq": 1000, "partitionSeqs": ["A": 71]])
        XCTAssertEqual(client.get(Node.self, id: rid("a"))?.y, 123)
        XCTAssertEqual(client.partitionSeqs, ["A": 71, "B": 1000])
    }

    @MainActor
    func testPartialLoadDoesNotCertifyAnUnrelatedEvent() async throws {
        let file = URL(fileURLWithPath: #filePath).deletingLastPathComponent()
            .appendingPathComponent("../../../../examples/canvas/syncbase.lock.json")
        let client = try SyncbaseClient(config: SyncbaseClientConfig(baseURL: URL(string: "http://stub.test/")!,
            lockfile: Data(contentsOf: file), userId: "me"))
        for (id, seq) in [("a", 5), ("b", 7)] {
            let page: [String: Any] = ["rows": [serverNode(id, y: 100, seq: seq)], "headSeq": seq]
            _ = try await client.hydrate(body: JSONSerialization.data(withJSONObject: page), setHead: seq == 5)
        }
        XCTAssertEqual(client.headSeq, 5)
        try await client.applyBatch(["events": [["seq": 6, "op": ["op": "patch", "model": "CanvasNode",
            "id": rid("a"), "fields": ["y": 200]]]], "headSeq": 6])
        XCTAssertEqual(client.get(Node.self, id: rid("a"))?.y, 200)
    }

    @MainActor
    func testStreamChangesCoalesceAndRestoreTheRowOnDisconnect() async throws {
        let client = try SyncbaseClient(config: SyncbaseClientConfig(baseURL: URL(string: "http://stub.test/")!,
            schemaJSON: Self.schemaJSON, userId: "me"))
        try await client.hydrate(body: Data(#"{"rows":[],"headSeq":0}"#.utf8), setHead: true)
        let id = rid("a")
        try await client.applyBatch(["headSeq": 1, "events": [["seq": 1, "op": ["op": "put", "model": "Issue", "id": id,
            "fields": ["title": "saved"]]]]])
        let changes = client.trackChanges()
        XCTAssertTrue(changes.take().reset)
        func preview(_ seq: Int, _ text: String, base: Int = 1) -> String {
            #"{"type":"streamRelay","frame":{"model":"Issue","id":"\#(id)","field":"title","value":"\#(text)","baseSeq":\#(base),"attempt":1,"streamSeq":\#(seq)}}"#
        }
        try await client.openSocket(ScriptedSocket([preview(1, "a"), preview(3, "abc"), preview(2, "ab"),
            preview(4, "wrong version", base: 0), #"{"type":"hello_ack","headSeq":1}"#]))
        XCTAssertEqual(changes.take().rows, ["Issue": [id: .preview(["title": "abc"])]])
        client.disconnect()
        XCTAssertEqual(changes.take().rows, ["Issue": [id: .refresh]])
        XCTAssertEqual(try client.readRow("Issue", id)?["title"], "saved")
    }

    @MainActor
    func testTheLogStaysSmallAndItsRowsAreKept() async throws {
        let dir = try makeTempDir(), id = rid("a")
        func open(memory: Bool) throws -> SyncbaseClient {
            try SyncbaseClient(config: SyncbaseClientConfig(baseURL: URL(string: "http://stub.test/")!, schemaJSON: Self.schemaJSON,
                userId: "me", storageDirectory: dir, keepsRowsInMemory: memory))
        }
        let client = try open(memory: false)
        try await client.hydrate(body: Data(#"{"rows":[],"headSeq":0}"#.utf8), setHead: true)
        let long = String(repeating: "x", count: 300_000)
        for seq in 1 ... 8 {
            try await client.applyBatch(["headSeq": seq, "events": [["seq": seq, "op": ["op": "put", "model": "Issue", "id": id,
                "fields": ["title": "\(seq)\(long)"]]]]])
        }
        try client.update("Issue", id: id, fields: ["status": "unsent"])
        try await client.applied()
        let size = try FileManager.default.attributesOfItem(atPath: dir.appendingPathComponent("wal/wal.jsonl").path)[.size] as? Int
        XCTAssertLessThan(try XCTUnwrap(size), 1_500_000)
        let again = try open(memory: true)
        try await again.applied()
        XCTAssertEqual(again.headSeq, 8)
        XCTAssertEqual(again.pendingCount, 1)
        XCTAssertEqual(again.row("Issue", id)?["title"]?.stringValue, "8" + long)
        XCTAssertEqual(again.row("Issue", id)?["status"], "unsent")
    }

    @MainActor
    func testLiveQueriesFollowServerBatchesWritesAndRejections() async throws {
        let lockfile = URL(fileURLWithPath: #filePath)
            .deletingLastPathComponent()
            .appendingPathComponent("../../../../examples/canvas/syncbase.lock.json")
        let client = try SyncbaseClient(config: SyncbaseClientConfig(
            baseURL: URL(string: "http://127.0.0.1:1/")!,
            lockfile: try Data(contentsOf: lockfile),
            userId: "me",
            syncGroups: ["board:main"]
        ))
        let boot: [String: Any] = ["rows": [serverNode("a", y: 300, seq: 1), serverNode("b", y: 100, seq: 2)], "headSeq": 2]
        _ = try await client.hydrate(body: try JSONSerialization.data(withJSONObject: boot), setHead: true)
        XCTAssertEqual(client.headSeq, 2)

        let live = client.liveQuery(Node.self, SyncbaseQuery(Node.self).where("boardId", "main").orderBy("y"))
        XCTAssertEqual(live.items.map(\.id), ["b", "a"].map(rid))
        XCTAssertEqual(live.items.first?.y, 100)

        // An own write shows at once and stays pending until the server's event carries it back.
        let moved = try client.update("CanvasNode", id: rid("b"), fields: ["y": 500])
        XCTAssertEqual(live.items.map(\.id), ["a", "b"].map(rid))
        XCTAssertEqual(client.pendingCount, 1)
        try await client.applyBatch([
            "events": [["seq": 3, "clientEventId": moved, "op": ["op": "patch", "model": "CanvasNode", "id": rid("b"), "fields": ["y": 500]]]],
            "rejected": [], "headSeq": 3, "prevSeq": 2,
        ])
        XCTAssertEqual(client.pendingCount, 0)
        XCTAssertEqual(client.headSeq, 3)

        // Another client's write arrives and the query re-sorts.
        try await client.applyBatch([
            "events": [[
                "seq": 4, "clientEventId": "peer:1", "syncGroups": ["board:main"],
                "op": ["op": "put", "model": "CanvasNode", "id": rid("c"), "fields": ["boardId": "main", "y": 0, "text": "new"]],
            ]],
            "rejected": [], "headSeq": 4,
        ])
        XCTAssertEqual(live.items.map(\.id), ["c", "a", "b"].map(rid))

        // A rejected write rolls back and is reported.
        let fast = client.trackChanges(), slow = client.trackChanges()
        XCTAssertTrue(fast.take().reset && slow.take().reset)
        let refused = try client.update("CanvasNode", id: rid("a"), fields: ["text": "nope"])
        XCTAssertEqual(fast.take().rows, ["CanvasNode": [rid("a"): .refresh]])
        XCTAssertEqual(client.get(Node.self, id: rid("a"))?.text, "nope")
        try await client.applyBatch(["events": [], "rejected": [["clientEventId": refused, "reason": "forbidden"]], "headSeq": 0])
        XCTAssertEqual(fast.take().rows, ["CanvasNode": [rid("a"): .refresh]])
        XCTAssertEqual(slow.take().rows, ["CanvasNode": [rid("a"): .refresh]])
        XCTAssertTrue(slow.take().rows.isEmpty)
        XCTAssertEqual(client.get(Node.self, id: rid("a"))?.text, "orig")
        XCTAssertEqual(client.rejections, [SyncbaseRejection(clientEventId: refused, reason: "forbidden")])
        XCTAssertEqual(client.pendingCount, 0)

        // PN-counter votes: a web client's (its own slot, sent as `__u8` bytes) and ours add up.
        let web = try PnCounter(p: ["ada": 1]).encoded()
        try await client.applyBatch([
            "events": [[
                "seq": 5, "clientEventId": "peer:2",
                "op": ["op": "crdtUpdate", "model": "CanvasNode", "id": rid("a"), "field": "votes", "update": ["__u8": [UInt8](web)]],
            ]],
            "rejected": [], "headSeq": 5,
        ])
        try client.addToCounter("CanvasNode", id: rid("a"), field: "votes")
        var votes = try XCTUnwrap(client.row("CanvasNode", rid("a"))).pnCounter("votes")
        XCTAssertEqual(votes.value, 2)
        XCTAssertEqual(votes.contribution(of: "me"), 1)
        try client.addToCounter("CanvasNode", id: rid("a"), field: "votes", by: -1)
        votes = try XCTUnwrap(client.row("CanvasNode", rid("a"))).pnCounter("votes")
        XCTAssertEqual(votes.value, 1)
        XCTAssertEqual(votes.contribution(of: "me"), 0)
        XCTAssertEqual(client.pendingCount, 2)
    }

    @MainActor
    func testPartialPagesUseServerCursorsAndTotalsFollowWrites() async throws {
        let lockfile = URL(fileURLWithPath: #filePath)
            .deletingLastPathComponent()
            .appendingPathComponent("../../../../examples/linear/syncbase.lock.json")
        let config = URLSessionConfiguration.ephemeral
        config.protocolClasses = [StubServer.self]
        StubServer.requests = []
        let client = try SyncbaseClient(
            config: SyncbaseClientConfig(
                baseURL: URL(string: "http://stub.test/")!,
                lockfile: try Data(contentsOf: lockfile),
                userId: "me",
                syncGroups: ["team:eng"]
            ),
            session: URLSession(configuration: config)
        )
        func waitLoaded<E>(_ q: SyncbaseLiveQuery<E>) async {
            for _ in 0 ..< 200 where q.isLoading { try? await Task.sleep(for: .milliseconds(10)) }
        }

        // A count (`limit 0`) asks the server for one row and its total.
        let count = client.liveQuery(SyncbaseQuery("Issue").where("teamId", "eng").limit(0).withTotal())
        await waitLoaded(count)
        XCTAssertNil(count.error)
        XCTAssertEqual(count.total, 40)
        XCTAssertEqual(StubServer.requests.last?["limit"] as? Int, 1)

        let todo = client.liveQuery(SyncbaseQuery("Issue").where("teamId", "eng").where("status", "todo")
            .orderBy("sortOrder").limit(2).withTotal())
        await waitLoaded(todo)
        XCTAssertEqual(todo.rows.map(\.id), ["i1", "i2"].map(rid))
        XCTAssertEqual(todo.total, 40)
        XCTAssertTrue(todo.hasMore)

        // A sorted query with `withTotal()` splits into a sorted page (`includeTotal: false`)
        // and an unsorted count (`limit: 1, includeTotal: true`) so large slices never 502.
        XCTAssertTrue(StubServer.requests.allSatisfy { req in
            let hasSort = (req["sort"] as? [Any])?.isEmpty == false
            let asksTotal = req["includeTotal"] as? Bool == true
            return !(hasSort && asksTotal)
        })

        // A longer page asks only for the rows after the server's cursor.
        todo.query = todo.query.limit(4)
        await waitLoaded(todo)
        let next = try XCTUnwrap(StubServer.requests.last)
        XCTAssertEqual(next["limit"] as? Int, 2)
        XCTAssertEqual((next["after"] as? [String: Any])?["lastId"] as? String, rid("i2"))
        XCTAssertEqual(todo.rows.map(\.id), ["i1", "i2", "i3", "i4"].map(rid))
        XCTAssertEqual(todo.total, 40)

        // Writes that move rows out of the query move its total; loads do not.
        try client.update("Issue", id: rid("i1"), fields: ["status": "done"])
        XCTAssertEqual(todo.rows.map(\.id), ["i2", "i3", "i4"].map(rid))
        XCTAssertEqual(todo.total, 39)
        try await client.applyBatch([
            "events": [["seq": 9, "clientEventId": "peer:1",
                        "op": ["op": "patch", "model": "Issue", "id": rid("i2"), "fields": ["status": "in_progress"]]]],
            "rejected": [], "headSeq": 9,
        ])
        XCTAssertEqual(todo.total, 38)
    }

    @MainActor
    func testAQueryIsAskedAgainWhileTheServerIsBusy() async throws {
        let config = URLSessionConfiguration.ephemeral
        config.protocolClasses = [StubServer.self]
        let lockfile = URL(fileURLWithPath: #filePath)
            .deletingLastPathComponent()
            .appendingPathComponent("../../../../examples/linear/syncbase.lock.json")
        defer { StubServer.refusals = [] }
        // One that passes within the request, and one for longer than a request waits: the live query asks again.
        for (retryAfter, fails) in [("1", false), ("60", true)] {
            StubServer.requests = []
            StubServer.refusals = [retryAfter]
            let client = try SyncbaseClient(
                config: SyncbaseClientConfig(baseURL: URL(string: "http://stub.test/")!, lockfile: try Data(contentsOf: lockfile), userId: "me", syncGroups: ["team:eng"]),
                session: URLSession(configuration: config)
            )
            let live = client.liveQuery(SyncbaseQuery("Issue").where("teamId", "eng").orderBy("sortOrder").limit(2))
            var failed = false
            for _ in 0 ..< 400 where live.rows.isEmpty {
                failed = failed || live.error != nil
                try await Task.sleep(for: .milliseconds(10))
            }
            XCTAssertEqual(live.rows.map(\.id), ["i1", "i2"].map(rid))
            XCTAssertNil(live.error)
            XCTAssertEqual(failed, fails)
            XCTAssertEqual(StubServer.requests.count, 1)
        }
    }

    /// A board's layer order: two people restack different items at once and both moves apply.
    /// The spreadsheet's `adjustQuarter`, as the server's JS expands it.
    private static let adjustQuarter = SyncbaseCommand("adjustQuarter") { ctx in
        guard case let .object(p) = ctx.payload, let q = p["quarter"]?.stringValue, let delta = p["delta"]?.doubleValue else {
            throw SyncbaseError.command("bad payload")
        }
        return [["op": "patch", "model": ctx.model, "id": ctx.id, "fields": [q: (ctx.current?[q]?.doubleValue ?? 0) + delta]]]
    }

    @MainActor
    func testConcurrentCommandsComposeAndRebaseOverEarlierCommits() async throws {
        let lockfile = try Data(contentsOf: URL(fileURLWithPath: #filePath)
            .deletingLastPathComponent()
            .appendingPathComponent("../../../../examples/spreadsheet/syncbase.lock.json"))
        @MainActor func client(_ user: String) async throws -> SyncbaseClient {
            let c = try SyncbaseClient(
                config: SyncbaseClientConfig(baseURL: URL(string: "http://127.0.0.1:1/")!, lockfile: lockfile, userId: user, syncGroups: ["sheet:fy2026"]),
                commands: [Self.adjustQuarter]
            )
            let f = { (v: Any) in ["seq": 1, "kind": "scalar", "value": v] as [String: Any] }
            let row: [String: Any] = [
                "key": ["model": "BudgetRow", "id": rid("r1")],
                "row": ["fields": ["workbookId": f("fy2026"), "q1": f(1000), "status": f("flagged")], "deletedAt": NSNull(),
                        "recreatedSeq": 1, "syncGroupsSeq": 1, "syncGroups": ["sheet:fy2026"], "updatedSeq": 1],
            ]
            _ = try await c.hydrate(body: try JSONSerialization.data(withJSONObject: ["rows": [row], "headSeq": 1]), setHead: true)
            return c
        }
        let a = try await client("ada"), b = try await client("bo")
        let q1 = { (c: SyncbaseClient) in c.row("BudgetRow", rid("r1"))?["q1"]?.doubleValue }

        // Both nudge Q1 at once; each sees its own nudge at once.
        let up = try a.runCommand("adjustQuarter", model: "BudgetRow", id: rid("r1"), payload: ["quarter": "q1", "delta": 5000])
        let down = try b.runCommand("adjustQuarter", model: "BudgetRow", id: rid("r1"), payload: ["quarter": "q1", "delta": -2000])
        XCTAssertEqual(q1(a), 6000)
        XCTAssertEqual(q1(b), -1000)

        // The server commits Ada's first: Bo's pending nudge re-expands on top of it.
        let first: [String: Any] = ["events": [["seq": 2, "clientEventId": up, "op": ["op": "patch", "model": "BudgetRow", "id": rid("r1"), "fields": ["q1": 6000]]]], "rejected": [], "headSeq": 2]
        try await a.applyBatch(first)
        try await b.applyBatch(first)
        XCTAssertEqual(q1(b), 4000)
        XCTAssertEqual(b.pendingCount, 1)

        // Then Bo's, expanded against Ada's: both clients end with both nudges.
        let second: [String: Any] = ["events": [["seq": 3, "clientEventId": down, "op": ["op": "patch", "model": "BudgetRow", "id": rid("r1"), "fields": ["q1": 4000]]]], "rejected": [], "headSeq": 3]
        try await a.applyBatch(second)
        try await b.applyBatch(second)
        XCTAssertEqual(q1(a), 4000)
        XCTAssertEqual(q1(b), 4000)
        XCTAssertEqual(a.pendingCount + b.pendingCount, 0)

        // A refused payload throws; an unported serverOnly command queues with no local effect.
        XCTAssertThrowsError(try a.runCommand("adjustQuarter", model: "BudgetRow", id: rid("r1"), payload: ["quarter": "q1"]))
        try a.runCommand("setRowStatus", model: "BudgetRow", id: rid("r1"), payload: ["status": "approved"])
        XCTAssertEqual(a.row("BudgetRow", rid("r1"))?["status"]?.stringValue, "flagged")
        XCTAssertEqual(a.pendingCount, 1)

        // In an overlay, the command stays there until promoted.
        try a.createOverlay(name: "whatif", fromOptimistic: true)
        try a.runCommand("adjustQuarter", model: "BudgetRow", id: rid("r1"), payload: ["quarter": "q1", "delta": 100], inOverlay: "whatif")
        XCTAssertEqual(try a.rows(SyncbaseQuery("BudgetRow"), inOverlay: "whatif").first?["q1"]?.doubleValue, 4100)
        XCTAssertEqual(q1(a), 4000)
    }

    func testFractionalKeysMatchTheWeb() throws {
        // Vectors from rocicorp/fractional-indexing, shared with the TS and Rust tests.
        let vectors: [(String?, String?, String)] = [
            (nil, nil, "a0"), (nil, "a0", "Zz"), ("a0", nil, "a1"), ("a0", "a1", "a0V"), ("a0V", "a1", "a0l"),
            ("Zz", "a01", "a0"), (nil, "Y00", "Xzzz"), ("bzz", nil, "c000"), ("a0", "a0G", "a08"), ("b125", "b129", "b127"),
            ("zzzzzzzzzzzzzzzzzzzzzzzzzzz", nil, "zzzzzzzzzzzzzzzzzzzzzzzzzzzV"),
        ]
        for (a, b, want) in vectors {
            XCTAssertEqual(try FractionalOrder.keyBetween(a, b, jitter: false), want, "\(String(describing: a)) \(String(describing: b))")
        }
        XCTAssertEqual(try FractionalOrder.keysBetween("a0", "a1", count: 2, jitter: false), ["a0G", "a0V"])
        XCTAssertEqual(try FractionalOrder.keysBetween(nil, "a0", count: 2, jitter: false), ["Zy", "Zz"])
        for (a, b) in [("a1", "a0"), ("a00", nil), ("V", nil)] as [(String?, String?)] {
            XCTAssertThrowsError(try FractionalOrder.keyBetween(a, b))
        }
        var keys: [String] = []
        for i in 0..<300 {
            let slot = [keys.count, 0, keys.count / 3][i % 3]
            keys.insert(try FractionalOrder.keyBetween(slot > 0 ? keys[slot - 1] : nil, slot < keys.count ? keys[slot] : nil), at: slot)
        }
        XCTAssertEqual(keys, keys.sorted())
        XCTAssertEqual(Set(keys).count, keys.count)
    }

    func testFractionalOrderMergesConcurrentMoves() throws {
        let base = try FractionalOrder()
            .moving("a", after: nil, before: nil, ts: 1)
        let seeded = try base.moving("b", after: "a", before: nil, ts: 2).moving("c", after: "b", before: nil, ts: 3)
        XCTAssertEqual(seeded.orderedIds, ["a", "b", "c"])
        // Ada sends `a` to the front while Ben sends `c` to the back, each from the seeded state.
        let ada = try seeded.moving("a", after: "c", before: nil, ts: 10)
        let ben = try seeded.moving("c", after: nil, before: "a", ts: 11)
        let merged = try FractionalOrder(updates: [seeded.encoded(), ada.encoded(), ben.encoded()])
        XCTAssertEqual(merged.orderedIds, ["c", "b", "a"])
        // A stale update for `a` does not undo the newer move.
        let stale = try FractionalOrder(updates: [ada.encoded(), seeded.encoded()])
        XCTAssertEqual(stale.orderedIds.last, "a")
    }

    func testLwwSetMergesConcurrentAddsAndRemoves() throws {
        let seeded = LwwSet().adding("draft", ts: 10).adding("rfc", ts: 11)
        XCTAssertEqual(seeded.values, ["draft", "rfc"])
        // Concurrent: Alice adds "urgent" while Bob removes "draft".
        let alice = seeded.adding("urgent", ts: 20)
        let bob = seeded.removing("draft", ts: 20)
        let merged = try LwwSet(updates: [seeded.encoded(), alice.encoded(), bob.encoded()])
        XCTAssertEqual(merged.values, ["rfc", "urgent"])
        XCTAssertFalse(merged.contains("draft"))
        XCTAssertTrue(merged.contains("urgent"))
        // Add wins timestamp ties.
        let tied = try LwwSet(updates: [
            LwwSet(adds: ["tie": 50]).encoded(),
            LwwSet(removes: ["tie": 50]).encoded(),
        ])
        XCTAssertTrue(tied.contains("tie"))
        // Via SyncbaseRow helper.
        let row = SyncbaseRow(model: "DocPage", id: rid("p1"), fields: [:], crdtUpdates: ["tags": [try alice.encoded(), try bob.encoded()]])
        XCTAssertEqual(try row.lwwSet("tags").values, ["rfc", "urgent"])
    }

    @MainActor
    func testYrsXmlFragmentRichTextSyncAndRelativeCursors() throws {
        let a = try YrsXmlFragmentDocument(fieldName: "body")
        let b = try YrsXmlFragmentDocument(fieldName: "body")
        var updatesFromA: [Data] = []
        a.onLocalUpdate = { updatesFromA.append($0) }

        try a.insertNodes([
            .heading(level: 2, [YrsXmlDelta(insert: "Overview")]),
            .paragraph([
                YrsXmlDelta(insert: "Ship "),
                YrsXmlDelta(insert: "fast", attrs: ["bold": [:]]),
            ]),
        ], at: 0)
        try b.applyRemoteUpdates(updatesFromA)

        XCTAssertEqual(b.plainText, "Overview\nShip fast")
        XCTAssertEqual(b.nodes.count, 2)
        XCTAssertEqual(b.nodes[0].attrs["level"]?.intValue, 2)
        XCTAssertEqual(b.nodes[1].children.first?.deltas.last?.isBold, true)

        let relPos = try XCTUnwrap(try b.relativePositionJSON(path: [1, 0], index: 5))
        let uA = try a.insertText("Now: ", path: [1, 0], at: 0, marks: [:])
        let uB = try b.formatText(path: [1, 0], at: 5, length: 4, marks: ["italic": [:]])
        try a.applyRemoteUpdate(uB)
        try b.applyRemoteUpdate(uA)

        XCTAssertEqual(a.nodes, b.nodes)
        XCTAssertEqual(a.plainText, "Overview\nNow: Ship fast")
        let resolved = try XCTUnwrap(try a.resolveRelativePositionJSON(relPos))
        XCTAssertEqual(resolved.path, [1, 0])
        XCTAssertEqual(resolved.index, 10)
        XCTAssertTrue(resolved.isText)
    }
}

private actor ScriptedSocket: SyncSocket {
    var messages: [String]
    /// The writes of each `mutate` message the client sent.
    var mutates: [[String]] = []
    let answers: Bool
    init(_ messages: [String], answers: Bool = true) { (self.messages, self.answers) = (messages, answers) }
    func send(_ message: URLSessionWebSocketTask.Message) async throws {
        guard case let .data(data) = message,
              let msg = try JSONSerialization.jsonObject(with: Data(try decodeWireJson(bytes: data).utf8)) as? [String: Any] else { return }
        if answers, msg["type"] as? String == "subscribe", let ack = msg["ackId"] as? Int, ack > 0 {
            messages.append(#"{"type":"subscribed","ackId":\#(ack)}"#)
        }
        if let writes = msg["mutations"] as? [[String: Any]] { mutates.append(writes.compactMap { $0["clientEventId"] as? String }) }
    }
    func receive() async throws -> URLSessionWebSocketTask.Message {
        for _ in 0 ..< 1000 where messages.isEmpty { try await Task.sleep(for: .milliseconds(5)) }
        if messages.isEmpty { throw URLError(.timedOut) }
        return .string(messages.removeFirst())
    }
    nonisolated func cancel(with closeCode: URLSessionWebSocketTask.CloseCode, reason: Data?) {}
    nonisolated func answers(within _: Duration) async -> Bool { answers }
}

/// `/sync/query` for the partial-paging test: team eng has 40 todo issues `i1`…`i40`;
/// each answer holds `limit` of them after the request's cursor, and a cursor after its last.
private final class StubServer: URLProtocol {
    nonisolated(unsafe) static var failDelta = false
    nonisolated(unsafe) static var bootstrapStarted: XCTestExpectation?
    /// Deltas ask for a snapshot, which takes this long.
    nonisolated(unsafe) static var snapshotDelay: TimeInterval?
    nonisolated(unsafe) static var requests: [[String: Any]] = []
    /// The `Retry-After` of the next answers, each a 503.
    nonisolated(unsafe) static var refusals: [String] = []

    override class func canInit(with _: URLRequest) -> Bool { true }
    override class func canonicalRequest(for request: URLRequest) -> URLRequest { request }

    override func startLoading() {
        if !StubServer.refusals.isEmpty {
            return answer([:], status: 503, headers: ["Retry-After": StubServer.refusals.removeFirst()])
        }
        if request.url?.path == "/sync/bootstrap", let started = StubServer.bootstrapStarted {
            started.fulfill()
            return
        }
        if let delay = StubServer.snapshotDelay {
            if request.url?.path == "/sync/delta" { return answer(["events": [], "headSeq": 1, "rebootstrapRequired": true]) }
            Thread.sleep(forTimeInterval: delay)
            return answer(["rows": [], "headSeq": 1])
        }
        if request.url?.path == "/sync/delta" {
            StubServer.requests.append(["method": request.httpMethod ?? "", "url": request.url?.absoluteString ?? ""])
            if StubServer.failDelta { client?.urlProtocol(self, didFailWithError: URLError(.cannotConnectToHost)) }
            return // Hold the HTTP repair until the handshake cancels it.
        }
        var body = request.httpBody ?? Data()
        if body.isEmpty, let stream = request.httpBodyStream {
            stream.open()
            var buffer = [UInt8](repeating: 0, count: 65536)
            while stream.hasBytesAvailable {
                let n = stream.read(&buffer, maxLength: buffer.count)
                if n <= 0 { break }
                body.append(buffer, count: n)
            }
            stream.close()
        }
        let spec = ((try? JSONSerialization.jsonObject(with: body)) as? [String: Any])?["spec"] as? [String: Any] ?? [:]
        StubServer.requests.append(spec)
        let last = (spec["after"] as? [String: Any])?["lastId"] as? String
        let start = (1 ... 40).first { rid("i\($0)") == last } ?? 0
        let limit = spec["limit"] as? Int ?? 40
        let ids = (start ..< min(40, start + limit)).map { "i\($0 + 1)" }
        let hits: [[String: Any]] = ids.map { id in
            let f = { (v: Any) -> [String: Any] in ["seq": 1, "kind": "scalar", "value": v] }
            let order = Double(id.dropFirst())!
            return ["id": rid(id), "row": [
                "fields": ["teamId": f("eng"), "status": f("todo"), "sortOrder": f(order), "title": f(id)],
                "deletedAt": NSNull(), "recreatedSeq": 1, "syncGroupsSeq": 1, "syncGroups": ["team:eng"], "updatedSeq": 1,
            ] as [String: Any]]
        }
        var page: [String: Any] = ["hits": hits, "hasNext": ids.last != "i40", "headSeq": 1]
        if spec["includeTotal"] as? Bool == true { page["total"] = 40 }
        if let last = ids.last { page["nextCursor"] = ["version": 1, "model": "Issue", "sortValues": [Double(last.dropFirst())!], "lastId": rid(last)] }
        answer(page)
    }

    private func answer(_ body: [String: Any], status: Int = 200, headers: [String: String]? = nil) {
        let data = try! JSONSerialization.data(withJSONObject: body)
        client?.urlProtocol(self, didReceive: HTTPURLResponse(url: request.url!, statusCode: status, httpVersion: nil, headerFields: headers)!, cacheStoragePolicy: .notAllowed)
        client?.urlProtocol(self, didLoad: data)
        client?.urlProtocolDidFinishLoading(self)
    }

    override func stopLoading() {}
}
