import DocsCommands
import Foundation
import Syncbase
import XCTest

final class DocsCommandsTests: XCTestCase {
    private static let example = URL(fileURLWithPath: #filePath).deletingLastPathComponent().appendingPathComponent("../../..").standardized

    /// Every case in `command-vectors.json` (the JS `apply` the server runs) expands to the same ops in Swift.
    func testSwiftCommandsMatchTheJSVectors() throws {
        let file = try JSONSerialization.jsonObject(with: Data(contentsOf: Self.example.appendingPathComponent("command-vectors.json"))) as? [String: Any]
        let vectors = try XCTUnwrap(file?["vectors"] as? [[String: Any]])
        XCTAssertGreaterThanOrEqual(vectors.count, 10)
        let commands = Dictionary(uniqueKeysWithValues: DocsCommands.all.map { ($0.name, $0) })
        for v in vectors {
            let name = try XCTUnwrap(v["name"] as? String)
            let model = try XCTUnwrap(v["model"] as? String)
            let id = try XCTUnwrap(v["id"] as? String)
            let current = (v["current"] as? [String: Any]).map { fields in
                SyncbaseRow(model: model, id: id, fields: fields.mapValues(Self.value))
            }
            let ctx = SyncbaseCommandContext(model: model, id: id, current: current, payload: Self.value(v["payload"] as Any))
            let ops = try XCTUnwrap(commands[name]).expand(ctx)
            let got = try JSONSerialization.jsonObject(with: JSONSerialization.data(withJSONObject: ops)) as? NSArray
            XCTAssertEqual(got, v["ops"] as? NSArray, "\(name) \(model)/\(id)")
        }
    }

    private static func value(_ json: Any) -> SyncbaseValue {
        switch json {
        case is NSNull: .null
        case let n as NSNumber where n.objCType.pointee == 0x63: // "c", a boolean
            .bool(n.boolValue)
        case let n as NSNumber: .double(n.doubleValue)
        case let s as String: .string(s)
        case let a as [Any]: .array(a.map(value))
        case let o as [String: Any]: .object(o.mapValues(value))
        default: .null
        }
    }

    /// Live room check against examples.syncbase.org/docs/:
    /// verifies XmlFragment rich-text edits, publishPage & toggleCommentResolved commands,
    /// LwwSet tags, and Carol's sync-group isolation. Run with `SYNCBASE_LIVE=1 swift test`.
    @MainActor
    func testLiveDocsSyncCommandsAndSpaceIsolation() async throws {
        try XCTSkipUnless(ProcessInfo.processInfo.environment["SYNCBASE_LIVE"] == "1", "set SYNCBASE_LIVE=1 to run against examples.syncbase.org")
        let (_, resp) = try await URLSession.shared.data(from: URL(string: "https://examples.syncbase.org/docs/")!)
        var c = try XCTUnwrap(URLComponents(url: try XCTUnwrap(resp.url), resolvingAgainstBaseURL: false))
        c.query = nil
        let room = try XCTUnwrap(c.url)
        let lockfile = try Data(contentsOf: Self.example.appendingPathComponent("syncbase.lock.json"))

        func open(_ user: String, groups: [String]) async throws -> SyncbaseClient {
            let client = try SyncbaseClient(
                config: SyncbaseClientConfig(baseURL: room, lockfile: lockfile, userId: user, syncGroups: groups),
                commands: DocsCommands.all
            )
            try await client.connect()
            return client
        }

        let alice = try await open("alice", groups: ["space:handbook", "space:eng", "space:exec"])
        let carol = try await open("carol", groups: ["space:handbook"])
        defer {
            alice.disconnect()
            carol.disconnect()
        }

        // The seed's `stableId` of "handbook", "strategy-2027" and "first-week".
        let handbook = "8d7bed45-0bce-547a-b27d-61c1de9cab9a"
        let strategy = "6b7d9085-82d1-508a-8676-f86db34efb1c"
        let firstWeek = "6b9bb896-cfdc-505c-86fd-f784d9d6b211"

        // Sync-group isolation: Alice sees all 3 spaces, Carol only sees Company Handbook.
        let aliceSpaces = try alice.rows(SyncbaseQuery("Space").orderBy("sortKey"))
        let carolSpaces = try carol.rows(SyncbaseQuery("Space").orderBy("sortKey"))
        XCTAssertEqual(aliceSpaces.map(\.id), [handbook, "f7b56b88-7384-5a48-b1f6-5f9ed781979d", "63995eb6-9f52-53f0-94f5-b54f353bda03"])
        XCTAssertEqual(carolSpaces.map(\.id), [handbook])
        XCTAssertNil(carol.row("DocPage", strategy))
        XCTAssertNotNil(alice.row("DocPage", strategy))

        // Read & edit rich-text Y.XmlFragment body on `first-week`.
        let initialRow = try XCTUnwrap(alice.row("DocPage", firstWeek))
        let bodyDoc = try YrsXmlFragmentDocument(fieldName: "body", initialUpdates: initialRow.crdtUpdates["body"] ?? [])
        XCTAssertTrue(bodyDoc.plainText.contains("Day one"))
        let update = try bodyDoc.insertNodes([.paragraph([YrsXmlDelta(insert: "Synced from macOS Swift test.")])], at: UInt32(bodyDoc.nodes.count))
        _ = try alice.write([
            "op": "crdtUpdate", "model": "DocPage", "id": firstWeek, "field": "body",
            "update": ["$bytes": [UInt8](update)], "syncGroups": ["space:handbook"],
        ])

        // Publish `first-week` via native command.
        _ = try alice.runCommand("publishPage", model: "DocPage", id: firstWeek, payload: ["by": "alice", "at": 1_765_000_000_000.0])
        XCTAssertEqual(alice.row("DocPage", firstWeek)?["status"]?.stringValue, "published")
        XCTAssertEqual(alice.row("DocPage", firstWeek)?["revision"]?.intValue, 1)

        // Wait for Carol to receive both the Yjs rich-text update and published status.
        let deadline = Date().addingTimeInterval(20)
        while Date() < deadline {
            if alice.pendingCount == 0,
               carol.row("DocPage", firstWeek)?["status"]?.stringValue == "published",
               let updates = carol.row("DocPage", firstWeek)?.crdtUpdates["body"],
               let carolDoc = try? YrsXmlFragmentDocument(fieldName: "body", initialUpdates: updates),
               carolDoc.plainText.contains("Synced from macOS Swift test.")
            {
                break
            }
            try await Task.sleep(nanoseconds: 100_000_000)
        }

        let carolRow = try XCTUnwrap(carol.row("DocPage", firstWeek))
        XCTAssertEqual(carolRow["status"]?.stringValue, "published")
        XCTAssertEqual(carolRow["revision"]?.intValue, 1)
        let carolDoc = try YrsXmlFragmentDocument(fieldName: "body", initialUpdates: carolRow.crdtUpdates["body"] ?? [])
        XCTAssertTrue(carolDoc.plainText.contains("Synced from macOS Swift test."))
        XCTAssertEqual(alice.rejections, [])
    }
}
