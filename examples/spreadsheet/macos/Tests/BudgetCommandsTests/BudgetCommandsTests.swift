import BudgetCommands
import Foundation
import Syncbase
import XCTest

final class BudgetCommandsTests: XCTestCase {
    private static let example = URL(fileURLWithPath: #filePath).deletingLastPathComponent().appendingPathComponent("../../..").standardized

    /// Every case in `command-vectors.json` (the JS `apply` the server runs) expands to the same ops in Swift.
    func testSwiftCommandsMatchTheJSVectors() throws {
        let file = try JSONSerialization.jsonObject(with: Data(contentsOf: Self.example.appendingPathComponent("command-vectors.json"))) as? [String: Any]
        let vectors = try XCTUnwrap(file?["vectors"] as? [[String: Any]])
        XCTAssertGreaterThan(vectors.count, 20)
        let commands = Dictionary(uniqueKeysWithValues: BudgetCommands.all.map { ($0.name, $0) })
        for v in vectors {
            let name = try XCTUnwrap(v["name"] as? String)
            let id = try XCTUnwrap(v["id"] as? String)
            let current = (v["current"] as? [String: Any]).map { fields in
                SyncbaseRow(model: "BudgetRow", id: id, fields: fields.mapValues(Self.value))
            }
            let ctx = SyncbaseCommandContext(model: "BudgetRow", id: id, current: current, payload: Self.value(v["payload"] as Any))
            let ops = try XCTUnwrap(commands[name]).expand(ctx)
            // Through JSON both ways, so 3 and 3.0 compare equal as they do on the wire.
            let got = try JSONSerialization.jsonObject(with: JSONSerialization.data(withJSONObject: ops)) as? NSArray
            XCTAssertEqual(got, v["ops"] as? NSArray, "\(name) \(v["current"] ?? "no row") \(v["payload"] ?? "")")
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

    /// Two clients nudge the same cell of a live room at once; the server's JS settles both and
    /// both nudges count. Opens a fresh room on examples.syncbase.org: `SYNCBASE_LIVE=1 swift test`.
    @MainActor
    func testConcurrentNudgesBothCountInALiveRoom() async throws {
        try XCTSkipUnless(ProcessInfo.processInfo.environment["SYNCBASE_LIVE"] == "1", "set SYNCBASE_LIVE=1 to run against examples.syncbase.org")
        let (_, resp) = try await URLSession.shared.data(from: URL(string: "https://examples.syncbase.org/spreadsheet/")!)
        var c = try XCTUnwrap(URLComponents(url: try XCTUnwrap(resp.url), resolvingAgainstBaseURL: false))
        c.query = nil
        let room = try XCTUnwrap(c.url)
        let lockfile = try Data(contentsOf: Self.example.appendingPathComponent("syncbase.lock.json"))
        func open(_ user: String) async throws -> SyncbaseClient {
            let client = try SyncbaseClient(
                config: SyncbaseClientConfig(baseURL: room, lockfile: lockfile, userId: user, syncGroups: ["sheet:62915d04-96d6-5a27-addf-554a9e6348f9"]),
                commands: BudgetCommands.all
            )
            try await client.connect()
            return client
        }
        let a = try await open("elena"), b = try await open("marcus")
        let line = "bf45ae47-6032-5957-abd4-9d16e3fa9ffa" // stableId("r07")
        let q3 = { (c: SyncbaseClient) in c.row("BudgetRow", line)?["q3"]?.doubleValue }
        let start = try XCTUnwrap(q3(a))

        try a.runCommand("adjustQuarter", model: "BudgetRow", id: line, payload: ["quarter": "q3", "delta": 5000])
        try b.runCommand("adjustQuarter", model: "BudgetRow", id: line, payload: ["quarter": "q3", "delta": -2000])
        XCTAssertEqual(q3(a), start + 5000, "predicted at once")
        XCTAssertEqual(q3(b), start - 2000, "predicted at once")

        let deadline = Date().addingTimeInterval(20)
        while (a.pendingCount + b.pendingCount > 0 || q3(a) != start + 3000 || q3(b) != start + 3000), Date() < deadline {
            try await Task.sleep(nanoseconds: 100_000_000)
        }
        XCTAssertEqual(q3(a), start + 3000)
        XCTAssertEqual(q3(b), start + 3000)
        XCTAssertEqual(a.rejections + b.rejections, [])
        print("live room \(room.absoluteString): r07.q3 \(start) -> \(q3(a) ?? -1) on both clients")
        a.disconnect()
        b.disconnect()
    }
}
