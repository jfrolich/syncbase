import Foundation
import XCTest
@testable import Syncbase

/// Clients against the real servers of `scripts/native-test-server.ts`, which `scripts/test-swift.sh` starts.
@MainActor
final class LiveServerTests: XCTestCase {
    private struct Workspace: Decodable { let id: Int; let url: String; let schemaJson: String }

    nonisolated private static func post(_ path: String) async throws -> Data {
        guard let server = ProcessInfo.processInfo.environment["SYNCBASE_TEST_SERVER"] else {
            throw XCTSkip("run scripts/test-swift.sh: it starts the server of these tests")
        }
        var request = URLRequest(url: URL(string: server + path)!)
        request.httpMethod = "POST"
        return try await URLSession.shared.data(for: request).0
    }

    private func workspace() async throws -> Workspace {
        try JSONDecoder().decode(Workspace.self, from: try await Self.post("/new/standalone"))
    }

    private func client(_ made: Workspace, _ user: String) throws -> SyncbaseClient {
        let client = try SyncbaseClient(config: SyncbaseClientConfig(
            baseURL: URL(string: made.url)!, schemaJSON: made.schemaJson, userId: user, syncGroups: ["team:a", "team:b"], schemaVersion: 2,
            commandsJSON: #"[{"name":"vote","model":"Task","op":{"kind":"serverOnly"}}]"#
        ))
        addTeardownBlock { await client.disconnect() }
        return client
    }

    private func id() -> String { UUID().uuidString.lowercased() }

    private func until(_ what: String, _ done: () -> Bool) async throws {
        for _ in 0 ..< 1000 {
            if done() { return }
            try await Task.sleep(for: .milliseconds(10))
        }
        XCTFail("timed out waiting: \(what)")
        throw URLError(.timedOut)
    }

    func testWritesAreConfirmedOrRefusedAndTheirRowsFollowed() async throws {
        let made = try await workspace()
        let ann = try client(made, "ann"), bob = try client(made, "bob")
        let task = id()
        try ann.create("Task", id: task, fields: ["title": "one", "votes": 0], syncGroups: ["team:a"])
        try await ann.connect()
        try await until("the offline write is confirmed") { ann.pendingCount == 0 }
        try await bob.connect()
        try bob.runCommand("vote", model: "Task", id: task, payload: 3)
        try await until("the vote") { ann.row("Task", task)?["votes"]?.intValue == 3 && bob.pendingCount == 0 }
        let refused = try ann.update("Task", id: task, fields: ["title": "forbidden"])
        try await until("the refusal") { ann.rejections == [SyncbaseRejection(clientEventId: refused, reason: "forbidden title")] }

        // Each write asks to send what waits, and a server takes 500 in one message.
        let cards = (0 ..< 1203).map { _ in id() }
        for card in cards { try ann.create("Card", id: card, fields: ["title": "c", "list": "x"], syncGroups: ["team:a"]) }
        try await until("all are confirmed") { ann.pendingCount == 0 }
        XCTAssertEqual(ann.rejections.count, 1)
        try bob.update("Card", id: cards[0], fields: ["title": "by bob"])
        try await until("bob's change") { ann.row("Card", cards[0])?["title"]?.stringValue == "by bob" }
    }

    func testANewSnapshotKeepsTheRowsOfPartialModels() async throws {
        let made = try await workspace()
        let ann = try client(made, "ann"), bob = try client(made, "bob")
        let task = id(), written = id()
        try ann.create("Task", id: task, fields: ["title": "gone"], syncGroups: ["team:a"])
        try ann.create("Card", id: written, fields: ["title": "ann's", "list": "x"], syncGroups: ["team:a"])
        try await ann.connect()
        try await bob.connect()
        let pages = (0 ..< 3).map { _ in id() }
        for (i, page) in pages.enumerated() { try bob.create("Card", id: page, fields: ["title": .string("p\(i)"), "list": "y"], syncGroups: ["team:a"]) }
        try await until("confirmed") { ann.pendingCount == 0 && bob.pendingCount == 0 }
        let page = ann.liveQuery(SyncbaseQuery("Card").where("list", "y").orderBy("title").limit(2).withTotal())
        try await until("the page") { page.rows.count == 2 && !page.isLoading }

        ann.disconnect()
        try bob.update("Card", id: written, fields: ["title": "by bob"])
        try bob.delete("Task", id: task)
        try bob.delete("Card", id: pages[2])
        try await until("confirmed") { bob.pendingCount == 0 }
        _ = try await Self.post("/\(made.id)/flush")
        let last = id()
        try bob.create("Task", id: last, fields: ["title": "after"], syncGroups: ["team:a"])
        try await until("confirmed") { bob.pendingCount == 0 }
        try await ann.connect()
        XCTAssertNil(ann.row("Task", task))
        XCTAssertNotNil(ann.row("Task", last))
        XCTAssertEqual(ann.row("Card", written)?["title"]?.stringValue, "by bob")
        XCTAssertEqual(page.rows.map { $0["title"]?.stringValue }, ["p0", "p1"])
        try await until("the page is asked again") { !page.isLoading }
        XCTAssertEqual(page.total, 2)
    }
}
