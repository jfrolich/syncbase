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

    private func client(_ made: Workspace, _ user: String, storage: URL? = nil, token: (@Sendable () async throws -> String)? = nil) throws -> SyncbaseClient {
        let client = try SyncbaseClient(config: SyncbaseClientConfig(
            baseURL: URL(string: made.url)!, schemaJSON: made.schemaJson, userId: user, tokenProvider: token, syncGroups: ["team:a", "team:b"], storageDirectory: storage, schemaVersion: 2,
            commandsJSON: #"[{"name":"vote","model":"Task","op":{"kind":"serverOnly"}},{"name":"ask","model":"Line","op":{"kind":"serverOnly"}}]"#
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

    func testAReopenedClientShowsWhatTheUserMaySeeNow() async throws {
        let dir = FileManager.default.temporaryDirectory.appendingPathComponent(UUID().uuidString)
        defer { try? FileManager.default.removeItem(at: dir) }
        let made = try await workspace()
        let ann = try client(made, "ann")
        let secret = id(), changed = id(), deleted = id(), moved = id(), written = id(), paged = id()
        try ann.create("Task", id: secret, fields: ["title": "b"], syncGroups: ["team:b"])
        for card in [changed, deleted, moved] { try ann.create("Card", id: card, fields: ["title": "old", "list": "todo"], syncGroups: ["team:a"]) }
        try ann.create("Card", id: paged, fields: ["title": "old", "list": "page"], syncGroups: ["team:a"])
        try await ann.connect()
        try await until("confirmed") { ann.pendingCount == 0 }
        let todo = SyncbaseSlice(model: "Card", field: "list", value: "todo")
        do {
            let bob = try client(made, "bob", storage: dir)
            try await bob.connect()
            try await bob.loadSlice(todo)
            try await bob.loadQuery(SyncbaseQuery("Card").where("list", "page").limit(5))
            try bob.create("Card", id: written, fields: ["title": "by bob", "list": "done"], syncGroups: ["team:a"])
            try await until("confirmed") { bob.pendingCount == 0 }
            XCTAssertNotNil(bob.row("Task", secret))
            bob.disconnect()
        }
        for card in [changed, written, paged] { try ann.update("Card", id: card, fields: ["title": "changed"]) }
        try ann.delete("Card", id: deleted)
        try ann.write(["op": "patch", "model": "Card", "id": moved, "fields": [String: Any](), "syncGroups": ["team:b"]])
        try await until("confirmed") { ann.pendingCount == 0 }
        _ = try await Self.post("/\(made.id)/groups?user=bob&groups=team:a")
        do {
            let bob = try client(made, "bob", storage: dir)
            XCTAssertNotNil(bob.row("Task", secret), "offline it shows what it saved")
            try await bob.connect()
            for gone in [bob.row("Task", secret), bob.row("Card", deleted), bob.row("Card", moved)] { XCTAssertNil(gone) }
            for card in [changed, written, paged] { XCTAssertEqual(bob.row("Card", card)?["title"]?.stringValue, "changed") }
            let entered = id()
            try ann.create("Card", id: entered, fields: ["title": "new", "list": "todo"], syncGroups: ["team:a"])
            try await until("a row that enters the list") { bob.row("Card", entered) != nil }
            bob.disconnect()
        }
        _ = try await Self.post("/\(made.id)/groups?user=bob&groups=team:a,team:b")
        let bob = try client(made, "bob", storage: dir)
        try await bob.connect()
        XCTAssertNotNil(bob.row("Task", secret))
        XCTAssertNotNil(bob.row("Card", moved), "the lists come with the rows of the new group")
        XCTAssertNil(bob.row("Card", deleted))
    }

    func testLoadingAListTwiceWaitsForItsRowsBothTimes() async throws {
        let made = try await workspace()
        let ann = try client(made, "ann"), bob = try client(made, "bob")
        let card = id()
        try ann.create("Card", id: card, fields: ["title": "c", "list": "todo"], syncGroups: ["team:a"])
        try await ann.connect()
        try await until("confirmed") { ann.pendingCount == 0 }
        try await bob.connect()
        let loads = (0 ..< 2).map { _ in
            Task {
                try await bob.loadSlice(SyncbaseSlice(model: "Card", field: "list", value: "todo"))
                return bob.row("Card", card) != nil
            }
        }
        for load in loads { let there = try await load.value; XCTAssertTrue(there) }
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

    func testARoomShowsAnAnswerAsItIsWrittenAndIsFreeOnceClosed() async throws {
        let made = try await workspace()
        let ann = try client(made, "ann"), bob = try client(made, "bob")
        try await ann.connect()
        try await bob.connect()
        for n in 0 ..< 5 { try ann.create("Task", id: id(), fields: ["title": .string("t\(n)")], syncGroups: ["team:a"]) }
        let chat = id(), other = id(), line = id()
        try ann.create("Chat", id: chat, fields: ["title": "one"], syncGroups: ["team:a"])
        try await until("the chat") { bob.row("Chat", chat) != nil }

        let theirs = try ann.openRoom("chat:\(chat)")
        var mine: SyncbaseClient? = try bob.openRoom("chat:\(chat)")
        XCTAssertTrue(try bob.openRoom("chat:\(chat)") === mine)
        let elsewhere = try bob.openRoom("chat:\(other)")
        XCTAssertThrowsError(try bob.openRoom("nothing:\(chat)"))
        XCTAssertThrowsError(try bob.create("Line", id: id(), fields: ["chatId": .string(chat)]))
        try theirs.create("Line", id: line, fields: ["chatId": .string(chat), "text": "?"])
        var lines: SyncbaseLiveQuery<SyncbaseRow>? = mine!.liveQuery(SyncbaseQuery("Line"))
        func text() -> String? { lines?.rows.first?["text"]?.stringValue }
        try await until("the line") { text() == "?" && theirs.pendingCount == 0 }
        theirs.setAwareness(Data("typing".utf8), channel: "typing")
        try await until("presence in the room") { mine!.peers(channel: "typing").map(\.userId) == ["ann"] }
        XCTAssertEqual(bob.peers(channel: "typing"), [])

        try theirs.runCommand("ask", model: "Line", id: line, payload: .object([:]))
        try await until("the preview") { text() == "Hell" }
        XCTAssertEqual(mine!.row("Line", line)?["text"], "Hell")
        XCTAssertEqual(try mine!.rows(SyncbaseQuery("Line").select(["chatId"])).first?["text"], nil)
        _ = try await Self.post("/\(made.id)/finish")
        try await until("the answer") { text() == "Hello" && theirs.row("Line", line)?["text"] == "Hello" }
        XCTAssertEqual(elsewhere.rowCount("Line"), 0)

        // The workspace goes on by its own cursor, below that of the room.
        for n in 0 ..< 3 { try ann.create("Task", id: id(), fields: ["title": .string("u\(n)")], syncGroups: ["team:a"]) }
        try await until("the workspace") { bob.rowCount("Task") == 8 }

        weak var freed = mine
        bob.closeRoom("chat:\(chat)")
        XCTAssertEqual(mine!.connectionState, .connected)
        try mine!.update("Line", id: line, fields: ["text": "last"])
        bob.closeRoom("chat:\(chat)")
        try await until("the last write") { theirs.row("Line", line)?["text"] == "last" && mine!.connectionState == .disconnected }
        mine = nil
        lines = nil
        try await until("the room is free") { freed == nil }
        let again = try bob.openRoom("chat:\(chat)")
        try await until("the room again") { again.row("Line", line)?["text"] == "last" }

        bob.disconnect()
        XCTAssertEqual(again.connectionState, .disconnected)
        try theirs.update("Line", id: line, fields: ["text": "while away"])
        try await bob.connect()
        try await until("the room after a reconnect") { again.row("Line", line)?["text"] == "while away" }
    }

    func testARoomIsEmptyOnceAccessEnds() async throws {
        let made = try await workspace()
        let ann = try client(made, "ann"), bob = try client(made, "bob")
        try await ann.connect()
        try await bob.connect()
        let key = "chat:\(id())"
        let theirs = try ann.openRoom(key), mine = try bob.openRoom(key)
        try theirs.create("Line", id: id(), fields: ["chatId": .string(String(key.dropFirst(5))), "text": "secret"])
        try await until("the line") { mine.rowCount("Line") == 1 }
        _ = try await Self.post("/\(made.id)/close?user=bob&room=\(key)")
        try await until("access ends") { mine.isRevoked && mine.rowCount("Line") == 0 }
        XCTAssertThrowsError(try mine.create("Line", id: id(), fields: ["text": "late"]))
        XCTAssertEqual(bob.connectionState, .connected)
        XCTAssertFalse(theirs.isRevoked)
        // Refused at the door this time.
        let again = try bob.openRoom(key)
        XCTAssertFalse(again === mine)
        try await until("the refusal") { again.isRevoked }
    }

    func testAClientFollowsAServerThatStartedOver() async throws {
        let made = try await workspace()
        let ann = try client(made, "ann")
        try await ann.connect()
        for n in 0 ..< 5 { try ann.create("Task", id: id(), fields: ["title": .string("t\(n)")], syncGroups: ["team:a"]) }
        try await until("the writes") { ann.pendingCount == 0 }
        _ = try await Self.post("/\(made.id)/reset")
        try await until("the empty workspace") { ann.connectionState == .connected && ann.rowCount("Task") == 0 }
        let bob = try client(made, "bob")
        try await bob.connect()
        try bob.create("Task", id: id(), fields: ["title": "new"], syncGroups: ["team:a"])
        try await until("its first write") { ann.rowCount("Task") == 1 }
    }

    func testAClientGoesOnWithANewToken() async throws {
        actor Backend {
            var asked = 0
            func token() -> String {
                asked += 1
                return "until:\(Int(Date().timeIntervalSince1970 * 1000) + (asked == 1 ? 1500 : 3_600_000))"
            }
        }
        let made = try await workspace(), backend = Backend()
        let ann = try client(made, "ann", token: { await backend.token() })
        try await ann.connect()
        let room = try ann.openRoom("chat:\(id())")
        try await until("the room") { room.connectionState == .connected }
        var asked = await backend.asked
        XCTAssertEqual(asked, 1)
        try await Task.sleep(for: .seconds(1.6))
        let task = id()
        try ann.create("Task", id: task, fields: ["title": "later"], syncGroups: ["team:a"])
        try await until("the write is confirmed") { ann.pendingCount == 0 && ann.connectionState == .connected && room.connectionState == .connected }
        asked = await backend.asked
        XCTAssertEqual(asked, 2)
        XCTAssertEqual(ann.rejections, [])
    }
}

private extension SyncbaseClient {
    func rowCount(_ model: String) -> Int { (try? rows(SyncbaseQuery(model)).count) ?? -1 }
}
