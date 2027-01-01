import Foundation
import XCTest
@testable import Syncbase

/// A real socket whose first answer waits for `answer`.
private final class SlowSocket: SyncSocket, @unchecked Sendable {
    let task: URLSessionWebSocketTask
    let asked = XCTestExpectation(description: "the hello went out")
    let (gate, answer) = AsyncStream<Void>.makeStream()

    init(_ task: URLSessionWebSocketTask) {
        self.task = task
        task.resume()
    }

    func send(_ message: URLSessionWebSocketTask.Message) async throws { try await task.send(message) }

    func receive() async throws -> URLSessionWebSocketTask.Message {
        asked.fulfill()
        for await _ in gate {}
        return try await task.receive()
    }

    func cancel(with closeCode: URLSessionWebSocketTask.CloseCode, reason: Data?) { task.cancel(with: closeCode, reason: reason) }
    func answers(within limit: Duration) async -> Bool { await task.answers(within: limit) }
}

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

    private func client(_ made: Workspace, _ user: String, groups: [String]? = ["team:a", "team:b"], storage: URL? = nil, version: UInt32 = 2, token: (@Sendable () async throws -> String)? = nil, memory: Bool = false) throws -> SyncbaseClient {
        let client = try SyncbaseClient(config: SyncbaseClientConfig(
            baseURL: URL(string: made.url)!, schemaJSON: made.schemaJson, userId: user, tokenProvider: token, syncGroups: groups, storageDirectory: storage, schemaVersion: version,
            commandsJSON: #"[{"name":"vote","model":"Task","op":{"kind":"serverOnly"}},{"name":"ask","model":"Line","op":{"kind":"serverOnly"}}]"#,
            keepsRowsInMemory: memory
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
            let list = bob.liveQuery(SyncbaseQuery("Card").where("list", "todo"))
            XCTAssertEqual(list.rows.count, 3)
            try await bob.connect()
            XCTAssertEqual(list.rows.map { $0["title"]?.stringValue }, ["changed"])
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

    func testAnEditMadeBeforeTheAppWasKilledIsSentWhenItRunsAgain() async throws {
        let dir = FileManager.default.temporaryDirectory.appendingPathComponent(UUID().uuidString)
        defer { try? FileManager.default.removeItem(at: dir) }
        let made = try await workspace()
        let ann = try client(made, "ann"), task = id()
        try await ann.connect()
        try ann.create("Task", id: task, fields: ["title": "old", "votes": 0], syncGroups: ["team:a"])
        try await until("confirmed") { ann.pendingCount == 0 }
        let bob = try client(made, "bob", storage: dir)
        try await bob.connect()
        bob.disconnect()
        try bob.update("Task", id: task, fields: ["title": "by bob"])
        try bob.runCommand("vote", model: "Task", id: task, payload: 2)
        // `bob` still runs: a killed app closes nothing.
        let again = try client(made, "bob", storage: dir)
        XCTAssertEqual(again.pendingCount, 2)
        XCTAssertEqual(again.row("Task", task)?["title"]?.stringValue, "by bob")
        try await again.connect()
        try await until("ann has both") { ann.row("Task", task)?["title"]?.stringValue == "by bob" && ann.row("Task", task)?["votes"]?.intValue == 2 }
        try await until("confirmed") { again.pendingCount == 0 }
    }

    func testClearAndANewSchemaVersionDropUnsentEditsAndReportThem() async throws {
        let dir = FileManager.default.temporaryDirectory.appendingPathComponent(UUID().uuidString)
        defer { try? FileManager.default.removeItem(at: dir) }
        let made = try await workspace()
        let bob = try client(made, "bob", storage: dir), task = id(), card = id()
        try bob.create("Task", id: task, fields: ["title": "saved"], syncGroups: ["team:a"])
        try bob.create("Card", id: card, fields: ["title": "saved", "list": "todo"], syncGroups: ["team:a"])
        try await bob.connect()
        try await until("confirmed") { bob.pendingCount == 0 }
        let todo = SyncbaseSlice(model: "Card", field: "list", value: "todo")
        try await bob.loadSlice(todo)
        bob.disconnect()
        let unsent = try bob.update("Task", id: task, fields: ["title": "unsent"])
        try bob.createOverlay(name: "draft", fromOptimistic: true)
        let load = Task { try await bob.loadSlice(SyncbaseSlice(model: "Card", field: "list", value: "other")) }
        try await bob.clear()
        if case .success = await load.result { XCTFail("rows loaded into a cleared replica") }
        XCTAssertEqual(bob.rejections.map(\.clientEventId), [unsent])
        XCTAssertEqual(try bob.listOverlays(), [], "the draft held the unsent edit")
        XCTAssertNil(bob.row("Task", task))

        // The next user of the device, on the same directory.
        let carol = try client(made, "carol", storage: dir)
        XCTAssertEqual(carol.pendingCount, 0)
        XCTAssertNil(carol.row("Task", task))
        try await carol.connect()
        XCTAssertEqual(carol.row("Task", task)?["title"]?.stringValue, "saved")
        XCTAssertNil(carol.row("Card", card), "the list of the last user")
        carol.disconnect()
        let old = try carol.update("Task", id: task, fields: ["title": "of version 2"])
        let updated = try client(made, "carol", storage: dir, version: 3)
        XCTAssertEqual(updated.pendingCount, 0)
        XCTAssertEqual(updated.rejections.map(\.clientEventId), [old])
        XCTAssertEqual(updated.row("Task", task)?["title"]?.stringValue, "saved")
    }

    func testWhatAClientSavedIsOnlyForItsUserUntilItIsCleared() async throws {
        let dir = FileManager.default.temporaryDirectory.appendingPathComponent(UUID().uuidString)
        defer { try? FileManager.default.removeItem(at: dir) }
        let made = try await workspace(), name = "zoë+1 100%", task = id()
        let zoe = try client(made, name, storage: dir)
        try await zoe.connect()
        try zoe.create("Task", id: task, fields: ["title": "saved"], syncGroups: ["team:a"])
        try await until("confirmed") { zoe.pendingCount == 0 }
        zoe.disconnect()
        try zoe.update("Task", id: task, fields: ["title": "unsent"])
        func assertRefused(_ error: any Error) {
            guard case SyncbaseError.otherUser = error else { return XCTFail("\(error)") }
            XCTAssertTrue("\(error)".contains("clear"))
        }
        XCTAssertThrowsError(try client(made, "carol", storage: dir), "", assertRefused)
        // The owner cannot be read for a while.
        let owner = dir.appendingPathComponent("owner").path
        try FileManager.default.setAttributes([.posixPermissions: 0], ofItemAtPath: owner)
        XCTAssertThrowsError(try client(made, name, storage: dir))
        try FileManager.default.setAttributes([.posixPermissions: 0o600], ofItemAtPath: owner)
        let again = try client(made, name, storage: dir)
        XCTAssertEqual(again.pendingCount, 1)
        XCTAssertEqual(again.row("Task", task)?["title"]?.stringValue, "unsent")

        // Cleared for the refused user, without a client.
        try SyncbaseClient.clear(storageDirectory: dir)
        let carol = try client(made, "carol", storage: dir)
        XCTAssertEqual([carol.rowCount("Task"), carol.pendingCount], [0, 0])
        try await carol.connect()
        XCTAssertEqual(carol.row("Task", task)?["title"]?.stringValue, "saved")

        // Cleared by the client itself: it saves nothing before it connects, and not once the next user came.
        try await carol.clear()
        func write(_ client: SyncbaseClient) throws { try client.create("Task", id: id(), fields: ["title": "t"], syncGroups: ["team:a"]) }
        XCTAssertThrowsError(try write(carol))
        try write(try client(made, "dan", storage: dir))
        do { try await carol.connect(); XCTFail("connected") } catch { assertRefused(error) }
        XCTAssertThrowsError(try write(carol))
        XCTAssertEqual(try client(made, "dan", storage: dir).pendingCount, 1)

        // The app was killed after it deleted the owner, before the rest.
        try FileManager.default.removeItem(at: dir.appendingPathComponent("owner"))
        XCTAssertEqual(try client(made, "eve", storage: dir).pendingCount, 0)
    }

    func testAnAnswerThatCoversFewerGroupsThanTheConnectionIsNotUsed() async throws {
        let made = try await workspace()
        let ann = try client(made, "ann"), bob = try client(made, "bob")
        try await ann.connect()
        try await bob.connect()
        let hidden = id(), missed = id()
        try ann.create("Card", id: hidden, fields: ["title": "c", "list": "todo"], syncGroups: ["team:b"])
        try await until("confirmed") { ann.pendingCount == 0 }
        func answerLess(_ path: String) async throws {
            _ = try await Self.post("/\(made.id)/groups?user=bob&groups=team:a&once=\(path)")
        }
        let todo = SyncbaseSlice(model: "Card", field: "list", value: "todo")
        try await answerLess("partial-batch")
        try await bob.loadSlice(todo)
        XCTAssertNotNil(bob.row("Card", hidden))
        try await answerLess("query")
        let total = try await bob.loadQuery(SyncbaseQuery("Card").where("title", "c").limit(5).withTotal())
        XCTAssertEqual(total, 1)

        bob.disconnect()
        try ann.create("Task", id: missed, fields: ["title": "t"], syncGroups: ["team:b"])
        try await until("confirmed") { ann.pendingCount == 0 }
        try await answerLess("delta")
        try? await bob.connect()
        try await until("it connects again by itself") { bob.connectionState == .connected && bob.lastError == nil }
        XCTAssertNotNil(bob.row("Task", missed))
    }

    func testAListLoadedWhileTheServerAnswersTheHelloIsFollowed() async throws {
        let made = try await workspace()
        let ann = try client(made, "ann"), bob = try client(made, "bob")
        try await ann.connect()
        try await bob.connect()
        bob.disconnect()
        let url = made.url.replacingOccurrences(of: "http", with: "ws") + "/sync/ws?clientId=slow&schemaVersion=2&user=bob"
        let socket = SlowSocket(URLSession.shared.webSocketTask(with: URL(string: url)!))
        let opening = Task { try await bob.openSocket(socket) }
        await fulfillment(of: [socket.asked], timeout: 5)
        let load = Task { try await bob.loadSlice(SyncbaseSlice(model: "Card", field: "list", value: "todo")) }
        try await Task.sleep(for: .milliseconds(100))
        socket.answer.finish()
        try await opening.value
        try await load.value
        let card = id()
        try ann.create("Card", id: card, fields: ["title": "later", "list": "todo"], syncGroups: ["team:a"])
        try await until("the later row") { bob.row("Card", card) != nil }
    }

    func testAClientThatNamesNoGroupsSyncsAllTheUserHas() async throws {
        let made = try await workspace()
        let ann = try client(made, "ann"), every = try client(made, "bob", groups: nil), open = try client(made, "carl", groups: [])
        let shown = id(), later = id()
        try ann.create("Task", id: shown, fields: ["title": "for everyone"], syncGroups: [])
        try ann.create("Task", id: id(), fields: ["title": "a"], syncGroups: ["team:a"])
        try await ann.connect()
        try await until("confirmed") { ann.pendingCount == 0 }
        try await every.connect()
        try await open.connect()
        try ann.create("Task", id: later, fields: ["title": "b"], syncGroups: ["team:b"])
        try await until("the later row") { every.row("Task", later) != nil }
        XCTAssertEqual(try every.rows(SyncbaseQuery("Task")).count, 3)
        XCTAssertEqual(try open.rows(SyncbaseQuery("Task")).map(\.id), [shown])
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

    func testAScopeShowsAnAnswerAsItIsWrittenAndIsFreeOnceClosed() async throws {
        let made = try await workspace()
        let ann = try client(made, "ann"), bob = try client(made, "bob")
        try await ann.connect()
        try await bob.connect()
        for n in 0 ..< 5 { try ann.create("Task", id: id(), fields: ["title": .string("t\(n)")], syncGroups: ["team:a"]) }
        let chat = id(), other = id(), line = id()
        try ann.create("Chat", id: chat, fields: ["title": "one"], syncGroups: ["team:a"])
        try await until("the chat") { bob.row("Chat", chat) != nil }

        let theirs = try ann.openScope("chat:\(chat)")
        var mine: SyncbaseClient? = try bob.openScope("chat:\(chat)")
        XCTAssertTrue(try bob.openScope("chat:\(chat)") === mine)
        let elsewhere = try bob.openScope("chat:\(other)")
        XCTAssertThrowsError(try bob.openScope("nothing:\(chat)"))
        XCTAssertThrowsError(try bob.create("Line", id: id(), fields: ["chatId": .string(chat)]))
        try theirs.create("Line", id: line, fields: ["chatId": .string(chat), "text": "?"])
        var lines: SyncbaseLiveQuery<SyncbaseRow>? = mine!.liveQuery(SyncbaseQuery("Line"))
        func text() -> String? { lines?.rows.first?["text"]?.stringValue }
        try await until("the line") { text() == "?" && theirs.pendingCount == 0 }
        theirs.setAwareness(Data("typing".utf8), channel: "typing")
        try await until("presence in the scope") { mine!.peers(channel: "typing").map(\.userId) == ["ann"] }
        XCTAssertEqual(bob.peers(channel: "typing"), [])

        let changes = mine!.trackChanges(), delayed = mine!.trackChanges()
        XCTAssertTrue(changes.take().reset && delayed.take().reset)
        try theirs.runCommand("ask", model: "Line", id: line, payload: .object([:]))
        try await until("the preview") { text() == "Hell" }
        // `ask` patched the row before streaming. The refresh must include the preview.
        XCTAssertEqual(changes.take().rows, ["Line": [line: .refresh]])
        XCTAssertEqual(mine!.row("Line", line)?["text"], "Hell")
        XCTAssertEqual(try mine!.rows(SyncbaseQuery("Line").select(["chatId"])).first?["text"], nil)
        _ = try await Self.post("/\(made.id)/finish")
        try await until("the answer") { text() == "Hello" && theirs.row("Line", line)?["text"] == "Hello" }
        XCTAssertEqual(changes.take().rows, ["Line": [line: .refresh]])
        XCTAssertEqual(delayed.take().rows, ["Line": [line: .refresh]])
        XCTAssertEqual(elsewhere.rowCount("Line"), 0)

        // The workspace goes on by its own cursor, below that of the scope.
        for n in 0 ..< 3 { try ann.create("Task", id: id(), fields: ["title": .string("u\(n)")], syncGroups: ["team:a"]) }
        try await until("the workspace") { bob.rowCount("Task") == 8 }

        weak var freed = mine
        bob.closeScope("chat:\(chat)")
        XCTAssertEqual(mine!.connectionState, .connected)
        try mine!.update("Line", id: line, fields: ["text": "last"])
        bob.closeScope("chat:\(chat)")
        try await until("the last write") { theirs.row("Line", line)?["text"] == "last" && mine!.connectionState == .disconnected }
        mine = nil
        lines = nil
        try await until("the scope is free") { freed == nil }
        let again = try bob.openScope("chat:\(chat)")
        try await until("the scope again") { again.row("Line", line)?["text"] == "last" }

        bob.disconnect()
        XCTAssertEqual(again.connectionState, .disconnected)
        try theirs.update("Line", id: line, fields: ["text": "while away"])
        try await bob.connect()
        try await until("the scope after a reconnect") { again.row("Line", line)?["text"] == "while away" }
    }

    func testAScopeLoadsAModelInPartsAndKeepsAllOfItCurrent() async throws {
        let dir = FileManager.default.temporaryDirectory.appendingPathComponent(UUID().uuidString)
        defer { try? FileManager.default.removeItem(at: dir) }
        let made = try await workspace()
        let ann = try client(made, "ann"), bob = try client(made, "bob", storage: dir)
        try await ann.connect()
        try await bob.connect()
        let chat = id(), key = "chat:\(chat)", line = id()
        try ann.create("Chat", id: chat, fields: ["title": "one"], syncGroups: ["team:a"])
        let theirs = try ann.openScope(key)
        let notes = (0 ..< 40).map { _ in id() }
        func write(_ n: Int, _ note: String) throws {
            try theirs.create("Note", id: note, fields: ["chatId": .string(chat), "text": .string("n\(n)"), "at": .double(Double(n))])
        }
        try theirs.create("Line", id: line, fields: ["chatId": .string(chat), "text": "whole"])
        for (n, note) in notes.enumerated() { try write(n, note) }
        try await until("all are confirmed") { theirs.pendingCount == 0 && theirs.connectionState == .connected }

        // The scope is open without its notes, but with the rows of the other model.
        let mine = try bob.openScope(key)
        try await until("the scope") { mine.connectionState == .connected && mine.row("Line", line) != nil }
        XCTAssertEqual(mine.rowCount("Note"), 0)

        let newest = SyncbaseQuery("Note").where("chatId", .string(chat)).orderBy("at", descending: true).withTotal()
        let page = mine.liveQuery(newest.limit(10))
        func texts() -> [String] { page.rows.compactMap { $0["text"]?.stringValue } }
        func expected(_ from: Int, _ count: Int) -> [String] { (0 ..< count).map { "n\(from - $0)" } }
        try await until("the newest page") { texts() == expected(39, 10) && page.total == 40 }
        XCTAssertTrue(page.hasMore)
        XCTAssertEqual(mine.rowCount("Note"), 10)
        page.query = newest.limit(25)
        try await until("the page before") { texts() == expected(39, 25) }
        XCTAssertEqual(mine.rowCount("Note"), 25)

        // Every change arrives, also of a row that is not here, which stays hidden until it is loaded.
        try theirs.update("Note", id: notes[2], fields: ["text": "changed"])
        try theirs.update("Note", id: notes[39], fields: ["text": "seen"])
        try write(40, id())
        try await until("the live changes") { texts().prefix(2) == ["n40", "seen"] }
        XCTAssertNil(mine.row("Note", notes[2]))
        // A write goes out without the row being here, and is confirmed.
        try mine.update("Note", id: notes[1], fields: ["text": "by bob"])
        try await until("bob's change") { theirs.row("Note", notes[1])?["text"] == "by bob" && mine.pendingCount == 0 }
        page.query = newest.limit(100)
        try await until("all of them") { page.rows.count == 41 }
        XCTAssertEqual(mine.row("Note", notes[2])?["text"], "changed")
        XCTAssertEqual(mine.row("Note", notes[1])?["text"], "by bob")
        XCTAssertFalse(page.hasMore)

        // What was loaded is there offline, and what came meanwhile after connecting.
        bob.closeScope(key)
        bob.disconnect()
        for n in 41 ..< 45 { try write(n, id()) }
        try theirs.delete("Note", id: notes[38])
        try await until("confirmed") { theirs.pendingCount == 0 }
        let again = try client(made, "bob", storage: dir), scope = try again.openScope(key)
        try await until("the saved rows") { scope.rowCount("Note") == 41 }
        try await again.connect()
        try await until("what was missed") { scope.rowCount("Note") == 44 && scope.row("Note", notes[38]) == nil }

        // A server that lost its log sends the scope to a new snapshot: the rows that were loaded come with it.
        scope.disconnect()
        try await scope.bootstrap()
        XCTAssertEqual(scope.rowCount("Note"), 44)
    }

    func testScopesReadFromDiskAndSendPendingWritesEvenWhenNotReopened() async throws {
        let dir = FileManager.default.temporaryDirectory.appendingPathComponent(id())
        defer { try? FileManager.default.removeItem(at: dir) }
        let made = try await workspace(), chat = id(), line = id(), key = "chat:\(chat)"
        let ann = try client(made, "ann", storage: dir), bob = try client(made, "bob")
        try await ann.connect()
        try await bob.connect()
        let mine = try ann.openScope(key), theirs = try bob.openScope(key)
        try mine.create("Line", id: line, fields: ["chatId": .string(chat), "text": "saved"])
        try await until("confirmed") { mine.pendingCount == 0 && theirs.row("Line", line)?["text"] == "saved" }
        ann.closeScope(key)
        ann.disconnect()

        let next = try client(made, "ann", storage: dir)
        let offline = try next.openScope(key)
        XCTAssertEqual(offline.row("Line", line)?["text"], "saved")
        XCTAssertEqual(try next.openScope("chat:\(id())").rowCount("Line"), 0)
        try offline.update("Line", id: line, fields: ["text": "offline"])
        next.disconnect()
        // As version 0.0.16 left it.
        try FileManager.default.moveItem(at: dir.appendingPathComponent("scopes"), to: dir.appendingPathComponent("rooms"))

        let restarted = try client(made, "ann", storage: dir)
        try await restarted.connect()
        try await until("the closed scope's write") { theirs.row("Line", line)?["text"] == "offline" }
        let restored = try restarted.openScope(key)
        try await until("the reply") { restored.pendingCount == 0 }
        XCTAssertEqual(restored.row("Line", line)?["text"], "offline")
        restarted.closeScope(key)
        restarted.disconnect()
        let removed = "chat:\(id())"
        try restarted.openScope(removed).create("Line", id: line, fields: ["text": "removed"])
        restarted.closeScope(removed)
        try restarted.forgetScope(removed)
        let forgotten = try restarted.openScope(removed)
        XCTAssertEqual(forgotten.pendingCount, 0)
        XCTAssertNil(forgotten.row("Line", line))
        try await restarted.clear()
        let empty = try client(made, "ann", storage: dir)
        XCTAssertNil(try empty.openScope(key).row("Line", line))
    }

    func testRowsInMemoryShowWritesServerChangesAndWhatWasSaved() async throws {
        let dir = FileManager.default.temporaryDirectory.appendingPathComponent(id())
        defer { try? FileManager.default.removeItem(at: dir) }
        let made = try await workspace(), chat = id(), line = id(), key = "chat:\(chat)"
        let ann = try client(made, "ann"), bob = try client(made, "bob", storage: dir, memory: true)
        XCTAssertFalse(bob.isLoaded)
        // Written before the replica is even open.
        let early = id()
        try bob.create("Task", id: early, fields: ["title": "early"], syncGroups: ["team:a"])
        XCTAssertEqual(bob.pendingCount, 1)
        let refused = try bob.create("Task", id: "not a UUID", fields: ["title": "bad"], syncGroups: ["team:a"])
        XCTAssertEqual(bob.pendingCount, 2)
        try await bob.applied()
        XCTAssertTrue(bob.isLoaded)
        XCTAssertEqual(bob.pendingCount, 1)
        XCTAssertEqual(bob.rejections.map(\.clientEventId), [refused])
        XCTAssertEqual(try bob.rows(of: "Task").map(\.id), [early])
        try await ann.connect()
        try await bob.connect()
        try await until("the early write") { ann.row("Task", early)?["title"] == "early" && bob.pendingCount == 0 }

        // Votes that wait their turn count on each other. So do pages of live queries.
        let live = bob.liveQuery(SyncbaseQuery("Task").orderBy("title"))
        for title in ["c", "b", "a"] { try bob.create("Task", id: id(), fields: ["title": .string(title)], syncGroups: ["team:a"]) }
        try await until("the live query") { live.rows.map { $0["title"]?.stringValue } == ["a", "b", "c", "early"] }
        try ann.update("Task", id: early, fields: ["title": "0"])
        try await until("another's write") { live.rows.first?["title"] == "0" && bob.row("Task", early)?["title"] == "0" }
        let found = try await bob.query(SyncbaseQuery("Task").where("title", "b"))
        XCTAssertEqual(found.count, 1)

        let theirs = try ann.openScope(key), mine = try bob.openScope(key), changes = mine.trackChanges()
        XCTAssertFalse(mine.isLoaded)
        try mine.create("Line", id: line, fields: ["chatId": .string(chat), "text": "?"])
        try await until("the line") { theirs.row("Line", line) != nil && mine.pendingCount == 0 }
        XCTAssertTrue(changes.take().reset)
        try mine.runCommand("ask", model: "Line", id: line, payload: .object([:]))
        try await until("the preview") { mine.row("Line", line)?["text"] == "Hell" }
        XCTAssertEqual(try mine.rows(of: "Line").first?["text"], "Hell")
        _ = try await Self.post("/\(made.id)/finish")
        try await until("the answer") { mine.row("Line", line)?["text"] == "Hello" && mine.pendingCount == 0 }

        // Closed and opened again at once, while its last write is on its way.
        try mine.update("Line", id: line, fields: ["text": "last"])
        bob.closeScope(key)
        let again = try bob.openScope(key)
        try await again.applied()
        XCTAssertEqual(again.row("Line", line)?["text"], "last")
        try await until("the last write") { theirs.row("Line", line)?["text"] == "last" && again.pendingCount == 0 }
        bob.disconnect()
        try again.update("Line", id: line, fields: ["text": "unsent"])
        try await again.applied()

        let restarted = try client(made, "bob", storage: dir, memory: true)
        try await restarted.applied()
        XCTAssertEqual(try restarted.rows(of: "Task").count, 4)
        try await restarted.connect()
        try await until("the closed scope's write") { theirs.row("Line", line)?["text"] == "unsent" }
        try await restarted.clear()
        XCTAssertEqual(try restarted.rows(of: "Task").count, 0)
        try await restarted.connect()
        try await until("the rows again") { (try? restarted.rows(of: "Task").count) == 4 }
    }

    func testAScopeThatIsNotOpenCatchesUp() async throws {
        for memory in [false, true] {
            let dir = FileManager.default.temporaryDirectory.appendingPathComponent(id())
            defer { try? FileManager.default.removeItem(at: dir) }
            let made = try await workspace(), key = "chat:\(id())", line = id()
            let ann = try client(made, "ann"), bob = try client(made, "bob", storage: dir, memory: memory)
            try await ann.connect()
            try await bob.connect()
            let theirs = try ann.openScope(key)
            func write(_ text: String) async throws {
                if theirs.row("Line", line) == nil { try theirs.create("Line", id: line, fields: ["chatId": .string(String(key.dropFirst(5))), "text": .string(text)]) }
                else { try theirs.update("Line", id: line, fields: ["text": .string(text)]) }
                try await until("confirmed") { theirs.pendingCount == 0 }
            }
            /// What a client without a connection shows.
            func saved() async throws -> SyncbaseValue? {
                let offline = try client(made, "bob", storage: dir, memory: memory), scope = try offline.openScope(key)
                try await scope.applied()
                return scope.row("Line", line)?["text"]
            }
            // It was never open here, and then it missed more than one page of changes.
            try await write("first")
            try await bob.syncScope(key)
            let first = try await saved()
            XCTAssertEqual(first, "first")
            for n in 0 ..< 300 { try theirs.create("Line", id: id(), fields: ["chatId": .string(String(key.dropFirst(5))), "text": .string("\(n)")]) }
            try await write("second")
            try await bob.syncScope(key)
            let second = try await saved()
            XCTAssertEqual(second, "second")

            // Opened while it catches up: it goes on with a connection and its rows.
            try await write("third")
            let sync = Task { try await bob.syncScope(key) }
            await Task.yield()
            let mine = try bob.openScope(key)
            _ = await sync.result
            try await until("the open scope") { mine.connectionState == .connected && mine.row("Line", line)?["text"] == "third" }
            XCTAssertEqual(try mine.rows(of: "Line").count, 301)
            try await write("fourth")
            try await until("a live change") { mine.row("Line", line)?["text"] == "fourth" }
            bob.closeScope(key)
            XCTAssertEqual(mine.connectionState, .disconnected)

            _ = try await Self.post("/\(made.id)/close?user=bob&scope=\(key)")
            do {
                try await bob.syncScope(key)
                XCTFail("read a scope without access")
            } catch {}
            let gone = try await saved()
            XCTAssertNil(gone)
        }
    }

    func testTheScopesOpenedLastStayOnDiskAndThoseWithUnsentWrites() async throws {
        let limit = SyncbaseClient.savedScopes
        SyncbaseClient.savedScopes = 5
        defer { SyncbaseClient.savedScopes = limit }
        for memory in [false, true] {
            let dir = FileManager.default.temporaryDirectory.appendingPathComponent(id())
            defer { try? FileManager.default.removeItem(at: dir) }
            let made = try await workspace(), ann = try client(made, "ann", storage: dir, memory: memory), bob = try client(made, "bob")
            try await ann.connect()
            try await bob.connect()
            func saved() -> Int { ((try? FileManager.default.contentsOfDirectory(atPath: dir.path + "/scopes")) ?? []).filter { $0.count == 64 }.count }
            func visit(_ chat: String, writing: Bool = false) async throws {
                let scope = try ann.openScope("chat:\(chat)")
                try await scope.applied()
                if writing { try scope.create("Line", id: id(), fields: ["chatId": .string(chat), "text": "t"]) }
                if ann.connectionState == .connected { try await until("confirmed") { scope.pendingCount == 0 } }
                try await scope.applied()
                ann.closeScope("chat:\(chat)")
            }
            let old = id(), again = id(), unsent = id(), open = id()
            try await visit(old, writing: true)
            try await visit(again, writing: true)
            ann.disconnect()
            try await visit(unsent, writing: true)
            let shown = try ann.openScope("chat:\(open)")
            // An app's own file.
            try Data().write(to: dir.appendingPathComponent("scopes/news.json"))
            for n in 0 ..< 12 {
                if n % 3 == 0 { try await visit(again) }
                try await visit(id())
            }
            // The last five, and the unsent and the open one.
            try await until("the old scopes go") { saved() == 7 }
            XCTAssertTrue(FileManager.default.fileExists(atPath: dir.path + "/scopes/news.json"))
            func rows(_ chat: String) async throws -> Int {
                let scope = try ann.openScope("chat:\(chat)")
                try await scope.applied()
                return scope.rowCount("Line")
            }
            let kept = try await rows(again), gone = try await rows(old)
            XCTAssertEqual([kept, gone], [1, 0])

            try shown.create("Line", id: id(), fields: ["chatId": .string(open), "text": "t"])
            try await ann.connect()
            let first = try bob.openScope("chat:\(unsent)"), second = try bob.openScope("chat:\(open)")
            try await until("what was unsent") { first.rowCount("Line") == 1 && second.rowCount("Line") == 1 }
            let back = try ann.openScope("chat:\(old)")
            try await until("its rows from the server") { back.rowCount("Line") == 1 }
        }
    }

    #if !os(iOS)
    func testAnotherCopyOfTheAppCannotOpenTheDirectory() async throws {
        for memory in [false, true] {
            let dir = FileManager.default.temporaryDirectory.appendingPathComponent(id())
            defer { try? FileManager.default.removeItem(at: dir) }
            let made = try await workspace()
            try FileManager.default.createDirectory(at: dir, withIntermediateDirectories: true)
            func open() async throws -> SyncbaseClient {
                let client = try client(made, "ann", storage: dir, memory: memory)
                try await client.applied()
                return client
            }
            /// Another process that locks the directory for a while: `nil` when it cannot.
            func other() throws -> Process? {
                let process = Process(), out = Pipe()
                process.executableURL = URL(fileURLWithPath: "/usr/bin/env")
                process.arguments = ["python3", "-c", """
                import fcntl, sys, time
                file = open(sys.argv[1], "a")
                try: fcntl.lockf(file, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except OSError: sys.exit()
                print("locked", flush=True)
                time.sleep(5)
                """, dir.path + "/lock"]
                process.standardOutput = out
                try process.run()
                return out.fileHandleForReading.availableData.isEmpty ? nil : process
            }
            let copy = try XCTUnwrap(try other())
            XCTAssertThrowsError(try client(made, "ann", storage: dir, memory: memory)) { XCTAssertEqual("\($0)", "\(SyncbaseError.inUse)") }
            XCTAssertFalse(FileManager.default.fileExists(atPath: dir.path + "/owner"), "it changed nothing")
            copy.terminate()
            copy.waitUntilExit()
            let ann = try await open()
            try ann.create("Task", id: id(), fields: ["title": "t"], syncGroups: ["team:a"])
            try await ann.applied()
            let second = try await open()
            XCTAssertEqual(second.pendingCount, 1, "the same process may")
            XCTAssertNil(try other())
            // The app deleted the directory: the new one has a lock of its own.
            try FileManager.default.removeItem(at: dir)
            _ = try await open()
            XCTAssertNil(try other())
        }
    }
    #endif

    func testAScopeIsEmptyOnceAccessEnds() async throws {
        let dir = FileManager.default.temporaryDirectory.appendingPathComponent(id())
        defer { try? FileManager.default.removeItem(at: dir) }
        let made = try await workspace()
        let ann = try client(made, "ann"), bob = try client(made, "bob", storage: dir)
        try await ann.connect()
        try await bob.connect()
        let key = "chat:\(id())"
        let theirs = try ann.openScope(key), mine = try bob.openScope(key)
        try theirs.create("Line", id: id(), fields: ["chatId": .string(String(key.dropFirst(5))), "text": "secret"])
        try await until("the line") { mine.rowCount("Line") == 1 }
        _ = try await Self.post("/\(made.id)/close?user=bob&scope=\(key)")
        try await until("access ends") { mine.isRevoked && mine.rowCount("Line") == 0 }
        XCTAssertThrowsError(try mine.create("Line", id: id(), fields: ["text": "late"]))
        XCTAssertEqual(bob.connectionState, .connected)
        XCTAssertFalse(theirs.isRevoked)
        // Refused at the door this time.
        let again = try bob.openScope(key)
        XCTAssertFalse(again === mine)
        XCTAssertEqual(again.rowCount("Line"), 0)
        try await until("the refusal") { again.isRevoked }
    }

    func testClearForgetsTheScopesAndTheToken() async throws {
        actor Backend {
            var asked = 0
            func token() -> String {
                asked += 1
                return "until:\(Int(Date().timeIntervalSince1970 * 1000) + 3_600_000)"
            }
        }
        let made = try await workspace(), backend = Backend()
        let ann = try client(made, "ann", token: { await backend.token() }), bob = try client(made, "bob")
        try await ann.connect()
        try await bob.connect()
        let open = id(), closing = id(), line = id()
        let stays = try ann.openScope("chat:\(open)"), goes = try ann.openScope("chat:\(closing)")
        let theirs = try bob.openScope("chat:\(closing)")
        try stays.create("Line", id: line, fields: ["chatId": .string(open), "text": "saved"])
        try await until("the scopes") { stays.pendingCount == 0 && stays.connectionState == .connected && goes.connectionState == .connected }
        ann.disconnect()
        let unsent = try goes.create("Line", id: id(), fields: ["chatId": .string(closing), "text": "unsent"])
        // It waits for the answer to its write.
        ann.closeScope("chat:\(closing)")
        try await ann.clear()
        XCTAssertEqual(goes.rejections.map(\.clientEventId), [unsent])
        XCTAssertEqual([goes.rowCount("Line"), stays.rowCount("Line")], [0, 0])

        try await ann.connect()
        try await until("the open scope") { stays.row("Line", line)?["text"] == "saved" }
        let asked = await backend.asked
        XCTAssertEqual(asked, 2)
        XCTAssertEqual(goes.connectionState, .disconnected)
        try bob.create("Task", id: id(), fields: ["title": "after"], syncGroups: ["team:a"])
        try await until("a later write") { ann.rowCount("Task") == 1 }
        XCTAssertEqual(theirs.rowCount("Line"), 0)
    }

    func testAConnectThatMeetsAClearWaitsForItOrEndsWithIt() async throws {
        let dir = FileManager.default.temporaryDirectory.appendingPathComponent(UUID().uuidString)
        defer { try? FileManager.default.removeItem(at: dir) }
        let owner = dir.appendingPathComponent("owner")
        let made = try await workspace()
        let ann = try client(made, "ann")
        let task = id()
        try ann.create("Task", id: task, fields: ["title": "kept"], syncGroups: ["team:a"])
        try await ann.connect()
        try await until("confirmed") { ann.pendingCount == 0 }
        let bob = try client(made, "bob", storage: dir)
        let scopes = try (0 ..< 3).map { _ in try bob.openScope("chat:\(id())") }
        for _ in 0 ..< 20 {
            try await bob.connect()
            let clear = Task { try await bob.clear() }
            await Task.yield()
            try await bob.connect()
            try await clear.value
            XCTAssertEqual(try String(contentsOf: owner, encoding: .utf8), "bob")
            XCTAssertNotNil(bob.row("Task", task))
            try await until("the scopes are open again") { scopes.allSatisfy { $0.connectionState == .connected } }

            // A connect from before the clear must not take the folder again.
            let late = Task { try? await bob.connect() }
            await Task.yield()
            try await bob.clear()
            await late.value
            XCTAssertFalse(FileManager.default.fileExists(atPath: owner.path))
        }
    }

    func testAClientWhoseConnectionsKeepEndingWaitsLongerEachTimeAndSaysWhy() async throws {
        let made = try await workspace()
        let ann = try client(made, "ann")
        try await ann.connect()
        var last = Duration.zero
        for _ in 0 ..< 3 {
            _ = try await Self.post("/\(made.id)/cut")
            try await until("noticed") { ann.connectionState == .reconnecting }
            XCTAssertTrue(ann.lastError?.contains("owner changed") == true, ann.lastError ?? "no error")
            let from = ContinuousClock.now
            try await until("back") { ann.connectionState == .connected }
            last = from.duration(to: .now)
        }
        XCTAssertGreaterThanOrEqual(last, .milliseconds(900))
        // It stays until a connection has proven itself: an app that shows it does not flicker.
        XCTAssertTrue(ann.lastError?.contains("owner changed") == true, ann.lastError ?? "no error")
        try ann.create("Task", id: id(), fields: ["title": "works again"], syncGroups: ["team:a"])
        try await until("confirmed") { ann.pendingCount == 0 && ann.lastError == nil }
        _ = try await Self.post("/\(made.id)/cut")
        try await until("noticed") { ann.connectionState == .reconnecting }
        let from = ContinuousClock.now
        try await until("back") { ann.connectionState == .connected }
        XCTAssertLessThan(from.duration(to: .now), .milliseconds(900))
    }

    func testAUserWhoseConnectionsEndedGetsTheRowsBackIfTheServerStillAcceptsThem() async throws {
        let made = try await workspace(), ann = try client(made, "ann"), bob = try client(made, "bob", groups: nil)
        try ann.create("Task", id: id(), fields: ["title": "t"], syncGroups: ["team:a"])
        try await ann.connect()
        try await bob.connect()
        for client in [ann, bob] {
            try await until("the row") { client.rowCount("Task") == 1 }
            _ = try await Self.post("/\(made.id)/disconnect?user=\(client.config.userId)")
            try await until("it leaves") { client.rowCount("Task") == 0 }
            try await until("it comes back") { client.rowCount("Task") == 1 }
        }
        _ = try await Self.post("/\(made.id)/disconnect?user=ann&refuse=1")
        try await until("the refusal") { ann.rowCount("Task") == 0 }
        try await Task.sleep(for: .seconds(1))
        XCTAssertEqual(ann.rowCount("Task"), 0)
        XCTAssertNotEqual(ann.connectionState, .connected)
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
        // Its number of writes says nothing if it has as many as ann saw, or more, when she is back.
        for writes in [1, 3] {
            ann.disconnect()
            _ = try await Self.post("/\(made.id)/reset")
            let cat = try client(made, "cat\(writes)")
            try await cat.connect()
            for n in 0 ..< writes { try cat.create("Task", id: id(), fields: ["title": .string("\(writes): \(n)")], syncGroups: ["team:a"]) }
            try await until("the writes") { cat.pendingCount == 0 }
            try await ann.connect()
            XCTAssertEqual(ann.headSeq, UInt64(writes))
            XCTAssertEqual(try ann.scanModelRaw(model: "Task"), try cat.scanModelRaw(model: "Task"))
        }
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
        let scope = try ann.openScope("chat:\(id())")
        try await until("the scope") { scope.connectionState == .connected }
        var asked = await backend.asked
        XCTAssertEqual(asked, 1)
        try await Task.sleep(for: .seconds(1.6))
        let task = id()
        try ann.create("Task", id: task, fields: ["title": "later"], syncGroups: ["team:a"])
        try await until("the write is confirmed") { ann.pendingCount == 0 && ann.connectionState == .connected && scope.connectionState == .connected }
        asked = await backend.asked
        XCTAssertEqual(asked, 2)
        XCTAssertEqual(ann.rejections, [])
    }
}

private extension SyncbaseClient {
    func rowCount(_ model: String) -> Int { (try? rows(SyncbaseQuery(model)).count) ?? -1 }
}
