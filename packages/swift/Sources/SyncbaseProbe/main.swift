// Drives the hosted example apps (https://examples.syncbase.org) through the
// Syncbase Swift SDK's public API and prints what it sees:
//
//   swift run SyncbaseProbe canvas [room-url] [--listen seconds]
//   swift run SyncbaseProbe spreadsheet [room-url] [--listen seconds]
//   swift run SyncbaseProbe linear [--listen seconds]
//
// Without a room URL it opens a fresh room (`/canvas/` redirects to one).
// `--listen` keeps it connected, printing writes and cursors from other clients.
import Foundation
import Syncbase

let host = URL(string: "https://examples.syncbase.org")!
let repoRoot = URL(fileURLWithPath: #filePath).deletingLastPathComponent().appendingPathComponent("../../../..").standardized

// The rows the examples seed: `stableId("main")`, `stableId("fy2026")`, `stableId("eng")` and `stableId("apache-spark")`.
let boardId = "b65d8920-62e3-598e-8222-23179f08ca57"
let workbookId = "62915d04-96d6-5a27-addf-554a9e6348f9"
let engTeamId = "f7b56b88-7384-5a48-b1f6-5f9ed781979d"
let sparkTeamId = "576dec86-f533-5df7-9c6d-ea59f4abc735"

func log(_ text: String) {
    let t = ISO8601DateFormatter.string(from: Date(), timeZone: .current, formatOptions: [.withTime, .withColonSeparatorInTime])
    print("[\(t)] \(text)")
    fflush(stdout)
}

func fail(_ text: String) -> Never {
    log("FAIL: \(text)")
    exit(1)
}

func lockfile(_ example: String) throws -> Data {
    try Data(contentsOf: repoRoot.appendingPathComponent("examples/\(example)/syncbase.lock.json"))
}

/// The room a hosted example redirects to (`/canvas/` -> `/canvas/r/<room>/`).
func freshRoom(_ app: String) async throws -> URL {
    let (_, resp) = try await URLSession.shared.data(from: host.appendingPathComponent("\(app)/"))
    guard let url = resp.url, url.path.contains("/r/") else { fail("no room redirect for \(app)") }
    return url
}

@MainActor
func waitUntil(_ what: String, timeout: Double = 20, _ done: () -> Bool) async {
    let deadline = Date().addingTimeInterval(timeout)
    while !done() {
        if Date() > deadline { fail("timed out waiting for \(what)") }
        try? await Task.sleep(nanoseconds: 50_000_000)
    }
}

/// Write, then wait for the server to confirm it (the pending queue empties).
@MainActor
func writeAndAck(_ client: SyncbaseClient, _ label: String, _ write: () throws -> String) async throws {
    let before = client.headSeq
    let started = Date()
    let cid = try write()
    log("\(label): sent \(cid.split(separator: ":").last ?? ""), pending=\(client.pendingCount)")
    await waitUntil("ack of \(label)") { client.pendingCount == 0 }
    if let r = client.rejections.first(where: { $0.clientEventId == cid }) { fail("\(label) rejected: \(r.reason)") }
    log("\(label): acked in \(Int(Date().timeIntervalSince(started) * 1000)) ms, headSeq \(before) -> \(client.headSeq), pending=0")
}

func flag(_ name: String) -> Double? {
    guard let i = CommandLine.arguments.firstIndex(of: name), i + 1 < CommandLine.arguments.count else { return nil }
    return Double(CommandLine.arguments[i + 1])
}

func roomArg() -> URL? {
    CommandLine.arguments.dropFirst(2).first { $0.hasPrefix("http") }.flatMap(URL.init(string:))
}

// MARK: - Canvas

struct CanvasNode: SyncbaseModel, Equatable {
    static let modelName = "CanvasNode"
    let id: String
    var boardId: String
    var kind: String
    var x: Double
    var y: Double
    var text: String
    var color: String
    var locked: Bool
}

@MainActor
func canvas() async throws {
    var room = roomArg()
    if room == nil { room = try await freshRoom("canvas") }
    let roomURL = room!
    log("canvas room \(roomURL.absoluteString)")
    let client = try SyncbaseClient(config: SyncbaseClientConfig(
        baseURL: roomURL, lockfile: lockfile("canvas"), userId: "swift-probe", syncGroups: ["board:\(boardId)"]
    ))
    try await client.connect()
    let nodes = client.liveQuery(CanvasNode.self, SyncbaseQuery(CanvasNode.self).where("boardId", .string(boardId)).orderBy("y"))
    let connectors = client.liveQuery(SyncbaseQuery("Connector"))
    let board = client.row("Board", boardId)
    log("bootstrap: headSeq=\(client.headSeq) board=\(board?["title"]?.stringValue ?? "-") nodes=\(nodes.items.count) connectors=\(connectors.rows.count) state=\(client.connectionState)")
    guard let first = nodes.items.first(where: { $0.kind == "sticky" && !$0.locked }) ?? nodes.items.first else { fail("no nodes") }
    for n in nodes.items.prefix(3) {
        log("  node \(n.id) \(n.kind) (\(n.x), \(n.y)) \"\(n.text.prefix(40))\"")
    }

    let text = "\(first.text.components(separatedBy: " · swift").first ?? first.text) · swift \(Int(Date().timeIntervalSince1970) % 10000)"
    try await writeAndAck(client, "update \(first.id).text") {
        try client.update("CanvasNode", id: first.id, fields: ["text": .string(text)])
    }
    guard client.get(CanvasNode.self, id: first.id)?.text == text,
          nodes.items.first(where: { $0.id == first.id })?.text == text else { fail("text did not stick") }
    log("  live query shows \(first.id).text = \"\(text)\"")

    let before = try client.row("CanvasNode", first.id)?.pnCounter("votes") ?? PnCounter()
    try await writeAndAck(client, "+1 vote on \(first.id)") {
        try client.addToCounter("CanvasNode", id: first.id, field: "votes", by: 1)
    }
    let after = try client.row("CanvasNode", first.id)?.pnCounter("votes") ?? PnCounter()
    log("  votes \(before.value) -> \(after.value) (swift-probe's slot \(before.contribution(of: "swift-probe")) -> \(after.contribution(of: "swift-probe")))")
    guard after.value == before.value + 1 else { fail("vote did not count") }

    try await listen(client, channel: "board:\(boardId)", nodes: nodes) { cursor in
        ["n": "Swift probe", "c": "#0a84ff", "x": 120 + cursor, "y": 260, "sel": [first.id]]
    }
}

/// Stay connected: print rows other clients change and their cursors; move our own cursor.
@MainActor
func listen<M: SyncbaseModel>(
    _ client: SyncbaseClient,
    channel: String,
    nodes: SyncbaseLiveQuery<M>,
    presence: (Int) -> [String: Any]
) async throws {
    guard let seconds = flag("--listen") else { return }
    log("listening \(Int(seconds)) s on \(channel): presence sent as swift-probe")
    var seen = Dictionary(nodes.rows.map { ($0.id, $0) }, uniquingKeysWith: { a, _ in a })
    var peers: [String: String] = [:]
    var step = 0
    let deadline = Date().addingTimeInterval(seconds)
    while Date() < deadline {
        if step % 10 == 0 {
            client.setAwareness(try JSONSerialization.data(withJSONObject: presence(step / 10 * 15)), channel: channel)
        }
        step += 1
        for row in nodes.rows where seen[row.id] != row {
            let was = seen[row.id]
            var changes = row.fields.filter { was?.fields[$0.key] != $0.value }
                .map { "\($0.key)=\($0.value)" }.sorted()
            for (field, updates) in row.crdtUpdates where was?.crdtUpdates[field] != updates {
                let value = (try? PnCounter(updates: updates).value).map(String.init) ?? "\(updates.count) updates"
                changes.append("\(field)=\(value) (crdt)")
            }
            log("live change \(row.model) \(row.id)\(was == nil ? " (new)" : ""): \(changes.joined(separator: ", "))")
            seen[row.id] = row
        }
        for peer in client.peers(channel: channel) {
            let text = String(decoding: peer.payload, as: UTF8.self)
            if peers[peer.id] != text {
                peers[peer.id] = text
                log("awareness from \(peer.userId) (\(peer.id.prefix(8))): \(text)")
            }
        }
        try await Task.sleep(nanoseconds: 100_000_000)
    }
    log("listen done: headSeq=\(client.headSeq) pending=\(client.pendingCount) rejections=\(client.rejections.count)")
}

// MARK: - Spreadsheet

struct BudgetRow: SyncbaseModel, Equatable {
    static let modelName = "BudgetRow"
    let id: String
    var department: String
    var item: String
    var q1: Double
    var q2: Double
    var status: String
}

@MainActor
func spreadsheet() async throws {
    var room = roomArg()
    if room == nil { room = try await freshRoom("spreadsheet") }
    let roomURL = room!
    log("spreadsheet room \(roomURL.absoluteString)")
    let client = try SyncbaseClient(config: SyncbaseClientConfig(
        baseURL: roomURL, lockfile: lockfile("spreadsheet"), userId: "swift-probe", syncGroups: ["sheet:\(workbookId)"]
    ))
    try await client.connect()
    let rows = client.liveQuery(BudgetRow.self, SyncbaseQuery(BudgetRow.self).where("workbookId", .string(workbookId)).orderBy("sortOrder"))
    log("bootstrap: headSeq=\(client.headSeq) workbook=\(client.row("Workbook", workbookId)?["title"]?.stringValue ?? "-") rows=\(rows.items.count)")
    guard let target = rows.items.first else { fail("no budget rows") }
    log("  row \(target.id) \(target.department) \"\(target.item)\" q1=\(target.q1)")
    let q1 = target.q1 + 1000
    try await writeAndAck(client, "update \(target.id).q1") {
        try client.update("BudgetRow", id: target.id, fields: ["q1": .double(q1)])
    }
    guard rows.items.first(where: { $0.id == target.id })?.q1 == q1 else { fail("q1 did not stick") }
    log("  live query shows \(target.id).q1 = \(q1)")

    // RowComment is partial: load the row's comments from the server, then add one.
    try await client.loadSlice(SyncbaseSlice(model: "RowComment", field: "rowId", value: target.id))
    let comments = client.liveQuery(SyncbaseQuery("RowComment").where("rowId", .string(target.id)).orderBy("createdAt"))
    log("  loaded slice RowComment.rowId=\(target.id): \(comments.rows.count) comments")
    let commentId = UUID().uuidString.lowercased()
    try await writeAndAck(client, "create RowComment \(commentId)") {
        try client.create("RowComment", id: commentId, fields: [
            "workbookId": .string(workbookId), "rowId": .string(target.id), "authorId": "swift-probe",
            "body": "Checked from the Swift SDK", "createdAt": .int(Int64(Date().timeIntervalSince1970 * 1000)),
        ])
    }
    log("  comments now \(comments.rows.count), ours: \(comments.rows.contains { $0.id == commentId })")
    // A comment on a row whose comments were never loaded is confirmed too.
    let other = rows.items[1]
    try await writeAndAck(client, "create RowComment on unloaded row \(other.id)") {
        try client.create("RowComment", id: UUID().uuidString.lowercased(), fields: [
            "workbookId": .string(workbookId), "rowId": .string(other.id), "authorId": "swift-probe",
            "body": "Also checked from the Swift SDK", "createdAt": .int(Int64(Date().timeIntervalSince1970 * 1000)),
        ])
    }

    try await listen(client, channel: "sheet:\(workbookId)", nodes: rows) { step in
        ["u": "swift-probe", "r": target.id, "c": "q\(1 + step % 4)", "e": false]
    }
}

// MARK: - Linear (the shared Jira room: a million issues, loaded on demand)

struct Issue: SyncbaseModel, Equatable {
    static let modelName = "Issue"
    let id: String
    var identifier: String
    var title: String
    var status: String
    var priority: Int
    var estimate: Double
    var sortOrder: Double
    var labels: [String]?
    var teamId: String
}

@MainActor
func linear() async throws {
    let room = host.appendingPathComponent("linear/r/jira/")
    let (groupsData, _) = try await URLSession.shared.data(from: room.appendingPathComponent("api/sync-groups"))
    let groups = try JSONDecoder().decode([String].self, from: groupsData)
    log("linear room \(room.absoluteString): \(groups.count) team groups")
    let client = try SyncbaseClient(config: SyncbaseClientConfig(
        baseURL: room, lockfile: lockfile("linear"), userId: "swift-probe", syncGroups: groups
    ))
    let started = Date()
    try await client.connect()
    let count = { (model: String) in (try? client.countQueryJson(specJSON: "{\"model\":\"\(model)\"}")) ?? 0 }
    log("bootstrap in \(Int(Date().timeIntervalSince(started) * 1000)) ms: headSeq=\(client.headSeq) users=\(count("User")) teams=\(count("Team")) cycles=\(count("Cycle")) projects=\(count("Project")) issues=\(count("Issue"))")

    // One page of one team's column: the server answers it, its rows load into the replica.
    let page = client.liveQuery(Issue.self, SyncbaseQuery(Issue.self)
        .where("teamId", .string(sparkTeamId)).where("status", "done").orderBy("sortOrder").limit(60).withTotal())
    await waitUntil("the first page", timeout: 30) { !page.isLoading }
    if let error = page.error { fail("page: \(error)") }
    log("page apache-spark/done: \(page.items.count) issues of \(page.total ?? -1); replica holds \(count("Issue")) issues")
    for i in page.items.prefix(3) { log("  \(i.identifier) p\(i.priority) \(i.labels ?? []) \"\(i.title.prefix(50))\"") }
    let sorted = page.items.map(\.sortOrder) == page.items.map(\.sortOrder).sorted()
    guard page.items.count == 60, sorted, page.items.allSatisfy({ $0.teamId == sparkTeamId && $0.status == "done" }) else {
        fail("page is not the team's first 60 done issues in order")
    }

    page.query = page.query.limit(120)
    await waitUntil("the longer page", timeout: 30) { !page.isLoading && page.items.count == 120 }
    log("scrolled: \(page.items.count) issues; replica holds \(count("Issue")) issues")

    // A whole (small) team: its slice loads, then writes to it are acked.
    try await client.loadSlice(SyncbaseSlice(model: "Issue", field: "teamId", value: engTeamId))
    let eng = client.liveQuery(Issue.self, SyncbaseQuery(Issue.self).where("teamId", .string(engTeamId)).orderBy("sortOrder"))
    log("loaded team eng: \(eng.items.count) issues (\(eng.items.map(\.identifier).joined(separator: ", "))); replica holds \(count("Issue")) issues")
    guard let issue = eng.items.first else { fail("team eng is empty") }
    let estimate = issue.estimate == 3 ? 5.0 : 3.0
    try await writeAndAck(client, "update \(issue.identifier).estimate") {
        try client.update("Issue", id: issue.id, fields: ["estimate": .double(estimate)])
    }
    guard eng.items.first(where: { $0.id == issue.id })?.estimate == estimate else { fail("estimate did not stick") }
    log("  live query shows \(issue.identifier).estimate = \(estimate)")

    try await listen(client, channel: "team:\(engTeamId)", nodes: eng) { _ in ["n": "Swift probe"] }
}

let mode = CommandLine.arguments.dropFirst().first ?? ""
do {
    switch mode {
    case "canvas": try await canvas()
    case "spreadsheet": try await spreadsheet()
    case "linear": try await linear()
    default:
        print("usage: SyncbaseProbe canvas|spreadsheet|linear [room-url] [--listen seconds]")
        exit(2)
    }
    log("OK")
} catch {
    fail("\(error)")
}
