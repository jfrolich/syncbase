import Foundation
import Observation
import BudgetCommands
import Syncbase

/// What the sidebar filters the grid by.
enum SidebarFilter: Hashable {
    case all
    case department(String)
    case status(String)
}

struct Editing: Equatable {
    var cell: CellRef
    /// Distinguishes one edit from the next, so it is committed once.
    var id: Int
    var draft: String
    /// The highlighted option of an enum cell.
    var index: Int
    /// Started by typing (the key replaced the value) rather than by Return.
    var typed: Bool
}

/// Another person in the sheet and the cell they are on (the web app's `{u, r, c, e}` frame).
struct PeerCursor: Identifiable, Hashable {
    let id: String
    let handle: String
    let cell: CellRef?
    let editing: Bool
}

struct ActiveScenario {
    let scenario: Scenario
    let overlay: String
}

/// One open budget room: the Syncbase client and the sheet's state.
@MainActor
@Observable
final class Planner {
    let room: URL
    let me: String
    let client: SyncbaseClient

    /// Every line of the workbook (totals, counts, the sidebar), and the lines the grid shows.
    let allLines: SyncbaseLiveQuery<BudgetLine>
    let visible: SyncbaseLiveQuery<BudgetLine>
    /// Comments of the whole workbook, loaded once as a slice of the partial model.
    private(set) var comments: SyncbaseLiveQuery<LineComment>?

    var filter: SidebarFilter = .all { didSet { refilter() } }
    var search = "" { didSet { refilter() } }
    var active: CellRef? { didSet { if active != oldValue { publishPresence() } } }
    var editing: Editing? { didSet { if (editing == nil) != (oldValue == nil) || editing?.cell != oldValue?.cell { publishPresence() } } }
    var inspectorShown = false
    /// Bumped by ⌘F and `/` to focus the toolbar's search field.
    var searchRequest = 0
    private(set) var scenario: ActiveScenario?
    private(set) var online = true
    private(set) var ready = false
    private(set) var failure: String?

    @ObservationIgnored private var editSeq = 0
    @ObservationIgnored private var overlaySeq = 0

    init(room: URL, me: String) throws {
        self.room = room
        self.me = me
        client = try SyncbaseClient(config: SyncbaseClientConfig(
            baseURL: room, lockfile: try Self.lockfile(), userId: me, syncGroups: [sheetGroup]
        ), commands: BudgetCommands.all)
        let lines = SyncbaseQuery(BudgetLine.self).where("workbookId", .string(workbookId)).orderBy("sortKey")
        allLines = client.liveQuery(BudgetLine.self, lines)
        visible = client.liveQuery(BudgetLine.self, lines)
    }

    /// `syncbase.lock.json`: in the app bundle, or next to this package when run with `swift run`.
    static func lockfile() throws -> Data {
        if let url = Bundle.main.url(forResource: "syncbase.lock", withExtension: "json") { return try Data(contentsOf: url) }
        let here = URL(fileURLWithPath: #filePath)
        return try Data(contentsOf: here.appendingPathComponent("../../../../syncbase.lock.json").standardized)
    }

    func start() async {
        do {
            try await client.connect()
            ready = true
            publishPresence()
            try await client.loadSlice(SyncbaseSlice(model: LineComment.modelName, field: "workbookId", value: workbookId))
            comments = client.liveQuery(LineComment.self, SyncbaseQuery(LineComment.self).where("workbookId", .string(workbookId)).orderBy("createdAt"))
        } catch {
            failure = String(describing: error)
        }
    }

    func close() {
        if let scenario { _ = try? client.discardOverlay(name: scenario.overlay) }
        client.setAwareness(nil, channel: sheetGroup)
        client.disconnect()
    }

    // MARK: - Reads

    var workbook: Workbook? { client.get(Workbook.self, id: workbookId) }
    var title: String { workbook?.title ?? "FY2026 Operating Plan" }

    var lines: [BudgetLine] { visible.items }

    var filterTitle: String {
        switch filter {
        case .all: "All lines"
        case let .department(d): d
        case let .status(s): s.capitalized + " lines"
        }
    }

    struct Totals {
        var quarters: [String: Double] = [:]
        var total = 0.0
        var count = 0
        var byDepartment: [String: Double] = [:]
        func q(_ q: String) -> Double { quarters[q] ?? 0 }
    }

    static func totals(_ lines: [BudgetLine]) -> Totals {
        var t = Totals()
        for l in lines {
            for q in quarters { t.quarters[q, default: 0] += l.quarter(q) }
            t.total += l.total
            t.count += 1
            t.byDepartment[l.department, default: 0] += l.total
        }
        return t
    }

    var liveTotals: Totals { Self.totals(allLines.items) }

    func count(status: String) -> Int { allLines.items.filter { $0.status == status }.count }

    func commentCount(_ rowId: String) -> Int { comments?.items.filter { $0.rowId == rowId }.count ?? 0 }

    func comments(of rowId: String) -> [LineComment] { comments?.items.filter { $0.rowId == rowId } ?? [] }

    func line(_ id: String) -> BudgetLine? { allLines.items.first { $0.id == id } }

    /// The others in the sheet, with the cell each is on.
    var peers: [PeerCursor] {
        client.peers(channel: sheetGroup).compactMap { frame in
            guard let obj = try? JSONSerialization.jsonObject(with: frame.payload) as? [String: Any] else { return nil }
            let handle = obj["u"] as? String ?? frame.userId
            var cell: CellRef?
            if let r = obj["r"] as? String, let c = (obj["c"] as? String).flatMap(Column.init(key:)) { cell = CellRef(row: r, col: c) }
            return PeerCursor(id: frame.id, handle: handle, cell: cell, editing: obj["e"] as? Bool ?? false)
        }
    }

    private func refilter() {
        var q = SyncbaseQuery(BudgetLine.self).where("workbookId", .string(workbookId))
        switch filter {
        case .all: break
        case let .department(d): q = q.where("department", .string(d))
        case let .status(s): q = q.where("status", .string(s))
        }
        let text = search.trimmingCharacters(in: .whitespaces)
        if !text.isEmpty { q = q.filter(.text("item", text, prefix: true)) }
        visible.query = q.orderBy("sortKey")
    }

    // MARK: - Presence

    private func publishPresence() {
        guard ready else { return }
        var frame: [String: Any] = ["u": me, "r": NSNull(), "c": NSNull(), "e": editing != nil]
        if let active {
            frame["r"] = active.row
            frame["c"] = active.col.key
        }
        if let data = try? JSONSerialization.data(withJSONObject: frame) { client.setAwareness(data, channel: sheetGroup) }
    }

    // MARK: - Connection

    func toggleOnline() {
        if online {
            client.disconnect()
            online = false
        } else {
            online = true
            Task {
                try? await client.connect()
                publishPresence()
            }
        }
    }

    // MARK: - Editing

    func move(_ dRow: Int, _ dCol: Int, wrap: Bool = false) {
        let rows = lines
        guard !rows.isEmpty else { return }
        guard let from = active, var r = rows.firstIndex(where: { $0.id == from.row }) else {
            active = CellRef(row: rows[0].id, col: .item)
            return
        }
        var c = (Column.all.firstIndex(of: from.col) ?? 0) + dCol
        if wrap, c >= Column.all.count { c = 0; r += 1 } else if wrap, c < 0 { c = Column.all.count - 1; r -= 1 }
        r = max(0, min(rows.count - 1, r + dRow))
        c = max(0, min(Column.all.count - 1, c))
        active = CellRef(row: rows[r].id, col: Column.all[c])
    }

    func startEdit(_ cell: CellRef, typed: String? = nil) {
        guard cell.col != .total, let line = line(cell.row) else { return }
        editSeq += 1
        let index = cell.col.options.map { max(0, $0.firstIndex(of: line.text(cell.col)) ?? 0) } ?? 0
        let current: String
        if case let .quarter(q) = cell.col { current = String(Int(line.quarter(q))) } else { current = line.text(cell.col) }
        active = cell
        editing = Editing(cell: cell, id: editSeq, draft: typed ?? current, index: index, typed: typed != nil)
    }

    /// End the edit (Return, Tab, Escape, a click elsewhere), then move the selection.
    func finishEdit(commit: Bool, move then: (Int, Int)? = nil) {
        guard let e = editing else { return }
        editing = nil
        if commit { apply(e) }
        if let (dr, dc) = then { move(dr, dc, wrap: dc != 0) }
    }

    /// Write an edit. A plain value is a field write (per-field last-writer-wins: someone else's
    /// edit of another cell of the line survives). `+5k`, `10%` and a status change are commands
    /// that run on the current value, so they compose with concurrent edits as on the web.
    func apply(_ e: Editing) {
        guard let line = line(e.cell.row) else { return }
        var fields: [String: SyncbaseValue] = [:]
        switch e.cell.col {
        case .item:
            let next = e.draft.trimmingCharacters(in: .whitespacesAndNewlines)
            if next != line.item { fields["item"] = .string(next) }
        case let .quarter(q):
            switch AmountEdit(e.draft) {
            case let .set(v)?: if v != line.quarter(q) { fields[q] = .double(v) }
            case let .delta(d)?: return command("adjustQuarter", line.id, ["quarter": .string(q), "delta": .double(d)])
            case let .percent(p)?: return command("scaleRow", line.id, ["percent": .double(p), "quarters": [.string(q)]])
            case nil: return
            }
        case .total:
            return
        default:
            guard let value = e.cell.col.options?[safe: e.index], value != line.text(e.cell.col) else { return }
            if e.cell.col == .status { return setStatus(value, of: line.id) }
            fields[e.cell.col.key] = .string(value)
        }
        if !fields.isEmpty { _ = try? client.update(BudgetLine.modelName, id: line.id, fields: fields) }
    }

    /// `]` and `[`: ±1,000 on a quarter cell. A command: two people nudging at once both count.
    func nudge(_ delta: Double) {
        guard let cell = active, case let .quarter(q) = cell.col else { return }
        command("adjustQuarter", cell.row, ["quarter": .string(q), "delta": .double(delta)])
    }

    func setStatus(_ status: String, of id: String) {
        command("setRowStatus", id, ["status": .string(status)])
    }

    private func command(_ name: String, _ id: String, _ payload: SyncbaseValue) {
        do { try client.runCommand(name, model: BudgetLine.modelName, id: id, payload: payload) } catch { failure = String(describing: error) }
    }

    func clearCell() {
        guard let cell = active, case let .quarter(q) = cell.col else { return }
        _ = try? client.update(BudgetLine.modelName, id: cell.row, fields: [q: 0.0])
    }

    func addLine() {
        let id = "r-" + UUID().uuidString.prefix(8).lowercased()
        var department = "Operations"
        if case let .department(d) = filter { department = d }
        guard let sortKey = try? FractionalOrder.keyBetween(allLines.items.last.flatMap { $0.sortKey.isEmpty ? nil : $0.sortKey }, nil) else { return }
        _ = try? client.create(BudgetLine.modelName, id: id, fields: [
            "workbookId": .string(workbookId), "department": .string(department), "item": "", "category": "Other",
            "q1": 0.0, "q2": 0.0, "q3": 0.0, "q4": 0.0, "owner": .string(me), "status": "planned", "notes": "",
            "sortKey": .string(sortKey),
        ])
        if case .status = filter { filter = .all }
        search = ""
        startEdit(CellRef(row: id, col: .item), typed: "")
    }

    func deleteLine(_ id: String) {
        if active?.row == id { active = nil }
        _ = try? client.delete(BudgetLine.modelName, id: id)
    }

    func setNotes(_ notes: String, of id: String) {
        guard let line = line(id), line.notes != notes else { return }
        _ = try? client.update(BudgetLine.modelName, id: id, fields: ["notes": .string(notes)])
    }

    func addComment(_ body: String, to rowId: String) {
        let text = body.trimmingCharacters(in: .whitespacesAndNewlines)
        guard !text.isEmpty else { return }
        _ = try? client.create(LineComment.modelName, id: "c-" + UUID().uuidString.prefix(10).lowercased(), fields: [
            "workbookId": .string(workbookId), "rowId": .string(rowId), "authorId": .string(me), "body": .string(text),
            "createdAt": .double((Date().timeIntervalSince1970 * 1000).rounded()),
        ])
    }

    // MARK: - What-if overlays

    /// Stage a scenario in a fresh named overlay: previewed in the grid and KPIs, sent only when committed.
    func run(_ sc: Scenario) {
        let previous = scenario
        if let previous { _ = try? client.discardOverlay(name: previous.overlay) }
        scenario = nil
        if previous?.scenario.id == sc.id { return }
        overlaySeq += 1
        let name = "whatif:\(sc.id):\(overlaySeq)"
        do {
            try client.createOverlay(name: name, fromOptimistic: true)
            for w in sc.writes(allLines.items) {
                switch w {
                case let .command(command, id, payload):
                    try client.runCommand(command, model: BudgetLine.modelName, id: id, payload: payload, inOverlay: name)
                case let .patch(id, fields):
                    try client.write(["op": "patch", "model": BudgetLine.modelName, "id": id, "fields": fields.mapValues(\.json)], inOverlay: name)
                }
            }
            scenario = ActiveScenario(scenario: sc, overlay: name)
        } catch {
            failure = String(describing: error)
        }
    }

    func commitScenario() {
        guard let scenario else { return }
        // Promoting writes the overlay into the replica before its first await; the preview is
        // cleared by the task queued after it, so the grid keeps the new values as the marks fade.
        Task { _ = try? await client.promoteOverlay(name: scenario.overlay) }
        Task { self.scenario = nil }
    }

    func discardScenario() {
        guard let scenario else { return }
        self.scenario = nil
        _ = try? client.discardOverlay(name: scenario.overlay)
    }

    /// The overlay's version of each line, while a scenario is previewed.
    var draft: [String: BudgetLine]? {
        guard let scenario else { return nil }
        let q = SyncbaseQuery(BudgetLine.self).where("workbookId", .string(workbookId)).orderBy("sortKey")
        let rows = (try? client.rows(q, inOverlay: scenario.overlay)) ?? []
        return Dictionary(rows.compactMap { try? BudgetLine(syncbaseRow: $0) }.map { ($0.id, $0) }, uniquingKeysWith: { a, _ in a })
    }

    /// How many cells and lines the previewed scenario changes.
    func diff(_ draft: [String: BudgetLine]) -> (cells: Int, lines: Int) {
        var cells = 0, changed = 0
        for l in allLines.items {
            guard let d = draft[l.id] else { continue }
            let n = Column.all.filter { $0 != .total && d.value($0) != l.value($0) }.count
            cells += n
            if n > 0 { changed += 1 }
        }
        return (cells, changed)
    }
}

extension SyncbaseValue {
    /// The plain JSON value `SyncbaseClient.write` takes.
    var json: Any {
        switch self {
        case .null: NSNull()
        case let .bool(b): b
        case let .int(i): i
        case let .double(d): d
        case let .string(s): s
        case let .array(a): a.map(\.json)
        case let .object(o): o.mapValues(\.json)
        case let .bytes(d): ["$bytes": [UInt8](d)]
        }
    }
}

extension Array {
    subscript(safe i: Int) -> Element? { indices.contains(i) ? self[i] : nil }
}

