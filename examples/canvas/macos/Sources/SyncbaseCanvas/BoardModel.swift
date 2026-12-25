import AppKit
import Foundation
import Observation
import Syncbase
import SwiftUI

/// `BOARD_ID` in `src/shared/models.ts`: `stableId("main")`.
let boardId = "b65d8920-62e3-598e-8222-23179f08ca57"
let syncGroups = ["board:\(boardId)"]
let channel = "board:\(boardId)"

enum NodeKind: String {
    case sticky, card, frame

    var newSize: CGSize {
        switch self {
        case .sticky: CGSize(width: 180, height: 180)
        case .card: CGSize(width: 280, height: 132)
        case .frame: CGSize(width: 560, height: 400)
        }
    }

    var label: String {
        switch self {
        case .sticky: "Sticky Note"
        case .card: "Card"
        case .frame: "Frame"
        }
    }

    var symbol: String {
        switch self {
        case .sticky: "note.text"
        case .card: "rectangle.on.rectangle"
        case .frame: "rectangle.dashed"
        }
    }
}

struct CanvasNode: Identifiable, Equatable {
    let id: String
    var kind: NodeKind
    var rect: CGRect
    var text: String
    var color: NodeColor
    var authorId: String
    var votes: PnCounter

    init(row: SyncbaseRow) {
        id = row.id
        kind = NodeKind(rawValue: row["kind"]?.stringValue ?? "") ?? .sticky
        let num = { (f: String, d: Double) in row[f]?.doubleValue ?? d }
        rect = CGRect(x: num("x", 0), y: num("y", 0), width: num("width", 200), height: num("height", 200))
        text = row["text"]?.stringValue ?? ""
        color = NodeColor(rawValue: row["color"]?.stringValue ?? "") ?? .yellow
        authorId = row["authorId"]?.stringValue ?? ""
        votes = (try? row.pnCounter("votes")) ?? PnCounter()
    }

    var title: String {
        let first = text.split(separator: "\n", omittingEmptySubsequences: false).first.map(String.init) ?? ""
        return first.isEmpty ? (kind == .frame ? "Frame" : kind == .card ? "Untitled card" : "Empty sticky") : first
    }
}

struct CanvasConnector: Identifiable, Equatable {
    let id: String
    var from: String
    var to: String
    var label: String
    var dashed: Bool

    init(row: SyncbaseRow) {
        id = row.id
        from = row["fromNodeId"]?.stringValue ?? ""
        to = row["toNodeId"]?.stringValue ?? ""
        label = row["label"]?.stringValue ?? ""
        dashed = row["style"]?.stringValue == "dashed"
    }
}

/// Another person on the board: their cursor (world coordinates) and selection.
struct Peer: Identifiable, Equatable {
    let id: String
    let person: Person
    let cursor: CGPoint?
    let selection: [String]
}

struct RosterEntry: Identifiable, Equatable {
    let id: String
    let person: Person
    let onBoard: Bool
    let selection: [String]
}

struct Camera: Equatable {
    var x: Double = 0
    var y: Double = 0
    var zoom: Double = 1

    func toScreen(_ p: CGPoint) -> CGPoint { CGPoint(x: p.x * zoom + x, y: p.y * zoom + y) }
    func toScreen(_ r: CGRect) -> CGRect { CGRect(x: r.minX * zoom + x, y: r.minY * zoom + y, width: r.width * zoom, height: r.height * zoom) }
    func toWorld(_ p: CGPoint) -> CGPoint { CGPoint(x: (p.x - x) / zoom, y: (p.y - y) / zoom) }
}

enum Tool: String, CaseIterable, Identifiable {
    case select, hand, sticky, card, frame, connect
    var id: String { rawValue }

    var label: String {
        switch self {
        case .select: "Select"
        case .hand: "Hand"
        case .sticky: "Sticky Note"
        case .card: "Card"
        case .frame: "Frame"
        case .connect: "Connector"
        }
    }

    var key: String {
        switch self {
        case .select: "V"
        case .hand: "H"
        case .sticky: "S"
        case .card: "C"
        case .frame: "F"
        case .connect: "L"
        }
    }

    var symbol: String {
        switch self {
        case .select: "cursorarrow"
        case .hand: "hand.raised"
        case .sticky: "note.text"
        case .card: "rectangle.on.rectangle"
        case .frame: "rectangle.dashed"
        case .connect: "point.topleft.down.to.point.bottomright.curvepath"
        }
    }

    var nodeKind: NodeKind? {
        switch self {
        case .sticky: .sticky
        case .card: .card
        case .frame: .frame
        default: nil
        }
    }
}

enum AlignEdge: String, CaseIterable {
    case left, centerX, right, top, centerY, bottom

    var label: String {
        switch self {
        case .left: "Align Left Edges"
        case .centerX: "Align Horizontal Centers"
        case .right: "Align Right Edges"
        case .top: "Align Top Edges"
        case .centerY: "Align Vertical Centers"
        case .bottom: "Align Bottom Edges"
        }
    }

    var symbol: String {
        switch self {
        case .left: "align.horizontal.left"
        case .centerX: "align.horizontal.center"
        case .right: "align.horizontal.right"
        case .top: "align.vertical.top"
        case .centerY: "align.vertical.center"
        case .bottom: "align.vertical.bottom"
        }
    }
}

enum Corner { case nw, ne, sw, se }

/// An AI layout proposal, held in its own named overlay until accepted or discarded.
struct Proposal: Equatable {
    enum Status { case thinking, ready, accepting }
    let name: String
    let kind: LayoutKind
    var status: Status
    /// While accepting: the proposed geometry, shown until the live rows have it.
    var frozen: [String: CGRect]?
}

/// Canvas commands (`examples/canvas/src/shared/models.ts`) ported to Swift so
/// nudges and alignments apply optimistically and compose with concurrent edits.
enum CanvasCommands {
    private static func jsRound(_ x: Double) -> Double { (x + 0.5).rounded(.down) }

    private static func payload(_ ctx: SyncbaseCommandContext, _ key: String) -> SyncbaseValue? {
        if case let .object(o) = ctx.payload { return o[key] } else { return nil }
    }

    static let nudgeNodes = SyncbaseCommand("nudgeNodes") { ctx in
        guard let dx = payload(ctx, "dx")?.doubleValue, let dy = payload(ctx, "dy")?.doubleValue else {
            throw SyncbaseError.command("nudgeNodes needs dx and dy")
        }
        let x = (ctx.current?["x"]?.doubleValue ?? 0) + dx
        let y = (ctx.current?["y"]?.doubleValue ?? 0) + dy
        return [["op": "patch", "model": ctx.model, "id": ctx.id, "fields": ["x": x, "y": y]]]
    }

    static let alignNodes = SyncbaseCommand("alignNodes") { ctx in
        guard let edge = payload(ctx, "edge")?.stringValue, let to = payload(ctx, "to")?.doubleValue else {
            throw SyncbaseError.command("alignNodes needs edge and to")
        }
        let w = ctx.current?["width"]?.doubleValue ?? 200
        let h = ctx.current?["height"]?.doubleValue ?? 200
        let fields: [String: Any]
        switch edge {
        case "left": fields = ["x": to]
        case "centerX": fields = ["x": jsRound(to - w / 2)]
        case "right": fields = ["x": to - w]
        case "top": fields = ["y": to]
        case "centerY": fields = ["y": jsRound(to - h / 2)]
        default: fields = ["y": to - h]
        }
        return [["op": "patch", "model": ctx.model, "id": ctx.id, "fields": fields]]
    }

    static let all = [nudgeNodes, alignNodes]
}

/// One open board: the Syncbase client for its room and everything the window shows.
@MainActor
@Observable
final class BoardModel {
    let roomURL: URL
    let me: Person
    let client: SyncbaseClient
    private(set) var ready = false
    private(set) var openError: String?

    @ObservationIgnored private var nodeQuery: SyncbaseLiveQuery<SyncbaseRow>?
    @ObservationIgnored private var connectorQuery: SyncbaseLiveQuery<SyncbaseRow>?
    @ObservationIgnored private var boardQuery: SyncbaseLiveQuery<SyncbaseRow>?
    private var nodeRows: [SyncbaseRow] = []
    private var connectorRows: [SyncbaseRow] = []

    /// What the board shows; the canvas glides it toward `cameraTarget` when one is set.
    var camera = Camera() {
        didSet {
            let percent = Int((camera.zoom * 100).rounded())
            if percent != zoomPercent { zoomPercent = percent }
        }
    }
    /// The zoom as the toolbar shows it: changes only when the number does, not on every pan.
    private(set) var zoomPercent = 100
    /// Where an animated camera move (zoom keys, zoom to fit, reveal) is heading.
    var cameraTarget: Camera?
    var viewport = CGSize(width: 1200, height: 800)
    var tool: Tool = .select { didSet { connectFrom = nil } }
    private(set) var selection: [String] = []
    var selectedConnector: String?
    private(set) var editingId: String?
    /// The text being edited inline: saved while typing (at most every 250 ms) and when editing ends.
    @ObservationIgnored var draft = "" { didSet { scheduleDraftSave() } }
    @ObservationIgnored private var draftSaveScheduled = false
    var stickyColor: NodeColor = .yellow
    /// Geometry shown instead of the row's while this user drags or resizes.
    private(set) var preview: [String: CGRect] = [:]
    private(set) var dragging = false
    var marquee: CGRect?
    var connectFrom: String?
    var pointerWorld: CGPoint?
    var spaceDown = false
    private(set) var panning = false
    var proposal: Proposal?
    var showLive = false

    init(roomURL: URL, handle: String) throws {
        self.roomURL = roomURL
        me = Person.forHandle(handle)
        client = try SyncbaseClient(
            config: SyncbaseClientConfig(
                baseURL: roomURL, lockfile: try loadLockfile(), userId: handle, syncGroups: syncGroups
            ),
            commands: CanvasCommands.all
        )
    }

    func open() async {
        do {
            try await client.connect()
            nodeQuery = client.liveQuery(SyncbaseQuery("CanvasNode").where("boardId", .string(boardId)))
            connectorQuery = client.liveQuery(SyncbaseQuery("Connector").where("boardId", .string(boardId)))
            boardQuery = client.liveQuery(SyncbaseQuery("Board"))
            ready = true
            publishPresence()
        } catch {
            openError = String(describing: error)
        }
    }

    func close() {
        client.setAwareness(nil, channel: channel)
        client.disconnect()
    }

    // MARK: Rows

    @ObservationIgnored private var nodeCache: (rows: [SyncbaseRow], nodes: [CanvasNode], byId: [String: CanvasNode]) = ([], [], [:])
    @ObservationIgnored private var orderCache: (updates: [Data], ids: [String]) = ([], [])

    var nodes: [CanvasNode] {
        let rows = nodeQuery?.rows ?? []
        if rows != nodeCache.rows {
            let nodes = rows.map(CanvasNode.init(row:))
            nodeCache = (rows, nodes, Dictionary(nodes.map { ($0.id, $0) }, uniquingKeysWith: { a, _ in a }))
        }
        return nodeCache.nodes
    }

    func node(_ id: String) -> CanvasNode? {
        _ = nodes
        return nodeCache.byId[id]
    }

    var connectors: [CanvasConnector] { (connectorQuery?.rows ?? []).map(CanvasConnector.init(row:)) }

    /// The board row, from a live query so that views reading it redraw only when it changes
    /// (`client.row` would redraw them on every write).
    var board: SyncbaseRow? { boardQuery?.rows.first { $0.id == boardId } }
    var boardTitle: String { board?["title"]?.stringValue ?? "Board" }
    var background: String { board?["background"]?.stringValue ?? "dots" }

    /// The board's layer order (a fractional-order CRDT), back to front.
    var layerOrder: [String] {
        let updates = board?.crdtUpdates["layerOrder"] ?? []
        if updates != orderCache.updates {
            orderCache = (updates, (try? FractionalOrder(updates: updates).orderedIds) ?? [])
        }
        return orderCache.ids
    }

    /// Nodes back to front: frames always below, then the layer order.
    var ordered: [CanvasNode] {
        let rank = Dictionary(layerOrder.enumerated().map { ($1, $0) }, uniquingKeysWith: { a, _ in a })
        return nodes.sorted { a, b in
            if (a.kind == .frame) != (b.kind == .frame) { return a.kind == .frame }
            let ra = rank[a.id] ?? .max, rb = rank[b.id] ?? .max
            return ra != rb ? ra < rb : a.id < b.id
        }
    }

    // MARK: Geometry

    var proposed: [String: CGRect] {
        guard let proposal else { return [:] }
        if let frozen = proposal.frozen { return frozen }
        guard proposal.status == .ready,
              let rows = try? client.rows(SyncbaseQuery("CanvasNode").where("boardId", .string(boardId)), inOverlay: proposal.name)
        else { return [:] }
        var out: [String: CGRect] = [:]
        for row in rows {
            let o = CanvasNode(row: row)
            if let live = node(o.id), live.rect != o.rect { out[o.id] = o.rect }
        }
        return out
    }

    private var showProposal: Bool { proposal != nil && (!showLive || proposal?.status == .accepting) }

    func liveRect(_ id: String) -> CGRect? { preview[id] ?? node(id)?.rect }

    /// Where a node is drawn: the proposal (while previewing it), this user's gesture, or the row.
    func displayRect(_ id: String, proposed: [String: CGRect]) -> CGRect? {
        if showProposal, let r = proposed[id] { return r }
        return liveRect(id)
    }

    // MARK: Presence

    @ObservationIgnored private var presenceCursor: CGPoint?
    @ObservationIgnored private var presencePending = false

    var peers: [Peer] {
        client.peers(channel: channel).compactMap { p in
            guard let obj = try? JSONSerialization.jsonObject(with: p.payload) as? [String: Any] else { return nil }
            let who = Person.forHandle(p.userId)
            let person = Person(handle: p.userId, name: obj["n"] as? String ?? who.name, colorHex: obj["c"] as? String ?? who.colorHex)
            var cursor: CGPoint?
            if let x = (obj["x"] as? NSNumber)?.doubleValue, let y = (obj["y"] as? NSNumber)?.doubleValue { cursor = CGPoint(x: x, y: y) }
            return Peer(id: p.id, person: person, cursor: cursor, selection: obj["sel"] as? [String] ?? [])
        }
    }

    /// Who is here, for the sidebar and toolbar. It changes when someone arrives, leaves or
    /// selects, not with every cursor move, so those views do not redraw at cursor rate.
    private(set) var roster: [RosterEntry] = []

    /// Called by the canvas, which reads `peers` on every change.
    func refreshRoster(_ peers: [Peer]) {
        let next = peers.map { RosterEntry(id: $0.id, person: $0.person, onBoard: $0.cursor != nil, selection: $0.selection) }
        if next != roster { roster = next }
    }

    /// Distinct people here, other than this window.
    var people: [Person] {
        var seen = Set<String>()
        return roster.map(\.person).filter { seen.insert($0.handle).inserted }
    }

    func setPointer(_ world: CGPoint?) {
        presenceCursor = world.map { CGPoint(x: $0.x.rounded(), y: $0.y.rounded()) }
        if connectFrom != nil { pointerWorld = world }
        publishPresence()
    }

    /// Cursor, selection and name on the board's awareness channel, at most every 33 ms.
    private func publishPresence() {
        guard !presencePending else { return }
        presencePending = true
        DispatchQueue.main.asyncAfter(deadline: .now() + 0.033) { [weak self] in
            guard let self else { return }
            self.presencePending = false
            var obj: [String: Any] = ["n": self.me.name, "c": self.me.colorHex, "sel": self.selection]
            obj["x"] = self.presenceCursor.map { $0.x } ?? NSNull()
            obj["y"] = self.presenceCursor.map { $0.y } ?? NSNull()
            if let data = try? JSONSerialization.data(withJSONObject: obj) { self.client.setAwareness(data, channel: channel) }
        }
    }

    func select(_ ids: [String]) {
        guard ids != selection else { return }
        selection = ids
        if !ids.isEmpty { selectedConnector = nil }
        publishPresence()
    }

    // MARK: Writes

    @ObservationIgnored private var dirty: Set<String> = []
    @ObservationIgnored private var saveScheduled = false

    /// Field edits during a gesture are shown at once and saved at most every 32 ms.
    private func scheduleSave(_ id: String) {
        dirty.insert(id)
        guard !saveScheduled else { return }
        saveScheduled = true
        DispatchQueue.main.asyncAfter(deadline: .now() + 0.032) { [weak self] in self?.flushSaves() }
    }

    private func flushSaves() {
        saveScheduled = false
        for id in dirty {
            guard let r = preview[id], let n = node(id), r != n.rect else { continue }
            var fields: [String: SyncbaseValue] = [:]
            if r.minX != n.rect.minX { fields["x"] = .double(r.minX) }
            if r.minY != n.rect.minY { fields["y"] = .double(r.minY) }
            if r.width != n.rect.width { fields["width"] = .double(r.width) }
            if r.height != n.rect.height { fields["height"] = .double(r.height) }
            try? client.update("CanvasNode", id: id, fields: fields)
        }
        dirty.removeAll()
    }

    private func endGesturePreview() {
        flushSaves()
        preview.removeAll()
    }

    func createNode(_ kind: NodeKind, at world: CGPoint) {
        let size = kind.newSize
        let id = UUID().uuidString.lowercased()
        let text = kind == .frame ? "New frame" : kind == .card ? "Idea\n" : ""
        let color: NodeColor = kind == .sticky ? stickyColor : kind == .card ? .violet : .gray
        _ = try? client.create("CanvasNode", id: id, fields: [
            "boardId": .string(boardId), "kind": .string(kind.rawValue),
            "x": .double((world.x - size.width / 2).rounded()), "y": .double((world.y - size.height / 2).rounded()),
            "width": .double(size.width), "height": .double(size.height),
            "text": .string(text), "color": .string(color.rawValue), "authorId": .string(me.handle), "locked": false,
        ])
        restack([id], front: kind != .frame)
        tool = .select
        select([id])
        beginEditing(id)
    }

    func beginEditing(_ id: String) {
        guard let n = node(id) else { return }
        endEditing()
        draft = n.text
        editingId = id
    }

    /// Save the inline editor's text and close it.
    func endEditing() {
        guard let id = editingId else { return }
        setText(id, draft)
        editingId = nil
    }

    /// Others see the text as it is typed, like the web app's editor.
    private func scheduleDraftSave() {
        guard editingId != nil, !draftSaveScheduled else { return }
        draftSaveScheduled = true
        DispatchQueue.main.asyncAfter(deadline: .now() + 0.25) { [weak self] in
            guard let self else { return }
            self.draftSaveScheduled = false
            if let id = self.editingId { self.setText(id, self.draft) }
        }
    }

    func setText(_ id: String, _ value: String) {
        if let n = node(id), n.text != value { try? client.update("CanvasNode", id: id, fields: ["text": .string(value)]) }
    }

    func toggleVote(_ id: String) {
        guard let n = node(id) else { return }
        _ = try? client.addToCounter("CanvasNode", id: id, field: "votes", by: n.votes.contribution(of: me.handle) > 0 ? -1 : 1)
    }

    func recolor(_ color: NodeColor) {
        for id in selection { try? client.update("CanvasNode", id: id, fields: ["color": .string(color.rawValue)]) }
        stickyColor = color
    }

    func setGeometry(_ id: String, _ fields: [String: Double]) {
        try? client.update("CanvasNode", id: id, fields: fields.mapValues { .double($0.rounded()) })
    }

    func deleteSelection() {
        if let c = selectedConnector {
            try? client.delete("Connector", id: c)
            selectedConnector = nil
            return
        }
        let ids = Set(selection)
        guard !ids.isEmpty else { return }
        for c in connectors where ids.contains(c.from) || ids.contains(c.to) { try? client.delete("Connector", id: c.id) }
        for id in ids { try? client.delete("CanvasNode", id: id) }
        select([])
    }

    /// Move by a delta via the native `nudgeNodes` command so concurrent nudges both apply.
    func nudge(dx: Double, dy: Double) {
        for id in selection {
            _ = try? client.runCommand("nudgeNodes", model: "CanvasNode", id: id, payload: .object([
                "dx": .double(dx),
                "dy": .double(dy),
            ]))
        }
    }

    /// Align edges or centers via the native `alignNodes` command so concurrent resizes stay aligned.
    func align(_ edge: AlignEdge) {
        let rects = selection.compactMap { node($0)?.rect }
        guard rects.count >= 2 else { return }
        let minX = rects.map(\.minX).min()!, maxX = rects.map(\.maxX).max()!
        let minY = rects.map(\.minY).min()!, maxY = rects.map(\.maxY).max()!
        let to: Double = switch edge {
        case .left: minX
        case .centerX: (minX + maxX) / 2
        case .right: maxX
        case .top: minY
        case .centerY: (minY + maxY) / 2
        case .bottom: maxY
        }
        for id in selection {
            _ = try? client.runCommand("alignNodes", model: "CanvasNode", id: id, payload: .object([
                "edge": .string(edge.rawValue),
                "to": .double(to),
            ]))
        }
    }

    /// Bring to front or send to back in the board's layer order.
    func restack(_ ids: [String], front: Bool) {
        var order = (try? board?.fractionalOrder("layerOrder")) ?? FractionalOrder()
        let current = order.orderedIds
        let sorted = ids.sorted { (current.firstIndex(of: $0) ?? .max) < (current.firstIndex(of: $1) ?? .max) }
        var changed = false
        for id in front ? sorted : sorted.reversed() {
            let now = order.orderedIds
            if front, now.last != id, let moved = try? order.moving(id, after: now.last, before: nil) {
                order = moved
                changed = true
            } else if !front, now.first != id, let moved = try? order.moving(id, after: nil, before: now.first) {
                order = moved
                changed = true
            }
        }
        guard changed, let update = try? order.encoded() else { return }
        _ = try? client.write([
            "op": "crdtUpdate", "model": "Board", "id": boardId, "field": "layerOrder",
            "update": ["$bytes": [UInt8](update)], "syncGroups": syncGroups,
        ])
    }

    func connect(_ from: String, _ to: String) {
        let id = UUID().uuidString.lowercased()
        _ = try? client.create("Connector", id: id, fields: [
            "boardId": .string(boardId), "fromNodeId": .string(from), "toNodeId": .string(to), "label": "", "style": "solid",
        ])
        connectFrom = nil
        tool = .select
        select([])
        selectedConnector = id
    }

    func updateConnector(_ id: String, _ fields: [String: SyncbaseValue]) {
        try? client.update("Connector", id: id, fields: fields)
    }

    func updateBoard(_ fields: [String: SyncbaseValue]) {
        try? client.update("Board", id: boardId, fields: fields)
    }

    func selectAll() {
        select(nodes.filter { $0.kind != .frame }.map(\.id))
    }

    // MARK: Camera

    static let zoomRange = 0.15...3.0

    /// Zoom about a screen point (the middle by default). Animated zooms (keys, menus) glide and
    /// compound when repeated; pinches and ⌘-scroll apply at once.
    func zoom(by factor: Double, at screen: CGPoint? = nil, animated: Bool = false) {
        let s = screen ?? CGPoint(x: viewport.width / 2, y: viewport.height / 2)
        let from = animated ? (cameraTarget ?? camera) : camera
        let zoom = min(Self.zoomRange.upperBound, max(Self.zoomRange.lowerBound, from.zoom * factor))
        let w = from.toWorld(s)
        let next = Camera(x: s.x - w.x * zoom, y: s.y - w.y * zoom, zoom: zoom)
        if animated { cameraTarget = next } else { cameraTarget = nil; camera = next }
    }

    /// Zoom to 100% about the middle of the view.
    func actualSize() { zoom(by: 1 / (cameraTarget ?? camera).zoom, animated: true) }

    @ObservationIgnored private var fitted = false

    /// The canvas's size; the first one fits the board in view.
    func setViewport(_ size: CGSize) {
        viewport = size
        if !fitted, size.width > 0 {
            fitted = true
            fit()
        }
    }

    func pan(dx: Double, dy: Double) {
        cameraTarget = nil
        camera.x += dx
        camera.y += dy
    }

    /// Pan so a node is in view (centered when it is not).
    func reveal(_ id: String) {
        guard let r = node(id)?.rect else { return }
        let s = camera.toScreen(r)
        guard !CGRect(origin: .zero, size: viewport).insetBy(dx: 40, dy: 40).contains(s) else { return }
        cameraTarget = Camera(x: camera.x + viewport.width / 2 - s.midX, y: camera.y + viewport.height / 2 - s.midY, zoom: camera.zoom)
    }

    /// Zoom to fit `ids` (every node when nil), gliding there when `animated`.
    func fit(_ ids: [String]? = nil, animated: Bool = false) {
        let rects = (ids.map { $0.compactMap { node($0)?.rect } } ?? nodes.map(\.rect))
        guard let first = rects.first else { return }
        let bounds = rects.dropFirst().reduce(first) { $0.union($1) }.insetBy(dx: 0, dy: -16).offsetBy(dx: 0, dy: -16)
        let pad = 56.0, bottom = 72.0
        let zoom = min(1.2, max(0.15, min((viewport.width - pad * 2) / bounds.width, (viewport.height - pad - bottom) / bounds.height)))
        let next = Camera(
            x: (viewport.width - bounds.width * zoom) / 2 - bounds.minX * zoom,
            y: pad + (viewport.height - pad - bottom - bounds.height * zoom) / 2 - bounds.minY * zoom,
            zoom: zoom
        )
        if animated { cameraTarget = next } else { cameraTarget = nil; camera = next }
    }

    // MARK: Hit testing (screen coordinates)

    enum Hit: Equatable {
        case none, handle(Corner), vote(String), node(String), connector(String)
    }

    static func voteRect(_ r: CGRect) -> CGRect { CGRect(x: r.minX + 16, y: r.maxY - 16 - 24, width: 52, height: 24) }
    static func frameLabelRect(_ r: CGRect, title: String) -> CGRect {
        CGRect(x: r.minX, y: r.minY - 32, width: min(r.width, Double(title.count) * 8.5 + 40), height: 32)
    }

    func hit(_ screen: CGPoint) -> Hit {
        let p = camera.toWorld(screen)
        let proposed = self.proposed
        let tolerance = 6 / camera.zoom
        if selection.count == 1, let r = displayRect(selection[0], proposed: proposed), proposal == nil {
            let corners: [(Corner, CGPoint)] = [(.nw, CGPoint(x: r.minX, y: r.minY)), (.ne, CGPoint(x: r.maxX, y: r.minY)),
                                                (.sw, CGPoint(x: r.minX, y: r.maxY)), (.se, CGPoint(x: r.maxX, y: r.maxY))]
            for (c, pt) in corners where abs(pt.x - p.x) <= tolerance && abs(pt.y - p.y) <= tolerance { return .handle(c) }
        }
        let order = ordered
        for n in order.reversed() where n.kind != .frame {
            guard let r = displayRect(n.id, proposed: proposed), r.contains(p) else { continue }
            if n.kind == .sticky, Self.voteRect(r).contains(p) { return .vote(n.id) }
            return .node(n.id)
        }
        for c in connectors.reversed() {
            guard let a = displayRect(c.from, proposed: proposed), let b = displayRect(c.to, proposed: proposed) else { continue }
            let path = ConnectorPath(a, b)
            if !c.label.isEmpty, CGRect(x: path.mid.x - 40, y: path.mid.y - 12, width: 80, height: 24).contains(p) { return .connector(c.id) }
            if path.distance(to: p) < 7 / camera.zoom { return .connector(c.id) }
        }
        // A frame is picked up by its label (or anywhere when selected); its body is canvas, for marquees.
        for n in order.reversed() where n.kind == .frame {
            guard let r = displayRect(n.id, proposed: proposed) else { continue }
            if Self.frameLabelRect(r, title: n.title).contains(p) || (selection.contains(n.id) && r.contains(p)) { return .node(n.id) }
        }
        return .none
    }

    // MARK: Gestures

    private enum Gesture {
        case pan(start: CGPoint, camera: Camera)
        case drag(start: CGPoint, items: [(id: String, origin: CGPoint)], moved: Bool, clicked: String, shift: Bool)
        case resize(id: String, corner: Corner, start: CGPoint, rect: CGRect)
        case marquee(start: CGPoint, base: [String])
    }

    @ObservationIgnored private var gesture: Gesture?

    var locked: Bool { proposal != nil }

    func mouseDown(_ screen: CGPoint, shift: Bool, middle: Bool = false) {
        let w = camera.toWorld(screen)
        if middle || tool == .hand || spaceDown {
            cameraTarget = nil
            panning = true
            gesture = .pan(start: screen, camera: camera)
            return
        }
        endEditing()
        if let kind = tool.nodeKind {
            createNode(kind, at: w)
            return
        }
        let hit = self.hit(screen)
        if case let .handle(corner) = hit, !locked, let r = liveRect(selection[0]) {
            gesture = .resize(id: selection[0], corner: corner, start: w, rect: r)
            return
        }
        if case let .vote(id) = hit, !locked, tool == .select {
            toggleVote(id)
            return
        }
        if case let .node(id) = hit, !locked {
            handleNodeDown(id, w: w, shift: shift)
            return
        }
        if case .vote(let id) = hit, !locked {
            handleNodeDown(id, w: w, shift: shift)
            return
        }
        if case let .connector(id) = hit, !locked {
            selectedConnector = id
            select([])
            return
        }
        if tool == .connect {
            connectFrom = nil
            return
        }
        selectedConnector = nil
        if !shift { select([]) }
        if !locked { gesture = .marquee(start: w, base: shift ? selection : []) }
    }

    private func handleNodeDown(_ id: String, w: CGPoint, shift: Bool) {
        if tool == .connect {
            if connectFrom == nil { connectFrom = id; pointerWorld = w } else if connectFrom != id { connect(connectFrom!, id) }
            return
        }
        var next = selection
        if shift { next = next.contains(id) ? next.filter { $0 != id } : next + [id] } else if !next.contains(id) { next = [id] }
        select(next)
        selectedConnector = nil
        guard next.contains(id) else { return }
        // Dragging a frame carries what is inside it.
        var ids = next
        for fid in next where node(fid)?.kind == .frame {
            guard let f = node(fid)?.rect else { continue }
            for n in nodes where n.kind != .frame && !ids.contains(n.id) && f.contains(CGPoint(x: n.rect.midX, y: n.rect.midY)) {
                ids.append(n.id)
            }
        }
        gesture = .drag(start: w, items: ids.compactMap { i in liveRect(i).map { (i, $0.origin) } }, moved: false, clicked: id, shift: shift)
    }

    func mouseDragged(_ screen: CGPoint) {
        let w = camera.toWorld(screen)
        setPointer(w)
        switch gesture {
        case let .pan(start, cam):
            camera = Camera(x: cam.x + screen.x - start.x, y: cam.y + screen.y - start.y, zoom: cam.zoom)
        case .drag(let start, let items, var moved, let clicked, let shift):
            let dx = w.x - start.x, dy = w.y - start.y
            if !moved {
                guard hypot(dx, dy) * camera.zoom >= 3 else { return }
                moved = true
                dragging = true
                gesture = .drag(start: start, items: items, moved: true, clicked: clicked, shift: shift)
                // What is picked up goes on top (frames stay below everything else).
                restack(items.map(\.id).filter { node($0)?.kind != .frame }, front: true)
            }
            for it in items {
                guard let r = node(it.id)?.rect ?? preview[it.id] else { continue }
                preview[it.id] = CGRect(x: (it.origin.x + dx).rounded(), y: (it.origin.y + dy).rounded(), width: r.width, height: r.height)
                scheduleSave(it.id)
            }
        case let .resize(id, corner, start, r):
            guard let n = node(id) else { return }
            let min = n.kind == .frame ? 200.0 : n.kind == .card ? 160 : 100
            let dx = w.x - start.x, dy = w.y - start.y
            var x = r.minX, y = r.minY, width = r.width, height = r.height
            if corner == .ne || corner == .se { width = max(min, r.width + dx) }
            if corner == .nw || corner == .sw { width = max(min, r.width - dx); x = r.maxX - width }
            if corner == .sw || corner == .se { height = max(min * 0.6, r.height + dy) }
            if corner == .nw || corner == .ne { height = max(min * 0.6, r.height - dy); y = r.maxY - height }
            preview[id] = CGRect(x: x.rounded(), y: y.rounded(), width: width.rounded(), height: height.rounded())
            scheduleSave(id)
        case let .marquee(start, base):
            let rect = CGRect(x: Swift.min(start.x, w.x), y: Swift.min(start.y, w.y), width: abs(w.x - start.x), height: abs(w.y - start.y))
            marquee = rect
            let hits = nodes.filter { rect.contains($0.rect) }.map(\.id)
            var next = base
            for h in hits where !next.contains(h) { next.append(h) }
            select(next)
        case nil:
            break
        }
    }

    func mouseUp() {
        defer { gesture = nil }
        switch gesture {
        case .pan:
            panning = false
        case let .drag(_, _, moved, clicked, shift):
            if moved { endGesturePreview() } else if !shift && selection.count > 1 { select([clicked]) }
            dragging = false
        case .resize:
            endGesturePreview()
        case .marquee:
            marquee = nil
        case nil:
            break
        }
    }

    func doubleClick(_ screen: CGPoint) {
        guard !locked, tool == .select else { return }
        switch hit(screen) {
        case let .node(id), let .vote(id):
            select([id])
            beginEditing(id)
        case .none:
            createNode(.sticky, at: camera.toWorld(screen))
        default:
            break
        }
    }

    func escape() {
        if proposal != nil { discardProposal(); return }
        connectFrom = nil
        select([])
        selectedConnector = nil
        tool = .select
    }

    // MARK: AI layout proposal (a named overlay)

    @ObservationIgnored private var proposalSeq = 0

    func runLayout(_ kind: LayoutKind) {
        if let p = proposal, p.status != .thinking { _ = try? client.discardOverlay(name: p.name) }
        proposalSeq += 1
        let name = "ai-layout-\(proposalSeq)"
        let scope = selection.filter { node($0)?.kind != .frame }
        let boxes = nodes.map { LayoutBox(id: $0.id, kind: $0.kind, x: $0.rect.minX, y: $0.rect.minY, width: $0.rect.width, height: $0.rect.height, color: $0.color) }
        let geometry = proposeLayout(kind, boxes: boxes, edges: connectors.map { ($0.from, $0.to) }, scope: scope.count >= 2 ? Set(scope) : nil)
        proposal = Proposal(name: name, kind: kind, status: .thinking)
        showLive = false
        select([])
        endEditing()
        DispatchQueue.main.asyncAfter(deadline: .now() + 0.7) { [weak self] in
            guard let self, self.proposal?.name == name else { return }
            do {
                try self.client.createOverlay(name: name, fromOptimistic: true)
                for (id, fields) in geometry {
                    try self.client.write(
                        ["op": "patch", "model": "CanvasNode", "id": id, "fields": fields, "syncGroups": syncGroups], inOverlay: name
                    )
                }
                self.proposal?.status = .ready
            } catch {
                self.proposal = nil
            }
        }
    }

    var proposalChanges: Int { proposed.count }

    func toggleProposalView() {
        guard proposal?.status == .ready else { return }
        showLive.toggle()
    }

    func discardProposal() {
        guard let p = proposal else { return }
        if p.status != .thinking { _ = try? client.discardOverlay(name: p.name) }
        withAnimation(.snappy) { proposal = nil }
    }

    func acceptProposal() {
        guard var p = proposal, p.status == .ready else { return }
        p.frozen = proposed
        p.status = .accepting
        proposal = p
        showLive = false
        let name = p.name
        Task {
            _ = try? await client.promoteOverlay(name: name)
            // The promoted writes are the live rows now: stop showing the frozen proposal.
            try? await Task.sleep(for: .milliseconds(150))
            if self.proposal?.name == name { self.proposal = nil }
        }
    }
}

/// The example's lockfile: bundled in the app, else read from the repository (`swift run`).
func loadLockfile() throws -> Data {
    if let url = Bundle.main.url(forResource: "syncbase.lock", withExtension: "json") { return try Data(contentsOf: url) }
    let source = URL(fileURLWithPath: #filePath)
    return try Data(contentsOf: source.appendingPathComponent("../../../../syncbase.lock.json").standardized)
}

/// The hosted room a pasted URL points at (`…/canvas/r/<room>/`), or nil.
func roomURL(from text: String) -> URL? {
    let trimmed = text.trimmingCharacters(in: .whitespacesAndNewlines)
    guard var c = URLComponents(string: trimmed), c.scheme?.hasPrefix("http") == true,
          let range = c.path.range(of: #"^.*?/r/[^/]+"#, options: .regularExpression)
    else { return nil }
    c.path = String(c.path[range]) + "/"
    c.query = nil
    c.fragment = nil
    return c.url
}

/// A fresh board: `/canvas/` redirects to a new seeded room.
func freshRoom() async throws -> URL {
    let (_, resp) = try await URLSession.shared.data(from: URL(string: "https://examples.syncbase.org/canvas/")!)
    guard let url = resp.url.flatMap({ roomURL(from: $0.absoluteString) }) else { throw URLError(.badServerResponse) }
    return url
}
