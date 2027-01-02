#if canImport(CryptoKit)
import CryptoKit
#endif
import Foundation
import Observation
import SyncbaseFFI

protocol SyncSocket: AnyObject, Sendable {
    func send(_ message: URLSessionWebSocketTask.Message) async throws
    func receive() async throws -> URLSessionWebSocketTask.Message
    func cancel(with closeCode: URLSessionWebSocketTask.CloseCode, reason: Data?)
    /// Whether the other side answers a ping in time.
    func answers(within limit: Duration) async -> Bool
}

extension URLSessionWebSocketTask: SyncSocket {
    /// A ping can report more than once when the task is cancelled, or never.
    func answers(within limit: Duration) async -> Bool {
        let (pongs, pong) = AsyncStream<Bool>.makeStream()
        sendPing { pong.yield($0 == nil); pong.finish() }
        let timer = Task { try await Task.sleep(for: limit); pong.finish() }
        defer { timer.cancel() }
        for await came in pongs { return came }
        return false
    }
}

/// The session that a workspace and its scopes make their connections with.
@MainActor
private final class Network {
    private(set) var session: URLSession
    private let first: URLSession

    init(_ session: URLSession) { (self.session, first) = (session, session) }

    /// A connection of `used` died without a word. Those it keeps for requests are likely as dead, and a
    /// request on one waits until it times out; `flush` does not make it let go of them. The app's own
    /// session stays usable, and lends its settings and delegate to the next.
    func leave(_ used: URLSession) {
        guard session === used else { return }
        session = URLSession(configuration: first.configuration, delegate: first.delegate, delegateQueue: first.delegateQueue)
        guard used !== first else { return }
        // Not yet: a request that is about to begin on it would crash.
        Task {
            try? await Task.sleep(for: .seconds(10))
            used.finishTasksAndInvalidate()
        }
    }

    deinit { if session !== first { session.finishTasksAndInvalidate() } }
}

/// Runs `expire` once `left` has passed, not counting the time spent paused.
@MainActor
private final class Deadline {
    private var left: Duration
    private var started = ContinuousClock.now
    private var timer: Task<Void, any Error>?
    private var expire: (@MainActor () -> Void)?

    init(after left: Duration, expire: @escaping @MainActor () -> Void) {
        self.left = left
        self.expire = expire
        resume()
    }

    func pause() {
        timer?.cancel()
        left -= started.duration(to: .now)
    }

    func resume() {
        guard let expire else { return }
        started = .now
        timer = Task { [left] in
            try await Task.sleep(for: left)
            try Task.checkCancellation()
            expire()
        }
    }

    func stop() {
        timer?.cancel()
        expire = nil
    }
}

/// Connection lifecycle exposed reactively to SwiftUI views.
public enum SyncbaseConnectionState: String, Sendable {
    case disconnected
    case connecting
    case connected
    case reconnecting
}

public struct SyncbaseClientConfig: Sendable {
    public let baseURL: URL
    public let schemaJSON: String
    public let userId: String
    public let token: String?
    /// Gets a token from the app's backend: when the client has none yet, and when the server
    /// refuses the last one or ends the connection because it expired. Used instead of `token`.
    public let tokenProvider: (@Sendable () async throws -> String)?
    /// The sync groups to sync: `nil` is every one the user has, `[]` only rows without a group.
    public let syncGroups: [String]?
    public let storageDirectory: URL?
    public let schemaVersion: UInt32
    /// Each model's sync group templates (`"board:{boardId}"`): `create` fills a row's groups from them.
    public let syncGroupTemplates: [String: [String]]
    /// The lockfile's commands (`ir.commands` JSON): ones without a Swift
    /// handler run their declarative op, or queue for the server (`serverOnly`).
    public let commandsJSON: String?
    /// The partition of a new row, by its model, fields and sync groups: set it when the server
    /// splits the workspace by sync group, field or a custom rule, so writes must name theirs.
    /// Edits take the partition of the row the replica holds.
    public let partitionOf: (@Sendable (_ model: String, _ fields: [String: SyncbaseValue], _ syncGroups: [String]) -> String?)?
    /// Hold every row of the replica in memory, and never make the main thread wait for the disk or
    /// the engine: opening, writes and server changes run in the background and show when done.
    /// `row`, `readRow`, `get` and `rows(of:)` answer from memory at once. A write shows a moment
    /// after it returns (`applied()` waits for it), and one the engine refuses is in `rejections`.
    /// Queries, overlays and the raw reads still ask the engine, so they wait for its work.
    public let keepsRowsInMemory: Bool

    /// `baseURL` is the server's root, under which it serves `sync/*` (a hosted
    /// example room: `https://examples.syncbase.org/canvas/r/<room>/`).
    public init(
        baseURL: URL,
        schemaJSON: String,
        userId: String,
        token: String? = nil,
        tokenProvider: (@Sendable () async throws -> String)? = nil,
        syncGroups: [String]? = nil,
        storageDirectory: URL? = nil,
        schemaVersion: UInt32 = 1,
        syncGroupTemplates: [String: [String]] = [:],
        commandsJSON: String? = nil,
        partitionOf: (@Sendable (_ model: String, _ fields: [String: SyncbaseValue], _ syncGroups: [String]) -> String?)? = nil,
        keepsRowsInMemory: Bool = false
    ) {
        self.baseURL = baseURL
        self.schemaJSON = schemaJSON
        self.userId = userId
        self.token = token
        self.tokenProvider = tokenProvider
        self.syncGroups = syncGroups
        self.storageDirectory = storageDirectory
        self.schemaVersion = schemaVersion
        self.syncGroupTemplates = syncGroupTemplates
        self.commandsJSON = commandsJSON
        self.partitionOf = partitionOf
        self.keepsRowsInMemory = keepsRowsInMemory
    }

    /// The schema, its version and the sync group templates from the app's
    /// `syncbase.lock.json` (what `resolveSchema({ lockfile })` reads on the web).
    public init(
        baseURL: URL,
        lockfile: Data,
        userId: String,
        token: String? = nil,
        tokenProvider: (@Sendable () async throws -> String)? = nil,
        syncGroups: [String]? = nil,
        storageDirectory: URL? = nil,
        partitionOf: (@Sendable (_ model: String, _ fields: [String: SyncbaseValue], _ syncGroups: [String]) -> String?)? = nil,
        keepsRowsInMemory: Bool = false
    ) throws {
        let text = String(decoding: lockfile, as: UTF8.self)
        let lock = try parseJSON(text) as? [String: Any] ?? [:]
        let ir = lock["ir"] as? [String: Any] ?? [:]
        let models = ir["models"] as? [[String: Any]] ?? []
        var templates: [String: [String]] = [:]
        for m in models {
            if let name = m["name"] as? String, let t = m["syncGroups"] as? [String], !t.isEmpty { templates[name] = t }
        }
        self.init(
            baseURL: baseURL,
            schemaJSON: try schemaJsonFromLockfile(lockfileJson: text),
            userId: userId,
            token: token,
            tokenProvider: tokenProvider,
            syncGroups: syncGroups,
            storageDirectory: storageDirectory,
            schemaVersion: (lock["schemaVersion"] as? NSNumber)?.uint32Value ?? 1,
            syncGroupTemplates: templates,
            commandsJSON: try jsonString(ir["commands"] ?? []),
            partitionOf: partitionOf,
            keepsRowsInMemory: keepsRowsInMemory
        )
    }
}

/// Observable SwiftUI wrapper around the engine's Yjs document.
/// Wire-compatible with Yjs v1 clients on web and Android.
@Observable
@MainActor
public final class YrsTextDocument {
    private let doc: YrsDocument
    public let fieldName: String
    public private(set) var text: String
    public var onLocalUpdate: ((Data) -> Void)?

    public init(fieldName: String = "content", initialUpdate: Data? = nil) throws {
        self.fieldName = fieldName
        if let update = initialUpdate, !update.isEmpty {
            self.doc = try YrsDocument.fromUpdate(update: update)
        } else {
            self.doc = YrsDocument()
        }
        self.text = doc.getText(field: fieldName)
    }

    public func setText(_ newValue: String) {
        let update = doc.setText(field: fieldName, value: newValue)
        self.text = newValue
        onLocalUpdate?(update)
    }

    public func insert(_ chunk: String, at index: UInt32) {
        let update = doc.insertText(field: fieldName, index: index, chunk: chunk)
        self.text = doc.getText(field: fieldName)
        onLocalUpdate?(update)
    }

    public func delete(at index: UInt32, length: UInt32) {
        let update = doc.deleteText(field: fieldName, index: index, len: length)
        self.text = doc.getText(field: fieldName)
        onLocalUpdate?(update)
    }

    public func applyRemoteUpdate(_ update: Data) throws {
        try doc.applyUpdate(update: update)
        self.text = doc.getText(field: fieldName)
    }

    public func encodeStateAsUpdate() -> Data {
        doc.encodeStateAsUpdate()
    }

    public func encodeStateVector() -> Data {
        doc.encodeStateVector()
    }

    public func encodeDiff(remoteStateVector: Data) throws -> Data {
        try doc.encodeDiff(remoteStateVector: remoteStateVector)
    }
}

/// The token requests carry. The workspace's client and its scopes share one.
@MainActor
private final class TokenSource {
    private var current: String?
    private let provider: (@Sendable () async throws -> String)?
    private var asking: Task<String, any Error>?

    init(_ config: SyncbaseClientConfig) {
        provider = config.tokenProvider
        current = provider == nil ? config.token : nil
    }

    func token() async throws -> String? {
        if provider != nil, let held = current, SyncbaseClient.hasEnded(held) { current = nil }
        guard let provider, current == nil else { return current }
        if let asking { return try await asking.value }
        let ask = Task { try await provider() }
        asking = ask
        let limit = Deadline(after: .seconds(10)) { ask.cancel() }
        defer {
            limit.stop()
            if asking == ask { asking = nil }
        }
        let token = try await ask.value
        if asking == ask { current = token }
        return token
    }

    /// Another user may sign in: the next request asks again.
    func forget() {
        if provider != nil { current = nil }
        asking?.cancel()
        asking = nil
    }

    /// The server refused `token`. Returns whether the app can give another.
    func refused(_ token: String?) -> Bool {
        guard provider != nil else { return false }
        if current == token { current = nil }
        return true
    }
}

/// The value a running job shows for a field before it commits one.
private struct Preview {
    let value: String
    /// The version of the row it belongs to. Any change of the row ends it.
    let baseSeq: UInt64
    let order: (UInt64, UInt64)
}

private struct RowKey: Hashable, Sendable {
    let model: String
    let id: String
}

/// Invalidations since the last `take()`, grouped by model and then row ID.
public struct SyncbaseChanges: Sendable {
    public enum Change: Equatable, Sendable {
        /// Read the current row, including any previews. An absent row was removed.
        case refresh
        /// Only streaming fields changed. Replace these fields on the displayed row.
        case preview([String: String])
    }

    /// Read a fresh snapshot on the first take and after a replica replacement or clear.
    public let reset: Bool
    public fileprivate(set) var rows: [String: [String: Change]] = [:]
}

/// One reader's pending changes. Keep it while displaying the rows. The client holds it weakly.
@MainActor
public final class SyncbaseChangeTracker {
    fileprivate var pending = SyncbaseChanges(reset: true)

    /// Take changes and read the corresponding rows on the main actor without suspending.
    /// Multiple revisions can coalesce; a refresh includes any later previews of that row.
    public func take() -> SyncbaseChanges {
        defer { pending = SyncbaseChanges(reset: false) }
        return pending
    }
}

private struct WeakTracker {
    weak var tracker: SyncbaseChangeTracker?
}

/// A write the server refused: the replica dropped it and shows the server's value again.
public struct SyncbaseRejection: Hashable, Sendable {
    public let clientEventId: String
    public let reason: String
}

/// One ID that live rows of two partitions share: IDs must be unique across the workspace. The
/// replica shows the row of the partition whose name sorts first.
public struct SyncbaseIdClash: Hashable, Sendable {
    public let model: String
    public let id: String
    public let shown: String
    public let hidden: String
}

/// A peer's presence on an awareness channel (cursor, selection, name).
public struct SyncbaseAwarenessPeer: Identifiable, Hashable, Sendable {
    /// The peer's client (`clientId`).
    public let id: String
    public let userId: String
    public let connectionId: String?
    public let payload: Data
    public let timestampMs: Int64
}

/// Whether the same request may well succeed in a moment.
func isPassing(_ error: any Error) -> Bool {
    switch error {
    case let SyncbaseError.http(status, _, _): [429, 502, 503, 504].contains(status)
    case let error as URLError: error.code != .cancelled
    default: false
    }
}

public enum SyncbaseError: Error, CustomStringConvertible {
    case http(status: Int, path: String, body: String)
    case upgradeRequired(String)
    /// A command handler refused a write (or none is registered).
    case command(String)
    /// An argument the client cannot use, such as a malformed fractional key.
    case invalidArgument(String)
    /// The data saved in `storageDirectory` is another user's: `SyncbaseClient.clear(storageDirectory:)`
    /// first deletes it.
    case otherUser
    /// Another running copy of the app has `storageDirectory` open.
    case inUse

    public var description: String {
        switch self {
        case let .http(status, path, body): "\(path) failed (\(status)): \(body.prefix(300))"
        case let .upgradeRequired(reason): "upgrade required: \(reason)"
        case let .command(reason): reason
        case let .invalidArgument(reason): reason
        case .otherUser: "the saved data is another user's: delete it with SyncbaseClient.clear(storageDirectory:) before this user opens it"
        case .inUse: "another copy of the app has the saved data open"
        }
    }
}

/// The server answered for fewer sync groups than the replica holds, so the answer is not used and
/// the client connects again: the hello tells whether the user lost one.
private struct ShortAnswer: Error, CustomStringConvertible {
    let path: String
    var description: String { "\(path): the user's access changed since the last connection: connect to load these rows" }
}

/// The engine is a native object behind a lock: safe to use from any thread.
extension SyncbaseNativeEngine: @unchecked Sendable {}

/// Parsed JSON, which nothing changes.
private struct Frame: @unchecked Sendable {
    let fields: [String: Any]
}

/// A row and its version, pending writes included.
private struct HeldRow: Sendable {
    let row: SyncbaseRow
    let seq: UInt64
}

private typealias HeldRows = [String: [String: HeldRow]]

/// What the main actor shows of the engine after a change.
private struct EngineChange: Sendable {
    /// The rows that changed. `nil`: maybe all.
    let keys: [RowKey]?
    /// The replica loaded or dropped copies of server rows, which writes did not change.
    let loaded: Bool
    let headSeq: UInt64
    let partitionSeqs: [String: UInt64]
    let pendingCount: Int
    let rejections: [SyncbaseRejection]
    let idClashes: [SyncbaseIdClash]
    /// With rows in memory: the rows of `keys` (absent: gone), or all.
    let rows: HeldRows?
    /// It ends a write that `pendingCount` counts since it was made.
    let endsWrite: Bool
    /// The first change: what the saved replica holds.
    let opened: (instantModels: [String], slices: [SyncbaseSlice])?
}

/// One engine and the queue its work runs on, in order. Each change leaves an `EngineChange` for the
/// main actor, which takes them in the same order whoever made them.
private final class EngineBox: @unchecked Sendable {
    /// The boxes of one folder share its queue, and only the latest writes: a scope can open again
    /// while work of the last time still runs.
    private final class Folder: @unchecked Sendable {
        let queue = DispatchQueue(label: "org.syncbase.engine", qos: .userInitiated)
        /// The number of the box that writes. Only used on the queue.
        var writer = 0
    }
    private struct WeakFolder { weak var folder: Folder? }
    @MainActor private static var folders: [String: WeakFolder] = [:]
    @MainActor private static var boxes = 0

    private let folder: Folder
    private let number: Int
    var queue: DispatchQueue { folder.queue }
    private let open: @Sendable () throws -> SyncbaseNativeEngine
    private let log: URL?
    private let marker: (file: URL, key: String)?
    // Only used on the queue.
    private var opened: SyncbaseNativeEngine?
    private var replaced: Bool { folder.writer > number }
    private var isMarked: Bool?
    private var logSize = 0
    private var readsRows = false
    private let models: [String]
    private let lock = NSLock()
    private var changes: [EngineChange] = []

    /// `marker` exists while the engine holds unsent writes, and says `key`.
    @MainActor init(folder: URL?, models: [String], marker: (file: URL, key: String)?, open: @escaping @Sendable () throws -> SyncbaseNativeEngine) {
        self.open = open
        self.models = models
        self.marker = marker
        log = folder?.appendingPathComponent("wal/wal.jsonl")
        Self.folders = Self.folders.filter { $0.value.folder != nil }
        Self.boxes += 1
        number = Self.boxes
        let path = folder?.standardizedFileURL.path
        self.folder = path.flatMap { Self.folders[$0]?.folder } ?? Folder()
        if let path { Self.folders[path] = WeakFolder(folder: self.folder) }
    }

    /// On the queue: the engine, opened first when it is not. After a failure the next call tries again.
    func engine() throws -> SyncbaseNativeEngine {
        if let opened { return opened }
        if replaced { throw CancellationError() }
        folder.writer = number
        let engine = try open()
        let slices = try engine.heldSlices().map(SyncbaseSlice.init), models = try engine.instantModels()
        opened = engine
        try note(engine, keys: nil, loaded: true, opened: (models, slices))
        return engine
    }

    /// Run `work`, which changes nothing that shows.
    func read<T: Sendable>(_ work: @escaping @Sendable (SyncbaseNativeEngine) throws -> T) async throws -> T {
        try await withCheckedThrowingContinuation { done in
            queue.async { done.resume(with: Result { try work(self.engine()) }) }
        }
    }

    /// On the queue: run `work`, and note the rows it says it changed.
    func change(write: String? = nil, loaded: Bool = false, queued: Bool = false, _ work: (SyncbaseNativeEngine) throws -> (keys: [RowKey]?, rejections: [SyncbaseRejection])) throws {
        do {
            let engine = try engine()
            if replaced { throw CancellationError() }
            // Make it discoverable before the engine commits to its write-ahead log.
            if write != nil, isMarked != true, let marker {
                try FileManager.default.createDirectory(at: marker.file.deletingLastPathComponent(), withIntermediateDirectories: true)
                try Data(marker.key.utf8).write(to: marker.file, options: .atomic)
                isMarked = true
            }
            let (keys, rejections) = try work(engine)
            try note(engine, keys: keys, loaded: loaded, rejections: rejections, endsWrite: queued)
        } catch {
            guard queued, let write else { throw error }
            let refused = [SyncbaseRejection(clientEventId: write, reason: String(describing: error))]
            if let opened { try note(opened, keys: [], loaded: false, rejections: refused, endsWrite: true) }
            else {
                add(EngineChange(keys: [], loaded: false, headSeq: 0, partitionSeqs: [:], pendingCount: 0, rejections: refused,
                                 idClashes: [], rows: nil, endsWrite: true, opened: nil))
            }
        }
    }

    /// Bring all rows along from now on, also those that are here.
    func readRows() {
        queue.async { [self] in
            guard !readsRows else { return }
            readsRows = true
            if let opened { try? note(opened, keys: nil, loaded: true) }
        }
    }

    private func note(_ engine: SyncbaseNativeEngine, keys: [RowKey]?, loaded: Bool, rejections: [SyncbaseRejection] = [], endsWrite: Bool = false,
                      opened: (instantModels: [String], slices: [SyncbaseSlice])? = nil) throws {
        let pending = Int(try engine.pendingCount())
        if pending == 0, isMarked != false, let marker {
            try? FileManager.default.removeItem(at: marker.file)
            isMarked = false
        }
        add(EngineChange(
            keys: keys, loaded: loaded, headSeq: engine.headSeq(),
            partitionSeqs: (try? parseJSON(engine.partitionSeqs()) as? [String: UInt64]) ?? [:],
            pendingCount: pending, rejections: rejections + Self.dropped(engine), idClashes: Self.idClashes(engine),
            rows: try readsRows ? rows(engine, keys) : nil, endsWrite: endsWrite, opened: opened
        ))
        trimLog(engine)
    }

    private func rows(_ engine: SyncbaseNativeEngine, _ keys: [RowKey]?) throws -> HeldRows {
        var held: HeldRows = [:]
        for model in keys == nil ? models : [] {
            let raw = try engine.scanModel(model: model)
            held[model] = Dictionary(try Self.decode(raw).map { ($0.row.id, $0) }) { $1 }
        }
        for key in keys ?? [] { held[key.model, default: [:]][key.id] = try Self.row(engine, key) }
        return held
    }

    static func row(_ engine: SyncbaseNativeEngine, _ key: RowKey) throws -> HeldRow? {
        guard let raw = try engine.get(model: key.model, id: key.id) else { return nil }
        guard let row = try decode("[[{\"model\":\(try jsonString(key.model)),\"id\":\(try jsonString(key.id))},\(raw)]]").first else { throw URLError(.cannotDecodeContentData) }
        return row
    }

    /// `[RowKey, RowState][]`
    private static func decode(_ raw: String) throws -> [HeldRow] {
        let rows = try parseJSON(try clientRowsFromEngine(rowsJson: raw)) as? [[String: Any]] ?? []
        let states = try parseJSON(raw) as? [[Any]] ?? []
        guard rows.count == states.count else { throw URLError(.cannotDecodeContentData) }
        return zip(rows, states).map { HeldRow(row: SyncbaseRow(appRow: $0), seq: (($1.last as? [String: Any])?["updated_seq"] as? NSNumber)?.uint64Value ?? 0) }
    }

    /// Server changes go to a log that every start reads again: write it into the rows after each megabyte.
    private func trimLog(_ engine: SyncbaseNativeEngine) {
        @Sendable func size() -> Int { log.flatMap { try? FileManager.default.attributesOfItem(atPath: $0.path)[.size] as? Int } ?? 0 }
        guard size() > logSize + 1 << 20 else { return }
        // Not in this job: what changed shows first.
        logSize = .max - 1 << 20
        queue.async { [self] in
            if !replaced { _ = try? engine.flushL0() }
            logSize = size()
        }
    }

    private func add(_ change: EngineChange) { lock.withLock { changes.append(change) } }
    func takeChanges() -> [EngineChange] {
        lock.withLock {
            defer { changes = [] }
            return changes
        }
    }

    private static func dropped(_ engine: SyncbaseNativeEngine) -> [SyncbaseRejection] {
        ((try? parseJSON(engine.takeDroppedWrites()) as? [[String: Any]]) ?? []).map {
            SyncbaseRejection(clientEventId: $0["clientEventId"] as? String ?? "", reason: $0["error"] as? String ?? "")
        }
    }

    private static func idClashes(_ engine: SyncbaseNativeEngine) -> [SyncbaseIdClash] {
        ((try? parseJSON(engine.takeIdClashes()) as? [[String: Any]]) ?? []).compactMap { clash in
            guard let key = clash["key"] as? [String: Any], let model = key["model"] as? String, let id = key["id"] as? String,
                  let shown = clash["shown"] as? String, let hidden = clash["hidden"] as? String else { return nil }
            return SyncbaseIdClash(model: model, id: id, shown: shown, hidden: hidden)
        }
    }
}

private extension URLComponents {
    /// `queryItems` leaves "+" as it is, which servers read as a space.
    mutating func setQuery(_ items: [URLQueryItem]) {
        queryItems = items
        percentEncodedQuery = percentEncodedQuery?.replacingOccurrences(of: "+", with: "%2B")
    }
}

private struct WeakLiveQuery {
    weak var query: (any LiveQueryRefreshing)?
}

/// Native iOS/macOS Syncbase client: the native engine (`blood/ffi`) as the
/// local replica, synced with a Syncbase server over HTTP and a WebSocket the
/// way `@syncbase/client` syncs a browser.
///
/// Reads come from the replica and are observable: a `SyncbaseLiveQuery`
/// keeps a query's rows current, and `row(_:_:)` / `get(_:id:)` redraw a view
/// when anything synced changes. Writes apply at once (optimistically) and go
/// to the server; its answer confirms them (`pendingCount` drops) or rejects
/// them (`rejections`), and other clients' writes arrive live.
@Observable
@MainActor
public final class SyncbaseClient {
    public let config: SyncbaseClientConfig
    public let clientId: String
    public private(set) var connectionState: SyncbaseConnectionState = .disconnected
    public private(set) var headSeq: UInt64 = 0
    public private(set) var partitionSeqs: [String: UInt64] = [:]
    /// Bumped whenever the replica changes.
    public private(set) var revision: UInt64 = 0
    /// Local writes the server has not confirmed yet.
    public private(set) var pendingCount = 0
    /// Writes the server rejected, and unconfirmed ones this client dropped: with a row it lost
    /// access to, in `clear()`, or as an older version of the app's schema made them. Oldest first.
    public private(set) var rejections: [SyncbaseRejection] = []
    /// IDs two partitions share, as met since this client opened (up to 100).
    public private(set) var idClashes: [SyncbaseIdClash] = []
    /// The last sync error, cleared by the next successful sync. When the server closed the
    /// connection, that is not enough: a write it cannot commit ends each new one soon. Then it stays
    /// until the server confirms a write or a connection lasted 30 seconds.
    public private(set) var lastError: String?
    /// Peers on each awareness channel, by client id.
    public private(set) var awarenessPeers: [String: [String: SyncbaseAwarenessPeer]] = [:]

    /// The saved rows are read. Always so on return from `init` and `openScope`, except with `keepsRowsInMemory`.
    public private(set) var isLoaded = false

    @ObservationIgnored private let engineBox: EngineBox
    /// The engine after all its work so far, which this waits for.
    private var engine: SyncbaseNativeEngine {
        get throws { try engineBox.queue.sync { try engineBox.engine() } }
    }
    /// All rows, with `keepsRowsInMemory`.
    @ObservationIgnored private var held: HeldRows = [:]
    /// Writes that wait for the engine, which `pendingCount` counts too.
    @ObservationIgnored private var queuedWrites = 0
    /// The replica is open. Its rows may still come (`isLoaded`).
    @ObservationIgnored private var isOpen = false
    /// Set in a scope that only `syncScope` uses: it has no connection and no rows in memory.
    @ObservationIgnored private var isCatchingUp = false
    /// One for a workspace and its scopes.
    @ObservationIgnored private let network: Network
    private var session: URLSession { network.session }
    @ObservationIgnored private var socket: (any SyncSocket)?
    /// The token the open connection was made with.
    @ObservationIgnored private var socketToken: String?
    @ObservationIgnored private var generation = 0
    /// `clear()` ran and no `connect()` since: nothing loads.
    @ObservationIgnored private var cleared = false
    /// Done once every `clear()` so far is.
    @ObservationIgnored private var clearing: Task<Void, Never> = Task {}
    @ObservationIgnored private var initialLoad: Task<Void, Error>?
    @ObservationIgnored private var handshake: Task<Void, Error>?
    /// The sync groups the open connection's hello named.
    @ObservationIgnored private var granted: [String]?
    /// Covers connecting, the acknowledgement and repair, except while a snapshot loads.
    @ObservationIgnored private var handshakeDeadline: Deadline?
    @ObservationIgnored private var receiveTask: Task<Void, Never>?
    /// Resumed when the client is connected or offline (`connected()`).
    @ObservationIgnored private var waiting: [CheckedContinuation<Void, Never>] = []
    /// The connections in a row that failed or ended before one was `proven`.
    @ObservationIgnored private var reconnectAttempt = 0
    /// The wait before the next attempt, which `reconnectNow` ends.
    @ObservationIgnored private var resting: Task<Void, Never>?
    /// Until then a lost connection is made again without a wait first: `reconnectNow` said that this device woke.
    @ObservationIgnored private var hurriesUntil: ContinuousClock.Instant?
    /// When the last connection was begun.
    @ObservationIgnored private var begun: ContinuousClock.Instant?
    /// The one `reconnectNow` that waits for an answer, and the connection it asks.
    @ObservationIgnored private var asking: (socket: any SyncSocket, alive: Task<Bool?, Never>)?
    /// Why the server closed the last connection, until a later one is `proven`.
    @ObservationIgnored private var ended: String?
    @ObservationIgnored private var proving: Task<Void, any Error>?
    @ObservationIgnored private var isDisposed = false
    @ObservationIgnored private var tail: Task<Void, Never> = Task {}
    /// The last pending write this connection carried: the ones after it are to be sent.
    @ObservationIgnored private var sentThrough: UInt64 = 0
    /// The one `sendPending` that runs.
    @ObservationIgnored private var sending: Task<Void, Never>?
    /// A write came while `sending` may have looked already.
    @ObservationIgnored private var sendAgain = false
    @ObservationIgnored private var subAcks: [Int: CheckedContinuation<Void, Never>] = [:]
    @ObservationIgnored private var nextAckId = 1
    /// The lists of partial models the app loaded, now or before a restart.
    @ObservationIgnored private var slices: Set<SyncbaseSlice> = []
    @ObservationIgnored private var loading: [SyncbaseSlice: Task<Void, Error>] = [:]
    /// Single rows of partial models (by `id`) that writes changed or a saved replica holds.
    @ObservationIgnored private var followed: Set<SyncbaseSlice> = []
    @ObservationIgnored private var windows: Set<UInt32> = []
    @ObservationIgnored private var awarenessLocal: [String: Data] = [:]
    @ObservationIgnored private var awarenessWatched: Set<String> = []
    @ObservationIgnored private var liveQueries: [WeakLiveQuery] = []
    @ObservationIgnored private var trackers: [WeakTracker] = []
    @ObservationIgnored private var instantModels: [String] = []
    @ObservationIgnored private let partialModels: Set<String>
    /// The models that this client leaves to its scopes.
    @ObservationIgnored private let scopedModels: Set<String>
    @ObservationIgnored private let indexedFields: [String: Set<String>]
    @ObservationIgnored private let tokens: TokenSource
    @ObservationIgnored private let commands: [SyncbaseCommand]

    /// The scope this client syncs (`openScope`): `nil` for the workspace.
    public let scopeKey: String?
    /// The server ended this user's access to the scope, or the scope was deleted: its rows are gone.
    public private(set) var isRevoked = false
    @ObservationIgnored private var previews: [RowKey: [String: Preview]] = [:]
    /// What the workspace's client keeps of each open scope.
    @ObservationIgnored private var scopes: [String: (client: SyncbaseClient, uses: Int)] = [:]
    @ObservationIgnored private var pruning: Task<Void, Never>?
    /// Set in a scope: runs when its last write is answered or its access ends.
    @ObservationIgnored private var settled: (() -> Void)?

    /// `commands` are the app's commands ported to Swift (`SyncbaseCommand`):
    /// fixed for the client's life, and registered before a saved replica's
    /// pending commands are replayed.
    public convenience init(config: SyncbaseClientConfig, commands: [SyncbaseCommand] = [], session: URLSession = .shared) throws {
        try self.init(config: config, commands: commands, network: Network(session), scopeKey: nil, tokens: TokenSource(config))
    }

    private init(config: SyncbaseClientConfig, commands: [SyncbaseCommand], network: Network, scopeKey: String?, tokens: TokenSource, isCatchingUp: Bool = false) throws {
        try Self.validateGroups(config.syncGroups ?? [])
        if config.userId.isEmpty { throw SyncbaseError.invalidArgument("a client needs the ID of its user") }
        self.scopeKey = scopeKey
        self.tokens = tokens
        self.commands = commands
        self.config = config
        clientId = UUID().uuidString.lowercased()
        self.network = network
        let registry = CommandRegistry(commands)
        #if canImport(os)
        for c in (try? parseJSON(config.commandsJSON ?? "[]") as? [[String: Any]]) ?? []
        where (c["op"] as? [String: Any])?["kind"] as? String == "serverOnly" && !registry.names.contains(c["name"] as? String ?? "") {
            commandLog.warning("command \(c["name"] as? String ?? "?", privacy: .public) has no Swift handler: its writes apply when the server commits them")
        }
        #endif
        let models = (try? parseJSON(config.schemaJSON) as? [String: Any])?["models"] as? [String: [String: Any]] ?? [:]
        let scoped = models.filter { scopeKey == nil && $0.value["scope"] is [String: Any] }.keys
        scopedModels = Set(scoped)
        partialModels = Set(models.filter { $0.value["loadStrategy"] as? String == "partial" }.keys).subtracting(scoped)
        indexedFields = models.mapValues { m in
            Set((m["fields"] as? [[String: Any]] ?? []).filter { $0["indexed"] as? Bool == true }.compactMap { $0["name"] as? String })
        }
        let dir = config.storageDirectory
        // Before this returns, also when the engine opens later, so the app can do without the folder.
        if let dir { try Self.hold(scopeKey == nil ? dir : Self.workspace(of: dir)) }
        // Versions up to 0.0.16 saved scopes in `rooms`.
        if scopeKey == nil, let dir { try? FileManager.default.moveItem(at: dir.appendingPathComponent("rooms"), to: dir.appendingPathComponent("scopes")) }
        // Index only scopes with unsent writes, so connecting never has to open every saved scope.
        let marker = scopeKey.flatMap { key in
            dir.map { (file: $0.deletingLastPathComponent().appendingPathComponent("pending").appendingPathComponent($0.lastPathComponent), key: key) }
        }
        engineBox = EngineBox(folder: dir, models: models.keys.filter { !scoped.contains($0) }, marker: marker) {
            if let dir {
                // What was left without a user is nobody's.
                if try Self.owner(dir) == nil { try Self.clear(storageDirectory: dir) }
                try Self.claim(dir, for: config.userId)
                // `pruneScopes` keeps the ones opened last.
                try? FileManager.default.setAttributes([.modificationDate: Date()], ofItemAtPath: dir.path)
            }
            let engine = try SyncbaseNativeEngine.openWithCommands(
                schemaJson: config.schemaJSON,
                storageDir: dir?.path,
                commandsJson: config.commandsJSON,
                handled: registry.names,
                handler: registry.names.isEmpty ? nil : registry
            )
            try engine.setSchemaVersion(version: config.schemaVersion)
            return engine
        }
        self.isCatchingUp = isCatchingUp
        guard config.keepsRowsInMemory else {
            _ = try engine
            showChanges()
            return
        }
        if !isCatchingUp { engineBox.readRows() }
        Task { [weak self] in
            // A failure is that of the next `connect` too, which tries again.
            do { try await self?.applied() } catch {
                self?.lastError = String(describing: error)
                self?.settled?()
            }
        }
    }

    // MARK: - Connection

    /// Load the server's state (a bootstrap, or the changes since the saved
    /// replica's head), then stay connected over the WebSocket.
    public func connect() async throws {
        disconnect()
        reconnectAttempt = 0
        ended = nil
        let attempt = generation
        if cleared {
            setState(.connecting)
            await clearing.value
            guard generation == attempt else { return }
            do { if let dir = config.storageDirectory { try await read { [config] _ in try Self.claim(dir, for: config.userId) } } } catch {
                setState(.disconnected)
                throw error
            }
        }
        cleared = false
        isDisposed = false
        setState(.connecting)
        let load = Task {
            try Task.checkCancellation()
            try await applied()
            try Task.checkCancellation()
            for scope in scopes.values where !scope.client.isCatchingUp || scope.client.pendingCount > 0 { scope.client.stayConnected() }
            try await resumePendingScopes()
            try await serial { [self] in
                if try await !read({ try $0.isComplete() }) { try await bootstrap() }
            }
        }
        initialLoad = load
        defer { if generation == attempt { initialLoad = nil } }
        do {
            try await withTaskCancellationHandler { try await load.value } onCancel: { load.cancel() }
            guard generation == attempt else { return }
            try Task.checkCancellation()
            try await openSocket()
            guard generation == attempt else { return }
            lastError = nil
        } catch {
            guard generation == attempt else { return }
            if let task = socket, !isDisposed { return socketClosed(task, error: error) }
            setState(.disconnected)
            lastError = String(describing: error)
            throw error
        }
    }

    /// Call it when this device wakes or its network changes. Lost connections, those of the open scopes
    /// too, are made again now and not after their backoff.
    ///
    /// One that seems open is asked for an answer, because a network that went away does not always say so.
    /// Without one in 0.3 seconds a second connection is tried beside it, and the first that answers stays.
    /// Say `lost` when the old ones are likely gone, such as after a long suspension or on another network:
    /// then they are made again without asking. Those begun in the last second are not.
    ///
    /// The result says whether the workspace's own connection still answered, or `nil` when there was none
    /// to ask. It can take 5 seconds.
    @discardableResult
    public func reconnectNow(lost: Bool = false) -> Task<Bool?, Never> {
        reconnectNow(lost: lost, patience: .milliseconds(300), limit: .seconds(5))
    }

    @discardableResult
    func reconnectNow(lost: Bool = false, patience: Duration, limit: Duration) -> Task<Bool?, Never> {
        let isNew = begun.map { .now < $0 + .seconds(1) } ?? false
        if lost, !isNew, scopeKey == nil { network.leave(session) }
        for scope in scopes.values { scope.client.reconnectNow(lost: lost, patience: patience, limit: limit) }
        // The system may say only after this that a connection which seems open is gone.
        hurriesUntil = .now + limit + .seconds(1)
        guard connectionState == .connected, let task = socket else {
            if connectionState == .reconnecting {
                reconnectAttempt = 0
                resting?.cancel()
            }
            // One that is being made over the network of before would wait until its deadline.
            if lost, !isNew, let task = socket {
                handshake?.cancel()
                task.cancel(with: .goingAway, reason: nil)
            }
            return Task { nil }
        }
        if lost, !isNew {
            let alive = Task { [asks = scopeKey == nil] in
                let alive = asks ? await task.answers(within: limit) : nil
                task.cancel(with: .goingAway, reason: nil)
                return alive
            }
            socketClosed(task, error: URLError(.networkConnectionLost), keeps: true)
            return alive
        }
        if let asking, asking.socket === task { return asking.alive }
        let alive = Task { await answers(task, patience: patience, limit: limit) as Bool? }
        asking = (task, alive)
        return alive
    }

    /// Whether the open connection still answers. When it does not, another takes its place.
    private func answers(_ task: any SyncSocket, patience: Duration, limit: Duration) async -> Bool {
        let used = session
        var spare: Task<Void, Never>?
        let late = Deadline(after: patience) { [weak self] in
            guard let self, socket === task else { return }
            network.leave(used)
            spare = Task { [weak self] in
                guard let next = try? await self?.dial() else { return }
                let opened = await next.task.answers(within: limit)
                guard let self, opened, !Task.isCancelled, socket === task else { return next.task.cancel(with: .goingAway, reason: nil) }
                socketClosed(task, error: URLError(.timedOut), next: next)
            }
        }
        let end = Deadline(after: limit) { [weak self] in self?.socketClosed(task, error: URLError(.timedOut)) }
        await subscribe()
        late.stop()
        end.stop()
        spare?.cancel()
        if asking?.socket === task { asking = nil }
        return socket === task
    }

    /// A JWT says when it ends. The server would refuse it then, and that costs a connection.
    /// Any other token lasts until the server refuses it.
    nonisolated static func hasEnded(_ token: String, at now: Date = .now) -> Bool {
        let parts = token.split(separator: ".", omittingEmptySubsequences: false)
        guard parts.count == 3 else { return false }
        var claims = parts[1].replacingOccurrences(of: "-", with: "+").replacingOccurrences(of: "_", with: "/")
        claims += String(repeating: "=", count: (4 - claims.count % 4) % 4)
        guard let data = Data(base64Encoded: claims), let exp = (try? JSONSerialization.jsonObject(with: data) as? [String: Any])?["exp"] as? NSNumber else { return false }
        return exp.doubleValue <= now.timeIntervalSince1970
    }

    private func rest(_ milliseconds: Double) async {
        let wait = Task<Void, Never> { try? await Task.sleep(for: .milliseconds(milliseconds)) }
        resting = wait
        await wait.value
    }

    public func disconnect() {
        for scope in scopes.values { scope.client.disconnect() }
        generation += 1
        initialLoad?.cancel()
        initialLoad = nil
        isDisposed = true
        closeSocket()
        setState(.disconnected)
    }

    private func setState(_ state: SyncbaseConnectionState) {
        connectionState = state
        guard state == .connected || state == .disconnected else { return }
        let done = waiting
        waiting = []
        for next in done { next.resume() }
    }

    /// Wait for the connection that is being made, if any. `false`: the client is offline.
    private func connected() async -> Bool {
        while connectionState == .connecting || connectionState == .reconnecting {
            await withCheckedContinuation { waiting.append($0) }
        }
        return connectionState == .connected
    }

    /// Forget everything saved, for example when the user signs out: the rows, the unsent writes,
    /// which `rejections` reports, those of the open scopes, and the token from `tokenProvider`.
    /// The client is offline after it, and loads and writes nothing until `connect()`. Another user
    /// may open the `storageDirectory` now. A `connect()` made meanwhile waits for it.
    public func clear() async throws {
        disconnect()
        cleared = true
        tokens.forget()
        let earlier = clearing
        let run = Task {
            await earlier.value
            // Opening it takes the folder for the user, so that goes first.
            _ = try await read { _ in }
            if let dir = config.storageDirectory { try Self.remove("owner", in: dir) }
            for scope in scopes.values where !scope.client.isRevoked { try await scope.client.clear() }
            if scopeKey == nil, let dir = config.storageDirectory {
                // An open engine still needs its (now empty) storage directories on reconnect.
                let open = Set(scopes.values.compactMap { $0.client.config.storageDirectory?.lastPathComponent })
                let saved = dir.appendingPathComponent("scopes")
                for name in try Self.contents(saved) where !open.contains(name) {
                    do { try await Self.replacing(saved.appendingPathComponent(name)) { try Self.remove(name, in: saved) }.read { _ in } } catch is CancellationError {}
                }
            }
            try await change(loaded: true) {
                try $0.clear()
                return nil
            }
            slices = []
            followed = []
            windows = []
            for live in liveQueries { live.query?.forget() }
            redraw(nil, loaded: true)
        }
        clearing = Task { _ = await run.result }
        try await run.value
    }

    /// Delete everything a client saved in `storageDirectory`, whoever's it is, so that any user may
    /// open it. No client may use the directory.
    public nonisolated static func clear(storageDirectory: URL) throws {
        // Rows without an owner count as deleted, so the owner goes first.
        for name in ["owner", "wal", "objects", "scopes", "rooms"] { try remove(name, in: storageDirectory) }
    }

    private nonisolated static func contents(_ dir: URL) throws -> [String] {
        do { return try FileManager.default.contentsOfDirectory(atPath: dir.path) } catch CocoaError.fileReadNoSuchFile { return [] }
    }

    private nonisolated static func remove(_ name: String, in dir: URL) throws {
        do { try FileManager.default.removeItem(at: dir.appendingPathComponent(name)) } catch CocoaError.fileNoSuchFile {}
    }

    /// The user whose data `dir` holds. The file is there before any row or write. Throws when it
    /// cannot be read, as before the first unlock of an iPhone: the data is somebody's then.
    private nonisolated static func owner(_ dir: URL) throws -> String? {
        do { return try String(contentsOf: dir.appendingPathComponent("owner"), encoding: .utf8) } catch CocoaError.fileReadNoSuchFile { return nil }
    }

    private nonisolated static func claim(_ dir: URL, for user: String) throws {
        if let owner = try owner(dir) {
            guard owner == user else { throw SyncbaseError.otherUser }
            return
        }
        try FileManager.default.createDirectory(at: dir, withIntermediateDirectories: true)
        let new = dir.appendingPathComponent("owner.new")
        try Data(user.utf8).write(to: new)
        let file = try FileHandle(forUpdating: new)
        try file.synchronize()
        try file.close()
        try FileManager.default.moveItem(at: new, to: dir.appendingPathComponent("owner"))
    }

    #if !os(iOS)
    /// The lock on each directory this process opened, kept until the process ends.
    private nonisolated(unsafe) static var locks: [String: Int32] = [:]
    private nonisolated static let locking = NSLock()
    #endif

    /// Keep other copies of the app out of `dir`: two would overwrite each other's files.
    private nonisolated static func hold(_ dir: URL) throws {
        #if !os(iOS)
        // Not there: iOS runs one copy of an app, and ends one suspended with a lock in a shared folder.
        let path = dir.standardizedFileURL.path
        try locking.withLock {
            if let file = locks[path] {
                var mine = stat(), there = stat()
                if fstat(file, &mine) == 0, stat(path + "/lock", &there) == 0, mine.st_ino == there.st_ino { return }
                // The app deleted the directory since.
                close(file)
                locks[path] = nil
            }
            try FileManager.default.createDirectory(at: dir, withIntermediateDirectories: true)
            let file = open(path + "/lock", O_RDWR | O_CREAT | O_CLOEXEC, 0o600)
            guard file >= 0 else { throw CocoaError(.fileWriteUnknown) }
            // The process has this lock, so another client in it may open the directory.
            guard lockf(file, F_TLOCK, 0) == 0 else {
                close(file)
                throw SyncbaseError.inUse
            }
            locks[path] = file
        }
        #endif
    }

    // MARK: - Scopes

    /// The `storageDirectory` that the scope directory `dir` is in.
    private nonisolated static func workspace(of dir: URL) -> URL { dir.deletingLastPathComponent().deletingLastPathComponent() }

    /// How many scopes stay on disk.
    static var savedScopes = 500

    /// Delete the saved scopes opened longest ago, except those in use or with unsent writes.
    private func pruneScopes() {
        guard let dir = config.storageDirectory?.appendingPathComponent("scopes") else { return }
        let limit = Self.savedScopes
        pruning?.cancel()
        pruning = Task {
            let old = await Task.detached { () -> [String] in
                // An app may keep files of its own beside the scopes.
                let names = ((try? Self.contents(dir)) ?? []).filter { $0.count == 64 }
                guard names.count > limit else { return [] }
                let opened = names.map { name in
                    let scope = dir.appendingPathComponent(name)
                    let date = (try? FileManager.default.attributesOfItem(atPath: scope.path)[.modificationDate]) as? Date
                    // Deleting a scope gives its folder a new date. The owner goes first, so look for it after the date.
                    return (name, FileManager.default.fileExists(atPath: scope.appendingPathComponent("owner").path) ? date ?? .distantPast : .distantPast)
                }
                return opened.sorted { $0.1 > $1.1 }.dropFirst(limit).map(\.0)
            }.value
            guard !Task.isCancelled, !cleared else { return }
            let used = Set(scopes.values.compactMap { $0.client.config.storageDirectory?.lastPathComponent })
            for name in old where !used.contains(name) {
                let scope = dir.appendingPathComponent(name)
                let box = Self.replacing(scope) {
                    guard !FileManager.default.fileExists(atPath: dir.appendingPathComponent("pending").appendingPathComponent(name).path) else { return }
                    // Cut short, what is left still counts as deleted.
                    try Self.clear(storageDirectory: scope)
                    try Self.remove(name, in: dir)
                }
                box.queue.async { _ = try? box.engine() }
            }
        }
    }

    /// The key is server data, not a path. Different keys must also stay distinct on case-insensitive disks.
    private func scopeDirectory(_ key: String) -> URL? {
        config.storageDirectory.map { dir in
            let name = SHA256.hash(data: Data(key.utf8)).map { String(format: "%02x", $0) }.joined()
            return dir.appendingPathComponent("scopes").appendingPathComponent(name)
        }
    }

    private func resumePendingScopes() async throws {
        guard scopeKey == nil, let dir = config.storageDirectory else { return }
        let pending = dir.appendingPathComponent("scopes/pending")
        let keys = try await Task.detached {
            try Self.contents(pending).filter { !$0.hasPrefix(".") }.compactMap { name in
                // One that is gone since: its writes were just confirmed, or it was a file still being written.
                do { return try String(contentsOf: pending.appendingPathComponent(name), encoding: .utf8) } catch CocoaError.fileReadNoSuchFile { return nil }
            }
        }.value
        try Task.checkCancellation()
        for key in keys where scopes[key] == nil {
            // A crash can leave a marker just before a write or just after its confirmation: opening removes it.
            _ = try openScope(key)
            closeScope(key)
        }
    }

    /// Open the scope `key` (`"session:<id>"`): the rows of the models whose `scope` has that kind,
    /// for the parent row with that ID. With `storageDirectory` its saved rows are ready on return, or
    /// with `keepsRowsInMemory` once `isLoaded`. Read, write
    /// and show presence through it. It connects and disconnects with this client. Each call needs
    /// one `closeScope`; calls for an open scope return the same client.
    public func openScope(_ key: String) throws -> SyncbaseClient {
        let scope = try holdScope(key, catchingUp: false)
        guard scope.isCatchingUp else { return scope }
        scope.isCatchingUp = false
        if config.keepsRowsInMemory {
            scope.isLoaded = false
            scope.engineBox.readRows()
            Task { try? await scope.applied() }
        }
        if generation > 0, !isDisposed { scope.stayConnected() }
        return scope
    }

    /// Bring a scope that is not open up to date on disk, so that it opens with what the server has now.
    /// One request does it, without a connection. For an open scope there is nothing to do.
    public func syncScope(_ key: String) async throws {
        if let open = scopes[key], !open.client.isRevoked {
            if open.client.isCatchingUp { try await open.client.initialLoad?.value }
            return
        }
        let scope = try holdScope(key, catchingUp: true)
        defer { closeScope(key) }
        let attempt = scope.generation
        let load = Task {
            try await scope.applied()
            try await scope.serial {
                if try await scope.read({ try $0.isComplete() }) { try await scope.catchUp() } else { try await scope.bootstrap() }
            }
        }
        scope.initialLoad = load
        defer { if scope.generation == attempt { scope.initialLoad = nil } }
        try await withTaskCancellationHandler { try await load.value } onCancel: { load.cancel() }
        // Only a connection sends writes. The scope closes once they are answered.
        if scope.isCatchingUp, scope.pendingCount > 0, generation > 0, !isDisposed { scope.stayConnected() }
    }

    private func holdScope(_ key: String, catchingUp: Bool) throws -> SyncbaseClient {
        guard scopeKey == nil else { throw SyncbaseError.invalidArgument("a scope has no scopes") }
        guard !cleared else { throw SyncbaseError.invalidArgument("the replica was cleared: connect before opening a scope") }
        if let open = scopes[key], !open.client.isRevoked {
            scopes[key] = (open.client, open.uses + 1)
            open.client.settled = nil
            return open.client
        }
        let parts = key.split(separator: ":", maxSplits: 1).map(String.init)
        var schema = try parseJSON(config.schemaJSON) as? [String: Any] ?? [:]
        // A bootstrap brings all rows of a scope, except of the models that load in parts.
        let models = (schema["models"] as? [String: [String: Any]] ?? [:])
            .filter { ($0.value["scope"] as? [String: Any])?["kind"] as? String == parts.first }
            .mapValues { ($0["scope"] as? [String: Any])?["load"] as? String == "partial" ? $0 : $0.merging(["loadStrategy": "instant"]) { $1 } }
        guard parts.count == 2, !parts[1].contains("/"), !models.isEmpty else {
            throw SyncbaseError.invalidArgument("unknown scope \(key)")
        }
        schema["models"] = models
        let scope = try SyncbaseClient(config: SyncbaseClientConfig(
            baseURL: config.baseURL, schemaJSON: try jsonString(schema), userId: config.userId, syncGroups: config.syncGroups,
            storageDirectory: scopeDirectory(key), schemaVersion: config.schemaVersion, syncGroupTemplates: config.syncGroupTemplates, commandsJSON: config.commandsJSON, keepsRowsInMemory: config.keepsRowsInMemory
        ), commands: commands, network: network, scopeKey: key, tokens: tokens, isCatchingUp: catchingUp)
        scopes[key] = (scope, (scopes[key]?.uses ?? 0) + 1)
        if !catchingUp, generation > 0, !isDisposed { scope.stayConnected() }
        return scope
    }

    /// Undo one `openScope`. After the last one the scope disconnects, once the server answered its
    /// writes, and its memory is free when the app lets go of it. The 500 scopes opened last stay on disk.
    public func closeScope(_ key: String) {
        guard let open = scopes[key] else { return }
        scopes[key]!.uses = max(0, open.uses - 1)
        guard open.uses <= 1 else { return }
        let end = { [weak self, weak client = open.client] in
            guard let self, let client, self.scopes[key]?.client === client else { return }
            self.scopes[key] = nil
            client.settled = nil
            client.disconnect()
            self.pruneScopes()
        }
        // Until its replica is read, or that failed, nobody knows whether it holds unsent writes.
        let scope = open.client, isKnown = scope.isLoaded || scope.isRevoked || scope.lastError != nil
        if scope.pendingCount == 0, isKnown { end() } else { scope.settled = end }
    }

    /// The workspace confirmed that a scope was deleted or access ended while it was closed.
    /// Discard its saved rows and unsent writes. For ordinary navigation use `closeScope`.
    public func forgetScope(_ key: String) throws {
        guard scopeKey == nil, !cleared else { throw SyncbaseError.invalidArgument("expected a workspace") }
        scopes[key]?.client.endAccess()
        guard let dir = scopeDirectory(key) else { return }
        let box = Self.replacing(dir) {
            try Self.remove(dir.lastPathComponent, in: dir.deletingLastPathComponent().appendingPathComponent("pending"))
            try Self.remove(dir.lastPathComponent, in: dir.deletingLastPathComponent())
        }
        if config.keepsRowsInMemory { box.queue.async { _ = try? box.engine() } }
        else { do { _ = try box.queue.sync { try box.engine() } } catch is CancellationError {} }
    }

    /// Runs `remove` once the engine that may still work in `dir` can write there no more, and ends as cancelled.
    private static func replacing(_ dir: URL, _ remove: @escaping @Sendable () throws -> Void) -> EngineBox {
        EngineBox(folder: dir, models: [], marker: nil) {
            try Self.hold(Self.workspace(of: dir))
            try remove()
            throw CancellationError()
        }
    }

    /// `connect`, again until it works: nobody waits for a scope's first connection.
    private func stayConnected() {
        guard !isRevoked else { return }
        let scheduled = generation
        Task { [weak self] in
            guard self?.generation == scheduled else { return }
            var delay = 500
            while let self {
                do { return try await self.connect() } catch {
                    guard !self.isDisposed else { return }
                    self.setState(.reconnecting)
                    let attempt = self.generation
                    await self.rest(Double(delay))
                    guard self.generation == attempt else { return }
                    delay = min(delay * 2, 16_000)
                }
            }
        }
    }

    /// The server says that this user may not read the scope any more, or that it is deleted.
    private func endAccess() {
        guard scopeKey != nil, !isRevoked else { return }
        isRevoked = true
        disconnect()
        // Also forget the cursor and pending commands so a later grant starts with a fresh bootstrap.
        let dir = config.storageDirectory
        try? submit {
            if let dir { try? Self.remove("owner", in: dir) }
            try $0.clear()
            return nil
        }
        held = [:]
        previews.removeAll()
        redraw(nil, loaded: false)
        settled?()
    }

    /// Show what a job has written of a field so far. It goes with the next change of the row.
    private func receivePreview(_ frame: [String: Any]) {
        guard let model = frame["model"] as? String, let id = frame["id"] as? String, let field = frame["field"] as? String,
              let value = frame["value"] as? String, let baseSeq = (frame["baseSeq"] as? NSNumber)?.uint64Value,
              let attempt = (frame["attempt"] as? NSNumber)?.uint64Value, let seq = (frame["streamSeq"] as? NSNumber)?.uint64Value
        else { return }
        let key = RowKey(model: model, id: id)
        // `changed` checks the base again when the replica moves. Tokens in the same
        // stream don't need to fetch and decode the underlying row each time.
        guard (previews[key]?.first?.value.baseSeq ?? version(model, id)) == baseSeq else { return }
        if let shown = previews[key]?[field], shown.order >= (attempt, seq) { return }
        previews[key, default: [:]][field] = Preview(value: value, baseSeq: baseSeq, order: (attempt, seq))
        redraw([key], loaded: true, preview: true)
    }

    /// The version of the row shown, pending writes included.
    private func version(_ model: String, _ id: String) -> UInt64? {
        if config.keepsRowsInMemory { return held[model]?[id]?.seq }
        return try? EngineBox.row(engine, RowKey(model: model, id: id))?.seq
    }

    private func previewed(_ row: SyncbaseRow, select: [String]? = nil) -> SyncbaseRow {
        guard let shown = previews[RowKey(model: row.model, id: row.id)] else { return row }
        let values = shown.filter { select?.contains($0.key) ?? true }.mapValues { SyncbaseValue.string($0.value) }
        return SyncbaseRow(model: row.model, id: row.id, fields: row.fields.merging(values) { $1 }, crdtUpdates: row.crdtUpdates)
    }

    // MARK: - Engine work

    /// Ask the engine, or that of a load, off the main thread.
    private func read<T: Sendable>(on load: SyncbaseNativeEngine? = nil, _ work: @escaping @Sendable (SyncbaseNativeEngine) throws -> T) async throws -> T {
        if let load { return try await Task.detached { try work(load) }.value }
        // What opened it, or the work before, shows first.
        defer { showChanges() }
        return try await engineBox.read(work)
    }

    /// Change the replica off the main thread, and show the rows that `work` says it changed (`nil`: maybe all).
    private func change(loaded: Bool = false, _ work: @escaping @Sendable (SyncbaseNativeEngine) throws -> [RowKey]?) async throws {
        try await change(loaded: loaded, rejecting: { (try work($0), []) })
    }

    private func change(loaded: Bool = false, rejecting work: @escaping @Sendable (SyncbaseNativeEngine) throws -> (keys: [RowKey]?, rejections: [SyncbaseRejection])) async throws {
        let box = engineBox
        defer { showChanges() }
        try await box.read { _ in try box.change(loaded: loaded, work) }
    }

    /// Change the replica before this returns, or with `keepsRowsInMemory` soon after. `write`: the ID of the write it is.
    private func submit(write: String? = nil, _ work: @escaping @Sendable (SyncbaseNativeEngine) throws -> [RowKey]?) throws {
        let box = engineBox
        guard config.keepsRowsInMemory else {
            defer { showChanges() }
            return try box.queue.sync { try box.change(write: write) { (try work($0), []) } }
        }
        if write != nil {
            queuedWrites += 1
            pendingCount += 1
        }
        box.queue.async {
            try? box.change(write: write, queued: write != nil) { (try work($0), []) }
            Task { @MainActor [weak self] in self?.showChanges() }
        }
    }

    /// Wait until the saved rows and all writes so far show (`keepsRowsInMemory`).
    public func applied() async throws {
        try await read { _ in }
    }

    /// Show what the engine changed: observers redraw.
    private func showChanges() {
        for change in engineBox.takeChanges() {
            if let opened = change.opened {
                instantModels = opened.instantModels.filter { !scopedModels.contains($0) }
                slices.formUnion(opened.slices.filter { $0.field != "id" })
                followed.formUnion(opened.slices.filter { $0.field == "id" })
            }
            if change.endsWrite { queuedWrites -= 1 }
            // A write that failed before the engine opened says nothing of the replica.
            if change.opened != nil { isOpen = true }
            if isOpen {
                headSeq = change.headSeq
                partitionSeqs = change.partitionSeqs
            }
            pendingCount = change.pendingCount + queuedWrites
            rejections += change.rejections
            for clash in change.idClashes where idClashes.count < 100 && !idClashes.contains(where: { $0.model == clash.model && $0.id == clash.id }) {
                idClashes.append(clash)
            }
            if !isRevoked, let rows = change.rows {
                if let keys = change.keys {
                    for key in keys { held[key.model, default: [:]][key.id] = rows[key.model]?[key.id] }
                } else { held = rows }
            }
            if isOpen, !isLoaded, !config.keepsRowsInMemory || change.rows != nil || isCatchingUp { isLoaded = true }
            if let keys = change.keys {
                if !previews.isEmpty {
                    for key in keys where previews[key] != nil && previews[key]?.first?.value.baseSeq != version(key.model, key.id) {
                        previews[key] = nil
                    }
                }
            } else {
                previews.removeAll()
            }
            redraw(change.keys, loaded: change.loaded)
            if isLoaded, pendingCount == 0 { settled?() }
        }
    }

    /// Run sync work that changes the replica in order (bootstraps, catch-ups, batches, loads).
    private func serial<T: Sendable>(_ work: @escaping @MainActor () async throws -> T) async throws -> T {
        let prev = tail
        let task = Task { @MainActor in
            await prev.value
            try Task.checkCancellation()
            return try await work()
        }
        tail = Task { _ = await task.result }
        return try await withTaskCancellationHandler { try await task.value } onCancel: { task.cancel() }
    }

    // MARK: - HTTP

    /// The URL of a `sync/` route: the workspace's, or that of this client's scope.
    private func url(_ path: String) -> URL {
        config.baseURL.appendingPathComponent(scopeKey.map { "sync/scopes/\($0)/" } ?? "sync/").appendingPathComponent(path)
    }

    private static let headerCharacters = CharacterSet(charactersIn: "!" ... "~").subtracting(CharacterSet(charactersIn: "%"))

    private func request(_ path: String, query: [URLQueryItem] = [], body: Data? = nil, token: String?) -> URLRequest {
        var components = URLComponents(url: url(path), resolvingAgainstBaseURL: false)!
        if !query.isEmpty { components.setQuery(query) }
        var req = URLRequest(url: components.url!)
        req.setValue("application/json", forHTTPHeaderField: "Accept")
        req.setValue(String(config.schemaVersion), forHTTPHeaderField: "x-syncbase-schema-version")
        // Bytes outside "!" to "~", and "%", are written "%XX".
        req.setValue(config.userId.addingPercentEncoding(withAllowedCharacters: Self.headerCharacters), forHTTPHeaderField: "x-user")
        if let token { req.setValue("Bearer \(token)", forHTTPHeaderField: "Authorization") }
        if let body {
            req.httpMethod = "POST"
            req.httpBody = body
            req.setValue("application/json", forHTTPHeaderField: "Content-Type")
        }
        return req
    }

    /// Read from the server, for 10 seconds again when that fails for the moment: the server restarts, is busy
    /// or builds an index. Not when `once`, for reads of a connection that is being made: that is itself made again.
    /// `idleTimeout`: seconds without a byte before the request fails. `URLSession` restarts it as data arrives.
    private func fetch(_ path: String, query: [URLQueryItem] = [], body: Data? = nil, idleTimeout: TimeInterval? = nil, once: Bool = false) async throws -> Data {
        let end = ContinuousClock.now + .seconds(10)
        var wait = 250.0
        while true {
            var asked: Double?
            do {
                return try await fetchOnce(path, query: query, body: body, idleTimeout: idleTimeout, retryAfter: &asked)
            } catch {
                let pause = Duration.milliseconds(max((asked ?? 0) * 1000, wait * .random(in: 0.5 ... 1)))
                // Offline it fails at once.
                guard !once, isPassing(error), !(error is URLError) || connectionState == .connected, ContinuousClock.now + pause < end else { throw error }
                try await Task.sleep(for: pause)
                wait = min(wait * 2, 4000)
            }
        }
    }

    /// `retryAfter`: the seconds that a server which refuses asks to wait.
    private func fetchOnce(_ path: String, query: [URLQueryItem], body: Data?, idleTimeout: TimeInterval?, retryAfter: inout Double?) async throws -> Data {
        func send() async throws -> (Data, HTTPURLResponse?, String?) {
            let token = try await tokens.token()
            var req = request(path, query: query, body: body, token: token)
            if let idleTimeout { req.timeoutInterval = idleTimeout }
            let (data, resp) = try await session.data(for: req)
            try Task.checkCancellation()
            return (data, resp as? HTTPURLResponse, token)
        }
        var (data, response, token) = try await send()
        if response?.statusCode == 401, tokens.refused(token) { (data, response, token) = try await send() }
        let status = response?.statusCode ?? 0
        if status == 403 || status == 410 { endAccess() }
        if status == 426 { throw SyncbaseError.upgradeRequired(String(decoding: data, as: UTF8.self)) }
        guard (200 ..< 300).contains(status) else {
            retryAfter = response?.value(forHTTPHeaderField: "Retry-After").flatMap(Double.init)
            throw SyncbaseError.http(status: status, path: path, body: String(decoding: data, as: UTF8.self))
        }
        return data
    }

    private var groupsParam: [URLQueryItem] { config.syncGroups.map { [URLQueryItem(name: "syncGroups", value: $0.joined(separator: ","))] } ?? [] }

    // MARK: - Ingest

    /// Rows a response carries (`rows: [{key, row}]`), taken in off the main thread. `setHead`: they
    /// replace the replica. Otherwise they are the rows of `slice`, or of a query (`nil`), fetched
    /// since the engine gave `token`: without one, since now.
    func hydrate(body: Data, setHead: Bool, slice: SyncbaseSlice? = nil, token: UInt64? = nil) async throws {
        if setHead {
            let load = try await read { try $0.beginLoad() }
            try await fill(load, body: body)
            return try await finish(load)
        }
        try await change(loaded: true) {
            Self.affected(try parseJSON($0.hydrateSlice(slice: slice?.engineSlice, rowsJson: try Self.engineRows(body), token: try token ?? $0.readToken())))
        }
    }

    private nonisolated static func engineRows(_ body: Data) throws -> String {
        let obj = try JSONSerialization.jsonObject(with: body) as? [String: Any]
        return try engineRowsFromServer(rowsJson: try jsonString(obj?["rows"] ?? []))
    }

    /// Put a bootstrap in the engine of a load. It covers the groups the connection's hello named and
    /// no more: one the user got since may send no events here, so the next hello must load it again.
    private func fill(_ load: SyncbaseNativeEngine, body: Data) async throws {
        let asked = config.syncGroups ?? [], granted = granted
        try await Task.detached {
            let obj = try JSONSerialization.jsonObject(with: body) as? [String: Any] ?? [:]
            let given = obj["syncGroups"] as? [String] ?? asked
            if let granted, !Set(granted).isSubset(of: given) { throw ShortAnswer(path: "sync/bootstrap") }
            try load.loadSnapshot(rowsJson: try Self.engineRows(body), headSeq: (obj["headSeq"] as? NSNumber)?.uint64Value ?? 0,
                                  partitionsJson: jsonString(obj["partitionSeqs"] ?? [:]), groups: granted ?? given)
            try load.setNote(note: jsonString(obj["dataIds"] ?? [:]))
        }.value
    }

    /// Show the rows of `load` instead of the replica's, in one step.
    private func finish(_ load: SyncbaseNativeEngine) async throws {
        try Task.checkCancellation()
        try await change(loaded: true) {
            try $0.finishLoad(load: load)
            return nil
        }
    }

    /// Refuse an answer that covers fewer sync groups than `target` holds, and connect again.
    private func check(_ answer: [String: Any], path: String, on load: SyncbaseNativeEngine? = nil) async throws {
        guard scopeKey == nil, let given = answer["syncGroups"] as? [String], try await !read(on: load, { try $0.coversGroups(given: given) }) else { return }
        let error = ShortAnswer(path: path)
        if let task = socket, handshake == nil { socketClosed(task, error: error) }
        throw error
    }

    /// `nil` asks for a fresh snapshot. Never silently skip an unknown invalidation.
    private nonisolated static func affected(_ value: Any?) -> [RowKey]? {
        guard let rows = value as? [[String: Any]] else { return nil }
        var keys: [RowKey] = []
        for row in rows {
            guard let key = row["key"] as? [String: String], let model = key["model"], let id = key["id"] else { return nil }
            keys.append(RowKey(model: model, id: id))
        }
        return keys
    }

    /// Observe `revision` and call `take()` on this tracker to update an existing
    /// collection by ID instead of rerunning its query. Tracks the local replica only.
    public func trackChanges() -> SyncbaseChangeTracker {
        let tracker = SyncbaseChangeTracker()
        trackers.removeAll { $0.tracker == nil }
        trackers.append(WeakTracker(tracker: tracker))
        return tracker
    }

    private func redraw(_ keys: [RowKey]?, loaded: Bool, preview: Bool = false) {
        trackers.removeAll { $0.tracker == nil }
        for weakTracker in trackers {
            guard let tracker = weakTracker.tracker, !tracker.pending.reset else { continue }
            guard let keys else { tracker.pending = SyncbaseChanges(reset: true); continue }
            for key in keys {
                if preview, let fields = previews[key] {
                    if tracker.pending.rows[key.model]?[key.id] == .refresh { continue }
                    tracker.pending.rows[key.model, default: [:]][key.id] = .preview(fields.mapValues(\.value))
                } else {
                    tracker.pending.rows[key.model, default: [:]][key.id] = .refresh
                }
            }
        }
        revision &+= 1
        guard !liveQueries.isEmpty else { return }
        let models = keys.map { Set($0.map(\.model)) }
        liveQueries.removeAll { $0.query == nil }
        for live in liveQueries {
            if let q = live.query, models?.contains(q.model) != false { q.refresh(loaded: loaded) }
        }
    }

    /// The ID of the data that the rows are of, by partition, which the engine keeps beside them.
    private nonisolated static func dataIds(_ engine: SyncbaseNativeEngine) throws -> [String: String] {
        let note = try engine.note()
        return note.isEmpty ? [:] : try parseJSON(note) as? [String: String] ?? [:]
    }

    /// Replace the replica with the server's rows, once all are read: a failed read leaves the old ones.
    func bootstrap() async throws {
        let deadline = handshakeDeadline
        deadline?.pause()
        defer { deadline?.resume() }
        let load = try await read { try $0.beginLoad() }
        // A server from before scopes loaded in parts ignores this and sends all rows, which is only slower.
        let parts = scopeKey != nil && !partialModels.isEmpty ? [URLQueryItem(name: "partial", value: "1")] : []
        try await fill(load, body: try await fetch("bootstrap", query: groupsParam + parts, idleTimeout: 10, once: true))
        // Bootstrap carries instant models only: fetch the rows of partial ones held here too.
        let held = Array(slices.union(followed).union(try await read { try $0.heldSlices().map(SyncbaseSlice.init) }))
        let lists = try await fetchSlices(held, for: load)
        try await Task.detached {
            for (slice, body) in zip(held, lists) {
                _ = try load.hydrateSlice(slice: slice.engineSlice, rowsJson: try Self.engineRows(body), token: try load.readToken())
            }
        }.value
        // The lists were read after the bootstrap: with the changes between, no commit shows in part.
        if !held.isEmpty { try await catchUp(on: load) }
        try await finish(load)
        // The server's pages and totals may have changed meanwhile.
        for live in liveQueries { live.query?.askAgain() }
    }

    /// A page is small: it gets 10 seconds in all, so a stalled one cannot hold up later sync work.
    private func fetchDelta(_ query: [URLQueryItem]) async throws -> Data {
        // Servers refuse a URL over about 16 KB, so a large set goes in the body.
        let hashes = subscriptions()
        let body = hashes.count > 500 ? Data(try jsonString(["subscriptions": hashes]).utf8) : nil
        let set = URLQueryItem(name: "subscriptions", value: hashes.map(String.init).joined(separator: ","))
        let work = Task { try await fetch("delta", query: body == nil ? query + [set] : query, body: body, once: true) }
        let deadline = Deadline(after: .seconds(10)) { work.cancel() }
        defer { deadline.stop() }
        return try await withTaskCancellationHandler { try await work.value } onCancel: { work.cancel() }
    }

    /// `load`: the engine of a bootstrap that is still loading; otherwise the replica catches up.
    private func catchUp(head: UInt64? = nil, vector: [String: UInt64]? = nil, on load: SyncbaseNativeEngine? = nil) async throws {
        func position() async throws -> (head: UInt64, partitions: [String: UInt64]) {
            guard let load else { return (headSeq, partitionSeqs) }
            return try await read(on: load) { ($0.headSeq(), try parseJSON($0.partitionSeqs()) as? [String: UInt64] ?? [:]) }
        }
        func covered(_ at: (head: UInt64, partitions: [String: UInt64])) -> Bool {
            if let vector { return vector.allSatisfy { at.partitions[$0.key, default: 0] >= $0.value } }
            return head.map { at.head >= $0 } ?? false
        }
        var replaced = false, at = try await position()
        while !covered(at) {
            let (from, old) = at
            var items = groupsParam + [URLQueryItem(name: "lastSeq", value: String(from)), URLQueryItem(name: "limit", value: "250")]
            if vector != nil || !old.isEmpty {
                items.append(URLQueryItem(name: "partitionSeqs", value: try jsonString(old)))
            }
            if let head {
                var through: [String: Any] = ["headSeq": head]
                through["partitionSeqs"] = vector
                items.append(URLQueryItem(name: "through", value: try jsonString(through)))
            }
            let body = try await fetchDelta(items)
            let page = try await Task.detached { Frame(fields: try JSONSerialization.jsonObject(with: body) as? [String: Any] ?? [:]) }.value, obj = page.fields
            let behind = old.isEmpty && (obj["headSeq"] as? NSNumber).map { $0.uint64Value < from } ?? false
            if behind || obj["rebootstrapRequired"] as? Bool == true || !(obj["rebootstrapPartitions"] as? [String] ?? []).isEmpty {
                guard !replaced, load == nil else { throw URLError(.badServerResponse) }
                replaced = true
                try await bootstrap()
                if head == nil && vector == nil { return }
            } else {
                try await check(obj, path: "sync/delta", on: load)
                try await applyBatch(obj, on: load)
                if obj["hasMore"] as? Bool != true && head == nil && vector == nil { return }
            }
            at = try await position()
            if covered(at) { return }
            let progress = at.partitions.isEmpty ? at.head > from : at.partitions.contains { $0.value > old[$0.key, default: 0] }
            guard progress else { throw SyncbaseError.invalidArgument("delta made no cursor progress") }
        }
    }

    /// Apply a server batch (a `delta` frame or a `/sync/delta` page).
    func applyBatch(_ batch: [String: Any], on load: SyncbaseNativeEngine? = nil) async throws {
        let batch = Frame(fields: batch)
        @Sendable func apply(_ engine: SyncbaseNativeEngine) throws -> [RowKey]? {
            guard let json = try engineBatchFromServer(batchJson: try jsonString(batch.fields), headSeq: engine.headSeq()) else { return [] }
            return Self.affected(try parseJSON(engine.applyServerBatch(batchJson: json)))
        }
        if let load { return _ = try await read(on: load, apply) }
        let rejected = (batch.fields["rejected"] as? [[String: Any]] ?? []).compactMap { r in
            (r["clientEventId"] as? String).map { SyncbaseRejection(clientEventId: $0, reason: r["reason"] as? String ?? "") }
        }
        try await change(rejecting: { (try apply($0), rejected) })
    }

    // MARK: - WebSocket

    /// A connection that was begun, and the token it was begun with.
    private typealias Dialed = (task: any SyncSocket, token: String?)

    private func openSocket() async throws {
        closeSocket()
        try await openSocket(dialed: dial())
    }

    private func openSocket(dialed: Dialed) async throws {
        socketToken = dialed.token
        try await openSocket(dialed.task)
    }

    private func dial() async throws -> Dialed {
        let attempt = generation
        let token = try await tokens.token()
        guard generation == attempt else { throw CancellationError() }
        var components = URLComponents(url: url("ws"), resolvingAgainstBaseURL: false)!
        components.scheme = components.scheme == "https" ? "wss" : "ws"
        var items = groupsParam + [
            URLQueryItem(name: "clientId", value: clientId),
            URLQueryItem(name: "lastSeq", value: String(headSeq)),
            URLQueryItem(name: "schemaVersion", value: String(config.schemaVersion)),
            URLQueryItem(name: "user", value: config.userId),
        ]
        if let token { items.append(URLQueryItem(name: "token", value: token)) }
        components.setQuery(items)
        let task: URLSessionWebSocketTask = session.webSocketTask(with: components.url!)
        task.maximumMessageSize = 64 << 20
        task.resume()
        return (task, token)
    }

    func openSocket(_ task: any SyncSocket, deadline: Duration = .seconds(10)) async throws {
        socket = task
        begun = .now
        sentThrough = 0
        let work = Task { try await self.repairAndDrain(task) }
        handshake = work
        let timeout = Deadline(after: deadline) { [self] in
            guard socket === task, handshake != nil else { return }
            work.cancel()
            task.cancel(with: .goingAway, reason: nil)
        }
        handshakeDeadline = timeout
        defer { timeout.stop() }
        do {
            try await work.value
        } catch {
            guard socket === task else { return }
            refused(task)
            guard !isRevoked else { return }
            throw error
        }
        guard socket === task, !work.isCancelled else { return }
        await sendPending()
        announceAwareness()
    }

    /// Act on why the server did not open `task` or closed it: the token, or the access to this scope.
    private func refused(_ task: any SyncSocket) {
        guard let task = task as? URLSessionWebSocketTask else { return }
        let status = (task.response as? HTTPURLResponse)?.statusCode
        switch task.closeCode.rawValue {
        case 4401: _ = tokens.refused(socketToken)
        case 4403, 4410: endAccess()
        default:
            if status == 401 { _ = tokens.refused(socketToken) }
            if status == 403 || status == 410 { endAccess() }
        }
    }

    private func repairAndDrain(_ task: any SyncSocket) async throws {
        // A binary hello: the server answers in `SBW1` frames from then on.
        var hello: [String: Any] = [
            "type": "hello",
            "clientId": clientId,
            "userId": config.userId,
            "lastSeq": headSeq,
            "partitionSeqs": partitionSeqs,
            "subscriptions": subscriptions(),
            "schemaVersion": config.schemaVersion,
        ]
        hello["syncGroups"] = config.syncGroups
        if scopeKey != nil { hello["capabilities"] = ["stream_relay"] }
        try await task.send(.data(try encodeWireJson(json: try jsonString(hello))))
        let probe: [String: Any] = ["type": "subscribe", "subscriptions": subscriptions(), "ackId": 0]
        try await task.send(.data(try encodeWireJson(json: try jsonString(probe))))
        var pending: [URLSessionWebSocketTask.Message] = []
        var bytes = 0
        func buffer(_ message: URLSessionWebSocketTask.Message) throws {
            switch message {
            case let .data(data): bytes += data.count
            case let .string(text): bytes += text.utf8.count
            @unknown default: throw URLError(.cannotDecodeContentData)
            }
            guard bytes <= 1 << 20 else { throw URLError(.dataLengthExceedsMaximum) }
            pending.append(message)
        }
        var target: UInt64?
        var partitions: [String: UInt64]?
        // Which data the server has, by partition, "" without partitions.
        var dataIds: [String: String]?
        var groups = config.syncGroups ?? []
        while true {
            let message = try await task.receive()
            let msg = try await Self.decode(message).fields
            groups = msg["syncGroups"] as? [String] ?? groups
            if msg["type"] as? String == "hello_ack" {
                target = msg["headSeq"] as? UInt64
                partitions = msg["partitionSeqs"] as? [String: UInt64]
                dataIds = msg["dataIds"] as? [String: String]
                break
            }
            if msg["type"] as? String == "subscribed", msg["ackId"] as? Int == 0,
               !(msg["capabilities"] as? [String] ?? []).contains("hello_ack") { break }
            try buffer(message)
        }
        try Task.checkCancellation()
        receiveTask = Task { [weak self] in
            do {
                while !Task.isCancelled {
                    let message = try await task.receive()
                    guard let self, self.socket === task else { return }
                    if self.handshake == nil { try await self.receive(message, from: task) }
                    else { try buffer(message) }
                }
            } catch {
                guard let self, self.socket === task else { return }
                if let handshake = self.handshake {
                    handshake.cancel()
                    return
                }
                self.socketClosed(task, error: error)
            }
        }
        try await serial { [self, target, partitions, dataIds, groups] in
            let lost = partitions.map { !Set(partitionSeqs.keys).isSubset(of: $0.keys) } ?? false
            // The user may have lost or gained groups since the replica was saved. A scope is open to the
            // user or not, whatever groups its rows name.
            var lacks = false
            if scopeKey == nil {
                granted = groups
                let box = engineBox
                lacks = try await read { _ in
                    var lacks = false
                    try box.change {
                        let confirmed = try parseJSON(try $0.confirmGroups(given: groups)) as? [String: Any] ?? [:]
                        lacks = confirmed["lacks"] as? Bool == true
                        return (Self.affected(confirmed["affected"]), [])
                    }
                    return lacks
                }
            }
            // Another ID than that of the rows says that the server lost their data.
            let held = try await read(Self.dataIds)
            let otherData = dataIds?.contains { $0.value != held[$0.key] && ($0.key.isEmpty ? headSeq : partitionSeqs[$0.key, default: 0]) > 0 } ?? false
            if lost || lacks || otherData { try await bootstrap() }
            // The rows are of that data now, also where a bootstrap does not say of which it is.
            if let dataIds { try await read { if try dataIds != Self.dataIds($0) { try $0.setNote(note: jsonString(dataIds)) } } }
            // A server that is behind this replica lost its newest events: only an answer without a target says so.
            let startedOver = partitions == nil && target.map { $0 < headSeq } ?? false
            try await catchUp(head: startedOver ? nil : target, vector: partitions)
        }
        while !pending.isEmpty, socket === task {
            let frames = pending
            pending.removeAll()
            for message in frames {
                try Task.checkCancellation()
                try await receive(message, from: task)
            }
        }
        try Task.checkCancellation()
        // Switch the receiver to live delivery without yielding after the empty check.
        handshake = nil
        setState(.connected)
        for live in liveQueries { live.query?.askIfFailed() }
        proving = Task { [weak self] in
            try await Task.sleep(for: .seconds(30))
            self?.proven()
        }
    }

    /// The server confirmed a write on the open connection, or it lasted.
    private func proven() {
        proving?.cancel()
        reconnectAttempt = 0
        if ended != nil, lastError == ended { lastError = nil }
        ended = nil
    }

    /// With `keeps` the connection itself stays open, for who asks whether it still answers.
    private func closeSocket(keeps: Bool = false) {
        proving?.cancel()
        handshake?.cancel()
        handshake = nil
        receiveTask?.cancel()
        receiveTask = nil
        if !keeps { socket?.cancel(with: .normalClosure, reason: nil) }
        socket = nil
        granted = nil
        // Peers that leave while we are away send no `gone` frame to us: drop
        // them now; the next connection asks the ones still here to announce.
        awarenessPeers = [:]
        // Unanswered `subscribe` frames resolve: the next hello carries the set.
        if !previews.isEmpty {
            let keys = Array(previews.keys)
            previews = [:]
            redraw(keys, loaded: true)
        }
        let acks = subAcks
        subAcks = [:]
        for done in acks.values { done.resume() }
    }

    /// Why the server closed `task`, when it said so.
    private static func closeReason(_ task: any SyncSocket) -> String? {
        guard let task = task as? URLSessionWebSocketTask, let reason = task.closeReason, !reason.isEmpty else { return nil }
        return "the server closed the connection (\(task.closeCode.rawValue) \(String(decoding: reason, as: UTF8.self)))"
    }

    /// The connection is lost: go on with `next`, or make another until the client goes offline.
    private func socketClosed(_ task: any SyncSocket, error: any Error, next: Dialed? = nil, keeps: Bool = false) {
        guard socket === task, !isDisposed else { return }
        refused(task)
        guard !isRevoked else { return }
        let attempt = generation
        // Its token ended, as every token does: nothing is wrong, so there is nothing to wait for.
        let expired = reconnectAttempt == 0 && (task as? URLSessionWebSocketTask)?.closeCode.rawValue == 4401
        closeSocket(keeps: keeps)
        awarenessPeers = awarenessPeers.mapValues { $0.filter { $0.value.connectionId == nil } }
        setState(.reconnecting)
        ended = Self.closeReason(task) ?? ended
        lastError = Self.closeReason(task) ?? String(describing: error)
        Task {
            var next = next, rests = !expired && next == nil
            while !isDisposed {
                reconnectAttempt = min(reconnectAttempt + 1, 6)
                // Random, so that clients which lost one server do not come back together.
                if rests, !hurries() { await rest(Double(250 << reconnectAttempt) * .random(in: 0.5 ... 1)) }
                rests = true
                guard generation == attempt, !isDisposed, socket == nil else {
                    next?.task.cancel(with: .goingAway, reason: nil)
                    return
                }
                do {
                    if let made = next {
                        next = nil
                        try await openSocket(dialed: made)
                    } else { try await openSocket() }
                    guard generation == attempt else { return }
                    lastError = ended
                    return
                } catch {
                    guard generation == attempt else { return }
                    closeSocket()
                    lastError = String(describing: error)
                }
            }
        }
    }

    /// Once after each `reconnectNow`: when that attempt fails too, the backoff begins.
    private func hurries() -> Bool {
        defer { hurriesUntil = nil }
        return hurriesUntil.map { .now < $0 } ?? false
    }

    private func send(_ object: [String: Any]) async {
        await send(json: (try? jsonString(object)) ?? "{}")
    }

    private func send(json: String) async {
        guard let socket, connectionState == .connected, let frame = try? encodeWireJson(json: json) else { return }
        try? await socket.send(.data(frame))
    }

    private nonisolated static func decode(_ message: URLSessionWebSocketTask.Message) async throws -> Frame {
        let text: String
        switch message {
        case let .data(bytes): text = (try? decodeWireJson(bytes: bytes)) ?? String(decoding: bytes, as: UTF8.self)
        case let .string(s): text = s
        @unknown default: throw URLError(.cannotDecodeContentData)
        }
        return Frame(fields: try parseJSON(text) as? [String: Any] ?? [:])
    }

    private func receive(_ message: URLSessionWebSocketTask.Message, from task: any SyncSocket) async throws {
        guard let msg = try? await Self.decode(message).fields, socket === task, let type = msg["type"] as? String else { return }
        do {
            switch type {
            case "delta":
                guard let fields = msg["batch"] as? [String: Any] else { return }
                let frame = Frame(fields: fields)
                try await serial { [self] in
                    let batch = frame.fields
                    if let durable = batch["durableSeq"] as? UInt64, durable > headSeq {
                        try await catchUp(head: durable)
                    }
                    let prev = (batch["prevSeq"] as? NSNumber)?.uint64Value ?? (batch["prevPartitionSeqs"] as? [String: UInt64])?.values.max() ?? 0
                    let vector = batch["prevPartitionSeqs"] as? [String: UInt64]
                    if let durable = batch["durableSeq"] as? UInt64, durable < (batch["headSeq"] as? UInt64 ?? 0) {
                        // A speculative frame cannot certify durable coverage.
                        return
                    }
                    if let vector, vector.contains(where: { partitionSeqs[$0.key, default: 0] < $0.value }) {
                        try await catchUp(head: prev, vector: vector)
                    } else if prev > headSeq {
                        try await catchUp(head: prev)
                    }
                    try Task.checkCancellation()
                    let waiting = pendingCount - queuedWrites
                    try await applyBatch(batch)
                    if pendingCount - queuedWrites < waiting { proven() }
                }
            case "subscribed":
                if let id = (msg["ackId"] as? NSNumber)?.intValue { subAcks.removeValue(forKey: id)?.resume() }
            case "awareness":
                if let frame = msg["frame"] as? [String: Any] { receiveAwareness(frame) }
            case "streamRelay":
                if let frame = msg["frame"] as? [String: Any] { receivePreview(frame) }
            case "scope_revoked":
                endAccess()
            case "revoke":
                // `"all"`: the server closes this connection too. The next one asks for the same groups again.
                let removed = msg["removedGroups"] as? [String], all = msg["removedGroups"] as? String == "all"
                if scopeKey == nil, all || removed != nil, let allowed = granted?.filter({ !all && !removed!.contains($0) }) {
                    granted = allowed
                    try await change { Self.affected(try parseJSON($0.purgeUnauthorizedRows(allowedGroups: allowed))) }
                }
            case "upgrade_required":
                lastError = "upgrade required: \(msg["reason"] as? String ?? "")"
                disconnect()
            default:
                break
            }
        }
    }

    // MARK: - Subscriptions & partial loading

    /// Instant models (held whole), loaded slices, rows written here and query windows: the server
    /// sends this client the events of these and filters out the rest.
    private func subscriptions() -> [UInt32] {
        var set = Set(instantModels.map { subscriptionHash(model: $0, indexName: "*", keyValue: "") })
        // A scope sends everyone in it all changes.
        if scopeKey != nil { return set.sorted() }
        set.formUnion(slices.union(followed).map(\.subscription))
        set.formUnion(windows)
        return set.sorted()
    }

    /// Send the subscription set; resolves once the server filters by it.
    private func syncSubscriptions() async {
        guard scopeKey == nil else { return }
        await subscribe()
    }

    /// The server answers it, also in a scope, which shows that the connection lives.
    private func subscribe() async {
        // The hello of a connection being made may have gone out with the set of before.
        _ = await handshake?.result
        guard socket != nil, connectionState == .connected else { return }
        let ackId = nextAckId
        nextAckId += 1
        await withCheckedContinuation { (done: CheckedContinuation<Void, Never>) in
            subAcks[ackId] = done
            Task { await send(["type": "subscribe", "subscriptions": subscriptions(), "ackId": ackId]) }
        }
    }

    /// The rows of each slice, as `hydrate` takes them, for the replica or the engine of a load.
    private func fetchSlices(_ slices: [SyncbaseSlice], for load: SyncbaseNativeEngine? = nil) async throws -> [Data] {
        var results: [Data] = []
        for start in stride(from: 0, to: slices.count, by: 100) {
            let requests = slices[start ..< min(start + 100, slices.count)].map { slice in
                var request: [String: Any] = ["model": slice.model, "indexName": slice.field, "keyValue": slice.value]
                request["syncGroups"] = config.syncGroups
                return request
            }
            let body = try await fetch("partial-batch", body: Data(try jsonString(["requests": requests]).utf8), idleTimeout: 10)
            let obj = try JSONSerialization.jsonObject(with: body) as? [String: Any]
            guard let part = obj?["results"] as? [[String: Any]] else { throw URLError(.cannotParseResponse) }
            for result in part {
                try await check(result, path: "sync/partial-batch", on: load)
                results.append(try JSONSerialization.data(withJSONObject: result))
            }
        }
        return results
    }

    /// Fetch rows and take them in. Again when the replica was replaced or lost a group meanwhile, and
    /// on the next connection when the answer lacked a group.
    private func fresh<T: Sendable>(_ load: (UInt64) async throws -> T) async throws -> T {
        while !cleared {
            do {
                return try await load(try await read { try $0.readToken() })
            } catch FfiError.Stale {
            } catch let error as ShortAnswer {
                guard await connected() || cleared else { throw error }
            }
        }
        throw SyncbaseError.invalidArgument("the replica was cleared: connect before loading rows")
    }

    /// Load a partial model's slice (`/sync/partial-batch`): every row of `model`
    /// whose indexed `field` is `value`, kept current from then on.
    public func loadSlice(_ slice: SyncbaseSlice) async throws {
        if let load = loading[slice] { return try await load.value }
        guard slices.insert(slice).inserted else { return }
        let load = Task { [self] in
            defer { loading[slice] = nil }
            do {
                try await fresh { [self] token in
                    // Subscribed first: an event committed after the rows were read arrives live.
                    // Again each time, for the case that `clear()` emptied the set.
                    slices.insert(slice)
                    await syncSubscriptions()
                    for body in try await fetchSlices([slice]) {
                        try await serial { [self] in try await hydrate(body: body, setHead: false, slice: slice, token: token) }
                    }
                }
            } catch {
                // A bootstrap may have brought it meanwhile.
                if !((try? await read { try $0.heldSlices().contains(slice.engineSlice) }) ?? false) { slices.remove(slice) }
                throw error
            }
        }
        loading[slice] = load
        try await load.value
    }

    /// Whether a query reads rows the replica may not hold: a partial model
    /// outside the loaded slices.
    func needsServer(_ query: SyncbaseQuery) -> Bool {
        guard partialModels.contains(query.model) else { return false }
        return !query.equalities.contains { field, value in
            indexKey(value).map { slices.contains(SyncbaseSlice(model: query.model, field: field, value: $0)) } ?? false
        }
    }

    /// Ask the server for a query's page (`/sync/query`) and load its rows into
    /// the replica, kept current through the slice its filter names (or the
    /// model). Returns the server's `total` when asked for.
    @discardableResult
    public func loadQuery(_ query: SyncbaseQuery) async throws -> Int? {
        try await loadPage(query).total
    }

    /// `loadQuery`, also returning the server's cursor after the page's last row
    /// (`nextCursor`), from which the next page reads on (`SyncbaseQuery.after`).
    func loadPage(_ query: SyncbaseQuery) async throws -> (total: Int?, cursor: String?) {
        let indexed = indexedFields[query.model] ?? []
        let hash = query.equalities.first { indexed.contains($0.0) }
            .flatMap { f, v in indexKey(v).map { subscriptionHash(model: query.model, indexName: f, keyValue: $0) } }
            ?? subscriptionHash(model: query.model, indexName: "*", keyValue: "")
        if windows.insert(hash).inserted { await syncSubscriptions() }
        return try await fresh { try await loadPage(query, token: $0) }
    }

    private func loadPage(_ query: SyncbaseQuery, token: UInt64) async throws -> (total: Int?, cursor: String?) {
        let groups = try config.syncGroups.map { ",\"syncGroups\":\(try jsonString($0))" } ?? ""
        // The server answers an unsorted count (`limit: 1, includeTotal: true`) straight from
        // its index posting lists in milliseconds, whereas combining `sort` + `includeTotal: true`
        // forces a full scan on large teams (e.g. 29k+ done issues) and can exceed Worker limits.
        if query.limit == 0 {
            var countSpec = query.limit(1).withTotal()
            countSpec.sortFields = []
            countSpec.select = nil
            let body = try await fetch("query", body: Data("{\"spec\":\(countSpec.specJSON)\(groups)}".utf8))
            let obj = try JSONSerialization.jsonObject(with: body) as? [String: Any] ?? [:]
            try await check(obj, path: "sync/query")
            return ((obj["total"] as? NSNumber)?.intValue, nil)
        }

        let splitTotal = query.includeTotal && !query.sortFields.isEmpty && query.after == nil
        var pageSpec = query
        pageSpec.select = nil
        if splitTotal || query.after != nil {
            pageSpec.includeTotal = false
        }
        let pageReqBody = Data("{\"spec\":\(pageSpec.specJSON)\(groups)}".utf8)

        let body: Data
        let countTotal: Int?
        if splitTotal {
            var countSpec = query.limit(1).withTotal()
            countSpec.sortFields = []
            countSpec.select = nil
            let countReqBody = Data("{\"spec\":\(countSpec.specJSON)\(groups)}".utf8)
            async let pageFetch = fetch("query", body: pageReqBody)
            async let countFetch = fetch("query", body: countReqBody)
            let (pageData, countData) = try await (pageFetch, countFetch)
            body = pageData
            let countObj = try JSONSerialization.jsonObject(with: countData) as? [String: Any] ?? [:]
            try await check(countObj, path: "sync/query")
            countTotal = (countObj["total"] as? NSNumber)?.intValue
        } else {
            body = try await fetch("query", body: pageReqBody)
            countTotal = nil
        }

        let obj = try JSONSerialization.jsonObject(with: body) as? [String: Any] ?? [:]
        try await check(obj, path: "sync/query")
        let rows: [[String: Any]] = (obj["hits"] as? [[String: Any]] ?? []).compactMap { hit in
            guard let id = hit["id"] as? String, let row = hit["row"] else { return nil }
            return ["key": ["model": query.model, "id": id], "row": row]
        }
        let rowsBody = try JSONSerialization.data(withJSONObject: ["rows": rows])
        try await serial { [self] in try await hydrate(body: rowsBody, setHead: false, token: token) }
        let cursor = obj["nextCursor"].flatMap { $0 is NSNull ? nil : try? jsonString($0) }
        return (countTotal ?? (obj["total"] as? NSNumber)?.intValue, cursor)
    }

    // MARK: - Reads

    /// A row as the replica holds it now (observable: a view reading it redraws on changes).
    public func row(_ model: String, _ id: String) -> SyncbaseRow? {
        try? readRow(model, id)
    }

    /// Like `row`, but distinguish absence from a failed read when applying changes by ID.
    public func readRow(_ model: String, _ id: String) throws -> SyncbaseRow? {
        _ = revision
        let row = config.keepsRowsInMemory ? held[model]?[id] : try EngineBox.row(engine, RowKey(model: model, id: id))
        return row.map { previewed($0.row) }
    }

    /// All rows of a model, in no order (observable like `row`). With `keepsRowsInMemory` they are at hand.
    public func rows(of model: String) throws -> [SyncbaseRow] {
        guard config.keepsRowsInMemory else { return try rows(SyncbaseQuery(model)) }
        _ = revision
        return held[model, default: [:]].values.map { previewed($0.row) }
    }

    /// A typed row (`nil` when absent or when it does not decode).
    public func get<M: SyncbaseModel>(_: M.Type, id: String) -> M? {
        row(M.modelName, id).flatMap { try? M(syncbaseRow: $0) }
    }

    /// Run a query on the replica once (observable like `row`).
    public func rows(_ query: SyncbaseQuery) throws -> [SyncbaseRow] {
        _ = revision
        return try runLocal(query).rows
    }

    /// Like `rows(_:)`, without making the main thread wait. Writes made before it count.
    public func query(_ query: SyncbaseQuery) async throws -> [SyncbaseRow] {
        try await read { try Self.run(query, on: $0) }.rows.map { previewed($0, select: query.select) }
    }

    /// The page of a live query, and with `counting` how many rows match in all.
    func page(_ query: SyncbaseQuery, counting: Bool) async throws -> (page: LocalPage, count: Int?) {
        var (page, count) = try await read { (try Self.run(query, on: $0), counting ? try Self.count(query, on: $0) : nil) }
        page.rows = page.rows.map { previewed($0, select: query.select) }
        return (page, count)
    }

    struct LocalPage: Sendable {
        var rows: [SyncbaseRow]
        let total: Int?
        let hasMore: Bool
    }

    /// How many rows of the replica (or of a named overlay) match a query's filter (its limit aside).
    func countLocal(_ query: SyncbaseQuery) throws -> Int {
        try Self.count(query, on: engine)
    }

    private nonisolated static func count(_ query: SyncbaseQuery, overlay: String? = nil, on engine: SyncbaseNativeEngine) throws -> Int {
        let spec = try engineQuerySpecFromClient(specJson: query.limit(nil).withTotal(false).specJSON)
        if let overlay {
            return Int(try engine.countQueryInOverlayJson(overlay: overlay, specJson: spec, filterJson: nil))
        }
        return Int(try engine.countQueryJson(specJson: spec, filterJson: nil))
    }

    func runLocal(_ query: SyncbaseQuery) throws -> LocalPage {
        var page = try Self.run(query, on: engine)
        page.rows = page.rows.map { previewed($0, select: query.select) }
        return page
    }

    private nonisolated static func run(_ query: SyncbaseQuery, overlay: String? = nil, on engine: SyncbaseNativeEngine) throws -> LocalPage {
        if query.limit == 0 {
            // A count: the engine refuses `limit: 0` too.
            let count = try count(query, overlay: overlay, on: engine)
            return LocalPage(rows: [], total: query.includeTotal ? count : nil, hasMore: count > 0)
        }
        let spec = try engineQuerySpecFromClient(specJson: query.specJSON)
        let raw = try overlay.map { try engine.queryInOverlayJson(overlay: $0, specJson: spec, filterJson: nil) }
            ?? engine.queryJson(specJson: spec, filterJson: nil)
        let result = try clientQueryResultFromEngine(resultJson: raw, model: query.model)
        let obj = try parseJSON(result) as? [String: Any] ?? [:]
        return LocalPage(
            rows: (obj["rows"] as? [[String: Any]] ?? []).map(SyncbaseRow.init(appRow:)),
            total: (obj["total"] as? NSNumber)?.intValue,
            hasMore: obj["hasNext"] as? Bool ?? false
        )
    }

    /// A query whose rows stay current (`useQuery`). Keep it alive (in `@State`) while it is shown.
    public func liveQuery(_ query: SyncbaseQuery) -> SyncbaseLiveQuery<SyncbaseRow> {
        register(SyncbaseLiveQuery<SyncbaseRow>(client: self, query: query))
    }

    /// A typed live query; `query` defaults to every row of the model.
    public func liveQuery<M: SyncbaseModel>(_: M.Type, _ query: SyncbaseQuery? = nil) -> SyncbaseLiveQuery<M> {
        register(SyncbaseLiveQuery<M>(client: self, query: query ?? SyncbaseQuery(M.self)))
    }

    private func register<Q: LiveQueryRefreshing>(_ q: Q) -> Q {
        liveQueries.append(WeakLiveQuery(query: q))
        return q
    }

    // MARK: - Writes

    /// Create (or replace) a row. Its sync groups default to the model's templates.
    @discardableResult
    public func create(_ model: String, id: String, fields: [String: SyncbaseValue], syncGroups: [String]? = nil) throws -> String {
        var groups = syncGroups
        if groups == nil, let templates = config.syncGroupTemplates[model] {
            var row = fields.mapValues(\.jsonObject)
            row["id"] = id
            groups = try parseJSON(try evalSyncGroups(templatesJson: try jsonString(templates), rowJson: try jsonString(row))) as? [String]
        }
        return try write(["op": "put", "model": model, "id": id, "fields": fields.mapValues(\.jsonObject), "syncGroups": groups ?? []])
    }

    /// Set some fields of a row (last writer wins per field). `partition`: where the row is, when
    /// writes must name it (`SyncbaseClientConfig.partitionOf`) and the replica does not hold the row.
    @discardableResult
    public func update(_ model: String, id: String, fields: [String: SyncbaseValue], partition: String? = nil) throws -> String {
        try write(Self.at(partition, ["op": "patch", "model": model, "id": id, "fields": fields.mapValues(\.jsonObject)]))
    }

    @discardableResult
    public func delete(_ model: String, id: String, partition: String? = nil) throws -> String {
        try write(Self.at(partition, ["op": "delete", "model": model, "id": id]))
    }

    private static func at(_ partition: String?, _ op: [String: Any]) -> [String: Any] {
        guard let partition else { return op }
        return op.merging(["partition": partition]) { $1 }
    }

    /// Add `by` (negative subtracts) to a `pn_counter` field, counted for
    /// `replica` (default: this user), as `PnCounterDoc.increment` does.
    @discardableResult
    public func addToCounter(_ model: String, id: String, field: String, by: Int64 = 1, replica: String? = nil) throws -> String {
        let replica = replica ?? config.userId, route = config.partitionOf != nil
        // The count is read right before the write: one that waits its turn may follow others.
        return try write(model: model) { engine in
            let current = try EngineBox.row(engine, RowKey(model: model, id: id))?.row.pnCounter(field) ?? PnCounter()
            let update = try current.adding(by, replica: replica).encoded()
            var op: [String: Any] = ["op": "crdtUpdate", "model": model, "id": id, "field": field, "update": ["$bytes": [UInt8](update)]]
            if route { op["route"] = [String: Any]() }
            return try engineOpFromClient(opJson: try jsonString(op))
        }
    }

    private static func validateGroups(_ groups: [String]) throws {
        if groups.contains(where: { $0.isEmpty || $0.contains(",") }) {
            throw SyncbaseError.invalidArgument("Sync group names must be non-empty and cannot contain commas")
        }
    }

    private static func validateGroups(in op: [String: Any]) throws {
        if let groups = op["syncGroups"] as? [String] { try validateGroups(groups) }
        for child in op["ops"] as? [[String: Any]] ?? [] { try validateGroups(in: child) }
    }

    /// A client `MutationOp` as the engine takes it, with what finds its partition when it must name one.
    private func engineOp(_ op: [String: Any]) throws -> String {
        var op = op
        if let partitionOf = config.partitionOf {
            var route: [String: Any] = [:]
            route["partition"] = op["partition"]
            let model = op["model"] as? String ?? "", id = op["id"] as? String ?? ""
            if op["op"] as? String == "put" {
                let fields = (op["fields"] as? [String: Any] ?? [:]).mapValues(SyncbaseValue.init(json:))
                route["dataPartition"] = partitionOf(model, fields, op["syncGroups"] as? [String] ?? [])
            }
            op["route"] = route
        }
        return try engineOpFromClient(opJson: try jsonString(op))
    }

    /// Apply a client `MutationOp` (the web client's shape, plain values) and
    /// send it. Returns its `clientEventId`.
    @discardableResult
    public func write(_ op: [String: Any]) throws -> String {
        try Self.validateGroups(in: op)
        let json = try engineOp(op)
        return try write(model: op["model"] as? String) { _ in json }
    }

    private func write(model: String?, _ op: @escaping @Sendable (SyncbaseNativeEngine) throws -> String) throws -> String {
        try checkWritable()
        if let model, scopedModels.contains(model) {
            throw SyncbaseError.invalidArgument("\(model) is a scoped model: write it through openScope")
        }
        let cid = "\(clientId):\(UUID().uuidString.lowercased())"
        try submit(write: cid) { Self.written(try $0.applyLocal(clientEventId: cid, opJson: try op($0))) }
        Task { await sendPending() }
        return cid
    }

    private nonisolated static func written(_ result: String) -> [RowKey]? {
        affected((try? parseJSON(result) as? [String: Any])?["affected"])
    }

    /// After a clear a write would be nobody's.
    private func checkWritable() throws {
        if cleared { throw SyncbaseError.invalidArgument("the replica was cleared: connect before writing") }
        if isRevoked { throw SyncbaseError.invalidArgument("access to the scope ended") }
    }

    /// The pending writes after the one numbered `after` (0: from the first), one message of them:
    /// `{mutations, rows, through}` (`SyncbaseNativeEngine.nextWrites`).
    func nextWrites(after: UInt64) async throws -> [String: Any] {
        try await read { Frame(fields: try parseJSON(try $0.nextWrites(after: after)) as? [String: Any] ?? [:]) }.fields
    }

    /// Send the pending writes this connection has not carried (all of them after a reconnect:
    /// the server acknowledges ones it committed).
    private func sendPending() async {
        sendAgain = true
        if let sending { return await sending.value }
        let work = Task { await sendNextWrites() }
        sending = work
        await work.value
    }

    private func sendNextWrites() async {
        defer { sending = nil }
        while connectionState == .connected, sendAgain {
            sendAgain = false
            let connection = socket
            guard let next = try? await nextWrites(after: sentThrough), let part = next["mutations"] as? [[String: Any]], !part.isEmpty else { continue }
            // There may be more, or this is for a connection that is gone.
            sendAgain = true
            guard socket === connection else { continue }
            // The server sends a connection only the events it subscribes to, its own included: a
            // row of a partial model is subscribed by id, so the write's confirmation comes back.
            // Nothing is taken from the queue before the wait, so a later write cannot overtake it.
            let rows = (next["rows"] as? [[String: String]] ?? []).compactMap { row -> SyncbaseSlice? in
                guard let model = row["model"], let id = row["id"] else { return nil }
                return SyncbaseSlice(model: model, field: "id", value: id)
            }
            if scopeKey == nil, !followed.isSuperset(of: rows) {
                followed.formUnion(rows)
                await syncSubscriptions()
                continue
            }
            sentThrough = (next["through"] as? NSNumber)?.uint64Value ?? sentThrough
            await send(["type": "mutate", "mutations": part])
        }
    }

    /// Send pending writes now (they are sent after every write and on reconnect).
    public func flushPendingMutations() async throws {
        await sendPending()
    }

    // MARK: - Awareness

    /// Publish this client's presence on `channel` (`nil` clears it).
    public func setAwareness(_ payload: Data?, channel: String) {
        if let payload { awarenessLocal[channel] = payload } else { awarenessLocal.removeValue(forKey: channel) }
        sendAwareness(channel: channel, payload: payload ?? Data())
    }

    /// Peers on `channel`, other than this client (observable). The first call asks peers to announce themselves.
    public func peers(channel: String) -> [SyncbaseAwarenessPeer] {
        if awarenessWatched.insert(channel).inserted {
            sendAwareness(channel: channel, payload: Data(), kind: "query")
        }
        return (awarenessPeers[channel] ?? [:]).values.filter { $0.id != clientId }.sorted { $0.id < $1.id }
    }

    private func sendAwareness(channel: String, payload: Data, kind: String? = nil) {
        var frame: [String: Any] = [
            "channel": channel, "clientId": clientId, "userId": config.userId,
            "payload": ["$bytes": [UInt8](payload)], "timestampMs": Int64(Date().timeIntervalSince1970 * 1000),
        ]
        if let kind { frame["kind"] = kind }
        Task { await send(["type": "awareness", "frame": frame]) }
    }

    /// A new connection knows nothing about us: send our states, and ask for the peers'.
    private func announceAwareness() {
        for channel in awarenessWatched { sendAwareness(channel: channel, payload: Data(), kind: "query") }
        for (channel, payload) in awarenessLocal { sendAwareness(channel: channel, payload: payload) }
    }

    private func receiveAwareness(_ frame: [String: Any]) {
        let channel = frame["channel"] as? String ?? ""
        let userId = frame["userId"] as? String ?? ""
        let connectionId = frame["connectionId"] as? String
        switch frame["kind"] as? String {
        case "gone":
            guard let connectionId else { return }
            awarenessPeers = awarenessPeers.mapValues {
                $0.filter { $0.value.connectionId != connectionId || $0.value.userId != userId }
            }
        case "query":
            if let mine = awarenessLocal[channel], frame["clientId"] as? String != clientId {
                sendAwareness(channel: channel, payload: mine)
            }
        default:
            guard let peer = frame["clientId"] as? String else { return }
            var payload = Data()
            if let raw = frame["payload"], case let .bytes(d) = SyncbaseValue(json: raw) { payload = d }
            else if let raw = frame["payload"] as? [NSNumber] { payload = Data(raw.map(\.uint8Value)) }
            if payload.isEmpty {
                awarenessPeers[channel]?.removeValue(forKey: peer)
            } else {
                awarenessPeers[channel, default: [:]][peer] = SyncbaseAwarenessPeer(
                    id: peer, userId: userId, connectionId: connectionId, payload: payload,
                    timestampMs: (frame["timestampMs"] as? NSNumber)?.int64Value ?? 0
                )
            }
        }
    }

    // MARK: - Raw engine JSON (engine serde shapes)

    public func getRaw(model: String, id: String) throws -> String? {
        _ = revision
        return try engine.get(model: model, id: id)
    }

    public func scanModelRaw(model: String) throws -> String {
        _ = revision
        return try engine.scanModel(model: model)
    }

    /// `scanModelRaw` of several models at one moment, without making the main thread wait.
    public func scanModelsRaw(_ models: [String]) async throws -> [String] {
        try await read { engine in try models.map { try engine.scanModel(model: $0) } }
    }

    public func scanIndexRaw(model: String, indexName: String, keyValue: String) throws -> String {
        _ = revision
        return try engine.scanIndex(model: model, indexName: indexName, keyValue: keyValue)
    }

    public func scanIndexRangeRaw(
        model: String,
        indexName: String,
        minKey: String? = nil,
        maxKey: String? = nil,
        inclusiveMin: Bool = true,
        inclusiveMax: Bool = true,
        limit: UInt32? = nil,
        descending: Bool = false
    ) throws -> String {
        _ = revision
        return try engine.scanIndexRange(
            model: model, indexName: indexName, minKey: minKey, maxKey: maxKey,
            inclusiveMin: inclusiveMin, inclusiveMax: inclusiveMax, limit: limit, descending: descending
        )
    }

    public func searchFullTextRaw(model: String, fieldName: String, query: String, limit: UInt32? = nil) throws -> String {
        _ = revision
        return try engine.searchFullText(model: model, fieldName: fieldName, query: query, limit: limit)
    }

    /// `QueryResult` JSON for an engine `QuerySpec` (`{"t", "v"}` filter values).
    public func queryJson(specJSON: String, filterJSON: String? = nil) throws -> String {
        _ = revision
        return try engine.queryJson(specJson: specJSON, filterJson: filterJSON)
    }

    public func queryInOverlayJson(overlay: String, specJSON: String, filterJSON: String? = nil) throws -> String {
        _ = revision
        return try engine.queryInOverlayJson(overlay: overlay, specJson: specJSON, filterJson: filterJSON)
    }

    public func countQueryJson(specJSON: String, filterJSON: String? = nil) throws -> UInt64 {
        _ = revision
        return try engine.countQueryJson(specJson: specJSON, filterJson: filterJSON)
    }

    public func countQueryInOverlayJson(overlay: String, specJSON: String, filterJSON: String? = nil) throws -> UInt64 {
        _ = revision
        return try engine.countQueryInOverlayJson(overlay: overlay, specJson: specJSON, filterJson: filterJSON)
    }

    public func aggregateJson(specJSON: String, filterJSON: String? = nil) throws -> String {
        _ = revision
        return try engine.aggregateJson(specJson: specJSON, filterJson: filterJSON)
    }

    public func aggregateInOverlayJson(overlay: String, specJSON: String, filterJSON: String? = nil) throws -> String {
        _ = revision
        return try engine.aggregateInOverlayJson(overlay: overlay, specJson: specJSON, filterJson: filterJSON)
    }

    public func explainJson(specJSON: String, filterJSON: String? = nil, analyze: Bool = false) throws -> String {
        _ = revision
        return try engine.explainJson(specJson: specJSON, filterJson: filterJSON, analyze: analyze)
    }

    public func explainInOverlayJson(overlay: String, specJSON: String, filterJSON: String? = nil, analyze: Bool = false) throws -> String {
        _ = revision
        return try engine.explainInOverlayJson(overlay: overlay, specJson: specJSON, filterJson: filterJSON, analyze: analyze)
    }

    /// Apply an engine `MutationOp` (`sync_groups`, `{"t", "v"}` values) and send it.
    @discardableResult
    public func mutate(opJSON: String) async throws -> String {
        let cid = "\(clientId):\(UUID().uuidString.lowercased())"
        return try await writeNow(cid) { try $0.applyLocal(clientEventId: cid, opJson: opJSON) }
    }

    /// Returns the engine's answer to a write, once it is sent.
    private func writeNow(_ cid: String, _ write: @escaping @Sendable (SyncbaseNativeEngine) throws -> String) async throws -> String {
        try checkWritable()
        let box = engineBox
        let res = try await read { _ in
            var res = ""
            try box.change(write: cid) {
                res = try write($0)
                return (Self.written(res), [])
            }
            return res
        }
        await sendPending()
        return res
    }

    public func flushL0() throws -> String? {
        try engine.flushL0()
    }

    // MARK: - Named overlays
    //
    // Forks / drafts sharing the confirmed base. Writes stay local to the
    // overlay (never sent to the server) until `promoteOverlay` moves them
    // into the default optimistic overlay.

    public func createOverlay(name: String, fromOptimistic: Bool = false) throws {
        try engine.createOverlay(name: name, fromOptimistic: fromOptimistic)
        revision &+= 1
    }

    public func listOverlays() throws -> [String] {
        _ = revision
        return try engine.listOverlays()
    }

    @discardableResult
    public func mutateInOverlay(name: String, opJSON: String) throws -> String {
        let eventId = "\(clientId):\(UUID().uuidString.lowercased())"
        let res = try engine.applyLocalToOverlay(name: name, clientEventId: eventId, opJson: opJSON)
        revision &+= 1
        return res
    }

    /// Apply a client `MutationOp` (as `write` takes) to a named overlay only.
    /// Write an app command: its Swift handler (or declarative op) applies it
    /// at once, and the server's run of the JS `apply` settles it. `partition`: as in `update`.
    @discardableResult
    public func runCommand(_ name: String, model: String, id: String, payload: SyncbaseValue, partition: String? = nil) throws -> String {
        try write(Self.at(partition, Self.commandOp(name, model: model, id: id, payload: payload)))
    }

    /// `runCommand` in a named overlay: staged there until `promoteOverlay` sends it.
    @discardableResult
    public func runCommand(_ name: String, model: String, id: String, payload: SyncbaseValue, inOverlay overlay: String) throws -> String {
        try write(Self.commandOp(name, model: model, id: id, payload: payload), inOverlay: overlay)
    }

    private static func commandOp(_ name: String, model: String, id: String, payload: SyncbaseValue) -> [String: Any] {
        ["op": "command", "name": name, "model": model, "id": id, "payload": payload.jsonObject]
    }

    @discardableResult
    public func write(_ op: [String: Any], inOverlay name: String) throws -> String {
        try Self.validateGroups(in: op)
        return try mutateInOverlay(name: name, opJSON: try engineOp(op))
    }

    /// Run a query against a named overlay (its writes over the replica), as `rows` does.
    public func rows(_ query: SyncbaseQuery, inOverlay name: String) throws -> [SyncbaseRow] {
        _ = revision
        return try Self.run(query, overlay: name, on: engine).rows
    }

    @discardableResult
    public func promoteOverlay(name: String) async throws -> String {
        try await writeNow("promote") { try $0.promoteOverlay(name: name) }
    }

    @discardableResult
    public func discardOverlay(name: String) throws -> Bool {
        let existed = try engine.discardOverlay(name: name)
        revision &+= 1
        return existed
    }
}
