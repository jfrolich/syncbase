import CryptoKit
import Foundation
import Observation
import SyncbaseFFI

protocol SyncSocket: AnyObject, Sendable {
    func send(_ message: URLSessionWebSocketTask.Message) async throws
    func receive() async throws -> URLSessionWebSocketTask.Message
    func cancel(with closeCode: URLSessionWebSocketTask.CloseCode, reason: Data?)
}

extension URLSessionWebSocketTask: SyncSocket {}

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
        partitionOf: (@Sendable (_ model: String, _ fields: [String: SyncbaseValue], _ syncGroups: [String]) -> String?)? = nil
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
        partitionOf: (@Sendable (_ model: String, _ fields: [String: SyncbaseValue], _ syncGroups: [String]) -> String?)? = nil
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
            partitionOf: partitionOf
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

/// The token requests carry. The workspace's client and its rooms share one.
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

    public var description: String {
        switch self {
        case let .http(status, path, body): "\(path) failed (\(status)): \(body.prefix(300))"
        case let .upgradeRequired(reason): "upgrade required: \(reason)"
        case let .command(reason): reason
        case let .invalidArgument(reason): reason
        case .otherUser: "the saved data is another user's: delete it with SyncbaseClient.clear(storageDirectory:) before this user opens it"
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
private final class EngineBox: @unchecked Sendable {
    let engine: SyncbaseNativeEngine
    init(_ engine: SyncbaseNativeEngine) { self.engine = engine }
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

    @ObservationIgnored private let engineBox: EngineBox
    private var engine: SyncbaseNativeEngine { engineBox.engine }
    @ObservationIgnored private let session: URLSession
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
    /// Why the server closed the last connection, until a later one is `proven`.
    @ObservationIgnored private var ended: String?
    @ObservationIgnored private var proving: Task<Void, any Error>?
    @ObservationIgnored private var isDisposed = false
    @ObservationIgnored private var tail: Task<Void, Never> = Task {}
    /// The last pending write this connection carried: the ones after it are to be sent.
    @ObservationIgnored private var sentThrough: UInt64 = 0
    /// The one `sendPending` that runs.
    @ObservationIgnored private var sending: Task<Void, Never>?
    @ObservationIgnored private var subAcks: [Int: CheckedContinuation<Void, Never>] = [:]
    @ObservationIgnored private var nextAckId = 1
    /// The lists of partial models the app loaded, now or before a restart.
    @ObservationIgnored private var slices: Set<SyncbaseSlice>
    @ObservationIgnored private var loading: [SyncbaseSlice: Task<Void, Error>] = [:]
    /// Single rows of partial models (by `id`) that writes changed or a saved replica holds.
    @ObservationIgnored private var followed: Set<SyncbaseSlice>
    @ObservationIgnored private var windows: Set<UInt32> = []
    @ObservationIgnored private var awarenessLocal: [String: Data] = [:]
    @ObservationIgnored private var awarenessWatched: Set<String> = []
    @ObservationIgnored private var liveQueries: [WeakLiveQuery] = []
    @ObservationIgnored private var trackers: [WeakTracker] = []
    @ObservationIgnored private let instantModels: [String]
    @ObservationIgnored private let partialModels: Set<String>
    /// The models that this client leaves to its rooms.
    @ObservationIgnored private let roomModels: Set<String>
    @ObservationIgnored private let indexedFields: [String: Set<String>]
    @ObservationIgnored private let tokens: TokenSource
    @ObservationIgnored private let commands: [SyncbaseCommand]

    /// The room this client syncs (`openRoom`): `nil` for the workspace.
    public let roomKey: String?
    /// The server ended this user's access to the room, or the room was deleted: its rows are gone.
    public private(set) var isRevoked = false
    @ObservationIgnored private var previews: [RowKey: [String: Preview]] = [:]
    /// What the workspace's client keeps of each open room.
    @ObservationIgnored private var rooms: [String: (client: SyncbaseClient, uses: Int)] = [:]
    /// Set in a room: runs when its last write is answered or its access ends.
    @ObservationIgnored private var settled: (() -> Void)?

    /// `commands` are the app's commands ported to Swift (`SyncbaseCommand`):
    /// fixed for the client's life, and registered before a saved replica's
    /// pending commands are replayed.
    public convenience init(config: SyncbaseClientConfig, commands: [SyncbaseCommand] = [], session: URLSession = .shared) throws {
        try self.init(config: config, commands: commands, session: session, roomKey: nil, tokens: TokenSource(config))
    }

    private init(config: SyncbaseClientConfig, commands: [SyncbaseCommand], session: URLSession, roomKey: String?, tokens: TokenSource) throws {
        try Self.validateGroups(config.syncGroups ?? [])
        if config.userId.isEmpty { throw SyncbaseError.invalidArgument("a client needs the ID of its user") }
        self.roomKey = roomKey
        self.tokens = tokens
        self.commands = commands
        self.config = config
        clientId = UUID().uuidString.lowercased()
        self.session = session
        if let dir = config.storageDirectory {
            // What was left without a user is nobody's.
            if try Self.owner(dir) == nil { try Self.clear(storageDirectory: dir) }
            try Self.claim(dir, for: config.userId)
        }
        let registry = CommandRegistry(commands)
        engineBox = EngineBox(try SyncbaseNativeEngine.openWithCommands(
            schemaJson: config.schemaJSON,
            storageDir: config.storageDirectory?.path,
            commandsJson: config.commandsJSON,
            handled: registry.names,
            handler: commands.isEmpty ? nil : registry
        ))
        for c in (try? parseJSON(config.commandsJSON ?? "[]") as? [[String: Any]]) ?? []
        where (c["op"] as? [String: Any])?["kind"] as? String == "serverOnly" && !registry.names.contains(c["name"] as? String ?? "") {
            commandLog.warning("command \(c["name"] as? String ?? "?", privacy: .public) has no Swift handler: its writes apply when the server commits them")
        }
        let models = (try? parseJSON(config.schemaJSON) as? [String: Any])?["models"] as? [String: [String: Any]] ?? [:]
        let scoped = models.filter { roomKey == nil && $0.value["scope"] is [String: Any] }.keys
        roomModels = Set(scoped)
        instantModels = try engineBox.engine.instantModels().filter { !scoped.contains($0) }
        partialModels = Set(models.filter { $0.value["loadStrategy"] as? String == "partial" }.keys).subtracting(scoped)
        indexedFields = models.mapValues { m in
            Set((m["fields"] as? [[String: Any]] ?? []).filter { $0["indexed"] as? Bool == true }.compactMap { $0["name"] as? String })
        }
        let held = try engineBox.engine.heldSlices().map(SyncbaseSlice.init)
        slices = Set(held.filter { $0.field != "id" })
        followed = Set(held.filter { $0.field == "id" })
        try engine.setSchemaVersion(version: config.schemaVersion)
        headSeq = engine.headSeq()
        partitionSeqs = Self.partitionSeqs(engine)
        pendingCount = Int(try engine.pendingCount())
        rejections = Self.dropped(engine)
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
            do { if let dir = config.storageDirectory { try Self.claim(dir, for: config.userId) } } catch {
                setState(.disconnected)
                throw error
            }
        }
        cleared = false
        isDisposed = false
        setState(.connecting)
        let load = Task {
            try Task.checkCancellation()
            for room in rooms.values { room.client.stayConnected() }
            try resumePendingRooms()
            try await serial { [self] in
                if try !engine.isComplete() { try await bootstrap() }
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

    public func disconnect() {
        for room in rooms.values { room.client.disconnect() }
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
    /// which `rejections` reports, those of the open rooms, and the token from `tokenProvider`.
    /// The client is offline after it, and loads and writes nothing until `connect()`. Another user
    /// may open the `storageDirectory` now. A `connect()` made meanwhile waits for it.
    public func clear() async throws {
        disconnect()
        cleared = true
        tokens.forget()
        let earlier = clearing
        let run = Task {
            await earlier.value
            if let dir = config.storageDirectory { try Self.remove("owner", in: dir) }
            for room in rooms.values { try await room.client.clear() }
            if roomKey == nil, let dir = config.storageDirectory {
                // An open engine still needs its (now empty) storage directories on reconnect.
                let open = Set(rooms.values.compactMap { $0.client.config.storageDirectory?.lastPathComponent })
                let saved = dir.appendingPathComponent("rooms")
                for name in try Self.contents(saved) where !open.contains(name) { try Self.remove(name, in: saved) }
            }
            let box = engineBox
            try await Task.detached { try box.engine.clear() }.value
            slices = []
            followed = []
            windows = []
            for live in liveQueries { live.query?.forget() }
            changed(nil, loaded: true)
        }
        clearing = Task { _ = await run.result }
        try await run.value
    }

    /// Delete everything a client saved in `storageDirectory`, whoever's it is, so that any user may
    /// open it. No client may use the directory.
    public nonisolated static func clear(storageDirectory: URL) throws {
        // Rows without an owner count as deleted, so the owner goes first.
        for name in ["owner", "wal", "objects", "rooms"] { try remove(name, in: storageDirectory) }
    }

    private static func contents(_ dir: URL) throws -> [String] {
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

    // MARK: - Rooms

    /// The key is server data, not a path. Different keys must also stay distinct on case-insensitive disks.
    private func roomDirectory(_ key: String) -> URL? {
        config.storageDirectory.map { dir in
            let name = SHA256.hash(data: Data(key.utf8)).map { String(format: "%02x", $0) }.joined()
            return dir.appendingPathComponent("rooms").appendingPathComponent(name)
        }
    }

    /// Index only rooms with unsent writes, so connecting never has to open every saved room.
    private var pendingRoom: URL? {
        guard roomKey != nil, let dir = config.storageDirectory else { return nil }
        return dir.deletingLastPathComponent().appendingPathComponent("pending").appendingPathComponent(dir.lastPathComponent)
    }

    private func resumePendingRooms() throws {
        guard roomKey == nil, let dir = config.storageDirectory else { return }
        let pending = dir.appendingPathComponent("rooms/pending")
        for name in try Self.contents(pending) where !name.hasPrefix(".") {
            let key = try String(contentsOf: pending.appendingPathComponent(name), encoding: .utf8)
            guard rooms[key] == nil else { continue }
            let room = try openRoom(key)
            // A crash can leave a marker just before a write or just after its confirmation.
            if room.pendingCount == 0 { try Self.remove(name, in: pending) }
            closeRoom(key)
        }
    }

    /// Open the room `key` (`"session:<id>"`): the rows of the models whose `scope` has that kind,
    /// for the parent row with that ID. With `storageDirectory` its saved rows are ready on return. Read, write
    /// and show presence through it. It connects and disconnects with this client. Each call needs
    /// one `closeRoom`; calls for an open room return the same client.
    public func openRoom(_ key: String) throws -> SyncbaseClient {
        guard roomKey == nil else { throw SyncbaseError.invalidArgument("a room has no rooms") }
        guard !cleared else { throw SyncbaseError.invalidArgument("the replica was cleared: connect before opening a room") }
        if let open = rooms[key], !open.client.isRevoked {
            rooms[key] = (open.client, open.uses + 1)
            open.client.settled = nil
            return open.client
        }
        let parts = key.split(separator: ":", maxSplits: 1).map(String.init)
        var schema = try parseJSON(config.schemaJSON) as? [String: Any] ?? [:]
        // A bootstrap brings all rows of a room.
        let models = (schema["models"] as? [String: [String: Any]] ?? [:])
            .filter { ($0.value["scope"] as? [String: Any])?["kind"] as? String == parts.first }
            .mapValues { $0.merging(["loadStrategy": "instant"]) { $1 } }
        guard parts.count == 2, !parts[1].contains("/"), !models.isEmpty else {
            throw SyncbaseError.invalidArgument("unknown room \(key)")
        }
        schema["models"] = models
        let room = try SyncbaseClient(config: SyncbaseClientConfig(
            baseURL: config.baseURL, schemaJSON: try jsonString(schema), userId: config.userId, syncGroups: config.syncGroups,
            storageDirectory: roomDirectory(key), schemaVersion: config.schemaVersion, syncGroupTemplates: config.syncGroupTemplates, commandsJSON: config.commandsJSON
        ), commands: commands, session: session, roomKey: key, tokens: tokens)
        rooms[key] = (room, (rooms[key]?.uses ?? 0) + 1)
        if generation > 0, !isDisposed { room.stayConnected() }
        return room
    }

    /// Undo one `openRoom`. After the last one the room disconnects, once the server answered its
    /// writes, and its memory is free when the app lets go of it.
    public func closeRoom(_ key: String) {
        guard let open = rooms[key] else { return }
        rooms[key]!.uses = max(0, open.uses - 1)
        guard open.uses <= 1 else { return }
        let end = { [weak self, weak client = open.client] in
            guard let self, let client, self.rooms[key]?.client === client else { return }
            self.rooms[key] = nil
            client.settled = nil
            client.disconnect()
        }
        if open.client.pendingCount == 0 { end() } else { open.client.settled = end }
    }

    /// The workspace confirmed that a room was deleted or access ended while it was closed.
    /// Discard its saved rows and unsent writes. For ordinary navigation use `closeRoom`.
    public func forgetRoom(_ key: String) throws {
        guard roomKey == nil, !cleared else { throw SyncbaseError.invalidArgument("expected a workspace") }
        rooms[key]?.client.endAccess()
        if let dir = roomDirectory(key) {
            try Self.remove(dir.lastPathComponent, in: dir.deletingLastPathComponent().appendingPathComponent("pending"))
            try Self.remove(dir.lastPathComponent, in: dir.deletingLastPathComponent())
        }
    }

    /// `connect`, again until it works: nobody waits for a room's first connection.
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
                    try? await Task.sleep(for: .milliseconds(delay))
                    guard self.generation == attempt else { return }
                    delay = min(delay * 2, 16_000)
                }
            }
        }
    }

    /// The server says that this user may not read the room any more, or that it is deleted.
    private func endAccess() {
        guard roomKey != nil, !isRevoked else { return }
        isRevoked = true
        disconnect()
        // Also forget the cursor and pending commands so a later grant starts with a fresh bootstrap.
        if let dir = config.storageDirectory { try? Self.remove("owner", in: dir) }
        try? engine.clear()
        changed(nil)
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
        guard let raw = try? engine.get(model: model, id: id), let row = try? parseJSON(raw) as? [String: Any] else { return nil }
        return (row["updated_seq"] as? NSNumber)?.uint64Value
    }

    private func previewed(_ row: SyncbaseRow, select: [String]? = nil) -> SyncbaseRow {
        guard let shown = previews[RowKey(model: row.model, id: row.id)] else { return row }
        let values = shown.filter { select?.contains($0.key) ?? true }.mapValues { SyncbaseValue.string($0.value) }
        return SyncbaseRow(model: row.model, id: row.id, fields: row.fields.merging(values) { $1 }, crdtUpdates: row.crdtUpdates)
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

    /// The URL of a `sync/` route, in a room that of the room.
    private func url(_ path: String) -> URL {
        config.baseURL.appendingPathComponent(roomKey.map { "sync/scopes/\($0)/" } ?? "sync/").appendingPathComponent(path)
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

    /// `idleTimeout`: seconds without a byte before the request fails. `URLSession` restarts it as data arrives.
    private func fetch(_ path: String, query: [URLQueryItem] = [], body: Data? = nil, idleTimeout: TimeInterval? = nil) async throws -> Data {
        func send() async throws -> (Data, Int, String?) {
            let token = try await tokens.token()
            var req = request(path, query: query, body: body, token: token)
            if let idleTimeout { req.timeoutInterval = idleTimeout }
            let (data, resp) = try await session.data(for: req)
            try Task.checkCancellation()
            return (data, (resp as? HTTPURLResponse)?.statusCode ?? 0, token)
        }
        var (data, status, token) = try await send()
        if status == 401, tokens.refused(token) { (data, status, token) = try await send() }
        if status == 403 || status == 410 { endAccess() }
        if status == 426 { throw SyncbaseError.upgradeRequired(String(decoding: data, as: UTF8.self)) }
        guard (200 ..< 300).contains(status) else {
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
            let load = try engine.beginLoad()
            try await fill(load, body: body)
            return try await finish(load)
        }
        let box = engineBox, token = try token ?? engine.readToken()
        let keys = try await Task.detached {
            Self.affected(try parseJSON(box.engine.hydrateSlice(slice: slice?.engineSlice, rowsJson: try Self.engineRows(body), token: token)))
        }.value
        changed(keys, loaded: true)
    }

    private nonisolated static func engineRows(_ body: Data) throws -> String {
        let obj = try JSONSerialization.jsonObject(with: body) as? [String: Any]
        return try engineRowsFromServer(rowsJson: try jsonString(obj?["rows"] ?? []))
    }

    /// Put a bootstrap in the engine of a load. It covers the groups the connection's hello named and
    /// no more: one the user got since may send no events here, so the next hello must load it again.
    private func fill(_ load: SyncbaseNativeEngine, body: Data) async throws {
        let box = EngineBox(load), asked = config.syncGroups ?? [], granted = granted
        try await Task.detached {
            let obj = try JSONSerialization.jsonObject(with: body) as? [String: Any] ?? [:]
            let given = obj["syncGroups"] as? [String] ?? asked
            if let granted, !Set(granted).isSubset(of: given) { throw ShortAnswer(path: "sync/bootstrap") }
            try box.engine.loadSnapshot(rowsJson: try Self.engineRows(body), headSeq: (obj["headSeq"] as? NSNumber)?.uint64Value ?? 0,
                                        partitionsJson: jsonString(obj["partitionSeqs"] ?? [:]), groups: granted ?? given)
            try box.engine.setNote(note: jsonString(obj["dataIds"] ?? [:]))
        }.value
    }

    /// Show the rows of `load` instead of the replica's, in one step.
    private func finish(_ load: SyncbaseNativeEngine) async throws {
        try Task.checkCancellation()
        let box = engineBox, copy = EngineBox(load)
        try await Task.detached { try box.engine.finishLoad(load: copy.engine) }.value
        changed(nil, loaded: true)
    }

    /// `SyncbaseNativeEngine.confirmGroups`, with the keys of rows that went.
    private static func confirm(_ engine: SyncbaseNativeEngine, given: [String]) throws -> (keys: [RowKey]?, lacks: Bool) {
        let confirmed = try parseJSON(try engine.confirmGroups(given: given)) as? [String: Any] ?? [:]
        return (affected(confirmed["affected"]), confirmed["lacks"] as? Bool == true)
    }

    /// Refuse an answer that covers fewer sync groups than `target` holds, and connect again.
    private func check(_ answer: [String: Any], path: String, for target: SyncbaseNativeEngine) throws {
        guard roomKey == nil, let given = answer["syncGroups"] as? [String], try !target.coversGroups(given: given) else { return }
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

    /// Something changed `keys` in the replica: observers redraw. `loaded`: the
    /// replica loaded or dropped copies of server rows, which writes did not change.
    private func changed(_ keys: [RowKey]?, loaded: Bool = false) {
        headSeq = engine.headSeq()
        partitionSeqs = Self.partitionSeqs(engine)
        let wasPending = pendingCount > 0
        pendingCount = (try? Int(engine.pendingCount())) ?? pendingCount
        if wasPending, pendingCount == 0, let file = pendingRoom { try? FileManager.default.removeItem(at: file) }
        rejections += Self.dropped(engine)
        takeIdClashes()
        if let keys {
            if !previews.isEmpty {
                for key in keys where previews[key] != nil && previews[key]?.first?.value.baseSeq != version(key.model, key.id) {
                    previews[key] = nil
                }
            }
        } else {
            previews.removeAll()
        }
        redraw(keys, loaded: loaded)
        if pendingCount == 0 { settled?() }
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

    private static func partitionSeqs(_ engine: SyncbaseNativeEngine) -> [String: UInt64] {
        (try? parseJSON(engine.partitionSeqs()) as? [String: UInt64]) ?? [:]
    }

    /// The ID of the data that the rows are of, by partition, which the engine keeps beside them.
    private static func dataIds(_ engine: SyncbaseNativeEngine) throws -> [String: String] {
        let note = try engine.note()
        return note.isEmpty ? [:] : try parseJSON(note) as? [String: String] ?? [:]
    }

    private static func dropped(_ engine: SyncbaseNativeEngine) -> [SyncbaseRejection] {
        ((try? parseJSON(engine.takeDroppedWrites()) as? [[String: Any]]) ?? []).map {
            SyncbaseRejection(clientEventId: $0["clientEventId"] as? String ?? "", reason: $0["error"] as? String ?? "")
        }
    }

    private func takeIdClashes() {
        let found = (try? parseJSON(engine.takeIdClashes()) as? [[String: Any]]) ?? []
        for clash in found where idClashes.count < 100 {
            guard let key = clash["key"] as? [String: Any], let model = key["model"] as? String, let id = key["id"] as? String,
                  let shown = clash["shown"] as? String, let hidden = clash["hidden"] as? String,
                  !idClashes.contains(where: { $0.model == model && $0.id == id })
            else { continue }
            idClashes.append(SyncbaseIdClash(model: model, id: id, shown: shown, hidden: hidden))
        }
    }

    /// Replace the replica with the server's rows, once all are read: a failed read leaves the old ones.
    private func bootstrap() async throws {
        let deadline = handshakeDeadline
        deadline?.pause()
        defer { deadline?.resume() }
        let load = try engine.beginLoad()
        try await fill(load, body: try await fetch("bootstrap", query: groupsParam, idleTimeout: 10))
        // Bootstrap carries instant models only: fetch the rows of partial ones held here too.
        let held = Array(slices.union(followed).union(try engine.heldSlices().map(SyncbaseSlice.init)))
        let lists = try await fetchSlices(held, for: load), box = EngineBox(load)
        try await Task.detached {
            for (slice, body) in zip(held, lists) {
                _ = try box.engine.hydrateSlice(slice: slice.engineSlice, rowsJson: try Self.engineRows(body), token: try box.engine.readToken())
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
        let work = Task { try await fetch("delta", query: body == nil ? query + [set] : query, body: body) }
        let deadline = Deadline(after: .seconds(10)) { work.cancel() }
        defer { deadline.stop() }
        return try await withTaskCancellationHandler { try await work.value } onCancel: { work.cancel() }
    }

    /// `load`: the engine of a bootstrap that is still loading; otherwise the replica catches up.
    private func catchUp(head: UInt64? = nil, vector: [String: UInt64]? = nil, on load: SyncbaseNativeEngine? = nil) async throws {
        let engine = load ?? self.engine
        func covered() -> Bool {
            let held = Self.partitionSeqs(engine)
            if let vector { return vector.allSatisfy { held[$0.key, default: 0] >= $0.value } }
            return head.map { engine.headSeq() >= $0 } ?? false
        }
        var replaced = false
        while !covered() {
            let old = Self.partitionSeqs(engine)
            let from = engine.headSeq()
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
            let obj = try JSONSerialization.jsonObject(with: body) as? [String: Any] ?? [:]
            let behind = old.isEmpty && (obj["headSeq"] as? NSNumber).map { $0.uint64Value < from } ?? false
            if behind || obj["rebootstrapRequired"] as? Bool == true || !(obj["rebootstrapPartitions"] as? [String] ?? []).isEmpty {
                guard !replaced, load == nil else { throw URLError(.badServerResponse) }
                replaced = true
                try await bootstrap()
                if head == nil && vector == nil { return }
            } else {
                try check(obj, path: "sync/delta", for: engine)
                try applyBatch(obj, on: load)
                if obj["hasMore"] as? Bool != true && head == nil && vector == nil { return }
            }
            if covered() { return }
            let now = Self.partitionSeqs(engine)
            let progress = now.isEmpty ? engine.headSeq() > from : now.contains { $0.value > old[$0.key, default: 0] }
            guard progress else { throw SyncbaseError.invalidArgument("delta made no cursor progress") }
        }
    }

    /// Apply a server batch (a `delta` frame or a `/sync/delta` page).
    func applyBatch(_ batch: [String: Any], on load: SyncbaseNativeEngine? = nil) throws {
        let engine = load ?? self.engine
        var keys: [RowKey]? = []
        if let json = try engineBatchFromServer(batchJson: try jsonString(batch), headSeq: engine.headSeq()) {
            keys = Self.affected(try parseJSON(engine.applyServerBatch(batchJson: json)))
        }
        for r in batch["rejected"] as? [[String: Any]] ?? [] {
            if let cid = r["clientEventId"] as? String {
                rejections.append(SyncbaseRejection(clientEventId: cid, reason: r["reason"] as? String ?? ""))
            }
        }
        if load == nil { changed(keys) }
    }

    // MARK: - WebSocket

    private func openSocket() async throws {
        closeSocket()
        let attempt = generation
        let token = try await tokens.token()
        guard generation == attempt else { throw CancellationError() }
        socketToken = token
        var components = URLComponents(url: url("ws"), resolvingAgainstBaseURL: false)!
        components.scheme = components.scheme == "https" ? "wss" : "ws"
        var items = groupsParam + [
            URLQueryItem(name: "clientId", value: clientId),
            URLQueryItem(name: "lastSeq", value: String(engine.headSeq())),
            URLQueryItem(name: "schemaVersion", value: String(config.schemaVersion)),
            URLQueryItem(name: "user", value: config.userId),
        ]
        if let token { items.append(URLQueryItem(name: "token", value: token)) }
        components.setQuery(items)
        let task = session.webSocketTask(with: components.url!)
        task.maximumMessageSize = 64 << 20
        task.resume()
        try await openSocket(task)
    }

    func openSocket(_ task: any SyncSocket, deadline: Duration = .seconds(10)) async throws {
        socket = task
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

    /// Act on why the server did not open `task` or closed it: the token, or the access to this room.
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
            "lastSeq": engine.headSeq(),
            "partitionSeqs": partitionSeqs,
            "subscriptions": subscriptions(),
            "schemaVersion": config.schemaVersion,
        ]
        hello["syncGroups"] = config.syncGroups
        if roomKey != nil { hello["capabilities"] = ["stream_relay"] }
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
            let msg = try decodeMessage(message)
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
                    if self.handshake == nil { try await self.receive(message) }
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
            // The user may have lost or gained groups since the replica was saved. A room is open to the
            // user or not, whatever groups its rows name.
            var lacks = false
            if roomKey == nil {
                granted = groups
                let confirmed = try Self.confirm(engine, given: groups)
                changed(confirmed.keys)
                lacks = confirmed.lacks
            }
            // Another ID than that of the rows says that the server lost their data.
            let held = try Self.dataIds(engine)
            let otherData = dataIds?.contains { $0.value != held[$0.key] && ($0.key.isEmpty ? engine.headSeq() : partitionSeqs[$0.key, default: 0]) > 0 } ?? false
            if lost || lacks || otherData { try await bootstrap() }
            // The rows are of that data now, also where a bootstrap does not say of which it is.
            if let dataIds, try dataIds != Self.dataIds(engine) { try engine.setNote(note: jsonString(dataIds)) }
            // A server that is behind this replica lost its newest events: only an answer without a target says so.
            let startedOver = partitions == nil && target.map { $0 < engine.headSeq() } ?? false
            try await catchUp(head: startedOver ? nil : target, vector: partitions)
        }
        while !pending.isEmpty, socket === task {
            let frames = pending
            pending.removeAll()
            for message in frames {
                try Task.checkCancellation()
                try await receive(message)
            }
        }
        try Task.checkCancellation()
        // Switch the receiver to live delivery without yielding after the empty check.
        handshake = nil
        setState(.connected)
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

    private func closeSocket() {
        proving?.cancel()
        handshake?.cancel()
        handshake = nil
        receiveTask?.cancel()
        receiveTask = nil
        socket?.cancel(with: .normalClosure, reason: nil)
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

    /// The connection is lost: make another until the client goes offline.
    private func socketClosed(_ task: any SyncSocket, error: any Error) {
        guard socket === task, !isDisposed else { return }
        refused(task)
        guard !isRevoked else { return }
        let attempt = generation
        closeSocket()
        awarenessPeers = awarenessPeers.mapValues { $0.filter { $0.value.connectionId == nil } }
        setState(.reconnecting)
        ended = Self.closeReason(task) ?? ended
        lastError = Self.closeReason(task) ?? String(describing: error)
        Task {
            while !isDisposed {
                reconnectAttempt = min(reconnectAttempt + 1, 6)
                // Random, so that clients which lost one server do not come back together.
                try? await Task.sleep(for: .milliseconds(Double(250 << reconnectAttempt) * .random(in: 0.5 ... 1)))
                guard generation == attempt, !isDisposed, socket == nil else { return }
                do {
                    try await openSocket()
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

    private func send(_ object: [String: Any]) async {
        await send(json: (try? jsonString(object)) ?? "{}")
    }

    private func send(json: String) async {
        guard let socket, connectionState == .connected, let frame = try? encodeWireJson(json: json) else { return }
        try? await socket.send(.data(frame))
    }

    private func decodeMessage(_ message: URLSessionWebSocketTask.Message) throws -> [String: Any] {
        let text: String
        switch message {
        case let .data(bytes): text = (try? decodeWireJson(bytes: bytes)) ?? String(decoding: bytes, as: UTF8.self)
        case let .string(s): text = s
        @unknown default: throw URLError(.cannotDecodeContentData)
        }
        return try parseJSON(text) as? [String: Any] ?? [:]
    }

    private func receive(_ message: URLSessionWebSocketTask.Message) async throws {
        guard let msg = try? decodeMessage(message), let type = msg["type"] as? String else { return }
        do {
            switch type {
            case "delta":
                guard let batch = msg["batch"] as? [String: Any] else { return }
                try await serial { [self] in
                    if let durable = batch["durableSeq"] as? UInt64, durable > engine.headSeq() {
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
                    } else if prev > engine.headSeq() {
                        try await catchUp(head: prev)
                    }
                    try Task.checkCancellation()
                    let waiting = pendingCount
                    try applyBatch(batch)
                    if pendingCount < waiting { proven() }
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
                if roomKey == nil, all || removed != nil, let allowed = granted?.filter({ !all && !removed!.contains($0) }) {
                    granted = allowed
                    changed(Self.affected(try parseJSON(engine.purgeUnauthorizedRows(allowedGroups: allowed))))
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
        set.formUnion(slices.union(followed).map(\.subscription))
        set.formUnion(windows)
        return set.sorted()
    }

    /// Send the subscription set; resolves once the server filters by it.
    private func syncSubscriptions() async {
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
    private func fetchSlices(_ slices: [SyncbaseSlice], for target: SyncbaseNativeEngine) async throws -> [Data] {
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
                try check(result, path: "sync/partial-batch", for: target)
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
                return try await load(try engine.readToken())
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
                    for body in try await fetchSlices([slice], for: engine) {
                        try await serial { [self] in try await hydrate(body: body, setHead: false, slice: slice, token: token) }
                    }
                }
            } catch {
                // A bootstrap may have brought it meanwhile.
                if !((try? engine.heldSlices().contains(slice.engineSlice)) ?? false) { slices.remove(slice) }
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
            try check(obj, path: "sync/query", for: engine)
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
            try check(countObj, path: "sync/query", for: engine)
            countTotal = (countObj["total"] as? NSNumber)?.intValue
        } else {
            body = try await fetch("query", body: pageReqBody)
            countTotal = nil
        }

        let obj = try JSONSerialization.jsonObject(with: body) as? [String: Any] ?? [:]
        try check(obj, path: "sync/query", for: engine)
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
        guard let raw = try engine.get(model: model, id: id) else { return nil }
        let pairs = try clientRowsFromEngine(rowsJson: "[[{\"model\":\(try jsonString(model)),\"id\":\(try jsonString(id))},\(raw)]]")
        guard let obj = (try parseJSON(pairs) as? [[String: Any]])?.first else { throw URLError(.cannotDecodeContentData) }
        return previewed(SyncbaseRow(appRow: obj))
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

    /// How many rows of the replica (or of a named overlay) match a query's filter (its limit aside).
    func countLocal(_ query: SyncbaseQuery, overlay: String? = nil) throws -> Int {
        let spec = try engineQuerySpecFromClient(specJson: query.limit(nil).withTotal(false).specJSON)
        if let overlay {
            return Int(try engine.countQueryInOverlayJson(overlay: overlay, specJson: spec, filterJson: nil))
        }
        return Int(try engine.countQueryJson(specJson: spec, filterJson: nil))
    }

    func runLocal(_ query: SyncbaseQuery, overlay: String? = nil) throws -> (rows: [SyncbaseRow], total: Int?, hasMore: Bool) {
        if query.limit == 0 {
            // A count: the engine refuses `limit: 0` too.
            let count = try countLocal(query, overlay: overlay)
            return ([], query.includeTotal ? count : nil, count > 0)
        }
        let spec = try engineQuerySpecFromClient(specJson: query.specJSON)
        let raw = try overlay.map { try engine.queryInOverlayJson(overlay: $0, specJson: spec, filterJson: nil) }
            ?? engine.queryJson(specJson: spec, filterJson: nil)
        let result = try clientQueryResultFromEngine(resultJson: raw, model: query.model)
        let obj = try parseJSON(result) as? [String: Any] ?? [:]
        return (
            (obj["rows"] as? [[String: Any]] ?? []).map { obj in
                let row = SyncbaseRow(appRow: obj)
                return overlay == nil ? previewed(row, select: query.select) : row
            },
            (obj["total"] as? NSNumber)?.intValue,
            obj["hasNext"] as? Bool ?? false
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
        let current = try row(model, id)?.pnCounter(field) ?? PnCounter()
        let update = try current.adding(by, replica: replica ?? config.userId).encoded()
        return try write([
            "op": "crdtUpdate", "model": model, "id": id, "field": field, "update": ["$bytes": [UInt8](update)],
        ])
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
        try checkWritable()
        if let model = op["model"] as? String, roomModels.contains(model) {
            throw SyncbaseError.invalidArgument("\(model) lives in rooms: write it through openRoom")
        }
        let cid = "\(clientId):\(UUID().uuidString.lowercased())"
        let res = try engine.applyLocal(clientEventId: cid, opJson: try engineOp(op))
        changed(Self.affected((try? parseJSON(res) as? [String: Any])?["affected"]))
        Task { await sendPending() }
        return cid
    }

    /// After a clear a write would be nobody's.
    private func checkWritable() throws {
        if cleared { throw SyncbaseError.invalidArgument("the replica was cleared: connect before writing") }
        if isRevoked { throw SyncbaseError.invalidArgument("access to the room ended") }
        // Make it discoverable before the engine commits to its write-ahead log.
        if pendingCount == 0, let key = roomKey, let file = pendingRoom {
            try FileManager.default.createDirectory(at: file.deletingLastPathComponent(), withIntermediateDirectories: true)
            try Data(key.utf8).write(to: file, options: .atomic)
        }
    }

    /// The pending writes after the one numbered `after` (0: from the first), one message of them:
    /// `{mutations, rows, through}` (`SyncbaseNativeEngine.nextWrites`).
    func nextWrites(after: UInt64) throws -> [String: Any] {
        try parseJSON(try engine.nextWrites(after: after)) as? [String: Any] ?? [:]
    }

    /// Send the pending writes this connection has not carried (all of them after a reconnect:
    /// the server acknowledges ones it committed).
    private func sendPending() async {
        if let sending { return await sending.value }
        let work = Task { await sendNextWrites() }
        sending = work
        await work.value
    }

    private func sendNextWrites() async {
        defer { sending = nil }
        while connectionState == .connected, let next = try? nextWrites(after: sentThrough),
              let part = next["mutations"] as? [[String: Any]], !part.isEmpty {
            // The server sends a connection only the events it subscribes to, its own included: a
            // row of a partial model is subscribed by id, so the write's confirmation comes back.
            // Nothing is taken from the queue before the wait, so a later write cannot overtake it.
            let rows = (next["rows"] as? [[String: String]] ?? []).compactMap { row -> SyncbaseSlice? in
                guard let model = row["model"], let id = row["id"] else { return nil }
                return SyncbaseSlice(model: model, field: "id", value: id)
            }
            if !followed.isSuperset(of: rows) {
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
        try checkWritable()
        let eventId = "\(clientId):\(UUID().uuidString.lowercased())"
        let res = try engine.applyLocal(clientEventId: eventId, opJson: opJSON)
        changed(Self.affected((try? parseJSON(res) as? [String: Any])?["affected"]))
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
        return try runLocal(query, overlay: name).rows
    }

    @discardableResult
    public func promoteOverlay(name: String) async throws -> String {
        try checkWritable()
        let res = try engine.promoteOverlay(name: name)
        changed(Self.affected((try? parseJSON(res) as? [String: Any])?["affected"]))
        await sendPending()
        return res
    }

    @discardableResult
    public func discardOverlay(name: String) throws -> Bool {
        let existed = try engine.discardOverlay(name: name)
        revision &+= 1
        return existed
    }
}
