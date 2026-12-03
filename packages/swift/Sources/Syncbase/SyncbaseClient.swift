import Foundation
import Observation
import SyncbaseFFI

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
    public let syncGroups: [String]
    public let storageDirectory: URL?
    public let schemaVersion: UInt32

    public init(
        baseURL: URL,
        schemaJSON: String,
        userId: String,
        token: String? = nil,
        syncGroups: [String] = [],
        storageDirectory: URL? = nil,
        schemaVersion: UInt32 = 1
    ) {
        self.baseURL = baseURL
        self.schemaJSON = schemaJSON
        self.userId = userId
        self.token = token
        self.syncGroups = syncGroups
        self.storageDirectory = storageDirectory
        self.schemaVersion = schemaVersion
    }
}

/// Observable SwiftUI wrapper around the Rust `yrs::Doc` FFI bridge.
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

/// Native iOS/macOS Syncbase client powered by the precompiled Rust `syncbase-ffi`
/// storage engine (`SBSEG001` segments + optimistic overlay + `SBW1` wire codec + `yrs`)
/// and native `URLSession` / `URLSessionWebSocketTask`.
@Observable
@MainActor
public final class SyncbaseClient {
    public let config: SyncbaseClientConfig
    public let clientId: String
    public private(set) var connectionState: SyncbaseConnectionState = .disconnected
    public private(set) var headSeq: UInt64 = 0
    public private(set) var revision: UInt64 = 0

    private let engine: SyncbaseNativeEngine
    private let session: URLSession
    private var webSocketTask: URLSessionWebSocketTask?
    private var receiveTask: Task<Void, Never>?
    private var reconnectAttempt = 0
    private var isDisposed = false
    private var activeSubscriptions: Set<UInt32> = []
    private let instantModelHashes: Set<UInt32>

    public init(config: SyncbaseClientConfig, session: URLSession = .shared) throws {
        self.config = config
        self.clientId = UUID().uuidString.lowercased()
        self.session = session
        self.instantModelHashes = Self.instantModelHashes(schemaJSON: config.schemaJSON)
        self.engine = try SyncbaseNativeEngine.open(
            schemaJson: config.schemaJSON,
            storageDir: config.storageDirectory?.path
        )
        try self.engine.setSchemaVersion(version: config.schemaVersion)
        self.headSeq = self.engine.headSeq()
    }

    public func connect() async throws {
        isDisposed = false
        connectionState = .connecting

        if headSeq == 0 {
            try await fetchBootstrap()
        } else {
            try await catchUpDelta()
        }

        openWebSocket()
        try await flushPendingMutations()
    }

    public func disconnect() {
        isDisposed = true
        receiveTask?.cancel()
        receiveTask = nil
        webSocketTask?.cancel(with: .normalClosure, reason: nil)
        webSocketTask = nil
        connectionState = .disconnected
    }

    // MARK: - Local Reads & Reactive Queries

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
            model: model,
            indexName: indexName,
            minKey: minKey,
            maxKey: maxKey,
            inclusiveMin: inclusiveMin,
            inclusiveMax: inclusiveMax,
            limit: limit,
            descending: descending
        )
    }

    public func searchFullTextRaw(
        model: String,
        fieldName: String,
        query: String,
        limit: UInt32? = nil
    ) throws -> String {
        _ = revision
        return try engine.searchFullText(
            model: model,
            fieldName: fieldName,
            query: query,
            limit: limit
        )
    }

    // MARK: - Declarative Queries
    //
    // `specJSON` is a `QuerySpec`; `filterJSON` an optional `SyncFilter`
    // (`nil` = trusted). Results use the same JSON shapes as the web client.
    // The `*InOverlay` variants read the named fork overlay `overlay`.

    /// `QueryResult` JSON (`hits`, `hasNext`, optional `total` / `nextCursor`).
    public func queryJson(specJSON: String, filterJSON: String? = nil) throws -> String {
        _ = revision
        return try engine.queryJson(specJson: specJSON, filterJson: filterJSON)
    }

    public func queryInOverlayJson(
        overlay: String,
        specJSON: String,
        filterJSON: String? = nil
    ) throws -> String {
        _ = revision
        return try engine.queryInOverlayJson(
            overlay: overlay,
            specJson: specJSON,
            filterJson: filterJSON
        )
    }

    /// Number of rows matching `spec.filter`.
    public func countQueryJson(specJSON: String, filterJSON: String? = nil) throws -> UInt64 {
        _ = revision
        return try engine.countQueryJson(specJson: specJSON, filterJson: filterJSON)
    }

    public func countQueryInOverlayJson(
        overlay: String,
        specJSON: String,
        filterJSON: String? = nil
    ) throws -> UInt64 {
        _ = revision
        return try engine.countQueryInOverlayJson(
            overlay: overlay,
            specJson: specJSON,
            filterJson: filterJSON
        )
    }

    /// `AggregateResult` JSON for a spec with `aggregate` set.
    public func aggregateJson(specJSON: String, filterJSON: String? = nil) throws -> String {
        _ = revision
        return try engine.aggregateJson(specJson: specJSON, filterJson: filterJSON)
    }

    public func aggregateInOverlayJson(
        overlay: String,
        specJSON: String,
        filterJSON: String? = nil
    ) throws -> String {
        _ = revision
        return try engine.aggregateInOverlayJson(
            overlay: overlay,
            specJson: specJSON,
            filterJson: filterJSON
        )
    }

    /// `ExplainReport` JSON plus a rendered `text`; `analyze` also executes
    /// the query and reports `actual` counters.
    public func explainJson(
        specJSON: String,
        filterJSON: String? = nil,
        analyze: Bool = false
    ) throws -> String {
        _ = revision
        return try engine.explainJson(specJson: specJSON, filterJson: filterJSON, analyze: analyze)
    }

    public func explainInOverlayJson(
        overlay: String,
        specJSON: String,
        filterJSON: String? = nil,
        analyze: Bool = false
    ) throws -> String {
        _ = revision
        return try engine.explainInOverlayJson(
            overlay: overlay,
            specJson: specJSON,
            filterJson: filterJSON,
            analyze: analyze
        )
    }

    // MARK: - Optimistic Mutations

    @discardableResult
    public func mutate(opJSON: String) async throws -> String {
        let eventId = "\(clientId):\(UUID().uuidString.lowercased())"
        let res = try engine.applyLocal(clientEventId: eventId, opJson: opJSON)
        revision &+= 1
        try? await flushPendingMutations()
        return res
    }

    public func flushL0() throws -> String? {
        try engine.flushL0()
    }

    // MARK: - Named Overlays
    //
    // Forks / drafts sharing the confirmed base. Writes stay local to the
    // overlay (never sent to the server) until `promoteOverlay` moves them
    // into the default optimistic overlay.

    /// Create the named overlay `name`: empty, or a copy of the current
    /// optimistic edits when `fromOptimistic`. Throws on an empty or taken name.
    public func createOverlay(name: String, fromOptimistic: Bool = false) throws {
        try engine.createOverlay(name: name, fromOptimistic: fromOptimistic)
        revision &+= 1
    }

    /// Names of the named overlays, sorted.
    public func listOverlays() throws -> [String] {
        _ = revision
        return try engine.listOverlays()
    }

    /// Apply `opJSON` (a `MutationOp`) to the named overlay only. Returns
    /// `{"pending", "affected"}` JSON.
    @discardableResult
    public func mutateInOverlay(name: String, opJSON: String) throws -> String {
        let eventId = "\(clientId):\(UUID().uuidString.lowercased())"
        let res = try engine.applyLocalToOverlay(name: name, clientEventId: eventId, opJson: opJSON)
        revision &+= 1
        return res
    }

    /// Move the named overlay's mutations into the default optimistic
    /// overlay, remove the overlay, and push them to the server. Returns
    /// `{"pending", "affected"}` JSON.
    @discardableResult
    public func promoteOverlay(name: String) async throws -> String {
        let res = try engine.promoteOverlay(name: name)
        revision &+= 1
        try? await flushPendingMutations()
        return res
    }

    /// Drop the named overlay and its edits. Returns whether it existed.
    @discardableResult
    public func discardOverlay(name: String) throws -> Bool {
        let existed = try engine.discardOverlay(name: name)
        revision &+= 1
        return existed
    }

    // MARK: - Server HTTP & WebSocket Transport

    private func authorizedRequest(path: String, method: String = "GET") -> URLRequest {
        var req = URLRequest(url: config.baseURL.appendingPathComponent(path))
        req.httpMethod = method
        req.setValue("application/vnd.syncbase.wire+bin", forHTTPHeaderField: "Accept")
        req.setValue(String(config.schemaVersion), forHTTPHeaderField: "x-syncbase-schema-version")
        if let token = config.token {
            req.setValue("Bearer \(token)", forHTTPHeaderField: "Authorization")
        } else {
            req.setValue(config.userId, forHTTPHeaderField: "x-syncbase-user")
        }
        return req
    }

    private func decodeServerPayload(_ data: Data, response: URLResponse) throws -> String {
        if let http = response as? HTTPURLResponse,
           let ct = http.value(forHTTPHeaderField: "Content-Type"),
           ct.contains("application/vnd.syncbase.wire+bin") {
            return try decodeWireJson(bytes: data)
        }
        return String(decoding: data, as: UTF8.self)
    }

    public func fetchBootstrap() async throws {
        var components = URLComponents(url: config.baseURL.appendingPathComponent("sync/bootstrap"), resolvingAgainstBaseURL: false)!
        components.queryItems = [
            URLQueryItem(name: "groups", value: config.syncGroups.joined(separator: ",")),
            URLQueryItem(name: "schemaVersion", value: String(config.schemaVersion)),
        ]
        var req = authorizedRequest(path: "sync/bootstrap")
        req.url = components.url
        let (data, resp) = try await session.data(for: req)
        let jsonStr = try decodeServerPayload(data, response: resp)
        if let obj = try JSONSerialization.jsonObject(with: Data(jsonStr.utf8)) as? [String: Any],
           let rows = obj["rows"] {
            let rowsData = try JSONSerialization.data(withJSONObject: rows)
            let newSeq = (obj["headSeq"] as? NSNumber)?.uint64Value
            _ = try engine.hydrateRows(
                rowsJson: String(decoding: rowsData, as: UTF8.self),
                headSeq: newSeq
            )
            self.headSeq = engine.headSeq()
            self.revision &+= 1
        }
    }

    public func catchUpDelta() async throws {
        var components = URLComponents(url: config.baseURL.appendingPathComponent("sync/delta"), resolvingAgainstBaseURL: false)!
        components.queryItems = [
            URLQueryItem(name: "afterSeq", value: String(headSeq)),
            URLQueryItem(name: "groups", value: config.syncGroups.joined(separator: ",")),
        ]
        var req = authorizedRequest(path: "sync/delta")
        req.url = components.url
        let (data, resp) = try await session.data(for: req)
        let batchJSON = try decodeServerPayload(data, response: resp)
        _ = try engine.applyServerBatch(batchJson: batchJSON)
        self.headSeq = engine.headSeq()
        self.revision &+= 1
    }

    public func flushPendingMutations() async throws {
        let pendingJSON = try engine.pendingMutationsJson()
        guard pendingJSON != "[]" else { return }
        if let ws = webSocketTask, connectionState == .connected {
            let envelope = "{\"type\":\"mutate\",\"mutations\":\(pendingJSON)}"
            let wire = try encodeWireJson(json: envelope)
            try await ws.send(.data(wire))
            return
        }
        var req = authorizedRequest(path: "sync/mutate", method: "POST")
        req.setValue("application/vnd.syncbase.wire+bin", forHTTPHeaderField: "Content-Type")
        let body = "{\"mutations\":\(pendingJSON)}"
        req.httpBody = try encodeWireJson(json: body)
        let (data, resp) = try await session.data(for: req)
        let batchJSON = try decodeServerPayload(data, response: resp)
        _ = try engine.applyServerBatch(batchJson: batchJSON)
        self.headSeq = engine.headSeq()
        self.revision &+= 1
    }

    public func subscribe(model: String, indexName: String, keyValue: String) {
        let hash = subscriptionHash(model: model, indexName: indexName, keyValue: keyValue)
        if activeSubscriptions.insert(hash).inserted {
            sendSubscriptionsOverWS()
        }
    }

    /// The model hash (`subscriptionHash(model, "*", "")`) of each instant model: the bootstrap
    /// carries them whole, so a subscription set names them, or the server filters their events
    /// out once the set is non-empty (RFC 0004 section 8.9).
    private static func instantModelHashes(schemaJSON: String) -> Set<UInt32> {
        guard let obj = try? JSONSerialization.jsonObject(with: Data(schemaJSON.utf8)) as? [String: Any],
              let models = obj["models"] as? [String: Any] else { return [] }
        var hashes: Set<UInt32> = []
        for (name, model) in models where (model as? [String: Any])?["loadStrategy"] as? String == "instant" {
            hashes.insert(subscriptionHash(model: name, indexName: "*", keyValue: ""))
        }
        return hashes
    }

    private func sendSubscriptionsOverWS() {
        guard let ws = webSocketTask, connectionState == .connected else { return }
        let list = activeSubscriptions.union(instantModelHashes).sorted().map(String.init).joined(separator: ",")
        let json = "{\"type\":\"subscribe\",\"subscriptions\":[\(list)]}"
        Task {
            if let wire = try? encodeWireJson(json: json) {
                try? await ws.send(.data(wire))
            }
        }
    }

    private func openWebSocket() {
        var components = URLComponents(url: config.baseURL.appendingPathComponent("sync/ws"), resolvingAgainstBaseURL: false)!
        components.scheme = (components.scheme == "https") ? "wss" : "ws"
        var queryItems = [
            URLQueryItem(name: "clientId", value: clientId),
            URLQueryItem(name: "userId", value: config.userId),
            URLQueryItem(name: "lastSeq", value: String(headSeq)),
            URLQueryItem(name: "groups", value: config.syncGroups.joined(separator: ",")),
            URLQueryItem(name: "schemaVersion", value: String(config.schemaVersion)),
            URLQueryItem(name: "wire", value: "sbw1"),
        ]
        if let token = config.token {
            queryItems.append(URLQueryItem(name: "token", value: token))
        }
        components.queryItems = queryItems

        let task = session.webSocketTask(with: components.url!)
        webSocketTask = task
        task.resume()
        connectionState = .connected
        reconnectAttempt = 0
        sendSubscriptionsOverWS()

        receiveTask?.cancel()
        receiveTask = Task { [weak self] in
            while !Task.isCancelled {
                guard let self else { return }
                do {
                    let message = try await task.receive()
                    let jsonStr: String
                    switch message {
                    case .data(let bytes):
                        jsonStr = try decodeWireJson(bytes: bytes)
                    case .string(let text):
                        jsonStr = text
                    @unknown default:
                        continue
                    }
                    try self.handleIncomingFrame(jsonStr)
                } catch {
                    if !self.isDisposed {
                        await self.scheduleReconnect()
                    }
                    return
                }
            }
        }
    }

    private func handleIncomingFrame(_ jsonStr: String) throws {
        guard let obj = try JSONSerialization.jsonObject(with: Data(jsonStr.utf8)) as? [String: Any],
              let type = obj["type"] as? String else { return }
        switch type {
        case "delta":
            if let batch = obj["batch"] {
                let batchData = try JSONSerialization.data(withJSONObject: batch)
                _ = try engine.applyServerBatch(batchJson: String(decoding: batchData, as: UTF8.self))
                headSeq = engine.headSeq()
                revision &+= 1
            }
        case "revoke":
            if let removed = obj["removedGroups"] as? [String] {
                let removedSet = Set(removed)
                let remaining = config.syncGroups.filter { !removedSet.contains($0) }
                _ = try engine.purgeUnauthorizedRows(allowedGroups: remaining)
                revision &+= 1
            }
        case "evict":
            if let keys = obj["keys"] {
                let keysData = try JSONSerialization.data(withJSONObject: keys)
                _ = try engine.evictRows(keysJson: String(decoding: keysData, as: UTF8.self))
                revision &+= 1
            }
        default:
            break
        }
    }

    private func scheduleReconnect() async {
        connectionState = .reconnecting
        reconnectAttempt = min(reconnectAttempt + 1, 6)
        let delayMs = UInt64(250 * (1 << reconnectAttempt))
        try? await Task.sleep(nanoseconds: delayMs * 1_000_000)
        guard !isDisposed else { return }
        try? await catchUpDelta()
        openWebSocket()
        try? await flushPendingMutations()
    }
}
