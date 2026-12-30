import Foundation
import Observation
import SyncbaseFFI

/// A filter of a `SyncbaseQuery` (the web client's `FilterExpr`).
public indirect enum SyncbaseFilter: Hashable, Sendable {
    case eq(String, SyncbaseValue)
    case ne(String, SyncbaseValue)
    case isIn(String, [SyncbaseValue])
    case range(String, gt: SyncbaseValue? = nil, gte: SyncbaseValue? = nil, lt: SyncbaseValue? = nil, lte: SyncbaseValue? = nil)
    case prefix(String, String)
    /// Token search on a full-text field (`field` nil: every text field); `prefix`: the last word matches as a prefix.
    case text(String?, String, prefix: Bool = false)
    case and([SyncbaseFilter])
    case or([SyncbaseFilter])
    case not(SyncbaseFilter)

    var jsonObject: [String: Any] {
        switch self {
        case let .eq(f, v): ["type": "eq", "field": f, "value": v.jsonObject]
        case let .ne(f, v): ["type": "ne", "field": f, "value": v.jsonObject]
        case let .isIn(f, vs): ["type": "in", "field": f, "values": vs.map(\.jsonObject)]
        case let .range(f, gt, gte, lt, lte):
            ["type": "range", "field": f].merging(
                [("gt", gt), ("gte", gte), ("lt", lt), ("lte", lte)].compactMap { k, v in v.map { (k, $0.jsonObject) } },
                uniquingKeysWith: { a, _ in a }
            )
        case let .prefix(f, p): ["type": "prefix", "field": f, "prefix": p]
        case let .text(f, q, prefix):
            ["type": "text", "field": f.map { $0 as Any } ?? NSNull(), "query": q, "prefix": prefix]
        case let .and(cs): ["type": "and", "clauses": cs.map(\.jsonObject)]
        case let .or(cs): ["type": "or", "clauses": cs.map(\.jsonObject)]
        case let .not(c): ["type": "not", "clause": c.jsonObject]
        }
    }
}

/// A declarative query: the same spec the web client's `store.query(Model)`
/// builds, run on the replica (and, for a partial model, by the server).
///
/// ```swift
/// SyncbaseQuery(Issue.self).where("teamId", "eng").where("status", "todo").orderBy("sortOrder").limit(60)
/// ```
public struct SyncbaseQuery: Hashable, Sendable {
    public var model: String
    public var filters: [SyncbaseFilter] = []
    var sortFields: [SortField] = []
    public var limit: Int?
    public var includeTotal = false
    /// The scalar fields local reads return (`nil`: every field and CRDT payload).
    public var select: [String]?
    /// A server cursor (`nextCursor` JSON): the page starts after the row it names.
    var after: String?

    struct SortField: Hashable, Sendable {
        var field: String
        var descending: Bool
    }

    public init(_ model: String) {
        self.model = model
    }

    public init<M: SyncbaseModel>(_: M.Type) {
        model = M.modelName
    }

    public func `where`(_ field: String, _ value: SyncbaseValue) -> Self {
        filter(.eq(field, value))
    }

    public func filter(_ filter: SyncbaseFilter) -> Self {
        var q = self
        q.filters.append(filter)
        return q
    }

    public func orderBy(_ field: String, descending: Bool = false) -> Self {
        var q = self
        q.sortFields.append(SortField(field: field, descending: descending))
        return q
    }

    public func limit(_ n: Int?) -> Self {
        var q = self
        q.limit = n
        return q
    }

    /// Read only these scalar fields of each row (plus `id`): a list that shows a
    /// few fields skips decoding the rest, such as CRDT documents. The server still
    /// loads whole rows into the replica.
    public func select(_ fields: [String]) -> Self {
        var q = self
        q.select = fields
        return q
    }

    /// Also count every matching row (`total`).
    public func withTotal(_ on: Bool = true) -> Self {
        var q = self
        q.includeTotal = on
        return q
    }

    var filterObject: [String: Any]? {
        switch filters.count {
        case 0: nil
        case 1: filters[0].jsonObject
        default: SyncbaseFilter.and(filters).jsonObject
        }
    }

    /// The web client's `QuerySpec` JSON (what `/sync/query` takes).
    public var specJSON: String {
        var spec: [String: Any] = ["model": model, "includeTotal": includeTotal]
        if let f = filterObject { spec["filter"] = f }
        if !sortFields.isEmpty {
            spec["sort"] = sortFields.map { ["field": $0.field, "direction": $0.descending ? "desc" : "asc"] }
        }
        if let limit { spec["limit"] = limit }
        if let select { spec["select"] = select }
        if let after, let cursor = try? parseJSON(after) { spec["after"] = cursor }
        return (try? jsonString(spec)) ?? "{}"
    }

    /// The `field = value` clauses the filter requires.
    var equalities: [(String, SyncbaseValue)] { Self.equalities(filters) }

    private static func equalities(_ filters: [SyncbaseFilter]) -> [(String, SyncbaseValue)] {
        filters.flatMap { f -> [(String, SyncbaseValue)] in
            switch f {
            case let .eq(field, v): [(field, v)]
            case let .and(cs): equalities(cs)
            default: []
            }
        }
    }
}

/// A slice of a partial model: the rows whose indexed `field` is `value`
/// (`store.where(Model, field, value)` on the web).
public struct SyncbaseSlice: Hashable, Sendable {
    public var model: String
    public var field: String
    public var value: String

    public init(model: String, field: String, value: String) {
        self.model = model
        self.field = field
        self.value = value
    }

    init(_ slice: ReplicaSlice) {
        self.init(model: slice.model, field: slice.index, value: slice.key)
    }

    var engineSlice: ReplicaSlice { ReplicaSlice(model: model, index: field, key: value) }

    /// The hash the server tags this slice's events with.
    var subscription: UInt32 { subscriptionHash(model: model, indexName: field, keyValue: value) }
}

/// The index key a value has in subscriptions and slices (JS `String(value)`).
func indexKey(_ v: SyncbaseValue) -> String? {
    switch v {
    case let .string(s): s
    case let .int(i): String(i)
    case let .double(d): d.rounded() == d && abs(d) < 1e15 ? String(Int64(d)) : String(d)
    case let .bool(b): b ? "true" : "false"
    default: nil
    }
}

@MainActor
protocol LiveQueryRefreshing: AnyObject {
    var model: String { get }
    /// `loaded`: the replica gained rows the server already had (a load), not writes.
    func refresh(loaded: Bool)
    /// Ask the server again; what is shown stays until it answers.
    func askAgain()
    /// The client is connected: a request that failed need not wait longer.
    func askIfFailed()
    /// The replica was cleared: forget what the server answered.
    func forget()
}

/// The result of a query, kept current as synced data changes: what
/// `useQuery` is in React. Read `items` in a SwiftUI view and it redraws when
/// a write, a server batch or a load changes the query's model. Set `query`
/// to change what it shows (a search box, a longer page).
///
/// For a partial model (rows that load on demand), the server answers the
/// query first: its rows are loaded into the replica (`isLoading` until then)
/// and kept current through a subscription, and `total` is the server's count,
/// moved by the writes that bring rows into or out of the query since.
/// Growing `limit` asks the server only for the rows after the last one shown.
@MainActor
@Observable
public final class SyncbaseLiveQuery<Element: SyncbaseRowDecodable>: LiveQueryRefreshing {
    public private(set) var items: [Element] = []
    public private(set) var rows: [SyncbaseRow] = []
    public private(set) var total: Int?
    public private(set) var hasMore = false
    public private(set) var isLoading = false
    public private(set) var error: (any Error)?
    public var query: SyncbaseQuery {
        didSet {
            if query != oldValue { start(previous: oldValue) }
        }
    }

    @ObservationIgnored private weak var client: SyncbaseClient?
    @ObservationIgnored private var remoteTotal: Int?
    /// Rows of the replica matching the filter, when last counted, and how many
    /// writes have added (or removed) since the server's `remoteTotal`.
    @ObservationIgnored private var localCount = 0
    @ObservationIgnored private var writtenSinceTotal = 0
    @ObservationIgnored private var generation = 0
    @ObservationIgnored private var refreshing = false
    /// What changed since the running read began, as `refresh(loaded:)` takes it.
    @ObservationIgnored private var again: Bool?
    /// The server's cursor after the last row loaded: the next page starts there.
    @ObservationIgnored private var cursor: String?
    /// Requests that failed in a row: the next one waits longer.
    @ObservationIgnored private var failures = 0

    var model: String { query.model }

    init(client: SyncbaseClient, query: SyncbaseQuery) {
        self.client = client
        self.query = query
        start(previous: nil)
    }

    /// Re-run the current query against the server (e.g. after a transient error).
    public func retry() {
        start(previous: nil)
    }

    private func start(previous: SyncbaseQuery?) {
        generation += 1
        failures = 0
        let grown = previous.flatMap { nextPage(after: $0) }
        if grown == nil {
            remoteTotal = nil
            cursor = nil
            refresh(loaded: true)
        }
        ask(grown: grown)
    }

    func askAgain() {
        generation += 1
        cursor = nil
        ask(grown: nil)
    }

    func askIfFailed() {
        if failures > 0 { askAgain() }
    }

    func forget() {
        generation += 1
        failures = 0
        cursor = nil
        remoteTotal = nil
        isLoading = false
    }

    private func ask(grown: SyncbaseQuery?) {
        guard let client, client.needsServer(query) else { return }
        let gen = generation
        let q = grown ?? query
        if failures == 0 { isLoading = true }
        Task { @MainActor [weak self, weak client] in
            do {
                guard let client else { return }
                let (total, cursor) = try await client.loadPage(q)
                guard let self, gen == self.generation else { return }
                self.cursor = cursor
                self.isLoading = false
                if self.failures > 0 { (self.failures, self.error) = (0, nil) }
                // A next page's rows refreshed this query as they loaded.
                if grown == nil {
                    self.remoteTotal = total
                    self.writtenSinceTotal = 0
                    self.refresh(loaded: true)
                }
            } catch {
                guard let self, gen == self.generation else { return }
                self.isLoading = false
                self.error = error
                guard isPassing(error) else { return }
                self.failures = min(self.failures + 1, 5)
                let wait = 500 * pow(2, Double(self.failures)) * Double.random(in: 0.5 ... 1)
                Task { @MainActor [weak self] in
                    try? await Task.sleep(for: .milliseconds(wait))
                    guard let self, gen == self.generation else { return }
                    self.ask(grown: grown)
                }
            }
        }
    }

    /// When `query` only grew the limit of a page the server answered in full,
    /// the rows after its last one (from the server's cursor): the replica holds the rest.
    private func nextPage(after previous: SyncbaseQuery) -> SyncbaseQuery? {
        guard !isLoading, error == nil, let cursor,
              let old = previous.limit, let new = query.limit, new > old,
              query.limit(old) == previous
        else { return nil }
        var next = query.limit(new - old).withTotal(false)
        next.after = cursor
        return next
    }

    func refresh(loaded: Bool) {
        guard let client else { return }
        guard client.config.keepsRowsInMemory else {
            do {
                show(try client.runLocal(query), count: remoteTotal == nil ? nil : try client.countLocal(query), loaded: loaded, client)
            } catch { self.error = error }
            return
        }
        // One read at a time: the changes during it need only one more.
        if refreshing {
            again = (again ?? true) && loaded
            return
        }
        refreshing = true
        Task { [weak self, weak client, query, counting = remoteTotal != nil] in
            guard let client else { return }
            let result: Result<(page: SyncbaseClient.LocalPage, count: Int?), any Error>
            do { result = .success(try await client.page(query, counting: counting)) } catch { result = .failure(error) }
            guard let self else { return }
            refreshing = false
            let next = again
            again = nil
            if query == self.query, counting == (remoteTotal != nil) {
                switch result {
                case let .success((page, count)): show(page, count: count, loaded: loaded, client)
                case let .failure(error): self.error = error
                }
                if let next { refresh(loaded: next) }
            } else {
                refresh(loaded: loaded && next ?? true)
            }
        }
    }

    private func show(_ page: SyncbaseClient.LocalPage, count: Int?, loaded: Bool, _ client: SyncbaseClient) {
        do {
            rows = page.rows
            items = try page.rows.map { try Element(syncbaseRow: $0) }
            hasMore = page.hasMore
            if let remoteTotal, let count {
                if !loaded { writtenSinceTotal += count - localCount }
                localCount = count
                total = max(0, remoteTotal + writtenSinceTotal)
                hasMore = rows.count < total ?? 0
            } else {
                // A partial model's total is the server's: unknown until it answers.
                total = client.needsServer(query) ? nil : page.total
            }
            error = nil
        } catch {
            self.error = error
        }
    }
}
