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
    func refresh()
}

/// The result of a query, kept current as synced data changes: what
/// `useQuery` is in React. Read `items` in a SwiftUI view and it redraws when
/// a write, a server batch or a load changes the query's model. Set `query`
/// to change what it shows (a search box, a longer page).
///
/// For a partial model (rows that load on demand), the server answers the
/// query first: its rows are loaded into the replica (`isLoading` until then)
/// and kept current through a subscription, and `total` is the server's count.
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
            if query != oldValue { start() }
        }
    }

    @ObservationIgnored private weak var client: SyncbaseClient?
    @ObservationIgnored private var remoteTotal: Int?
    @ObservationIgnored private var generation = 0

    var model: String { query.model }

    init(client: SyncbaseClient, query: SyncbaseQuery) {
        self.client = client
        self.query = query
        start()
    }

    private func start() {
        generation += 1
        remoteTotal = nil
        refresh()
        guard let client, client.needsServer(query) else { return }
        let gen = generation
        let q = query
        isLoading = true
        Task { @MainActor [weak self, weak client] in
            do {
                guard let client else { return }
                let total = try await client.loadQuery(q)
                guard let self, gen == self.generation else { return }
                self.remoteTotal = total
                self.isLoading = false
                self.refresh()
            } catch {
                guard let self, gen == self.generation else { return }
                self.isLoading = false
                self.error = error
            }
        }
    }

    func refresh() {
        guard let client else { return }
        do {
            let page = try client.runLocal(query)
            rows = page.rows
            items = try page.rows.map { try Element(syncbaseRow: $0) }
            hasMore = page.hasMore
            total = remoteTotal ?? page.total
            error = nil
        } catch {
            self.error = error
        }
    }
}
