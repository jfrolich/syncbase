import Foundation
import SyncbaseFFI

/// A field value as apps read and write it: the JSON values the web client
/// uses, plus bytes. Arrays and objects are stored as JSON fields.
public enum SyncbaseValue: Hashable, Sendable {
    case null
    case bool(Bool)
    case int(Int64)
    case double(Double)
    case string(String)
    case bytes(Data)
    case array([SyncbaseValue])
    case object([String: SyncbaseValue])

    public var stringValue: String? { if case let .string(s) = self { s } else { nil } }
    public var boolValue: Bool? { if case let .bool(b) = self { b } else { nil } }
    public var intValue: Int64? {
        switch self {
        case let .int(i): i
        case let .double(d) where d.rounded() == d: Int64(exactly: d)
        default: nil
        }
    }

    /// Numbers of either kind: integral floats are stored as integers.
    public var doubleValue: Double? {
        switch self {
        case let .int(i): Double(i)
        case let .double(d): d
        default: nil
        }
    }

    public var isNull: Bool { self == .null }

    /// A value parsed by `JSONSerialization`; `{"$bytes": [..]}` is bytes.
    init(json: Any) {
        switch json {
        case is NSNull:
            self = .null
        case let n as NSNumber:
            if CFGetTypeID(n) == CFBooleanGetTypeID() {
                self = .bool(n.boolValue)
            } else if CFNumberIsFloatType(n) {
                self = .double(n.doubleValue)
            } else {
                self = .int(n.int64Value)
            }
        case let s as String:
            self = .string(s)
        case let a as [Any]:
            self = .array(a.map(SyncbaseValue.init(json:)))
        case let o as [String: Any]:
            if o.count == 1, let raw = o["$bytes"] as? [NSNumber] {
                self = .bytes(Data(raw.map(\.uint8Value)))
            } else {
                self = .object(o.mapValues(SyncbaseValue.init(json:)))
            }
        default:
            self = .null
        }
    }

    /// The value as a `JSONSerialization` object (bytes as `{"$bytes": [..]}`).
    var jsonObject: Any {
        switch self {
        case .null: NSNull()
        case let .bool(b): b
        case let .int(i): NSNumber(value: i)
        case let .double(d): d
        case let .string(s): s
        case let .bytes(d): ["$bytes": [UInt8](d)]
        case let .array(a): a.map(\.jsonObject)
        case let .object(o): o.mapValues(\.jsonObject)
        }
    }
}

extension SyncbaseValue: ExpressibleByNilLiteral, ExpressibleByBooleanLiteral, ExpressibleByIntegerLiteral,
    ExpressibleByFloatLiteral, ExpressibleByStringLiteral, ExpressibleByArrayLiteral, ExpressibleByDictionaryLiteral
{
    public init(nilLiteral _: ()) { self = .null }
    public init(booleanLiteral value: Bool) { self = .bool(value) }
    public init(integerLiteral value: Int64) { self = .int(value) }
    public init(floatLiteral value: Double) { self = .double(value) }
    public init(stringLiteral value: String) { self = .string(value) }
    public init(arrayLiteral elements: SyncbaseValue...) { self = .array(elements) }
    public init(dictionaryLiteral elements: (String, SyncbaseValue)...) {
        self = .object(Dictionary(elements, uniquingKeysWith: { _, last in last }))
    }
}

extension SyncbaseValue: Codable {
    public init(from decoder: Decoder) throws {
        let c = try decoder.singleValueContainer()
        if c.decodeNil() { self = .null }
        else if let b = try? c.decode(Bool.self) { self = .bool(b) }
        else if let i = try? c.decode(Int64.self) { self = .int(i) }
        else if let d = try? c.decode(Double.self) { self = .double(d) }
        else if let s = try? c.decode(String.self) { self = .string(s) }
        else if let a = try? c.decode([SyncbaseValue].self) { self = .array(a) }
        else { self = .object(try c.decode([String: SyncbaseValue].self)) }
    }

    public func encode(to encoder: Encoder) throws {
        var c = encoder.singleValueContainer()
        switch self {
        case .null: try c.encodeNil()
        case let .bool(b): try c.encode(b)
        case let .int(i): try c.encode(i)
        case let .double(d): try c.encode(d)
        case let .string(s): try c.encode(s)
        case let .bytes(d): try c.encode(["$bytes": [UInt8](d)])
        case let .array(a): try c.encode(a)
        case let .object(o): try c.encode(o)
        }
    }
}

func jsonString(_ object: Any) throws -> String {
    String(decoding: try JSONSerialization.data(withJSONObject: object, options: [.fragmentsAllowed]), as: UTF8.self)
}

func parseJSON(_ text: String) throws -> Any {
    try JSONSerialization.jsonObject(with: Data(text.utf8), options: [.fragmentsAllowed])
}

/// A row as the replica holds it now (confirmed state plus pending writes).
public struct SyncbaseRow: Identifiable, Hashable, Sendable {
    public let model: String
    public let id: String
    /// Scalar fields.
    public let fields: [String: SyncbaseValue]
    /// Each CRDT field's checkpoint and updates (merge them with the field's codec).
    public let crdtUpdates: [String: [Data]]

    public init(model: String, id: String, fields: [String: SyncbaseValue], crdtUpdates: [String: [Data]] = [:]) {
        self.model = model
        self.id = id
        self.fields = fields
        self.crdtUpdates = crdtUpdates
    }

    /// An app row from `client_rows_from_engine` / `client_query_result_from_engine`.
    init(appRow obj: [String: Any]) {
        model = obj["model"] as? String ?? ""
        id = obj["id"] as? String ?? ""
        fields = (obj["fields"] as? [String: Any] ?? [:]).mapValues(SyncbaseValue.init(json:))
        var crdt: [String: [Data]] = [:]
        for (name, parts) in obj["crdt"] as? [String: Any] ?? [:] {
            crdt[name] = (parts as? [Any] ?? []).compactMap {
                if case let .bytes(d) = SyncbaseValue(json: $0) { d } else { nil }
            }
        }
        crdtUpdates = crdt
    }

    public subscript(_ field: String) -> SyncbaseValue? { fields[field] }

    /// The merged state of a `pn_counter` field.
    public func pnCounter(_ field: String) throws -> PnCounter {
        try PnCounter(updates: crdtUpdates[field] ?? [])
    }

    /// The row as a `Decodable` type: its scalar fields plus `id`.
    public func decode<T: Decodable>(_: T.Type, decoder: JSONDecoder = JSONDecoder()) throws -> T {
        var obj = fields.mapValues(\.jsonObject)
        obj["id"] = id
        return try decoder.decode(T.self, from: JSONSerialization.data(withJSONObject: obj))
    }
}

/// A type a live query's rows decode into.
public protocol SyncbaseRowDecodable {
    init(syncbaseRow: SyncbaseRow) throws
}

extension SyncbaseRow: SyncbaseRowDecodable {
    public init(syncbaseRow: SyncbaseRow) { self = syncbaseRow }
}

/// A typed model: a `Decodable` struct whose properties are the model's fields
/// (plus `id`). Rows decode with `JSONDecoder`, so a field the row lacks needs
/// an optional property.
///
/// ```swift
/// struct CanvasNode: SyncbaseModel {
///     static let modelName = "CanvasNode"
///     let id: String
///     var boardId: String
///     var x: Double
///     var y: Double
///     var text: String
/// }
/// ```
public protocol SyncbaseModel: Decodable, Identifiable, SyncbaseRowDecodable where ID == String {
    static var modelName: String { get }
}

public extension SyncbaseModel {
    init(syncbaseRow: SyncbaseRow) throws {
        self = try syncbaseRow.decode(Self.self)
    }
}

/// The built-in `pn_counter` CRDT: each replica (user) counts its own
/// increments (`p`) and decrements (`n`); the value is their difference.
public struct PnCounter: Hashable, Sendable {
    public var p: [String: Int64]
    public var n: [String: Int64]

    public init(p: [String: Int64] = [:], n: [String: Int64] = [:]) {
        self.p = p
        self.n = n
    }

    /// The merge of a field's checkpoint and updates (`SyncbaseRow.crdtUpdates`).
    public init(updates: [Data]) throws {
        self.init()
        let parts = updates.filter { !$0.isEmpty }
        guard !parts.isEmpty else { return }
        let merged = try mergeBuiltinCrdt(codecName: "pn_counter", updates: parts)
        let state = try parseJSON(try decodeWireJson(bytes: merged)) as? [String: Any] ?? [:]
        func counts(_ key: String) -> [String: Int64] {
            (state[key] as? [String: Any] ?? [:]).compactMapValues { ($0 as? NSNumber)?.int64Value }
        }
        p = counts("p")
        n = counts("n")
    }

    public var value: Int64 { p.values.reduce(0, +) - n.values.reduce(0, +) }

    public func contribution(of replica: String) -> Int64 { (p[replica] ?? 0) - (n[replica] ?? 0) }

    /// The state after `replica` adds `by` (negative subtracts), as `PnCounterDoc.increment` does.
    public func adding(_ by: Int64, replica: String) -> PnCounter {
        var next = self
        if by >= 0 { next.p[replica, default: 0] += by } else { next.n[replica, default: 0] -= by }
        return next
    }

    /// The `SBW1` update a `crdtUpdate` op carries: the whole state, `{p, n}`.
    public func encoded() throws -> Data {
        try encodeWireJson(json: "{\"p\":\(try jsonString(p)),\"n\":\(try jsonString(n))}")
    }
}

/// The built-in `fractional_order` CRDT: each item's position is a fractional
/// key, last writer (by `ts`) wins per item, so concurrent moves of different
/// items all apply (`FractionalOrderDoc` on the web).
public struct FractionalOrder: Hashable, Sendable {
    public struct Position: Hashable, Sendable {
        public var key: String
        public var ts: Int64
    }

    public var positions: [String: Position]

    public init(positions: [String: Position] = [:]) {
        self.positions = positions
    }

    /// The merge of a field's checkpoint and updates (`SyncbaseRow.crdtUpdates`).
    public init(updates: [Data]) throws {
        self.init()
        let parts = updates.filter { !$0.isEmpty }
        guard !parts.isEmpty else { return }
        let merged = try mergeBuiltinCrdt(codecName: "fractional_order", updates: parts)
        let state = try parseJSON(try decodeWireJson(bytes: merged)) as? [String: Any] ?? [:]
        for (id, entry) in state["positions"] as? [String: [String: Any]] ?? [:] {
            guard let key = entry["key"] as? String else { continue }
            positions[id] = Position(key: key, ts: (entry["ts"] as? NSNumber)?.int64Value ?? 0)
        }
    }

    /// Item ids in order (by key, then id).
    public var orderedIds: [String] {
        positions.sorted { a, b in a.value.key != b.value.key ? a.value.key < b.value.key : a.key < b.key }.map(\.key)
    }

    /// The state after moving `id` between `after` and `before` (`nil`: the start or end),
    /// as `FractionalOrderDoc.moveBetween` does.
    public func moving(_ id: String, after: String?, before: String?, ts: Int64 = Int64(Date().timeIntervalSince1970 * 1000)) -> FractionalOrder {
        var next = self
        let key = Self.keyBetween(after.flatMap { positions[$0]?.key }, before.flatMap { positions[$0]?.key })
        next.positions[id] = Position(key: key, ts: max(ts, (positions[id]?.ts ?? 0) + 1))
        return next
    }

    /// The `SBW1` update a `crdtUpdate` op carries: the whole state, `{positions}`.
    public func encoded() throws -> Data {
        let obj = ["positions": positions.mapValues { ["key": $0.key, "ts": $0.ts] as [String: Any] }]
        return try encodeWireJson(json: try jsonString(obj))
    }

    private static let alphabet = Array("0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz")

    /// A key strictly between `prev` and `next` (`nil`: the start or end), as `fractionalKeyBetween`
    /// on the web: the fractional index to store in a sort-key field.
    public static func keyBetween(_ prev: String?, _ next: String?) -> String {
        let a = Array(prev ?? ""), b = Array(next ?? "")
        let mid = alphabet[alphabet.count / 2]
        var prefix = "", candidate = ""
        var i = 0
        while true {
            let lo = i < a.count ? alphabet.firstIndex(of: a[i]) ?? 0 : 0
            let hi = !b.isEmpty && i < b.count ? alphabet.firstIndex(of: b[i]) ?? alphabet.count : alphabet.count
            if hi - lo > 1 {
                candidate = prefix + String(alphabet[(lo + hi) / 2])
                break
            }
            prefix.append(i < a.count ? a[i] : alphabet[0])
            i += 1
            if i > 64 {
                candidate = prefix + String(mid)
                break
            }
        }
        let between = { (k: String) in (a.isEmpty || String(a) < k) && (b.isEmpty || k < String(b)) }
        if !between(candidate) { candidate = String(a) + String(mid) }
        return candidate
    }
}

public extension SyncbaseRow {
    /// The merged state of a `fractional_order` field.
    func fractionalOrder(_ field: String) throws -> FractionalOrder {
        try FractionalOrder(updates: crdtUpdates[field] ?? [])
    }

    /// The merged state of an `lww_set` field.
    func lwwSet(_ field: String) throws -> LwwSet {
        try LwwSet(updates: crdtUpdates[field] ?? [])
    }
}

/// The built-in `lww_set` CRDT: each item carries its latest add and remove
/// timestamps (`adds` wins timestamp ties), so concurrent adds and removes of
/// different elements both survive (`LwwSetDoc` on the web).
public struct LwwSet: Hashable, Sendable {
    public var adds: [String: Double]
    public var removes: [String: Double]

    public init(adds: [String: Double] = [:], removes: [String: Double] = [:]) {
        self.adds = adds
        self.removes = removes
    }

    /// The merge of a field's checkpoint and updates (`SyncbaseRow.crdtUpdates`).
    public init(updates: [Data]) throws {
        self.init()
        let parts = updates.filter { !$0.isEmpty }
        guard !parts.isEmpty else { return }
        let merged = try mergeBuiltinCrdt(codecName: "lww_set", updates: parts)
        let state = try parseJSON(try decodeWireJson(bytes: merged)) as? [String: Any] ?? [:]
        func timestamps(_ key: String) -> [String: Double] {
            (state[key] as? [String: Any] ?? [:]).compactMapValues { ($0 as? NSNumber)?.doubleValue }
        }
        adds = timestamps("adds")
        removes = timestamps("removes")
    }

    /// Present items sorted lexicographically (matching JS `LwwSetDoc.values()`).
    public var values: [String] {
        adds.compactMap { item, addTs in
            addTs >= (removes[item] ?? 0) ? item : nil
        }.sorted()
    }

    public func contains(_ item: String) -> Bool {
        guard let addTs = adds[item], addTs != 0 else { return false }
        return addTs >= (removes[item] ?? 0)
    }

    private func nextTimestamp(for item: String, ts: Double) -> Double {
        max(ts, (adds[item] ?? 0) + 1, (removes[item] ?? 0) + 1)
    }

    /// The state after adding `item` (`LwwSetDoc.add` on the web).
    public func adding(_ item: String, ts: Double = (Date().timeIntervalSince1970 * 1000).rounded()) -> LwwSet {
        var next = self
        next.adds[item] = nextTimestamp(for: item, ts: ts)
        return next
    }

    /// The state after removing `item` (`LwwSetDoc.remove` on the web).
    public func removing(_ item: String, ts: Double = (Date().timeIntervalSince1970 * 1000).rounded()) -> LwwSet {
        var next = self
        next.removes[item] = nextTimestamp(for: item, ts: ts)
        return next
    }

    /// The `SBW1` update a `crdtUpdate` op carries: the whole state, `{adds, removes}`.
    public func encoded() throws -> Data {
        try encodeWireJson(json: "{\"adds\":\(try jsonString(adds)),\"removes\":\(try jsonString(removes))}")
    }
}
