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
    public func moving(_ id: String, after: String?, before: String?, ts: Int64 = Int64(Date().timeIntervalSince1970 * 1000)) throws -> FractionalOrder {
        var next = self
        let key = try Self.keyBetween(after.flatMap { positions[$0]?.key }, before.flatMap { positions[$0]?.key })
        next.positions[id] = Position(key: key, ts: max(ts, (positions[id]?.ts ?? 0) + 1))
        return next
    }

    /// The `SBW1` update a `crdtUpdate` op carries: the whole state, `{positions}`.
    public func encoded() throws -> Data {
        let obj = ["positions": positions.mapValues { ["key": $0.key, "ts": $0.ts] as [String: Any] }]
        return try encodeWireJson(json: try jsonString(obj))
    }

    /// A sort key strictly between `prev` and `next` (`nil`: the start or end of the list): the
    /// fractional index of an item placed between those neighbours, as `fractionalKeyBetween`
    /// on the web. `jitter: false` gives the same keys as the web's `{ jitter: false }`.
    public static func keyBetween(_ prev: String?, _ next: String?, jitter: Bool = true) throws -> String {
        try keysBetween(prev, next, count: 1, jitter: jitter)[0]
    }

    /// `count` sort keys in ascending order between `prev` and `next`, evenly spaced
    /// (`fractionalKeysBetween` on the web).
    public static func keysBetween(_ prev: String?, _ next: String?, count: Int, jitter: Bool = true) throws -> [String] {
        let a = prev.map { Array($0.utf8) }, b = next.map { Array($0.utf8) }
        if let a { try FractionalKey.validate(a) }
        if let b { try FractionalKey.validate(b) }
        if let a, let b, !a.lexicographicallyPrecedes(b) {
            throw SyncbaseError.invalidArgument("keyBetween requires prev < next (got '\(prev!)' >= '\(next!)')")
        }
        guard jitter else { return try FractionalKey.keysBetween(a, b, count).map { String(decoding: $0, as: UTF8.self) } }
        // Each key takes a random place in its own slot between two evenly spaced keys.
        let bounds = try FractionalKey.keysBetween(a, b, count + 1)
        return try (0..<count).map { i in
            var lo = bounds[i], hi = bounds[i + 1]
            var key = try FractionalKey.between(lo, hi)
            for _ in 0..<FractionalKey.jitterBits {
                if Bool.random() { lo = key } else { hi = key }
                key = try FractionalKey.between(lo, hi)
            }
            return String(decoding: key, as: UTF8.self)
        }
    }
}

/// Fractional indexing (David Greenspan's algorithm, as `fractionalKeyBetween` on the web): an
/// integer part whose head gives its length (`a0`, `Zz`, `b00`), then a base-62 fraction that
/// never ends in `0`. Keys are ASCII bytes.
enum FractionalKey {
    static let digits = Array("0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz".utf8)
    static let zero = UInt8(ascii: "0"), largest = UInt8(ascii: "z")
    static let smallestInteger = [UInt8(ascii: "A")] + [UInt8](repeating: zero, count: 26)
    static let jitterBits = 16

    static func value(_ c: UInt8) -> Int? {
        switch c {
        case 48...57: Int(c) - 48
        case 65...90: Int(c) - 55
        case 97...122: Int(c) - 61
        default: nil
        }
    }

    static func invalid(_ key: [UInt8]) -> SyncbaseError {
        .invalidArgument("invalid fractional key '\(String(decoding: key, as: UTF8.self))'")
    }

    static func integerLength(_ head: UInt8) -> Int? {
        switch head {
        case 97...122: Int(head) - 95
        case 65...90: 92 - Int(head)
        default: nil
        }
    }

    static func integerPart(_ key: [UInt8]) throws -> [UInt8] {
        guard let head = key.first, let n = integerLength(head), n <= key.count else { throw invalid(key) }
        return Array(key[0..<n])
    }

    static func validate(_ key: [UInt8]) throws {
        let int = try integerPart(key)
        if key == smallestInteger || key.dropFirst().contains(where: { value($0) == nil })
            || (key.count > int.count && key.last == zero) { throw invalid(key) }
    }

    static func midpoint(_ a: ArraySlice<UInt8>, _ b: ArraySlice<UInt8>?) -> [UInt8] {
        if let b {
            var n = 0
            while n < b.count, (n < a.count ? a[a.startIndex + n] : zero) == b[b.startIndex + n] { n += 1 }
            if n > 0 { return Array(b.prefix(n)) + midpoint(a.dropFirst(n), b.dropFirst(n)) }
        }
        let da = a.first.flatMap(value) ?? 0
        let db = b.map { value($0.first!)! } ?? digits.count
        if db - da > 1 { return [digits[(da + db + 1) / 2]] }
        if let b, b.count > 1 { return [b.first!] }
        return [digits[da]] + midpoint(a.dropFirst(), nil)
    }

    static func increment(_ x: [UInt8]) -> [UInt8]? {
        var digs = Array(x.dropFirst())
        for i in digs.indices.reversed() {
            let d = value(digs[i])! + 1
            if d < digits.count { digs[i] = digits[d]; return [x[0]] + digs }
            digs[i] = zero
        }
        if x[0] == UInt8(ascii: "Z") { return Array("a0".utf8) }
        if x[0] == largest { return nil }
        let h = x[0] + 1
        if h > UInt8(ascii: "a") { digs.append(zero) } else { digs.removeLast() }
        return [h] + digs
    }

    static func decrement(_ x: [UInt8]) -> [UInt8]? {
        var digs = Array(x.dropFirst())
        for i in digs.indices.reversed() {
            let d = value(digs[i])! - 1
            if d >= 0 { digs[i] = digits[d]; return [x[0]] + digs }
            digs[i] = largest
        }
        if x[0] == UInt8(ascii: "a") { return Array("Zz".utf8) }
        if x[0] == UInt8(ascii: "A") { return nil }
        let h = x[0] - 1
        if h < UInt8(ascii: "Z") { digs.append(largest) } else { digs.removeLast() }
        return [h] + digs
    }

    /// The key between two valid keys (or list ends), without jitter.
    static func between(_ a: [UInt8]?, _ b: [UInt8]?) throws -> [UInt8] {
        guard let a else {
            guard let b else { return Array("a0".utf8) }
            let ib = try integerPart(b)
            if ib == smallestInteger { return ib + midpoint([], b[ib.count...]) }
            if ib.count < b.count { return ib }
            guard let res = decrement(ib) else { throw SyncbaseError.invalidArgument("no fractional key fits before the smallest key") }
            return res
        }
        let ia = try integerPart(a)
        let fa = a[ia.count...]
        guard let b else { return increment(ia) ?? ia + midpoint(fa, nil) }
        let ib = try integerPart(b)
        if ia == ib { return ia + midpoint(fa, b[ib.count...]) }
        guard let i = increment(ia) else { throw SyncbaseError.invalidArgument("no fractional key fits after the largest key") }
        return i.lexicographicallyPrecedes(b) ? i : ia + midpoint(fa, nil)
    }

    /// `n` evenly spaced keys between `a` and `b`, in order, without jitter.
    static func keysBetween(_ a: [UInt8]?, _ b: [UInt8]?, _ n: Int) throws -> [[UInt8]] {
        if n <= 0 { return [] }
        if n == 1 { return [try between(a, b)] }
        if b == nil {
            var out = [try between(a, nil)]
            while out.count < n { out.append(try between(out.last!, nil)) }
            return out
        }
        if a == nil {
            var out = [try between(nil, b)]
            while out.count < n { out.append(try between(nil, out.last!)) }
            return out.reversed()
        }
        let mid = n / 2
        let c = try between(a, b)
        return try keysBetween(a, c, mid) + [c] + keysBetween(c, b, n - mid - 1)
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
