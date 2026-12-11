import Foundation
import Observation
import SyncbaseFFI

/// One formatted text run inside a `Y.XmlText` node (Tiptap / ProseMirror marks).
public struct YrsXmlDelta: Hashable, Sendable {
    public var insert: String
    /// Mark map as Tiptap / y-prosemirror stores it (e.g. `["bold": [:]]`, `["code": [:]]`).
    public var attrs: [String: SyncbaseValue]

    public init(insert: String, attrs: [String: SyncbaseValue] = [:]) {
        self.insert = insert
        self.attrs = attrs
    }

    public var isBold: Bool { attrs["bold"] != nil && attrs["bold"] != .null }
    public var isItalic: Bool { attrs["italic"] != nil && attrs["italic"] != .null }
    public var isCode: Bool { attrs["code"] != nil && attrs["code"] != .null }
    public var isStrike: Bool { attrs["strike"] != nil && attrs["strike"] != .null }

    init(json: [String: Any]) {
        insert = json["insert"] as? String ?? ""
        if let raw = json["attrs"] as? [String: Any] {
            attrs = raw.mapValues(SyncbaseValue.init(json:))
        } else {
            attrs = [:]
        }
    }

    var jsonObject: [String: Any] {
        if attrs.isEmpty {
            return ["insert": insert]
        }
        return ["insert": insert, "attrs": attrs.mapValues(\.jsonObject)]
    }
}

/// A node inside a Yjs `XmlFragment`: either a nested `XmlElement` or an `XmlText`.
public indirect enum YrsXmlNode: Hashable, Sendable {
    case element(tag: String, attrs: [String: SyncbaseValue], children: [YrsXmlNode])
    case text(deltas: [YrsXmlDelta])

    public var plainText: String {
        switch self {
        case let .text(deltas):
            deltas.map(\.insert).joined()
        case let .element(_, _, children):
            children.map(\.plainText).joined()
        }
    }

    public var tag: String? {
        if case let .element(tag, _, _) = self { tag } else { nil }
    }

    public var attrs: [String: SyncbaseValue] {
        if case let .element(_, attrs, _) = self { attrs } else { [:] }
    }

    public var children: [YrsXmlNode] {
        if case let .element(_, _, children) = self { children } else { [] }
    }

    public var deltas: [YrsXmlDelta] {
        if case let .text(deltas) = self { deltas } else { [] }
    }

    public static func paragraph(_ deltas: [YrsXmlDelta] = []) -> YrsXmlNode {
        .element(tag: "paragraph", attrs: [:], children: deltas.isEmpty ? [.text(deltas: [])] : [.text(deltas: deltas)])
    }

    public static func heading(level: Int, _ deltas: [YrsXmlDelta] = []) -> YrsXmlNode {
        .element(tag: "heading", attrs: ["level": .int(Int64(level))], children: deltas.isEmpty ? [.text(deltas: [])] : [.text(deltas: deltas)])
    }

    public static func listItem(_ children: [YrsXmlNode]) -> YrsXmlNode {
        .element(tag: "listItem", attrs: [:], children: children)
    }

    public static func bulletList(_ items: [YrsXmlNode]) -> YrsXmlNode {
        .element(tag: "bulletList", attrs: [:], children: items)
    }

    public static func orderedList(_ items: [YrsXmlNode]) -> YrsXmlNode {
        .element(tag: "orderedList", attrs: [:], children: items)
    }

    public static func blockquote(_ children: [YrsXmlNode]) -> YrsXmlNode {
        .element(tag: "blockquote", attrs: [:], children: children)
    }

    public static func codeBlock(language: String? = nil, text: String) -> YrsXmlNode {
        let attrs: [String: SyncbaseValue] = language.map { ["language": .string($0)] } ?? [:]
        return .element(tag: "codeBlock", attrs: attrs, children: [.text(deltas: text.isEmpty ? [] : [YrsXmlDelta(insert: text)])])
    }

    init?(json: [String: Any]) {
        switch json["kind"] as? String {
        case "element":
            let tag = json["tag"] as? String ?? ""
            let attrs = (json["attrs"] as? [String: Any] ?? [:]).mapValues(SyncbaseValue.init(json:))
            let children = (json["children"] as? [[String: Any]] ?? []).compactMap(YrsXmlNode.init(json:))
            self = .element(tag: tag, attrs: attrs, children: children)
        case "text":
            let deltas = (json["deltas"] as? [[String: Any]] ?? []).map(YrsXmlDelta.init(json:))
            self = .text(deltas: deltas)
        default:
            return nil
        }
    }

    var jsonObject: [String: Any] {
        switch self {
        case let .element(tag, attrs, children):
            [
                "kind": "element",
                "tag": tag,
                "attrs": attrs.mapValues(\.jsonObject),
                "children": children.map(\.jsonObject),
            ]
        case let .text(deltas):
            [
                "kind": "text",
                "deltas": deltas.map(\.jsonObject),
            ]
        }
    }
}

/// A resolved Yjs relative cursor position inside an `XmlFragment`.
public struct YrsXmlResolvedPosition: Hashable, Sendable {
    /// Child-index path from the fragment root to the target `XmlText` or `XmlElement`.
    public let path: [UInt32]
    /// UTF-16 offset (for `XmlText`) or child index (for `XmlElement`).
    public let index: UInt32
    /// `true` when `path` points to an `XmlText` node.
    public let isText: Bool
}

/// Observable `Y.XmlFragment`-backed rich-text document for SwiftUI views.
/// Wire-compatible with Tiptap / ProseMirror (`Y.XmlFragment`, `Y.XmlElement`,
/// `Y.XmlText`, and Yjs v1 updates + relative cursor positions).
@Observable
@MainActor
public final class YrsXmlFragmentDocument {
    private let doc: YrsDocument
    public let fieldName: String
    public private(set) var nodes: [YrsXmlNode] = []
    public private(set) var plainText: String = ""
    public var onLocalUpdate: ((Data) -> Void)?

    public var clientID: UInt64 { doc.clientId() }

    public init(fieldName: String = "body", initialUpdates: [Data] = []) throws {
        self.fieldName = fieldName
        self.doc = YrsDocument()
        for update in initialUpdates where !update.isEmpty {
            try doc.applyUpdate(update: update)
        }
        try refresh()
    }

    /// Apply a remote v1 update (idempotent, commutative).
    public func applyRemoteUpdate(_ update: Data) throws {
        guard !update.isEmpty else { return }
        try doc.applyUpdate(update: update)
        try refresh()
    }

    /// Apply multiple remote v1 updates in order.
    public func applyRemoteUpdates(_ updates: [Data]) throws {
        var applied = false
        for update in updates where !update.isEmpty {
            try doc.applyUpdate(update: update)
            applied = true
        }
        if applied { try refresh() }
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

    /// Insert one or more nodes at `index` inside `parentPath` (`[]` = fragment root).
    @discardableResult
    public func insertNodes(_ nodes: [YrsXmlNode], parentPath: [UInt32] = [], at index: UInt32) throws -> Data {
        let json = try jsonString(nodes.map(\.jsonObject))
        let update = try doc.xmlInsertNodesJson(field: fieldName, parentPath: parentPath, index: index, nodesJson: json)
        return try finishLocalEdit(update)
    }

    /// Delete `length` children starting at `index` inside `parentPath`.
    @discardableResult
    public func deleteChildren(parentPath: [UInt32] = [], at index: UInt32, length: UInt32 = 1) throws -> Data {
        let update = try doc.xmlDeleteChildren(field: fieldName, parentPath: parentPath, index: index, len: length)
        return try finishLocalEdit(update)
    }

    /// Set or remove (`.null`) a typed attribute on the `XmlElement` at `path`.
    @discardableResult
    public func setElementAttr(path: [UInt32], key: String, value: SyncbaseValue) throws -> Data {
        let update = try doc.xmlSetElementAttr(field: fieldName, path: path, key: key, valueJson: try jsonString(value.jsonObject))
        return try finishLocalEdit(update)
    }

    /// Insert `chunk` at UTF-16 `index` inside the `XmlText` at `path`.
    @discardableResult
    public func insertText(_ chunk: String, path: [UInt32], at index: UInt32, marks: [String: SyncbaseValue]? = nil) throws -> Data {
        let marksJson = try marks.map { try jsonString($0.mapValues(\.jsonObject)) }
        let update = try doc.xmlTextInsert(field: fieldName, path: path, index: index, chunk: chunk, marksJson: marksJson)
        return try finishLocalEdit(update)
    }

    /// Delete `length` UTF-16 code units starting at `index` inside the `XmlText` at `path`.
    @discardableResult
    public func deleteText(path: [UInt32], at index: UInt32, length: UInt32) throws -> Data {
        let update = try doc.xmlTextDelete(field: fieldName, path: path, index: index, len: length)
        return try finishLocalEdit(update)
    }

    /// Apply or remove (`.null`) formatting marks on `[index, index + length)` inside the `XmlText` at `path`.
    @discardableResult
    public func formatText(path: [UInt32], at index: UInt32, length: UInt32, marks: [String: SyncbaseValue]) throws -> Data {
        let marksJson = try jsonString(marks.mapValues(\.jsonObject))
        let update = try doc.xmlTextFormat(field: fieldName, path: path, index: index, len: length, marksJson: marksJson)
        return try finishLocalEdit(update)
    }

    /// Replace all children of the fragment in one transaction.
    @discardableResult
    public func replaceFragment(with newNodes: [YrsXmlNode]) throws -> Data {
        let json = try jsonString(newNodes.map(\.jsonObject))
        let update = try doc.xmlReplaceFragmentJson(field: fieldName, nodesJson: json)
        return try finishLocalEdit(update)
    }

    /// Encode a Yjs relative position (`relativePositionToJSON`) for awareness cursors.
    public func relativePositionJSON(path: [UInt32], index: UInt32, assoc: Int8 = 0) throws -> [String: Any]? {
        guard let raw = try doc.xmlRelativePositionJson(field: fieldName, path: path, index: index, assoc: assoc) else {
            return nil
        }
        return try parseJSON(raw) as? [String: Any]
    }

    /// Resolve a Yjs relative position JSON (`relativePositionToJSON`) into a local path & index.
    public func resolveRelativePositionJSON(_ relPos: [String: Any]) throws -> YrsXmlResolvedPosition? {
        guard let raw = try doc.xmlResolveRelativePositionJson(field: fieldName, relPosJson: try jsonString(relPos)),
              let obj = try parseJSON(raw) as? [String: Any],
              let pathNums = obj["path"] as? [NSNumber],
              let index = (obj["index"] as? NSNumber)?.uint32Value
        else { return nil }
        return YrsXmlResolvedPosition(
            path: pathNums.map(\.uint32Value),
            index: index,
            isText: (obj["isText"] as? Bool) ?? false
        )
    }

    private func finishLocalEdit(_ update: Data) throws -> Data {
        try refresh()
        if !update.isEmpty {
            onLocalUpdate?(update)
        }
        return update
    }

    private func refresh() throws {
        let raw = try doc.getXmlFragmentJson(field: fieldName)
        let arr = try parseJSON(raw) as? [[String: Any]] ?? []
        nodes = arr.compactMap(YrsXmlNode.init(json:))
        plainText = doc.getXmlFragmentPlainText(field: fieldName)
    }
}
