import Foundation
import SwiftUI
import Syncbase

// MARK: - Syncbase Models (matching examples/docs/syncbase.lock.json)

struct Space: SyncbaseModel, Hashable {
    static let modelName = "Space"
    let id: String
    var name: String
    var slug: String
    var icon: String
    var description: String
    var syncGroup: String
    var visibility: String
    var sortKey: String
}

struct DocPage: SyncbaseModel, Hashable {
    static let modelName = "DocPage"
    let id: String
    var spaceId: String
    var parentId: String
    var syncGroup: String
    var title: String
    var summary: String
    var bodyText: String
    var icon: String
    var status: String
    var revision: Double
    var publishedBy: String
    var publishedAt: Double
    var createdBy: String
    var updatedBy: String
    var updatedAt: Double
    var sortKey: String
}

struct DocComment: SyncbaseModel, Hashable {
    static let modelName = "DocComment"
    let id: String
    var pageId: String
    var syncGroup: String
    var authorId: String
    var body: String
    var resolved: Bool
    var resolvedBy: String
    var createdAt: Double
}

// MARK: - Access & Personas (matching examples/docs/src/shared/access.ts)

enum SpaceGroups {
    static let handbook = "space:handbook"
    static let eng = "space:eng"
    static let exec = "space:exec"
    static let all = [handbook, eng, exec]
}

struct Person: Identifiable, Hashable {
    let handle: String
    let name: String
    let role: String
    let access: String
    let colorHex: String
    let groups: [String]
    let persona: Bool

    var id: String { handle }
    var firstName: String { name.split(separator: " ").first.map(String.init) ?? name }
    var initials: String {
        let parts = name.split(separator: " ")
        return parts.prefix(2).compactMap(\.first).map(String.init).joined().uppercased()
    }
    var color: Color { Color(hex: colorHex) }
    var nsColor: NSColor { NSColor(hex: colorHex) }
}

let allPeople: [Person] = [
    Person(handle: "alice", name: "Alice Okafor", role: "Admin", access: "All spaces", colorHex: "#5e6ad2", groups: SpaceGroups.all, persona: true),
    Person(handle: "bob", name: "Bob Lindqvist", role: "Engineering", access: "Handbook + Engineering", colorHex: "#2f9e66", groups: [SpaceGroups.handbook, SpaceGroups.eng], persona: true),
    Person(handle: "carol", name: "Carol Mendes", role: "Guest", access: "Handbook only", colorHex: "#d9822b", groups: [SpaceGroups.handbook], persona: true),
    Person(handle: "dmitri", name: "Dmitri Vale", role: "Engineering", access: "", colorHex: "#26b5ce", groups: [], persona: false),
    Person(handle: "priya", name: "Priya Raman", role: "People Ops", access: "", colorHex: "#e5484d", groups: [], persona: false),
    Person(handle: "assistant", name: "Writing Assistant", role: "AI", access: "", colorHex: "#8b5cf6", groups: [], persona: false),
]

let personas: [Person] = allPeople.filter(\.persona)
let defaultUser = "alice"

func personOf(_ handle: String) -> Person {
    if let found = allPeople.first(where: { $0.handle == handle }) { return found }
    let label = handle.isEmpty ? "Someone" : handle.prefix(1).uppercased() + handle.dropFirst()
    return Person(handle: handle, name: label, role: "Guest", access: "Handbook only", colorHex: "#8a8f98", groups: [SpaceGroups.handbook], persona: false)
}

func canEditPages(_ handle: String) -> Bool {
    personOf(handle).role != "Guest"
}

func docsGroupsFor(_ userId: String) -> [String] {
    if let p = allPeople.first(where: { $0.handle == userId && $0.persona }) {
        return p.groups
    }
    return [SpaceGroups.handbook]
}

// MARK: - Rich-text Markdown helpers (matching examples/docs/src/shared/rich-text.ts)

enum RichTextMarkdown {
    static let bodyFragment = "body"

    /// Parse the Docs markdown subset (`#` headings, `-`/`1.` lists, `>` quotes, `**bold**`, `` `code` ``)
    /// into Tiptap-compatible `YrsXmlNode` blocks.
    static func parseNodes(_ markdown: String) -> [YrsXmlNode] {
        var blocks: [YrsXmlNode] = []
        var listKind: String?
        var listItems: [YrsXmlNode] = []

        func closeList() {
            if let kind = listKind, !listItems.isEmpty {
                blocks.append(kind == "orderedList" ? .orderedList(listItems) : .bulletList(listItems))
            }
            listKind = nil
            listItems = []
        }

        for line in markdown.split(separator: "\n", omittingEmptySubsequences: false).map(String.init) {
            if let match = firstMatch(#"^\d+\. (.*)$"#, in: line) {
                if listKind != "orderedList" { closeList() }
                listKind = "orderedList"
                listItems.append(.listItem([.paragraph(parseInline(match[1]))]))
                continue
            }
            if let match = firstMatch(#"^- (.*)$"#, in: line) {
                if listKind != "bulletList" { closeList() }
                listKind = "bulletList"
                listItems.append(.listItem([.paragraph(parseInline(match[1]))]))
                continue
            }
            closeList()
            if let match = firstMatch(#"^(#{1,3}) (.*)$"#, in: line) {
                blocks.append(.heading(level: match[1].count, parseInline(match[2])))
            } else if let match = firstMatch(#"^> (.*)$"#, in: line) {
                blocks.append(.blockquote([.paragraph(parseInline(match[1]))]))
            } else if !line.trimmingCharacters(in: .whitespaces).isEmpty {
                blocks.append(.paragraph(parseInline(line)))
            }
        }
        closeList()
        return blocks
    }

    static func parseInline(_ source: String) -> [YrsXmlDelta] {
        guard !source.isEmpty else { return [] }
        guard let regex = try? NSRegularExpression(pattern: #"\*\*[^*]+\*\*|`[^`]+`"#) else {
            return [YrsXmlDelta(insert: source)]
        }
        let ns = source as NSString
        let matches = regex.matches(in: source, range: NSRange(location: 0, length: ns.length))
        var deltas: [YrsXmlDelta] = []
        var cursor = 0
        for m in matches {
            if m.range.location > cursor {
                let plain = ns.substring(with: NSRange(location: cursor, length: m.range.location - cursor))
                if !plain.isEmpty { deltas.append(YrsXmlDelta(insert: plain)) }
            }
            let part = ns.substring(with: m.range)
            if part.count > 4, part.hasPrefix("**"), part.hasSuffix("**") {
                deltas.append(YrsXmlDelta(insert: String(part.dropFirst(2).dropLast(2)), attrs: ["bold": [:]]))
            } else if part.count > 2, part.hasPrefix("`"), part.hasSuffix("`") {
                deltas.append(YrsXmlDelta(insert: String(part.dropFirst().dropLast()), attrs: ["code": [:]]))
            } else {
                deltas.append(YrsXmlDelta(insert: part))
            }
            cursor = m.range.location + m.range.length
        }
        if cursor < ns.length {
            let tail = ns.substring(from: cursor)
            if !tail.isEmpty { deltas.append(YrsXmlDelta(insert: tail)) }
        }
        return deltas
    }

    static func plainText(from markdown: String) -> String {
        markdown
            .split(separator: "\n", omittingEmptySubsequences: false)
            .map { line in
                var s = String(line)
                s = replace(#"^(#{1,3} |\d+\. |- |> )"#, in: s, with: "")
                s = replace(#"\*\*([^*]+)\*\*"#, in: s, with: "$1")
                s = replace(#"`([^`]+)`"#, in: s, with: "$1")
                return s.trimmingCharacters(in: .whitespaces)
            }
            .filter { !$0.isEmpty }
            .joined(separator: "\n")
    }

    static func headings(in nodes: [YrsXmlNode]) -> [String] {
        nodes.compactMap { node in
            guard node.tag == "heading" else { return nil }
            let text = node.plainText.trimmingCharacters(in: .whitespacesAndNewlines)
            return text.isEmpty ? nil : text
        }
    }

    @MainActor
    static func encodeUpdate(markdown: String) throws -> Data {
        let doc = try YrsXmlFragmentDocument(fieldName: bodyFragment)
        let nodes = parseNodes(markdown)
        if !nodes.isEmpty {
            _ = try doc.insertNodes(nodes, at: 0)
        }
        return doc.encodeStateAsUpdate()
    }

    private static func firstMatch(_ pattern: String, in text: String) -> [String]? {
        guard let regex = try? NSRegularExpression(pattern: pattern),
              let match = regex.firstMatch(in: text, range: NSRange(location: 0, length: (text as NSString).length))
        else { return nil }
        let ns = text as NSString
        return (0 ..< match.numberOfRanges).map { i in
            let r = match.range(at: i)
            return r.location == NSNotFound ? "" : ns.substring(with: r)
        }
    }

    private static func replace(_ pattern: String, in text: String, with template: String) -> String {
        guard let regex = try? NSRegularExpression(pattern: pattern) else { return text }
        let ns = text as NSString
        return regex.stringByReplacingMatches(in: text, range: NSRange(location: 0, length: ns.length), withTemplate: template)
    }
}

// MARK: - Scripted Writing Assistant (matching examples/docs/src/shared/assistant.ts)

enum AssistantAction: String, CaseIterable, Identifiable {
    case tighten
    case publish
    case followup

    var id: String { rawValue }

    var label: String {
        switch self {
        case .tighten: "Tighten summary & polish metadata"
        case .publish: "Prepare for publication"
        case .followup: "Draft follow-up subpage"
        }
    }

    var description: String {
        switch self {
        case .tighten: "Cut filler from the summary and suggest tags."
        case .publish: "Resolve open comments and publish a new revision."
        case .followup: "Turn the page's sections into a checklist page."
        }
    }

    var systemImage: String {
        switch self {
        case .tighten: "sparkles"
        case .publish: "checkmark.seal"
        case .followup: "doc.badge.plus"
        }
    }
}

enum ProposalChange: Identifiable {
    case field(label: String, before: String, after: String)
    case tags(label: String, added: [String])
    case comments(label: String, count: Int)
    case page(label: String, title: String, outline: [String])

    var id: String {
        switch self {
        case let .field(l, _, a): "field:\(l):\(a)"
        case let .tags(l, a): "tags:\(l):\(a.joined(separator: ","))"
        case let .comments(l, c): "comments:\(l):\(c)"
        case let .page(l, t, _): "page:\(l):\(t)"
        }
    }
}

enum ProposalOp {
    case write([String: Any])
    case command(name: String, model: String, id: String, payload: SyncbaseValue)
}

struct AssistantProposal {
    let action: AssistantAction
    let title: String
    let changes: [ProposalChange]
    let ops: [ProposalOp]
    let newPageId: String?

    var addedTags: [String] {
        changes.flatMap {
            if case let .tags(_, added) = $0 { return added } else { return [] }
        }
    }
}

enum WritingAssistant {
    private static let fillerRules: [(String, String)] = [
        (#"\b(basically|really|pretty much|actually|very|just|simply|quite|literally)\s+"#, ""),
        (#"^this (page|doc|document) (is|gives you|provides) (an? )?"#, ""),
        (#"\bin order to\b"#, "to"),
        (#"\b(that )?you will (actually )?need\b"#, "you need"),
        (#"\bdetailed overview of\s+"#, ""),
        (#"\b(during|in) your first week at the company\b"#, "in your first week"),
        (#"\s+at the company\b"#, ""),
        (#"\s{2,}"#, " "),
    ]

    private static let topicRules: [(String, String)] = [
        (#"\b(first week|onboarding|buddy|day one)\b"#, "onboarding"),
        (#"\b(day one|first week|new hires?)\b"#, "new-hires"),
        (#"\b(incident|on-call|sev ?\d|rollback)\b"#, "incidents"),
        (#"\b(rfc|proposal|design)\b"#, "rfc"),
        (#"\b(crdt|yjs|sync|replica)\b"#, "sync"),
        (#"\b(policy|expenses?|travel)\b"#, "policy"),
        (#"\b(strategy|bets|board)\b"#, "strategy"),
        (#"\b(writing|docs?)\b"#, "writing"),
        (#"\b(checklist|steps)\b"#, "checklist"),
    ]

    static func tightenSummary(_ summary: String) -> String {
        var out = summary.trimmingCharacters(in: .whitespacesAndNewlines)
        for (pattern, replacement) in fillerRules {
            if let regex = try? NSRegularExpression(pattern: pattern, options: [.caseInsensitive]) {
                let ns = out as NSString
                out = regex.stringByReplacingMatches(in: out, range: NSRange(location: 0, length: ns.length), withTemplate: replacement)
            }
        }
        out = out.trimmingCharacters(in: .whitespacesAndNewlines)
        guard !out.isEmpty else { return out }
        out = out.prefix(1).uppercased() + out.dropFirst()
        if let last = out.last, ".!?".contains(last) { return out }
        return "\(out)."
    }

    static func suggestTags(title: String, summary: String, bodyText: String, existingTags: [String]) -> [String] {
        let text = "\(title)\n\(summary)\n\(bodyText)"
        let ns = text as NSString
        var out: [String] = []
        for (pattern, tag) in topicRules {
            guard out.count < 2, !existingTags.contains(tag), !out.contains(tag) else { continue }
            if let regex = try? NSRegularExpression(pattern: pattern, options: [.caseInsensitive]),
               regex.firstMatch(in: text, range: NSRange(location: 0, length: ns.length)) != nil
            {
                out.append(tag)
            }
        }
        return out
    }

    private static func firstSentence(_ text: String) -> String {
        let line = text.split(separator: "\n").map(String.init).first { $0.split(separator: " ").count > 4 } ?? ""
        let ns = line as NSString
        var sentence = line
        if let regex = try? NSRegularExpression(pattern: #"^(.*?[.!?])(\s|$)"#),
           let m = regex.firstMatch(in: line, range: NSRange(location: 0, length: ns.length))
        {
            sentence = ns.substring(with: m.range(at: 1))
        }
        return sentence.count > 160 ? String(sentence.prefix(157)).trimmingCharacters(in: .whitespaces) + "…" : sentence
    }

    private static func encodedTagsAdd(_ tags: [String], at ts: Double) throws -> Data {
        var set = LwwSet()
        for (i, tag) in tags.enumerated() {
            set = set.adding(tag, ts: ts + Double(i))
        }
        return try set.encoded()
    }

    @MainActor
    static func propose(
        action: AssistantAction,
        page: DocPage,
        bodyText: String,
        headings: [String],
        existingTags: [String],
        openCommentIds: [String],
        by: String,
        at: Double,
        newPageId: String,
        newPageSortKey: String
    ) throws -> AssistantProposal {
        let groups = [page.syncGroup]
        var changes: [ProposalChange] = []
        var ops: [ProposalOp] = []

        switch action {
        case .tighten:
            let nextSummary = page.summary.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty
                ? firstSentence(bodyText)
                : tightenSummary(page.summary)
            if !nextSummary.isEmpty, nextSummary != page.summary {
                changes.append(.field(label: "Summary", before: page.summary, after: nextSummary))
                ops.append(.write([
                    "op": "patch", "model": "DocPage", "id": page.id, "syncGroups": groups,
                    "fields": ["summary": nextSummary, "updatedBy": by, "updatedAt": at],
                ]))
            }
            let suggested = suggestTags(title: page.title, summary: page.summary, bodyText: bodyText, existingTags: existingTags)
            if !suggested.isEmpty {
                changes.append(.tags(label: "Tags", added: suggested))
                let bytes = try encodedTagsAdd(suggested, at: at)
                ops.append(.write([
                    "op": "crdtUpdate", "model": "DocPage", "id": page.id, "field": "tags",
                    "update": ["$bytes": [UInt8](bytes)], "syncGroups": groups,
                ]))
            }
            return AssistantProposal(action: action, title: "Tightened summary and metadata", changes: changes, ops: ops, newPageId: nil)

        case .publish:
            if page.summary.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty {
                let nextSummary = firstSentence(bodyText)
                if !nextSummary.isEmpty {
                    changes.append(.field(label: "Summary", before: "", after: nextSummary))
                    ops.append(.write([
                        "op": "patch", "model": "DocPage", "id": page.id, "syncGroups": groups,
                        "fields": ["summary": nextSummary],
                    ]))
                }
            }
            if !openCommentIds.isEmpty {
                changes.append(.comments(label: "Comments", count: openCommentIds.count))
                for commentId in openCommentIds {
                    ops.append(.command(name: "toggleCommentResolved", model: "DocComment", id: commentId, payload: ["by": .string(by)]))
                }
            }
            if !existingTags.contains("reviewed") {
                changes.append(.tags(label: "Tags", added: ["reviewed"]))
                let bytes = try encodedTagsAdd(["reviewed"], at: at)
                ops.append(.write([
                    "op": "crdtUpdate", "model": "DocPage", "id": page.id, "field": "tags",
                    "update": ["$bytes": [UInt8](bytes)], "syncGroups": groups,
                ]))
            }
            changes.append(.field(label: "Status", before: page.status, after: "published · rev \(Int(page.revision) + 1)"))
            ops.append(.command(name: "publishPage", model: "DocPage", id: page.id, payload: ["by": .string(by), "at": .double(at)]))
            return AssistantProposal(action: action, title: "Ready to publish", changes: changes, ops: ops, newPageId: nil)

        case .followup:
            let sections = headings.isEmpty ? ["Next steps"] : headings
            let questions = bodyText.split(separator: "\n").map(String.init).filter { $0.trimmingCharacters(in: .whitespaces).hasSuffix("?") }
            var lines = ["## Next steps"]
            lines += sections.map { "- Follow up on **\($0)**: owner and date to confirm" }
            if !questions.isEmpty {
                lines.append("## Open questions")
                lines += questions.map { "- \($0)" }
            }
            lines.append("## Decisions")
            lines.append("Record decisions here as they are made, and link back to **\(page.title)**.")
            let markdown = lines.joined(separator: "\n")

            let title = "\(page.title): follow-ups"
            let outline = Array((sections.map { "Follow up on \($0)" } + questions).prefix(6))
            changes.append(.page(label: "New subpage", title: title, outline: outline))
            ops.append(.write([
                "op": "put", "model": "DocPage", "id": newPageId, "syncGroups": groups,
                "fields": [
                    "spaceId": page.spaceId,
                    "parentId": page.id,
                    "syncGroup": page.syncGroup,
                    "title": title,
                    "summary": "Next steps and open questions from \(page.title).",
                    "bodyText": RichTextMarkdown.plainText(from: markdown),
                    "icon": "🧭",
                    "status": "draft",
                    "revision": 0,
                    "publishedBy": "",
                    "publishedAt": 0,
                    "createdBy": "assistant",
                    "updatedBy": by,
                    "updatedAt": at,
                    "sortKey": newPageSortKey,
                ] as [String: Any],
            ]))
            let bodyBytes = try RichTextMarkdown.encodeUpdate(markdown: markdown)
            ops.append(.write([
                "op": "crdtUpdate", "model": "DocPage", "id": newPageId, "field": "body",
                "update": ["$bytes": [UInt8](bodyBytes)], "syncGroups": groups,
            ]))
            let tagBytes = try encodedTagsAdd(["follow-up"], at: at)
            ops.append(.write([
                "op": "crdtUpdate", "model": "DocPage", "id": newPageId, "field": "tags",
                "update": ["$bytes": [UInt8](tagBytes)], "syncGroups": groups,
            ]))
            return AssistantProposal(action: action, title: "Drafted a follow-up page", changes: changes, ops: ops, newPageId: newPageId)
        }
    }
}
