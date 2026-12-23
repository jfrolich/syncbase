import Foundation
import SwiftUI
import BudgetCommands
import Syncbase

// The plan's vocabulary, as `src/shared/plan.ts` and `models.ts` define it for the web app.

/// `WORKBOOK_ID` in `plan.ts`: `stableId("fy2026")`.
let workbookId = "62915d04-96d6-5a27-addf-554a9e6348f9"
let sheetGroup = "sheet:\(workbookId)"

struct Person: Identifiable, Hashable {
    let handle: String
    let name: String
    let color: Color
    var id: String { handle }
    var firstName: String { String(name.split(separator: " ").first ?? Substring(name)) }
    var initials: String { name.split(separator: " ").prefix(2).compactMap(\.first).map(String.init).joined() }
}

let people: [Person] = [
    Person(handle: "jaap", name: "Jaap Frolich", color: Color(hex: 0x5E6AD2)),
    Person(handle: "elena", name: "Elena Rostova", color: Color(hex: 0xE5484D)),
    Person(handle: "marcus", name: "Marcus Chen", color: Color(hex: 0x2F9E66)),
    Person(handle: "priya", name: "Priya Natarajan", color: Color(hex: 0xD9822B)),
]

func person(_ handle: String) -> Person {
    people.first { $0.handle == handle } ?? Person(handle: handle, name: handle.isEmpty ? "Nobody" : handle, color: Color(hex: 0x8A8F98))
}

let departments: [(name: String, short: String, color: Color)] = [
    ("Engineering", "Eng", Color(hex: 0x5E6AD2)),
    ("Design", "Design", Color(hex: 0xD6409F)),
    ("Infrastructure", "Infra", Color(hex: 0x0F9F8F)),
    ("Marketing", "Mktg", Color(hex: 0xE79D13)),
    ("Operations", "Ops", Color(hex: 0x8E4EC6)),
]

func departmentColor(_ name: String) -> Color {
    departments.first { $0.name == name }?.color ?? Color(hex: 0x8A8F98)
}

let categories = ["People", "Cloud", "Tools", "Travel", "Other"]
let statuses = ["planned", "approved", "flagged"]
let quarters = ["q1", "q2", "q3", "q4"]

/// The web app's indigo, a touch lighter in dark mode.
let brand = Theme.dynamic(light: 0x5E6AD2, dark: 0x7D87EF)

/// The symbol of a category in its pop-up menu.
func categorySymbol(_ category: String) -> String {
    switch category {
    case "People": "person.2"
    case "Cloud": "cloud"
    case "Tools": "wrench.and.screwdriver"
    case "Travel": "airplane"
    default: "tray"
    }
}

extension Color {
    init(hex: UInt32) {
        self.init(red: Double((hex >> 16) & 0xFF) / 255, green: Double((hex >> 8) & 0xFF) / 255, blue: Double(hex & 0xFF) / 255)
    }
}

// MARK: - Models

/// One line of the plan (`BudgetRow`): every cell is its own field, so edits of
/// different cells of a line merge.
struct BudgetLine: SyncbaseModel, Hashable {
    static let modelName = "BudgetRow"
    let id: String
    var department = "Engineering"
    var item = ""
    var category = "Other"
    var q1 = 0.0
    var q2 = 0.0
    var q3 = 0.0
    var q4 = 0.0
    var owner = ""
    var status = "planned"
    var notes = ""
    var sortKey = ""

    var total: Double { q1 + q2 + q3 + q4 }

    func quarter(_ q: String) -> Double {
        switch q {
        case "q1": q1
        case "q2": q2
        case "q3": q3
        default: q4
        }
    }

    /// A cell's value as text (enum cells hold their option).
    func text(_ col: Column) -> String {
        switch col {
        case .item: item
        case .department: department
        case .category: category
        case .owner: owner
        case .status: status
        case let .quarter(q): String(quarter(q))
        case .total: String(total)
        }
    }

    func value(_ col: Column) -> CellValue {
        switch col {
        case let .quarter(q): .number(quarter(q))
        case .total: .number(total)
        default: .text(text(col))
        }
    }

    enum CodingKeys: String, CodingKey {
        case id, department, item, category, q1, q2, q3, q4, owner, status, notes, sortKey
    }

    /// Fields a row does not carry take the model's defaults.
    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        id = try c.decode(String.self, forKey: .id)
        department = try c.decodeIfPresent(String.self, forKey: .department) ?? department
        item = try c.decodeIfPresent(String.self, forKey: .item) ?? item
        category = try c.decodeIfPresent(String.self, forKey: .category) ?? category
        q1 = try c.decodeIfPresent(Double.self, forKey: .q1) ?? 0
        q2 = try c.decodeIfPresent(Double.self, forKey: .q2) ?? 0
        q3 = try c.decodeIfPresent(Double.self, forKey: .q3) ?? 0
        q4 = try c.decodeIfPresent(Double.self, forKey: .q4) ?? 0
        owner = try c.decodeIfPresent(String.self, forKey: .owner) ?? owner
        status = try c.decodeIfPresent(String.self, forKey: .status) ?? status
        notes = try c.decodeIfPresent(String.self, forKey: .notes) ?? notes
        sortKey = try c.decodeIfPresent(String.self, forKey: .sortKey) ?? sortKey
    }
}

enum CellValue: Equatable {
    case text(String)
    case number(Double)
}

/// A comment on a line (`RowComment`, a partial model: loaded from the server on demand).
struct LineComment: SyncbaseModel, Hashable {
    static let modelName = "RowComment"
    let id: String
    var rowId: String
    var authorId: String
    var body: String
    var createdAt: Double
}

struct Workbook: SyncbaseModel {
    static let modelName = "Workbook"
    let id: String
    var title: String?
    var currency: String?
    var fiscalYear: Double?
}

// MARK: - Columns

enum Column: Hashable {
    case item, department, category, owner
    case quarter(String)
    case total, status

    static let all: [Column] = [.item, .department, .category, .owner] + quarters.map(Column.quarter) + [.total, .status]

    /// The column key the web app's presence frames use.
    var key: String {
        switch self {
        case .item: "item"
        case .department: "department"
        case .category: "category"
        case .owner: "owner"
        case let .quarter(q): q
        case .total: "total"
        case .status: "status"
        }
    }

    init?(key: String) {
        guard let c = Column.all.first(where: { $0.key == key }) else { return nil }
        self = c
    }

    var label: String {
        switch self {
        case .item: "Line item"
        case .department: "Department"
        case .category: "Category"
        case .owner: "Owner"
        case let .quarter(q): q.uppercased()
        case .total: "FY total"
        case .status: "Status"
        }
    }

    var options: [String]? {
        switch self {
        case .department: departments.map(\.name)
        case .category: categories
        case .owner: people.map(\.handle)
        case .status: statuses
        default: nil
        }
    }

    var isNumeric: Bool {
        switch self {
        case .quarter, .total: true
        default: false
        }
    }

    /// Its width; `compact` when the window is narrow (the inspector is open), with owners as avatars only.
    func width(compact: Bool) -> CGFloat {
        if compact {
            switch self {
            case .item: return 0
            case .department: return 96
            case .category: return 74
            case .owner: return 40
            case .quarter: return 88
            case .total: return 100
            case .status: return 106
            }
        }
        return width
    }

    var width: CGFloat {
        switch self {
        case .item: 0 // takes the rest
        case .department: 128
        case .category: 86
        case .owner: 104
        case .quarter: 92
        case .total: 104
        case .status: 106
        }
    }
}

struct CellRef: Hashable {
    var row: String
    var col: Column
}

// MARK: - Formatting

private let whole: NumberFormatter = {
    let f = NumberFormatter()
    f.numberStyle = .decimal
    f.maximumFractionDigits = 0
    f.locale = Locale(identifier: "en_US")
    return f
}()

/// `480,000`.
func amount(_ n: Double) -> String {
    n < 0 ? "−" + (whole.string(from: NSNumber(value: -n)) ?? "") : whole.string(from: NSNumber(value: n)) ?? ""
}

/// `$480,000`.
func money(_ n: Double) -> String { n < 0 ? "−$" + amount(-n) : "$" + amount(n) }

/// `$3.42M`, `$871.4K`.
func compact(_ n: Double) -> String {
    let a = abs(n)
    let sign = n < 0 ? "−" : ""
    if a >= 1_000_000 { return sign + "$" + String(format: "%.2fM", a / 1_000_000) }
    if a >= 10000 { return sign + "$" + String(format: "%.1fK", a / 1000) }
    return sign + "$" + amount(a)
}

/// `+$42,500`.
func signedMoney(_ n: Double) -> String { (n > 0 ? "+" : n < 0 ? "−" : "±") + "$" + amount(abs(n)) }

func timeAgo(_ ms: Double) -> String {
    let s = max(1, Int((Date().timeIntervalSince1970 * 1000 - ms) / 1000))
    if s < 60 { return "just now" }
    let m = s / 60
    if m < 60 { return "\(m)m ago" }
    let h = m / 60
    if h < 24 { return "\(h)h ago" }
    return "\(h / 24)d ago"
}

/// What typing into a quarter cell means: `48000`, `48k`, `$1.2m` set it;
/// `+5k`, `-2000` add to it; `10%`, `-15%` scale it.
enum AmountEdit: Equatable {
    case set(Double)
    case delta(Double)
    case percent(Double)

    init?(_ raw: String) {
        var s = raw.trimmingCharacters(in: .whitespaces).lowercased()
        s.removeAll { "$, _".contains($0) }
        s = s.replacingOccurrences(of: "−", with: "-").replacingOccurrences(of: "–", with: "-")
        guard let m = s.wholeMatch(of: #/([+-])?(\d*\.?\d+)(k|m|%)?/#) else { return nil }
        let sign = m.1.map(String.init)
        guard var n = Double(m.2) else { return nil }
        let suffix = m.3.map(String.init)
        if suffix == "k" { n *= 1000 } else if suffix == "m" { n *= 1_000_000 }
        if suffix == "%" { self = .percent(sign == "-" ? -n : n); return }
        // `Math.round`, as the web parses: −2.5k → −2,500, −2.5 → −2.
        if let sign { self = .delta(jsRound(sign == "-" ? -n : n)); return }
        self = .set(jsRound(n))
    }
}

// MARK: - What-if scenarios

/// A write the analyst proposes: a command (as the web's scenarios run them) or a field patch.
enum ProposedWrite {
    case command(_ name: String, id: String, payload: SyncbaseValue)
    case patch(id: String, fields: [String: SyncbaseValue])
}

struct Scenario: Identifiable {
    let id: String
    let label: String
    /// The label where room is short (a narrow window).
    let short: String
    let description: String
    let symbol: String
    /// The writes the analyst proposes, staged into a named overlay (never sent until committed).
    let writes: ([BudgetLine]) -> [ProposedWrite]
}

func inferCategory(_ item: String) -> String? {
    let s = item.lowercased()
    func has<Output>(_ r: Regex<Output>) -> Bool { s.contains(r) }
    if has(#/\b(aws|gcp|azure|cloud|compute|cdn|datadog|observability|hosting|database|edge)\b/#) { return "Cloud" }
    if has(#/\b(salar(y|ies)|fte|hire|hiring|contract|contractors?|developers?|engineers?|designers?|headcount)\b/#) { return "People" }
    if has(#/\b(licen[cs]es?|seats?|figma|github|software|tools?|subscriptions?)\b/#) { return "Tools" }
    if has(#/\b(travel|offsite|conferences?|summit|flights?)\b/#) { return "Travel" }
    return nil
}

/// The web app's scenarios (`src/shared/plan.ts`), op for op.
let scenarios: [Scenario] = [
    Scenario(id: "q4-growth", label: "+10% Q4 growth forecast", short: "+10% Q4", description: "Scale every line's Q4 by 10% for the growth case.", symbol: "chart.line.uptrend.xyaxis") { lines in
        lines.map { .command("scaleRow", id: $0.id, payload: ["percent": 10, "quarters": ["q4"]]) }
    },
    Scenario(id: "trim-cloud", label: "Trim Cloud 15%", short: "Trim Cloud", description: "Cut every Cloud line by 15% in all quarters.", symbol: "scissors") { lines in
        lines.filter { $0.category == "Cloud" }.map { .command("scaleRow", id: $0.id, payload: ["percent": -15]) }
    },
    Scenario(id: "categorize", label: "Auto-categorize & approve planned", short: "Auto-categorize", description: "File uncategorized lines by their name, then approve every line still planned.", symbol: "wand.and.stars") { lines in
        lines.flatMap { l -> [ProposedWrite] in
            var out: [ProposedWrite] = []
            if l.category == "Other", let c = inferCategory(l.item) { out.append(.patch(id: l.id, fields: ["category": .string(c)])) }
            if l.status == "planned" { out.append(.command("setRowStatus", id: l.id, payload: ["status": "approved", "from": ["planned"]])) }
            return out
        }
    },
]
