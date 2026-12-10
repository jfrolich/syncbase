import Foundation
import Syncbase

/// The Linear example's models (`examples/linear/src/shared/models.ts`), as the Mac app reads them.
/// Rows decode from the replica's fields; a field a row lacks takes the model's default.

enum IssueStatus: String, CaseIterable, Identifiable, Codable {
    case inProgress = "in_progress"
    case inReview = "in_review"
    case todo
    case backlog
    case done
    case canceled
    case triage

    var id: String { rawValue }

    /// The statuses the list and the board show, in their order (as on the web).
    static let shown: [IssueStatus] = [.inProgress, .inReview, .todo, .backlog, .done]

    var label: String {
        switch self {
        case .inProgress: "In Progress"
        case .inReview: "In Review"
        case .todo: "Todo"
        case .backlog: "Backlog"
        case .done: "Done"
        case .canceled: "Canceled"
        case .triage: "Triage"
        }
    }
}

enum IssuePriority: Int, CaseIterable, Identifiable {
    case none = 0, urgent, high, medium, low

    var id: Int { rawValue }

    var label: String {
        switch self {
        case .none: "No priority"
        case .urgent: "Urgent"
        case .high: "High"
        case .medium: "Medium"
        case .low: "Low"
        }
    }
}

struct Issue: SyncbaseModel, Hashable {
    static let modelName = "Issue"
    let id: String
    var identifier: String
    var title: String
    var status: IssueStatus
    var priority: IssuePriority
    var estimate: Double
    var sortOrder: Double
    var labels: [String]
    var teamId: String
    var assigneeId: String
    var cycleId: String
    var projectId: String

    private enum CodingKeys: String, CodingKey, CaseIterable {
        case id, identifier, title, status, priority, estimate, sortOrder, labels, teamId, assigneeId, cycleId, projectId
    }

    /// The fields lists read: not the description, a CRDT document per issue.
    static let fields = CodingKeys.allCases.map(\.rawValue).filter { $0 != "id" }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        id = try c.decode(String.self, forKey: .id)
        identifier = try c.decodeIfPresent(String.self, forKey: .identifier) ?? ""
        title = try c.decodeIfPresent(String.self, forKey: .title) ?? ""
        status = (try? c.decodeIfPresent(IssueStatus.self, forKey: .status)) ?? .todo
        priority = IssuePriority(rawValue: Int((try? c.decodeIfPresent(Double.self, forKey: .priority)) ?? 0)) ?? .none
        estimate = (try? c.decodeIfPresent(Double.self, forKey: .estimate)) ?? 0
        sortOrder = (try? c.decodeIfPresent(Double.self, forKey: .sortOrder)) ?? 1000
        labels = (try? c.decodeIfPresent([String].self, forKey: .labels)) ?? []
        teamId = try c.decodeIfPresent(String.self, forKey: .teamId) ?? ""
        assigneeId = try c.decodeIfPresent(String.self, forKey: .assigneeId) ?? ""
        cycleId = try c.decodeIfPresent(String.self, forKey: .cycleId) ?? ""
        projectId = try c.decodeIfPresent(String.self, forKey: .projectId) ?? ""
    }
}

struct Team: SyncbaseModel, Hashable {
    static let modelName = "Team"
    let id: String
    var name: String
    var key: String
    var color: String

    private enum CodingKeys: String, CodingKey { case id, name, key, color }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        id = try c.decode(String.self, forKey: .id)
        name = try c.decodeIfPresent(String.self, forKey: .name) ?? id
        key = try c.decodeIfPresent(String.self, forKey: .key) ?? ""
        color = try c.decodeIfPresent(String.self, forKey: .color) ?? "#5e6ad2"
    }
}

struct User: SyncbaseModel, Hashable {
    static let modelName = "User"
    let id: String
    var name: String
    var handle: String
    var color: String

    private enum CodingKeys: String, CodingKey { case id, name, handle, color }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        id = try c.decode(String.self, forKey: .id)
        name = try c.decodeIfPresent(String.self, forKey: .name) ?? id
        handle = try c.decodeIfPresent(String.self, forKey: .handle) ?? ""
        color = try c.decodeIfPresent(String.self, forKey: .color) ?? "#6366f1"
    }
}

struct Cycle: SyncbaseModel, Hashable {
    static let modelName = "Cycle"
    let id: String
    var name: String
    var teamId: String
    var rangeLabel: String
    var active: Bool

    private enum CodingKeys: String, CodingKey { case id, name, teamId, rangeLabel, active }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        id = try c.decode(String.self, forKey: .id)
        name = try c.decodeIfPresent(String.self, forKey: .name) ?? id
        teamId = try c.decodeIfPresent(String.self, forKey: .teamId) ?? ""
        rangeLabel = try c.decodeIfPresent(String.self, forKey: .rangeLabel) ?? ""
        active = (try? c.decodeIfPresent(Bool.self, forKey: .active)) ?? false
    }
}

struct Project: SyncbaseModel, Hashable {
    static let modelName = "Project"
    let id: String
    var name: String
    var status: String
    var color: String
    var targetDate: String

    private enum CodingKeys: String, CodingKey { case id, name, status, color, targetDate }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        id = try c.decode(String.self, forKey: .id)
        name = try c.decodeIfPresent(String.self, forKey: .name) ?? id
        status = try c.decodeIfPresent(String.self, forKey: .status) ?? ""
        color = try c.decodeIfPresent(String.self, forKey: .color) ?? "#26b5ce"
        targetDate = try c.decodeIfPresent(String.self, forKey: .targetDate) ?? ""
    }
}

struct Comment: SyncbaseModel, Hashable {
    static let modelName = "Comment"
    let id: String
    var issueId: String
    var authorId: String
    var body: String
    var createdAt: Double

    private enum CodingKeys: String, CodingKey { case id, issueId, authorId, body, createdAt }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        id = try c.decode(String.self, forKey: .id)
        issueId = try c.decodeIfPresent(String.self, forKey: .issueId) ?? ""
        authorId = try c.decodeIfPresent(String.self, forKey: .authorId) ?? ""
        body = try c.decodeIfPresent(String.self, forKey: .body) ?? ""
        createdAt = (try? c.decodeIfPresent(Double.self, forKey: .createdAt)) ?? 0
    }
}

/// What the main pane shows: a team's issues (all, active or backlog), a cycle's or a project's.
enum Scope: Hashable {
    case team(String, TeamFilter)
    case cycle(String)
    case project(String)

    enum TeamFilter: String, Hashable { case all, active, backlog }

    var statuses: [IssueStatus] {
        switch self {
        case .team(_, .active): [.inProgress, .inReview, .todo]
        case .team(_, .backlog): [.backlog]
        default: IssueStatus.shown
        }
    }

    /// The query of this scope's issues in one status, in manual order.
    func query(status: IssueStatus, search: String) -> SyncbaseQuery {
        var q = SyncbaseQuery(Issue.self)
        switch self {
        case let .team(id, _): q = q.where("teamId", .string(id))
        case let .cycle(id): q = q.where("cycleId", .string(id))
        case let .project(id): q = q.where("projectId", .string(id))
        }
        q = q.where("status", .string(status.rawValue))
        if let filter = searchFilter(search) { q = q.filter(filter) }
        return q.orderBy("sortOrder").select(Issue.fields)
    }
}

/// The web's search filter: words of the title (the last one a prefix), or the start of an
/// identifier when the text is shaped like one (`spark-12`).
func searchFilter(_ search: String) -> SyncbaseFilter? {
    let q = search.trimmingCharacters(in: .whitespaces)
    guard !q.isEmpty else { return nil }
    let title = SyncbaseFilter.text("title", q, prefix: true)
    guard q.range(of: #"^[A-Za-z]+-\d*$"#, options: .regularExpression) != nil else { return title }
    return .or([title, .prefix("identifier", q.uppercased())])
}
