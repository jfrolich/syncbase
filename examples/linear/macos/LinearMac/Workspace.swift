import Foundation
import Observation
import Syncbase
import SwiftUI

/// `TEAM_IDS.eng` in `src/shared/models.ts`: `stableId("eng")`.
let engTeamId = "f7b56b88-7384-5a48-b1f6-5f9ed781979d"

enum Layout: String, CaseIterable, Identifiable {
    case list, board
    var id: String { rawValue }
}

/// Linear commands (`examples/linear/src/shared/models.ts`) ported to Swift so
/// status moves and estimate bumps apply optimistically and compose with concurrent edits.
enum LinearCommands {
    private static func payload(_ ctx: SyncbaseCommandContext, _ key: String) -> SyncbaseValue? {
        if case let .object(o) = ctx.payload { return o[key] } else { return nil }
    }

    static let moveIssueStatus = SyncbaseCommand("moveIssueStatus") { ctx in
        guard let status = payload(ctx, "status")?.stringValue else {
            throw SyncbaseError.command("moveIssueStatus needs status")
        }
        var fields: [String: Any] = ["status": status]
        if let sortKey = payload(ctx, "sortKey")?.stringValue { fields["sortKey"] = sortKey }
        return [["op": "patch", "model": ctx.model, "id": ctx.id, "fields": fields]]
    }

    static let bumpEstimate = SyncbaseCommand("bumpEstimate") { ctx in
        guard let delta = payload(ctx, "delta")?.doubleValue else {
            throw SyncbaseError.command("bumpEstimate needs delta")
        }
        let prev = ctx.current?["estimate"]?.doubleValue ?? 0
        let next = max(0, min(21, prev + delta))
        return [["op": "patch", "model": ctx.model, "id": ctx.id, "fields": ["estimate": next]]]
    }

    static let all = [moveIssueStatus, bumpEstimate]
}

/// The app's state: the Syncbase client of the shared Jira room, the workspace's small models
/// (teams, users, cycles, projects: synced whole), and what the window shows. Issues are a
/// partial model: each view asks the server for its first page and pages in more as it scrolls.
@MainActor
@Observable
final class Workspace {
    /// Redirects to the shared room, as it does in the browser.
    static let appURL = URL(string: "https://examples.syncbase.org/linear/")!
    /// Rows a list group or board column asks for at first, as on the web; it grows by `pageStep`.
    static let firstPage = 60
    static let pageStep = 200

    enum Phase: Equatable {
        case connecting
        case ready
        case failed(String)
    }

    let client: SyncbaseClient
    let roomURL: URL
    /// The user this app writes and shows presence as (the web's `?user=`).
    let handle: String
    var phase: Phase = .connecting

    let teams: SyncbaseLiveQuery<Team>
    let users: SyncbaseLiveQuery<User>
    let cycles: SyncbaseLiveQuery<Cycle>
    let projects: SyncbaseLiveQuery<Project>
    /// How many issues each team has: the server's count (`limit 0` with a total), kept current.
    private(set) var teamSizes: [String: SyncbaseLiveQuery<SyncbaseRow>] = [:]

    var scope: Scope? {
        didSet {
            guard scope != oldValue else { return }
            selectedIssueID = nil
            if let scope { UserDefaults.standard.set(scope.storageKey, forKey: "lastScope") }
            openScope()
        }
    }
    var layout: Layout = Layout(rawValue: UserDefaults.standard.string(forKey: "layout") ?? "") ?? .list {
        didSet { UserDefaults.standard.set(layout.rawValue, forKey: "layout") }
    }
    var search = "" {
        didSet { if search != oldValue { applySearch() } }
    }
    var selectedIssueID: String?
    var showPalette = false
    /// Bumped by Find (⌘F): the window focuses its search field.
    var findRequests = 0
    /// How long the open view's first page took to appear, in milliseconds.
    private(set) var firstPageMs: Int?

    /// Each view shown, kept: going back to one shows it at once while it refreshes.
    private var views: [Scope: IssueViewModel] = [:]
    @ObservationIgnored private var userIndex: [String: User] = [:]
    @ObservationIgnored private var userIndexCount = -1
    @ObservationIgnored private var searchTask: Task<Void, Never>?

    init(client: SyncbaseClient, roomURL: URL, handle: String) {
        self.client = client
        self.roomURL = roomURL
        self.handle = handle
        teams = client.liveQuery(Team.self, SyncbaseQuery(Team.self).orderBy("name"))
        users = client.liveQuery(User.self)
        cycles = client.liveQuery(Cycle.self, SyncbaseQuery(Cycle.self).orderBy("name"))
        projects = client.liveQuery(Project.self, SyncbaseQuery(Project.self).orderBy("name"))
    }

    /// The room everyone shares now; offline, the one opened last, whose replica is on this Mac.
    private static func sharedRoom() async throws -> URL {
        let defaults = UserDefaults.standard
        do {
            let (_, response) = try await URLSession.shared.data(from: appURL)
            guard let url = response.url, url.path.contains("/r/") else { throw URLError(.badServerResponse) }
            defaults.set(url, forKey: "room")
            return url
        } catch {
            guard let last = defaults.url(forKey: "room") else { throw error }
            return last
        }
    }

    /// Open the shared room: its sync groups (one per team), then the client.
    static func open() async throws -> Workspace {
        let defaults = UserDefaults.standard
        let handle = defaults.string(forKey: "user") ?? "marcus"
        let roomURL = try await sharedRoom()
        let groupsKey = "syncGroups:\(roomURL.lastPathComponent)"
        var groups = defaults.stringArray(forKey: groupsKey) ?? []
        if groups.isEmpty {
            let (data, _) = try await URLSession.shared.data(from: roomURL.appendingPathComponent("api/sync-groups"))
            groups = try JSONDecoder().decode([String].self, from: data)
            defaults.set(groups, forKey: groupsKey)
        }
        guard let lockURL = Bundle.main.url(forResource: "syncbase.lock", withExtension: "json") else {
            throw CocoaError(.fileNoSuchFile)
        }
        let client = try SyncbaseClient(
            config: SyncbaseClientConfig(
                baseURL: roomURL,
                lockfile: try Data(contentsOf: lockURL),
                userId: handle,
                syncGroups: groups
            ),
            commands: LinearCommands.all
        )
        return Workspace(client: client, roomURL: roomURL, handle: handle)
    }

    func connect() async {
        phase = .connecting
        let started = Date()
        do {
            try await client.connect()
            log("bootstrap in \(Int(Date().timeIntervalSince(started) * 1000)) ms: \(teams.items.count) teams, \(users.items.count) users")
            phase = .ready
            if scope == nil {
                let saved = UserDefaults.standard.string(forKey: "lastScope").flatMap(Scope.init(storageKey:))
                scope = saved ?? teams.items.first(where: { $0.id == engTeamId }).map { .team($0.id, .all) } ?? teams.items.first.map { .team($0.id, .all) }
            }
        } catch {
            phase = .failed(String(describing: error))
        }
    }

    // MARK: - Reads

    var me: User? { users.items.first { $0.handle == handle } }

    func user(_ id: String) -> User? {
        guard !id.isEmpty else { return nil }
        let all = users.items
        if all.count != userIndexCount {
            userIndex = Dictionary(all.map { ($0.id, $0) }, uniquingKeysWith: { a, _ in a })
            userIndexCount = all.count
        }
        return userIndex[id]
    }

    func team(_ id: String) -> Team? { teams.items.first { $0.id == id } }

    /// Teams, largest first once every count is in (as on the web).
    var sortedTeams: [Team] {
        let all = teams.items
        let sizes = all.map { teamSizes[$0.id]?.total }
        guard !sizes.isEmpty, sizes.allSatisfy({ $0 != nil }) else { return all }
        return all.sorted { (teamSizes[$0.id]?.total ?? 0, $1.name) > (teamSizes[$1.id]?.total ?? 0, $0.name) }
    }

    func teamSize(_ id: String) -> Int? { teamSizes[id]?.total }

    var totalIssues: Int? {
        let sizes = teams.items.map { teamSizes[$0.id]?.total }
        guard !sizes.isEmpty, sizes.allSatisfy({ $0 != nil }) else { return nil }
        return sizes.compactMap { $0 }.reduce(0, +)
    }

    var currentView: IssueViewModel? { scope.flatMap { views[$0] } }

    var selectedIssue: Issue? { selectedIssueID.flatMap { client.get(Issue.self, id: $0) } }

    func title(of scope: Scope) -> String {
        switch scope {
        case let .team(id, filter):
            let name = team(id)?.name ?? id
            switch filter {
            case .all: return name
            case .active: return "\(name) · Active"
            case .backlog: return "\(name) · Backlog"
            }
        case let .cycle(id): return cycles.items.first { $0.id == id }?.name ?? "Cycle"
        case let .project(id): return projects.items.first { $0.id == id }?.name ?? "Project"
        }
    }

    // MARK: - Views

    private func openScope() {
        guard let scope else { return }
        let model: IssueViewModel
        if let cached = views[scope] {
            model = cached
            model.search = search
        } else {
            model = IssueViewModel(client: client, scope: scope, search: search)
            views[scope] = model
        }
        let started = Date()
        firstPageMs = nil
        Task { [weak self] in
            await model.firstPage()
            guard let self, self.scope == scope else { return }
            let ms = Int(Date().timeIntervalSince(started) * 1000)
            self.firstPageMs = ms
            log("first page of \(self.title(of: scope)) in \(ms) ms")
            self.loadTeamSizes()
        }
    }

    /// Ask for every team's count once the first view's rows are in (they would queue ahead of it).
    private func loadTeamSizes() {
        guard teamSizes.isEmpty else { return }
        for t in teams.items {
            teamSizes[t.id] = client.liveQuery(SyncbaseQuery(Issue.self).where("teamId", .string(t.id)).limit(0).withTotal())
        }
    }

    private func applySearch() {
        searchTask?.cancel()
        let text = search
        searchTask = Task { [weak self] in
            // A query per pause in typing, not per keystroke.
            try? await Task.sleep(for: .milliseconds(180))
            guard !Task.isCancelled, let self, let view = self.currentView else { return }
            view.search = text
        }
    }

    // MARK: - Writes

    /// Open an issue in the inspector (`nil` closes it), sliding the inspector in or out.
    func select(_ id: String?) {
        guard id != selectedIssueID else { return }
        withAnimation(Motion.standard) { selectedIssueID = id }
    }

    /// Move an issue to a status; with `sortKey`, to a place among that status's issues (a board drop).
    /// `animated: false` when the caller already moved the card into place.
    func setStatus(_ issue: Issue, _ status: IssueStatus, sortKey: String? = nil, animated: Bool = true) {
        var payload: [String: SyncbaseValue] = ["status": .string(status.rawValue)]
        if let sortKey { payload["sortKey"] = .string(sortKey) }
        write(animated: animated) {
            try self.client.runCommand("moveIssueStatus", model: "Issue", id: issue.id, payload: .object(payload))
        }
    }

    func setPriority(_ issue: Issue, _ priority: IssuePriority) {
        write { try self.client.update("Issue", id: issue.id, fields: ["priority": .int(Int64(priority.rawValue))]) }
    }

    func setAssignee(_ issue: Issue, _ userId: String) {
        write { try self.client.update("Issue", id: issue.id, fields: ["assigneeId": .string(userId)]) }
    }

    func bumpEstimate(_ issue: Issue, delta: Double) {
        guard delta != 0 else { return }
        write {
            try self.client.runCommand("bumpEstimate", model: "Issue", id: issue.id, payload: .object([
                "delta": .double(delta),
            ]))
        }
    }

    func setEstimate(_ issue: Issue, _ estimate: Double) {
        bumpEstimate(issue, delta: min(21, max(0, estimate)) - issue.estimate)
    }

    func setTitle(_ issue: Issue, _ title: String) {
        let trimmed = title.trimmingCharacters(in: .whitespacesAndNewlines)
        guard !trimmed.isEmpty, trimmed != issue.title else { return }
        write { try self.client.update("Issue", id: issue.id, fields: ["title": .string(trimmed)]) }
    }

    func addComment(to issue: Issue, body: String) {
        let text = body.trimmingCharacters(in: .whitespacesAndNewlines)
        guard !text.isEmpty else { return }
        write {
            try self.client.create("Comment", id: UUID().uuidString.lowercased(), fields: [
                "issueId": .string(issue.id),
                "teamId": .string(issue.teamId),
                "authorId": .string(self.me?.id ?? self.handle),
                "body": .string(text),
                "createdAt": .double((Date().timeIntervalSince1970 * 1000).rounded()),
            ])
        }
    }

    /// Apply a write. The replica refreshes every live query synchronously, so animating the write
    /// moves rows between groups, columns and counts with one spring.
    private func write(animated: Bool = true, _ body: () throws -> String) {
        do {
            if animated {
                _ = try withAnimation(Motion.standard) { try body() }
            } else {
                _ = try body()
            }
        } catch { log("write failed: \(error)") }
    }
}

/// One view's issues (a team, cycle or project): a group per status, each its own paged query.
@MainActor
@Observable
final class IssueViewModel {
    let scope: Scope
    let groups: [IssueGroup]
    var search: String {
        didSet {
            guard search != oldValue else { return }
            for g in groups { g.live.query = scope.query(status: g.status, search: search).limit(Workspace.firstPage).withTotal() }
        }
    }

    init(client: SyncbaseClient, scope: Scope, search: String) {
        self.scope = scope
        self.search = search
        groups = scope.statuses.map { status in
            IssueGroup(status: status, live: client.liveQuery(
                Issue.self, scope.query(status: status, search: search).limit(Workspace.firstPage).withTotal()
            ))
        }
    }

    /// Wait until any group has its first page (what the window shows first).
    func firstPage() async {
        while groups.allSatisfy({ $0.live.isLoading }) {
            try? await Task.sleep(for: .milliseconds(10))
        }
    }

    var isLoading: Bool { groups.contains { $0.live.isLoading && $0.live.items.isEmpty } }
    var isEmpty: Bool { groups.allSatisfy { $0.live.items.isEmpty && !$0.live.isLoading } }
}

/// The issues of one status in a view: the first page, then more as the list scrolls to its end.
@MainActor
@Observable
final class IssueGroup: Identifiable {
    let status: IssueStatus
    let live: SyncbaseLiveQuery<Issue>

    nonisolated var id: IssueStatus { status }
    var issues: [Issue] { live.items }
    var total: Int? { live.total }

    init(status: IssueStatus, live: SyncbaseLiveQuery<Issue>) {
        self.status = status
        self.live = live
    }

    /// Page in the next rows (the list calls this as its last rows come into view).
    func loadMore() {
        guard live.hasMore, !live.isLoading else { return }
        let started = Date()
        live.query = live.query.limit((live.query.limit ?? 0) + Workspace.pageStep)
        Task { [live, status] in
            while live.isLoading { try? await Task.sleep(for: .milliseconds(10)) }
            if let error = live.error {
                log("loading more \(status.label) issues failed: \(error)")
            } else {
                log("paged \(status.label) to \(live.items.count) of \(live.total ?? 0) in \(Int(Date().timeIntervalSince(started) * 1000)) ms")
            }
        }
    }
}

extension Scope {
    var storageKey: String {
        switch self {
        case let .team(id, filter): "team/\(id)/\(filter.rawValue)"
        case let .cycle(id): "cycle/\(id)"
        case let .project(id): "project/\(id)"
        }
    }

    init?(storageKey: String) {
        let parts = storageKey.split(separator: "/").map(String.init)
        switch (parts.first, parts.count) {
        case ("team", 3): self = .team(parts[1], TeamFilter(rawValue: parts[2]) ?? .all)
        case ("cycle", 2): self = .cycle(parts[1])
        case ("project", 2): self = .project(parts[1])
        default: return nil
        }
    }
}

func log(_ text: String) {
    FileHandle.standardError.write(Data("[LinearMac] \(text)\n".utf8))
}
