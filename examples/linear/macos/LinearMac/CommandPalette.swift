import Syncbase
import SwiftUI

/// ⌘K: actions, navigation, and issues, filtered as you type; ↑↓ to move, Return to run.
struct CommandPalette: View {
    var workspace: Workspace
    @State private var text = ""
    @State private var highlighted = 0
    @State private var issues: SyncbaseLiveQuery<Issue>?
    @FocusState private var focused: Bool

    /// Consecutive items of one section, each with its position in the whole list.
    private func sections(_ items: [Item]) -> [(name: String, rows: [(index: Int, item: Item)])] {
        var out: [(name: String, rows: [(index: Int, item: Item)])] = []
        for (index, item) in items.enumerated() {
            if out.last?.name == item.section { out[out.count - 1].rows.append((index, item)) }
            else { out.append((item.section, [(index, item)])) }
        }
        return out
    }

    fileprivate struct Item: Identifiable {
        let id: String
        let section: String
        let title: String
        var shortcut: String?
        let icon: AnyView
        let run: () -> Void
    }

    var body: some View {
        let items = self.items
        VStack(spacing: 0) {
            HStack(spacing: 10) {
                Image(systemName: "magnifyingglass").foregroundStyle(.secondary)
                TextField("Type a command or search…", text: $text)
                    .textFieldStyle(.plain)
                    .font(.system(size: 17))
                    .focused($focused)
                    .onSubmit { run(items) }
                    .onKeyPress(.downArrow) { highlighted = min(highlighted + 1, max(items.count - 1, 0)); return .handled }
                    .onKeyPress(.upArrow) { highlighted = max(highlighted - 1, 0); return .handled }
                    .onKeyPress(.escape) { close(); return .handled }
                Text("esc").font(.caption).foregroundStyle(.tertiary)
                    .padding(.horizontal, 5).padding(.vertical, 1)
                    .background(RoundedRectangle(cornerRadius: 4).strokeBorder(.quaternary))
            }
            .padding(.horizontal, 16)
            .padding(.vertical, 14)
            Divider()
            ScrollViewReader { proxy in
                ScrollView {
                    VStack(alignment: .leading, spacing: 0) {
                        if items.isEmpty {
                            Text(issues?.isLoading == true ? "Searching…" : "No results")
                                .foregroundStyle(.secondary)
                                .frame(maxWidth: .infinity)
                                .padding(24)
                        }
                        ForEach(sections(items), id: \.name) { section in
                            Text(section.name)
                                .font(.caption.weight(.medium))
                                .foregroundStyle(.secondary)
                                .padding(.horizontal, 16)
                                .padding(.top, 10)
                                .padding(.bottom, 4)
                            ForEach(section.rows, id: \.item.id) { row in
                                PaletteRow(item: row.item, highlighted: row.index == highlighted)
                                    .onTapGesture { row.item.run(); close() }
                                    .onHover { if $0 { highlighted = row.index } }
                                    .id(row.index)
                            }
                        }
                    }
                    .padding(.bottom, 8)
                }
                .frame(maxHeight: 380)
                .onChange(of: highlighted) { _, i in proxy.scrollTo(i) }
            }
        }
        .frame(width: 620)
        .background(Color(nsColor: .windowBackgroundColor), in: RoundedRectangle(cornerRadius: 12, style: .continuous))
        .overlay(RoundedRectangle(cornerRadius: 12, style: .continuous).strokeBorder(Color.primary.opacity(0.1)))
        .shadow(color: .black.opacity(0.3), radius: 30, y: 12)
        .onAppear {
            issues = workspace.client.liveQuery(Issue.self, issueQuery(""))
        }
        .task {
            // Focus once the overlay is in the window.
            try? await Task.sleep(for: .milliseconds(30))
            focused = true
        }
        .onChange(of: text) { _, newText in
            highlighted = 0
            issues?.query = issueQuery(newText)
        }
    }

    /// Issues for the text: an identifier (`SPARK-12`) is looked up in the team with that key,
    /// other text in the open team's titles.
    private func issueQuery(_ text: String) -> SyncbaseQuery {
        let q = text.trimmingCharacters(in: .whitespaces)
        var teamId: String?
        if case let .team(id, _) = workspace.scope { teamId = id }
        if let dash = q.firstIndex(of: "-"), q.range(of: #"^[A-Za-z]+-\d*$"#, options: .regularExpression) != nil {
            let key = q[..<dash].uppercased()
            if let team = workspace.teams.items.first(where: { $0.key == key }) { teamId = team.id }
        }
        var query = SyncbaseQuery(Issue.self).where("teamId", .string(teamId ?? "eng"))
        if let filter = searchFilter(q) { query = query.filter(filter) }
        return query.orderBy("sortOrder").select(Issue.fields).limit(q.isEmpty ? 6 : 12)
    }

    private var items: [Item] {
        let q = text.trimmingCharacters(in: .whitespaces).lowercased()
        func matches(_ s: String) -> Bool { q.isEmpty || s.lowercased().contains(q) }
        var out: [Item] = []
        let actions: [Item] = [
            Item(id: "list", section: "Actions", title: "Show as list", shortcut: "⌘1", icon: AnyView(Image(systemName: "list.bullet"))) { workspace.layout = .list },
            Item(id: "board", section: "Actions", title: "Show as board", shortcut: "⌘2", icon: AnyView(Image(systemName: "rectangle.split.3x1"))) { workspace.layout = .board },
        ]
        out += actions.filter { matches($0.title) }
        if let issue = workspace.selectedIssue {
            for s in IssueStatus.shown where s != issue.status {
                let title = "Move \(issue.identifier) to \(s.label)"
                if matches(title) {
                    out.append(Item(id: "status-\(s.rawValue)", section: "Issue", title: title, icon: AnyView(StatusIcon(status: s))) { workspace.setStatus(issue, s) })
                }
            }
        }
        for team in workspace.sortedTeams where matches(team.name) || matches(team.key) {
            out.append(Item(id: "team-\(team.id)", section: "Teams", title: "Go to \(team.name)", icon: AnyView(TeamBadge(team: team, size: 16))) { workspace.scope = .team(team.id, .all) })
        }
        for project in workspace.projects.items where matches(project.name) {
            out.append(Item(id: "project-\(project.id)", section: "Projects", title: "Go to \(project.name)", icon: AnyView(Image(systemName: "cube").foregroundStyle(Color(hex: project.color)))) { workspace.scope = .project(project.id) })
        }
        for cycle in workspace.cycles.items where matches(cycle.name) {
            out.append(Item(id: "cycle-\(cycle.id)", section: "Cycles", title: "Go to \(cycle.name)", icon: AnyView(Image(systemName: "arrow.triangle.2.circlepath"))) { workspace.scope = .cycle(cycle.id) })
        }
        for issue in issues?.items ?? [] {
            out.append(Item(id: "issue-\(issue.id)", section: "Issues", title: "\(issue.identifier)  \(issue.title)", icon: AnyView(StatusIcon(status: issue.status))) {
                if case let .team(id, _) = workspace.scope, id == issue.teamId {} else { workspace.scope = .team(issue.teamId, .all) }
                workspace.selectedIssueID = issue.id
            })
        }
        return out
    }

    private func run(_ items: [Item]) {
        guard items.indices.contains(highlighted) else { return }
        items[highlighted].run()
        close()
    }

    private func close() {
        workspace.showPalette = false
    }
}

private struct PaletteRow: View {
    var item: CommandPalette.Item
    var highlighted: Bool

    var body: some View {
        HStack(spacing: 10) {
            item.icon.frame(width: 18)
            Text(item.title).lineLimit(1)
            Spacer()
            if let shortcut = item.shortcut {
                Text(shortcut).font(.caption).foregroundStyle(.secondary)
            }
        }
        .padding(.horizontal, 10)
        .padding(.vertical, 7)
        .background(
            RoundedRectangle(cornerRadius: 6, style: .continuous)
                .fill(highlighted ? Color.accentIndigo.opacity(0.16) : .clear)
        )
        .padding(.horizontal, 6)
        .contentShape(Rectangle())
    }
}
