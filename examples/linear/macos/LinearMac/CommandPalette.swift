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
                Image(systemName: "magnifyingglass")
                    .font(.system(size: 15, weight: .medium))
                    .foregroundStyle(.secondary)
                TextField("Type a command or search…", text: $text)
                    .textFieldStyle(.plain)
                    .font(.system(size: 16))
                    .focused($focused)
                    .onSubmit { run(items) }
                    .onKeyPress(.downArrow) { move(+1, in: items); return .handled }
                    .onKeyPress(.upArrow) { move(-1, in: items); return .handled }
                    .onKeyPress(.escape) { close(); return .handled }
                if issues?.isLoading == true && !text.isEmpty {
                    ProgressView().controlSize(.small).transition(.opacity)
                }
            }
            .padding(.horizontal, 16)
            .frame(height: 52)
            Divider()
            ScrollViewReader { proxy in
                ScrollView {
                    VStack(alignment: .leading, spacing: 0) {
                        if items.isEmpty {
                            VStack(spacing: 6) {
                                Image(systemName: issues?.isLoading == true ? "ellipsis" : "magnifyingglass")
                                    .font(.system(size: 18))
                                    .foregroundStyle(.tertiary)
                                    .symbolEffect(.variableColor.iterative, isActive: issues?.isLoading == true)
                                Text(issues?.isLoading == true ? "Searching…" : "No results for “\(text)”")
                                    .font(.callout)
                                    .foregroundStyle(.secondary)
                            }
                            .frame(maxWidth: .infinity)
                            .padding(.vertical, 28)
                        }
                        ForEach(sections(items), id: \.name) { section in
                            Text(section.name)
                                .font(.system(size: 11, weight: .semibold))
                                .foregroundStyle(.secondary)
                                .padding(.horizontal, 18)
                                .padding(.top, 10)
                                .padding(.bottom, 4)
                            ForEach(section.rows, id: \.item.id) { row in
                                PaletteRow(item: row.item, highlighted: row.index == highlighted, highlight: highlightNamespace)
                                    .onTapGesture { run(row.item) }
                                    .onContinuousHover { phase in
                                        // Only a real pointer move: rows scrolling under a still pointer keep the keyboard's choice.
                                        if case .active = phase, row.index != highlighted {
                                            withAnimation(Motion.quick) { highlighted = row.index }
                                        }
                                    }
                                    .id(row.index)
                            }
                        }
                    }
                    .padding(.bottom, 6)
                }
                .frame(maxHeight: 360)
                .fixedSize(horizontal: false, vertical: true)
                .onChange(of: highlighted) { _, i in proxy.scrollTo(i) }
            }
            Divider()
            HStack(spacing: 14) {
                hint(keys: ["↑", "↓"], label: "Navigate")
                hint(keys: ["↩"], label: "Select")
                hint(keys: ["esc"], label: "Close")
                Spacer()
                Text("\(items.count) \(items.count == 1 ? "result" : "results")")
                    .font(.system(size: 11).monospacedDigit())
                    .foregroundStyle(.tertiary)
                    .contentTransition(.numericText(value: Double(items.count)))
            }
            .padding(.horizontal, 16)
            .frame(height: 34)
        }
        .frame(width: 580)
        .background(.regularMaterial, in: RoundedRectangle(cornerRadius: 14, style: .continuous))
        .overlay(RoundedRectangle(cornerRadius: 14, style: .continuous).strokeBorder(Color.primary.opacity(0.12)))
        .shadow(color: .black.opacity(0.28), radius: 40, y: 18)
        .shadow(color: .black.opacity(0.08), radius: 2, y: 1)
        .animation(Motion.quick, value: issues?.isLoading == true)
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

    @Namespace private var highlightNamespace

    private func move(_ delta: Int, in items: [Item]) {
        guard !items.isEmpty else { return }
        withAnimation(Motion.quick) { highlighted = min(max(highlighted + delta, 0), items.count - 1) }
    }

    private func hint(keys: [String], label: String) -> some View {
        HStack(spacing: 4) {
            ForEach(keys, id: \.self) { KeyCap(key: $0) }
            Text(label).font(.system(size: 11)).foregroundStyle(.secondary)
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
        var query = SyncbaseQuery(Issue.self).where("teamId", .string(teamId ?? engTeamId))
        if let filter = searchFilter(q) { query = query.filter(filter) }
        return query.orderBy("sortKey").select(Issue.fields).limit(q.isEmpty ? 6 : 12)
    }

    private var items: [Item] {
        let q = text.trimmingCharacters(in: .whitespaces).lowercased()
        func matches(_ s: String) -> Bool { q.isEmpty || s.lowercased().contains(q) }
        var out: [Item] = []
        let actions: [Item] = [
            Item(id: "list", section: "Actions", title: "Show as list", shortcut: "⌘1", icon: AnyView(Image(systemName: "list.bullet"))) { withAnimation(Motion.standard) { workspace.layout = .list } },
            Item(id: "board", section: "Actions", title: "Show as board", shortcut: "⌘2", icon: AnyView(Image(systemName: "rectangle.split.3x1"))) { withAnimation(Motion.standard) { workspace.layout = .board } },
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
                workspace.select(issue.id)
            })
        }
        return out
    }

    private func run(_ items: [Item]) {
        guard items.indices.contains(highlighted) else { return }
        run(items[highlighted])
    }

    /// Close, then run the item on the next turn: the Return that chose it also reaches the
    /// issue list's primary action, which would otherwise reopen the list's selected issue.
    private func run(_ item: Item) {
        close()
        DispatchQueue.main.async { item.run() }
    }

    private func close() {
        workspace.showPalette = false
    }
}

private struct PaletteRow: View {
    var item: CommandPalette.Item
    var highlighted: Bool
    var highlight: Namespace.ID

    var body: some View {
        HStack(spacing: 10) {
            item.icon
                .frame(width: 18, height: 18)
                .foregroundStyle(.secondary)
            Text(item.title)
                .font(.system(size: 13))
                .lineLimit(1)
            Spacer()
            if let shortcut = item.shortcut {
                HStack(spacing: 3) {
                    ForEach(Array(shortcut).map(String.init), id: \.self) { KeyCap(key: $0) }
                }
            }
        }
        .padding(.horizontal, 10)
        .frame(height: 34)
        .background {
            // One highlight that slides from row to row.
            if highlighted {
                RoundedRectangle(cornerRadius: 8, style: .continuous)
                    .fill(Color.accentColor.opacity(0.16))
                    .matchedGeometryEffect(id: "highlight", in: highlight)
            }
        }
        .padding(.horizontal, 8)
        .contentShape(Rectangle())
    }
}
