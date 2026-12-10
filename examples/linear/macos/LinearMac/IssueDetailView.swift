import Syncbase
import SwiftUI

/// The open issue, in the inspector: title, properties, who else has it open, and comments.
struct IssueDetailView: View {
    var workspace: Workspace
    var issueId: String
    @State private var comments: SyncbaseLiveQuery<Comment>?

    var body: some View {
        Group {
            if let issue = workspace.client.get(Issue.self, id: issueId) {
                ScrollView {
                    VStack(alignment: .leading, spacing: 18) {
                        header(issue)
                        TitleEditor(workspace: workspace, issue: issue)
                        PresenceBar(peers: Presence.peers(workspace.client, issueId: issueId))
                            .animation(.easeOut(duration: 0.2), value: Presence.peers(workspace.client, issueId: issueId))
                        IssueProperties(workspace: workspace, issue: issue)
                        Divider()
                        if let comments {
                            ActivityView(workspace: workspace, issue: issue, comments: comments)
                        }
                    }
                    .padding(20)
                    .frame(maxWidth: .infinity, alignment: .leading)
                }
            } else {
                ContentUnavailableView("Issue not found", systemImage: "questionmark.square.dashed")
            }
        }
        .task(id: issueId) {
            comments = workspace.client.liveQuery(
                Comment.self,
                SyncbaseQuery(Comment.self).where("issueId", .string(issueId)).orderBy("createdAt").limit(10).withTotal()
            )
            Presence.publish(workspace.client, issueId: issueId, user: workspace.me, handle: workspace.handle)
            // Leave the channel when the issue closes (the task is cancelled then).
            await withTaskCancellationHandler {
                while !Task.isCancelled { try? await Task.sleep(for: .seconds(30)) }
            } onCancel: { [client = workspace.client, issueId] in
                Task { @MainActor in Presence.leave(client, issueId: issueId) }
            }
        }
    }

    private func header(_ issue: Issue) -> some View {
        HStack(spacing: 6) {
            if let team = workspace.team(issue.teamId) {
                TeamBadge(team: team, size: 16)
                Text(team.name).foregroundStyle(.secondary).lineLimit(1)
                Image(systemName: "chevron.right").font(.caption2).foregroundStyle(.tertiary)
            }
            Text(issue.identifier).fontWeight(.medium).monospacedDigit()
            Spacer()
            Button {
                NSPasteboard.general.clearContents()
                NSPasteboard.general.setString(issue.identifier, forType: .string)
            } label: {
                Image(systemName: "link")
            }
            .buttonStyle(.borderless)
            .help("Copy identifier (⇧⌘C)")
            Button {
                workspace.selectedIssueID = nil
            } label: {
                Image(systemName: "xmark")
            }
            .buttonStyle(.borderless)
            .help("Close (Esc)")
        }
        .font(.callout)
    }
}

/// The title, edited in place; saved on Return or when focus leaves it.
private struct TitleEditor: View {
    var workspace: Workspace
    var issue: Issue
    @State private var text = ""
    @FocusState private var focused: Bool

    var body: some View {
        TextField("Issue title", text: $text, axis: .vertical)
            .font(.system(size: 20, weight: .semibold))
            .textFieldStyle(.plain)
            .focused($focused)
            .onSubmit { workspace.setTitle(issue, text) }
            .onChange(of: focused) { _, isFocused in if !isFocused { workspace.setTitle(issue, text) } }
            .onAppear { text = issue.title }
            .onChange(of: issue.title) { _, title in if !focused { text = title } }
            .onChange(of: issue.id) { _, _ in text = issue.title }
    }
}

private struct IssueProperties: View {
    var workspace: Workspace
    var issue: Issue
    @State private var pickingAssignee = false

    var body: some View {
        Grid(alignment: .leading, horizontalSpacing: 14, verticalSpacing: 10) {
            GridRow {
                propertyLabel("Status")
                Picker("Status", selection: Binding(get: { issue.status }, set: { workspace.setStatus(issue, $0) })) {
                    ForEach(IssueStatus.shown) { s in
                        Label { Text(s.label) } icon: { Image(nsImage: s.menuImage) }.tag(s)
                    }
                }
                .labelsHidden()
                .fixedSize()
            }
            GridRow {
                propertyLabel("Priority")
                Picker("Priority", selection: Binding(get: { issue.priority }, set: { workspace.setPriority(issue, $0) })) {
                    ForEach(IssuePriority.allCases) { p in
                        Label { Text(p.label) } icon: { Image(nsImage: p.menuImage) }.tag(p)
                    }
                }
                .labelsHidden()
                .fixedSize()
            }
            GridRow {
                propertyLabel("Assignee")
                Button {
                    pickingAssignee = true
                } label: {
                    HStack(spacing: 6) {
                        AssigneeAvatar(workspace: workspace, assigneeId: issue.assigneeId, size: 16)
                        Text(workspace.user(issue.assigneeId)?.name ?? "Unassigned")
                        Image(systemName: "chevron.up.chevron.down").font(.caption2).foregroundStyle(.secondary)
                    }
                }
                .fixedSize()
                .popover(isPresented: $pickingAssignee, arrowEdge: .bottom) {
                    AssigneePicker(workspace: workspace, selected: issue.assigneeId) { id in
                        workspace.setAssignee(issue, id)
                        pickingAssignee = false
                    }
                }
            }
            GridRow {
                propertyLabel("Estimate")
                Stepper {
                    Text("\(estimateLabel(issue.estimate)) pts").monospacedDigit()
                } onIncrement: {
                    workspace.bumpEstimate(issue, delta: 1)
                } onDecrement: {
                    workspace.bumpEstimate(issue, delta: -1)
                }
                .fixedSize()
            }
            if !issue.labels.isEmpty {
                GridRow {
                    propertyLabel("Labels")
                    FlowLabels(labels: issue.labels)
                }
            }
            if let cycle = workspace.cycles.items.first(where: { $0.id == issue.cycleId }) {
                GridRow {
                    propertyLabel("Cycle")
                    Label(cycle.name, systemImage: "arrow.triangle.2.circlepath")
                }
            }
            if let project = workspace.projects.items.first(where: { $0.id == issue.projectId }) {
                GridRow {
                    propertyLabel("Project")
                    Label { Text(project.name) } icon: { Image(systemName: "cube").foregroundStyle(Color(hex: project.color)) }
                }
            }
        }
    }

    private func propertyLabel(_ text: String) -> some View {
        Text(text).foregroundStyle(.secondary).frame(width: 70, alignment: .leading)
    }
}

private struct FlowLabels: View {
    var labels: [String]

    var body: some View {
        ViewThatFits(in: .horizontal) {
            HStack(spacing: 6) { ForEach(labels, id: \.self) { LabelChip(label: $0) } }
            VStack(alignment: .leading, spacing: 6) { ForEach(labels, id: \.self) { LabelChip(label: $0) } }
        }
    }
}

/// Five thousand people: a search field and the first matches.
private struct AssigneePicker: View {
    var workspace: Workspace
    var selected: String
    var pick: (String) -> Void
    @State private var query = ""

    var body: some View {
        VStack(spacing: 0) {
            TextField("Assign to…", text: $query)
                .textFieldStyle(.roundedBorder)
                .padding(10)
                .onSubmit { if let first = matches.first { pick(first.id) } }
            Divider()
            List {
                if query.isEmpty {
                    row(id: "", name: "Unassigned") { EmptyAvatar(size: 18) }
                    if let me = workspace.me {
                        row(id: me.id, name: "\(me.name) (you)") { Avatar(name: me.name, color: me.color, size: 18) }
                    }
                }
                ForEach(matches) { user in
                    row(id: user.id, name: user.name) { Avatar(name: user.name, color: user.color, size: 18) }
                }
            }
            .listStyle(.plain)
        }
        .frame(width: 280, height: 340)
    }

    private var matches: [User] {
        let q = query.trimmingCharacters(in: .whitespaces).lowercased()
        let all = workspace.users.items
        let found = q.isEmpty ? all.filter { $0.id.hasPrefix("u-") } : all.lazy.filter {
            $0.name.lowercased().contains(q) || $0.handle.lowercased().hasPrefix(q)
        }.prefix(40).map { $0 }
        return found
    }

    private func row(id: String, name: String, @ViewBuilder avatar: () -> some View) -> some View {
        Button {
            pick(id)
        } label: {
            HStack(spacing: 8) {
                avatar()
                Text(name).lineLimit(1)
                Spacer()
                if id == selected { Image(systemName: "checkmark").foregroundStyle(Color.accentIndigo) }
            }
            .contentShape(Rectangle())
        }
        .buttonStyle(.plain)
    }
}

/// Comments, oldest first, ten at a time; and a box to add one.
private struct ActivityView: View {
    var workspace: Workspace
    var issue: Issue
    var comments: SyncbaseLiveQuery<Comment>
    @State private var draft = ""

    var body: some View {
        VStack(alignment: .leading, spacing: 14) {
            Text("Activity").font(.headline)
            if comments.isLoading && comments.items.isEmpty {
                ProgressView().controlSize(.small)
            }
            ForEach(comments.items) { c in
                HStack(alignment: .top, spacing: 10) {
                    let author = workspace.user(c.authorId)
                    Avatar(name: author?.name ?? c.authorId, color: author?.color ?? "#8a8f98", size: 22)
                    VStack(alignment: .leading, spacing: 3) {
                        HStack(spacing: 6) {
                            Text(author?.name ?? "Teammate").fontWeight(.medium)
                            Text(Date(timeIntervalSince1970: c.createdAt / 1000), format: .relative(presentation: .named))
                                .font(.caption)
                                .foregroundStyle(.secondary)
                        }
                        Text(c.body).foregroundStyle(.secondary).textSelection(.enabled)
                    }
                }
            }
            if comments.hasMore, let total = comments.total {
                Button("Show more comments (\(comments.items.count) of \(total))") {
                    comments.query = comments.query.limit((comments.query.limit ?? 10) + 10)
                }
                .buttonStyle(.link)
            }
            VStack(alignment: .trailing, spacing: 8) {
                TextField("Leave a comment…", text: $draft, axis: .vertical)
                    .lineLimit(2 ... 6)
                    .textFieldStyle(.roundedBorder)
                Button("Comment") {
                    workspace.addComment(to: issue, body: draft)
                    draft = ""
                }
                .keyboardShortcut(.return, modifiers: .command)
                .disabled(draft.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty)
            }
        }
    }
}
