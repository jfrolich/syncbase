import Syncbase
import SwiftUI

/// The list layout: a collapsible section per status, rows paged in as the list scrolls.
struct IssueListView: View {
    @Bindable var workspace: Workspace
    var view: IssueViewModel
    @State private var collapsed: Set<IssueStatus> = []

    var body: some View {
        List(selection: $workspace.selectedIssueID) {
            ForEach(view.groups) { group in
                Section(isExpanded: Binding(
                    get: { !collapsed.contains(group.status) },
                    set: { open in if open { collapsed.remove(group.status) } else { collapsed.insert(group.status) } }
                )) {
                    let issues = group.issues
                    ForEach(issues) { issue in
                        IssueRow(workspace: workspace, issue: issue)
                            .tag(issue.id)
                            .onAppear {
                                // Page in the next rows while the last screenful is still ahead.
                                if issue.id == issues[max(0, issues.count - 80)].id { group.loadMore() }
                            }
                    }
                    if group.live.hasMore {
                        HStack(spacing: 8) {
                            ProgressView().controlSize(.small)
                            Text("Loading \(group.status.label.lowercased()) issues…").foregroundStyle(.secondary)
                        }
                        .selectionDisabled()
                        .onAppear { group.loadMore() }
                    }
                } header: {
                    GroupHeader(group: group)
                }
            }
        }
        .listStyle(.inset)
        .alternatingRowBackgrounds(.disabled)
        .environment(\.defaultMinListRowHeight, 34)
        .contextMenu(forSelectionType: String.self) { ids in
            if let id = ids.first, let issue = workspace.client.get(Issue.self, id: id) {
                IssueActions(workspace: workspace, issue: issue)
            }
        } primaryAction: { ids in
            workspace.selectedIssueID = ids.first
        }
    }
}

private struct GroupHeader: View {
    var group: IssueGroup

    var body: some View {
        HStack(spacing: 8) {
            StatusIcon(status: group.status)
            Text(group.status.label).font(.system(size: 12, weight: .semibold)).foregroundStyle(.primary)
            if let total = group.total {
                Text(total.formatted()).monospacedDigit().foregroundStyle(.secondary)
            } else if group.live.isLoading {
                ProgressView().controlSize(.mini)
            } else if let error = group.live.error {
                Label(error.localizedDescription, systemImage: "exclamationmark.triangle")
                    .font(.caption)
                    .foregroundStyle(.secondary)
                    .lineLimit(1)
                Button("Retry") { group.live.retry() }
                    .buttonStyle(.borderless)
                    .font(.caption)
            }
            Spacer()
        }
        .padding(.vertical, 2)
    }
}

/// A row as on the web: priority, identifier, status, title, labels, estimate, assignee.
struct IssueRow: View {
    var workspace: Workspace
    var issue: Issue

    var body: some View {
        HStack(spacing: 10) {
            PriorityMenu(workspace: workspace, issue: issue)
            Text(issue.identifier)
                .font(.system(size: 12).monospacedDigit())
                .foregroundStyle(.secondary)
                .frame(width: 92, alignment: .leading)
                .lineLimit(1)
            StatusMenu(workspace: workspace, issue: issue)
            Text(issue.title)
                .lineLimit(1)
                .truncationMode(.tail)
                .layoutPriority(1)
            Spacer(minLength: 8)
            ForEach(issue.labels.prefix(2), id: \.self) { LabelChip(label: $0) }
            if issue.estimate > 0 {
                Text(estimateLabel(issue.estimate))
                    .font(.system(size: 11).monospacedDigit())
                    .foregroundStyle(.secondary)
                    .padding(.horizontal, 5)
                    .background(RoundedRectangle(cornerRadius: 4).strokeBorder(.quaternary))
                    .fixedSize()
            }
            AssigneeAvatar(workspace: workspace, assigneeId: issue.assigneeId, size: 20)
        }
        .padding(.vertical, 3)
    }
}

struct AssigneeAvatar: View {
    var workspace: Workspace
    var assigneeId: String
    var size: CGFloat

    var body: some View {
        if let user = workspace.user(assigneeId) {
            Avatar(name: user.name, color: user.color, size: size)
        } else {
            EmptyAvatar(size: size)
        }
    }
}

/// The status glyph as a menu: pick a status in place.
struct StatusMenu: View {
    var workspace: Workspace
    var issue: Issue

    var body: some View {
        Menu {
            Picker("Status", selection: Binding(get: { issue.status }, set: { workspace.setStatus(issue, $0) })) {
                ForEach(IssueStatus.shown) { s in
                    Label { Text(s.label) } icon: { Image(nsImage: s.menuImage) }.tag(s)
                }
            }
            .pickerStyle(.inline)
        } label: {
            StatusIcon(status: issue.status)
        }
        .menuStyle(.button)
        .buttonStyle(.plain)
        .menuIndicator(.hidden)
        .fixedSize()
        .help("Status: \(issue.status.label)")
    }
}

/// The priority glyph as a menu.
struct PriorityMenu: View {
    var workspace: Workspace
    var issue: Issue

    var body: some View {
        Menu {
            Picker("Priority", selection: Binding(get: { issue.priority }, set: { workspace.setPriority(issue, $0) })) {
                ForEach(IssuePriority.allCases) { p in
                    Label { Text(p.label) } icon: { Image(nsImage: p.menuImage) }.tag(p)
                }
            }
            .pickerStyle(.inline)
        } label: {
            PriorityIcon(priority: issue.priority)
        }
        .menuStyle(.button)
        .buttonStyle(.plain)
        .menuIndicator(.hidden)
        .fixedSize()
        .help("Priority: \(issue.priority.label)")
    }
}

/// Every edit of an issue: the context menu of rows and cards.
struct IssueActions: View {
    var workspace: Workspace
    var issue: Issue

    var body: some View {
        Picker("Status", selection: Binding(get: { issue.status }, set: { workspace.setStatus(issue, $0) })) {
            ForEach(IssueStatus.shown) { s in
                Label { Text(s.label) } icon: { Image(nsImage: s.menuImage) }.tag(s)
            }
        }
        Picker("Priority", selection: Binding(get: { issue.priority }, set: { workspace.setPriority(issue, $0) })) {
            ForEach(IssuePriority.allCases) { p in
                Label { Text(p.label) } icon: { Image(nsImage: p.menuImage) }.tag(p)
            }
        }
        Picker("Estimate", selection: Binding(get: { issue.estimate }, set: { workspace.setEstimate(issue, $0) })) {
            ForEach([0.0, 1, 2, 3, 5, 8, 13, 21], id: \.self) { e in
                Text(e == 0 ? "No estimate" : "\(estimateLabel(e)) points").tag(e)
            }
        }
        Divider()
        if let me = workspace.me {
            Button("Assign to Me") { workspace.setAssignee(issue, me.id) }
        }
        if !issue.assigneeId.isEmpty {
            Button("Unassign") { workspace.setAssignee(issue, "") }
        }
        Divider()
        Button("Copy Identifier") {
            NSPasteboard.general.clearContents()
            NSPasteboard.general.setString(issue.identifier, forType: .string)
        }
    }
}

/// Menus draw images, not views: the glyphs rendered once per value.
extension IssueStatus {
    @MainActor var menuImage: NSImage { renderGlyph(StatusIcon(status: self)) }
}

extension IssuePriority {
    @MainActor var menuImage: NSImage { renderGlyph(PriorityIcon(priority: self)) }
}

@MainActor private var glyphCache: [String: NSImage] = [:]

@MainActor
private func renderGlyph<V: View>(_ view: V) -> NSImage {
    let appearance = NSApp.effectiveAppearance
    let key = "\(view) \(appearance.name.rawValue)"
    if let cached = glyphCache[key] { return cached }
    var image = NSImage()
    appearance.performAsCurrentDrawingAppearance {
        let renderer = ImageRenderer(content: view.frame(width: 14, height: 14))
        renderer.scale = 2
        image = renderer.nsImage ?? NSImage()
    }
    glyphCache[key] = image
    return image
}
