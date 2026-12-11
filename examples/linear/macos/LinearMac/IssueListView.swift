import Syncbase
import SwiftUI

/// The list layout: a collapsible section per status, rows paged in as the list scrolls.
/// SwiftUI's `List` is an `NSTableView` on the Mac: rows are recycled, so a group of
/// 200,000 issues scrolls as smoothly as one of six, and writes animate rows between sections.
struct IssueListView: View {
    @Bindable var workspace: Workspace
    var view: IssueViewModel
    @State private var collapsed: Set<IssueStatus> = []

    var body: some View {
        let idWidth = identifierWidth
        List(selection: Binding(get: { workspace.selectedIssueID }, set: { workspace.select($0) })) {
            // Empty groups stay out of the way (the board keeps them: they are drop targets).
            ForEach(view.groups.filter { $0.total != 0 || $0.live.isLoading || !$0.issues.isEmpty }) { group in
                Section(isExpanded: Binding(
                    get: { !collapsed.contains(group.status) },
                    set: { open in
                        withAnimation(Motion.standard) {
                            if open { collapsed.remove(group.status) } else { collapsed.insert(group.status) }
                        }
                    }
                )) {
                    let issues = group.issues
                    if issues.isEmpty && group.live.isLoading {
                        ForEach(0 ..< 3, id: \.self) { i in
                            SkeletonRow(seed: i, idWidth: idWidth)
                                .selectionDisabled()
                                .listRowSeparator(.hidden)
                        }
                    }
                    ForEach(issues) { issue in
                        IssueRow(workspace: workspace, issue: issue, idWidth: idWidth)
                            .tag(issue.id)
                            .listRowSeparator(.hidden)
                            .onAppear {
                                // Page in the next rows while the last screenful is still ahead.
                                if issue.id == issues[max(0, issues.count - 80)].id { group.loadMore() }
                            }
                    }
                    if group.live.hasMore && !issues.isEmpty {
                        HStack(spacing: 8) {
                            ProgressView().controlSize(.mini)
                            Text("Loading more \(group.status.label.lowercased()) issues…")
                                .font(.callout)
                                .foregroundStyle(.secondary)
                        }
                        .padding(.leading, 6)
                        .frame(height: 30)
                        .selectionDisabled()
                        .listRowSeparator(.hidden)
                        .onAppear { group.loadMore() }
                    }
                } header: {
                    GroupHeader(group: group)
                }
            }
        }
        .listStyle(.inset)
        .alternatingRowBackgrounds(.disabled)
        .environment(\.defaultMinListRowHeight, 36)
        .contextMenu(forSelectionType: String.self) { ids in
            if let id = ids.first, let issue = workspace.client.get(Issue.self, id: id) {
                IssueActions(workspace: workspace, issue: issue)
            }
        } primaryAction: { ids in
            workspace.select(ids.first)
        }
        // The table takes Esc while it has focus: close the issue from here too.
        .onExitCommand { workspace.select(nil) }
    }

    /// One width for every identifier in the view, so titles line up: the longest one's.
    private var identifierWidth: CGFloat {
        let longest = view.groups.lazy.flatMap(\.issues).map(\.identifier.count).max() ?? 7
        return CGFloat(max(longest, 6)) * 7.4 + 4
    }
}

/// A status group's header: glyph, name and the server's count, which rolls as issues move.
private struct GroupHeader: View {
    var group: IssueGroup

    var body: some View {
        HStack(spacing: 8) {
            StatusIcon(status: group.status)
            Text(group.status.label)
                .font(.system(size: 13, weight: .semibold))
                .foregroundStyle(.primary)
            if let total = group.total {
                Text(total.formatted())
                    .font(.system(size: 12).monospacedDigit())
                    .foregroundStyle(.secondary)
                    .contentTransition(.numericText(value: Double(total)))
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
        .padding(.vertical, 4)
    }
}

/// A row as on the web: priority, identifier, status, title, labels, estimate, assignee.
struct IssueRow: View {
    var workspace: Workspace
    var issue: Issue
    var idWidth: CGFloat = 92
    @State private var hovered = false

    var body: some View {
        HStack(spacing: 10) {
            PriorityMenu(workspace: workspace, issue: issue)
            Text(issue.identifier)
                .font(.system(size: 12).monospacedDigit())
                .foregroundStyle(.secondary)
                .frame(width: idWidth, alignment: .leading)
                .lineLimit(1)
            StatusMenu(workspace: workspace, issue: issue)
            Text(issue.title)
                .font(.system(size: 13))
                .lineLimit(1)
                .truncationMode(.tail)
                .layoutPriority(1)
            Spacer(minLength: 8)
            ViewThatFits(in: .horizontal) {
                trailing(labels: 2)
                trailing(labels: 1)
                trailing(labels: 0)
            }
            .layoutPriority(0.5)
        }
        .padding(.horizontal, 4)
        .frame(height: 32)
        .contentShape(Rectangle())
        .listRowBackground(
            RoundedRectangle(cornerRadius: 6, style: .continuous)
                .fill(hovered ? Color.hoverFill : .clear)
                .padding(.horizontal, 10)
        )
        .onHover { over in withAnimation(Motion.quick) { hovered = over } }
    }

    /// Labels (as many as fit), the estimate and the assignee: they give way to the title.
    private func trailing(labels: Int) -> some View {
        HStack(spacing: 8) {
            ForEach(issue.labels.prefix(labels), id: \.self) { LabelChip(label: $0) }
            if issue.estimate > 0 {
                Text(estimateLabel(issue.estimate))
                    .font(.system(size: 11, weight: .medium).monospacedDigit())
                    .foregroundStyle(.secondary)
                    .contentTransition(.numericText(value: issue.estimate))
                    .frame(minWidth: 20, minHeight: 20)
                    .background(RoundedRectangle(cornerRadius: 5, style: .continuous).strokeBorder(Color.hairline))
                    .fixedSize()
                    .help("\(estimateLabel(issue.estimate)) points")
            }
            AssigneeAvatar(workspace: workspace, assigneeId: issue.assigneeId, size: 20)
        }
        .fixedSize()
    }
}

/// A row-shaped placeholder while a group's first page loads.
private struct SkeletonRow: View {
    var seed: Int
    var idWidth: CGFloat

    var body: some View {
        HStack(spacing: 10) {
            SkeletonBar(width: 14, height: 14)
            SkeletonBar(width: idWidth * 0.7)
                .frame(width: idWidth, alignment: .leading)
            SkeletonBar(width: 14, height: 14)
            SkeletonBar(width: [260, 340, 200][seed % 3])
            Spacer()
            SkeletonBar(width: 20, height: 20)
        }
        .padding(.horizontal, 4)
        .frame(height: 32)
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
            StatusIcon(status: issue.status).padding(4)
        }
        .menuStyle(.button)
        .buttonStyle(.plain)
        .menuIndicator(.hidden)
        .fixedSize()
        .hoverHighlight(cornerRadius: 5)
        .padding(-4)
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
            PriorityIcon(priority: issue.priority).padding(4)
        }
        .menuStyle(.button)
        .buttonStyle(.plain)
        .menuIndicator(.hidden)
        .fixedSize()
        .hoverHighlight(cornerRadius: 5)
        .padding(-4)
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
