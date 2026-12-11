import Syncbase
import SwiftUI
import UniformTypeIdentifiers

/// The board layout: a column per status; drag a card to another column to change its status.
struct BoardView: View {
    var workspace: Workspace
    var view: IssueViewModel

    var body: some View {
        ScrollView(.horizontal) {
            HStack(alignment: .top, spacing: 12) {
                ForEach(view.groups) { group in
                    BoardColumn(workspace: workspace, group: group)
                }
            }
            .padding(12)
            .frame(maxHeight: .infinity, alignment: .top)
        }
        .background(Color(nsColor: .underPageBackgroundColor).opacity(0.5))
    }
}

private struct BoardColumn: View {
    var workspace: Workspace
    var group: IssueGroup
    @State private var targeted = false

    var body: some View {
        VStack(alignment: .leading, spacing: 0) {
            HStack(spacing: 8) {
                StatusIcon(status: group.status)
                Text(group.status.label).font(.system(size: 13, weight: .semibold))
                if let total = group.total {
                    Text(total.formatted()).monospacedDigit().foregroundStyle(.secondary)
                } else if group.live.isLoading {
                    ProgressView().controlSize(.mini)
                }
                Spacer()
            }
            .padding(.horizontal, 10)
            .padding(.vertical, 8)

            ScrollView(.vertical) {
                LazyVStack(spacing: 8) {
                    let issues = group.issues
                    ForEach(issues) { issue in
                        BoardCard(workspace: workspace, issue: issue, selected: workspace.selectedIssueID == issue.id)
                            .onTapGesture { workspace.selectedIssueID = issue.id }
                            .contextMenu { IssueActions(workspace: workspace, issue: issue) }
                            .draggable(issue.id) {
                                BoardCard(workspace: workspace, issue: issue, selected: false).frame(width: 280)
                            }
                            .onAppear {
                                if issue.id == issues[max(0, issues.count - 30)].id { group.loadMore() }
                            }
                    }
                    if group.live.hasMore {
                        ProgressView().controlSize(.small).padding(8).onAppear { group.loadMore() }
                    }
                    if let error = group.live.error, group.issues.isEmpty {
                        VStack(spacing: 6) {
                            Text(error.localizedDescription)
                                .font(.caption)
                                .foregroundStyle(.secondary)
                                .multilineTextAlignment(.center)
                            Button("Retry") { group.live.retry() }
                                .controlSize(.small)
                        }
                        .frame(maxWidth: .infinity)
                        .padding(.vertical, 20)
                    } else if group.issues.isEmpty && !group.live.isLoading {
                        Text("No issues")
                            .font(.callout)
                            .foregroundStyle(.tertiary)
                            .frame(maxWidth: .infinity)
                            .padding(.vertical, 24)
                    }
                }
                .padding(.horizontal, 8)
                .padding(.bottom, 8)
            }
        }
        .frame(width: 300)
        .frame(maxHeight: .infinity, alignment: .top)
        .background(
            RoundedRectangle(cornerRadius: 10, style: .continuous)
                .fill(targeted ? Color.accentIndigo.opacity(0.10) : Color.primary.opacity(0.035))
        )
        .overlay(
            RoundedRectangle(cornerRadius: 10, style: .continuous)
                .strokeBorder(targeted ? Color.accentIndigo.opacity(0.6) : .clear, lineWidth: 1)
        )
        .dropDestination(for: String.self) { ids, _ in
            for id in ids {
                if let issue = workspace.client.get(Issue.self, id: id), issue.status != group.status {
                    workspace.setStatus(issue, group.status)
                }
            }
            return !ids.isEmpty
        } isTargeted: { targeted = $0 }
    }
}

private struct BoardCard: View {
    var workspace: Workspace
    var issue: Issue
    var selected: Bool

    var body: some View {
        VStack(alignment: .leading, spacing: 8) {
            HStack {
                Text(issue.identifier)
                    .font(.system(size: 11).monospacedDigit())
                    .foregroundStyle(.secondary)
                Spacer()
                AssigneeAvatar(workspace: workspace, assigneeId: issue.assigneeId, size: 18)
            }
            HStack(alignment: .firstTextBaseline, spacing: 7) {
                StatusIcon(status: issue.status).alignmentGuide(.firstTextBaseline) { $0[.bottom] - 2 }
                Text(issue.title)
                    .font(.system(size: 13))
                    .lineLimit(3)
                    .fixedSize(horizontal: false, vertical: true)
            }
            HStack(spacing: 6) {
                PriorityMenu(workspace: workspace, issue: issue)
                    .padding(3)
                    .background(RoundedRectangle(cornerRadius: 5).strokeBorder(.quaternary))
                ForEach(issue.labels.prefix(2), id: \.self) { LabelChip(label: $0) }
                Spacer(minLength: 0)
                if issue.estimate > 0 {
                    Text("\(estimateLabel(issue.estimate)) pts")
                        .font(.system(size: 11).monospacedDigit())
                        .foregroundStyle(.secondary)
                }
            }
        }
        .padding(10)
        .frame(maxWidth: .infinity, alignment: .leading)
        .background(
            RoundedRectangle(cornerRadius: 8, style: .continuous)
                .fill(Color(nsColor: .controlBackgroundColor))
                .shadow(color: .black.opacity(0.06), radius: 1, y: 1)
        )
        .overlay(
            RoundedRectangle(cornerRadius: 8, style: .continuous)
                .strokeBorder(selected ? Color.accentIndigo : Color.primary.opacity(0.08), lineWidth: selected ? 1.5 : 1)
        )
        .contentShape(Rectangle())
    }
}
