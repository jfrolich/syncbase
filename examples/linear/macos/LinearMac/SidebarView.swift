import Syncbase
import SwiftUI

struct SidebarView: View {
    @Bindable var workspace: Workspace

    var body: some View {
        List(selection: $workspace.scope) {
            Section {
                ForEach(workspace.sortedTeams) { team in
                    TeamRow(team: team, size: workspace.teamSize(team.id))
                        .tag(Scope.team(team.id, .all))
                    if case let .team(id, _) = workspace.scope, id == team.id {
                        Label { Text("Active") } icon: { StatusIcon(status: .inProgress) }
                            .padding(.leading, 22)
                            .tag(Scope.team(team.id, .active))
                        Label { Text("Backlog") } icon: { StatusIcon(status: .backlog) }
                            .padding(.leading, 22)
                            .tag(Scope.team(team.id, .backlog))
                    }
                }
            } header: {
                HStack {
                    Text("Your teams")
                    Spacer()
                    if let total = workspace.totalIssues {
                        Text("\(total.formatted()) issues").monospacedDigit()
                    }
                }
            }

            Section("Cycles") {
                ForEach(workspace.cycles.items) { cycle in
                    HStack {
                        Label(cycle.name, systemImage: "arrow.triangle.2.circlepath")
                        Spacer()
                        if cycle.active {
                            Text("Current")
                                .font(.caption2.weight(.medium))
                                .foregroundStyle(Color.accentIndigo)
                                .padding(.horizontal, 6).padding(.vertical, 1)
                                .background(Capsule().fill(Color.accentIndigo.opacity(0.14)))
                        }
                    }
                    .tag(Scope.cycle(cycle.id))
                }
            }

            Section("Projects") {
                ForEach(workspace.projects.items) { project in
                    Label {
                        Text(project.name)
                    } icon: {
                        Image(systemName: "cube").foregroundStyle(Color(hex: project.color))
                    }
                    .tag(Scope.project(project.id))
                }
            }
        }
        .listStyle(.sidebar)
        .safeAreaInset(edge: .top, spacing: 0) {
            HStack(spacing: 8) {
                SyncbaseMark(size: 20)
                VStack(alignment: .leading, spacing: 0) {
                    Text("Syncbase").font(.headline)
                    Text("Jira workspace").font(.caption).foregroundStyle(.secondary)
                }
                Spacer()
            }
            .padding(.horizontal, 16)
            .padding(.vertical, 8)
        }
        .safeAreaInset(edge: .bottom, spacing: 0) {
            VStack(spacing: 0) {
                Divider()
                SyncStatusBar(workspace: workspace)
            }
            .background(.bar)
        }
    }
}

private struct TeamRow: View {
    var team: Team
    var size: Int?

    var body: some View {
        HStack(spacing: 8) {
            TeamBadge(team: team, size: 18)
            Text(team.name).lineLimit(1)
            Spacer(minLength: 4)
            if let size {
                Text(size.formatted())
                    .font(.callout)
                    .monospacedDigit()
                    .foregroundStyle(.secondary)
            }
        }
        .help(team.name)
    }
}

/// The connection, unconfirmed writes, and who this app is signed in as.
private struct SyncStatusBar: View {
    var workspace: Workspace
    @State private var showDetails = false

    var body: some View {
        let client = workspace.client
        HStack(spacing: 8) {
            Button {
                showDetails.toggle()
            } label: {
                HStack(spacing: 6) {
                    Circle()
                        .fill(client.connectionState == .connected ? Color.online : Color.warning)
                        .frame(width: 7, height: 7)
                    Text(statusText(client)).font(.callout).foregroundStyle(.secondary)
                }
            }
            .buttonStyle(.plain)
            .popover(isPresented: $showDetails, arrowEdge: .top) {
                SyncDetails(workspace: workspace)
            }
            Spacer()
            if let me = workspace.me {
                Avatar(name: me.name, color: me.color, size: 22)
                    .help("Signed in as @\(me.handle)")
            }
        }
        .padding(.horizontal, 14)
        .padding(.vertical, 10)
    }

    private func statusText(_ client: SyncbaseClient) -> String {
        switch client.connectionState {
        case .connected: client.pendingCount > 0 ? "Saving \(client.pendingCount)…" : "Synced"
        case .connecting: "Connecting…"
        case .reconnecting: "Reconnecting…"
        case .disconnected: "Offline"
        }
    }
}

private struct SyncDetails: View {
    var workspace: Workspace

    var body: some View {
        let client = workspace.client
        Grid(alignment: .leading, horizontalSpacing: 16, verticalSpacing: 6) {
            GridRow { Text("Server").foregroundStyle(.secondary); Text(Workspace.roomURL.host() ?? "") }
            GridRow { Text("Room").foregroundStyle(.secondary); Text("jira") }
            GridRow { Text("Connection").foregroundStyle(.secondary); Text(client.connectionState.rawValue.capitalized) }
            GridRow { Text("Head sequence").foregroundStyle(.secondary); Text(client.headSeq.formatted()).monospacedDigit() }
            GridRow { Text("Unconfirmed writes").foregroundStyle(.secondary); Text("\(client.pendingCount)").monospacedDigit() }
            if let ms = workspace.firstPageMs {
                GridRow { Text("First page").foregroundStyle(.secondary); Text("\(ms) ms").monospacedDigit() }
            }
            GridRow { Text("Engine").foregroundStyle(.secondary); Text("Rust core, native") }
        }
        .font(.callout)
        .padding(16)
    }
}
