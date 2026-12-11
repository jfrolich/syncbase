import Syncbase
import SwiftUI

struct ContentView: View {
    @Bindable var workspace: Workspace
    @FocusState private var searchFocused: Bool

    var body: some View {
        NavigationSplitView {
            SidebarView(workspace: workspace)
                .navigationSplitViewColumnWidth(min: 220, ideal: 250, max: 340)
        } detail: {
            IssuesPane(workspace: workspace)
                .inspector(isPresented: Binding(
                    get: { workspace.selectedIssueID != nil },
                    set: { if !$0 { workspace.selectedIssueID = nil } }
                )) {
                    Group {
                        if let id = workspace.selectedIssueID {
                            IssueDetailView(workspace: workspace, issueId: id)
                        }
                    }
                    .inspectorColumnWidth(min: 340, ideal: 420, max: 620)
                }
        }
        .navigationTitle(workspace.scope.map { workspace.title(of: $0) } ?? "Linear")
        .navigationSubtitle(subtitle)
        .searchable(text: $workspace.search, placement: .toolbar, prompt: "Filter issues")
        .searchFocused($searchFocused)
        .onChange(of: workspace.findRequests) { searchFocused = true }
        .toolbar {
            ToolbarItem(placement: .primaryAction) {
                Picker("Layout", selection: $workspace.layout) {
                    Label("List", systemImage: "list.bullet").tag(Layout.list)
                    Label("Board", systemImage: "rectangle.split.3x1").tag(Layout.board)
                }
                .pickerStyle(.segmented)
                .help("Show as list (⌘1) or board (⌘2)")
            }
            ToolbarItem(placement: .primaryAction) {
                Button {
                    workspace.showPalette = true
                } label: {
                    Label("Command Menu", systemImage: "command")
                }
                .help("Command menu (⌘K)")
            }
        }
        .overlay(alignment: .top) {
            if workspace.showPalette {
                ZStack(alignment: .top) {
                    // A click outside the palette closes it.
                    Color.black.opacity(0.08)
                        .contentShape(Rectangle())
                        .onTapGesture { workspace.showPalette = false }
                    CommandPalette(workspace: workspace)
                        .padding(.top, 64)
                }
                .transition(.opacity)
            }
        }
        .animation(.easeOut(duration: 0.12), value: workspace.showPalette)
        .onExitCommand {
            if workspace.showPalette { workspace.showPalette = false } else { workspace.selectedIssueID = nil }
        }
        .tint(.accentIndigo)
    }

    private var subtitle: String {
        guard let view = workspace.currentView else { return "" }
        let totals = view.groups.map(\.total)
        if totals.allSatisfy({ $0 != nil }) {
            return "\(totals.compactMap { $0 }.reduce(0, +).formatted()) issues"
        }
        if view.groups.contains(where: { $0.live.isLoading }) {
            return "Loading…"
        }
        let known = totals.compactMap { $0 }.reduce(0, +)
        return known > 0 ? "\(known.formatted())+ issues" : ""
    }
}

/// The open view's issues, as a list or a board.
struct IssuesPane: View {
    var workspace: Workspace

    var body: some View {
        Group {
            if let view = workspace.currentView {
                if view.isEmpty {
                    ContentUnavailableView(
                        workspace.search.isEmpty ? "No issues" : "No results for “\(workspace.search)”",
                        systemImage: workspace.search.isEmpty ? "tray" : "magnifyingglass"
                    )
                } else if workspace.layout == .list {
                    IssueListView(workspace: workspace, view: view)
                } else {
                    BoardView(workspace: workspace, view: view)
                }
            } else if case let .failed(error) = workspace.phase {
                ContentUnavailableView("Offline", systemImage: "wifi.slash", description: Text(error))
            } else {
                ProgressView("Syncing workspace").controlSize(.small)
            }
        }
        .frame(maxWidth: .infinity, maxHeight: .infinity)
    }
}
