import Syncbase
import SwiftUI

struct ContentView: View {
    @Bindable var workspace: Workspace
    @FocusState private var searchFocused: Bool

    var body: some View {
        NavigationSplitView {
            SidebarView(workspace: workspace)
                .navigationSplitViewColumnWidth(min: 220, ideal: 260, max: 340)
        } detail: {
            IssuesPane(workspace: workspace)
                .inspector(isPresented: Binding(
                    get: { workspace.selectedIssueID != nil },
                    set: { if !$0 { workspace.select(nil) } }
                )) {
                    Group {
                        if let id = workspace.selectedIssueID {
                            // Switching issues crossfades the inspector's content.
                            IssueDetailView(workspace: workspace, issueId: id)
                                .id(id)
                                .transition(.opacity)
                        }
                    }
                    .animation(Motion.quick, value: workspace.selectedIssueID)
                    .inspectorColumnWidth(min: 340, ideal: 400, max: 620)
                }
        }
        .navigationTitle(workspace.scope.map { workspace.title(of: $0) } ?? "Linear")
        .navigationSubtitle(subtitle)
        .searchable(text: $workspace.search, placement: .toolbar, prompt: "Filter issues")
        .searchFocused($searchFocused)
        .onChange(of: workspace.findRequests) { searchFocused = true }
        .toolbar {
            ToolbarItem(placement: .primaryAction) {
                Picker("Layout", selection: $workspace.layout.animation(Motion.standard)) {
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
        .overlay {
            if workspace.showPalette {
                // A click outside the palette closes it.
                Color.black.opacity(0.12)
                    .ignoresSafeArea()
                    .contentShape(Rectangle())
                    .onTapGesture { workspace.showPalette = false }
                    .transition(.opacity)
            }
        }
        .overlay(alignment: .top) {
            if workspace.showPalette {
                CommandPalette(workspace: workspace)
                    .padding(.top, 72)
                    .transition(.asymmetric(
                        insertion: .scale(scale: 0.96, anchor: .top).combined(with: .opacity),
                        removal: .scale(scale: 0.98, anchor: .top).combined(with: .opacity)
                    ))
            }
        }
        .animation(.spring(response: 0.26, dampingFraction: 0.9), value: workspace.showPalette)
        .onExitCommand {
            if workspace.showPalette { workspace.showPalette = false } else { workspace.select(nil) }
        }
    }

    private var subtitle: String {
        guard let view = workspace.currentView else { return "" }
        let totals = view.groups.map(\.total)
        if totals.allSatisfy({ $0 != nil }) {
            let total = totals.compactMap { $0 }.reduce(0, +)
            return total == 1 ? "1 issue" : "\(total.formatted()) issues"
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
        ZStack {
            if let view = workspace.currentView {
                if view.isEmpty {
                    EmptyIssuesView(search: workspace.search)
                        .transition(.opacity)
                } else if workspace.layout == .list {
                    IssueListView(workspace: workspace, view: view)
                        .transition(.opacity)
                } else {
                    BoardView(workspace: workspace, view: view)
                        .transition(.opacity)
                }
            } else if case let .failed(error) = workspace.phase {
                ContentUnavailableView {
                    Label("Offline", systemImage: "wifi.slash")
                } description: {
                    Text(error)
                } actions: {
                    Button("Try Again") { Task { await workspace.connect() } }
                }
            } else {
                VStack(spacing: 10) {
                    ProgressView().controlSize(.small)
                    Text("Syncing workspace…").font(.callout).foregroundStyle(.secondary)
                }
            }
        }
        .frame(maxWidth: .infinity, maxHeight: .infinity)
    }
}

/// No issues in the view, or none matching the filter.
private struct EmptyIssuesView: View {
    var search: String

    var body: some View {
        if search.isEmpty {
            ContentUnavailableView("No Issues", systemImage: "tray", description: Text("Issues in this view will show up here."))
        } else {
            ContentUnavailableView.search(text: search)
        }
    }
}
