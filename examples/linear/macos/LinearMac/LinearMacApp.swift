import Syncbase
import SwiftUI

@main
struct LinearMacApp: App {
    @State private var loader = WorkspaceLoader()

    var body: some Scene {
        Window("Linear", id: "main") {
            Group {
                if let workspace = loader.workspace {
                    ContentView(workspace: workspace)
                } else {
                    BootView(error: loader.error) { Task { await loader.load() } }
                }
            }
            .frame(minWidth: 900, minHeight: 560)
            .task { await loader.load() }
        }
        .defaultSize(width: 1240, height: 760)
        .defaultPosition(.center)
        .windowToolbarStyle(.unified)
        .commands { AppCommands(workspace: loader.workspace) }
    }
}

/// Opens the workspace once (its sync groups come from the server on a first launch).
@MainActor
@Observable
final class WorkspaceLoader {
    var workspace: Workspace?
    var error: String?

    func load() async {
        guard workspace == nil else { return }
        error = nil
        do {
            let ws = try await Workspace.open()
            workspace = ws
            await ws.connect()
        } catch {
            self.error = String(describing: error)
        }
    }
}

struct BootView: View {
    var error: String?
    var retry: () -> Void

    var body: some View {
        VStack(spacing: 14) {
            SyncbaseMark(size: 44)
            if let error {
                Text("Could not open the workspace").font(.headline)
                Text(error).font(.caption).foregroundStyle(.secondary).multilineTextAlignment(.center).frame(maxWidth: 420)
                Button("Try Again", action: retry).keyboardShortcut(.defaultAction)
            } else {
                ProgressView().controlSize(.small)
                Text("Syncing workspace").foregroundStyle(.secondary)
            }
        }
        .frame(maxWidth: .infinity, maxHeight: .infinity)
    }
}

/// Menu bar commands: the web app's shortcuts, as Mac menus.
struct AppCommands: Commands {
    var workspace: Workspace?

    var body: some Commands {
        CommandGroup(after: .textEditing) {
            Button("Filter Issues…") { workspace?.findRequests += 1 }
                .keyboardShortcut("f", modifiers: .command)
                .disabled(workspace == nil)
        }
        CommandGroup(after: .newItem) {
            Button("Command Menu…") { workspace?.showPalette.toggle() }
                .keyboardShortcut("k", modifiers: .command)
                .disabled(workspace == nil)
        }
        CommandGroup(before: .sidebar) {
            Picker("Layout", selection: Binding(
                get: { workspace?.layout ?? .list },
                set: { workspace?.layout = $0 }
            )) {
                Text("As List").tag(Layout.list).keyboardShortcut("1", modifiers: .command)
                Text("As Board").tag(Layout.board).keyboardShortcut("2", modifiers: .command)
            }
            .pickerStyle(.inline)
            .disabled(workspace == nil)
            Divider()
        }
        CommandMenu("Issue") {
            let issue = workspace?.selectedIssue
            Group {
            Menu("Status") {
                ForEach(Array(IssueStatus.shown.enumerated()), id: \.element) { index, status in
                    Button(status.label) { if let issue { workspace?.setStatus(issue, status) } }
                        .keyboardShortcut(KeyEquivalent(Character("\(index + 1)")), modifiers: [.command, .option])
                }
            }
            Menu("Priority") {
                ForEach(IssuePriority.allCases) { p in
                    Button(p.label) { if let issue { workspace?.setPriority(issue, p) } }
                        .keyboardShortcut(KeyEquivalent(Character("\(p.rawValue)")), modifiers: [.control])
                }
            }
            Divider()
            Button("Assign to Me") {
                if let issue, let me = workspace?.me { workspace?.setAssignee(issue, me.id) }
            }
            .keyboardShortcut("a", modifiers: [.command, .shift])
            Button("Unassign") { if let issue { workspace?.setAssignee(issue, "") } }
            Divider()
            Button("Increase Estimate") { if let issue { workspace?.setEstimate(issue, issue.estimate + 1) } }
                .keyboardShortcut("=", modifiers: [.option])
            Button("Decrease Estimate") { if let issue { workspace?.setEstimate(issue, issue.estimate - 1) } }
                .keyboardShortcut("-", modifiers: [.option])
            Divider()
            Button("Copy Identifier") {
                if let issue {
                    NSPasteboard.general.clearContents()
                    NSPasteboard.general.setString(issue.identifier, forType: .string)
                }
            }
            .keyboardShortcut("c", modifiers: [.command, .shift])
            Button("Close Issue") { workspace?.selectedIssueID = nil }
            }
            .disabled(issue == nil)
        }
    }
}
