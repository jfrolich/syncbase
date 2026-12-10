import AppKit
import SwiftUI

@main
struct BudgetPlannerApp: App {
    @NSApplicationDelegateAdaptor private var delegate: AppDelegate

    var body: some Scene {
        WindowGroup("Budget Planner") {
            RootView()
                .frame(minWidth: 980, minHeight: 600)
        }
        .defaultSize(width: 1480, height: 900)
        .windowToolbarStyle(.unified)
        .commands { PlannerCommands() }
    }
}

final class AppDelegate: NSObject, NSApplicationDelegate {
    func applicationDidFinishLaunching(_: Notification) {
        // `swift run` starts a bare executable: make it a regular app with a Dock icon and menus.
        NSApp.setActivationPolicy(.regular)
        NSApp.activate(ignoringOtherApps: true)
        switch LaunchOptions.value("--appearance") {
        case "dark": NSApp.appearance = NSAppearance(named: .darkAqua)
        case "light": NSApp.appearance = NSAppearance(named: .aqua)
        default: break
        }
    }

    func applicationShouldTerminateAfterLastWindowClosed(_: NSApplication) -> Bool { true }
}

/// `--room <url>` opens a room at launch, `--user <handle>` picks who you are,
/// `--appearance light|dark` overrides the system appearance.
enum LaunchOptions {
    static func value(_ name: String) -> String? {
        let args = ProcessInfo.processInfo.arguments
        guard let i = args.firstIndex(of: name), i + 1 < args.count else { return nil }
        return args[i + 1]
    }
}

// MARK: - Session

/// A window's room: which one is open, and as whom.
@MainActor
@Observable
final class Session {
    private(set) var planner: Planner?
    var me: String {
        didSet { UserDefaults.standard.set(me, forKey: "user") }
    }
    var opening = false
    var error: String?
    var showOpenSheet = false
    private(set) var recent: [String] = UserDefaults.standard.stringArray(forKey: "recentRooms") ?? []

    static let examples = URL(string: "https://examples.syncbase.org/spreadsheet/")!

    init() {
        me = LaunchOptions.value("--user") ?? UserDefaults.standard.string(forKey: "user") ?? "marcus"
    }

    /// A hosted room's base URL from what was pasted: a room link (with or without `?user=`) or its id.
    static func roomURL(_ text: String) -> URL? {
        let s = text.trimmingCharacters(in: .whitespacesAndNewlines)
        if !s.contains("/"), !s.isEmpty { return examples.appendingPathComponent("r/\(s)/") }
        guard var c = URLComponents(string: s), c.scheme?.hasPrefix("http") == true,
              let r = c.path.range(of: #"/r/[^/]+"#, options: .regularExpression)
        else { return nil }
        c.path = String(c.path[..<r.upperBound]) + "/"
        c.query = nil
        c.fragment = nil
        return c.url
    }

    func open(_ room: URL) {
        planner?.close()
        error = nil
        do {
            let p = try Planner(room: room, me: me)
            planner = p
            recent = [room.absoluteString] + recent.filter { $0 != room.absoluteString }.prefix(7)
            UserDefaults.standard.set(recent, forKey: "recentRooms")
            Task { await p.start() }
        } catch {
            self.error = String(describing: error)
        }
    }

    /// A fresh demo room: `/spreadsheet/` redirects to a newly seeded one.
    func newRoom() {
        opening = true
        error = nil
        Task {
            defer { opening = false }
            do {
                let (_, resp) = try await URLSession.shared.data(from: Self.examples)
                guard let url = resp.url, let room = Self.roomURL(url.absoluteString) else {
                    error = "The server did not open a room."
                    return
                }
                open(room)
            } catch {
                self.error = error.localizedDescription
            }
        }
    }

    func switchUser(_ handle: String) {
        guard handle != me else { return }
        me = handle
        if let room = planner?.room { open(room) }
    }

    func close() {
        planner?.close()
        planner = nil
    }
}

struct RootView: View {
    @State private var session = Session()

    var body: some View {
        Group {
            if let planner = session.planner {
                PlannerView(session: session, planner: planner)
                    .id(ObjectIdentifier(planner))
            } else {
                WelcomeView(session: session)
            }
        }
        .focusedSceneValue(\.session, session)
        .sheet(isPresented: $session.showOpenSheet) { OpenRoomSheet(session: session) }
        .task {
            if let arg = LaunchOptions.value("--room"), let room = Session.roomURL(arg) { session.open(room) }
        }
    }
}

// MARK: - Focused values for the menu bar

extension FocusedValues {
    @Entry var session: Session?
    @Entry var planner: Planner?
}

struct PlannerCommands: Commands {
    @FocusedValue(\.session) private var session
    @FocusedValue(\.planner) private var planner

    var body: some Commands {
        CommandGroup(replacing: .newItem) {
            Button("New Budget Room") { session?.newRoom() }
                .keyboardShortcut("n")
                .disabled(session == nil)
            Button("Open Room…") { session?.showOpenSheet = true }
                .keyboardShortcut("o")
                .disabled(session == nil)
            Divider()
            Button("Copy Room Link") {
                guard let room = planner?.room else { return }
                NSPasteboard.general.clearContents()
                NSPasteboard.general.setString(room.absoluteString, forType: .string)
            }
            .keyboardShortcut("c", modifiers: [.command, .shift])
            .disabled(planner == nil)
            Button("Open in Browser") {
                if let p = planner { NSWorkspace.shared.open(webURL(p.room, as: p.me == "elena" ? "marcus" : "elena")) }
            }
            .keyboardShortcut("b", modifiers: [.command, .shift])
            .disabled(planner == nil)
            Divider()
            Button("Close Room") { session?.close() }
                .keyboardShortcut("w", modifiers: [.command, .shift])
                .disabled(planner == nil)
        }
        CommandGroup(after: .textEditing) {
            Button("Find Lines") { planner?.searchRequest += 1 }
                .keyboardShortcut("f")
                .disabled(planner == nil)
        }
        CommandMenu("Sheet") {
            Button("Add Line") { planner?.addLine() }
                .keyboardShortcut("n", modifiers: [.command, .option])
            Button("Edit Cell") { if let p = planner, let cell = p.active { p.startEdit(cell) } }
                .disabled(planner?.active == nil || planner?.editing != nil)
            Button(planner?.inspectorShown == true ? "Hide Comments & Notes" : "Show Comments & Notes") { planner?.inspectorShown.toggle() }
                .keyboardShortcut("i", modifiers: [.command, .option])
            Divider()
            Button("Increase by 1,000") { planner?.nudge(1000) }
                .keyboardShortcut("]")
                .disabled(!isQuarter)
            Button("Decrease by 1,000") { planner?.nudge(-1000) }
                .keyboardShortcut("[")
                .disabled(!isQuarter)
            Divider()
            Button("Show All Lines") { planner?.filter = .all }
                .keyboardShortcut("0")
            Divider()
            Button(planner?.online == false ? "Reconnect" : "Work Offline") { planner?.toggleOnline() }
                .keyboardShortcut("o", modifiers: [.command, .shift])
        }
        CommandMenu("What-If") {
            ForEach(Array(scenarios.enumerated()), id: \.element.id) { i, sc in
                Toggle(sc.label, isOn: Binding(get: { planner?.scenario?.scenario.id == sc.id }, set: { _ in planner?.run(sc) }))
                    .keyboardShortcut(KeyEquivalent(Character("\(i + 1)")))
            }
            Divider()
            Button("Commit to Sheet") { planner?.commitScenario() }
                .keyboardShortcut(.return)
                .disabled(planner?.scenario == nil)
            Button("Discard Preview") { planner?.discardScenario() }
                .keyboardShortcut(.delete, modifiers: [.command, .shift])
                .disabled(planner?.scenario == nil)
        }
    }

    private var isQuarter: Bool {
        if case .quarter = planner?.active?.col { return true }
        return false
    }
}
