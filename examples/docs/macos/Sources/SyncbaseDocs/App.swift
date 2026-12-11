import AppKit
import SwiftUI
import Syncbase

@main
struct SyncbaseDocsApp: App {
    @NSApplicationDelegateAdaptor private var delegate: AppDelegate

    var body: some Scene {
        WindowGroup("Syncbase Docs") {
            RootView()
                .frame(minWidth: 960, minHeight: 620)
        }
        .defaultSize(width: 1380, height: 860)
        .windowToolbarStyle(.unified)
        .commands { DocsMenuCommands() }
    }
}

final class AppDelegate: NSObject, NSApplicationDelegate {
    func applicationDidFinishLaunching(_: Notification) {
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

/// CLI options:
/// - `--room <url>`: open a room directly at launch
/// - `--user <handle>`: sign in as `alice`, `bob`, or `carol`
/// - `--page <pageId>`: select a specific page on launch
/// - `--appearance light|dark`: override appearance
enum LaunchOptions {
    static func value(_ name: String) -> String? {
        let args = ProcessInfo.processInfo.arguments
        guard let i = args.firstIndex(of: name), i + 1 < args.count else { return nil }
        return args[i + 1]
    }
}

// MARK: - Session

@MainActor
@Observable
final class Session {
    private(set) var store: DocsStore?
    var me: String {
        didSet { UserDefaults.standard.set(me, forKey: "docs.user") }
    }
    var opening = false
    var error: String?
    var showOpenSheet = false
    private(set) var recent: [String] = UserDefaults.standard.stringArray(forKey: "docs.recentRooms") ?? []

    static let examples = URL(string: "https://examples.syncbase.org/docs/")!

    init() {
        me = LaunchOptions.value("--user") ?? UserDefaults.standard.string(forKey: "docs.user") ?? defaultUser
    }

    struct ParsedLink {
        let room: URL
        let pageId: String?
        let user: String?
    }

    /// Parse a pasted hosted room link (with optional `/page/<id>` and `?user=`), a local dev URL, or a bare room id.
    static func parseRoomAndUser(_ text: String) -> ParsedLink? {
        let s = text.trimmingCharacters(in: .whitespacesAndNewlines)
        guard !s.isEmpty else { return nil }
        if !s.contains("/") {
            return ParsedLink(room: examples.appendingPathComponent("r/\(s)/"), pageId: nil, user: nil)
        }
        guard var c = URLComponents(string: s), c.scheme?.hasPrefix("http") == true else { return nil }
        let user = c.queryItems?.first(where: { $0.name == "user" })?.value
        var pageId: String?
        if let pageRange = c.path.range(of: #"/page/([^/]+)"#, options: .regularExpression) {
            let segment = String(c.path[pageRange])
            pageId = String(segment.dropFirst("/page/".count))
        }
        if let r = c.path.range(of: #"/r/[^/]+"#, options: .regularExpression) {
            c.path = String(c.path[..<r.upperBound]) + "/"
        } else {
            // Local dev server (e.g. http://127.0.0.1:8893/)
            c.path = c.path.replacingOccurrences(of: #"/page/.*$"#, with: "", options: .regularExpression)
            if !c.path.hasSuffix("/") { c.path += "/" }
        }
        c.query = nil
        c.fragment = nil
        guard let url = c.url else { return nil }
        return ParsedLink(room: url, pageId: pageId, user: user)
    }

    func open(_ room: URL, initialPageId: String? = nil) {
        store?.close()
        error = nil
        do {
            let s = try DocsStore(room: room, me: me, initialPageId: initialPageId)
            store = s
            recent = [room.absoluteString] + recent.filter { $0 != room.absoluteString }.prefix(7)
            UserDefaults.standard.set(recent, forKey: "docs.recentRooms")
            Task { await s.start() }
        } catch {
            self.error = String(describing: error)
        }
    }

    /// Open a fresh seeded demo room: `/docs/` redirects to `/docs/r/<room>/`.
    func newRoom() {
        opening = true
        error = nil
        Task {
            defer { opening = false }
            do {
                let (_, resp) = try await URLSession.shared.data(from: Self.examples)
                guard let url = resp.url, let parsed = Self.parseRoomAndUser(url.absoluteString) else {
                    error = "The server did not open a docs room."
                    return
                }
                open(parsed.room)
            } catch {
                self.error = error.localizedDescription
            }
        }
    }

    func switchUser(_ handle: String) {
        guard handle != me else { return }
        let currentPage = store?.selectedPageId
        me = handle
        if let room = store?.room {
            open(room, initialPageId: currentPage)
        }
    }

    func close() {
        store?.close()
        store = nil
    }
}

// MARK: - Root & Workspace Layout

struct RootView: View {
    @State private var session = Session()
    @State private var editorController = EditorController()

    var body: some View {
        Group {
            if let store = session.store {
                WorkspaceView(session: session, store: store, editorController: editorController)
                    .id(ObjectIdentifier(store))
            } else {
                WelcomeView(session: session)
            }
        }
        .focusedSceneValue(\.session, session)
        .focusedSceneValue(\.store, session.store)
        .focusedSceneValue(\.editorController, editorController)
        .sheet(isPresented: $session.showOpenSheet) { OpenRoomSheet(session: session) }
        .task {
            if let arg = LaunchOptions.value("--room"), let parsed = Session.parseRoomAndUser(arg) {
                if LaunchOptions.value("--user") == nil, let u = parsed.user {
                    session.me = u
                }
                session.open(parsed.room, initialPageId: LaunchOptions.value("--page") ?? parsed.pageId)
            }
        }
    }
}

struct WorkspaceView: View {
    let session: Session
    @Bindable var store: DocsStore
    let editorController: EditorController

    var body: some View {
        NavigationSplitView {
            SidebarView(session: session, store: store)
                .navigationSplitViewColumnWidth(min: 220, ideal: 256, max: 320)
        } detail: {
            HSplitView {
                PageEditorView(store: store, editorController: editorController)
                    .frame(minWidth: 520, maxWidth: .infinity, maxHeight: .infinity)

                if store.commentsOpen {
                    CommentsInspectorView(store: store)
                        .frame(minWidth: 260, idealWidth: 300, maxWidth: 360)
                }
            }
        }
        .toolbar {
            ToolbarItem(placement: .navigation) {
                BreadcrumbToolbarItem(store: store)
            }

            ToolbarItemGroup(placement: .primaryAction) {
                // Readers currently on this page
                if !store.currentPageReaders.isEmpty {
                    HStack(spacing: -5) {
                        ForEach(store.currentPageReaders.prefix(4), id: \.self) { handle in
                            let person = personOf(handle)
                            Avatar(person: person, size: 22)
                                .overlay(Circle().strokeBorder(Theme.canvas, lineWidth: 1.5))
                                .help("\(person.name) is reading")
                        }
                    }
                    .padding(.trailing, 4)
                }

                // View-only indicator for guests (Carol)
                if !store.canEdit {
                    HStack(spacing: 4) {
                        Image(systemName: "eye")
                            .font(.system(size: 11))
                        Text("View only")
                            .font(.system(size: 11.5, weight: .medium))
                    }
                    .foregroundStyle(Theme.warning)
                    .padding(.horizontal, 8)
                    .padding(.vertical, 4)
                    .background(Theme.warning.opacity(0.12), in: Capsule())
                }

                // Online / Offline sync toggle
                Button {
                    store.toggleOnline()
                } label: {
                    HStack(spacing: 5) {
                        Circle()
                            .fill(syncDotColor)
                            .frame(width: 7, height: 7)
                        Text(syncLabel)
                            .font(.system(size: 11.5, weight: .medium))
                    }
                }
                .help(store.online ? "Connected · click to work offline" : "Offline · click to reconnect")

                // Comments toggle button
                Button {
                    store.commentsOpen.toggle()
                } label: {
                    HStack(spacing: 4) {
                        Image(systemName: "bubble.left")
                        if !store.openComments.isEmpty {
                            Text("\(store.openComments.count)")
                                .font(.system(size: 11.5, weight: .semibold, design: .rounded))
                        }
                    }
                }
                .help(store.commentsOpen ? "Hide Comments (⌥⌘I)" : "Show Comments (⌥⌘I)")

                // Writing Assistant menu (named overlay)
                Menu {
                    Section("Propose edits in a private overlay") {
                        ForEach(AssistantAction.allCases) { action in
                            Button {
                                store.runAssistant(action)
                            } label: {
                                Label(action.label, systemImage: action.systemImage)
                            }
                        }
                    }
                } label: {
                    HStack(spacing: 5) {
                        Image(systemName: "sparkles")
                            .foregroundStyle(Theme.purple)
                        Text("Assistant")
                            .font(.system(size: 12, weight: .medium))
                    }
                }
                .disabled(!store.canEdit || store.liveSelectedPage == nil)
                .help(store.canEdit ? "Writing Assistant (staged in a private overlay)" : "Guests cannot edit pages")
            }
        }
        .navigationTitle("")
        .sheet(isPresented: $store.searchPaletteOpen) {
            SearchPaletteSheet(store: store)
        }
    }

    private var syncDotColor: Color {
        if !store.online { return Theme.textFaint }
        switch store.client.connectionState {
        case .connected: return store.client.pendingCount > 0 ? Theme.warning : Theme.success
        case .connecting, .reconnecting: return Theme.warning
        case .disconnected: return Theme.textFaint
        }
    }

    private var syncLabel: String {
        if !store.online { return "Offline" }
        let pending = store.client.pendingCount
        switch store.client.connectionState {
        case .connected: return pending > 0 ? "Saving (\(pending))" : "Synced"
        case .connecting: return "Connecting"
        case .reconnecting: return "Reconnecting"
        case .disconnected: return "Offline"
        }
    }
}

private struct BreadcrumbToolbarItem: View {
    let store: DocsStore

    var body: some View {
        if let page = store.shownPage {
            let space = store.space(for: page.spaceId)
            let ancestors = store.ancestors(of: page)
            HStack(spacing: 5) {
                if let space {
                    Text("\(space.icon) \(space.name)")
                        .font(.system(size: 12.5))
                        .foregroundStyle(Theme.textMuted)
                }
                ForEach(ancestors) { ancestor in
                    Image(systemName: "chevron.right")
                        .font(.system(size: 9.5, weight: .semibold))
                        .foregroundStyle(Theme.textFaint)
                    Button(ancestor.title.isEmpty ? "Untitled" : ancestor.title) {
                        store.selectedPageId = ancestor.id
                    }
                    .buttonStyle(.plain)
                    .font(.system(size: 12.5))
                    .foregroundStyle(Theme.textMuted)
                }
                Image(systemName: "chevron.right")
                    .font(.system(size: 9.5, weight: .semibold))
                    .foregroundStyle(Theme.textFaint)
                Text(page.title.isEmpty ? "Untitled" : page.title)
                    .font(.system(size: 12.5, weight: .semibold))
                    .foregroundStyle(Theme.textPrimary)
                    .lineLimit(1)
            }
        }
    }
}

// MARK: - Focused Values & macOS Menu Bar Commands

extension FocusedValues {
    @Entry var session: Session?
    @Entry var store: DocsStore?
    @Entry var editorController: EditorController?
}

struct DocsMenuCommands: Commands {
    @FocusedValue(\.session) private var session
    @FocusedValue(\.store) private var store
    @FocusedValue(\.editorController) private var editorController

    var body: some Commands {
        CommandGroup(replacing: .newItem) {
            Button("New Docs Room") { session?.newRoom() }
                .keyboardShortcut("n")
                .disabled(session == nil)
            Button("Open Room…") { session?.showOpenSheet = true }
                .keyboardShortcut("o")
                .disabled(session == nil)
            Divider()
            Button("New Page") {
                if let store, let spaceId = store.liveSelectedPage?.spaceId ?? store.spaces.first?.id {
                    store.createPage(spaceId: spaceId)
                }
            }
            .keyboardShortcut("n", modifiers: [.command, .option])
            .disabled(store?.canEdit != true)
            Divider()
            Button("Copy Room Link") {
                guard let store else { return }
                NSPasteboard.general.clearContents()
                NSPasteboard.general.setString(webURL(store.room, pageId: store.selectedPageId, as: store.me).absoluteString, forType: .string)
                store.showToast("Room URL copied")
            }
            .keyboardShortcut("c", modifiers: [.command, .shift])
            .disabled(store == nil)
            Button("Open in Browser") {
                guard let store else { return }
                let other = personas.first { $0.handle != store.me }?.handle ?? defaultUser
                NSWorkspace.shared.open(webURL(store.room, pageId: store.selectedPageId, as: other))
            }
            .keyboardShortcut("b", modifiers: [.command, .shift])
            .disabled(store == nil)
            Divider()
            Button("Close Room") { session?.close() }
                .keyboardShortcut("w", modifiers: [.command, .shift])
                .disabled(store == nil)
        }

        CommandGroup(after: .textEditing) {
            Button("Search Pages…") { store?.searchPaletteOpen.toggle() }
                .keyboardShortcut("k")
                .disabled(store == nil)
        }

        CommandMenu("Format") {
            Button("Bold") { editorController?.toggleMark("bold") }
                .keyboardShortcut("b")
                .disabled(store?.isCurrentPageEditable != true)
            Button("Italic") { editorController?.toggleMark("italic") }
                .keyboardShortcut("i")
                .disabled(store?.isCurrentPageEditable != true)
            Button("Inline Code") { editorController?.toggleMark("code") }
                .keyboardShortcut("e")
                .disabled(store?.isCurrentPageEditable != true)
            Divider()
            Button("Heading 2") { editorController?.toggleBlock(.heading(2)) }
                .keyboardShortcut("2", modifiers: [.command, .option])
                .disabled(store?.isCurrentPageEditable != true)
            Button("Heading 3") { editorController?.toggleBlock(.heading(3)) }
                .keyboardShortcut("3", modifiers: [.command, .option])
                .disabled(store?.isCurrentPageEditable != true)
            Button("Bullet List") { editorController?.toggleBlock(.bulletList) }
                .keyboardShortcut("7", modifiers: [.command, .shift])
                .disabled(store?.isCurrentPageEditable != true)
            Button("Numbered List") { editorController?.toggleBlock(.orderedList) }
                .keyboardShortcut("8", modifiers: [.command, .shift])
                .disabled(store?.isCurrentPageEditable != true)
            Button("Blockquote") { editorController?.toggleBlock(.blockquote) }
                .keyboardShortcut("'", modifiers: [.command, .shift])
                .disabled(store?.isCurrentPageEditable != true)
        }

        CommandMenu("Page") {
            Button("Publish Page") { store?.publishCurrentPage() }
                .keyboardShortcut("p", modifiers: [.command, .shift])
                .disabled(store?.isCurrentPageEditable != true)
            Button(store?.commentsOpen == true ? "Hide Comments" : "Show Comments") { store?.commentsOpen.toggle() }
                .keyboardShortcut("i", modifiers: [.command, .option])
                .disabled(store == nil)
            Divider()
            Menu("Writing Assistant") {
                ForEach(AssistantAction.allCases) { action in
                    Button(action.label) { store?.runAssistant(action) }
                }
            }
            .disabled(store?.canEdit != true || store?.liveSelectedPage == nil)
            Button("Accept Proposal") { store?.acceptProposal() }
                .disabled(store?.activeProposal?.phase != .ready)
            Button("Discard Proposal") { store?.discardProposal() }
                .disabled(store?.activeProposal == nil)
            Divider()
            Menu("Switch User") {
                ForEach(personas) { p in
                    Button("\(p.name) (\(p.access))") { session?.switchUser(p.handle) }
                }
            }
            .disabled(session == nil)
            Divider()
            Button(store?.online == false ? "Reconnect" : "Work Offline") { store?.toggleOnline() }
                .keyboardShortcut("o", modifiers: [.command, .shift])
                .disabled(store == nil)
        }
    }
}
