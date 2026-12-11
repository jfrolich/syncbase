import AppKit
import SwiftUI

@main
struct SyncbaseCanvasApp: App {
    @NSApplicationDelegateAdaptor private var delegate: AppDelegate

    var body: some Scene {
        WindowGroup("Syncbase Canvas", id: "board", for: URL.self) { $room in
            BoardWindow(room: $room)
        }
        .defaultSize(width: 1320, height: 840)
        .windowToolbarStyle(.unified)
        .commands { BoardCommands() }

        Settings { SettingsView() }
    }
}

final class AppDelegate: NSObject, NSApplicationDelegate {
    func applicationDidFinishLaunching(_ notification: Notification) {
        // Run as a regular app (with a Dock icon) also when started with `swift run`.
        NSApp.setActivationPolicy(.regular)
        NSApp.activate(ignoringOtherApps: true)
    }
}

/// The signed-in demo user (`?user=` on the web).
enum Identity {
    static let key = "handle"
    static let fallback = "ben"
}

/// `--room <url>` opens that board in the first window; `--user <handle>` picks who you appear as.
@MainActor
enum LaunchArguments {
    private static var roomUsed = false

    static func value(_ flag: String) -> String? {
        let args = CommandLine.arguments
        guard let i = args.firstIndex(of: flag), i + 1 < args.count else { return nil }
        return args[i + 1]
    }

    static func takeRoom() -> URL? {
        guard !roomUsed else { return nil }
        roomUsed = true
        return value("--room").flatMap(roomURL(from:))
    }
}

/// Recently opened rooms, newest first.
enum Recents {
    static let key = "recentRooms"

    static func list(_ raw: String) -> [URL] {
        raw.split(separator: "\n").compactMap { URL(string: String($0)) }
    }

    static func adding(_ url: URL, to raw: String) -> String {
        ([url] + list(raw).filter { $0 != url }).prefix(6).map(\.absoluteString).joined(separator: "\n")
    }
}

// MARK: - Window

struct BoardWindow: View {
    @Binding var room: URL?
    @AppStorage(Identity.key) private var handle = Identity.fallback
    @AppStorage(Recents.key) private var recents = ""

    var body: some View {
        Group {
            if let room {
                BoardScreen(room: room, handle: handle)
                    .id("\(room.absoluteString)|\(handle)")
                    .onAppear { recents = Recents.adding(room, to: recents) }
            } else {
                WelcomeView(room: $room)
            }
        }
        .onAppear {
            if let user = LaunchArguments.value("--user") { handle = user }
            if room == nil, let url = LaunchArguments.takeRoom() { room = url }
        }
    }
}

struct BoardScreen: View {
    @State private var model: BoardModel
    @State private var showInspector = true
    @State private var sidebar = NavigationSplitViewVisibility.all

    init(room: URL, handle: String) {
        // The lockfile ships with the app; failing to read it is a build error, not a runtime state.
        _model = State(initialValue: try! BoardModel(roomURL: room, handle: handle))
    }

    var body: some View {
        NavigationSplitView(columnVisibility: $sidebar) {
            BoardSidebar(model: model)
                .navigationSplitViewColumnWidth(min: 200, ideal: 240, max: 320)
        } detail: {
            ZStack {
                if model.ready {
                    CanvasView(model: model)
                        .overlay(alignment: .bottom) {
                            if model.proposal != nil { ProposalBar(model: model).padding(.bottom, 22).transition(.move(edge: .bottom).combined(with: .opacity)) }
                        }
                        .overlay(alignment: .top) {
                            if model.tool == .connect { ConnectHint(started: model.connectFrom != nil).padding(.top, 14) }
                        }
                        .animation(.snappy, value: model.proposal == nil)
                } else if let error = model.openError {
                    ContentUnavailableView {
                        Label("Can't Open Board", systemImage: "wifi.exclamationmark")
                    } description: {
                        Text(error).textSelection(.enabled)
                    } actions: {
                        Button("Try Again") { Task { await model.open() } }
                    }
                } else {
                    ProgressView("Opening board…").controlSize(.large)
                }
            }
            .frame(minWidth: 520, minHeight: 400)
            // The board runs under a translucent toolbar, so the title bar is not a separate band.
            .ignoresSafeArea(.container, edges: .top)
            .toolbarBackground(.hidden, for: .windowToolbar)
        }
        .inspector(isPresented: $showInspector) {
            BoardInspector(model: model)
                .inspectorColumnWidth(300)
        }
        .navigationTitle(model.ready ? model.boardTitle : "Syncbase Canvas")
        .navigationSubtitle(subtitle)
        .toolbar { BoardToolbar(model: model, showInspector: $showInspector) }
        .focusedSceneValue(\.board, model)
        .focusedSceneValue(\.inspectorShown, $showInspector)
        .task { await model.open() }
        .onDisappear { model.close() }
    }

    private var subtitle: String {
        let room = model.roomURL.lastPathComponent
        switch model.client.connectionState {
        case .connected: return "\(room) · Live"
        case .connecting: return "\(room) · Connecting…"
        default: return "\(room) · Offline"
        }
    }
}

struct ConnectHint: View {
    let started: Bool

    var body: some View {
        Label(started ? "Now click the node to connect to" : "Click a node, then another to connect them",
              systemImage: "point.topleft.down.to.point.bottomright.curvepath")
            .font(.callout)
            .padding(.horizontal, 14)
            .padding(.vertical, 8)
            .background(.regularMaterial, in: Capsule())
            .shadow(color: .black.opacity(0.12), radius: 8, y: 3)
    }
}

// MARK: - Toolbar

struct BoardToolbar: ToolbarContent {
    @Bindable var model: BoardModel
    @Binding var showInspector: Bool

    var body: some ToolbarContent {
        ToolbarItem(placement: .principal) {
            Picker("Tool", selection: $model.tool) {
                ForEach(Tool.allCases) { t in
                    Label(t.label, systemImage: t.symbol).tag(t).help("\(t.label) (\(t.key))")
                }
            }
            .pickerStyle(.segmented)
            .labelStyle(.iconOnly)
            .disabled(!model.ready || model.locked)
        }
        ToolbarItemGroup(placement: .primaryAction) {
            StickyColorMenu(model: model)
            Menu {
                Section(model.selection.count >= 2 ? "Lay out the \(model.selection.count) selected items" : "Lay out the board") {
                    ForEach(LayoutKind.allCases) { k in
                        Button { model.runLayout(k) } label: { Label(k.label, systemImage: k.symbol) }
                    }
                }
            } label: {
                Label("Ask AI", systemImage: "sparkles")
            }
            .help("Ask the layout assistant for a proposal")
            .disabled(!model.ready || model.proposal != nil)
        }
        ToolbarItem(placement: .primaryAction) { Facepile(model: model) }
        ToolbarItemGroup(placement: .primaryAction) {
            ZoomMenu(model: model)
            ShareLink(item: model.roomURL) { Label("Share", systemImage: "square.and.arrow.up") }
                .help("Share this board's link")
            Button { showInspector.toggle() } label: { Label("Inspector", systemImage: "sidebar.trailing") }
                .help("Show or hide the inspector (⌥⌘I)")
        }
    }
}

/// The color new stickies get, shown as a swatch (menu labels in a toolbar are templates,
/// so a symbol would lose its color).
struct StickyColorMenu: View {
    @Bindable var model: BoardModel

    var body: some View {
        Menu {
            Picker("New Sticky Color", selection: $model.stickyColor) {
                ForEach(NodeColor.allCases) { c in
                    Label { Text(c.label) } icon: { Image(nsImage: c.swatch) }.tag(c)
                }
            }
            .pickerStyle(.inline)
        } label: {
            Label { Text("Sticky Color") } icon: { Image(nsImage: model.stickyColor.swatch) }
        }
        .help("Color of new stickies")
    }
}

struct ZoomMenu: View {
    let model: BoardModel

    var body: some View {
        Menu {
            Button("Zoom In") { model.zoom(by: 1.25, animated: true) }
            Button("Zoom Out") { model.zoom(by: 1 / 1.25, animated: true) }
            Button("Actual Size") { model.actualSize() }
            Divider()
            Button("Zoom to Fit") { model.fit(animated: true) }
        } label: {
            Text("\(model.zoomPercent)%").monospacedDigit().frame(minWidth: 40)
        }
        .help("Zoom")
    }
}

/// Who else is on the board.
struct Facepile: View {
    let model: BoardModel

    var body: some View {
        let people = model.people
        HStack(spacing: -6) {
            ForEach(people.prefix(4)) { p in
                Avatar(name: p.name, color: p.color, size: 22)
                    .overlay(Circle().stroke(Color(nsColor: .windowBackgroundColor), lineWidth: 2))
                    .help("\(p.name) is here")
                    .transition(.scale(scale: 0.4).combined(with: .opacity))
            }
            Avatar(name: model.me.name, color: model.me.color, size: 22)
                .overlay(Circle().stroke(Color(nsColor: .windowBackgroundColor), lineWidth: 2))
                .help("You: \(model.me.name)")
        }
        .padding(.horizontal, 4)
        .animation(.snappy, value: people)
    }
}

// MARK: - Proposal bar

struct ProposalBar: View {
    @Bindable var model: BoardModel

    var body: some View {
        if let p = model.proposal {
            HStack(spacing: 12) {
                ZStack {
                    Circle().fill(Color.aiGradient).frame(width: 26, height: 26)
                    Image(systemName: "sparkles").font(.system(size: 12, weight: .bold)).foregroundStyle(.white)
                        .symbolEffect(.pulse, isActive: p.status == .thinking)
                }
                VStack(alignment: .leading, spacing: 1) {
                    Text(p.status == .thinking ? "Thinking about \(p.kind.label.lowercased())…" : p.status == .accepting ? "Applying…" : p.kind.verb)
                        .font(.system(size: 13, weight: .semibold))
                    Text(p.status == .thinking ? "The proposal lands in a private overlay" : "\(model.proposalChanges) changes in overlay “\(p.name)”")
                        .font(.system(size: 11)).foregroundStyle(.secondary)
                }
                if p.status == .ready {
                    Picker("View", selection: Binding(get: { model.showLive }, set: { if $0 != model.showLive { model.toggleProposalView() } })) {
                        Text("Proposal").tag(false)
                        Text("Live").tag(true)
                    }
                    .pickerStyle(.segmented)
                    .labelsHidden()
                    .frame(width: 150)
                    .help("Compare with the live board (P)")
                }
                Button("Discard") { model.discardProposal() }
                    .help("Discard the proposal (Esc)")
                Button("Accept") { model.acceptProposal() }
                    .buttonStyle(.borderedProminent)
                    .help("Apply the proposal to the board (Return)")
                    .disabled(p.status != .ready)
            }
            .controlSize(.regular)
            .padding(.leading, 10)
            .padding(.trailing, 12)
            .padding(.vertical, 9)
            .background(.regularMaterial, in: RoundedRectangle(cornerRadius: 14, style: .continuous))
            .overlay(RoundedRectangle(cornerRadius: 14, style: .continuous).stroke(Color.canvasAccent.opacity(0.35), lineWidth: 1))
            .shadow(color: .black.opacity(0.18), radius: 16, y: 6)
        }
    }
}

// MARK: - Commands

private struct BoardKey: FocusedValueKey { typealias Value = BoardModel }
private struct InspectorKey: FocusedValueKey { typealias Value = Binding<Bool> }

extension FocusedValues {
    var board: BoardModel? {
        get { self[BoardKey.self] }
        set { self[BoardKey.self] = newValue }
    }

    var inspectorShown: Binding<Bool>? {
        get { self[InspectorKey.self] }
        set { self[InspectorKey.self] = newValue }
    }
}

struct BoardCommands: Commands {
    @FocusedValue(\.board) private var model
    @FocusedValue(\.inspectorShown) private var inspector
    @Environment(\.openWindow) private var openWindow

    var body: some Commands {
        SidebarCommands()
        InspectorCommands()
        CommandGroup(replacing: .newItem) {
            Button("New Board") {
                Task { if let url = try? await freshRoom() { openWindow(value: url) } }
            }
            .keyboardShortcut("n")
            Button("New Window") { openWindow(id: "board") }
                .keyboardShortcut("n", modifiers: [.command, .shift])
        }
        CommandGroup(after: .newItem) {
            Divider()
            Button("Copy Board Link") {
                guard let model else { return }
                NSPasteboard.general.clearContents()
                NSPasteboard.general.setString(model.roomURL.absoluteString, forType: .string)
            }
            .keyboardShortcut("c", modifiers: [.command, .shift])
            .disabled(model == nil)
            Button("Open in Browser") { if let model { NSWorkspace.shared.open(model.roomURL) } }
                .disabled(model == nil)
        }
        CommandGroup(after: .toolbar) {
            Button("Zoom In") { model?.zoom(by: 1.25, animated: true) }.keyboardShortcut("=")
            Button("Zoom Out") { model?.zoom(by: 1 / 1.25, animated: true) }.keyboardShortcut("-")
            Button("Actual Size") { model?.actualSize() }.keyboardShortcut("0")
            Button("Zoom to Fit") { model?.fit(animated: true) }.keyboardShortcut("1")
            Divider()
            Button(inspector?.wrappedValue == true ? "Hide Inspector" : "Show Inspector") { inspector?.wrappedValue.toggle() }
                .keyboardShortcut("i", modifiers: [.command, .option])
                .disabled(inspector == nil)
            Divider()
        }
        CommandMenu("Arrange") {
            Button("Bring to Front") { model.map { $0.restack($0.selection, front: true) } }
                .keyboardShortcut("f", modifiers: [.command, .option, .shift])
                .disabled(model?.selection.isEmpty ?? true)
            Button("Send to Back") { model.map { $0.restack($0.selection, front: false) } }
                .keyboardShortcut("b", modifiers: [.command, .option, .shift])
                .disabled(model?.selection.isEmpty ?? true)
            Divider()
            Menu("Align") {
                ForEach(AlignEdge.allCases, id: \.self) { e in Button(e.label) { model?.align(e) } }
            }
            .disabled((model?.selection.count ?? 0) < 2)
            Menu("Color") {
                ForEach(NodeColor.allCases) { c in Button(c.label) { model?.recolor(c) } }
            }
            .disabled(model?.selection.isEmpty ?? true)
            Divider()
            Menu("Ask AI to Lay Out") {
                ForEach(LayoutKind.allCases) { k in Button(k.label) { model?.runLayout(k) } }
            }
            .disabled(model == nil || model?.proposal != nil)
            Button("Accept Proposal") { model?.acceptProposal() }
                .disabled(model?.proposal?.status != .ready)
            Button("Discard Proposal") { model?.discardProposal() }
                .disabled(model?.proposal == nil)
        }
    }
}

// MARK: - Settings

struct SettingsView: View {
    @AppStorage(Identity.key) private var handle = Identity.fallback

    var body: some View {
        Form {
            Section {
                IdentityPicker(handle: $handle)
                Text("Others see your cursor and selection with this name and color. Open boards reconnect as the new person.")
                    .font(.callout).foregroundStyle(.secondary)
            }
        }
        .formStyle(.grouped)
        .frame(width: 440)
        .fixedSize()
    }
}

struct IdentityPicker: View {
    @Binding var handle: String

    var body: some View {
        Picker("Appear as", selection: $handle) {
            ForEach(Person.demo) { p in
                Text(p.name).tag(p.handle)
            }
        }
    }
}
