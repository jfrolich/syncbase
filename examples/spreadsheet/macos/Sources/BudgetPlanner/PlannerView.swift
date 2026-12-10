import SwiftUI
import Syncbase

/// An open room: sidebar, KPI strip, what-if bar, the grid, and the line inspector.
struct PlannerView: View {
    let session: Session
    @Bindable var planner: Planner
    @FocusState private var searchFocused: Bool

    var body: some View {
        NavigationSplitView {
            Sidebar(planner: planner)
                .navigationSplitViewColumnWidth(min: 200, ideal: 232, max: 300)
        } detail: {
            detail
                .navigationTitle(planner.title)
                .navigationSubtitle(planner.filterTitle)
                .searchable(text: $planner.search, placement: .toolbar, prompt: "Search lines")
                .searchFocused($searchFocused)
                .onChange(of: planner.searchRequest) { _, _ in searchFocused = true }
                .toolbar { toolbar }
                .inspector(isPresented: $planner.inspectorShown) {
                    LineInspector(planner: planner)
                        .inspectorColumnWidth(min: 260, ideal: 300, max: 420)
                }
        }
        .focusedSceneValue(\.planner, planner)
        .onDisappear { planner.close() }
    }

    @ViewBuilder
    private var detail: some View {
        if let failure = planner.failure, !planner.ready {
            ContentUnavailableView {
                Label("Couldn’t open the room", systemImage: "wifi.exclamationmark")
            } description: {
                Text(failure).font(.caption).textSelection(.enabled)
            } actions: {
                Button("Try Again") { session.open(planner.room) }
            }
        } else if !planner.ready {
            ProgressView("Opening FY2026 Operating Plan…")
                .frame(maxWidth: .infinity, maxHeight: .infinity)
                .background(Theme.canvas)
        } else {
            let draft = planner.draft
            VStack(spacing: 0) {
                KPIStrip(planner: planner, draft: draft)
                AnalystBar(planner: planner)
                SheetGrid(planner: planner) { planner.searchRequest += 1 }
                    .overlay(alignment: .bottom) {
                        if let draft { ProposalBar(planner: planner, draft: draft).padding(.horizontal, 20) }
                    }
                StatusBar(planner: planner)
            }
            .animation(.snappy(duration: 0.2), value: planner.scenario?.overlay)
        }
    }

    @ToolbarContentBuilder
    private var toolbar: some ToolbarContent {
        ToolbarItem(placement: .navigation) {
            Text(Self.currency(planner))
                .font(.system(size: 10.5, weight: .semibold, design: .monospaced))
                .foregroundStyle(.secondary)
                .padding(.horizontal, 6)
                .padding(.vertical, 2)
                .overlay(Capsule().strokeBorder(Theme.lineStrong))
                .help("Amounts are in \(Self.currency(planner))")
        }
        ToolbarItemGroup(placement: .primaryAction) {
            Button { planner.addLine() } label: { Label("Add Line", systemImage: "plus") }
                .help("Add a line (⌥⌘N)")
            Menu {
                ForEach(scenarios) { sc in
                    Toggle(isOn: Binding(get: { planner.scenario?.scenario.id == sc.id }, set: { _ in planner.run(sc) })) {
                        Label(sc.label, systemImage: sc.symbol)
                    }
                }
                if planner.scenario != nil {
                    Divider()
                    Button("Commit to Sheet") { planner.commitScenario() }
                    Button("Discard Preview") { planner.discardScenario() }
                }
            } label: {
                Label("What-If", systemImage: "sparkles")
            }
            .help("What-if scenarios, previewed in an overlay before they are sent")
        }
        ToolbarItem(placement: .primaryAction) { PresenceStack(planner: planner) }
        ToolbarItem(placement: .primaryAction) { ConnectionButton(planner: planner) }
        ToolbarItem(placement: .primaryAction) { UserMenu(session: session) }
        ToolbarItem(placement: .primaryAction) {
            Button { planner.inspectorShown.toggle() } label: { Label("Comments", systemImage: "sidebar.right") }
                .help("Show the line’s notes and comments (⌥⌘I)")
        }
    }

    static func currency(_ planner: Planner) -> String { planner.workbook?.currency ?? "USD" }
}

/// Who else is in the sheet, and where.
private struct PresenceStack: View {
    let planner: Planner

    var body: some View {
        let byHandle = Dictionary(grouping: planner.peers, by: \.handle)
        HStack(spacing: -4) {
            ForEach(byHandle.keys.sorted(), id: \.self) { handle in
                let cursor = byHandle[handle]?.first { $0.cell != nil }
                let where_ = cursor?.cell.map { "\(cursor!.editing ? "editing" : "on") \($0.col.label)" } ?? "viewing"
                Avatar(person: person(handle), size: 22)
                    .padding(1.5)
                    .background(Circle().strokeBorder(person(handle).color, lineWidth: 1.5))
                    .help("\(person(handle).name) · \(where_)")
            }
        }
        .padding(.horizontal, 4)
    }
}

/// `● Live` with the count of unsent writes; clicking goes offline (edits keep applying and replay on reconnect).
private struct ConnectionButton: View {
    let planner: Planner

    var body: some View {
        let state = planner.client.connectionState
        let pending = planner.client.pendingCount
        let live = planner.online && state == .connected
        Button {
            planner.toggleOnline()
        } label: {
            HStack(spacing: 6) {
                Circle().fill(live ? Theme.success : planner.online ? Color.secondary : Theme.warning).frame(width: 7, height: 7)
                Text(!planner.online ? "Offline" : live ? "Live" : "Connecting")
                if pending > 0 {
                    Text("\(pending)")
                        .font(.system(size: 10, weight: .bold).monospacedDigit())
                        .foregroundStyle(.white)
                        .padding(.horizontal, 5)
                        .background(Theme.warning, in: Capsule())
                }
            }
            .font(.system(size: 12, weight: .medium))
            .padding(.horizontal, 4)
        }
        .help(planner.online ? "Work offline: edits keep applying and replay on reconnect (⇧⌘O)" : "Reconnect and send queued edits (⇧⌘O)")
    }
}

private struct UserMenu: View {
    let session: Session
    @State private var shown = false

    var body: some View {
        // A button with a popover rather than a menu: toolbar menus draw their label as a template image.
        Button { shown.toggle() } label: { Avatar(person: person(session.me), size: 24) }
            .buttonStyle(.plain)
            .help("Signed in as \(person(session.me).name)")
            .popover(isPresented: $shown, arrowEdge: .bottom) {
                VStack(alignment: .leading, spacing: 2) {
                    Text("Plan as").font(.system(size: 11, weight: .semibold)).foregroundStyle(.secondary).padding(.horizontal, 8)
                    ForEach(people) { p in
                        Button {
                            shown = false
                            session.switchUser(p.handle)
                        } label: {
                            HStack(spacing: 8) {
                                Avatar(person: p, size: 20)
                                Text(p.name)
                                Spacer(minLength: 16)
                                if p.handle == session.me { Image(systemName: "checkmark").foregroundStyle(brand) }
                            }
                            .padding(.horizontal, 8)
                            .frame(height: 28)
                            .contentShape(Rectangle())
                        }
                        .buttonStyle(.plain)
                    }
                    if let room = session.planner?.room {
                        Divider().padding(.vertical, 4)
                        Text("Open in the browser as").font(.system(size: 11, weight: .semibold)).foregroundStyle(.secondary).padding(.horizontal, 8)
                        HStack {
                            ForEach(people.filter { $0.handle != session.me }) { other in
                                Link(other.firstName, destination: webURL(room, as: other.handle))
                            }
                        }
                        .padding(.horizontal, 8)
                        .padding(.vertical, 4)
                    }
                }
                .padding(8)
                .frame(width: 240)
            }
    }
}

/// Shortcut hints and the room, at the bottom like the web app's footer.
private struct StatusBar: View {
    let planner: Planner

    var body: some View {
        HStack(spacing: 5) {
            Keycap("↑↓←→"); Text("move")
            Keycap("↩").padding(.leading, 6); Text("edit")
            Keycap("⇥").padding(.leading, 6); Text("next")
            Keycap("esc").padding(.leading, 6); Text("cancel")
            Keycap("["); Keycap("]"); Text("±1k")
            Keycap("⇧↩").padding(.leading, 6); Text("comments")
            Keycap("/").padding(.leading, 6); Text("search")
            Spacer(minLength: 12)
            Image(systemName: "square.stack.3d.up").font(.system(size: 10))
            Text("Every cell merges on its own")
            Text("·")
            Text(planner.room.lastPathComponent).font(.system(size: 11, design: .monospaced)).textSelection(.enabled)
        }
        .font(.system(size: 11))
        .foregroundStyle(.secondary)
        .lineLimit(1)
        .padding(.horizontal, 14)
        .frame(height: 30)
        .background(Theme.sunken)
        .overlay(alignment: .top) { Divider() }
    }
}

// MARK: - Opening a room

struct WelcomeView: View {
    @Bindable var session: Session
    @State private var link = ""

    var body: some View {
        HStack(spacing: 0) {
            VStack(spacing: 14) {
                Image(systemName: "tablecells.fill")
                    .font(.system(size: 44, weight: .medium))
                    .foregroundStyle(.white)
                    .frame(width: 84, height: 84)
                    .background(brand.gradient, in: RoundedRectangle(cornerRadius: 20))
                    .shadow(color: brand.opacity(0.35), radius: 14, y: 6)
                Text("Budget Planner").font(.system(size: 26, weight: .semibold))
                Text("A shared FY2026 operating plan, synced live with the web app through Syncbase.")
                    .multilineTextAlignment(.center)
                    .foregroundStyle(.secondary)
                    .frame(maxWidth: 320)
                Picker("Plan as", selection: $session.me) {
                    ForEach(people) { Text($0.name).tag($0.handle) }
                }
                .frame(width: 240)
                .padding(.top, 8)
            }
            .frame(maxWidth: .infinity, maxHeight: .infinity)

            Divider()

            VStack(alignment: .leading, spacing: 18) {
                Button {
                    session.newRoom()
                } label: {
                    HStack {
                        Image(systemName: "plus.rectangle.on.rectangle")
                        VStack(alignment: .leading, spacing: 2) {
                            Text("New Budget Room").fontWeight(.semibold)
                            Text("A freshly seeded room on examples.syncbase.org").font(.caption).foregroundStyle(.secondary)
                        }
                        Spacer()
                        if session.opening { ProgressView().controlSize(.small) }
                    }
                    .padding(10)
                    .contentShape(Rectangle())
                }
                .buttonStyle(.plain)
                .background(RoundedRectangle(cornerRadius: 10).fill(.background))
                .overlay(RoundedRectangle(cornerRadius: 10).strokeBorder(Theme.line))
                .keyboardShortcut(.defaultAction)

                VStack(alignment: .leading, spacing: 6) {
                    Text("Open a room from the web app").font(.system(size: 12, weight: .semibold)).foregroundStyle(.secondary)
                    HStack {
                        TextField("https://examples.syncbase.org/spreadsheet/r/…", text: $link)
                            .textFieldStyle(.roundedBorder)
                            .onSubmit(openLink)
                        Button("Open", action: openLink).disabled(Session.roomURL(link) == nil)
                    }
                }

                if !session.recent.isEmpty {
                    VStack(alignment: .leading, spacing: 4) {
                        Text("Recent rooms").font(.system(size: 12, weight: .semibold)).foregroundStyle(.secondary)
                        ForEach(session.recent, id: \.self) { r in
                            Button {
                                if let url = URL(string: r) { session.open(url) }
                            } label: {
                                Label(URL(string: r)?.lastPathComponent ?? r, systemImage: "clock")
                                    .font(.system(size: 12.5, design: .monospaced))
                            }
                            .buttonStyle(.link)
                        }
                    }
                }
                if let error = session.error {
                    Label(error, systemImage: "exclamationmark.triangle").foregroundStyle(Theme.danger).font(.caption)
                }
                Spacer()
            }
            .padding(28)
            .frame(width: 400)
            .frame(maxHeight: .infinity)
            .background(Theme.sunken)
        }
        .navigationTitle("Budget Planner")
    }

    private func openLink() {
        if let url = Session.roomURL(link) { session.open(url) }
    }
}

struct OpenRoomSheet: View {
    let session: Session
    @State private var link = ""
    @Environment(\.dismiss) private var dismiss

    var body: some View {
        VStack(alignment: .leading, spacing: 12) {
            Text("Open Budget Room").font(.headline)
            Text("Paste a room link from the web app, such as https://examples.syncbase.org/spreadsheet/r/20261210-abc/.")
                .font(.callout)
                .foregroundStyle(.secondary)
                .fixedSize(horizontal: false, vertical: true)
            TextField("Room link or id", text: $link).textFieldStyle(.roundedBorder).onSubmit(open)
            HStack {
                Spacer()
                Button("Cancel", role: .cancel) { dismiss() }.keyboardShortcut(.cancelAction)
                Button("Open", action: open).keyboardShortcut(.defaultAction).disabled(Session.roomURL(link) == nil)
            }
        }
        .padding(20)
        .frame(width: 460)
        .onAppear {
            if let s = NSPasteboard.general.string(forType: .string), Session.roomURL(s) != nil, s.contains("/r/") { link = s }
        }
    }

    private func open() {
        guard let url = Session.roomURL(link) else { return }
        dismiss()
        session.open(url)
    }
}
