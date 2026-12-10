import AppKit
import SwiftUI
import Syncbase

// MARK: - Sidebar

/// People on the board and an outline of its frames and notes.
struct BoardSidebar: View {
    @Bindable var model: BoardModel

    var body: some View {
        let nodes = model.ready ? model.ordered : []
        let frames = nodes.filter { $0.kind == .frame }.sorted { ($0.rect.minY, $0.rect.minX) < ($1.rect.minY, $1.rect.minX) }
        let items = nodes.filter { $0.kind != .frame }
        let inFrame = { (f: CanvasNode) in
            items.filter { f.rect.contains(CGPoint(x: $0.rect.midX, y: $0.rect.midY)) }
                .sorted { ($0.rect.minY, $0.rect.minX) < ($1.rect.minY, $1.rect.minX) }
        }
        let loose = items.filter { n in !frames.contains { $0.rect.contains(CGPoint(x: n.rect.midX, y: n.rect.midY)) } }
            .sorted { ($0.rect.minY, $0.rect.minX) < ($1.rect.minY, $1.rect.minX) }
        let peers = model.peers

        List(selection: Binding(get: { Set(model.selection) }, set: { ids in
            let picked = model.selection.filter(ids.contains) + ids.filter { !model.selection.contains($0) }.sorted()
            model.select(picked)
            if let last = picked.last { model.reveal(last) }
        })) {
            Section("People") {
                PersonRow(person: model.me, detail: "You", editing: nil)
                    .selectionDisabled()
                ForEach(peers) { p in
                    PersonRow(person: p.person, detail: p.cursor == nil ? "Away from the board" : "On the board",
                              editing: p.selection.first.flatMap { model.node($0)?.title })
                        .selectionDisabled()
                }
            }
            ForEach(frames) { f in
                Section {
                    OutlineRow(node: f).tag(f.id)
                    ForEach(inFrame(f)) { n in OutlineRow(node: n).padding(.leading, 12).tag(n.id) }
                }
            }
            if !loose.isEmpty {
                Section("On the Board") {
                    ForEach(loose) { n in OutlineRow(node: n).tag(n.id) }
                }
            }
        }
        .listStyle(.sidebar)
    }
}

struct PersonRow: View {
    let person: Person
    let detail: String
    let editing: String?

    var body: some View {
        HStack(spacing: 8) {
            Avatar(name: person.name, color: person.color, size: 20)
            VStack(alignment: .leading, spacing: 0) {
                Text(person.name).lineLimit(1)
                Text(editing.map { "Selected “\($0)”" } ?? detail)
                    .font(.caption).foregroundStyle(.secondary).lineLimit(1)
            }
        }
    }
}

struct OutlineRow: View {
    let node: CanvasNode

    var body: some View {
        HStack(spacing: 7) {
            Image(systemName: node.kind.symbol)
                .foregroundStyle(node.color.accent)
                .frame(width: 18)
            Text(node.title).lineLimit(1)
            Spacer(minLength: 4)
            if node.votes.value > 0 {
                Text("\(node.votes.value)")
                    .font(.caption.monospacedDigit())
                    .foregroundStyle(.secondary)
                    .padding(.horizontal, 6)
                    .background(Capsule().fill(.quaternary))
            }
        }
        .help(node.text)
    }
}

// MARK: - Inspector

struct BoardInspector: View {
    @Bindable var model: BoardModel

    var body: some View {
        Group {
            if !model.ready {
                Color.clear
            } else if let cid = model.selectedConnector, let c = model.connectors.first(where: { $0.id == cid }) {
                ConnectorInspector(model: model, connector: c)
            } else if model.selection.count == 1, let n = model.node(model.selection[0]) {
                NodeInspector(model: model, node: n).id(n.id)
            } else if model.selection.count > 1 {
                MultiInspector(model: model)
            } else {
                BoardInfoInspector(model: model)
            }
        }
        .formStyle(.grouped)
    }
}

struct ColorSwatches: View {
    let current: NodeColor?
    let pick: (NodeColor) -> Void

    var body: some View {
        HStack(spacing: 7) {
            ForEach(NodeColor.allCases) { c in
                Button { pick(c) } label: {
                    Circle()
                        .fill(c.accent.gradient)
                        .frame(width: 20, height: 20)
                        .overlay(Circle().stroke(Color.primary.opacity(0.12)))
                        .padding(2.5)
                        .overlay(Circle().stroke(current == c ? Color.canvasAccent : .clear, lineWidth: 2))
                }
                .buttonStyle(.plain)
                .help(c.label)
            }
        }
    }
}

struct NodeInspector: View {
    @Bindable var model: BoardModel
    let node: CanvasNode
    @State private var text = ""
    @FocusState private var editing: Bool

    var body: some View {
        let author = Person.forHandle(node.authorId.isEmpty ? "ada" : node.authorId)
        Form {
            Section {
                HStack(spacing: 10) {
                    Image(systemName: node.kind.symbol)
                        .font(.title3)
                        .foregroundStyle(node.color.accent)
                        .frame(width: 30, height: 30)
                        .background(RoundedRectangle(cornerRadius: 7).fill(node.color.accent.opacity(0.14)))
                    VStack(alignment: .leading, spacing: 1) {
                        Text(node.kind.label).font(.headline)
                        Text("Added by \(author.name)").font(.caption).foregroundStyle(.secondary)
                    }
                }
            }
            Section("Text") {
                TextField("Text", text: $text, axis: .vertical)
                    .lineLimit(3...8)
                    .labelsHidden()
                    .focused($editing)
                    .onSubmit { model.setText(node.id, text) }
                    .onChange(of: editing) { _, now in if !now { model.setText(node.id, text) } }
            }
            Section("Color") {
                ColorSwatches(current: node.color) { model.recolor($0) }
            }
            if node.kind == .sticky {
                Section("Votes") {
                    let mine = node.votes.contribution(of: model.me.handle) > 0
                    HStack {
                        Text("\(node.votes.value)").font(.title2.weight(.semibold).monospacedDigit())
                            .contentTransition(.numericText(value: Double(node.votes.value)))
                        Text(node.votes.value == 1 ? "vote" : "votes").foregroundStyle(.secondary)
                        Spacer()
                        Button { model.toggleVote(node.id) } label: {
                            Label(mine ? "Voted" : "+1", systemImage: mine ? "hand.thumbsup.fill" : "hand.thumbsup")
                        }
                        .buttonStyle(.bordered)
                        .tint(mine ? .accentColor : nil)
                    }
                    let voters = node.votes.p.keys.filter { node.votes.contribution(of: $0) > 0 }.sorted()
                    if !voters.isEmpty {
                        HStack(spacing: 4) {
                            ForEach(voters, id: \.self) { v in
                                let p = Person.forHandle(v)
                                Avatar(name: p.name, color: p.color, size: 18).help("\(p.name): \(node.votes.contribution(of: v))")
                            }
                        }
                    }
                }
            }
            Section("Position and Size") {
                GeometryFields(model: model, node: node)
            }
            Section {
                HStack {
                    Button { model.restack([node.id], front: true) } label: { Label("Bring to Front", systemImage: "square.3.layers.3d.top.filled") }
                    Button { model.restack([node.id], front: false) } label: { Label("Send to Back", systemImage: "square.3.layers.3d.bottom.filled") }
                }
                .labelStyle(.iconOnly)
                .help("Bring to front ( ] ) or send to back ( [ )")
                Button(role: .destructive) { model.deleteSelection() } label: { Label("Delete \(node.kind.label)", systemImage: "trash") }
            }
        }
        .onAppear { text = node.text }
        .onChange(of: node.text) { _, now in if !editing { text = now } }
    }
}

struct GeometryFields: View {
    let model: BoardModel
    let node: CanvasNode

    var body: some View {
        let r = model.liveRect(node.id) ?? node.rect
        Grid(alignment: .leading, horizontalSpacing: 10, verticalSpacing: 8) {
            GridRow {
                NumberField(label: "X", value: r.minX) { model.setGeometry(node.id, ["x": $0]) }
                NumberField(label: "Y", value: r.minY) { model.setGeometry(node.id, ["y": $0]) }
            }
            GridRow {
                NumberField(label: "W", value: r.width) { model.setGeometry(node.id, ["width": max(60, $0)]) }
                NumberField(label: "H", value: r.height) { model.setGeometry(node.id, ["height": max(60, $0)]) }
            }
        }
    }
}

struct NumberField: View {
    let label: String
    let value: Double
    let commit: (Double) -> Void
    @State private var draft: Double = 0

    var body: some View {
        HStack(spacing: 6) {
            Text(label).foregroundStyle(.secondary).font(.caption.weight(.medium)).frame(width: 12)
            TextField(label, value: $draft, format: .number.precision(.fractionLength(0)))
                .labelsHidden()
                .monospacedDigit()
                .onSubmit { commit(draft) }
        }
        .onAppear { draft = value }
        .onChange(of: value) { _, now in draft = now }
    }
}

struct MultiInspector: View {
    @Bindable var model: BoardModel

    var body: some View {
        let nodes = model.selection.compactMap(model.node)
        let colors = Set(nodes.map(\.color))
        Form {
            Section {
                Label("\(nodes.count) items selected", systemImage: "square.on.square.dashed").font(.headline)
            }
            Section("Color") {
                ColorSwatches(current: colors.count == 1 ? colors.first : nil) { model.recolor($0) }
            }
            Section("Align") {
                HStack {
                    ForEach(AlignEdge.allCases, id: \.self) { e in
                        Button { model.align(e) } label: { Image(systemName: e.symbol) }.help(e.label)
                    }
                }
            }
            Section("Ask AI") {
                ForEach(LayoutKind.allCases) { k in
                    Button { model.runLayout(k) } label: { Label(k.label, systemImage: k.symbol) }
                }
            }
            Section {
                HStack {
                    Button("Bring to Front") { model.restack(model.selection, front: true) }
                    Button("Send to Back") { model.restack(model.selection, front: false) }
                }
                Button(role: .destructive) { model.deleteSelection() } label: { Label("Delete \(nodes.count) Items", systemImage: "trash") }
            }
        }
    }
}

struct ConnectorInspector: View {
    @Bindable var model: BoardModel
    let connector: CanvasConnector
    @State private var label = ""

    var body: some View {
        Form {
            Section {
                Label("Connector", systemImage: "point.topleft.down.to.point.bottomright.curvepath").font(.headline)
                LabeledContent("From", value: model.node(connector.from)?.title ?? "–")
                LabeledContent("To", value: model.node(connector.to)?.title ?? "–")
            }
            Section("Label") {
                TextField("Label", text: $label, prompt: Text("No label"))
                    .labelsHidden()
                    .onSubmit { model.updateConnector(connector.id, ["label": .string(label)]) }
            }
            Section("Line") {
                Picker("Style", selection: Binding(get: { connector.dashed }, set: { model.updateConnector(connector.id, ["style": $0 ? "dashed" : "solid"]) })) {
                    Text("Solid").tag(false)
                    Text("Dashed").tag(true)
                }
                .pickerStyle(.segmented)
                .labelsHidden()
            }
            Section {
                Button(role: .destructive) { model.deleteSelection() } label: { Label("Delete Connector", systemImage: "trash") }
            }
        }
        .onAppear { label = connector.label }
        .onChange(of: connector.id) { _, _ in label = connector.label }
    }
}

struct BoardInfoInspector: View {
    @Bindable var model: BoardModel
    @State private var title = ""

    var body: some View {
        let nodes = model.nodes
        Form {
            Section("Board") {
                TextField("Title", text: $title)
                    .onSubmit { model.updateBoard(["title": .string(title)]) }
                Picker("Background", selection: Binding(get: { model.background }, set: { model.updateBoard(["background": .string($0)]) })) {
                    Text("Dots").tag("dots")
                    Text("Grid").tag("grid")
                    Text("Plain").tag("plain")
                }
                LabeledContent("Stickies", value: "\(nodes.filter { $0.kind == .sticky }.count)")
                LabeledContent("Cards", value: "\(nodes.filter { $0.kind == .card }.count)")
                LabeledContent("Frames", value: "\(nodes.filter { $0.kind == .frame }.count)")
            }
            Section("Room") {
                Text(model.roomURL.absoluteString)
                    .font(.callout.monospaced())
                    .textSelection(.enabled)
                    .lineLimit(2)
                Button {
                    NSPasteboard.general.clearContents()
                    NSPasteboard.general.setString(model.roomURL.absoluteString, forType: .string)
                } label: { Label("Copy Link", systemImage: "link") }
                Button { NSWorkspace.shared.open(model.roomURL) } label: { Label("Open in Browser", systemImage: "safari") }
            }
            Section("Sync") {
                LabeledContent("Connection") {
                    HStack(spacing: 6) {
                        Circle().fill(model.client.connectionState == .connected ? Color.green : .orange).frame(width: 7, height: 7)
                        Text(model.client.connectionState.rawValue.capitalized)
                    }
                }
                LabeledContent("Server sequence", value: "\(model.client.headSeq)")
                LabeledContent("Unconfirmed writes", value: "\(model.client.pendingCount)")
                LabeledContent("Signed in as", value: model.me.name)
            }
            Section {
                Text("Double-click the board to add a sticky. Drag to move, two fingers to pan, pinch to zoom. Select two or more items and ask AI to lay them out.")
                    .font(.callout)
                    .foregroundStyle(.secondary)
            }
        }
        .onAppear { title = model.boardTitle }
        .onChange(of: model.boardTitle) { _, now in title = now }
    }
}

// MARK: - Welcome

struct WelcomeView: View {
    @Binding var room: URL?
    @AppStorage(Identity.key) private var handle = Identity.fallback
    @AppStorage(Recents.key) private var recents = ""
    @State private var link = ""
    @State private var creating = false
    @State private var error: String?

    var body: some View {
        VStack(spacing: 0) {
            VStack(spacing: 22) {
                ZStack {
                    RoundedRectangle(cornerRadius: 18, style: .continuous).fill(Color.aiGradient).frame(width: 72, height: 72)
                        .shadow(color: Color(hex: 0x7C5CFF).opacity(0.4), radius: 14, y: 6)
                    Image(systemName: "note.text").font(.system(size: 32, weight: .semibold)).foregroundStyle(.white)
                }
                VStack(spacing: 6) {
                    Text("Syncbase Canvas").font(.largeTitle.weight(.bold))
                    Text("A multiplayer whiteboard on examples.syncbase.org. The browser and this Mac edit the same board, live.")
                        .multilineTextAlignment(.center)
                        .foregroundStyle(.secondary)
                        .frame(maxWidth: 380)
                }
                Button {
                    Task {
                        creating = true
                        defer { creating = false }
                        do { room = try await freshRoom() } catch { self.error = "Couldn't create a board: \(error.localizedDescription)" }
                    }
                } label: {
                    HStack {
                        if creating { ProgressView().controlSize(.small) }
                        Text("New Board")
                    }
                    .frame(width: 240)
                }
                .buttonStyle(.borderedProminent)
                .controlSize(.large)
                .keyboardShortcut(.defaultAction)
                .disabled(creating)

                HStack(spacing: 8) {
                    TextField("Paste a board link", text: $link, prompt: Text("https://examples.syncbase.org/canvas/r/…"))
                        .textFieldStyle(.roundedBorder)
                        .onSubmit(openLink)
                    Button("Open", action: openLink).disabled(link.isEmpty)
                }
                .frame(width: 400)
                if let error { Text(error).font(.callout).foregroundStyle(.red) }

                IdentityPicker(handle: $handle)
                    .frame(width: 240)
            }
            .padding(.top, 48)

            let recent = Recents.list(recents)
            if !recent.isEmpty {
                VStack(alignment: .leading, spacing: 6) {
                    Text("Recent Boards").font(.headline).padding(.leading, 4)
                    ForEach(recent, id: \.self) { url in
                        Button { room = url } label: {
                            HStack {
                                Image(systemName: "rectangle.on.rectangle").foregroundStyle(.secondary)
                                Text(url.lastPathComponent).font(.body.monospaced())
                                Spacer()
                                Image(systemName: "chevron.right").foregroundStyle(.tertiary)
                            }
                            .contentShape(Rectangle())
                            .padding(.vertical, 6)
                            .padding(.horizontal, 10)
                        }
                        .buttonStyle(.plain)
                        .background(RoundedRectangle(cornerRadius: 8).fill(.quaternary.opacity(0.5)))
                    }
                }
                .frame(width: 400)
                .padding(.top, 30)
            }
            Spacer(minLength: 24)
        }
        .frame(minWidth: 560, maxWidth: .infinity, minHeight: 560, maxHeight: .infinity)
        .background(Color.canvasBackground)
        .navigationTitle("Syncbase Canvas")
    }

    private func openLink() {
        if let url = roomURL(from: link) { room = url } else { error = "That isn't a canvas room link (…/canvas/r/<room>/)." }
    }
}
