import AppKit
import SwiftUI

private let rowHeight: CGFloat = 34
private let numberWidth: CGFloat = 38
private let commentsWidth: CGFloat = 42

/// The budget grid: a keyboard-driven sheet of lines by quarter, like a Numbers table. Each
/// cell commits on its own, others' selected cells show in their color, and a previewed
/// what-if scenario shows its changes over the live values.
struct SheetGrid: View {
    @Bindable var planner: Planner
    var focusSearch: () -> Void
    @FocusState private var focused: Bool

    var body: some View {
        let lines = planner.lines
        let draft = planner.draft
        let peers = planner.peers.filter { $0.cell != nil }
        GeometryReader { geo in
            // Narrow (the inspector is open): tighter columns, so FY total and status stay in view.
            let compact = geo.size.width < numberWidth + Column.all.map(\.width).reduce(0, +) + commentsWidth + 210
            let fixed = numberWidth + Column.all.map { $0.width(compact: compact) }.reduce(0, +) + commentsWidth
            let itemWidth = max(compact ? 150 : 210, geo.size.width - fixed)
            ScrollViewReader { proxy in
                ScrollView([.vertical, .horizontal]) {
                    LazyVStack(alignment: .leading, spacing: 0, pinnedViews: [.sectionHeaders, .sectionFooters]) {
                        Section {
                            ForEach(Array(lines.enumerated()), id: \.element.id) { i, line in
                                LineRow(
                                    planner: planner, line: line, index: i, draft: draft?[line.id],
                                    peers: peers.filter { $0.cell?.row == line.id }, itemWidth: itemWidth,
                                    onClick: click
                                )
                                .id(line.id)
                                .zIndex(planner.editing?.cell.row == line.id ? 1 : 0)
                            }
                            addLineRow
                        } header: {
                            HeaderRow(itemWidth: itemWidth)
                        } footer: {
                            TotalsRow(lines: lines, draft: draft, itemWidth: itemWidth)
                        }
                    }
                    // A two-axis scroll view centers short content: keep the sheet at the top.
                    .frame(width: itemWidth + fixed)
                    .frame(minHeight: geo.size.height, alignment: .top)
                }
                .scrollIndicators(.automatic)
                .environment(\.compactGrid, compact)
                .onChange(of: planner.active) { _, cell in
                    guard let cell else { return }
                    withAnimation(.easeOut(duration: 0.12)) { proxy.scrollTo(cell.row) }
                }
            }
        }
        .background(Theme.canvas)
        .focusable()
        .focused($focused)
        .focusEffectDisabled()
        .onKeyPress(phases: [.down, .repeat], action: key)
        .onChange(of: planner.editing == nil) { _, done in if done { focused = true } }
        .onAppear { focused = true }
        .overlay {
            if lines.isEmpty, !planner.search.isEmpty {
                ContentUnavailableView.search(text: planner.search)
            }
        }
    }

    private var addLineRow: some View {
        Button {
            planner.addLine()
        } label: {
            Label("Add line", systemImage: "plus")
                .font(.system(size: 12.5, weight: .medium))
                .padding(.horizontal, 10)
                .padding(.vertical, 5)
                .contentShape(Rectangle())
        }
        .buttonStyle(.borderless)
        .foregroundStyle(.secondary)
        .padding(.leading, numberWidth + 4)
        .frame(height: 40)
        .frame(maxWidth: .infinity, alignment: .leading)
        .help("Add a line (⌥⌘N)")
    }

    private func click(_ cell: CellRef) {
        if let e = planner.editing, e.cell != cell { planner.finishEdit(commit: true) }
        planner.active = cell
        focused = true
        if NSApp.currentEvent?.clickCount == 2 { planner.startEdit(cell) }
    }

    /// Spreadsheet keys: arrows move, Return edits, typing replaces, Tab and Return commit and move.
    private func key(_ press: KeyPress) -> KeyPress.Result {
        let shift = press.modifiers.contains(.shift)
        let command = press.modifiers.contains(.command)
        let isBacktab = press.key == .tab && shift || press.characters == "\u{19}"

        // An enum cell edits in its option list; text and number cells edit in a field that has focus.
        if let e = planner.editing {
            guard let options = e.cell.col.options else { return .ignored }
            switch press.key {
            case .downArrow, .upArrow:
                var next = e
                next.index = (e.index + (press.key == .downArrow ? 1 : options.count - 1)) % options.count
                planner.editing = next
            case .return, .space: planner.finishEdit(commit: true)
            case .tab: planner.finishEdit(commit: true, move: (0, isBacktab ? -1 : 1))
            case .escape: planner.finishEdit(commit: false)
            default: return .ignored
            }
            return .handled
        }
        if command {
            switch press.key {
            case .upArrow: planner.move(-1000, 0)
            case .downArrow: planner.move(1000, 0)
            case .leftArrow: planner.move(0, -100)
            case .rightArrow: planner.move(0, 100)
            default: return .ignored
            }
            return .handled
        }
        guard let active = planner.active else {
            if [.downArrow, .rightArrow, .return, .tab].contains(press.key) { planner.move(0, 0); return .handled }
            if press.characters == "/" { focusSearch(); return .handled }
            return .ignored
        }
        switch press.key {
        case .upArrow: planner.move(-1, 0)
        case .downArrow: planner.move(1, 0)
        case .leftArrow: planner.move(0, -1)
        case .rightArrow: planner.move(0, 1)
        case .tab: planner.move(0, isBacktab ? -1 : 1, wrap: true)
        case .home: planner.move(0, -100)
        case .end: planner.move(0, 100)
        case .return where shift: planner.inspectorShown.toggle()
        case .return:
            if active.col == .total { planner.move(1, 0) } else { planner.startEdit(active) }
        case .space where active.col.options != nil: planner.startEdit(active)
        case .escape: planner.active = nil
        case .delete, .deleteForward: planner.clearCell()
        default:
            if isBacktab { planner.move(0, -1, wrap: true); return .handled }
            let chars = press.characters
            if chars == "/" { focusSearch(); return .handled }
            if case .quarter = active.col, chars == "]" || chars == "[" {
                planner.nudge(chars == "]" ? 1000 : -1000)
                return .handled
            }
            guard chars.count == 1, let ch = chars.first, !ch.isNewline, ch.unicodeScalars.allSatisfy({ $0.value >= 32 && $0.value < 0xF700 }),
                  active.col == .item || active.col.isNumeric, active.col != .total
            else { return .ignored }
            planner.startEdit(active, typed: chars)
        }
        return .handled
    }
}

// MARK: - Rows

private extension EnvironmentValues {
    @Entry var compactGrid = false
}

private struct HeaderRow: View {
    let itemWidth: CGFloat
    @Environment(\.compactGrid) private var compact

    var body: some View {
        HStack(spacing: 0) {
            Color.clear.frame(width: numberWidth)
            ForEach(Column.all, id: \.self) { col in
                Group {
                    if compact, col == .owner { Image(systemName: "person").help("Owner") } else { Text(col.label) }
                }
                    .padding(.horizontal, 10)
                    .lineLimit(1)
                    .frame(width: col == .item ? itemWidth : col.width(compact: compact), alignment: col.isNumeric ? .trailing : .leading)
                    .overlay(alignment: .trailing) { if col == .item { Theme.line.frame(width: 1) } }
            }
            Color.clear.frame(width: commentsWidth)
        }
        .font(.system(size: 12, weight: .medium))
        .foregroundStyle(.secondary)
        .frame(height: 30)
        .background(Theme.sunken)
        .overlay(alignment: .bottom) { Theme.lineStrong.frame(height: 1) }
    }
}

private struct TotalsRow: View {
    let lines: [BudgetLine]
    let draft: [String: BudgetLine]?
    let itemWidth: CGFloat
    @Environment(\.compactGrid) private var compact

    var body: some View {
        let live = Planner.totals(lines)
        let proposed = draft.map { d in Planner.totals(lines.map { d[$0.id] ?? $0 }) }
        HStack(spacing: 0) {
            Color.clear.frame(width: numberWidth)
            HStack(spacing: 4) {
                Text("Total").fontWeight(.semibold)
                Text("· \(lines.count) \(lines.count == 1 ? "line" : "lines")").foregroundStyle(.secondary)
            }
            .padding(.horizontal, 10)
            .frame(width: itemWidth, alignment: .leading)
            .overlay(alignment: .trailing) { Theme.line.frame(width: 1) }
            ForEach(Column.all.filter { $0 != .item }, id: \.self) { col in
                Group {
                    switch col {
                    case let .quarter(q): totalCell(live.q(q), proposed?.q(q)).lineLimit(1)
                    case .total: totalCell(live.total, proposed?.total).lineLimit(1)
                    default: Color.clear
                    }
                }
                .frame(width: col.width(compact: compact), alignment: .trailing)
            }
            Color.clear.frame(width: commentsWidth)
        }
        .font(.system(size: 13, weight: .semibold).monospacedDigit())
        .frame(height: 36)
        .background(Theme.sunken)
        .overlay(alignment: .top) { Theme.lineStrong.frame(height: 1) }
    }

    @ViewBuilder
    private func totalCell(_ live: Double, _ proposed: Double?) -> some View {
        Group {
            if let proposed, proposed != live {
                Text(amount(proposed)).foregroundStyle(Theme.accentText)
            } else {
                Text(amount(live))
            }
        }
        .padding(.horizontal, 10)
    }
}

private struct LineRow: View {
    let planner: Planner
    let line: BudgetLine
    let index: Int
    let draft: BudgetLine?
    let peers: [PeerCursor]
    let itemWidth: CGFloat
    let onClick: (CellRef) -> Void
    @State private var hovering = false
    @Environment(\.compactGrid) private var compact

    var body: some View {
        let activeRow = planner.active?.row == line.id
        HStack(spacing: 0) {
            // Row number, or the first peer's color when someone is on this line.
            Group {
                if let peer = peers.first {
                    Circle().fill(person(peer.handle).color).frame(width: 7, height: 7)
                } else {
                    Text("\(index + 1)")
                        .font(.system(size: 11.5).monospacedDigit())
                        .foregroundStyle(activeRow ? AnyShapeStyle(brand) : AnyShapeStyle(.tertiary))
                        .fontWeight(activeRow ? .semibold : .regular)
                }
            }
            .frame(width: numberWidth, height: rowHeight)

            ForEach(Column.all, id: \.self) { col in
                let cell = CellRef(row: line.id, col: col)
                CellView(
                    planner: planner, line: line, col: col, proposed: draft,
                    peers: peers.filter { $0.cell?.col == col }
                )
                .frame(width: col == .item ? itemWidth : col.width(compact: compact), height: rowHeight)
                .overlay(alignment: .trailing) { if col == .item { Theme.line.frame(width: 1) } }
                .contentShape(Rectangle())
                .onTapGesture { onClick(cell) }
                .zIndex(planner.editing?.cell == cell ? 1 : 0)
            }

            CommentsButton(planner: planner, rowId: line.id)
                .frame(width: commentsWidth, height: rowHeight)
        }
        .background(activeRow ? brand.opacity(0.06) : hovering ? Theme.shade.opacity(0.6) : Color.clear)
        .overlay(alignment: .bottom) { Theme.line.frame(height: 1) }
        .onHover { hovering = $0 }
        .contextMenu { LineMenu(planner: planner, line: line) }
    }
}

/// The right-click menu of a line.
struct LineMenu: View {
    let planner: Planner
    let line: BudgetLine

    var body: some View {
        Button("Show Comments & Notes") {
            planner.active = CellRef(row: line.id, col: planner.active?.col ?? .item)
            planner.inspectorShown = true
        }
        Divider()
        Picker("Status", selection: Binding(get: { line.status }, set: { s in
            planner.setStatus(s, of: line.id)
        })) {
            ForEach(statuses, id: \.self) { Text($0.capitalized).tag($0) }
        }
        Picker("Owner", selection: Binding(get: { line.owner }, set: { o in
            _ = try? planner.client.update(BudgetLine.modelName, id: line.id, fields: ["owner": .string(o)])
        })) {
            ForEach(people) { Text($0.name).tag($0.handle) }
        }
        Divider()
        Button("Delete Line", role: .destructive) { planner.deleteLine(line.id) }
    }
}

private struct CommentsButton: View {
    let planner: Planner
    let rowId: String

    var body: some View {
        let n = planner.commentCount(rowId)
        let open = planner.inspectorShown && planner.active?.row == rowId
        Button {
            if open { planner.inspectorShown = false } else {
                planner.active = CellRef(row: rowId, col: planner.active?.row == rowId ? planner.active!.col : .item)
                planner.inspectorShown = true
            }
        } label: {
            HStack(spacing: 3) {
                Image(systemName: n > 0 ? "bubble.left.fill" : "bubble.left")
                    .font(.system(size: 11))
                if n > 0 { Text("\(n)").font(.system(size: 11, weight: .medium).monospacedDigit()) }
            }
            .foregroundStyle(open ? AnyShapeStyle(brand) : n > 0 ? AnyShapeStyle(.secondary) : AnyShapeStyle(.quaternary))
            .frame(width: commentsWidth, height: rowHeight)
            .contentShape(Rectangle())
        }
        .buttonStyle(.plain)
        .help(n == 0 ? "Comment on this line" : "\(n) comment\(n == 1 ? "" : "s")")
    }
}

// MARK: - Cells

private struct CellView: View {
    let planner: Planner
    let line: BudgetLine
    let col: Column
    let proposed: BudgetLine?
    let peers: [PeerCursor]

    var body: some View {
        let cell = CellRef(row: line.id, col: col)
        let isActive = planner.active == cell
        let editing = planner.editing.flatMap { $0.cell == cell ? $0 : nil }
        let changed = proposed.map { $0.value(col) != line.value(col) } ?? false
        let peer = peers.first

        ZStack(alignment: col.isNumeric ? .trailing : .leading) {
            if col == .total { Theme.shade }
            if changed { brand.opacity(0.1) }

            if let editing, col.options == nil {
                CellTextField(
                    text: Binding(get: { planner.editing?.draft ?? "" }, set: { planner.editing?.draft = $0 }),
                    selectAll: !editing.typed, numeric: col.isNumeric
                ) { commit, move in
                    planner.finishEdit(commit: commit, move: move)
                }
                .padding(.horizontal, 10)
            } else if changed, let proposed {
                // The proposed value, with the live one struck through above it.
                VStack(alignment: col.isNumeric ? .trailing : .leading, spacing: 0) {
                    Text(plain(line))
                        .font(.system(size: 9.5).monospacedDigit())
                        .strikethrough()
                        .foregroundStyle(.secondary)
                    CellContent(line: proposed, col: col).foregroundStyle(Theme.accentText).fontWeight(.semibold)
                }
                .lineLimit(1)
                .padding(.horizontal, 10)
                .help("Was \(plain(line))")
            } else {
                CellContent(line: line, col: col).padding(.horizontal, 10)
            }
        }
        .frame(maxWidth: .infinity, maxHeight: .infinity, alignment: col.isNumeric ? .trailing : .leading)
        .overlay {
            if let peer, !isActive {
                Rectangle().strokeBorder(person(peer.handle).color, lineWidth: 2)
            }
        }
        .overlay {
            if isActive {
                Rectangle().strokeBorder(brand, lineWidth: 2)
                    .background(editing != nil ? Theme.canvas.opacity(0.0) : Color.clear)
                    .shadow(color: editing != nil ? .black.opacity(0.15) : .clear, radius: 6, y: 2)
            }
        }
        .overlay(alignment: .topTrailing) {
            if let peer {
                PeerBadge(peer: peer, others: peers.count - 1).offset(x: -2, y: -8)
            }
        }
        .overlay(alignment: col == .status ? .topTrailing : .topLeading) {
            if let editing, let options = col.options {
                OptionList(col: col, options: options, index: editing.index) { i in
                    planner.editing?.index = i
                    planner.finishEdit(commit: true)
                }
                .offset(y: rowHeight + 2)
            } else if let editing, col.isNumeric, !editing.typed || !editing.draft.isEmpty {
                AmountHint().offset(y: rowHeight + 2)
            }
        }
    }

    /// The struck-through "before" of a what-if change.
    private func plain(_ l: BudgetLine) -> String {
        switch col {
        case let .quarter(q): amount(l.quarter(q))
        case .total: amount(l.total)
        case .owner: person(l.owner).firstName
        case .status: l.status.capitalized
        default: l.text(col)
        }
    }
}

/// A cell's value, drawn like the web app's.
struct CellContent: View {
    let line: BudgetLine
    let col: Column
    @Environment(\.compactGrid) private var compact

    var body: some View {
        switch col {
        case .item:
            if line.item.isEmpty {
                Text("Untitled line").foregroundStyle(.tertiary).lineLimit(1)
            } else {
                Text(line.item).lineLimit(1).truncationMode(.tail)
            }
        case .department:
            HStack(spacing: 7) {
                Circle().fill(departmentColor(line.department)).frame(width: 7, height: 7)
                Text(line.department).lineLimit(1)
            }
        case .category:
            Text(line.category)
                .font(.system(size: 11.5))
                .foregroundStyle(.secondary)
                .padding(.horizontal, 6)
                .padding(.vertical, 1.5)
                .overlay(RoundedRectangle(cornerRadius: 5).strokeBorder(Theme.lineStrong))
        case .owner:
            HStack(spacing: 6) {
                Avatar(person: person(line.owner), size: 18)
                if !compact { Text(person(line.owner).firstName).lineLimit(1) }
            }
        case let .quarter(q):
            Text(amount(line.quarter(q))).monospacedDigit()
        case .total:
            Text(amount(line.total)).monospacedDigit().fontWeight(.semibold)
        case .status:
            StatusPill(status: line.status)
        }
    }
}

/// The name of someone else on a cell, in their color.
private struct PeerBadge: View {
    let peer: PeerCursor
    let others: Int

    var body: some View {
        HStack(spacing: 3) {
            if peer.editing { Image(systemName: "pencil").font(.system(size: 8, weight: .bold)) }
            Text(person(peer.handle).firstName + (others > 0 ? " +\(others)" : ""))
        }
        .font(.system(size: 9.5, weight: .semibold))
        .foregroundStyle(.white)
        .padding(.horizontal, 5)
        .padding(.vertical, 1.5)
        .background(person(peer.handle).color, in: RoundedRectangle(cornerRadius: 3))
        .fixedSize()
        .allowsHitTesting(false)
    }
}

/// The options of an enum cell, below it like a pop-up menu.
private struct OptionList: View {
    let col: Column
    let options: [String]
    let index: Int
    let pick: (Int) -> Void

    var body: some View {
        VStack(alignment: .leading, spacing: 1) {
            ForEach(Array(options.enumerated()), id: \.offset) { i, opt in
                HStack(spacing: 7) {
                    switch col {
                    case .owner:
                        Avatar(person: person(opt), size: 16)
                        Text(person(opt).name)
                    case .department:
                        Circle().fill(departmentColor(opt)).frame(width: 7, height: 7)
                        Text(opt)
                    case .status:
                        StatusPill(status: opt)
                    default:
                        Text(opt)
                    }
                    Spacer(minLength: 12)
                }
                .font(.system(size: 13))
                .padding(.horizontal, 8)
                .frame(height: 26)
                .background(i == index ? brand.opacity(0.16) : .clear, in: RoundedRectangle(cornerRadius: 5))
                .contentShape(Rectangle())
                .onTapGesture { pick(i) }
            }
        }
        .padding(5)
        .frame(width: 200)
        .background(.regularMaterial, in: RoundedRectangle(cornerRadius: 8))
        .overlay(RoundedRectangle(cornerRadius: 8).strokeBorder(Theme.lineStrong.opacity(0.7)))
        .shadow(color: .black.opacity(0.18), radius: 12, y: 6)
        .fixedSize()
    }
}

private struct AmountHint: View {
    var body: some View {
        (Text("48k").bold() + Text(" sets · ") + Text("+5k").bold() + Text(" adds · ") + Text("−10%").bold() + Text(" scales"))
            .font(.system(size: 11))
            .foregroundStyle(.secondary)
            .padding(.horizontal, 8)
            .padding(.vertical, 4)
            .background(.regularMaterial, in: RoundedRectangle(cornerRadius: 6))
            .overlay(RoundedRectangle(cornerRadius: 6).strokeBorder(Theme.lineStrong.opacity(0.7)))
            .shadow(color: .black.opacity(0.12), radius: 6, y: 3)
            .fixedSize()
            .allowsHitTesting(false)
    }
}

// MARK: - Cell editor

/// The in-cell text field: an `NSTextField` so a typed first key keeps its caret after it,
/// and Return, Tab, ⇧Tab and Escape end the edit the way a spreadsheet does.
struct CellTextField: NSViewRepresentable {
    @Binding var text: String
    var selectAll: Bool
    var numeric: Bool
    var finish: (_ commit: Bool, _ move: (Int, Int)?) -> Void

    func makeNSView(context: Context) -> NSTextField {
        let field = NSTextField(string: text)
        field.isBordered = false
        field.drawsBackground = false
        field.focusRingType = .none
        field.font = .systemFont(ofSize: 13)
        field.alignment = numeric ? .right : .left
        field.cell?.isScrollable = true
        field.cell?.wraps = false
        field.delegate = context.coordinator
        DispatchQueue.main.async {
            guard let window = field.window else { return }
            window.makeFirstResponder(field)
            if let editor = field.currentEditor() {
                if selectAll { editor.selectAll(nil) } else {
                    editor.selectedRange = NSRange(location: (field.stringValue as NSString).length, length: 0)
                }
            }
        }
        return field
    }

    func updateNSView(_ field: NSTextField, context: Context) {
        context.coordinator.parent = self
        if field.stringValue != text { field.stringValue = text }
    }

    func makeCoordinator() -> Coordinator { Coordinator(parent: self) }

    final class Coordinator: NSObject, NSTextFieldDelegate {
        var parent: CellTextField
        private var done = false

        init(parent: CellTextField) { self.parent = parent }

        func controlTextDidChange(_ note: Notification) {
            if let field = note.object as? NSTextField { parent.text = field.stringValue }
        }

        func control(_: NSControl, textView _: NSTextView, doCommandBy selector: Selector) -> Bool {
            let move: (Int, Int)?
            switch selector {
            case #selector(NSResponder.insertNewline(_:)): move = (1, 0)
            case #selector(NSResponder.insertTab(_:)): move = (0, 1)
            case #selector(NSResponder.insertBacktab(_:)): move = (0, -1)
            case #selector(NSResponder.cancelOperation(_:)):
                end(commit: false, move: (0, 0))
                return true
            default: return false
            }
            end(commit: true, move: move)
            return true
        }

        /// Focus left the field (a click elsewhere): keep what was typed.
        func controlTextDidEndEditing(_: Notification) {
            end(commit: true, move: nil)
        }

        private func end(commit: Bool, move: (Int, Int)?) {
            guard !done else { return }
            done = true
            parent.finish(commit, move)
        }
    }
}
