import AppKit
import SwiftUI

/// The grid's metrics. Rows and columns have fixed sizes, so the selection and others' cursors
/// are drawn in one layer over the rows and glide from cell to cell instead of redrawing cells.
struct GridLayout: Equatable {
    static let rowHeight: CGFloat = 34
    static let headerHeight: CGFloat = 30
    static let numberWidth: CGFloat = 42
    static let commentsWidth: CGFloat = 46

    /// Narrow (the inspector is open): tighter columns and owners as avatars, so FY total and status stay in view.
    let compact: Bool
    let itemWidth: CGFloat

    init(width: CGFloat) {
        let wide = Self.numberWidth + Column.all.map(\.width).reduce(0, +) + Self.commentsWidth
        let compact = width < wide + 210
        let fixed = Self.numberWidth + Column.all.map { $0.width(compact: compact) }.reduce(0, +) + Self.commentsWidth
        self.compact = compact
        itemWidth = max(compact ? 140 : 210, width - fixed)
    }

    func width(_ col: Column) -> CGFloat { col == .item ? itemWidth : col.width(compact: compact) }
    func x(_ col: Column) -> CGFloat { Self.numberWidth + Column.all.prefix { $0 != col }.map(width).reduce(0, +) }
    var contentWidth: CGFloat { Self.numberWidth + Column.all.map(width).reduce(0, +) + Self.commentsWidth }

    func frame(_ col: Column, row: Int) -> CGRect {
        CGRect(x: x(col), y: CGFloat(row) * Self.rowHeight, width: width(col), height: Self.rowHeight)
    }
}

private extension EnvironmentValues {
    @Entry var compactGrid = false
}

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
        let overlayKey = planner.scenario?.overlay
        GeometryReader { geo in
            let layout = GridLayout(width: geo.size.width)
            ScrollViewReader { proxy in
                ScrollView([.vertical, .horizontal]) {
                    LazyVStack(alignment: .leading, spacing: 0, pinnedViews: [.sectionHeaders, .sectionFooters]) {
                        Section {
                            VStack(spacing: 0) {
                                ForEach(Array(lines.enumerated()), id: \.element.id) { i, line in
                                    LineRow(planner: planner, line: line, index: i, proposed: draft?[line.id], layout: layout, onClick: click)
                                        .id(line.id)
                                        .zIndex(planner.editing?.cell.row == line.id ? 1 : 0)
                                        // A what-if preview washes over the sheet top to bottom.
                                        .animation(Theme.settle.delay(Double(min(i, 30)) * 0.022), value: overlayKey)
                                        .transition(.asymmetric(
                                            insertion: .opacity.combined(with: .offset(y: -8)),
                                            removal: .opacity
                                        ))
                                }
                            }
                            .overlay(alignment: .topLeading) { CursorLayer(planner: planner, lines: lines, layout: layout) }
                            .animation(.snappy(duration: 0.3), value: lines.map(\.id))
                            addLineRow
                        } header: {
                            HeaderRow(layout: layout, active: planner.active?.col)
                        } footer: {
                            TotalsRow(lines: lines, draft: draft, layout: layout)
                        }
                    }
                    // A two-axis scroll view centers short content: keep the sheet at the top.
                    .frame(width: layout.contentWidth)
                    .frame(minHeight: geo.size.height, alignment: .top)
                }
                .scrollIndicators(.automatic)
                .environment(\.compactGrid, layout.compact)
                .onChange(of: planner.active) { _, cell in
                    guard let cell else { return }
                    withAnimation(.smooth(duration: 0.22)) { proxy.scrollTo(cell.row) }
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
            Label("Add Line", systemImage: "plus")
                .font(.system(size: 12.5, weight: .medium))
                .padding(.horizontal, 8)
                .padding(.vertical, 5)
                .contentShape(Rectangle())
        }
        .buttonStyle(HoverButtonStyle())
        .padding(.leading, GridLayout.numberWidth + 2)
        .frame(height: 40)
        .frame(maxWidth: .infinity, alignment: .leading)
        .help("Add a line (⌥⌘N)")
    }

    private func click(_ cell: CellRef) {
        if let e = planner.editing, e.cell != cell { planner.finishEdit(commit: true) }
        let again = planner.active == cell
        planner.active = cell
        focused = true
        // Double-click edits; a second click on a pop-up cell opens its menu, as in Numbers.
        if NSApp.currentEvent?.clickCount == 2 || again && cell.col.options != nil { planner.startEdit(cell) }
    }

    /// Spreadsheet keys: arrows move, Return edits, typing replaces, Tab and Return commit and move.
    /// While a cell edits, its field or pop-up menu has the keys.
    private func key(_ press: KeyPress) -> KeyPress.Result {
        guard planner.editing == nil else { return .ignored }
        let shift = press.modifiers.contains(.shift)
        let isBacktab = press.key == .tab && shift || press.characters == "\u{19}"
        if press.modifiers.contains(.command) {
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

/// A borderless button that shows a soft fill under the pointer.
struct HoverButtonStyle: ButtonStyle {
    @State private var hovering = false

    func makeBody(configuration: Configuration) -> some View {
        configuration.label
            .foregroundStyle(hovering ? .primary : .secondary)
            .background(
                RoundedRectangle(cornerRadius: 6)
                    .fill(Theme.shade.opacity(configuration.isPressed ? 1 : hovering ? 0.8 : 0))
            )
            .onHover { hovering = $0 }
            .animation(.easeOut(duration: 0.12), value: hovering)
    }
}

// MARK: - Header and totals

private struct HeaderRow: View {
    let layout: GridLayout
    let active: Column?

    var body: some View {
        HStack(spacing: 0) {
            Color.clear.frame(width: GridLayout.numberWidth)
            ForEach(Column.all, id: \.self) { col in
                Group {
                    if layout.compact, col == .owner { Image(systemName: "person") } else { Text(col.label) }
                }
                .foregroundStyle(active == col ? AnyShapeStyle(brand) : AnyShapeStyle(.secondary))
                .padding(.horizontal, 10)
                .lineLimit(1)
                .frame(width: layout.width(col), alignment: col.isNumeric ? .trailing : .leading)
                .frame(maxHeight: .infinity)
                .overlay(alignment: .trailing) { if col != .status { Hairline(vertical: true) } }
                .help(col == .owner ? "Owner" : "")
            }
            Color.clear.frame(width: GridLayout.commentsWidth)
        }
        .font(.system(size: 11.5, weight: .semibold))
        .frame(height: GridLayout.headerHeight)
        .background(Theme.sunken)
        .overlay(alignment: .bottomLeading) {
            // The selected column's mark glides along under the headers.
            if let active {
                Capsule().fill(brand)
                    .frame(width: layout.width(active) - 12, height: 2)
                    .padding(.leading, layout.x(active) + 6)
                    .transition(.opacity)
            }
        }
        .overlay(alignment: .bottom) { Hairline(color: Theme.lineStrong) }
        .animation(Theme.glide, value: active)
    }
}

private struct TotalsRow: View {
    let lines: [BudgetLine]
    let draft: [String: BudgetLine]?
    let layout: GridLayout

    var body: some View {
        let live = Planner.totals(lines)
        let proposed = draft.map { d in Planner.totals(lines.map { d[$0.id] ?? $0 }) }
        HStack(spacing: 0) {
            Color.clear.frame(width: GridLayout.numberWidth)
            HStack(spacing: 5) {
                Text("Total").fontWeight(.semibold)
                Text("\(lines.count) \(lines.count == 1 ? "line" : "lines")")
                    .font(.system(size: 11.5).monospacedDigit())
                    .foregroundStyle(.secondary)
                    .contentTransition(.numericText(value: Double(lines.count)))
            }
            .padding(.horizontal, 10)
            .frame(width: layout.itemWidth, alignment: .leading)
            ForEach(Column.all.filter { $0 != .item }, id: \.self) { col in
                Group {
                    switch col {
                    case let .quarter(q): total(live.q(q), proposed?.q(q))
                    case .total: total(live.total, proposed?.total)
                    default: Color.clear
                    }
                }
                .frame(width: layout.width(col), alignment: .trailing)
            }
            Color.clear.frame(width: GridLayout.commentsWidth)
        }
        .font(.system(size: 13, weight: .semibold).monospacedDigit())
        .frame(height: 36)
        .background(Theme.sunken)
        .overlay(alignment: .top) { Hairline(color: Theme.lineStrong) }
        .animation(Theme.settle, value: proposed?.total)
        .animation(Theme.settle, value: live.total)
    }

    private func total(_ live: Double, _ proposed: Double?) -> some View {
        let changed = proposed.map { $0 != live } ?? false
        let shown = changed ? proposed! : live
        return Text(amount(shown))
            .foregroundStyle(changed ? AnyShapeStyle(Theme.accentText) : AnyShapeStyle(.primary))
            .contentTransition(.numericText(value: shown))
            .lineLimit(1)
            .minimumScaleFactor(0.8)
            .padding(.horizontal, 10)
    }
}

// MARK: - Rows

private struct LineRow: View {
    let planner: Planner
    let line: BudgetLine
    let index: Int
    let proposed: BudgetLine?
    let layout: GridLayout
    let onClick: (CellRef) -> Void
    @State private var hovering = false

    var body: some View {
        let activeRow = planner.active?.row == line.id
        HStack(spacing: 0) {
            Text("\(index + 1)")
                .font(.system(size: 11, weight: activeRow ? .semibold : .regular).monospacedDigit())
                .foregroundStyle(activeRow ? AnyShapeStyle(brand) : AnyShapeStyle(.tertiary))
                .frame(width: GridLayout.numberWidth, height: GridLayout.rowHeight)
                .background(brand.opacity(activeRow ? 0.1 : 0))
                .contentShape(Rectangle())
                .onTapGesture { onClick(CellRef(row: line.id, col: .item)) }

            ForEach(Column.all, id: \.self) { col in
                let cell = CellRef(row: line.id, col: col)
                CellView(planner: planner, line: line, col: col, proposed: proposed)
                    .frame(width: layout.width(col), height: GridLayout.rowHeight)
                    .overlay(alignment: .trailing) { if col != .status { Hairline(vertical: true) } }
                    .contentShape(Rectangle())
                    .onTapGesture { onClick(cell) }
                    .zIndex(planner.editing?.cell == cell ? 1 : 0)
            }

            CommentsButton(planner: planner, rowId: line.id, reveal: hovering || activeRow)
                .frame(width: GridLayout.commentsWidth, height: GridLayout.rowHeight)
        }
        .background(Theme.shade.opacity(hovering && !activeRow ? 0.55 : 0))
        .background(brand.opacity(activeRow ? 0.045 : 0))
        .overlay(alignment: .bottom) { Hairline() }
        .onHover { hovering = $0 }
        .animation(.easeOut(duration: 0.12), value: hovering)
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
    /// Show the empty "add a comment" bubble (the row is hovered or selected).
    let reveal: Bool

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
                Image(systemName: n > 0 ? "bubble.left.fill" : "plus.bubble")
                    .font(.system(size: 11, weight: .medium))
                    .symbolEffect(.bounce, value: n)
                if n > 0 {
                    Text("\(n)")
                        .font(.system(size: 11, weight: .semibold).monospacedDigit())
                        .contentTransition(.numericText(value: Double(n)))
                }
            }
            .foregroundStyle(open ? AnyShapeStyle(brand) : n > 0 ? AnyShapeStyle(.secondary) : AnyShapeStyle(.tertiary))
            .opacity(n > 0 || open || reveal ? 1 : 0)
            .frame(width: GridLayout.commentsWidth, height: GridLayout.rowHeight)
            .contentShape(Rectangle())
        }
        .buttonStyle(.plain)
        .animation(.snappy, value: n)
        .help(n == 0 ? "Comment on this line" : "\(n) comment\(n == 1 ? "" : "s")")
    }
}

// MARK: - Cells

private struct CellView: View {
    let planner: Planner
    let line: BudgetLine
    let col: Column
    let proposed: BudgetLine?
    /// A tint that fades after the value changes, in the color of whoever is on the line.
    @State private var flash: Color = .clear

    var body: some View {
        let editing = planner.editing.flatMap { $0.cell.row == line.id && $0.cell.col == col ? $0 : nil }
        let changed = proposed.map { $0.value(col) != line.value(col) } ?? false
        let align: Alignment = col.isNumeric ? .trailing : .leading

        ZStack(alignment: align) {
            if col == .total { Theme.totalColumn }
            brand.opacity(changed ? 0.09 : 0)
            flash

            if let editing, col.options == nil {
                Theme.canvas
                CellTextField(
                    text: Binding(get: { planner.editing?.draft ?? "" }, set: { planner.editing?.draft = $0 }),
                    selectAll: !editing.typed, numeric: col.isNumeric
                ) { commit, move in
                    planner.finishEdit(commit: commit, move: move)
                }
                .padding(.horizontal, 8)
            } else {
                VStack(alignment: col.isNumeric ? .trailing : .leading, spacing: 0) {
                    if changed {
                        // The live value, struck through above the proposed one.
                        Text(plain(line))
                            .font(.system(size: 9.5).monospacedDigit())
                            .strikethrough()
                            .foregroundStyle(.secondary)
                            .transition(.opacity.combined(with: .scale(scale: 0.6, anchor: col.isNumeric ? .bottomTrailing : .bottomLeading)))
                    }
                    CellContent(line: changed ? proposed! : line, col: col, tint: changed ? Theme.accentText : nil)
                }
                .lineLimit(1)
                .padding(.horizontal, 10)
                .help(changed ? "Was \(plain(line))" : "")
            }
        }
        .frame(maxWidth: .infinity, maxHeight: .infinity, alignment: align)
        .overlay(alignment: col == .status ? .topTrailing : .topLeading) {
            if let editing, col.isNumeric, !editing.typed || !editing.draft.isEmpty {
                AmountHint()
                    .offset(y: GridLayout.rowHeight + 4)
                    .transition(.opacity.combined(with: .offset(y: -4)))
            }
        }
        .animation(.easeOut(duration: 0.16), value: editing == nil)
        .onChange(of: line.value(col)) { _, _ in
            // In the color of whoever is on this cell (or, for FY total, on one of its quarters).
            let peer = planner.peers.first { p in
                guard let c = p.cell, c.row == line.id else { return false }
                return c.col == col || col == .total && c.col.isNumeric
            }
            flash = (peer.map { person($0.handle).color } ?? brand).opacity(0.2)
            withAnimation(.easeOut(duration: 1.4)) { flash = flash.opacity(0) }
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

/// A cell's value, drawn like a Numbers cell: amounts in tabular figures that roll when they change.
struct CellContent: View {
    let line: BudgetLine
    let col: Column
    var tint: Color?
    @Environment(\.compactGrid) private var compact

    var body: some View {
        content
            .font(.system(size: 13))
            .animation(.smooth(duration: 0.3), value: line.value(col))
    }

    @ViewBuilder
    private var content: some View {
        switch col {
        case .item:
            if line.item.isEmpty {
                Text("Untitled line").foregroundStyle(.tertiary)
            } else {
                Text(line.item).truncationMode(.tail).foregroundStyle(tint.map(AnyShapeStyle.init) ?? AnyShapeStyle(.primary))
            }
        case .department:
            HStack(spacing: 7) {
                Circle().fill(departmentColor(line.department)).frame(width: 7, height: 7)
                Text(line.department).foregroundStyle(tint.map(AnyShapeStyle.init) ?? AnyShapeStyle(.primary))
            }
        case .category:
            Text(line.category)
                .font(.system(size: 11.5, weight: .medium))
                .foregroundStyle(tint.map(AnyShapeStyle.init) ?? AnyShapeStyle(.secondary))
                .padding(.horizontal, 7)
                .padding(.vertical, 2)
                .background(RoundedRectangle(cornerRadius: 5).fill(tint?.opacity(0.14) ?? Theme.shade))
                .contentTransition(.interpolate)
        case .owner:
            HStack(spacing: 6) {
                Avatar(person: person(line.owner), size: 18)
                if !compact { Text(person(line.owner).firstName) }
            }
        case let .quarter(q):
            AmountText(value: line.quarter(q), tint: tint)
        case .total:
            AmountText(value: line.total, weight: .semibold, tint: tint)
        case .status:
            StatusPill(status: line.status)
        }
    }
}

/// `480,000`; zero as a quiet dash, negatives in red. The digits roll to a new value.
private struct AmountText: View {
    let value: Double
    var weight: Font.Weight = .regular
    var tint: Color?

    var body: some View {
        Text(value == 0 ? "–" : amount(value))
            .font(.system(size: 13, weight: tint != nil ? .semibold : weight).monospacedDigit())
            .foregroundStyle(
                tint.map(AnyShapeStyle.init)
                    ?? (value == 0 ? AnyShapeStyle(.tertiary) : value < 0 ? AnyShapeStyle(Theme.danger) : AnyShapeStyle(.primary))
            )
            .contentTransition(.numericText(value: value))
            .minimumScaleFactor(0.85)
            .animation(Theme.settle, value: value)
    }
}

private struct AmountHint: View {
    var body: some View {
        (Text("48k").bold() + Text(" sets  ") + Text("+5k").bold() + Text(" adds  ") + Text("−10%").bold() + Text(" scales"))
            .font(.system(size: 11))
            .foregroundStyle(.secondary)
            .padding(.horizontal, 8)
            .padding(.vertical, 4)
            .background(.regularMaterial, in: RoundedRectangle(cornerRadius: 6))
            .overlay(RoundedRectangle(cornerRadius: 6).strokeBorder(Theme.lineStrong.opacity(0.7), lineWidth: 0.5))
            .shadow(color: .black.opacity(0.12), radius: 6, y: 3)
            .fixedSize()
            .allowsHitTesting(false)
    }
}

// MARK: - Selection and cursors

/// Your selection and everyone else's, drawn over the rows. Each is one view that moves, so it
/// glides to the next cell on a spring instead of jumping.
private struct CursorLayer: View {
    let planner: Planner
    let lines: [BudgetLine]
    let layout: GridLayout

    var body: some View {
        let rows = Dictionary(lines.enumerated().map { ($1.id, $0) }, uniquingKeysWith: { a, _ in a })
        let editing = planner.editing
        ZStack(alignment: .topLeading) {
            ForEach(planner.peers) { peer in
                if let cell = peer.cell, let r = rows[cell.row] {
                    PeerRing(peer: peer, frame: layout.frame(cell.col, row: r), firstRow: r == 0, leading: cell.col.isNumeric)
                        .transition(.opacity.combined(with: .scale(scale: 1.15)))
                }
            }
            if let active = planner.active, let r = rows[active.row] {
                let frame = layout.frame(active.col, row: r)
                SelectionRing(
                    editing: editing?.cell == active, popUp: active.col.options != nil && frame.width > 70
                )
                .frame(width: frame.width + 2, height: frame.height + 1)
                .overlay {
                    if let editing, editing.cell == active, active.col.options != nil {
                        OptionMenu(planner: planner, editing: editing)
                    }
                }
                .padding(.leading, frame.minX - 1)
                .padding(.top, frame.minY - 0.5)
                .transition(.opacity.combined(with: .scale(scale: 1.08)))
            }
        }
        .frame(maxWidth: .infinity, maxHeight: .infinity, alignment: .topLeading)
        .allowsHitTesting(false)
        .animation(Theme.glide, value: planner.active)
        .animation(.spring(response: 0.38, dampingFraction: 0.82), value: planner.peers)
    }
}

private struct SelectionRing: View {
    let editing: Bool
    /// A pop-up cell: shows the menu's arrows, as Numbers does.
    let popUp: Bool

    var body: some View {
        RoundedRectangle(cornerRadius: 3)
            .strokeBorder(brand, lineWidth: editing ? 2.5 : 2)
            .shadow(color: brand.opacity(editing ? 0.35 : 0), radius: editing ? 8 : 0)
            .overlay(alignment: .trailing) {
                if popUp {
                    Image(systemName: "chevron.up.chevron.down")
                        .font(.system(size: 9, weight: .bold))
                        .foregroundStyle(brand)
                        .padding(.trailing, 8)
                        .transition(.opacity)
                }
            }
            .animation(.easeOut(duration: 0.15), value: editing)
    }
}

/// Someone else's cell: a ring in their color with their name, which tucks into a small flag
/// once they have stayed a moment, and shows again when they move or edit.
private struct PeerRing: View {
    let peer: PeerCursor
    let frame: CGRect
    let firstRow: Bool
    /// The tag sits on the leading corner over numbers (right-aligned, so the cell above is
    /// empty there) and on the trailing corner over text.
    let leading: Bool
    @State private var named = true

    var body: some View {
        let color = person(peer.handle).color
        RoundedRectangle(cornerRadius: 3)
            .strokeBorder(color, lineWidth: 2)
            .background(RoundedRectangle(cornerRadius: 3).fill(color.opacity(0.06)))
            .frame(width: frame.width + 2, height: frame.height + 1)
            .overlay(alignment: Alignment(horizontal: leading ? .leading : .trailing, vertical: firstRow ? .bottom : .top)) {
                tag(color)
                    .alignmentGuide(firstRow ? .bottom : .top) { d in firstRow ? d[.top] - 1 : d[.bottom] + 1 }
            }
            .padding(.leading, frame.minX - 1)
            .padding(.top, frame.minY - 0.5)
            .task(id: "\(frame)\(peer.editing)") {
                withAnimation(.snappy(duration: 0.2)) { named = true }
                guard !peer.editing else { return }
                try? await Task.sleep(for: .seconds(2.5))
                withAnimation(.snappy(duration: 0.3)) { named = false }
            }
    }

    private func tag(_ color: Color) -> some View {
        HStack(spacing: 3) {
            if peer.editing { Image(systemName: "pencil").font(.system(size: 8, weight: .bold)) }
            if named { Text(person(peer.handle).firstName).transition(.opacity.combined(with: .scale(scale: 0.5, anchor: leading ? .leading : .trailing))) }
        }
        .font(.system(size: 10, weight: .semibold))
        .foregroundStyle(.white)
        .padding(.horizontal, named || peer.editing ? 5 : 0)
        .frame(minWidth: 8, minHeight: named || peer.editing ? 16 : 6)
        // Square where it meets the ring.
        .background(color, in: UnevenRoundedRectangle(
            topLeadingRadius: leading && firstRow ? 0 : 3, bottomLeadingRadius: leading && !firstRow ? 0 : 3,
            bottomTrailingRadius: !leading && !firstRow ? 0 : 3, topTrailingRadius: !leading && firstRow ? 0 : 3
        ))
        .fixedSize()
    }
}

/// A pop-up cell's options as a native menu, its current option over the cell like an
/// `NSPopUpButton`. Choosing commits; Escape or a click outside cancels.
private struct OptionMenu: NSViewRepresentable {
    let planner: Planner
    let editing: Editing

    func makeNSView(context _: Context) -> NSView { Flipped() }

    func updateNSView(_ view: NSView, context: Context) {
        let coordinator = context.coordinator
        guard coordinator.shown != editing.id, let options = editing.cell.col.options else { return }
        coordinator.shown = editing.id
        let col = editing.cell.col, index = editing.index, planner = planner
        // After this update: the menu runs its own event loop until it closes.
        DispatchQueue.main.async { [weak view] in
            guard let view, view.window != nil else { return planner.finishEdit(commit: false) }
            let menu = NSMenu()
            menu.autoenablesItems = false
            menu.font = .systemFont(ofSize: 13)
            for (i, option) in options.enumerated() {
                let item = NSMenuItem(title: Self.title(col, option), action: #selector(Coordinator.pick(_:)), keyEquivalent: "")
                item.target = coordinator
                item.tag = i
                item.image = Self.image(col, option)
                item.state = i == index ? .on : .off
                menu.addItem(item)
            }
            coordinator.picked = nil
            menu.popUp(positioning: menu.item(at: index), at: NSPoint(x: -4, y: 7), in: view)
            if let picked = coordinator.picked {
                planner.editing?.index = picked
                planner.finishEdit(commit: true)
            } else {
                planner.finishEdit(commit: false)
            }
        }
    }

    func makeCoordinator() -> Coordinator { Coordinator() }

    static func title(_ col: Column, _ option: String) -> String {
        switch col {
        case .owner: person(option).name
        case .status: option.capitalized
        default: option
        }
    }

    static func image(_ col: Column, _ option: String) -> NSImage? {
        switch col {
        case .owner: MenuImage.avatar(person(option))
        case .department: MenuImage.dot(departmentColor(option))
        case .status: MenuImage.dot(StatusPill.tone(option))
        case .category: MenuImage.symbol(categorySymbol(option))
        default: nil
        }
    }

    final class Coordinator: NSObject {
        var shown = -1
        var picked: Int?
        @objc func pick(_ item: NSMenuItem) { picked = item.tag }
    }

    final class Flipped: NSView {
        override var isFlipped: Bool { true }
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
        field.font = numeric ? .monospacedDigitSystemFont(ofSize: 13, weight: .regular) : .systemFont(ofSize: 13)
        field.alignment = numeric ? .right : .left
        field.cell?.isScrollable = true
        field.cell?.wraps = false
        field.delegate = context.coordinator
        DispatchQueue.main.async {
            guard let window = field.window else { return }
            window.makeFirstResponder(field)
            if let editor = field.currentEditor() as? NSTextView {
                editor.insertionPointColor = NSColor(brand)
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
