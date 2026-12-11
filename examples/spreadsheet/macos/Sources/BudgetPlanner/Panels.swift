import SwiftUI

// MARK: - Sidebar

struct Sidebar: View {
    @Bindable var planner: Planner

    var body: some View {
        let totals = planner.liveTotals
        List(selection: Binding<SidebarFilter?>(get: { planner.filter }, set: { planner.filter = $0 ?? .all })) {
            Section("Workbook") {
                row("All lines", trailing: compact(totals.total)) {
                    Image(systemName: "tablecells").foregroundStyle(.secondary)
                }
                .tag(SidebarFilter.all)
            }
            Section("Departments") {
                ForEach(departments, id: \.name) { d in
                    row(d.name, trailing: compact(totals.byDepartment[d.name] ?? 0)) {
                        Circle().fill(d.color).frame(width: 8, height: 8).frame(width: 16)
                    }
                    .tag(SidebarFilter.department(d.name))
                }
            }
            Section("Status") {
                row("Planned", trailing: "\(planner.count(status: "planned"))") {
                    Image(systemName: "circle.dashed").foregroundStyle(.secondary)
                }
                .tag(SidebarFilter.status("planned"))
                row("Approved", trailing: "\(planner.count(status: "approved"))") {
                    Image(systemName: "checkmark.circle").foregroundStyle(Theme.success)
                }
                .tag(SidebarFilter.status("approved"))
                row("Flagged", trailing: "\(planner.count(status: "flagged"))") {
                    Image(systemName: "exclamationmark.circle").foregroundStyle(Theme.danger)
                }
                .tag(SidebarFilter.status("flagged"))
            }
        }
        .listStyle(.sidebar)
        .safeAreaInset(edge: .bottom) { SeeItLive(planner: planner).padding(10) }
    }

    private func row(_ title: String, trailing: String, @ViewBuilder icon: () -> some View) -> some View {
        Label {
            HStack {
                Text(title)
                Spacer()
                Text(trailing)
                    .font(.system(size: 12).monospacedDigit())
                    .foregroundStyle(.secondary)
                    .contentTransition(.numericText())
                    .animation(Theme.settle, value: trailing)
            }
        } icon: {
            icon()
        }
    }
}

/// The sidebar's footer: who you are, and the web app open as a teammate.
private struct SeeItLive: View {
    let planner: Planner
    @Environment(\.openURL) private var openURL

    var body: some View {
        let teammate = person(planner.me == "elena" ? "marcus" : "elena")
        VStack(alignment: .leading, spacing: 6) {
            Text("See it live").font(.system(size: 12, weight: .semibold))
            Text("Open this sheet in the browser as a teammate: selections, edits and comments sync instantly.")
                .font(.system(size: 11))
                .foregroundStyle(.secondary)
                .lineLimit(4)
            Button {
                openURL(webURL(planner.room, as: teammate.handle))
            } label: {
                Label("Open as \(teammate.firstName)", systemImage: "safari")
            }
            .controlSize(.small)
        }
        .padding(10)
        .frame(maxWidth: .infinity, alignment: .leading)
        .background(.background.opacity(0.6), in: RoundedRectangle(cornerRadius: 10))
        .overlay(RoundedRectangle(cornerRadius: 10).strokeBorder(Theme.line))
    }
}

func webURL(_ room: URL, as handle: String) -> URL {
    var c = URLComponents(url: room, resolvingAgainstBaseURL: false)!
    c.queryItems = [URLQueryItem(name: "user", value: handle)]
    return c.url!
}

// MARK: - KPI strip

/// The plan at a glance. Every figure rolls to its new value, and bars grow and shrink, as
/// edits land from anyone or a what-if preview is shown.
struct KPIStrip: View {
    let planner: Planner
    let draft: [String: BudgetLine]?

    var body: some View {
        let live = planner.liveTotals
        let proposed = draft.map { d in Planner.totals(planner.allLines.items.map { d[$0.id] ?? $0 }) }
        // The department card goes first when the window is narrow.
        ViewThatFits(in: .horizontal) {
            strip(live: live, proposed: proposed, departments: true)
            strip(live: live, proposed: proposed, departments: false)
            ScrollView(.horizontal) { strip(live: live, proposed: proposed, departments: false) }.scrollIndicators(.never)
        }
        .fixedSize(horizontal: false, vertical: true)
        .background(Theme.canvas)
        .overlay(alignment: .bottom) { Hairline() }
        .animation(Theme.settle, value: (proposed ?? live).total)
        .animation(Theme.settle, value: quarters.map { (proposed ?? live).q($0) })
        .animation(Theme.settle, value: draft == nil)
    }

    private func strip(live: Planner.Totals, proposed: Planner.Totals?, departments showDepartments: Bool) -> some View {
        let shown = proposed ?? live
        let peak = max(1, quarters.map { shown.q($0) }.max() ?? 1)
        let year = Int(planner.workbook?.fiscalYear ?? 2026)
        let flagged = planner.count(status: "flagged")
        return HStack(alignment: .top, spacing: 0) {
            kpi {
                HStack(spacing: 6) {
                    Text(verbatim: "FY\(year) total").kpiLabel()
                    if let proposed { DeltaBadge(delta: proposed.total - live.total).transition(.scale(scale: 0.6).combined(with: .opacity)) }
                }
                Text(compact(shown.total))
                    .font(.system(size: 26, weight: .semibold).monospacedDigit())
                    .foregroundStyle(proposed != nil && proposed!.total != live.total ? AnyShapeStyle(Theme.accentText) : AnyShapeStyle(.primary))
                    .contentTransition(.numericText(value: shown.total))
                    .help(money(shown.total))
                    .fixedSize()
                HStack(spacing: 0) {
                    Text("\(live.count) lines").contentTransition(.numericText(value: Double(live.count)))
                    Text("  ·  ")
                    Text("\(planner.count(status: "approved")) approved").foregroundStyle(Theme.success)
                    Text("  ·  ")
                    Text("\(flagged) flagged").foregroundStyle(flagged > 0 ? Theme.danger : .secondary)
                }
                .font(.system(size: 11.5).monospacedDigit())
                .foregroundStyle(.secondary)
                .lineLimit(1)
                .fixedSize()
            }
            .frame(minWidth: 200, alignment: .leading)
            ForEach(Array(quarters.enumerated()), id: \.element) { i, q in
                Divider()
                let value = shown.q(q)
                let changed = proposed.map { $0.q(q) != live.q(q) } ?? false
                kpi {
                    HStack(spacing: 6) {
                        Text(q.uppercased()).kpiLabel()
                        if let proposed { DeltaBadge(delta: proposed.q(q) - live.q(q)).transition(.scale(scale: 0.6).combined(with: .opacity)) }
                        Spacer(minLength: 0)
                        Text(shown.total > 0 ? "\(Int((value / shown.total * 100).rounded()))%" : "–")
                            .font(.system(size: 11).monospacedDigit())
                            .foregroundStyle(.tertiary)
                            .contentTransition(.numericText())
                    }
                    Text(compact(value))
                        .font(.system(size: 19, weight: .semibold).monospacedDigit())
                        .lineLimit(1)
                        .fixedSize()
                        .foregroundStyle(changed ? AnyShapeStyle(Theme.accentText) : AnyShapeStyle(.primary))
                        .contentTransition(.numericText(value: value))
                        .help(money(value))
                    QuarterBar(fraction: value / peak, live: proposed.map { _ in live.q(q) / peak }, changed: changed)
                    Text(i == 0 ? " " : growth(value, shown.q(quarters[i - 1])))
                        .font(.system(size: 11).monospacedDigit())
                        .lineLimit(1)
                        .foregroundStyle(.secondary)
                        .contentTransition(.numericText())
                }
                .frame(minWidth: 112, maxWidth: .infinity, alignment: .leading)
            }
            if showDepartments {
                Divider()
                kpi {
                    Text("By department").kpiLabel()
                    DepartmentBar(shown: shown)
                    FlowLegend(shown: shown, live: proposed != nil ? live : nil)
                }
                .frame(width: 262, alignment: .leading)
            }
        }
    }

    /// `+7.7% vs Q1`.
    private func growth(_ value: Double, _ previous: Double) -> String {
        guard previous > 0 else { return " " }
        let p = (value / previous - 1) * 100
        return String(format: "%@%.1f%% QoQ", p >= 0 ? "+" : "−", abs(p))
    }

    private func kpi(@ViewBuilder _ content: () -> some View) -> some View {
        VStack(alignment: .leading, spacing: 5) { content() }
            .padding(.horizontal, 16)
            .padding(.top, 12)
            .padding(.bottom, 11)
    }
}

/// A quarter's share of the peak quarter; while previewing, the live length shows as a ghost.
private struct QuarterBar: View {
    let fraction: Double
    let live: Double?
    let changed: Bool

    var body: some View {
        GeometryReader { g in
            ZStack(alignment: .leading) {
                Capsule().fill(Theme.shade)
                if let live, changed {
                    Capsule().fill(Color.secondary.opacity(0.25)).frame(width: g.size.width * min(1, live))
                }
                Capsule()
                    .fill(changed ? AnyShapeStyle(brand.gradient) : AnyShapeStyle(Color.secondary.opacity(0.5)))
                    .frame(width: max(5, g.size.width * min(1, fraction)))
            }
        }
        .frame(height: 5)
        .padding(.vertical, 2)
    }
}

/// Each department's share of the year, as one bar of segments.
private struct DepartmentBar: View {
    let shown: Planner.Totals

    var body: some View {
        GeometryReader { g in
            let values = departments.map { shown.byDepartment[$0.name] ?? 0 }
            let total = max(1, values.reduce(0, +))
            let visible = values.filter { $0 > 0 }.count
            let room = g.size.width - CGFloat(max(0, visible - 1)) * 2
            HStack(spacing: 2) {
                ForEach(Array(departments.enumerated()), id: \.element.name) { i, d in
                    if values[i] > 0 {
                        Rectangle().fill(d.color.gradient)
                            .frame(width: max(2, room * values[i] / total))
                            .help("\(d.name) \(money(values[i]))")
                    }
                }
            }
            .clipShape(Capsule())
        }
        .frame(height: 7)
        .padding(.vertical, 3)
    }
}

private struct FlowLegend: View {
    let shown: Planner.Totals
    let live: Planner.Totals?

    var body: some View {
        let rows = stride(from: 0, to: departments.count, by: 2).map { Array(departments[$0 ..< min($0 + 2, departments.count)]) }
        Grid(alignment: .leading, horizontalSpacing: 14, verticalSpacing: 3) {
            ForEach(rows.indices, id: \.self) { r in
                GridRow {
                    ForEach(rows[r], id: \.name) { d in
                        let v = shown.byDepartment[d.name] ?? 0
                        let delta = live.map { v - ($0.byDepartment[d.name] ?? 0) } ?? 0
                        HStack(spacing: 4) {
                            Circle().fill(d.color).frame(width: 6, height: 6)
                            Text(d.short).foregroundStyle(.secondary)
                            Text(compact(v))
                                .fontWeight(.medium)
                                .foregroundStyle(delta > 0 ? AnyShapeStyle(Theme.warning) : delta < 0 ? AnyShapeStyle(Theme.success) : AnyShapeStyle(.primary))
                                .contentTransition(.numericText(value: v))
                        }
                        .font(.system(size: 11.5).monospacedDigit())
                        .fixedSize()
                    }
                }
            }
        }
    }
}

private extension View {
    /// A multi-line field drawn like the web app's text areas (`.roundedBorder` draws one line).
    func fieldBox() -> some View {
        textFieldStyle(.plain)
            .font(.system(size: 12.5))
            .padding(.horizontal, 9)
            .padding(.vertical, 7)
            .background(RoundedRectangle(cornerRadius: 7).fill(Theme.canvas))
            .overlay(RoundedRectangle(cornerRadius: 7).strokeBorder(Theme.lineStrong, lineWidth: 0.5))
    }
}

private extension Text {
    func kpiLabel() -> some View {
        font(.system(size: 11.5, weight: .medium)).foregroundStyle(.secondary)
    }
}

/// `+$42,500`: more spend reads warm, a saving green.
struct DeltaBadge: View {
    let delta: Double
    var large = false

    var body: some View {
        if delta != 0 {
            Text(signedMoney(delta))
                .font(.system(size: large ? 12 : 10.5, weight: .semibold).monospacedDigit())
                .foregroundStyle(delta > 0 ? Theme.warning : Theme.success)
                .contentTransition(.numericText(value: delta))
                .padding(.horizontal, large ? 7 : 5)
                .padding(.vertical, 1.5)
                .background((delta > 0 ? Theme.warning : Theme.success).opacity(0.13), in: Capsule())
                .fixedSize()
        }
    }
}

// MARK: - Analyst

/// The what-if scenarios. Each is staged in a named overlay: nothing is sent until you commit.
struct AnalystBar: View {
    let planner: Planner

    var body: some View {
        // As much as the width allows: full labels and the note, full labels, then short labels.
        ViewThatFits(in: .horizontal) {
            row(short: false, note: true)
            row(short: false, note: false)
            row(short: true, note: false)
            ScrollView(.horizontal) { row(short: true, note: false) }.scrollIndicators(.never)
        }
        .padding(.horizontal, 14)
        .frame(height: 38)
        .frame(maxWidth: .infinity, alignment: .leading)
        .background(Theme.canvas)
        .overlay(alignment: .bottom) { Hairline() }
    }

    private func row(short: Bool, note: Bool) -> some View {
        HStack(spacing: 6) {
            Label("What-if", systemImage: "sparkles")
                .font(.system(size: 12, weight: .semibold))
                .foregroundStyle(brand)
                .padding(.trailing, 4)
                .fixedSize()
            ForEach(Array(scenarios.enumerated()), id: \.element.id) { i, sc in
                ScenarioChip(scenario: sc, short: short, on: planner.scenario?.scenario.id == sc.id) { planner.run(sc) }
                    .help("\(sc.description) (⌘\(i + 1))")
            }
            if note {
                Spacer(minLength: 16)
                Text("Previewed in an overlay · sent only when you commit")
                    .font(.system(size: 11))
                    .foregroundStyle(.tertiary)
                    .fixedSize()
            }
        }
    }
}

private struct ScenarioChip: View {
    let scenario: Scenario
    let short: Bool
    let on: Bool
    let action: () -> Void
    @State private var hovering = false

    var body: some View {
        Button(action: action) {
            HStack(spacing: 5) {
                Image(systemName: on ? "checkmark" : scenario.symbol)
                    .font(.system(size: 10.5, weight: .semibold))
                    .contentTransition(.symbolEffect(.replace))
                    .frame(width: 13)
                Text(short ? scenario.short : scenario.label)
            }
            .fixedSize()
            .font(.system(size: 12, weight: .medium))
            .padding(.horizontal, 10)
            .frame(height: 24)
            .foregroundStyle(on ? AnyShapeStyle(brand) : AnyShapeStyle(.primary))
            .background(on ? brand.opacity(0.13) : Theme.shade.opacity(hovering ? 1 : 0), in: Capsule())
            .overlay(Capsule().strokeBorder(on ? brand.opacity(0.45) : Theme.lineStrong, lineWidth: on ? 1 : 0.5))
            .contentShape(Capsule())
        }
        .buttonStyle(.plain)
        .onHover { hovering = $0 }
        .animation(.easeOut(duration: 0.12), value: hovering)
        .animation(.snappy(duration: 0.25), value: on)
    }
}

/// The floating "previewing" bar of a what-if overlay.
struct ProposalBar: View {
    let planner: Planner
    let draft: [String: BudgetLine]

    var body: some View {
        if let active = planner.scenario {
            let (cells, lines) = planner.diff(draft)
            let delta = Planner.totals(planner.allLines.items.map { draft[$0.id] ?? $0 }).total - planner.liveTotals.total
            HStack(spacing: 12) {
                Image(systemName: active.scenario.symbol)
                    .font(.system(size: 13, weight: .semibold))
                    .foregroundStyle(.white)
                    .frame(width: 30, height: 30)
                    .background(brand.gradient, in: RoundedRectangle(cornerRadius: 8))
                VStack(alignment: .leading, spacing: 1) {
                    Text(active.scenario.label).font(.system(size: 12.5, weight: .semibold))
                    Text(cells == 0 ? "No changes · not sent yet" : "\(cells) \(cells == 1 ? "cell" : "cells") on \(lines) \(lines == 1 ? "line" : "lines") · not sent yet")
                        .font(.system(size: 11.5).monospacedDigit())
                        .foregroundStyle(.secondary)
                        .contentTransition(.numericText())
                }
                DeltaBadge(delta: delta, large: true)
                Spacer(minLength: 16)
                Button("Discard") { planner.discardScenario() }
                    .help("Discard the preview (⇧⌘⌫)")
                Button("Commit to Sheet") { planner.commitScenario() }
                    .help("Send the scenario's changes (⌘↩)")
                    .buttonStyle(.borderedProminent)
                    .tint(brand)
                    .disabled(cells == 0)
            }
            .padding(.leading, 10)
            .padding(.trailing, 12)
            .padding(.vertical, 9)
            .frame(maxWidth: 620)
            .background(.regularMaterial, in: RoundedRectangle(cornerRadius: 14))
            .overlay(RoundedRectangle(cornerRadius: 14).strokeBorder(Theme.lineStrong.opacity(0.8), lineWidth: 0.5))
            .shadow(color: .black.opacity(0.16), radius: 20, y: 10)
            .padding(.bottom, 16)
            .animation(Theme.settle, value: active.scenario.id)
        }
    }
}

// MARK: - Inspector

/// The selected line's details, notes and comments (the web app's drawer).
struct LineInspector: View {
    let planner: Planner
    @State private var notes = ""
    @State private var reply = ""
    @FocusState private var notesFocused: Bool

    var body: some View {
        if let id = planner.active?.row, let line = planner.line(id) {
            let comments = planner.comments(of: id)
            VStack(spacing: 0) {
                ScrollView {
                    VStack(alignment: .leading, spacing: 16) {
                        Text(line.item.isEmpty ? "Untitled line" : line.item)
                            .font(.system(size: 15, weight: .semibold))
                            .fixedSize(horizontal: false, vertical: true)
                        Grid(alignment: .leading, horizontalSpacing: 14, verticalSpacing: 9) {
                            GridRow {
                                Text("Department").foregroundStyle(.secondary)
                                HStack(spacing: 6) { Circle().fill(departmentColor(line.department)).frame(width: 7, height: 7); Text(line.department) }
                            }
                            GridRow {
                                Text("Owner").foregroundStyle(.secondary)
                                HStack(spacing: 6) { Avatar(person: person(line.owner), size: 16); Text(person(line.owner).name) }
                            }
                            GridRow {
                                Text("Status").foregroundStyle(.secondary)
                                StatusPill(status: line.status)
                            }
                            GridRow {
                                Text("FY total").foregroundStyle(.secondary)
                                Text(money(line.total)).monospacedDigit().fontWeight(.medium)
                            }
                        }
                        .font(.system(size: 12.5))

                        VStack(alignment: .leading, spacing: 6) {
                            Text("Notes").font(.system(size: 11.5, weight: .semibold)).foregroundStyle(.secondary)
                            TextField("Assumptions, vendor quotes, links…", text: $notes, axis: .vertical)
                                .lineLimit(3 ... 8)
                                .fieldBox()
                                .focused($notesFocused)
                                .onSubmit { planner.setNotes(notes, of: id) }
                                .onChange(of: notesFocused) { _, f in if !f { planner.setNotes(notes, of: id) } }
                        }

                        VStack(alignment: .leading, spacing: 10) {
                            HStack(spacing: 4) {
                                Text("Comments").font(.system(size: 11.5, weight: .semibold)).foregroundStyle(.secondary)
                                Text("\(comments.count)").font(.system(size: 11.5)).foregroundStyle(.tertiary)
                            }
                            if comments.isEmpty {
                                Text("No comments on this line yet.").font(.system(size: 12)).foregroundStyle(.tertiary)
                            }
                            ForEach(comments) { c in
                                HStack(alignment: .top, spacing: 9) {
                                    Avatar(person: person(c.authorId), size: 24)
                                    VStack(alignment: .leading, spacing: 3) {
                                        HStack(spacing: 6) {
                                            Text(person(c.authorId).name).fontWeight(.semibold)
                                            Text(timeAgo(c.createdAt)).foregroundStyle(.tertiary)
                                        }
                                        .font(.system(size: 11.5))
                                        Text(c.body)
                                            .font(.system(size: 12.5))
                                            .fixedSize(horizontal: false, vertical: true)
                                            .textSelection(.enabled)
                                            .padding(.horizontal, 10)
                                            .padding(.vertical, 7)
                                            .background(
                                                c.authorId == planner.me ? brand.opacity(0.1) : Theme.shade,
                                                in: UnevenRoundedRectangle(topLeadingRadius: 3, bottomLeadingRadius: 10, bottomTrailingRadius: 10, topTrailingRadius: 10)
                                            )
                                    }
                                }
                                .id(c.id)
                                .transition(.asymmetric(
                                    insertion: .opacity.combined(with: .offset(y: 10)).combined(with: .scale(scale: 0.96, anchor: .topLeading)),
                                    removal: .opacity
                                ))
                            }
                        }
                        .animation(.spring(response: 0.4, dampingFraction: 0.8), value: comments.map(\.id))
                    }
                    .padding(16)
                    .frame(maxWidth: .infinity, alignment: .leading)
                }
                Divider()
                VStack(alignment: .trailing, spacing: 8) {
                    TextField("Comment on this line…", text: $reply, axis: .vertical)
                        .lineLimit(2 ... 5)
                        .fieldBox()
                        .onSubmit {
                            planner.addComment(reply, to: id)
                            reply = ""
                        }
                    HStack {
                        Button(role: .destructive) {
                            planner.inspectorShown = false
                            planner.deleteLine(id)
                        } label: {
                            Label("Delete Line", systemImage: "trash")
                        }
                        .controlSize(.small)
                        Spacer()
                        Button("Comment") {
                            planner.addComment(reply, to: id)
                            reply = ""
                        }
                        .keyboardShortcut(.return, modifiers: .command)
                        .help("Comment (⌘↩)")
                        .buttonStyle(.borderedProminent)
                        .controlSize(.small)
                        .disabled(reply.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty)
                    }
                }
                .padding(12)
            }
            .onAppear { notes = line.notes }
            .onChange(of: id) { _, _ in notes = line.notes; reply = "" }
            .onChange(of: line.notes) { _, n in if !notesFocused { notes = n } }
        } else {
            ContentUnavailableView("No Line Selected", systemImage: "bubble.left.and.text.bubble.right", description: Text("Select a cell to see its line's notes and comments."))
        }
    }
}
