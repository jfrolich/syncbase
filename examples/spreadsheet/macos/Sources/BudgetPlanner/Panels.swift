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
                Text(trailing).font(.callout.monospacedDigit()).foregroundStyle(.secondary)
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

struct KPIStrip: View {
    let planner: Planner
    let draft: [String: BudgetLine]?

    var body: some View {
        let live = planner.liveTotals
        let proposed = draft.map { d in Planner.totals(planner.allLines.items.map { d[$0.id] ?? $0 }) }
        let shown = proposed ?? live
        let peak = max(1, quarters.map { shown.q($0) }.max() ?? 1)
        let year = Int(planner.workbook?.fiscalYear ?? 2026)
        HStack(alignment: .top, spacing: 0) {
            kpi {
                Text(verbatim: "FY\(year) total").kpiLabel()
                HStack(alignment: .firstTextBaseline, spacing: 8) {
                    Text(compact(shown.total)).font(.system(size: 24, weight: .semibold).monospacedDigit()).help(money(shown.total))
                        .fixedSize()
                    if let proposed { DeltaBadge(delta: proposed.total - live.total).fixedSize() }
                }
                let flagged = planner.count(status: "flagged")
                (Text("\(live.count) lines · ")
                    + Text("\(planner.count(status: "approved")) approved").foregroundColor(Theme.success)
                    + Text(" · ")
                    + Text("\(flagged) flagged").foregroundColor(flagged > 0 ? Theme.danger : .secondary))
                    .font(.system(size: 11.5))
                    .foregroundStyle(.secondary)
                    .lineLimit(2)
            }
            .frame(width: 214, alignment: .leading)
            ForEach(quarters, id: \.self) { q in
                Divider()
                kpi {
                    HStack(spacing: 6) {
                        Text(q.uppercased()).kpiLabel()
                        if let proposed { DeltaBadge(delta: proposed.q(q) - live.q(q)) }
                    }
                    Text(compact(shown.q(q))).font(.system(size: 18, weight: .semibold).monospacedDigit()).help(money(shown.q(q)))
                    GeometryReader { g in
                        ZStack(alignment: .leading) {
                            Capsule().fill(Theme.shade)
                            Capsule()
                                .fill(proposed != nil && proposed!.q(q) != live.q(q) ? AnyShapeStyle(brand) : AnyShapeStyle(Color.secondary.opacity(0.45)))
                                .frame(width: g.size.width * shown.q(q) / peak)
                        }
                    }
                    .frame(height: 4)
                    .padding(.top, 4)
                }
                .frame(minWidth: 80, maxWidth: .infinity, alignment: .leading)
            }
            Divider()
            kpi {
                Text("By department").kpiLabel()
                GeometryReader { g in
                    let total = max(1, departments.map { shown.byDepartment[$0.name] ?? 0 }.reduce(0, +))
                    HStack(spacing: 2) {
                        ForEach(departments, id: \.name) { d in
                            let v = shown.byDepartment[d.name] ?? 0
                            if v > 0 {
                                Capsule().fill(d.color).frame(width: max(2, (g.size.width - 8) * v / total)).help("\(d.name) \(money(v))")
                            }
                        }
                    }
                }
                .frame(height: 6)
                .padding(.vertical, 3)
                FlowLegend(shown: shown, live: proposed != nil ? live : nil)
            }
            .frame(width: 270, alignment: .leading)
        }
        .fixedSize(horizontal: false, vertical: true)
        .background(Theme.canvas)
        .overlay(alignment: .bottom) { Divider() }
    }

    private func kpi(@ViewBuilder _ content: () -> some View) -> some View {
        VStack(alignment: .leading, spacing: 6) { content() }
            .padding(.horizontal, 16)
            .padding(.vertical, 12)
    }
}

private struct FlowLegend: View {
    let shown: Planner.Totals
    let live: Planner.Totals?

    var body: some View {
        let rows = stride(from: 0, to: departments.count, by: 2).map { Array(departments[$0 ..< min($0 + 2, departments.count)]) }
        Grid(alignment: .leading, horizontalSpacing: 12, verticalSpacing: 3) {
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
            .padding(.horizontal, 8)
            .padding(.vertical, 6)
            .background(RoundedRectangle(cornerRadius: 6).fill(Theme.canvas))
            .overlay(RoundedRectangle(cornerRadius: 6).strokeBorder(Theme.lineStrong))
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
                .padding(.horizontal, large ? 6 : 4)
                .padding(.vertical, 1.5)
                .background((delta > 0 ? Theme.warning : Theme.success).opacity(0.13), in: Capsule())
        }
    }
}

// MARK: - Analyst

/// The what-if scenarios. Each is staged in a named overlay: nothing is sent until you commit.
struct AnalystBar: View {
    let planner: Planner

    var body: some View {
        HStack(spacing: 8) {
            Label("AI Analyst", systemImage: "sparkles")
                .font(.system(size: 12.5, weight: .semibold))
                .foregroundStyle(brand)
                .help("Scenarios are staged in a named overlay: nothing is sent until you commit")
            ForEach(Array(scenarios.enumerated()), id: \.element.id) { i, sc in
                let on = planner.scenario?.scenario.id == sc.id
                Button {
                    planner.run(sc)
                } label: {
                    HStack(spacing: 5) {
                        if on { Image(systemName: "checkmark").font(.system(size: 10, weight: .bold)) }
                        Text(sc.label)
                    }
                    .font(.system(size: 12, weight: .medium))
                    .padding(.horizontal, 10)
                    .padding(.vertical, 4)
                    .foregroundStyle(on ? AnyShapeStyle(brand) : AnyShapeStyle(.primary))
                    .background(on ? brand.opacity(0.12) : Color.clear, in: Capsule())
                    .overlay(Capsule().strokeBorder(on ? brand.opacity(0.5) : Theme.lineStrong))
                    .contentShape(Capsule())
                }
                .buttonStyle(.plain)
                .help("\(sc.description) (⌘\(i + 1))")
            }
            Spacer()
        }
        .padding(.horizontal, 16)
        .padding(.vertical, 8)
        .background(Theme.canvas)
        .overlay(alignment: .bottom) { Divider() }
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
                Image(systemName: "sparkles")
                    .font(.system(size: 13, weight: .semibold))
                    .foregroundStyle(.white)
                    .frame(width: 28, height: 28)
                    .background(brand.gradient, in: RoundedRectangle(cornerRadius: 7))
                VStack(alignment: .leading, spacing: 1) {
                    Text("Previewing · \(active.scenario.label)").font(.system(size: 12.5, weight: .semibold))
                    Text(cells == 0 ? "No changes · not sent yet" : "\(cells) \(cells == 1 ? "cell" : "cells") on \(lines) \(lines == 1 ? "line" : "lines") · not sent yet")
                        .font(.system(size: 11.5))
                        .foregroundStyle(.secondary)
                }
                DeltaBadge(delta: delta, large: true)
                Spacer(minLength: 16)
                Button("Discard") { planner.discardScenario() }
                    .help("Discard the preview (⇧⌘⌫)")
                Button("Commit to Sheet") { planner.commitScenario() }
                    .help("Send the scenario's changes (⌘↩)")
                    .buttonStyle(.borderedProminent)
                    .disabled(cells == 0)
            }
            .padding(.horizontal, 14)
            .padding(.vertical, 10)
            .frame(maxWidth: 640)
            .background(.regularMaterial, in: RoundedRectangle(cornerRadius: 12))
            .overlay(RoundedRectangle(cornerRadius: 12).strokeBorder(Theme.lineStrong.opacity(0.8)))
            .shadow(color: .black.opacity(0.18), radius: 18, y: 8)
            .padding(.bottom, 14)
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
                                    Avatar(person: person(c.authorId), size: 22)
                                    VStack(alignment: .leading, spacing: 2) {
                                        HStack(spacing: 6) {
                                            Text(person(c.authorId).name).fontWeight(.semibold)
                                            Text(timeAgo(c.createdAt)).foregroundStyle(.tertiary)
                                        }
                                        .font(.system(size: 12))
                                        Text(c.body).font(.system(size: 12.5)).fixedSize(horizontal: false, vertical: true).textSelection(.enabled)
                                    }
                                }
                            }
                        }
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
