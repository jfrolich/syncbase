import AppKit
import Syncbase
import SwiftUI

/// The open issue, in the inspector: title, properties, collaborative rich-text description, presence, and comments.
struct IssueDetailView: View {
    var workspace: Workspace
    var issueId: String
    @State private var comments: SyncbaseLiveQuery<Comment>?

    var body: some View {
        Group {
            if let issue = workspace.client.get(Issue.self, id: issueId) {
                ScrollView {
                    VStack(alignment: .leading, spacing: 0) {
                        header(issue)
                            .padding(.bottom, 14)
                        TitleEditor(workspace: workspace, issue: issue)
                        PresenceBar(peers: Presence.peers(workspace.client, issueId: issueId))
                            .padding(.top, 10)
                        IssueProperties(workspace: workspace, issue: issue)
                            .padding(.top, 16)
                        Divider().padding(.vertical, 18)
                        DescriptionEditor(workspace: workspace, issue: issue)
                        Divider().padding(.vertical, 18)
                        if let comments {
                            ActivityView(workspace: workspace, issue: issue, comments: comments)
                        }
                    }
                    .padding(.horizontal, 20)
                    .padding(.vertical, 16)
                    .frame(maxWidth: .infinity, alignment: .leading)
                }
            } else {
                ContentUnavailableView("Issue Not Found", systemImage: "questionmark.square.dashed",
                                       description: Text("It may have moved to another team or been deleted."))
            }
        }
        .task(id: issueId) {
            comments = workspace.client.liveQuery(
                Comment.self,
                SyncbaseQuery(Comment.self).where("issueId", .string(issueId)).orderBy("createdAt").limit(10).withTotal()
            )
            Presence.publish(workspace.client, issueId: issueId, user: workspace.me, handle: workspace.handle)
            // Leave the channel when the issue closes (the task is cancelled then).
            await withTaskCancellationHandler {
                while !Task.isCancelled { try? await Task.sleep(for: .seconds(30)) }
            } onCancel: { [client = workspace.client, issueId] in
                Task { @MainActor in Presence.leave(client, issueId: issueId) }
            }
        }
    }

    private func header(_ issue: Issue) -> some View {
        HStack(spacing: 6) {
            if let team = workspace.team(issue.teamId) {
                TeamBadge(team: team, size: 16)
                Text(team.name).foregroundStyle(.secondary).lineLimit(1)
                Image(systemName: "chevron.right").font(.system(size: 9, weight: .semibold)).foregroundStyle(.tertiary)
            }
            Text(issue.identifier).fontWeight(.medium).monospacedDigit().textSelection(.enabled)
            Spacer()
            IconButton(systemName: "link", help: "Copy identifier (⇧⌘C)") {
                NSPasteboard.general.clearContents()
                NSPasteboard.general.setString(issue.identifier, forType: .string)
            }
            IconButton(systemName: "xmark", help: "Close (Esc)") {
                workspace.select(nil)
            }
        }
        .font(.system(size: 12))
    }
}

/// A small borderless symbol button with a hover fill.
private struct IconButton: View {
    var systemName: String
    var help: String
    var action: () -> Void

    var body: some View {
        Button(action: action) {
            Image(systemName: systemName)
                .font(.system(size: 12, weight: .medium))
                .foregroundStyle(.secondary)
                .frame(width: 24, height: 24)
                .contentShape(Rectangle())
        }
        .buttonStyle(.plain)
        .hoverHighlight(cornerRadius: 6)
        .help(help)
    }
}

/// The title, edited in place; saved on Return or when focus leaves it.
private struct TitleEditor: View {
    var workspace: Workspace
    var issue: Issue
    @State private var text = ""
    @FocusState private var focused: Bool

    var body: some View {
        TextField("Issue title", text: $text, axis: .vertical)
            .font(.system(size: 20, weight: .semibold))
            .lineSpacing(2)
            .textFieldStyle(.plain)
            .focused($focused)
            .onSubmit { workspace.setTitle(issue, text) }
            .onChange(of: focused) { _, isFocused in if !isFocused { workspace.setTitle(issue, text) } }
            .onAppear { text = issue.title }
            .onChange(of: issue.title) { _, title in if !focused { text = title } }
            .onChange(of: issue.id) { _, _ in text = issue.title }
    }
}

private struct IssueProperties: View {
    var workspace: Workspace
    var issue: Issue
    @State private var pickingAssignee = false

    var body: some View {
        Grid(alignment: .leading, horizontalSpacing: 12, verticalSpacing: 2) {
            GridRow {
                propertyLabel("Status")
                PropertyMenu {
                    Picker("Status", selection: Binding(get: { issue.status }, set: { workspace.setStatus(issue, $0) })) {
                        ForEach(IssueStatus.shown) { s in
                            Label { Text(s.label) } icon: { Image(nsImage: s.menuImage) }.tag(s)
                        }
                    }
                    .pickerStyle(.inline)
                } label: {
                    StatusIcon(status: issue.status)
                    Text(issue.status.label)
                }
            }
            GridRow {
                propertyLabel("Priority")
                PropertyMenu {
                    Picker("Priority", selection: Binding(get: { issue.priority }, set: { workspace.setPriority(issue, $0) })) {
                        ForEach(IssuePriority.allCases) { p in
                            Label { Text(p.label) } icon: { Image(nsImage: p.menuImage) }.tag(p)
                        }
                    }
                    .pickerStyle(.inline)
                } label: {
                    PriorityIcon(priority: issue.priority)
                    Text(issue.priority.label)
                }
            }
            GridRow {
                propertyLabel("Assignee")
                Button {
                    pickingAssignee = true
                } label: {
                    HStack(spacing: 7) {
                        AssigneeAvatar(workspace: workspace, assigneeId: issue.assigneeId, size: 18)
                        Text(workspace.user(issue.assigneeId)?.name ?? "Unassigned")
                            .foregroundStyle(issue.assigneeId.isEmpty ? .secondary : .primary)
                    }
                    .propertyControl()
                }
                .buttonStyle(.plain)
                .hoverHighlight(cornerRadius: 6)
                .padding(.leading, -8)
                .popover(isPresented: $pickingAssignee, arrowEdge: .bottom) {
                    AssigneePicker(workspace: workspace, selected: issue.assigneeId) { id in
                        workspace.setAssignee(issue, id)
                        pickingAssignee = false
                    }
                }
            }
            GridRow {
                propertyLabel("Estimate")
                PropertyMenu {
                    Picker("Estimate", selection: Binding(get: { issue.estimate }, set: { workspace.setEstimate(issue, $0) })) {
                        ForEach([0.0, 1, 2, 3, 5, 8, 13, 21], id: \.self) { e in
                            Text(e == 0 ? "No estimate" : "\(estimateLabel(e)) points").tag(e)
                        }
                    }
                    .pickerStyle(.inline)
                } label: {
                    Image(systemName: "number")
                        .font(.system(size: 11))
                        .foregroundStyle(.secondary)
                        .frame(width: 14)
                    Text(issue.estimate > 0 ? "\(estimateLabel(issue.estimate)) points" : "No estimate")
                        .foregroundStyle(issue.estimate > 0 ? .primary : .secondary)
                        .contentTransition(.numericText(value: issue.estimate))
                }
            }
            if !issue.labels.isEmpty {
                GridRow {
                    propertyLabel("Labels")
                    FlowLabels(labels: issue.labels)
                        .padding(.vertical, 4)
                }
            }
            if let cycle = workspace.cycles.items.first(where: { $0.id == issue.cycleId }) {
                GridRow {
                    propertyLabel("Cycle")
                    HStack(spacing: 7) {
                        Image(systemName: "arrow.triangle.2.circlepath").foregroundStyle(.secondary).frame(width: 14)
                        Text(cycle.name)
                    }
                    .frame(height: 28)
                }
            }
            if let project = workspace.projects.items.first(where: { $0.id == issue.projectId }) {
                GridRow {
                    propertyLabel("Project")
                    HStack(spacing: 7) {
                        Image(systemName: "cube.fill").foregroundStyle(Color(hex: project.color)).frame(width: 14)
                        Text(project.name).lineLimit(1)
                    }
                    .frame(height: 28)
                }
            }
        }
        .font(.system(size: 13))
    }

    private func propertyLabel(_ text: String) -> some View {
        Text(text).foregroundStyle(.secondary).frame(width: 72, alignment: .leading)
    }
}

private extension View {
    /// A property's value as a control: a padded row the hover fill sits behind.
    func propertyControl() -> some View {
        padding(.horizontal, 8)
            .frame(height: 28)
            .contentShape(Rectangle())
    }
}

/// A property's value that opens a menu of choices: looks like text until the pointer is over it.
private struct PropertyMenu<Content: View, Label: View>: View {
    @ViewBuilder var content: () -> Content
    @ViewBuilder var label: () -> Label

    var body: some View {
        Menu {
            content()
        } label: {
            HStack(spacing: 7) { label() }.propertyControl()
        }
        .menuStyle(.button)
        .buttonStyle(.plain)
        .menuIndicator(.hidden)
        .fixedSize()
        .hoverHighlight(cornerRadius: 6)
        .padding(.leading, -8)
    }
}

private struct FlowLabels: View {
    var labels: [String]

    var body: some View {
        ViewThatFits(in: .horizontal) {
            HStack(spacing: 6) { ForEach(labels, id: \.self) { LabelChip(label: $0) } }
            VStack(alignment: .leading, spacing: 6) { ForEach(labels, id: \.self) { LabelChip(label: $0) } }
        }
    }
}

/// Five thousand people: a search field and the first matches.
private struct AssigneePicker: View {
    var workspace: Workspace
    var selected: String
    var pick: (String) -> Void
    @State private var query = ""

    var body: some View {
        VStack(spacing: 0) {
            HStack(spacing: 8) {
                Image(systemName: "magnifyingglass").foregroundStyle(.secondary)
                TextField("Assign to…", text: $query)
                    .textFieldStyle(.plain)
                    .onSubmit { if let first = matches.first { pick(first.id) } }
            }
            .padding(.horizontal, 12)
            .frame(height: 38)
            Divider()
            ScrollView {
                LazyVStack(spacing: 0) {
                    if query.isEmpty {
                        row(id: "", name: "Unassigned") { EmptyAvatar(size: 18) }
                        if let me = workspace.me {
                            row(id: me.id, name: "\(me.name) (you)") { Avatar(name: me.name, color: me.color, size: 18) }
                        }
                    }
                    ForEach(matches) { user in
                        row(id: user.id, name: user.name) { Avatar(name: user.name, color: user.color, size: 18) }
                    }
                    if matches.isEmpty && !query.isEmpty {
                        Text("No one matches “\(query)”")
                            .font(.callout)
                            .foregroundStyle(.secondary)
                            .padding(20)
                    }
                }
                .padding(6)
            }
        }
        .frame(width: 280, height: 340)
    }

    private var matches: [User] {
        let q = query.trimmingCharacters(in: .whitespaces).lowercased()
        let all = workspace.users.items
        let found = q.isEmpty ? all.filter { !$0.handle.contains(".") } : all.lazy.filter {
            $0.name.lowercased().contains(q) || $0.handle.lowercased().hasPrefix(q)
        }.prefix(40).map { $0 }
        return found
    }

    private func row(id: String, name: String, @ViewBuilder avatar: () -> some View) -> some View {
        Button {
            pick(id)
        } label: {
            HStack(spacing: 8) {
                avatar()
                Text(name).lineLimit(1)
                Spacer()
                if id == selected { Image(systemName: "checkmark").font(.system(size: 11, weight: .semibold)).foregroundStyle(Color.accentColor) }
            }
            .padding(.horizontal, 8)
            .frame(height: 30)
            .contentShape(Rectangle())
        }
        .buttonStyle(.plain)
        .hoverHighlight(cornerRadius: 6)
    }
}

/// Comments, oldest first, ten at a time; and a box to add one.
private struct ActivityView: View {
    var workspace: Workspace
    var issue: Issue
    var comments: SyncbaseLiveQuery<Comment>
    @State private var draft = ""
    @FocusState private var composing: Bool

    var body: some View {
        VStack(alignment: .leading, spacing: 14) {
            HStack(spacing: 6) {
                Text("Activity").font(.system(size: 13, weight: .semibold))
                if let total = comments.total, total > 0 {
                    Text(total.formatted())
                        .font(.system(size: 12).monospacedDigit())
                        .foregroundStyle(.secondary)
                        .contentTransition(.numericText(value: Double(total)))
                }
            }
            if comments.isLoading && comments.items.isEmpty {
                ForEach(0 ..< 2, id: \.self) { _ in
                    HStack(alignment: .top, spacing: 10) {
                        SkeletonBar(width: 24, height: 24)
                        VStack(alignment: .leading, spacing: 6) {
                            SkeletonBar(width: 120)
                            SkeletonBar(width: 220)
                        }
                    }
                }
            } else if comments.items.isEmpty {
                Text("No comments yet.")
                    .font(.callout)
                    .foregroundStyle(.tertiary)
            }
            ForEach(comments.items) { c in
                HStack(alignment: .top, spacing: 10) {
                    let author = workspace.user(c.authorId)
                    Avatar(name: author?.name ?? c.authorId, color: author?.color ?? "#8a8f98", size: 24)
                    VStack(alignment: .leading, spacing: 3) {
                        HStack(alignment: .firstTextBaseline, spacing: 6) {
                            Text(author?.name ?? "Teammate").font(.system(size: 13, weight: .semibold))
                            Text(Date(timeIntervalSince1970: c.createdAt / 1000), format: .relative(presentation: .named))
                                .font(.system(size: 11))
                                .foregroundStyle(.tertiary)
                        }
                        Text(c.body)
                            .font(.system(size: 13))
                            .lineSpacing(2)
                            .foregroundStyle(.primary.opacity(0.85))
                            .textSelection(.enabled)
                            .fixedSize(horizontal: false, vertical: true)
                    }
                }
                .transition(.opacity.combined(with: .move(edge: .bottom)))
            }
            if comments.hasMore, let total = comments.total {
                Button("Show more comments (\(comments.items.count) of \(total))") {
                    comments.query = comments.query.limit((comments.query.limit ?? 10) + 10)
                }
                .buttonStyle(.link)
                .font(.callout)
            }
            composer
        }
    }

    private var composer: some View {
        let empty = draft.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty
        return VStack(alignment: .trailing, spacing: 6) {
            TextField("Leave a comment…", text: $draft, axis: .vertical)
                .lineLimit(2 ... 8)
                .textFieldStyle(.plain)
                .font(.system(size: 13))
                .focused($composing)
            HStack(spacing: 6) {
                if !empty {
                    Text("⌘↩").font(.system(size: 11)).foregroundStyle(.tertiary).transition(.opacity)
                }
                Button("Comment") {
                    workspace.addComment(to: issue, body: draft)
                    draft = ""
                }
                .keyboardShortcut(.return, modifiers: .command)
                .controlSize(.small)
                .disabled(empty)
            }
            .animation(Motion.quick, value: empty)
        }
        .padding(10)
        .background(
            RoundedRectangle(cornerRadius: 10, style: .continuous)
                .fill(Color(nsColor: .textBackgroundColor).opacity(0.65))
        )
        .overlay(
            RoundedRectangle(cornerRadius: 10, style: .continuous)
                .strokeBorder(composing ? Color.accentColor.opacity(0.7) : Color.hairline, lineWidth: 1)
        )
        .animation(Motion.quick, value: composing)
    }
}

// MARK: - Collaborative rich-text description (Y.XmlFragment "body", Tiptap-compatible)

private struct DescriptionEditor: View {
    var workspace: Workspace
    var issue: Issue

    @State private var doc: YrsXmlFragmentDocument?
    @State private var loadedIssueId = ""
    @State private var appliedUpdates: [Data] = []
    @State private var selection = NSRange(location: 0, length: 0)
    @State private var editorHeight: CGFloat = 96
    @State private var isFocused = false

    var body: some View {
        VStack(alignment: .leading, spacing: 8) {
            HStack(spacing: 6) {
                Text("Description").font(.system(size: 13, weight: .semibold))
                Spacer()
                if let doc {
                    FormatToolbar(doc: doc, selection: selection, onSelectionChange: { selection = $0 })
                }
            }

            ZStack(alignment: .topLeading) {
                if let doc {
                    if doc.plainText.isEmpty && !isFocused {
                        Text("Add description…")
                            .font(.system(size: 13))
                            .foregroundStyle(.tertiary)
                            .padding(.horizontal, 10)
                            .padding(.vertical, 9)
                            .allowsHitTesting(false)
                    }
                    DescriptionTextView(
                        doc: doc,
                        nodes: doc.nodes,
                        selection: $selection,
                        measuredHeight: $editorHeight,
                        isFocused: $isFocused
                    )
                    .frame(minHeight: max(88, editorHeight))
                } else {
                    ProgressView().controlSize(.small).padding(10)
                }
            }
            .frame(maxWidth: .infinity, alignment: .leading)
            .background(
                RoundedRectangle(cornerRadius: 8, style: .continuous)
                    .fill(Color(nsColor: .textBackgroundColor).opacity(0.65))
            )
            .overlay(
                RoundedRectangle(cornerRadius: 8, style: .continuous)
                    .strokeBorder(isFocused ? Color.accentColor.opacity(0.7) : Color.hairline, lineWidth: 1)
            )
            .animation(Motion.quick, value: isFocused)
        }
        .onAppear { syncFromStore(reset: loadedIssueId != issue.id) }
        .onChange(of: issue.id) { _, _ in syncFromStore(reset: true) }
        .onChange(of: workspace.client.revision) { _, _ in syncFromStore(reset: false) }
    }

    private func syncFromStore(reset: Bool) {
        let updates = workspace.client.row("Issue", issue.id)?.crdtUpdates["description"] ?? []
        if reset || doc == nil {
            loadedIssueId = issue.id
            selection = NSRange(location: 0, length: 0)
            guard let created = try? YrsXmlFragmentDocument(fieldName: "body", initialUpdates: updates) else { return }
            let issueId = issue.id
            created.onLocalUpdate = { [workspace] update in
                _ = try? workspace.client.write([
                    "op": "crdtUpdate",
                    "model": "Issue",
                    "id": issueId,
                    "field": "description",
                    "update": ["$bytes": [UInt8](update)],
                ])
            }
            doc = created
            appliedUpdates = updates
            return
        }
        guard updates != appliedUpdates, let doc else { return }
        try? doc.applyRemoteUpdates(updates)
        appliedUpdates = updates
    }
}

private struct FormatToolbar: View {
    var doc: YrsXmlFragmentDocument
    var selection: NSRange
    var onSelectionChange: (NSRange) -> Void

    var body: some View {
        let slots = DescriptionCodec.flatten(doc.nodes)
        let activeBlock = DescriptionCodec.slot(containing: selection.location, in: slots)

        HStack(spacing: 2) {
            formatButton("B", bold: true, active: DescriptionCodec.hasMark("bold", in: selection, slots: slots), help: "Bold") {
                DescriptionCodec.toggleMark("bold", in: selection, slots: slots, doc: doc)
            }
            formatButton("I", italic: true, active: DescriptionCodec.hasMark("italic", in: selection, slots: slots), help: "Italic") {
                DescriptionCodec.toggleMark("italic", in: selection, slots: slots, doc: doc)
            }
            formatButton("</>", mono: true, active: DescriptionCodec.hasMark("code", in: selection, slots: slots), help: "Inline code") {
                DescriptionCodec.toggleMark("code", in: selection, slots: slots, doc: doc)
            }
            Divider().frame(height: 14).padding(.horizontal, 2)
            formatButton("H2", bold: true, active: activeBlock?.kind == .heading(2), help: "Heading") {
                toggleBlock(.heading(2), activeBlock: activeBlock, slots: slots)
            }
            formatIconButton("list.bullet", active: activeBlock?.kind == .bullet, help: "Bullet list") {
                toggleBlock(.bullet, activeBlock: activeBlock, slots: slots)
            }
            formatIconButton("curlybraces", active: activeBlock?.kind == .codeBlock, help: "Code block") {
                toggleBlock(.codeBlock, activeBlock: activeBlock, slots: slots)
            }
        }
    }

    private func toggleBlock(_ target: DescriptionCodec.BlockKind, activeBlock: DescriptionCodec.BlockSlot?, slots: [DescriptionCodec.BlockSlot]) {
        let nextKind: DescriptionCodec.BlockKind = activeBlock?.kind == target ? .paragraph : target
        DescriptionCodec.setBlockKind(nextKind, at: selection.location, slots: slots, doc: doc)
        onSelectionChange(selection)
    }

    private func formatButton(_ label: String, bold: Bool = false, italic: Bool = false, mono: Bool = false, active: Bool, help: String, action: @escaping () -> Void) -> some View {
        Button(action: action) {
            Text(label)
                .font(mono ? .system(size: 11, design: .monospaced) : .system(size: 11, weight: bold ? .bold : .medium))
                .italic(italic)
                .frame(minWidth: 22, minHeight: 20)
                .padding(.horizontal, 3)
                .foregroundStyle(active ? Color.accentColor : .secondary)
                .contentShape(Rectangle())
        }
        .buttonStyle(.plain)
        .hoverHighlight(cornerRadius: 5, active: active)
        .help(help)
    }

    private func formatIconButton(_ systemName: String, active: Bool, help: String, action: @escaping () -> Void) -> some View {
        Button(action: action) {
            Image(systemName: systemName)
                .font(.system(size: 11, weight: .medium))
                .frame(minWidth: 22, minHeight: 20)
                .padding(.horizontal, 3)
                .foregroundStyle(active ? Color.accentColor : .secondary)
                .contentShape(Rectangle())
        }
        .buttonStyle(.plain)
        .hoverHighlight(cornerRadius: 5, active: active)
        .help(help)
    }
}

/// Native AppKit `NSTextView` bound 1:1 (UTF-16 offsets) to a `YrsXmlFragmentDocument`.
private struct DescriptionTextView: NSViewRepresentable {
    var doc: YrsXmlFragmentDocument
    var nodes: [YrsXmlNode]
    @Binding var selection: NSRange
    @Binding var measuredHeight: CGFloat
    @Binding var isFocused: Bool

    func makeCoordinator() -> Coordinator {
        Coordinator(parent: self)
    }

    func makeNSView(context: Context) -> RichTextView {
        let textView = RichTextView()
        textView.delegate = context.coordinator
        textView.isEditable = true
        textView.isSelectable = true
        textView.isRichText = true
        textView.allowsUndo = false
        textView.drawsBackground = false
        textView.isAutomaticQuoteSubstitutionEnabled = false
        textView.isAutomaticDashSubstitutionEnabled = false
        textView.isAutomaticSpellingCorrectionEnabled = false
        textView.textContainerInset = NSSize(width: 8, height: 8)
        textView.isVerticallyResizable = true
        textView.isHorizontallyResizable = false
        textView.textContainer?.widthTracksTextView = true
        textView.textContainer?.lineFragmentPadding = 2
        textView.font = .systemFont(ofSize: 13)
        textView.textColor = .labelColor
        textView.insertionPointColor = .controlAccentColor
        textView.onFocusChange = { focused in
            DispatchQueue.main.async { self.isFocused = focused }
        }
        textView.onFormatShortcut = { mark in
            let slots = DescriptionCodec.flatten(context.coordinator.parent.doc.nodes)
            DescriptionCodec.toggleMark(mark, in: textView.selectedRange(), slots: slots, doc: context.coordinator.parent.doc)
        }
        textView.onLayoutChange = { [weak coordinator = context.coordinator] tv in
            coordinator?.updateHeight(tv)
        }
        context.coordinator.applyNodes(nodes, to: textView, force: true)
        return textView
    }

    func updateNSView(_ textView: RichTextView, context: Context) {
        context.coordinator.parent = self
        context.coordinator.applyNodes(nodes, to: textView, force: false)
    }

    final class Coordinator: NSObject, NSTextViewDelegate {
        var parent: DescriptionTextView
        var lastNodes: [YrsXmlNode] = []
        var lastSlots: [DescriptionCodec.BlockSlot] = []
        var isApplying = false

        init(parent: DescriptionTextView) {
            self.parent = parent
        }

        func applyNodes(_ nodes: [YrsXmlNode], to textView: RichTextView, force: Bool) {
            guard force || nodes != lastNodes else { return }
            isApplying = true
            defer { isApplying = false }

            let (attributed, slots) = DescriptionCodec.render(nodes)
            let prevSelection = textView.selectedRange()
            textView.blockSlots = slots
            textView.textStorage?.setAttributedString(attributed)

            let maxLen = attributed.length
            let loc = min(prevSelection.location, maxLen)
            let len = min(prevSelection.length, maxLen - loc)
            textView.setSelectedRange(NSRange(location: loc, length: len))
            textView.needsDisplay = true

            lastNodes = nodes
            lastSlots = slots
            updateHeight(textView)
        }

        func textDidChange(_ notification: Notification) {
            guard !isApplying, let textView = notification.object as? RichTextView else { return }
            let newText = textView.string
            let newSel = textView.selectedRange()
            DescriptionCodec.applyTextChange(newText: newText, oldSlots: lastSlots, doc: parent.doc)
            applyNodes(parent.doc.nodes, to: textView, force: true)
            let maxLen = (textView.string as NSString).length
            let clamped = NSRange(location: min(newSel.location, maxLen), length: min(newSel.length, max(0, maxLen - min(newSel.location, maxLen))))
            textView.setSelectedRange(clamped)
            DispatchQueue.main.async {
                self.parent.selection = clamped
            }
            updateHeight(textView)
        }

        func textViewDidChangeSelection(_ notification: Notification) {
            guard !isApplying, let textView = notification.object as? RichTextView else { return }
            let range = textView.selectedRange()
            DispatchQueue.main.async {
                self.parent.selection = range
            }
        }

        func updateHeight(_ textView: RichTextView) {
            guard textView.bounds.width > 20,
                  let layoutManager = textView.layoutManager,
                  let container = textView.textContainer
            else { return }
            container.containerSize = NSSize(width: textView.bounds.width - textView.textContainerInset.width * 2, height: .greatestFiniteMagnitude)
            layoutManager.ensureLayout(for: container)
            let used = layoutManager.usedRect(for: container)
            let target = max(88, ceil(used.height + textView.textContainerInset.height * 2 + 10))
            if abs(parent.measuredHeight - target) > 1 {
                DispatchQueue.main.async {
                    self.parent.measuredHeight = target
                }
            }
        }
    }
}

/// Custom `NSTextView` that draws list bullets, numbers, blockquote bars, and code block fills
/// in its background without inserting non-CRDT characters into the text buffer.
private final class RichTextView: NSTextView {
    var blockSlots: [DescriptionCodec.BlockSlot] = []
    var onFocusChange: ((Bool) -> Void)?
    var onFormatShortcut: ((String) -> Void)?
    var onLayoutChange: ((RichTextView) -> Void)?
    private var lastLayoutWidth: CGFloat = 0

    override func setFrameSize(_ newSize: NSSize) {
        super.setFrameSize(newSize)
        if abs(newSize.width - lastLayoutWidth) > 1 {
            lastLayoutWidth = newSize.width
            onLayoutChange?(self)
        }
    }

    override func becomeFirstResponder() -> Bool {
        let ok = super.becomeFirstResponder()
        if ok { onFocusChange?(true) }
        return ok
    }

    override func resignFirstResponder() -> Bool {
        let ok = super.resignFirstResponder()
        if ok { onFocusChange?(false) }
        return ok
    }

    override func performKeyEquivalent(with event: NSEvent) -> Bool {
        if event.modifierFlags.intersection(.deviceIndependentFlagsMask) == .command,
           let key = event.charactersIgnoringModifiers?.lowercased()
        {
            switch key {
            case "b":
                onFormatShortcut?("bold")
                return true
            case "i":
                onFormatShortcut?("italic")
                return true
            case "e":
                onFormatShortcut?("code")
                return true
            default:
                break
            }
        }
        return super.performKeyEquivalent(with: event)
    }

    override func drawBackground(in rect: NSRect) {
        super.drawBackground(in: rect)
        guard let layoutManager, let textContainer else { return }
        let origin = textContainerOrigin
        let totalLen = (string as NSString).length

        for slot in blockSlots {
            let lineRect: NSRect
            if slot.utf16Range.location < totalLen {
                let glyphIdx = layoutManager.glyphIndexForCharacter(at: slot.utf16Range.location)
                lineRect = layoutManager.lineFragmentRect(forGlyphAt: glyphIdx, effectiveRange: nil)
            } else {
                lineRect = layoutManager.extraLineFragmentRect
            }
            guard !lineRect.isEmpty else { continue }
            let y = lineRect.minY + origin.y

            switch slot.kind {
            case .bullet:
                let dot = NSRect(x: origin.x + 6, y: y + (lineRect.height - 4.5) / 2, width: 4.5, height: 4.5)
                NSColor.secondaryLabelColor.setFill()
                NSBezierPath(ovalIn: dot).fill()
            case let .ordered(n):
                let attrs: [NSAttributedString.Key: Any] = [
                    .font: NSFont.monospacedDigitSystemFont(ofSize: 12, weight: .regular),
                    .foregroundColor: NSColor.secondaryLabelColor,
                ]
                ("\(n)." as NSString).draw(at: NSPoint(x: origin.x + 2, y: y + 1), withAttributes: attrs)
            case .blockquote:
                let bar = NSRect(x: origin.x + 4, y: y + 2, width: 2.5, height: max(12, lineRect.height - 4))
                NSColor.tertiaryLabelColor.setFill()
                NSBezierPath(roundedRect: bar, xRadius: 1, yRadius: 1).fill()
            case .codeBlock:
                let blockRect = NSRect(
                    x: origin.x + 2,
                    y: y - 1,
                    width: max(40, textContainer.size.width - 4),
                    height: lineRect.height + 2
                )
                NSColor.quaternaryLabelColor.withAlphaComponent(0.28).setFill()
                NSBezierPath(roundedRect: blockRect, xRadius: 4, yRadius: 4).fill()
            case .paragraph, .heading:
                break
            }
        }
    }
}

/// Converts between a Tiptap `Y.XmlFragment` node tree and `NSAttributedString` + 1:1 `BlockSlot` table.
private enum DescriptionCodec {
    enum BlockKind: Equatable {
        case paragraph
        case heading(Int)
        case bullet
        case ordered(Int)
        case blockquote
        case codeBlock
    }

    struct BlockSlot {
        var kind: BlockKind
        var blockPath: [UInt32]
        var textPath: [UInt32]?
        var deltas: [YrsXmlDelta]
        var text: String
        var utf16Range: NSRange
    }

    static func flatten(_ nodes: [YrsXmlNode]) -> [BlockSlot] {
        var slots: [BlockSlot] = []
        var offset = 0

        func emitLeaf(kind: BlockKind, blockPath: [UInt32], children: [YrsXmlNode]) {
            var deltas: [YrsXmlDelta] = []
            var textPath: [UInt32]?
            for (i, child) in children.enumerated() {
                if case let .text(d) = child {
                    if textPath == nil { textPath = blockPath + [UInt32(i)] }
                    deltas.append(contentsOf: d)
                }
            }
            let text = deltas.map(\.insert).joined()
            let len = (text as NSString).length
            if !slots.isEmpty { offset += 1 } // '\n' separator
            slots.append(BlockSlot(
                kind: kind,
                blockPath: blockPath,
                textPath: textPath,
                deltas: deltas,
                text: text,
                utf16Range: NSRange(location: offset, length: len)
            ))
            offset += len
        }

        func walk(_ list: [YrsXmlNode], parentPath: [UInt32], listKind: String? = nil, ordinal: Int = 0, inQuote: Bool = false) {
            var itemIndex = 0
            for (i, node) in list.enumerated() {
                let path = parentPath + [UInt32(i)]
                switch node {
                case let .element(tag, attrs, children):
                    switch tag {
                    case "paragraph":
                        let kind: BlockKind = switch listKind {
                        case "bulletList": .bullet
                        case "orderedList": .ordered(max(1, ordinal))
                        default: inQuote ? .blockquote : .paragraph
                        }
                        emitLeaf(kind: kind, blockPath: path, children: children)
                    case "heading":
                        let level = Int(attrs["level"]?.intValue ?? 2)
                        emitLeaf(kind: .heading(max(1, min(3, level))), blockPath: path, children: children)
                    case "codeBlock":
                        emitLeaf(kind: .codeBlock, blockPath: path, children: children)
                    case "bulletList":
                        walk(children, parentPath: path, listKind: "bulletList", inQuote: inQuote)
                    case "orderedList":
                        walk(children, parentPath: path, listKind: "orderedList", inQuote: inQuote)
                    case "listItem":
                        itemIndex += 1
                        walk(children, parentPath: path, listKind: listKind, ordinal: itemIndex, inQuote: inQuote)
                    case "blockquote":
                        walk(children, parentPath: path, listKind: listKind, ordinal: ordinal, inQuote: true)
                    default:
                        if children.contains(where: { if case .element = $0 { return true }; return false }) {
                            walk(children, parentPath: path, listKind: listKind, ordinal: ordinal, inQuote: inQuote)
                        } else {
                            emitLeaf(kind: .paragraph, blockPath: path, children: children)
                        }
                    }
                case let .text(deltas):
                    let text = deltas.map(\.insert).joined()
                    let len = (text as NSString).length
                    if !slots.isEmpty { offset += 1 }
                    slots.append(BlockSlot(
                        kind: .paragraph,
                        blockPath: path,
                        textPath: path,
                        deltas: deltas,
                        text: text,
                        utf16Range: NSRange(location: offset, length: len)
                    ))
                    offset += len
                }
            }
        }

        walk(nodes, parentPath: [])
        return slots
    }

    static func render(_ nodes: [YrsXmlNode]) -> (NSAttributedString, [BlockSlot]) {
        let slots = flatten(nodes)
        let out = NSMutableAttributedString()

        for (idx, slot) in slots.enumerated() {
            if idx > 0 {
                out.append(NSAttributedString(string: "\n", attributes: baseAttributes(for: slot.kind)))
            }
            let base = baseAttributes(for: slot.kind)
            if slot.deltas.isEmpty || slot.text.isEmpty {
                // Keep paragraph attributes on empty lines so empty headings/bullets still look right.
                continue
            }
            for delta in slot.deltas where !delta.insert.isEmpty {
                var attrs = base
                var font = (base[.font] as? NSFont) ?? .systemFont(ofSize: 13)
                if delta.isCode {
                    font = .monospacedSystemFont(ofSize: 12, weight: .regular)
                    attrs[.backgroundColor] = NSColor.quaternaryLabelColor.withAlphaComponent(0.35)
                } else {
                    if delta.isBold {
                        font = NSFontManager.shared.convert(font, toHaveTrait: .boldFontMask)
                    }
                    if delta.isItalic {
                        font = NSFontManager.shared.convert(font, toHaveTrait: .italicFontMask)
                    }
                }
                attrs[.font] = font
                if delta.isStrike {
                    attrs[.strikethroughStyle] = NSUnderlineStyle.single.rawValue
                }
                out.append(NSAttributedString(string: delta.insert, attributes: attrs))
            }
        }
        return (out, slots)
    }

    private static func baseAttributes(for kind: BlockKind) -> [NSAttributedString.Key: Any] {
        let style = NSMutableParagraphStyle()
        style.lineSpacing = 3
        style.paragraphSpacing = 6

        let font: NSFont
        var color: NSColor = .labelColor

        switch kind {
        case .paragraph:
            font = .systemFont(ofSize: 13)
        case let .heading(level):
            let size: CGFloat = level == 1 ? 17 : level == 2 ? 15 : 13.5
            font = .systemFont(ofSize: size, weight: .semibold)
            style.paragraphSpacingBefore = 4
        case .bullet:
            font = .systemFont(ofSize: 13)
            style.firstLineHeadIndent = 18
            style.headIndent = 18
            style.paragraphSpacing = 3
        case .ordered:
            font = .systemFont(ofSize: 13)
            style.firstLineHeadIndent = 22
            style.headIndent = 22
            style.paragraphSpacing = 3
        case .blockquote:
            font = .systemFont(ofSize: 13)
            color = .secondaryLabelColor
            style.firstLineHeadIndent = 14
            style.headIndent = 14
        case .codeBlock:
            font = .monospacedSystemFont(ofSize: 12, weight: .regular)
            style.firstLineHeadIndent = 8
            style.headIndent = 8
            style.paragraphSpacing = 4
        }
        return [
            .font: font,
            .foregroundColor: color,
            .paragraphStyle: style,
        ]
    }

    static func slot(containing location: Int, in slots: [BlockSlot]) -> BlockSlot? {
        for s in slots {
            if location >= s.utf16Range.location && location <= s.utf16Range.location + s.utf16Range.length {
                return s
            }
        }
        return slots.last
    }

    static func hasMark(_ mark: String, in range: NSRange, slots: [BlockSlot]) -> Bool {
        guard range.length > 0 else { return false }
        for slot in slots {
            let inter = NSIntersectionRange(range, slot.utf16Range)
            guard inter.length > 0 else { continue }
            let localStart = inter.location - slot.utf16Range.location
            let localEnd = localStart + inter.length
            var cursor = 0
            for delta in slot.deltas {
                let dLen = (delta.insert as NSString).length
                let dEnd = cursor + dLen
                if dEnd > localStart && cursor < localEnd {
                    if let val = delta.attrs[mark], val != .null {
                        return true
                    }
                }
                cursor = dEnd
            }
        }
        return false
    }

    @MainActor
    static func toggleMark(_ mark: String, in range: NSRange, slots: [BlockSlot], doc: YrsXmlFragmentDocument) {
        guard range.length > 0 else { return }
        let removing = hasMark(mark, in: range, slots: slots)
        let value: SyncbaseValue = removing ? .null : .object([:])
        for slot in slots {
            guard let textPath = slot.textPath else { continue }
            let inter = NSIntersectionRange(range, slot.utf16Range)
            guard inter.length > 0 else { continue }
            let localStart = UInt32(inter.location - slot.utf16Range.location)
            let localLen = UInt32(inter.length)
            _ = try? doc.formatText(path: textPath, at: localStart, length: localLen, marks: [mark: value])
        }
    }

    @MainActor
    static func setBlockKind(_ newKind: BlockKind, at location: Int, slots: [BlockSlot], doc: YrsXmlFragmentDocument) {
        if slots.isEmpty {
            _ = try? doc.insertNodes([buildBlock(kind: newKind, deltas: [])], at: 0)
            return
        }
        guard let idx = slots.firstIndex(where: { location >= $0.utf16Range.location && location <= $0.utf16Range.location + $0.utf16Range.length }) ?? slots.indices.last else {
            return
        }
        var updated = slots
        updated[idx].kind = newKind
        _ = try? doc.replaceFragment(with: rebuildNodes(from: updated))
    }

    /// Apply a user edit from `NSTextView` back into `YrsXmlFragmentDocument`.
    /// Uses surgical `xmlTextDelete`/`xmlTextInsert` for single-block edits so inline marks
    /// and concurrent remote edits merge cleanly character-by-character.
    @MainActor
    static func applyTextChange(newText: String, oldSlots: [BlockSlot], doc: YrsXmlFragmentDocument) {
        if newText.isEmpty {
            if !oldSlots.isEmpty {
                _ = try? doc.replaceFragment(with: [.paragraph([])])
            }
            return
        }

        let newLines = newText.split(separator: "\n", omittingEmptySubsequences: false).map(String.init)

        // First typing into an empty document.
        if oldSlots.isEmpty {
            let nodes = newLines.map { YrsXmlNode.paragraph($0.isEmpty ? [] : [YrsXmlDelta(insert: $0)]) }
            _ = try? doc.insertNodes(nodes, at: 0)
            return
        }

        // Common case: same line count -> diff only the line(s) whose text changed in-place.
        if newLines.count == oldSlots.count {
            for (slot, line) in zip(oldSlots, newLines) where slot.text != line {
                applyMinimalDiff(oldText: slot.text, newText: line, slot: slot, doc: doc)
            }
            return
        }

        // Single-line split (user pressed Return inside a top-level paragraph/heading).
        if newLines.count == oldSlots.count + 1 {
            var changedIdx: Int?
            for i in 0 ..< oldSlots.count {
                if newLines[i] != oldSlots[i].text {
                    changedIdx = i
                    break
                }
            }
            if let i = changedIdx,
               oldSlots[i].blockPath.count == 1,
               oldSlots[i].kind == .paragraph || oldSlots[i].kind == .heading(1) || oldSlots[i].kind == .heading(2) || oldSlots[i].kind == .heading(3),
               newLines[i] + newLines[i + 1] == oldSlots[i].text
            {
                let splitUtf16 = (newLines[i] as NSString).length
                let tailLen = (newLines[i + 1] as NSString).length
                if tailLen > 0, let textPath = oldSlots[i].textPath {
                    _ = try? doc.deleteText(path: textPath, at: UInt32(splitUtf16), length: UInt32(tailLen))
                }
                let nextDeltas = newLines[i + 1].isEmpty ? [] : [YrsXmlDelta(insert: newLines[i + 1])]
                _ = try? doc.insertNodes([.paragraph(nextDeltas)], at: oldSlots[i].blockPath[0] + 1)
                return
            }
        }

        // General structural change (multi-line paste, list split, or joining lines):
        // preserve existing block kinds and marks on unchanged prefix/suffix lines.
        var prefix = 0
        while prefix < min(oldSlots.count, newLines.count) && oldSlots[prefix].text == newLines[prefix] {
            prefix += 1
        }
        var suffix = 0
        while suffix < min(oldSlots.count - prefix, newLines.count - prefix) &&
            oldSlots[oldSlots.count - 1 - suffix].text == newLines[newLines.count - 1 - suffix]
        {
            suffix += 1
        }

        var rebuilt: [BlockSlot] = []
        for i in 0 ..< prefix {
            rebuilt.append(oldSlots[i])
        }
        let midStart = prefix
        let midEnd = newLines.count - suffix
        let templateKind = (prefix < oldSlots.count ? oldSlots[prefix].kind : oldSlots.last?.kind) ?? .paragraph
        for i in midStart ..< midEnd {
            let line = newLines[i]
            let kind: BlockKind = (i == midStart) ? templateKind : (templateKind == .bullet || templateKind == .codeBlock ? templateKind : .paragraph)
            rebuilt.append(BlockSlot(
                kind: kind,
                blockPath: [],
                textPath: nil,
                deltas: line.isEmpty ? [] : [YrsXmlDelta(insert: line)],
                text: line,
                utf16Range: NSRange(location: 0, length: 0)
            ))
        }
        for i in (oldSlots.count - suffix) ..< oldSlots.count {
            rebuilt.append(oldSlots[i])
        }
        _ = try? doc.replaceFragment(with: rebuildNodes(from: rebuilt))
    }

    @MainActor
    private static func applyMinimalDiff(oldText: String, newText: String, slot: BlockSlot, doc: YrsXmlFragmentDocument) {
        guard let textPath = slot.textPath else {
            if !newText.isEmpty {
                _ = try? doc.insertNodes([.text(deltas: [YrsXmlDelta(insert: newText)])], parentPath: slot.blockPath, at: 0)
            }
            return
        }
        let oldUnits = Array(oldText.utf16)
        let newUnits = Array(newText.utf16)
        let minLen = min(oldUnits.count, newUnits.count)

        var prefix = 0
        while prefix < minLen && oldUnits[prefix] == newUnits[prefix] { prefix += 1 }

        var suffix = 0
        while suffix < (minLen - prefix) && oldUnits[oldUnits.count - 1 - suffix] == newUnits[newUnits.count - 1 - suffix] {
            suffix += 1
        }

        let deleteLen = oldUnits.count - prefix - suffix
        let insertEnd = newUnits.count - suffix
        let inserted = insertEnd > prefix ? String(decoding: newUnits[prefix ..< insertEnd], as: UTF16.self) : ""

        if deleteLen > 0 {
            _ = try? doc.deleteText(path: textPath, at: UInt32(prefix), length: UInt32(deleteLen))
        }
        if !inserted.isEmpty {
            _ = try? doc.insertText(inserted, path: textPath, at: UInt32(prefix))
        }
    }

    private static func buildBlock(kind: BlockKind, deltas: [YrsXmlDelta]) -> YrsXmlNode {
        switch kind {
        case .paragraph: .paragraph(deltas)
        case let .heading(level): .heading(level: level, deltas)
        case .bullet: .bulletList([.listItem([.paragraph(deltas)])])
        case .ordered: .orderedList([.listItem([.paragraph(deltas)])])
        case .blockquote: .blockquote([.paragraph(deltas)])
        case .codeBlock: .codeBlock(text: deltas.map(\.insert).joined())
        }
    }

    private static func rebuildNodes(from slots: [BlockSlot]) -> [YrsXmlNode] {
        var result: [YrsXmlNode] = []
        var i = 0
        while i < slots.count {
            let slot = slots[i]
            switch slot.kind {
            case .bullet:
                var items: [YrsXmlNode] = []
                while i < slots.count, slots[i].kind == .bullet {
                    items.append(.listItem([.paragraph(slots[i].deltas)]))
                    i += 1
                }
                result.append(.bulletList(items))
            case .ordered:
                var items: [YrsXmlNode] = []
                while i < slots.count, case .ordered = slots[i].kind {
                    items.append(.listItem([.paragraph(slots[i].deltas)]))
                    i += 1
                }
                result.append(.orderedList(items))
            case .blockquote:
                var paragraphs: [YrsXmlNode] = []
                while i < slots.count, slots[i].kind == .blockquote {
                    paragraphs.append(.paragraph(slots[i].deltas))
                    i += 1
                }
                result.append(.blockquote(paragraphs))
            case .paragraph:
                result.append(.paragraph(slot.deltas))
                i += 1
            case let .heading(level):
                result.append(.heading(level: level, slot.deltas))
                i += 1
            case .codeBlock:
                result.append(.codeBlock(text: slot.deltas.map(\.insert).joined()))
                i += 1
            }
        }
        return result.isEmpty ? [.paragraph([])] : result
    }
}

