import SwiftUI

struct PageEditorView: View {
    let store: DocsStore
    let editorController: EditorController

    @State private var titleDraft = ""
    @State private var summaryDraft = ""
    @State private var syncedPageId: String?
    @State private var addingTag = false
    @State private var tagDraft = ""
    @State private var showEmojiPicker = false
    @State private var showStatusPicker = false
    @State private var iconHovered = false

    private let iconChoices = ["📄", "👋", "🗓️", "🌍", "✍️", "⚡", "🔀", "🚨", "🎯", "📈", "🧭", "🛠️", "📘", "🚀", "💡", "📌", "✅", "🔒"]

    var body: some View {
        Group {
            if let page = store.shownPage {
                pageDocument(page)
                    .id(page.id)
                    .transition(.asymmetric(
                        insertion: .opacity.combined(with: .offset(y: 6)),
                        removal: .opacity
                    ))
            } else if let selected = store.selectedPageId, !store.livePages.isEmpty {
                NotSharedView(userId: store.me, pageId: selected)
                    .transition(.opacity)
            } else {
                VStack(spacing: 12) {
                    ProgressView().controlSize(.regular)
                    Text("Opening workspace…")
                        .font(.system(size: 13))
                        .foregroundStyle(Theme.textMuted)
                }
                .frame(maxWidth: .infinity, maxHeight: .infinity)
            }
        }
        .frame(maxWidth: .infinity, maxHeight: .infinity)
        .background(Theme.canvas)
        .animation(Theme.springSmooth, value: store.selectedPageId)
        .overlay(alignment: .bottom) {
            VStack(spacing: 10) {
                if let toast = store.toastMessage {
                    ToastPill(message: toast)
                        .transition(.asymmetric(
                            insertion: .move(edge: .bottom).combined(with: .opacity).combined(with: .scale(scale: 0.94)),
                            removal: .opacity.combined(with: .scale(scale: 0.96))
                        ))
                }

                if let active = store.activeProposal,
                   active.pageId == store.selectedPageId || active.proposal?.newPageId == store.selectedPageId
                {
                    ProposalReviewBar(
                        active: active,
                        onAccept: {
                            withAnimation(Theme.springSmooth) {
                                store.acceptProposal()
                            }
                        },
                        onDiscard: {
                            withAnimation(Theme.springSmooth) {
                                store.discardProposal()
                            }
                        }
                    )
                    .padding(.horizontal, 20)
                    .transition(.asymmetric(
                        insertion: .move(edge: .bottom).combined(with: .opacity).combined(with: .scale(scale: 0.96)),
                        removal: .move(edge: .bottom).combined(with: .opacity)
                    ))
                }
            }
            .padding(.bottom, 18)
        }
        .animation(Theme.springSmooth, value: store.activeProposal?.phase)
        .animation(Theme.springSnappy, value: store.toastMessage)
    }

    @ViewBuilder
    private func pageDocument(_ page: DocPage) -> some View {
        let livePage = store.liveSelectedPage
        let isSummaryProposed = store.isPreviewingCurrentPage && livePage != nil && page.summary != livePage!.summary
        let isStatusProposed = store.isPreviewingCurrentPage && livePage != nil && (page.status != livePage!.status || page.revision != livePage!.revision)
        let existingTags = store.tags(for: page.id)
        let proposedAddedTags = store.isPreviewingCurrentPage ? (store.activeProposal?.proposal?.addedTags ?? []) : []
        let subpages = store.children(spaceId: page.spaceId, parentId: page.id)

        ScrollViewReader { scrollProxy in
            ScrollView {
                VStack(alignment: .leading, spacing: 0) {
                    Color.clear
                        .frame(height: 1)
                        .id("doc-top")

                    // Page emoji icon
                    Button {
                        if store.isCurrentPageEditable { showEmojiPicker.toggle() }
                    } label: {
                        Text(page.icon.isEmpty ? "📄" : page.icon)
                            .font(.system(size: 42))
                            .padding(6)
                            .background(
                                RoundedRectangle(cornerRadius: 10)
                                    .fill((showEmojiPicker || (iconHovered && store.isCurrentPageEditable)) ? Theme.hover : Color.clear)
                            )
                            .scaleEffect(iconHovered && store.isCurrentPageEditable ? 1.04 : 1.0)
                            .animation(Theme.springSnappy, value: iconHovered)
                    }
                    .buttonStyle(TactilePressStyle())
                    .onHover { iconHovered = $0 }
                    .popover(isPresented: $showEmojiPicker, arrowEdge: .bottom) {
                        LazyVGrid(columns: Array(repeating: GridItem(.fixed(34)), count: 6), spacing: 6) {
                            ForEach(iconChoices, id: \.self) { emoji in
                                Button {
                                    store.updateIcon(emoji)
                                    showEmojiPicker = false
                                } label: {
                                    Text(emoji)
                                        .font(.system(size: 21))
                                        .frame(width: 32, height: 32)
                                        .background(emoji == page.icon ? Theme.accentSoft : Color.clear, in: RoundedRectangle(cornerRadius: 6))
                                }
                                .buttonStyle(TactilePressStyle())
                            }
                        }
                        .padding(10)
                    }
                    .padding(.bottom, 6)

                    // Title (full contrast Text when view-only / previewing so it never dims)
                    if store.isCurrentPageEditable {
                        TextField("Untitled", text: $titleDraft, axis: .vertical)
                            .textFieldStyle(.plain)
                            .font(.system(size: 34, weight: .bold))
                            .tracking(-0.55)
                            .foregroundStyle(Theme.textPrimary)
                            .onChange(of: titleDraft) { _, next in
                                if syncedPageId == page.id, store.isCurrentPageEditable, next != page.title {
                                    store.updateTitle(next)
                                }
                            }
                            .padding(.bottom, 8)
                    } else {
                        Text(page.title.isEmpty ? "Untitled" : page.title)
                            .font(.system(size: 34, weight: .bold))
                            .tracking(-0.55)
                            .foregroundStyle(Theme.textPrimary)
                            .textSelection(.enabled)
                            .padding(.bottom, 8)
                    }

                    // Summary (animates smoothly into violet proposed diff box during AI overlay)
                    if store.isCurrentPageEditable || !page.summary.isEmpty {
                        VStack(alignment: .leading, spacing: 5) {
                            if isSummaryProposed {
                                HStack(spacing: 5) {
                                    Image(systemName: "sparkles")
                                        .font(.system(size: 9.5, weight: .bold))
                                    Text("PROPOSED SUMMARY")
                                        .font(.system(size: 9.5, weight: .bold))
                                        .tracking(0.4)
                                }
                                .foregroundStyle(Theme.purple)
                                .transition(.opacity.combined(with: .offset(y: -3)))
                            }
                            if store.isCurrentPageEditable {
                                TextField("Add a one-line summary…", text: $summaryDraft, axis: .vertical)
                                    .textFieldStyle(.plain)
                                    .font(.system(size: 16))
                                    .lineSpacing(3.5)
                                    .foregroundStyle(isSummaryProposed ? Theme.textPrimary : Theme.textMuted)
                                    .onChange(of: summaryDraft) { _, next in
                                        if syncedPageId == page.id, store.isCurrentPageEditable, next != page.summary {
                                            store.updateSummary(next)
                                        }
                                    }
                            } else {
                                Text(page.summary)
                                    .font(.system(size: 16))
                                    .lineSpacing(3.5)
                                    .foregroundStyle(isSummaryProposed ? Theme.textPrimary : Theme.textMuted)
                                    .textSelection(.enabled)
                            }
                        }
                        .padding(isSummaryProposed ? 11 : 0)
                        .background(isSummaryProposed ? Theme.purple.opacity(0.09) : Color.clear, in: RoundedRectangle(cornerRadius: 9))
                        .overlay(
                            RoundedRectangle(cornerRadius: 9)
                                .strokeBorder(isSummaryProposed ? Theme.purple.opacity(0.45) : Color.clear, lineWidth: 1)
                        )
                        .animation(Theme.springSmooth, value: isSummaryProposed)
                        .padding(.bottom, 16)
                    }

                // Breathable two-part metadata section: never truncates status or "Edited by"
                VStack(alignment: .leading, spacing: 10) {
                    HStack(alignment: .center, spacing: 10) {
                        statusControl(page: page, proposed: isStatusProposed)
                            .fixedSize()

                        if Int(page.revision) > 0 {
                            Text("rev \(Int(page.revision))")
                                .font(.system(size: 12, weight: .medium, design: .monospaced))
                                .foregroundStyle(Theme.textMuted)
                                .contentTransition(.numericText())
                                .fixedSize()
                        }

                        Spacer(minLength: 8)

                        HStack(spacing: 6) {
                            let editor = personOf(page.updatedBy.isEmpty ? page.createdBy : page.updatedBy)
                            Avatar(person: editor, size: 17)
                            Text("Edited by \(editor.firstName) · \(timeAgo(page.updatedAt))")
                                .font(.system(size: 12))
                                .foregroundStyle(Theme.textFaint)
                                .lineLimit(1)
                        }
                    }

                    // Wrapping FlowLayout for LWW-set tags + proposed overlay tags
                    if !existingTags.isEmpty || store.isCurrentPageEditable {
                        FlowLayout(spacing: 6, lineSpacing: 6) {
                            ForEach(existingTags, id: \.self) { tag in
                                let isNewFromProposal = proposedAddedTags.contains(tag)
                                TagChipView(
                                    tag: tag,
                                    proposed: isNewFromProposal,
                                    editable: store.isCurrentPageEditable,
                                    onRemove: {
                                        withAnimation(Theme.springSnappy) {
                                            store.removeTag(tag)
                                        }
                                    }
                                )
                                .transition(.scale(scale: 0.85).combined(with: .opacity))
                            }

                            if store.isCurrentPageEditable {
                                if addingTag {
                                    TextField("tag", text: $tagDraft)
                                        .textFieldStyle(.plain)
                                        .font(.system(size: 11.5))
                                        .frame(width: 78)
                                        .padding(.horizontal, 8)
                                        .padding(.vertical, 3.5)
                                        .background(Theme.elevated, in: Capsule())
                                        .overlay(Capsule().strokeBorder(Theme.accent, lineWidth: 1))
                                        .onSubmit {
                                            withAnimation(Theme.springSnappy) {
                                                store.addTag(tagDraft)
                                                tagDraft = ""
                                                addingTag = false
                                            }
                                        }
                                        .onExitCommand {
                                            tagDraft = ""
                                            addingTag = false
                                        }
                                } else {
                                    Button {
                                        withAnimation(Theme.springSnappy) { addingTag = true }
                                    } label: {
                                        HStack(spacing: 3.5) {
                                            Image(systemName: "plus").font(.system(size: 9.5, weight: .bold))
                                            Text("Tag").font(.system(size: 11.5, weight: .medium))
                                        }
                                        .foregroundStyle(Theme.textMuted)
                                        .padding(.horizontal, 8)
                                        .padding(.vertical, 3.5)
                                        .background(Theme.sunken, in: Capsule())
                                        .overlay(Capsule().strokeBorder(Theme.line, lineWidth: 0.75))
                                    }
                                    .buttonStyle(TactilePressStyle())
                                }
                            }
                        }
                        .animation(Theme.springSnappy, value: existingTags)
                    }
                }
                .padding(.bottom, 16)

                Divider()
                    .opacity(0.65)
                    .padding(.bottom, 14)

                // Native formatting toolbar
                if store.isCurrentPageEditable {
                    RichTextFormatToolbar(controller: editorController)
                        .padding(.bottom, 12)
                }

                // Live collaborative Y.XmlFragment rich-text editor (AppKit + Core Animation)
                if let bodyDoc = store.bodyDoc {
                    RichTextEditorView(
                        store: store,
                        doc: bodyDoc,
                        revision: store.bodyRevision,
                        editable: store.isCurrentPageEditable,
                        peerCarets: store.peerCarets,
                        controller: editorController
                    )
                    .id(page.id)
                }

                // Subpages grid
                if !subpages.isEmpty || store.isCurrentPageEditable {
                    VStack(alignment: .leading, spacing: 10) {
                        Divider()
                            .opacity(0.65)
                            .padding(.top, 22)
                        Text("Subpages")
                            .font(.system(size: 11.5, weight: .semibold))
                            .tracking(0.4)
                            .foregroundStyle(Theme.textFaint)
                            .textCase(.uppercase)

                        LazyVGrid(columns: [GridItem(.adaptive(minimum: 240), spacing: 10)], spacing: 10) {
                            ForEach(subpages) { child in
                                let isProposedCard = child.id == store.activeProposal?.proposal?.newPageId
                                SubpageCard(page: child, proposed: isProposedCard) {
                                    withAnimation(Theme.springSnappy) {
                                        store.selectedPageId = child.id
                                    }
                                }
                                .transition(.scale(scale: 0.96).combined(with: .opacity))
                            }
                            if store.isCurrentPageEditable {
                                Button {
                                    withAnimation(Theme.springSmooth) {
                                        store.createPage(spaceId: page.spaceId, parentId: page.id)
                                    }
                                } label: {
                                    HStack(spacing: 7) {
                                        Image(systemName: "plus")
                                            .font(.system(size: 12, weight: .semibold))
                                        Text("Add subpage")
                                            .font(.system(size: 13, weight: .medium))
                                        Spacer()
                                    }
                                    .foregroundStyle(Theme.textMuted)
                                    .padding(.horizontal, 12)
                                    .frame(height: 54)
                                    .background(Theme.sunken.opacity(0.6), in: RoundedRectangle(cornerRadius: 9.5))
                                    .overlay(RoundedRectangle(cornerRadius: 9.5).strokeBorder(Theme.line, style: StrokeStyle(lineWidth: 1, dash: [4])))
                                }
                                .buttonStyle(TactilePressStyle())
                            }
                        }
                    }
                    .padding(.top, 12)
                }

                Spacer(minLength: store.activeProposal != nil ? 150 : 72)
            }
            .padding(.horizontal, 48)
            .padding(.top, 26)
            .frame(maxWidth: 780, alignment: .leading)
            .frame(maxWidth: .infinity, alignment: .center)
        }
        .defaultScrollAnchor(.top)
        .frame(maxWidth: .infinity, maxHeight: .infinity)
        .onAppear {
            syncDraftFields(from: page)
            scrollToTop(scrollProxy)
        }
        .onChange(of: page.id) { _, _ in
            syncDraftFields(from: page)
            scrollToTop(scrollProxy)
        }
        .onChange(of: store.bodyRevision) { oldRev, _ in
            if oldRev == 0 {
                scrollToTop(scrollProxy)
            }
        }
        .onChange(of: store.activeProposal?.phase) { _, phase in
            if phase == .ready {
                scrollToTop(scrollProxy)
            }
        }
        }
        .onChange(of: page.title) { _, newVal in
            if newVal != titleDraft { titleDraft = newVal }
        }
        .onChange(of: page.summary) { _, newVal in
            if newVal != summaryDraft { summaryDraft = newVal }
        }
    }

    private func scrollToTop(_ proxy: ScrollViewProxy) {
        DispatchQueue.main.async {
            proxy.scrollTo("doc-top", anchor: .top)
        }
        Task { @MainActor in
            try? await Task.sleep(for: .milliseconds(60))
            proxy.scrollTo("doc-top", anchor: .top)
        }
    }

    private func syncDraftFields(from page: DocPage) {
        syncedPageId = nil
        titleDraft = page.title
        summaryDraft = page.summary
        syncedPageId = page.id
    }

    @ViewBuilder
    private func statusControl(page: DocPage, proposed: Bool) -> some View {
        if store.isCurrentPageEditable {
            Button {
                showStatusPicker.toggle()
            } label: {
                HStack(spacing: 5) {
                    StatusDot(status: page.status)
                    Text(page.status.capitalized)
                        .font(.system(size: 12, weight: .medium))
                        .foregroundStyle(Theme.textPrimary)
                    Image(systemName: "chevron.down")
                        .font(.system(size: 8.5, weight: .bold))
                        .foregroundStyle(Theme.textFaint)
                }
                .padding(.horizontal, 10)
                .padding(.vertical, 4.5)
                .background(statusTint(page.status).opacity(0.13), in: Capsule())
                .overlay(Capsule().strokeBorder(statusTint(page.status).opacity(0.28), lineWidth: 0.75))
            }
            .buttonStyle(TactilePressStyle())
            .popover(isPresented: $showStatusPicker, arrowEdge: .bottom) {
                VStack(alignment: .leading, spacing: 2) {
                    statusOption(status: "draft", label: "Draft", current: page.status) {
                        store.setStatus("draft")
                    }
                    statusOption(status: "published", label: "Published (rev \(Int(page.revision) + 1))", current: page.status) {
                        store.publishCurrentPage()
                    }
                    statusOption(status: "archived", label: "Archived", current: page.status) {
                        store.setStatus("archived")
                    }
                }
                .padding(6)
                .frame(width: 196)
            }
        } else {
            StatusBadge(status: page.status)
                .overlay(
                    Capsule().strokeBorder(proposed ? Theme.purple : Color.clear, lineWidth: 1.5)
                )
        }
    }

    private func statusTint(_ status: String) -> Color {
        switch status {
        case "published": Theme.success
        case "draft": Theme.warning
        default: Theme.textMuted
        }
    }

    private func statusOption(status: String, label: String, current: String, action: @escaping () -> Void) -> some View {
        Button {
            showStatusPicker = false
            withAnimation(Theme.springSnappy) { action() }
        } label: {
            HStack(spacing: 7) {
                StatusDot(status: status)
                Text(label)
                    .font(.system(size: 12.5))
                    .foregroundStyle(Theme.textPrimary)
                Spacer()
                if current == status {
                    Image(systemName: "checkmark")
                        .font(.system(size: 10.5, weight: .bold))
                        .foregroundStyle(Theme.accent)
                }
            }
            .padding(.horizontal, 8)
            .padding(.vertical, 5.5)
            .contentShape(Rectangle())
        }
        .buttonStyle(.plain)
    }
}

private struct TagChipView: View {
    let tag: String
    let proposed: Bool
    let editable: Bool
    let onRemove: () -> Void
    @State private var hovered = false

    var body: some View {
        HStack(spacing: 4) {
            Text(proposed ? "+ #\(tag)" : "#\(tag)")
                .font(.system(size: 11.5, weight: .medium))
                .foregroundStyle(proposed ? Theme.purple : Theme.textSecondary)

            if editable && hovered {
                Button(action: onRemove) {
                    Image(systemName: "xmark")
                        .font(.system(size: 8.5, weight: .bold))
                        .foregroundStyle(Theme.textFaint)
                }
                .buttonStyle(.plain)
                .transition(.scale.combined(with: .opacity))
            }
        }
        .padding(.horizontal, 8.5)
        .padding(.vertical, 3.5)
        .background(proposed ? Theme.purple.opacity(0.13) : (hovered ? Theme.hover : Theme.sunken), in: Capsule())
        .overlay(Capsule().strokeBorder(proposed ? Theme.purple.opacity(0.45) : Theme.line, lineWidth: 0.75))
        .fixedSize()
        .onHover { isOver in
            withAnimation(.easeOut(duration: 0.14)) { hovered = isOver }
        }
    }
}

private struct SubpageCard: View {
    let page: DocPage
    let proposed: Bool
    let action: () -> Void
    @State private var hovered = false

    var body: some View {
        Button(action: action) {
            HStack(spacing: 10) {
                Text(page.icon.isEmpty ? "📄" : page.icon)
                    .font(.system(size: 20))
                VStack(alignment: .leading, spacing: 2) {
                    Text(page.title.isEmpty ? "Untitled" : page.title)
                        .font(.system(size: 13.5, weight: .semibold))
                        .foregroundStyle(Theme.textPrimary)
                        .lineLimit(1)
                    Text(page.summary.isEmpty ? "No summary yet" : page.summary)
                        .font(.system(size: 12))
                        .foregroundStyle(Theme.textMuted)
                        .lineLimit(1)
                }
                Spacer(minLength: 4)
                Image(systemName: "arrow.right")
                    .font(.system(size: 11, weight: .semibold))
                    .foregroundStyle(hovered ? Theme.accent : Theme.textFaint)
                    .offset(x: hovered ? 2 : 0)
            }
            .padding(.horizontal, 12)
            .frame(height: 54)
            .background(proposed ? Theme.purple.opacity(0.10) : (hovered ? Theme.hover : Theme.sunken), in: RoundedRectangle(cornerRadius: 9.5))
            .overlay(RoundedRectangle(cornerRadius: 9.5).strokeBorder(proposed ? Theme.purple.opacity(0.6) : (hovered ? Theme.lineStrong : Theme.line), lineWidth: proposed ? 1.25 : 0.75))
            .animation(.easeOut(duration: 0.14), value: hovered)
        }
        .buttonStyle(TactilePressStyle())
        .onHover { hovered = $0 }
    }
}

private struct ToastPill: View {
    let message: String

    var body: some View {
        HStack(spacing: 7) {
            Image(systemName: "checkmark.circle.fill")
                .font(.system(size: 12.5))
                .foregroundStyle(Theme.success)
            Text(message)
                .font(.system(size: 12.5, weight: .medium))
                .foregroundStyle(Theme.textPrimary)
        }
        .padding(.horizontal, 14)
        .padding(.vertical, 8)
        .background(.regularMaterial, in: Capsule())
        .overlay(Capsule().strokeBorder(Theme.lineStrong.opacity(0.8), lineWidth: 0.75))
        .shadow(color: .black.opacity(0.18), radius: 14, y: 6)
    }
}

private struct NotSharedView: View {
    let userId: String
    let pageId: String

    var body: some View {
        let person = personOf(userId)
        VStack(spacing: 12) {
            Image(systemName: "lock.fill")
                .font(.system(size: 26))
                .foregroundStyle(Theme.textFaint)
            Text("This page isn't shared with you")
                .font(.system(size: 16, weight: .semibold))
                .foregroundStyle(Theme.textPrimary)
            Text("\(person.name) (\(person.role)) can open \(person.access.lowercased()). Pages of other spaces never reach this device, so there is nothing here to show.")
                .font(.system(size: 13))
                .foregroundStyle(Theme.textMuted)
                .multilineTextAlignment(.center)
                .frame(maxWidth: 380)
        }
        .frame(maxWidth: .infinity, maxHeight: .infinity)
    }
}

// MARK: - AI Writing Proposal Review Bar (Named Overlay)

private struct ProposalReviewBar: View {
    let active: ActiveProposal
    let onAccept: () -> Void
    let onDiscard: () -> Void

    @State private var showDiff = true

    var body: some View {
        let proposal = active.proposal
        let count = proposal?.changes.count ?? 0

        VStack(alignment: .leading, spacing: 0) {
            if let proposal, showDiff, count > 0 {
                VStack(alignment: .leading, spacing: 8) {
                    ForEach(proposal.changes) { change in
                        changeRow(change)
                    }
                }
                .padding(.horizontal, 16)
                .padding(.vertical, 12)
                .transition(.opacity.combined(with: .move(edge: .top)))

                Divider().opacity(0.7)
            }

            HStack(spacing: 12) {
                ZStack {
                    Circle()
                        .fill(Theme.purple.opacity(0.14))
                        .frame(width: 28, height: 28)
                    if proposal != nil {
                        Image(systemName: "sparkles")
                            .font(.system(size: 13, weight: .semibold))
                            .foregroundStyle(Theme.purple)
                            .symbolEffect(.bounce, value: active.phase)
                    } else {
                        ProgressView().controlSize(.small)
                    }
                }

                VStack(alignment: .leading, spacing: 1.5) {
                    Text(proposal != nil ? (count > 0 ? "Previewing assistant proposal" : "Nothing to change") : "\(active.label)…")
                        .font(.system(size: 13, weight: .semibold))
                        .foregroundStyle(Theme.textPrimary)
                    Text(
                        proposal != nil
                            ? (count > 0
                                ? "\(count) \(count == 1 ? "change" : "changes") in a private overlay · only you see them"
                                : "This page already looks good.")
                            : "Drafting edits in a private named overlay"
                    )
                    .font(.system(size: 11.5))
                    .foregroundStyle(Theme.textMuted)
                }

                Spacer()

                if proposal != nil, count > 0 {
                    Button {
                        withAnimation(Theme.springSmooth) { showDiff.toggle() }
                    } label: {
                        Label("Compare", systemImage: "arrow.left.arrow.right")
                            .font(.system(size: 12, weight: .medium))
                    }
                    .buttonStyle(.bordered)
                }

                Button(proposal != nil && count > 0 ? "Discard" : "Close", action: onDiscard)
                    .buttonStyle(.bordered)

                if proposal != nil, count > 0 {
                    Button("Accept & Apply", action: onAccept)
                        .buttonStyle(.borderedProminent)
                        .tint(Theme.accent)
                }
            }
            .padding(.horizontal, 16)
            .padding(.vertical, 12)
        }
        .background(.ultraThickMaterial, in: RoundedRectangle(cornerRadius: 13))
        .overlay(RoundedRectangle(cornerRadius: 13).strokeBorder(Theme.purple.opacity(0.45), lineWidth: 1))
        .shadow(color: .black.opacity(0.20), radius: 22, y: 8)
        .shadow(color: Theme.purple.opacity(0.12), radius: 10, y: 2)
        .frame(maxWidth: 740)
        .clipped()
        .animation(Theme.springSmooth, value: showDiff)
        .animation(Theme.springSmooth, value: active.phase)
    }

    @ViewBuilder
    private func changeRow(_ change: ProposalChange) -> some View {
        HStack(alignment: .top, spacing: 10) {
            switch change {
            case let .field(label, before, after):
                Text(label)
                    .font(.system(size: 11.5, weight: .semibold))
                    .foregroundStyle(Theme.textMuted)
                    .frame(width: 82, alignment: .leading)
                VStack(alignment: .leading, spacing: 2.5) {
                    if !before.isEmpty {
                        Text(before)
                            .font(.system(size: 12))
                            .foregroundStyle(Theme.textFaint)
                            .strikethrough()
                            .lineLimit(2)
                    }
                    Text(after)
                        .font(.system(size: 12, weight: .medium))
                        .foregroundStyle(Theme.textPrimary)
                        .lineLimit(2)
                }
            case let .tags(label, added):
                Text(label)
                    .font(.system(size: 11.5, weight: .semibold))
                    .foregroundStyle(Theme.textMuted)
                    .frame(width: 82, alignment: .leading)
                HStack(spacing: 6) {
                    ForEach(added, id: \.self) { t in
                        Text("+ #\(t)")
                            .font(.system(size: 11.5, weight: .medium))
                            .foregroundStyle(Theme.purple)
                            .padding(.horizontal, 7.5)
                            .padding(.vertical, 2)
                            .background(Theme.purple.opacity(0.13), in: Capsule())
                    }
                }
            case let .comments(label, count):
                Text(label)
                    .font(.system(size: 11.5, weight: .semibold))
                    .foregroundStyle(Theme.textMuted)
                    .frame(width: 82, alignment: .leading)
                Text("Resolve \(count) open \(count == 1 ? "comment" : "comments")")
                    .font(.system(size: 12, weight: .medium))
                    .foregroundStyle(Theme.textPrimary)
            case let .page(label, title, outline):
                Text(label)
                    .font(.system(size: 11.5, weight: .semibold))
                    .foregroundStyle(Theme.textMuted)
                    .frame(width: 82, alignment: .leading)
                VStack(alignment: .leading, spacing: 2) {
                    Text("🧭 \(title)")
                        .font(.system(size: 12, weight: .semibold))
                        .foregroundStyle(Theme.textPrimary)
                    if !outline.isEmpty {
                        Text(outline.prefix(3).joined(separator: " · "))
                            .font(.system(size: 11.5))
                            .foregroundStyle(Theme.textMuted)
                            .lineLimit(1)
                    }
                }
            }
            Spacer(minLength: 0)
        }
    }
}
