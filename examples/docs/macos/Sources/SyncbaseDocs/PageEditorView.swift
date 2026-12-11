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

    private let iconChoices = ["📄", "👋", "🗓️", "🌍", "✍️", "⚡", "🔀", "🚨", "🎯", "📈", "🧭", "🛠️", "📘", "🚀", "💡", "📌", "✅", "🔒"]

    var body: some View {
        ZStack(alignment: .bottom) {
            if let page = store.shownPage {
                pageDocument(page)
            } else if let selected = store.selectedPageId, !store.livePages.isEmpty {
                NotSharedView(userId: store.me, pageId: selected)
            } else {
                VStack(spacing: 10) {
                    ProgressView().controlSize(.regular)
                    Text("Loading workspace…")
                        .font(.system(size: 13))
                        .foregroundStyle(Theme.textMuted)
                }
                .frame(maxWidth: .infinity, maxHeight: .infinity)
                .background(Theme.canvas)
            }

            // Floating AI Proposal Review Bar
            if let active = store.activeProposal,
               active.pageId == store.selectedPageId || active.proposal?.newPageId == store.selectedPageId
            {
                ProposalReviewBar(
                    active: active,
                    onAccept: { store.acceptProposal() },
                    onDiscard: { store.discardProposal() }
                )
                .padding(.horizontal, 20)
                .padding(.bottom, 16)
                .transition(.move(edge: .bottom).combined(with: .opacity))
            }

            // Toast notification banner
            if let toast = store.toastMessage {
                Text(toast)
                    .font(.system(size: 12.5, weight: .medium))
                    .foregroundStyle(.white)
                    .padding(.horizontal, 14)
                    .padding(.vertical, 8)
                    .background(Color.black.opacity(0.82), in: Capsule())
                    .shadow(color: .black.opacity(0.22), radius: 10, y: 4)
                    .padding(.bottom, store.activeProposal != nil ? 96 : 18)
                    .transition(.opacity.combined(with: .move(edge: .bottom)))
            }
        }
        .background(Theme.canvas)
        .animation(.easeOut(duration: 0.18), value: store.activeProposal?.phase)
        .animation(.easeOut(duration: 0.16), value: store.toastMessage)
    }

    @ViewBuilder
    private func pageDocument(_ page: DocPage) -> some View {
        let livePage = store.liveSelectedPage
        let isSummaryProposed = store.isPreviewingCurrentPage && livePage != nil && page.summary != livePage!.summary
        let isStatusProposed = store.isPreviewingCurrentPage && livePage != nil && (page.status != livePage!.status || page.revision != livePage!.revision)
        let existingTags = store.tags(for: page.id)
        let proposedAddedTags = store.isPreviewingCurrentPage ? (store.activeProposal?.proposal?.addedTags ?? []) : []
        let subpages = store.children(spaceId: page.spaceId, parentId: page.id)

        ScrollView {
            VStack(alignment: .leading, spacing: 0) {
                // Page emoji icon
                Button {
                    if store.isCurrentPageEditable { showEmojiPicker.toggle() }
                } label: {
                    Text(page.icon.isEmpty ? "📄" : page.icon)
                        .font(.system(size: 40))
                        .padding(4)
                        .background(showEmojiPicker ? Theme.hover : Color.clear, in: RoundedRectangle(cornerRadius: 8))
                }
                .buttonStyle(.plain)
                .popover(isPresented: $showEmojiPicker, arrowEdge: .bottom) {
                    LazyVGrid(columns: Array(repeating: GridItem(.fixed(32)), count: 6), spacing: 6) {
                        ForEach(iconChoices, id: \.self) { emoji in
                            Button {
                                store.updateIcon(emoji)
                                showEmojiPicker = false
                            } label: {
                                Text(emoji).font(.system(size: 20)).frame(width: 30, height: 30)
                            }
                            .buttonStyle(.plain)
                        }
                    }
                    .padding(10)
                }
                .padding(.bottom, 8)

                // Title
                TextField("Untitled", text: $titleDraft, axis: .vertical)
                    .textFieldStyle(.plain)
                    .font(.system(size: 32, weight: .bold))
                    .foregroundStyle(Theme.textPrimary)
                    .disabled(!store.isCurrentPageEditable)
                    .onChange(of: titleDraft) { _, next in
                        if syncedPageId == page.id, store.isCurrentPageEditable, next != page.title {
                            store.updateTitle(next)
                        }
                    }
                    .padding(.bottom, 8)

                // Summary
                VStack(alignment: .leading, spacing: 4) {
                    if isSummaryProposed {
                        Text("PROPOSED SUMMARY")
                            .font(.system(size: 9.5, weight: .bold))
                            .foregroundStyle(Theme.purple)
                    }
                    TextField(store.isCurrentPageEditable ? "Add a one-line summary…" : "", text: $summaryDraft, axis: .vertical)
                        .textFieldStyle(.plain)
                        .font(.system(size: 15.5))
                        .foregroundStyle(Theme.textMuted)
                        .disabled(!store.isCurrentPageEditable)
                        .onChange(of: summaryDraft) { _, next in
                            if syncedPageId == page.id, store.isCurrentPageEditable, next != page.summary {
                                store.updateSummary(next)
                            }
                        }
                }
                .padding(isSummaryProposed ? 10 : 0)
                .background(isSummaryProposed ? Theme.purple.opacity(0.09) : Color.clear, in: RoundedRectangle(cornerRadius: 8))
                .overlay(
                    RoundedRectangle(cornerRadius: 8)
                        .strokeBorder(isSummaryProposed ? Theme.purple.opacity(0.45) : Color.clear, lineWidth: 1)
                )
                .padding(.bottom, 16)

                // Metadata row: Status pill + revision + Tags + Edited by
                VStack(alignment: .leading, spacing: 8) {
                    HStack(alignment: .center, spacing: 10) {
                        statusControl(page: page, proposed: isStatusProposed)
                            .fixedSize()

                        if Int(page.revision) > 0 {
                            Text("rev \(Int(page.revision))")
                                .font(.system(size: 12, weight: .medium, design: .monospaced))
                                .foregroundStyle(Theme.textMuted)
                                .fixedSize()
                        }

                        Rectangle()
                            .fill(Theme.line)
                            .frame(width: 1, height: 14)

                        tagsControl(existing: existingTags, proposedAdded: proposedAddedTags)

                        Spacer(minLength: 8)

                        Text("Edited by \(personOf(page.updatedBy.isEmpty ? page.createdBy : page.updatedBy).firstName) · \(timeAgo(page.updatedAt))")
                            .font(.system(size: 12))
                            .foregroundStyle(Theme.textFaint)
                            .lineLimit(1)
                            .layoutPriority(-1)
                    }
                }
                .padding(.bottom, 16)

                Divider()
                    .padding(.bottom, 14)

                // Sticky-feeling native formatting toolbar
                if store.isCurrentPageEditable {
                    RichTextFormatToolbar(controller: editorController)
                        .padding(.bottom, 14)
                }

                // Live collaborative Y.XmlFragment rich-text editor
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
                        Divider().padding(.top, 20)
                        Text("Subpages")
                            .font(.system(size: 12, weight: .semibold))
                            .foregroundStyle(Theme.textMuted)
                            .textCase(.uppercase)

                        LazyVGrid(columns: [GridItem(.adaptive(minimum: 240), spacing: 10)], spacing: 10) {
                            ForEach(subpages) { child in
                                let isProposedCard = child.id == store.activeProposal?.proposal?.newPageId
                                SubpageCard(page: child, proposed: isProposedCard) {
                                    store.selectedPageId = child.id
                                }
                            }
                            if store.isCurrentPageEditable {
                                Button {
                                    store.createPage(spaceId: page.spaceId, parentId: page.id)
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
                                    .background(Theme.sunken.opacity(0.6), in: RoundedRectangle(cornerRadius: 9))
                                    .overlay(RoundedRectangle(cornerRadius: 9).strokeBorder(Theme.line, style: StrokeStyle(lineWidth: 1, dash: [4])))
                                }
                                .buttonStyle(.plain)
                            }
                        }
                    }
                    .padding(.top, 12)
                }

                Spacer(minLength: store.activeProposal != nil ? 140 : 60)
            }
            .padding(.horizontal, 44)
            .padding(.top, 24)
            .frame(maxWidth: 780, alignment: .leading)
            .frame(maxWidth: .infinity, alignment: .center)
        }
        .defaultScrollAnchor(.top)
        .onAppear {
            syncDraftFields(from: page)
        }
        .onChange(of: page.id) { _, _ in
            syncDraftFields(from: page)
        }
        .onChange(of: page.title) { _, newVal in
            if newVal != titleDraft { titleDraft = newVal }
        }
        .onChange(of: page.summary) { _, newVal in
            if newVal != summaryDraft { summaryDraft = newVal }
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
                HStack(spacing: 4) {
                    StatusDot(status: page.status)
                    Text(page.status.capitalized)
                        .font(.system(size: 12, weight: .medium))
                        .foregroundStyle(Theme.textPrimary)
                    Image(systemName: "chevron.down")
                        .font(.system(size: 8.5, weight: .bold))
                        .foregroundStyle(Theme.textFaint)
                }
                .padding(.horizontal, 9)
                .padding(.vertical, 4)
                .background(statusTint(page.status).opacity(0.13), in: Capsule())
                .overlay(Capsule().strokeBorder(statusTint(page.status).opacity(0.28), lineWidth: 0.75))
            }
            .buttonStyle(.plain)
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
                .frame(width: 190)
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
            action()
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
            .padding(.vertical, 5)
            .contentShape(Rectangle())
        }
        .buttonStyle(.plain)
    }

    @ViewBuilder
    private func tagsControl(existing: [String], proposedAdded: [String]) -> some View {
        HStack(spacing: 5) {
            ForEach(existing, id: \.self) { tag in
                let isNewFromProposal = proposedAdded.contains(tag)
                HStack(spacing: 4) {
                    Text(isNewFromProposal ? "+ #\(tag)" : "#\(tag)")
                        .font(.system(size: 11.5, weight: .medium))
                        .foregroundStyle(isNewFromProposal ? Theme.purple : Theme.textSecondary)
                    if store.isCurrentPageEditable {
                        Button {
                            store.removeTag(tag)
                        } label: {
                            Image(systemName: "xmark")
                                .font(.system(size: 8.5, weight: .bold))
                                .foregroundStyle(Theme.textFaint)
                        }
                        .buttonStyle(.plain)
                    }
                }
                .padding(.horizontal, 7)
                .padding(.vertical, 3)
                .background(isNewFromProposal ? Theme.purple.opacity(0.12) : Theme.sunken, in: Capsule())
                .overlay(Capsule().strokeBorder(isNewFromProposal ? Theme.purple.opacity(0.4) : Theme.line, lineWidth: 0.75))
                .fixedSize()
            }

            if store.isCurrentPageEditable {
                if addingTag {
                    TextField("tag", text: $tagDraft)
                        .textFieldStyle(.plain)
                        .font(.system(size: 11.5))
                        .frame(width: 72)
                        .padding(.horizontal, 7)
                        .padding(.vertical, 3)
                        .background(Theme.elevated, in: Capsule())
                        .overlay(Capsule().strokeBorder(Theme.accent, lineWidth: 1))
                        .onSubmit {
                            store.addTag(tagDraft)
                            tagDraft = ""
                            addingTag = false
                        }
                } else {
                    Button {
                        addingTag = true
                    } label: {
                        HStack(spacing: 3) {
                            Image(systemName: "plus").font(.system(size: 9.5, weight: .bold))
                            Text("Tag").font(.system(size: 11.5, weight: .medium))
                        }
                        .foregroundStyle(Theme.textMuted)
                        .padding(.horizontal, 7)
                        .padding(.vertical, 3)
                        .background(Theme.hover.opacity(0.7), in: Capsule())
                        .fixedSize()
                    }
                    .buttonStyle(.plain)
                }
            }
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
                    .foregroundStyle(Theme.textFaint)
            }
            .padding(.horizontal, 12)
            .frame(height: 54)
            .background(proposed ? Theme.accentSoft : (hovered ? Theme.hover : Theme.sunken), in: RoundedRectangle(cornerRadius: 9))
            .overlay(RoundedRectangle(cornerRadius: 9).strokeBorder(proposed ? Theme.accent : Theme.line, lineWidth: proposed ? 1.25 : 0.75))
        }
        .buttonStyle(.plain)
        .onHover { hovered = $0 }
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
                Divider()
            }

            HStack(spacing: 12) {
                if proposal != nil {
                    Image(systemName: "sparkles")
                        .font(.system(size: 14, weight: .semibold))
                        .foregroundStyle(Theme.purple)
                } else {
                    ProgressView().controlSize(.small)
                }

                VStack(alignment: .leading, spacing: 1) {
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
                        showDiff.toggle()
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
            .padding(.vertical, 11)
        }
        .background(.regularMaterial, in: RoundedRectangle(cornerRadius: 12))
        .overlay(RoundedRectangle(cornerRadius: 12).strokeBorder(Theme.purple.opacity(0.45), lineWidth: 1))
        .shadow(color: .black.opacity(0.18), radius: 16, y: 6)
        .frame(maxWidth: 740)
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
                VStack(alignment: .leading, spacing: 2) {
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
                            .padding(.horizontal, 7)
                            .padding(.vertical, 2)
                            .background(Theme.purple.opacity(0.12), in: Capsule())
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
