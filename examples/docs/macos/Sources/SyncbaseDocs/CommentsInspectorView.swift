import SwiftUI

struct CommentsInspectorView: View {
    let store: DocsStore

    @State private var draft = ""

    var body: some View {
        VStack(spacing: 0) {
            // Drawer Header
            HStack(spacing: 8) {
                Text("Comments")
                    .font(.system(size: 13.5, weight: .semibold))
                    .foregroundStyle(Theme.textPrimary)

                Text("\(store.openComments.count) open")
                    .font(.system(size: 11.5, weight: .medium))
                    .foregroundStyle(Theme.textMuted)
                    .padding(.horizontal, 7)
                    .padding(.vertical, 2)
                    .background(Theme.hover, in: Capsule())

                Spacer()

                Button {
                    store.commentsOpen = false
                } label: {
                    Image(systemName: "xmark")
                        .font(.system(size: 11, weight: .semibold))
                        .foregroundStyle(Theme.textMuted)
                        .frame(width: 22, height: 22)
                }
                .buttonStyle(.plain)
                .help("Hide Comments")
            }
            .padding(.horizontal, 14)
            .padding(.vertical, 12)

            Divider()

            // Comment list
            ScrollView {
                LazyVStack(alignment: .leading, spacing: 10) {
                    if store.openComments.isEmpty {
                        Text("No open comments. Everything is resolved.")
                            .font(.system(size: 12.5))
                            .foregroundStyle(Theme.textMuted)
                            .frame(maxWidth: .infinity, alignment: .center)
                            .padding(.vertical, 28)
                    } else {
                        ForEach(store.openComments) { comment in
                            CommentRow(
                                comment: comment,
                                canResolve: store.canEdit && !store.isPreviewingCurrentPage,
                                onToggle: { store.toggleCommentResolved(comment) }
                            )
                        }
                    }

                    if !store.resolvedComments.isEmpty {
                        Button {
                            store.showResolvedComments.toggle()
                        } label: {
                            HStack(spacing: 5) {
                                Image(systemName: "chevron.right")
                                    .font(.system(size: 10, weight: .bold))
                                    .rotationEffect(.degrees(store.showResolvedComments ? 90 : 0))
                                Text("\(store.resolvedComments.count) resolved")
                                    .font(.system(size: 12, weight: .medium))
                            }
                            .foregroundStyle(Theme.textMuted)
                            .padding(.top, 6)
                        }
                        .buttonStyle(.plain)

                        if store.showResolvedComments {
                            ForEach(store.resolvedComments) { comment in
                                CommentRow(
                                    comment: comment,
                                    canResolve: store.canEdit && !store.isPreviewingCurrentPage,
                                    onToggle: { store.toggleCommentResolved(comment) }
                                )
                            }
                        }
                    }
                }
                .padding(12)
            }

            Divider()

            // Comment Composer (guests like Carol can comment too!)
            VStack(alignment: .leading, spacing: 8) {
                TextField("Add a comment…", text: $draft, axis: .vertical)
                    .textFieldStyle(.plain)
                    .font(.system(size: 13))
                    .lineLimit(2 ... 5)
                    .padding(8)
                    .background(Theme.elevated, in: RoundedRectangle(cornerRadius: 8))
                    .overlay(RoundedRectangle(cornerRadius: 8).strokeBorder(Theme.lineStrong, lineWidth: 0.75))
                    .onSubmit {
                        submit()
                    }

                HStack {
                    Text(store.canEdit ? "Press Return to send" : "Guests can comment")
                        .font(.system(size: 11))
                        .foregroundStyle(Theme.textFaint)
                    Spacer()
                    Button("Comment") {
                        submit()
                    }
                    .buttonStyle(.borderedProminent)
                    .tint(Theme.accent)
                    .controlSize(.small)
                    .disabled(draft.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty || store.liveSelectedPage == nil)
                }
            }
            .padding(12)
        }
        .background(Theme.sidebar)
    }

    private func submit() {
        let text = draft.trimmingCharacters(in: .whitespacesAndNewlines)
        guard !text.isEmpty else { return }
        draft = ""
        store.addComment(text)
    }
}

private struct CommentRow: View {
    let comment: DocComment
    let canResolve: Bool
    let onToggle: () -> Void
    @State private var hovered = false

    var body: some View {
        let author = personOf(comment.authorId)
        HStack(alignment: .top, spacing: 9) {
            Avatar(person: author, size: 22)
                .padding(.top, 1)

            VStack(alignment: .leading, spacing: 4) {
                HStack(spacing: 6) {
                    Text(author.firstName)
                        .font(.system(size: 12.5, weight: .semibold))
                        .foregroundStyle(Theme.textPrimary)
                    Text(timeAgo(comment.createdAt))
                        .font(.system(size: 11))
                        .foregroundStyle(Theme.textFaint)
                    Spacer()
                    if canResolve {
                        Button(action: onToggle) {
                            Image(systemName: comment.resolved ? "arrow.uturn.backward" : "checkmark")
                                .font(.system(size: 10.5, weight: .bold))
                                .foregroundStyle(comment.resolved ? Theme.success : (hovered ? Theme.textPrimary : Theme.textMuted))
                                .frame(width: 22, height: 22)
                                .background(
                                    RoundedRectangle(cornerRadius: 5)
                                        .fill(comment.resolved ? Theme.success.opacity(0.14) : (hovered ? Theme.hover : Color.clear))
                                )
                        }
                        .buttonStyle(.plain)
                        .help(comment.resolved ? "Reopen comment" : "Resolve comment")
                    }
                }

                Text(comment.body)
                    .font(.system(size: 12.5))
                    .foregroundStyle(comment.resolved ? Theme.textMuted : Theme.textSecondary)
                    .fixedSize(horizontal: false, vertical: true)

                if comment.resolved, !comment.resolvedBy.isEmpty {
                    Text("Resolved by \(personOf(comment.resolvedBy).firstName)")
                        .font(.system(size: 11))
                        .foregroundStyle(Theme.success)
                }
            }
        }
        .padding(10)
        .background(Theme.elevated.opacity(comment.resolved ? 0.55 : 1), in: RoundedRectangle(cornerRadius: 8))
        .overlay(RoundedRectangle(cornerRadius: 8).strokeBorder(Theme.line, lineWidth: 0.75))
        .opacity(comment.resolved ? 0.8 : 1)
        .onHover { hovered = $0 }
    }
}
