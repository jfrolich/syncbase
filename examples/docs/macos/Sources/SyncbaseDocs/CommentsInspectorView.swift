import SwiftUI

struct CommentsInspectorView: View {
    let store: DocsStore

    @State private var draft = ""
    @FocusState private var composerFocused: Bool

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
                    .contentTransition(.numericText())
                    .padding(.horizontal, 7.5)
                    .padding(.vertical, 2)
                    .background(Theme.hover, in: Capsule())
                    .animation(Theme.springSnappy, value: store.openComments.count)

                Spacer()

                Button {
                    withAnimation(Theme.springSmooth) {
                        store.commentsOpen = false
                    }
                } label: {
                    Image(systemName: "xmark")
                        .font(.system(size: 11, weight: .semibold))
                        .foregroundStyle(Theme.textMuted)
                        .frame(width: 24, height: 24)
                        .contentShape(Rectangle())
                }
                .buttonStyle(TactilePressStyle())
                .help("Hide Comments (⌥⌘I)")
            }
            .padding(.horizontal, 14)
            .padding(.vertical, 12)

            Divider().opacity(0.65)

            // Comment list with smooth resolve/reopen transitions
            ScrollView {
                VStack(alignment: .leading, spacing: 10) {
                    if store.openComments.isEmpty && store.liveSelectedPage != nil {
                        VStack(spacing: 6) {
                            Image(systemName: "checkmark.circle")
                                .font(.system(size: 20))
                                .foregroundStyle(Theme.success.opacity(0.75))
                            Text("No open comments.")
                                .font(.system(size: 13, weight: .medium))
                                .foregroundStyle(Theme.textSecondary)
                            Text("Everything is resolved.")
                                .font(.system(size: 12))
                                .foregroundStyle(Theme.textMuted)
                        }
                        .frame(maxWidth: .infinity)
                        .padding(.vertical, 28)
                    } else {
                        ForEach(store.openComments) { comment in
                            CommentRow(
                                comment: comment,
                                canResolve: store.canEdit && !store.isPreviewingCurrentPage,
                                onToggle: {
                                    withAnimation(Theme.springSmooth) {
                                        store.toggleCommentResolved(comment)
                                    }
                                }
                            )
                            .transition(.asymmetric(
                                insertion: .move(edge: .top).combined(with: .opacity),
                                removal: .scale(scale: 0.92).combined(with: .opacity).combined(with: .offset(x: 18))
                            ))
                        }
                    }

                    if !store.resolvedComments.isEmpty {
                        Button {
                            withAnimation(Theme.springSnappy) {
                                store.showResolvedComments.toggle()
                            }
                        } label: {
                            HStack(spacing: 6) {
                                Image(systemName: "chevron.right")
                                    .font(.system(size: 10, weight: .bold))
                                    .rotationEffect(.degrees(store.showResolvedComments ? 90 : 0))
                                Text("\(store.resolvedComments.count) resolved")
                                    .font(.system(size: 12, weight: .medium))
                                    .contentTransition(.numericText())
                            }
                            .foregroundStyle(Theme.textMuted)
                            .padding(.top, 6)
                            .padding(.vertical, 2)
                            .contentShape(Rectangle())
                        }
                        .buttonStyle(.plain)

                        if store.showResolvedComments {
                            ForEach(store.resolvedComments) { comment in
                                CommentRow(
                                    comment: comment,
                                    canResolve: store.canEdit && !store.isPreviewingCurrentPage,
                                    onToggle: {
                                        withAnimation(Theme.springSmooth) {
                                            store.toggleCommentResolved(comment)
                                        }
                                    }
                                )
                                .transition(.asymmetric(
                                    insertion: .offset(y: -6).combined(with: .opacity),
                                    removal: .scale(scale: 0.94).combined(with: .opacity)
                                ))
                            }
                        }
                    }
                }
                .padding(12)
                .animation(Theme.springSmooth, value: store.openComments.map(\.id))
                .animation(Theme.springSmooth, value: store.resolvedComments.map(\.id))
            }

            Divider().opacity(0.65)

            // Comment Composer (guests like Carol can comment too!)
            VStack(alignment: .leading, spacing: 8) {
                TextField("Add a comment…", text: $draft, axis: .vertical)
                    .textFieldStyle(.plain)
                    .font(.system(size: 13))
                    .lineLimit(2 ... 5)
                    .focused($composerFocused)
                    .padding(9)
                    .background(Theme.elevated, in: RoundedRectangle(cornerRadius: 8.5))
                    .overlay(
                        RoundedRectangle(cornerRadius: 8.5)
                            .strokeBorder(composerFocused ? Theme.accent : Theme.lineStrong, lineWidth: composerFocused ? 1.25 : 0.75)
                    )
                    .animation(.easeOut(duration: 0.14), value: composerFocused)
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
        withAnimation(Theme.springSmooth) {
            store.addComment(text)
        }
    }
}

private struct CommentRow: View {
    let comment: DocComment
    let canResolve: Bool
    let onToggle: () -> Void
    @State private var hovered = false
    @State private var buttonHovered = false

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
                                .foregroundStyle(
                                    comment.resolved
                                        ? Theme.success
                                        : (buttonHovered ? Theme.success : (hovered ? Theme.textPrimary : Theme.textMuted))
                                )
                                .frame(width: 23, height: 23)
                                .background(
                                    RoundedRectangle(cornerRadius: 6)
                                        .fill(
                                            comment.resolved
                                                ? Theme.success.opacity(0.14)
                                                : (buttonHovered ? Theme.success.opacity(0.14) : (hovered ? Theme.hover : Color.clear))
                                        )
                                )
                                .overlay(
                                    RoundedRectangle(cornerRadius: 6)
                                        .strokeBorder(buttonHovered ? Theme.success.opacity(0.45) : Color.clear, lineWidth: 0.75)
                                )
                                .animation(.easeOut(duration: 0.14), value: buttonHovered)
                        }
                        .buttonStyle(TactilePressStyle())
                        .onHover { buttonHovered = $0 }
                        .help(comment.resolved ? "Reopen comment" : "Resolve comment")
                    }
                }

                Text(comment.body)
                    .font(.system(size: 12.5))
                    .lineSpacing(2)
                    .foregroundStyle(comment.resolved ? Theme.textMuted : Theme.textSecondary)
                    .fixedSize(horizontal: false, vertical: true)

                if comment.resolved, !comment.resolvedBy.isEmpty {
                    HStack(spacing: 4) {
                        Image(systemName: "checkmark.circle.fill")
                            .font(.system(size: 10))
                        Text("Resolved by \(personOf(comment.resolvedBy).firstName)")
                            .font(.system(size: 11, weight: .medium))
                    }
                    .foregroundStyle(Theme.success)
                    .padding(.top, 1)
                }
            }
        }
        .padding(10.5)
        .background(Theme.elevated.opacity(comment.resolved ? 0.58 : 1), in: RoundedRectangle(cornerRadius: 9))
        .overlay(RoundedRectangle(cornerRadius: 9).strokeBorder(hovered ? Theme.lineStrong : Theme.line, lineWidth: 0.75))
        .shadow(color: .black.opacity(comment.resolved ? 0 : 0.03), radius: 2, y: 1)
        .opacity(comment.resolved ? 0.82 : 1)
        .animation(.easeOut(duration: 0.14), value: hovered)
        .onHover { hovered = $0 }
    }
}
