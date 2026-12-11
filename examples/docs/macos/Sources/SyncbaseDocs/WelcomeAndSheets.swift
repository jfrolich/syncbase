import AppKit
import SwiftUI

struct WelcomeView: View {
    let session: Session
    @State private var urlDraft = ""

    var body: some View {
        VStack(spacing: 0) {
            Spacer()

            VStack(spacing: 18) {
                // App icon badge
                ZStack {
                    RoundedRectangle(cornerRadius: 16)
                        .fill(LinearGradient(colors: [Color(hex: "#4f5bd5"), Color(hex: "#8b5cf6")], startPoint: .topLeading, endPoint: .bottomTrailing))
                        .frame(width: 68, height: 68)
                        .shadow(color: Color(hex: "#5e6ad2").opacity(0.35), radius: 14, y: 6)
                    Image(systemName: "doc.richtext.fill")
                        .font(.system(size: 30, weight: .semibold))
                        .foregroundStyle(.white)
                }

                VStack(spacing: 6) {
                    Text("Syncbase Docs")
                        .font(.system(size: 26, weight: .bold))
                        .foregroundStyle(Theme.textPrimary)
                    Text("Collaborative rich-text wiki, sync-group spaces, local full-text search, and private AI overlays.")
                        .font(.system(size: 13.5))
                        .foregroundStyle(Theme.textMuted)
                        .multilineTextAlignment(.center)
                        .frame(maxWidth: 420)
                }

                // Persona picker
                VStack(alignment: .leading, spacing: 6) {
                    Text("SIGN IN AS")
                        .font(.system(size: 10.5, weight: .semibold))
                        .foregroundStyle(Theme.textFaint)
                    HStack(spacing: 8) {
                        ForEach(personas) { p in
                            let selected = session.me == p.handle
                            Button {
                                session.me = p.handle
                            } label: {
                                HStack(spacing: 7) {
                                    Avatar(person: p, size: 20)
                                    VStack(alignment: .leading, spacing: 0) {
                                        Text(p.firstName)
                                            .font(.system(size: 12, weight: .semibold))
                                            .foregroundStyle(Theme.textPrimary)
                                        Text(p.access)
                                            .font(.system(size: 10))
                                            .foregroundStyle(Theme.textMuted)
                                    }
                                }
                                .padding(.horizontal, 10)
                                .padding(.vertical, 6)
                                .background(selected ? Theme.accentSoft : Theme.sunken, in: RoundedRectangle(cornerRadius: 8))
                                .overlay(RoundedRectangle(cornerRadius: 8).strokeBorder(selected ? Theme.accent : Theme.line, lineWidth: selected ? 1.25 : 0.75))
                            }
                            .buttonStyle(.plain)
                        }
                    }
                }
                .padding(.top, 4)

                // Primary action: Fresh hosted room
                HStack(spacing: 10) {
                    Button {
                        session.newRoom()
                    } label: {
                        HStack(spacing: 7) {
                            if session.opening {
                                ProgressView().controlSize(.small)
                            } else {
                                Image(systemName: "plus.circle.fill")
                            }
                            Text(session.opening ? "Creating Room…" : "New Docs Room")
                                .font(.system(size: 13.5, weight: .semibold))
                        }
                        .frame(width: 175, height: 36)
                    }
                    .buttonStyle(.borderedProminent)
                    .tint(Theme.accent)
                    .disabled(session.opening)
                }

                // Paste URL input
                HStack(spacing: 8) {
                    TextField("Paste a docs room URL (https://examples.syncbase.org/docs/r/…)", text: $urlDraft)
                        .textFieldStyle(.roundedBorder)
                        .font(.system(size: 12.5))
                        .frame(width: 340)
                        .onSubmit { openPasted() }

                    Button("Open") { openPasted() }
                        .disabled(Session.parseRoomAndUser(urlDraft) == nil)
                }

                if let error = session.error {
                    Text(error)
                        .font(.system(size: 12))
                        .foregroundStyle(Theme.danger)
                        .padding(.horizontal, 12)
                        .padding(.vertical, 6)
                        .background(Theme.danger.opacity(0.1), in: RoundedRectangle(cornerRadius: 6))
                }

                // Recent rooms
                if !session.recent.isEmpty {
                    VStack(alignment: .leading, spacing: 6) {
                        Text("RECENT ROOMS")
                            .font(.system(size: 10.5, weight: .semibold))
                            .foregroundStyle(Theme.textFaint)
                        VStack(spacing: 4) {
                            ForEach(session.recent.prefix(4), id: \.self) { link in
                                Button {
                                    if let parsed = Session.parseRoomAndUser(link) {
                                        session.open(parsed.room, initialPageId: parsed.pageId)
                                    }
                                } label: {
                                    HStack {
                                        Image(systemName: "clock")
                                            .font(.system(size: 11))
                                            .foregroundStyle(Theme.textFaint)
                                        Text(link.replacingOccurrences(of: "https://", with: ""))
                                            .font(.system(size: 12, design: .monospaced))
                                            .foregroundStyle(Theme.textSecondary)
                                            .lineLimit(1)
                                            .truncationMode(.middle)
                                        Spacer()
                                        Image(systemName: "arrow.right")
                                            .font(.system(size: 10))
                                            .foregroundStyle(Theme.textFaint)
                                    }
                                    .padding(.horizontal, 10)
                                    .padding(.vertical, 6)
                                    .background(Theme.sunken, in: RoundedRectangle(cornerRadius: 6))
                                }
                                .buttonStyle(.plain)
                            }
                        }
                        .frame(width: 410)
                    }
                    .padding(.top, 8)
                }
            }
            .padding(32)

            Spacer()
        }
        .frame(maxWidth: .infinity, maxHeight: .infinity)
        .background(Theme.canvas)
    }

    private func openPasted() {
        guard let parsed = Session.parseRoomAndUser(urlDraft) else { return }
        if let user = parsed.user {
            session.me = user
        }
        session.open(parsed.room, initialPageId: parsed.pageId)
    }
}

struct OpenRoomSheet: View {
    let session: Session
    @Environment(\.dismiss) private var dismiss
    @State private var input = ""

    var body: some View {
        VStack(alignment: .leading, spacing: 14) {
            Text("Open Docs Room")
                .font(.system(size: 16, weight: .semibold))
            Text("Paste a room URL from examples.syncbase.org/docs (optional ?user= sets your persona) or just a room ID.")
                .font(.system(size: 12.5))
                .foregroundStyle(Theme.textMuted)

            TextField("https://examples.syncbase.org/docs/r/my-room/?user=bob", text: $input)
                .textFieldStyle(.roundedBorder)
                .onSubmit { submit() }

            HStack {
                Spacer()
                Button("Cancel") { dismiss() }
                    .keyboardShortcut(.cancelAction)
                Button("Open") { submit() }
                    .buttonStyle(.borderedProminent)
                    .tint(Theme.accent)
                    .keyboardShortcut(.defaultAction)
                    .disabled(Session.parseRoomAndUser(input) == nil)
            }
        }
        .padding(20)
        .frame(width: 440)
    }

    private func submit() {
        guard let parsed = Session.parseRoomAndUser(input) else { return }
        if let user = parsed.user {
            session.me = user
        }
        dismiss()
        session.open(parsed.room, initialPageId: parsed.pageId)
    }
}
