import AppKit
import SwiftUI

struct WelcomeView: View {
    let session: Session
    @State private var urlDraft = ""

    var body: some View {
        VStack(spacing: 0) {
            Spacer()

            VStack(spacing: 20) {
                // App icon badge
                ZStack {
                    RoundedRectangle(cornerRadius: 17)
                        .fill(LinearGradient(colors: [Color(hex: "#5865E0"), Color(hex: "#9354F7")], startPoint: .topLeading, endPoint: .bottomTrailing))
                        .frame(width: 70, height: 70)
                        .shadow(color: Color(hex: "#5865E0").opacity(0.36), radius: 18, y: 8)
                    Image(systemName: "doc.richtext.fill")
                        .font(.system(size: 31, weight: .semibold))
                        .foregroundStyle(.white)
                }

                VStack(spacing: 7) {
                    Text("Syncbase Docs")
                        .font(.system(size: 28, weight: .bold))
                        .tracking(-0.4)
                        .foregroundStyle(Theme.textPrimary)
                    Text("Collaborative rich-text wiki, sync-group spaces, local full-text search, and private AI overlays.")
                        .font(.system(size: 13.5))
                        .lineSpacing(2)
                        .foregroundStyle(Theme.textMuted)
                        .multilineTextAlignment(.center)
                        .frame(maxWidth: 420)
                }

                // Persona picker
                VStack(alignment: .leading, spacing: 7) {
                    Text("SIGN IN AS")
                        .font(.system(size: 10.5, weight: .semibold))
                        .tracking(0.4)
                        .foregroundStyle(Theme.textFaint)
                    HStack(spacing: 8) {
                        ForEach(personas) { p in
                            let selected = session.me == p.handle
                            Button {
                                withAnimation(Theme.springSnappy) {
                                    session.me = p.handle
                                }
                            } label: {
                                HStack(spacing: 7) {
                                    Avatar(person: p, size: 22)
                                    VStack(alignment: .leading, spacing: 1) {
                                        Text(p.firstName)
                                            .font(.system(size: 12.5, weight: .semibold))
                                            .foregroundStyle(Theme.textPrimary)
                                        Text(p.access)
                                            .font(.system(size: 10.5))
                                            .foregroundStyle(Theme.textMuted)
                                    }
                                }
                                .padding(.horizontal, 11)
                                .padding(.vertical, 7)
                                .background(selected ? Theme.accentSoft : Theme.sunken, in: RoundedRectangle(cornerRadius: 9))
                                .overlay(RoundedRectangle(cornerRadius: 9).strokeBorder(selected ? Theme.accent : Theme.line, lineWidth: selected ? 1.25 : 0.75))
                            }
                            .buttonStyle(TactilePressStyle())
                        }
                    }
                }
                .padding(.top, 4)

                // Primary action: Fresh hosted room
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
                    .frame(width: 186, height: 36)
                }
                .buttonStyle(.borderedProminent)
                .tint(Theme.accent)
                .disabled(session.opening)

                // Paste URL input
                HStack(spacing: 8) {
                    TextField("Paste a docs room URL (https://examples.syncbase.org/docs/r/…)", text: $urlDraft)
                        .textFieldStyle(.roundedBorder)
                        .font(.system(size: 12.5))
                        .frame(width: 348)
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
                        .background(Theme.danger.opacity(0.1), in: RoundedRectangle(cornerRadius: 7))
                }

                // Recent rooms
                if !session.recent.isEmpty {
                    VStack(alignment: .leading, spacing: 6) {
                        Text("RECENT ROOMS")
                            .font(.system(size: 10.5, weight: .semibold))
                            .tracking(0.4)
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
                                            .font(.system(size: 10, weight: .semibold))
                                            .foregroundStyle(Theme.textFaint)
                                    }
                                    .padding(.horizontal, 10)
                                    .padding(.vertical, 6.5)
                                    .background(Theme.sunken, in: RoundedRectangle(cornerRadius: 7))
                                    .overlay(RoundedRectangle(cornerRadius: 7).strokeBorder(Theme.line, lineWidth: 0.75))
                                }
                                .buttonStyle(TactilePressStyle())
                            }
                        }
                        .frame(width: 418)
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
