import AppKit
import SwiftUI

struct SidebarView: View {
    let session: Session
    let store: DocsStore

    @State private var collapsed: Set<String> = []

    var body: some View {
        VStack(spacing: 0) {
            // Workspace header
            HStack(spacing: 9) {
                ZStack {
                    RoundedRectangle(cornerRadius: 6)
                        .fill(LinearGradient(colors: [Color(hex: "#6d79e0"), Color(hex: "#a855f7")], startPoint: .topLeading, endPoint: .bottomTrailing))
                    Text("A")
                        .font(.system(size: 12, weight: .bold))
                        .foregroundStyle(.white)
                }
                .frame(width: 22, height: 22)

                Text("Acme Docs")
                    .font(.system(size: 13.5, weight: .semibold))
                    .foregroundStyle(Theme.textPrimary)

                Spacer()
            }
            .padding(.horizontal, 14)
            .padding(.top, 12)
            .padding(.bottom, 10)

            // Search button (⌘K)
            Button {
                store.searchPaletteOpen = true
            } label: {
                HStack(spacing: 7) {
                    Image(systemName: "magnifyingglass")
                        .font(.system(size: 12, weight: .medium))
                        .foregroundStyle(Theme.textFaint)
                    Text("Search pages")
                        .font(.system(size: 12.5))
                        .foregroundStyle(Theme.textMuted)
                    Spacer()
                    Keycap("⌘K")
                }
                .padding(.horizontal, 9)
                .frame(height: 30)
                .background(Theme.elevated, in: RoundedRectangle(cornerRadius: 7))
                .overlay(RoundedRectangle(cornerRadius: 7).strokeBorder(Theme.lineStrong.opacity(0.8), lineWidth: 0.75))
            }
            .buttonStyle(.plain)
            .padding(.horizontal, 10)
            .padding(.bottom, 12)

            // Spaces & nested page tree
            ScrollView {
                LazyVStack(alignment: .leading, spacing: 14) {
                    ForEach(store.spaces) { space in
                        SpaceSection(
                            store: store,
                            space: space,
                            collapsed: $collapsed
                        )
                    }

                    if store.hiddenSpaceCount > 0 {
                        SyncGroupAccessNote(hiddenCount: store.hiddenSpaceCount, canEdit: store.canEdit)
                            .padding(.top, 4)
                    }
                }
                .padding(.horizontal, 8)
                .padding(.bottom, 12)
            }

            Divider()

            // Bottom user switcher
            UserSwitcherFooter(session: session, store: store)
                .padding(8)
        }
        .background(Theme.sidebar)
    }
}

private struct SpaceSection: View {
    let store: DocsStore
    let space: Space
    @Binding var collapsed: Set<String>
    @State private var headerHovered = false

    var body: some View {
        VStack(alignment: .leading, spacing: 2) {
            HStack(spacing: 6) {
                Text(space.icon)
                    .font(.system(size: 12))
                Text(space.name)
                    .font(.system(size: 11.5, weight: .semibold))
                    .foregroundStyle(Theme.textMuted)
                    .lineLimit(1)
                if space.visibility != "public" {
                    Image(systemName: space.visibility == "private" ? "lock.fill" : "person.2.fill")
                        .font(.system(size: 9.5))
                        .foregroundStyle(Theme.textFaint)
                        .help(space.visibility == "private" ? "Private: leadership only" : "Team members only")
                }
                Spacer()
                if store.canEdit {
                    Button {
                        store.createPage(spaceId: space.id)
                    } label: {
                        Image(systemName: "plus")
                            .font(.system(size: 11, weight: .semibold))
                            .foregroundStyle(headerHovered ? Theme.textPrimary : Theme.textFaint)
                            .frame(width: 20, height: 20)
                            .background(headerHovered ? Theme.hover : .clear, in: RoundedRectangle(cornerRadius: 4))
                    }
                    .buttonStyle(.plain)
                    .help("New page in \(space.name)")
                }
            }
            .padding(.horizontal, 8)
            .frame(height: 24)
            .onHover { headerHovered = $0 }

            PageTreeLevel(store: store, spaceId: space.id, parentId: "", depth: 0, collapsed: $collapsed)
        }
    }
}

private struct PageTreeLevel: View {
    let store: DocsStore
    let spaceId: String
    let parentId: String
    let depth: Int
    @Binding var collapsed: Set<String>

    var body: some View {
        let items = store.children(spaceId: spaceId, parentId: parentId)
        ForEach(items) { page in
            let kids = store.children(spaceId: spaceId, parentId: page.id)
            let isOpen = !collapsed.contains(page.id)
            PageTreeRow(
                store: store,
                page: page,
                depth: depth,
                hasChildren: !kids.isEmpty,
                isExpanded: isOpen,
                onToggle: {
                    if collapsed.contains(page.id) {
                        collapsed.remove(page.id)
                    } else {
                        collapsed.insert(page.id)
                    }
                }
            )
            if !kids.isEmpty && isOpen {
                PageTreeLevel(store: store, spaceId: spaceId, parentId: page.id, depth: depth + 1, collapsed: $collapsed)
            }
        }
    }
}

private struct PageTreeRow: View {
    let store: DocsStore
    let page: DocPage
    let depth: Int
    let hasChildren: Bool
    let isExpanded: Bool
    let onToggle: () -> Void

    @State private var hovered = false

    private var isSelected: Bool { store.selectedPageId == page.id }
    private var isProposed: Bool { !store.livePageIds.contains(page.id) }
    private var readersHere: [String] { store.readersByPage[page.id] ?? [] }

    var body: some View {
        HStack(spacing: 5) {
            Button(action: onToggle) {
                Image(systemName: "chevron.right")
                    .font(.system(size: 9.5, weight: .bold))
                    .foregroundStyle(Theme.textFaint)
                    .rotationEffect(.degrees(isExpanded ? 90 : 0))
                    .frame(width: 15, height: 15)
            }
            .buttonStyle(.plain)
            .opacity(hasChildren ? 1 : 0)
            .disabled(!hasChildren)

            Text(page.icon.isEmpty ? "📄" : page.icon)
                .font(.system(size: 13))
                .frame(width: 17)

            Text(page.title.isEmpty ? "Untitled" : page.title)
                .font(.system(size: 13, weight: isSelected ? .medium : .regular))
                .italic(isProposed)
                .foregroundStyle(isProposed ? Theme.accent : (isSelected ? Theme.textPrimary : Theme.textSecondary))
                .lineLimit(1)

            Spacer(minLength: 4)

            if isProposed {
                Text("PROPOSED")
                    .font(.system(size: 8.5, weight: .bold))
                    .foregroundStyle(Theme.accent)
                    .padding(.horizontal, 5)
                    .padding(.vertical, 1.5)
                    .background(Theme.accentSoft, in: Capsule())
            }

            if !readersHere.isEmpty {
                HStack(spacing: 2.5) {
                    ForEach(readersHere.prefix(3), id: \.self) { handle in
                        Circle()
                            .fill(personOf(handle).color)
                            .frame(width: 7, height: 7)
                            .help("\(personOf(handle).name) is reading")
                    }
                }
            }
        }
        .padding(.leading, CGFloat(4 + depth * 14))
        .padding(.trailing, 8)
        .frame(height: 28)
        .background(
            RoundedRectangle(cornerRadius: 6)
                .fill(isSelected ? Theme.active : (isProposed ? Theme.accentSoft.opacity(0.6) : (hovered ? Theme.hover : Color.clear)))
        )
        .contentShape(Rectangle())
        .onTapGesture {
            store.selectedPageId = page.id
        }
        .onHover { hovered = $0 }
    }
}

private struct SyncGroupAccessNote: View {
    let hiddenCount: Int
    let canEdit: Bool

    var body: some View {
        HStack(alignment: .top, spacing: 8) {
            Image(systemName: "checkmark.shield.fill")
                .font(.system(size: 13))
                .foregroundStyle(Theme.success)
                .padding(.top, 1)

            VStack(alignment: .leading, spacing: 2) {
                Text("\(hiddenCount) \(hiddenCount == 1 ? "space" : "spaces") not shared with you.")
                    .font(.system(size: 11.5, weight: .semibold))
                    .foregroundStyle(Theme.textSecondary)
                Text("Their pages never sync to this device\(canEdit ? "." : ", and guests can comment but not edit.")")
                    .font(.system(size: 11))
                    .foregroundStyle(Theme.textMuted)
                    .fixedSize(horizontal: false, vertical: true)
            }
        }
        .padding(10)
        .frame(maxWidth: .infinity, alignment: .leading)
        .background(Theme.hover.opacity(0.85), in: RoundedRectangle(cornerRadius: 8))
        .padding(.horizontal, 4)
    }
}

private struct UserSwitcherFooter: View {
    let session: Session
    let store: DocsStore
    @State private var open = false
    @State private var hovered = false

    private var person: Person { store.currentPerson }
    private var otherPersona: Person { personas.first { $0.handle != store.me } ?? personas[0] }

    var body: some View {
        Button {
            open.toggle()
        } label: {
            HStack(spacing: 9) {
                Avatar(person: person, size: 26)
                VStack(alignment: .leading, spacing: 1) {
                    Text(person.name)
                        .font(.system(size: 12.5, weight: .semibold))
                        .foregroundStyle(Theme.textPrimary)
                        .lineLimit(1)
                    Text("\(person.role) · \(person.access)")
                        .font(.system(size: 11))
                        .foregroundStyle(Theme.textMuted)
                        .lineLimit(1)
                }
                Spacer(minLength: 4)
                Image(systemName: "chevron.up.chevron.down")
                    .font(.system(size: 10, weight: .medium))
                    .foregroundStyle(Theme.textFaint)
            }
            .padding(.horizontal, 8)
            .padding(.vertical, 7)
            .frame(maxWidth: .infinity, alignment: .leading)
            .background((hovered || open) ? Theme.hover : Theme.sunken.opacity(0.6), in: RoundedRectangle(cornerRadius: 8))
            .overlay(RoundedRectangle(cornerRadius: 8).strokeBorder(Theme.line, lineWidth: 0.75))
        }
        .buttonStyle(.plain)
        .onHover { hovered = $0 }
        .popover(isPresented: $open, arrowEdge: .top) {
            VStack(alignment: .leading, spacing: 4) {
                Text("VIEW WORKSPACE AS")
                    .font(.system(size: 10, weight: .semibold))
                    .foregroundStyle(Theme.textFaint)
                    .padding(.horizontal, 8)
                    .padding(.top, 4)

                ForEach(personas) { p in
                    Button {
                        open = false
                        session.switchUser(p.handle)
                    } label: {
                        HStack(spacing: 9) {
                            Avatar(person: p, size: 22)
                            VStack(alignment: .leading, spacing: 1) {
                                Text("\(p.firstName) · \(p.role)")
                                    .font(.system(size: 12.5, weight: .medium))
                                    .foregroundStyle(Theme.textPrimary)
                                Text(p.access)
                                    .font(.system(size: 11))
                                    .foregroundStyle(Theme.textMuted)
                            }
                            Spacer()
                            if p.handle == store.me {
                                Image(systemName: "checkmark")
                                    .font(.system(size: 11, weight: .bold))
                                    .foregroundStyle(Theme.accent)
                            }
                        }
                        .padding(.horizontal, 8)
                        .padding(.vertical, 6)
                        .background(p.handle == store.me ? Theme.accentSoft.opacity(0.7) : Color.clear, in: RoundedRectangle(cornerRadius: 6))
                        .contentShape(Rectangle())
                    }
                    .buttonStyle(.plain)
                }

                Divider().padding(.vertical, 4)

                Button {
                    open = false
                    NSWorkspace.shared.open(webURL(store.room, pageId: store.selectedPageId, as: otherPersona.handle))
                } label: {
                    Label("Open as \(otherPersona.firstName) in Browser", systemImage: "safari")
                        .font(.system(size: 12))
                        .foregroundStyle(Theme.textSecondary)
                        .padding(.horizontal, 8)
                        .padding(.vertical, 5)
                        .frame(maxWidth: .infinity, alignment: .leading)
                        .contentShape(Rectangle())
                }
                .buttonStyle(.plain)

                Button {
                    open = false
                    NSPasteboard.general.clearContents()
                    NSPasteboard.general.setString(webURL(store.room, pageId: store.selectedPageId, as: store.me).absoluteString, forType: .string)
                    store.showToast("Room URL copied")
                } label: {
                    Label("Copy Room Link", systemImage: "link")
                        .font(.system(size: 12))
                        .foregroundStyle(Theme.textSecondary)
                        .padding(.horizontal, 8)
                        .padding(.vertical, 5)
                        .frame(maxWidth: .infinity, alignment: .leading)
                        .contentShape(Rectangle())
                }
                .buttonStyle(.plain)
            }
            .padding(8)
            .frame(width: 260)
        }
    }
}
