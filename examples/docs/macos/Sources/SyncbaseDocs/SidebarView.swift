import AppKit
import SwiftUI

struct SidebarView: View {
    let session: Session
    let store: DocsStore

    @State private var collapsedPages: Set<String> = []
    @State private var collapsedSpaces: Set<String> = []
    @State private var searchHovered = false
    @Namespace private var selectionNS

    var body: some View {
        VStack(spacing: 0) {
            // Workspace header
            HStack(spacing: 9) {
                ZStack {
                    RoundedRectangle(cornerRadius: 6.5)
                        .fill(LinearGradient(colors: [Color(hex: "#5865E0"), Color(hex: "#9354F7")], startPoint: .topLeading, endPoint: .bottomTrailing))
                        .shadow(color: Color(hex: "#5865E0").opacity(0.28), radius: 4, y: 1.5)
                    Text("A")
                        .font(.system(size: 12, weight: .bold, design: .rounded))
                        .foregroundStyle(.white)
                }
                .frame(width: 22, height: 22)

                Text("Acme Docs")
                    .font(.system(size: 13.5, weight: .semibold))
                    .foregroundStyle(Theme.textPrimary)

                Spacer()
            }
            .padding(.horizontal, 14)
            .padding(.top, 10)
            .padding(.bottom, 10)

            // Search button (⌘K)
            Button {
                withAnimation(Theme.springSnappy) {
                    store.searchPaletteOpen = true
                }
            } label: {
                HStack(spacing: 7) {
                    Image(systemName: "magnifyingglass")
                        .font(.system(size: 12, weight: .medium))
                        .foregroundStyle(searchHovered ? Theme.textSecondary : Theme.textFaint)
                    Text("Search pages")
                        .font(.system(size: 12.5))
                        .foregroundStyle(searchHovered ? Theme.textPrimary : Theme.textMuted)
                    Spacer()
                    Keycap("⌘K")
                }
                .padding(.horizontal, 9)
                .frame(height: 30)
                .background(searchHovered ? Theme.elevated : Theme.elevated.opacity(0.85), in: RoundedRectangle(cornerRadius: 7.5))
                .overlay(RoundedRectangle(cornerRadius: 7.5).strokeBorder(searchHovered ? Theme.lineStrong : Theme.line, lineWidth: 0.75))
                .shadow(color: .black.opacity(0.04), radius: 1.5, y: 1)
            }
            .buttonStyle(TactilePressStyle())
            .onHover { searchHovered = $0 }
            .padding(.horizontal, 10)
            .padding(.bottom, 12)

            // Spaces & nested page tree
            ScrollView {
                LazyVStack(alignment: .leading, spacing: 14) {
                    ForEach(store.spaces) { space in
                        SpaceSection(
                            store: store,
                            space: space,
                            isSpaceCollapsed: collapsedSpaces.contains(space.id),
                            toggleSpace: {
                                withAnimation(Theme.springSnappy) {
                                    if collapsedSpaces.contains(space.id) {
                                        collapsedSpaces.remove(space.id)
                                    } else {
                                        collapsedSpaces.insert(space.id)
                                    }
                                }
                            },
                            collapsedPages: $collapsedPages,
                            selectionNS: selectionNS
                        )
                    }

                    if store.hiddenSpaceCount > 0 {
                        SyncGroupAccessNote(hiddenCount: store.hiddenSpaceCount, canEdit: store.canEdit)
                            .padding(.top, 4)
                            .transition(.opacity.combined(with: .move(edge: .bottom)))
                    }
                }
                .padding(.horizontal, 8)
                .padding(.bottom, 12)
            }
            .scrollIndicators(.automatic)

            Divider()
                .opacity(0.6)

            // Bottom user switcher
            UserSwitcherFooter(session: session, store: store)
                .padding(8)
        }
        .background {
            ZStack {
                VisualEffectBackground(material: .sidebar, blendingMode: .behindWindow)
                Theme.sidebar.opacity(0.45)
            }
        }
    }
}

private struct SpaceSection: View {
    let store: DocsStore
    let space: Space
    let isSpaceCollapsed: Bool
    let toggleSpace: () -> Void
    @Binding var collapsedPages: Set<String>
    let selectionNS: Namespace.ID

    @State private var headerHovered = false

    var body: some View {
        VStack(alignment: .leading, spacing: 2) {
            HStack(spacing: 5) {
                Button(action: toggleSpace) {
                    HStack(spacing: 6) {
                        Text(space.icon)
                            .font(.system(size: 12))
                        Text(space.name)
                            .font(.system(size: 11.5, weight: .semibold))
                            .foregroundStyle(headerHovered ? Theme.textPrimary : Theme.textMuted)
                            .lineLimit(1)
                        if space.visibility != "public" {
                            Image(systemName: space.visibility == "private" ? "lock.fill" : "person.2.fill")
                                .font(.system(size: 9.5))
                                .foregroundStyle(Theme.textFaint)
                                .help(space.visibility == "private" ? "Private: leadership only" : "Team members only")
                        }
                    }
                    .contentShape(Rectangle())
                }
                .buttonStyle(.plain)

                Spacer()

                if store.canEdit {
                    Button {
                        withAnimation(Theme.springSmooth) {
                            store.createPage(spaceId: space.id)
                        }
                    } label: {
                        Image(systemName: "plus")
                            .font(.system(size: 11, weight: .semibold))
                            .foregroundStyle(headerHovered ? Theme.textPrimary : Theme.textFaint)
                            .frame(width: 20, height: 20)
                            .background(headerHovered ? Theme.hover : .clear, in: RoundedRectangle(cornerRadius: 4.5))
                    }
                    .buttonStyle(TactilePressStyle())
                    .opacity(headerHovered ? 1 : 0.6)
                    .help("New page in \(space.name)")
                }
            }
            .padding(.horizontal, 8)
            .frame(height: 24)
            .onHover { headerHovered = $0 }

            if !isSpaceCollapsed {
                VStack(alignment: .leading, spacing: 1.5) {
                    PageTreeLevel(
                        store: store,
                        spaceId: space.id,
                        parentId: "",
                        depth: 0,
                        collapsed: $collapsedPages,
                        selectionNS: selectionNS
                    )
                }
                .clipped()
                .transition(.asymmetric(
                    insertion: .opacity.combined(with: .offset(y: -4)),
                    removal: .opacity
                ))
            }
        }
    }
}

private struct PageTreeLevel: View {
    let store: DocsStore
    let spaceId: String
    let parentId: String
    let depth: Int
    @Binding var collapsed: Set<String>
    let selectionNS: Namespace.ID

    var body: some View {
        let items = store.children(spaceId: spaceId, parentId: parentId)
        ForEach(items) { page in
            let kids = store.children(spaceId: spaceId, parentId: page.id)
            let isOpen = !collapsed.contains(page.id)
            VStack(alignment: .leading, spacing: 1.5) {
                PageTreeRow(
                    store: store,
                    page: page,
                    depth: depth,
                    hasChildren: !kids.isEmpty,
                    isExpanded: isOpen,
                    selectionNS: selectionNS,
                    onToggle: {
                        withAnimation(Theme.springSnappy) {
                            if collapsed.contains(page.id) {
                                collapsed.remove(page.id)
                            } else {
                                collapsed.insert(page.id)
                            }
                        }
                    }
                )
                if !kids.isEmpty && isOpen {
                    VStack(alignment: .leading, spacing: 1.5) {
                        PageTreeLevel(
                            store: store,
                            spaceId: spaceId,
                            parentId: page.id,
                            depth: depth + 1,
                            collapsed: $collapsed,
                            selectionNS: selectionNS
                        )
                    }
                    .clipped()
                    .transition(.asymmetric(
                        insertion: .opacity.combined(with: .offset(y: -4)),
                        removal: .opacity.combined(with: .offset(y: -4))
                    ))
                }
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
    let selectionNS: Namespace.ID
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
                    .foregroundStyle(hovered ? Theme.textSecondary : Theme.textFaint)
                    .rotationEffect(.degrees(isExpanded ? 90 : 0))
                    .frame(width: 16, height: 16)
                    .background(hovered && hasChildren ? Theme.hover : Color.clear, in: RoundedRectangle(cornerRadius: 3.5))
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
                .foregroundStyle(isProposed ? Theme.purple : (isSelected ? Theme.textPrimary : Theme.textSecondary))
                .lineLimit(1)

            Spacer(minLength: 4)

            if isProposed {
                Text("PROPOSED")
                    .font(.system(size: 8.5, weight: .bold))
                    .foregroundStyle(Theme.purple)
                    .padding(.horizontal, 5)
                    .padding(.vertical, 1.5)
                    .background(Theme.purple.opacity(0.14), in: Capsule())
            }

            if !readersHere.isEmpty {
                HStack(spacing: 3) {
                    ForEach(readersHere.prefix(3), id: \.self) { handle in
                        Circle()
                            .fill(personOf(handle).color)
                            .frame(width: 7, height: 7)
                            .overlay(Circle().strokeBorder(Theme.sidebar, lineWidth: 1))
                            .help("\(personOf(handle).name) is reading")
                            .transition(.scale.combined(with: .opacity))
                    }
                }
                .animation(Theme.springSnappy, value: readersHere)
            }
        }
        .padding(.leading, CGFloat(4 + depth * 14))
        .padding(.trailing, 8)
        .frame(height: 29)
        .background {
            ZStack {
                if isSelected {
                    RoundedRectangle(cornerRadius: 6.5)
                        .fill(Theme.active)
                        .overlay(
                            HStack {
                                RoundedRectangle(cornerRadius: 1.5)
                                    .fill(Theme.accent)
                                    .frame(width: 2.5, height: 14)
                                    .padding(.leading, 2)
                                Spacer()
                            }
                        )
                        .matchedGeometryEffect(id: "sidebar-selection", in: selectionNS)
                } else if isProposed {
                    RoundedRectangle(cornerRadius: 6.5)
                        .fill(Theme.purple.opacity(0.10))
                } else if hovered {
                    RoundedRectangle(cornerRadius: 6.5)
                        .fill(Theme.hover.opacity(0.85))
                }
            }
        }
        .contentShape(Rectangle())
        .onTapGesture {
            withAnimation(Theme.springSnappy) {
                store.selectedPageId = page.id
            }
        }
        .onHover { isOver in
            withAnimation(.easeOut(duration: 0.12)) {
                hovered = isOver
            }
        }
    }
}

private struct SyncGroupAccessNote: View {
    let hiddenCount: Int
    let canEdit: Bool

    var body: some View {
        HStack(alignment: .top, spacing: 8) {
            Image(systemName: "checkmark.shield.fill")
                .font(.system(size: 13.5))
                .foregroundStyle(Theme.success)
                .padding(.top, 1)

            VStack(alignment: .leading, spacing: 2.5) {
                Text("\(hiddenCount) \(hiddenCount == 1 ? "space" : "spaces") not shared with you.")
                    .font(.system(size: 11.5, weight: .semibold))
                    .foregroundStyle(Theme.textPrimary)
                Text("Their pages never sync to this device\(canEdit ? "." : ", and guests can comment but not edit.")")
                    .font(.system(size: 11))
                    .foregroundStyle(Theme.textMuted)
                    .fixedSize(horizontal: false, vertical: true)
            }
        }
        .padding(10)
        .frame(maxWidth: .infinity, alignment: .leading)
        .background(Theme.elevated.opacity(0.65), in: RoundedRectangle(cornerRadius: 9))
        .overlay(RoundedRectangle(cornerRadius: 9).strokeBorder(Theme.line, lineWidth: 0.75))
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
            .padding(.horizontal, 9)
            .padding(.vertical, 7)
            .frame(maxWidth: .infinity, alignment: .leading)
            .background((hovered || open) ? Theme.hover : Theme.elevated.opacity(0.65), in: RoundedRectangle(cornerRadius: 8.5))
            .overlay(RoundedRectangle(cornerRadius: 8.5).strokeBorder((hovered || open) ? Theme.lineStrong : Theme.line, lineWidth: 0.75))
            .animation(.easeOut(duration: 0.12), value: hovered)
        }
        .buttonStyle(TactilePressStyle())
        .onHover { hovered = $0 }
        .popover(isPresented: $open, arrowEdge: .top) {
            VStack(alignment: .leading, spacing: 4) {
                Text("VIEW WORKSPACE AS")
                    .font(.system(size: 10, weight: .semibold))
                    .foregroundStyle(Theme.textFaint)
                    .padding(.horizontal, 8)
                    .padding(.top, 4)

                ForEach(personas) { p in
                    PersonaPopoverRow(person: p, selected: p.handle == store.me) {
                        open = false
                        session.switchUser(p.handle)
                    }
                }

                Divider().padding(.vertical, 4)

                PopoverActionRow(label: "Open as \(otherPersona.firstName) in Browser", systemImage: "safari") {
                    open = false
                    NSWorkspace.shared.open(webURL(store.room, pageId: store.selectedPageId, as: otherPersona.handle))
                }

                PopoverActionRow(label: "Copy Room Link", systemImage: "link") {
                    open = false
                    NSPasteboard.general.clearContents()
                    NSPasteboard.general.setString(webURL(store.room, pageId: store.selectedPageId, as: store.me).absoluteString, forType: .string)
                    store.showToast("Room URL copied")
                }
            }
            .padding(8)
            .frame(width: 268)
        }
    }
}

private struct PersonaPopoverRow: View {
    let person: Person
    let selected: Bool
    let action: () -> Void
    @State private var hovered = false

    var body: some View {
        Button(action: action) {
            HStack(spacing: 9) {
                Avatar(person: person, size: 22)
                VStack(alignment: .leading, spacing: 1) {
                    Text("\(person.firstName) · \(person.role)")
                        .font(.system(size: 12.5, weight: .medium))
                        .foregroundStyle(Theme.textPrimary)
                    Text(person.access)
                        .font(.system(size: 11))
                        .foregroundStyle(Theme.textMuted)
                }
                Spacer()
                if selected {
                    Image(systemName: "checkmark")
                        .font(.system(size: 11, weight: .bold))
                        .foregroundStyle(Theme.accent)
                }
            }
            .padding(.horizontal, 8)
            .padding(.vertical, 6)
            .background(selected ? Theme.accentSoft.opacity(0.85) : (hovered ? Theme.hover : Color.clear), in: RoundedRectangle(cornerRadius: 6.5))
            .contentShape(Rectangle())
        }
        .buttonStyle(.plain)
        .onHover { hovered = $0 }
    }
}

private struct PopoverActionRow: View {
    let label: String
    let systemImage: String
    let action: () -> Void
    @State private var hovered = false

    var body: some View {
        Button(action: action) {
            Label(label, systemImage: systemImage)
                .font(.system(size: 12))
                .foregroundStyle(hovered ? Theme.textPrimary : Theme.textSecondary)
                .padding(.horizontal, 8)
                .padding(.vertical, 5.5)
                .frame(maxWidth: .infinity, alignment: .leading)
                .background(hovered ? Theme.hover : Color.clear, in: RoundedRectangle(cornerRadius: 6))
                .contentShape(Rectangle())
        }
        .buttonStyle(.plain)
        .onHover { hovered = $0 }
    }
}
