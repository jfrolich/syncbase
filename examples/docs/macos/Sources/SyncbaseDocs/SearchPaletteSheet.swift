import SwiftUI

struct SearchPaletteOverlay: View {
    let store: DocsStore

    @State private var query = ""
    @State private var selectedIndex = 0
    @State private var hoveredIndex: Int?
    @FocusState private var fieldFocused: Bool
    @Namespace private var searchNS

    private var searchOutcome: (results: [SearchResultItem], elapsedMs: Double) {
        store.searchPages(query)
    }

    var body: some View {
        let outcome = searchOutcome
        let hits = outcome.results
        ZStack(alignment: .top) {
            // Subtle dimmed backdrop — click outside to dismiss
            Color.black.opacity(0.28)
                .ignoresSafeArea()
                .onTapGesture { dismissPalette() }

            // Floating Spotlight-style HUD card
            VStack(spacing: 0) {
                // Search input bar
                HStack(spacing: 10) {
                    Image(systemName: "magnifyingglass")
                        .font(.system(size: 16, weight: .medium))
                        .foregroundStyle(Theme.accent)

                    TextField("Search pages, summaries, body text, and tags…", text: $query)
                        .textFieldStyle(.plain)
                        .font(.system(size: 15.5))
                        .foregroundStyle(Theme.textPrimary)
                        .focused($fieldFocused)
                        .onChange(of: query) { _, _ in selectedIndex = 0 }
                        .onSubmit { openSelected() }

                    if !query.isEmpty {
                        Button {
                            withAnimation(Theme.springSnappy) {
                                query = ""
                                selectedIndex = 0
                            }
                        } label: {
                            Image(systemName: "xmark.circle.fill")
                                .font(.system(size: 13))
                                .foregroundStyle(Theme.textFaint)
                        }
                        .buttonStyle(.plain)
                    }

                    Text("\(hits.count)")
                        .font(.system(size: 11, weight: .semibold, design: .rounded))
                        .foregroundStyle(Theme.textMuted)
                        .contentTransition(.numericText())
                        .padding(.horizontal, 7)
                        .padding(.vertical, 2)
                        .background(Theme.hover, in: Capsule())
                        .animation(Theme.springSnappy, value: hits.count)

                    Keycap("esc")
                        .onTapGesture { dismissPalette() }
                }
                .padding(.horizontal, 16)
                .padding(.vertical, 14)

                Divider().opacity(0.75)

                // Matching pages list with gliding matchedGeometryEffect selection highlight
                if hits.isEmpty {
                    VStack(spacing: 7) {
                        Image(systemName: "doc.text.magnifyingglass")
                            .font(.system(size: 22))
                            .foregroundStyle(Theme.textFaint)
                        Text("No pages match “\(query)”")
                            .font(.system(size: 13.5, weight: .medium))
                            .foregroundStyle(Theme.textSecondary)
                        Text("Searched \(store.livePages.count) locally synced pages.")
                            .font(.system(size: 11.5))
                            .foregroundStyle(Theme.textMuted)
                    }
                    .frame(maxWidth: .infinity)
                    .padding(.vertical, 42)
                } else {
                    ScrollViewReader { proxy in
                        ScrollView {
                            LazyVStack(spacing: 3) {
                                ForEach(Array(hits.enumerated()), id: \.element.id) { idx, hit in
                                    let active = idx == selectedIndex
                                    SearchResultRow(
                                        hit: hit,
                                        query: query,
                                        active: active,
                                        hovered: hoveredIndex == idx,
                                        searchNS: searchNS
                                    )
                                    .id(hit.id)
                                    .onTapGesture {
                                        openPage(hit.page.id)
                                    }
                                    .onHover { isOver in
                                        if isOver {
                                            hoveredIndex = idx
                                            withAnimation(Theme.springSnappy) {
                                                selectedIndex = idx
                                            }
                                        } else if hoveredIndex == idx {
                                            hoveredIndex = nil
                                        }
                                    }
                                }
                            }
                            .padding(8)
                        }
                        .frame(height: min(336, CGFloat(hits.count) * 70 + 18))
                        .animation(Theme.springSnappy, value: hits.count)
                        .onChange(of: selectedIndex) { _, idx in
                            if hits.indices.contains(idx) {
                                withAnimation(Theme.springSnappy) {
                                    proxy.scrollTo(hits[idx].id, anchor: .center)
                                }
                            }
                        }
                    }
                }

                Divider().opacity(0.75)

                // Footer showing local full-text search scope
                HStack(spacing: 14) {
                    HStack(spacing: 4) {
                        Keycap("↑")
                        Keycap("↓")
                        Text("navigate")
                    }
                    HStack(spacing: 4) {
                        Keycap("↵")
                        Text("open")
                    }
                    Spacer()
                    HStack(spacing: 5) {
                        Image(systemName: "bolt.fill")
                            .font(.system(size: 9.5))
                            .foregroundStyle(Theme.accent)
                        Text(String(format: "Local index · %.1f ms · %d pages%@", outcome.elapsedMs, store.livePages.count, store.hiddenSpaceCount > 0 ? " (your spaces only)" : ""))
                    }
                }
                .font(.system(size: 11))
                .foregroundStyle(Theme.textFaint)
                .padding(.horizontal, 14)
                .padding(.vertical, 9)
                .background(Theme.sunken.opacity(0.45))
            }
            .frame(width: 600)
            .background {
                ZStack {
                    VisualEffectBackground(material: .popover, blendingMode: .withinWindow)
                    Theme.elevated.opacity(0.82)
                }
            }
            .clipShape(RoundedRectangle(cornerRadius: 14))
            .overlay(RoundedRectangle(cornerRadius: 14).strokeBorder(Theme.lineStrong.opacity(0.9), lineWidth: 1))
            .shadow(color: .black.opacity(0.28), radius: 36, y: 18)
            .shadow(color: .black.opacity(0.10), radius: 8, y: 3)
            .padding(.top, 78)
        }
        .onAppear {
            selectedIndex = 0
            NSApp.keyWindow?.makeFirstResponder(nil)
            DispatchQueue.main.async {
                fieldFocused = true
            }
            DispatchQueue.main.asyncAfter(deadline: .now() + 0.08) {
                fieldFocused = true
            }
        }
        .onKeyPress(.upArrow) {
            let count = searchOutcome.results.count
            guard count > 0 else { return .ignored }
            withAnimation(Theme.springSnappy) {
                selectedIndex = (selectedIndex - 1 + count) % count
            }
            return .handled
        }
        .onKeyPress(.downArrow) {
            let count = searchOutcome.results.count
            guard count > 0 else { return .ignored }
            withAnimation(Theme.springSnappy) {
                selectedIndex = (selectedIndex + 1) % count
            }
            return .handled
        }
        .onKeyPress(.escape) {
            dismissPalette()
            return .handled
        }
    }

    private func openSelected() {
        let hits = searchOutcome.results
        guard hits.indices.contains(selectedIndex) else { return }
        openPage(hits[selectedIndex].page.id)
    }

    private func openPage(_ pageId: String) {
        withAnimation(Theme.springSnappy) {
            store.selectedPageId = pageId
            store.searchPaletteOpen = false
        }
    }

    private func dismissPalette() {
        withAnimation(Theme.springSnappy) {
            store.searchPaletteOpen = false
        }
    }
}

private struct SearchResultRow: View {
    let hit: SearchResultItem
    let query: String
    let active: Bool
    let hovered: Bool
    let searchNS: Namespace.ID

    var body: some View {
        HStack(alignment: .top, spacing: 11) {
            Text(hit.page.icon.isEmpty ? "📄" : hit.page.icon)
                .font(.system(size: 18))
                .frame(width: 26, height: 26)
                .background(active ? Theme.accent.opacity(0.12) : Theme.sunken.opacity(0.75), in: RoundedRectangle(cornerRadius: 6))

            VStack(alignment: .leading, spacing: 3) {
                HStack(spacing: 6) {
                    highlightedText(hit.page.title.isEmpty ? "Untitled" : hit.page.title, baseColor: Theme.textPrimary)
                        .font(.system(size: 13.5, weight: .semibold))
                        .lineLimit(1)

                    if !hit.spaceName.isEmpty {
                        Text(hit.spaceName)
                            .font(.system(size: 10.5, weight: .medium))
                            .foregroundStyle(Theme.textMuted)
                            .padding(.horizontal, 6.5)
                            .padding(.vertical, 1.5)
                            .background(Theme.hover, in: Capsule())
                    }

                    Spacer()

                    StatusBadge(status: hit.page.status)
                }

                if !hit.snippet.isEmpty {
                    highlightedText(hit.snippet, baseColor: Theme.textMuted)
                        .font(.system(size: 12))
                        .lineLimit(2)
                }
            }
        }
        .padding(.horizontal, 11)
        .padding(.vertical, 9)
        .background {
            if active {
                RoundedRectangle(cornerRadius: 8.5)
                    .fill(Theme.accentSoft.opacity(0.95))
                    .overlay(RoundedRectangle(cornerRadius: 8.5).strokeBorder(Theme.accent.opacity(0.35), lineWidth: 0.75))
                    .matchedGeometryEffect(id: "search-selection", in: searchNS)
            } else if hovered {
                RoundedRectangle(cornerRadius: 8.5)
                    .fill(Theme.hover.opacity(0.6))
            }
        }
        .contentShape(Rectangle())
    }

    private func highlightedText(_ source: String, baseColor: Color) -> Text {
        let needle = query.trimmingCharacters(in: .whitespacesAndNewlines)
        guard !needle.isEmpty,
              let range = source.range(of: needle, options: [.caseInsensitive, .diacriticInsensitive])
        else {
            return Text(source).foregroundStyle(baseColor)
        }
        let prefix = String(source[..<range.lowerBound])
        let match = String(source[range])
        let suffix = String(source[range.upperBound...])
        return Text(prefix).foregroundStyle(baseColor)
            + Text(match).foregroundStyle(Theme.accent).bold()
            + Text(suffix).foregroundStyle(baseColor)
    }
}
