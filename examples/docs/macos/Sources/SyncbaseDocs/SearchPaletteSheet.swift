import SwiftUI

struct SearchPaletteSheet: View {
    let store: DocsStore
    @Environment(\.dismiss) private var dismiss

    @State private var query = ""
    @State private var selectedIndex = 0
    @State private var results: [SearchResultItem] = []
    @State private var elapsedMs: Double = 0
    @FocusState private var searchFocused: Bool

    var body: some View {
        VStack(spacing: 0) {
            // Search input row
            HStack(spacing: 10) {
                Image(systemName: "magnifyingglass")
                    .font(.system(size: 16, weight: .medium))
                    .foregroundStyle(Theme.textFaint)

                TextField("Search titles, summaries and page text…", text: $query)
                    .textFieldStyle(.plain)
                    .font(.system(size: 16))
                    .foregroundStyle(Theme.textPrimary)
                    .focused($searchFocused)
                    .onSubmit {
                        openSelected()
                    }

                Keycap("Esc")
            }
            .padding(.horizontal, 16)
            .frame(height: 52)

            Divider()

            // Results group label
            HStack {
                Text(query.trimmingCharacters(in: .whitespaces).isEmpty ? "Recently updated" : "Pages")
                    .font(.system(size: 11, weight: .semibold))
                    .foregroundStyle(Theme.textFaint)
                Spacer()
            }
            .padding(.horizontal, 16)
            .padding(.top, 10)
            .padding(.bottom, 4)

            // Results list
            ScrollView {
                LazyVStack(spacing: 2) {
                    if results.isEmpty {
                        Text("No pages match “\(query.trimmingCharacters(in: .whitespaces))”")
                            .font(.system(size: 13.5))
                            .foregroundStyle(Theme.textMuted)
                            .frame(maxWidth: .infinity)
                            .padding(.vertical, 32)
                    } else {
                        let words = query.lowercased().split(whereSeparator: \.isWhitespace).map(String.init)
                        ForEach(Array(results.enumerated()), id: \.element.id) { index, item in
                            SearchResultRow(
                                item: item,
                                words: words,
                                active: index == selectedIndex
                            )
                            .onTapGesture {
                                open(item.page.id)
                            }
                            .onHover { isOver in
                                if isOver { selectedIndex = index }
                            }
                        }
                    }
                }
                .padding(.horizontal, 8)
                .padding(.bottom, 8)
            }
            .frame(maxHeight: 340)

            Divider()

            // Local index footer
            HStack(spacing: 6) {
                Image(systemName: "internaldrive")
                    .font(.system(size: 11))
                    .foregroundStyle(Theme.textMuted)
                let trimmed = query.trimmingCharacters(in: .whitespaces)
                if trimmed.isEmpty {
                    Text("Full-text index · searched on this device")
                        .font(.system(size: 11.5))
                        .foregroundStyle(Theme.textMuted)
                } else {
                    let timing = elapsedMs < 1 ? String(format: "%.1f ms", elapsedMs) : "\(Int(elapsedMs.rounded())) ms"
                    Text("\(results.count) \(results.count == 1 ? "match" : "matches") · searched on this device in \(timing)")
                        .font(.system(size: 11.5))
                        .foregroundStyle(Theme.textMuted)
                }
                Spacer()
                HStack(spacing: 4) {
                    Keycap("↑")
                    Keycap("↓")
                    Text("to move")
                    Keycap("↵")
                    Text("to open")
                }
                .font(.system(size: 11))
                .foregroundStyle(Theme.textFaint)
            }
            .padding(.horizontal, 16)
            .frame(height: 36)
            .background(Theme.sunken)
        }
        .frame(width: 600)
        .background(Theme.elevated)
        .onAppear {
            runSearch()
            searchFocused = true
        }
        .onChange(of: query) { _, _ in
            selectedIndex = 0
            runSearch()
        }
        .onKeyPress(.downArrow) {
            if selectedIndex + 1 < results.count { selectedIndex += 1 }
            return .handled
        }
        .onKeyPress(.upArrow) {
            if selectedIndex > 0 { selectedIndex -= 1 }
            return .handled
        }
        .onKeyPress(.escape) {
            dismiss()
            return .handled
        }
    }

    private func runSearch() {
        let out = store.searchPages(query)
        results = out.results
        elapsedMs = out.elapsedMs
    }

    private func openSelected() {
        guard results.indices.contains(selectedIndex) else { return }
        open(results[selectedIndex].page.id)
    }

    private func open(_ pageId: String) {
        store.selectedPageId = pageId
        dismiss()
    }
}

private struct SearchResultRow: View {
    let item: SearchResultItem
    let words: [String]
    let active: Bool

    var body: some View {
        HStack(spacing: 11) {
            Text(item.page.icon.isEmpty ? "📄" : item.page.icon)
                .font(.system(size: 17))
                .frame(width: 24)

            VStack(alignment: .leading, spacing: 2) {
                Text(highlighted(item.page.title.isEmpty ? "Untitled" : item.page.title, words: words))
                    .font(.system(size: 14, weight: .medium))
                    .foregroundStyle(Theme.textPrimary)
                    .lineLimit(1)

                if !item.snippet.isEmpty {
                    Text(highlighted(item.snippet, words: words))
                        .font(.system(size: 12))
                        .foregroundStyle(Theme.textMuted)
                        .lineLimit(1)
                }
            }

            Spacer(minLength: 8)

            if !item.spaceName.isEmpty {
                Text(item.spaceName)
                    .font(.system(size: 11))
                    .foregroundStyle(Theme.textFaint)
            }

            if active {
                Image(systemName: "return")
                    .font(.system(size: 11, weight: .medium))
                    .foregroundStyle(Theme.textFaint)
            }
        }
        .padding(.horizontal, 10)
        .padding(.vertical, 8)
        .background(active ? Theme.active : Color.clear, in: RoundedRectangle(cornerRadius: 7))
        .contentShape(Rectangle())
    }

    private func highlighted(_ source: String, words: [String]) -> AttributedString {
        var attr = AttributedString(source)
        guard !words.isEmpty else { return attr }
        let lower = source.lowercased()
        for word in words where !word.isEmpty {
            var searchRange = lower.startIndex ..< lower.endIndex
            while let found = lower.range(of: word, range: searchRange) {
                if let attrStart = AttributedString.Index(found.lowerBound, within: attr),
                   let attrEnd = AttributedString.Index(found.upperBound, within: attr)
                {
                    attr[attrStart ..< attrEnd].backgroundColor = Theme.warning.opacity(0.28)
                    attr[attrStart ..< attrEnd].font = .system(size: 13, weight: .semibold)
                }
                searchRange = found.upperBound ..< lower.endIndex
            }
        }
        return attr
    }
}
