import DocsCommands
import Foundation
import Observation
import Syncbase

/// A live peer caret resolved into the active page's `YrsXmlFragmentDocument`.
struct PeerCaret: Identifiable, Equatable {
    let id: String
    let name: String
    let colorHex: String
    let anchor: YrsXmlResolvedPosition
    let head: YrsXmlResolvedPosition
}

/// An active writing assistant proposal staged inside a named Syncbase overlay.
struct ActiveProposal {
    let pageId: String
    let overlay: String
    var phase: Phase
    let label: String
    var proposal: AssistantProposal?

    enum Phase: Equatable {
        case drafting
        case ready
    }
}

/// Search hit returned by the local full-text index.
struct SearchResultItem: Identifiable, Hashable {
    let page: DocPage
    let spaceName: String
    let snippet: String
    var id: String { page.id }
}

/// One open Docs room: Syncbase client, live queries, Yjs XmlFragment editor doc,
/// LWW-set tags, awareness presence + peer carets, native commands, and named overlays.
@MainActor
@Observable
final class DocsStore {
    let room: URL
    let me: String
    let client: SyncbaseClient

    let spacesQuery: SyncbaseLiveQuery<Space>
    let pagesQuery: SyncbaseLiveQuery<DocPage>
    private(set) var commentsQuery: SyncbaseLiveQuery<DocComment>?

    var selectedPageId: String? {
        didSet {
            if selectedPageId != oldValue {
                handlePageSelectionChanged(from: oldValue, to: selectedPageId)
            }
        }
    }

    var commentsOpen = true
    var showResolvedComments = false
    var searchPaletteOpen = false
    var activeProposal: ActiveProposal?
    var toastMessage: String?

    private(set) var bodyDoc: YrsXmlFragmentDocument?
    private(set) var bodyRevision = 0
    private(set) var online = true
    private(set) var ready = false
    private(set) var failure: String?

    @ObservationIgnored private var appliedBodyUpdatesCount = 0
    @ObservationIgnored private var appliedBodyUpdatesHash = 0
    @ObservationIgnored private var bodyTextSyncTask: Task<Void, Never>?
    @ObservationIgnored private var toastTask: Task<Void, Never>?
    @ObservationIgnored private var cursorThrottleTask: Task<Void, Never>?
    @ObservationIgnored private var pendingCursorPayload: Data?
    @ObservationIgnored private var currentCursorChannel: String?
    @ObservationIgnored private var syncWatchTask: Task<Void, Never>?

    var canEdit: Bool { canEditPages(me) }
    var currentPerson: Person { personOf(me) }

    init(room: URL, me: String, initialPageId: String? = nil) throws {
        self.room = room
        self.me = me
        self.selectedPageId = initialPageId
        self.client = try SyncbaseClient(
            config: SyncbaseClientConfig(
                baseURL: room,
                lockfile: try Self.lockfile(),
                userId: me,
                syncGroups: docsGroupsFor(me)
            ),
            commands: DocsCommands.all
        )
        self.spacesQuery = client.liveQuery(Space.self, SyncbaseQuery(Space.self).orderBy("sortKey"))
        self.pagesQuery = client.liveQuery(DocPage.self, SyncbaseQuery(DocPage.self).orderBy("sortKey").limit(500))
    }

    static func lockfile() throws -> Data {
        if let url = Bundle.main.url(forResource: "syncbase.lock", withExtension: "json") {
            return try Data(contentsOf: url)
        }
        let here = URL(fileURLWithPath: #filePath)
        return try Data(contentsOf: here.appendingPathComponent("../../../../syncbase.lock.json").standardized)
    }

    func start() async {
        do {
            try await client.connect()
            ready = true
            if selectedPageId == nil {
                selectedPageId = defaultFirstPageId()
            } else {
                handlePageSelectionChanged(from: nil, to: selectedPageId)
            }
            publishWorkspacePresence()
            startWatchingBodyUpdates()
        } catch {
            failure = String(describing: error)
        }
    }

    func close() {
        syncWatchTask?.cancel()
        bodyTextSyncTask?.cancel()
        cursorThrottleTask?.cancel()
        toastTask?.cancel()
        if let proposal = activeProposal {
            _ = try? client.discardOverlay(name: proposal.overlay)
        }
        client.setAwareness(nil, channel: "docs-presence")
        if let ch = currentCursorChannel {
            client.setAwareness(nil, channel: ch)
        }
        client.disconnect()
    }

    // MARK: - Derived State (Overlay-Aware)

    var spaces: [Space] { spacesQuery.items }
    var livePages: [DocPage] { pagesQuery.items }

    var previewOverlay: String? {
        guard let activeProposal, activeProposal.phase == .ready else { return nil }
        return activeProposal.overlay
    }

    /// Pages shown in the sidebar tree (reads the active overlay while previewing so proposed subpages appear in place).
    var treePages: [DocPage] {
        if let overlay = previewOverlay,
           let overlayRows = try? client.rows(SyncbaseQuery(DocPage.self).orderBy("sortKey").limit(500), inOverlay: overlay)
        {
            let decoded = overlayRows.compactMap { try? DocPage(syncbaseRow: $0) }
            if !decoded.isEmpty { return decoded }
        }
        return livePages
    }

    var livePageIds: Set<String> { Set(livePages.map(\.id)) }

    var hiddenSpaceCount: Int {
        max(0, SpaceGroups.all.count - spaces.count)
    }

    /// The live (un-overlayed) selected page.
    var liveSelectedPage: DocPage? {
        guard let id = selectedPageId else { return nil }
        return livePages.first { $0.id == id }
    }

    /// The selected page as displayed (reads the overlay if a proposal for this page is ready).
    var shownPage: DocPage? {
        guard let id = selectedPageId else { return nil }
        if let overlay = previewOverlay,
           let row = try? client.rows(SyncbaseQuery(DocPage.self).where("_id", .string(id)).limit(1), inOverlay: overlay).first,
           let proposed = try? DocPage(syncbaseRow: row)
        {
            return proposed
        }
        return treePages.first { $0.id == id }
    }

    var isPreviewingCurrentPage: Bool {
        guard let activeProposal, activeProposal.phase == .ready, activeProposal.pageId == selectedPageId else { return false }
        return true
    }

    var isCurrentPageEditable: Bool {
        canEdit && !isPreviewingCurrentPage && liveSelectedPage != nil
    }

    func space(for spaceId: String) -> Space? {
        spaces.first { $0.id == spaceId }
    }

    func children(spaceId: String, parentId: String) -> [DocPage] {
        treePages.filter { $0.spaceId == spaceId && $0.parentId == parentId }
    }

    func ancestors(of page: DocPage) -> [DocPage] {
        var result: [DocPage] = []
        var parentId = page.parentId
        while !parentId.isEmpty, result.count < 5,
              let parent = treePages.first(where: { $0.id == parentId })
        {
            result.insert(parent, at: 0)
            parentId = parent.parentId
        }
        return result
    }

    /// Tags for a page (from the `lww_set` CRDT field, reading overlay if previewing).
    func tags(for pageId: String) -> [String] {
        if let overlay = previewOverlay, activeProposal?.pageId == pageId,
           let row = try? client.rows(SyncbaseQuery(DocPage.self).where("_id", .string(pageId)).limit(1), inOverlay: overlay).first,
           let set = try? row.lwwSet("tags")
        {
            return set.values
        }
        guard let row = client.row("DocPage", pageId),
              let set = try? row.lwwSet("tags")
        else { return [] }
        return set.values
    }

    /// Comments for the selected page (reads overlay while previewing so resolved comments update in preview).
    var comments: [DocComment] {
        guard let pageId = selectedPageId else { return [] }
        if let overlay = previewOverlay, activeProposal?.pageId == pageId,
           let rows = try? client.rows(SyncbaseQuery(DocComment.self).where("pageId", .string(pageId)).orderBy("createdAt").limit(100), inOverlay: overlay)
        {
            return rows.compactMap { try? DocComment(syncbaseRow: $0) }
        }
        return commentsQuery?.items ?? []
    }

    var openComments: [DocComment] { comments.filter { !$0.resolved } }
    var resolvedComments: [DocComment] { comments.filter(\.resolved) }

    // MARK: - Awareness: Readers & Live Peer Carets

    /// Map of `pageId -> [userHandle]` of other users currently viewing each page.
    var readersByPage: [String: [String]] {
        var map: [String: [String]] = [:]
        for peer in client.peers(channel: "docs-presence") {
            guard peer.userId != me, !peer.payload.isEmpty,
                  let obj = try? JSONSerialization.jsonObject(with: peer.payload) as? [String: Any],
                  let at = obj["pageId"] as? String, !at.isEmpty
            else { continue }
            var list = map[at] ?? []
            if !list.contains(peer.userId) { list.append(peer.userId) }
            map[at] = list
        }
        return map
    }

    var currentPageReaders: [String] {
        guard let id = selectedPageId else { return [] }
        return readersByPage[id] ?? []
    }

    /// Live peer carets on the current page from Tiptap (`CollaborationCaret`) or another native Mac client.
    var peerCarets: [PeerCaret] {
        guard let pageId = selectedPageId, let bodyDoc else { return [] }
        let channel = "docs-page:\(pageId)"
        let localClientID = bodyDoc.clientID
        var result: [PeerCaret] = []
        for peer in client.peers(channel: channel) {
            guard !peer.payload.isEmpty,
                  let frame = try? JSONSerialization.jsonObject(with: peer.payload) as? [String: Any],
                  let yClientId = (frame["id"] as? NSNumber)?.uint64Value,
                  yClientId != localClientID,
                  let state = frame["state"] as? [String: Any],
                  let cursor = state["cursor"] as? [String: Any],
                  let anchorJSON = cursor["anchor"] as? [String: Any],
                  let headJSON = cursor["head"] as? [String: Any],
                  let anchor = try? bodyDoc.resolveRelativePositionJSON(anchorJSON),
                  let head = try? bodyDoc.resolveRelativePositionJSON(headJSON)
            else { continue }
            let userObj = state["user"] as? [String: Any]
            let fallbackPerson = personOf(peer.userId)
            let name = (userObj?["name"] as? String) ?? fallbackPerson.firstName
            let colorHex = (userObj?["color"] as? String) ?? fallbackPerson.colorHex
            result.append(PeerCaret(id: "\(peer.id)-\(yClientId)", name: name, colorHex: colorHex, anchor: anchor, head: head))
        }
        return result
    }

    private func publishWorkspacePresence() {
        guard let id = selectedPageId,
              let data = try? JSONSerialization.data(withJSONObject: ["pageId": id])
        else {
            client.setAwareness(nil, channel: "docs-presence")
            return
        }
        client.setAwareness(data, channel: "docs-presence")
    }

    /// Publish this editor's cursor/selection on `docs-page:<pageId>` in Yjs `SyncbaseYjsAwareness` + Tiptap `CollaborationCaret` format.
    func publishCursor(anchorPath: [UInt32], anchorIndex: UInt32, headPath: [UInt32], headIndex: UInt32) {
        guard let pageId = selectedPageId, let bodyDoc else { return }
        guard let anchorRel = try? bodyDoc.relativePositionJSON(path: anchorPath, index: anchorIndex, assoc: 0),
              let headRel = try? bodyDoc.relativePositionJSON(path: headPath, index: headIndex, assoc: 0)
        else { return }
        let frame: [String: Any] = [
            "id": bodyDoc.clientID,
            "state": [
                "user": ["name": currentPerson.firstName, "color": currentPerson.colorHex],
                "cursor": ["anchor": anchorRel, "head": headRel],
            ],
        ]
        guard let data = try? JSONSerialization.data(withJSONObject: frame) else { return }
        let channel = "docs-page:\(pageId)"
        currentCursorChannel = channel
        pendingCursorPayload = data
        if cursorThrottleTask == nil {
            client.setAwareness(data, channel: channel)
            pendingCursorPayload = nil
            cursorThrottleTask = Task { @MainActor [weak self] in
                try? await Task.sleep(nanoseconds: 50_000_000)
                guard let self else { return }
                self.cursorThrottleTask = nil
                if let pending = self.pendingCursorPayload, let ch = self.currentCursorChannel {
                    self.pendingCursorPayload = nil
                    self.client.setAwareness(pending, channel: ch)
                }
            }
        }
    }

    func clearCursorAwareness() {
        if let ch = currentCursorChannel {
            client.setAwareness(nil, channel: ch)
        }
    }

    // MARK: - Page Selection & Body CRDT Sync

    private func defaultFirstPageId() -> String? {
        if let firstSpace = spaces.first,
           let top = livePages.first(where: { $0.spaceId == firstSpace.id && $0.parentId.isEmpty })
        {
            return top.id
        }
        return livePages.first?.id
    }

    private func handlePageSelectionChanged(from oldId: String?, to newId: String?) {
        bodyTextSyncTask?.cancel()
        if let oldId, let ch = currentCursorChannel, ch == "docs-page:\(oldId)" {
            client.setAwareness(nil, channel: ch)
            currentCursorChannel = nil
        }
        if let proposal = activeProposal, proposal.pageId != newId, proposal.proposal?.newPageId != newId {
            discardProposal()
        }
        publishWorkspacePresence()

        guard let newId else {
            bodyDoc = nil
            commentsQuery = nil
            return
        }

        // Load comments slice for this page (DocComment is a partial model!).
        commentsQuery = client.liveQuery(
            DocComment.self,
            SyncbaseQuery(DocComment.self).where("pageId", .string(newId)).orderBy("createdAt").limit(100)
        )
        loadBodyDocument(for: newId)
    }

    private func loadBodyDocument(for pageId: String) {
        let updates = bodyUpdates(for: pageId)
        let hash = Self.hashUpdates(updates)
        do {
            let doc = try YrsXmlFragmentDocument(fieldName: RichTextMarkdown.bodyFragment, initialUpdates: updates)
            doc.onLocalUpdate = { [weak self] update in
                self?.sendBodyUpdate(pageId: pageId, update: update)
            }
            bodyDoc = doc
            appliedBodyUpdatesCount = updates.count
            appliedBodyUpdatesHash = hash
            bodyRevision += 1
        } catch {
            showToast("Could not decode page body: \(error.localizedDescription)")
        }
    }

    private func bodyUpdates(for pageId: String) -> [Data] {
        if let overlay = previewOverlay,
           let row = try? client.rows(SyncbaseQuery(DocPage.self).where("_id", .string(pageId)).limit(1), inOverlay: overlay).first
        {
            return row.crdtUpdates["body"] ?? []
        }
        return client.row("DocPage", pageId)?.crdtUpdates["body"] ?? []
    }

    private static func hashUpdates(_ updates: [Data]) -> Int {
        var hasher = Hasher()
        hasher.combine(updates.count)
        for u in updates {
            hasher.combine(u.count)
            hasher.combine(u.prefix(16))
            hasher.combine(u.suffix(16))
        }
        return hasher.finalize()
    }

    /// Observe remote changes to `DocPage` and merge incoming `body` CRDT updates into `bodyDoc`.
    private func startWatchingBodyUpdates() {
        syncWatchTask?.cancel()
        syncWatchTask = Task { @MainActor [weak self] in
            var lastRejectionCount = 0
            while !Task.isCancelled {
                guard let self else { return }
                // Surface server rejections (e.g. guest write attempts) as toasts.
                let rejs = self.client.rejections
                if rejs.count > lastRejectionCount {
                    if let latest = rejs.last {
                        let clean = latest.reason.replacingOccurrences(of: "forbidden: ", with: "")
                        self.showToast("Change not saved: \(clean)")
                    }
                    lastRejectionCount = rejs.count
                }

                // Auto-select first page once bootstrap arrives if none selected yet.
                if self.selectedPageId == nil, let first = self.defaultFirstPageId() {
                    self.selectedPageId = first
                }

                // Merge any newly arrived remote CRDT updates into the active bodyDoc.
                if let pageId = self.selectedPageId {
                    let updates = self.bodyUpdates(for: pageId)
                    let hash = Self.hashUpdates(updates)
                    if self.bodyDoc == nil {
                        self.loadBodyDocument(for: pageId)
                    } else if hash != self.appliedBodyUpdatesHash || updates.count != self.appliedBodyUpdatesCount {
                        let beforeNodes = self.bodyDoc?.nodes
                        try? self.bodyDoc?.applyRemoteUpdates(updates)
                        self.appliedBodyUpdatesCount = updates.count
                        self.appliedBodyUpdatesHash = hash
                        if self.bodyDoc?.nodes != beforeNodes {
                            self.bodyRevision += 1
                        }
                    }
                }
                try? await Task.sleep(nanoseconds: 120_000_000)
            }
        }
    }

    private func sendBodyUpdate(pageId: String, update: Data) {
        guard canEdit, !isPreviewingCurrentPage, let page = liveSelectedPage, page.id == pageId else { return }
        do {
            _ = try client.write([
                "op": "crdtUpdate",
                "model": "DocPage",
                "id": pageId,
                "field": "body",
                "update": ["$bytes": [UInt8](update)],
                "syncGroups": [page.syncGroup],
            ])
            let updates = bodyUpdates(for: pageId)
            appliedBodyUpdatesCount = updates.count
            appliedBodyUpdatesHash = Self.hashUpdates(updates)
            scheduleBodyTextSync(pageId: pageId)
        } catch {
            showToast("Failed to sync body edit: \(error.localizedDescription)")
        }
    }

    /// Keep `DocPage.bodyText` in sync with the Yjs body (debounced 600ms, matching the web app)
    /// so Cmd+K local full-text search indexes edits immediately.
    private func scheduleBodyTextSync(pageId: String) {
        bodyTextSyncTask?.cancel()
        bodyTextSyncTask = Task { @MainActor [weak self] in
            try? await Task.sleep(nanoseconds: 600_000_000)
            guard !Task.isCancelled, let self,
                  self.selectedPageId == pageId,
                  let doc = self.bodyDoc,
                  let page = self.liveSelectedPage, page.id == pageId
            else { return }
            let textNow = doc.plainText
            guard textNow != page.bodyText else { return }
            let now = Date().timeIntervalSince1970 * 1000
            _ = try? self.client.update("DocPage", id: pageId, fields: [
                "bodyText": .string(textNow),
                "updatedBy": .string(self.me),
                "updatedAt": .double(now),
            ])
        }
    }

    // MARK: - Page & Tag Edits

    func updateTitle(_ newTitle: String) {
        guard isCurrentPageEditable, let page = liveSelectedPage else { return }
        let cleaned = newTitle.replacingOccurrences(of: "\n", with: "")
        guard cleaned != page.title else { return }
        let now = Date().timeIntervalSince1970 * 1000
        _ = try? client.update("DocPage", id: page.id, fields: [
            "title": .string(cleaned),
            "updatedBy": .string(me),
            "updatedAt": .double(now),
        ])
    }

    func updateSummary(_ newSummary: String) {
        guard isCurrentPageEditable, let page = liveSelectedPage else { return }
        let cleaned = newSummary.replacingOccurrences(of: "\n", with: " ")
        guard cleaned != page.summary else { return }
        let now = Date().timeIntervalSince1970 * 1000
        _ = try? client.update("DocPage", id: page.id, fields: [
            "summary": .string(cleaned),
            "updatedBy": .string(me),
            "updatedAt": .double(now),
        ])
    }

    func updateIcon(_ emoji: String) {
        guard isCurrentPageEditable, let page = liveSelectedPage else { return }
        let now = Date().timeIntervalSince1970 * 1000
        _ = try? client.update("DocPage", id: page.id, fields: [
            "icon": .string(emoji),
            "updatedBy": .string(me),
            "updatedAt": .double(now),
        ])
    }

    func setStatus(_ status: String) {
        guard isCurrentPageEditable, let page = liveSelectedPage else { return }
        if status == "published" {
            publishCurrentPage()
            return
        }
        let now = Date().timeIntervalSince1970 * 1000
        _ = try? client.update("DocPage", id: page.id, fields: [
            "status": .string(status),
            "updatedBy": .string(me),
            "updatedAt": .double(now),
        ])
    }

    /// Publish via native Swift `publishPage` command (optimistic locally, confirmed by server JS).
    func publishCurrentPage() {
        guard isCurrentPageEditable, let page = liveSelectedPage else { return }
        let now = (Date().timeIntervalSince1970 * 1000).rounded()
        do {
            _ = try client.runCommand(
                "publishPage",
                model: "DocPage",
                id: page.id,
                payload: ["by": .string(me), "at": .double(now)]
            )
            showToast("Published rev \(Int(page.revision) + 1)")
        } catch {
            showToast("Publish failed: \(error.localizedDescription)")
        }
    }

    func addTag(_ raw: String) {
        guard isCurrentPageEditable, let page = liveSelectedPage else { return }
        let tag = raw.trimmingCharacters(in: .whitespacesAndNewlines)
            .lowercased()
            .replacingOccurrences(of: #"\s+"#, with: "-", options: .regularExpression)
        guard !tag.isEmpty else { return }
        do {
            let current = try client.row("DocPage", page.id)?.lwwSet("tags") ?? LwwSet()
            let encoded = try current.adding(tag).encoded()
            _ = try client.write([
                "op": "crdtUpdate",
                "model": "DocPage",
                "id": page.id,
                "field": "tags",
                "update": ["$bytes": [UInt8](encoded)],
                "syncGroups": [page.syncGroup],
            ])
        } catch {
            showToast("Could not add tag: \(error.localizedDescription)")
        }
    }

    func removeTag(_ tag: String) {
        guard isCurrentPageEditable, let page = liveSelectedPage else { return }
        do {
            let current = try client.row("DocPage", page.id)?.lwwSet("tags") ?? LwwSet()
            let encoded = try current.removing(tag).encoded()
            _ = try client.write([
                "op": "crdtUpdate",
                "model": "DocPage",
                "id": page.id,
                "field": "tags",
                "update": ["$bytes": [UInt8](encoded)],
                "syncGroups": [page.syncGroup],
            ])
        } catch {
            showToast("Could not remove tag: \(error.localizedDescription)")
        }
    }

    func createPage(spaceId: String, parentId: String = "") {
        guard canEdit, let space = space(for: spaceId) else { return }
        let siblings = livePages.filter { $0.spaceId == spaceId && $0.parentId == parentId }
        guard let sortKey = try? FractionalOrder.keyBetween(siblings.last.flatMap { $0.sortKey.isEmpty ? nil : $0.sortKey }, nil) else { return }
        let id = "page-\(UUID().uuidString.prefix(8).lowercased())"
        let now = (Date().timeIntervalSince1970 * 1000).rounded()
        do {
            _ = try client.create(
                "DocPage",
                id: id,
                fields: [
                    "spaceId": .string(spaceId),
                    "parentId": .string(parentId),
                    "syncGroup": .string(space.syncGroup),
                    "title": .string(""),
                    "summary": .string(""),
                    "bodyText": .string(""),
                    "icon": .string("📄"),
                    "status": .string("draft"),
                    "revision": .double(0),
                    "publishedBy": .string(""),
                    "publishedAt": .double(0),
                    "createdBy": .string(me),
                    "updatedBy": .string(me),
                    "updatedAt": .double(now),
                    "sortKey": .string(sortKey),
                ],
                syncGroups: [space.syncGroup]
            )
            // Seed an initial empty paragraph so editors start ready.
            let emptyDoc = try YrsXmlFragmentDocument(fieldName: RichTextMarkdown.bodyFragment)
            let initUpdate = try emptyDoc.insertNodes([.paragraph()], at: 0)
            _ = try client.write([
                "op": "crdtUpdate", "model": "DocPage", "id": id, "field": "body",
                "update": ["$bytes": [UInt8](initUpdate)], "syncGroups": [space.syncGroup],
            ])
            selectedPageId = id
        } catch {
            showToast("Could not create page: \(error.localizedDescription)")
        }
    }

    // MARK: - Comments

    func addComment(_ body: String) {
        guard let page = liveSelectedPage else { return }
        let trimmed = body.trimmingCharacters(in: .whitespacesAndNewlines)
        guard !trimmed.isEmpty else { return }
        let id = "\(page.id)-c-\(UUID().uuidString.prefix(6).lowercased())"
        let now = (Date().timeIntervalSince1970 * 1000).rounded()
        do {
            _ = try client.create(
                "DocComment",
                id: id,
                fields: [
                    "pageId": .string(page.id),
                    "syncGroup": .string(page.syncGroup),
                    "authorId": .string(me),
                    "body": .string(trimmed),
                    "resolved": .bool(false),
                    "resolvedBy": .string(""),
                    "createdAt": .double(now),
                ],
                syncGroups: [page.syncGroup]
            )
        } catch {
            showToast("Could not post comment: \(error.localizedDescription)")
        }
    }

    /// Resolve or reopen a comment via native Swift `toggleCommentResolved` command.
    func toggleCommentResolved(_ comment: DocComment) {
        guard canEdit, !isPreviewingCurrentPage else { return }
        do {
            _ = try client.runCommand(
                "toggleCommentResolved",
                model: "DocComment",
                id: comment.id,
                payload: ["by": .string(me)]
            )
        } catch {
            showToast("Could not update comment: \(error.localizedDescription)")
        }
    }

    // MARK: - Local Full-Text Search (Cmd+K)

    func searchPages(_ queryText: String) -> (results: [SearchResultItem], elapsedMs: Double) {
        let start = CFAbsoluteTimeGetCurrent()
        let trimmed = queryText.trimmingCharacters(in: .whitespacesAndNewlines)
        let matchedPages: [DocPage]
        if trimmed.isEmpty {
            let q = SyncbaseQuery(DocPage.self).orderBy("updatedAt", descending: true).limit(6)
            matchedPages = (try? client.rows(q).compactMap { try? DocPage(syncbaseRow: $0) }) ?? []
        } else {
            let words = trimmed.split(whereSeparator: \.isWhitespace).map(String.init)
            let searchFields = ["title", "summary", "bodyText"]
            let wordClauses: [SyncbaseFilter] = words.enumerated().map { idx, word in
                let isLast = idx == words.count - 1
                return .or(searchFields.map { .text($0, word, prefix: isLast) })
            }
            let q = SyncbaseQuery(DocPage.self)
                .filter(.and(wordClauses))
                .orderBy("_score", descending: true)
                .orderBy("updatedAt", descending: true)
                .limit(20)
            matchedPages = (try? client.rows(q).compactMap { try? DocPage(syncbaseRow: $0) }) ?? []
        }
        let elapsedMs = (CFAbsoluteTimeGetCurrent() - start) * 1000
        let wordsLower = trimmed.lowercased().split(whereSeparator: \.isWhitespace).map(String.init)
        let items = matchedPages.map { page in
            let spName = space(for: page.spaceId)?.name ?? ""
            let snippet = trimmed.isEmpty ? page.summary : Self.snippetOf(page: page, words: wordsLower)
            return SearchResultItem(page: page, spaceName: spName, snippet: snippet)
        }
        return (items, elapsedMs)
    }

    private static func snippetOf(page: DocPage, words: [String]) -> String {
        let lines = [page.summary] + page.bodyText.split(separator: "\n").map(String.init)
        let line = lines.first { l in
            let lower = l.lowercased()
            return words.contains { lower.contains($0) }
        } ?? page.summary
        guard line.count > 110 else { return line }
        let lower = line.lowercased()
        if let firstWord = words.first, let range = lower.range(of: firstWord) {
            let dist = lower.distance(from: lower.startIndex, to: range.lowerBound)
            if dist >= 40 {
                let startIdx = line.index(line.startIndex, offsetBy: max(0, dist - 30))
                return "…" + String(line[startIdx...])
            }
        }
        return line
    }

    // MARK: - AI Writing Assistant (Named Overlay)

    func runAssistant(_ action: AssistantAction) {
        guard canEdit, let page = liveSelectedPage else { return }
        if let existing = activeProposal {
            _ = try? client.discardOverlay(name: existing.overlay)
            activeProposal = nil
        }
        let overlay = "assistant:\(page.id):\(Int(Date().timeIntervalSince1970 * 1000))"
        activeProposal = ActiveProposal(pageId: page.id, overlay: overlay, phase: .drafting, label: action.label, proposal: nil)

        Task { @MainActor [weak self] in
            guard let self else { return }
            do {
                let text = self.bodyDoc?.plainText ?? page.bodyText
                let headings = RichTextMarkdown.headings(in: self.bodyDoc?.nodes ?? [])
                let currentTags = self.tags(for: page.id)
                let openIds = self.openComments.map(\.id)
                let now = (Date().timeIntervalSince1970 * 1000).rounded()
                let newPageId = "\(page.id)-followup-\(String(Int(now), radix: 36))"
                let proposal = try WritingAssistant.propose(
                    action: action,
                    page: page,
                    bodyText: text,
                    headings: headings,
                    existingTags: currentTags,
                    openCommentIds: openIds,
                    by: self.me,
                    at: now,
                    newPageId: newPageId,
                    // The follow-up goes after the page's last subpage.
                    newPageSortKey: try FractionalOrder.keyBetween(self.children(spaceId: page.spaceId, parentId: page.id).last.flatMap { $0.sortKey.isEmpty ? nil : $0.sortKey }, nil)
                )
                try await Task.sleep(nanoseconds: 350_000_000)
                guard self.activeProposal?.overlay == overlay else { return }

                try self.client.createOverlay(name: overlay, fromOptimistic: true)
                for op in proposal.ops {
                    switch op {
                    case let .write(dict):
                        _ = try self.client.write(dict, inOverlay: overlay)
                    case let .command(name, model, id, payload):
                        _ = try self.client.runCommand(name, model: model, id: id, payload: payload, inOverlay: overlay)
                    }
                }
                self.activeProposal = ActiveProposal(pageId: page.id, overlay: overlay, phase: .ready, label: action.label, proposal: proposal)
            } catch {
                _ = try? self.client.discardOverlay(name: overlay)
                self.activeProposal = nil
                self.showToast("Assistant failed: \(error.localizedDescription)")
            }
        }
    }

    func acceptProposal() {
        guard let active = activeProposal, let proposal = active.proposal else { return }
        let overlay = active.overlay
        activeProposal = nil
        Task { @MainActor [weak self] in
            guard let self else { return }
            do {
                _ = try await self.client.promoteOverlay(name: overlay)
                if let newId = proposal.newPageId {
                    self.showToast("Follow-up page created")
                    self.selectedPageId = newId
                } else {
                    let count = proposal.changes.count
                    self.showToast("Applied \(count) \(count == 1 ? "change" : "changes")")
                }
            } catch {
                self.showToast("Could not apply proposal: \(error.localizedDescription)")
            }
        }
    }

    func discardProposal() {
        guard let active = activeProposal else { return }
        _ = try? client.discardOverlay(name: active.overlay)
        let wasViewingProposed = selectedPageId == active.proposal?.newPageId
        activeProposal = nil
        if wasViewingProposed {
            selectedPageId = active.pageId
        }
    }

    // MARK: - Online / Offline & Toasts

    func toggleOnline() {
        if online {
            online = false
            client.disconnect()
            showToast("Working offline — edits will sync when reconnected")
        } else {
            online = true
            Task { @MainActor [weak self] in
                guard let self else { return }
                do {
                    try await self.client.connect()
                    self.publishWorkspacePresence()
                    self.showToast("Back online")
                } catch {
                    self.online = false
                    self.showToast("Reconnect failed: \(error.localizedDescription)")
                }
            }
        }
    }

    func showToast(_ message: String) {
        toastMessage = message
        toastTask?.cancel()
        toastTask = Task { @MainActor [weak self] in
            try? await Task.sleep(nanoseconds: 3_000_000_000)
            guard !Task.isCancelled else { return }
            self?.toastMessage = nil
        }
    }
}
