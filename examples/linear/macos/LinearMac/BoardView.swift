import Syncbase
import SwiftUI

/// The board layout: a column per status. Drag a card to another column, or to another place in
/// its column, to move it: the card lifts under the pointer, the columns open a gap where it
/// will land, and on release it settles into the gap as the move is written.
struct BoardView: View {
    static let space = "board"

    var workspace: Workspace
    var view: IssueViewModel
    @State private var drag = BoardDrag()

    var body: some View {
        GeometryReader { geo in
            let width = columnWidth(for: geo.size.width)
            ScrollView(.horizontal) {
                HStack(alignment: .top, spacing: 12) {
                    ForEach(view.groups) { group in
                        BoardColumn(workspace: workspace, group: group, drag: drag, groups: view.groups)
                            .frame(width: width)
                    }
                }
                .padding(12)
                .frame(height: geo.size.height, alignment: .top)
            }
            .scrollPosition($drag.scroll)
            .onScrollGeometryChange(for: CGRect.self) { CGRect(origin: $0.contentOffset, size: $0.contentSize) } action: { _, g in
                drag.scrollOffset = g.minX
                drag.contentWidth = g.width
            }
            .onAppear { drag.boardSize = geo.size }
            .onChange(of: geo.size) { _, size in drag.boardSize = size }
        }
        .coordinateSpace(.named(Self.space))
        .background(Color(nsColor: .underPageBackgroundColor).opacity(0.4))
        .overlay(alignment: .topLeading) {
            DraggedCard(workspace: workspace, drag: drag)
        }
    }

    /// Columns share the width when they fit at a comfortable size; otherwise the board scrolls.
    private func columnWidth(for width: CGFloat) -> CGFloat {
        let n = CGFloat(max(view.groups.count, 1))
        return min(360, max(272, (width - 24 - 12 * (n - 1)) / n))
    }
}

/// The card being dragged: where it is, where it will land, and the geometry to work that out.
/// Only the floating card reads `location`, so moving the pointer redraws one view, not the board.
@MainActor
@Observable
final class BoardDrag {
    private(set) var issue: Issue?
    private(set) var target: IssueStatus?
    /// Where in the target column the card lands, among the column's other cards.
    private(set) var index = 0
    /// The pointer, in the board's coordinate space.
    private(set) var location: CGPoint = .zero
    private(set) var grab: CGSize = .zero
    private(set) var size: CGSize = .zero
    /// Lifted while held; settles flat as it lands.
    private(set) var lifted = false
    var scroll = ScrollPosition(edge: .leading)

    @ObservationIgnored var columnFrames: [IssueStatus: CGRect] = [:]
    @ObservationIgnored var cardFrames: [String: CGRect] = [:]
    @ObservationIgnored var gapFrame: CGRect?
    @ObservationIgnored var boardSize: CGSize = .zero
    @ObservationIgnored var scrollOffset: CGFloat = 0
    @ObservationIgnored var contentWidth: CGFloat = 0
    @ObservationIgnored private var source: (status: IssueStatus, index: Int, frame: CGRect)?
    @ObservationIgnored private var groups: [IssueGroup] = []
    @ObservationIgnored private var autoscroll: Task<Void, Never>?

    var draggingID: String? { issue?.id }

    func move(_ issue: Issue, in group: IssueGroup, groups: [IssueGroup], value: DragGesture.Value) {
        if self.issue == nil {
            guard let frame = cardFrames[issue.id] else { return }
            self.groups = groups
            let others = group.issues.filter { $0.id != issue.id }
            let start = group.issues.firstIndex { $0.id == issue.id } ?? others.count
            source = (group.status, start, frame)
            grab = CGSize(width: value.startLocation.x - frame.minX, height: value.startLocation.y - frame.minY)
            size = frame.size
            location = value.location
            // The source card collapses as the gap opens in its place: nothing moves yet.
            var t = Transaction()
            t.disablesAnimations = true
            withTransaction(t) {
                self.issue = issue
                target = group.status
                index = start
            }
            withAnimation(Motion.drag) { lifted = true }
            startAutoscroll()
            return
        }
        location = value.location
        retarget()
    }

    /// The column under the pointer (the nearest one) and the place in it.
    private func retarget() {
        guard let issue else { return }
        let p = location
        let inside = p.x > -40 && p.y > -40 && p.x < boardSize.width + 40 && p.y < boardSize.height + 40
        guard inside, let column = groups.min(by: { distance(p, columnFrames[$0.status]) < distance(p, columnFrames[$1.status]) }),
              let frame = columnFrames[column.status]
        else {
            if target != nil { withAnimation(Motion.drag) { target = nil } }
            return
        }
        let others = column.issues.filter { $0.id != issue.id }
        let gap = size.height + 8
        var newIndex: Int?
        for (i, card) in others.enumerated() {
            guard var f = cardFrames[card.id], frame.intersects(f) else { continue }
            // Cards below the open gap sit lower by its height; compare against where they would be without it.
            if target == column.status && i >= index { f.origin.y -= gap }
            if newIndex == nil { newIndex = i }
            if p.y > f.midY { newIndex = i + 1 }
        }
        let next = newIndex ?? others.count
        if column.status != target || next != index {
            withAnimation(Motion.drag) {
                target = column.status
                index = next
            }
        }
    }

    private func distance(_ p: CGPoint, _ rect: CGRect?) -> CGFloat {
        guard let rect else { return .infinity }
        return p.x < rect.minX ? rect.minX - p.x : p.x > rect.maxX ? p.x - rect.maxX : 0
    }

    /// Release: settle into the gap, then write the move; off the board, return home.
    func drop(_ workspace: Workspace) {
        guard let issue, let source else { return }
        autoscroll?.cancel()
        guard let target, let column = groups.first(where: { $0.status == target }), let gapFrame else {
            settle(at: source.frame) {
                self.withoutAnimation { self.issue = nil; self.target = nil }
            }
            return
        }
        let others = column.issues.filter { $0.id != issue.id }
        let unmoved = target == source.status && index == min(source.index, others.count)
        // The card's fractional index between its new neighbours; with none, it keeps its key.
        let above = index > 0 && index <= others.count ? others[index - 1].sortKey : ""
        let below = index < others.count ? others[index].sortKey : ""
        let sortKey = above.isEmpty && below.isEmpty
            ? nil : try? FractionalOrder.keyBetween(above.isEmpty ? nil : above, below.isEmpty ? nil : below)
        settle(at: gapFrame) {
            // The written card takes the gap's place in the same frame: no jump, no fade.
            self.withoutAnimation {
                if !unmoved { workspace.setStatus(issue, target, sortKey: sortKey, animated: false) }
                self.issue = nil
                self.target = nil
            }
        }
    }

    private func settle(at frame: CGRect, then done: @escaping () -> Void) {
        withAnimation(Motion.drag, completionCriteria: .logicallyComplete) {
            location = CGPoint(x: frame.minX + grab.width, y: frame.minY + grab.height)
            lifted = false
        } completion: {
            done()
        }
    }

    private func withoutAnimation(_ body: () -> Void) {
        var t = Transaction()
        t.disablesAnimations = true
        withTransaction(t, body)
    }

    /// Near the board's left or right edge, scroll the columns toward it.
    private func startAutoscroll() {
        autoscroll?.cancel()
        autoscroll = Task { [weak self] in
            while !Task.isCancelled {
                try? await Task.sleep(for: .milliseconds(16))
                guard let self, self.issue != nil, self.lifted else { continue }
                let edge: CGFloat = 70
                let x = self.location.x
                var speed: CGFloat = 0
                if x < edge { speed = -(edge - x) / edge * 18 }
                if x > self.boardSize.width - edge { speed = (x - (self.boardSize.width - edge)) / edge * 18 }
                let maxOffset = max(0, self.contentWidth - self.boardSize.width)
                let next = min(maxOffset, max(0, self.scrollOffset + speed))
                guard speed != 0, abs(next - self.scrollOffset) > 0.5 else { continue }
                self.scroll.scrollTo(x: next)
                self.retarget()
            }
        }
    }
}

private struct BoardColumn: View {
    var workspace: Workspace
    var group: IssueGroup
    var drag: BoardDrag
    var groups: [IssueGroup]

    var body: some View {
        let targeted = drag.draggingID != nil && drag.target == group.status
        VStack(alignment: .leading, spacing: 0) {
            header
            ScrollView(.vertical) {
                LazyVStack(spacing: 0) {
                    cards
                }
                .padding(.horizontal, 8)
                .padding(.bottom, 8)
            }
            .scrollIndicators(.automatic)
        }
        .frame(maxHeight: .infinity, alignment: .top)
        .background(
            RoundedRectangle(cornerRadius: 12, style: .continuous)
                .fill(targeted ? Color.accentColor.opacity(0.07) : Color.primary.opacity(0.03))
        )
        .overlay(
            RoundedRectangle(cornerRadius: 12, style: .continuous)
                .strokeBorder(targeted ? Color.accentColor.opacity(0.35) : Color.hairline.opacity(0.6), lineWidth: 1)
        )
        .animation(Motion.quick, value: targeted)
        .onGeometryChange(for: CGRect.self) { $0.frame(in: .named(BoardView.space)) } action: { drag.columnFrames[group.status] = $0 }
    }

    private var header: some View {
        HStack(spacing: 8) {
            StatusIcon(status: group.status)
            Text(group.status.label).font(.system(size: 13, weight: .semibold))
            if let total = group.total {
                Text(total.formatted())
                    .font(.system(size: 12).monospacedDigit())
                    .foregroundStyle(.secondary)
                    .contentTransition(.numericText(value: Double(total)))
            } else if group.live.isLoading {
                ProgressView().controlSize(.mini)
            }
            Spacer()
        }
        .padding(.horizontal, 14)
        .frame(height: 40)
    }

    @ViewBuilder private var cards: some View {
        let issues = group.issues
        let dragID = drag.draggingID
        let showsGap = dragID != nil && drag.target == group.status
        let others = showsGap ? issues.filter { $0.id != dragID } : []
        let gapBefore = showsGap && drag.index < others.count ? others[drag.index].id : nil

        ForEach(issues) { issue in
            let dragged = issue.id == dragID
            VStack(spacing: 0) {
                if showsGap && gapBefore == issue.id { gap }
                // The dragged card collapses but stays the same view: its drag gesture lives on it.
                card(issue)
                    .frame(height: dragged ? 0 : nil, alignment: .top)
                    .opacity(dragged ? 0 : 1)
                    .padding(.bottom, dragged ? 0 : 8)
            }
            .onAppear {
                if issue.id == issues[max(0, issues.count - 30)].id { group.loadMore() }
            }
        }
        if showsGap && gapBefore == nil { gap }

        if group.live.hasMore && !issues.isEmpty {
            ProgressView().controlSize(.small).padding(10).onAppear { group.loadMore() }
        }
        if issues.isEmpty && group.live.isLoading {
            ForEach(0 ..< 2, id: \.self) { _ in SkeletonCard().padding(.bottom, 8) }
        } else if let error = group.live.error, issues.isEmpty {
            VStack(spacing: 8) {
                Text(error.localizedDescription)
                    .font(.caption)
                    .foregroundStyle(.secondary)
                    .multilineTextAlignment(.center)
                Button("Retry") { group.live.retry() }
                    .controlSize(.small)
            }
            .frame(maxWidth: .infinity)
            .padding(.vertical, 20)
        } else if issues.isEmpty && !showsGap {
            Text("No issues")
                .font(.callout)
                .foregroundStyle(.tertiary)
                .frame(maxWidth: .infinity, minHeight: 64)
                .background(
                    RoundedRectangle(cornerRadius: 10, style: .continuous)
                        .strokeBorder(Color.hairline, style: StrokeStyle(lineWidth: 1, dash: [4, 3]))
                )
                .transition(.opacity)
        }
    }

    /// Where the dragged card will land: its size, tinted.
    private var gap: some View {
        RoundedRectangle(cornerRadius: 10, style: .continuous)
            .fill(Color.accentColor.opacity(0.08))
            .overlay(
                RoundedRectangle(cornerRadius: 10, style: .continuous)
                    .strokeBorder(Color.accentColor.opacity(0.4), style: StrokeStyle(lineWidth: 1.5, dash: [5, 4]))
            )
            .frame(height: drag.size.height)
            .onGeometryChange(for: CGRect.self) { $0.frame(in: .named(BoardView.space)) } action: { drag.gapFrame = $0 }
            .padding(.bottom, 8)
            .transition(.opacity)
    }

    private func card(_ issue: Issue) -> some View {
        BoardCard(workspace: workspace, issue: issue, selected: workspace.selectedIssueID == issue.id)
            .onGeometryChange(for: CGRect.self) { $0.frame(in: .named(BoardView.space)) } action: { drag.cardFrames[issue.id] = $0 }
            .onTapGesture { workspace.select(issue.id) }
            .gesture(
                DragGesture(minimumDistance: 4, coordinateSpace: .named(BoardView.space))
                    .onChanged { drag.move(issue, in: group, groups: groups, value: $0) }
                    .onEnded { _ in drag.drop(workspace) }
            )
            .contextMenu { IssueActions(workspace: workspace, issue: issue) }
            .transition(.opacity.combined(with: .scale(scale: 0.96)))
    }
}

/// The dragged card, floating above the board under the pointer.
private struct DraggedCard: View {
    var workspace: Workspace
    var drag: BoardDrag

    /// Over a column, the card already wears that column's status.
    private var shown: Issue? {
        guard var issue = drag.issue else { return nil }
        issue.status = drag.target ?? issue.status
        return issue
    }

    var body: some View {
        if let issue = shown {
            BoardCard(workspace: workspace, issue: issue, selected: false, floating: true)
                .frame(width: drag.size.width)
                .scaleEffect(drag.lifted ? 1.03 : 1)
                .rotationEffect(.degrees(drag.lifted ? 1.6 : 0))
                .shadow(color: .black.opacity(drag.lifted ? 0.22 : 0.06), radius: drag.lifted ? 18 : 2, y: drag.lifted ? 10 : 1)
                .offset(x: drag.location.x - drag.grab.width, y: drag.location.y - drag.grab.height)
                .allowsHitTesting(false)
        }
    }
}

private struct BoardCard: View {
    var workspace: Workspace
    var issue: Issue
    var selected: Bool
    var floating = false
    @State private var hovered = false

    var body: some View {
        VStack(alignment: .leading, spacing: 8) {
            HStack(spacing: 6) {
                Text(issue.identifier)
                    .font(.system(size: 11, weight: .medium).monospacedDigit())
                    .foregroundStyle(.secondary)
                Spacer()
                AssigneeAvatar(workspace: workspace, assigneeId: issue.assigneeId, size: 18)
            }
            HStack(alignment: .firstTextBaseline, spacing: 7) {
                StatusIcon(status: issue.status).alignmentGuide(.firstTextBaseline) { $0[.bottom] - 2 }
                Text(issue.title)
                    .font(.system(size: 13, weight: .medium))
                    .lineLimit(3)
                    .fixedSize(horizontal: false, vertical: true)
            }
            HStack(spacing: 6) {
                PriorityMenu(workspace: workspace, issue: issue)
                    .frame(width: 22, height: 20)
                    .overlay(RoundedRectangle(cornerRadius: 5, style: .continuous).strokeBorder(Color.hairline))
                ForEach(issue.labels.prefix(2), id: \.self) { LabelChip(label: $0) }
                Spacer(minLength: 0)
                if issue.estimate > 0 {
                    Text("\(estimateLabel(issue.estimate)) pts")
                        .font(.system(size: 11).monospacedDigit())
                        .foregroundStyle(.secondary)
                        .contentTransition(.numericText(value: issue.estimate))
                }
            }
        }
        .padding(12)
        .frame(maxWidth: .infinity, alignment: .leading)
        .background(
            RoundedRectangle(cornerRadius: 10, style: .continuous)
                .fill(Color(nsColor: .controlBackgroundColor))
                .shadow(color: .black.opacity(hovered ? 0.1 : 0.05), radius: hovered ? 4 : 1, y: hovered ? 2 : 1)
        )
        .overlay(
            RoundedRectangle(cornerRadius: 10, style: .continuous)
                .strokeBorder(
                    selected ? Color.accentColor : Color.primary.opacity(hovered || floating ? 0.16 : 0.08),
                    lineWidth: selected ? 1.5 : 1
                )
        )
        .contentShape(RoundedRectangle(cornerRadius: 10, style: .continuous))
        .onHover { over in withAnimation(Motion.quick) { hovered = over } }
        .animation(Motion.quick, value: selected)
    }
}

/// A card-shaped placeholder while a column's first page loads.
private struct SkeletonCard: View {
    var body: some View {
        VStack(alignment: .leading, spacing: 10) {
            HStack {
                SkeletonBar(width: 56)
                Spacer()
                SkeletonBar(width: 18, height: 18)
            }
            SkeletonBar(width: 200)
            SkeletonBar(width: 140)
            HStack(spacing: 6) {
                SkeletonBar(width: 22, height: 18)
                SkeletonBar(width: 60, height: 18)
            }
        }
        .padding(12)
        .frame(maxWidth: .infinity, alignment: .leading)
        .background(RoundedRectangle(cornerRadius: 10, style: .continuous).fill(Color(nsColor: .controlBackgroundColor).opacity(0.6)))
    }
}
