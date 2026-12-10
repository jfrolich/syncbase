import AppKit
import SwiftUI
import Syncbase

/// A curve from one node's edge to another's, leaving and entering along the dominant axis
/// (`connectorPath` in `nodes.tsx`), in world coordinates.
struct ConnectorPath {
    let p0, c1, c2, p3: CGPoint
    let head: [CGPoint]
    let mid: CGPoint

    init(_ a: CGRect, _ b: CGRect) {
        let ca = CGPoint(x: a.midX, y: a.midY), cb = CGPoint(x: b.midX, y: b.midY)
        let horizontal = abs(cb.x - ca.x) - (a.width + b.width) / 2 > abs(cb.y - ca.y) - (a.height + b.height) / 2
        let gap = 6.0
        var p0, p3, c1, c2: CGPoint
        if horizontal {
            let dir: Double = cb.x > ca.x ? 1 : -1
            p0 = CGPoint(x: ca.x + dir * a.width / 2 + dir * gap, y: ca.y)
            p3 = CGPoint(x: cb.x - dir * b.width / 2 - dir * (gap + 2), y: cb.y)
            let k = max(36, abs(p3.x - p0.x) / 2)
            c1 = CGPoint(x: p0.x + dir * k, y: p0.y)
            c2 = CGPoint(x: p3.x - dir * k, y: p3.y)
        } else {
            let dir: Double = cb.y > ca.y ? 1 : -1
            p0 = CGPoint(x: ca.x, y: ca.y + dir * a.height / 2 + dir * gap)
            p3 = CGPoint(x: cb.x, y: cb.y - dir * b.height / 2 - dir * (gap + 2))
            let k = max(36, abs(p3.y - p0.y) / 2)
            c1 = CGPoint(x: p0.x, y: p0.y + dir * k)
            c2 = CGPoint(x: p3.x, y: p3.y - dir * k)
        }
        let ang = atan2(p3.y - c2.y, p3.x - c2.x)
        let tip = CGPoint(x: p3.x + cos(ang) * 2, y: p3.y + sin(ang) * 2)
        let back = CGPoint(x: tip.x - cos(ang) * 10, y: tip.y - sin(ang) * 10)
        let n = CGPoint(x: cos(ang + .pi / 2) * 5.5, y: sin(ang + .pi / 2) * 5.5)
        (self.p0, self.p3, self.c1, self.c2) = (p0, p3, c1, c2)
        head = [tip, CGPoint(x: back.x + n.x, y: back.y + n.y), CGPoint(x: back.x - n.x, y: back.y - n.y)]
        mid = CGPoint(x: 0.125 * p0.x + 0.375 * c1.x + 0.375 * c2.x + 0.125 * p3.x,
                      y: 0.125 * p0.y + 0.375 * c1.y + 0.375 * c2.y + 0.125 * p3.y)
    }

    func point(_ t: Double) -> CGPoint {
        let u = 1 - t
        return CGPoint(
            x: u * u * u * p0.x + 3 * u * u * t * c1.x + 3 * u * t * t * c2.x + t * t * t * p3.x,
            y: u * u * u * p0.y + 3 * u * u * t * c1.y + 3 * u * t * t * c2.y + t * t * t * p3.y
        )
    }

    func distance(to p: CGPoint) -> Double {
        (0...24).map { hypot(point(Double($0) / 24).x - p.x, point(Double($0) / 24).y - p.y) }.min() ?? .infinity
    }

    func path(_ cam: Camera) -> Path {
        Path { p in
            p.move(to: cam.toScreen(p0))
            p.addCurve(to: cam.toScreen(p3), control1: cam.toScreen(c1), control2: cam.toScreen(c2))
        }
    }

    func headPath(_ cam: Camera) -> Path {
        Path { p in p.addLines(head.map(cam.toScreen)); p.closeSubpath() }
    }
}

/// The board: everything is laid out in screen coordinates (world × zoom + pan), so text stays
/// sharp at every zoom. Input goes to `CanvasInputView` on top.
struct CanvasView: View {
    @Bindable var model: BoardModel

    var body: some View {
        let proposed = model.proposed
        let cam = model.camera
        let ordered = model.ordered
        let rect = { (id: String) in model.displayRect(id, proposed: proposed) }
        let peers = model.peers
        let ghosts: [(id: String, from: CGRect, to: CGRect)] = model.proposal.map { p in
            p.status == .accepting ? [] : proposed.compactMap { id, to in model.liveRect(id).map { (id, $0, to) } }
        } ?? []

        GeometryReader { geo in
            ZStack(alignment: .topLeading) {
                BackgroundPattern(camera: cam, style: model.background)
                ForEach(ordered.filter { $0.kind == .frame }) { n in
                    if let r = rect(n.id) {
                        NodeView(node: n, zoom: cam.zoom, selected: model.selection.contains(n.id), lifted: false,
                                 editing: model.editingId == n.id, me: model.me.handle)
                            .frame(width: r.width * cam.zoom, height: r.height * cam.zoom)
                            .position(cam.toScreen(CGPoint(x: r.midX, y: r.midY)))
                    }
                }
                if !model.showLive { GhostLayer(ghosts: ghosts, camera: cam, live: false) }
                ConnectorLines(connectors: model.connectors, rect: rect, camera: cam, selected: model.selectedConnector)
                ForEach(ordered.filter { $0.kind != .frame }) { n in
                    if let r = rect(n.id) {
                        let selected = model.selection.contains(n.id)
                        NodeView(node: n, zoom: cam.zoom, selected: selected, lifted: model.dragging && selected,
                                 editing: model.editingId == n.id, me: model.me.handle)
                            .frame(width: r.width * cam.zoom, height: r.height * cam.zoom)
                            .position(cam.toScreen(CGPoint(x: r.midX, y: r.midY)))
                    }
                }
                if model.showLive { GhostLayer(ghosts: ghosts, camera: cam, live: true) }
                ConnectorLabels(connectors: model.connectors, rect: rect, camera: cam, selected: model.selectedConnector)
                PeerHalos(peers: peers, rect: rect, camera: cam)
                if let from = model.connectFrom.flatMap(rect), let to = model.pointerWorld {
                    Path { p in
                        p.move(to: cam.toScreen(CGPoint(x: from.midX, y: from.midY)))
                        p.addLine(to: cam.toScreen(to))
                    }
                    .stroke(Color.canvasAccent, style: StrokeStyle(lineWidth: 2, lineCap: .round, dash: [6, 5]))
                }
                if model.selection.count == 1, let r = rect(model.selection[0]), model.editingId == nil, !model.locked, !model.dragging {
                    SelectionHandles(rect: cam.toScreen(r))
                }
                if let m = model.marquee {
                    let s = cam.toScreen(m)
                    Rectangle().fill(Color.accentSoft).overlay(Rectangle().stroke(Color.canvasAccent, lineWidth: 1))
                        .frame(width: s.width, height: s.height).position(x: s.midX, y: s.midY)
                }
                PeerCursors(peers: peers, camera: cam)
            }
            .frame(width: geo.size.width, height: geo.size.height, alignment: .topLeading)
            .clipped()
            .allowsHitTesting(false)
            .overlay { CanvasInput(model: model) }
            .overlay(alignment: .topLeading) { InlineEditor(model: model, proposed: proposed) }
            .onAppear { model.setViewport(geo.size) }
            .onChange(of: geo.size) { _, size in model.setViewport(size) }
        }
        .background(Color.canvasBackground)
    }
}

/// Dots or grid lines that pan and zoom with the board.
struct BackgroundPattern: View {
    let camera: Camera
    let style: String

    var body: some View {
        Canvas { ctx, size in
            guard style != "plain" else { return }
            let step = 24 * pow(2, max(0, ceil(log2(14 / (24 * camera.zoom))))) * camera.zoom
            let ox = camera.x.truncatingRemainder(dividingBy: step) - step
            let oy = camera.y.truncatingRemainder(dividingBy: step) - step
            var path = Path()
            var x = ox
            if style == "grid" {
                while x < size.width { path.move(to: CGPoint(x: x, y: 0)); path.addLine(to: CGPoint(x: x, y: size.height)); x += step }
                var y = oy
                while y < size.height { path.move(to: CGPoint(x: 0, y: y)); path.addLine(to: CGPoint(x: size.width, y: y)); y += step }
                ctx.stroke(path, with: .color(.gridLine), lineWidth: 1)
            } else {
                while x < size.width {
                    var y = oy
                    while y < size.height {
                        path.addEllipse(in: CGRect(x: x - 1.1, y: y - 1.1, width: 2.2, height: 2.2))
                        y += step
                    }
                    x += step
                }
                ctx.fill(path, with: .color(.gridDot))
            }
        }
    }
}

// MARK: - Nodes

struct NodeView: View {
    let node: CanvasNode
    let zoom: Double
    let selected: Bool
    let lifted: Bool
    let editing: Bool
    let me: String

    var body: some View {
        switch node.kind {
        case .frame: frame
        case .card: card
        case .sticky: sticky
        }
    }

    private var z: Double { zoom }

    private var frame: some View {
        RoundedRectangle(cornerRadius: 14 * z, style: .continuous)
            .fill(node.color.frameTint)
            .overlay(
                RoundedRectangle(cornerRadius: 14 * z, style: .continuous)
                    .strokeBorder(selected ? Color.canvasAccent : Color.borderStrong, lineWidth: selected ? 2 : 1)
            )
            .overlay(alignment: .topLeading) {
                HStack(spacing: 7 * z) {
                    RoundedRectangle(cornerRadius: 3 * z).fill(node.color.accent).frame(width: 9 * z, height: 9 * z)
                    Text(node.text.isEmpty ? "Frame" : node.text)
                        .font(.system(size: 14 * z, weight: .semibold))
                        .foregroundStyle(Color.inkSecondary)
                        .lineLimit(1)
                        .opacity(editing ? 0 : 1)
                }
                .padding(.leading, 2 * z)
                .frame(maxWidth: node.rect.width * z, alignment: .leading)
                .alignmentGuide(.top) { d in d[.bottom] + 9 * z }
            }
    }

    private var card: some View {
        let lines = node.text.split(separator: "\n", maxSplits: 1, omittingEmptySubsequences: false)
        let title = lines.first.map(String.init) ?? ""
        let rest = lines.count > 1 ? String(lines[1]) : ""
        let author = Person.forHandle(node.authorId.isEmpty ? "ada" : node.authorId)
        return HStack(spacing: 0) {
            node.color.accent.frame(width: 5 * z)
            VStack(alignment: .leading, spacing: 6 * z) {
                Text((title.isEmpty ? "Untitled card" : title).uppercased())
                    .font(.system(size: 11.5 * z, weight: .semibold))
                    .kerning(0.7 * z)
                    .foregroundStyle(Color.inkMuted)
                if !rest.isEmpty {
                    Text(rest)
                        .font(.system(size: 15 * z, weight: .semibold))
                        .foregroundStyle(Color.ink)
                        .lineSpacing(2 * z)
                }
            }
            .padding(.vertical, 16 * z)
            .padding(.horizontal, 18 * z)
            .frame(maxWidth: .infinity, maxHeight: .infinity, alignment: .topLeading)
            .opacity(editing ? 0 : 1)
        }
        .background(Color.raised)
        .overlay(alignment: .bottomTrailing) {
            Avatar(name: author.name, color: author.color, size: 20 * z).padding(12 * z)
        }
        .clipShape(RoundedRectangle(cornerRadius: 12 * z, style: .continuous))
        .modifier(Lift(zoom: z, lifted: lifted, selected: selected, radius: 12))
    }

    private var sticky: some View {
        let author = Person.forHandle(node.authorId.isEmpty ? "ada" : node.authorId)
        return VStack(alignment: .leading, spacing: 8 * z) {
            Text(node.text.isEmpty ? "Type something…" : node.text)
                .font(.system(size: (node.text.count > 48 ? 15 : 17) * z, weight: .medium))
                .lineSpacing(3 * z)
                .foregroundStyle(Color.stickyInk.opacity(node.text.isEmpty ? 0.45 : 1))
                .frame(maxWidth: .infinity, maxHeight: .infinity, alignment: .topLeading)
                .opacity(editing ? 0 : 1)
            HStack {
                VotePill(votes: node.votes, me: me, zoom: z)
                Spacer(minLength: 0)
                Text(author.firstName)
                    .font(.system(size: 11.5 * z, weight: .medium))
                    .foregroundStyle(Color.stickyInk.opacity(0.55))
            }
        }
        .padding(16 * z)
        .background(node.color.stickyFill)
        .clipShape(RoundedRectangle(cornerRadius: 4 * z))
        .modifier(Lift(zoom: z, lifted: lifted, selected: selected, radius: 4))
    }
}

/// Shadow, selection ring and the picked-up tilt of stickies and cards.
private struct Lift: ViewModifier {
    let zoom: Double
    let lifted: Bool
    let selected: Bool
    let radius: Double

    func body(content: Content) -> some View {
        content
            .shadow(color: .black.opacity(0.07), radius: 1 * zoom, y: 1 * zoom)
            .shadow(color: .black.opacity(lifted ? 0.32 : 0.2), radius: (lifted ? 20 : 10) * zoom, y: (lifted ? 14 : 6) * zoom)
            .overlay {
                if selected {
                    RoundedRectangle(cornerRadius: radius * zoom + 3, style: .continuous)
                        .stroke(Color.canvasAccent, lineWidth: 2)
                        .padding(-3)
                }
            }
            .rotationEffect(.degrees(lifted ? -1.4 : 0))
            .scaleEffect(lifted ? 1.03 : 1)
            .animation(.easeOut(duration: 0.16), value: lifted)
    }
}

/// +1 reactions: a PN-counter CRDT, so votes from several people (or offline) always add up.
struct VotePill: View {
    let votes: PnCounter
    let me: String
    let zoom: Double

    var body: some View {
        let mine = votes.contribution(of: me) > 0
        let total = votes.value
        HStack(spacing: 5 * zoom) {
            Image(systemName: mine ? "hand.thumbsup.fill" : "hand.thumbsup")
                .font(.system(size: 11 * zoom, weight: .semibold))
            Text(total > 0 ? "\(total)" : "+1")
                .font(.system(size: 12 * zoom, weight: .semibold).monospacedDigit())
        }
        .foregroundStyle(mine ? Color(hex: 0xFFF8D6) : Color.stickyInk)
        .padding(.horizontal, 8 * zoom)
        .frame(height: 24 * zoom)
        .background(Capsule().fill(mine ? Color.stickyInk : Color.stickyInk.opacity(0.08)))
        .opacity(total == 0 && !mine ? 0.6 : 1)
        .contentTransition(.numericText(value: Double(total)))
        .animation(.snappy, value: total)
    }
}

// MARK: - Connectors

struct ConnectorLines: View {
    let connectors: [CanvasConnector]
    let rect: (String) -> CGRect?
    let camera: Camera
    let selected: String?

    var body: some View {
        Canvas { ctx, _ in
            for c in connectors {
                guard let a = rect(c.from), let b = rect(c.to) else { continue }
                let p = ConnectorPath(a, b)
                let color: Color = c.id == selected ? .canvasAccent : .connector
                ctx.stroke(p.path(camera), with: .color(color),
                           style: StrokeStyle(lineWidth: 2, lineCap: .round, dash: c.dashed ? [7, 6] : []))
                let head = p.headPath(camera)
                ctx.fill(head, with: .color(color))
                ctx.stroke(head, with: .color(color), style: StrokeStyle(lineWidth: 1.5, lineJoin: .round))
            }
        }
    }
}

struct ConnectorLabels: View {
    let connectors: [CanvasConnector]
    let rect: (String) -> CGRect?
    let camera: Camera
    let selected: String?

    var body: some View {
        ForEach(connectors.filter { !$0.label.isEmpty }) { c in
            if let a = rect(c.from), let b = rect(c.to) {
                let sel = c.id == selected
                let z = camera.zoom
                Text(c.label)
                    .font(.system(size: 12 * z, weight: .medium))
                    .foregroundStyle(sel ? Color.canvasAccent : Color.inkMuted)
                    .padding(.horizontal, 9 * z)
                    .padding(.vertical, 3 * z)
                    .background(Capsule().fill(Color.raised).shadow(color: .black.opacity(0.12), radius: 1.5, y: 0.5))
                    .overlay(Capsule().stroke(sel ? Color.canvasAccent : .clear, lineWidth: 1.5))
                    .fixedSize()
                    .position(camera.toScreen(ConnectorPath(a, b).mid))
            }
        }
    }
}

// MARK: - Overlays

struct SelectionHandles: View {
    let rect: CGRect

    var body: some View {
        ForEach(Array([CGPoint(x: rect.minX, y: rect.minY), CGPoint(x: rect.maxX, y: rect.minY),
                       CGPoint(x: rect.minX, y: rect.maxY), CGPoint(x: rect.maxX, y: rect.maxY)].enumerated()), id: \.offset) { _, p in
            RoundedRectangle(cornerRadius: 2)
                .fill(.white)
                .overlay(RoundedRectangle(cornerRadius: 2).stroke(Color.canvasAccent, lineWidth: 1.5))
                .shadow(color: .black.opacity(0.2), radius: 1.5, y: 1)
                .frame(width: 9, height: 9)
                .position(p)
        }
    }
}

/// Where nodes were (previewing the proposal) or would go (previewing live).
struct GhostLayer: View {
    let ghosts: [(id: String, from: CGRect, to: CGRect)]
    let camera: Camera
    let live: Bool

    var body: some View {
        if !live {
            Canvas { ctx, _ in
                for g in ghosts {
                    let a = CGPoint(x: g.from.midX, y: g.from.midY), b = CGPoint(x: g.to.midX, y: g.to.midY)
                    guard hypot(b.x - a.x, b.y - a.y) >= 160 else { continue }
                    var p = Path()
                    p.move(to: camera.toScreen(a))
                    p.addLine(to: camera.toScreen(b))
                    ctx.stroke(p, with: .color(Color.canvasAccent.opacity(0.5)), style: StrokeStyle(lineWidth: 1.5, dash: [4, 5]))
                }
            }
        }
        ForEach(ghosts, id: \.id) { g in
            let r = camera.toScreen(live ? g.to : g.from)
            RoundedRectangle(cornerRadius: 6)
                .fill(live ? Color.clear : Color.primary.opacity(0.04))
                .overlay(RoundedRectangle(cornerRadius: 6).strokeBorder(live ? Color.canvasAccent : Color.inkFaint,
                                                                        style: StrokeStyle(lineWidth: live ? 2 : 1.5, dash: [6, 4])))
                .frame(width: r.width, height: r.height)
                .position(x: r.midX, y: r.midY)
        }
    }
}

/// Selection halos of other people.
struct PeerHalos: View {
    let peers: [Peer]
    let rect: (String) -> CGRect?
    let camera: Camera

    var body: some View {
        ForEach(peers) { p in
            ForEach(Array(p.selection.enumerated()), id: \.element) { i, id in
                if let r = rect(id) {
                    let s = camera.toScreen(r).insetBy(dx: -5, dy: -5)
                    RoundedRectangle(cornerRadius: 7)
                        .stroke(p.person.color, lineWidth: 2)
                        .overlay(alignment: .topLeading) {
                            if i == 0 {
                                Text(p.person.firstName)
                                    .font(.system(size: 11, weight: .semibold))
                                    .foregroundStyle(.white)
                                    .padding(.horizontal, 7)
                                    .padding(.vertical, 2)
                                    .background(RoundedRectangle(cornerRadius: 5).fill(p.person.color))
                                    .fixedSize()
                                    .offset(x: -2, y: -24)
                            }
                        }
                        .frame(width: s.width, height: s.height)
                        .position(x: s.midX, y: s.midY)
                        .animation(.linear(duration: 0.09), value: s)
                }
            }
        }
    }
}

/// Other people's pointers.
struct PeerCursors: View {
    let peers: [Peer]
    let camera: Camera

    var body: some View {
        ForEach(peers.filter { $0.cursor != nil }) { p in
            let at = camera.toScreen(p.cursor!)
            ZStack(alignment: .topLeading) {
                CursorArrow()
                    .fill(p.person.color)
                    .overlay(CursorArrow().stroke(.white, style: StrokeStyle(lineWidth: 1.6, lineJoin: .round)))
                    .frame(width: 18, height: 20)
                    .shadow(color: .black.opacity(0.25), radius: 1.5, y: 1)
                Text(p.person.firstName)
                    .font(.system(size: 11.5, weight: .semibold))
                    .foregroundStyle(.white)
                    .padding(.horizontal, 8)
                    .padding(.vertical, 3)
                    .background(RoundedRectangle(cornerRadius: 6).fill(p.person.color).shadow(color: .black.opacity(0.18), radius: 3, y: 2))
                    .fixedSize()
                    .offset(x: 14, y: 18)
            }
            .frame(width: 18, height: 20, alignment: .topLeading)
            .position(x: at.x + 9, y: at.y + 10)
            .animation(.linear(duration: 0.08), value: at)
            .transition(.scale(scale: 0.6, anchor: .topLeading).combined(with: .opacity))
        }
    }
}

struct CursorArrow: Shape {
    func path(in rect: CGRect) -> Path {
        let sx = rect.width / 18, sy = rect.height / 20
        return Path { p in
            p.move(to: CGPoint(x: 1.5 * sx, y: 1.5 * sy))
            p.addLine(to: CGPoint(x: 16 * sx, y: 9.2 * sy))
            p.addLine(to: CGPoint(x: 9.4 * sx, y: 10.9 * sy))
            p.addLine(to: CGPoint(x: 6.6 * sx, y: 17.8 * sy))
            p.closeSubpath()
        }
    }
}

/// The text editor over the node being edited: an AppKit text view, so typing, Escape and
/// ⌘Return behave as in any Mac text field.
struct InlineEditor: View {
    let model: BoardModel
    let proposed: [String: CGRect]

    var body: some View {
        if let id = model.editingId, let node = model.node(id), let world = model.displayRect(id, proposed: proposed) {
            let z = model.camera.zoom
            let r = model.camera.toScreen(world)
            let frame: CGRect = switch node.kind {
            case .frame: CGRect(x: r.minX + 18 * z, y: r.minY - 27 * z, width: max(220, r.width - 18 * z), height: 20 * z)
            case .card: CGRect(x: r.minX + 5 * z, y: r.minY, width: r.width - 5 * z, height: r.height)
            case .sticky: CGRect(x: r.minX, y: r.minY, width: r.width, height: r.height - 40 * z)
            }
            InlineTextView(model: model, kind: node.kind, zoom: z)
                .frame(width: frame.width, height: frame.height)
                .offset(x: frame.minX, y: frame.minY)
                .id(id)
        }
    }
}

struct InlineTextView: NSViewRepresentable {
    let model: BoardModel
    let kind: NodeKind
    let zoom: Double

    func makeCoordinator() -> Coordinator { Coordinator(model: model, single: kind == .frame) }

    func makeNSView(context: Context) -> NSTextView {
        let tv = NSTextView()
        tv.delegate = context.coordinator
        tv.isRichText = false
        tv.drawsBackground = false
        tv.allowsUndo = true
        tv.isAutomaticQuoteSubstitutionEnabled = false
        tv.textContainer?.lineFragmentPadding = 0
        tv.string = model.draft
        style(tv)
        DispatchQueue.main.async {
            tv.window?.makeFirstResponder(tv)
            tv.selectAll(nil)
        }
        return tv
    }

    func updateNSView(_ tv: NSTextView, context: Context) { style(tv) }

    private func style(_ tv: NSTextView) {
        let z = zoom
        let font: NSFont = switch kind {
        case .frame: .systemFont(ofSize: 14 * z, weight: .semibold)
        case .card: .systemFont(ofSize: 15 * z, weight: .semibold)
        case .sticky: .systemFont(ofSize: 17 * z, weight: .medium)
        }
        let color: NSColor = kind == .sticky ? NSColor(Color.stickyInk) : .labelColor
        let para = NSMutableParagraphStyle()
        para.lineSpacing = kind == .frame ? 0 : 3 * z
        tv.typingAttributes = [.font: font, .foregroundColor: color, .paragraphStyle: para]
        tv.textStorage?.setAttributes(tv.typingAttributes, range: NSRange(location: 0, length: tv.string.utf16.count))
        tv.insertionPointColor = color
        tv.textContainerInset = switch kind {
        case .frame: .zero
        case .card: NSSize(width: 18 * z, height: 16 * z)
        case .sticky: NSSize(width: 16 * z, height: 16 * z)
        }
    }

    final class Coordinator: NSObject, NSTextViewDelegate {
        let model: BoardModel
        let single: Bool

        init(model: BoardModel, single: Bool) {
            self.model = model
            self.single = single
        }

        func textDidChange(_ note: Notification) {
            guard let tv = note.object as? NSTextView else { return }
            MainActor.assumeIsolated { model.draft = tv.string }
        }

        func textDidEndEditing(_ note: Notification) {
            MainActor.assumeIsolated { model.endEditing() }
        }

        func textView(_ tv: NSTextView, doCommandBy selector: Selector) -> Bool {
            let command = NSApp.currentEvent?.modifierFlags.contains(.command) == true
            if selector == #selector(NSResponder.cancelOperation(_:))
                || (selector == #selector(NSResponder.insertNewline(_:)) && (single || command)) {
                MainActor.assumeIsolated {
                    model.endEditing()
                    // Back to the board, so its keyboard shortcuts work again.
                    tv.window?.makeFirstResponder(tv.window?.contentView?.descendant(CanvasInputView.self))
                }
                return true
            }
            return false
        }
    }
}
