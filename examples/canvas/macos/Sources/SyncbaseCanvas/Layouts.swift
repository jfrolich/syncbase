import Foundation

/// What the scripted layout assistant can propose (`layouts.ts`). Deterministic: the same board
/// gives the same proposal as the web app.
enum LayoutKind: String, CaseIterable, Identifiable {
    case cluster, grid, flow
    var id: String { rawValue }

    var label: String {
        switch self {
        case .cluster: "Cluster by Color"
        case .grid: "Tidy into Grid"
        case .flow: "Arrange into Flow"
        }
    }

    var verb: String {
        switch self {
        case .cluster: "Clustered by color"
        case .grid: "Tidied into a grid"
        case .flow: "Arranged along connectors"
        }
    }

    var symbol: String {
        switch self {
        case .cluster: "paintpalette"
        case .grid: "square.grid.2x2"
        case .flow: "flowchart"
        }
    }
}

struct LayoutBox {
    let id: String
    let kind: NodeKind
    let x, y, width, height: Double
    let color: NodeColor
}

/// Changed geometry fields of one node.
typealias Geometry = [String: Double]

private let gap = 32.0
private let framePad = 40.0
private let frameHeader = 72.0

private func containerOf(_ n: LayoutBox, _ frames: [LayoutBox]) -> LayoutBox? {
    let cx = n.x + n.width / 2, cy = n.y + n.height / 2
    return frames
        .filter { cx > $0.x && cx < $0.x + $0.width && cy > $0.y && cy < $0.y + $0.height }
        .min { $0.width * $0.height < $1.width * $1.height }
}

/// JS `Math.round`: halves round up.
private func jsRound(_ v: Double) -> Double { (v + 0.5).rounded(.down) }

private func readingOrder(_ a: LayoutBox, _ b: LayoutBox) -> Bool {
    let ra = jsRound(a.y / 120), rb = jsRound(b.y / 120)
    if ra != rb { return ra < rb }
    if a.x != b.x { return a.x < b.x }
    return a.id < b.id
}

private func flowLayers(_ nodes: [LayoutBox], _ edges: [(from: String, to: String)]) -> [String: Int] {
    var layer = Dictionary(uniqueKeysWithValues: nodes.map { ($0.id, 0) })
    for _ in nodes {
        var changed = false
        for e in edges {
            guard let from = layer[e.from], let to = layer[e.to], to <= from else { continue }
            layer[e.to] = from + 1
            changed = true
        }
        if !changed { break }
    }
    return layer
}

/// Proposed geometry for the board's stickies and cards (or only `scope`): each frame's nodes
/// are laid out inside it (it grows to fit), loose nodes from where they are. Only changed
/// values are returned.
func proposeLayout(_ kind: LayoutKind, boxes: [LayoutBox], edges: [(from: String, to: String)], scope: Set<String>?) -> [String: Geometry] {
    let frames = boxes.filter { $0.kind == .frame }
    let movable = boxes.filter { $0.kind != .frame && (scope == nil || scope!.isEmpty || scope!.contains($0.id)) }
    let layers = kind == .flow ? flowLayers(boxes, edges) : [:]
    var groupOrder: [String?] = []
    var groups: [String?: [LayoutBox]] = [:]
    for n in movable {
        let f = containerOf(n, frames)?.id
        if groups[f] == nil { groupOrder.append(f) }
        groups[f, default: []].append(n)
    }

    var out: [String: Geometry] = [:]
    func propose(_ b: LayoutBox, _ g: Geometry) {
        var changed: Geometry = [:]
        let current = ["x": b.x, "y": b.y, "width": b.width, "height": b.height]
        for k in ["x", "y", "width", "height"] {
            if let v = g[k], jsRound(v) != current[k] { changed[k] = jsRound(v) }
        }
        if !changed.isEmpty { out[b.id] = changed }
    }

    guard !boxes.isEmpty else { return out }
    let boardWidth = max(640, boxes.map { $0.x + $0.width }.max()! - boxes.map(\.x).min()!)
    var frameBottoms: [(x: Double, right: Double, bottom: Double)] = []

    func growFrame(_ frame: LayoutBox, right: Double, bottom: Double) {
        let width = max(frame.width, right - frame.x + framePad)
        let height = max(frame.height, bottom - frame.y + framePad)
        propose(frame, ["width": width, "height": height])
        frameBottoms.append((frame.x, frame.x + width, frame.y + height))
    }

    // Frames first: loose nodes then start below any frame that grew into them.
    let ordered = groupOrder.filter { $0 != nil } + groupOrder.filter { $0 == nil }
    for frameId in ordered {
        let nodes = groups[frameId]!
        let frame = frameId.flatMap { id in frames.first { $0.id == id } }
        let ox = frame.map { $0.x + framePad } ?? nodes.map(\.x).min()!
        var oy = frame.map { $0.y + frameHeader } ?? nodes.map(\.y).min()!
        if frame == nil {
            let right = nodes.map { $0.x + $0.width }.max()!
            for f in frameBottoms where f.x < right && f.right > ox && f.bottom + 48 > oy && f.bottom < oy + 400 {
                oy = f.bottom + 80
            }
        }

        if kind == .flow {
            var cols: [Int: [LayoutBox]] = [:]
            for n in nodes.sorted(by: readingOrder) { cols[layers[n.id] ?? 0, default: []].append(n) }
            let columns = cols.keys.sorted().map { cols[$0]! }
            if columns.count > 1 {
                var x = ox, right = ox, bottom = oy
                for col in columns {
                    let w = col.map(\.width).max()!
                    var y = oy
                    for n in col {
                        propose(n, ["x": x + (w - n.width) / 2, "y": y])
                        y += n.height + gap
                    }
                    bottom = max(bottom, y - gap)
                    right = x + w
                    x += w + gap * 2
                }
                if let frame { growFrame(frame, right: right, bottom: bottom) }
                continue
            }
        }

        // Blocks packed into rows: one per color when clustering (two nodes wide), else one per node.
        let sorted = nodes.sorted(by: readingOrder)
        let blocks: [[LayoutBox]] = kind == .cluster
            ? NodeColor.allCases.map { c in sorted.filter { $0.color == c } }.filter { !$0.isEmpty }
            : sorted.map { [$0] }
        let blockGap = kind == .cluster ? gap + 16 : gap
        let maxWidth = frame.map { $0.width - framePad * 2 } ?? boardWidth
        var x = ox, y = oy, rowHeight = 0.0, right = ox
        for b in blocks {
            let cols = min(b.count, 2)
            let cell = b.map(\.width).max()!
            let rows = stride(from: 0, to: b.count, by: cols).map { Array(b[$0..<min($0 + cols, b.count)]) }
            let width = Double(cols) * cell + Double(cols - 1) * gap
            let height = rows.reduce(0) { $0 + $1.map(\.height).max()! } + Double(rows.count - 1) * gap
            if x > ox && x + width > ox + maxWidth {
                x = ox
                y += rowHeight + blockGap
                rowHeight = 0
            }
            var by = y
            for r in rows {
                for (i, n) in r.enumerated() { propose(n, ["x": x + Double(i) * (cell + gap), "y": by]) }
                by += r.map(\.height).max()! + gap
            }
            right = max(right, x + width)
            rowHeight = max(rowHeight, height)
            x += width + blockGap
        }
        if let frame { growFrame(frame, right: right, bottom: y + rowHeight) }
    }
    return out
}
