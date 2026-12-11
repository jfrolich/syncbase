import AppKit
import QuartzCore
import SwiftUI
import Syncbase

/// A curve from one node's edge to another's, leaving and entering along the dominant axis
/// (`connectorPath` in `nodes.tsx`), in world coordinates.
struct ConnectorPath {
    let p0, c1, c2, p3: CGPoint
    let head: [CGPoint]
    let mid: CGPoint

    init(_ a: CGRect, _ b: CGRect, headLength: Double = 10) {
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
        let back = CGPoint(x: tip.x - cos(ang) * headLength, y: tip.y - sin(ang) * headLength)
        let half = headLength * 0.55
        let n = CGPoint(x: cos(ang + .pi / 2) * half, y: sin(ang + .pi / 2) * half)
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
}

/// The board, drawn with Core Animation (`BoardCanvasView`).
struct CanvasView: NSViewRepresentable {
    let model: BoardModel

    func makeNSView(context: Context) -> BoardCanvasView { BoardCanvasView(model: model) }
    func updateNSView(_ view: BoardCanvasView, context: Context) {}
}

/// Draws the board with layers and takes its input.
///
/// Nodes, connectors and frames live in one world layer whose transform is the camera, so a pan
/// or zoom changes one matrix. A display link steps the camera, momentum, node springs and
/// remote cursors, and redraws when the model changes (tracked with Observation). Each node's
/// selection ring is a sublayer of the node, so it can never lag behind it.
final class BoardCanvasView: NSView {
    let model: BoardModel

    private let host = LayerHost()
    let background = BackgroundLayer()
    private let world = CALayer()
    private let frameGroup = CALayer()
    private let ghostGroup = CALayer()
    private let connectorGroup = CALayer()
    private let nodeGroup = CALayer()
    private let labelGroup = CALayer()
    private let overlay = CALayer()
    private let ghostOutlines = CAShapeLayer()
    private let ghostTrails = CAShapeLayer()
    private let marqueeLayer = CAShapeLayer()
    private let rubberBand = CAShapeLayer()
    private var handleLayers: [CALayer] = []

    private(set) var nodeLayers: [String: NodeLayer] = [:]
    private var connectorLayers: [String: ConnectorLayer] = [:]
    private var cursorLayers: [String: PeerCursorLayer] = [:]
    private var haloLayers: [String: (ring: CAShapeLayer, tag: DrawnLayer)] = [:]

    // What the last sync read from the model.
    private var targets: [String: CGRect] = [:]
    private(set) var springs: [String: RectSpring] = [:]
    private var exact: Set<String> = []
    private var holdUntil: [String: CFTimeInterval] = [:]
    private var connectors: [CanvasConnector] = []
    private var peers: [Peer] = []
    private var selection: [String] = []
    private var selectedConnector: String?
    private var editingId: String?
    private var proposedIds: Set<String> = []
    private var previewingProposal = false
    private var ghosts: [(from: CGRect, to: CGRect)] = []
    private var ghostsLive = false
    private var ghostsDirty = true
    private var marquee: CGRect?
    private var rubber: (from: String, to: CGPoint)?
    private var showHandles = false
    private var style = "dots"
    private var loaded = false

    // The loop.
    private var link: CADisplayLink?
    private var dirty = true
    private var cameraWatched = false
    private var lastTime: CFTimeInterval = 0
    private var lastActive: CFTimeInterval = 0
    private var woken = false
    private var appliedCamera: Camera?
    private var rasterZoom = 0.0
    private var lastZoomChange: CFTimeInterval = 0
    private var cameraSpring: (x: Spring, y: Spring, z: Spring)?
    var panVelocity: CGVector?
    var zoomVelocity: (rate: Double, at: CGPoint)?
    var hover: BoardModel.Hit = .none { didSet { if hover != oldValue { applyRings() } } }
    var editor: CanvasTextView?
    private var escapeMonitor: Any?
    var panSamples: [(t: TimeInterval, p: CGPoint)] = []
    var zoomSamples: [(t: TimeInterval, z: Double)] = []

    init(model: BoardModel) {
        self.model = model
        super.init(frame: .zero)
        wantsLayer = true
        layerContentsRedrawPolicy = .never
        host.frame = bounds
        host.autoresizingMask = [.width, .height]
        addSubview(host)
        let root = host.layer!
        root.addSublayer(background)
        root.addSublayer(world)
        root.addSublayer(overlay)
        // The camera transform (`sublayerTransform`) applies about the anchor point: keep it at the origin.
        world.anchorPoint = .zero
        for g in [frameGroup, ghostGroup, connectorGroup, labelGroup, nodeGroup] { world.addSublayer(g) }
        ghostGroup.addSublayer(ghostTrails)
        ghostGroup.addSublayer(ghostOutlines)
        ghostGroup.opacity = 0
        for s in [ghostOutlines, ghostTrails, marqueeLayer, rubberBand] {
            s.actions = ["path": NSNull(), "lineWidth": NSNull(), "lineDashPattern": NSNull(), "strokeColor": NSNull(), "fillColor": NSNull(), "hidden": NSNull()]
        }
        ghostTrails.fillColor = nil
        rubberBand.fillColor = nil
        rubberBand.lineWidth = 2
        rubberBand.lineCap = .round
        rubberBand.lineDashPattern = [6, 5]
        marqueeLayer.lineWidth = 1
        overlay.addSublayer(marqueeLayer)
        overlay.addSublayer(rubberBand)
        for _ in 0..<4 {
            let h = CALayer()
            h.actions = ["position": NSNull(), "bounds": NSNull(), "hidden": NSNull()]
            h.bounds = CGRect(x: 0, y: 0, width: 9, height: 9)
            h.cornerRadius = 2
            h.borderWidth = 1.5
            h.shadowColor = NSColor.black.cgColor
            h.shadowOpacity = 0.2
            h.shadowRadius = 1.5
            h.shadowOffset = CGSize(width: 0, height: 1)
            h.isHidden = true
            overlay.addSublayer(h)
            handleLayers.append(h)
        }
        for l in [root, world, overlay, frameGroup, ghostGroup, connectorGroup, nodeGroup, labelGroup] {
            l.actions = ["sublayerTransform": NSNull(), "bounds": NSNull(), "position": NSNull(), "sublayers": NSNull()]
        }
        applyAppearance()
    }

    required init?(coder: NSCoder) { fatalError() }

    override var isFlipped: Bool { true }
    override var acceptsFirstResponder: Bool { true }
    override func acceptsFirstMouse(for event: NSEvent?) -> Bool { true }

    override func viewDidMoveToWindow() {
        super.viewDidMoveToWindow()
        link?.invalidate()
        link = nil
        if let escapeMonitor { NSEvent.removeMonitor(escapeMonitor) }
        escapeMonitor = nil
        guard window != nil else { return }
        // SwiftUI's hosting view takes Escape as a key equivalent before it reaches a key view,
        // so catch it here while the board or its text editor has the focus.
        escapeMonitor = NSEvent.addLocalMonitorForEvents(matching: .keyDown) { [weak self] event in
            guard let self, event.keyCode == 53, event.window === self.window,
                  let responder = self.window?.firstResponder as? NSView,
                  responder === self || responder.isDescendant(of: self) else { return event }
            if let editor = self.editor, responder === editor {
                editor.commitIfEditing()
            } else {
                self.keyDown(with: event)
            }
            return nil
        }
        let l = displayLink(target: self, selector: #selector(step(_:)))
        l.preferredFrameRateRange = CAFrameRateRange(minimum: 60, maximum: 120, preferred: 120)
        l.add(to: .main, forMode: .common)
        link = l
        applyAppearance()
        DispatchQueue.main.async { [weak self] in
            guard let self, self.editor == nil else { return }
            self.window?.makeFirstResponder(self)
        }
    }

    override func layout() {
        super.layout()
        CATransaction.begin()
        CATransaction.setDisableActions(true)
        for l in [background, world, overlay] { l.frame = host.bounds }
        CATransaction.commit()
        if model.viewport != bounds.size, bounds.width > 0 { model.setViewport(bounds.size) }
        appliedCamera = nil
        markDirty()
    }

    override func viewDidChangeEffectiveAppearance() {
        super.viewDidChangeEffectiveAppearance()
        applyAppearance()
    }

    override func viewDidChangeBackingProperties() {
        super.viewDidChangeBackingProperties()
        rasterZoom = 0
        markDirty()
    }

    private var backingScale: Double { Double(window?.backingScaleFactor ?? 2) }

    private func applyAppearance() {
        let a = effectiveAppearance
        a.performAsCurrentDrawingAppearance {
            host.layer?.backgroundColor = Color.canvasBackground.cg
            background.applyColors()
            ghostOutlines.strokeColor = Color.inkFaint.cg
            ghostOutlines.fillColor = Color.primary.opacity(0.035).cg
            ghostTrails.strokeColor = Color.canvasAccent.opacity(0.5).cg
            marqueeLayer.fillColor = Color.accentSoft.cg
            marqueeLayer.strokeColor = Color.canvasAccent.cg
            rubberBand.strokeColor = Color.canvasAccent.cg
            for h in handleLayers {
                h.backgroundColor = NSColor.white.cgColor
                h.borderColor = Color.canvasAccent.cg
            }
        }
        for l in nodeLayers.values { l.setAppearance(a) }
        for c in connectorLayers.values { c.setAppearance(a) }
        for h in haloLayers.values { h.tag.appearance = a }
        ghostsDirty = true
        applyGhostStyle()
        markDirty()
    }

    // MARK: Loop

    func markDirty() {
        dirty = true
        wake()
    }

    /// Keep the display link running (input, or an animation started outside `step`).
    func wake() {
        woken = true
        link?.isPaused = false
    }

    @objc private func step(_ link: CADisplayLink) {
        let now = link.timestamp
        let dt = lastTime == 0 ? 1.0 / 60 : min(1.0 / 20, max(1.0 / 240, now - lastTime))
        lastTime = now
        CATransaction.begin()
        CATransaction.setDisableActions(true)
        if dirty {
            dirty = false
            withObservationTracking { sync(now) } onChange: { [weak self] in
                Task { @MainActor in self?.markDirty() }
            }
        }
        if !cameraWatched {
            // The camera is applied every frame; a change only needs to wake the loop.
            cameraWatched = true
            withObservationTracking { _ = (model.camera, model.cameraTarget) } onChange: { [weak self] in
                Task { @MainActor in
                    self?.cameraWatched = false
                    self?.wake()
                }
            }
        }
        var active = stepCamera(dt)
        active = stepMomentum(dt) || active
        let (moved, springing) = stepNodes(now, dt)
        active = springing || active
        active = stepCursors(dt) || active
        layoutFrame(moved: moved, now: now)
        CATransaction.commit()
        active = rasterize(now) || active
        // Idle for a moment before pausing: a resumed link misses a vsync, which would halve
        // the frame rate of a pan driven by input events.
        if active || dirty || woken { lastActive = now }
        woken = false
        if now - lastActive > 0.5 {
            link.isPaused = true
            lastTime = 0
        }
    }

    /// Read everything drawn from the model (inside observation tracking) and update layers.
    private func sync(_ now: CFTimeInterval) {
        let m = model
        guard m.ready else { return }
        let me = m.me.handle
        let proposed = m.proposed
        let ordered = m.ordered
        let appearance = effectiveAppearance
        selection = m.selection
        selectedConnector = m.selectedConnector
        let selected = Set(selection)
        editingId = m.editingId
        style = m.background
        marquee = m.marquee
        rubber = m.connectFrom.flatMap { f in m.pointerWorld.map { (f, $0) } }
        let dragging = m.dragging
        showHandles = selection.count == 1 && editingId == nil && !m.locked && !dragging
        let zoom = appliedCamera?.zoom ?? 1
        let raster = backingScale * zoom

        var changed: [String] = []
        var seen = Set<String>()
        var frameZ = 0.0, nodeZ = 0.0
        for n in ordered {
            guard let r = m.displayRect(n.id, proposed: proposed) else { continue }
            seen.insert(n.id)
            let look = NodeLook(node: n, me: me, editing: editingId == n.id)
            var layer = nodeLayers[n.id]
            if let l = layer, (l.kind == .frame) != (n.kind == .frame) {
                l.removeFromSuperlayer()
                layer = nil
            }
            if layer == nil {
                let l = NodeLayer(look: look, appearance: appearance)
                l.setZoom(zoom)
                l.setRect(r)
                l.setRasterScale(raster)
                (n.kind == .frame ? frameGroup : nodeGroup).addSublayer(l)
                nodeLayers[n.id] = l
                springs[n.id] = RectSpring(r)
                targets[n.id] = r
                if loaded { l.popIn() }
                layer = l
            }
            let l = layer!
            l.update(look)
            if n.kind == .frame { l.zPosition = frameZ; frameZ += 1 } else { l.zPosition = nodeZ; nodeZ += 1 }
            l.setLifted(dragging && selected.contains(n.id))
            let mine = m.preview[n.id] != nil
            if mine { exact.insert(n.id) } else { exact.remove(n.id) }
            if targets[n.id] != r {
                targets[n.id] = r
                if !mine { changed.append(n.id) }
            }
        }
        for (id, l) in nodeLayers where !seen.contains(id) {
            nodeLayers[id] = nil
            springs[id] = nil
            targets[id] = nil
            l.popOut { l.removeFromSuperlayer() }
        }
        // Many nodes moving at once (a proposal, a discard) ripple left to right.
        if changed.count >= 3 {
            let order = changed.sorted { (targets[$0]?.minX ?? 0) + (targets[$0]?.minY ?? 0) * 0.3 < (targets[$1]?.minX ?? 0) + (targets[$1]?.minY ?? 0) * 0.3 }
            let gap = min(0.018, 0.24 / Double(order.count))
            for (i, id) in order.enumerated() { holdUntil[id] = now + Double(i) * gap }
        }

        // Proposal overlay.
        let p = m.proposal
        let ready = p?.status == .ready
        previewingProposal = ready && !m.showLive
        proposedIds = ready ? Set(proposed.keys) : []
        let nextGhosts: [(from: CGRect, to: CGRect)] = ready ? proposed.compactMap { id, to in m.liveRect(id).map { (from: $0, to: to) } } : []
        if nextGhosts.map(\.from) != ghosts.map(\.from) || nextGhosts.map(\.to) != ghosts.map(\.to) || ghostsLive != m.showLive {
            ghosts = nextGhosts
            ghostsLive = m.showLive
            ghostsDirty = true
        }
        ghostGroup.fade(to: ghosts.isEmpty ? 0 : 1, duration: 0.25)

        // Connectors.
        connectors = m.connectors
        var live = Set<String>()
        for c in connectors {
            live.insert(c.id)
            if let l = connectorLayers[c.id] {
                l.update(c)
            } else {
                let l = ConnectorLayer(c, appearance: appearance)
                connectorGroup.addSublayer(l.line)
                connectorGroup.addSublayer(l.head)
                labelGroup.addSublayer(l.label)
                l.label.setRasterScale(raster)
                connectorLayers[c.id] = l
                if loaded { l.drawIn() }
            }
        }
        for (id, l) in connectorLayers where !live.contains(id) {
            l.remove()
            connectorLayers[id] = nil
        }

        // People.
        peers = m.peers
        m.refreshRoster(peers)
        var here = Set<String>()
        for peer in peers {
            guard let at = peer.cursor else { continue }
            here.insert(peer.id)
            if let c = cursorLayers[peer.id] {
                c.person = peer.person
                c.target = at
                if c.gone {
                    c.gone = false
                    c.x = Spring(at.x)
                    c.y = Spring(at.y)
                    c.fade(to: 1, duration: 0.15)
                }
            } else {
                let c = PeerCursorLayer(person: peer.person, at: at, scale: backingScale)
                overlay.addSublayer(c)
                cursorLayers[peer.id] = c
                c.spring("transform.scale", to: 1, from: 0.5, damping: 16, stiffness: 300)
                c.fade(to: 1, duration: 0.15)
            }
        }
        for (id, c) in cursorLayers where !here.contains(id) && !c.gone {
            c.gone = true
            c.fade(to: 0, duration: 0.2)
        }
        for (id, c) in cursorLayers where c.gone && !peers.contains(where: { $0.id == id }) {
            c.removeFromSuperlayer()
            cursorLayers[id] = nil
        }

        applyRings()
        syncEditor()
        if !ordered.isEmpty { loaded = true }
    }

    func applyRings() {
        let selected = Set(selection)
        let tool = model.tool
        let hovered: String? = switch hover {
        case let .node(id), let .vote(id): tool == .select || tool == .connect ? id : nil
        default: nil
        }
        let votable: String? = if case let .vote(id) = hover, tool == .select { id } else { nil }
        for (id, l) in nodeLayers {
            let ring: NodeLayer.Ring = if selected.contains(id) { .selected }
                else if previewingProposal && proposedIds.contains(id) { .proposal }
                else if hovered == id && !model.locked { .hover }
                else { .none }
            l.setRing(ring)
            l.voteHover = votable == id
        }
    }

    // MARK: Stepping

    private func stepCamera(_ dt: Double) -> Bool {
        guard let target = model.cameraTarget else {
            cameraSpring = nil
            return false
        }
        let c = CGPoint(x: model.viewport.width / 2, y: model.viewport.height / 2)
        let goal = target.toWorld(c)
        if cameraSpring == nil {
            let from = model.camera.toWorld(c)
            cameraSpring = (Spring(from.x), Spring(from.y), Spring(log(model.camera.zoom)))
        }
        var s = cameraSpring!
        s.x.step(to: goal.x, dt: dt, omega: 15, zeta: 1)
        s.y.step(to: goal.y, dt: dt, omega: 15, zeta: 1)
        s.z.step(to: log(target.zoom), dt: dt, omega: 15, zeta: 1)
        let tol = 0.2 / target.zoom
        if s.x.settled(at: goal.x, tolerance: tol), s.y.settled(at: goal.y, tolerance: tol), s.z.settled(at: log(target.zoom), tolerance: 0.0005) {
            cameraSpring = nil
            model.camera = target
            model.cameraTarget = nil
            return false
        }
        cameraSpring = s
        let z = exp(s.z.value)
        model.camera = Camera(x: c.x - s.x.value * z, y: c.y - s.y.value * z, zoom: z)
        return true
    }

    /// Pan momentum after a hand-tool drag, zoom momentum after a pinch (trackpad scrolls
    /// carry the system's own momentum).
    private func stepMomentum(_ dt: Double) -> Bool {
        var active = false
        if let v = panVelocity {
            model.pan(dx: v.dx * dt, dy: v.dy * dt)
            let k = pow(0.9975, dt * 1000)
            let next = CGVector(dx: v.dx * k, dy: v.dy * k)
            panVelocity = hypot(next.dx, next.dy) < 12 ? nil : next
            active = true
        }
        if let z = zoomVelocity {
            model.zoom(by: exp(z.rate * dt), at: z.at)
            let rate = z.rate * pow(0.993, dt * 1000)
            let zoom = model.camera.zoom
            let pinned = zoom <= BoardModel.zoomRange.lowerBound || zoom >= BoardModel.zoomRange.upperBound
            zoomVelocity = abs(rate) < 0.04 || pinned ? nil : (rate, z.at)
            active = true
        }
        return active
    }

    private func stepNodes(_ now: CFTimeInterval, _ dt: Double) -> (Set<String>, Bool) {
        var moved = Set<String>()
        var active = false
        for (id, target) in targets {
            var s = springs[id] ?? RectSpring(target)
            if exact.contains(id) {
                if s.rect != target {
                    springs[id] = RectSpring(target)
                    moved.insert(id)
                }
                continue
            }
            if s.rect == target, s.x.velocity == 0, s.y.velocity == 0, s.w.velocity == 0, s.h.velocity == 0 { continue }
            if let hold = holdUntil[id] {
                if now < hold { active = true; continue }
                holdUntil[id] = nil
            }
            if s.step(to: target, dt: dt) { active = true }
            springs[id] = s
            moved.insert(id)
        }
        for id in moved { nodeLayers[id]?.setRect(springs[id]!.rect) }
        return (moved, active)
    }

    private func stepCursors(_ dt: Double) -> Bool {
        var active = false
        for c in cursorLayers.values where c.step(dt) { active = true }
        return active
    }

    /// Re-rasterize text once the zoom settles, so it is sharp at every zoom.
    private func rasterize(_ now: CFTimeInterval) -> Bool {
        guard let z = appliedCamera?.zoom, abs(log(z / max(rasterZoom, 0.0001))) > 0.01 else { return false }
        guard now - lastZoomChange > 0.12 else { return true }
        rasterZoom = z
        let s = backingScale * z
        CATransaction.begin()
        CATransaction.setDisableActions(true)
        for l in nodeLayers.values { l.setRasterScale(s) }
        for c in connectorLayers.values { c.label.setRasterScale(s) }
        CATransaction.commit()
        return false
    }

    // MARK: Layout

    private func rect(_ id: String) -> CGRect? { springs[id]?.rect }

    private func layoutFrame(moved: Set<String>, now: CFTimeInterval) {
        let cam = model.camera
        let zoomChanged = cam.zoom != appliedCamera?.zoom
        if cam != appliedCamera {
            world.sublayerTransform = CATransform3DMakeAffineTransform(CGAffineTransform(a: cam.zoom, b: 0, c: 0, d: cam.zoom, tx: cam.x, ty: cam.y))
            background.layout(camera: cam, style: style)
            if zoomChanged {
                for l in nodeLayers.values { l.setZoom(cam.zoom) }
                lastZoomChange = now
                ghostsDirty = true
            }
            appliedCamera = cam
        } else {
            background.layout(camera: cam, style: style)
        }

        for (_, c) in connectorLayers {
            guard let a = rect(c.connector.from), let b = rect(c.connector.to) else {
                c.line.isHidden = true
                c.head.isHidden = true
                c.label.isHidden = true
                continue
            }
            c.line.isHidden = false
            c.head.isHidden = false
            c.layout(from: a, to: b, zoom: cam.zoom, selected: c.connector.id == selectedConnector, hover: hover == .connector(c.connector.id))
        }

        if ghostsDirty {
            ghostsDirty = false
            applyGhostStyle()
            let outlines = CGMutablePath(), trails = CGMutablePath()
            for g in ghosts {
                let r = ghostsLive ? g.to : g.from
                outlines.addPath(CGPath(roundedRect: r, cornerWidth: 6 / cam.zoom, cornerHeight: 6 / cam.zoom, transform: nil))
                let a = CGPoint(x: g.from.midX, y: g.from.midY), b = CGPoint(x: g.to.midX, y: g.to.midY)
                if !ghostsLive, hypot(b.x - a.x, b.y - a.y) >= 160 {
                    trails.move(to: a)
                    trails.addLine(to: b)
                }
            }
            ghostOutlines.path = outlines
            ghostTrails.path = trails
        }

        layoutOverlay(cam)
        layoutEditor(cam)
    }

    private func applyGhostStyle() {
        let z = appliedCamera?.zoom ?? model.camera.zoom
        effectiveAppearance.performAsCurrentDrawingAppearance {
            ghostOutlines.strokeColor = (ghostsLive ? Color.canvasAccent : Color.inkFaint).cg
            ghostOutlines.fillColor = ghostsLive ? nil : Color.primary.opacity(0.035).cg
        }
        ghostOutlines.lineWidth = (ghostsLive ? 2 : 1.5) / z
        ghostOutlines.lineDashPattern = [NSNumber(value: 6 / z), NSNumber(value: 4 / z)]
        ghostTrails.lineWidth = 1.5 / z
        ghostTrails.lineDashPattern = [NSNumber(value: 4 / z), NSNumber(value: 5 / z)]
    }

    private func layoutOverlay(_ cam: Camera) {
        // Resize handles: screen-sized, on the drawn (not stored) rect.
        if showHandles, let r = rect(selection[0]) {
            let s = cam.toScreen(r)
            let pts = [CGPoint(x: s.minX, y: s.minY), CGPoint(x: s.maxX, y: s.minY), CGPoint(x: s.minX, y: s.maxY), CGPoint(x: s.maxX, y: s.maxY)]
            for (h, p) in zip(handleLayers, pts) {
                h.position = CGPoint(x: p.x.rounded(), y: p.y.rounded())
                if h.isHidden {
                    h.isHidden = false
                    h.spring("transform.scale", to: 1, from: 0.4, damping: 16, stiffness: 400)
                }
            }
        } else {
            for h in handleLayers { h.isHidden = true }
        }

        // Other people's selections.
        var live = Set<String>()
        for peer in peers where !peer.selection.isEmpty {
            let rects = peer.selection.compactMap(rect).map { cam.toScreen($0).insetBy(dx: -5, dy: -5) }
            guard let first = rects.first else { continue }
            live.insert(peer.id)
            let halo = haloLayers[peer.id] ?? makeHalo(peer)
            let path = CGMutablePath()
            for r in rects { path.addRoundedRect(in: r, cornerWidth: 7, cornerHeight: 7) }
            halo.ring.path = path
            halo.ring.strokeColor = NSColor(peer.person.color).cgColor
            halo.tag.backgroundColor = NSColor(peer.person.color).cgColor
            halo.tag.position = CGPoint(x: first.minX - 2 + halo.tag.bounds.width / 2, y: first.minY - 13)
        }
        for (id, h) in haloLayers where !live.contains(id) {
            haloLayers[id] = nil
            h.ring.removeFromSuperlayer()
            h.tag.removeFromSuperlayer()
        }

        for c in cursorLayers.values {
            let p = cam.toScreen(CGPoint(x: c.x.value, y: c.y.value))
            c.position = p
        }

        if let m = marquee {
            marqueeLayer.isHidden = false
            marqueeLayer.path = CGPath(rect: cam.toScreen(m).integral.insetBy(dx: 0.5, dy: 0.5), transform: nil)
        } else {
            marqueeLayer.isHidden = true
        }
        if let (from, to) = rubber, let r = rect(from) {
            rubberBand.isHidden = false
            let path = CGMutablePath()
            path.move(to: cam.toScreen(CGPoint(x: r.midX, y: r.midY)))
            path.addLine(to: cam.toScreen(to))
            rubberBand.path = path
        } else {
            rubberBand.isHidden = true
        }
    }

    private func makeHalo(_ peer: Peer) -> (ring: CAShapeLayer, tag: DrawnLayer) {
        let ring = CAShapeLayer()
        ring.fillColor = nil
        ring.lineWidth = 2
        ring.actions = ["path": NSNull(), "strokeColor": NSNull()]
        let tag = DrawnLayer()
        tag.appearance = effectiveAppearance
        tag.contentsScale = backingScale
        tag.cornerRadius = 5
        tag.actions = ["position": NSNull(), "bounds": NSNull(), "backgroundColor": NSNull()]
        let name = peer.person.firstName
        let w = (name as NSString).size(withAttributes: [.font: NSFont.systemFont(ofSize: 11, weight: .semibold)]).width
        tag.bounds = CGRect(x: 0, y: 0, width: (w + 14).rounded(.up), height: 18)
        tag.drawer = { _, size in
            let t = NSAttributedString(string: name, attributes: [.font: NSFont.systemFont(ofSize: 11, weight: .semibold), .foregroundColor: NSColor.white])
            t.draw(at: CGPoint(x: 7, y: (size.height - t.size().height) / 2))
        }
        tag.setNeedsDisplay()
        overlay.insertSublayer(ring, at: 0)
        overlay.insertSublayer(tag, above: ring)
        let h = (ring, tag)
        haloLayers[peer.id] = h
        for l in [ring, tag] as [CALayer] { l.fade(to: 1, duration: 0.15) }
        return h
    }
}

/// The view whose layer holds the board's layers, under the inline editor; input goes to its
/// superview.
private final class LayerHost: NSView {
    override init(frame: NSRect) {
        super.init(frame: frame)
        let root = CALayer()
        root.isGeometryFlipped = true
        layer = root
        wantsLayer = true
    }

    required init?(coder: NSCoder) { fatalError() }
    override var isFlipped: Bool { true }
    override func hitTest(_ point: NSPoint) -> NSView? { nil }
}
