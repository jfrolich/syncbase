import AppKit
import QuartzCore
import SwiftUI

// MARK: - Motion

/// A damped spring toward a target, stepped by the display link.
struct Spring {
    var value: Double
    var velocity: Double = 0

    init(_ value: Double) { self.value = value }

    mutating func step(to target: Double, dt: Double, omega: Double, zeta: Double) {
        var left = dt
        while left > 0 {
            let h = min(left, 1.0 / 240)
            velocity += (-2 * zeta * omega * velocity - omega * omega * (value - target)) * h
            value += velocity * h
            left -= h
        }
    }

    func settled(at target: Double, tolerance: Double) -> Bool {
        abs(value - target) < tolerance && abs(velocity) < tolerance * 4
    }
}

/// A node's drawn rect gliding toward its stored one.
struct RectSpring {
    var x, y, w, h: Spring

    init(_ r: CGRect) {
        x = Spring(r.minX)
        y = Spring(r.minY)
        w = Spring(r.width)
        h = Spring(r.height)
    }

    var rect: CGRect { CGRect(x: x.value, y: y.value, width: w.value, height: h.value) }

    /// Returns whether it is still moving.
    mutating func step(to r: CGRect, dt: Double, omega: Double = 17, zeta: Double = 0.9) -> Bool {
        x.step(to: r.minX, dt: dt, omega: omega, zeta: zeta)
        y.step(to: r.minY, dt: dt, omega: omega, zeta: zeta)
        w.step(to: r.width, dt: dt, omega: omega, zeta: zeta)
        h.step(to: r.height, dt: dt, omega: omega, zeta: zeta)
        if x.settled(at: r.minX, tolerance: 0.05), y.settled(at: r.minY, tolerance: 0.05),
           w.settled(at: r.width, tolerance: 0.05), h.settled(at: r.height, tolerance: 0.05) {
            self = RectSpring(r)
            return false
        }
        return true
    }
}

extension CALayer {
    /// Shorthand for an explicit spring on one key path, from the presentation value.
    func spring(_ keyPath: String, to value: Any, from: Any? = nil, damping: Double = 18, stiffness: Double = 260, mass: Double = 1) {
        let a = CASpringAnimation(keyPath: keyPath)
        a.fromValue = from ?? presentation()?.value(forKeyPath: keyPath) ?? self.value(forKeyPath: keyPath)
        a.toValue = value
        a.damping = damping
        a.stiffness = stiffness
        a.mass = mass
        a.duration = a.settlingDuration
        setValue(value, forKeyPath: keyPath)
        add(a, forKey: keyPath)
    }

    func fade(to opacity: Float, duration: Double = 0.14) {
        guard self.opacity != opacity else { return }
        let a = CABasicAnimation(keyPath: "opacity")
        a.fromValue = presentation()?.opacity ?? self.opacity
        a.toValue = opacity
        a.duration = duration
        a.timingFunction = CAMediaTimingFunction(name: .easeOut)
        self.opacity = opacity
        add(a, forKey: "fade")
    }
}

// MARK: - Drawing

/// A layer that draws with a closure, in a top-left-origin context, in the canvas's appearance.
final class DrawnLayer: CALayer {
    var drawer: ((CGContext, CGSize) -> Void)?
    var appearance: NSAppearance?

    override init() {
        super.init()
        needsDisplayOnBoundsChange = true
        minificationFilter = .trilinear
        actions = ["contents": NSNull(), "bounds": NSNull(), "position": NSNull()]
    }

    override init(layer: Any) { super.init(layer: layer) }
    required init?(coder: NSCoder) { fatalError() }

    override func draw(in ctx: CGContext) {
        guard let drawer else { return }
        if !contentsAreFlipped() {
            ctx.translateBy(x: 0, y: bounds.height)
            ctx.scaleBy(x: 1, y: -1)
        }
        NSGraphicsContext.saveGraphicsState()
        NSGraphicsContext.current = NSGraphicsContext(cgContext: ctx, flipped: true)
        (appearance ?? NSAppearance(named: .aqua)!).performAsCurrentDrawingAppearance {
            drawer(ctx, bounds.size)
        }
        NSGraphicsContext.restoreGraphicsState()
    }

    /// Re-rasterize for the canvas zoom (pixels per world point), within a texture budget.
    func setRasterScale(_ scale: Double) {
        let maxSide = max(bounds.width, bounds.height, 1)
        let s = min(scale, 4096 / maxSide)
        if abs(contentsScale - s) > 0.01 {
            contentsScale = s
            setNeedsDisplay()
        }
    }
}

/// Text styles shared by the board's layers and the inline editor, so editing never shifts a glyph.
enum CanvasText {
    static func stickyFontSize(_ text: String) -> Double { text.count > 48 ? 15 : 17 }

    static func paragraph(lineHeight: Double, truncate: Bool = false) -> NSMutableParagraphStyle {
        let p = NSMutableParagraphStyle()
        p.minimumLineHeight = lineHeight
        p.maximumLineHeight = lineHeight
        p.lineBreakMode = truncate ? .byTruncatingTail : .byWordWrapping
        return p
    }

    static func sticky(_ size: Double, scale z: Double = 1) -> [NSAttributedString.Key: Any] {
        [.font: NSFont.systemFont(ofSize: size * z, weight: .medium),
         .foregroundColor: NSColor(Color.stickyInk),
         .kern: -0.01 * size * z,
         .paragraphStyle: paragraph(lineHeight: size * 1.32 * z)]
    }

    static func cardTitle(scale z: Double = 1) -> [NSAttributedString.Key: Any] {
        [.font: NSFont.systemFont(ofSize: 11.5 * z, weight: .semibold),
         .foregroundColor: NSColor(Color.inkMuted),
         .kern: 0.69 * z,
         .paragraphStyle: paragraph(lineHeight: 15 * z)]
    }

    static func cardBody(scale z: Double = 1) -> [NSAttributedString.Key: Any] {
        [.font: NSFont.systemFont(ofSize: 15 * z, weight: .semibold),
         .foregroundColor: NSColor(Color.ink),
         .kern: -0.15 * z,
         .paragraphStyle: paragraph(lineHeight: 15 * 1.38 * z)]
    }

    static func frameTitle(scale z: Double = 1) -> [NSAttributedString.Key: Any] {
        [.font: NSFont.systemFont(ofSize: 14 * z, weight: .semibold),
         .foregroundColor: NSColor(Color.inkSecondary),
         .kern: -0.07 * z,
         .paragraphStyle: paragraph(lineHeight: 18 * z, truncate: true)]
    }

    /// Where a node's text sits, in its own (world) coordinates.
    static func textRect(_ kind: NodeKind, size: CGSize) -> CGRect {
        switch kind {
        case .sticky: CGRect(x: 16, y: 16, width: size.width - 32, height: max(0, size.height - 32 - 32))
        case .card: CGRect(x: 23, y: 16, width: size.width - 41, height: max(0, size.height - 32))
        case .frame: CGRect(x: 18, y: -27, width: max(40, size.width - 18), height: 18)
        }
    }

    static func draw(_ s: NSAttributedString, in rect: CGRect) {
        s.draw(with: rect, options: [.usesLineFragmentOrigin, .truncatesLastVisibleLine])
    }
}

extension Color {
    /// This color as Core Animation needs it, in the current drawing appearance.
    var cg: CGColor { NSColor(self).cgColor }
}

private func roundedPath(_ r: CGRect, _ radius: Double) -> CGPath {
    CGPath(roundedRect: r, cornerWidth: min(radius, r.width / 2), cornerHeight: min(radius, r.height / 2), transform: nil)
}

// MARK: - Nodes

/// What a node layer shows besides its geometry.
struct NodeLook: Equatable {
    var node: CanvasNode
    var me: String
    var editing: Bool
}

/// A sticky, card or frame in world coordinates: the canvas transform scales it, and its
/// selection ring is a sublayer, so the ring moves (and tilts) exactly with it.
final class NodeLayer: CALayer {
    enum Ring: Equatable { case none, hover, selected, proposal }

    private let body = CALayer()
    private let content = DrawnLayer()
    private let label = DrawnLayer()
    private let ring = CAShapeLayer()
    let vote = DrawnLayer()
    private(set) var look: NodeLook
    private var zoom = 1.0
    private var ringState = Ring.none
    var voteHover = false { didSet { if voteHover != oldValue { vote.setNeedsDisplay() } } }
    private(set) var lifted = false

    init(look: NodeLook, appearance: NSAppearance) {
        self.look = look
        super.init()
        actions = ["position": NSNull(), "bounds": NSNull(), "zPosition": NSNull(), "shadowPath": NSNull()]
        body.actions = ["bounds": NSNull(), "position": NSNull(), "shadowPath": NSNull(), "backgroundColor": NSNull(), "borderColor": NSNull(), "borderWidth": NSNull()]
        ring.actions = ["path": NSNull(), "lineWidth": NSNull(), "strokeColor": NSNull(), "position": NSNull(), "bounds": NSNull()]
        ring.fillColor = nil
        ring.opacity = 0
        addSublayer(body)
        body.addSublayer(content)
        addSublayer(label)
        addSublayer(vote)
        addSublayer(ring)
        for l in [content, label, vote] {
            l.appearance = appearance
        }
        content.drawer = { [unowned self] _, size in drawContent(size) }
        label.drawer = { [unowned self] _, size in drawLabel(size) }
        vote.drawer = { [unowned self] _, size in drawVote(size) }
        configure()
    }

    override init(layer: Any) {
        look = (layer as! NodeLayer).look
        super.init(layer: layer)
    }

    required init?(coder: NSCoder) { fatalError() }

    var kind: NodeKind { look.node.kind }

    func setAppearance(_ a: NSAppearance) {
        for l in [content, label, vote] {
            l.appearance = a
            l.setNeedsDisplay()
        }
        a.performAsCurrentDrawingAppearance { applyColors() }
    }

    /// New row data: redraw only what changed.
    func update(_ next: NodeLook) {
        let old = look
        guard next != old else { return }
        look = next
        if next.node.kind != old.node.kind { configure(); return }
        if next.node.color != old.node.color { (content.appearance ?? NSAppearance.currentDrawing()).performAsCurrentDrawingAppearance { applyColors() } }
        if next.node.text != old.node.text || next.editing != old.editing || next.node.color != old.node.color || next.node.authorId != old.node.authorId {
            content.setNeedsDisplay()
            label.setNeedsDisplay()
        }
        if next.node.votes != old.node.votes || next.me != old.me {
            let before = old.node.votes.value, after = next.node.votes.value
            vote.setNeedsDisplay()
            layoutVote()
            if before != after { bumpVote(up: after > before) }
        }
    }

    private func configure() {
        let k = kind
        content.isHidden = k == .frame
        label.isHidden = k != .frame
        vote.isHidden = k != .sticky
        body.masksToBounds = false
        content.masksToBounds = true
        switch k {
        case .sticky:
            body.cornerRadius = 4
            content.cornerRadius = 4
            setShadow(lifted: false, animated: false)
        case .card:
            body.cornerRadius = 12
            content.cornerRadius = 12
            setShadow(lifted: false, animated: false)
        case .frame:
            body.cornerRadius = 14
            shadowOpacity = 0
            body.shadowOpacity = 0
        }
        body.cornerCurve = .continuous
        content.cornerCurve = .continuous
        (content.appearance ?? NSAppearance.currentDrawing()).performAsCurrentDrawingAppearance { applyColors() }
        content.setNeedsDisplay()
        label.setNeedsDisplay()
        vote.setNeedsDisplay()
    }

    private func applyColors() {
        let n = look.node
        switch n.kind {
        case .sticky: body.backgroundColor = n.color.stickyFill.cg
        case .card: body.backgroundColor = Color.raised.cg
        case .frame: body.backgroundColor = n.color.frameTint.cg
        }
        shadowColor = NSColor.black.cgColor
        body.shadowColor = NSColor.black.cgColor
        applyRing()
        applyFrameBorder()
    }

    /// World size; called every frame the node moves or resizes.
    func setRect(_ r: CGRect) {
        let size = r.size
        position = CGPoint(x: r.midX, y: r.midY)
        guard bounds.size != size else { return }
        bounds = CGRect(origin: .zero, size: size)
        body.frame = bounds
        content.frame = bounds
        label.frame = CGRect(x: 0, y: -31, width: max(size.width, 60), height: 24)
        let radius = body.cornerRadius
        shadowPath = roundedPath(bounds, radius)
        body.shadowPath = shadowPath
        layoutVote()
        layoutRing()
    }

    func setZoom(_ z: Double) {
        guard z != zoom else { return }
        zoom = z
        layoutRing()
        applyFrameBorder()
    }

    func setRasterScale(_ s: Double) {
        content.setRasterScale(s)
        label.setRasterScale(s)
        vote.setRasterScale(s)
    }

    // MARK: Lift

    func setLifted(_ on: Bool) {
        guard on != lifted, kind != .frame else { return }
        lifted = on
        var t = CATransform3DIdentity
        if on {
            t = CATransform3DRotate(t, -1.4 * .pi / 180, 0, 0, 1)
            t = CATransform3DScale(t, 1.03, 1.03, 1)
        }
        spring("transform", to: NSValue(caTransform3D: t), damping: 20, stiffness: 320)
        setShadow(lifted: on, animated: true)
    }

    private func setShadow(lifted: Bool, animated: Bool) {
        let card = kind == .card
        let values: [(CALayer, String, Any)] = [
            (self, "shadowOpacity", Float(lifted ? 0.34 : card ? 0.16 : 0.22)),
            (self, "shadowRadius", lifted ? 18.0 : card ? 12.0 : 9.0),
            (self, "shadowOffset", NSValue(size: CGSize(width: 0, height: lifted ? 16 : card ? 6 : 6))),
            (body, "shadowOpacity", Float(lifted ? 0.1 : 0.09)),
            (body, "shadowRadius", lifted ? 2.0 : 1.0),
            (body, "shadowOffset", NSValue(size: CGSize(width: 0, height: lifted ? 2 : 1))),
        ]
        for (layer, key, value) in values {
            if animated { layer.spring(key, to: value, damping: 22, stiffness: 300) } else { layer.setValue(value, forKeyPath: key) }
        }
    }

    // MARK: Ring

    func setRing(_ r: Ring) {
        guard r != ringState else { return }
        let wasVisible = ringState != .none
        ringState = r
        if kind == .frame {
            applyFrameBorder()
            ring.opacity = 0
            return
        }
        layoutRing()
        applyRing()
        if r == .none { ring.fade(to: 0, duration: 0.12) } else if !wasVisible { ring.fade(to: 1, duration: r == .hover ? 0.12 : 0.08) }
    }

    private func layoutRing() {
        guard kind != .frame else { return }
        let gap = (ringState == .proposal ? 4 : 3) / zoom
        let r = bounds.insetBy(dx: -gap, dy: -gap)
        ring.frame = bounds
        ring.path = roundedPath(r, body.cornerRadius + gap)
        ring.lineWidth = (ringState == .selected ? 2 : 1.5) / zoom
    }

    private func applyRing() {
        switch ringState {
        case .none: break
        case .hover: ring.strokeColor = Color.canvasAccent.opacity(0.5).cg
        case .selected: ring.strokeColor = Color.canvasAccent.cg
        case .proposal: ring.strokeColor = Color(hex: 0x7C5CFF).opacity(0.45).cg
        }
    }

    private func applyFrameBorder() {
        guard kind == .frame else { return }
        (content.appearance ?? NSAppearance.currentDrawing()).performAsCurrentDrawingAppearance {
            switch ringState {
            case .selected:
                body.borderColor = Color.canvasAccent.cg
                body.borderWidth = 2 / zoom
            case .hover:
                body.borderColor = Color.canvasAccent.opacity(0.5).cg
                body.borderWidth = 1.5 / zoom
            default:
                body.borderColor = Color.borderStrong.cg
                body.borderWidth = 1 / zoom
            }
        }
    }

    // MARK: Creation and votes

    func popIn() {
        let scale = CASpringAnimation(keyPath: "transform.scale")
        scale.fromValue = 0.82
        scale.toValue = 1
        scale.damping = 15
        scale.stiffness = 260
        scale.duration = scale.settlingDuration
        add(scale, forKey: "pop")
        let fade = CABasicAnimation(keyPath: "opacity")
        fade.fromValue = 0
        fade.toValue = 1
        fade.duration = 0.18
        add(fade, forKey: "popFade")
    }

    func popOut(completion: @escaping () -> Void) {
        CATransaction.begin()
        CATransaction.setCompletionBlock(completion)
        let scale = CABasicAnimation(keyPath: "transform.scale")
        scale.toValue = 0.86
        let fade = CABasicAnimation(keyPath: "opacity")
        fade.toValue = 0
        for a in [scale, fade] {
            a.duration = 0.18
            a.timingFunction = CAMediaTimingFunction(name: .easeIn)
            a.fillMode = .forwards
            a.isRemovedOnCompletion = false
            add(a, forKey: a.keyPath)
        }
        CATransaction.commit()
    }

    private var voteWidth: Double {
        let n = look.node.votes.value
        let text = n > 0 ? "\(n)" : "+1"
        let w = (text as NSString).size(withAttributes: [.font: NSFont.monospacedDigitSystemFont(ofSize: 12, weight: .semibold)]).width
        return (8 + 12 + 5 + w + 8).rounded(.up)
    }

    private func layoutVote() {
        guard kind == .sticky else { return }
        vote.frame = CGRect(x: 16, y: bounds.height - 16 - 24, width: voteWidth, height: 24)
    }

    private func bumpVote(up: Bool) {
        let t = CATransition()
        t.type = .push
        t.subtype = up ? .fromTop : .fromBottom
        t.duration = 0.22
        t.timingFunction = CAMediaTimingFunction(name: .easeOut)
        vote.add(t, forKey: "count")
        let k = CAKeyframeAnimation(keyPath: "transform.scale")
        k.values = [1, up ? 1.18 : 0.88, 1]
        k.keyTimes = [0, 0.4, 1]
        k.duration = 0.32
        k.timingFunctions = [CAMediaTimingFunction(name: .easeOut), CAMediaTimingFunction(name: .easeInEaseOut)]
        vote.add(k, forKey: "bump")
    }

    // MARK: Content

    private func drawContent(_ size: CGSize) {
        let n = look.node
        switch n.kind {
        case .sticky:
            if !look.editing {
                let empty = n.text.isEmpty
                var attrs = CanvasText.sticky(CanvasText.stickyFontSize(n.text))
                if empty { attrs[.foregroundColor] = NSColor(Color.stickyInk.opacity(0.42)) }
                CanvasText.draw(NSAttributedString(string: empty ? "Type something…" : n.text, attributes: attrs),
                                in: CanvasText.textRect(.sticky, size: size))
            }
            let author = Person.forHandle(n.authorId.isEmpty ? "ada" : n.authorId)
            let name = NSAttributedString(string: author.firstName, attributes: [
                .font: NSFont.systemFont(ofSize: 11.5, weight: .medium),
                .foregroundColor: NSColor(Color.stickyInk.opacity(0.55)),
            ])
            let w = name.size().width
            name.draw(at: CGPoint(x: size.width - 16 - w, y: size.height - 16 - 12 - 7.5))
        case .card:
            NSColor(n.color.accent).setFill()
            NSRect(x: 0, y: 0, width: 5, height: size.height).fill()
            if !look.editing {
                let lines = n.text.split(separator: "\n", maxSplits: 1, omittingEmptySubsequences: false)
                let title = lines.first.map(String.init) ?? ""
                let rest = lines.count > 1 ? String(lines[1]) : ""
                let text = NSMutableAttributedString(string: (title.isEmpty ? "Untitled card" : title).uppercased(), attributes: CanvasText.cardTitle())
                if !rest.isEmpty {
                    let body = CanvasText.cardBody()
                    let para = (body[.paragraphStyle] as! NSMutableParagraphStyle)
                    para.paragraphSpacingBefore = 6
                    text.append(NSAttributedString(string: "\n" + rest, attributes: body))
                }
                CanvasText.draw(text, in: CanvasText.textRect(.card, size: size).insetBy(dx: 0, dy: 0))
            }
            let author = Person.forHandle(n.authorId.isEmpty ? "ada" : n.authorId)
            let a = CGRect(x: size.width - 12 - 20, y: size.height - 12 - 20, width: 20, height: 20)
            NSColor(author.color).setFill()
            NSBezierPath(ovalIn: a).fill()
            let initial = NSAttributedString(string: author.initial, attributes: [
                .font: NSFont.systemFont(ofSize: 10.5, weight: .bold), .foregroundColor: NSColor.white,
            ])
            let s = initial.size()
            initial.draw(at: CGPoint(x: a.midX - s.width / 2, y: a.midY - s.height / 2))
        case .frame:
            break
        }
    }

    private func drawLabel(_ size: CGSize) {
        let n = look.node
        guard n.kind == .frame else { return }
        NSColor(n.color.accent).setFill()
        NSBezierPath(roundedRect: CGRect(x: 2, y: 8.5, width: 9, height: 9), xRadius: 3, yRadius: 3).fill()
        if !look.editing {
            let title = NSAttributedString(string: n.text.isEmpty ? "Frame" : n.text, attributes: CanvasText.frameTitle())
            CanvasText.draw(title, in: CGRect(x: 18, y: 4, width: size.width - 18, height: 18))
        }
    }

    private func drawVote(_ size: CGSize) {
        let votes = look.node.votes
        let mine = votes.contribution(of: look.me) > 0
        let total = votes.value
        let ink = NSColor(Color.stickyInk)
        let fill: NSColor = mine ? (voteHover ? NSColor(Color(hex: 0x3B3520)) : ink) : ink.withAlphaComponent(voteHover ? 0.15 : 0.08)
        let fg: NSColor = mine ? NSColor(Color(hex: 0xFFF8D6)) : ink.withAlphaComponent(total == 0 && !voteHover ? 0.6 : 1)
        fill.setFill()
        NSBezierPath(roundedRect: CGRect(origin: .zero, size: size), xRadius: size.height / 2, yRadius: size.height / 2).fill()
        let config = NSImage.SymbolConfiguration(pointSize: 11, weight: .semibold).applying(.init(paletteColors: [fg]))
        if let img = NSImage(systemSymbolName: mine ? "hand.thumbsup.fill" : "hand.thumbsup", accessibilityDescription: nil)?
            .withSymbolConfiguration(config) {
            let s = img.size
            img.draw(in: CGRect(x: 8, y: (size.height - s.height) / 2, width: s.width, height: s.height))
        }
        let text = NSAttributedString(string: total > 0 ? "\(total)" : "+1", attributes: [
            .font: NSFont.monospacedDigitSystemFont(ofSize: 12, weight: .semibold), .foregroundColor: fg,
        ])
        let ts = text.size()
        text.draw(at: CGPoint(x: size.width - 8 - ts.width, y: (size.height - ts.height) / 2))
    }
}

// MARK: - Connectors

/// A connector's curve, arrowhead and label, in world coordinates.
final class ConnectorLayer {
    let line = CAShapeLayer()
    let head = CAShapeLayer()
    let label = DrawnLayer()
    var connector: CanvasConnector
    private var labelSelected = false
    private var state: (a: CGRect, b: CGRect, zoom: Double, selected: Bool, hover: Bool)?

    init(_ c: CanvasConnector, appearance: NSAppearance) {
        connector = c
        for l in [line, head] {
            l.actions = ["path": NSNull(), "lineWidth": NSNull(), "strokeColor": NSNull(), "fillColor": NSNull(), "lineDashPattern": NSNull()]
            l.lineCap = .round
            l.lineJoin = .round
        }
        line.fillColor = nil
        label.appearance = appearance
        label.drawer = { [unowned self] _, size in drawLabel(size) }
    }

    func remove() {
        line.removeFromSuperlayer()
        head.removeFromSuperlayer()
        label.removeFromSuperlayer()
    }

    func update(_ c: CanvasConnector) {
        guard c != connector else { return }
        let relabel = c.label != connector.label
        connector = c
        state = nil
        if relabel { label.setNeedsDisplay() }
    }

    func setAppearance(_ a: NSAppearance) {
        label.appearance = a
        label.setNeedsDisplay()
        state = nil
    }

    /// Draw-in on creation.
    func drawIn() {
        let a = CABasicAnimation(keyPath: "strokeEnd")
        a.fromValue = 0
        a.toValue = 1
        a.duration = 0.32
        a.timingFunction = CAMediaTimingFunction(controlPoints: 0.22, 1, 0.36, 1)
        line.add(a, forKey: "drawIn")
        let f = CABasicAnimation(keyPath: "opacity")
        f.fromValue = 0
        f.toValue = 1
        f.beginTime = CACurrentMediaTime() + 0.2
        f.duration = 0.12
        f.fillMode = .backwards
        head.add(f, forKey: "drawIn")
    }

    func layout(from a: CGRect, to b: CGRect, zoom: Double, selected: Bool, hover: Bool) {
        if let s = state, s.a == a, s.b == b, s.zoom == zoom, s.selected == selected, s.hover == hover { return }
        state = (a, b, zoom, selected, hover)
        let p = ConnectorPath(a, b, headLength: 10 / zoom.squareRoot())
        let path = CGMutablePath()
        path.move(to: p.p0)
        path.addCurve(to: p.p3, control1: p.c1, control2: p.c2)
        line.path = path
        let hp = CGMutablePath()
        hp.addLines(between: p.head)
        hp.closeSubpath()
        head.path = hp
        (label.appearance ?? NSAppearance.currentDrawing()).performAsCurrentDrawingAppearance {
            let color = selected ? Color.canvasAccent.cg : hover ? Color.canvasAccent.opacity(0.7).cg : Color.connector.cg
            line.strokeColor = color
            head.strokeColor = color
            head.fillColor = color
        }
        line.lineWidth = (hover || selected ? 2.5 : 2) / zoom
        head.lineWidth = 1.5 / zoom
        line.lineDashPattern = connector.dashed ? [NSNumber(value: 7 / zoom), NSNumber(value: 6 / zoom)] : nil
        label.isHidden = connector.label.isEmpty
        if !connector.label.isEmpty {
            let size = labelSize
            if label.bounds.size != size || label.contents == nil { label.bounds = CGRect(origin: .zero, size: size); label.setNeedsDisplay() }
            label.position = p.mid
            if selected != labelSelected {
                labelSelected = selected
                label.setNeedsDisplay()
            }
        }
    }

    private var labelAttrs: [NSAttributedString.Key: Any] {
        [.font: NSFont.systemFont(ofSize: 12, weight: .medium)]
    }

    private var labelSize: CGSize {
        let s = (connector.label as NSString).size(withAttributes: labelAttrs)
        return CGSize(width: (s.width + 18).rounded(.up), height: 22)
    }

    private func drawLabel(_ size: CGSize) {
        let selected = labelSelected
        let r = CGRect(origin: .zero, size: size).insetBy(dx: 1, dy: 1.5)
        let capsule = NSBezierPath(roundedRect: r, xRadius: r.height / 2, yRadius: r.height / 2)
        NSGraphicsContext.saveGraphicsState()
        let shadow = NSShadow()
        shadow.shadowColor = NSColor.black.withAlphaComponent(0.14)
        shadow.shadowBlurRadius = 1.5
        shadow.shadowOffset = NSSize(width: 0, height: -0.5)
        shadow.set()
        NSColor(Color.raised).setFill()
        capsule.fill()
        NSGraphicsContext.restoreGraphicsState()
        if selected {
            NSColor(Color.canvasAccent).setStroke()
            capsule.lineWidth = 1.5
            capsule.stroke()
        }
        var attrs = labelAttrs
        attrs[.foregroundColor] = selected ? NSColor(Color.canvasAccent) : NSColor(Color.inkMuted)
        let text = NSAttributedString(string: connector.label, attributes: attrs)
        let ts = text.size()
        text.draw(at: CGPoint(x: (size.width - ts.width) / 2, y: (size.height - ts.height) / 2))
    }
}

// MARK: - People

/// Another person's pointer: an arrow and a name tag in their color, gliding to each update.
final class PeerCursorLayer: CALayer {
    private let arrow = CAShapeLayer()
    private let tag = DrawnLayer()
    var person: Person { didSet { if person != oldValue { applyPerson() } } }
    /// World position, smoothed.
    var x: Spring
    var y: Spring
    var target: CGPoint
    var gone = false

    init(person: Person, at p: CGPoint, scale: Double) {
        self.person = person
        x = Spring(p.x)
        y = Spring(p.y)
        target = p
        super.init()
        actions = ["position": NSNull(), "bounds": NSNull()]
        bounds = CGRect(x: 0, y: 0, width: 18, height: 20)
        anchorPoint = CGPoint(x: 1.5 / 18, y: 1.5 / 20)
        let path = CGMutablePath()
        path.addLines(between: [CGPoint(x: 1.5, y: 1.5), CGPoint(x: 16, y: 9.2), CGPoint(x: 9.4, y: 10.9), CGPoint(x: 6.6, y: 17.8)])
        path.closeSubpath()
        arrow.path = path
        arrow.frame = bounds
        arrow.strokeColor = NSColor.white.cgColor
        arrow.lineWidth = 1.6
        arrow.lineJoin = .round
        arrow.shadowColor = NSColor.black.cgColor
        arrow.shadowOpacity = 0.28
        arrow.shadowRadius = 1.5
        arrow.shadowOffset = CGSize(width: 0, height: 1)
        tag.contentsScale = scale
        tag.cornerRadius = 6
        tag.shadowColor = NSColor.black.cgColor
        tag.shadowOpacity = 0.18
        tag.shadowRadius = 3
        tag.shadowOffset = CGSize(width: 0, height: 2)
        tag.drawer = { [unowned self] _, size in
            let t = NSAttributedString(string: self.person.firstName, attributes: [
                .font: NSFont.systemFont(ofSize: 11.5, weight: .semibold), .foregroundColor: NSColor.white,
            ])
            t.draw(at: CGPoint(x: 8, y: (size.height - t.size().height) / 2))
        }
        addSublayer(arrow)
        addSublayer(tag)
        applyPerson()
    }

    override init(layer: Any) {
        let l = layer as! PeerCursorLayer
        person = l.person
        x = l.x
        y = l.y
        target = l.target
        super.init(layer: layer)
    }

    required init?(coder: NSCoder) { fatalError() }

    private func applyPerson() {
        arrow.fillColor = NSColor(person.color).cgColor
        tag.backgroundColor = NSColor(person.color).cgColor
        let w = (person.firstName as NSString).size(withAttributes: [.font: NSFont.systemFont(ofSize: 11.5, weight: .semibold)]).width
        tag.frame = CGRect(x: 14, y: 18, width: (w + 16).rounded(.up), height: 20)
        tag.setNeedsDisplay()
    }

    /// Returns whether it is still gliding.
    func step(_ dt: Double) -> Bool {
        x.step(to: target.x, dt: dt, omega: 22, zeta: 1)
        y.step(to: target.y, dt: dt, omega: 22, zeta: 1)
        let moving = !(x.settled(at: target.x, tolerance: 0.05) && y.settled(at: target.y, tolerance: 0.05))
        if !moving {
            x = Spring(target.x)
            y = Spring(target.y)
        }
        return moving
    }
}

// MARK: - Background

/// Dots or grid lines, replicated on the GPU: panning moves one layer, zooming changes a spacing.
final class BackgroundLayer: CALayer {
    private let rows = CAReplicatorLayer()
    private let cols = CAReplicatorLayer()
    private let dot = CALayer()
    private let vLines = CAReplicatorLayer()
    private let vLine = CALayer()
    private let hLines = CAReplicatorLayer()
    private let hLine = CALayer()
    private var key: (style: String, step: Double, size: CGSize)?

    override init() {
        super.init()
        let none: [String: any CAAction] = ["position": NSNull(), "bounds": NSNull(), "instanceTransform": NSNull(), "instanceCount": NSNull(), "backgroundColor": NSNull(), "cornerRadius": NSNull(), "hidden": NSNull()]
        for l in [self, rows, cols, dot, vLines, vLine, hLines, hLine] { l.actions = none }
        rows.addSublayer(cols)
        cols.addSublayer(dot)
        vLines.addSublayer(vLine)
        hLines.addSublayer(hLine)
        addSublayer(rows)
        addSublayer(vLines)
        addSublayer(hLines)
        masksToBounds = true
    }

    override init(layer: Any) { super.init(layer: layer) }
    required init?(coder: NSCoder) { fatalError() }

    func applyColors() {
        dot.backgroundColor = Color.gridDot.cg
        vLine.backgroundColor = Color.gridLine.cg
        hLine.backgroundColor = Color.gridLine.cg
    }

    func layout(camera: Camera, style: String) {
        let step = 24 * pow(2, max(0, ceil(log2(14 / (24 * camera.zoom))))) * camera.zoom
        let size = bounds.size
        let dots = style == "dots", grid = style == "grid"
        rows.isHidden = !dots
        vLines.isHidden = !grid
        hLines.isHidden = !grid
        if key?.style != style || key?.step != step || key?.size != size {
            key = (style, step, size)
            let nx = Int(size.width / step) + 3, ny = Int(size.height / step) + 3
            cols.instanceCount = nx
            cols.instanceTransform = CATransform3DMakeTranslation(step, 0, 0)
            rows.instanceCount = ny
            rows.instanceTransform = CATransform3DMakeTranslation(0, step, 0)
            dot.frame = CGRect(x: -1.1, y: -1.1, width: 2.2, height: 2.2)
            dot.cornerRadius = 1.1
            vLines.instanceCount = nx
            vLines.instanceTransform = CATransform3DMakeTranslation(step, 0, 0)
            vLine.frame = CGRect(x: 0, y: -step, width: 1, height: size.height + step * 3)
            hLines.instanceCount = ny
            hLines.instanceTransform = CATransform3DMakeTranslation(0, step, 0)
            hLine.frame = CGRect(x: -step, y: 0, width: size.width + step * 3, height: 1)
        }
        let ox = camera.x.truncatingRemainder(dividingBy: step) - step
        let oy = camera.y.truncatingRemainder(dividingBy: step) - step
        let origin = CGRect(x: ox, y: oy, width: 1, height: 1)
        rows.frame = origin
        vLines.frame = origin
        hLines.frame = origin
    }
}
