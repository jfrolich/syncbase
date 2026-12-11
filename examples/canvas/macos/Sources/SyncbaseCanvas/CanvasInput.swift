import AppKit
import SwiftUI

/// Pointer, trackpad and keyboard input for the board, as AppKit sees it: drags at display
/// rate, two-finger scroll to pan, pinch or ⌘-scroll to zoom (with momentum), right-click menus.
extension BoardCanvasView {
    private func point(_ event: NSEvent) -> CGPoint { convert(event.locationInWindow, from: nil) }

    override func updateTrackingAreas() {
        super.updateTrackingAreas()
        trackingAreas.forEach(removeTrackingArea)
        addTrackingArea(NSTrackingArea(rect: .zero, options: [.mouseMoved, .mouseEnteredAndExited, .activeInKeyWindow, .inVisibleRect, .cursorUpdate], owner: self))
    }

    /// Stop any glide the user's hand interrupts.
    private func stopMomentum() {
        panVelocity = nil
        zoomVelocity = nil
    }

    // MARK: Mouse

    override func mouseDown(with event: NSEvent) {
        window?.makeFirstResponder(self)
        stopMomentum()
        let p = point(event)
        if event.clickCount == 2 {
            model.doubleClick(p)
        } else {
            model.mouseDown(p, shift: event.modifierFlags.contains(.shift))
        }
        if model.panning { panSamples = [(event.timestamp, p)] }
        updateCursor(p)
    }

    override func mouseDragged(with event: NSEvent) {
        let p = point(event)
        model.mouseDragged(p)
        if model.panning { trackPan(event.timestamp, p) }
        updateCursor(p)
    }

    override func mouseUp(with event: NSEvent) {
        let wasPanning = model.panning
        model.mouseUp()
        if wasPanning { releasePan(event.timestamp) }
        updateCursor(point(event))
    }

    override func otherMouseDown(with event: NSEvent) {
        stopMomentum()
        model.mouseDown(point(event), shift: false, middle: true)
        panSamples = [(event.timestamp, point(event))]
    }

    override func otherMouseDragged(with event: NSEvent) {
        model.mouseDragged(point(event))
        trackPan(event.timestamp, point(event))
    }

    override func otherMouseUp(with event: NSEvent) {
        model.mouseUp()
        releasePan(event.timestamp)
    }

    private func trackPan(_ t: TimeInterval, _ p: CGPoint) {
        panSamples.append((t, p))
        panSamples.removeAll { t - $0.t > 0.08 }
    }

    /// A hand-tool drag released while moving keeps gliding.
    private func releasePan(_ t: TimeInterval) {
        defer { panSamples = [] }
        guard let first = panSamples.first, let last = panSamples.last, t - last.t < 0.05, last.t - first.t > 0.008 else { return }
        let dt = last.t - first.t
        let v = CGVector(dx: (last.p.x - first.p.x) / dt, dy: (last.p.y - first.p.y) / dt)
        guard hypot(v.dx, v.dy) > 120 else { return }
        panVelocity = v
        wake()
    }

    override func mouseMoved(with event: NSEvent) {
        let p = point(event)
        model.setPointer(model.camera.toWorld(p))
        hover = model.tool == .hand || model.spaceDown ? .none : model.hit(p)
        updateCursor(p)
    }

    override func mouseExited(with event: NSEvent) {
        model.setPointer(nil)
        hover = .none
    }

    override func cursorUpdate(with event: NSEvent) { updateCursor(point(event)) }

    private func updateCursor(_ p: CGPoint) {
        let cursor: NSCursor
        if model.panning { cursor = .closedHand }
        else if model.tool == .hand || model.spaceDown { cursor = .openHand }
        else if model.tool != .select && model.tool != .connect { cursor = .crosshair }
        else {
            switch model.hit(p) {
            case .vote, .connector: cursor = .pointingHand
            case let .handle(c):
                if #available(macOS 15.0, *) {
                    let pos: NSCursor.FrameResizePosition = switch c { case .nw: .topLeft; case .ne: .topRight; case .sw: .bottomLeft; case .se: .bottomRight }
                    cursor = .frameResize(position: pos, directions: .all)
                } else {
                    cursor = .crosshair
                }
            case .node where model.tool == .connect: cursor = .pointingHand
            default: cursor = model.tool == .connect ? .crosshair : .arrow
            }
        }
        cursor.set()
    }

    // MARK: Trackpad

    override func scrollWheel(with event: NSEvent) {
        if event.phase == .began || (event.phase == [] && event.momentumPhase == []) { stopMomentum() }
        let p = point(event)
        let precise = event.hasPreciseScrollingDeltas
        if event.modifierFlags.contains(.command) || event.modifierFlags.contains(.control) {
            if precise {
                model.zoom(by: exp(event.scrollingDeltaY * 0.01), at: p)
            } else {
                model.zoom(by: event.scrollingDeltaY > 0 ? 1.15 : 1 / 1.15, at: p, animated: true)
            }
        } else {
            let scale: Double = precise ? 1 : 12
            model.pan(dx: event.scrollingDeltaX * scale, dy: event.scrollingDeltaY * scale)
        }
        model.setPointer(model.camera.toWorld(p))
    }

    override func magnify(with event: NSEvent) {
        let p = point(event)
        if event.phase == .began { stopMomentum(); zoomSamples = [] }
        model.zoom(by: 1 + event.magnification, at: p)
        zoomSamples.append((event.timestamp, log(1 + event.magnification)))
        zoomSamples.removeAll { event.timestamp - $0.t > 0.08 }
        if event.phase == .ended || event.phase == .cancelled {
            // Keep zooming briefly in the direction of a quick pinch.
            if let first = zoomSamples.first, event.timestamp - first.t > 0.01 {
                let rate = zoomSamples.map(\.z).reduce(0, +) / (event.timestamp - first.t)
                if abs(rate) > 0.6 {
                    zoomVelocity = (rate * 0.6, p)
                    wake()
                }
            }
            zoomSamples = []
        }
    }

    /// Two-finger double-tap: zoom to fit, or back to 100% when already fitted.
    override func smartMagnify(with event: NSEvent) {
        stopMomentum()
        if abs(model.camera.zoom - 1) < 0.05 { model.fit(animated: true) } else { model.zoom(by: 1 / model.camera.zoom, at: point(event), animated: true) }
    }

    // MARK: Keyboard

    override func keyDown(with event: NSEvent) {
        guard let chars = event.charactersIgnoringModifiers else { return super.keyDown(with: event) }
        let mods = event.modifierFlags.intersection([.command, .option, .control])
        if model.locked {
            switch event.keyCode {
            case 53: model.discardProposal()
            case 36, 76: model.acceptProposal()
            default: if chars.lowercased() == "p" { model.toggleProposalView() } else { super.keyDown(with: event) }
            }
            return
        }
        switch event.keyCode {
        case 53: model.escape(); return
        case 51, 117: model.deleteSelection(); return
        case 36, 76:
            if model.selection.count == 1 { model.beginEditing(model.selection[0]) }
            return
        case 123, 124, 125, 126:
            let step: Double = event.modifierFlags.contains(.shift) ? 10 : 1
            let dx: Double = event.keyCode == 123 ? -step : event.keyCode == 124 ? step : 0
            let dy: Double = event.keyCode == 126 ? -step : event.keyCode == 125 ? step : 0
            model.nudge(dx: dx, dy: dy)
            return
        case 49:
            if !event.isARepeat { model.spaceDown = true }
            hover = .none
            NSCursor.openHand.set()
            return
        default: break
        }
        guard mods.isEmpty else { return super.keyDown(with: event) }
        switch chars {
        case "]": model.restack(model.selection, front: true)
        case "[": model.restack(model.selection, front: false)
        case "=", "+": model.zoom(by: 1.25, animated: true)
        case "-": model.zoom(by: 1 / 1.25, animated: true)
        case "!": model.fit(animated: true)
        default:
            if let tool = Tool.allCases.first(where: { $0.key.lowercased() == chars.lowercased() }) { model.tool = tool }
            else { super.keyDown(with: event) }
        }
    }

    override func keyUp(with event: NSEvent) {
        if event.keyCode == 49 {
            model.spaceDown = false
            updateCursor(convert(window?.mouseLocationOutsideOfEventStream ?? .zero, from: nil))
        }
    }

    /// Edit ▸ Select All and Edit ▸ Delete.
    override func selectAll(_ sender: Any?) { model.selectAll() }
    @objc func delete(_ sender: Any?) { model.deleteSelection() }

    // MARK: Context menu

    override func menu(for event: NSEvent) -> NSMenu? {
        guard !model.locked else { return nil }
        let p = point(event)
        let world = model.camera.toWorld(p)
        let model = self.model
        let menu = NSMenu()
        switch model.hit(p) {
        case let .node(id), let .vote(id):
            if !model.selection.contains(id) { model.select([id]) }
            let ids = model.selection
            if ids.count == 1, let n = model.node(id) {
                menu.addItem(ClosureMenuItem("Edit Text", symbol: "character.cursor.ibeam") { model.beginEditing(id) })
                if n.kind == .sticky {
                    let mine = n.votes.contribution(of: model.me.handle) > 0
                    menu.addItem(ClosureMenuItem(mine ? "Remove +1" : "+1", symbol: "hand.thumbsup") { model.toggleVote(id) })
                }
                menu.addItem(.separator())
            }
            let colors = NSMenuItem(title: "Color", action: nil, keyEquivalent: "")
            colors.image = NSImage(systemSymbolName: "paintpalette", accessibilityDescription: nil)
            colors.submenu = NSMenu()
            for c in NodeColor.allCases {
                let item = ClosureMenuItem(c.label) { model.recolor(c) }
                item.image = c.swatch
                item.state = ids.count == 1 && model.node(id)?.color == c ? .on : .off
                colors.submenu?.addItem(item)
            }
            menu.addItem(colors)
            menu.addItem(ClosureMenuItem("Bring to Front", symbol: "square.3.layers.3d.top.filled") { model.restack(ids, front: true) })
            menu.addItem(ClosureMenuItem("Send to Back", symbol: "square.3.layers.3d.bottom.filled") { model.restack(ids, front: false) })
            if ids.count >= 2 {
                let layout = NSMenuItem(title: "Ask AI to Lay Out", action: nil, keyEquivalent: "")
                layout.image = NSImage(systemSymbolName: "sparkles", accessibilityDescription: nil)
                layout.submenu = NSMenu()
                for k in LayoutKind.allCases { layout.submenu?.addItem(ClosureMenuItem(k.label, symbol: k.symbol) { model.runLayout(k) }) }
                menu.addItem(layout)
            }
            menu.addItem(.separator())
            menu.addItem(ClosureMenuItem("Delete", symbol: "trash") { model.deleteSelection() })
        case let .connector(id):
            model.selectedConnector = id
            model.select([])
            menu.addItem(ClosureMenuItem("Solid Line") { model.updateConnector(id, ["style": "solid"]) })
            menu.addItem(ClosureMenuItem("Dashed Line") { model.updateConnector(id, ["style": "dashed"]) })
            menu.addItem(.separator())
            menu.addItem(ClosureMenuItem("Delete Connector", symbol: "trash") { model.deleteSelection() })
        default:
            for kind in [NodeKind.sticky, .card, .frame] {
                menu.addItem(ClosureMenuItem("Add \(kind.label) Here", symbol: kind.symbol) { model.createNode(kind, at: world) })
            }
            menu.addItem(.separator())
            menu.addItem(ClosureMenuItem("Zoom to Fit", symbol: "arrow.up.left.and.arrow.down.right") { model.fit(animated: true) })
            let bg = NSMenuItem(title: "Background", action: nil, keyEquivalent: "")
            bg.submenu = NSMenu()
            for style in ["dots", "grid", "plain"] {
                let item = ClosureMenuItem(style.capitalized) { model.updateBoard(["background": .string(style)]) }
                item.state = model.background == style ? .on : .off
                bg.submenu?.addItem(item)
            }
            menu.addItem(bg)
        }
        return menu
    }

    // MARK: Inline editor

    /// Show, move or close the text editor for `model.editingId`.
    func syncEditor() {
        if let id = model.editingId, let node = model.node(id) {
            guard editor?.nodeId != id else { return }
            editor?.removeFromSuperview()
            let e = CanvasTextView(nodeId: id, kind: node.kind, text: model.draft)
            e.onChange = { [weak self] text in self?.model.draft = text }
            // Closing the editor (next frame) gives the board the focus back unless the user
            // clicked into another field.
            e.onCommit = { [weak self] in self?.model.endEditing() }
            editor = e
            addSubview(e)
            wake()
            DispatchQueue.main.async {
                e.window?.makeFirstResponder(e)
                e.selectAll(nil)
            }
        } else if let e = editor {
            editor = nil
            let focused = window?.firstResponder === e
            e.removeFromSuperview()
            if focused { window?.makeFirstResponder(self) }
        }
    }

    func layoutEditor(_ cam: Camera) {
        guard let e = editor, let r = springs[e.nodeId]?.rect else { return }
        var t = CanvasText.textRect(e.kind, size: r.size).offsetBy(dx: r.minX, dy: r.minY)
        if e.kind == .frame { t.size.width = max(t.width, 220 / cam.zoom) }
        // Laid out in world units (as the board draws it) and scaled by the zoom with its bounds.
        let frame = cam.toScreen(t)
        if e.frame != frame || e.bounds.size != t.size {
            e.frame = frame
            e.bounds = CGRect(origin: .zero, size: t.size)
        }
    }
}

/// The text editor over a node: its fonts, line heights and insets are the board's, scaled by
/// the zoom, so text stays put when editing starts and ends. Escape, ⌘Return (and Return in a
/// frame title) or clicking away saves.
final class CanvasTextView: NSTextView, NSTextViewDelegate {
    let nodeId: String
    let kind: NodeKind
    var onChange: ((String) -> Void)?
    var onCommit: (() -> Void)?
    private var committed = false

    init(nodeId: String, kind: NodeKind, text: String) {
        self.nodeId = nodeId
        self.kind = kind
        let storage = NSTextStorage()
        let layout = NSLayoutManager()
        storage.addLayoutManager(layout)
        let container = NSTextContainer(size: CGSize(width: 100, height: 1e6))
        container.widthTracksTextView = true
        container.lineFragmentPadding = 0
        layout.addTextContainer(container)
        super.init(frame: .zero, textContainer: container)
        delegate = self
        isRichText = false
        importsGraphics = false
        drawsBackground = false
        allowsUndo = true
        isAutomaticQuoteSubstitutionEnabled = false
        isAutomaticDashSubstitutionEnabled = false
        isVerticallyResizable = false
        isHorizontallyResizable = false
        textContainerInset = .zero
        focusRingType = .none
        usesFindBar = false
        string = text
        restyle()
    }

    override init(frame: NSRect, textContainer: NSTextContainer?) {
        fatalError()
    }

    required init?(coder: NSCoder) { fatalError() }

    /// Apply the board's styles to the text.
    func restyle() {
        guard let storage = textStorage else { return }
        let z = 1.0
        let ns = string as NSString
        let selected = selectedRanges
        storage.beginEditing()
        switch kind {
        case .sticky:
            storage.setAttributes(CanvasText.sticky(CanvasText.stickyFontSize(string), scale: z), range: NSRange(location: 0, length: ns.length))
            typingAttributes = CanvasText.sticky(CanvasText.stickyFontSize(string), scale: z)
        case .frame:
            storage.setAttributes(CanvasText.frameTitle(scale: z), range: NSRange(location: 0, length: ns.length))
            typingAttributes = CanvasText.frameTitle(scale: z)
        case .card:
            let titleEnd = ns.range(of: "\n").location
            let split = titleEnd == NSNotFound ? ns.length : titleEnd
            storage.setAttributes(CanvasText.cardTitle(scale: z), range: NSRange(location: 0, length: split))
            if split < ns.length {
                var body = CanvasText.cardBody(scale: z)
                let para = body[.paragraphStyle] as! NSMutableParagraphStyle
                para.paragraphSpacingBefore = 6 * z
                body[.paragraphStyle] = para
                storage.setAttributes(body, range: NSRange(location: split, length: ns.length - split))
                typingAttributes = selectedRange().location > split ? body : CanvasText.cardTitle(scale: z)
            } else {
                typingAttributes = CanvasText.cardTitle(scale: z)
            }
        }
        storage.endEditing()
        selectedRanges = selected
        insertionPointColor = kind == .sticky ? NSColor(Color.stickyInk) : NSColor(Color.ink)
    }

    func textDidChange(_ notification: Notification) {
        restyle()
        onChange?(string)
    }

    func textDidEndEditing(_ notification: Notification) { commit() }

    func commitIfEditing() { commit() }

    override func cancelOperation(_ sender: Any?) { commit() }

    func textView(_ textView: NSTextView, doCommandBy selector: Selector) -> Bool {
        let command = NSApp.currentEvent?.modifierFlags.contains(.command) == true
        // Escape reaches a text view as `cancelOperation:` or, with completion on, `complete:`.
        if selector == #selector(NSResponder.cancelOperation(_:)) || selector == #selector(NSTextView.complete(_:))
            || (selector == #selector(NSResponder.insertNewline(_:)) && (kind == .frame || command)) {
            commit()
            return true
        }
        return false
    }

    fileprivate func commit() {
        guard !committed else { return }
        committed = true
        onChange?(string)
        onCommit?()
    }
}

final class ClosureMenuItem: NSMenuItem {
    private let handler: () -> Void

    init(_ title: String, symbol: String? = nil, _ handler: @escaping () -> Void) {
        self.handler = handler
        super.init(title: title, action: #selector(run), keyEquivalent: "")
        target = self
        if let symbol { image = NSImage(systemSymbolName: symbol, accessibilityDescription: nil) }
    }

    required init(coder: NSCoder) { fatalError() }

    @objc private func run() { handler() }
}

extension NodeColor {
    /// A round swatch for menus and toolbar items (not a template, so it keeps its color).
    var swatch: NSImage {
        let color = NSColor(accent)
        let img = NSImage(size: NSSize(width: 14, height: 14), flipped: false) { r in
            color.setFill()
            NSBezierPath(ovalIn: r.insetBy(dx: 1, dy: 1)).fill()
            NSColor.black.withAlphaComponent(0.12).setStroke()
            let ring = NSBezierPath(ovalIn: r.insetBy(dx: 1.25, dy: 1.25))
            ring.lineWidth = 0.5
            ring.stroke()
            return true
        }
        img.isTemplate = false
        return img
    }
}
