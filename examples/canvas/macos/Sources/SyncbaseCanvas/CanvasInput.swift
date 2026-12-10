import AppKit
import SwiftUI

/// Pointer, trackpad and keyboard input for the board, as AppKit sees it: drags at display
/// rate, two-finger scroll to pan, pinch or ⌘-scroll to zoom, right-click menus.
struct CanvasInput: NSViewRepresentable {
    let model: BoardModel

    func makeNSView(context: Context) -> CanvasInputView {
        let view = CanvasInputView()
        view.model = model
        DispatchQueue.main.async { view.window?.makeFirstResponder(view) }
        return view
    }

    func updateNSView(_ view: CanvasInputView, context: Context) {
        view.model = model
        view.window?.invalidateCursorRects(for: view)
    }
}

final class CanvasInputView: NSView {
    weak var model: BoardModel?

    override var isFlipped: Bool { true }
    override var acceptsFirstResponder: Bool { true }
    override func acceptsFirstMouse(for event: NSEvent?) -> Bool { true }

    private func point(_ event: NSEvent) -> CGPoint { convert(event.locationInWindow, from: nil) }

    override func updateTrackingAreas() {
        super.updateTrackingAreas()
        trackingAreas.forEach(removeTrackingArea)
        addTrackingArea(NSTrackingArea(rect: .zero, options: [.mouseMoved, .mouseEnteredAndExited, .activeInKeyWindow, .inVisibleRect, .cursorUpdate], owner: self))
    }

    // MARK: Mouse

    override func mouseDown(with event: NSEvent) {
        window?.makeFirstResponder(self)
        guard let model else { return }
        if event.clickCount == 2 {
            model.doubleClick(point(event))
        } else {
            model.mouseDown(point(event), shift: event.modifierFlags.contains(.shift))
        }
        updateCursor(point(event))
    }

    override func mouseDragged(with event: NSEvent) {
        model?.mouseDragged(point(event))
        updateCursor(point(event))
    }

    override func mouseUp(with event: NSEvent) {
        model?.mouseUp()
        updateCursor(point(event))
    }

    override func otherMouseDown(with event: NSEvent) { model?.mouseDown(point(event), shift: false, middle: true) }
    override func otherMouseDragged(with event: NSEvent) { model?.mouseDragged(point(event)) }
    override func otherMouseUp(with event: NSEvent) { model?.mouseUp() }

    override func mouseMoved(with event: NSEvent) {
        guard let model else { return }
        model.setPointer(model.camera.toWorld(point(event)))
        updateCursor(point(event))
    }

    override func mouseExited(with event: NSEvent) { model?.setPointer(nil) }

    override func cursorUpdate(with event: NSEvent) { updateCursor(point(event)) }

    private func updateCursor(_ p: CGPoint) {
        guard let model else { return }
        let cursor: NSCursor
        if model.panning { cursor = .closedHand }
        else if model.tool == .hand || model.spaceDown { cursor = .openHand }
        else if model.tool != .select { cursor = .crosshair }
        else {
            switch model.hit(p) {
            case .vote: cursor = .pointingHand
            case .connector: cursor = .pointingHand
            case let .handle(c):
                if #available(macOS 15.0, *) {
                    let pos: NSCursor.FrameResizePosition = switch c { case .nw: .topLeft; case .ne: .topRight; case .sw: .bottomLeft; case .se: .bottomRight }
                    cursor = .frameResize(position: pos, directions: .all)
                } else {
                    cursor = .crosshair
                }
            default: cursor = .arrow
            }
        }
        cursor.set()
    }

    override func scrollWheel(with event: NSEvent) {
        guard let model else { return }
        let scale: Double = event.hasPreciseScrollingDeltas ? 1 : 10
        if event.modifierFlags.contains(.command) || event.modifierFlags.contains(.control) {
            model.zoom(by: exp(event.scrollingDeltaY * scale * 0.01), at: point(event))
        } else {
            model.pan(dx: event.scrollingDeltaX * scale, dy: event.scrollingDeltaY * scale)
        }
        model.setPointer(model.camera.toWorld(point(event)))
    }

    override func magnify(with event: NSEvent) {
        model?.zoom(by: 1 + event.magnification, at: point(event))
    }

    // MARK: Keyboard

    override func keyDown(with event: NSEvent) {
        guard let model, let chars = event.charactersIgnoringModifiers else { return super.keyDown(with: event) }
        let mods = event.modifierFlags.intersection([.command, .option, .control])
        if model.locked {
            switch event.keyCode {
            case 53: model.discardProposal()
            case 36, 76: model.acceptProposal()
            default: if chars.lowercased() == "p" { model.toggleProposalView() }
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
            model.spaceDown = true
            window?.invalidateCursorRects(for: self)
            NSCursor.openHand.set()
            return
        default: break
        }
        guard mods.isEmpty else { return super.keyDown(with: event) }
        switch chars {
        case "]": model.restack(model.selection, front: true)
        case "[": model.restack(model.selection, front: false)
        case "=", "+": model.zoom(by: 1.2)
        case "-": model.zoom(by: 1 / 1.2)
        case "!": withAnimation(.smooth) { model.fit() }
        default:
            if let tool = Tool.allCases.first(where: { $0.key.lowercased() == chars.lowercased() }) { model.tool = tool }
            else { super.keyDown(with: event) }
        }
    }

    override func keyUp(with event: NSEvent) {
        if event.keyCode == 49 {
            model?.spaceDown = false
            NSCursor.arrow.set()
        }
    }

    /// Edit ▸ Select All and Edit ▸ Delete.
    override func selectAll(_ sender: Any?) { model?.selectAll() }
    @objc func delete(_ sender: Any?) { model?.deleteSelection() }

    // MARK: Context menu

    override func menu(for event: NSEvent) -> NSMenu? {
        guard let model, !model.locked else { return nil }
        let p = point(event)
        let world = model.camera.toWorld(p)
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
                item.image = swatch(c)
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
            menu.addItem(ClosureMenuItem("Zoom to Fit", symbol: "arrow.up.left.and.arrow.down.right") { withAnimation(.smooth) { model.fit() } })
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

    private func swatch(_ c: NodeColor) -> NSImage {
        NSImage(size: NSSize(width: 12, height: 12), flipped: false) { r in
            NSColor(c.accent).setFill()
            NSBezierPath(ovalIn: r.insetBy(dx: 0.5, dy: 0.5)).fill()
            return true
        }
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

extension NSView {
    func descendant<V: NSView>(_: V.Type) -> V? {
        for sub in subviews {
            if let v = sub as? V ?? sub.descendant(V.self) { return v }
        }
        return nil
    }
}
