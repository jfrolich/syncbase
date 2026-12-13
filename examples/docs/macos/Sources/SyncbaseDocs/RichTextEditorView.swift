import AppKit
import Observation
import QuartzCore
import SwiftUI
import Syncbase

private extension NSAttributedString.Key {
    static let docsInlineCode = NSAttributedString.Key("org.syncbase.docs.inlineCode")
}

/// Active block type and inline marks at the editor's current selection, shared
/// between the editor, its formatting toolbar, and macOS menu bar shortcuts.
@MainActor
@Observable
final class EditorController {
    var isBold = false
    var isItalic = false
    var isCode = false
    var blockStyle: BlockStyle = .paragraph

    enum BlockStyle: Equatable {
        case paragraph
        case heading(Int)
        case bulletList
        case orderedList
        case blockquote
        case codeBlock
    }

    @ObservationIgnored var onToggleMark: ((String) -> Void)?
    @ObservationIgnored var onToggleBlock: ((BlockStyle) -> Void)?

    func toggleMark(_ mark: String) { onToggleMark?(mark) }
    func toggleBlock(_ style: BlockStyle) { onToggleBlock?(style) }
}

// MARK: - Block Span Mapping (1-to-1 UTF-16 offset <-> Y.XmlText)

struct EditorBlockSpan: Equatable {
    enum Kind: Equatable {
        case paragraph
        case heading(level: Int)
        case bulletItem(listPath: [UInt32], itemIndex: UInt32)
        case orderedItem(listPath: [UInt32], itemIndex: UInt32, number: Int)
        case blockquote(quotePath: [UInt32], paraIndex: UInt32)
        case codeBlock(language: String?)
    }

    let kind: Kind
    /// Path to the leaf block element (`paragraph`, `heading`, `codeBlock`).
    let elementPath: [UInt32]
    /// Path to the `XmlText` child inside `elementPath` (`nil` if the element has no `XmlText` yet).
    let textPath: [UInt32]?
    /// Range in `NSTextStorage` (UTF-16) of this block's text content (excluding the separating `\n`).
    let range: NSRange
    /// Original deltas of this block (used when converting block type or splitting).
    let deltas: [YrsXmlDelta]

    var style: EditorController.BlockStyle {
        switch kind {
        case .paragraph: .paragraph
        case let .heading(lvl): .heading(lvl)
        case .bulletItem: .bulletList
        case .orderedItem: .orderedList
        case .blockquote: .blockquote
        case .codeBlock: .codeBlock
        }
    }

    /// Top-level child index inside the `XmlFragment`.
    var topLevelIndex: UInt32 { elementPath.first ?? 0 }
}

/// Builds an `NSAttributedString` and 1-to-1 `EditorBlockSpan` map from `YrsXmlNode`s.
enum RichTextRenderer {
    static func build(from nodes: [YrsXmlNode]) -> (attributed: NSMutableAttributedString, spans: [EditorBlockSpan]) {
        let output = NSMutableAttributedString()
        var spans: [EditorBlockSpan] = []

        func appendBlock(kind: EditorBlockSpan.Kind, elementPath: [UInt32], children: [YrsXmlNode]) {
            if !spans.isEmpty {
                output.append(NSAttributedString(string: "\n", attributes: newlineAttributes(for: spans.last!.kind)))
            }
            let startLoc = output.length
            var firstTextPath: [UInt32]?
            var mergedDeltas: [YrsXmlDelta] = []

            for (i, child) in children.enumerated() {
                if case let .text(deltas) = child {
                    if firstTextPath == nil { firstTextPath = elementPath + [UInt32(i)] }
                    mergedDeltas.append(contentsOf: deltas)
                }
            }

            let baseAttrs = baseAttributes(for: kind, isFirst: spans.isEmpty)
            if mergedDeltas.isEmpty {
                // Keep paragraph style anchored on empty blocks too via trailing attributes.
                let span = EditorBlockSpan(
                    kind: kind,
                    elementPath: elementPath,
                    textPath: firstTextPath,
                    range: NSRange(location: startLoc, length: 0),
                    deltas: []
                )
                spans.append(span)
                return
            }

            for delta in mergedDeltas {
                guard !delta.insert.isEmpty else { continue }
                let attrs = markedAttributes(base: baseAttrs, kind: kind, delta: delta)
                output.append(NSAttributedString(string: delta.insert, attributes: attrs))
            }

            let len = output.length - startLoc
            spans.append(EditorBlockSpan(
                kind: kind,
                elementPath: elementPath,
                textPath: firstTextPath,
                range: NSRange(location: startLoc, length: len),
                deltas: mergedDeltas
            ))
        }

        for (i, node) in nodes.enumerated() {
            let idx = UInt32(i)
            guard case let .element(tag, attrs, children) = node else { continue }
            switch tag {
            case "heading":
                let level = Int(attrs["level"]?.intValue ?? 2)
                appendBlock(kind: .heading(level: min(max(level, 1), 3)), elementPath: [idx], children: children)

            case "paragraph":
                appendBlock(kind: .paragraph, elementPath: [idx], children: children)

            case "bulletList":
                for (j, item) in children.enumerated() {
                    guard case let .element(_, _, itemKids) = item else { continue }
                    let pIdx = itemKids.firstIndex(where: { $0.tag == "paragraph" }) ?? 0
                    if pIdx < itemKids.count, case let .element(_, _, pKids) = itemKids[pIdx] {
                        appendBlock(
                            kind: .bulletItem(listPath: [idx], itemIndex: UInt32(j)),
                            elementPath: [idx, UInt32(j), UInt32(pIdx)],
                            children: pKids
                        )
                    } else {
                        appendBlock(
                            kind: .bulletItem(listPath: [idx], itemIndex: UInt32(j)),
                            elementPath: [idx, UInt32(j)],
                            children: itemKids
                        )
                    }
                }

            case "orderedList":
                let startNum = Int(attrs["start"]?.intValue ?? 1)
                for (j, item) in children.enumerated() {
                    guard case let .element(_, _, itemKids) = item else { continue }
                    let pIdx = itemKids.firstIndex(where: { $0.tag == "paragraph" }) ?? 0
                    if pIdx < itemKids.count, case let .element(_, _, pKids) = itemKids[pIdx] {
                        appendBlock(
                            kind: .orderedItem(listPath: [idx], itemIndex: UInt32(j), number: startNum + j),
                            elementPath: [idx, UInt32(j), UInt32(pIdx)],
                            children: pKids
                        )
                    } else {
                        appendBlock(
                            kind: .orderedItem(listPath: [idx], itemIndex: UInt32(j), number: startNum + j),
                            elementPath: [idx, UInt32(j)],
                            children: itemKids
                        )
                    }
                }

            case "blockquote":
                if children.isEmpty {
                    appendBlock(kind: .blockquote(quotePath: [idx], paraIndex: 0), elementPath: [idx], children: [])
                } else {
                    for (j, sub) in children.enumerated() {
                        if case let .element(_, _, subKids) = sub {
                            appendBlock(
                                kind: .blockquote(quotePath: [idx], paraIndex: UInt32(j)),
                                elementPath: [idx, UInt32(j)],
                                children: subKids
                            )
                        }
                    }
                }

            case "codeBlock":
                appendBlock(kind: .codeBlock(language: attrs["language"]?.stringValue), elementPath: [idx], children: children)

            default:
                appendBlock(kind: .paragraph, elementPath: [idx], children: children)
            }
        }

        // Apply paragraph styles onto empty lines too (e.g. blank paragraph between blocks).
        for (idx, span) in spans.enumerated() where span.range.length == 0 {
            let style = paragraphStyle(for: span.kind, isFirst: idx == 0)
            if span.range.location < output.length {
                output.addAttribute(.paragraphStyle, value: style, range: NSRange(location: span.range.location, length: 1))
            }
        }

        return (output, spans)
    }

    static func paragraphStyle(for kind: EditorBlockSpan.Kind, isFirst: Bool) -> NSMutableParagraphStyle {
        let p = NSMutableParagraphStyle()
        switch kind {
        case let .heading(level):
            p.paragraphSpacingBefore = isFirst ? 0 : (level == 1 ? 30 : level == 2 ? 26 : 20)
            p.paragraphSpacing = 6
            p.lineHeightMultiple = 1.24
        case .paragraph:
            p.paragraphSpacingBefore = isFirst ? 0 : 9
            p.paragraphSpacing = 5
            p.lineHeightMultiple = 1.54
        case .bulletItem:
            p.firstLineHeadIndent = 24
            p.headIndent = 24
            p.paragraphSpacingBefore = isFirst ? 0 : 4
            p.paragraphSpacing = 4
            p.lineHeightMultiple = 1.50
        case .orderedItem:
            p.firstLineHeadIndent = 28
            p.headIndent = 28
            p.paragraphSpacingBefore = isFirst ? 0 : 4
            p.paragraphSpacing = 4
            p.lineHeightMultiple = 1.50
        case .blockquote:
            p.firstLineHeadIndent = 20
            p.headIndent = 20
            p.tailIndent = -14
            p.paragraphSpacingBefore = isFirst ? 4 : 14
            p.paragraphSpacing = 10
            p.lineHeightMultiple = 1.52
        case .codeBlock:
            p.firstLineHeadIndent = 14
            p.headIndent = 14
            p.tailIndent = -14
            p.paragraphSpacingBefore = isFirst ? 6 : 16
            p.paragraphSpacing = 14
            p.lineHeightMultiple = 1.45
        }
        return p
    }

    static func baseAttributes(for kind: EditorBlockSpan.Kind, isFirst: Bool) -> [NSAttributedString.Key: Any] {
        let style = paragraphStyle(for: kind, isFirst: isFirst)
        switch kind {
        case let .heading(level):
            let size: CGFloat = level == 1 ? 26 : level == 2 ? 20 : 16.5
            let kern: CGFloat = level == 1 ? -0.45 : level == 2 ? -0.32 : -0.18
            return [
                .font: NSFont.systemFont(ofSize: size, weight: .semibold),
                .foregroundColor: Theme.nsTextPrimary,
                .paragraphStyle: style,
                .kern: kern,
            ]
        case .blockquote:
            let base = NSFont.systemFont(ofSize: 15.5, weight: .regular)
            let italic = NSFontManager.shared.convert(base, toHaveTrait: .italicFontMask)
            return [
                .font: italic,
                .foregroundColor: Theme.nsTextMuted,
                .paragraphStyle: style,
            ]
        case .codeBlock:
            return [
                .font: NSFont.monospacedSystemFont(ofSize: 13, weight: .regular),
                .foregroundColor: Theme.nsCodeText,
                .paragraphStyle: style,
            ]
        case .paragraph, .bulletItem, .orderedItem:
            return [
                .font: NSFont.systemFont(ofSize: 15.5, weight: .regular),
                .foregroundColor: Theme.nsTextSecondary,
                .paragraphStyle: style,
                .kern: -0.05,
            ]
        }
    }

    private static func newlineAttributes(for kind: EditorBlockSpan.Kind) -> [NSAttributedString.Key: Any] {
        baseAttributes(for: kind, isFirst: false)
    }

    static func markedAttributes(base: [NSAttributedString.Key: Any], kind: EditorBlockSpan.Kind, delta: YrsXmlDelta) -> [NSAttributedString.Key: Any] {
        var attrs = base
        guard case .codeBlock = kind else {
            let baseFont = (attrs[.font] as? NSFont) ?? NSFont.systemFont(ofSize: 15.5)
            if delta.isCode {
                attrs[.font] = NSFont.monospacedSystemFont(ofSize: max(12.5, baseFont.pointSize * 0.85), weight: .regular)
                attrs[.foregroundColor] = Theme.nsCodeText
                attrs[.docsInlineCode] = true
            } else {
                var font = baseFont
                if delta.isBold {
                    font = NSFontManager.shared.convert(font, toHaveTrait: .boldFontMask)
                    attrs[.foregroundColor] = Theme.nsTextPrimary
                }
                if delta.isItalic {
                    font = NSFontManager.shared.convert(font, toHaveTrait: .italicFontMask)
                }
                attrs[.font] = font
            }
            if delta.isStrike {
                attrs[.strikethroughStyle] = NSUnderlineStyle.single.rawValue
            }
            return attrs
        }
        return attrs
    }
}

// MARK: - Core Animation Gliding Peer Caret Layer

private final class PeerCaretLayer: CALayer {
    private let barLayer = CALayer()
    private let flagLayer = CALayer()
    private let textLayer = CATextLayer()
    private let selectionLayer = CAShapeLayer()

    private(set) var currentName = ""
    private(set) var currentColorHex = ""
    private var hasPositioned = false

    override init() {
        super.init()
        masksToBounds = false
        zPosition = 50

        selectionLayer.fillColor = NSColor.clear.cgColor
        addSublayer(selectionLayer)

        barLayer.cornerRadius = 1.0
        barLayer.shadowOpacity = 0.28
        barLayer.shadowRadius = 3
        barLayer.shadowOffset = .zero
        addSublayer(barLayer)

        flagLayer.cornerRadius = 4.5
        flagLayer.maskedCorners = [.layerMinXMinYCorner, .layerMaxXMinYCorner, .layerMaxXMaxYCorner]
        flagLayer.shadowColor = NSColor.black.cgColor
        flagLayer.shadowOpacity = 0.16
        flagLayer.shadowRadius = 4
        flagLayer.shadowOffset = CGSize(width: 0, height: 1)

        textLayer.font = NSFont.systemFont(ofSize: 10, weight: .semibold)
        textLayer.fontSize = 10
        textLayer.foregroundColor = NSColor.white.cgColor
        textLayer.alignmentMode = .center
        textLayer.truncationMode = .end
        flagLayer.addSublayer(textLayer)
        addSublayer(flagLayer)
    }

    override init(layer: Any) {
        super.init(layer: layer)
    }

    @available(*, unavailable)
    required init?(coder: NSCoder) { fatalError() }

    func update(
        name: String,
        colorHex: String,
        caretRect: CGRect,
        selectionRects: [CGRect],
        scale: CGFloat,
        animated: Bool
    ) {
        let color = NSColor(hex: colorHex)
        let cgColor = color.cgColor
        textLayer.contentsScale = scale
        flagLayer.contentsScale = scale
        barLayer.contentsScale = scale

        if currentName != name || currentColorHex != colorHex {
            currentName = name
            currentColorHex = colorHex
            barLayer.backgroundColor = cgColor
            barLayer.shadowColor = cgColor
            flagLayer.backgroundColor = cgColor
            selectionLayer.fillColor = color.withAlphaComponent(0.18).cgColor
            textLayer.string = name
        }

        // Compute flag pill dimensions cleanly
        let attrs: [NSAttributedString.Key: Any] = [.font: NSFont.systemFont(ofSize: 10, weight: .semibold)]
        let labelSize = (name as NSString).size(withAttributes: attrs)
        let pillWidth = ceil(labelSize.width) + 12
        let pillHeight = ceil(labelSize.height) + 4

        let targetBarFrame = CGRect(
            x: round(caretRect.minX - 1),
            y: round(caretRect.minY),
            width: 2,
            height: max(18, round(caretRect.height))
        )
        let targetFlagFrame = CGRect(
            x: targetBarFrame.minX,
            y: targetBarFrame.minY - pillHeight + 1,
            width: pillWidth,
            height: pillHeight
        )
        let targetTextFrame = CGRect(
            x: 0,
            y: 1.5,
            width: pillWidth,
            height: ceil(labelSize.height)
        )

        // Selection range highlight path
        let selPath = CGMutablePath()
        for r in selectionRects {
            selPath.addRoundedRect(in: r, cornerWidth: 2.5, cornerHeight: 2.5)
        }

        let shouldAnimate = animated && hasPositioned
        if shouldAnimate {
            let oldBarPos = barLayer.presentation()?.position ?? barLayer.position
            let oldFlagPos = flagLayer.presentation()?.position ?? flagLayer.position
            let newBarPos = CGPoint(x: targetBarFrame.midX, y: targetBarFrame.midY)
            let newFlagPos = CGPoint(x: targetFlagFrame.midX, y: targetFlagFrame.midY)

            CATransaction.begin()
            CATransaction.setDisableActions(true)
            barLayer.frame = targetBarFrame
            flagLayer.frame = targetFlagFrame
            textLayer.frame = targetTextFrame
            selectionLayer.path = selPath
            CATransaction.commit()

            if hypot(newBarPos.x - oldBarPos.x, newBarPos.y - oldBarPos.y) > 0.5 {
                barLayer.add(Self.glideSpring(from: oldBarPos, to: newBarPos), forKey: "glidePosition")
            }
            if hypot(newFlagPos.x - oldFlagPos.x, newFlagPos.y - oldFlagPos.y) > 0.5 {
                flagLayer.add(Self.glideSpring(from: oldFlagPos, to: newFlagPos), forKey: "glidePosition")
            }
        } else {
            CATransaction.begin()
            CATransaction.setDisableActions(true)
            barLayer.frame = targetBarFrame
            flagLayer.frame = targetFlagFrame
            textLayer.frame = targetTextFrame
            selectionLayer.path = selPath
            CATransaction.commit()

            if !hasPositioned {
                // Smooth entrance animation when a peer arrives
                let fade = CABasicAnimation(keyPath: "opacity")
                fade.fromValue = 0.0
                fade.toValue = 1.0
                fade.duration = 0.18
                fade.timingFunction = CAMediaTimingFunction(name: .easeOut)
                add(fade, forKey: "appearOpacity")

                let pop = CASpringAnimation(keyPath: "transform.scale")
                pop.fromValue = 0.86
                pop.toValue = 1.0
                pop.stiffness = 360
                pop.damping = 24
                pop.mass = 0.65
                pop.duration = pop.settlingDuration
                flagLayer.add(pop, forKey: "appearScale")
            }
        }
        hasPositioned = true
    }

    func fadeOutAndRemove() {
        CATransaction.begin()
        CATransaction.setCompletionBlock { [weak self] in
            self?.removeFromSuperlayer()
        }
        let fade = CABasicAnimation(keyPath: "opacity")
        fade.fromValue = presentation()?.opacity ?? opacity
        fade.toValue = 0.0
        fade.duration = 0.16
        fade.timingFunction = CAMediaTimingFunction(name: .easeIn)
        fade.fillMode = .forwards
        fade.isRemovedOnCompletion = false
        add(fade, forKey: "disappear")
        CATransaction.commit()
    }

    private static func glideSpring(from: CGPoint, to: CGPoint) -> CASpringAnimation {
        let anim = CASpringAnimation(keyPath: "position")
        anim.fromValue = NSValue(point: from)
        anim.toValue = NSValue(point: to)
        anim.stiffness = 340
        anim.damping = 26
        anim.mass = 0.72
        anim.duration = anim.settlingDuration
        return anim
    }
}

// MARK: - Custom NSTextView with AppKit Decorations & Core Animation Carets

final class DocsTextView: NSTextView {
    var spans: [EditorBlockSpan] = []
    var peerCarets: [PeerCaret] = [] {
        didSet {
            if peerCarets != oldValue {
                updatePeerCaretLayers(animated: true)
            }
        }
    }
    var onReturnPressed: (() -> Bool)?
    var onBackspacePressed: (() -> Bool)?
    var onFormatShortcut: ((String) -> Bool)?
    var onContentHeightChange: (() -> Void)?

    private var caretOverlayLayer: CALayer?
    private var caretLayers: [String: PeerCaretLayer] = [:]
    var cachedContentHeight: CGFloat = 240

    override var intrinsicContentSize: NSSize {
        NSSize(width: NSView.noIntrinsicMetric, height: cachedContentHeight)
    }

    func measureHeight(for width: CGFloat) -> CGFloat {
        guard let textContainer, let layoutManager else { return 240 }
        let targetWidth = max(1, width)
        if abs(textContainer.containerSize.width - targetWidth) > 0.5 {
            textContainer.containerSize = NSSize(width: targetWidth, height: CGFloat.greatestFiniteMagnitude)
        }
        layoutManager.ensureLayout(for: textContainer)
        let used = layoutManager.usedRect(for: textContainer)
        return max(240, ceil(used.height + textContainerInset.height * 2 + 24))
    }

    func recomputeHeightIfNeeded() {
        let width = bounds.width > 1 ? bounds.width : (textContainer?.containerSize.width ?? 680)
        let next = measureHeight(for: width)
        if abs(next - cachedContentHeight) > 0.5 {
            cachedContentHeight = next
            invalidateIntrinsicContentSize()
            onContentHeightChange?()
        }
    }

    override init(frame frameRect: NSRect, textContainer container: NSTextContainer?) {
        super.init(frame: frameRect, textContainer: container)
        setupLayerOverlay()
    }

    convenience init() {
        let storage = NSTextStorage()
        let layout = NSLayoutManager()
        storage.addLayoutManager(layout)
        let container = NSTextContainer(size: NSSize(width: 680, height: CGFloat.greatestFiniteMagnitude))
        container.widthTracksTextView = true
        layout.addTextContainer(container)
        self.init(frame: .zero, textContainer: container)
    }

    required init?(coder: NSCoder) {
        super.init(coder: coder)
        setupLayerOverlay()
    }

    private func setupLayerOverlay() {
        wantsLayer = true
        layer?.masksToBounds = false
        let overlay = CALayer()
        overlay.masksToBounds = false
        overlay.zPosition = 100
        layer?.addSublayer(overlay)
        caretOverlayLayer = overlay
    }

    override func layout() {
        super.layout()
        CATransaction.begin()
        CATransaction.setDisableActions(true)
        caretOverlayLayer?.frame = bounds
        CATransaction.commit()
        updatePeerCaretLayers(animated: false)
    }

    override func viewDidChangeEffectiveAppearance() {
        super.viewDidChangeEffectiveAppearance()
        needsDisplay = true
    }

    override func drawBackground(in rect: NSRect) {
        super.drawBackground(in: rect)
        guard let layoutManager, let textContainer, let storage = textStorage else { return }
        let origin = textContainerOrigin
        let totalLen = string.utf16.count

        // 1. Block decorations (bullets, numbers, blockquotes, code blocks)
        for span in spans {
            let lineRect: NSRect
            let firstLineRect: NSRect
            if span.range.length > 0, span.range.location + span.range.length <= totalLen {
                let glyphRange = layoutManager.glyphRange(forCharacterRange: span.range, actualCharacterRange: nil)
                lineRect = layoutManager.boundingRect(forGlyphRange: glyphRange, in: textContainer)
                firstLineRect = layoutManager.lineFragmentRect(forGlyphAt: glyphRange.location, effectiveRange: nil)
            } else {
                let extra = layoutManager.extraLineFragmentRect
                if span.range.location == totalLen, extra.height > 0 {
                    lineRect = extra
                    firstLineRect = extra
                } else if span.range.location < totalLen {
                    let g = layoutManager.glyphIndexForCharacter(at: span.range.location)
                    lineRect = layoutManager.lineFragmentRect(forGlyphAt: g, effectiveRange: nil)
                    firstLineRect = lineRect
                } else {
                    continue
                }
            }

            let drawRect = lineRect.offsetBy(dx: origin.x, dy: origin.y)
            let firstDraw = firstLineRect.offsetBy(dx: origin.x, dy: origin.y)
            if !drawRect.intersects(rect.insetBy(dx: -40, dy: -24)) { continue }

            switch span.kind {
            case .bulletItem:
                let bodyFont = NSFont.systemFont(ofSize: 15.5)
                let dotSize: CGFloat = 5
                let baselineOffset: CGFloat
                if span.range.location < totalLen {
                    let g = layoutManager.glyphIndexForCharacter(at: span.range.location)
                    baselineOffset = layoutManager.location(forGlyphAt: g).y
                } else {
                    baselineOffset = bodyFont.ascender + 2
                }
                let baselineY = firstDraw.minY + baselineOffset
                let dotY = baselineY - bodyFont.xHeight * 0.52 - dotSize * 0.5
                let dotRect = NSRect(x: origin.x + 8, y: round(dotY), width: dotSize, height: dotSize)
                Theme.nsTextMuted.withAlphaComponent(0.75).setFill()
                NSBezierPath(ovalIn: dotRect).fill()

            case let .orderedItem(_, _, number):
                let numFont = NSFont.monospacedDigitSystemFont(ofSize: 13.5, weight: .medium)
                let label = "\(number)." as NSString
                let attrs: [NSAttributedString.Key: Any] = [
                    .font: numFont,
                    .foregroundColor: Theme.nsTextMuted,
                ]
                let baselineOffset: CGFloat
                if span.range.location < totalLen {
                    let g = layoutManager.glyphIndexForCharacter(at: span.range.location)
                    baselineOffset = layoutManager.location(forGlyphAt: g).y
                } else {
                    baselineOffset = NSFont.systemFont(ofSize: 15.5).ascender + 2
                }
                let baselineY = firstDraw.minY + baselineOffset
                let size = label.size(withAttributes: attrs)
                label.draw(
                    at: NSPoint(x: origin.x + max(0, 21 - size.width), y: round(baselineY - numFont.ascender)),
                    withAttributes: attrs
                )

            case .blockquote:
                let box = NSRect(
                    x: origin.x,
                    y: drawRect.minY - 2,
                    width: max(0, bounds.width - origin.x * 2),
                    height: max(24, drawRect.height + 4)
                )
                Theme.nsQuoteBg.setFill()
                NSBezierPath(roundedRect: box, xRadius: 6, yRadius: 6).fill()
                let bar = NSRect(x: origin.x + 2, y: box.minY + 3, width: 3, height: max(18, box.height - 6))
                Theme.nsAccent.withAlphaComponent(0.82).setFill()
                NSBezierPath(roundedRect: bar, xRadius: 1.5, yRadius: 1.5).fill()

            case let .codeBlock(language):
                let box = NSRect(
                    x: origin.x,
                    y: drawRect.minY - 8,
                    width: max(0, bounds.width - origin.x * 2),
                    height: drawRect.height + 16
                )
                Theme.nsCodeBg.setFill()
                NSBezierPath(roundedRect: box, xRadius: 9, yRadius: 9).fill()
                Theme.nsCodeBorder.setStroke()
                let border = NSBezierPath(roundedRect: box.insetBy(dx: 0.5, dy: 0.5), xRadius: 9, yRadius: 9)
                border.lineWidth = 0.75
                border.stroke()

                if let language, !language.isEmpty {
                    let langAttr: [NSAttributedString.Key: Any] = [
                        .font: NSFont.monospacedSystemFont(ofSize: 10.5, weight: .medium),
                        .foregroundColor: Theme.nsTextMuted,
                    ]
                    let s = language as NSString
                    let sz = s.size(withAttributes: langAttr)
                    s.draw(at: NSPoint(x: box.maxX - sz.width - 10, y: box.minY + 6), withAttributes: langAttr)
                }

            case .paragraph, .heading:
                break
            }
        }

        // 2. Crisp rounded inline code pills (`docsInlineCode`) tightly hugging glyph metrics per wrapped line
        let fullRange = NSRange(location: 0, length: storage.length)
        storage.enumerateAttribute(.docsInlineCode, in: fullRange, options: []) { value, range, _ in
            guard (value as? Bool) == true, range.length > 0 else { return }
            let codeFont = (storage.attribute(.font, at: range.location, effectiveRange: nil) as? NSFont)
                ?? NSFont.monospacedSystemFont(ofSize: 13.5, weight: .regular)
            let glyphRange = layoutManager.glyphRange(forCharacterRange: range, actualCharacterRange: nil)
            let pillHeight = ceil(codeFont.ascender - codeFont.descender + 4.0)

            layoutManager.enumerateEnclosingRects(
                forGlyphRange: glyphRange,
                withinSelectedGlyphRange: NSRange(location: NSNotFound, length: 0),
                in: textContainer
            ) { r, _ in
                let lineGlyph = layoutManager.glyphIndex(for: NSPoint(x: r.minX + 0.5, y: r.midY), in: textContainer)
                let lineFrag = layoutManager.lineFragmentRect(forGlyphAt: lineGlyph, effectiveRange: nil)
                let baselineY = origin.y + lineFrag.minY + layoutManager.location(forGlyphAt: lineGlyph).y
                let pillTop = floor(baselineY - codeFont.ascender - 2.0)
                let pill = NSRect(
                    x: origin.x + r.minX - 3.5,
                    y: pillTop,
                    width: r.width + 7.0,
                    height: pillHeight
                )
                if !pill.intersects(rect.insetBy(dx: -8, dy: -8)) { return }
                Theme.nsCodeBg.setFill()
                NSBezierPath(roundedRect: pill, xRadius: 4.5, yRadius: 4.5).fill()
                Theme.nsCodeBorder.setStroke()
                let stroke = NSBezierPath(roundedRect: pill.insetBy(dx: 0.375, dy: 0.375), xRadius: 4.5, yRadius: 4.5)
                stroke.lineWidth = 0.75
                stroke.stroke()
            }
        }
    }

    func updatePeerCaretLayers(animated: Bool) {
        guard let overlay = caretOverlayLayer, let layoutManager, let textContainer else { return }
        let origin = textContainerOrigin
        let totalLen = string.utf16.count
        let scale = window?.backingScaleFactor ?? NSScreen.main?.backingScaleFactor ?? 2.0

        var activeIds: Set<String> = []
        for caret in peerCarets {
            guard let headLoc = utf16Location(for: caret.head),
                  let anchorLoc = utf16Location(for: caret.anchor)
            else { continue }
            activeIds.insert(caret.id)

            var selRects: [CGRect] = []
            if anchorLoc != headLoc {
                let lo = min(anchorLoc, headLoc)
                let hi = min(max(anchorLoc, headLoc), totalLen)
                if hi > lo {
                    let glyphRange = layoutManager.glyphRange(forCharacterRange: NSRange(location: lo, length: hi - lo), actualCharacterRange: nil)
                    layoutManager.enumerateEnclosingRects(
                        forGlyphRange: glyphRange,
                        withinSelectedGlyphRange: NSRange(location: NSNotFound, length: 0),
                        in: textContainer
                    ) { r, _ in
                        selRects.append(r.offsetBy(dx: origin.x, dy: origin.y))
                    }
                }
            }

            let caretRect = caretBoundingRect(at: headLoc, layoutManager: layoutManager, textContainer: textContainer)
                .offsetBy(dx: origin.x, dy: origin.y)

            let layer: PeerCaretLayer
            if let existing = caretLayers[caret.id] {
                layer = existing
            } else {
                layer = PeerCaretLayer()
                overlay.addSublayer(layer)
                caretLayers[caret.id] = layer
            }
            layer.update(
                name: caret.name,
                colorHex: caret.colorHex,
                caretRect: caretRect,
                selectionRects: selRects,
                scale: scale,
                animated: animated
            )
        }

        for (id, layer) in caretLayers where !activeIds.contains(id) {
            caretLayers.removeValue(forKey: id)
            layer.fadeOutAndRemove()
        }
    }

    private func utf16Location(for pos: YrsXmlResolvedPosition) -> Int? {
        for span in spans {
            if pos.isText, span.textPath == pos.path {
                return span.range.location + min(Int(pos.index), span.range.length)
            }
            if !pos.isText, span.elementPath == pos.path {
                return span.range.location
            }
        }
        return nil
    }

    private func caretBoundingRect(at loc: Int, layoutManager: NSLayoutManager, textContainer: NSTextContainer) -> NSRect {
        let total = string.utf16.count
        if total == 0 {
            return NSRect(x: 0, y: 0, width: 2, height: 22)
        }
        if loc < total {
            let glyphIndex = layoutManager.glyphIndexForCharacter(at: loc)
            let lineRect = layoutManager.lineFragmentRect(forGlyphAt: glyphIndex, effectiveRange: nil)
            let glyphLoc = layoutManager.location(forGlyphAt: glyphIndex)
            return NSRect(x: lineRect.minX + glyphLoc.x, y: lineRect.minY, width: 2, height: lineRect.height)
        }
        let extra = layoutManager.extraLineFragmentRect
        if extra.height > 0 {
            return NSRect(x: extra.minX, y: extra.minY, width: 2, height: extra.height)
        }
        let glyphIndex = layoutManager.glyphIndexForCharacter(at: max(0, total - 1))
        let glyphRect = layoutManager.boundingRect(forGlyphRange: NSRange(location: glyphIndex, length: 1), in: textContainer)
        return NSRect(x: glyphRect.maxX, y: glyphRect.minY, width: 2, height: glyphRect.height)
    }

    override func insertNewline(_ sender: Any?) {
        if onReturnPressed?() == true { return }
        super.insertNewline(sender)
    }

    override func deleteBackward(_ sender: Any?) {
        if onBackspacePressed?() == true { return }
        super.deleteBackward(sender)
    }

    override func performKeyEquivalent(with event: NSEvent) -> Bool {
        if event.modifierFlags.intersection(.deviceIndependentFlagsMask) == .command {
            switch event.charactersIgnoringModifiers?.lowercased() {
            case "b":
                if onFormatShortcut?("bold") == true { return true }
            case "i":
                if onFormatShortcut?("italic") == true { return true }
            case "e":
                if onFormatShortcut?("code") == true { return true }
            default:
                break
            }
        }
        return super.performKeyEquivalent(with: event)
    }

    override func scrollRangeToVisible(_ range: NSRange) {
        guard window?.firstResponder === self else { return }
        super.scrollRangeToVisible(range)
    }

    override func didChangeText() {
        super.didChangeText()
        onContentHeightChange?()
    }
}

// MARK: - SwiftUI Bridge

struct RichTextEditorView: NSViewRepresentable {
    let store: DocsStore
    let doc: YrsXmlFragmentDocument
    let revision: Int
    let editable: Bool
    let peerCarets: [PeerCaret]
    let controller: EditorController

    func makeCoordinator() -> Coordinator {
        Coordinator(store: store, doc: doc, controller: controller)
    }

    func makeNSView(context: Context) -> DocsTextView {
        let tv = DocsTextView()
        tv.isRichText = true
        tv.allowsUndo = false // CRDT owns history across peers, matching web Tiptap config.
        tv.isAutomaticQuoteSubstitutionEnabled = false
        tv.isAutomaticDashSubstitutionEnabled = false
        tv.isAutomaticTextReplacementEnabled = false
        tv.isAutomaticSpellingCorrectionEnabled = false
        tv.drawsBackground = false
        tv.backgroundColor = NSColor.clear
        tv.textContainerInset = NSSize(width: 0, height: 18)
        tv.textContainer?.lineFragmentPadding = 0
        tv.textContainer?.widthTracksTextView = true
        tv.isVerticallyResizable = true
        tv.isHorizontallyResizable = false
        tv.minSize = NSSize(width: 0, height: 220)
        tv.maxSize = NSSize(width: CGFloat.greatestFiniteMagnitude, height: CGFloat.greatestFiniteMagnitude)
        tv.insertionPointColor = Theme.nsAccent
        tv.delegate = context.coordinator

        context.coordinator.textView = tv
        context.coordinator.wireCallbacks(tv)
        context.coordinator.syncFromDocument(force: true)
        return tv
    }

    func updateNSView(_ tv: DocsTextView, context: Context) {
        let coord = context.coordinator
        coord.store = store
        coord.controller = controller
        let docSwitched = coord.doc !== doc
        if docSwitched {
            coord.doc = doc
        }
        tv.isEditable = editable
        tv.isSelectable = true
        tv.peerCarets = peerCarets

        if docSwitched || coord.lastRenderedRevision != revision {
            coord.lastRenderedRevision = revision
            coord.syncFromDocument(force: docSwitched)
        }
    }

    func sizeThatFits(_ proposal: ProposedViewSize, nsView tv: DocsTextView, context: Context) -> CGSize? {
        let width = proposal.width ?? 680
        guard width > 0 else { return CGSize(width: 680, height: 240) }
        if abs(tv.frame.width - width) > 0.5 {
            tv.frame.size.width = width
        }
        let height = tv.measureHeight(for: width)
        tv.cachedContentHeight = height
        return CGSize(width: width, height: height)
    }

    @MainActor
    final class Coordinator: NSObject, NSTextViewDelegate {
        var store: DocsStore
        var doc: YrsXmlFragmentDocument
        var controller: EditorController
        weak var textView: DocsTextView?

        var spans: [EditorBlockSpan] = []
        var lastRenderedRevision = -1
        private var isApplyingModel = false
        private var pendingMarks: [String: SyncbaseValue]?

        init(store: DocsStore, doc: YrsXmlFragmentDocument, controller: EditorController) {
            self.store = store
            self.doc = doc
            self.controller = controller
        }

        func wireCallbacks(_ tv: DocsTextView) {
            tv.onReturnPressed = { [weak self] in self?.handleReturn() ?? false }
            tv.onBackspacePressed = { [weak self] in self?.handleBackspace() ?? false }
            tv.onFormatShortcut = { [weak self] mark in
                self?.toggleMark(mark)
                return true
            }
            tv.onContentHeightChange = { [weak tv] in
                tv?.invalidateIntrinsicContentSize()
            }
            controller.onToggleMark = { [weak self] mark in self?.toggleMark(mark) }
            controller.onToggleBlock = { [weak self] style in self?.toggleBlockStyle(style) }
        }

        // MARK: - Model -> NSTextView Sync (Preserves Relative Cursor Position)

        func syncFromDocument(force: Bool = false) {
            guard let tv = textView, let storage = tv.textStorage else { return }

            // Save local cursor as Yjs RelativePosition before applying remote changes.
            var savedAnchor: [String: Any]?
            var savedHead: [String: Any]?
            if !force {
                let sel = tv.selectedRange()
                if let a = locationToPathAndOffset(sel.location) {
                    savedAnchor = try? doc.relativePositionJSON(path: a.path, index: UInt32(a.offset))
                }
                if let h = locationToPathAndOffset(sel.location + sel.length) {
                    savedHead = try? doc.relativePositionJSON(path: h.path, index: UInt32(h.offset))
                }
            }

            let (attributed, nextSpans) = RichTextRenderer.build(from: doc.nodes)
            isApplyingModel = true
            spans = nextSpans
            tv.spans = nextSpans

            storage.beginEditing()
            storage.setAttributedString(attributed)
            storage.endEditing()

            // Restore selection via resolved Yjs RelativePosition.
            let maxLen = storage.length
            if let savedAnchor, let resolvedA = try? doc.resolveRelativePositionJSON(savedAnchor),
               let locA = resolvedPositionToUTF16(resolvedA)
            {
                let locH = savedHead
                    .flatMap { try? doc.resolveRelativePositionJSON($0) }
                    .flatMap(resolvedPositionToUTF16) ?? locA
                let start = min(max(0, min(locA, locH)), maxLen)
                let end = min(max(start, max(locA, locH)), maxLen)
                tv.setSelectedRange(NSRange(location: start, length: end - start))
            } else if force {
                // Avoid forcing scroll jump on initial load before user clicks into the editor.
                if tv.window?.firstResponder === tv {
                    tv.setSelectedRange(NSRange(location: 0, length: 0))
                }
            } else {
                let cur = tv.selectedRange()
                let loc = min(cur.location, maxLen)
                let len = min(cur.length, maxLen - loc)
                tv.setSelectedRange(NSRange(location: loc, length: len))
            }

            isApplyingModel = false
            tv.needsDisplay = true
            tv.recomputeHeightIfNeeded()
            tv.updatePeerCaretLayers(animated: !force)
            syncTypingAttributes()
            updateToolbarState()
        }

        // MARK: - NSTextView -> Y.XmlFragment CRDT Edits

        func textView(_ textView: NSTextView, shouldChangeTextIn affectedCharRange: NSRange, replacementString: String?) -> Bool {
            if isApplyingModel { return true }
            guard store.isCurrentPageEditable, let replacement = replacementString else { return false }

            // Ensure document has at least one paragraph if completely empty.
            if spans.isEmpty {
                let text = replacement.replacingOccurrences(of: "\r\n", with: "\n")
                let lines = text.split(separator: "\n", omittingEmptySubsequences: false).map(String.init)
                let nodes = lines.map { YrsXmlNode.paragraph($0.isEmpty ? [] : [YrsXmlDelta(insert: $0)]) }
                _ = try? doc.insertNodes(nodes, at: 0)
                syncFromDocument()
                let endLoc = (textView.textStorage?.length ?? 0)
                textView.setSelectedRange(NSRange(location: endLoc, length: 0))
                syncTypingAttributes()
                publishCurrentSelection()
                return false
            }

            let normalized = replacement.replacingOccurrences(of: "\r\n", with: "\n")

            // Fast path: edit strictly inside a single block with no newlines -> character-level CRDT op + incremental NSTextStorage edit!
            if !normalized.contains("\n"), let spanIdx = spanIndexContaining(range: affectedCharRange) {
                let span = spans[spanIdx]
                let localStart = affectedCharRange.location - span.range.location
                let textPath: [UInt32]
                if let existing = span.textPath {
                    textPath = existing
                } else {
                    _ = try? doc.insertNodes([.text(deltas: [])], parentPath: span.elementPath, at: 0)
                    textPath = span.elementPath + [0]
                }

                if affectedCharRange.length > 0 {
                    _ = try? doc.deleteText(path: textPath, at: UInt32(localStart), length: UInt32(affectedCharRange.length))
                }
                if !normalized.isEmpty {
                    let marks = pendingMarks
                    _ = try? doc.insertText(normalized, path: textPath, at: UInt32(localStart), marks: marks)
                }

                let insertedLen = (normalized as NSString).length
                let nextCursor = affectedCharRange.location + insertedLen
                applyIncrementalAndSelect(
                    replacedRange: affectedCharRange,
                    insertedLength: insertedLen,
                    nextSelection: NSRange(location: nextCursor, length: 0)
                )
                return false
            }

            // Multi-block edit or multi-line paste: delete spanned content cleanly, then insert lines.
            applyComplexEdit(affectedRange: affectedCharRange, replacement: normalized)
            return false
        }

        func textViewDidChangeSelection(_ notification: Notification) {
            guard !isApplyingModel else { return }
            pendingMarks = nil
            syncTypingAttributes()
            updateToolbarState()
            publishCurrentSelection()
        }

        private func handleReturn() -> Bool {
            guard store.isCurrentPageEditable, let tv = textView else { return false }
            let sel = tv.selectedRange()
            if spans.isEmpty {
                _ = try? doc.insertNodes([.paragraph()], at: 0)
                rebuildAndSelect(NSRange(location: 0, length: 0))
                return true
            }
            if sel.length > 0 {
                applyComplexEdit(affectedRange: sel, replacement: "\n")
                return true
            }
            guard let idx = spanIndex(at: sel.location) else { return false }
            let span = spans[idx]
            let localOffset = max(0, min(sel.location - span.range.location, span.range.length))

            // Inside a code block, Return inserts a literal newline inside the XmlText.
            if case .codeBlock = span.kind {
                let textPath = ensureTextPath(for: span)
                _ = try? doc.insertText("\n", path: textPath, at: UInt32(localOffset), marks: [:])
                rebuildAndSelect(NSRange(location: sel.location + 1, length: 0))
                return true
            }

            // Empty list item or blockquote: pressing Return exits the list/quote into a paragraph.
            if span.range.length == 0 {
                switch span.kind {
                case let .bulletItem(listPath, itemIndex), let .orderedItem(listPath, itemIndex, _):
                    exitListItem(listPath: listPath, itemIndex: itemIndex)
                    return true
                case let .blockquote(quotePath, paraIndex):
                    exitBlockquote(quotePath: quotePath, paraIndex: paraIndex)
                    return true
                default:
                    break
                }
            }

            // Split current block's deltas at `localOffset`.
            let (_, rightDeltas) = splitDeltas(span.deltas, atUTF16: localOffset)
            let rightLen = span.range.length - localOffset
            if rightLen > 0, let textPath = span.textPath {
                _ = try? doc.deleteText(path: textPath, at: UInt32(localOffset), length: UInt32(rightLen))
            }

            switch span.kind {
            case let .bulletItem(listPath, itemIndex), let .orderedItem(listPath, itemIndex, _):
                let newItem = YrsXmlNode.listItem([.paragraph(rightDeltas)])
                _ = try? doc.insertNodes([newItem], parentPath: listPath, at: itemIndex + 1)
            case let .blockquote(quotePath, paraIndex):
                let newPara = YrsXmlNode.paragraph(rightDeltas)
                _ = try? doc.insertNodes([newPara], parentPath: quotePath, at: paraIndex + 1)
            case .paragraph, .heading:
                let newPara = YrsXmlNode.paragraph(rightDeltas)
                _ = try? doc.insertNodes([newPara], parentPath: [], at: span.topLevelIndex + 1)
            case .codeBlock:
                break
            }

            // Cursor moves to start of the newly created block (current offset + 1 newline).
            rebuildAndSelect(NSRange(location: sel.location + 1, length: 0))
            return true
        }

        private func handleBackspace() -> Bool {
            guard store.isCurrentPageEditable, let tv = textView else { return false }
            let sel = tv.selectedRange()
            guard sel.length == 0, let idx = spanIndex(at: sel.location) else { return false }
            let span = spans[idx]
            guard sel.location == span.range.location else { return false }

            // At offset 0 of a heading/blockquote/codeBlock/listItem: convert to plain paragraph first.
            switch span.kind {
            case .heading, .codeBlock:
                replaceTopLevelBlock(at: span.topLevelIndex, with: .paragraph(span.deltas))
                rebuildAndSelect(NSRange(location: sel.location, length: 0))
                return true
            case let .bulletItem(listPath, itemIndex), let .orderedItem(listPath, itemIndex, _):
                unwrapListItemToParagraph(listPath: listPath, itemIndex: itemIndex, deltas: span.deltas)
                rebuildAndSelect(NSRange(location: sel.location, length: 0))
                return true
            case let .blockquote(quotePath, paraIndex):
                unwrapBlockquotePara(quotePath: quotePath, paraIndex: paraIndex, deltas: span.deltas)
                rebuildAndSelect(NSRange(location: sel.location, length: 0))
                return true
            case .paragraph:
                break
            }

            // Merge paragraph with previous block if one exists.
            guard idx > 0 else { return true }
            let prev = spans[idx - 1]
            let joinCursor = prev.range.location + prev.range.length
            if !span.deltas.isEmpty {
                let prevTextPath = ensureTextPath(for: prev)
                var offset = UInt32(prev.range.length)
                for delta in span.deltas where !delta.insert.isEmpty {
                    _ = try? doc.insertText(delta.insert, path: prevTextPath, at: offset, marks: delta.attrs)
                    offset += UInt32((delta.insert as NSString).length)
                }
            }
            _ = try? doc.deleteChildren(parentPath: [], at: span.topLevelIndex, length: 1)
            rebuildAndSelect(NSRange(location: joinCursor, length: 0))
            return true
        }

        private func applyComplexEdit(affectedRange: NSRange, replacement: String) {
            guard let startIdx = spanIndex(at: affectedRange.location),
                  let endIdx = spanIndex(at: affectedRange.location + affectedRange.length)
            else { return }

            let startSpan = spans[startIdx]
            let endSpan = spans[endIdx]
            let startLocal = max(0, min(affectedRange.location - startSpan.range.location, startSpan.range.length))
            let endLocal = max(0, min((affectedRange.location + affectedRange.length) - endSpan.range.location, endSpan.range.length))

            let (_, tailDeltas) = splitDeltas(endSpan.deltas, atUTF16: endLocal)

            // 1. Delete suffix of startSpan.
            if startIdx == endIdx {
                if endLocal > startLocal, let tp = startSpan.textPath {
                    _ = try? doc.deleteText(path: tp, at: UInt32(startLocal), length: UInt32(endLocal - startLocal))
                }
            } else {
                let suffixLen = startSpan.range.length - startLocal
                if suffixLen > 0, let tp = startSpan.textPath {
                    _ = try? doc.deleteText(path: tp, at: UInt32(startLocal), length: UInt32(suffixLen))
                }
                // Delete spanned blocks in reverse order (top-level safe deletion).
                let topToDelete = Set(spans[(startIdx + 1) ... endIdx].map(\.topLevelIndex))
                    .filter { $0 != startSpan.topLevelIndex }
                    .sorted(by: >)
                for topIdx in topToDelete {
                    _ = try? doc.deleteChildren(parentPath: [], at: topIdx, length: 1)
                }
            }

            // 2. Insert replacement lines.
            let lines = replacement.split(separator: "\n", omittingEmptySubsequences: false).map(String.init)
            let startTextPath = ensureTextPath(for: startSpan)
            if let first = lines.first, !first.isEmpty {
                _ = try? doc.insertText(first, path: startTextPath, at: UInt32(startLocal), marks: [:])
            }

            if lines.count == 1 {
                // Re-attach tail deltas onto startSpan if we merged across blocks.
                if startIdx != endIdx {
                    var offset = UInt32(startLocal + ((lines.first ?? "") as NSString).length)
                    for delta in tailDeltas where !delta.insert.isEmpty {
                        _ = try? doc.insertText(delta.insert, path: startTextPath, at: offset, marks: delta.attrs)
                        offset += UInt32((delta.insert as NSString).length)
                    }
                }
                let nextLoc = affectedRange.location + ((lines.first ?? "") as NSString).length
                rebuildAndSelect(NSRange(location: nextLoc, length: 0))
            } else {
                // Create subsequent paragraphs for additional lines + tail.
                var extraNodes: [YrsXmlNode] = []
                for (i, line) in lines.dropFirst().enumerated() {
                    let isLast = i == lines.count - 2
                    var deltas: [YrsXmlDelta] = line.isEmpty ? [] : [YrsXmlDelta(insert: line)]
                    if isLast { deltas.append(contentsOf: tailDeltas) }
                    extraNodes.append(.paragraph(deltas))
                }
                _ = try? doc.insertNodes(extraNodes, parentPath: [], at: startSpan.topLevelIndex + 1)
                let insertedLen = (replacement as NSString).length
                rebuildAndSelect(NSRange(location: affectedRange.location + insertedLen, length: 0))
            }
        }

        // MARK: - Formatting Actions (Inline Marks & Block Types)

        func toggleMark(_ mark: String) {
            guard store.isCurrentPageEditable, let tv = textView else { return }
            let sel = tv.selectedRange()
            let currentlyOn: Bool
            switch mark {
            case "bold": currentlyOn = controller.isBold
            case "italic": currentlyOn = controller.isItalic
            case "code": currentlyOn = controller.isCode
            default: currentlyOn = false
            }

            if sel.length == 0 {
                var next = pendingMarks ?? currentMarksAtCursor(sel.location)
                next[mark] = currentlyOn ? .null : [:]
                pendingMarks = next
                syncTypingAttributes()
                updateToolbarState()
                return
            }

            let markValue: SyncbaseValue = currentlyOn ? .null : [:]
            for span in spans {
                let intersection = NSIntersectionRange(sel, span.range)
                guard intersection.length > 0, let textPath = span.textPath else { continue }
                let localStart = intersection.location - span.range.location
                _ = try? doc.formatText(path: textPath, at: UInt32(localStart), length: UInt32(intersection.length), marks: [mark: markValue])
            }
            rebuildAndSelect(sel)
        }

        func toggleBlockStyle(_ target: EditorController.BlockStyle) {
            guard store.isCurrentPageEditable, let tv = textView else { return }
            let sel = tv.selectedRange()
            if spans.isEmpty {
                let node = makeBlockNode(style: target, deltas: [])
                _ = try? doc.insertNodes([node], at: 0)
                rebuildAndSelect(NSRange(location: 0, length: 0))
                return
            }
            guard let idx = spanIndex(at: sel.location) else { return }
            let span = spans[idx]
            let nextStyle: EditorController.BlockStyle = (span.style == target) ? .paragraph : target

            switch span.kind {
            case let .bulletItem(listPath, itemIndex), let .orderedItem(listPath, itemIndex, _):
                // If converting a single-item list or unwrapping an item into the new block type:
                if nextStyle == .bulletList || nextStyle == .orderedList {
                    let listNode = doc.nodes[safe: Int(listPath[0])]
                    let items = listNode?.children ?? [.listItem([.paragraph(span.deltas)])]
                    let replacement: YrsXmlNode = nextStyle == .bulletList ? .bulletList(items) : .orderedList(items)
                    replaceTopLevelBlock(at: listPath[0], with: replacement)
                } else {
                    unwrapListItem(listPath: listPath, itemIndex: itemIndex, replacement: makeBlockNode(style: nextStyle, deltas: span.deltas))
                }
            case let .blockquote(quotePath, paraIndex):
                unwrapBlockquote(quotePath: quotePath, paraIndex: paraIndex, replacement: makeBlockNode(style: nextStyle, deltas: span.deltas))
            case .paragraph, .heading, .codeBlock:
                replaceTopLevelBlock(at: span.topLevelIndex, with: makeBlockNode(style: nextStyle, deltas: span.deltas))
            }

            rebuildAndSelect(sel)
        }

        private func makeBlockNode(style: EditorController.BlockStyle, deltas: [YrsXmlDelta]) -> YrsXmlNode {
            switch style {
            case .paragraph:
                .paragraph(deltas)
            case let .heading(lvl):
                .heading(level: lvl, deltas)
            case .bulletList:
                .bulletList([.listItem([.paragraph(deltas)])])
            case .orderedList:
                .orderedList([.listItem([.paragraph(deltas)])])
            case .blockquote:
                .blockquote([.paragraph(deltas)])
            case .codeBlock:
                .codeBlock(text: deltas.map(\.insert).joined())
            }
        }

        // MARK: - Structural Helpers

        private func replaceTopLevelBlock(at index: UInt32, with node: YrsXmlNode) {
            _ = try? doc.deleteChildren(parentPath: [], at: index, length: 1)
            _ = try? doc.insertNodes([node], parentPath: [], at: index)
        }

        private func exitListItem(listPath: [UInt32], itemIndex: UInt32) {
            unwrapListItem(listPath: listPath, itemIndex: itemIndex, replacement: .paragraph())
            rebuildAndSelect(NSRange(location: textView?.selectedRange().location ?? 0, length: 0))
        }

        private func unwrapListItemToParagraph(listPath: [UInt32], itemIndex: UInt32, deltas: [YrsXmlDelta]) {
            unwrapListItem(listPath: listPath, itemIndex: itemIndex, replacement: .paragraph(deltas))
        }

        private func unwrapListItem(listPath: [UInt32], itemIndex: UInt32, replacement: YrsXmlNode) {
            guard let topIdx = listPath.first, let listNode = doc.nodes[safe: Int(topIdx)] else { return }
            let items = listNode.children
            let idx = Int(itemIndex)
            guard idx < items.count else { return }
            let before = Array(items.prefix(idx))
            let after = Array(items.dropFirst(idx + 1))
            let isOrdered = listNode.tag == "orderedList"
            var newBlocks: [YrsXmlNode] = []
            if !before.isEmpty { newBlocks.append(isOrdered ? .orderedList(before) : .bulletList(before)) }
            newBlocks.append(replacement)
            if !after.isEmpty { newBlocks.append(isOrdered ? .orderedList(after) : .bulletList(after)) }
            _ = try? doc.deleteChildren(parentPath: [], at: topIdx, length: 1)
            _ = try? doc.insertNodes(newBlocks, parentPath: [], at: topIdx)
        }

        private func exitBlockquote(quotePath: [UInt32], paraIndex: UInt32) {
            unwrapBlockquote(quotePath: quotePath, paraIndex: paraIndex, replacement: .paragraph())
            rebuildAndSelect(NSRange(location: textView?.selectedRange().location ?? 0, length: 0))
        }

        private func unwrapBlockquotePara(quotePath: [UInt32], paraIndex: UInt32, deltas: [YrsXmlDelta]) {
            unwrapBlockquote(quotePath: quotePath, paraIndex: paraIndex, replacement: .paragraph(deltas))
        }

        private func unwrapBlockquote(quotePath: [UInt32], paraIndex: UInt32, replacement: YrsXmlNode) {
            guard let topIdx = quotePath.first, let quoteNode = doc.nodes[safe: Int(topIdx)] else { return }
            let paras = quoteNode.children
            let idx = Int(paraIndex)
            let before = idx < paras.count ? Array(paras.prefix(idx)) : []
            let after = idx + 1 < paras.count ? Array(paras.dropFirst(idx + 1)) : []
            var newBlocks: [YrsXmlNode] = []
            if !before.isEmpty { newBlocks.append(.blockquote(before)) }
            newBlocks.append(replacement)
            if !after.isEmpty { newBlocks.append(.blockquote(after)) }
            _ = try? doc.deleteChildren(parentPath: [], at: topIdx, length: 1)
            _ = try? doc.insertNodes(newBlocks, parentPath: [], at: topIdx)
        }

        private func ensureTextPath(for span: EditorBlockSpan) -> [UInt32] {
            if let existing = span.textPath { return existing }
            _ = try? doc.insertNodes([.text(deltas: [])], parentPath: span.elementPath, at: 0)
            return span.elementPath + [0]
        }

        private func applyIncrementalAndSelect(replacedRange: NSRange, insertedLength: Int, nextSelection: NSRange) {
            guard let tv = textView, let storage = tv.textStorage else { return }
            let (attributed, nextSpans) = RichTextRenderer.build(from: doc.nodes)
            let expectedLength = storage.length - replacedRange.length + insertedLength
            let canPatchInPlace = expectedLength == attributed.length
                && replacedRange.location + replacedRange.length <= storage.length
                && replacedRange.location + insertedLength <= attributed.length

            isApplyingModel = true
            spans = nextSpans
            tv.spans = nextSpans

            storage.beginEditing()
            if canPatchInPlace {
                let slice = attributed.attributedSubstring(from: NSRange(location: replacedRange.location, length: insertedLength))
                storage.replaceCharacters(in: replacedRange, with: slice)
            } else {
                storage.setAttributedString(attributed)
            }
            storage.endEditing()

            let maxLen = storage.length
            let loc = min(max(0, nextSelection.location), maxLen)
            let len = min(max(0, nextSelection.length), maxLen - loc)
            tv.setSelectedRange(NSRange(location: loc, length: len))
            isApplyingModel = false
            tv.needsDisplay = true
            tv.recomputeHeightIfNeeded()
            tv.updatePeerCaretLayers(animated: true)
            syncTypingAttributes()
            updateToolbarState()
            publishCurrentSelection()
        }

        private func rebuildAndSelect(_ range: NSRange) {
            guard let tv = textView, let storage = tv.textStorage else { return }
            let (attributed, nextSpans) = RichTextRenderer.build(from: doc.nodes)
            isApplyingModel = true
            spans = nextSpans
            tv.spans = nextSpans
            storage.beginEditing()
            storage.setAttributedString(attributed)
            storage.endEditing()
            let maxLen = storage.length
            let loc = min(max(0, range.location), maxLen)
            let len = min(max(0, range.length), maxLen - loc)
            tv.setSelectedRange(NSRange(location: loc, length: len))
            isApplyingModel = false
            tv.needsDisplay = true
            tv.recomputeHeightIfNeeded()
            tv.updatePeerCaretLayers(animated: true)
            syncTypingAttributes()
            updateToolbarState()
            publishCurrentSelection()
        }

        private func syncTypingAttributes() {
            guard let tv = textView else { return }
            let sel = tv.selectedRange()
            guard let idx = spanIndex(at: sel.location) else {
                tv.typingAttributes = RichTextRenderer.baseAttributes(for: .paragraph, isFirst: true)
                return
            }
            let span = spans[idx]
            let base = RichTextRenderer.baseAttributes(for: span.kind, isFirst: idx == 0)
            let marks = pendingMarks ?? currentMarksAtCursor(sel.location)
            tv.typingAttributes = RichTextRenderer.markedAttributes(
                base: base,
                kind: span.kind,
                delta: YrsXmlDelta(insert: "", attrs: marks)
            )
        }

        // MARK: - Selection, Toolbar & Awareness Helpers

        private func spanIndex(at location: Int) -> Int? {
            for (i, span) in spans.enumerated() {
                if location >= span.range.location && location <= span.range.location + span.range.length {
                    return i
                }
            }
            return spans.isEmpty ? nil : spans.count - 1
        }

        private func spanIndexContaining(range: NSRange) -> Int? {
            let end = range.location + range.length
            for (i, span) in spans.enumerated() {
                if range.location >= span.range.location && end <= span.range.location + span.range.length {
                    return i
                }
            }
            return nil
        }

        private func locationToPathAndOffset(_ location: Int) -> (path: [UInt32], offset: Int)? {
            guard let idx = spanIndex(at: location) else { return nil }
            let span = spans[idx]
            if let textPath = span.textPath {
                return (textPath, max(0, min(location - span.range.location, span.range.length)))
            }
            return (span.elementPath, 0)
        }

        private func resolvedPositionToUTF16(_ pos: YrsXmlResolvedPosition) -> Int? {
            for span in spans {
                if pos.isText, span.textPath == pos.path {
                    return span.range.location + min(Int(pos.index), span.range.length)
                }
                if !pos.isText, span.elementPath == pos.path {
                    return span.range.location
                }
            }
            return nil
        }

        private func currentMarksAtCursor(_ location: Int) -> [String: SyncbaseValue] {
            guard let idx = spanIndex(at: location) else { return [:] }
            let span = spans[idx]
            let local = max(0, location - span.range.location)
            var cursor = 0
            for delta in span.deltas {
                let len = (delta.insert as NSString).length
                if local <= cursor + len {
                    return delta.attrs
                }
                cursor += len
            }
            return span.deltas.last?.attrs ?? [:]
        }

        private func updateToolbarState() {
            guard let tv = textView else { return }
            let sel = tv.selectedRange()
            if let idx = spanIndex(at: sel.location) {
                controller.blockStyle = spans[idx].style
            } else {
                controller.blockStyle = .paragraph
            }
            let marks = pendingMarks ?? currentMarksAtCursor(sel.location)
            controller.isBold = marks["bold"] != nil && marks["bold"] != .null
            controller.isItalic = marks["italic"] != nil && marks["italic"] != .null
            controller.isCode = marks["code"] != nil && marks["code"] != .null
        }

        private func publishCurrentSelection() {
            guard let tv = textView else { return }
            let sel = tv.selectedRange()
            guard let a = locationToPathAndOffset(sel.location),
                  let h = locationToPathAndOffset(sel.location + sel.length)
            else { return }
            store.publishCursor(
                anchorPath: a.path,
                anchorIndex: UInt32(a.offset),
                headPath: h.path,
                headIndex: UInt32(h.offset)
            )
        }

        private func splitDeltas(_ deltas: [YrsXmlDelta], atUTF16 offset: Int) -> (left: [YrsXmlDelta], right: [YrsXmlDelta]) {
            var left: [YrsXmlDelta] = []
            var right: [YrsXmlDelta] = []
            var cursor = 0
            for delta in deltas {
                let ns = delta.insert as NSString
                let len = ns.length
                if cursor + len <= offset {
                    left.append(delta)
                } else if cursor >= offset {
                    right.append(delta)
                } else {
                    let cut = offset - cursor
                    let lStr = ns.substring(to: cut)
                    let rStr = ns.substring(from: cut)
                    if !lStr.isEmpty { left.append(YrsXmlDelta(insert: lStr, attrs: delta.attrs)) }
                    if !rStr.isEmpty { right.append(YrsXmlDelta(insert: rStr, attrs: delta.attrs)) }
                }
                cursor += len
            }
            return (left, right)
        }
    }
}

// MARK: - Formatting Toolbar

struct RichTextFormatToolbar: View {
    let controller: EditorController

    var body: some View {
        HStack(spacing: 2) {
            FormatButton(label: "Bold (⌘B)", active: controller.isBold) {
                Text("B").font(.system(size: 13, weight: .bold))
            } action: { controller.toggleMark("bold") }

            FormatButton(label: "Italic (⌘I)", active: controller.isItalic) {
                Text("I").font(.system(size: 13, weight: .medium).italic())
            } action: { controller.toggleMark("italic") }

            FormatButton(label: "Inline Code (⌘E)", active: controller.isCode) {
                Image(systemName: "chevron.left.forwardslash.chevron.right").font(.system(size: 11.5, weight: .medium))
            } action: { controller.toggleMark("code") }

            Divider().frame(height: 15).padding(.horizontal, 4)

            FormatButton(label: "Heading 2", active: controller.blockStyle == .heading(2)) {
                Text("H2").font(.system(size: 11.5, weight: .semibold))
            } action: { controller.toggleBlock(.heading(2)) }

            FormatButton(label: "Heading 3", active: controller.blockStyle == .heading(3)) {
                Text("H3").font(.system(size: 11.5, weight: .semibold))
            } action: { controller.toggleBlock(.heading(3)) }

            Divider().frame(height: 15).padding(.horizontal, 4)

            FormatButton(label: "Bullet List", active: controller.blockStyle == .bulletList) {
                Image(systemName: "list.bullet").font(.system(size: 12.5))
            } action: { controller.toggleBlock(.bulletList) }

            FormatButton(label: "Numbered List", active: controller.blockStyle == .orderedList) {
                Image(systemName: "list.number").font(.system(size: 12.5))
            } action: { controller.toggleBlock(.orderedList) }

            FormatButton(label: "Quote", active: controller.blockStyle == .blockquote) {
                Image(systemName: "text.quote").font(.system(size: 12.5))
            } action: { controller.toggleBlock(.blockquote) }

            FormatButton(label: "Code Block", active: controller.blockStyle == .codeBlock) {
                Image(systemName: "curlybraces").font(.system(size: 12.5))
            } action: { controller.toggleBlock(.codeBlock) }
        }
        .padding(.horizontal, 5)
        .padding(.vertical, 3)
        .background(Theme.sunken, in: RoundedRectangle(cornerRadius: 8))
        .overlay(RoundedRectangle(cornerRadius: 8).strokeBorder(Theme.line, lineWidth: 0.75))
    }
}

private struct FormatButton<Content: View>: View {
    let label: String
    let active: Bool
    @ViewBuilder let content: () -> Content
    let action: () -> Void
    @State private var hovered = false

    var body: some View {
        Button(action: action) {
            content()
                .foregroundStyle(active ? Theme.accent : (hovered ? Theme.textPrimary : Theme.textMuted))
                .frame(minWidth: 27, minHeight: 24)
                .padding(.horizontal, 3)
                .background(
                    RoundedRectangle(cornerRadius: 5.5)
                        .fill(active ? Theme.accentSoft : (hovered ? Theme.hover : Color.clear))
                )
                .animation(.easeOut(duration: 0.14), value: active)
                .animation(.easeOut(duration: 0.12), value: hovered)
        }
        .buttonStyle(TactilePressStyle())
        .help(label)
        .onHover { hovered = $0 }
    }
}

private extension Array {
    subscript(safe index: Int) -> Element? {
        indices.contains(index) ? self[index] : nil
    }
}
