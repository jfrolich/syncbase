import AppKit
import SwiftUI

/// Adaptive light/dark palette tuned for native macOS editorial craft.
enum Theme {
    // Surfaces
    static let canvas = dynamic(light: 0xFFFFFF, dark: 0x16171A)
    static let sidebar = dynamic(light: 0xF5F6F9, dark: 0x1C1D21)
    static let sunken = dynamic(light: 0xF3F4F8, dark: 0x202228)
    static let elevated = dynamic(light: 0xFFFFFF, dark: 0x24262E)
    static let hover = dynamic(light: 0xECEEF4, dark: 0x292B34)
    static let active = dynamic(light: 0xE6E9F8, dark: 0x2E3249)
    static let line = dynamic(light: 0xE7E9F0, dark: 0x2B2D36)
    static let lineStrong = dynamic(light: 0xD4D8E2, dark: 0x3A3D4A)

    // Typography
    static let textPrimary = dynamic(light: 0x141519, dark: 0xF3F4F8)
    static let textSecondary = dynamic(light: 0x343841, dark: 0xCFD4DF)
    static let textMuted = dynamic(light: 0x676D7A, dark: 0x949BA9)
    static let textFaint = dynamic(light: 0x8E95A3, dark: 0x69707E)

    // Semantic Accents
    static let accent = dynamic(light: 0x5662CE, dark: 0x818BF5)
    static let accentSoft = dynamic(light: 0xEEF0FD, dark: 0x242844)
    static let success = dynamic(light: 0x27935D, dark: 0x4CC087)
    static let warning = dynamic(light: 0xD47B24, dark: 0xF3A95E)
    static let danger = dynamic(light: 0xDF4247, dark: 0xF35A5F)
    static let purple = dynamic(light: 0x763AE8, dark: 0xAA8FFA)

    // AppKit NSColors for NSTextView / Core Animation
    static let nsCanvas = dynamicNS(light: 0xFFFFFF, dark: 0x16171A)
    static let nsTextPrimary = dynamicNS(light: 0x141519, dark: 0xF3F4F8)
    static let nsTextSecondary = dynamicNS(light: 0x30343D, dark: 0xD2D6E0)
    static let nsTextMuted = dynamicNS(light: 0x676D7A, dark: 0x959CA9)
    static let nsCodeBg = dynamicNS(light: 0xF1F3F9, dark: 0x252833)
    static let nsCodeBorder = dynamicNS(light: 0xE0E3EE, dark: 0x383C4C)
    static let nsCodeText = dynamicNS(light: 0x2B3040, dark: 0xE4E7F2)
    static let nsQuoteBg = dynamicNS(light: 0xF7F8FC, dark: 0x1E2028)
    static let nsAccent = dynamicNS(light: 0x5662CE, dark: 0x818BF5)

    // Motion curves
    static let springSnappy = Animation.spring(response: 0.24, dampingFraction: 0.86)
    static let springSmooth = Animation.spring(response: 0.32, dampingFraction: 0.86)
    static let springGentle = Animation.spring(response: 0.38, dampingFraction: 0.88)

    static func dynamic(light: UInt32, dark: UInt32) -> Color {
        Color(nsColor: dynamicNS(light: light, dark: dark))
    }

    static func dynamicNS(light: UInt32, dark: UInt32) -> NSColor {
        NSColor(name: nil) { appearance in
            let hex = appearance.bestMatch(from: [.aqua, .darkAqua]) == .darkAqua ? dark : light
            return NSColor(
                srgbRed: CGFloat((hex >> 16) & 0xFF) / 255,
                green: CGFloat((hex >> 8) & 0xFF) / 255,
                blue: CGFloat(hex & 0xFF) / 255,
                alpha: 1
            )
        }
    }
}

extension Color {
    init(hex: String) {
        self.init(nsColor: NSColor(hex: hex))
    }
}

extension NSColor {
    convenience init(hex: String) {
        let cleaned = hex.trimmingCharacters(in: CharacterSet.alphanumerics.inverted)
        var value: UInt64 = 0
        Scanner(string: cleaned).scanHexInt64(&value)
        let r = CGFloat((value >> 16) & 0xFF) / 255
        let g = CGFloat((value >> 8) & 0xFF) / 255
        let b = CGFloat(value & 0xFF) / 255
        self.init(srgbRed: r, green: g, blue: b, alpha: 1)
    }
}

// MARK: - Native macOS Vibrancy Material

struct VisualEffectBackground: NSViewRepresentable {
    var material: NSVisualEffectView.Material = .sidebar
    var blendingMode: NSVisualEffectView.BlendingMode = .behindWindow

    func makeNSView(context: Context) -> NSVisualEffectView {
        let view = NSVisualEffectView()
        view.material = material
        view.blendingMode = blendingMode
        view.state = .followsWindowActiveState
        return view
    }

    func updateNSView(_ view: NSVisualEffectView, context: Context) {
        view.material = material
        view.blendingMode = blendingMode
    }
}

// MARK: - Wrapping Flow Layout (for tag chips)

struct FlowLayout: Layout {
    var spacing: CGFloat = 6
    var lineSpacing: CGFloat = 6

    func sizeThatFits(proposal: ProposedViewSize, subviews: Subviews, cache: inout ()) -> CGSize {
        let maxWidth = proposal.width ?? .greatestFiniteMagnitude
        var x: CGFloat = 0
        var y: CGFloat = 0
        var rowHeight: CGFloat = 0
        var maxX: CGFloat = 0

        for subview in subviews {
            let size = subview.sizeThatFits(.unspecified)
            if x > 0 && x + size.width > maxWidth {
                x = 0
                y += rowHeight + lineSpacing
                rowHeight = 0
            }
            maxX = max(maxX, x + size.width)
            x += size.width + spacing
            rowHeight = max(rowHeight, size.height)
        }
        return CGSize(width: proposal.width ?? maxX, height: y + rowHeight)
    }

    func placeSubviews(in bounds: CGRect, proposal: ProposedViewSize, subviews: Subviews, cache: inout ()) {
        var x = bounds.minX
        var y = bounds.minY
        var rowHeight: CGFloat = 0

        for subview in subviews {
            let size = subview.sizeThatFits(.unspecified)
            if x > bounds.minX && x + size.width > bounds.maxX {
                x = bounds.minX
                y += rowHeight + lineSpacing
                rowHeight = 0
            }
            subview.place(at: CGPoint(x: x, y: y), proposal: ProposedViewSize(size))
            x += size.width + spacing
            rowHeight = max(rowHeight, size.height)
        }
    }
}

// MARK: - Shared UI Primitives

struct Avatar: View {
    let person: Person
    var size: CGFloat = 22

    var body: some View {
        Text(person.initials)
            .font(.system(size: size * 0.42, weight: .semibold, design: .rounded))
            .foregroundStyle(.white)
            .frame(width: size, height: size)
            .background(person.color.gradient, in: Circle())
            .overlay(Circle().strokeBorder(Color.white.opacity(0.18), lineWidth: 0.5))
            .help(person.name)
    }
}

struct StatusDot: View {
    let status: String

    var tone: Color {
        switch status {
        case "published": Theme.success
        case "draft": Theme.warning
        default: Theme.textFaint
        }
    }

    var body: some View {
        Circle()
            .fill(tone)
            .frame(width: 7, height: 7)
    }
}

struct StatusBadge: View {
    let status: String

    var tone: Color {
        switch status {
        case "published": Theme.success
        case "draft": Theme.warning
        default: Theme.textMuted
        }
    }

    var body: some View {
        HStack(spacing: 5) {
            StatusDot(status: status)
            Text(status.capitalized)
                .font(.system(size: 12, weight: .medium))
                .foregroundStyle(Theme.textPrimary)
        }
        .padding(.horizontal, 9)
        .padding(.vertical, 4)
        .background(tone.opacity(0.13), in: Capsule())
        .overlay(Capsule().strokeBorder(tone.opacity(0.26), lineWidth: 0.75))
        .fixedSize()
    }
}

struct Keycap: View {
    let text: String
    init(_ text: String) { self.text = text }

    var body: some View {
        Text(text)
            .font(.system(size: 10.5, weight: .medium, design: .rounded))
            .foregroundStyle(Theme.textMuted)
            .padding(.horizontal, 5)
            .frame(minWidth: 18, minHeight: 17)
            .background(RoundedRectangle(cornerRadius: 4).fill(Theme.elevated))
            .overlay(RoundedRectangle(cornerRadius: 4).strokeBorder(Theme.lineStrong.opacity(0.9), lineWidth: 0.75))
            .shadow(color: .black.opacity(0.06), radius: 0.5, y: 0.5)
    }
}

/// Subtle tactile press feel for buttons.
struct TactilePressStyle: ButtonStyle {
    func makeBody(configuration: Configuration) -> some View {
        configuration.label
            .scaleEffect(configuration.isPressed ? 0.96 : 1.0)
            .animation(.spring(response: 0.18, dampingFraction: 0.78), value: configuration.isPressed)
    }
}

func timeAgo(_ timestampMs: Double) -> String {
    guard timestampMs > 0 else { return "just now" }
    let sec = max(1, Int((Date().timeIntervalSince1970 * 1000 - timestampMs) / 1000))
    if sec < 60 { return "just now" }
    let m = sec / 60
    if m < 60 { return "\(m)m ago" }
    let h = m / 60
    if h < 24 { return "\(h)h ago" }
    return "\(h / 24)d ago"
}

func webURL(_ room: URL, pageId: String? = nil, as user: String) -> URL {
    var base = room
    if let pageId, !pageId.isEmpty {
        base = base.appendingPathComponent("page/\(pageId)")
    }
    var c = URLComponents(url: base, resolvingAgainstBaseURL: false)
    c?.queryItems = [URLQueryItem(name: "user", value: user)]
    return c?.url ?? base
}
