import AppKit
import SwiftUI

/// Adaptive light/dark palette matching the Docs web app's design tokens.
enum Theme {
    static let canvas = dynamic(light: 0xFFFFFF, dark: 0x191A1D)
    static let sidebar = dynamic(light: 0xF7F8FA, dark: 0x1F2024)
    static let sunken = dynamic(light: 0xF4F5F7, dark: 0x222428)
    static let elevated = dynamic(light: 0xFFFFFF, dark: 0x26282E)
    static let hover = dynamic(light: 0xEEEFF2, dark: 0x2B2D34)
    static let active = dynamic(light: 0xE7E9F4, dark: 0x31344A)
    static let line = dynamic(light: 0xE6E8EC, dark: 0x2F3138)
    static let lineStrong = dynamic(light: 0xD2D5DC, dark: 0x3E414B)

    static let textPrimary = dynamic(light: 0x17181C, dark: 0xF3F4F6)
    static let textSecondary = dynamic(light: 0x3C4049, dark: 0xD1D5DB)
    static let textMuted = dynamic(light: 0x6B707B, dark: 0x9CA3AF)
    static let textFaint = dynamic(light: 0x8F95A1, dark: 0x6E7480)

    static let accent = dynamic(light: 0x5E6AD2, dark: 0x7C86F0)
    static let accentSoft = dynamic(light: 0xEEF0FC, dark: 0x262A44)
    static let success = dynamic(light: 0x2F9E66, dark: 0x4CB782)
    static let warning = dynamic(light: 0xD9822B, dark: 0xF2A65A)
    static let danger = dynamic(light: 0xE5484D, dark: 0xF2555A)
    static let purple = dynamic(light: 0x7C3AED, dark: 0xA78BFA)

    static let nsCanvas = dynamicNS(light: 0xFFFFFF, dark: 0x191A1D)
    static let nsTextPrimary = dynamicNS(light: 0x17181C, dark: 0xF3F4F6)
    static let nsTextSecondary = dynamicNS(light: 0x353942, dark: 0xD4D7DF)
    static let nsTextMuted = dynamicNS(light: 0x6B707B, dark: 0x9CA3AF)
    static let nsCodeBg = dynamicNS(light: 0xF2F3F7, dark: 0x282A32)
    static let nsCodeBorder = dynamicNS(light: 0xE2E4EB, dark: 0x393C47)
    static let nsAccent = dynamicNS(light: 0x5E6AD2, dark: 0x7C86F0)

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

struct Avatar: View {
    let person: Person
    var size: CGFloat = 22

    var body: some View {
        Text(person.initials)
            .font(.system(size: size * 0.42, weight: .semibold))
            .foregroundStyle(.white)
            .frame(width: size, height: size)
            .background(person.color.gradient, in: Circle())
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
        .background(tone.opacity(0.12), in: Capsule())
        .overlay(Capsule().strokeBorder(tone.opacity(0.24), lineWidth: 0.75))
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
            .background(RoundedRectangle(cornerRadius: 4).fill(Theme.canvas))
            .overlay(RoundedRectangle(cornerRadius: 4).strokeBorder(Theme.lineStrong, lineWidth: 0.75))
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
