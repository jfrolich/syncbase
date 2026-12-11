import AppKit
import SwiftUI

/// The app's palette: a Numbers-like sheet in light and dark, with the web app's indigo as accent.
enum Theme {
    /// The sheet's paper.
    static let canvas = Color(nsColor: .textBackgroundColor)
    /// Header and totals rows.
    static let sunken = dynamic(light: 0xF6F6F8, dark: 0x252528)
    /// Hover, tags, and empty bar tracks.
    static let shade = dynamic(light: 0xF1F1F4, dark: 0x2C2C30)
    /// The FY total column.
    static let totalColumn = dynamic(light: 0xFAFAFC, dark: 0x222225)
    static let line = dynamic(light: 0xE8E8EC, dark: 0x323236)
    static let lineStrong = dynamic(light: 0xD3D3D9, dark: 0x45454B)
    static let success = dynamic(light: 0x2E9D63, dark: 0x4CC283)
    static let danger = dynamic(light: 0xE0383E, dark: 0xFF6166)
    static let warning = dynamic(light: 0xD27A1F, dark: 0xF5A55A)
    static let accentText = dynamic(light: 0x4651C4, dark: 0xA7AEF5)

    /// Springs shared by the sheet, so everything moves alike.
    static let glide = Animation.spring(response: 0.22, dampingFraction: 0.86)
    static let settle = Animation.spring(response: 0.42, dampingFraction: 0.82)

    static func dynamic(light: UInt32, dark: UInt32) -> Color { Color(nsColor: nsDynamic(light: light, dark: dark)) }

    static func nsDynamic(light: UInt32, dark: UInt32) -> NSColor {
        NSColor(name: nil) { appearance in
            let hex = appearance.bestMatch(from: [.aqua, .darkAqua]) == .darkAqua ? dark : light
            return NSColor(
                srgbRed: CGFloat((hex >> 16) & 0xFF) / 255, green: CGFloat((hex >> 8) & 0xFF) / 255,
                blue: CGFloat(hex & 0xFF) / 255, alpha: 1
            )
        }
    }
}

/// A one-pixel rule, crisp on Retina.
struct Hairline: View {
    var vertical = false
    var color = Theme.line
    @Environment(\.displayScale) private var scale

    var body: some View {
        color.frame(width: vertical ? 1 / scale : nil, height: vertical ? nil : 1 / scale)
    }
}

/// A person's initials on their color.
struct Avatar: View {
    let person: Person
    var size: CGFloat = 18

    var body: some View {
        Text(person.initials)
            .font(.system(size: size * 0.4, weight: .semibold, design: .rounded))
            .foregroundStyle(.white)
            .frame(width: size, height: size)
            .background(person.color.gradient, in: Circle())
            .overlay(Circle().strokeBorder(.white.opacity(0.18), lineWidth: 0.5))
            .help(person.name)
    }
}

/// `● Approved`.
struct StatusPill: View {
    let status: String

    static func tone(_ status: String) -> Color {
        switch status {
        case "approved": Theme.success
        case "flagged": Theme.danger
        default: Color.secondary
        }
    }

    var body: some View {
        let tone = Self.tone(status)
        HStack(spacing: 5) {
            Circle().fill(tone).frame(width: 6, height: 6)
            Text(status.capitalized)
        }
        .font(.system(size: 11.5, weight: .medium))
        .foregroundStyle(tone)
        .padding(.leading, 7)
        .padding(.trailing, 8)
        .padding(.vertical, 2.5)
        .background(tone.opacity(0.12), in: Capsule())
    }
}

/// A keycap in the shortcut hints.
struct Keycap: View {
    let text: String
    init(_ text: String) { self.text = text }

    var body: some View {
        Text(text)
            .font(.system(size: 10, weight: .medium))
            .padding(.horizontal, 4)
            .frame(minWidth: 16, minHeight: 15)
            .background(RoundedRectangle(cornerRadius: 3.5).fill(.background))
            .overlay(RoundedRectangle(cornerRadius: 3.5).strokeBorder(Theme.lineStrong, lineWidth: 0.5))
            .shadow(color: .black.opacity(0.06), radius: 0, y: 0.5)
    }
}

// MARK: - Menu images

/// Small images for the native pop-up menus of enum cells.
enum MenuImage {
    static func dot(_ color: Color, size: CGFloat = 8) -> NSImage {
        NSImage(size: NSSize(width: 16, height: 16), flipped: false) { _ in
            NSColor(color).setFill()
            NSBezierPath(ovalIn: NSRect(x: (16 - size) / 2, y: (16 - size) / 2, width: size, height: size)).fill()
            return true
        }
    }

    static func avatar(_ p: Person) -> NSImage {
        NSImage(size: NSSize(width: 18, height: 18), flipped: false) { rect in
            NSColor(p.color).setFill()
            NSBezierPath(ovalIn: rect).fill()
            let text = NSAttributedString(string: p.initials, attributes: [
                .font: NSFont.systemFont(ofSize: 7.5, weight: .semibold), .foregroundColor: NSColor.white,
            ])
            let s = text.size()
            text.draw(at: NSPoint(x: (rect.width - s.width) / 2, y: (rect.height - s.height) / 2))
            return true
        }
    }

    static func symbol(_ name: String) -> NSImage? {
        NSImage(systemSymbolName: name, accessibilityDescription: nil)?
            .withSymbolConfiguration(.init(pointSize: 12, weight: .regular))
    }
}
