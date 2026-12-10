import AppKit
import SwiftUI

/// The web app's palette, as light and dark macOS colors.
enum Theme {
    static let canvas = dynamic(light: 0xFFFFFF, dark: 0x1C1D20)
    static let sunken = dynamic(light: 0xF7F8F9, dark: 0x232428)
    static let shade = dynamic(light: 0xF3F4F6, dark: 0x27292D)
    static let line = dynamic(light: 0xE7E8EB, dark: 0x303237)
    static let lineStrong = dynamic(light: 0xD4D6DB, dark: 0x3C3F45)
    static let success = dynamic(light: 0x2F9E66, dark: 0x4CB782)
    static let danger = dynamic(light: 0xE5484D, dark: 0xF2555A)
    static let warning = dynamic(light: 0xD9822B, dark: 0xF2A65A)
    static let accentText = dynamic(light: 0x4A55C2, dark: 0x9EA6F0)

    static func dynamic(light: UInt32, dark: UInt32) -> Color {
        Color(nsColor: NSColor(name: nil) { appearance in
            let hex = appearance.bestMatch(from: [.aqua, .darkAqua]) == .darkAqua ? dark : light
            return NSColor(
                srgbRed: CGFloat((hex >> 16) & 0xFF) / 255, green: CGFloat((hex >> 8) & 0xFF) / 255,
                blue: CGFloat(hex & 0xFF) / 255, alpha: 1
            )
        })
    }
}

/// A person's initials on their color.
struct Avatar: View {
    let person: Person
    var size: CGFloat = 18

    var body: some View {
        Text(person.initials)
            .font(.system(size: size * 0.42, weight: .semibold))
            .foregroundStyle(.white)
            .frame(width: size, height: size)
            .background(person.color.gradient, in: Circle())
            .help(person.name)
    }
}

/// `● Approved`.
struct StatusPill: View {
    let status: String

    var tone: Color {
        switch status {
        case "approved": Theme.success
        case "flagged": Theme.danger
        default: .secondary
        }
    }

    var body: some View {
        HStack(spacing: 5) {
            Circle().fill(tone).frame(width: 6, height: 6)
            Text(status.capitalized)
        }
        .font(.system(size: 12, weight: .medium))
        .foregroundStyle(tone)
        .padding(.horizontal, 8)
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
            .font(.system(size: 10.5, weight: .medium, design: .rounded))
            .padding(.horizontal, 4)
            .frame(minWidth: 17, minHeight: 16)
            .background(RoundedRectangle(cornerRadius: 4).fill(Theme.canvas))
            .overlay(RoundedRectangle(cornerRadius: 4).strokeBorder(Theme.lineStrong))
    }
}
