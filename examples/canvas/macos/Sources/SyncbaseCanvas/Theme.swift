import AppKit
import SwiftUI

/// The web app's palette (`@syncbase/ui` tokens and `nodes.tsx`), light and dark.
extension Color {
    init(hex: UInt32, alpha: Double = 1) {
        self.init(
            .sRGB,
            red: Double((hex >> 16) & 0xFF) / 255,
            green: Double((hex >> 8) & 0xFF) / 255,
            blue: Double(hex & 0xFF) / 255,
            opacity: alpha
        )
    }

    /// A color that follows the window's appearance.
    init(light: Color, dark: Color) {
        self.init(nsColor: NSColor(name: nil) { appearance in
            appearance.bestMatch(from: [.darkAqua, .aqua]) == .darkAqua ? NSColor(dark) : NSColor(light)
        })
    }

    init(hexString: String) {
        let s = hexString.trimmingCharacters(in: CharacterSet(charactersIn: "#"))
        self.init(hex: UInt32(s, radix: 16) ?? 0x5E6AD2)
    }

    static let canvasBackground = Color(light: Color(hex: 0xF5F5F6), dark: Color(hex: 0x0B0C0D))
    static let raised = Color(light: .white, dark: Color(hex: 0x1A1B1D))
    static let ink = Color(light: Color(hex: 0x1B1C1F), dark: Color(hex: 0xEEEFF1))
    static let inkSecondary = Color(light: Color(hex: 0x3C3F45), dark: Color(hex: 0xC9CCD1))
    static let inkMuted = Color(light: Color(hex: 0x6B6F76), dark: Color(hex: 0x8A8F98))
    static let inkFaint = Color(light: Color(hex: 0x9A9EA6), dark: Color(hex: 0x5D6168))
    static let borderStrong = Color(light: Color(hex: 0x0F1014, alpha: 0.13), dark: Color(hex: 0xFFFFFF, alpha: 0.11))
    static let gridDot = Color(light: Color(hex: 0x0F1014, alpha: 0.2), dark: Color(hex: 0xFFFFFF, alpha: 0.13))
    static let gridLine = Color(light: Color(hex: 0x0F1014, alpha: 0.06), dark: Color(hex: 0xFFFFFF, alpha: 0.05))
    static let connector = Color(light: Color(hex: 0x9A9EA6), dark: Color(hex: 0x6E737B))
    static let canvasAccent = Color(hex: 0x5E6AD2)
    static let accentSoft = Color(light: Color(hex: 0x5E6AD2, alpha: 0.1), dark: Color(hex: 0x717CE6, alpha: 0.16))
    static let stickyInk = Color(hex: 0x2A2614)
    static let aiGradient = LinearGradient(
        colors: [Color(hex: 0x7C5CFF), Color(hex: 0x5E6AD2), Color(hex: 0xE7508A)],
        startPoint: .topLeading, endPoint: .bottomTrailing
    )
}

enum NodeColor: String, CaseIterable, Identifiable {
    case yellow, orange, pink, violet, blue, green, gray
    var id: String { rawValue }

    /// Saturated tint: card stripes, frame labels, swatches.
    var accent: Color {
        switch self {
        case .yellow: Color(hex: 0xE4B200)
        case .orange: Color(hex: 0xF08C2E)
        case .pink: Color(hex: 0xE7508A)
        case .violet: Color(hex: 0x7C5CFF)
        case .blue: Color(hex: 0x2F80ED)
        case .green: Color(hex: 0x2F9E66)
        case .gray: Color(hex: 0x8A8F98)
        }
    }

    var stickyFill: Color {
        switch self {
        case .yellow: Color(light: Color(hex: 0xFFE58F), dark: Color(hex: 0xF0D060))
        case .orange: Color(light: Color(hex: 0xFFCB94), dark: Color(hex: 0xF2A764))
        case .pink: Color(light: Color(hex: 0xFFC0D6), dark: Color(hex: 0xEF91B5))
        case .violet: Color(light: Color(hex: 0xDCD0FF), dark: Color(hex: 0xB4A2FA))
        case .blue: Color(light: Color(hex: 0xBFE0FF), dark: Color(hex: 0x8BBCF3))
        case .green: Color(light: Color(hex: 0xC4EFD2), dark: Color(hex: 0x8BD3A4))
        case .gray: Color(light: Color(hex: 0xE6E6EA), dark: Color(hex: 0xC3C4CC))
        }
    }

    var frameTint: Color { accent.opacity(0.065) }
    var label: String { rawValue.capitalized }
}

/// Demo people (the web app's user switcher). Any other handle gets a color from its name.
struct Person: Hashable, Identifiable {
    let handle: String
    let name: String
    let colorHex: String
    var id: String { handle }
    var color: Color { Color(hexString: colorHex) }
    var firstName: String { String(name.split(separator: " ").first ?? Substring(name)) }
    var initial: String { String(name.prefix(1)).uppercased() }

    static let demo: [Person] = [
        Person(handle: "ada", name: "Ada Lovelace", colorHex: "#7c5cff"),
        Person(handle: "ben", name: "Ben Okafor", colorHex: "#0ea5a4"),
        Person(handle: "chloe", name: "Chloe Martin", colorHex: "#f0517a"),
        Person(handle: "dev", name: "Dev Patel", colorHex: "#f59e0b"),
    ]
    private static let extra = ["#3b82f6", "#22c55e", "#e11d48", "#a855f7", "#14b8a6", "#f97316"]

    static func forHandle(_ handle: String) -> Person {
        if let known = demo.first(where: { $0.handle == handle }) { return known }
        var h: UInt32 = 0
        for ch in handle.unicodeScalars { h = h &* 31 &+ ch.value }
        return Person(handle: handle, name: handle.prefix(1).uppercased() + handle.dropFirst(), colorHex: extra[Int(h % UInt32(extra.count))])
    }
}

/// A round initial in a person's color.
struct Avatar: View {
    let name: String
    let color: Color
    var size: CGFloat = 22

    var body: some View {
        Text(String(name.prefix(1)).uppercased())
            .font(.system(size: size * 0.48, weight: .semibold))
            .foregroundStyle(.white)
            .frame(width: size, height: size)
            .background(Circle().fill(color.gradient))
    }
}
