import AppKit
import SwiftUI

/// The web app's design tokens (`packages/ui/src/tokens.stylex.ts`) where they suit a Mac:
/// workflow state colors and the accent. Everything else uses the system's semantic colors.
extension Color {
    static let accentIndigo = Color(hex: "#5e6ad2")

    static let stateBacklog = Color(light: "#a0a4ab", dark: "#6e737b")
    static let stateTodo = Color(light: "#8a8f98", dark: "#b4b8bf")
    static let stateProgress = Color(light: "#e0a800", dark: "#f2c94c")
    static let stateReview = Color(light: "#2f9e66", dark: "#4cb782")
    static let stateDone = Color(light: "#5e6ad2", dark: "#717ce6")
    static let warning = Color(light: "#d9822b", dark: "#f2a65a")
    static let online = Color(light: "#2f9e66", dark: "#4cb782")

    init(hex: String) {
        self.init(nsColor: NSColor(hex: hex))
    }

    init(light: String, dark: String) {
        self.init(nsColor: NSColor(name: nil) { appearance in
            appearance.bestMatch(from: [.darkAqua, .vibrantDark]) != nil ? NSColor(hex: dark) : NSColor(hex: light)
        })
    }
}

extension NSColor {
    convenience init(hex: String) {
        var s = hex.trimmingCharacters(in: .whitespaces)
        if s.hasPrefix("#") { s.removeFirst() }
        let v = UInt64(s, radix: 16) ?? 0x5E6AD2
        self.init(
            srgbRed: CGFloat((v >> 16) & 0xFF) / 255,
            green: CGFloat((v >> 8) & 0xFF) / 255,
            blue: CGFloat(v & 0xFF) / 255,
            alpha: 1
        )
    }
}

extension IssueStatus {
    var color: Color {
        switch self {
        case .backlog, .canceled: .stateBacklog
        case .todo: .stateTodo
        case .inProgress: .stateProgress
        case .inReview: .stateReview
        case .done: .stateDone
        case .triage: .warning
        }
    }
}

/// Linear's workflow state glyph: dashed ring, ring, partial pie, check, cross.
struct StatusIcon: View {
    var status: IssueStatus
    var size: CGFloat = 14

    var body: some View {
        Canvas { ctx, canvas in
            let s = canvas.width / 14
            let ring = Path(ellipseIn: CGRect(x: 1 * s, y: 1 * s, width: 12 * s, height: 12 * s))
            let color = GraphicsContext.Shading.color(status.color)
            switch status {
            case .backlog, .triage:
                ctx.stroke(ring, with: color, style: StrokeStyle(lineWidth: 1.5 * s, dash: [1.4 * s, 1.75 * s]))
            case .todo:
                ctx.stroke(ring, with: color, lineWidth: 1.5 * s)
            case .inProgress, .inReview:
                ctx.stroke(ring, with: color, lineWidth: 1.5 * s)
                let fraction = status == .inProgress ? 0.5 : 0.75
                var pie = Path()
                let center = CGPoint(x: 7 * s, y: 7 * s)
                pie.move(to: center)
                pie.addArc(center: center, radius: 3.6 * s, startAngle: .degrees(-90), endAngle: .degrees(-90 + 360 * fraction), clockwise: false)
                pie.closeSubpath()
                ctx.fill(pie, with: color)
            case .done:
                ctx.fill(Path(ellipseIn: CGRect(x: 0.25 * s, y: 0.25 * s, width: 13.5 * s, height: 13.5 * s)), with: color)
                var check = Path()
                check.move(to: CGPoint(x: 4.4 * s, y: 7.2 * s))
                check.addLine(to: CGPoint(x: 6.2 * s, y: 9 * s))
                check.addLine(to: CGPoint(x: 9.7 * s, y: 5.3 * s))
                ctx.stroke(check, with: .color(.white), style: StrokeStyle(lineWidth: 1.5 * s, lineCap: .round, lineJoin: .round))
            case .canceled:
                ctx.fill(Path(ellipseIn: CGRect(x: 0.25 * s, y: 0.25 * s, width: 13.5 * s, height: 13.5 * s)), with: color)
                var cross = Path()
                cross.move(to: CGPoint(x: 5 * s, y: 5 * s))
                cross.addLine(to: CGPoint(x: 9 * s, y: 9 * s))
                cross.move(to: CGPoint(x: 9 * s, y: 5 * s))
                cross.addLine(to: CGPoint(x: 5 * s, y: 9 * s))
                ctx.stroke(cross, with: .color(.white), style: StrokeStyle(lineWidth: 1.5 * s, lineCap: .round))
            }
        }
        .frame(width: size, height: size)
        .accessibilityLabel(status.label)
    }
}

/// Linear's priority glyph: dashes for none, an exclamation square for urgent, bars otherwise.
struct PriorityIcon: View {
    var priority: IssuePriority
    var size: CGFloat = 14

    var body: some View {
        Canvas { ctx, canvas in
            let s = canvas.width / 14
            switch priority {
            case .none:
                for x in [2.0, 5.75, 9.5] {
                    ctx.fill(Path(roundedRect: CGRect(x: x * s, y: 6.25 * s, width: 2.5 * s, height: 1.5 * s), cornerRadius: 0.6 * s), with: .color(.secondary.opacity(0.6)))
                }
            case .urgent:
                ctx.fill(Path(roundedRect: CGRect(x: 1 * s, y: 1 * s, width: 12 * s, height: 12 * s), cornerRadius: 3 * s), with: .color(.warning))
                var bang = Path()
                bang.move(to: CGPoint(x: 7 * s, y: 3.8 * s))
                bang.addLine(to: CGPoint(x: 7 * s, y: 7.5 * s))
                ctx.stroke(bang, with: .color(.white), style: StrokeStyle(lineWidth: 1.6 * s, lineCap: .round))
                ctx.fill(Path(ellipseIn: CGRect(x: 6.05 * s, y: 8.95 * s, width: 1.9 * s, height: 1.9 * s)), with: .color(.white))
            default:
                let filled = priority == .high ? 3 : priority == .medium ? 2 : 1
                for i in 0 ..< 3 {
                    let rect = CGRect(x: (1.5 + Double(i) * 4) * s, y: (9 - Double(i) * 3) * s, width: 3 * s, height: (3.5 + Double(i) * 3) * s)
                    ctx.fill(Path(roundedRect: rect, cornerRadius: 0.8 * s), with: .color(.secondary.opacity(i < filled ? 1 : 0.28)))
                }
            }
        }
        .frame(width: size, height: size)
        .accessibilityLabel(priority.label)
    }
}

/// A user's initials on their color.
struct Avatar: View {
    var name: String
    var color: String
    var size: CGFloat = 20

    var body: some View {
        Circle()
            .fill(Color(hex: color).gradient)
            .overlay {
                Text(initials)
                    .font(.system(size: size * 0.42, weight: .semibold))
                    .foregroundStyle(.white)
            }
            .frame(width: size, height: size)
            .help(name)
    }

    private var initials: String {
        let parts = name.split(whereSeparator: { $0 == " " || $0 == "." || $0 == "_" || $0 == "-" })
        let letters = parts.prefix(2).compactMap(\.first)
        return String(letters.isEmpty ? Array(name.prefix(1)) : letters).uppercased()
    }
}

/// An empty avatar slot: a dashed circle, for unassigned issues.
struct EmptyAvatar: View {
    var size: CGFloat = 20

    var body: some View {
        Circle()
            .strokeBorder(.tertiary, style: StrokeStyle(lineWidth: 1, dash: [2, 2]))
            .frame(width: size, height: size)
            .help("Unassigned")
    }
}

/// A team's letter on its color, as in the web sidebar.
struct TeamBadge: View {
    var team: Team
    var size: CGFloat = 18

    var body: some View {
        RoundedRectangle(cornerRadius: size * 0.28, style: .continuous)
            .fill(Color(hex: team.color).gradient)
            .overlay {
                Text(team.name.prefix(1).uppercased())
                    .font(.system(size: size * 0.55, weight: .bold))
                    .foregroundStyle(.white)
            }
            .frame(width: size, height: size)
    }
}

private let labelTints = ["#eb5757", "#f2994a", "#f2c94c", "#4cb782", "#26b5ce", "#5e6ad2", "#bb87fc", "#e57fbe"]

/// A label's tint: the web's hash of its name, so a label has the same color everywhere.
func labelTint(_ label: String) -> Color {
    var h: UInt32 = 0
    for unit in label.utf16 { h = h &* 31 &+ UInt32(unit) }
    return Color(hex: labelTints[Int(h % UInt32(labelTints.count))])
}

/// A label chip: a colored dot and the name in a capsule.
struct LabelChip: View {
    var label: String

    var body: some View {
        HStack(spacing: 5) {
            Circle().fill(labelTint(label)).frame(width: 7, height: 7)
            Text(label).lineLimit(1)
        }
        .font(.system(size: 11))
        .foregroundStyle(.secondary)
        .padding(.horizontal, 7)
        .padding(.vertical, 2)
        .background(Capsule().strokeBorder(.quaternary))
        .fixedSize()
    }
}

/// The Syncbase mark: two offset arcs meeting on the accent.
struct SyncbaseMark: View {
    var size: CGFloat = 20

    var body: some View {
        Canvas { ctx, canvas in
            let s = canvas.width / 18
            ctx.fill(Path(roundedRect: CGRect(x: 0, y: 0, width: 18 * s, height: 18 * s), cornerRadius: 5 * s), with: .color(.accentIndigo))
            var arcs = Path()
            arcs.addArc(center: CGPoint(x: 9 * s, y: 9 * s), radius: 3.9 * s, startAngle: .degrees(160), endAngle: .degrees(305), clockwise: false)
            arcs.move(to: CGPoint(x: 12.8 * s, y: 7.6 * s))
            arcs.addArc(center: CGPoint(x: 9 * s, y: 9 * s), radius: 3.9 * s, startAngle: .degrees(-20), endAngle: .degrees(125), clockwise: false)
            ctx.stroke(arcs, with: .color(.white), style: StrokeStyle(lineWidth: 1.6 * s, lineCap: .round))
            ctx.fill(Path(ellipseIn: CGRect(x: 11.3 * s, y: 5.3 * s, width: 2.2 * s, height: 2.2 * s)), with: .color(.white))
            ctx.fill(Path(ellipseIn: CGRect(x: 4.5 * s, y: 10.5 * s, width: 2.2 * s, height: 2.2 * s)), with: .color(.white))
        }
        .frame(width: size, height: size)
    }
}

func estimateLabel(_ estimate: Double) -> String {
    estimate.rounded() == estimate ? String(Int(estimate)) : String(format: "%.1f", estimate)
}
