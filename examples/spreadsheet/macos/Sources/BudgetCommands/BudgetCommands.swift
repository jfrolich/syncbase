import Foundation
import Syncbase

// The spreadsheet's commands (`src/shared/models.ts`), ported so a nudge, a
// % edit or a status change shows at once. The server runs the JS and its
// result settles each write; `command-vectors.json` pins this port to it.

/// `Math.round`: halves round up, also below zero (`Math.round(-2.5)` is -2).
public func jsRound(_ x: Double) -> Double { (x + 0.5).rounded(.down) }

/// A quarter's current value: 0 for no row, a missing field or a non-number.
private func number(_ ctx: SyncbaseCommandContext, _ field: String) -> Double {
    ctx.current?[field]?.doubleValue ?? 0
}

private func patch(_ ctx: SyncbaseCommandContext, _ fields: [String: Any]) -> [[String: Any]] {
    [["op": "patch", "model": ctx.model, "id": ctx.id, "fields": fields]]
}

private func payload(_ ctx: SyncbaseCommandContext, _ key: String) -> SyncbaseValue? {
    if case let .object(o) = ctx.payload { return o[key] } else { return nil }
}

private func strings(_ v: SyncbaseValue?) -> [String]? {
    guard case let .array(a)? = v else { return nil }
    return a.compactMap(\.stringValue)
}

private let allQuarters = ["q1", "q2", "q3", "q4"]

public enum BudgetCommands {
    /// Add `delta` to one quarter: two people's +5,000 and −2,000 end at +3,000.
    public static let adjustQuarter = SyncbaseCommand("adjustQuarter") { ctx in
        guard let q = payload(ctx, "quarter")?.stringValue, let delta = payload(ctx, "delta")?.doubleValue else {
            throw SyncbaseError.command("adjustQuarter needs a quarter and a delta")
        }
        return patch(ctx, [q: jsRound(number(ctx, q) + delta)])
    }

    /// Scale quarters (all by default) by a percentage, rounded to whole units.
    public static let scaleRow = SyncbaseCommand("scaleRow") { ctx in
        guard let percent = payload(ctx, "percent")?.doubleValue else { throw SyncbaseError.command("scaleRow needs a percent") }
        var fields: [String: Any] = [:]
        for q in strings(payload(ctx, "quarters")) ?? allQuarters {
            fields[q] = jsRound(number(ctx, q) * (1 + percent / 100))
        }
        return patch(ctx, fields)
    }

    /// Move a line to `status`; with `from`, only a line still in one of those statuses.
    public static let setRowStatus = SyncbaseCommand("setRowStatus") { ctx in
        guard let status = payload(ctx, "status")?.stringValue else { throw SyncbaseError.command("setRowStatus needs a status") }
        let prev = ctx.current?["status"]?.stringValue ?? "planned"
        if let from = strings(payload(ctx, "from")), !from.contains(prev) { return [] }
        return patch(ctx, ["status": status])
    }

    public static let all = [adjustQuarter, scaleRow, setRowStatus]
}
