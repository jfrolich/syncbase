import Foundation
import Syncbase

// The Docs example's commands (`examples/docs/src/shared/models.ts`), ported so
// publishing a page and resolving/reopening a comment show at once. The server
// runs the JS and its result settles each write; `command-vectors.json` pins
// this port to it.

private func payload(_ ctx: SyncbaseCommandContext, _ key: String) -> SyncbaseValue? {
    if case let .object(o) = ctx.payload { return o[key] } else { return nil }
}

private func patch(_ ctx: SyncbaseCommandContext, _ fields: [String: Any]) -> [[String: Any]] {
    [["op": "patch", "model": ctx.model, "id": ctx.id, "fields": fields]]
}

public enum DocsCommands {
    /// Publish a page: status, next revision number, who published and when.
    public static let publishPage = SyncbaseCommand("publishPage") { ctx in
        guard let by = payload(ctx, "by")?.stringValue,
              let at = payload(ctx, "at")?.doubleValue
        else {
            throw SyncbaseError.command("publishPage needs by and at")
        }
        let currentRevision = ctx.current?["revision"]?.doubleValue ?? 0
        return patch(ctx, [
            "status": "published",
            "revision": currentRevision + 1,
            "publishedBy": by,
            "publishedAt": at,
            "updatedBy": by,
            "updatedAt": at,
        ])
    }

    /// Resolve an open comment, or reopen a resolved one.
    public static let toggleCommentResolved = SyncbaseCommand("toggleCommentResolved") { ctx in
        guard let by = payload(ctx, "by")?.stringValue else {
            throw SyncbaseError.command("toggleCommentResolved needs by")
        }
        let nextResolved = ctx.current?["resolved"]?.boolValue != true
        return patch(ctx, [
            "resolved": nextResolved,
            "resolvedBy": nextResolved ? by : "",
        ])
    }

    public static let all = [publishPage, toggleCommentResolved]
}
