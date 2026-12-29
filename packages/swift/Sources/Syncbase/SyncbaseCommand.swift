import Foundation
#if canImport(os)
import os
#endif
import SyncbaseFFI

/// What a command reads: the row it targets as this replica holds it (`nil`
/// when absent or deleted) and the payload it was written with.
public struct SyncbaseCommandContext: Sendable {
    public let model: String
    public let id: String
    public let current: SyncbaseRow?
    public let payload: SyncbaseValue

    public init(model: String, id: String, current: SyncbaseRow?, payload: SyncbaseValue) {
        self.model = model
        self.id = id
        self.current = current
        self.payload = payload
    }
}

/// An app command (`defineCommand`) ported to Swift, so a `runCommand` write
/// shows its effect at once instead of after the server's round trip.
///
/// The server runs the app's JS `apply` for every command and its expanded
/// ops replace this prediction when the commit arrives, so a port that
/// disagrees with the JS flickers to the server's value rather than
/// corrupting data. Test a port against the JS with shared vectors (the
/// spreadsheet example's `command-vectors.json`).
///
/// `apply` returns client `MutationOp`s (the dictionaries `write` takes) and
/// throws to reject the write. It runs while the engine is locked, on the
/// thread that wrote, and again whenever a server batch rebases the pending
/// write, so it must be deterministic and read only its context: no `Date()`,
/// randomness, I/O, global state, or calls to the client.
public struct SyncbaseCommand: Sendable {
    public let name: String
    public let apply: @Sendable (SyncbaseCommandContext) throws -> [[String: Any]]

    public init(_ name: String, apply: @escaping @Sendable (SyncbaseCommandContext) throws -> [[String: Any]]) {
        self.name = name
        self.apply = apply
    }

    /// Run the command on a context, as the engine would (for tests of a port).
    public func expand(_ context: SyncbaseCommandContext) throws -> [[String: Any]] {
        try apply(context)
    }
}

/// The engine's side of the app's commands: decodes what it passes and
/// encodes the ops (or the error) back.
final class CommandRegistry: NativeCommandHandler, @unchecked Sendable {
    private let commands: [String: SyncbaseCommand]

    init(_ commands: [SyncbaseCommand]) {
        self.commands = Dictionary(commands.map { ($0.name, $0) }, uniquingKeysWith: { _, last in last })
    }

    var names: [String] { commands.keys.sorted() }

    func apply(name: String, model: String, id: String, currentJson: String?, payloadJson: String) -> String {
        let reply: [String: Any]
        do {
            guard let command = commands[name] else { throw SyncbaseError.command("no handler for \(name)") }
            let current = try currentJson.map { SyncbaseRow(appRow: try parseJSON($0) as? [String: Any] ?? [:]) }
            let context = SyncbaseCommandContext(model: model, id: id, current: current, payload: SyncbaseValue(json: try parseJSON(payloadJson)))
            reply = ["ops": try command.apply(context)]
        } catch {
            reply = ["error": String(describing: error)]
        }
        return (try? jsonString(reply)) ?? #"{"error":"command ops are not JSON"}"#
    }
}

#if canImport(os)
let commandLog = Logger(subsystem: "org.syncbase.swift", category: "commands")
#endif
