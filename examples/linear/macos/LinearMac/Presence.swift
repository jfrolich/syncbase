import Foundation
import Syncbase
import SwiftUI

/// Presence on an issue, on the web app's channel for it (`linear-doc:<issueId>`).
///
/// The web's description editor shares Yjs awareness there: each frame is JSON
/// `{"id": <Yjs client id>, "state": {"user": {"name", "color"}, "cursor": …}}`. A browser with
/// the issue open has a state; one whose caret is in the description has a cursor too.
/// The Mac app publishes the same shape, with a cursor at the end of the description (a
/// relative position on the editor's `body` fragment), so the web lists it as editing there.
struct IssuePeer: Identifiable, Hashable {
    let id: String
    let userId: String
    let name: String
    let color: String
    let editing: Bool
}

@MainActor
enum Presence {
    static func channel(_ issueId: String) -> String { "linear-doc:\(issueId)" }

    /// This app's Yjs client id on every channel (a random 31-bit number, as Yjs picks).
    static let clientID = Int.random(in: 1 ..< Int(Int32.max))

    static func peers(_ client: SyncbaseClient, issueId: String) -> [IssuePeer] {
        client.peers(channel: channel(issueId)).compactMap { peer in
            guard let obj = try? JSONSerialization.jsonObject(with: peer.payload) as? [String: Any],
                  let state = obj["state"] as? [String: Any]
            else { return nil }
            let user = state["user"] as? [String: Any]
            return IssuePeer(
                id: peer.id,
                userId: peer.userId,
                name: user?["name"] as? String ?? peer.userId,
                color: user?["color"] as? String ?? "#4cb782",
                editing: !(state["cursor"] is NSNull || state["cursor"] == nil)
            )
        }
    }

    static func publish(_ client: SyncbaseClient, issueId: String, user: User?, handle: String) {
        let end: [String: Any] = ["type": NSNull(), "tname": "body", "item": NSNull(), "assoc": 0]
        let state: [String: Any] = [
            "user": ["name": "\(user?.name ?? handle) (Mac)", "color": user?.color ?? "#5e6ad2"],
            "cursor": ["anchor": end, "head": end],
        ]
        if let data = try? JSONSerialization.data(withJSONObject: ["id": clientID, "state": state]) {
            client.setAwareness(data, channel: channel(issueId))
        }
    }

    static func leave(_ client: SyncbaseClient, issueId: String) {
        client.setAwareness(nil, channel: channel(issueId))
    }
}

/// Avatars of the people on an issue, with what they are doing. People who join pop in,
/// people who leave shrink away, and someone typing in the description wears a ring in their color.
struct PresenceBar: View {
    var peers: [IssuePeer]

    var body: some View {
        HStack(spacing: 8) {
            HStack(spacing: -6) {
                ForEach(peers) { peer in
                    Avatar(name: peer.name, color: peer.color, size: 20)
                        .padding(1.5)
                        .background(Circle().fill(Color(nsColor: .windowBackgroundColor)))
                        .overlay(
                            Circle()
                                .strokeBorder(Color(hex: peer.color), lineWidth: 1.5)
                                .opacity(peer.editing ? 1 : 0)
                        )
                        .help(peer.editing ? "\(peer.name) is editing" : "\(peer.name) is viewing")
                        .transition(.scale(scale: 0.3).combined(with: .opacity))
                }
            }
            if !peers.isEmpty {
                Text(summary)
                    .font(.system(size: 12))
                    .foregroundStyle(.secondary)
                    .lineLimit(1)
                    .contentTransition(.opacity)
                    .transition(.opacity)
            }
        }
        .frame(height: peers.isEmpty ? 0 : 24, alignment: .leading)
        .clipped()
        .animation(.spring(response: 0.38, dampingFraction: 0.7), value: peers)
    }

    private var summary: String {
        let editing = peers.filter(\.editing).map(\.name)
        let viewing = peers.filter { !$0.editing }.map(\.name)
        var parts: [String] = []
        if !editing.isEmpty { parts.append("\(ListFormatter.localizedString(byJoining: editing)) editing") }
        if !viewing.isEmpty { parts.append("\(ListFormatter.localizedString(byJoining: viewing)) viewing") }
        return parts.joined(separator: " · ")
    }
}
