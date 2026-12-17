import SwiftUI
import Syncbase
import WebKit

@MainActor
@Observable
final class EditorController {
    enum Command: String {
        case bold, italic, code, h2, h3, bulletList, orderedList, blockquote, codeBlock, undo, redo
    }

    var active: Set<Command> = []
    var focused = false
    @ObservationIgnored weak var bridge: RichTextEditorView.Coordinator?

    func run(_ command: Command) { bridge?.run(command) }
}

/// The enclosing native ScrollView owns scrolling, including wheel events over the editor.
final class BodyWebView: WKWebView {
    override func scrollWheel(with event: NSEvent) { nextResponder?.scrollWheel(with: event) }

    override func performKeyEquivalent(with event: NSEvent) -> Bool {
        // Give the native menus first refusal. Tiptap binds ⇧⌘7 and ⇧⌘8 in the opposite order.
        if event.modifierFlags.contains(.command), window?.firstResponder === self,
           NSApp.mainMenu?.performKeyEquivalent(with: event) == true { return true }
        return super.performKeyEquivalent(with: event)
    }
}

struct RichTextEditorView: NSViewRepresentable {
    let store: DocsStore
    let controller: EditorController
    let pageId: String
    let overlay: String?
    let editable: Bool
    let updates: [Data]
    let peers: [SyncbaseAwarenessPeer]
    @Binding var height: CGFloat

    var channel: String { "docs-page:\(pageId)" }

    func makeCoordinator() -> Coordinator { Coordinator(self) }

    func makeNSView(context: Context) -> BodyWebView {
        let config = WKWebViewConfiguration()
        config.userContentController.add(context.coordinator, name: "docs")
        let webView = BodyWebView(frame: .zero, configuration: config)
        webView.underPageBackgroundColor = .clear
        webView.setValue(false, forKey: "drawsBackground")
        webView.navigationDelegate = context.coordinator
        controller.bridge = context.coordinator
        let url = Coordinator.editorURL
        webView.loadFileURL(url, allowingReadAccessTo: url.deletingLastPathComponent())
        return webView
    }

    func updateNSView(_ webView: BodyWebView, context: Context) {
        context.coordinator.sync(self)
    }

    static func dismantleNSView(_ webView: BodyWebView, coordinator: Coordinator) {
        webView.configuration.userContentController.removeScriptMessageHandler(forName: "docs")
        coordinator.view.store.client.setAwareness(nil, channel: coordinator.view.channel)
        if coordinator.view.controller.bridge === coordinator {
            coordinator.view.controller.bridge = nil
            coordinator.view.controller.focused = false
        }
    }

    @MainActor
    final class Coordinator: NSObject, WKNavigationDelegate, WKScriptMessageHandler {
        static let editorURL = Bundle.main.url(forResource: "editor", withExtension: "html", subdirectory: "Editor")
            ?? URL(fileURLWithPath: #filePath).deletingLastPathComponent()
                .appendingPathComponent("../../build/Editor/editor.html").standardizedFileURL

        var view: RichTextEditorView
        private weak var webView: WKWebView?
        private var session = 0

        init(_ view: RichTextEditorView) { self.view = view }

        func webView(_ webView: WKWebView, decidePolicyFor action: WKNavigationAction) async -> WKNavigationActionPolicy {
            action.request.url == Self.editorURL ? .allow : .cancel
        }

        func webView(_ webView: WKWebView, didFinish navigation: WKNavigation!) {
            self.webView = webView
            sync(view, initial: true)
        }

        func webView(_ webView: WKWebView, didFailProvisionalNavigation navigation: WKNavigation!, withError error: Error) {
            view.store.showToast("Could not load the editor: \(error.localizedDescription)")
        }

        func webViewWebContentProcessDidTerminate(_ webView: WKWebView) {
            self.webView = nil
            webView.reload()
        }

        // Keep one loaded WebView. A fresh Y.Doc isolates each page and private preview;
        // the session also fences delayed messages when switching A → B → A.
        func sync(_ next: RichTextEditorView, initial: Bool = false) {
            let old = view
            view = next
            guard webView != nil else { return }
            let reset = initial || old.pageId != next.pageId || old.overlay != next.overlay || old.editable != next.editable
            if reset {
                session += 1
                if next.overlay != nil { next.store.client.setAwareness(nil, channel: next.channel) }
                let person = next.store.currentPerson
                call("window.openPage(value)", [
                    "session": session, "editable": next.editable, "channel": next.channel,
                    "clientId": next.store.client.clientId,
                    "user": ["name": person.firstName, "color": person.colorHex],
                    "updates": next.updates.map { $0.base64EncodedString() },
                ] as [String: Any])
            } else if next.updates != old.updates {
                // A checkpoint can replace the whole prefix. Reapplying it is idempotent in Yjs.
                let offset = next.updates.starts(with: old.updates) ? old.updates.count : 0
                call("window.bodyEditor.apply(value)", next.updates.dropFirst(offset).map { $0.base64EncodedString() })
            }
            if next.overlay == nil && (reset || next.peers != old.peers) {
                call("window.bodyEditor.peers(value)", next.peers.map { peer in
                    ["clientId": peer.id, "userId": peer.userId, "timestampMs": peer.timestampMs,
                     "payload": String(decoding: peer.payload, as: UTF8.self)] as [String: Any]
                })
            }
        }

        func run(_ command: EditorController.Command) {
            guard view.editable, view.pageId == view.store.selectedPageId else { return }
            call("window.bodyEditor.command(value)", command.rawValue)
        }

        private func call(_ script: String, _ value: Any) {
            webView?.callAsyncJavaScript(script, arguments: ["value": value], in: nil, in: .page) { [weak self] result in
                if case let .failure(error) = result {
                    self?.view.store.showToast("Editor error: \(error.localizedDescription)")
                }
            }
        }

        func userContentController(_ userContentController: WKUserContentController, didReceive message: WKScriptMessage) {
            guard message.frameInfo.isMainFrame, let data = message.body as? [String: Any],
                  data["session"] as? Int == session, view.pageId == view.store.selectedPageId,
                  view.overlay == view.store.previewOverlay, view.controller.bridge === self else { return }
            if let height = data["height"] as? Double {
                view.height = height
            } else if let caret = data["caret"] as? Double, let webView {
                let y = webView.isFlipped ? caret : webView.bounds.height - caret
                webView.scrollToVisible(NSRect(x: 0, y: y - 24, width: 1, height: 48))
            } else if let active = data["active"] as? [String], let focused = data["focused"] as? Bool {
                view.controller.active = Set(active.compactMap(EditorController.Command.init(rawValue:)))
                view.controller.focused = focused
            } else if let update = data["update"] as? [UInt8], view.editable {
                view.store.sendBodyUpdate(pageId: view.pageId, update: update)
            } else if let raw = data["awareness"], view.overlay == nil {
                let payload = (raw as? String).map { Data($0.utf8) }
                view.store.client.setAwareness(payload, channel: view.channel)
            }
        }
    }
}

// MARK: - Formatting Toolbar

struct RichTextFormatToolbar: View {
    let controller: EditorController

    var body: some View {
        HStack(spacing: 2) {
            tool(.bold, "Bold (⌘B)") { Text("B").font(.system(size: 13, weight: .bold)) }
            tool(.italic, "Italic (⌘I)") { Text("I").font(.system(size: 13, weight: .medium).italic()) }
            tool(.code, "Inline Code (⌘E)") {
                Image(systemName: "chevron.left.forwardslash.chevron.right").font(.system(size: 11.5, weight: .medium))
            }
            Divider().frame(height: 15).padding(.horizontal, 4)
            tool(.h2, "Heading 2") { Text("H2").font(.system(size: 11.5, weight: .semibold)) }
            tool(.h3, "Heading 3") { Text("H3").font(.system(size: 11.5, weight: .semibold)) }
            Divider().frame(height: 15).padding(.horizontal, 4)
            tool(.bulletList, "Bullet List") { Image(systemName: "list.bullet") }
            tool(.orderedList, "Numbered List") { Image(systemName: "list.number") }
            tool(.blockquote, "Quote") { Image(systemName: "text.quote") }
            tool(.codeBlock, "Code Block") { Image(systemName: "curlybraces") }
        }
        .font(.system(size: 12.5))
        .padding(.horizontal, 5)
        .padding(.vertical, 3)
        .background(Theme.sunken, in: RoundedRectangle(cornerRadius: 8))
        .overlay(RoundedRectangle(cornerRadius: 8).strokeBorder(Theme.line, lineWidth: 0.75))
    }

    private func tool(_ command: EditorController.Command, _ label: String, @ViewBuilder content: @escaping () -> some View) -> some View {
        FormatButton(label: label, active: controller.active.contains(command), content: content) { controller.run(command) }
    }
}

private struct FormatButton<Content: View>: View {
    let label: String
    let active: Bool
    @ViewBuilder let content: () -> Content
    let action: () -> Void
    @State private var hovered = false

    var body: some View {
        Button(action: action) {
            content()
                .foregroundStyle(active ? Theme.accent : (hovered ? Theme.textPrimary : Theme.textMuted))
                .frame(minWidth: 27, minHeight: 24)
                .padding(.horizontal, 3)
                .background(
                    RoundedRectangle(cornerRadius: 5.5)
                        .fill(active ? Theme.accentSoft : (hovered ? Theme.hover : Color.clear))
                )
                .animation(.easeOut(duration: 0.14), value: active)
                .animation(.easeOut(duration: 0.12), value: hovered)
        }
        .buttonStyle(TactilePressStyle())
        .help(label)
        .onHover { hovered = $0 }
    }
}
