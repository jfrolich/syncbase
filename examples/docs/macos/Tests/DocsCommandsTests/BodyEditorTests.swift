#if canImport(WebKit)
import Syncbase
import WebKit
import XCTest

final class BodyEditorTests: XCTestCase {
    @MainActor
    private final class Bridge: NSObject, WKNavigationDelegate, WKScriptMessageHandler {
        let ready = XCTestExpectation(description: "Local editor loaded")
        var updates: [Data] = []

        func webView(_ webView: WKWebView, didFinish navigation: WKNavigation!) { ready.fulfill() }

        func userContentController(_ controller: WKUserContentController, didReceive message: WKScriptMessage) {
            if let data = message.body as? [String: Any], let update = data["update"] as? [UInt8] {
                updates.append(Data(update))
            }
        }
    }

    @MainActor
    func testBodyRoundTripInWebKit() async throws {
        let file = URL(fileURLWithPath: #filePath).deletingLastPathComponent()
            .appendingPathComponent("../../build/Editor/editor.html").standardizedFileURL
        try XCTSkipUnless(FileManager.default.fileExists(atPath: file.path), "Run macos/build.sh --editor-only first")
        let bridge = Bridge()
        let config = WKWebViewConfiguration()
        config.userContentController.add(bridge, name: "docs")
        let web = WKWebView(frame: .init(x: 0, y: 0, width: 600, height: 400), configuration: config)
        web.navigationDelegate = bridge
        web.loadFileURL(file, allowingReadAccessTo: file.deletingLastPathComponent())
        await fulfillment(of: [bridge.ready], timeout: 5)

        let doc = try YrsXmlFragmentDocument()
        let seed = try doc.insertNodes([.paragraph([YrsXmlDelta(insert: "First")])], at: 0)
        let remote = try doc.insertNodes([.paragraph([YrsXmlDelta(insert: "Peer 👋")])], at: 1)
        let result = try await web.callAsyncJavaScript("""
            const page = { session: 1, editable: true, updates: [seed], channel: 'docs-page:test',
                           clientId: 'test', user: { name: 'Alice', color: '#5e6ad2' } };
            window.openPage(page);
            window.bodyEditor.apply([remote]);
            return document.querySelector('main').textContent;
            """, arguments: ["seed": seed.base64EncodedString(), "remote": remote.base64EncodedString()], contentWorld: .page)
        XCTAssertEqual(result as? String, "FirstPeer 👋")
        XCTAssertTrue(bridge.updates.isEmpty, "Loading and merging remote edits must not write")

        for (command, tag) in [("h3", "heading"), ("undo", "paragraph"), ("redo", "heading")] {
            _ = try await web.callAsyncJavaScript("window.bodyEditor.command(name)", arguments: ["name": command], contentWorld: .page)
            try doc.applyRemoteUpdates(bridge.updates)
            bridge.updates.removeAll()
            XCTAssertEqual(doc.nodes.first?.tag, tag)
            XCTAssertEqual(doc.plainText, "First\nPeer 👋")
        }

        let preview = try await web.callAsyncJavaScript("""
            window.openPage({ session: 2, editable: false, updates: [seed], channel: 'docs-page:preview',
                              clientId: 'test', user: { name: 'Alice', color: '#5e6ad2' } });
            window.bodyEditor.command('bulletList');
            return document.querySelector('.docs-prose[contenteditable=false]')?.textContent;
            """, arguments: ["seed": seed.base64EncodedString()], contentWorld: .page)
        XCTAssertEqual(preview as? String, "First")
        XCTAssertTrue(bridge.updates.isEmpty)
    }
}
#endif
