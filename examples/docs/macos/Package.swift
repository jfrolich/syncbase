// swift-tools-version: 6.0
import PackageDescription

// Syncbase Docs for macOS: the collaborative Docs example as a native SwiftUI
// app on the Syncbase Swift SDK. Build the bundle with `./build.sh` (it builds
// the engine it links statically, then packages `build/Syncbase Docs.app`).
let package = Package(
    name: "SyncbaseDocs",
    platforms: [.macOS(.v15)],
    dependencies: [
        .package(path: "../../../packages/swift"),
    ],
    targets: [
        // The Docs example's commands in Swift, checked against the JS by `command-vectors.json`.
        .target(
            name: "DocsCommands",
            dependencies: [.product(name: "Syncbase", package: "swift")],
            path: "Sources/DocsCommands"
        ),
        .executableTarget(
            name: "SyncbaseDocs",
            dependencies: ["DocsCommands", .product(name: "Syncbase", package: "swift")],
            path: "Sources/SyncbaseDocs",
            swiftSettings: [.swiftLanguageMode(.v5)]
        ),
        .testTarget(
            name: "DocsCommandsTests",
            dependencies: ["DocsCommands", .product(name: "Syncbase", package: "swift")],
            path: "Tests/DocsCommandsTests"
        ),
    ]
)

// Linux has no SwiftUI: only the commands are built and tested there.
#if os(Linux)
package.targets.removeAll { $0.name == "SyncbaseDocs" }
#endif
