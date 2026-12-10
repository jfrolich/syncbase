// swift-tools-version: 6.0
import Foundation
import PackageDescription

/// The Rust engine, built by `./build.sh` (`cargo build -p syncbase-ffi --release`). Linked
/// statically, so the app bundle carries no extra dylib.
let repo = URL(fileURLWithPath: #filePath).deletingLastPathComponent().appendingPathComponent("../../..").standardized.path
let engine = "\(repo)/target/release/libsyncbase_ffi.a"

let package = Package(
    name: "SyncbaseCanvas",
    platforms: [.macOS(.v14)],
    dependencies: [
        .package(path: "../../../packages/swift"),
    ],
    targets: [
        .executableTarget(
            name: "SyncbaseCanvas",
            dependencies: [.product(name: "Syncbase", package: "swift")],
            path: "Sources/SyncbaseCanvas",
            linkerSettings: [.unsafeFlags([engine])]
        ),
    ]
)
