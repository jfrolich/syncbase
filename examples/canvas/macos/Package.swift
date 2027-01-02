// swift-tools-version: 6.0
import Foundation
import PackageDescription

/// The engine, built by `./build.sh` (`scripts/build-ffi.sh macos`). Linked
/// statically, so the app bundle carries no extra dylib.
let repo = URL(fileURLWithPath: #filePath).deletingLastPathComponent().appendingPathComponent("../../..").standardized.path
let engine = "\(repo)/target/ffi/macos/libsyncbase_ffi.a"

let package = Package(
    name: "SyncbaseCanvas",
    platforms: [.macOS("14.4")],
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
