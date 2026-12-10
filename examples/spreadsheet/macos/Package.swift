// swift-tools-version: 6.0
import PackageDescription

// Budget Planner for macOS: the spreadsheet example as a native SwiftUI app on
// the Syncbase Swift SDK. Build it with `./build.sh` (it builds the Rust engine
// it links, then the app bundle).
let package = Package(
    name: "BudgetPlanner",
    platforms: [.macOS(.v15)],
    dependencies: [
        .package(path: "../../../packages/swift"),
    ],
    targets: [
        .executableTarget(
            name: "BudgetPlanner",
            dependencies: [.product(name: "Syncbase", package: "swift")],
            path: "Sources/BudgetPlanner",
            swiftSettings: [.swiftLanguageMode(.v5)]
        ),
    ]
)
