// swift-tools-version: 6.0
import PackageDescription

// Budget Planner for macOS: the spreadsheet example as a native SwiftUI app on
// the Syncbase Swift SDK. Build it with `./build.sh` (it builds the engine
// it links, then the app bundle).
let package = Package(
    name: "BudgetPlanner",
    platforms: [.macOS(.v15)],
    dependencies: [
        .package(path: "../../../packages/swift"),
    ],
    targets: [
        // The spreadsheet's commands in Swift, checked against the JS by `command-vectors.json`.
        .target(
            name: "BudgetCommands",
            dependencies: [.product(name: "Syncbase", package: "swift")],
            path: "Sources/BudgetCommands"
        ),
        .executableTarget(
            name: "BudgetPlanner",
            dependencies: ["BudgetCommands", .product(name: "Syncbase", package: "swift")],
            path: "Sources/BudgetPlanner",
            swiftSettings: [.swiftLanguageMode(.v5)]
        ),
        .testTarget(
            name: "BudgetCommandsTests",
            dependencies: ["BudgetCommands", .product(name: "Syncbase", package: "swift")],
            path: "Tests/BudgetCommandsTests"
        ),
    ]
)

// Linux has no SwiftUI: only the commands are built and tested there.
#if os(Linux)
package.targets.removeAll { $0.name == "BudgetPlanner" }
#endif
