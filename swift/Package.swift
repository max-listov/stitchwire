// swift-tools-version: 6.0
import PackageDescription

let package = Package(
    name: "StitchWire",
    platforms: [.iOS(.v17), .macOS(.v14)],
    products: [.library(name: "StitchWire", targets: ["StitchWire"])],
    targets: [
        // The system has no zstd, and a broker compresses each frame once for all who read it.
        .target(
            name: "CZstdDecoder", exclude: ["LICENSE.md", "README.md"],
            cSettings: [.define("NDEBUG")]),
        .target(name: "StitchWire", dependencies: ["CZstdDecoder"]),
        .testTarget(name: "StitchWireTests", dependencies: ["StitchWire"]),
        // Does what `test/swift-client.test.ts` tells it, against a real broker. Not a product.
        .executableTarget(name: "WireDriver", dependencies: ["StitchWire"], path: "Tests/WireDriver"),
    ]
)
