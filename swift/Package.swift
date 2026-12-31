// swift-tools-version: 6.0
import PackageDescription

let package = Package(
    name: "StitchWire",
    platforms: [.iOS(.v17), .macOS(.v14)],
    products: [.library(name: "StitchWire", targets: ["StitchWire"])],
    targets: [
        // The system has no zstd, and both sides compress lane frames at level 1.
        .target(
            name: "CZstd", exclude: ["LICENSE.md", "README.md"],
            cSettings: [
                .define("NDEBUG"),
                // Outbound frames always compress at level 1 (ZSTD_fast), so higher-level block compressors are excluded.
                .define("ZSTD_EXCLUDE_DFAST_BLOCK_COMPRESSOR"),
                .define("ZSTD_EXCLUDE_GREEDY_BLOCK_COMPRESSOR"),
                .define("ZSTD_EXCLUDE_LAZY_BLOCK_COMPRESSOR"),
                .define("ZSTD_EXCLUDE_LAZY2_BLOCK_COMPRESSOR"),
                .define("ZSTD_EXCLUDE_BTLAZY2_BLOCK_COMPRESSOR"),
                .define("ZSTD_EXCLUDE_BTOPT_BLOCK_COMPRESSOR"),
                .define("ZSTD_EXCLUDE_BTULTRA_BLOCK_COMPRESSOR"),
            ]),
        .target(name: "StitchWire", dependencies: ["CZstd"]),
        .testTarget(name: "StitchWireTests", dependencies: ["StitchWire"]),
        // Does what `test/swift-client.test.ts` tells it, against a real broker. Not a product.
        .executableTarget(name: "WireDriver", dependencies: ["StitchWire"], path: "Tests/WireDriver"),
    ]
)
