import Foundation
import Testing

@testable import StitchWire

/// A frame as the broker's own encoder writes it, packed with zstd.
private let header = #"451-7["service:result",{"_placeholder":true,"num":0}]"#
private let packed = Data(
    base64Encoded:
        "U1cBAQAACVootS/9YFoIJQsA1lM/M4A3SQcrg2tMECOgIgGiYYiYcAaDFYTHSNq0hA/59rc/YKR1bqWUUkopswOCWDEGM/9kBzwAKAAnAGZm9v///+bVxLM3JJgwFGM1CyOBAcIjYD0RgYcB4KxIxKJYAkSWo6BA42k4ogXHggDiAMRpIIUFkTzRgFdX7+7u7u5mZmZmZt7d3d3dVVVVVVXNzMzMzEREREREvLu7u7szM7O7u6uqqqqqmpmZmZmJiIiIiHh3d3d3Z2ZmZmb2////q6urq6urq6sQByU5eFAaKAYeZ2GiibMk0ILVXDRRiiDBoIJpWEQTHquBUkopKSk9eCwTUHd3d3czMzMzM+/uboDJqCHs7f/MAbCTFM4BEBJBER9WA+osbPO1Xa9v13e9vl7vdft6vdf1K7pdks4/F4TTvwXZ9GtBNP1ZkKwQAoAAQAAQAAQAAoAAQBILmF7hklawtAqVvlSg9r73Xu+9+WZZYKs="
)!

@Test func readsAPackedFrame() throws {
    #expect(packed[3] == 1)
    let packet = try Packet(header: header, frame: packed)
    #expect(packet.kind == .event && packet.id == 7)
    let body = packet.data[1]
    #expect(body["text"]?.text == (0..<200).map { "line \($0) é" }.joined(separator: "\n"))
    #expect(body["big"]?.int == 1 << 40 && body["neg"]?.int == -5 && body["half"] == .double(0.5))
    #expect(body["none"] == .null && body["yes"]?.bool == true && body["list"] == [1, 300, 70000])
}

@Test func readsWhatItWrites() throws {
    let packet = Packet(
        kind: .event, id: 3,
        data: ["stream:open", ["text": "é\u{0}", "bytes": .bytes(Data([0, 255])), "list": [true, .null, .double(1.5)]]])
    let (header, frame) = packet.encoded()
    #expect(try Packet(header: header, frame: frame) == packet)
}

@Test func refusesAFrameThatIsNotWhatItsHeaderSays() {
    for wrong in [
        header.replacingOccurrences(of: "-7", with: "-8"),
        header.replacingOccurrences(of: "result", with: "cancel"), "461-7[{}]", "42[\"x\"]", "451-", "",
    ] {
        #expect(throws: (any Error).self) { try Packet(header: wrong, frame: packed) }
    }
}

@Test func refusesDamageWithoutReadingPastIt() {
    for length in 0..<packed.count { #expect(throws: (any Error).self) { try Packet.body(packed.prefix(length)) } }
    // A length smaller than the content bounds what may be unpacked, and one over the limit is not tried.
    for said in [UInt32(16), UInt32.max] {
        var lying = packed
        withUnsafeBytes(of: said.bigEndian) { lying.replaceSubrange(4..<8, with: $0) }
        #expect(throws: (any Error).self) { try Packet.body(lying) }
    }
    // Lists inside lists, deeper than any writer goes, and a list longer than the frame.
    for plain in [Data(repeating: 0x91, count: 100_000), Data([0xdd, 0xff, 0xff, 0xff, 0xff])] {
        #expect(throws: (any Error).self) { try plain.withUnsafeBytes { try Value($0) } }
    }
}

@Test func readsAPairingLinkAndSaysWhatIsWrongWithAnother() throws {
    func link(_ json: String) -> String { WirePairing.prefix + Data(json.utf8).base64URL }
    let read = try WirePairing(
        link: link(
            #"{"v":1,"new":1,"brokers":[{"urls":["https://wire.example.com"],"device":"d","code":"c","new":2}],"nodes":["desk","rack"],"expiresAt":"x"}"#
        ))
    #expect(read.nodes == ["desk", "rack"] && read.brokers[0].urls == [URL(string: "https://wire.example.com")!])
    #expect(throws: WireError.pairingLinkIsNewer) { try WirePairing(link: link(#"{"v":2}"#)) }
    for wrong in ["https://example.com", WirePairing.prefix + "!", link("{}"), link(#"{"v":1,"brokers":[],"nodes":["a"]}"#)] {
        #expect(throws: WireError.notAPairingLink) { try WirePairing(link: wrong) }
    }
}
