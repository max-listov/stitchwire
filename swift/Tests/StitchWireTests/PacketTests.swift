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
    #expect(frame[3] == 0)
    #expect(try Packet(header: header, frame: frame) == packet)
}

@Test func packsBase64PayloadsAcrossAllZstdSizeTiers() throws {
    // Deterministic PRNG so the test is reproducible without touching SystemRandomNumberGenerator.
    func pseudoRandomBytes(_ count: Int) -> Data {
        var state: UInt64 = 0x9e37_79b9_7f4a_7c15
        var out = Data(count: count)
        out.withUnsafeMutableBytes { buf in
            let ptr = buf.bindMemory(to: UInt8.self)
            for i in 0..<count {
                state ^= state >> 12
                state ^= state << 25
                state ^= state >> 27
                ptr[i] = UInt8(truncatingIfNeeded: (state &* 0x2545_f491_4f6c_dd1d) >> 56)
            }
        }
        return out
    }

    // Cover all four ZSTD_defaultCParameters size tiers: <=16 KiB, <=128 KiB, <=256 KiB, >256 KiB (512 KiB -> ~700 KB base64).
    for rawBytes in [2_048, 32_768, 150_000, 524_288] {
        let base64 = pseudoRandomBytes(rawBytes).base64EncodedString()
        let payload = #"{"chunk":"\#(base64)"}"#
        let packet = Packet(
            kind: .event,
            data: ["service:call", ["service": "owner.board", "operation": "upload", "payload": .text(payload)]])
        let (header, frame) = packet.encoded()
        #expect(frame[3] == 1)
        let declaredPlain = Int(
            UInt32(bigEndian: frame.withUnsafeBytes { $0.loadUnaligned(fromByteOffset: 4, as: UInt32.self) }))
        #expect(declaredPlain > payload.utf8.count)
        if rawBytes == 524_288 {
            #expect(Double(frame.count) / Double(declaredPlain) <= 0.77)
        } else {
            #expect(frame.count < declaredPlain)
        }
        #expect(try Packet(header: header, frame: frame) == packet)
    }

    // Incompressible raw random bytes >= 1 KiB must fall back to plain mode 0 without losing bytes.
    let raw = pseudoRandomBytes(8_192)
    let incompressible = Packet(kind: .event, data: ["event:publish", ["data": .bytes(raw)]])
    let (plainHeader, plainFrame) = incompressible.encoded()
    #expect(plainFrame[3] == 0)
    #expect(try Packet(header: plainHeader, frame: plainFrame) == incompressible)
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
            #"{"v":2,"new":1,"brokers":[{"urls":["https://wire.example.com"],"code":"c","new":2}],"nodes":["desk","rack"],"expiresAt":"x"}"#
        ))
    #expect(read.nodes == ["desk", "rack"] && read.brokers[0].urls == [URL(string: "https://wire.example.com")!])
    #expect(throws: WireError.pairingLinkIsOlder) { try WirePairing(link: link(#"{"v":1}"#)) }
    #expect(throws: WireError.pairingLinkIsNewer) { try WirePairing(link: link(#"{"v":3}"#)) }
    for wrong in ["https://example.com", WirePairing.prefix + "!", link("{}"), link(#"{"v":2,"brokers":[],"nodes":["a"]}"#)] {
        #expect(throws: WireError.notAPairingLink) { try WirePairing(link: wrong) }
    }
}
