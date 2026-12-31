import CZstd
import Foundation

/// One message of the lane: a line of text that names it, and its body as one binary attachment.
///
/// The text is a Socket.IO header. The body is `SW`, a version, a compression mode, the length of the
/// plain body and the body itself: MessagePack, plain or packed with zstd.
struct Packet: Sendable, Equatable {
    enum Kind: Int, Sendable { case event = 2, answer = 3 }
    struct Broken: Error {}

    /// The largest frame a broker sends, compressed or not.
    static let maxBytes = 12 * 1024 * 1024
    /// Same threshold as the runtime lane codec: smaller frames stay plain.
    static let compressionThreshold = 1024
    private static let headerBytes = 8

    var kind: Kind
    /// Pairs an answer with the event that asked for it.
    var id: Int?
    var data: [Value]

    /// Packs bodies of at least `compressionThreshold` bytes with zstd level 1, matching the broker's
    /// lane codec; smaller frames and bodies that do not shrink go plain.
    func encoded() -> (header: String, frame: Data) {
        var fields: [String: Value] = ["type": .int(Int64(kind.rawValue)), "nsp": "/", "data": .list(data)]
        if let id { fields["id"] = .int(Int64(id)) }
        var body = Data()
        Value.map(fields).write(to: &body)
        let frame = Self.packFrame(body)
        let mark = id.map(String.init) ?? ""
        let place = #"{"_placeholder":true,"num":0}"#
        let header =
            switch kind {
            case .event: #"451-\#(mark)["\#(data.first?.text ?? "")",\#(place)]"#
            case .answer: "461-\(mark)[\(place)]"
            }
        return (header, frame)
    }

    private static func packFrame(_ body: Data) -> Data {
        if body.count >= compressionThreshold {
            let bound = stitchwire_zstd_encode_bound(body.count)
            if bound > 0 {
                var packed = Data(count: headerBytes + bound)
                let written = packed.withUnsafeMutableBytes { out in
                    body.withUnsafeBytes { input in
                        guard let outBase = out.baseAddress, let inBase = input.baseAddress else { return 0 }
                        return stitchwire_zstd_encode(
                            outBase.advanced(by: headerBytes), bound, inBase, input.count)
                    }
                }
                if written > 0, written < body.count {
                    packed[0] = 0x53
                    packed[1] = 0x57
                    packed[2] = 1
                    packed[3] = 1
                    withUnsafeBytes(of: UInt32(body.count).bigEndian) {
                        packed.replaceSubrange(4..<headerBytes, with: $0)
                    }
                    packed.removeSubrange((headerBytes + written)..<packed.count)
                    return packed
                }
            }
        }
        var frame = Data(capacity: headerBytes + body.count)
        frame.append(contentsOf: [0x53, 0x57, 1, 0])
        withUnsafeBytes(of: UInt32(body.count).bigEndian) { frame.append(contentsOf: $0) }
        frame.append(body)
        return frame
    }

    /// The header says what the body has to be, so a body that belongs to another message is noticed.
    init(header: String, frame: Data) throws {
        let said = try Header(header)
        guard case .map(let fields) = try Self.body(frame),
            let kind = fields["type"]?.int.flatMap(Kind.init(rawValue:)), kind == said.kind,
            fields["nsp"]?.text == "/", let data = fields["data"]?.list,
            fields["id"]?.int == said.id, kind == .answer || data.first?.text == said.event
        else { throw Broken() }
        (self.kind, self.id, self.data) = (kind, said.id, data)
    }

    init(kind: Kind, id: Int? = nil, data: [Value]) { (self.kind, self.id, self.data) = (kind, id, data) }

    static func body(_ frame: Data) throws -> Value {
        try frame.withUnsafeBytes { bytes in
            guard bytes.count > headerBytes, bytes[0] == 0x53, bytes[1] == 0x57, bytes[2] == 1 else {
                throw Broken()
            }
            let length = Int(UInt32(bigEndian: bytes.loadUnaligned(fromByteOffset: 4, as: UInt32.self)))
            guard length > 0, length <= maxBytes else { throw Broken() }
            let packed = UnsafeRawBufferPointer(rebasing: bytes[headerBytes...])
            switch bytes[3] {
            case 0:
                guard packed.count == length else { throw Broken() }
                return try Value(packed)
            case 1:
                let plain = UnsafeMutableRawBufferPointer.allocate(byteCount: length, alignment: 8)
                defer { plain.deallocate() }
                let decoded = stitchwire_zstd_decode(plain.baseAddress, length, packed.baseAddress, packed.count)
                guard decoded == length else { throw Broken() }
                return try Value(UnsafeRawBufferPointer(plain))
            default: throw Broken()
            }
        }
    }

    private struct Header {
        var kind: Kind
        var id: Int?
        var event: String?

        init(_ text: String) throws {
            guard text.utf8.count <= 4096, let start = text.firstIndex(of: "[") else { throw Broken() }
            var mark = text[..<start]
            if mark.hasPrefix("451-") {
                kind = .event
            } else if mark.hasPrefix("461-") {
                kind = .answer
            } else {
                throw Broken()
            }
            mark = mark.dropFirst(4)
            if !mark.isEmpty {
                guard let number = Int(mark), number >= 0 else { throw Broken() }
                id = number
            }
            if kind == .event {
                let parts = try? JSONSerialization.jsonObject(with: Data(text[start...].utf8)) as? [Any]
                guard let name = parts?.first as? String else { throw Broken() }
                event = name
            }
        }
    }
}
