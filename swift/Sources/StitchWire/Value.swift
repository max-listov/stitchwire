import Foundation

/// A MessagePack value: what the body of a frame is made of.
enum Value: Sendable, Equatable {
    case null
    case bool(Bool)
    case int(Int64)
    case double(Double)
    case text(String)
    case bytes(Data)
    case list([Value])
    case map([String: Value])

    struct Broken: Error {}

    subscript(_ key: String) -> Value? {
        if case .map(let fields) = self { fields[key] } else { nil }
    }
    var text: String? { if case .text(let value) = self { value } else { nil } }
    var bool: Bool? { if case .bool(let value) = self { value } else { nil } }
    var list: [Value]? { if case .list(let value) = self { value } else { nil } }
    var int: Int? {
        switch self {
        case .int(let value): Int(exactly: value)
        // A JavaScript peer writes a whole number past 32 bits as a double.
        case .double(let value): Int(exactly: value)
        default: nil
        }
    }
}

extension Value: ExpressibleByStringLiteral, ExpressibleByIntegerLiteral, ExpressibleByBooleanLiteral,
    ExpressibleByDictionaryLiteral, ExpressibleByArrayLiteral
{
    init(stringLiteral value: String) { self = .text(value) }
    init(integerLiteral value: Int64) { self = .int(value) }
    init(booleanLiteral value: Bool) { self = .bool(value) }
    init(arrayLiteral elements: Value...) { self = .list(elements) }
    init(dictionaryLiteral elements: (String, Value)...) {
        self = .map(Dictionary(elements) { _, last in last })
    }
}

// MARK: - Writing

extension Value {
    func write(to out: inout Data) {
        func number<Number: FixedWidthInteger>(_ tag: UInt8, _ value: Number) {
            out.append(tag)
            withUnsafeBytes(of: value.bigEndian) { out.append(contentsOf: $0) }
        }
        switch self {
        case .null: out.append(0xc0)
        case .bool(let value): out.append(value ? 0xc3 : 0xc2)
        case .int(let value): number(0xd3, value)
        case .double(let value): number(0xcb, value.bitPattern)
        case .text(let value):
            let count = value.utf8.count
            number(0xdb, UInt32(count))
            if value.utf8.withContiguousStorageIfAvailable({ out.append($0) }) == nil {
                out.append(contentsOf: value.utf8)
            }
        case .bytes(let value):
            number(0xc6, UInt32(value.count))
            out.append(value)
        case .list(let items):
            number(0xdd, UInt32(items.count))
            for item in items { item.write(to: &out) }
        case .map(let fields):
            number(0xdf, UInt32(fields.count))
            for (key, value) in fields {
                Value.text(key).write(to: &out)
                value.write(to: &out)
            }
        }
    }
}

// MARK: - Reading

extension Value {
    /// The one value in these bytes; more or fewer bytes than it takes are damage.
    init(_ bytes: UnsafeRawBufferPointer) throws {
        var reader = Reader(bytes: bytes)
        self = try reader.value(depth: 0)
        guard reader.at == bytes.count else { throw Broken() }
    }

    private struct Reader {
        let bytes: UnsafeRawBufferPointer
        var at = 0

        mutating func take(_ count: Int) throws -> UnsafeRawBufferPointer {
            guard count <= bytes.count - at else { throw Broken() }
            defer { at += count }
            return UnsafeRawBufferPointer(rebasing: bytes[at..<at + count])
        }
        mutating func number<Number: FixedWidthInteger>(_: Number.Type) throws -> Number {
            Number(bigEndian: try take(MemoryLayout<Number>.size).loadUnaligned(as: Number.self))
        }
        mutating func text(_ count: Int) throws -> Value {
            guard let text = String(validating: try take(count), as: UTF8.self) else { throw Broken() }
            return .text(text)
        }
        /// Every item takes a byte, so a count past the bytes left is damage and reserves nothing.
        func fits(_ count: Int) throws -> Int {
            guard count <= bytes.count - at else { throw Broken() }
            return count
        }
        mutating func list(_ count: Int, _ depth: Int) throws -> Value {
            var items: [Value] = []
            items.reserveCapacity(try fits(count))
            for _ in 0..<count { items.append(try value(depth: depth + 1)) }
            return .list(items)
        }
        mutating func map(_ count: Int, _ depth: Int) throws -> Value {
            var fields = [String: Value](minimumCapacity: try fits(count))
            for _ in 0..<count {
                guard case .text(let key) = try value(depth: depth + 1) else { throw Broken() }
                fields[key] = try value(depth: depth + 1)
            }
            return .map(fields)
        }

        mutating func value(depth: Int) throws -> Value {
            // The writer goes no deeper, and a crafted frame must not run out of stack.
            guard depth <= 64 else { throw Broken() }
            let tag = try number(UInt8.self)
            switch tag {
            case 0x00...0x7f: return .int(Int64(tag))
            case 0x80...0x8f: return try map(Int(tag & 0x0f), depth)
            case 0x90...0x9f: return try list(Int(tag & 0x0f), depth)
            case 0xa0...0xbf: return try text(Int(tag & 0x1f))
            case 0xc0: return .null
            case 0xc2: return .bool(false)
            case 0xc3: return .bool(true)
            case 0xc4: return .bytes(Data(try take(Int(try number(UInt8.self)))))
            case 0xc5: return .bytes(Data(try take(Int(try number(UInt16.self)))))
            case 0xc6: return .bytes(Data(try take(Int(try number(UInt32.self)))))
            case 0xca: return .double(Double(Float(bitPattern: try number(UInt32.self))))
            case 0xcb: return .double(Double(bitPattern: try number(UInt64.self)))
            case 0xcc: return .int(Int64(try number(UInt8.self)))
            case 0xcd: return .int(Int64(try number(UInt16.self)))
            case 0xce: return .int(Int64(try number(UInt32.self)))
            case 0xcf:
                guard let value = Int64(exactly: try number(UInt64.self)) else { throw Broken() }
                return .int(value)
            case 0xd0: return .int(Int64(try number(Int8.self)))
            case 0xd1: return .int(Int64(try number(Int16.self)))
            case 0xd2: return .int(Int64(try number(Int32.self)))
            case 0xd3: return .int(try number(Int64.self))
            case 0xd9: return try text(Int(try number(UInt8.self)))
            case 0xda: return try text(Int(try number(UInt16.self)))
            case 0xdb: return try text(Int(try number(UInt32.self)))
            case 0xdc: return try list(Int(try number(UInt16.self)), depth)
            case 0xdd: return try list(Int(try number(UInt32.self)), depth)
            case 0xde: return try map(Int(try number(UInt16.self)), depth)
            case 0xdf: return try map(Int(try number(UInt32.self)), depth)
            case 0xe0...0xff: return .int(Int64(Int8(bitPattern: tag)))
            // Extension types, which the lane does not use.
            default: throw Broken()
            }
        }
    }
}

extension String {
    fileprivate init?(validating bytes: UnsafeRawBufferPointer, as _: UTF8.Type) {
        guard let text = String(bytes: bytes, encoding: .utf8) else { return nil }
        self = text
    }
}
