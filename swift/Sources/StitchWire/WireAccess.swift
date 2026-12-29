import Foundation
import Security

/// What the QR code says: where to connect, and the one-time code that lets this device in.
public struct WirePairing: Sendable, Equatable {
    static let prefix = "stitchwire-pair:"

    struct Broker: Sendable, Equatable, Decodable {
        var urls: [URL]
        var certificateSha256: String?
        var device: String
        var code: String
    }
    /// The brokers that let this device in, the likelier first. A connection uses the first one.
    let brokers: [Broker]
    /// The machines this device may call, the inviting one first.
    public let nodes: [String]

    public init(link: String) throws {
        struct Version: Decodable { var v: Int }
        struct Link: Decodable {
            var brokers: [Broker]
            var nodes: [String]
        }
        let text = link.trimmingCharacters(in: .whitespacesAndNewlines)
        guard text.hasPrefix(Self.prefix),
            let json = Data(base64URL: String(text.dropFirst(Self.prefix.count))),
            let version = try? JSONDecoder().decode(Version.self, from: json)
        else { throw WireError.notAPairingLink }
        guard version.v == 1 else { throw WireError.pairingLinkIsNewer }
        guard let read = try? JSONDecoder().decode(Link.self, from: json),
            read.brokers.first?.urls.isEmpty == false, !read.nodes.isEmpty
        else { throw WireError.notAPairingLink }
        (brokers, nodes) = (read.brokers, read.nodes)
    }
}

/// How this device enters: where to, and with which key. A secret; it is kept in the Keychain only.
struct WireAccess: Codable, Sendable, Equatable {
    struct Pairing: Codable, Sendable, Equatable { var code, name: String }

    /// One broker that let this device in. Each knows the device by a name and a key of its own, so none
    /// of them can enter another one as this device.
    struct Broker: Codable, Sendable, Equatable {
        var urls: [URL]
        var certificateSha256: String?
        var device: String
        var key: String
        /// Present until the broker has let the device in for the first time.
        var pairing: Pairing?
    }

    /// The likelier first; a connection uses the first one. A list, so that a device with a second way to
    /// its machines keeps what it has when it is given one.
    var brokers: [Broker]
    var nodes: [String]

    init(_ link: WirePairing, name: String) {
        let broker = link.brokers[0]
        var random = SystemRandomNumberGenerator()
        let key = Data((0..<32).map { _ in UInt8.random(in: .min ... .max, using: &random) })
        brokers = [
            Broker(
                urls: broker.urls, certificateSha256: broker.certificateSha256, device: broker.device,
                key: key.base64URL, pairing: .init(code: broker.code, name: name))
        ]
        nodes = link.nodes
    }
}

/// Where the key of this device is kept.
public protocol WireVault: Sendable {
    func load(_ item: WireVaultItem) throws -> Data?
    func save(_ data: Data, as item: WireVaultItem) throws
    func delete(_ item: WireVaultItem) throws
}

public enum WireVaultItem: String, Sendable, CaseIterable {
    case access
    /// The key of a pairing that is not finished. It is written before the broker hears of it: when the
    /// answer is lost, the same code works again only with the same key.
    case pairing
}

/// The Keychain of this device. The key does not leave it: not to a backup, not to another device.
public struct WireKeychain: WireVault {
    public struct Failure: Error, Sendable { public let status: OSStatus }

    let service: String
    let accessGroup: String?

    /// `accessGroup` shares the key with the extensions of the application.
    public init(service: String, accessGroup: String? = nil) {
        (self.service, self.accessGroup) = (service, accessGroup)
    }

    private func query(_ item: WireVaultItem) -> [CFString: Any] {
        var query: [CFString: Any] = [
            kSecClass: kSecClassGenericPassword, kSecAttrService: service, kSecAttrAccount: item.rawValue,
        ]
        if let accessGroup { query[kSecAttrAccessGroup] = accessGroup }
        return query
    }

    public func load(_ item: WireVaultItem) throws -> Data? {
        var found: CFTypeRef?
        let question = query(item).merging([kSecReturnData: true]) { $1 }
        let status = SecItemCopyMatching(question as CFDictionary, &found)
        if status == errSecItemNotFound { return nil }
        guard status == errSecSuccess, let data = found as? Data else { throw Failure(status: status) }
        return data
    }

    public func save(_ data: Data, as item: WireVaultItem) throws {
        let value: [CFString: Any] = [
            kSecValueData: data,
            // Readable while the phone is locked, for what an application does in the background.
            kSecAttrAccessible: kSecAttrAccessibleAfterFirstUnlockThisDeviceOnly,
        ]
        var status = SecItemUpdate(query(item) as CFDictionary, value as CFDictionary)
        if status == errSecItemNotFound {
            status = SecItemAdd(query(item).merging(value) { $1 } as CFDictionary, nil)
        }
        guard status == errSecSuccess else { throw Failure(status: status) }
    }

    public func delete(_ item: WireVaultItem) throws {
        let status = SecItemDelete(query(item) as CFDictionary)
        guard status == errSecSuccess || status == errSecItemNotFound else { throw Failure(status: status) }
    }
}

extension WireVault {
    func access(_ item: WireVaultItem) throws -> WireAccess? {
        try load(item).flatMap { try? JSONDecoder().decode(WireAccess.self, from: $0) }
            .flatMap { $0.brokers.isEmpty ? nil : $0 }
    }
    func save(_ access: WireAccess, as item: WireVaultItem) throws {
        try save(JSONEncoder().encode(access), as: item)
    }
    /// Forgets this device. It does not revoke it: that is done on a machine it may call.
    public func forget() throws { for item in WireVaultItem.allCases { try delete(item) } }
}

extension Data {
    var base64URL: String {
        base64EncodedString().replacingOccurrences(of: "+", with: "-")
            .replacingOccurrences(of: "/", with: "_").replacingOccurrences(of: "=", with: "")
    }
    init?(base64URL text: String) {
        let plain = text.replacingOccurrences(of: "-", with: "+").replacingOccurrences(of: "_", with: "/")
        self.init(base64Encoded: plain + String(repeating: "=", count: (4 - plain.count % 4) % 4))
    }
}
