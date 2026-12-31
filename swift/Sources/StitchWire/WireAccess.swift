import CryptoKit
import Foundation
import Security

/// What the QR code (or `add(link:)`) says: where to connect, and the one-time code per broker.
public struct WirePairing: Sendable, Equatable {
    static let prefix = "stitchwire-pair:"

    struct Broker: Sendable, Equatable, Decodable {
        var urls: [URL]
        var certificateSha256: String?
        var code: String
    }
    /// The brokers that let this device in, the likelier first (1..4).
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
        if version.v < 2 { throw WireError.pairingLinkIsOlder }
        guard version.v == 2 else { throw WireError.pairingLinkIsNewer }
        guard let read = try? JSONDecoder().decode(Link.self, from: json),
            !read.brokers.isEmpty, read.brokers.allSatisfy({ !$0.urls.isEmpty }), !read.nodes.isEmpty
        else { throw WireError.notAPairingLink }
        (brokers, nodes) = (read.brokers, read.nodes)
    }
}

/// How this device enters: its Ed25519 identity key (for v2 pairings) and independent per-broker
/// session tokens. Legacy v1 accesses stored in Keychain without `identityKey` keep decoding and
/// working against their single broker unchanged.
struct WireAccess: Codable, Sendable, Equatable {
    struct Pairing: Codable, Sendable, Equatable {
        var code: String
        var name: String
        var publicKey: String?
        var signature: String?
    }

    /// One broker that let this device in. Each broker receives its own random session token so no
    /// broker can impersonate this device to another broker.
    struct Broker: Codable, Sendable, Equatable {
        var urls: [URL]
        var certificateSha256: String?
        var device: String
        var key: String
        /// Present until the broker has let the device in for the first time.
        var pairing: Pairing?
    }

    var brokers: [Broker]
    var nodes: [String]
    /// 32-byte raw Ed25519 private key from which `device` is derived (`nil` on legacy v1 access).
    var identityKey: Data?
    /// Human-readable device name chosen at initial pairing, reused when adding another broker.
    var deviceName: String?

    static func deviceId(for publicKeyRaw: Data) -> String {
        let hex = SHA256.hash(data: publicKeyRaw).map { String(format: "%02x", $0) }.joined()
        return "device-" + String(hex.prefix(20))
    }

    static func signPairing(privateKey: Curve25519.Signing.PrivateKey, code: String, device: String) throws -> String {
        let payload = "stitchwire-device-pair:v2\n\(code)\n\(device)"
        let signature = try privateKey.signature(for: Data(payload.utf8))
        return signature.base64URL
    }

    static func randomToken() -> String {
        var random = SystemRandomNumberGenerator()
        return Data((0..<32).map { _ in UInt8.random(in: .min ... .max, using: &random) }).base64URL
    }

    static func makeBrokerEntries(
        from link: WirePairing,
        privateKey: Curve25519.Signing.PrivateKey,
        name: String,
        reusing previous: [Broker] = []
    ) throws -> (device: String, brokers: [Broker]) {
        let pubRaw = privateKey.publicKey.rawRepresentation
        let pubB64 = pubRaw.base64URL
        let device = Self.deviceId(for: pubRaw)
        let brokers: [Broker] = try link.brokers.map { entry in
            let reusedKey = previous.first(where: { $0.pairing?.code == entry.code })?.key
            let signature = try Self.signPairing(privateKey: privateKey, code: entry.code, device: device)
            return Broker(
                urls: entry.urls,
                certificateSha256: entry.certificateSha256,
                device: device,
                key: reusedKey ?? Self.randomToken(),
                pairing: Pairing(code: entry.code, name: name, publicKey: pubB64, signature: signature))
        }
        return (device, brokers)
    }

    init(_ link: WirePairing, name: String, reusing previous: WireAccess? = nil) throws {
        let privateKey: Curve25519.Signing.PrivateKey
        if let prevKey = previous?.identityKey,
            let restored = try? Curve25519.Signing.PrivateKey(rawRepresentation: prevKey)
        {
            privateKey = restored
        } else {
            privateKey = Curve25519.Signing.PrivateKey()
        }
        let (_, entries) = try Self.makeBrokerEntries(
            from: link, privateKey: privateKey, name: name, reusing: previous?.brokers ?? [])
        brokers = entries
        nodes = link.nodes
        identityKey = privateKey.rawRepresentation
        deviceName = name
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
