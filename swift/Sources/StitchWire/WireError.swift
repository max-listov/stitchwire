import Foundation

/// What a connection says that repeating the call does not mend.
///
/// A call that did not reach the machine, or whose connection ended, throws a `URLError` instead:
/// `.cannotConnectToHost` when nothing was sent, `.networkConnectionLost` when it broke later and the
/// call may have been carried out, `.timedOut` when no answer came in time.
public enum WireError: Error, Equatable, Sendable {
    /// Why a broker turns this device away. Only the person can help: pair again, or update.
    public enum TurnedAway: String, Sendable {
        /// The device was revoked, or never paired with this broker.
        case unknownDevice = "unknown-device"
        /// The invitation expired or was used by another device.
        case pairingRefused = "pairing-refused"
        /// This build of the application speaks no version that the broker speaks.
        case tooOld = "protocol"
    }

    case notAPairingLink
    /// The link was made by a newer StitchWire: update the application.
    case pairingLinkIsNewer
    /// The link was made by an older StitchWire (v1): update the machine first.
    case pairingLinkIsOlder
    case turnedAway(TurnedAway)
    /// The broker refused the connection without a reason, as one that knows no devices does.
    case rejected
    /// The machine, the service or the operation is closed to this device, or does not exist.
    case denied(String?)
    /// Too many calls at once; it clears on its own.
    case busy(retryAfter: TimeInterval?)
    /// The call itself is wrong: too large, or not what the service takes.
    case invalidRequest(String?)
    /// The answer is over the byte limit of the operation: ask for less.
    case answerTooLarge
    /// The answer is damaged.
    case unreadableAnswer
    case closed
}

extension WireError: LocalizedError {
    public var errorDescription: String? {
        switch self {
        case .notAPairingLink: "This is not a StitchWire pairing code."
        case .pairingLinkIsNewer: "This pairing code needs a newer version of the application."
        case .pairingLinkIsOlder: "This pairing code was made by an older StitchWire: update the machine first."
        case .turnedAway(.unknownDevice): "This device is no longer paired."
        case .turnedAway(.pairingRefused): "The pairing code expired or was already used."
        case .turnedAway(.tooOld): "The application is too old for this server."
        case .rejected: "The server refused the connection."
        case .denied(let detail): detail ?? "This device may not do that."
        case .busy: "The server is busy."
        case .invalidRequest(let detail): detail ?? "The request is not valid."
        case .answerTooLarge: "The answer is too large."
        case .unreadableAnswer: "The answer could not be read."
        case .closed: "The connection was closed."
        }
    }
}
