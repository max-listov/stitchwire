import CryptoKit
import Foundation

/// One connection to a broker, from its handshake to its end. It is never repaired: `WireConnection`
/// makes the next one.
actor Link {
    /// Why a connection was not made, or ended.
    enum End: Error, Equatable {
        case turnedAway(WireError.TurnedAway)
        case rejected
        case lost
    }

    static let maxPayloadBytes = 1_048_576
    /// What a stream may send ahead of its reader. A quarter of the most the broker allows: enough to
    /// keep a mobile network busy, and little to throw away when the reader leaves.
    private static let windowBytes = 262_144
    /// The longest life the wire gives a stream; the service has its own, and the shorter one holds.
    private static let streamLifeMs: Int64 = 900_000
    /// Silence threshold while a call or stream open is waiting before probing the connection immediately.
    private static let quietCallProbeAfter = Duration.seconds(5)
    /// Bound for that immediate probe so a silently dead server fails well under 10 seconds.
    private static let quietCallProbeTimeout = Duration.seconds(3)

    private let access: WireAccess.Broker
    private let socket: URLSessionWebSocketTask
    private let session: URLSession
    private let watcher: Watcher
    private var version = ""
    private var end: End?
    private var ending: [CheckedContinuation<End, Never>] = []
    private var admission: CheckedContinuation<Void, any Error>?
    private var header: String?
    private var heard = ContinuousClock.now
    private var quietWatch: Task<Void, Never>?
    private var lastAck = 0

    private struct Waiting<Answer: Sendable> {
        let answer: CheckedContinuation<Answer, any Error>
        let timer: Task<Void, Never>

        func settle(_ result: Result<Answer, any Error>) {
            timer.cancel()
            answer.resume(with: result)
        }
        func stop(throwing error: any Error) { settle(.failure(error)) }
    }
    private var acks: [Int: Waiting<Value>] = [:]
    private var calls: [String: Waiting<WireAnswer>] = [:]
    private var feeds: [String: Feed] = [:]

    private init(_ url: URL, access: WireAccess.Broker) {
        self.access = access
        let configuration = URLSessionConfiguration.ephemeral
        configuration.waitsForConnectivity = false
        watcher = Watcher(certificate: access.certificateSha256)
        session = URLSession(configuration: configuration, delegate: watcher, delegateQueue: nil)
        socket = session.webSocketTask(with: url)
        socket.maximumMessageSize = Packet.maxBytes + 64
    }

    // MARK: Entering

    /// Returns when the broker has let the device in.
    static func connect(_ base: URL, access: WireAccess.Broker, version: String, within: Duration) async throws -> Link {
        guard var parts = URLComponents(url: base, resolvingAgainstBaseURL: false) else { throw End.lost }
        parts.scheme = parts.scheme == "https" ? "wss" : "ws"
        parts.path = "/socket.io/"
        parts.query = "EIO=4&transport=websocket"
        guard let url = parts.url else { throw End.lost }
        let link = Link(url, access: access)
        let timer = Task {
            try await Task.sleep(for: within)
            await link.finish(.lost)
        }
        defer { timer.cancel() }
        do {
            try await withTaskCancellationHandler {
                try await link.enter(version: version)
            } onCancel: {
                Task { await link.finish(.lost) }
            }
            try Task.checkCancellation()
            return link
        } catch {
            await link.finish(.lost)
            throw error
        }
    }

    /// The rest of the entry comes as messages: the server's greeting is answered with the key of this
    /// device, and that with a welcome or a refusal.
    private func enter(version: String) async throws {
        guard end == nil else { throw end ?? .lost }
        try await withCheckedThrowingContinuation { admission in
            self.admission = admission
            self.version = version
            watcher.ended = { [weak self] in Task { await self?.finish(.lost) } }
            socket.resume()
            listen()
        }
    }

    private func greeted(_ text: Substring) {
        struct Hello: Decodable { var pingInterval, pingTimeout: Int }
        struct Handshake: Encodable {
            struct Device: Encodable { var pairing: WireAccess.Pairing? }
            var nodeId, token: String
            var serves = false
            var version: String
            var protocolVersion = 1
            var device: Device
        }
        let handshake = Handshake(
            nodeId: access.device, token: access.key, version: version, device: .init(pairing: access.pairing))
        guard let hello = try? JSONDecoder().decode(Hello.self, from: Data(text.utf8)),
            let json = try? JSONEncoder().encode(handshake)
        else { return finish(.lost) }
        write(.string("40" + String(decoding: json, as: UTF8.self)))
        // The server pings; a silence longer than its own allowance means that the path is dead.
        let silence = Duration.milliseconds(hello.pingInterval + hello.pingTimeout)
        Task { [weak self] in await self?.watch(silence) }
    }

    // MARK: Ending

    func ended() async -> End {
        if let end { return end }
        return await withCheckedContinuation { ending.append($0) }
    }

    func close() { finish(.lost) }

    /// Everyone who waits is told once. What was sent may have been carried out, so it is "lost".
    private func finish(_ reason: End) {
        guard end == nil else { return }
        end = reason
        quietWatch?.cancel()
        quietWatch = nil
        socket.cancel(with: .goingAway, reason: nil)
        session.finishTasksAndInvalidate()
        admission?.resume(throwing: reason)
        admission = nil
        for ack in acks.values { ack.stop(throwing: URLError(.networkConnectionLost)) }
        for call in calls.values { call.stop(throwing: URLError(.networkConnectionLost)) }
        acks = [:]
        calls = [:]
        for id in feeds.keys { finish(feed: id, .failure(URLError(.networkConnectionLost))) }
        for waiting in ending { waiting.resume(returning: reason) }
        ending = []
    }

    /// Asks the other side to answer now: after a change of network, or a return to the screen, a socket
    /// looks open for minutes after its path is gone.
    func probe(within: Duration = .seconds(3)) {
        guard end == nil else { return }
        let asked = ContinuousClock.now
        socket.sendPing { [weak self] error in
            guard error == nil, let self else { return }
            Task { await self.hear() }
        }
        Task { [weak self] in
            try? await Task.sleep(for: within)
            await self?.finishIfSilent(since: asked)
        }
    }

    private func hear() {
        heard = .now
        if hasWaitingRequests { armQuietWatch() }
    }
    private func finishIfSilent(since moment: ContinuousClock.Instant) { if heard < moment { finish(.lost) } }

    private func watch(_ silence: Duration) async {
        while end == nil {
            try? await Task.sleep(until: heard + silence, clock: .continuous)
            finishIfSilent(since: .now - silence)
        }
    }

    private var hasWaitingRequests: Bool {
        !calls.isEmpty || !acks.isEmpty || feeds.values.contains { $0.head != nil }
    }

    /// Probes the socket once after 5 s of complete server silence while at least one call or
    /// stream open is waiting, so a silently dead broker is detected well under 10 s instead of
    /// waiting out the 30 s call deadline.
    private func armQuietWatch() {
        guard end == nil, quietWatch == nil, hasWaitingRequests else { return }
        let target = heard + Self.quietCallProbeAfter
        quietWatch = Task { [weak self] in
            guard (try? await Task.sleep(until: target, clock: .continuous)) != nil else { return }
            await self?.onQuietWatchFired(expectedDeadline: target)
        }
    }

    private func onQuietWatchFired(expectedDeadline: ContinuousClock.Instant) {
        quietWatch = nil
        guard end == nil, hasWaitingRequests else { return }
        if heard + Self.quietCallProbeAfter <= expectedDeadline {
            probe(within: Self.quietCallProbeTimeout)
        } else {
            // The server spoke while we slept; arm one fresh wait from the latest `heard`.
            armQuietWatch()
        }
    }

    // MARK: Sending

    private func write(_ message: URLSessionWebSocketTask.Message) {
        socket.send(message) { [weak self] error in
            guard error != nil, let self else { return }
            Task { await self.finish(.lost) }
        }
    }

    private typealias EncodedPacket = (header: String, frame: Data)

    /// Both messages are queued in one turn of the actor: nothing may come between a header and its body.
    private func send(_ encoded: EncodedPacket) {
        guard end == nil else { return }
        write(.string(encoded.header))
        write(.data(encoded.frame))
    }

    private func emit(_ event: String, _ body: Value, id: Int? = nil) {
        guard end == nil else { return }
        send(Packet(kind: .event, id: id, data: [.text(event), body]).encoded())
    }

    /// Runs MessagePack serialization and zstd compression off the `Link` actor so a large outbound
    /// frame never stalls heartbeats, acks, or concurrent replies on the connection.
    private nonisolated static func pack(_ packet: Packet) async -> EncodedPacket {
        packet.encoded()
    }

    private func reserveAck() throws -> Int {
        guard end == nil else { throw URLError(.cannotConnectToHost) }
        lastAck += 1
        return lastAck
    }

    /// An event already encoded off-actor that the broker acknowledges under `id`.
    private func ask(id: Int, encoded: EncodedPacket, by deadline: ContinuousClock.Instant) async throws -> Value {
        try await withTaskCancellationHandler {
            try Task.checkCancellation()
            guard end == nil else { throw URLError(.cannotConnectToHost) }
            return try await withCheckedThrowingContinuation { answer in
                acks[id] = Waiting(
                    answer: answer,
                    timer: timer(deadline) { await $0.settle(ack: id, .failure(URLError(.timedOut))) })
                send(encoded)
                armQuietWatch()
            }
        } onCancel: {
            Task { await self.settle(ack: id, .failure(CancellationError())) }
        }
    }

    private func timer(_ deadline: ContinuousClock.Instant, _ act: @escaping @Sendable (Link) async -> Void)
        -> Task<Void, Never>
    {
        Task { [weak self] in
            guard (try? await Task.sleep(until: deadline, clock: .continuous)) != nil, let self else { return }
            await act(self)
        }
    }

    private func settle(ack id: Int, _ result: Result<Value, any Error>) {
        acks.removeValue(forKey: id)?.settle(result)
    }

    // MARK: Listening

    /// One message at a time, so they are taken in their order. The connection is not held by the wait:
    /// the system never answers it when the socket failed before it opened.
    private func listen() {
        socket.receive { [weak self] result in
            guard let self else { return }
            Task { await self.take(result) }
        }
    }

    private func take(_ result: Result<URLSessionWebSocketTask.Message, any Error>) {
        guard end == nil else { return }
        guard case .success(let message) = result else { return finish(.lost) }
        heard = .now
        switch message {
        case .string("2"): write(.string("3"))
        case .string(let text) where text.hasPrefix("0"): greeted(text.dropFirst())
        case .string(let text) where text.hasPrefix("44"): finish(.rejected)
        case .string(let text) where text.hasPrefix("41"): finish(.lost)
        case .string(let text) where text.hasPrefix("45") || text.hasPrefix("46"): header = text
        case .string: break
        case .data(let frame):
            guard let header, let packet = try? Packet(header: header, frame: frame) else {
                // The lane is out of step, and there is no way to say which message was meant.
                return finish(.lost)
            }
            self.header = nil
            receive(packet)
        @unknown default: break
        }
        if end == nil { listen() }
    }

    private func receive(_ packet: Packet) {
        switch packet.kind {
        case .answer:
            if let id = packet.id { settle(ack: id, .success(packet.data.first ?? .null)) }
        case .event:
            // An event this build does not know is one a newer broker sends to those who do.
            guard let event = packet.data.first?.text, packet.data.count > 1 else { return }
            let body = packet.data[1]
            switch event {
            case "broker:welcome":
                admission?.resume()
                admission = nil
            case "device:refused":
                // A reason of a newer broker is not taken for a revocation: that would forget the key.
                let reason = body["reason"]?.text.flatMap(WireError.TurnedAway.init(rawValue:))
                finish(reason.map(End.turnedAway) ?? .lost)
            case "service:result": receive(result: body)
            case "stream:head", "stream:chunk", "stream:end", "stream:error": receive(event, body)
            default: break
            }
        }
    }

    // MARK: Calls

    nonisolated func call(_ route: WireRoute, by deadline: ContinuousClock.Instant) async throws -> WireAnswer {
        try Task.checkCancellation()
        let id = UUID().uuidString.lowercased()
        let packet = Packet(
            kind: .event,
            data: [
                .text("service:call"),
                [
                    "id": .text(id), "from": .text(access.device), "to": .text(route.node), "device": true,
                    "service": .text(route.service), "operation": .text(route.operation),
                    "payload": .text(route.payload), "timeoutMs": .int(Self.milliseconds(until: deadline)),
                ],
            ])
        let encoded = await Self.pack(packet)
        return try await sendCall(id: id, node: route.node, encoded: encoded, by: deadline)
    }

    private func sendCall(
        id: String, node: String, encoded: EncodedPacket, by deadline: ContinuousClock.Instant
    ) async throws -> WireAnswer {
        try await withTaskCancellationHandler {
            try Task.checkCancellation()
            guard end == nil else { throw URLError(.cannotConnectToHost) }
            return try await withCheckedThrowingContinuation { answer in
                calls[id] = Waiting(
                    answer: answer,
                    timer: timer(deadline) {
                        await $0.abandon(call: id, node, "caller-deadline", URLError(.timedOut))
                    })
                send(encoded)
                armQuietWatch()
            }
        } onCancel: {
            Task { await self.abandon(call: id, node, "caller-abort", CancellationError()) }
        }
    }

    private static func milliseconds(until deadline: ContinuousClock.Instant) -> Int64 {
        let left = (deadline - .now).components
        return min(30_000, max(1, left.seconds * 1000 + left.attoseconds / 1_000_000_000_000_000))
    }

    private func abandon(call id: String, _ node: String, _ origin: String, _ error: any Error) {
        guard let call = calls.removeValue(forKey: id) else { return }
        emit("service:cancel", ["id": .text(id), "to": .text(node), "origin": .text(origin)])
        call.settle(.failure(error))
    }

    private func receive(result: Value) {
        guard let id = result["id"]?.text, let call = calls.removeValue(forKey: id) else { return }
        guard let outcome = result["outcome"] else { return call.settle(.failure(WireError.unreadableAnswer)) }
        if outcome["status"]?.text == "response" {
            guard let status = outcome["httpStatus"]?.int, let payload = outcome["payload"]?.text else {
                return call.settle(.failure(WireError.unreadableAnswer))
            }
            let bytes = Data(payload.utf8)
            let (body, chunks) = AsyncThrowingStream<Data, any Error>.makeStream()
            if !bytes.isEmpty { chunks.yield(bytes) }
            chunks.finish()
            return call.settle(.success((status, body)))
        }
        call.settle(.failure(failure(outcome, code: "code")))
    }

    /// A call and a stream name the same refusals in two vocabularies; both are read here.
    private func failure(_ said: Value, code field: String) -> any Error {
        let detail = said["detail"]?.text.flatMap { $0.isEmpty ? nil : $0 }
        if said["refusal"]?.text == "capacity" || said[field]?.text == "capacity" {
            return WireError.busy(retryAfter: said["retryAfterMs"]?.int.map { Double($0) / 1000 })
        }
        if said["refusal"]?.text == "request" { return WireError.invalidRequest(detail) }
        switch said[field]?.text {
        case "denied", "unsupported": return WireError.denied(detail)
        case "invalid-request", "rejected": return WireError.invalidRequest(detail)
        case "invalid-response":
            return said["exceeded"]?.text == "response" ? WireError.answerTooLarge : WireError.unreadableAnswer
        case "timeout": return URLError(.timedOut)
        case "offline": return URLError(.cannotConnectToHost)
        default:
            return URLError(
                said["delivery"]?.text == "not-dispatched" ? .cannotConnectToHost : .networkConnectionLost)
        }
    }

    // MARK: Streams

    /// What is kept of a stream until its reader takes it.
    private struct Feed {
        let node: String
        var window = 0
        /// How much is read before more is asked for: often enough that the sender never stops.
        var refill = 1
        var nextSeq = 0
        var status: Int?
        var head: Waiting<Int>?
        var chunks: [Data] = []
        var read = 0
        var reader: CheckedContinuation<Data?, any Error>?
        var end: Result<Void, any Error>?
    }

    nonisolated func open(_ route: WireRoute, by deadline: ContinuousClock.Instant) async throws -> WireAnswer {
        try Task.checkCancellation()
        let id = UUID().uuidString.lowercased()
        let ackId = try await reserveAck()
        let packet = Packet(
            kind: .event, id: ackId,
            data: [
                .text("stream:open"),
                [
                    "streamId": .text(id), "ts": .text(Date.now.formatted(.iso8601)), "device": true,
                    "from": .text(access.device), "to": .text(route.node),
                    "source": [
                        "kind": "service", "service": .text(route.service), "operation": .text(route.operation),
                        "payload": .text(route.payload),
                    ],
                    "timeoutMs": .int(Self.streamLifeMs), "requestedWindowBytes": .int(Int64(Self.windowBytes)),
                ],
            ])
        let encoded = await Self.pack(packet)
        return try await finishOpen(id: id, node: route.node, ackId: ackId, encoded: encoded, by: deadline)
    }

    private func finishOpen(
        id: String, node: String, ackId: Int, encoded: EncodedPacket, by deadline: ContinuousClock.Instant
    ) async throws -> WireAnswer {
        guard end == nil else { throw URLError(.cannotConnectToHost) }
        feeds[id] = Feed(node: node)
        do {
            let admission = try await ask(id: ackId, encoded: encoded, by: deadline)
            guard admission["accepted"]?.bool == true, let limits = admission["limits"],
                let most = limits["maxWindowBytes"]?.int, let chunk = limits["maxChunkBytes"]?.int
            else {
                feeds[id] = nil
                throw failure(admission, code: "failure")
            }
            let window = min(Self.windowBytes, most)
            feeds[id]?.window = window
            feeds[id]?.refill = max(1, min(window / 4, window - chunk))
            credit(id, window)
            let status = try await head(id, by: deadline)
            let reader = FeedReader(link: self, id: id)
            return (status, AsyncThrowingStream { try await reader.next() })
        } catch {
            drop(feed: id, "the caller gave up before the stream opened")
            throw error
        }
    }

    private func head(_ id: String, by deadline: ContinuousClock.Instant) async throws -> Int {
        try await withTaskCancellationHandler {
            try Task.checkCancellation()
            guard let feed = feeds[id] else { throw URLError(.networkConnectionLost) }
            if let status = feed.status { return status }
            if case .failure(let error) = feed.end { throw error }
            return try await withCheckedThrowingContinuation { answer in
                feeds[id]?.head = Waiting(
                    answer: answer,
                    timer: timer(deadline) { await $0.settle(head: id, .failure(URLError(.timedOut))) })
                armQuietWatch()
            }
        } onCancel: {
            Task { await self.settle(head: id, .failure(CancellationError())) }
        }
    }

    private func settle(head id: String, _ result: Result<Int, any Error>) {
        if case .success(let status) = result, feeds[id]?.status == nil { feeds[id]?.status = status }
        let waiting = feeds[id]?.head
        feeds[id]?.head = nil
        waiting?.settle(result)
    }

    private func credit(_ id: String, _ bytes: Int) {
        lastAck += 1
        emit(
            "stream:window",
            ["streamId": .text(id), "from": .text(access.device), "creditBytes": .int(Int64(bytes))], id: lastAck)
    }

    private func receive(_ event: String, _ body: Value) {
        guard let id = body["streamId"]?.text, let feed = feeds[id], feed.end == nil else { return }
        switch event {
        case "stream:head":
            settle(head: id, .success(body["status"]?.int ?? 200))
        case "stream:chunk":
            let bytes: Data? =
                switch body["data"] {
                case .bytes(let data): data
                case .text(let text): Data(base64Encoded: text)
                default: nil
                }
            guard let bytes, body["seq"]?.int == feed.nextSeq else {
                // A piece is missing, so what follows is not the answer.
                emitCancel(id, "a chunk is missing or damaged")
                return finish(feed: id, .failure(URLError(.networkConnectionLost)))
            }
            settle(head: id, .success(200))
            feeds[id]?.nextSeq += 1
            if let reader = feed.reader {
                feeds[id]?.reader = nil
                took(id, bytes.count)
                reader.resume(returning: bytes)
            } else {
                feeds[id]?.chunks.append(bytes)
            }
        case "stream:end":
            let whole = body["reason"]?.text == "completed" && body["lastSeq"]?.int == feed.nextSeq - 1
            finish(feed: id, whole ? .success(()) : .failure(URLError(.networkConnectionLost)))
        default:
            // Before the answer began it is a refusal of the call; after that, whatever ended the
            // stream, its time and its size included, is a connection that has to be made again.
            let refusal = failure(body, code: "failure")
            finish(feed: id, .failure(feed.status == nil ? refusal : URLError(.networkConnectionLost)))
        }
    }

    private func finish(feed id: String, _ end: Result<Void, any Error>) {
        guard let feed = feeds[id], feed.end == nil else { return }
        feeds[id]?.end = end
        settle(head: id, end.map { 200 })
        guard let reader = feed.reader else { return }
        feeds[id] = nil
        reader.resume(with: end.map { nil })
    }

    private func took(_ id: String, _ bytes: Int) {
        guard let feed = feeds[id], feed.end == nil else { return }
        let read = feed.read + bytes
        feeds[id]?.read = read < feed.refill ? read : 0
        if read >= feed.refill { credit(id, read) }
    }

    fileprivate func next(_ id: String) async throws -> Data? {
        try await withTaskCancellationHandler {
            try Task.checkCancellation()
            guard let feed = feeds[id] else { return nil }
            if let first = feed.chunks.first {
                feeds[id]?.chunks.removeFirst()
                took(id, first.count)
                return first
            }
            if let end = feed.end {
                feeds[id] = nil
                try end.get()
                return nil
            }
            return try await withCheckedThrowingContinuation { feeds[id]?.reader = $0 }
        } onCancel: {
            Task { await self.drop(feed: id, "the reader left") }
        }
    }

    /// The reader is gone, so the service stops working for it.
    fileprivate func drop(feed id: String, _ reason: String) {
        guard let feed = feeds.removeValue(forKey: id) else { return }
        feed.head?.settle(.failure(CancellationError()))
        feed.reader?.resume(throwing: CancellationError())
        if feed.end == nil { emitCancel(id, reason) }
    }

    private func emitCancel(_ id: String, _ reason: String) {
        lastAck += 1
        emit("stream:cancel", ["streamId": .text(id), "from": .text(access.device), "reason": .text(reason)], id: lastAck)
    }
}

/// Lives as long as the body it fills: releasing the body unread ends the stream.
private final class FeedReader: Sendable {
    let link: Link
    let id: String

    init(link: Link, id: String) { (self.link, self.id) = (link, id) }
    deinit { Task { [link, id] in await link.drop(feed: id, "the reader left") } }

    func next() async throws -> Data? { try await link.next(id) }
}

/// Hears how the socket ends, and judges whom it speaks with: exactly one certificate is trusted when
/// the broker has its own, and the system decides otherwise.
private final class Watcher: NSObject, URLSessionTaskDelegate, @unchecked Sendable {
    private let sha256: String?
    /// Set once, before the socket starts.
    var ended: @Sendable () -> Void = {}

    init(certificate sha256: String?) { self.sha256 = sha256 }

    func urlSession(_: URLSession, task _: URLSessionTask, didCompleteWithError _: (any Error)?) { ended() }

    func urlSession(_: URLSession, didReceive challenge: URLAuthenticationChallenge) async
        -> (URLSession.AuthChallengeDisposition, URLCredential?)
    {
        guard let sha256, let trust = challenge.protectionSpace.serverTrust else {
            return (.performDefaultHandling, nil)
        }
        guard let leaf = (SecTrustCopyCertificateChain(trust) as? [SecCertificate])?.first,
            SHA256.hash(data: SecCertificateCopyData(leaf) as Data).map({ String(format: "%02x", $0) }).joined()
                == sha256
        else { return (.cancelAuthenticationChallenge, nil) }
        return (.useCredential, URLCredential(trust: trust))
    }
}
