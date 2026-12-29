import Foundation
import Network

/// The answer of a service: its HTTP status as soon as it is known, and its body as it comes.
public typealias WireAnswer = (status: Int, body: AsyncThrowingStream<Data, any Error>)

struct WireRoute: Sendable { var node, service, operation, payload: String }

public enum WireState: Sendable, Equatable {
    case connecting
    case connected
    /// Not connected now; the next attempt comes on its own.
    case waiting
    /// The broker does not let this device in, and asking again changes nothing.
    case turnedAway(WireError.TurnedAway)
    case closed
}

/// This device on the wire. It connects by itself, and again after the network changes, the
/// application returns to the screen or the broker restarts.
///
///     let connection = try await WireConnection.pair(link: scanned, name: "Phone", vault: keychain)
///     let desk = connection.machine(connection.nodes[0])
///     let (status, body) = try await desk.open("example.notes", "list", Data("{}".utf8), false, 10)
///
/// It stays connected until `close()`, whether or not anyone holds it. It knows nothing of the services
/// it carries: a payload and an answer are the owner's own JSON.
public actor WireConnection {
    /// The machines this device may call. Each is asked on its own, and one that is off fails alone.
    public nonisolated let nodes: [String]
    /// What the machines call this device. The broker named it in the QR code, and hands every call over under
    /// this name. An application compares it with a name in what it is asked to sign: a service that is asked
    /// for it could say another.
    public nonisolated let device: String

    private let access: WireAccess.Broker
    private let version: String
    private var state = WireState.waiting
    private var watchers: [UUID: AsyncStream<WireState>.Continuation] = [:]
    private var link: Link?
    private var running: Task<Void, Never>?
    private var pause: Task<Void, Never>?
    private var waiting: [UUID: (answer: CheckedContinuation<Link, any Error>, timer: Task<Void, Never>)] = [:]
    private var failedAt: ContinuousClock.Instant?
    private var path: String?
    private let monitor = NWPathMonitor()
    private var returns: Task<Void, Never>?

    /// Time for one address to let the device in: a mobile network that takes longer is as good as none,
    /// and the next attempt may find a better one.
    private static let entry = Duration.seconds(10)

    private init(access: WireAccess, version: String) {
        (self.access, self.version, nodes) = (access.brokers[0], version, access.nodes)
        device = access.brokers[0].device
    }

    // MARK: Pairing

    /// Redeems the code of a QR and keeps the key of this device in `vault`. Repeating it with the same
    /// link is safe: a code whose first answer was lost works again on the device that used it.
    public static func pair(
        link text: String, name: String, vault: any WireVault, version: String = "1"
    ) async throws -> WireConnection {
        let link = try WirePairing(link: text)
        let name = shown(name)
        guard !name.isEmpty else { throw WireError.invalidRequest("a device needs a name") }
        var access = WireAccess(link, name: name)
        if let begun = try vault.access(.pairing)?.brokers[0], begun.device == access.brokers[0].device {
            access.brokers[0].key = begun.key
        }
        try vault.save(access, as: .pairing)
        let connection = WireConnection(access: access, version: version)
        let entered: Link
        do {
            entered = try await connection.enter()
        } catch Link.End.turnedAway(let reason) {
            try vault.delete(.pairing)
            throw WireError.turnedAway(reason)
        } catch Link.End.rejected {
            throw WireError.rejected
        } catch is Link.End {
            throw URLError(.cannotConnectToHost)
        }
        access.brokers[0].pairing = nil
        do {
            try vault.save(access, as: .access)
            try vault.delete(.pairing)
        } catch {
            await entered.close()
            throw error
        }
        await entered.close()
        let paired = WireConnection(access: access, version: version)
        await paired.start()
        return paired
    }

    /// The connection of a device that was paired before; nil when it was not.
    public static func restore(from vault: any WireVault, version: String = "1") async throws -> WireConnection? {
        guard let access = try vault.access(.access) else { return nil }
        let connection = WireConnection(access: access, version: version)
        await connection.start()
        return connection
    }

    /// The broker takes 64 UTF-16 units without control characters.
    private static func shown(_ name: String) -> String {
        var shown = ""
        let plain = name.unicodeScalars.filter { $0.properties.generalCategory != .control }
        for character in String(String.UnicodeScalarView(plain)).trimmingCharacters(in: .whitespacesAndNewlines) {
            if shown.utf16.count + character.utf16.count > 64 { break }
            shown.append(character)
        }
        return shown.trimmingCharacters(in: .whitespaces)
    }

    // MARK: Calling

    public nonisolated func machine(_ node: String) -> WireMachine { WireMachine(connection: self, node: node) }

    fileprivate func open(_ route: WireRoute, streams: Bool, timeout: TimeInterval) async throws -> WireAnswer {
        guard route.payload.utf8.count <= Link.maxPayloadBytes else {
            throw WireError.invalidRequest("a request holds at most \(Link.maxPayloadBytes) bytes")
        }
        // The wire waits 30 seconds for an answer, or for a stream to open, and no longer.
        let deadline = ContinuousClock.now + .seconds(min(30, max(0.001, timeout.isNaN ? 30 : timeout)))
        let link = try await ready(by: deadline)
        return streams ? try await link.open(route, by: deadline) : try await link.call(route, by: deadline)
    }

    /// The connection, or the outcome of the attempt that is being made.
    private func ready(by deadline: ContinuousClock.Instant) async throws -> Link {
        let id = UUID()
        return try await withTaskCancellationHandler {
            try Task.checkCancellation()
            if let link { return link }
            switch state {
            case .turnedAway(let reason): throw WireError.turnedAway(reason)
            case .closed: throw WireError.closed
            default: break
            }
            // Someone needs it now, so the pause ends; but callers that repeat do not make it a storm.
            if let failedAt, state == .waiting, ContinuousClock.now - failedAt < .seconds(1) {
                throw URLError(.cannotConnectToHost)
            }
            pause?.cancel()
            return try await withCheckedThrowingContinuation { answer in
                let timer = Task { [weak self] in
                    guard (try? await Task.sleep(until: deadline, clock: .continuous)) != nil else { return }
                    await self?.settle(id, .failure(URLError(.timedOut)))
                }
                waiting[id] = (answer, timer)
            }
        } onCancel: {
            Task { await self.settle(id, .failure(CancellationError())) }
        }
    }

    private func settle(_ id: UUID, _ result: Result<Link, any Error>) {
        guard let (answer, timer) = waiting.removeValue(forKey: id) else { return }
        timer.cancel()
        answer.resume(with: result)
    }
    private func settleAll(_ result: Result<Link, any Error>) { for id in waiting.keys { settle(id, result) } }

    // MARK: Staying connected

    /// The state now, and each one after it.
    public func states() -> AsyncStream<WireState> {
        let (states, watcher) = AsyncStream<WireState>.makeStream(bufferingPolicy: .bufferingNewest(8))
        let id = UUID()
        watcher.yield(state)
        if state == .closed { watcher.finish() }
        watchers[id] = watcher
        watcher.onTermination = { [weak self] _ in Task { await self?.forget(watcher: id) } }
        return states
    }
    private func forget(watcher id: UUID) { watchers[id] = nil }

    private func enter(_ next: WireState) {
        guard state != next else { return }
        state = next
        for watcher in watchers.values { watcher.yield(next) }
    }

    /// Ends the connection for good. The key stays in the vault: `restore` makes the next connection.
    public func close() async {
        guard state != .closed else { return }
        enter(.closed)
        running?.cancel()
        pause?.cancel()
        returns?.cancel()
        monitor.cancel()
        settleAll(.failure(WireError.closed))
        for watcher in watchers.values { watcher.finish() }
        await link?.close()
        link = nil
    }

    private func start() {
        monitor.pathUpdateHandler = { [weak self] path in
            let seen = "\(path.status) \(path.availableInterfaces.map(\.name)) \(path.gateways)"
            let usable = path.status == .satisfied
            Task { await self?.changed(path: seen, usable: usable) }
        }
        monitor.start(queue: DispatchQueue(label: "stitchwire.path"))
        returns = Task { [weak self] in
            guard let name = Self.returned else { return }
            for await _ in NotificationCenter.default.notifications(named: name).map({ _ in () }) {
                await self?.look()
            }
        }
        running = Task { await stay() }
    }

    private func stay() async {
        var failures = 0
        while let delay = await turn(&failures) { await rest(delay) }
    }

    private func changed(path seen: String, usable: Bool) {
        defer { path = seen }
        guard usable, let path, path != seen else { return }
        look()
    }

    /// Something happened that may have cut the connection, or made one possible.
    private func look() {
        pause?.cancel()
        if let link { Task { await link.probe() } }
    }

    /// One connection from its attempt to its end; how long to rest after it, or nil when it was the last.
    private func turn(_ failures: inout Int) async -> Duration? {
        guard state != .closed else { return nil }
        enter(.connecting)
        let end: Link.End
        do {
            let entered = try await enter()
            guard state != .closed else {
                await entered.close()
                return nil
            }
            link = entered
            enter(.connected)
            settleAll(.success(entered))
            let since = ContinuousClock.now
            end = await entered.ended()
            link = nil
            // One that ends at once is a failure too, or a broken broker would be asked without a pause.
            failures = ContinuousClock.now - since > .seconds(10) ? 0 : failures + 1
        } catch {
            end = error as? Link.End ?? .lost
            failures += 1
        }
        guard state != .closed else { return nil }
        if case .turnedAway(let reason) = end {
            enter(.turnedAway(reason))
            settleAll(.failure(WireError.turnedAway(reason)))
            return nil
        }
        enter(.waiting)
        settleAll(.failure(end == .rejected ? WireError.rejected : URLError(.cannotConnectToHost)))
        guard failures > 0 else { return .zero }
        failedAt = .now
        // Spread, so that the devices of a broker that restarted do not all come back at once.
        return .seconds(min(30, 0.5 * pow(2, Double(min(failures, 8) - 1))) * Double.random(in: 0.5...1))
    }

    private func rest(_ duration: Duration) async {
        guard state == .waiting else { return }
        let pause = Task { _ = try? await Task.sleep(for: duration) }
        self.pause = pause
        await pause.value
        self.pause = nil
    }

    /// The first address that lets the device in. They are addresses of one broker, so what one of them
    /// answers about the device is final.
    private func enter() async throws -> Link {
        let (access, version) = (access, version)
        return try await withThrowingTaskGroup(of: Result<Link, Link.End>.self) { group in
            for (index, url) in access.urls.enumerated() {
                group.addTask {
                    // The likelier address gets a start, and a dead one does not hold up the rest.
                    try await Task.sleep(for: .milliseconds(400 * index))
                    do {
                        return .success(
                            try await Link.connect(url, access: access, version: version, within: Self.entry))
                    } catch { return .failure(error as? Link.End ?? .lost) }
                }
            }
            var last = Link.End.lost
            while let result = try await group.next() {
                switch result {
                case .success(let link):
                    group.cancelAll()
                    while let other = await group.nextResult() {
                        if case .success(.success(let spare)) = other { await spare.close() }
                    }
                    return link
                case .failure(.turnedAway(let reason)): throw Link.End.turnedAway(reason)
                case .failure(let end): if end == .rejected { last = end }
                }
            }
            throw last
        }
    }

    #if os(iOS) || os(visionOS) || os(tvOS)
    /// Of UIKit, by name: an extension may not link what the application class needs.
    private static let returned: Notification.Name? = .init("UIApplicationWillEnterForegroundNotification")
    #else
    private static let returned: Notification.Name? = nil
    #endif
}

/// One machine of the owner, asked through the connection of this device.
public struct WireMachine: Sendable {
    let connection: WireConnection
    public let node: String

    /// Calls an operation of a service, and returns as soon as its status is known, whatever it is: a
    /// refusal of the service is an answer with its status and body.
    ///
    /// - `payload` is one JSON document, at most 1 MiB.
    /// - `streams`: the answer goes on. It is taken from the wire as it is read; its pieces end anywhere,
    ///   inside a line too. `timeout` is then the time to open it.
    /// - `timeout` in seconds, at most 30; a longer one is 30.
    ///
    /// Cancelling the task, or releasing the body unread, ends the call at the service too.
    @Sendable public func open(
        _ service: String, _ operation: String, _ payload: Data, _ streams: Bool, _ timeout: TimeInterval
    ) async throws -> WireAnswer {
        guard let json = String(data: payload, encoding: .utf8) else {
            throw WireError.invalidRequest("a payload is JSON in UTF-8")
        }
        return try await connection.open(
            WireRoute(node: node, service: service, operation: operation, payload: json), streams: streams,
            timeout: timeout)
    }
}
