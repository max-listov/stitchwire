import CryptoKit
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
    /// Every broker turned this device away, and asking again changes nothing.
    case turnedAway(WireError.TurnedAway)
    case closed
}

/// This device on the wire. It holds one active connection across all of its brokers, switching to
/// another broker automatically when the current one dies, without eating battery on idle parallel
/// sockets.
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
    /// What the machines call this device. Derived from this device's Ed25519 key (v2) or kept from
    /// a legacy v1 pairing, identical across every broker.
    public nonisolated let device: String

    private var access: WireAccess
    private let vault: (any WireVault)?
    private let version: String
    private var preferredBroker = 0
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
    /// Delay before starting secondary brokers during failover so the last working broker gets first shot.
    private static let secondaryBrokerHeadStart = Duration.seconds(1)

    private init(access: WireAccess, vault: (any WireVault)?, version: String, preferredBroker: Int = 0) {
        self.access = access
        self.vault = vault
        self.version = version
        self.preferredBroker = preferredBroker
        nodes = access.nodes
        device = access.brokers[0].device
    }

    // MARK: Pairing

    /// Redeems a v2 pairing link across all reachable brokers in the link and stores the device's
    /// Ed25519 key and per-broker tokens in `vault`. Repeating with the same link is safe: a code
    /// whose first answer was lost works again with the same key and token. Brokers that did not
    /// answer stay in `access` with their key and `pairing` intact so a later connection finishes
    /// entry or drops them only on `pairing-refused`.
    public static func pair(
        link text: String, name: String, vault: any WireVault, version: String = "1"
    ) async throws -> WireConnection {
        let link = try WirePairing(link: text)
        let name = shown(name)
        guard !name.isEmpty else { throw WireError.invalidRequest("a device needs a name") }
        let previous = try vault.access(.pairing)
        let pending = try WireAccess(link, name: name, reusing: previous)
        try vault.save(pending, as: .pairing)

        let outcomes = await pairBrokers(pending.brokers, version: version)
        var kept: [WireAccess.Broker] = []
        var confirmedCount = 0
        var firstConfirmedIndex: Int?
        var firstTurnedAway: WireError.TurnedAway?
        var sawRejected = false
        for (broker, outcome) in outcomes {
            switch outcome {
            case .success(let opened):
                await opened.close()
                var settled = broker
                settled.pairing = nil
                if firstConfirmedIndex == nil { firstConfirmedIndex = kept.count }
                kept.append(settled)
                confirmedCount += 1
            case .failure(.turnedAway(let reason)):
                if firstTurnedAway == nil { firstTurnedAway = reason }
                if reason != .pairingRefused {
                    kept.append(broker)
                }
            case .failure(.rejected):
                sawRejected = true
                kept.append(broker)
            case .failure(.lost):
                kept.append(broker)
            }
        }
        guard confirmedCount > 0 else {
            if let reason = firstTurnedAway, outcomes.allSatisfy({
                if case .failure(.turnedAway) = $0.1 { return true }
                return false
            }) {
                try vault.delete(.pairing)
                throw WireError.turnedAway(reason)
            }
            if sawRejected { throw WireError.rejected }
            throw URLError(.cannotConnectToHost)
        }

        var saved = pending
        saved.brokers = kept
        try vault.save(saved, as: .access)
        try vault.delete(.pairing)

        let paired = WireConnection(
            access: saved, vault: vault, version: version, preferredBroker: firstConfirmedIndex ?? 0)
        await paired.start()
        return paired
    }

    /// Adds one or more additional brokers to an already-paired v2 device without scanning a QR code
    /// again and without dropping the active connection. Pending keys are persisted before dialling
    /// so a lost answer never orphans a broker that already recorded this device; a broker is dropped
    /// only when it explicitly answers `pairing-refused`.
    public func add(link text: String) async throws {
        guard state != .closed else { throw WireError.closed }
        let parsed = try WirePairing(link: text)
        guard let rawKey = access.identityKey,
            let privateKey = try? Curve25519.Signing.PrivateKey(rawRepresentation: rawKey)
        else {
            throw WireError.invalidRequest("pair this device again before adding another broker")
        }
        let name = access.deviceName ?? "Device"
        let (_, candidates) = try WireAccess.makeBrokerEntries(
            from: parsed, privateKey: privateKey, name: name, reusing: access.brokers)

        // Persist the generated keys and pairing metadata BEFORE dialling so a lost answer keeps
        // the broker recoverable on the next connection attempt.
        var staged = access
        var previousByKey: [String: WireAccess.Broker] = [:]
        for entry in candidates {
            if let existing = staged.brokers.firstIndex(where: {
                $0.urls == entry.urls && $0.certificateSha256 == entry.certificateSha256
            }) {
                previousByKey[entry.key] = staged.brokers[existing]
                staged.brokers[existing] = entry
            } else {
                staged.brokers.append(entry)
            }
        }
        for node in parsed.nodes where !staged.nodes.contains(node) {
            staged.nodes.append(node)
        }
        if let vault { try vault.save(staged, as: .access) }
        access = staged

        let outcomes = await Self.pairBrokers(candidates, version: version)

        var confirmedCount = 0
        var firstTurnedAway: WireError.TurnedAway?
        var sawRejected = false
        for (broker, outcome) in outcomes {
            switch outcome {
            case .success(let opened):
                await opened.close()
                if let idx = access.brokers.firstIndex(where: { $0.key == broker.key }) {
                    access.brokers[idx].pairing = nil
                }
                confirmedCount += 1
            case .failure(.turnedAway(let reason)):
                if firstTurnedAway == nil { firstTurnedAway = reason }
                if reason == .pairingRefused,
                    let idx = access.brokers.firstIndex(where: { $0.key == broker.key && $0.pairing != nil })
                {
                    if let previous = previousByKey[broker.key] {
                        access.brokers[idx] = previous
                    } else {
                        access.brokers.remove(at: idx)
                        if preferredBroker >= access.brokers.count { preferredBroker = 0 }
                    }
                }
            case .failure(.rejected):
                sawRejected = true
            case .failure(.lost):
                break
            }
        }
        if let vault { try vault.save(access, as: .access) }

        guard confirmedCount > 0 else {
            if let reason = firstTurnedAway, outcomes.allSatisfy({
                if case .failure(.turnedAway) = $0.1 { return true }
                return false
            }) {
                throw WireError.turnedAway(reason)
            }
            // At least one broker did not answer and remains persisted with its key and `pairing`.
            if case .turnedAway = state {
                enter(.waiting)
                running?.cancel()
                running = Task { await stay() }
            } else {
                pause?.cancel()
            }
            if sawRejected { throw WireError.rejected }
            throw URLError(.cannotConnectToHost)
        }

        if case .turnedAway = state {
            enter(.waiting)
            running?.cancel()
            running = Task { await stay() }
        } else {
            pause?.cancel()
        }
    }

    /// The connection of a device that was paired before; nil when it was not.
    public static func restore(from vault: any WireVault, version: String = "1") async throws -> WireConnection? {
        guard let access = try vault.access(.access) else { return nil }
        let connection = WireConnection(access: access, vault: vault, version: version)
        await connection.start()
        return connection
    }

    private static func pairBrokers(
        _ brokers: [WireAccess.Broker], version: String
    ) async -> [(WireAccess.Broker, Result<Link, Link.End>)] {
        await withTaskGroup(of: (Int, Result<Link, Link.End>).self) { group in
            for (index, broker) in brokers.enumerated() {
                group.addTask {
                    do {
                        return (index, .success(try await Self.connectBroker(broker, version: version)))
                    } catch {
                        return (index, .failure(error as? Link.End ?? .lost))
                    }
                }
            }
            var results: [Int: Result<Link, Link.End>] = [:]
            for await (index, result) in group { results[index] = result }
            return brokers.indices.map { (brokers[$0], results[$0] ?? .failure(.lost)) }
        }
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
        var switchedImmediately = false
        while let delay = await turn(&failures, switchedImmediately: &switchedImmediately) {
            await rest(delay)
        }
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
    private func turn(_ failures: inout Int, switchedImmediately: inout Bool) async -> Duration? {
        guard state != .closed else { return nil }
        enter(.connecting)
        let end: Link.End
        var activeBrokerIndex: Int?
        do {
            let (winnerIndex, entered) = try await enterAnyBroker()
            guard state != .closed else {
                await entered.close()
                return nil
            }
            activeBrokerIndex = winnerIndex
            preferredBroker = winnerIndex
            link = entered
            enter(.connected)
            settleAll(.success(entered))
            let since = ContinuousClock.now
            end = await entered.ended()
            link = nil
            // One that ends at once is a failure too, or broken brokers would be asked without a pause.
            let healthy = ContinuousClock.now - since > .seconds(10)
            if healthy {
                failures = 0
                switchedImmediately = false
            } else {
                failures += 1
            }
            let brokerCount = access.brokers.count
            if brokerCount > 1 {
                // Switch immediately to the next broker once; repeated short disconnects back off.
                preferredBroker = (winnerIndex + 1) % brokerCount
                if !switchedImmediately {
                    switchedImmediately = true
                    return .zero
                }
            }
        } catch {
            end = error as? Link.End ?? .lost
            failures += 1
        }
        guard state != .closed else { return nil }
        if case .turnedAway(let reason) = end {
            // `enterAnyBroker()` only throws `.turnedAway` when EVERY configured broker turned us away.
            if activeBrokerIndex == nil || access.brokers.count <= 1 {
                enter(.turnedAway(reason))
                settleAll(.failure(WireError.turnedAway(reason)))
                return nil
            }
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

    /// Tries the last working broker immediately and every other broker after a 1 s head start.
    /// The first broker to admit the device wins; `.turnedAway` is thrown ONLY when every remaining
    /// broker in `access.brokers` turned the device away. A pending broker (`pairing != nil`) clears
    /// its `pairing` once admitted and is removed only on explicit `pairing-refused`.
    private func enterAnyBroker() async throws -> (Int, Link) {
        let brokers = access.brokers
        guard !brokers.isEmpty else { throw Link.End.turnedAway(.pairingRefused) }
        let version = self.version
        let first = preferredBroker < brokers.count ? preferredBroker : 0
        let orderedIndices = [first] + brokers.indices.filter { $0 != first }
        let headStart = Self.secondaryBrokerHeadStart

        return try await withThrowingTaskGroup(of: (WireAccess.Broker, Result<Link, Link.End>).self) { group in
            for (rank, brokerIndex) in orderedIndices.enumerated() {
                let broker = brokers[brokerIndex]
                group.addTask {
                    if rank > 0 { try await Task.sleep(for: headStart) }
                    do {
                        let opened = try await Self.connectBroker(broker, version: version)
                        return (broker, .success(opened))
                    } catch {
                        return (broker, .failure(error as? Link.End ?? .lost))
                    }
                }
            }

            var turnedAwayCount = 0
            var prunedPendingCount = 0
            var firstTurnedAway: WireError.TurnedAway?
            var sawRejected = false
            while let (broker, result) = try await group.next() {
                switch result {
                case .success(let opened):
                    group.cancelAll()
                    while let other = await group.nextResult() {
                        if case .success((_, .success(let spare))) = other { await spare.close() }
                    }
                    if broker.pairing != nil,
                        let idx = access.brokers.firstIndex(where: { $0.key == broker.key })
                    {
                        access.brokers[idx].pairing = nil
                        try? vault?.save(access, as: .access)
                    }
                    let currentIndex = access.brokers.firstIndex(where: { $0.key == broker.key }) ?? 0
                    return (currentIndex, opened)
                case .failure(.turnedAway(let reason)):
                    if reason == .pairingRefused, broker.pairing != nil, access.brokers.count > 1,
                        let idx = access.brokers.firstIndex(where: { $0.key == broker.key && $0.pairing != nil })
                    {
                        access.brokers.remove(at: idx)
                        if preferredBroker >= access.brokers.count { preferredBroker = 0 }
                        try? vault?.save(access, as: .access)
                        prunedPendingCount += 1
                    } else {
                        turnedAwayCount += 1
                        if firstTurnedAway == nil { firstTurnedAway = reason }
                    }
                case .failure(.rejected):
                    sawRejected = true
                case .failure(.lost):
                    break
                }
            }
            let remainingCount = brokers.count - prunedPendingCount
            if remainingCount > 0 && turnedAwayCount == remainingCount, let reason = firstTurnedAway {
                throw Link.End.turnedAway(reason)
            }
            if remainingCount == 0 {
                throw Link.End.turnedAway(.pairingRefused)
            }
            throw sawRejected ? Link.End.rejected : Link.End.lost
        }
    }

    /// The first address of one broker that lets the device in. They are addresses of one broker,
    /// so a refusal from one of them settles that broker.
    private static func connectBroker(_ broker: WireAccess.Broker, version: String) async throws -> Link {
        try await withThrowingTaskGroup(of: Result<Link, Link.End>.self) { group in
            for (index, url) in broker.urls.enumerated() {
                group.addTask {
                    // The likelier address gets a start, and a dead one does not hold up the rest.
                    try await Task.sleep(for: .milliseconds(400 * index))
                    do {
                        return .success(
                            try await Link.connect(url, access: broker, version: version, within: Self.entry))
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
                case .failure(.turnedAway(let reason)):
                    group.cancelAll()
                    throw Link.End.turnedAway(reason)
                case .failure(let end):
                    if end == .rejected { last = end }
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
