import Foundation
import StitchWire

/// Takes one JSON command a line and answers with one line, so that a test which owns the broker can
/// drive a real client: `{"id":1,"do":"call",...}` → `{"id":1,...}`.

struct Folder: WireVault {
    let url: URL
    func load(_ item: WireVaultItem) throws -> Data? { try? Data(contentsOf: url.appending(path: item.rawValue)) }
    func save(_ data: Data, as item: WireVaultItem) throws { try data.write(to: url.appending(path: item.rawValue)) }
    func delete(_ item: WireVaultItem) throws { try? FileManager.default.removeItem(at: url.appending(path: item.rawValue)) }
}

struct Command: Decodable, Sendable {
    var id: Int
    var `do`: String
    var link, node, service, operation, payload: String?
    var timeout: Double?
    var stream: Int?
}

func say(_ line: [String: Any]) {
    let json = try! JSONSerialization.data(withJSONObject: line, options: [.sortedKeys])
    FileHandle.standardOutput.write(json + Data("\n".utf8))
}

func name(_ error: any Error) -> String {
    switch error {
    case let error as URLError:
        switch error.code {
        case .cannotConnectToHost: "cannotConnectToHost"
        case .networkConnectionLost: "networkConnectionLost"
        case .timedOut: "timedOut"
        default: "URLError \(error.code.rawValue)"
        }
    case is CancellationError: "cancelled"
    default: "\(error)"
    }
}

actor Driver {
    let vault: Folder
    var connection: WireConnection?
    var running: [Int: Task<Void, Never>] = [:]
    var bodies: [Int: AsyncThrowingStream<Data, any Error>] = [:]

    init(_ path: String) { vault = Folder(url: URL(filePath: path)) }

    func take(_ command: Command) {
        running[command.id] = Task {
            var answer: [String: Any]
            do { answer = try await run(command) } catch { answer = ["error": name(error)] }
            answer["id"] = command.id
            say(answer)
        }
    }

    private func use(_ connection: WireConnection) -> [String: Any] {
        self.connection = connection
        Task { for await state in await connection.states() { say(["state": "\(state)"]) } }
        return ["nodes": connection.nodes, "device": connection.device]
    }

    private func answer(_ command: Command, streams: Bool) async throws -> WireAnswer {
        guard let connection else { throw WireError.closed }
        return try await connection.machine(command.node ?? "").open(
            command.service ?? "", command.operation ?? "", Data((command.payload ?? "{}").utf8), streams,
            command.timeout ?? 5)
    }

    private func run(_ command: Command) async throws -> [String: Any] {
        switch command.do {
        case "pair":
            return use(try await WireConnection.pair(link: command.link ?? "", name: "Pocket", vault: vault))
        case "add":
            guard let connection else { throw WireError.closed }
            try await connection.add(link: command.link ?? "")
            return ["added": true]
        case "restore":
            guard let restored = try await WireConnection.restore(from: vault) else { return ["restored": false] }
            return use(restored)
        case "close":
            await connection?.close()
            return [:]
        case "call":
            let (status, body) = try await answer(command, streams: false)
            var whole = Data()
            for try await piece in body { whole += piece }
            return ["status": status, "body": String(decoding: whole, as: UTF8.self)]
        case "open":
            let (status, body) = try await answer(command, streams: true)
            bodies[command.id] = body
            return ["status": status]
        // One piece of a stream, and the end of it as a piece that is not there.
        case "next":
            var pieces = bodies[command.stream ?? 0]?.makeAsyncIterator()
            guard let piece = try await pieces?.next() else { return ["ended": true] }
            return ["piece": String(decoding: piece, as: UTF8.self)]
        case "release":
            bodies[command.stream ?? 0] = nil
            return [:]
        case "cancel":
            running[command.stream ?? 0]?.cancel()
            return [:]
        default: return ["error": "unknown command"]
        }
    }
}

let driver = Driver(CommandLine.arguments[1])
for try await line in FileHandle.standardInput.bytes.lines {
    await driver.take(try JSONDecoder().decode(Command.self, from: Data(line.utf8)))
}
