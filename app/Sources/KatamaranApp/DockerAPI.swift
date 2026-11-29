import Foundation

// MARK: - Engine API models
//
// Only the fields the app shows. Docker adds fields freely and leaves some
// out (or null), so nearly everything is optional.

/// One container from `GET /containers/json?all=1`.
struct ContainerSummary: Decodable, Identifiable, Equatable {
    var Id: String
    var Names: [String]
    var Image: String
    var ImageID: String?
    var Command: String?
    var Created: Int64?
    var State: String
    var Status: String
    var Ports: [ContainerPort]?
    var Labels: [String: String]?
    var NetworkSettings: SummaryNetworks?
    var Mounts: [ContainerMount]?

    var id: String { Id }
    var name: String { Names.first.map { $0.hasPrefix("/") ? String($0.dropFirst()) : $0 } ?? shortID }
    var shortID: String { String(Id.prefix(12)) }
    var running: Bool { State == "running" }
    var project: String? { Labels?[ComposeLabel.project].flatMap { $0.isEmpty ? nil : $0 } }
    var service: String? { Labels?[ComposeLabel.service] }
    var createdDate: Date? { Created.map { Date(timeIntervalSince1970: TimeInterval($0)) } }

    /// Published TCP ports, once each (Docker lists IPv4 and IPv6 separately).
    var publishedPorts: [UInt16] {
        var seen = Set<UInt16>()
        return (Ports ?? []).compactMap { p in
            guard let pub = p.PublicPort, p.type == "tcp", seen.insert(pub).inserted else { return nil }
            return pub
        }.sorted()
    }

    var networkNames: [String] { (NetworkSettings?.Networks ?? [:]).keys.sorted() }
    var volumeNames: [String] { (Mounts ?? []).filter { $0.type == "volume" }.compactMap(\.Name) }

    /// How the row's dot looks: running, paused, failed or stopped.
    var health: ContainerHealth {
        switch State {
        case "running": Status.contains("(unhealthy)") ? .failed : .running
        case "paused", "restarting", "created", "removing": .transitional
        case "dead": .failed
        default: ContainerSummary.exitCode(Status).map { $0 != 0 && $0 != 137 && $0 != 143 } == true ? .failed : .stopped
        }
    }

    /// The code in "Exited (1) 5 minutes ago".
    static func exitCode(_ status: String) -> Int? {
        guard status.hasPrefix("Exited ("), let close = status.firstIndex(of: ")") else { return nil }
        return Int(status[status.index(status.startIndex, offsetBy: 8)..<close])
    }
}

enum ContainerHealth { case running, transitional, failed, stopped }

enum ComposeLabel {
    static let project = "com.docker.compose.project"
    static let service = "com.docker.compose.service"
    static let workingDir = "com.docker.compose.project.working_dir"
    static let configFiles = "com.docker.compose.project.config_files"
}

struct ContainerPort: Decodable, Equatable {
    var IP: String?
    var PrivatePort: UInt16
    var PublicPort: UInt16?
    var type: String

    enum CodingKeys: String, CodingKey {
        case IP, PrivatePort, PublicPort
        case type = "Type"
    }
}

struct SummaryNetworks: Decodable, Equatable {
    var Networks: [String: EndpointSettings]?
}

struct EndpointSettings: Decodable, Equatable {
    var NetworkID: String?
    var IPAddress: String?
    var Gateway: String?
    var MacAddress: String?
}

struct ContainerMount: Decodable, Equatable {
    var type: String?
    var Name: String?
    var Source: String?
    var Destination: String?
    var RW: Bool?

    enum CodingKeys: String, CodingKey {
        case type = "Type"
        case Name, Source, Destination, RW
    }
}

/// `GET /containers/{id}/json`.
struct ContainerInspect: Decodable, Equatable {
    var Id: String
    var Name: String
    var Created: String?
    var Path: String?
    var Args: [String]?
    var State: InspectState
    var Image: String?
    var Config: InspectConfig
    var HostConfig: InspectHostConfig?
    var Mounts: [ContainerMount]?
    var NetworkSettings: InspectNetworkSettings?

    var name: String { Name.hasPrefix("/") ? String(Name.dropFirst()) : Name }
    var tty: Bool { Config.Tty ?? false }

    /// The command line, as `docker ps --no-trunc` would show it.
    var commandLine: String {
        ([Path ?? ""] + (Args ?? [])).filter { !$0.isEmpty }.map(shellQuote).joined(separator: " ")
    }

    /// `KEY=value` pairs split once, in Docker's order.
    var environment: [(String, String)] {
        (Config.Env ?? []).map { line in
            guard let eq = line.firstIndex(of: "=") else { return (line, "") }
            return (String(line[..<eq]), String(line[line.index(after: eq)...]))
        }
    }

    /// Published ports as "host → container/proto", sorted by host port.
    var portBindings: [PortBinding] {
        var out: [PortBinding] = []
        var seen = Set<String>()
        for (key, bindings) in NetworkSettings?.Ports ?? [:] {
            let parts = key.split(separator: "/")
            guard let container = parts.first.flatMap({ UInt16($0) }) else { continue }
            let proto = parts.count > 1 ? String(parts[1]) : "tcp"
            for b in bindings ?? [] {
                guard let host = b.HostPort.flatMap(UInt16.init) else { continue }
                if seen.insert("\(host)/\(container)/\(proto)").inserted {
                    out.append(PortBinding(host: host, container: container, proto: proto))
                }
            }
        }
        return out.sorted { ($0.host, $0.container) < ($1.host, $1.container) }
    }
}

struct PortBinding: Equatable {
    var host: UInt16
    var container: UInt16
    var proto: String
}

struct InspectState: Decodable, Equatable {
    var Status: String
    var Running: Bool?
    var ExitCode: Int?
    var StartedAt: String?
    var FinishedAt: String?
    var Health: InspectHealth?
}

struct InspectHealth: Decodable, Equatable {
    var Status: String?
}

struct InspectConfig: Decodable, Equatable {
    var Image: String?
    var Env: [String]?
    var Labels: [String: String]?
    var Tty: Bool?
    var WorkingDir: String?
    var User: String?
    var Hostname: String?
}

struct InspectHostConfig: Decodable, Equatable {
    var RestartPolicy: RestartPolicy?
    var NetworkMode: String?
}

struct RestartPolicy: Decodable, Equatable {
    var Name: String?
}

struct InspectNetworkSettings: Decodable, Equatable {
    var Networks: [String: EndpointSettings]?
    var Ports: [String: [HostBinding]?]?
}

struct HostBinding: Decodable, Equatable {
    var HostIp: String?
    var HostPort: String?
}

/// A volume from `GET /system/df?type=volume`, which also carries sizes.
struct VolumeInfo: Decodable, Identifiable, Equatable {
    var Name: String
    var Driver: String?
    var Mountpoint: String?
    var CreatedAt: String?
    var Labels: [String: String]?
    var UsageData: VolumeUsage?

    var id: String { Name }
    var size: Int64? { UsageData.flatMap { $0.Size >= 0 ? $0.Size : nil } }
    var refCount: Int64? { UsageData.flatMap { $0.RefCount >= 0 ? $0.RefCount : nil } }
    var project: String? { Labels?[ComposeLabel.project] }
}

struct VolumeUsage: Decodable, Equatable {
    var Size: Int64
    var RefCount: Int64
}

struct SystemDF: Decodable {
    var Volumes: [VolumeInfo]?
}

/// `GET /images/json`.
struct ImageInfo: Decodable, Identifiable, Equatable {
    var Id: String
    var RepoTags: [String]?
    var RepoDigests: [String]?
    var Created: Int64?
    var Size: Int64?
    var Containers: Int?
    var Labels: [String: String]?

    var id: String { Id }
    var shortID: String { String(Id.replacingOccurrences(of: "sha256:", with: "").prefix(12)) }
    var tags: [String] { (RepoTags ?? []).filter { $0 != "<none>:<none>" } }
    var name: String {
        if let t = tags.first { return t }
        if let d = RepoDigests?.first, let at = d.firstIndex(of: "@") { return String(d[..<at]) + " (untagged)" }
        return shortID
    }
    var createdDate: Date? { Created.map { Date(timeIntervalSince1970: TimeInterval($0)) } }
}

/// `GET /networks`.
struct NetworkInfo: Decodable, Identifiable, Equatable {
    var Name: String
    var Id: String
    var Created: String?
    var Scope: String?
    var Driver: String?
    var Internal: Bool?
    var IPAM: NetworkIPAM?
    var Labels: [String: String]?

    var id: String { Id }
    var shortID: String { String(Id.prefix(12)) }
    /// Docker's own networks, which can't be removed.
    var builtIn: Bool { ["bridge", "host", "none"].contains(Name) }
    var subnets: [String] { (IPAM?.Config ?? []).compactMap(\.Subnet) }
    var gateways: [String] { (IPAM?.Config ?? []).compactMap(\.Gateway) }
    var project: String? { Labels?[ComposeLabel.project] }
}

struct NetworkIPAM: Decodable, Equatable {
    var Driver: String?
    var Config: [IPAMConfig]?
}

struct IPAMConfig: Decodable, Equatable {
    var Subnet: String?
    var Gateway: String?
}

/// One line of `GET /events`.
struct DockerEvent: Decodable, Equatable {
    var `Type`: String?
    var Action: String?
    var Actor: EventActor?

    struct EventActor: Decodable, Equatable {
        var ID: String?
    }

    /// Events that change what the lists show; exec and attach chatter doesn't.
    var isRelevant: Bool {
        guard let a = Action else { return false }
        return !(a.hasPrefix("exec_") || ["attach", "detach", "resize", "top", "archive-path", "copy", "export"].contains(a))
    }
}

/// One reading of `GET /containers/{id}/stats`: cumulative counters, so rates
/// need two of them.
struct StatsSample: Equatable {
    var read: Date
    var cpuTotal: UInt64
    var systemTotal: UInt64
    var onlineCPUs: Int
    var memoryUsed: UInt64
    var memoryLimit: UInt64
    var netRx: UInt64
    var netTx: UInt64
    var blockRead: UInt64
    var blockWrite: UInt64
    var pids: UInt64

    /// Percent of one CPU, as `docker stats` shows it (400% = four busy CPUs).
    func cpuPercent(since prev: StatsSample) -> Double {
        guard cpuTotal >= prev.cpuTotal, systemTotal > prev.systemTotal else { return 0 }
        let cpu = Double(cpuTotal - prev.cpuTotal)
        let system = Double(systemTotal - prev.systemTotal)
        return cpu / system * Double(max(onlineCPUs, 1)) * 100
    }

    /// Bytes per second of each counter since `prev`.
    func rates(since prev: StatsSample) -> (rx: Double, tx: Double, read: Double, write: Double) {
        let dt = max(read.timeIntervalSince(prev.read), 0.001)
        func r(_ a: UInt64, _ b: UInt64) -> Double { a >= b ? Double(a - b) / dt : 0 }
        return (r(netRx, prev.netRx), r(netTx, prev.netTx), r(blockRead, prev.blockRead), r(blockWrite, prev.blockWrite))
    }

    /// The reading and, when Docker included one, the reading before it.
    static func parse(_ data: Data) throws -> (current: StatsSample, previous: StatsSample?) {
        let raw = try JSONDecoder().decode(RawStats.self, from: data)
        let mem = raw.memory_stats
        // Page cache doesn't count, as in `docker stats` (cgroup v2, then v1).
        let cache = mem?.stats?["inactive_file"] ?? mem?.stats?["total_inactive_file"] ?? 0
        let used = (mem?.usage ?? 0) >= cache ? (mem?.usage ?? 0) - cache : 0
        var rx: UInt64 = 0, tx: UInt64 = 0
        for n in (raw.networks ?? [:]).values { rx += n.rx_bytes ?? 0; tx += n.tx_bytes ?? 0 }
        var rd: UInt64 = 0, wr: UInt64 = 0
        for e in raw.blkio_stats?.io_service_bytes_recursive ?? [] {
            switch e.op?.lowercased() {
            case "read": rd += e.value ?? 0
            case "write": wr += e.value ?? 0
            default: break
            }
        }
        func sample(_ cpu: RawStats.CPU?, read: Date) -> StatsSample {
            StatsSample(
                read: read,
                cpuTotal: cpu?.cpu_usage?.total_usage ?? 0,
                systemTotal: cpu?.system_cpu_usage ?? 0,
                onlineCPUs: cpu?.online_cpus ?? cpu?.cpu_usage?.percpu_usage?.count ?? 1,
                memoryUsed: used, memoryLimit: mem?.limit ?? 0,
                netRx: rx, netTx: tx, blockRead: rd, blockWrite: wr,
                pids: raw.pids_stats?.current ?? 0)
        }
        let now = raw.read.flatMap(parseDockerDate) ?? Date()
        let current = sample(raw.cpu_stats, read: now)
        var previous: StatsSample? = nil
        if let pre = raw.precpu_stats, (pre.system_cpu_usage ?? 0) > 0 {
            previous = sample(pre, read: raw.preread.flatMap(parseDockerDate) ?? now.addingTimeInterval(-1))
            // Only the CPU counters are in the previous reading.
            previous?.netRx = rx; previous?.netTx = tx
            previous?.blockRead = rd; previous?.blockWrite = wr
        }
        return (current, previous)
    }

    private struct RawStats: Decodable {
        var read: String?
        var preread: String?
        var cpu_stats: CPU?
        var precpu_stats: CPU?
        var memory_stats: Memory?
        var networks: [String: Net]?
        var blkio_stats: Blkio?
        var pids_stats: Pids?

        struct CPU: Decodable {
            var cpu_usage: Usage?
            var system_cpu_usage: UInt64?
            var online_cpus: Int?
        }
        struct Usage: Decodable {
            var total_usage: UInt64?
            var percpu_usage: [UInt64]?
        }
        struct Memory: Decodable {
            var usage: UInt64?
            var limit: UInt64?
            var stats: [String: UInt64]?
        }
        struct Net: Decodable {
            var rx_bytes: UInt64?
            var tx_bytes: UInt64?
        }
        struct Blkio: Decodable {
            var io_service_bytes_recursive: [Entry]?
            struct Entry: Decodable {
                var op: String?
                var value: UInt64?
            }
        }
        struct Pids: Decodable {
            var current: UInt64?
        }
    }
}

private final class DockerDateFormatterCache: @unchecked Sendable {
    static let shared = DockerDateFormatterCache()
    private let lock = NSLock()
    private let fractional: ISO8601DateFormatter = {
        let f = ISO8601DateFormatter()
        f.formatOptions = [.withInternetDateTime, .withFractionalSeconds]
        return f
    }()
    private let whole: ISO8601DateFormatter = {
        let f = ISO8601DateFormatter()
        f.formatOptions = [.withInternetDateTime]
        return f
    }()

    func parse(_ s: String) -> Date? {
        guard !s.hasPrefix("0001-") else { return nil }
        // Foundation reads at most milliseconds; drop the rest of the fraction.
        if let dot = s.firstIndex(of: "."),
           let end = s[dot...].firstIndex(where: { $0 == "Z" || $0 == "+" || $0 == "-" }) {
            var t = s
            let frac = t[t.index(after: dot)..<end]
            t.replaceSubrange(dot..<end, with: "." + frac.prefix(3).padding(toLength: 3, withPad: "0", startingAt: 0))
            lock.lock(); defer { lock.unlock() }
            return fractional.date(from: t)
        }
        lock.lock(); defer { lock.unlock() }
        return whole.date(from: s)
    }
}

/// Docker's RFC 3339 timestamps, with or without nanoseconds.
func parseDockerDate(_ s: String) -> Date? {
    DockerDateFormatterCache.shared.parse(s)
}

func shellQuote(_ s: String) -> String {
    let safe = CharacterSet.alphanumerics.union(CharacterSet(charactersIn: "-_./:=@%+,"))
    if !s.isEmpty && s.unicodeScalars.allSatisfy(safe.contains) { return s }
    return "'" + s.replacingOccurrences(of: "'", with: "'\\''") + "'"
}

// MARK: - Streaming decoders

/// Splits a byte stream into lines, keeping a partial last line for later.
struct LineSplitter {
    private var pending = Data()

    mutating func feed(_ data: Data) -> [Data] {
        pending.append(data)
        var lines: [Data] = []
        var start = pending.startIndex
        while let nl = pending[start...].firstIndex(of: 0x0A) {
            var end = nl
            if end > start && pending[pending.index(before: end)] == 0x0D {
                end = pending.index(before: end)
            }
            lines.append(Data(pending[start..<end]))
            start = pending.index(after: nl)
        }
        if start > pending.startIndex {
            pending = start < pending.endIndex ? Data(pending[start...]) : Data()
        }
        return lines
    }

    /// Like `feed(_:)`, but caps each buffered line at `maxLineBytes` before appending.
    mutating func feedBounded(_ data: Data, maxLineBytes: Int) throws -> [Data] {
        var lines: [Data] = []
        var pos = data.startIndex
        while pos < data.endIndex {
            if let nl = data[pos...].firstIndex(of: 0x0A) {
                let piece = data[pos..<nl]
                guard pending.count + piece.count <= maxLineBytes else {
                    pending.removeAll(keepingCapacity: false)
                    throw SocketError.protocolError("stream line too long")
                }
                var line: Data
                if pending.isEmpty {
                    line = Data(piece)
                } else {
                    line = pending
                    line.append(piece)
                    pending.removeAll(keepingCapacity: false)
                }
                if line.last == 0x0D { line.removeLast() }
                lines.append(line)
                pos = data.index(after: nl)
            } else {
                let rest = data[pos...]
                guard pending.count + rest.count <= maxLineBytes else {
                    pending.removeAll(keepingCapacity: false)
                    throw SocketError.protocolError("stream line too long")
                }
                pending.append(rest)
                break
            }
        }
        return lines
    }

    /// What's left after the stream ended.
    mutating func flush() -> Data? {
        defer { pending = Data() }
        return pending.isEmpty ? nil : pending
    }
}

/// Splits the logs of a container without a TTY into its stdout and stderr
/// frames: an 8-byte header (stream, 0, 0, 0, big-endian length), then the
/// payload. With a TTY, the stream is the raw output.
struct LogDemuxer {
    enum Stream: UInt8 { case stdin = 0, stdout = 1, stderr = 2 }
    let multiplexed: Bool
    private var buffer: [UInt8] = []

    init(multiplexed: Bool) { self.multiplexed = multiplexed }

    mutating func feed(_ data: Data) -> [(Stream, Data)] {
        guard multiplexed else { return data.isEmpty ? [] : [(.stdout, data)] }
        buffer.append(contentsOf: data)
        var out: [(Stream, Data)] = []
        var i = 0
        while buffer.count - i >= 8 {
            let size = Int(buffer[i + 4]) << 24 | Int(buffer[i + 5]) << 16 | Int(buffer[i + 6]) << 8 | Int(buffer[i + 7])
            guard buffer.count - i - 8 >= size else { break }
            let stream = Stream(rawValue: buffer[i]) ?? .stdout
            out.append((stream, Data(buffer[(i + 8)..<(i + 8 + size)])))
            i += 8 + size
        }
        buffer.removeFirst(i)
        return out
    }
}

// MARK: - Client

/// Just enough HTTP/1.1 for the Docker Engine API on a Unix socket. Blocking:
/// call it off the main thread.
struct DockerClient: Sendable {
    let socketPath: String

    func request(_ method: String, _ path: String, timeout: TimeInterval = 15) throws -> (Int, Data) {
        try DockerClient.exchange(socketPath, host: "docker", method, path, timeout: timeout)
    }

    /// One HTTP request over a Unix socket, bounded by framing and `timeout`.
    static func exchange(_ socketPath: String, host: String, _ method: String, _ path: String,
                         timeout: TimeInterval) throws -> (Int, Data) {
        try HTTPUnixClient.exchange(socketPath: socketPath, host: host, method: method, path: path, timeout: timeout)
    }

    static func head(_ method: String, _ path: String, close: Bool = true, host: String = "docker") throws -> String {
        try HTTPRequestBuilder.buildHead(method: method, path: path, host: host, close: close)
    }

    /// Status code and body of a complete response (chunked or not).
    static func parse(_ raw: Data) throws -> (Int, Data) {
        try HTTPUnixClient.parse(raw)
    }

    /// Parses the status code and framing headers from an HTTP response head.
    static func parseResponseHead(_ head: Data) throws -> HTTPResponseHead {
        try HTTPResponseHead.parse(head)
    }

    /// The status code, and whether the body is chunked.
    static func parseHead(_ head: Data) throws -> (Int, Bool) {
        let parsed = try parseResponseHead(head)
        return (parsed.code, parsed.chunked)
    }

    /// Reads an HTTP error body without blocking indefinitely on keep-alive sockets.
    static func readErrorBody(
        from sock: UnixSocket,
        head: HTTPResponseHead,
        initial: Data,
        maxBytes: Int = 65_536,
        timeout: TimeInterval = 2
    ) -> Data {
        if head.code == 204 || head.code == 304 { return Data() }
        sock.setTimeout(timeout)
        if head.chunked {
            var decoder = ChunkedDecoder(maxBodyBytes: maxBytes, maxChunkSize: maxBytes)
            var out = Data()
            func append(_ piece: Data) {
                let remaining = maxBytes - out.count
                if remaining > 0 { out.append(piece.prefix(remaining)) }
            }
            if let piece = try? decoder.feed(initial) {
                append(piece)
            } else {
                return Data(initial.prefix(maxBytes))
            }
            while !decoder.finished && out.count < maxBytes {
                guard let more = try? sock.read(), !more.isEmpty else { break }
                guard let piece = try? decoder.feed(more) else { break }
                append(piece)
            }
            return out
        }
        if let length = head.contentLength {
            let target = min(length, maxBytes)
            var rest = Data(initial.prefix(maxBytes))
            while rest.count < target {
                guard let more = try? sock.read(max: min(65_536, maxBytes - rest.count)), !more.isEmpty else { break }
                rest.append(more.prefix(maxBytes - rest.count))
            }
            return rest
        }
        var rest = Data(initial.prefix(maxBytes))
        while rest.count < maxBytes {
            guard let more = try? sock.read(max: min(65_536, maxBytes - rest.count)), !more.isEmpty else { break }
            rest.append(more.prefix(maxBytes - rest.count))
        }
        return rest
    }

    /// API error `{"message": …}`, or the status code.
    static func failure(_ code: Int, _ body: Data, service: String = "Docker") -> SocketError {
        let msg = (try? JSONSerialization.jsonObject(with: body) as? [String: Any])?["message"] as? String
        return SocketError.protocolError(msg ?? "\(service) answered HTTP \(code)")
    }

    func get<T: Decodable>(_ path: String, as: T.Type = T.self, timeout: TimeInterval = 15) throws -> T {
        let (code, body) = try request("GET", path, timeout: timeout)
        guard code == 200 else { throw DockerClient.failure(code, body) }
        return try JSONDecoder().decode(T.self, from: body)
    }

    @discardableResult
    func send(_ method: String, _ path: String, timeout: TimeInterval = 60) throws -> Data {
        let (code, body) = try request(method, path, timeout: timeout)
        guard (200..<300).contains(code) || code == 304 else { throw DockerClient.failure(code, body) }
        return body
    }

    func containers() throws -> [ContainerSummary] { try get("/containers/json?all=1") }
    func inspect(_ id: String) throws -> ContainerInspect {
        try get("/containers/\(try PathEncoding.segment(id))/json")
    }
    func images() throws -> [ImageInfo] { try get("/images/json") }
    func networks() throws -> [NetworkInfo] { try get("/networks") }
    func volumes() throws -> [VolumeInfo] {
        try get("/system/df?type=volume", as: SystemDF.self, timeout: 60).Volumes ?? []
    }

    /// One reading, without the second Docker would wait for to fill in `precpu`.
    func stats(_ id: String) throws -> StatsSample {
        let seg = try PathEncoding.segment(id)
        let (code, body) = try request("GET", "/containers/\(seg)/stats?stream=false&one-shot=true", timeout: 10)
        guard code == 200 else { throw DockerClient.failure(code, body) }
        return try StatsSample.parse(body).current
    }

    func act(_ id: String, _ action: ContainerAction) throws {
        let seg = try PathEncoding.segment(id)
        switch action {
        case .start: try send("POST", "/containers/\(seg)/start")
        case .stop: try send("POST", "/containers/\(seg)/stop?t=5")
        case .restart: try send("POST", "/containers/\(seg)/restart?t=5")
        case .remove: try send("DELETE", "/containers/\(seg)?force=1")
        }
    }

    func removeVolume(_ name: String) throws { try send("DELETE", "/volumes/\(try PathEncoding.segment(name))") }
    func removeImage(_ id: String, force: Bool = true) throws {
        try send("DELETE", "/images/\(try PathEncoding.segment(id))\(force ? "?force=1" : "")")
    }
    func removeNetwork(_ id: String) throws { try send("DELETE", "/networks/\(try PathEncoding.segment(id))") }

    /// Remove everything of `kind` that nothing uses; returns the bytes freed.
    @discardableResult
    func prune(_ kind: DockerKind) throws -> Int64 {
        let path: String = switch kind {
        // Named volumes too, as `docker volume prune --all` does.
        case .volumes: "/volumes/prune?filters=" + (try PathEncoding.queryValue(#"{"all":["true"]}"#))
        // Every image no container uses, as `docker image prune --all`.
        case .images: "/images/prune?filters=" + (try PathEncoding.queryValue(#"{"dangling":["false"]}"#))
        case .networks: "/networks/prune"
        case .containers: "/containers/prune"
        }
        let body = try send("POST", path, timeout: 300)
        let obj = try? JSONSerialization.jsonObject(with: body) as? [String: Any]
        return (obj?["SpaceReclaimed"] as? NSNumber)?.int64Value ?? 0
    }
}

enum ContainerAction: Sendable { case start, stop, restart, remove }

enum DockerKind: String, CaseIterable, Sendable { case containers, volumes, images, networks }
