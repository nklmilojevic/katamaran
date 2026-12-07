import Foundation

struct BuildxCLI: Sendable {
    static let maxCommandOutputBytes = 32 * 1024 * 1024
    static let maxLogCaptureBytes = 32 * 1024 * 1024

    let docker: String
    let socket: String

    static func find() -> String? {
        let home = NSHomeDirectory()
        var dirs = (ProcessInfo.processInfo.environment["PATH"] ?? "").split(separator: ":").map(String.init)
        dirs += ["/opt/homebrew/bin", "/usr/local/bin", "\(home)/.nix-profile/bin", "/run/current-system/sw/bin",
                 "/nix/var/nix/profiles/default/bin", "\(home)/.docker/bin",
                 "/Applications/Docker.app/Contents/Resources/bin"]
        return dirs.map { ($0 as NSString).appendingPathComponent("docker") }
            .first { FileManager.default.isExecutableFile(atPath: $0) }
    }

    func process(_ args: [String]) -> Process {
        let p = Process()
        p.executableURL = URL(fileURLWithPath: docker)
        p.arguments = ["buildx"] + args.prefix(2) + ["--builder", "default"] + args.dropFirst(2)
        var env = ProcessInfo.processInfo.environment
        env["DOCKER_HOST"] = "unix://" + socket
        env["DOCKER_CONTEXT"] = nil
        env["BUILDX_BUILDER"] = nil
        env["NO_COLOR"] = "1"
        // EXTERNAL: Apps start with a bare PATH; credential helpers and plugins look there.
        let dir = (docker as NSString).deletingLastPathComponent
        env["PATH"] = ([dir, "/opt/homebrew/bin", "/usr/local/bin"] + (env["PATH"] ?? "/usr/bin:/bin").split(separator: ":").map(String.init))
            .joined(separator: ":")
        p.environment = env
        p.standardInput = FileHandle.nullDevice
        return p
    }

    @discardableResult
    func run(
        _ args: [String],
        timeout: TimeInterval = 30,
        progress: Bool = false,
        maxBytes: Int = maxCommandOutputBytes
    ) throws -> Data {
        let p = process(args)
        let out = try ProcessRunner.run(
            p,
            timeout: timeout,
            maxStdoutBytes: maxBytes,
            maxStderrBytes: maxBytes,
            stdoutOverflow: progress ? .keepTail : .keepHead,
            stderrOverflow: .keepTail
        )
        guard out.status == 0 else {
            throw SocketError.protocolError(BuildxCLI.message(out.stderr) ?? "docker buildx \(args.prefix(2).joined(separator: " ")) failed")
        }
        if !progress && out.stdoutTruncated {
            let limitText = maxBytes >= 1024 * 1024 ? "\(maxBytes / (1024 * 1024)) MiB" : "\(maxBytes) bytes"
            throw SocketError.protocolError("docker buildx output exceeded \(limitText) limit")
        }
        return progress ? out.stdout + out.stderr : out.stdout
    }

    func runLogs(
        _ args: [String],
        timeout: TimeInterval = 60,
        maxBytes: Int = maxLogCaptureBytes
    ) throws -> (text: String, truncated: Bool) {
        let p = process(args)
        let out = try ProcessRunner.run(
            p,
            timeout: timeout,
            maxStdoutBytes: maxBytes,
            maxStderrBytes: maxBytes,
            stdoutOverflow: .keepTail,
            stderrOverflow: .keepTail
        )
        guard out.status == 0 else {
            throw SocketError.protocolError(BuildxCLI.message(out.stderr) ?? "docker buildx \(args.prefix(2).joined(separator: " ")) failed")
        }
        let stdout = Self.trimPartialLeadingLine(out.stdout, truncated: out.stdoutTruncated)
        let stderr = Self.trimPartialLeadingLine(out.stderr, truncated: out.stderrTruncated)
        return (String(decoding: stdout + stderr, as: UTF8.self), out.truncated)
    }

    static func trimPartialLeadingLine(_ data: Data, truncated: Bool) -> Data {
        guard truncated, let nl = data.firstIndex(of: 0x0A) else { return data }
        return Data(data[data.index(after: nl)...])
    }

    static func message(_ stderr: Data) -> String? {
        let all = String(decoding: stderr, as: UTF8.self)
        if all.contains("is not a docker command") || all.contains("unknown command: docker buildx") {
            return "The Docker CLI has no Buildx plugin."
        }
        let lines = all.split(separator: "\n").map {
            $0.trimmingCharacters(in: .whitespaces)
        }.filter { !$0.isEmpty }
        guard var last = lines.last(where: { $0.hasPrefix("ERROR:") }) ?? lines.last else { return nil }
        if last.hasPrefix("ERROR:") { last = last.dropFirst(6).trimmingCharacters(in: .whitespaces) }
        return last
    }
}

@MainActor
final class BuildLog {
    nonisolated static let maxLines = 10_000

    let maxLines: Int
    private(set) var parser = BuildProgressParser()
    private(set) var lines: [String] = []
    private(set) var truncated = false
    private(set) var trimGeneration = 0
    private(set) var finished = false
    private(set) var error: String?
    fileprivate var process: Process?
    fileprivate var readHandle: FileHandle?
    fileprivate var completion: StreamCompletion?
    fileprivate var cancelled = false
    private var splitter = LineSplitter()

    init(maxLines: Int = BuildLog.maxLines) {
        self.maxLines = max(1, maxLines)
    }

    fileprivate func cancel() {
        cancelled = true
        completion?.cancel()
        completion = nil
        readHandle?.readabilityHandler = nil
        readHandle = nil
        if let p = process, p.isRunning { p.terminate() }
        process = nil
    }

    fileprivate func append(_ data: Data) {
        for l in splitter.feed(data) { add(String(decoding: l, as: UTF8.self)) }
    }

    func add(_ line: String) {
        let clean = stripANSI(line)
        lines.append(clean)
        if lines.count > maxLines {
            lines.removeFirst(lines.count - maxLines)
            truncated = true
            trimGeneration += 1
        }
        parser.feed(line: clean)
    }

    func finish(_ error: String?) {
        if let rest = splitter.flush() { add(String(decoding: rest, as: UTF8.self)) }
        finished = true
        self.error = error
        completion = nil
        readHandle = nil
        process = nil
    }

    func set(_ text: String, truncated: Bool = false) {
        if !lines.isEmpty || truncated { trimGeneration += 1 }
        lines = []
        parser = BuildProgressParser()
        self.truncated = truncated
        for l in text.split(separator: "\n", omittingEmptySubsequences: false) { add(String(l)) }
        while lines.last?.isEmpty == true { lines.removeLast() }
        finished = true
    }
}

@MainActor
final class BuildStore {
    static let shared = BuildStore()

    private(set) var socket: String?
    private(set) var records: [BuildRecord] = []
    private(set) var loaded = false
    private(set) var loadError: String?
    private(set) var infos: [String: BuildInfo] = [:]
    private var logs: [String: BuildLog] = [:]
    private var fetchingInfo: Set<String> = []
    private var failedInfo: [String: Date] = [:]
    private var prefetchingInfo = false
    private var fetchingList = false
    private(set) var connectionEpoch: UInt64 = 0
    static let inspectRetryCooldown: TimeInterval = 30
    private var timer: Timer?
    private var ticker: Timer?
    private var observers: [(BuildStore) -> Void] = []
    private var cli: BuildxCLI?
    private var refreshSoon: DispatchWorkItem?
    private var logChangedWork: DispatchWorkItem?

    var visible = false { didSet { if visible != oldValue { activityChanged() } } }
    var windowOpen = false { didSet { if windowOpen != oldValue { activityChanged() } } }

    func observe(_ f: @escaping (BuildStore) -> Void) { observers.append(f) }
    private func changed() { observers.forEach { $0(self) } }

    private func scheduleLogChanged() {
        guard logChangedWork == nil else { return }
        let w = DispatchWorkItem { [weak self] in
            MainActor.assumeIsolated {
                guard let self else { return }
                self.logChangedWork = nil
                self.changed()
            }
        }
        logChangedWork = w
        DispatchQueue.main.asyncAfter(deadline: .now() + 0.08, execute: w)
    }

    // EXTERNAL: Status from `inspect` when known: `ls` calls a canceled build an error.
    func status(_ r: BuildRecord) -> BuildStatus {
        if r.isRunning { return .running }
        return infos[r.id]?.status ?? r.status
    }

    var running: [BuildRecord] { records.filter(\.isRunning) }

    func record(_ id: String) -> BuildRecord? { records.first { $0.id == id } }

    func setRecordForTesting(_ record: BuildRecord, log: BuildLog) {
        records = [record]
        loaded = true
        logs[record.id] = log
        changed()
    }

    func follow(_ socket: String?) {
        guard socket != self.socket else { return }
        connectionEpoch &+= 1
        self.socket = socket
        logChangedWork?.cancel()
        logChangedWork = nil
        logs.values.forEach { $0.cancel() }
        logs = [:]
        infos = [:]
        fetchingInfo = []
        failedInfo = [:]
        prefetchingInfo = false
        fetchingList = false
        records = []
        loaded = false
        loadError = nil
        cli = nil
        if let socket {
            if let docker = BuildxCLI.find() { cli = BuildxCLI(docker: docker, socket: socket) }
            else { loadError = "Builds are read with the Docker CLI, which isn’t installed." }
        }
        activityChanged()
        changed()
    }

    func engineEvent(_ e: DockerEvent) {
        guard e.Type == "image", ["create", "tag", "untag", "delete"].contains(e.Action ?? "") else { return }
        guard windowOpen else { return }
        refreshSoon?.cancel()
        let w = DispatchWorkItem { [weak self] in self?.refresh() }
        refreshSoon = w
        DispatchQueue.main.asyncAfter(deadline: .now() + 0.3, execute: w)
    }

    private func activityChanged() {
        timer?.invalidate()
        timer = nil
        let interval: TimeInterval? = (cli == nil || !windowOpen) ? nil : visible ? (running.isEmpty ? 2 : 1.5) : 10
        if let interval {
            if !loaded || visible { refresh() }
            let t = Timer(timeInterval: interval, repeats: true) { [weak self] _ in
                MainActor.assumeIsolated { self?.refresh() }
            }
            t.tolerance = interval * 0.2
            RunLoop.main.add(t, forMode: .common)
            timer = t
        }
        let tick = windowOpen && visible && !running.isEmpty
        if tick, ticker == nil {
            let t = Timer(timeInterval: 1, repeats: true) { [weak self] _ in
                MainActor.assumeIsolated { self.map { $0.changed() } }
            }
            t.tolerance = 0.2
            RunLoop.main.add(t, forMode: .common)
            ticker = t
        } else if !tick {
            ticker?.invalidate()
            ticker = nil
        }
        if !visible || !windowOpen {
            logChangedWork?.cancel()
            logChangedWork = nil
            for (id, log) in logs where !log.finished {
                log.cancel()
                logs[id] = nil
            }
        } else {
            for r in running { _ = log(r.id) }
        }
    }

    func refresh() {
        guard let cli, !fetchingList else { return }
        fetchingList = true
        let sock = socket
        let epoch = connectionEpoch
        BlockingIO.run(on: BlockingIO.buildx) {
            var list: [BuildRecord]? = nil
            var problem: String? = nil
            do { list = BuildRecord.parseList(try cli.run(["history", "ls", "--format", "json"])) }
            catch { problem = error.localizedDescription }
            return (list, problem)
        } completion: { [weak self] l, p in
            guard let self, self.connectionEpoch == epoch, self.socket == sock else { return }
            self.fetchingList = false
            self.apply(l, error: p)
        }
    }

    private func apply(_ list: [BuildRecord]?, error: String?) {
        let wasRunning = Set(running.map(\.id))
        var dirty = error != loadError || !loaded
        loadError = error
        loaded = true
        if let list, list != records {
            records = list
            dirty = true
        }
        let ids = Set(records.map(\.id))
        for id in wasRunning where !(record(id)?.isRunning ?? true) {
            infos[id] = nil
            failedInfo.removeValue(forKey: id)
            if logs[id]?.finished == true || logs[id]?.process == nil { logs[id] = nil }
        }
        for id in infos.keys where !ids.contains(id) { infos[id] = nil }
        failedInfo = failedInfo.filter { ids.contains($0.key) }
        for id in logs.keys where !ids.contains(id) { logs[id]?.cancel(); logs[id] = nil }
        if wasRunning != Set(running.map(\.id)) { activityChanged() }
        if visible { fetchInfos() }
        if dirty { changed() }
    }

    nonisolated static func nextInfoToFetch(
        records: [BuildRecord],
        infos: [String: BuildInfo],
        fetching: Set<String>,
        failedRetryAfter: [String: Date],
        now: Date = Date(),
        limit: Int = 60
    ) -> String? {
        records.prefix(limit).first { r in
            guard !fetching.contains(r.id), infos[r.id] == nil else { return false }
            if let retryAfter = failedRetryAfter[r.id], retryAfter > now { return false }
            return true
        }?.id
    }

    private func fetchInfo(for id: String, isPrefetch: Bool) {
        guard let cli, !fetchingInfo.contains(id) else {
            if isPrefetch { prefetchingInfo = false }
            return
        }
        fetchingInfo.insert(id)
        let sock = socket
        let epoch = connectionEpoch
        BlockingIO.run(on: BlockingIO.buildx) {
            try? BuildInfo.parse(cli.run(["history", "inspect", "--format", "json", "--", id]))
        } completion: { [weak self] info in
            guard let self, self.connectionEpoch == epoch, self.socket == sock else { return }
            self.fetchingInfo.remove(id)
            if isPrefetch { self.prefetchingInfo = false }
            guard self.record(id) != nil else {
                if isPrefetch { self.fetchInfos() }
                return
            }
            if let info {
                self.failedInfo.removeValue(forKey: id)
                self.infos[id] = info
                self.changed()
            } else {
                self.failedInfo[id] = Date().addingTimeInterval(Self.inspectRetryCooldown)
            }
            if isPrefetch { self.fetchInfos() }
        }
    }

    private func fetchInfos() {
        guard cli != nil, !prefetchingInfo else { return }
        guard let id = Self.nextInfoToFetch(
            records: records,
            infos: infos,
            fetching: fetchingInfo,
            failedRetryAfter: failedInfo
        ) else { return }
        prefetchingInfo = true
        fetchInfo(for: id, isPrefetch: true)
    }

    func info(_ id: String) -> BuildInfo? {
        if let existing = infos[id] { return existing }
        let now = Date()
        let eligible = failedInfo[id].map { now >= $0 } ?? true
        if record(id) != nil, !fetchingInfo.contains(id), eligible {
            fetchInfo(for: id, isPrefetch: false)
        }
        return nil
    }

    func log(_ id: String) -> BuildLog? {
        if let l = logs[id] { return l }
        guard let cli, let r = record(id) else { return nil }
        let log = BuildLog()
        logs[id] = log
        if r.isRunning {
            guard visible else { logs[id] = nil; return nil }
            let p = cli.process(["history", "logs", "--progress", "plain", "--", id])
            let out = Pipe()
            p.standardOutput = out
            p.standardError = out
            let readHandle = out.fileHandleForReading
            let coord = StreamCompletion()
            let epoch = connectionEpoch
            let finishOnMain: @Sendable (Int32) -> Void = { [weak self, weak log] code in
                DispatchQueue.main.async {
                    MainActor.assumeIsolated {
                        guard let log, !log.cancelled else { return }
                        log.finish(code == 0 ? nil : "The build’s progress stopped.")
                        guard let self, self.connectionEpoch == epoch else { return }
                        self.logChangedWork?.cancel()
                        self.logChangedWork = nil
                        self.changed()
                        self.refresh()
                    }
                }
            }

            readHandle.readabilityHandler = { [weak self, weak log] h in
                let d = h.availableData
                if d.isEmpty {
                    h.readabilityHandler = nil
                    if let code = coord.markEOF() { finishOnMain(code) }
                    return
                }
                DispatchQueue.main.async {
                    MainActor.assumeIsolated {
                        guard let log, !log.cancelled else { return }
                        log.append(d)
                        self?.scheduleLogChanged()
                    }
                }
            }
            p.terminationHandler = { p in
                let code = coord.markExited(p.terminationStatus) { timedOutCode in
                    readHandle.readabilityHandler = nil
                    finishOnMain(timedOutCode)
                }
                if let code { finishOnMain(code) }
            }
            log.process = p
            log.readHandle = readHandle
            log.completion = coord
            do {
                try p.run()
            } catch {
                coord.cancel()
                readHandle.readabilityHandler = nil
                p.terminationHandler = nil
                log.finish(error.localizedDescription)
            }
        } else {
            let sock = socket
            let epoch = connectionEpoch
            BlockingIO.run(on: BlockingIO.buildx) {
                var text = "", truncated = false, problem: String? = nil
                do {
                    let res = try cli.runLogs(["history", "logs", "--progress", "plain", "--", id], timeout: 60)
                    text = res.text
                    truncated = res.truncated
                } catch {
                    problem = error.localizedDescription
                }
                return (text, truncated, problem)
            } completion: { [weak self] t, truncated, p in
                guard let self, self.connectionEpoch == epoch, self.socket == sock, self.logs[id] === log else { return }
                log.set(t, truncated: truncated)
                if let p { log.finish(p) }
                self.trimLogs(keeping: id)
                self.changed()
            }
        }
        return log
    }

    private var recent: [String] = []
    private func trimLogs(keeping id: String) {
        recent.removeAll { $0 == id }
        recent.append(id)
        while recent.count > 12 {
            let old = recent.removeFirst()
            if logs[old]?.finished == true { logs[old] = nil }
        }
    }

    var onError: (String, String) -> Void = { _, _ in }

    func remove(_ ids: [String]) {
        guard let cli, !ids.isEmpty else { return }
        perform(ids.count == 1 ? "Couldn’t delete the build record" : "Couldn’t delete the build records") {
            try cli.run(["history", "rm", "--"] + ids)
        }
    }

    func removeAll() {
        guard let cli else { return }
        perform("Couldn’t clear the build history") { try cli.run(["history", "rm", "--all"]) }
    }

    private func perform(_ what: String, _ body: @escaping @Sendable () throws -> Void) {
        let epoch = connectionEpoch
        BlockingIO.run(on: BlockingIO.buildx) {
            var failure: String? = nil
            do { try body() } catch { failure = error.localizedDescription }
            return failure
        } completion: { [weak self] err in
            guard let self, self.connectionEpoch == epoch else { return }
            if let err { self.onError(what, err) }
            self.refresh()
        }
    }
}

final class StreamCompletion: @unchecked Sendable {
    private let lock = NSLock()
    private var pipeEOF = false
    private var exitedCode: Int32?
    private var completed = false
    private var eofTimer: DispatchWorkItem?
    private let eofGrace: TimeInterval

    init(eofGrace: TimeInterval = 1.0) {
        self.eofGrace = eofGrace
    }

    func markEOF() -> Int32? {
        lock.lock(); defer { lock.unlock() }
        pipeEOF = true
        eofTimer?.cancel()
        eofTimer = nil
        guard !completed, let code = exitedCode else { return nil }
        completed = true
        return code
    }

    func markExited(_ code: Int32, onTimeout: @escaping @Sendable (Int32) -> Void) -> Int32? {
        lock.lock()
        exitedCode = code
        if completed {
            lock.unlock()
            return nil
        }
        if pipeEOF {
            completed = true
            eofTimer?.cancel()
            eofTimer = nil
            lock.unlock()
            return code
        }
        eofTimer?.cancel()
        let item = DispatchWorkItem { [weak self] in
            guard let self, let timedOutCode = self.completeOnTimeout() else { return }
            onTimeout(timedOutCode)
        }
        eofTimer = item
        let delay = eofGrace
        lock.unlock()
        BlockingIO.buildx.asyncAfter(deadline: .now() + delay, execute: item)
        return nil
    }

    private func completeOnTimeout() -> Int32? {
        lock.lock(); defer { lock.unlock() }
        eofTimer = nil
        guard !completed, let code = exitedCode else { return nil }
        completed = true
        return code
    }

    func cancel() {
        lock.lock()
        completed = true
        eofTimer?.cancel()
        eofTimer = nil
        lock.unlock()
    }
}
