import AppKit
import CKatTerm
import Foundation
import Metal
import Testing
@testable import KatamaranApp

@Test func execRequestsCarryTheirBody() throws {
    let body = ExecAPI.createBody(cols: 120, rows: 40, session: "s1")
    let raw = String(decoding: try ExecAPI.request("POST", "/containers/web/exec", body: body), as: UTF8.self)
    let (head, rest) = try #require(raw.range(of: "\r\n\r\n").map { (raw[..<$0.lowerBound], raw[$0.upperBound...]) })
    #expect(head.hasPrefix("POST /containers/web/exec HTTP/1.1\r\n"))
    #expect(head.contains("Content-Type: application/json"))
    #expect(head.contains("Content-Length: \(body.count)"))
    #expect(head.contains("Connection: close"))
    #expect(!head.contains("Upgrade"))
    #expect(Data(rest.utf8) == body)

    let obj = try #require(try JSONSerialization.jsonObject(with: body) as? [String: Any])
    #expect(obj["Tty"] as? Bool == true)
    #expect(obj["AttachStdin"] as? Bool == true)
    #expect(obj["Cmd"] as? [String] == ["sh", "-c", "command -v bash >/dev/null 2>&1 && exec bash || exec sh"])
    #expect(obj["ConsoleSize"] as? [Int] == [40, 120])
    let env = obj["Env"] as? [String] ?? []
    #expect(env.contains("TERM=xterm-256color"))
    #expect(env.contains("KATAMARAN_SESSION=s1"))
}

@Test func startAsksForTheConnection() throws {
    let raw = String(decoding: try ExecAPI.request("POST", "/exec/abc/start", body: ExecAPI.startBody(cols: 80, rows: 24),
                                                   upgrade: true), as: UTF8.self)
    #expect(raw.contains("Connection: Upgrade\r\nUpgrade: tcp\r\n"))
    #expect(!raw.contains("Connection: close"))
    #expect(raw.hasSuffix(#"{"ConsoleSize":[24,80],"Detach":false,"Tty":true}"#))
}

@Test func upgradeResponseSplitsHeadFromStream() throws {
    #expect(try ExecAPI.splitUpgrade(Data("HTTP/1.1 101 UPGRADED\r\nContent-Type: application/vnd".utf8)) == nil)
    let raw = Data("HTTP/1.1 101 UPGRADED\r\nConnection: Upgrade\r\nUpgrade: tcp\r\n\r\n\u{1B}[?2004hroot@c:/# ".utf8)
    let split = try #require(try ExecAPI.splitUpgrade(raw))
    #expect(split.code == 101)
    #expect(String(decoding: split.rest, as: UTF8.self) == "\u{1B}[?2004hroot@c:/# ")
    let notFound = try #require(try ExecAPI.splitUpgrade(Data("HTTP/1.1 404 Not Found\r\nContent-Length: 2\r\n\r\n{}".utf8)))
    #expect(notFound.code == 404)
}

@Test func execIDsAndExitCodes() throws {
    #expect(try ExecAPI.execID(fromCreate: Data(#"{"Id":"f00d"}"#.utf8)) == "f00d")
    #expect(throws: SocketError.self) { try ExecAPI.execID(fromCreate: Data("{}".utf8)) }
    #expect(throws: SocketError.self) { try ExecAPI.execID(fromCreate: Data(#"{"Id":"../etc"}"#.utf8)) }
    #expect(throws: SocketError.self) { try ExecAPI.execID(fromCreate: Data(#"{"Id":".."}"#.utf8)) }
    #expect(ExecAPI.exitCode(fromInspect: Data(#"{"Running":false,"ExitCode":130}"#.utf8)) == 130)
    #expect(ExecAPI.exitCode(fromInspect: Data("nope".utf8)) == nil)
    let special = "abc'*;$(id)"
    let hangUp = try #require(try JSONSerialization.jsonObject(with: ExecAPI.hangUpBody(session: special)) as? [String: Any])
    let cmd = hangUp["Cmd"] as? [String] ?? []
    #expect(cmd.count == 5)
    #expect(cmd[0] == "sh" && cmd[1] == "-c" && cmd[3] == "sh")
    #expect(cmd[4] == "KATAMARAN_SESSION=\(special)")
    let script = cmd[2]
    #expect(script.contains(#"grep -Fqx -- "$1""#))
    #expect(script.contains(#""$p/environ""#))
    #expect(script.contains(#"kill -HUP "${p#/proc/}""#))
    #expect(!script.contains(special))
}

private final class FakeDocker: @unchecked Sendable {
    let path: String
    private let fd: Int32
    private let lock = NSLock()
    private var stopped = false
    private var clientFds: [Int32] = []
    private(set) var requests: [String] = []

    init() throws {
        let (p, f) = try TestSocket.bindUnix(prefix: "kat-term")
        path = p
        fd = f
        Thread { [weak self] in self?.serve() }.start()
    }

    deinit {
        stop()
    }

    func stop() {
        lock.lock()
        guard !stopped else { lock.unlock(); return }
        stopped = true
        let fds = clientFds
        clientFds.removeAll()
        lock.unlock()
        for c in fds { Darwin.shutdown(c, SHUT_RDWR) }
        close(fd)
        unlink(path)
    }

    private func serve() {
        while true {
            let c = TestSocket.acceptClient(fd)
            if c < 0 { return }
            lock.lock()
            let isStopped = stopped
            if !isStopped { clientFds.append(c) }
            lock.unlock()
            if isStopped { close(c); return }
            Thread { [weak self] in self?.handle(c) }.start()
        }
    }

    private func reply(_ c: Int32, _ s: String) {
        TestSocket.writeAll(c, s)
    }

    private func handle(_ c: Int32) {
        defer {
            lock.lock(); clientFds.removeAll { $0 == c }; lock.unlock()
            close(c)
        }
        let req = TestSocket.readHTTPRequest(c)
        lock.lock(); requests.append(req); lock.unlock()
        let line = req.components(separatedBy: "\r\n").first ?? ""
        if line.hasPrefix("POST /containers/") {
            reply(c, "HTTP/1.1 201 Created\r\nContent-Type: application/json\r\nContent-Length: 13\r\n\r\n{\"Id\":\"e123\"}")
        } else if line.hasPrefix("POST /exec/e123/start") {
            reply(c, "HTTP/1.1 101 UPGRADED\r\nConnection: Upgrade\r\nUpgrade: tcp\r\n\r\n$ ")
            var buf = [UInt8](repeating: 0, count: 1024)
            var typed = ""
            while true {
                let n = read(c, &buf, buf.count)
                if n < 0 {
                    if errno == EINTR { continue }
                    return
                }
                if n == 0 { return }
                if !TestSocket.writeAll(c, Data(buf[0..<n])) { return }
                typed += String(decoding: buf[0..<n], as: UTF8.self)
                if typed.hasSuffix("exit\r") { return }
            }
        } else if line.hasPrefix("GET /exec/e123/json") {
            let body = #"{"Running":false,"ExitCode":3}"#
            reply(c, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: \(body.count)\r\n\r\n\(body)")
        } else {
            reply(c, "HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
        }
    }

    var seen: [String] { lock.lock(); defer { lock.unlock() }; return requests }
}

private final class Collector: @unchecked Sendable {
    let lock = NSLock()
    var data = Data()
    func add(_ d: Data) { lock.lock(); data.append(d); lock.unlock() }
    var text: String { lock.lock(); defer { lock.unlock() }; return String(decoding: data, as: UTF8.self) }
}

@MainActor
@Test func sessionStreamsBothWaysAndReportsTheExitCode() async throws {
    let docker = try FakeDocker()
    defer { docker.stop() }
    let attach = ExecAttach(socketPath: docker.path, container: "web", cols: 100, rows: 30)
    let output = Collector()
    attach.onOutput = { output.add($0) }
    let ended = AsyncStream<ExecAttach.End> { cont in
        attach.onEnd = { cont.yield($0); cont.finish() }
        attach.onStart = { attach.send(Data("echo hi\r".utf8)) }
    }
    attach.start()
    for _ in 0..<500 where !output.text.contains("echo hi\r") { try await Task.sleep(for: .milliseconds(10)) }
    #expect(output.text == "$ echo hi\r")
    attach.send(Data("exit\r".utf8))
    var end: ExecAttach.End?
    for await e in ended { end = e }
    #expect(end == .exited(3))
    let create = try #require(docker.seen.first { $0.hasPrefix("POST /containers/web/exec") })
    #expect(create.contains(#""ConsoleSize":[30,100]"#))
    #expect(docker.seen.contains { $0.hasPrefix("POST /exec/e123/start") && $0.contains("Upgrade: tcp") })
}

@MainActor
@Test func failuresAreReported() async throws {
    let attach = ExecAttach(socketPath: "/tmp/kat-test-no-such.sock", container: "web", cols: 80, rows: 24)
    let ended = AsyncStream<ExecAttach.End> { cont in
        attach.onEnd = { cont.yield($0); cont.finish() }
    }
    attach.start()
    var end: ExecAttach.End?
    for await e in ended { end = e }
    guard case .failed(let message) = end else {
        Issue.record("expected a failure, got \(String(describing: end))")
        return
    }
    #expect(message.contains("kat-test-no-such.sock"))
}

@Test func execAttachDoesNotDeadlockOnKeepAliveStartError() async throws {
    let clock = ContinuousClock()
    let callbackQueue = DispatchQueue(label: "katamaran.test.exec-keepalive")
    let (path, fd) = try TestSocket.bindUnix(prefix: "kat-exec-ka")
    let (closeStream, closeCont) = AsyncStream<(peerClosed: Bool, elapsed: Duration)>.makeStream()
    defer {
        closeCont.finish()
        close(fd)
        unlink(path)
    }
    Thread {
        for _ in 0..<2 {
            let c = TestSocket.acceptClient(fd, timeout: 5)
            if c < 0 { break }
            Thread {
                defer { close(c) }
                let req = TestSocket.readHTTPRequest(c)
                if req.hasPrefix("POST /containers/") {
                    TestSocket.writeAll(c, "HTTP/1.1 201 Created\r\nContent-Length: 13\r\n\r\n{\"Id\":\"e999\"}")
                } else {
                    let body = #"{"message":"container is not running"}"#
                    TestSocket.writeAll(c, "HTTP/1.1 409 Conflict\r\nContent-Length: \(body.utf8.count)\r\n\r\n\(body)")
                    closeCont.yield(TestSocket.waitForPeerClose(c, timeout: 6))
                    closeCont.finish()
                }
            }.start()
        }
    }.start()

    let t0 = clock.now
    let attach = ExecAttach(
        socketPath: path,
        container: "web",
        cols: 80,
        rows: 24,
        callbackQueue: callbackQueue,
        errorBodyTimeout: 5
    )
    let ended = AsyncStream<ExecAttach.End> { cont in
        attach.onEnd = { cont.yield($0); cont.finish() }
    }
    attach.start()
    var end: ExecAttach.End?
    for await e in ended { end = e }
    let elapsed = t0.duration(to: clock.now)
    try #require(end == .failed("container is not running"))
    let peer = try #require(await closeStream.first(where: { _ in true }))
    #expect(peer.peerClosed)
    #expect(peer.elapsed < .seconds(3.5))
    #expect(elapsed < .seconds(3.5))
}

@MainActor
@Test func closeGroupWaitsForSlowHangUpBeyondOneAndAHalfSeconds() async throws {
    let (path, fd) = try TestSocket.bindUnix(prefix: "kat-exec-hup")

    final class Flag: @unchecked Sendable {
        private let lock = NSLock()
        private var value = false
        func set() { lock.lock(); value = true; lock.unlock() }
        var isSet: Bool { lock.lock(); defer { lock.unlock() }; return value }
    }
    let hangUpStarted = Flag()
    defer {
        close(fd)
        unlink(path)
    }

    Thread {
        while true {
            let c = TestSocket.acceptClient(fd)
            if c < 0 { break }
            Thread {
                defer { close(c) }
                let req = TestSocket.readHTTPRequest(c)
                if req.hasPrefix("POST /containers/") && req.contains("kill -HUP") {
                    Thread.sleep(forTimeInterval: 1.7)
                    TestSocket.writeAll(c, "HTTP/1.1 201 Created\r\nContent-Length: 13\r\n\r\n{\"Id\":\"hup1\"}")
                } else if req.hasPrefix("POST /exec/hup1/start") {
                    hangUpStarted.set()
                    TestSocket.writeAll(c, "HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
                } else if req.hasPrefix("POST /containers/") {
                    TestSocket.writeAll(c, "HTTP/1.1 201 Created\r\nContent-Length: 13\r\n\r\n{\"Id\":\"e100\"}")
                } else if req.hasPrefix("POST /exec/e100/start") {
                    TestSocket.writeAll(c, "HTTP/1.1 101 UPGRADED\r\nConnection: Upgrade\r\nUpgrade: tcp\r\n\r\n$ ")
                    var buf = [UInt8](repeating: 0, count: 1024)
                    while true {
                        let n = read(c, &buf, buf.count)
                        if n < 0 && errno == EINTR { continue }
                        if n <= 0 { break }
                    }
                } else {
                    TestSocket.writeAll(c, "HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
                }
            }.start()
        }
    }.start()

    let attach = ExecAttach(socketPath: path, container: "web", cols: 80, rows: 24)
    let started = AsyncStream<ExecAttach.End?> { cont in
        attach.onStart = { cont.yield(nil); cont.finish() }
        attach.onEnd = { end in cont.yield(end); cont.finish() }
    }
    attach.start()
    var startEnd: ExecAttach.End? = nil
    for await ev in started {
        startEnd = ev
        break
    }
    #expect(startEnd == nil)

    let group = DispatchGroup()
    attach.close(group: group)
    await withCheckedContinuation { (cont: CheckedContinuation<Void, Never>) in
        group.notify(queue: .main) { cont.resume() }
    }

    #expect(hangUpStarted.isSet)
}

@Test func hangUpEnforcesOverallDeadlineAgainstTricklingServer() throws {
    let (path, fd) = try TestSocket.bindUnix(prefix: "kat-exec-trickle", backlog: 4)
    defer {
        close(fd)
        unlink(path)
    }

    Thread {
        let c = TestSocket.acceptClient(fd)
        guard c >= 0 else { return }
        defer { close(c) }
        _ = TestSocket.readHTTPRequest(c)
        TestSocket.writeAll(c, "HTTP/1.1 201 Created\r\n\r\n")
        for _ in 0..<200 {
            if !TestSocket.writeAll(c, Data([0x20])) { break }
            Thread.sleep(forTimeInterval: 0.05)
        }
    }.start()

    let start = Date()
    ExecAttach.hangUp(socketPath: path, container: "web", session: "s1", timeout: 0.35)
    #expect(Date().timeIntervalSince(start) < 3.5)
}

@Test func hangUpHandlesChunkedKeepAliveCreateResponse() throws {
    let (path, fd) = try TestSocket.bindUnix(prefix: "kat-exec-chunked", backlog: 4)

    final class Flag: @unchecked Sendable {
        private let lock = NSLock()
        private var value = false
        func set() { lock.lock(); value = true; lock.unlock() }
        var isSet: Bool { lock.lock(); defer { lock.unlock() }; return value }
    }
    let startSent = Flag()
    let releaseCreate = DispatchSemaphore(value: 0)
    defer {
        releaseCreate.signal()
        close(fd)
        unlink(path)
    }

    Thread {
        for _ in 0..<2 {
            let c = TestSocket.acceptClient(fd)
            if c < 0 { break }
            Thread {
                defer { close(c) }
                let req = TestSocket.readHTTPRequest(c)
                if req.hasPrefix("POST /containers/") {
                    let body = #"{"Id":"hup-chunked"}"#
                    let hex = String(body.utf8.count, radix: 16)
                    let resp = "HTTP/1.1 201 Created\r\nTransfer-Encoding: chunked\r\n\r\n\(hex)\r\n\(body)\r\n0\r\n\r\n"
                    TestSocket.writeAll(c, resp)
                    _ = releaseCreate.wait(timeout: .now() + 5)
                } else if req.hasPrefix("POST /exec/hup-chunked/start") {
                    startSent.set()
                    TestSocket.writeAll(c, "HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
                }
            }.start()
        }
    }.start()

    let t0 = Date()
    ExecAttach.hangUp(socketPath: path, container: "web", session: "s1", timeout: 4)
    #expect(startSent.isSet)
    #expect(Date().timeIntervalSince(t0) < 3.5)
}

@MainActor
@Test func containerTerminalDisablesInputWhileConnectingAndExecAttachDropsPre101Writes() async throws {
    let (path, fd) = try TestSocket.bindUnix(prefix: "kat-pre101")
    let allow101 = LockedBox(false)
    let startCount = LockedBox(0)
    let pre101Bytes = LockedBox(Data())
    let releaseStream = DispatchSemaphore(value: 0)
    defer {
        allow101.withLock { $0 = true }
        releaseStream.signal()
        releaseStream.signal()
        close(fd)
        unlink(path)
    }

    Thread {
        while true {
            let c = TestSocket.acceptClient(fd)
            if c < 0 { break }
            Thread {
                defer { close(c) }
                let req = TestSocket.readHTTPRequest(c)
                if req.hasPrefix("POST /containers/") {
                    TestSocket.writeAll(c, "HTTP/1.1 201 Created\r\nContent-Length: 12\r\n\r\n{\"Id\":\"pre\"}")
                } else if req.hasPrefix("POST /exec/pre/start") && req.contains("Upgrade: tcp") {
                    startCount.withLock { $0 += 1 }
                    while !allow101.current {
                        Thread.sleep(forTimeInterval: 0.01)
                    }
                    var tv = timeval(tv_sec: 0, tv_usec: 50_000)
                    setsockopt(c, SOL_SOCKET, SO_RCVTIMEO, &tv, socklen_t(MemoryLayout<timeval>.size))
                    var buf = [UInt8](repeating: 0, count: 256)
                    let n = read(c, &buf, buf.count)
                    if n > 0 {
                        pre101Bytes.withLock { $0.append(contentsOf: buf[0..<n]) }
                    }
                    TestSocket.writeAll(c, "HTTP/1.1 101 UPGRADED\r\nConnection: Upgrade\r\nUpgrade: tcp\r\n\r\n")
                    _ = releaseStream.wait(timeout: .now() + 5)
                } else {
                    TestSocket.writeAll(c, "HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
                }
            }.start()
        }
    }.start()

    let ct = try #require(ContainerTerminal(containerID: "web", socket: { path }))
    let runningStream = AsyncStream<Void> { cont in
        ct.onRunning = { cont.yield(); cont.finish() }
    }
    ct.start()
    #expect(ct.state == .connecting)
    #expect(!ct.view.inputEnabled)

    let attach = ExecAttach(socketPath: path, container: "web", cols: 80, rows: 24)
    let attachStarted = AsyncStream<Void> { cont in
        attach.onStart = { cont.yield(); cont.finish() }
        attach.onEnd = { _ in cont.finish() }
    }
    attach.start()
    for _ in 0..<300 where startCount.current < 2 {
        try await Task.sleep(for: .milliseconds(10))
    }
    #expect(startCount.current == 2)
    attach.send(Data("pre101".utf8))
    allow101.withLock { $0 = true }
    for await _ in runningStream {}
    for await _ in attachStarted {}
    #expect(ct.state == .running)
    #expect(ct.view.inputEnabled)
    releaseStream.signal()
    releaseStream.signal()
    let closeGroup = DispatchGroup()
    ct.close(group: closeGroup)
    attach.close(group: closeGroup)
    await withCheckedContinuation { (cont: CheckedContinuation<Void, Never>) in
        closeGroup.notify(queue: .main) { cont.resume() }
    }
    #expect(pre101Bytes.current.isEmpty)
}

@MainActor
@Test func execAttachCancelsPendingResizeOnCloseAndEncodesExecID() async throws {
    let (path, fd) = try TestSocket.bindUnix(prefix: "kat-resize")
    let paths = LockedBox([String]())
    let releaseStream = DispatchSemaphore(value: 0)
    defer {
        releaseStream.signal()
        close(fd)
        unlink(path)
    }

    Thread {
        while true {
            let c = TestSocket.acceptClient(fd)
            if c < 0 { break }
            Thread {
                defer { close(c) }
                let req = TestSocket.readHTTPRequest(c)
                let line = req.components(separatedBy: "\r\n").first ?? ""
                paths.withLock { $0.append(line) }
                if line.hasPrefix("POST /containers/") {
                    TestSocket.writeAll(c, "HTTP/1.1 201 Created\r\nContent-Length: 14\r\n\r\n{\"Id\":\"id:12\"}")
                } else if line.contains("/start") && req.contains("Upgrade: tcp") {
                    TestSocket.writeAll(c, "HTTP/1.1 101 UPGRADED\r\nConnection: Upgrade\r\nUpgrade: tcp\r\n\r\n")
                    _ = releaseStream.wait(timeout: .now() + 5)
                } else {
                    TestSocket.writeAll(c, "HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
                }
            }.start()
        }
    }.start()

    let attach = ExecAttach(socketPath: path, container: "web", cols: 80, rows: 24)
    let started = AsyncStream<ExecAttach.End?> { cont in
        attach.onStart = { cont.yield(nil); cont.finish() }
        attach.onEnd = { end in cont.yield(end); cont.finish() }
    }
    attach.start()
    var startEnd: ExecAttach.End? = nil
    for await ev in started {
        startEnd = ev
        break
    }
    #expect(startEnd == nil)

    attach.resize(cols: 120, rows: 40)
    let closeGroup = DispatchGroup()
    attach.close(group: closeGroup)
    await withCheckedContinuation { (cont: CheckedContinuation<Void, Never>) in
        closeGroup.notify(queue: .main) { cont.resume() }
    }
    try await Task.sleep(for: .milliseconds(160))

    let recorded = paths.current
    #expect(!recorded.contains { $0.contains("w=120") })
    #expect(recorded.filter { $0.contains("/resize") }.allSatisfy { $0.contains("/exec/id%3A12/resize") })
}

@Test func glyphCacheSeparatesGrayAndColorAndChecksEpochAfterRasterize() throws {
    guard let device = MTLCreateSystemDefaultDevice() else { return }
    let cache = try #require(GlyphCache(device: device, atlasSize: 64, maxHeight: 64))
    let textFont = CTFontCreateWithName("Helvetica" as CFString, 24, nil)
    let emojiFont = CTFontCreateWithName("AppleColorEmoji" as CFString, 24, nil)

    var chars: [UniChar] = [0x41, 0x42, 0x43, 0x44, 0x45, 0x46, 0x47, 0x48]
    var glyphs = [CGGlyph](repeating: 0, count: chars.count)
    CTFontGetGlyphsForCharacters(textFont, &chars, &glyphs, chars.count)

    var rocketUTF16 = Array("🚀".utf16)
    var rocketGlyph: [CGGlyph] = [0]
    CTFontGetGlyphsForCharacters(emojiFont, &rocketUTF16, &rocketGlyph, 1)

    let colorKey = GlyphKey(font: 99, glyph: rocketGlyph[0], span: 0)
    _ = cache.entry(for: colorKey, font: emojiFont, isColor: true)
    #expect(cache.colorEntryCount == 1)

    var wiped = false
    for (idx, g) in glyphs.enumerated() {
        let prevEpoch = cache.gray.epoch
        let key = GlyphKey(font: 1, glyph: g, span: 0)
        _ = cache.entry(for: key, font: textFont, isColor: false)
        if cache.gray.epoch > prevEpoch {
            wiped = true
            #expect(cache.colorEntryCount == 1)
            let countAfterWipe = cache.grayEntryCount
            #expect(countAfterWipe == 1)
            _ = cache.entry(for: key, font: textFont, isColor: false)
            #expect(cache.grayEntryCount == 1)
            #expect(cache.gray.epoch == prevEpoch + 1)
            _ = idx
            break
        }
    }
    #expect(wiped)
}

@Test func fontShaperEvictsLRUInstancesBeyondCap() {
    guard let device = MTLCreateSystemDefaultDevice() else { return }
    FontShaper.clearSharedInstancesForTesting()
    defer { FontShaper.clearSharedInstancesForTesting() }

    for i in 0..<(FontShaper.maxInstances + 3) {
        let f = TerminalFont(family: nil, size: CGFloat(10 + i))
        #expect(FontShaper.shared(scale: 2, font: f, device: device) != nil)
    }
    #expect(FontShaper.cachedInstanceCount == FontShaper.maxInstances)
}

@Test func gridSnapshotReadsTheEngine() throws {
    let term = try #require(KatTerminal(cols: 12, rows: 3))
    term.resize(cols: 12, rows: 3, cellWidth: 8, cellHeight: 16)
    term.setTheme(.light)
    term.feed(Data("ab\u{1B}[31mc\u{1B}[0m\r\ne\u{301}🚀".utf8))
    let snap = GridSnapshot()
    #expect(snap.update(term.handle))
    #expect(!snap.update(term.handle))
    #expect((snap.cols, snap.rows) == (12, 3))
    #expect(snap.info.background == TerminalTheme.light.background)
    #expect(snap.cell(col: 0, row: 0)?.ch == UInt32(Character("a").unicodeScalars.first!.value))
    #expect(snap.cell(col: 2, row: 0)?.fg == TerminalTheme.light.palette[1])
    #expect(snap.rowClusters[1][0] == "e\u{301}")
    #expect(snap.cell(col: 1, row: 1).map { $0.flags & CellFlag.wide != 0 } == true)
    #expect((snap.info.cursor_col, snap.info.cursor_row) == (3, 1))

    term.resize(cols: 20, rows: 5, cellWidth: 8, cellHeight: 16)
    #expect(snap.update(term.handle))
    #expect(snap.cells.count == 100)
    #expect(snap.cell(col: 1, row: 0)?.ch == UInt32(Character("b").unicodeScalars.first!.value))
}

@Test func keysAndPasteComeBackEncoded() throws {
    let term = try #require(KatTerminal(cols: 10, rows: 2))
    #expect(term.key(kind: KeyKind.named, code: UInt32(KAT_KEY_UP), mods: 0, action: KeyActionCode.press,
                     text: nil, baseLayout: 0) == Data("\u{1B}[A".utf8))
    #expect(term.key(kind: KeyKind.text, code: 0x63, mods: KeyMods.ctrl, action: KeyActionCode.press,
                     text: nil, baseLayout: 0) == Data([3]))
    #expect(KAT_MOD_NUM_LOCK == 128)
    term.feed(Data("\u{1B}[?2004h".utf8))
    #expect(term.paste("x\ny") == Data("\u{1B}[200~x\ny\u{1B}[201~".utf8))
    term.feed(Data("\u{1B}[5n".utf8))
    #expect(term.takeReplies() == Data("\u{1B}[0n".utf8))
}

@Test func hugeDimensionsAndNegativeScrollbackClampSafely() throws {
    let term = try #require(KatTerminal(cols: Int.max, rows: Int.max, scrollback: -1))
    let snap = GridSnapshot()
    #expect(snap.update(term.handle))
    #expect(snap.cols <= 1024)
    #expect(snap.rows <= 1024)

    let largeScrollback = try #require(KatTerminal(cols: 80, rows: 24, scrollback: Int.max))
    let snap2 = GridSnapshot()
    #expect(snap2.update(largeScrollback.handle))
    #expect((snap2.cols, snap2.rows) == (80, 24))
}

@Test func themeFollowsAppearance() {
    #expect(TerminalTheme.forAppearance(NSAppearance(named: .darkAqua)!) == .dark)
    #expect(TerminalTheme.forAppearance(NSAppearance(named: .aqua)!) == .light)
    var raw = TerminalTheme.dark.raw
    let p = withUnsafeBytes(of: &raw.palette) { Array($0.bindMemory(to: UInt32.self)) }
    #expect(p == TerminalTheme.dark.palette)
}

@Test func boxDrawingMixedWeightAndDoubleLineGeometry() throws {
    let w = 16
    let h = 32
    let light = 2

    #expect(BoxDrawing.isProcedural(0x2550))
    #expect(BoxDrawing.isProcedural(0x2560))
    #expect(BoxDrawing.isProcedural(0x2520))
    #expect(!BoxDrawing.isProcedural(0x2571))

    let doubleHoriz = BoxDrawing.rects(for: 0x2550, width: w, height: h, light: light)
    #expect(doubleHoriz.count == 4)
    let yPositions = Set(doubleHoriz.map(\.y)).sorted()
    try #require(yPositions.count == 2)
    #expect(yPositions[1] - yPositions[0] == 2 * light)
    #expect(doubleHoriz.allSatisfy { $0.h == light && $0.x >= 0 && $0.x + $0.w <= w })

    let doubleTee = BoxDrawing.rects(for: 0x2560, width: w, height: h, light: light)
    #expect(doubleTee.count == 6)
    #expect(doubleTee.allSatisfy { $0.x >= 0 && $0.y >= 0 && $0.x + $0.w <= w && $0.y + $0.h <= h })
    let rightArms = doubleTee.filter { $0.h == light && $0.x + $0.w == w }
    #expect(rightArms.count == 2)
    #expect(rightArms.allSatisfy { $0.x > 0 })
    #expect(doubleTee.allSatisfy { $0.x > 0 })
    let vertTop = doubleTee.filter { $0.w == light && $0.y == 0 }
    let vertBottom = doubleTee.filter { $0.w == light && $0.y + $0.h == h }
    #expect(vertTop.count == 2)
    #expect(vertBottom.count == 2)

    let mixedTee = BoxDrawing.rects(for: 0x2520, width: w, height: h, light: light)
    #expect(mixedTee.count == 3)
    let heavyVerts = mixedTee.filter { $0.w == 2 * light }
    let lightHoriz = mixedTee.filter { $0.h == light && $0.x + $0.w == w }
    #expect(heavyVerts.count == 2)
    #expect(lightHoriz.count == 1)
}
