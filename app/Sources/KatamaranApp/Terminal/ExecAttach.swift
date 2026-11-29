import Foundation

/// A shell in a container through the Docker Engine API: `POST /containers/{id}/exec` with a
/// TTY, then `POST /exec/{id}/start` on a connection the daemon hijacks (HTTP 101 UPGRADED,
/// then raw bytes both ways; with a TTY there is no stdout/stderr framing), resized with
/// `POST /exec/{id}/resize`, and its exit code from `GET /exec/{id}/json`.
enum ExecAPI {
    /// The command: bash when the image has it, else sh.
    static let command = ["sh", "-c", ExecCommand.shell]

    /// The variable that marks a session's processes, for `hangUpBody`.
    static let sessionVariable = "KATAMARAN_SESSION"

    static func createBody(cols: Int, rows: Int, session: String) -> Data {
        let body: [String: Any] = [
            "AttachStdin": true,
            "AttachStdout": true,
            "AttachStderr": true,
            "Tty": true,
            "Cmd": command,
            "Env": ["TERM=xterm-256color", "COLORTERM=truecolor", "\(sessionVariable)=\(session)"],
            "ConsoleSize": [max(1, rows), max(1, cols)],
        ]
        return (try? JSONSerialization.data(withJSONObject: body, options: [.sortedKeys])) ?? Data()
    }

    /// Docker keeps an exec's processes running after its client hangs up. This exec sends
    /// SIGHUP to the session's processes (found by their environment), as closing a terminal
    /// would.
    static func hangUpBody(session: String) -> Data {
        let script = "for p in /proc/[0-9]*; do tr '\\0' '\\n' < \"$p/environ\" 2>/dev/null"
            + " | grep -Fqx -- \"$1\" && kill -HUP \"${p#/proc/}\"; done"
        let body: [String: Any] = [
            "AttachStdout": false,
            "AttachStderr": false,
            "Tty": false,
            "Cmd": ["sh", "-c", script, "sh", "\(sessionVariable)=\(session)"],
        ]
        return (try? JSONSerialization.data(withJSONObject: body, options: [.sortedKeys])) ?? Data()
    }

    static func startBody(cols: Int, rows: Int) -> Data {
        let body: [String: Any] = ["Detach": false, "Tty": true, "ConsoleSize": [max(1, rows), max(1, cols)]]
        return (try? JSONSerialization.data(withJSONObject: body, options: [.sortedKeys])) ?? Data()
    }

    /// An HTTP/1.1 request with a JSON body. `upgrade` asks the daemon to hijack the
    /// connection for the exec's stream.
    static func request(_ method: String, _ path: String, body: Data? = nil, upgrade: Bool = false) throws -> Data {
        try HTTPRequestBuilder.build(method: method, path: path, host: "docker", body: body, close: !upgrade, upgrade: upgrade)
    }

    static func execID(fromCreate body: Data) throws -> String {
        guard let obj = try? JSONSerialization.jsonObject(with: body) as? [String: Any],
              let id = obj["Id"] as? String,
              !id.contains("/"), !id.contains("\\"),
              (try? PathEncoding.segment(id)) != nil
        else { throw SocketError.protocolError("Docker returned no valid exec id") }
        return id
    }

    static func exitCode(fromInspect body: Data) -> Int? {
        let obj = try? JSONSerialization.jsonObject(with: body) as? [String: Any]
        return (obj?["ExitCode"] as? NSNumber)?.intValue
    }

    /// Splits the response to `start`: the parsed head and whatever bytes of the stream came
    /// in with it. Nil while the head is incomplete.
    static func splitUpgradeResponse(_ raw: Data) throws -> (head: HTTPResponseHead, rest: Data)? {
        guard let sep = raw.range(of: Data("\r\n\r\n".utf8)) else { return nil }
        let head = try DockerClient.parseResponseHead(raw[raw.startIndex..<sep.lowerBound])
        return (head, Data(raw[sep.upperBound...]))
    }

    /// Splits the response to `start`: the status code, and whatever bytes of the stream came
    /// in with the head. Nil while the head is incomplete.
    static func splitUpgrade(_ raw: Data) throws -> (code: Int, rest: Data)? {
        guard let split = try splitUpgradeResponse(raw) else { return nil }
        return (split.head.code, split.rest)
    }
}

/// One exec session: create, attach, stream, resize. Output arrives on the reader thread;
/// `onStart` and `onEnd` on `callbackQueue` (default `.main`), once.
final class ExecAttach: @unchecked Sendable {
    enum End: Equatable {
        /// The shell exited (code when Docker knows it).
        case exited(Int?)
        case failed(String)
    }

    private let socketPath: String
    private let container: String
    private let callbackQueue: DispatchQueue
    private let errorBodyTimeout: TimeInterval
    private let lock = NSLock()
    private var socket: UnixSocket?
    private var streamReady = false
    private var execID: String?
    private var closed = false
    private var size: (cols: Int, rows: Int)
    /// Writes go out in order, off the main thread.
    private let writer = DispatchQueue(label: "katamaran.exec.write")
    private var resizeWork: DispatchWorkItem?
    /// Marks this session's processes in the container.
    let session = UUID().uuidString

    /// Called on the reader thread with each piece of output.
    var onOutput: (Data) -> Void = { _ in }
    /// Called on `callbackQueue` once the shell runs.
    var onStart: () -> Void = {}
    var onEnd: (End) -> Void = { _ in }

    init(
        socketPath: String,
        container: String,
        cols: Int,
        rows: Int,
        callbackQueue: DispatchQueue = .main,
        errorBodyTimeout: TimeInterval = 2
    ) {
        self.socketPath = socketPath
        self.container = container
        self.callbackQueue = callbackQueue
        self.errorBodyTimeout = errorBodyTimeout
        size = (max(1, cols), max(1, rows))
    }

    func start() {
        let t = Thread { [self] in run() }
        t.name = "docker-exec"
        t.start()
    }

    private var isClosed: Bool {
        lock.lock(); defer { lock.unlock() }
        return closed
    }

    /// Bytes for the shell (keys, paste). Ignored until the HTTP 101 upgrade succeeds.
    func send(_ data: Data) {
        guard !data.isEmpty else { return }
        writer.async { [self] in
            lock.lock()
            let s = (!closed && streamReady) ? socket : nil
            lock.unlock()
            try? s?.write(data)
        }
    }

    /// The terminal's new size (debounced: a live resize sends one request at the end).
    func resize(cols: Int, rows: Int) {
        let clamped = (cols: max(1, cols), rows: max(1, rows))
        lock.lock()
        guard !closed, clamped != size else { lock.unlock(); return }
        size = clamped
        resizeWork?.cancel()
        let work = DispatchWorkItem { [self] in sendResize() }
        resizeWork = work
        lock.unlock()
        BlockingIO.docker.asyncAfter(deadline: .now() + 0.08, execute: work)
    }

    private func sendResize() {
        lock.lock()
        let active = !closed
        let id = execID
        let s = size
        lock.unlock()
        guard active, let id, let encodedID = try? PathEncoding.segment(id) else { return }
        let client = DockerClient(socketPath: socketPath)
        _ = try? client.request("POST", "/exec/\(encodedID)/resize?h=\(max(1, s.rows))&w=\(max(1, s.cols))", timeout: 5)
    }

    /// Overall deadline covering both sequential socket exchanges of a hang-up request.
    static let hangUpTimeout: TimeInterval = 6

    /// Hangs up: closes the stream and sends the shell (and what it runs) SIGHUP. `wait`
    /// blocks until the signal went out; `group` runs asynchronously tracked by that group.
    func close(wait: Bool = false, group: DispatchGroup? = nil) {
        lock.lock()
        let wasOpen = !closed && execID != nil
        closed = true
        streamReady = false
        resizeWork?.cancel()
        resizeWork = nil
        if let s = socket { Darwin.shutdown(s.fd, SHUT_RDWR) }
        lock.unlock()
        guard wasOpen else { return }
        let (path, container, session) = (socketPath, self.container, self.session)
        let work = { ExecAttach.hangUp(socketPath: path, container: container, session: session) }
        if wait {
            work()
        } else if let group {
            group.enter()
            BlockingIO.docker.async {
                work()
                group.leave()
            }
        } else {
            BlockingIO.docker.async(execute: work)
        }
    }

    static func hangUp(socketPath: String, container: String, session: String, timeout: TimeInterval = hangUpTimeout) {
        guard let encodedContainer = try? PathEncoding.segment(container) else { return }
        let deadline = Date().addingTimeInterval(timeout)
        let maxResponseBytes = 65_536
        func remaining() -> TimeInterval { deadline.timeIntervalSinceNow }

        let createTimeout = min(3, remaining())
        guard createTimeout > 0,
              let createReq = try? ExecAPI.request("POST", "/containers/\(encodedContainer)/exec",
                                                   body: ExecAPI.hangUpBody(session: session)),
              let sock = try? UnixSocket(path: socketPath, timeout: createTimeout)
        else { return }
        do {
            try sock.write(createReq)
        } catch {
            return
        }
        var raw = Data()
        var parsedHead: HTTPResponseHead?
        var chunkedDecoder = ChunkedDecoder(maxBodyBytes: maxResponseBytes, maxChunkSize: maxResponseBytes)
        var chunkedBody = Data()
        var bodyOffset = 0
        let headerSep = Data("\r\n\r\n".utf8)
        while raw.count < maxResponseBytes {
            let rem = remaining()
            guard rem > 0 else { return }
            sock.setTimeout(min(3, rem))
            guard let chunk = try? sock.read(max: min(65_536, maxResponseBytes - raw.count)), !chunk.isEmpty else { break }
            raw.append(chunk)
            if parsedHead == nil, let sep = raw.range(of: headerSep) {
                guard sep.lowerBound <= HTTPUnixClient.maxHeaderBytes,
                      let head = try? DockerClient.parseResponseHead(raw[raw.startIndex..<sep.lowerBound])
                else { return }
                parsedHead = head
                bodyOffset = sep.upperBound
                if head.chunked {
                    guard let piece = try? chunkedDecoder.feed(Data(raw[bodyOffset...])) else { return }
                    chunkedBody.append(piece)
                    if chunkedDecoder.finished { break }
                } else if let len = head.contentLength, raw.count - bodyOffset >= len {
                    break
                }
            } else if let head = parsedHead {
                if head.chunked {
                    guard let piece = try? chunkedDecoder.feed(chunk) else { return }
                    chunkedBody.append(piece)
                    if chunkedDecoder.finished { break }
                } else if let len = head.contentLength, raw.count - bodyOffset >= len {
                    break
                }
            }
        }
        guard let head = parsedHead, head.code == 201 || head.code == 200 else { return }
        let body: Data
        if head.chunked {
            guard chunkedDecoder.finished else { return }
            body = chunkedBody
        } else if let len = head.contentLength {
            guard raw.count - bodyOffset >= len else { return }
            body = Data(raw[bodyOffset...].prefix(len))
        } else {
            body = Data(raw[bodyOffset...])
        }
        guard let id = try? ExecAPI.execID(fromCreate: body),
              let encodedID = try? PathEncoding.segment(id)
        else { return }

        let startTimeout = min(3, remaining())
        let detach = (try? JSONSerialization.data(withJSONObject: ["Detach": true, "Tty": false])) ?? Data()
        guard startTimeout > 0,
              let startReq = try? ExecAPI.request("POST", "/exec/\(encodedID)/start", body: detach),
              let start = try? UnixSocket(path: socketPath, timeout: startTimeout)
        else { return }
        do {
            try start.write(startReq)
        } catch {
            return
        }
        let readTimeout = min(3, remaining())
        guard readTimeout > 0 else { return }
        start.setTimeout(readTimeout)
        _ = try? start.read()
    }

    private func run() {
        var end = End.exited(nil)
        do {
            let encodedContainer = try PathEncoding.segment(container)
            let (cols, rows) = { lock.lock(); defer { lock.unlock() }; return size }()
            // Create.
            let create = try HTTPUnixClient.exchange(
                socketPath: socketPath,
                host: "docker",
                method: "POST",
                path: "/containers/\(encodedContainer)/exec",
                body: ExecAPI.createBody(cols: cols, rows: rows, session: session),
                timeout: 15
            )
            guard create.0 == 201 || create.0 == 200 else { throw DockerClient.failure(create.0, create.1) }
            let id = try ExecAPI.execID(fromCreate: create.1)
            let encodedID = try PathEncoding.segment(id)
            lock.lock()
            execID = id
            lock.unlock()

            // Start, on a connection that stays open as the stream.
            let handshakeDeadline = Date().addingTimeInterval(HTTPUnixClient.handshakeTimeout)
            let sock = try UnixSocket(path: socketPath, timeout: HTTPUnixClient.handshakeTimeout)
            lock.lock()
            if closed { lock.unlock(); return }
            socket = sock
            streamReady = false
            lock.unlock()
            defer {
                lock.lock()
                streamReady = false
                socket = nil
                lock.unlock()
            }
            try sock.write(try ExecAPI.request("POST", "/exec/\(encodedID)/start",
                                               body: ExecAPI.startBody(cols: cols, rows: rows), upgrade: true))
            var raw = Data()
            var upgraded: (head: HTTPResponseHead, rest: Data)?
            while upgraded == nil {
                let rem = handshakeDeadline.timeIntervalSinceNow
                guard rem > 0 else { throw SocketError.io(ETIMEDOUT) }
                if raw.count >= HTTPUnixClient.maxHeaderBytes {
                    throw SocketError.protocolError("HTTP response headers too large")
                }
                sock.setTimeout(rem)
                let chunk: Data
                do {
                    chunk = try sock.read(max: min(65_536, HTTPUnixClient.maxHeaderBytes - raw.count))
                } catch SocketError.io(let code) where code == EAGAIN || code == EWOULDBLOCK {
                    throw SocketError.io(ETIMEDOUT)
                }
                if chunk.isEmpty { throw SocketError.closed }
                raw.append(chunk)
                upgraded = try ExecAPI.splitUpgradeResponse(raw)
                if upgraded == nil, raw.count >= HTTPUnixClient.maxHeaderBytes {
                    throw SocketError.protocolError("HTTP response headers too large")
                }
            }
            guard let upgraded, upgraded.head.code == 101 || upgraded.head.code == 200 else {
                let head = upgraded?.head
                let rest = head.map {
                    DockerClient.readErrorBody(
                        from: sock,
                        head: $0,
                        initial: upgraded?.rest ?? Data(),
                        timeout: errorBodyTimeout
                    )
                } ?? (upgraded?.rest ?? Data())
                throw DockerClient.failure(head?.code ?? 0, rest)
            }
            sock.setTimeout(0)
            lock.lock()
            if closed { lock.unlock(); return }
            streamReady = true
            lock.unlock()

            callbackQueue.async { [self] in if !isClosed { onStart() } }
            // The size may have changed while starting.
            sendResize()
            if !upgraded.rest.isEmpty && !isClosed { onOutput(upgraded.rest) }
            while !isClosed {
                let chunk = try sock.read()
                if chunk.isEmpty || isClosed { break }
                onOutput(chunk)
            }
            end = .exited(exitCode(encodedID))
        } catch {
            end = isClosed ? .exited(nil) : .failed(error.localizedDescription)
        }
        let result = end
        callbackQueue.async { [self] in onEnd(result) }
    }

    private func exitCode(_ encodedID: String) -> Int? {
        // Docker records the code a moment after the stream ends.
        for _ in 0..<10 {
            if let (code, body) = try? DockerClient(socketPath: socketPath).request("GET", "/exec/\(encodedID)/json", timeout: 5),
               code == 200 {
                let obj = try? JSONSerialization.jsonObject(with: body) as? [String: Any]
                if obj?["Running"] as? Bool != true { return ExecAPI.exitCode(fromInspect: body) }
            }
            Thread.sleep(forTimeInterval: 0.05)
        }
        return nil
    }
}
