import Foundation

// MARK: - Path encoding & HTTP/1.1 request validation

enum PathEncoding {
    private static let unreserved: Set<UInt8> = {
        var s = Set<UInt8>()
        for b in UInt8(ascii: "A")...UInt8(ascii: "Z") { s.insert(b) }
        for b in UInt8(ascii: "a")...UInt8(ascii: "z") { s.insert(b) }
        for b in UInt8(ascii: "0")...UInt8(ascii: "9") { s.insert(b) }
        for b in [UInt8(ascii: "-"), UInt8(ascii: "."), UInt8(ascii: "_"), UInt8(ascii: "~")] { s.insert(b) }
        return s
    }()

    private static let hexDigits: [UInt8] = Array("0123456789ABCDEF".utf8)

    private static func hasControlBytes(_ s: String) -> Bool {
        s.utf8.contains { $0 < 0x20 || $0 == 0x7F }
    }

    private static func encodeUnreserved(_ s: String) -> String {
        var out: [UInt8] = []
        out.reserveCapacity(s.utf8.count)
        for b in s.utf8 {
            if unreserved.contains(b) {
                out.append(b)
            } else {
                out.append(UInt8(ascii: "%"))
                out.append(hexDigits[Int(b >> 4)])
                out.append(hexDigits[Int(b & 0x0F)])
            }
        }
        return String(decoding: out, as: UTF8.self)
    }

    /// Strict ASCII RFC 3986 `unreserved` path-segment encoder; rejects empty, `.`, `..`, NUL, and control bytes.
    static func segment(_ s: String) throws -> String {
        guard !s.isEmpty, s != ".", s != "..", !hasControlBytes(s) else {
            throw SocketError.protocolError("invalid path segment")
        }
        return encodeUnreserved(s)
    }

    /// Strict ASCII RFC 3986 `unreserved` query-value encoder; rejects NUL and control bytes.
    static func queryValue(_ s: String) throws -> String {
        guard !hasControlBytes(s) else {
            throw SocketError.protocolError("invalid query value")
        }
        return encodeUnreserved(s)
    }
}

enum HTTPRequestBuilder {
    private static let tokenBytes: Set<UInt8> = {
        var s = Set<UInt8>()
        for b in UInt8(ascii: "A")...UInt8(ascii: "Z") { s.insert(b) }
        for b in UInt8(ascii: "a")...UInt8(ascii: "z") { s.insert(b) }
        for b in UInt8(ascii: "0")...UInt8(ascii: "9") { s.insert(b) }
        for b in "!#$%&'*+-.^_`|~".utf8 { s.insert(b) }
        return s
    }()

    static func validateMethod(_ method: String) throws {
        guard !method.isEmpty, method.utf8.allSatisfy({ tokenBytes.contains($0) }) else {
            throw SocketError.protocolError("invalid HTTP method")
        }
    }

    static func validatePath(_ path: String) throws {
        guard path.hasPrefix("/"),
              path.utf8.allSatisfy({ $0 >= 0x21 && $0 <= 0x7E && $0 != UInt8(ascii: "#") })
        else {
            throw SocketError.protocolError("invalid HTTP request target")
        }
    }

    static func validateHost(_ host: String) throws {
        guard !host.isEmpty, host.utf8.allSatisfy({ $0 >= 0x21 && $0 <= 0x7E }) else {
            throw SocketError.protocolError("invalid HTTP Host header")
        }
    }

    static func buildHead(
        method: String,
        path: String,
        host: String = "docker",
        contentType: String? = nil,
        contentLength: Int = 0,
        close: Bool = true,
        upgrade: Bool = false
    ) throws -> String {
        try validateMethod(method)
        try validatePath(path)
        try validateHost(host)
        if let contentType {
            guard !contentType.isEmpty,
                  !contentType.utf8.contains(where: { $0 < 0x20 || $0 == 0x7F })
            else {
                throw SocketError.protocolError("invalid HTTP Content-Type header")
            }
        }
        var head = "\(method) \(path) HTTP/1.1\r\nHost: \(host)\r\nUser-Agent: katamaran-app\r\n"
        if let contentType {
            head += "Content-Type: \(contentType)\r\n"
        }
        head += "Content-Length: \(max(0, contentLength))\r\n"
        head += upgrade ? "Connection: Upgrade\r\nUpgrade: tcp\r\n"
            : (close ? "Connection: close\r\n" : "")
        return head + "\r\n"
    }

    static func build(
        method: String,
        path: String,
        host: String = "docker",
        body: Data? = nil,
        close: Bool = true,
        upgrade: Bool = false
    ) throws -> Data {
        let head = try buildHead(
            method: method,
            path: path,
            host: host,
            contentType: body != nil ? "application/json" : nil,
            contentLength: body?.count ?? 0,
            close: close,
            upgrade: upgrade
        )
        var data = Data(head.utf8)
        if let body { data.append(body) }
        return data
    }
}

// MARK: - HTTP/1.1 response framing

/// Parsed HTTP/1.1 response status line and framing headers.
struct HTTPResponseHead: Equatable {
    let code: Int
    let chunked: Bool
    let contentLength: Int?
    let connectionClose: Bool

    private static let tokenBytes: Set<UInt8> = {
        var s = Set<UInt8>()
        for b in UInt8(ascii: "A")...UInt8(ascii: "Z") { s.insert(b) }
        for b in UInt8(ascii: "a")...UInt8(ascii: "z") { s.insert(b) }
        for b in UInt8(ascii: "0")...UInt8(ascii: "9") { s.insert(b) }
        for b in "!#$%&'*+-.^_`|~".utf8 { s.insert(b) }
        return s
    }()

    static func parse(_ head: Data) throws -> HTTPResponseHead {
        guard head.count <= HTTPUnixClient.maxHeaderBytes else {
            throw SocketError.protocolError("HTTP response headers too large")
        }
        let lines = String(decoding: head, as: UTF8.self).components(separatedBy: "\r\n")
        guard let statusLine = lines.first, !statusLine.isEmpty,
              !statusLine.utf8.contains(where: { $0 == 0x0A || $0 == 0x0D || $0 == 0x00 })
        else {
            throw SocketError.protocolError("bad status line")
        }
        let parts = statusLine.split(separator: " ", maxSplits: 2, omittingEmptySubsequences: false)
        guard parts.count >= 2,
              parts[0].count == 8,
              parts[0].hasPrefix("HTTP/1."),
              let verDigit = parts[0].last, verDigit.isASCII, verDigit.isNumber,
              parts[1].count == 3,
              parts[1].allSatisfy({ $0.isASCII && $0.isNumber }),
              let code = Int(parts[1]),
              (100...599).contains(code)
        else {
            throw SocketError.protocolError("bad status line")
        }

        var chunked = false
        var contentLength: Int? = nil
        var connectionClose = false
        for line in lines.dropFirst() {
            guard !line.utf8.contains(where: { $0 == 0x0A || $0 == 0x0D || $0 == 0x00 }) else {
                throw SocketError.protocolError("malformed HTTP header")
            }
            guard let colon = line.firstIndex(of: ":"), colon > line.startIndex else {
                throw SocketError.protocolError("malformed HTTP header")
            }
            let rawName = line[..<colon]
            guard rawName.utf8.allSatisfy({ tokenBytes.contains($0) }) else {
                throw SocketError.protocolError("invalid HTTP header name")
            }
            let name = rawName.lowercased()
            let val = line[line.index(after: colon)...].trimmingCharacters(in: .whitespaces).lowercased()
            if name == "transfer-encoding" {
                let codings = val.split(separator: ",").map { $0.trimmingCharacters(in: .whitespaces) }
                if codings.contains("chunked") { chunked = true }
            } else if name == "content-length" {
                guard !val.isEmpty,
                      val.utf8.allSatisfy({ (0x30...0x39).contains($0) }),
                      let n = Int(val), n >= 0
                else {
                    throw SocketError.protocolError("invalid Content-Length")
                }
                if let existing = contentLength, existing != n {
                    throw SocketError.protocolError("conflicting Content-Length")
                }
                contentLength = n
            } else if name == "connection" {
                let tokens = val.split(separator: ",").map { $0.trimmingCharacters(in: .whitespaces) }
                if tokens.contains("close") { connectionClose = true }
            }
        }
        return HTTPResponseHead(code: code, chunked: chunked, contentLength: contentLength, connectionClose: connectionClose)
    }
}

/// Decodes `Transfer-Encoding: chunked` as bytes arrive, enforcing chunk-line, chunk-size,
/// trailer, and optional total-body bounds.
struct ChunkedDecoder {
    private enum State { case size, data(Int), crlf, trailer }
    private var state = State.size
    private var buffer: [UInt8] = []
    private(set) var finished = false
    private let maxChunkSize: Int
    private let maxTotalBytes: Int?
    private var totalBytes = 0
    private var trailerBytes = 0

    static let maxLineBytes = 4096
    static let maxTrailerBytes = 16_384

    init(maxBodyBytes: Int? = HTTPUnixClient.maxBodyBytes, maxChunkSize: Int = HTTPUnixClient.maxBodyBytes) {
        self.maxTotalBytes = maxBodyBytes
        self.maxChunkSize = maxChunkSize
    }

    mutating func feed(_ data: Data) throws -> Data {
        buffer.append(contentsOf: data)
        var out = Data()
        var i = 0
        loop: while !finished {
            switch state {
            case .size:
                guard let nl = buffer[i...].firstIndex(of: 0x0A) else {
                    if buffer.count - i > Self.maxLineBytes {
                        throw SocketError.protocolError("chunk header too long")
                    }
                    break loop
                }
                if nl - i > Self.maxLineBytes {
                    throw SocketError.protocolError("chunk header too long")
                }
                var line = String(decoding: buffer[i..<nl], as: UTF8.self)
                if line.hasSuffix("\r") { line.removeLast() }
                let hex = line.split(separator: ";", omittingEmptySubsequences: false).first
                    .map { $0.trimmingCharacters(in: .whitespaces) } ?? ""
                let isASCIIHex = !hex.isEmpty && hex.utf8.allSatisfy { b in
                    (0x30...0x39).contains(b) || (0x41...0x46).contains(b) || (0x61...0x66).contains(b)
                }
                guard isASCIIHex, let size = Int(hex, radix: 16), size >= 0, size <= maxChunkSize else {
                    throw SocketError.protocolError("bad chunk size")
                }
                if let maxTotalBytes {
                    guard size <= maxTotalBytes - totalBytes else {
                        throw SocketError.protocolError("response body too large")
                    }
                    totalBytes += size
                }
                i = nl + 1
                state = size == 0 ? .trailer : .data(size)
            case .data(let left):
                let n = min(left, buffer.count - i)
                if n == 0 { break loop }
                out.append(contentsOf: buffer[i..<i + n])
                i += n
                state = left == n ? .crlf : .data(left - n)
            case .crlf:
                guard buffer.count - i >= 2 else { break loop }
                guard buffer[i] == 0x0D && buffer[i + 1] == 0x0A else {
                    throw SocketError.protocolError("bad chunk terminator")
                }
                i += 2
                state = .size
            case .trailer:
                guard let nl = buffer[i...].firstIndex(of: 0x0A) else {
                    if buffer.count - i > Self.maxLineBytes || trailerBytes + (buffer.count - i) > Self.maxTrailerBytes {
                        throw SocketError.protocolError("chunk trailer too long")
                    }
                    break loop
                }
                let lineLen = nl - i
                if lineLen > Self.maxLineBytes || trailerBytes + lineLen + 1 > Self.maxTrailerBytes {
                    throw SocketError.protocolError("chunk trailer too long")
                }
                trailerBytes += lineLen + 1
                let lineBytes = buffer[i..<nl]
                i = nl + 1
                if lineBytes.isEmpty || (lineBytes.count == 1 && lineBytes.first == 0x0D) {
                    finished = true
                }
            }
        }
        buffer.removeFirst(i)
        return out
    }
}

// MARK: - HTTP over Unix socket

enum HTTPUnixClient {
    static let maxHeaderBytes = 64 * 1024
    static let maxBodyBytes = 32 * 1024 * 1024
    static let handshakeTimeout: TimeInterval = 15

    private static let headerTerminator = Data("\r\n\r\n".utf8)

    private static func readWithDeadline(_ sock: UnixSocket, max: Int = 65_536, deadline: Date) throws -> Data {
        let remaining = deadline.timeIntervalSinceNow
        guard remaining > 0 else { throw SocketError.io(ETIMEDOUT) }
        sock.setTimeout(remaining)
        do {
            return try sock.read(max: max)
        } catch SocketError.io(let code) where code == EAGAIN || code == EWOULDBLOCK {
            throw SocketError.io(ETIMEDOUT)
        }
    }

    /// Reads an HTTP response head up to `\r\n\r\n`, bounded by `maxHeaderBytes` and `deadline`.
    static func readResponseHead(
        from sock: UnixSocket,
        deadline: Date,
        maxHeaderBytes: Int = HTTPUnixClient.maxHeaderBytes
    ) throws -> (head: HTTPResponseHead, initialBody: Data) {
        var raw = Data()
        while true {
            if let sep = raw.range(of: headerTerminator) {
                guard sep.lowerBound <= maxHeaderBytes else {
                    throw SocketError.protocolError("HTTP response headers too large")
                }
                let head = try HTTPResponseHead.parse(raw[raw.startIndex..<sep.lowerBound])
                return (head, Data(raw[sep.upperBound...]))
            }
            if raw.count >= maxHeaderBytes {
                throw SocketError.protocolError("HTTP response headers too large")
            }
            let chunk = try readWithDeadline(sock, max: min(65_536, maxHeaderBytes - raw.count), deadline: deadline)
            if chunk.isEmpty { throw SocketError.protocolError("incomplete HTTP response") }
            raw.append(chunk)
        }
    }

    static func exchange(
        socketPath: String,
        host: String,
        method: String,
        path: String,
        body: Data? = nil,
        close: Bool = true,
        timeout: TimeInterval = 15,
        maxBodyBytes: Int = HTTPUnixClient.maxBodyBytes
    ) throws -> (Int, Data) {
        let req = try HTTPRequestBuilder.build(method: method, path: path, host: host, body: body, close: close)
        let deadline = Date().addingTimeInterval(timeout)
        let sock = try UnixSocket(path: socketPath, timeout: timeout)
        try sock.write(req)

        let (head, initial) = try readResponseHead(from: sock, deadline: deadline)
        if head.code == 204 || head.code == 304 || method.uppercased() == "HEAD" {
            return (head.code, Data())
        }
        if head.chunked {
            var decoder = ChunkedDecoder(maxBodyBytes: maxBodyBytes, maxChunkSize: maxBodyBytes)
            var out = try decoder.feed(initial)
            while !decoder.finished {
                let chunk = try readWithDeadline(sock, deadline: deadline)
                if chunk.isEmpty {
                    throw SocketError.protocolError("truncated chunked response")
                }
                out.append(try decoder.feed(chunk))
            }
            return (head.code, out)
        }
        if let length = head.contentLength {
            guard length <= maxBodyBytes else {
                throw SocketError.protocolError("response body too large")
            }
            var out = Data(initial.prefix(length))
            while out.count < length {
                let chunk = try readWithDeadline(sock, max: min(65_536, length - out.count), deadline: deadline)
                if chunk.isEmpty {
                    throw SocketError.protocolError("truncated HTTP response")
                }
                out.append(chunk.prefix(length - out.count))
            }
            return (head.code, out)
        }
        guard initial.count <= maxBodyBytes else {
            throw SocketError.protocolError("response body too large")
        }
        var out = initial
        while true {
            let remainingCap = maxBodyBytes - out.count
            let chunk = try readWithDeadline(sock, max: min(65_536, remainingCap + 1), deadline: deadline)
            if chunk.isEmpty { break }
            guard chunk.count <= remainingCap else {
                throw SocketError.protocolError("response body too large")
            }
            out.append(chunk)
        }
        return (head.code, out)
    }

    static func parse(_ raw: Data, maxBodyBytes: Int = HTTPUnixClient.maxBodyBytes) throws -> (Int, Data) {
        guard let sep = raw.range(of: headerTerminator) else {
            throw SocketError.protocolError("incomplete HTTP response")
        }
        guard sep.lowerBound <= maxHeaderBytes else {
            throw SocketError.protocolError("HTTP response headers too large")
        }
        let head = try HTTPResponseHead.parse(raw[raw.startIndex..<sep.lowerBound])
        let body = Data(raw[sep.upperBound...])
        if head.chunked {
            var d = ChunkedDecoder(maxBodyBytes: maxBodyBytes, maxChunkSize: maxBodyBytes)
            let decoded = try d.feed(body)
            guard d.finished else { throw SocketError.protocolError("truncated chunked response") }
            return (head.code, decoded)
        }
        if let length = head.contentLength {
            guard length <= maxBodyBytes else {
                throw SocketError.protocolError("response body too large")
            }
            guard body.count >= length else {
                throw SocketError.protocolError("truncated HTTP response")
            }
            return (head.code, Data(body.prefix(length)))
        }
        guard body.count <= maxBodyBytes else {
            throw SocketError.protocolError("response body too large")
        }
        return (head.code, body)
    }
}

/// A long-lived response (events, logs, stats), read on its own thread. The
/// body arrives on `callbackQueue` (default `.main`) in pieces, de-chunked;
/// `onEnd` is called once, with the error unless the stream was cancelled.
final class DockerStream: @unchecked Sendable {
    private let socketPath: String
    private let path: String
    private let host: String
    private let service: String
    private let callbackQueue: DispatchQueue
    private let errorBodyTimeout: TimeInterval
    private let readTimeout: TimeInterval
    private let lock = NSLock()
    private var socket: UnixSocket?
    private var cancelled = false
    private var _httpStatus: Int?
    var onData: (Data) -> Void = { _ in }
    var onEnd: (Error?) -> Void = { _ in }

    /// HTTP status code received from the response head, once parsed.
    var httpStatus: Int? {
        lock.lock(); defer { lock.unlock() }
        return _httpStatus
    }

    init(
        socketPath: String,
        path: String,
        host: String = "docker",
        service: String = "Docker",
        callbackQueue: DispatchQueue = .main,
        errorBodyTimeout: TimeInterval = 2,
        readTimeout: TimeInterval = 0
    ) {
        self.socketPath = socketPath
        self.path = path
        self.host = host
        self.service = service
        self.callbackQueue = callbackQueue
        self.errorBodyTimeout = errorBodyTimeout
        self.readTimeout = readTimeout
    }

    func start() {
        let t = Thread { [self] in run() }
        t.name = "docker-stream"
        t.start()
    }

    func cancel() {
        lock.lock()
        cancelled = true
        if let s = socket { Darwin.shutdown(s.fd, SHUT_RDWR) }
        lock.unlock()
    }

    private var isCancelled: Bool {
        lock.lock(); defer { lock.unlock() }
        return cancelled
    }

    private func deliver(_ data: Data) {
        guard !data.isEmpty else { return }
        callbackQueue.async { [self] in if !isCancelled { onData(data) } }
    }

    private func readStreamChunk(from sock: UnixSocket, max: Int = 65_536) throws -> Data {
        do {
            return try sock.read(max: max)
        } catch SocketError.io(let code) where readTimeout > 0 && (code == EAGAIN || code == EWOULDBLOCK) {
            throw SocketError.io(ETIMEDOUT)
        }
    }

    private func run() {
        var failure: Error? = nil
        do {
            let req = try HTTPRequestBuilder.build(method: "GET", path: path, host: host, close: false)
            let handshakeDeadline = Date().addingTimeInterval(HTTPUnixClient.handshakeTimeout)
            let sock = try UnixSocket(path: socketPath, timeout: HTTPUnixClient.handshakeTimeout)
            lock.lock()
            if cancelled { lock.unlock(); return }
            socket = sock
            lock.unlock()
            defer { lock.lock(); socket = nil; lock.unlock() }
            try sock.write(req)

            let (parsed, body) = try HTTPUnixClient.readResponseHead(from: sock, deadline: handshakeDeadline)
            lock.lock()
            _httpStatus = parsed.code
            lock.unlock()
            guard parsed.code == 200 else {
                let rest = DockerClient.readErrorBody(
                    from: sock,
                    head: parsed,
                    initial: body,
                    timeout: errorBodyTimeout
                )
                throw DockerClient.failure(parsed.code, rest, service: service)
            }
            // Streaming phase: a quiet container or event stream can pause indefinitely,
            // unless the caller configured an idle read timeout (e.g. Kubernetes watches).
            sock.setTimeout(readTimeout)
            if parsed.chunked {
                var decoder = ChunkedDecoder(maxBodyBytes: nil, maxChunkSize: HTTPUnixClient.maxBodyBytes)
                try deliver(decoder.feed(body))
                while !decoder.finished {
                    let chunk = try readStreamChunk(from: sock)
                    if chunk.isEmpty {
                        if !decoder.finished {
                            throw SocketError.protocolError("truncated chunked response")
                        }
                        break
                    }
                    try deliver(decoder.feed(chunk))
                }
            } else if let length = parsed.contentLength {
                var remaining = length
                if remaining > 0 && !body.isEmpty {
                    let take = body.prefix(remaining)
                    remaining -= take.count
                    deliver(Data(take))
                }
                while remaining > 0 {
                    let chunk = try readStreamChunk(from: sock, max: min(65_536, remaining))
                    if chunk.isEmpty {
                        throw SocketError.protocolError("truncated HTTP response")
                    }
                    let take = chunk.prefix(remaining)
                    remaining -= take.count
                    deliver(Data(take))
                }
            } else {
                deliver(body)
                while true {
                    let chunk = try readStreamChunk(from: sock)
                    if chunk.isEmpty { break }
                    deliver(chunk)
                }
            }
        } catch {
            failure = error
        }
        let err = failure
        callbackQueue.async { [self] in onEnd(isCancelled ? nil : err) }
    }
}
