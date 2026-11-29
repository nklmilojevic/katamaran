import Foundation
@testable import KatamaranApp

final class LockedBox<T>: @unchecked Sendable {
    private let lock = NSLock()
    private var value: T

    init(_ value: T) {
        self.value = value
    }

    func withLock<R>(_ body: (inout T) -> R) -> R {
        lock.lock()
        defer { lock.unlock() }
        return body(&value)
    }

    var current: T {
        lock.lock()
        defer { lock.unlock() }
        return value
    }
}

enum TestSocket {
    @discardableResult
    static func setNoSigPipe(_ fd: Int32) -> Bool {
        var one: Int32 = 1
        return setsockopt(fd, SOL_SOCKET, SO_NOSIGPIPE, &one, socklen_t(MemoryLayout<Int32>.size)) == 0
    }

    static func bindUnix(prefix: String, backlog: Int32 = 8) throws -> (String, Int32) {
        let path = FileManager.default.temporaryDirectory
            .appendingPathComponent("\(prefix)-\(UUID().uuidString.prefix(8)).sock").path
        unlink(path)
        let fd = socket(AF_UNIX, SOCK_STREAM, 0)
        guard fd >= 0 else { throw SocketError.io(errno) }
        // Set SO_NOSIGPIPE on the listening socket so accepted sockets inherit it atomically;
        // calling setsockopt(c, SO_NOSIGPIPE) after accept() fails with EINVAL on macOS if the
        // peer already closed, which would otherwise kill the test runner with SIGPIPE (signal 13).
        guard setNoSigPipe(fd) else {
            let err = errno
            close(fd)
            throw SocketError.io(err)
        }
        _ = fcntl(fd, F_SETFD, FD_CLOEXEC)
        var addr = sockaddr_un()
        addr.sun_family = sa_family_t(AF_UNIX)
        let bytes = Array(path.utf8)
        let cap = MemoryLayout.size(ofValue: addr.sun_path)
        guard bytes.count < cap else {
            close(fd)
            throw SocketError.path(path)
        }
        withUnsafeMutableBytes(of: &addr.sun_path) { buf in
            for (i, b) in bytes.enumerated() { buf[i] = b }
        }
        let rc = withUnsafePointer(to: &addr) {
            $0.withMemoryRebound(to: sockaddr.self, capacity: 1) {
                bind(fd, $0, socklen_t(MemoryLayout<sockaddr_un>.size))
            }
        }
        guard rc == 0, listen(fd, backlog) == 0 else {
            let err = errno
            close(fd)
            unlink(path)
            throw SocketError.io(err)
        }
        return (path, fd)
    }

    static func acceptClient(_ fd: Int32) -> Int32 {
        while true {
            let c = accept(fd, nil, nil)
            if c < 0 {
                if errno == EINTR { continue }
                return -1
            }
            setNoSigPipe(c)
            _ = fcntl(c, F_SETFD, FD_CLOEXEC)
            return c
        }
    }

    static func readHTTPRequest(_ fd: Int32) -> String {
        var buf = [UInt8](repeating: 0, count: 65_536)
        var raw = Data()
        let sepData = Data("\r\n\r\n".utf8)
        while true {
            let n = read(fd, &buf, buf.count)
            if n < 0 {
                if errno == EINTR { continue }
                break
            }
            if n == 0 { break }
            raw.append(contentsOf: buf[0..<n])
            guard let sep = raw.range(of: sepData) else { continue }
            let head = String(decoding: raw[..<sep.lowerBound], as: UTF8.self)
            let length = head.components(separatedBy: "\r\n")
                .first { $0.lowercased().hasPrefix("content-length:") }
                .flatMap { Int($0.split(separator: ":", maxSplits: 1)[1].trimmingCharacters(in: .whitespaces)) } ?? 0
            if raw.count - sep.upperBound >= length { break }
        }
        return String(decoding: raw, as: UTF8.self)
    }

    static func readLine(_ fd: Int32) -> Data {
        var buf = [UInt8](repeating: 0, count: 4096)
        var raw = Data()
        while true {
            let n = read(fd, &buf, buf.count)
            if n < 0 {
                if errno == EINTR { continue }
                break
            }
            if n == 0 { break }
            raw.append(contentsOf: buf[0..<n])
            if raw.contains(0x0A) { break }
        }
        return raw
    }

    @discardableResult
    static func writeAll(_ fd: Int32, _ text: String) -> Bool {
        writeAll(fd, Data(text.utf8))
    }

    @discardableResult
    static func writeAll(_ fd: Int32, _ data: Data) -> Bool {
        data.withUnsafeBytes { buf in
            guard let base = buf.baseAddress else { return true }
            var off = 0
            while off < buf.count {
                let n = Darwin.write(fd, base + off, buf.count - off)
                if n < 0 {
                    if errno == EINTR { continue }
                    return false
                }
                if n == 0 { return false }
                off += n
            }
            return true
        }
    }

    static func acceptClient(_ fd: Int32, timeout: TimeInterval) -> Int32 {
        let clock = ContinuousClock()
        let deadline = clock.now.advanced(by: .seconds(timeout))
        while true {
            let remaining = clock.now.duration(to: deadline)
            if remaining <= .zero { return -1 }
            let remSeconds = Double(remaining.components.seconds) + Double(remaining.components.attoseconds) / 1e18
            let timeoutMs = Int32(max(1, min(Double(Int32.max), (remSeconds * 1000).rounded(.up))))
            var pfd = pollfd(fd: fd, events: Int16(POLLIN), revents: 0)
            let rc = Darwin.poll(&pfd, 1, timeoutMs)
            if rc < 0 {
                if errno == EINTR { continue }
                return -1
            }
            if rc == 0 { continue }
            if (pfd.revents & Int16(POLLNVAL | POLLERR)) != 0 { return -1 }
            return acceptClient(fd)
        }
    }

    /// Holds `fd` open (HTTP/1.1 keep-alive) without closing from the server side,
    /// returning once the peer closes its end or `timeout` elapses.
    static func waitForPeerClose(_ fd: Int32, timeout: TimeInterval) -> (peerClosed: Bool, elapsed: Duration) {
        let clock = ContinuousClock()
        let start = clock.now
        let deadline = start.advanced(by: .seconds(timeout))
        var buf = [UInt8](repeating: 0, count: 64)

        while true {
            let remaining = clock.now.duration(to: deadline)
            if remaining <= .zero {
                return (false, start.duration(to: clock.now))
            }
            let remSeconds = Double(remaining.components.seconds) + Double(remaining.components.attoseconds) / 1e18
            let timeoutMs = Int32(max(1, min(Double(Int32.max), (remSeconds * 1000).rounded(.up))))
            var pfd = pollfd(fd: fd, events: Int16(POLLIN), revents: 0)
            let rc = Darwin.poll(&pfd, 1, timeoutMs)
            if rc < 0 {
                if errno == EINTR { continue }
                return (false, start.duration(to: clock.now))
            }
            if rc == 0 {
                continue
            }
            if (pfd.revents & Int16(POLLNVAL)) != 0 {
                return (false, start.duration(to: clock.now))
            }
            let n = Darwin.recv(fd, &buf, buf.count, MSG_DONTWAIT)
            if n == 0 {
                return (true, start.duration(to: clock.now))
            }
            if n < 0 {
                if errno == EINTR { continue }
                if errno == EAGAIN || errno == EWOULDBLOCK {
                    if (pfd.revents & Int16(POLLHUP | POLLERR)) != 0 {
                        return (true, start.duration(to: clock.now))
                    }
                    continue
                }
                return (true, start.duration(to: clock.now))
            }
        }
    }

    /// Serves a single HTTP/1.1 keep-alive response on a fresh Unix socket and reports
    /// whether and how quickly the client closed the connection before `holdTimeout`.
    static func serveKeepAlive(
        prefix: String,
        response: String,
        holdTimeout: TimeInterval = 5
    ) throws -> (path: String, peerClose: AsyncStream<(peerClosed: Bool, elapsed: Duration)>) {
        let (path, fd) = try bindUnix(prefix: prefix, backlog: 1)
        let (stream, cont) = AsyncStream<(peerClosed: Bool, elapsed: Duration)>.makeStream()
        Thread {
            defer {
                close(fd)
                unlink(path)
                cont.finish()
            }
            let c = acceptClient(fd, timeout: holdTimeout)
            guard c >= 0 else { return }
            defer { close(c) }
            _ = readHTTPRequest(c)
            writeAll(c, response)
            // Keep the socket open without closing (HTTP/1.1 keep-alive) until the peer closes or holdTimeout expires.
            cont.yield(waitForPeerClose(c, timeout: holdTimeout))
        }.start()
        return (path, stream)
    }
}
