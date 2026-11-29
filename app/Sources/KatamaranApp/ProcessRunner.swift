import Foundation

/// Runs a `Process` with bounded asynchronous pipe draining (`readabilityHandler`),
/// `SIGTERM` -> `SIGKILL` timeout escalation, and bounded post-exit EOF grace.
enum ProcessRunner {
    enum CaptureOverflow: Sendable {
        case keepHead
        case keepTail
    }

    struct Output: Sendable {
        let status: Int32
        let stdout: Data
        let stderr: Data
        let stdoutTruncated: Bool
        let stderrTruncated: Bool
        var truncated: Bool { stdoutTruncated || stderrTruncated }
    }

    static let defaultMaxBytes = 4 * 1024 * 1024

    private final class PipeCollector: @unchecked Sendable {
        private let lock = NSLock()
        private let maxBytes: Int
        private let overflow: CaptureOverflow
        private var headData = Data()
        private var tailChunks: [Data] = []
        private var headIndex = 0
        private var headOffset = 0
        private var totalBytes = 0
        private var truncated = false
        private var eofSignaled = false
        private let eofSem = DispatchSemaphore(value: 0)

        init(maxBytes: Int, overflow: CaptureOverflow = .keepHead) {
            self.maxBytes = max(0, maxBytes)
            self.overflow = overflow
        }

        func append(_ chunk: Data) {
            guard !chunk.isEmpty else { return }
            lock.lock()
            defer { lock.unlock() }
            guard maxBytes > 0 else {
                truncated = true
                return
            }
            switch overflow {
            case .keepHead:
                let remaining = maxBytes - headData.count
                if remaining > 0 {
                    let take = min(remaining, chunk.count)
                    headData.append(chunk.prefix(take))
                    if chunk.count > remaining { truncated = true }
                } else {
                    truncated = true
                }
            case .keepTail:
                if chunk.count >= maxBytes {
                    if totalBytes > 0 || chunk.count > maxBytes { truncated = true }
                    tailChunks = [Data(chunk.suffix(maxBytes))]
                    headIndex = 0
                    headOffset = 0
                    totalBytes = maxBytes
                    return
                }
                tailChunks.append(chunk)
                totalBytes += chunk.count
                while totalBytes > maxBytes {
                    truncated = true
                    let excess = totalBytes - maxBytes
                    let front = tailChunks[headIndex]
                    let avail = front.count - headOffset
                    if avail <= excess {
                        totalBytes -= avail
                        headIndex += 1
                        headOffset = 0
                    } else {
                        headOffset += excess
                        totalBytes -= excess
                    }
                }
                if headIndex > 32 && headIndex * 2 >= tailChunks.count {
                    tailChunks.removeFirst(headIndex)
                    headIndex = 0
                }
            }
        }

        func markEOF() {
            lock.lock()
            let first = !eofSignaled
            eofSignaled = true
            lock.unlock()
            if first { eofSem.signal() }
        }

        func waitForEOF(timeout: TimeInterval) {
            _ = eofSem.wait(timeout: .now() + timeout)
        }

        func snapshot() -> (data: Data, truncated: Bool) {
            lock.lock()
            defer { lock.unlock() }
            switch overflow {
            case .keepHead:
                return (headData, truncated)
            case .keepTail:
                guard totalBytes > 0 else { return (Data(), truncated) }
                var out = Data(capacity: totalBytes)
                for i in headIndex..<tailChunks.count {
                    let c = tailChunks[i]
                    let start = (i == headIndex) ? headOffset : 0
                    if start == 0 {
                        out.append(c)
                    } else {
                        out.append(c[c.index(c.startIndex, offsetBy: start)...])
                    }
                }
                return (out, truncated)
            }
        }
    }

    @discardableResult
    static func run(
        _ p: Process,
        timeout: TimeInterval,
        captureStdout: Bool = true,
        captureStderr: Bool = true,
        maxStdoutBytes: Int = defaultMaxBytes,
        maxStderrBytes: Int = defaultMaxBytes,
        stdoutOverflow: CaptureOverflow = .keepHead,
        stderrOverflow: CaptureOverflow = .keepHead,
        eofGrace: TimeInterval = 1.0
    ) throws -> Output {
        var outCollector: PipeCollector?
        var errCollector: PipeCollector?
        var outRead: FileHandle?
        var errRead: FileHandle?

        if captureStdout {
            let outPipe = Pipe()
            p.standardOutput = outPipe
            let collector = PipeCollector(maxBytes: maxStdoutBytes, overflow: stdoutOverflow)
            let h = outPipe.fileHandleForReading
            h.readabilityHandler = { handle in
                let chunk = handle.availableData
                if chunk.isEmpty {
                    handle.readabilityHandler = nil
                    collector.markEOF()
                    return
                }
                collector.append(chunk)
            }
            outCollector = collector
            outRead = h
        } else {
            p.standardOutput = FileHandle.nullDevice
        }

        if captureStderr {
            let errPipe = Pipe()
            p.standardError = errPipe
            let collector = PipeCollector(maxBytes: maxStderrBytes, overflow: stderrOverflow)
            let h = errPipe.fileHandleForReading
            h.readabilityHandler = { handle in
                let chunk = handle.availableData
                if chunk.isEmpty {
                    handle.readabilityHandler = nil
                    collector.markEOF()
                    return
                }
                collector.append(chunk)
            }
            errCollector = collector
            errRead = h
        } else {
            p.standardError = FileHandle.nullDevice
        }

        let exitSem = DispatchSemaphore(value: 0)
        p.terminationHandler = { _ in exitSem.signal() }
        defer {
            outRead?.readabilityHandler = nil
            errRead?.readabilityHandler = nil
            p.terminationHandler = nil
        }

        try p.run()

        let waitResult: DispatchTimeoutResult
        if timeout > 0 {
            waitResult = exitSem.wait(timeout: .now() + timeout)
        } else {
            exitSem.wait()
            waitResult = .success
        }

        if waitResult == .timedOut {
            if p.isRunning { p.terminate() }
            if exitSem.wait(timeout: .now() + 2) == .timedOut && p.isRunning {
                kill(p.processIdentifier, SIGKILL)
                _ = exitSem.wait(timeout: .now() + 2)
            }
            outRead?.readabilityHandler = nil
            errRead?.readabilityHandler = nil
            throw SocketError.protocolError("command timed out")
        }

        p.waitUntilExit()
        outCollector?.waitForEOF(timeout: eofGrace)
        errCollector?.waitForEOF(timeout: eofGrace)
        outRead?.readabilityHandler = nil
        errRead?.readabilityHandler = nil

        let outSnap = outCollector?.snapshot() ?? (data: Data(), truncated: false)
        let errSnap = errCollector?.snapshot() ?? (data: Data(), truncated: false)
        return Output(
            status: p.terminationStatus,
            stdout: outSnap.data,
            stderr: errSnap.data,
            stdoutTruncated: outSnap.truncated,
            stderrTruncated: errSnap.truncated
        )
    }
}
