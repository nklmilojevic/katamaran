import Foundation

/// Runs a `Process` with bounded asynchronous pipe draining (`readabilityHandler`),
/// `SIGTERM` -> `SIGKILL` timeout escalation, and bounded post-exit EOF grace.
enum ProcessRunner {
    struct Output: Sendable {
        let status: Int32
        let stdout: Data
        let stderr: Data
    }

    static let defaultMaxBytes = 4 * 1024 * 1024

    private final class PipeCollector: @unchecked Sendable {
        private let lock = NSLock()
        private let maxBytes: Int
        private var data = Data()
        private var eofSignaled = false
        private let eofSem = DispatchSemaphore(value: 0)

        init(maxBytes: Int) {
            self.maxBytes = maxBytes
        }

        func append(_ chunk: Data) {
            lock.lock()
            let remaining = maxBytes - data.count
            if remaining > 0 {
                data.append(chunk.prefix(remaining))
            }
            lock.unlock()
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

        var captured: Data {
            lock.lock()
            defer { lock.unlock() }
            return data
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
        eofGrace: TimeInterval = 1.0
    ) throws -> Output {
        var outCollector: PipeCollector?
        var errCollector: PipeCollector?
        var outRead: FileHandle?
        var errRead: FileHandle?

        if captureStdout {
            let outPipe = Pipe()
            p.standardOutput = outPipe
            let collector = PipeCollector(maxBytes: maxStdoutBytes)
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
            let collector = PipeCollector(maxBytes: maxStderrBytes)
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

        return Output(
            status: p.terminationStatus,
            stdout: outCollector?.captured ?? Data(),
            stderr: errCollector?.captured ?? Data()
        )
    }
}
