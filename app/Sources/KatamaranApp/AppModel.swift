import AppKit
import Foundation

/// Polls the daemon and runs its actions; Docker itself is `DockerStore`.
/// Views register with `observe` and are told after every change.
@MainActor
final class AppModel {
    private(set) var status: DaemonStatus?
    private(set) var samples: [Sample] = []
    private(set) var lastError: String?
    private var busyCount = 0
    var busy: Bool { busyCount > 0 }
    private(set) var restartRequired = false
    private(set) var mainWindowActive = false
    private(set) var settingsWindowActive = false
    private var observers: [() -> Void] = []
    private var refreshing = false
    private var refreshPending = false
    private var pendingForce = false
    private var refreshSeq: UInt64 = 0

    func observe(_ f: @escaping () -> Void) { observers.append(f) }
    private func changed() { observers.forEach { $0() } }

    let daemon: DaemonClient
    var phase: Phase { Phase(status) }
    private let startPolling: Bool
    private var timer: Timer?
    /// Called once, after the first successful status (for the smoke test).
    var onFirstStatus: ((DaemonStatus) -> Void)? {
        didSet {
            if let status, let f = onFirstStatus { onFirstStatus = nil; f(status) }
        }
    }

    static let shared = AppModel()

    init(daemon: DaemonClient = DaemonClient(socketPath: DaemonClient.defaultSocket()), startPolling: Bool = true) {
        self.daemon = daemon
        self.startPolling = startPolling
        guard startPolling else { return }
        refresh()
        rescheduleTimer()
    }

    func setMainWindowActive(_ active: Bool) {
        guard active != mainWindowActive else { return }
        mainWindowActive = active
        rescheduleTimer()
        if active { refresh(force: true) }
    }

    func setSettingsActive(_ active: Bool) {
        guard active != settingsWindowActive else { return }
        settingsWindowActive = active
        rescheduleTimer()
        if active { refresh(force: true) }
    }

    private func rescheduleTimer() {
        guard startPolling else { return }
        timer?.invalidate()
        let anyActive = mainWindowActive || settingsWindowActive
        let interval: TimeInterval = anyActive ? 2 : 10
        // .common, so it keeps firing while the menu is tracking.
        let t = Timer(timeInterval: interval, repeats: true) { [weak self] _ in
            Task { @MainActor in self?.refresh() }
        }
        t.tolerance = anyActive ? 0.4 : 2.0
        RunLoop.main.add(t, forMode: .common)
        timer = t
    }

    /// For `--steps` snapshots: a made-up daemon status instead of the daemon's.
    private var faking = false

    func fake(_ status: DaemonStatus?) {
        faking = true
        refreshSeq &+= 1
        apply(status: status, stats: nil, view: nil, didFetchConfig: true)
    }

    func refresh(force: Bool = false) {
        guard !faking else { return }
        if refreshing {
            if force {
                refreshSeq &+= 1
                refreshPending = true
                pendingForce = true
            }
            return
        }
        refreshing = true
        refreshPending = false
        pendingForce = false
        refreshSeq &+= 1
        let seq = refreshSeq
        let wantStats = mainWindowActive
        let wantConfig = force || mainWindowActive || settingsWindowActive
        let daemon = daemon
        BlockingIO.run(on: BlockingIO.daemon) {
            let status: DaemonStatus? = try? daemon.decode("status", timeout: 3)
            let stats: StatsResult? = (status != nil && wantStats) ? (try? daemon.decode("stats", timeout: 3)) : nil
            let view: ConfigView? = (status != nil && wantConfig) ? (try? daemon.decode("config.get", timeout: 3)) : nil
            return (status, stats, view)
        } completion: { [weak self] status, stats, view in
            guard let self else { return }
            self.refreshing = false
            guard !self.faking else { return }
            if seq == self.refreshSeq {
                self.apply(status: status, stats: stats, view: view, didFetchConfig: wantConfig)
            }
            if self.refreshPending {
                let nextForce = self.pendingForce
                self.refreshPending = false
                self.pendingForce = false
                self.refresh(force: nextForce)
            }
        }
    }

    private func apply(status: DaemonStatus?, stats: StatsResult?, view: ConfigView?, didFetchConfig: Bool) {
        self.status = status
        if let stats { samples = stats.samples }
        if status == nil {
            samples = []
            restartRequired = false
        } else if didFetchConfig {
            restartRequired = view?.restart_required ?? false
        }
        changed()
        if let status, let f = onFirstStatus {
            onFirstStatus = nil
            f(status)
        }
    }

    /// Run a daemon call off the main thread, then refresh.
    /// `done` is told whether the call succeeded, before the refresh.
    private func perform(_ what: String, queue: DispatchQueue = BlockingIO.daemon,
                         done: ((Bool) -> Void)? = nil, _ body: @escaping @Sendable () throws -> Void) {
        busyCount += 1
        lastError = nil
        changed()
        BlockingIO.run(on: queue) {
            var failure: String? = nil
            do { try body() } catch { failure = "\(what): \(error.localizedDescription)" }
            return failure
        } completion: { [weak self] err in
            guard let self else { return }
            self.busyCount = max(0, self.busyCount - 1)
            self.lastError = err
            done?(err == nil)
            self.changed()
            self.refresh(force: true)
        }
    }

    func start() {
        if status == nil {
            // No daemon: the CLI starts one (through launchd when installed).
            perform("start") { try AppModel.runCLI(["start"]) }
        } else {
            let d = daemon
            perform("start") { _ = try d.call("start") }
        }
    }

    func stop() {
        let d = daemon
        perform("stop") { _ = try d.call("stop", ["wait": true], timeout: 90) }
    }

    func restart() {
        let d = daemon
        perform("restart") { _ = try d.call("restart", timeout: 120) }
    }

    private struct SendableDict: @unchecked Sendable {
        let value: [String: Any]
    }

    func saveConfig(_ values: [String: Any], done: ((Bool) -> Void)? = nil) {
        let d = daemon
        let box = SendableDict(value: values)
        perform("settings", queue: BlockingIO.config, done: done) {
            _ = try d.call("config.set", ["values": box.value])
        }
    }

    func k8sStart() {
        let d = daemon
        perform("kubernetes") { _ = try d.call("k8s.start", timeout: 300) }
    }

    func k8sReset(images: Bool = false, idleTimeout: TimeInterval? = nil, done: ((Bool) -> Void)? = nil) {
        let d = daemon
        // Image resets always stream progress from the daemon (90s idle timeout).
        // Plain resets opt into progress notifications (`progress: true`) so lock
        // waits and deletion heartbeats refresh the timeout, while keeping a 300s
        // fallback window for pre-feature daemons that ignore `params` and send
        // no notifications.
        let timeout = idleTimeout ?? (images ? 90 : 300)
        perform("kubernetes", done: done) {
            if images {
                _ = try d.callNotified("k8s.reset_images", idleTimeout: timeout)
            } else {
                _ = try d.callNotified("k8s.reset", ["progress": true], idleTimeout: timeout)
            }
        }
    }

    func k8sSyncImages() {
        let d = daemon
        perform("kubernetes") { _ = try d.call("k8s.sync_images", timeout: 120) }
    }

    /// The `katamaran` CLI next to this app's executable (in the bundle), or $KATAMARAN_BIN.
    nonisolated static func cliPath() -> String {
        if let p = ProcessInfo.processInfo.environment["KATAMARAN_BIN"], !p.isEmpty { return p }
        let dir = Bundle.main.executableURL?.deletingLastPathComponent()
        return dir?.appendingPathComponent("katamaran").path ?? "katamaran"
    }

    nonisolated static func runCLI(_ args: [String], executable: String? = nil, timeout: TimeInterval = 60) throws {
        let p = Process()
        p.executableURL = URL(fileURLWithPath: executable ?? cliPath())
        p.arguments = args
        p.standardInput = FileHandle.nullDevice

        let out = try ProcessRunner.run(p, timeout: timeout, captureStdout: false)
        if out.status != 0 {
            let msg = String(decoding: out.stderr, as: UTF8.self).trimmingCharacters(in: .whitespacesAndNewlines)
            throw SocketError.protocolError(msg.isEmpty ? "exit status \(out.status)" : msg)
        }
    }
}
