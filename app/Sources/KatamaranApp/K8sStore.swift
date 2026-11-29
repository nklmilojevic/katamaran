import AppKit

/// Result of applying a single decoded Kubernetes watch event to an indexed snapshot.
enum K8sWatchApplyResult: Equatable {
    case changed(resourceVersion: String?)
    case unchanged(resourceVersion: String?)
    case error(K8sStatusError)
}

/// Pure helper to fold one watch event into a `key -> object` map.
func applyK8sWatchEvent<T: K8sResource>(
    _ event: K8sWatchEvent<T>,
    to items: inout [String: T]
) -> K8sWatchApplyResult {
    switch event {
    case .added(let obj, let rv), .modified(let obj, let rv):
        if items[obj.key] != obj {
            items[obj.key] = obj
            return .changed(resourceVersion: rv)
        }
        return .unchanged(resourceVersion: rv)
    case .deleted(let obj, let rv):
        if let existing = items[obj.key],
           obj.metadata.uid == nil || existing.metadata.uid == nil || existing.metadata.uid == obj.metadata.uid
        {
            items.removeValue(forKey: obj.key)
            return .changed(resourceVersion: rv)
        }
        return .unchanged(resourceVersion: rv)
    case .bookmark(let rv):
        return .unchanged(resourceVersion: rv)
    case .error(let status):
        return .error(status)
    case .unknown:
        return .unchanged(resourceVersion: nil)
    }
}

/// What the Kubernetes cluster has: pods and services, kept current via
/// list-then-watch streams while a visible pane shows them.
@MainActor
final class K8sStore {
    static let shared = K8sStore()

    enum Kind: CaseIterable, Hashable {
        case pods, services

        var resourcePath: String {
            switch self {
            case .pods: "/api/v1/pods"
            case .services: "/api/v1/services"
            }
        }
    }

    struct WatchConfig: Sendable {
        /// Server-side `timeoutSeconds` passed on watch requests so kube-apiserver
        /// emits a bookmark and rotates quiet watches cleanly.
        var timeoutSeconds: Int = 300
        /// Client-side idle read timeout slightly above `timeoutSeconds` so a
        /// half-open proxy socket recovers after macOS sleep/wake or VM pause.
        var readTimeout: TimeInterval = 330
        /// Coalescing window for UI notifications during watch bursts.
        var notifyDelay: TimeInterval = 0.05
        /// Minimum lifetime for a 0-event clean watch EOF to be treated as normal.
        var minCleanWatchDuration: TimeInterval = 1.0
        /// Initial reconnect backoff after a LIST or watch failure.
        var baseBackoff: TimeInterval = 1.0
        /// Cap on exponential reconnect backoff.
        var maxBackoff: TimeInterval = 15.0
        /// Per-line cap for watch NDJSON frames.
        var maxLineBytes: Int = 8 * 1024 * 1024
        /// Fallback re-LIST delay if a server omits `metadata.resourceVersion`.
        var fallbackRelistInterval: TimeInterval = 2.0
    }

    /// RAII wrapper so dropping or replacing a watch stream always cancels its socket.
    private final class CancellableStream {
        let stream: DockerStream
        init(_ stream: DockerStream) { self.stream = stream }
        deinit { stream.cancel() }
    }

    /// RAII wrapper so dropping or replacing scheduled work always cancels it.
    private final class CancellableWork {
        let item: DispatchWorkItem
        init(_ item: DispatchWorkItem) { self.item = item }
        deinit { item.cancel() }
    }

    private struct KindState {
        var generation: UInt64 = 0
        var active = false
        var listing = false
        var stream: CancellableStream?
        var lines = LineSplitter()
        var streamStartedAt: Date?
        var streamSawEvent = false
        var resourceVersion: String?
        var retry: CancellableWork?
        var listFailures = 0
        var watchFailures = 0
    }

    private let config: WatchConfig

    init(config: WatchConfig = WatchConfig()) {
        self.config = config
    }

    private(set) var socket: String?
    private var epoch: UInt64 = 0
    private(set) var pods: [K8sPod] = []
    private(set) var services: [K8sService] = []
    private var podsByKey: [String: K8sPod] = [:]
    private var servicesByKey: [String: K8sService] = [:]
    private var publishedPodsByKey: [String: K8sPod] = [:]
    private var publishedServicesByKey: [String: K8sService] = [:]
    private(set) var loaded: Set<Kind> = []
    private(set) var loadErrors: [Kind: String] = [:]
    /// The cluster as the daemon reports it, for the panes' empty states.
    private(set) var status: K8sStatus?

    func loadError(for kind: Kind) -> String? { loadErrors[kind] }

    /// Kinds a visible view shows. Reconciled asynchronously on the next main
    /// turn so switching between Pods and Services doesn't tear down `.pods`.
    var interest: Set<Kind> = [] {
        didSet {
            if interest != oldValue { scheduleReconcile() }
        }
    }

    /// Whether system namespaces (`kube-system`…) are listed.
    var showSystem: Bool = UserDefaults.standard.bool(forKey: K8sStore.showSystemKey) {
        didSet {
            UserDefaults.standard.set(showSystem, forKey: K8sStore.showSystemKey)
            changed()
        }
    }
    private static let showSystemKey = "k8sShowSystemNamespaces"

    var onError: (String, String) -> Void = { _, _ in }

    private var observers: [(K8sStore) -> Void] = []
    private var tickObservers: [() -> Void] = []
    private var tickTimer: Timer?
    private var states: [Kind: KindState] = [:]
    private var reconcileScheduled = false
    private var dirtyKinds: Set<Kind> = []
    private var notifyWork: CancellableWork?

    var client: K8sClient? { socket.map(K8sClient.init) }

    func observe(_ f: @escaping (K8sStore) -> Void) { observers.append(f) }
    /// Fired periodically while the Pods pane is active so time-derived displays
    /// (pod ages) can repaint locally without hitting the Kubernetes API.
    func observeTick(_ f: @escaping () -> Void) { tickObservers.append(f) }
    private func changed() { observers.forEach { $0(self) } }
    private func tick() {
        flushPendingChanges()
        tickObservers.forEach { $0() }
    }

    /// Follow the daemon: connect while the cluster runs, forget it otherwise.
    func follow(_ daemon: DaemonStatus?) {
        let k8s = daemon?.state == "running" ? daemon?.k8s : nil
        let sock = k8s?.state == "running" ? k8s?.proxySocket : nil
        let statusChanged = k8s != status
        status = k8s
        guard sock != socket else {
            if statusChanged { changed() }
            return
        }
        stopAllKinds()
        notifyWork = nil
        dirtyKinds = []
        epoch &+= 1
        socket = sock
        pods = []; services = []
        podsByKey = [:]; servicesByKey = [:]
        publishedPodsByKey = [:]; publishedServicesByKey = [:]
        loaded = []
        loadErrors = [:]
        reconcileInterest()
        changed()
    }

    /// Clear a failed initial load for `kind` and retry immediately.
    func retry(_ kind: Kind) {
        loadErrors[kind] = nil
        changed()
        guard socket != nil, interest.contains(kind) else { return }
        restartKind(kind, resetBackoff: true)
    }

    /// Ensure interested kinds are syncing, or force a fresh LIST when `force` is true.
    func refresh(force: Bool = false) {
        guard socket != nil, !interest.isEmpty else { return }
        for kind in interest {
            let st = states[kind]
            if force || st?.active != true || (st?.listing != true && st?.stream == nil) {
                restartKind(kind, resetBackoff: force)
            }
        }
        scheduleTickTimer()
    }

    // MARK: - Interest & timer lifecycle

    private func scheduleReconcile() {
        guard !reconcileScheduled else { return }
        reconcileScheduled = true
        DispatchQueue.main.async { [weak self] in
            MainActor.assumeIsolated {
                guard let self else { return }
                self.reconcileScheduled = false
                self.reconcileInterest()
            }
        }
    }

    private func reconcileInterest() {
        let wanted: Set<Kind> = socket != nil ? interest : []
        for kind in Kind.allCases {
            let isWanted = wanted.contains(kind)
            let isActive = states[kind]?.active == true
            if isWanted && !isActive {
                startKind(kind)
            } else if !isWanted && isActive {
                stopKind(kind)
            }
        }
        scheduleTickTimer()
    }

    private func scheduleTickTimer() {
        let want = socket != nil && interest.contains(.pods)
        if want, tickTimer == nil {
            let t = Timer(timeInterval: 2, repeats: true) { [weak self] timer in
                MainActor.assumeIsolated {
                    guard let self else { timer.invalidate(); return }
                    self.tick()
                }
            }
            t.tolerance = 0.4
            RunLoop.main.add(t, forMode: .common)
            tickTimer = t
        } else if !want {
            tickTimer?.invalidate()
            tickTimer = nil
        }
    }

    private func startKind(_ kind: Kind) {
        var st = states[kind] ?? KindState()
        st.active = true
        st.listFailures = 0
        st.watchFailures = 0
        st.resourceVersion = nil
        states[kind] = st
        listThenWatch(kind)
    }

    private func restartKind(_ kind: Kind, resetBackoff: Bool) {
        var st = states[kind] ?? KindState()
        st.active = true
        if resetBackoff {
            st.listFailures = 0
            st.watchFailures = 0
        }
        st.resourceVersion = nil
        states[kind] = st
        listThenWatch(kind)
    }

    private func stopKind(_ kind: Kind) {
        guard var st = states[kind] else { return }
        st.generation &+= 1
        st.active = false
        st.listing = false
        st.stream = nil
        st.retry = nil
        st.lines = LineSplitter()
        st.resourceVersion = nil
        st.listFailures = 0
        st.watchFailures = 0
        states[kind] = st
    }

    private func stopAllKinds() {
        for kind in Kind.allCases { stopKind(kind) }
        tickTimer?.invalidate()
        tickTimer = nil
    }

    // MARK: - List-then-watch state machine

    private func listThenWatch(_ kind: Kind) {
        guard let client, socket != nil else { return }
        var st = states[kind] ?? KindState()
        guard st.active else { return }
        st.generation &+= 1
        let gen = st.generation
        let currentEpoch = epoch
        st.listing = true
        st.stream = nil
        st.retry = nil
        st.lines = LineSplitter()
        states[kind] = st

        switch kind {
        case .pods:
            BlockingIO.run(on: BlockingIO.docker) {
                Result { try client.podList() }
            } completion: { [weak self] result in
                self?.finishList(.pods, epoch: currentEpoch, generation: gen, result: result)
            }
        case .services:
            BlockingIO.run(on: BlockingIO.docker) {
                Result { try client.serviceList() }
            } completion: { [weak self] result in
                self?.finishList(.services, epoch: currentEpoch, generation: gen, result: result)
            }
        }
    }

    private func finishList<T: K8sResource>(
        _ kind: Kind,
        epoch currentEpoch: UInt64,
        generation gen: UInt64,
        result: Result<K8sList<T>, Error>
    ) {
        guard self.epoch == currentEpoch,
              var st = states[kind],
              st.active,
              st.generation == gen else { return }
        st.listing = false

        switch result {
        case .success(let list):
            st.listFailures = 0
            let rv = list.metadata?.resourceVersion
            st.resourceVersion = (rv?.isEmpty == false) ? rv : nil
            states[kind] = st

            let dirty = applySnapshot(kind, items: list.items)
            if dirty {
                publishDirtySnapshots()
                changed()
            }

            if let rv = st.resourceVersion, !rv.isEmpty {
                startWatch(kind)
            } else {
                scheduleRelist(kind, delay: config.fallbackRelistInterval)
            }
        case .failure(let error):
            st.listFailures += 1
            let errMsg = error.localizedDescription
            let dirty = loadErrors[kind] != errMsg
            loadErrors[kind] = errMsg
            states[kind] = st
            if dirty { changed() }
            scheduleRelist(kind, delay: backoff(st.listFailures))
        }
    }

    private func applySnapshot<T: K8sResource>(_ kind: Kind, items: [T]) -> Bool {
        let errChanged = loadErrors[kind] != nil
        loadErrors[kind] = nil
        let firstLoad = !loaded.contains(kind)
        loaded.insert(kind)
        dirtyKinds.remove(kind)

        switch kind {
        case .pods:
            guard let podsList = items as? [K8sPod] else { return errChanged || firstLoad }
            let map = Dictionary(podsList.map { ($0.key, $0) }, uniquingKeysWith: { _, newer in newer })
            let dataChanged = map != publishedPodsByKey
            podsByKey = map
            publishedPodsByKey = map
            pods = map.values.sorted { $0.key < $1.key }
            return errChanged || firstLoad || dataChanged
        case .services:
            guard let svcsList = items as? [K8sService] else { return errChanged || firstLoad }
            let map = Dictionary(svcsList.map { ($0.key, $0) }, uniquingKeysWith: { _, newer in newer })
            let dataChanged = map != publishedServicesByKey
            servicesByKey = map
            publishedServicesByKey = map
            services = map.values.sorted { $0.key < $1.key }
            return errChanged || firstLoad || dataChanged
        }
    }

    private func startWatch(_ kind: Kind) {
        guard let socket else { return }
        var st = states[kind] ?? KindState()
        guard st.active, let rv = st.resourceVersion, !rv.isEmpty else {
            listThenWatch(kind)
            return
        }

        let path: String
        do {
            path = try K8sClient.watchPath(
                resourcePath: kind.resourcePath,
                resourceVersion: rv,
                timeoutSeconds: config.timeoutSeconds
            )
        } catch {
            handleWatchFailure(kind, error: error.localizedDescription, expired: false)
            return
        }

        st.generation &+= 1
        let gen = st.generation
        let currentEpoch = epoch
        st.lines = LineSplitter()
        st.streamStartedAt = Date()
        st.streamSawEvent = false
        st.retry = nil

        let stream = DockerStream(
            socketPath: socket,
            path: path,
            host: K8sClient.host,
            service: "Kubernetes",
            readTimeout: config.readTimeout
        )
        stream.onData = { [weak self, weak stream] data in
            MainActor.assumeIsolated {
                guard let self, let stream else { return }
                self.watchData(kind, epoch: currentEpoch, generation: gen, stream: stream, data: data)
            }
        }
        stream.onEnd = { [weak self, weak stream] error in
            MainActor.assumeIsolated {
                guard let self, let stream else { return }
                self.watchEnded(kind, epoch: currentEpoch, generation: gen, stream: stream, error: error)
            }
        }
        st.stream = CancellableStream(stream)
        states[kind] = st
        stream.start()
    }

    private func watchData(
        _ kind: Kind,
        epoch currentEpoch: UInt64,
        generation gen: UInt64,
        stream: DockerStream,
        data: Data
    ) {
        guard self.epoch == currentEpoch,
              var st = states[kind],
              st.active,
              st.generation == gen,
              st.stream?.stream === stream else { return }

        let lines: [Data]
        do {
            lines = try st.lines.feedBounded(data, maxLineBytes: config.maxLineBytes)
        } catch {
            states[kind] = st
            handleWatchFailure(kind, error: error.localizedDescription, expired: false)
            return
        }
        states[kind] = st

        for line in lines {
            guard self.epoch == currentEpoch,
                  states[kind]?.active == true,
                  states[kind]?.generation == gen else { return }
            handleWatchLine(kind, line: line)
        }
    }

    private func handleWatchLine(_ kind: Kind, line: Data) {
        if line.allSatisfy({ $0 == 0x20 || $0 == 0x09 || $0 == 0x0D }) { return }

        let result: K8sWatchApplyResult
        do {
            switch kind {
            case .pods:
                let event = try JSONDecoder().decode(K8sWatchEvent<K8sPod>.self, from: line)
                result = applyK8sWatchEvent(event, to: &podsByKey)
            case .services:
                let event = try JSONDecoder().decode(K8sWatchEvent<K8sService>.self, from: line)
                result = applyK8sWatchEvent(event, to: &servicesByKey)
            }
        } catch {
            handleWatchFailure(kind, error: error.localizedDescription, expired: false)
            return
        }

        switch result {
        case .error(let status):
            handleWatchFailure(kind, error: status.displayMessage, expired: status.isExpired)
        case .changed(let rv):
            recordWatchProgress(kind, resourceVersion: rv)
            dirtyKinds.insert(kind)
            scheduleNotify()
        case .unchanged(let rv):
            recordWatchProgress(kind, resourceVersion: rv)
        }
    }

    private func recordWatchProgress(_ kind: Kind, resourceVersion rv: String?) {
        guard var st = states[kind] else { return }
        st.streamSawEvent = true
        st.watchFailures = 0
        if let rv, !rv.isEmpty { st.resourceVersion = rv }
        states[kind] = st
        if loadErrors[kind] != nil {
            loadErrors[kind] = nil
            dirtyKinds.insert(kind)
            scheduleNotify()
        }
    }

    private func watchEnded(
        _ kind: Kind,
        epoch currentEpoch: UInt64,
        generation gen: UInt64,
        stream: DockerStream,
        error: Error?
    ) {
        guard self.epoch == currentEpoch,
              var st = states[kind],
              st.active,
              st.generation == gen,
              st.stream?.stream === stream else { return }

        let httpStatus = stream.httpStatus
        let startedAt = st.streamStartedAt

        if httpStatus == 410 {
            handleWatchFailure(kind, error: error?.localizedDescription ?? "watch expired", expired: true)
            return
        }

        if let error {
            handleWatchFailure(kind, error: error.localizedDescription, expired: false)
            return
        }

        if let rest = st.lines.flush() {
            states[kind] = st
            handleWatchLine(kind, line: rest)
            guard self.epoch == currentEpoch,
                  let updated = states[kind],
                  updated.active,
                  updated.generation == gen else { return }
            st = updated
        }

        st.stream = nil
        st.lines = LineSplitter()
        let elapsed = startedAt.map { Date().timeIntervalSince($0) } ?? 0
        let healthyCleanEOF = st.streamSawEvent || elapsed >= config.minCleanWatchDuration
        if healthyCleanEOF, let rv = st.resourceVersion, !rv.isEmpty {
            st.watchFailures = 0
            states[kind] = st
            startWatch(kind)
        } else {
            st.resourceVersion = nil
            st.watchFailures += 1
            states[kind] = st
            scheduleRelist(kind, delay: backoff(st.watchFailures))
        }
    }

    private func handleWatchFailure(_ kind: Kind, error: String, expired: Bool) {
        guard var st = states[kind], st.active else { return }
        st.generation &+= 1
        st.stream = nil
        st.lines = LineSplitter()
        st.resourceVersion = nil
        st.watchFailures += 1
        states[kind] = st

        if expired {
            let delay = st.watchFailures == 1 ? 0 : backoff(st.watchFailures - 1)
            scheduleRelist(kind, delay: delay)
        } else {
            if loadErrors[kind] != error {
                loadErrors[kind] = error
                changed()
            }
            scheduleRelist(kind, delay: backoff(st.watchFailures))
        }
    }

    private func scheduleRelist(_ kind: Kind, delay: TimeInterval) {
        guard var st = states[kind], st.active else { return }
        if delay <= 0 {
            st.retry = nil
            states[kind] = st
            listThenWatch(kind)
            return
        }
        let gen = st.generation
        let currentEpoch = epoch
        let work = DispatchWorkItem { [weak self] in
            MainActor.assumeIsolated {
                guard let self,
                      self.epoch == currentEpoch,
                      let current = self.states[kind],
                      current.active,
                      current.generation == gen else { return }
                self.listThenWatch(kind)
            }
        }
        st.retry = CancellableWork(work)
        states[kind] = st
        DispatchQueue.main.asyncAfter(deadline: .now() + delay, execute: work)
    }

    private func backoff(_ failures: Int) -> TimeInterval {
        let exp = max(0, min(failures - 1, 10))
        return min(config.maxBackoff, config.baseBackoff * Double(1 << exp))
    }

    // MARK: - Coalesced UI notification

    private func scheduleNotify() {
        guard notifyWork == nil, !dirtyKinds.isEmpty else { return }
        let currentEpoch = epoch
        let work = DispatchWorkItem { [weak self] in
            MainActor.assumeIsolated {
                guard let self, self.epoch == currentEpoch else { return }
                self.flushPendingChanges()
            }
        }
        notifyWork = CancellableWork(work)
        DispatchQueue.main.asyncAfter(deadline: .now() + config.notifyDelay, execute: work)
    }

    private func publishDirtySnapshots() {
        if dirtyKinds.contains(.pods) {
            publishedPodsByKey = podsByKey
            pods = podsByKey.values.sorted { $0.key < $1.key }
        }
        if dirtyKinds.contains(.services) {
            publishedServicesByKey = servicesByKey
            services = servicesByKey.values.sorted { $0.key < $1.key }
        }
        dirtyKinds = []
        notifyWork = nil
    }

    private func flushPendingChanges() {
        guard !dirtyKinds.isEmpty else {
            notifyWork = nil
            return
        }
        publishDirtySnapshots()
        changed()
    }

    // MARK: - Queries & actions

    func visible(_ namespace: String) -> Bool { showSystem || !K8sNamespaces.isSystem(namespace) }

    func pod(_ key: String) -> K8sPod? { publishedPodsByKey[key] }
    func service(_ key: String) -> K8sService? { publishedServicesByKey[key] }

    /// Pods a service selects.
    func pods(for svc: K8sService) -> [K8sPod] {
        guard let sel = svc.spec?.selector, !sel.isEmpty else { return [] }
        return pods.filter { p in
            p.namespace == svc.namespace && sel.allSatisfy { p.metadata.labels?[$0.key] == $0.value }
        }
    }

    /// Run `body` against the cluster off the main thread; a failure is reported as `what`.
    func perform(_ what: String, _ body: @escaping @Sendable (K8sClient) throws -> Void) {
        guard let client else { return }
        let current = epoch
        BlockingIO.run(on: BlockingIO.docker) {
            var failure: String? = nil
            do { try body(client) } catch { failure = error.localizedDescription }
            return failure
        } completion: { [weak self] err in
            guard let self, self.epoch == current else { return }
            if let err { self.onError(what, err) }
            for kind in self.interest where self.states[kind]?.stream == nil {
                self.restartKind(kind, resetBackoff: true)
            }
        }
    }
}
