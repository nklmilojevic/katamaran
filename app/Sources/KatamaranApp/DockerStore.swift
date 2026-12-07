import AppKit

@MainActor
final class DockerStore {
    static let shared = DockerStore(active: false)

    private(set) var socket: String?
    private(set) var connectionEpoch: UInt64 = 0
    private(set) var active: Bool
    private var kindSeq: [DockerKind: UInt64] = [:]
    private(set) var containers: [ContainerSummary] = []
    private(set) var volumes: [VolumeInfo] = []
    private(set) var images: [ImageInfo] = []
    private(set) var networks: [NetworkInfo] = []
    private(set) var loaded: Set<DockerKind> = []
    private(set) var loadError: String?
    private(set) var loading: Set<DockerKind> = []

    var interest: Set<DockerKind> = [.containers] {
        didSet {
            let fresh = interest.subtracting(oldValue).subtracting(loading)
            if active, !fresh.isEmpty { refresh(fresh) }
        }
    }

    init(active: Bool = true) {
        self.active = active
    }

    var onError: (String, String) -> Void = { _, _ in }

    private var observers: [(DockerStore) -> Void] = []
    private var events: DockerStream?
    private var eventLines = LineSplitter()
    private var pending: Set<DockerKind> = []
    private var flush: DispatchWorkItem?
    private var touched: Set<String> = []
    private var retry: DispatchWorkItem?

    var client: DockerClient? { socket.map(DockerClient.init) }

    func observe(_ f: @escaping (DockerStore) -> Void) { observers.append(f) }
    var onEvent: (DockerEvent) -> Void = { _ in }
    var onRefreshSettled: (() -> Void)?
    private func changed() { observers.forEach { $0(self) } }

    private(set) var changedContainers: Set<String> = []

    func follow(_ status: DaemonStatus?) {
        let ready = status?.docker.state == "ready" && status?.state == "running"
        let sock = ready ? status?.docker.socket : nil
        guard sock != socket else { return }
        disconnect()
        socket = sock
        containers = []; volumes = []; images = []; networks = []
        loaded = []
        loadError = nil
        if sock != nil, active {
            connectEvents()
            refresh(interest)
        }
        changed()
    }

    func setActive(_ newActive: Bool) {
        guard newActive != active else { return }
        active = newActive
        if newActive {
            if socket != nil {
                connectEvents()
                refresh(interest)
            }
        } else {
            disconnect()
            loaded = []
        }
    }

    private func disconnect() {
        connectionEpoch &+= 1
        events?.cancel()
        events = nil
        retry?.cancel()
        retry = nil
        flush?.cancel()
        flush = nil
        pending = []
        touched = []
        loading = []
        busy = [:]
    }

    private func connectEvents() {
        guard active, let socket else { return }
        let filters = (try? PathEncoding.queryValue(#"{"type":["container","image","volume","network"]}"#)) ?? ""
        let s = DockerStream(socketPath: socket, path: "/events?filters=\(filters)")
        eventLines = LineSplitter()
        s.onData = { [weak self] data in self?.received(data) }
        s.onEnd = { [weak self, weak s] _ in
            guard let self, let s, self.events === s else { return }
            let w = DispatchWorkItem { [weak self] in
                guard let self, self.events === s, self.active, self.socket != nil else { return }
                self.connectEvents()
                self.refresh(self.interest)
            }
            self.retry = w
            DispatchQueue.main.asyncAfter(deadline: .now() + 2, execute: w)
        }
        events = s
        s.start()
    }

    private func received(_ data: Data) {
        for line in eventLines.feed(data) {
            guard let e = try? JSONDecoder().decode(DockerEvent.self, from: line), e.isRelevant else { continue }
            onEvent(e)
            switch e.Type {
            case "container":
                pending.formUnion([.containers, .volumes, .images, .networks])
                if let id = e.Actor?.ID { touched.insert(id) }
            case "image": pending.insert(.images)
            case "volume": pending.insert(.volumes)
            case "network": pending.formUnion([.networks, .containers])
            default: break
            }
        }
        scheduleFlush()
    }

    private func scheduleFlush() {
        guard flush == nil, !pending.isEmpty else { return }
        let w = DispatchWorkItem { [weak self] in
            guard let self else { return }
            self.flush = nil
            let kinds = self.pending
            self.pending = []
            guard self.active else { return }
            let wanted = kinds.intersection(self.interest)
            self.loaded.subtract(kinds.subtracting(self.interest))
            self.refresh(wanted)
        }
        flush = w
        DispatchQueue.main.asyncAfter(deadline: .now() + 0.25, execute: w)
    }

    func refresh(_ kinds: Set<DockerKind> = Set(DockerKind.allCases)) {
        guard let client, !kinds.isEmpty else { return }
        let ids = touched
        touched = []
        loading.formUnion(kinds)
        let sock = socket
        let epoch = connectionEpoch
        var seqs: [DockerKind: UInt64] = [:]
        for k in kinds {
            let next = (kindSeq[k] ?? 0) &+ 1
            kindSeq[k] = next
            seqs[k] = next
        }
        BlockingIO.run(on: BlockingIO.docker) {
            var c: [ContainerSummary]? = nil, v: [VolumeInfo]? = nil, i: [ImageInfo]? = nil, n: [NetworkInfo]? = nil
            var problem: String? = nil
            do {
                if kinds.contains(.containers) { c = try client.containers() }
                if kinds.contains(.images) { i = try client.images() }
                if kinds.contains(.networks) { n = try client.networks() }
                if kinds.contains(.volumes) { v = try client.volumes() }
            } catch {
                problem = error.localizedDescription
            }
            return (c, v, i, n, problem)
        } completion: { [weak self] cs, vs, ims, ns, err in
            guard let self else { return }
            defer { self.onRefreshSettled?() }
            guard self.connectionEpoch == epoch, self.socket == sock else { return }
            let activeKinds = Set(kinds.filter { seqs[$0] == self.kindSeq[$0] })
            guard !activeKinds.isEmpty else { return }
            self.loading.subtract(activeKinds)
            var dirty = !ids.isEmpty
            if let err {
                if self.loadError != err { dirty = true }
                self.loadError = err
            } else if activeKinds == kinds {
                if self.loadError != nil { dirty = true }
                self.loadError = nil
            }
            if activeKinds.contains(.containers), let cs {
                dirty = dirty || cs != self.containers || !self.loaded.contains(.containers)
                self.containers = cs
                self.loaded.insert(.containers)
            }
            if activeKinds.contains(.volumes), let vs {
                dirty = dirty || vs != self.volumes || !self.loaded.contains(.volumes)
                self.volumes = vs
                self.loaded.insert(.volumes)
            }
            if activeKinds.contains(.images), let ims {
                dirty = dirty || ims != self.images || !self.loaded.contains(.images)
                self.images = ims
                self.loaded.insert(.images)
            }
            if activeKinds.contains(.networks), let ns {
                dirty = dirty || ns != self.networks || !self.loaded.contains(.networks)
                self.networks = ns
                self.loaded.insert(.networks)
            }
            self.changedContainers = ids
            if dirty { self.changed() }
            self.changedContainers = []
        }
    }

    func container(_ id: String) -> ContainerSummary? { containers.first { $0.Id == id } }

    func volumeInUse(_ v: VolumeInfo) -> Bool {
        if let r = v.refCount, r > 0 { return true }
        return containers.contains { $0.volumeNames.contains(v.Name) }
    }

    func imageInUse(_ i: ImageInfo) -> Bool {
        containers.contains { $0.ImageID == i.Id }
    }

    func containers(usingImage i: ImageInfo) -> [ContainerSummary] { containers.filter { $0.ImageID == i.Id } }
    func containers(usingVolume v: VolumeInfo) -> [ContainerSummary] { containers.filter { $0.volumeNames.contains(v.Name) } }

    func containers(onNetwork n: NetworkInfo) -> [ContainerSummary] {
        containers.filter { c in
            (c.NetworkSettings?.Networks ?? [:]).contains { $0.key == n.Name || $0.value.NetworkID == n.Id }
        }
    }

    func networkInUse(_ n: NetworkInfo) -> Bool { n.builtIn || !containers(onNetwork: n).isEmpty }

    func perform(_ what: String, _ body: @escaping @Sendable (DockerClient) throws -> Void) {
        guard let client else { return }
        let sock = socket
        let epoch = connectionEpoch
        BlockingIO.run(on: BlockingIO.docker) {
            var failure: String? = nil
            do { try body(client) } catch { failure = error.localizedDescription }
            return failure
        } completion: { [weak self] err in
            guard let self, self.connectionEpoch == epoch, self.socket == sock else { return }
            if let err { self.onError(what, err) }
            self.refresh(self.interest)
        }
    }

    private(set) var busy: [String: ContainerAction] = [:]

    private func finished(_ id: String, epoch: UInt64, socket sock: String?) {
        guard connectionEpoch == epoch, socket == sock else { return }
        busy[id] = nil
        changed()
    }

    func act(_ action: ContainerAction, on containers: [ContainerSummary]) {
        let ids = containers.map(\.Id)
        let sock = socket
        let epoch = connectionEpoch
        for id in ids { busy[id] = action }
        changed()
        let verb = switch action {
        case .start: "start"
        case .stop: "stop"
        case .restart: "restart"
        case .remove: "delete"
        }
        let what = containers.count == 1 ? "Couldn’t \(verb) \(containers[0].name)" : "Couldn’t \(verb) all containers"
        perform(what) { client in
            var errors: [String] = []
            for id in ids {
                do { try client.act(id, action) } catch { errors.append(error.localizedDescription) }
                DispatchQueue.main.async {
                    MainActor.assumeIsolated { self.finished(id, epoch: epoch, socket: sock) }
                }
            }
            if !errors.isEmpty { throw SocketError.protocolError(errors.joined(separator: "\n")) }
        }
    }
}
