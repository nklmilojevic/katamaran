import AppKit

@MainActor
final class StatsTabView: NSView, ContainerTabView {
    private let store: DockerStore
    private let cpu = MetricCard("CPU", symbol: "cpu", color: .systemBlue)
    private let mem = MetricCard("Memory", symbol: "memorychip", color: .systemPurple)
    private let net = MetricCard("Network", symbol: "network", color: .systemGreen)
    private let disk = MetricCard("Disk", symbol: "internaldrive", color: .systemOrange)
    private let empty = EmptyStateView()
    private let grid = NSGridView()
    private var stream: DockerStream?
    private var streamID: String?
    private var lines = LineSplitter()
    private var prev: StatsSample?
    private var history: (cpu: [Double], mem: [Double], net: [Double], disk: [Double]) = ([], [], [], [])
    private var container: ContainerSummary?
    private var active = false

    init(store: DockerStore) {
        self.store = store
        super.init(frame: .zero)
        let row1 = NSStackView(views: [cpu, mem])
        let row2 = NSStackView(views: [net, disk])
        let stack = NSStackView(views: [row1, row2])
        for r in [row1, row2] {
            r.distribution = .fillEqually
            r.spacing = 14
        }
        stack.orientation = .vertical
        stack.spacing = 14
        stack.translatesAutoresizingMaskIntoConstraints = false
        addSubview(stack)
        addSubview(empty)
        pin(empty, to: self)
        NSLayoutConstraint.activate([
            stack.topAnchor.constraint(equalTo: topAnchor, constant: 20),
            stack.leadingAnchor.constraint(equalTo: leadingAnchor, constant: 20),
            stack.trailingAnchor.constraint(equalTo: trailingAnchor, constant: -20),
            row1.widthAnchor.constraint(equalTo: stack.widthAnchor),
            row2.widthAnchor.constraint(equalTo: stack.widthAnchor),
        ])
        for card in [cpu, mem, net, disk] {
            card.valueLabel.stringValue = "-"
            card.spark.capacity = 90
        }
        empty.show(symbol: "chart.xyaxis.line", title: "Not Running", message: "Start the container to see its usage.")
    }

    required init?(coder: NSCoder) { fatalError() }

    private func resetStats() {
        history = ([], [], [], [])
        prev = nil
        for card in [cpu, mem, net, disk] {
            card.valueLabel.stringValue = "-"
            card.detailLabel.stringValue = " "
            card.spark.values = []
        }
    }

    func show(_ c: ContainerSummary?, _ inspect: ContainerInspect?) {
        container = c
        empty.isHidden = c?.running ?? false
        if let c, c.Id == lastID, !c.running {
            wasStopped = true
        }
        inspectStartedAt = (inspect?.Id == c?.Id) ? inspect?.State.StartedAt : nil
        if let started = inspectStartedAt, c?.Id == lastID {
            if let old = lastStartedAt, old != started {
                resetStats()
            }
            lastStartedAt = started
        }
        update()
    }

    func setActive(_ a: Bool) {
        active = a
        update()
    }

    private func update() {
        let want = active && (container?.running ?? false) ? container?.Id : nil
        guard want != streamID else { return }
        stream?.cancel()
        stream = nil
        streamID = want
        prev = nil
        if let want, want != lastID || wasStopped {
            resetStats()
            wasStopped = false
            if want != lastID {
                lastStartedAt = inspectStartedAt
            } else if let inspectStartedAt {
                lastStartedAt = inspectStartedAt
            }
        }
        guard let id = want, let socket = store.socket else { return }
        let encodedID: String
        do {
            encodedID = try PathEncoding.segment(id)
        } catch {
            return
        }
        lastID = id
        if let inspectStartedAt {
            lastStartedAt = inspectStartedAt
        }
        lines = LineSplitter()
        let s = DockerStream(socketPath: socket, path: "/containers/\(encodedID)/stats?stream=true")
        s.onData = { [weak self] d in self?.received(d) }
        s.onEnd = { [weak self, weak s] _ in
            guard let self, self.stream === s else { return }
            self.stream = nil
            self.streamID = nil
            self.prev = nil
        }
        stream = s
        s.start()
    }

    private var lastID: String?
    private var wasStopped = false
    private var lastStartedAt: String?
    private var inspectStartedAt: String?

    var hasPrevSample: Bool { prev != nil }
    var historyCounts: (cpu: Int, mem: Int, net: Int, disk: Int) {
        (history.cpu.count, history.mem.count, history.net.count, history.disk.count)
    }
    var netSummaryText: String { net.valueLabel.stringValue }

    func received(_ data: Data) {
        for line in lines.feed(data) {
            guard let (cur, pre) = try? StatsSample.parse(line) else { continue }
            let cpuPct = pre.map { cur.cpuPercent(since: $0) } ?? 0
            let r = prev.map { cur.rates(since: $0) } ?? (rx: 0, tx: 0, read: 0, write: 0)
            prev = cur
            func push(_ a: inout [Double], _ v: Double) { a.append(v); if a.count > 90 { a.removeFirst(a.count - 90) } }
            push(&history.cpu, cpuPct)
            push(&history.mem, Double(cur.memoryUsed))
            push(&history.net, r.rx + r.tx)
            push(&history.disk, r.read + r.write)

            cpu.valueLabel.stringValue = String(format: "%.1f%%", cpuPct)
            cpu.detailLabel.stringValue = "\(cur.onlineCPUs) CPUs · \(cur.pids) processes"
            cpu.spark.maxValue = 100
            cpu.spark.values = history.cpu
            mem.valueLabel.stringValue = bytes(Int64(clamping: cur.memoryUsed))
            mem.detailLabel.stringValue = cur.memoryLimit > 0 ? "of \(bytes(Int64(clamping: cur.memoryLimit)))" : " "
            mem.spark.maxValue = (history.mem.max() ?? 0) * 1.25
            mem.spark.values = history.mem
            net.valueLabel.stringValue = "↓ \(rate(r.rx))   ↑ \(rate(r.tx))"
            net.detailLabel.stringValue = "\(bytes(Int64(clamping: cur.netRx))) in · \(bytes(Int64(clamping: cur.netTx))) out"
            net.spark.maxValue = 1024
            net.spark.values = history.net
            disk.valueLabel.stringValue = "↓ \(rate(r.read))   ↑ \(rate(r.write))"
            disk.detailLabel.stringValue = "\(bytes(Int64(clamping: cur.blockRead))) read · \(bytes(Int64(clamping: cur.blockWrite))) written"
            disk.spark.maxValue = 1024
            disk.spark.values = history.disk
        }
    }
}
