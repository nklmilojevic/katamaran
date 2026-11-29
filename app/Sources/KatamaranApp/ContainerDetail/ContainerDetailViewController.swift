import AppKit

enum ContainerTab: Int, CaseIterable {
    case info, stats, logs, terminal, files

    var title: String {
        switch self {
        case .info: "Info"
        case .stats: "Stats"
        case .logs: "Logs"
        case .terminal: "Terminal"
        case .files: "Files"
        }
    }
}

/// One tab of the detail pane.
@MainActor
protocol ContainerTabView: NSView {
    /// The container (and its inspect data, once fetched) to show; nil for none.
    func show(_ c: ContainerSummary?, _ inspect: ContainerInspect?)
    /// Streams run only while the tab is on screen.
    func setActive(_ active: Bool)
}

/// The selected container or project: a header with its actions, then the tab
/// the toolbar picked.
@MainActor
final class ContainerDetailViewController: NSViewController {
    private let store: DockerStore
    private let model: AppModel
    private let header = DetailHeader()
    private let empty = EmptyStateView()
    private let body = NSView()
    private var views: [ContainerTab: ContainerTabView] = [:]
    private let projectView = ProjectInfoView()
    private(set) var tab: ContainerTab
    private var key: String?
    private(set) var inspect: ContainerInspect?
    private(set) var inspecting: String?
    private var inspectSeq: UInt64 = 0
    private var lastConnectionEpoch: UInt64
    private var inspectFailed: (id: String, until: Date)?
    var inspectRetryCooldown: TimeInterval = 3
    private var active = false
    var onTabsChanged: () -> Void = {}
    var onInspectSettled: (() -> Void)?

    private static let tabKey = "containerTab"

    init(store: DockerStore, model: AppModel) {
        self.store = store
        self.model = model
        self.lastConnectionEpoch = store.connectionEpoch
        tab = ContainerTab(rawValue: UserDefaults.standard.integer(forKey: Self.tabKey)) ?? .info
        super.init(nibName: nil, bundle: nil)
        store.observe { [weak self] s in self?.storeChanged(s) }
        model.observe { [weak self] in self?.refresh() }
    }

    required init?(coder: NSCoder) { fatalError() }

    override func loadView() {
        let root = NSView()
        views = [
            .info: InfoTabView(model: model),
            .stats: StatsTabView(store: store),
            .logs: LogsTabView(store: store),
            .terminal: EmbeddedTerminalTabView(store: store),
            .files: FilesTabView(model: model),
        ]
        header.onAction = { [weak self] a in self?.act(a) }
        body.translatesAutoresizingMaskIntoConstraints = false
        let line = NSBox()
        line.boxType = .separator
        line.translatesAutoresizingMaskIntoConstraints = false
        for v in [header, line, body, empty] as [NSView] { root.addSubview(v) }
        for v in Array(views.values) as [NSView] + [projectView] {
            v.translatesAutoresizingMaskIntoConstraints = false
            v.isHidden = true
            body.addSubview(v)
            NSLayoutConstraint.activate([
                v.topAnchor.constraint(equalTo: body.topAnchor),
                v.leadingAnchor.constraint(equalTo: body.leadingAnchor),
                v.trailingAnchor.constraint(equalTo: body.trailingAnchor),
                v.bottomAnchor.constraint(equalTo: body.bottomAnchor),
            ])
        }
        projectView.onSelect = { [weak self] name in self?.selectInList?(name) }
        NSLayoutConstraint.activate([
            header.topAnchor.constraint(equalTo: root.safeAreaLayoutGuide.topAnchor),
            header.leadingAnchor.constraint(equalTo: root.leadingAnchor),
            header.trailingAnchor.constraint(equalTo: root.trailingAnchor),
            line.topAnchor.constraint(equalTo: header.bottomAnchor),
            line.leadingAnchor.constraint(equalTo: root.leadingAnchor),
            line.trailingAnchor.constraint(equalTo: root.trailingAnchor),
            line.heightAnchor.constraint(equalToConstant: 1),
            body.topAnchor.constraint(equalTo: line.bottomAnchor),
            body.leadingAnchor.constraint(equalTo: root.leadingAnchor),
            body.trailingAnchor.constraint(equalTo: root.trailingAnchor),
            body.bottomAnchor.constraint(equalTo: root.bottomAnchor),
            empty.topAnchor.constraint(equalTo: root.safeAreaLayoutGuide.topAnchor),
            empty.leadingAnchor.constraint(equalTo: root.leadingAnchor),
            empty.trailingAnchor.constraint(equalTo: root.trailingAnchor),
            empty.bottomAnchor.constraint(equalTo: root.bottomAnchor),
        ])
        empty.show(symbol: nil, title: "No Selection")
        view = root
        refresh()
    }

    var selectInList: ((String) -> Void)?

    /// What the list selected: "container:<id>", "project:<name>" or nil.
    func show(key k: String?) {
        if k != key {
            key = k
            inspect = nil
            inspecting = nil
            inspectFailed = nil
            inspectSeq &+= 1
        }
        refresh()
    }

    func select(_ t: ContainerTab) {
        guard t != tab else { return }
        views[tab]?.setActive(false)
        tab = t
        UserDefaults.standard.set(t.rawValue, forKey: Self.tabKey)
        refresh()
        onTabsChanged()
    }

    func setActive(_ a: Bool) {
        active = a
        if a {
            inspectFailed = nil
            refresh()
        } else {
            inspecting = nil
            inspectFailed = nil
            inspectSeq &+= 1
            if isViewLoaded {
                views.values.forEach { $0.setActive(false) }
            }
        }
    }

    private func syncConnectionEpoch() {
        let epoch = store.connectionEpoch
        guard epoch != lastConnectionEpoch else { return }
        lastConnectionEpoch = epoch
        inspect = nil
        inspecting = nil
        inspectFailed = nil
        inspectSeq &+= 1
    }

    private var container: ContainerSummary? {
        guard let key, key.hasPrefix("container:") else { return nil }
        return store.container(String(key.dropFirst("container:".count)))
    }

    private var project: ComposeProject? {
        guard let key, key.hasPrefix("project:") else { return nil }
        let name = String(key.dropFirst("project:".count))
        let members = store.containers.filter { $0.project == name }
        return members.isEmpty ? nil : ContainerList.sections(members).flatMap(\.items).compactMap {
            if case .project(let p) = $0 { p } else { nil }
        }.first
    }

    var enabledTabs: Set<Int> {
        guard container != nil else { return project != nil ? [ContainerTab.info.rawValue] : [] }
        return Set(ContainerTab.allCases.map(\.rawValue))
    }

    private func storeChanged(_ s: DockerStore) {
        syncConnectionEpoch()
        guard let c = container else { refresh(); return }
        if s.changedContainers.contains(c.Id) || (inspect != nil && inspect?.State.Status != c.State) {
            inspect = nil
            inspecting = nil
            inspectFailed = nil
            inspectSeq &+= 1
        }
        refresh()
    }

    private func refresh() {
        guard isViewLoaded else { return }
        syncConnectionEpoch()
        let c = container
        let p = c == nil ? project : nil
        empty.isHidden = c != nil || p != nil
        header.isHidden = !empty.isHidden
        body.isHidden = !empty.isHidden
        if let c {
            header.show(container: c)
            projectView.isHidden = true
            if inspect?.Id != c.Id { fetchInspect(c.Id) }
            for (t, v) in views {
                v.isHidden = t != tab
                if t == tab { v.show(c, inspect?.Id == c.Id ? inspect : nil) }
                v.setActive(active && t == tab)
            }
        } else {
            views.values.forEach { $0.isHidden = true; $0.setActive(false) }
            if let p {
                header.show(project: p)
                projectView.isHidden = false
                projectView.show(p)
            }
        }
    }

    private func fetchInspect(_ id: String) {
        guard inspecting != id, let client = store.client else { return }
        if let failed = inspectFailed, failed.id == id, failed.until > Date() { return }
        let epoch = store.connectionEpoch
        inspectSeq &+= 1
        let seq = inspectSeq
        inspecting = id
        BlockingIO.run(on: BlockingIO.docker) {
            try? client.inspect(id)
        } completion: { [weak self] result in
            guard let self else { return }
            defer { self.onInspectSettled?() }
            guard self.inspectSeq == seq else { return }
            self.inspecting = nil
            guard self.store.connectionEpoch == epoch else { return }
            if let result {
                self.inspectFailed = nil
                self.inspect = result
                self.refresh()
            } else {
                self.inspectFailed = (id, Date().addingTimeInterval(self.inspectRetryCooldown))
            }
        }
    }

    private func act(_ action: ContainerAction) {
        let targets: [ContainerSummary]
        let title: String
        if let c = container { targets = [c]; title = c.name }
        else if let p = project { targets = p.containers; title = p.name }
        else { return }
        if action == .remove {
            confirm(view.window, title: "Delete \(title)?",
                    message: targets.count > 1 ? "All \(targets.count) containers are stopped and deleted. Volumes stay."
                        : "The container and its files are deleted. Volumes stay.",
                    button: "Delete") { [store] in store.act(.remove, on: targets) }
        } else {
            let filtered = switch action {
            case .start: targets.filter { !$0.running }
            case .stop, .restart: targets.filter(\.running)
            case .remove: targets
            }
            store.act(action, on: filtered.isEmpty ? targets : filtered)
        }
    }
}

/// Icon, name and state of the selection, with its buttons.
@MainActor
final class DetailHeader: NSView {
    private let tile = IconTile(size: 36)
    private let name = label(font: .systemFont(ofSize: 15, weight: .semibold), color: .labelColor)
    private let state = label(font: .systemFont(ofSize: NSFont.smallSystemFontSize), color: .secondaryLabelColor)
    private let start = NSButton()
    private let stop = NSButton()
    private let restart = NSButton()
    private let delete = NSButton()
    var onAction: (ContainerAction) -> Void = { _ in }

    init() {
        super.init(frame: .zero)
        translatesAutoresizingMaskIntoConstraints = false
        for (b, symbol, tip, sel) in [
            (start, "play.fill", "Start", #selector(doStart)), (stop, "stop.fill", "Stop", #selector(doStop)),
            (restart, "arrow.clockwise", "Restart", #selector(doRestart)), (delete, "trash", "Delete", #selector(doDelete)),
        ] {
            b.image = NSImage(systemSymbolName: symbol, accessibilityDescription: tip)
            b.bezelStyle = .push
            b.controlSize = .regular
            b.toolTip = tip
            b.target = self
            b.action = sel
        }
        name.isSelectable = true
        let text = NSStackView(views: [name, state])
        text.orientation = .vertical
        text.alignment = .leading
        text.spacing = 2
        let buttons = NSStackView(views: [start, stop, restart, delete])
        buttons.spacing = 6
        for v in [tile, text, buttons] as [NSView] {
            v.translatesAutoresizingMaskIntoConstraints = false
            addSubview(v)
        }
        name.setContentCompressionResistancePriority(.defaultLow, for: .horizontal)
        state.setContentCompressionResistancePriority(.defaultLow, for: .horizontal)
        NSLayoutConstraint.activate([
            heightAnchor.constraint(equalToConstant: 64),
            tile.leadingAnchor.constraint(equalTo: leadingAnchor, constant: 20),
            tile.centerYAnchor.constraint(equalTo: centerYAnchor),
            text.leadingAnchor.constraint(equalTo: tile.trailingAnchor, constant: 12),
            text.centerYAnchor.constraint(equalTo: centerYAnchor),
            text.trailingAnchor.constraint(lessThanOrEqualTo: buttons.leadingAnchor, constant: -12),
            buttons.trailingAnchor.constraint(equalTo: trailingAnchor, constant: -20),
            buttons.centerYAnchor.constraint(equalTo: centerYAnchor),
        ])
    }

    required init?(coder: NSCoder) { fatalError() }

    func show(container c: ContainerSummary) {
        tile.symbol = ImageIcon.symbol(for: c.Image)
        tile.tint = ImageIcon.tint(for: c.Image)
        tile.dimmed = !c.running
        tile.dot = c.health.color
        name.stringValue = c.name
        state.stringValue = [c.Status, c.shortID].joined(separator: " · ")
        start.isHidden = c.running
        stop.isHidden = !c.running
        restart.isHidden = !c.running
    }

    func show(project p: ComposeProject) {
        tile.symbol = "square.stack.3d.up.fill"
        tile.tint = .systemIndigo
        tile.dimmed = !p.anyRunning
        tile.dot = nil
        name.stringValue = p.name
        state.stringValue = "Compose project · \(p.runningCount) of \(p.containers.count) running"
        start.isHidden = p.runningCount == p.containers.count
        stop.isHidden = !p.anyRunning
        restart.isHidden = !p.anyRunning
    }

    @objc private func doStart() { onAction(.start) }
    @objc private func doStop() { onAction(.stop) }
    @objc private func doRestart() { onAction(.restart) }
    @objc private func doDelete() { onAction(.remove) }
}

/// Any view as a group row, with the row's insets.
@MainActor
final class PaddedRow: NSView {
    init(_ content: NSView) {
        super.init(frame: .zero)
        translatesAutoresizingMaskIntoConstraints = false
        content.translatesAutoresizingMaskIntoConstraints = false
        addSubview(content)
        content.setContentCompressionResistancePriority(.defaultLow, for: .horizontal)
        NSLayoutConstraint.activate([
            content.leadingAnchor.constraint(equalTo: leadingAnchor, constant: FormLayout.rowInset),
            content.trailingAnchor.constraint(lessThanOrEqualTo: trailingAnchor, constant: -FormLayout.rowInset),
            content.topAnchor.constraint(equalTo: topAnchor, constant: 8),
            content.bottomAnchor.constraint(equalTo: bottomAnchor, constant: -8),
        ])
    }

    required init?(coder: NSCoder) { fatalError() }
}

@MainActor
func pin(_ v: NSView, to parent: NSView, top: NSLayoutYAxisAnchor? = nil) {
    v.translatesAutoresizingMaskIntoConstraints = false
    NSLayoutConstraint.activate([
        v.topAnchor.constraint(equalTo: top ?? parent.topAnchor),
        v.leadingAnchor.constraint(equalTo: parent.leadingAnchor),
        v.trailingAnchor.constraint(equalTo: parent.trailingAnchor),
        v.bottomAnchor.constraint(equalTo: parent.bottomAnchor),
    ])
}
