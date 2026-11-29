import AppKit

@MainActor
final class InfoTabView: NSView, ContainerTabView {
    private let model: AppModel
    private let content = ScrollingStack()
    private var shown: (ContainerSummary, ContainerInspect?, [Port], [PortError])?

    init(model: AppModel) {
        self.model = model
        super.init(frame: .zero)
        addSubview(content.scroll)
        pin(content.scroll, to: self)
    }

    required init?(coder: NSCoder) { fatalError() }

    func setActive(_ active: Bool) {}

    func show(_ c: ContainerSummary?, _ inspect: ContainerInspect?) {
        guard let c else { return }
        let ports = model.status?.ports ?? []
        let portErrors = model.status?.port_errors ?? []
        if let s = shown, s.0 == c, s.1 == inspect, s.2 == ports, s.3 == portErrors { return }
        shown = (c, inspect, ports, portErrors)
        var groups: [NSView] = []

        var general: [NSView] = [
            InfoRow("Image", c.Image),
            InfoRow("Status", inspect.map { stateText($0, c) } ?? c.Status),
            InfoRow("ID", c.Id, mono: true),
        ]
        if let created = c.createdDate { general.append(InfoRow("Created", "\(absolute(created)) (\(relative(created)))")) }
        if let cmd = inspect?.commandLine ?? c.Command, !cmd.isEmpty { general.append(InfoRow("Command", cmd, mono: true)) }
        if let r = inspect?.HostConfig?.RestartPolicy?.Name, !r.isEmpty, r != "no" { general.append(InfoRow("Restart", r)) }
        if let p = c.project {
            general.append(InfoRow("Compose", "\(p) · \(c.service ?? "")"))
        }
        groups.append(FormGroup(header: "General", rows: general))

        let bindings = inspect?.portBindings ?? (c.Ports ?? []).compactMap { p in
            p.PublicPort.map { PortBinding(host: $0, container: p.PrivatePort, proto: p.type) }
        }
        var network: [NSView] = []
        if !bindings.isEmpty {
            let links = Self.uniqueHostBindings(bindings).map { b -> NSView in
                let host = model.status?.portHost(proto: b.proto, port: b.host) ?? "localhost"
                let arrow = label("→ \(b.container)/\(b.proto)", font: .systemFont(ofSize: NSFont.systemFontSize), color: .secondaryLabelColor)
                if let err = model.status?.portError(proto: b.proto, port: b.host) {
                    let addr = label("\(host):\(b.host)", font: .systemFont(ofSize: NSFont.systemFontSize), color: .secondaryLabelColor)
                    let warn = symbolView("exclamationmark.triangle.fill", color: .systemOrange, size: 13)
                    let note = label("Not forwarded", font: .systemFont(ofSize: NSFont.smallSystemFontSize), color: .systemOrange)
                    let row = NSStackView(views: [addr, arrow, warn, note])
                    row.spacing = 6
                    row.toolTip = "Port \(b.host)/\(b.proto) could not be forwarded on macOS: \(err)"
                    return row
                }
                let link = linkButton("\(host):\(b.host)", target: self, action: #selector(openPort(_:)), tag: Int(b.host))
                link.isEnabled = b.proto == "tcp"
                let row = NSStackView(views: [link, arrow])
                row.spacing = 6
                return row
            }
            let stack = NSStackView(views: links)
            stack.orientation = .vertical
            stack.alignment = .leading
            stack.spacing = 4
            network.append(InfoRow("Ports", view: stack))
        }
        for (name, ep) in (inspect?.NetworkSettings?.Networks ?? c.NetworkSettings?.Networks ?? [:]).sorted(by: { $0.key < $1.key }) {
            let ip = ep.IPAddress.flatMap { $0.isEmpty ? nil : $0 }
            network.append(InfoRow(name, ip ?? "No address", mono: ip != nil))
        }
        if !network.isEmpty { groups.append(FormGroup(header: "Network", rows: network)) }

        let mounts = inspect?.Mounts ?? c.Mounts ?? []
        if !mounts.isEmpty {
            groups.append(FormGroup(header: "Mounts", rows: mounts.map { m in
                let source = m.type == "volume" ? (m.Name ?? m.Source ?? "") : (m.Source ?? "")
                let text = source + (m.RW == false ? " (read-only)" : "")
                if m.type == "volume", let name = m.Name, let dir = volumeDirectory(name) {
                    let link = linkButton(name, target: self, action: #selector(openPath(_:)))
                    link.identifier = .init(dir.path)
                    link.toolTip = "Show in Finder"
                    return InfoRow(m.Destination ?? "", view: link)
                }
                return InfoRow(m.Destination ?? "", text, mono: true)
            }))
        }

        if let env = inspect?.environment, !env.isEmpty {
            groups.append(FormGroup(header: "Environment", rows: env.map { InfoRow($0.0, $0.1, mono: true) }))
        }

        let labels = (inspect?.Config.Labels ?? c.Labels ?? [:]).sorted { $0.key < $1.key }
        if !labels.isEmpty {
            let rows = labels.map { kv -> NSView in
                let text = NSTextField(wrappingLabelWithString: "\(kv.key)\n\(kv.value)")
                text.isSelectable = true
                text.font = .monospacedSystemFont(ofSize: NSFont.smallSystemFontSize, weight: .regular)
                let attr = NSMutableAttributedString(string: kv.key + "\n", attributes: [
                    .font: NSFont.systemFont(ofSize: NSFont.smallSystemFontSize, weight: .medium),
                    .foregroundColor: NSColor.secondaryLabelColor,
                ])
                attr.append(NSAttributedString(string: kv.value.isEmpty ? "-" : kv.value, attributes: [
                    .font: NSFont.monospacedSystemFont(ofSize: NSFont.smallSystemFontSize, weight: .regular),
                    .foregroundColor: NSColor.labelColor,
                ]))
                text.attributedStringValue = attr
                return PaddedRow(text)
            }
            groups.append(FormGroup(header: "Labels", rows: rows))
        }
        content.set(groups)
    }

    static func uniqueHostBindings(_ bindings: [PortBinding]) -> [PortBinding] {
        var seen = Set<Port>()
        return bindings.filter { seen.insert(Port(proto: $0.proto.lowercased(), port: $0.host)).inserted }
    }

    private func stateText(_ i: ContainerInspect, _ c: ContainerSummary) -> String {
        var s = c.Status
        if !c.running, let code = i.State.ExitCode { s += code == 0 ? "" : " · exit code \(code)" }
        if let h = i.State.Health?.Status, !h.isEmpty, h != "none" { s += " · \(h)" }
        return s
    }

    private func volumeDirectory(_ name: String) -> URL? {
        SafePaths.mountedDockerSubdirectory(mount: model.status?.mount, category: "volumes", name: name)
    }

    @objc private func openPort(_ sender: NSButton) {
        openForwardedPort(UInt16(sender.tag), status: model.status)
    }

    @objc private func openPath(_ sender: NSButton) {
        guard let path = sender.identifier?.rawValue,
              !path.isEmpty, !path.utf8.contains(0) else { return }
        SafeOpen.revealInFinder(URL(fileURLWithPath: path))
    }
}

/// A Compose project: its services, where it lives.
@MainActor
final class ProjectInfoView: NSView {
    private let content = ScrollingStack()
    private var shown: ComposeProject?
    var onSelect: (String) -> Void = { _ in }

    init() {
        super.init(frame: .zero)
        addSubview(content.scroll)
        pin(content.scroll, to: self)
    }

    required init?(coder: NSCoder) { fatalError() }

    func show(_ p: ComposeProject) {
        guard p != shown else { return }
        shown = p
        let services = p.containers.map { c -> NSView in
            let tile = IconTile(size: 22)
            tile.symbol = ImageIcon.symbol(for: c.Image)
            tile.tint = ImageIcon.tint(for: c.Image)
            tile.dimmed = !c.running
            tile.dot = c.health.color
            let link = linkButton(c.name, target: self, action: #selector(select(_:)))
            link.identifier = .init(c.name)
            let status = label(c.Status, font: .systemFont(ofSize: NSFont.systemFontSize), color: .secondaryLabelColor)
            let row = NSStackView(views: [tile, link, status])
            row.spacing = 8
            return InfoRow(c.service ?? c.name, view: row)
        }
        var groups: [NSView] = [FormGroup(header: "Services", rows: services)]
        var place: [NSView] = []
        if let dir = p.workingDir {
            let display = (dir as NSString).abbreviatingWithTildeInPath
            if let url = SafePaths.validatedWorkingDirectory(dir) {
                let link = linkButton(display, target: self, action: #selector(openDir(_:)))
                link.identifier = .init(url.path)
                link.toolTip = "Show in Finder"
                place.append(InfoRow("Directory", view: link))
            } else {
                place.append(InfoRow("Directory", display, mono: true))
            }
        }
        if let files = p.configFiles {
            place.append(InfoRow("Compose file", files.split(separator: ",").map {
                (String($0) as NSString).abbreviatingWithTildeInPath
            }.joined(separator: "\n"), mono: true))
        }
        if !place.isEmpty { groups.append(FormGroup(header: "Project", rows: place)) }
        content.set(groups)
    }

    @objc private func select(_ sender: NSButton) { sender.identifier.map { onSelect($0.rawValue) } }

    @objc private func openDir(_ sender: NSButton) {
        guard let path = sender.identifier?.rawValue,
              let url = SafePaths.validatedWorkingDirectory(path) else { return }
        SafeOpen.revealInFinder(url)
    }
}
