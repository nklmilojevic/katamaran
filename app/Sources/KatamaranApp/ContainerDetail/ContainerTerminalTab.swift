import AppKit

/// A shell in the container, in the user's terminal app: an embedded terminal
/// emulator would need a third-party package.
@MainActor
final class TerminalTabView: NSView, ContainerTabView {
    private let store: DockerStore
    private let empty = EmptyStateView()
    private let command = NSTextField(wrappingLabelWithString: "")
    private let copy = NSButton(title: "Copy Command", target: nil, action: nil)
    private var container: ContainerSummary?

    init(store: DockerStore) {
        self.store = store
        super.init(frame: .zero)
        addSubview(empty)
        pin(empty, to: self)
        command.font = .mono(11)
        command.isSelectable = true
        command.preferredMaxLayoutWidth = 360
        command.alignment = .center
        command.textColor = .secondaryLabelColor
        copy.bezelStyle = .push
        copy.target = self
        copy.action = #selector(copyCommand)
        let extra = NSStackView(views: [command, copy])
        extra.orientation = .vertical
        extra.spacing = 10
        extra.translatesAutoresizingMaskIntoConstraints = false
        addSubview(extra)
        NSLayoutConstraint.activate([
            extra.topAnchor.constraint(equalTo: empty.button.bottomAnchor, constant: 22),
            extra.centerXAnchor.constraint(equalTo: centerXAnchor),
            command.widthAnchor.constraint(lessThanOrEqualToConstant: 360),
        ])
        empty.onAction = { [weak self] in self?.open() }
    }

    required init?(coder: NSCoder) { fatalError() }

    func setActive(_ active: Bool) {}

    func show(_ c: ContainerSummary?, _ inspect: ContainerInspect?) {
        container = c
        guard let c else { return }
        if c.running {
            empty.show(symbol: "apple.terminal", title: "Shell in \(c.name)",
                       message: "Opens your terminal app with a shell inside the container (bash if it has one, else sh).",
                       action: "Open in Terminal")
        } else {
            empty.show(symbol: "apple.terminal", title: "Not Running", message: "Start the container to open a shell in it.")
        }
        command.stringValue = c.running ? ExecCommand.display(c.name) : ""
        command.isHidden = !c.running
        copy.isHidden = !c.running
    }

    private func open() {
        guard let c = container, let socket = store.socket else { return }
        do {
            try ExecCommand.open(container: c.name, socket: socket)
        } catch {
            let alert = NSAlert(error: error)
            if let w = window { alert.beginSheetModal(for: w) } else { alert.runModal() }
        }
    }

    @objc private func copyCommand() {
        NSPasteboard.general.clearContents()
        NSPasteboard.general.setString(command.stringValue, forType: .string)
    }
}

/// `docker exec -it` against this VM's Docker, in a `.command` file the
/// system opens with the user's terminal app.
enum ExecCommand {
    static let shell = "command -v bash >/dev/null 2>&1 && exec bash || exec sh"

    static func display(_ container: String) -> String {
        "docker exec -it \(shellQuote(container)) sh -c \(shellQuote(shell))"
    }

    /// The script for `container`, with the Docker CLI's path when one was found.
    static func script(container: String, socket: String, docker: String?) -> String {
        """
        #!/bin/sh
        clear
        export DOCKER_HOST=\(shellQuote("unix://" + socket))
        exec \(shellQuote(docker ?? "docker")) exec -it \(shellQuote(container)) sh -c \(shellQuote(shell))

        """
    }

    /// The Docker CLI: on the user's PATH as a login shell would have it, or in a usual place.
    static func dockerPath() -> String? {
        let home = NSHomeDirectory()
        var dirs = (ProcessInfo.processInfo.environment["PATH"] ?? "").split(separator: ":").map(String.init)
        dirs += ["/opt/homebrew/bin", "/usr/local/bin", "\(home)/.nix-profile/bin", "/run/current-system/sw/bin",
                 "/nix/var/nix/profiles/default/bin", "\(home)/.docker/bin",
                 "/Applications/Docker.app/Contents/Resources/bin"]
        return dirs.map { ($0 as NSString).appendingPathComponent("docker") }
            .first { FileManager.default.isExecutableFile(atPath: $0) }
    }

    static func safeCommandFileName(_ container: String) -> String {
        let mapped = container.utf8.map { b -> UInt8 in
            switch b {
            case 0, UInt8(ascii: "/"), UInt8(ascii: "\\"): return UInt8(ascii: "_")
            default: return b
            }
        }
        var stem = String(decoding: mapped, as: UTF8.self)
        while stem.hasPrefix(".") { stem.removeFirst() }
        if stem.isEmpty || stem == "." || stem == ".." { stem = "container" }
        return "\(stem).command"
    }

    static func open(container: String, socket: String) throws {
        let dir = FileManager.default.temporaryDirectory.appendingPathComponent("katamaran-exec", isDirectory: true)
        try FileManager.default.createDirectory(at: dir, withIntermediateDirectories: true)
        let file = dir.appendingPathComponent(safeCommandFileName(container))
        try script(container: container, socket: socket, docker: dockerPath()).write(to: file, atomically: true, encoding: .utf8)
        try FileManager.default.setAttributes([.posixPermissions: 0o700], ofItemAtPath: file.path)
        NSWorkspace.shared.open(file)
    }
}
