import AppKit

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
