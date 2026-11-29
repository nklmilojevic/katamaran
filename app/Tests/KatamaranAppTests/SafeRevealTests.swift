import AppKit
import Testing
@testable import KatamaranApp

@Test func safePathsValidatesSingleComponents() {
    #expect(SafePaths.isValidSingleComponent("pgdata"))
    #expect(SafePaths.isValidSingleComponent("my.vol_1-a"))
    #expect(SafePaths.isValidSingleComponent("evil.app"))
    #expect(SafePaths.isValidSingleComponent("payload.command"))

    // Empty, dot, dot-dot, slashes, NUL, and grapheme-cluster bypasses.
    for bad in ["", ".", "..", "a/b", "/abs", "../.ssh", "a\0b", "/\u{0301}", "\0\u{0301}", "a/\u{0301}b"] {
        #expect(!SafePaths.isValidSingleComponent(bad), "expected rejection for \(bad.debugDescription)")
    }
}

@Test func safePathsBuildsMountedDockerSubdirectoryOnlyForValidInputs() {
    let mounted = MountInfo(enabled: true, path: "/Users/me/Katamaran", mounted: true, error: nil)
    let unmounted = MountInfo(enabled: true, path: "/Users/me/Katamaran", mounted: false, error: nil)
    let relMount = MountInfo(enabled: true, path: "relative/Katamaran", mounted: true, error: nil)
    let nulMount = MountInfo(enabled: true, path: "/Users/me\0/Katamaran", mounted: true, error: nil)

    let okVol = SafePaths.mountedDockerSubdirectory(mount: mounted, category: "volumes", name: "pgdata")
    #expect(okVol?.path == "/Users/me/Katamaran/docker/volumes/pgdata")

    // ".app" is a valid component name — safety comes from revealing in Finder, never LSOpen.
    let okApp = SafePaths.mountedDockerSubdirectory(mount: mounted, category: "containers", name: "evil.app")
    #expect(okApp?.path == "/Users/me/Katamaran/docker/containers/evil.app")

    #expect(SafePaths.mountedDockerSubdirectory(mount: nil, category: "volumes", name: "pgdata") == nil)
    #expect(SafePaths.mountedDockerSubdirectory(mount: unmounted, category: "volumes", name: "pgdata") == nil)
    #expect(SafePaths.mountedDockerSubdirectory(mount: relMount, category: "volumes", name: "pgdata") == nil)
    #expect(SafePaths.mountedDockerSubdirectory(mount: nulMount, category: "volumes", name: "pgdata") == nil)
    #expect(SafePaths.mountedDockerSubdirectory(mount: mounted, category: "../etc", name: "pgdata") == nil)

    for bad in ["", ".", "..", "a/b", "../.ssh", "a\0b", "/\u{0301}"] {
        #expect(SafePaths.mountedDockerSubdirectory(mount: mounted, category: "volumes", name: bad) == nil)
    }
}

@Test func safePathsValidatesWorkingDirectory() {
    #expect(SafePaths.validatedWorkingDirectory("/Users/me/project")?.path == "/Users/me/project")
    #expect(SafePaths.validatedWorkingDirectory("/tmp/my.app")?.path == "/tmp/my.app")

    for bad in ["", "relative/dir", "/Users/me/../.ssh", "/Users/me\0/dir", "/\u{0301}Users/me"] {
        #expect(SafePaths.validatedWorkingDirectory(bad) == nil, "expected rejection for \(bad.debugDescription)")
    }
}

@Test func safeOpenClassifiesRevealURLsAndBlocksDangerousSchemes() throws {
    let volURL = URL(fileURLWithPath: "/Users/me/Katamaran/docker/volumes/pgdata", isDirectory: true)
    #expect(SafeOpen.classifyReveal(volURL) == .revealFileInFinder(volURL))

    let appURL = URL(fileURLWithPath: "/Users/me/evil.app", isDirectory: true)
    #expect(SafeOpen.classifyReveal(appURL) == .revealFileInFinder(appURL))

    let cmdURL = URL(fileURLWithPath: "/Users/me/payload.command")
    #expect(SafeOpen.classifyReveal(cmdURL) == .revealFileInFinder(cmdURL))

    #expect(SafeOpen.classifyReveal(URL(fileURLWithPath: "/Users/me/../.ssh")) == nil)
    #expect(SafeOpen.classifyReveal(URL(fileURLWithPath: "/tmp\0x")) == nil)
    if let nulURL = URL(string: "file:///tmp%00x") {
        #expect(SafeOpen.classifyReveal(nulURL) == nil)
    }

    let httpURL = try #require(URL(string: "http://localhost:8080"))
    #expect(SafeOpen.classifyReveal(httpURL) == .openWebURL(httpURL))
    let httpsURL = try #require(URL(string: "HTTPS://127.0.0.1:3000/foo"))
    #expect(SafeOpen.classifyReveal(httpsURL) == .openWebURL(httpsURL))

    for bad in [
        "javascript:alert(1)",
        "ssh://attacker@host",
        "smb://server/share",
        "data:text/html,<script>alert(1)</script>",
        "tel:123",
        "http:///nohost",
        "https://",
        "file://host/share",
    ] {
        if let u = URL(string: bad) {
            #expect(SafeOpen.classifyReveal(u) == nil, "expected rejection for \(bad)")
        }
    }
}

@Test func safeOpenDirectoryRevealUsesSelectFileOnlyForPlainNonPackageNonSymlinkDirs() {
    let dirURL = URL(fileURLWithPath: "/Users/me/Katamaran/docker/containers/web", isDirectory: true)
    #expect(
        SafeOpen.classifyDirectoryReveal(dirURL, isDirectory: true, isSymbolicLink: false, isPackage: false)
            == .openDirectoryInFinder(dirURL)
    )
    #expect(
        SafeOpen.classifyDirectoryReveal(dirURL, isDirectory: true, isSymbolicLink: false, isPackage: true)
            == .revealFileInFinder(dirURL)
    )
    #expect(
        SafeOpen.classifyDirectoryReveal(dirURL, isDirectory: true, isSymbolicLink: true, isPackage: false)
            == .revealFileInFinder(dirURL)
    )
    #expect(
        SafeOpen.classifyDirectoryReveal(dirURL, isDirectory: false, isSymbolicLink: false, isPackage: false)
            == .revealFileInFinder(dirURL)
    )
    #expect(
        SafeOpen.classifyDirectoryReveal(
            URL(fileURLWithPath: "/Users/me/../.ssh"),
            isDirectory: true,
            isSymbolicLink: false,
            isPackage: false
        ) == nil
    )
}

@Test func execCommandSafeFileNameSanitizesDangerousNames() {
    #expect(ExecCommand.safeCommandFileName("web-1") == "web-1.command")
    #expect(ExecCommand.safeCommandFileName("") == "container.command")
    #expect(ExecCommand.safeCommandFileName(".") == "container.command")
    #expect(ExecCommand.safeCommandFileName("..") == "container.command")
    #expect(ExecCommand.safeCommandFileName(".hidden") == "hidden.command")
    #expect(ExecCommand.safeCommandFileName("../evil") == "_evil.command")
    #expect(ExecCommand.safeCommandFileName("a/b\0c") == "a_b_c.command")
}

@Test @MainActor func volumesPaneRevealValidatesVolumeNames() throws {
    let json = """
    {"state":"running","since_ms":0,"daemon":{"pid":1,"home":"/tmp/k"},
     "versions":{"katamaran":"0.1.0","protocol":1},
     "config":{"cpus":4,"memory_mib":4096,"mount":true,"launch_at_login":false},
     "docker":{"state":"ready","socket":"/tmp/d.sock"},
     "mount":{"enabled":true,"path":"/Users/me/Katamaran","mounted":true},"ports":[]}
    """
    let status = try JSONDecoder().decode(DaemonStatus.self, from: Data(json.utf8))
    let model = AppModel(startPolling: false)
    model.fake(status)
    let pane = VolumesPane(store: DockerStore(), model: model)

    #expect(pane.reveal("pgdata")?.path == "/Users/me/Katamaran/docker/volumes/pgdata")
    #expect(pane.reveal("evil.app")?.path == "/Users/me/Katamaran/docker/volumes/evil.app")
    #expect(pane.reveal("../.ssh") == nil)
    #expect(pane.reveal("..") == nil)
    #expect(pane.reveal(".") == nil)
    #expect(pane.reveal("") == nil)
    #expect(pane.reveal("a/b") == nil)
    #expect(pane.reveal("/\u{0301}") == nil)
}

@MainActor
private final class MockResourceSource: ResourceSource {
    lazy var listVC = ResourceListViewController(pane: self)
    var query = ""
    var noun = "item"
    var emptySymbol = "cube"
    var emptyMessage = ""
    var isLoaded = true
    var items: [ResourceRow] = []
    var urls: [String: URL] = [:]

    var groups: [(title: String, rows: [ResourceRow])] { [("All", items)] }
    func rows() -> [ResourceRow] { items }
    func row(_ key: String) -> ResourceRow? { items.first { $0.key == key } }
    func headerSubtitle(_ key: String) -> String { "" }
    func details(_ key: String) -> [NSView] { [] }
    func reveal(_ key: String) -> URL? { urls[key] }
    var revealTitle = "Open"
    var revealSymbol = "folder"
    func confirmDelete(_ key: String) {}
}

@Test @MainActor func resourceDetailViewControllerHidesAndFiltersReveal() throws {
    let source = MockResourceSource()
    source.items = [
        ResourceRow(key: "good-http", title: "good-http", subtitle: "", symbol: "globe", tint: .systemBlue, inUse: true, deletable: false),
        ResourceRow(key: "good-file", title: "good-file", subtitle: "", symbol: "folder", tint: .systemTeal, inUse: true, deletable: false),
        ResourceRow(key: "bad-js", title: "bad-js", subtitle: "", symbol: "globe", tint: .systemRed, inUse: true, deletable: false),
        ResourceRow(key: "bad-ssh", title: "bad-ssh", subtitle: "", symbol: "globe", tint: .systemRed, inUse: true, deletable: false),
        ResourceRow(key: "bad-trav", title: "bad-trav", subtitle: "", symbol: "folder", tint: .systemRed, inUse: true, deletable: false),
    ]
    source.urls["good-http"] = URL(string: "http://localhost:8080")!
    source.urls["good-file"] = URL(fileURLWithPath: "/Users/me/Katamaran/docker/volumes/pgdata", isDirectory: true)
    source.urls["bad-js"] = URL(string: "javascript:alert(1)")!
    source.urls["bad-ssh"] = URL(string: "ssh://host")!
    source.urls["bad-trav"] = URL(fileURLWithPath: "/Users/me/../.ssh")

    let detail = ResourceDetailViewController(pane: source)
    var revealed: [URL] = []
    detail.revealHandler = { revealed.append($0) }
    _ = detail.view

    source.listVC.onSelect("bad-js")
    #expect(detail.reveal.isHidden)
    detail.doReveal()
    #expect(revealed.isEmpty)

    source.listVC.onSelect("bad-ssh")
    #expect(detail.reveal.isHidden)
    detail.doReveal()
    #expect(revealed.isEmpty)

    source.listVC.onSelect("bad-trav")
    #expect(detail.reveal.isHidden)
    detail.doReveal()
    #expect(revealed.isEmpty)

    source.listVC.onSelect("good-http")
    #expect(!detail.reveal.isHidden)
    detail.doReveal()
    #expect(revealed == [source.urls["good-http"]!])

    source.listVC.onSelect("good-file")
    #expect(!detail.reveal.isHidden)
    detail.doReveal()
    #expect(revealed.count == 2 && revealed.last == source.urls["good-file"]!)
}
