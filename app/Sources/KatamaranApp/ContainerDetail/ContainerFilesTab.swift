import AppKit

/// The container's root filesystem as the Mac sees it, under the VM's file share.
@MainActor
final class FilesTabView: NSView, ContainerTabView, NSOutlineViewDataSource, NSOutlineViewDelegate {
    private let model: AppModel
    private let outline = NSOutlineView()
    private let scroll = NSScrollView()
    private let path = label(font: .systemFont(ofSize: NSFont.smallSystemFontSize), color: .secondaryLabelColor)
    private let reveal = NSButton(title: "Open in Finder", target: nil, action: nil)
    private let empty = EmptyStateView()
    private var root: FileNode?
    private var name: String?
    private var loadSeq: UInt64 = 0

    private static let modifiedFormatter: DateFormatter = {
        let f = DateFormatter()
        f.dateStyle = .short
        f.timeStyle = .short
        return f
    }()

    init(model: AppModel) {
        self.model = model
        super.init(frame: .zero)
        let nameCol = NSTableColumn(identifier: .init("name"))
        nameCol.title = "Name"
        nameCol.width = 160
        nameCol.minWidth = 120
        let sizeCol = NSTableColumn(identifier: .init("size"))
        sizeCol.title = "Size"
        sizeCol.width = 70
        sizeCol.headerCell.alignment = .right
        let dateCol = NSTableColumn(identifier: .init("date"))
        dateCol.title = "Modified"
        dateCol.width = 130
        for c in [nameCol, sizeCol, dateCol] { outline.addTableColumn(c) }
        outline.outlineTableColumn = nameCol
        outline.columnAutoresizingStyle = .firstColumnOnlyAutoresizingStyle
        outline.style = .inset
        outline.usesAlternatingRowBackgroundColors = false
        outline.dataSource = self
        outline.delegate = self
        outline.target = self
        outline.doubleAction = #selector(openItem)
        scroll.documentView = outline
        scroll.hasVerticalScroller = true
        scroll.drawsBackground = false
        reveal.bezelStyle = .push
        reveal.image = NSImage(systemSymbolName: "folder", accessibilityDescription: nil)
        reveal.imagePosition = .imageLeading
        reveal.target = self
        reveal.action = #selector(openInFinder)
        path.lineBreakMode = .byTruncatingHead
        path.setContentCompressionResistancePriority(.defaultLow, for: .horizontal)
        let bar = NSStackView(views: [path, reveal])
        bar.spacing = 10
        bar.edgeInsets = NSEdgeInsets(top: 10, left: 20, bottom: 10, right: 20)
        bar.translatesAutoresizingMaskIntoConstraints = false
        addSubview(bar)
        addSubview(scroll)
        addSubview(empty)
        NSLayoutConstraint.activate([
            bar.topAnchor.constraint(equalTo: topAnchor),
            bar.leadingAnchor.constraint(equalTo: leadingAnchor),
            bar.trailingAnchor.constraint(equalTo: trailingAnchor),
        ])
        pin(scroll, to: self, top: bar.bottomAnchor)
        pin(empty, to: self)
    }

    required init?(coder: NSCoder) { fatalError() }

    func setActive(_ active: Bool) {
        if active, let name { load(name, force: false) }
    }

    func show(_ c: ContainerSummary?, _ inspect: ContainerInspect?) {
        guard let c else { return }
        if c.name != name || !(c.running) != (root == nil) {
            name = c.name
            load(c.name, force: true)
        }
    }

    private func directory(_ name: String) -> URL? {
        SafePaths.mountedDockerSubdirectory(mount: model.status?.mount, category: "containers", name: name)
    }

    private func load(_ name: String, force: Bool) {
        guard let dir = directory(name) else {
            loadSeq &+= 1
            root = nil
            showEmpty("Files Aren’t Shared", "Turn on “Show VM files in Finder” in Settings to browse container files.")
            return
        }
        if !force, let existing = root, existing.url == dir, existing.loaded != nil {
            empty.isHidden = true
            scroll.isHidden = false
            reveal.isHidden = false
            path.isHidden = false
            path.stringValue = (dir.path as NSString).abbreviatingWithTildeInPath
            return
        }
        loadSeq &+= 1
        let seq = loadSeq
        BlockingIO.run(on: BlockingIO.files) { () -> [FileNode]? in
            guard FileManager.default.fileExists(atPath: dir.path) else { return nil }
            return FileNode.readChildren(at: dir)
        } completion: { [weak self] nodes in
            guard let self, self.loadSeq == seq else { return }
            guard let nodes else {
                self.root = nil
                self.showEmpty("Not Running", "A container’s files are here while it runs.")
                return
            }
            self.empty.isHidden = true
            self.scroll.isHidden = false
            self.reveal.isHidden = false
            self.path.isHidden = false
            self.path.stringValue = (dir.path as NSString).abbreviatingWithTildeInPath
            let r = FileNode(url: dir, isDirectory: true)
            r.setLoaded(nodes)
            self.root = r
            self.outline.reloadData()
        }
    }

    private func loadChildrenIfNeeded(_ node: FileNode) {
        guard node.isDirectory, node.markLoading() else { return }
        let seq = loadSeq
        let url = node.url
        BlockingIO.run(on: BlockingIO.files) {
            FileNode.readChildren(at: url)
        } completion: { [weak self] nodes in
            guard let self, self.loadSeq == seq else { return }
            node.setLoaded(nodes)
            self.outline.reloadItem(node, reloadChildren: true)
        }
    }

    private func showEmpty(_ title: String, _ message: String) {
        empty.isHidden = false
        empty.show(symbol: "folder", title: title, message: message)
        scroll.isHidden = true
        reveal.isHidden = true
        path.isHidden = true
        outline.reloadData()
    }

    @objc private func openInFinder() {
        guard let name, let dir = directory(name) else { return }
        let picked = outline.selectedRowIndexes.compactMap { (outline.item(atRow: $0) as? FileNode)?.url }
        if picked.isEmpty {
            SafeOpen.revealInFinder(dir, openDirectoryIfPlain: true)
        } else {
            NSWorkspace.shared.activateFileViewerSelecting(picked)
        }
    }

    @objc private func openItem() {
        guard let node = outline.item(atRow: outline.clickedRow) as? FileNode else { return }
        if node.isDirectory {
            if outline.isItemExpanded(node) { outline.collapseItem(node) } else { outline.expandItem(node) }
        } else {
            NSWorkspace.shared.activateFileViewerSelecting([node.url])
        }
    }

    func outlineView(_ outlineView: NSOutlineView, shouldExpandItem item: Any) -> Bool {
        if let node = item as? FileNode { loadChildrenIfNeeded(node) }
        return true
    }

    func outlineView(_ outlineView: NSOutlineView, numberOfChildrenOfItem item: Any?) -> Int {
        guard let node = (item as? FileNode) ?? root else { return 0 }
        if item != nil && node.isDirectory && node.loaded == nil {
            loadChildrenIfNeeded(node)
        }
        return node.children.count
    }

    func outlineView(_ outlineView: NSOutlineView, child index: Int, ofItem item: Any?) -> Any {
        ((item as? FileNode) ?? root)!.children[index]
    }

    func outlineView(_ outlineView: NSOutlineView, isItemExpandable item: Any) -> Bool {
        (item as? FileNode)?.isDirectory ?? false
    }

    func outlineView(_ outlineView: NSOutlineView, viewFor tableColumn: NSTableColumn?, item: Any) -> NSView? {
        guard let node = item as? FileNode, let col = tableColumn?.identifier.rawValue else { return nil }
        let cell = NSTableCellView()
        let text = label(font: .systemFont(ofSize: NSFont.systemFontSize), color: .labelColor)
        cell.addSubview(text)
        cell.textField = text
        switch col {
        case "name":
            let icon = NSImageView(image: node.icon)
            icon.translatesAutoresizingMaskIntoConstraints = false
            cell.addSubview(icon)
            text.stringValue = node.url.lastPathComponent
            NSLayoutConstraint.activate([
                icon.leadingAnchor.constraint(equalTo: cell.leadingAnchor),
                icon.centerYAnchor.constraint(equalTo: cell.centerYAnchor),
                icon.widthAnchor.constraint(equalToConstant: 16),
                icon.heightAnchor.constraint(equalToConstant: 16),
                text.leadingAnchor.constraint(equalTo: icon.trailingAnchor, constant: 6),
                text.trailingAnchor.constraint(lessThanOrEqualTo: cell.trailingAnchor),
                text.centerYAnchor.constraint(equalTo: cell.centerYAnchor),
            ])
            return cell
        case "size":
            text.stringValue = node.isDirectory ? "-" : bytes(node.size)
            text.textColor = .secondaryLabelColor
            text.alignment = .right
        default:
            text.stringValue = node.modified.map { Self.modifiedFormatter.string(from: $0) } ?? ""
            text.textColor = .secondaryLabelColor
        }
        NSLayoutConstraint.activate([
            text.leadingAnchor.constraint(equalTo: cell.leadingAnchor),
            text.trailingAnchor.constraint(equalTo: cell.trailingAnchor),
            text.centerYAnchor.constraint(equalTo: cell.centerYAnchor),
        ])
        return cell
    }
}

/// A file or directory; a directory lists its entries asynchronously when loaded or expanded.
final class FileNode: NSObject, @unchecked Sendable {
    let url: URL
    let isDirectory: Bool
    let size: Int64
    let modified: Date?
    private(set) var loaded: [FileNode]?
    private var isLoading = false

    private static let keys: [URLResourceKey] = [.isDirectoryKey, .fileSizeKey, .contentModificationDateKey, .isSymbolicLinkKey]

    init(url: URL, isDirectory: Bool, size: Int64 = 0, modified: Date? = nil) {
        self.url = url
        self.isDirectory = isDirectory
        self.size = size
        self.modified = modified
    }

    var icon: NSImage {
        NSImage(systemSymbolName: isDirectory ? "folder.fill" : "doc", accessibilityDescription: nil) ?? NSImage()
    }

    var children: [FileNode] { loaded ?? [] }

    func markLoading() -> Bool {
        guard loaded == nil, !isLoading else { return false }
        isLoading = true
        return true
    }

    func setLoaded(_ nodes: [FileNode]) {
        loaded = nodes
        isLoading = false
    }

    nonisolated static func readChildren(at url: URL) -> [FileNode] {
        let urls = (try? FileManager.default.contentsOfDirectory(at: url, includingPropertiesForKeys: Self.keys)) ?? []
        return urls.map { u -> FileNode in
            let v = try? u.resourceValues(forKeys: Set(Self.keys))
            let dir = (v?.isDirectory ?? false) && !(v?.isSymbolicLink ?? false)
            return FileNode(url: u, isDirectory: dir, size: Int64(v?.fileSize ?? 0), modified: v?.contentModificationDate)
        }.sorted {
            $0.isDirectory != $1.isDirectory ? $0.isDirectory
                : $0.url.lastPathComponent.localizedStandardCompare($1.url.lastPathComponent) == .orderedAscending
        }
    }
}
