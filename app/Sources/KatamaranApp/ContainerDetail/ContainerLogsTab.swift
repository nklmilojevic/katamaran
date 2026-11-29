import AppKit

@MainActor
final class LogsTabView: NSView, ContainerTabView, NSSearchFieldDelegate {
    private let store: DockerStore
    private let text = LogTextView()
    private let filter = NSSearchField()
    private let follow = NSButton(checkboxWithTitle: "Follow", target: nil, action: nil)
    private var stream: DockerStream?
    private var streamID: String?
    private var demux = LogDemuxer(multiplexed: true)
    private var outLines = LineSplitter()
    private var errLines = LineSplitter()
    private var container: ContainerSummary?
    private var tty: Bool?
    private var active = false
    private var wasRunning = false

    init(store: DockerStore) {
        self.store = store
        super.init(frame: .zero)
        filter.placeholderString = "Filter"
        filter.delegate = self
        filter.sendsWholeSearchString = false
        filter.controlSize = .regular
        follow.state = .on
        follow.target = self
        follow.action = #selector(followChanged)
        let clear = NSButton(image: NSImage(systemSymbolName: "trash", accessibilityDescription: "Clear") ?? NSImage(),
                             target: self, action: #selector(clearText))
        clear.bezelStyle = .push
        clear.toolTip = "Clear"
        let bar = NSStackView(views: [filter, follow, clear])
        bar.spacing = 10
        bar.edgeInsets = NSEdgeInsets(top: 10, left: 20, bottom: 10, right: 20)
        bar.translatesAutoresizingMaskIntoConstraints = false
        filter.widthAnchor.constraint(greaterThanOrEqualToConstant: 160).isActive = true
        filter.setContentHuggingPriority(.defaultLow, for: .horizontal)
        addSubview(bar)
        addSubview(text.scroll)
        NSLayoutConstraint.activate([
            bar.topAnchor.constraint(equalTo: topAnchor),
            bar.leadingAnchor.constraint(equalTo: leadingAnchor),
            bar.trailingAnchor.constraint(equalTo: trailingAnchor),
        ])
        pin(text.scroll, to: self, top: bar.bottomAnchor)
    }

    required init?(coder: NSCoder) { fatalError() }

    func show(_ c: ContainerSummary?, _ inspect: ContainerInspect?) {
        let changed = c?.Id != container?.Id
        container = c
        if let inspect, inspect.Id == c?.Id { tty = inspect.tty }
        if changed { tty = inspect?.Id == c?.Id ? inspect?.tty : nil }
        // A container that starts again logs on; reconnect to follow it.
        let running = c?.running ?? false
        if running && !wasRunning && !changed && stream == nil { streamID = nil }
        wasRunning = running
        update(reset: changed)
    }

    func setActive(_ a: Bool) {
        active = a
        update(reset: false)
    }

    private func update(reset: Bool) {
        // TTY or not decides how the stream is framed: wait for inspect.
        let want = active && tty != nil ? container?.Id : nil
        if reset { text.clear() }
        guard want != streamID || reset else { return }
        stream?.cancel()
        stream = nil
        streamID = want
        guard let id = want, let socket = store.socket, let tty else { return }
        text.clear()
        let encodedID: String
        do {
            encodedID = try PathEncoding.segment(id)
        } catch {
            text.append(["- \(error.localizedDescription) -"], error: true)
            if follow.state == .on { text.scrollToEnd() }
            text.flushNow()
            return
        }
        demux = LogDemuxer(multiplexed: !tty)
        outLines = LineSplitter()
        errLines = LineSplitter()
        let s = DockerStream(socketPath: socket, path: "/containers/\(encodedID)/logs?follow=1&stdout=1&stderr=1&tail=2000")
        s.onData = { [weak self] d in self?.received(d) }
        s.onEnd = { [weak self, weak s] err in
            guard let self, self.stream === s else { return }
            if let rest = self.outLines.flush() {
                self.text.append([String(decoding: rest, as: UTF8.self)], error: false)
            }
            if let rest = self.errLines.flush() {
                self.text.append([String(decoding: rest, as: UTF8.self)], error: true)
            }
            if let err { self.text.append(["- \(err.localizedDescription) -"], error: true) }
            if self.follow.state == .on { self.text.scrollToEnd() }
            self.text.flushNow()
            self.stream = nil
        }
        stream = s
        s.start()
    }

    private func received(_ data: Data) {
        var out: [String] = [], err: [String] = []
        for (kind, payload) in demux.feed(data) {
            if kind == .stderr { err += errLines.feed(payload).map { String(decoding: $0, as: UTF8.self) } }
            else { out += outLines.feed(payload).map { String(decoding: $0, as: UTF8.self) } }
        }
        if !out.isEmpty { text.append(out, error: false) }
        if !err.isEmpty { text.append(err, error: true) }
        if follow.state == .on { text.scrollToEnd() }
    }

    func controlTextDidChange(_ obj: Notification) { text.filter = filter.stringValue }

    @objc private func followChanged() {
        text.followsTail = follow.state == .on
        if follow.state == .on { text.scrollToEnd() }
    }
    @objc private func clearText() { text.clear() }
}

/// A read-only log view that keeps the last lines and can filter them.
@MainActor
final class LogTextView {
    let scroll = NSTextView.scrollableTextView()
    private var textView: NSTextView { scroll.documentView as! NSTextView }
    private var lines: [(String, Bool)] = []
    private var pending: [(String, Bool)] = []
    private var pendingScroll = false
    private var flushWork: DispatchWorkItem?
    private let maxLines: Int
    private let coalesceInterval: TimeInterval = 0.05
    var followsTail = true {
        didSet {
            if !followsTail { pendingScroll = false }
        }
    }
    private(set) var scrollToEndCount = 0
    var filter = "" {
        didSet {
            if filter != oldValue {
                flushNow()
                redraw(scroll: followsTail)
            }
        }
    }

    init(maxLines: Int = 10_000) {
        self.maxLines = max(1, maxLines)
        let t = textView
        t.isEditable = false
        t.isSelectable = true
        t.isRichText = false
        t.usesFindBar = true
        t.isIncrementalSearchingEnabled = true
        t.textContainerInset = NSSize(width: 16, height: 10)
        t.drawsBackground = true
        t.backgroundColor = .textBackgroundColor
        t.font = .mono(11.5)
        scroll.hasVerticalScroller = true
        scroll.borderType = .noBorder
        scroll.drawsBackground = true
        scroll.backgroundColor = .textBackgroundColor
    }

    var renderedText: String { textView.string }
    var hasPendingFlush: Bool { flushWork != nil || !pending.isEmpty }

    private func attributed(_ batch: [(String, Bool)]) -> NSAttributedString {
        let out = NSMutableAttributedString()
        for (line, err) in batch {
            out.append(NSAttributedString(string: line + "\n", attributes: [
                .font: NSFont.mono(11.5), .foregroundColor: err ? NSColor.secondaryLabelColor : NSColor.labelColor,
            ]))
        }
        return out
    }

    private func matches(_ s: String) -> Bool { filter.isEmpty || s.localizedCaseInsensitiveContains(filter) }

    func append(_ new: [String], error: Bool) {
        guard !new.isEmpty else { return }
        pending.append(contentsOf: new.map { (stripANSI($0), error) })
        if flushWork == nil {
            let work = DispatchWorkItem { [weak self] in
                MainActor.assumeIsolated { self?.flushNow() }
            }
            flushWork = work
            DispatchQueue.main.asyncAfter(deadline: .now() + coalesceInterval, execute: work)
        }
    }

    func flushNow() {
        flushWork?.cancel()
        flushWork = nil
        let batch = pending
        pending = []
        let shouldScroll = pendingScroll
        pendingScroll = false
        if !batch.isEmpty {
            lines += batch
            if let storage = textView.textStorage {
                if lines.count > maxLines + 1000 {
                    lines.removeFirst(lines.count - maxLines)
                    redraw(scroll: shouldScroll && followsTail)
                    return
                }
                let matching = batch.filter { matches($0.0) }
                if !matching.isEmpty {
                    storage.append(attributed(matching))
                }
            }
        }
        if shouldScroll && followsTail { performScrollToEnd() }
    }

    func clear() {
        flushWork?.cancel()
        flushWork = nil
        pending = []
        pendingScroll = false
        lines = []
        textView.string = ""
    }

    func scrollToEnd() {
        if flushWork != nil || !pending.isEmpty {
            pendingScroll = true
        } else {
            performScrollToEnd()
        }
    }

    private func redraw(scroll: Bool) {
        textView.textStorage?.setAttributedString(attributed(lines.filter { matches($0.0) }))
        if scroll { performScrollToEnd() }
    }

    private func performScrollToEnd() {
        scrollToEndCount += 1
        textView.scrollToEndOfDocument(nil)
    }
}

private let ansiEscapeRegex: NSRegularExpression? = try? NSRegularExpression(pattern: "\u{1B}\\[[0-9;?]*[ -/]*[@-~]")

/// Drops terminal color codes, which the log view doesn't render.
func stripANSI(_ s: String) -> String {
    guard s.contains("\u{1B}"), let regex = ansiEscapeRegex else { return s }
    let range = NSRange(s.startIndex..<s.endIndex, in: s)
    return regex.stringByReplacingMatches(in: s, range: range, withTemplate: "")
}
