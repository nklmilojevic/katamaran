import Foundation
import Testing
@testable import KatamaranApp

// MARK: - Helpers

private func k8sRunningStatus(proxySocket: String) -> DaemonStatus {
    DaemonStatus(
        state: "running",
        error: nil,
        since_ms: 0,
        uptime_s: 10,
        daemon: DaemonInfo(pid: 1, home: "/tmp", launchd_label: nil),
        versions: Versions(katamaran: "0.12.0", protocol: 5, kernel: nil),
        config: Config(cpus: 2, memory_mib: 2048, mount: false, mount_path: nil, launch_at_login: false, kubernetes: true),
        vm: nil,
        usage: nil,
        docker: DockerInfo(state: "ready", socket: "/tmp/docker.sock"),
        k8s: K8sStatus(enabled: true, state: "running", installed: true, proxySocket: proxySocket),
        mount: MountInfo(enabled: false, path: nil, mounted: false, error: nil),
        ports: []
    )
}

private func httpChunk(_ s: String) -> String {
    "\(String(s.utf8.count, radix: 16))\r\n\(s)\r\n"
}

private func httpJSON(_ status: String = "200 OK", body: String) -> String {
    "HTTP/1.1 \(status)\r\nContent-Type: application/json\r\nContent-Length: \(body.utf8.count)\r\nConnection: close\r\n\r\n\(body)"
}

private let chunkedHead = "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\n\r\n"

private func requestTarget(_ rawReq: String) -> String {
    let firstLine = rawReq.components(separatedBy: "\r\n").first ?? ""
    let parts = firstLine.split(separator: " ")
    return parts.count >= 2 ? String(parts[1]) : ""
}

private func podJSON(
    name: String,
    namespace: String = "default",
    uid: String,
    phase: String = "Running",
    ready: Bool = true,
    resourceVersion: String? = nil
) -> String {
    let rvField = resourceVersion.map { ",\"resourceVersion\":\"\($0)\"" } ?? ""
    return """
    {"metadata":{"name":"\(name)","namespace":"\(namespace)","uid":"\(uid)"\(rvField)},\
    "spec":{"containers":[{"name":"app","image":"nginx:alpine"}]},\
    "status":{"phase":"\(phase)","containerStatuses":[{"name":"app","ready":\(ready),"restartCount":0}]}}
    """
}

private func serviceJSON(name: String, namespace: String = "default", uid: String, resourceVersion: String? = nil) -> String {
    let rvField = resourceVersion.map { ",\"resourceVersion\":\"\($0)\"" } ?? ""
    return """
    {"metadata":{"name":"\(name)","namespace":"\(namespace)","uid":"\(uid)"\(rvField)},\
    "spec":{"type":"ClusterIP","clusterIP":"10.43.0.10","ports":[{"port":80,"protocol":"TCP"}]}}
    """
}

@MainActor
private func waitUntil(
    timeout: TimeInterval = 5,
    predicate: @escaping @MainActor () -> Bool
) async -> Bool {
    if predicate() { return true }
    let deadline = Date().addingTimeInterval(timeout)
    while Date() < deadline {
        if predicate() { return true }
        try? await Task.sleep(for: .milliseconds(10))
    }
    return predicate()
}

@MainActor
private func waitForStore(
    _ store: K8sStore,
    timeout: TimeInterval = 5,
    predicate: @escaping @MainActor (K8sStore) -> Bool
) async -> Bool {
    await waitUntil(timeout: timeout) { predicate(store) }
}

private func fastWatchConfig() -> K8sStore.WatchConfig {
    K8sStore.WatchConfig(
        timeoutSeconds: 30,
        readTimeout: 5,
        notifyDelay: 0.01,
        minCleanWatchDuration: 0.05,
        baseBackoff: 0.03,
        maxBackoff: 0.2,
        maxLineBytes: 1024 * 1024,
        fallbackRelistInterval: 0.5
    )
}

// MARK: - Watch URL, decoding, and bounded LineSplitter

@Test func watchPathEncodesResourceVersionAndRejectsControlBytes() throws {
    #expect(
        try K8sClient.watchPath(resourcePath: "/api/v1/pods", resourceVersion: "912", timeoutSeconds: 300)
            == "/api/v1/pods?watch=1&allowWatchBookmarks=true&resourceVersion=912&timeoutSeconds=300"
    )
    #expect(
        try K8sClient.watchPath(resourcePath: "/api/v1/services", resourceVersion: "a/b c", timeoutSeconds: nil)
            == "/api/v1/services?watch=1&allowWatchBookmarks=true&resourceVersion=a%2Fb%20c"
    )
    #expect(
        try K8sClient.watchPath(resourcePath: "/api/v1/pods", resourceVersion: nil, timeoutSeconds: 0)
            == "/api/v1/pods?watch=1&allowWatchBookmarks=true"
    )
    for bad in ["123\r\nX-Inject: 1", "123\0", "1\n2"] {
        #expect(throws: SocketError.self) {
            _ = try K8sClient.watchPath(resourcePath: "/api/v1/pods", resourceVersion: bad)
        }
    }
}

@Test func watchEventDecodingAndApplyCoversAllEventTypesAndUIDGuard() throws {
    let decoder = JSONDecoder()
    var map: [String: K8sPod] = [:]

    // ADDED inserts the pod and carries resourceVersion without affecting K8sPod equality.
    let addedLine = "{\"type\":\"ADDED\",\"object\":\(podJSON(name: "web", uid: "u1", phase: "Pending", ready: false, resourceVersion: "10"))}"
    let added = try decoder.decode(K8sWatchEvent<K8sPod>.self, from: Data(addedLine.utf8))
    #expect(applyK8sWatchEvent(added, to: &map) == .changed(resourceVersion: "10"))
    #expect(map["default/web"]?.status?.phase == "Pending")

    // MODIFIED with only a newer resourceVersion (no UI-visible field changes) is `.unchanged`.
    let noopModLine = "{\"type\":\"MODIFIED\",\"object\":\(podJSON(name: "web", uid: "u1", phase: "Pending", ready: false, resourceVersion: "11"))}"
    let noopMod = try decoder.decode(K8sWatchEvent<K8sPod>.self, from: Data(noopModLine.utf8))
    #expect(applyK8sWatchEvent(noopMod, to: &map) == .unchanged(resourceVersion: "11"))

    // MODIFIED with a real state change updates the entry.
    let modLine = "{\"type\":\"MODIFIED\",\"object\":\(podJSON(name: "web", uid: "u1", phase: "Running", ready: true, resourceVersion: "12"))}"
    let mod = try decoder.decode(K8sWatchEvent<K8sPod>.self, from: Data(modLine.utf8))
    #expect(applyK8sWatchEvent(mod, to: &map) == .changed(resourceVersion: "12"))
    #expect(map["default/web"]?.readyCount == 1)

    // BOOKMARK has no `metadata.name`, `spec`, or `status`, yet decodes cleanly and yields its RV.
    let bookmarkLine = #"{"type":"BOOKMARK","object":{"kind":"Pod","apiVersion":"v1","metadata":{"resourceVersion":"15"}}}"#
    let bookmark = try decoder.decode(K8sWatchEvent<K8sPod>.self, from: Data(bookmarkLine.utf8))
    #expect(applyK8sWatchEvent(bookmark, to: &map) == .unchanged(resourceVersion: "15"))

    // DELETED with a stale UID does not remove a newer pod of the same key.
    let staleDelLine = "{\"type\":\"DELETED\",\"object\":\(podJSON(name: "web", uid: "u-old", resourceVersion: "16"))}"
    let staleDel = try decoder.decode(K8sWatchEvent<K8sPod>.self, from: Data(staleDelLine.utf8))
    #expect(applyK8sWatchEvent(staleDel, to: &map) == .unchanged(resourceVersion: "16"))
    #expect(map["default/web"] != nil)

    // DELETED with matching UID removes the pod.
    let delLine = "{\"type\":\"DELETED\",\"object\":\(podJSON(name: "web", uid: "u1", resourceVersion: "17"))}"
    let del = try decoder.decode(K8sWatchEvent<K8sPod>.self, from: Data(delLine.utf8))
    #expect(applyK8sWatchEvent(del, to: &map) == .changed(resourceVersion: "17"))
    #expect(map.isEmpty)

    // ERROR 410 Expired decodes with `isExpired == true`.
    let err410Line = #"{"type":"ERROR","object":{"kind":"Status","status":"Failure","message":"too old","reason":"Expired","code":410}}"#
    let err410 = try decoder.decode(K8sWatchEvent<K8sPod>.self, from: Data(err410Line.utf8))
    if case .error(let st) = applyK8sWatchEvent(err410, to: &map) {
        #expect(st.isExpired)
        #expect(st.displayMessage == "too old")
    } else {
        Issue.record("expected expired error event")
    }

    // Non-410 ERROR decodes with `isExpired == false`.
    let err500Line = #"{"type":"ERROR","object":{"kind":"Status","status":"Failure","message":"boom","code":500}}"#
    let err500 = try decoder.decode(K8sWatchEvent<K8sPod>.self, from: Data(err500Line.utf8))
    if case .error(let st) = applyK8sWatchEvent(err500, to: &map) {
        #expect(!st.isExpired)
        #expect(st.displayMessage == "boom")
    } else {
        Issue.record("expected non-expired error event")
    }

    // Unknown event type is ignored safely.
    let unknownLine = #"{"type":"FUTURE_TYPE","object":{}}"#
    let unknown = try decoder.decode(K8sWatchEvent<K8sPod>.self, from: Data(unknownLine.utf8))
    #expect(applyK8sWatchEvent(unknown, to: &map) == .unchanged(resourceVersion: nil))
}

@Test func lineSplitterFeedBoundedSplitsChunksAndRejectsOversizedLines() throws {
    var splitter = LineSplitter()
    // Handles split CRLF across chunks cleanly.
    #expect(try splitter.feedBounded(Data("hello\r".utf8), maxLineBytes: 16).isEmpty)
    let lines = try splitter.feedBounded(Data("\nworld\npart".utf8), maxLineBytes: 16)
    #expect(lines.map { String(decoding: $0, as: UTF8.self) } == ["hello", "world"])
    #expect(splitter.flush().map { String(decoding: $0, as: UTF8.self) } == "part")

    // Rejects an oversized unterminated chunk and clears pending state.
    #expect(throws: SocketError.self) {
        _ = try splitter.feedBounded(Data(repeating: UInt8(ascii: "a"), count: 17), maxLineBytes: 16)
    }
    #expect(splitter.flush() == nil)

    // Rejects an oversized terminated line.
    #expect(throws: SocketError.self) {
        _ = try splitter.feedBounded(Data("0123456789abcdefX\n".utf8), maxLineBytes: 16)
    }
    #expect(splitter.flush() == nil)
}

@Test func dockerStreamRecordsHTTPStatusAndEnforcesReadTimeout() async throws {
    let callbackQueue = DispatchQueue(label: "katamaran.test.k8s-stream-timeout")

    // 1. Non-200 status (410 Gone) is recorded on `stream.httpStatus`.
    let (p410, fd410) = try TestSocket.bindUnix(prefix: "kat-k8s-410")
    Thread {
        let c = TestSocket.acceptClient(fd410, timeout: 5)
        if c >= 0 {
            _ = TestSocket.readHTTPRequest(c)
            let body = #"{"kind":"Status","code":410,"reason":"Expired","message":"too old resource version"}"#
            TestSocket.writeAll(c, httpJSON("410 Gone", body: body))
            close(c)
        }
        close(fd410)
        unlink(p410)
    }.start()

    let s410 = DockerStream(
        socketPath: p410,
        path: "/api/v1/pods?watch=1&resourceVersion=1",
        host: K8sClient.host,
        service: "Kubernetes",
        callbackQueue: callbackQueue
    )
    let err410: Error? = await withCheckedContinuation { cont in
        s410.onEnd = { cont.resume(returning: $0) }
        s410.start()
    }
    #expect(s410.httpStatus == 410)
    #expect(err410?.localizedDescription == "too old resource version")

    // 2. Streaming readTimeout turns a silent chunked socket into ETIMEDOUT.
    let (pSilent, fdSilent) = try TestSocket.bindUnix(prefix: "kat-k8s-silent")
    let release = DispatchSemaphore(value: 0)
    Thread {
        let c = TestSocket.acceptClient(fdSilent, timeout: 5)
        if c >= 0 {
            _ = TestSocket.readHTTPRequest(c)
            TestSocket.writeAll(c, chunkedHead)
            _ = release.wait(timeout: .now() + 5)
            close(c)
        }
        close(fdSilent)
        unlink(pSilent)
    }.start()
    defer { release.signal() }

    let sSilent = DockerStream(
        socketPath: pSilent,
        path: "/api/v1/pods?watch=1&resourceVersion=1",
        host: K8sClient.host,
        service: "Kubernetes",
        callbackQueue: callbackQueue,
        readTimeout: 0.2
    )
    let errSilent: Error? = await withCheckedContinuation { cont in
        sSilent.onEnd = { cont.resume(returning: $0) }
        sSilent.start()
    }
    #expect(sSilent.httpStatus == 200)
    if case .io(let code)? = errSilent as? SocketError {
        #expect(code == ETIMEDOUT)
    } else {
        Issue.record("expected ETIMEDOUT, got \(String(describing: errSilent))")
    }
}

// MARK: - K8sStore list-then-watch lifecycle

@Test @MainActor func storeListsOnceThenAppliesWatchEventsWithoutRelisting() async throws {
    let (path, fd) = try TestSocket.bindUnix(prefix: "kat-k8s-watch")
    let requests = LockedBox<[String]>([])
    let sendNext = DispatchSemaphore(value: 0)
    let stop = DispatchSemaphore(value: 0)

    Thread {
        defer {
            close(fd)
            unlink(path)
        }
        // 1. Initial LIST
        let c1 = TestSocket.acceptClient(fd, timeout: 5)
        guard c1 >= 0 else { return }
        requests.withLock { $0.append(requestTarget(TestSocket.readHTTPRequest(c1))) }
        let listBody = "{\"kind\":\"PodList\",\"metadata\":{\"resourceVersion\":\"912\"},\"items\":[\(podJSON(name: "web", uid: "u1", phase: "Running", ready: true))]}"
        TestSocket.writeAll(c1, httpJSON(body: listBody))
        close(c1)

        // 2. Watch stream
        let c2 = TestSocket.acceptClient(fd, timeout: 5)
        guard c2 >= 0 else { return }
        defer { close(c2) }
        requests.withLock { $0.append(requestTarget(TestSocket.readHTTPRequest(c2))) }
        TestSocket.writeAll(c2, chunkedHead)

        // ADDED a second pod
        let ev1 = "{\"type\":\"ADDED\",\"object\":\(podJSON(name: "worker", uid: "u2", phase: "Pending", ready: false, resourceVersion: "913"))}\n"
        TestSocket.writeAll(c2, httpChunk(ev1))

        guard sendNext.wait(timeout: .now() + 5) == .success else { return }
        // BOOKMARK (should not trigger observer) + MODIFIED (makes worker Ready)
        let evBookmark = "{\"type\":\"BOOKMARK\",\"object\":{\"kind\":\"Pod\",\"metadata\":{\"resourceVersion\":\"914\"}}}\n"
        TestSocket.writeAll(c2, httpChunk(evBookmark))

        guard sendNext.wait(timeout: .now() + 5) == .success else { return }
        let evMod = "{\"type\":\"MODIFIED\",\"object\":\(podJSON(name: "worker", uid: "u2", phase: "Running", ready: true, resourceVersion: "915"))}\n"
        TestSocket.writeAll(c2, httpChunk(evMod))

        guard sendNext.wait(timeout: .now() + 5) == .success else { return }
        let evDel = "{\"type\":\"DELETED\",\"object\":\(podJSON(name: "web", uid: "u1", resourceVersion: "916"))}\n"
        TestSocket.writeAll(c2, httpChunk(evDel))

        _ = stop.wait(timeout: .now() + 5)
    }.start()
    defer { stop.signal() }

    let store = K8sStore(config: fastWatchConfig())
    var notifications = 0
    store.observe { _ in notifications += 1 }
    store.follow(k8sRunningStatus(proxySocket: path))
    store.interest = [.pods]

    // Wait for ADDED event (2 pods total).
    #expect(await waitForStore(store) { $0.pods.count == 2 })
    #expect(store.pod("default/worker")?.readyCount == 0)

    // Send BOOKMARK and verify no extra UI notification fires.
    let countBeforeBookmark = notifications
    sendNext.signal()
    try? await Task.sleep(for: .milliseconds(80))
    #expect(notifications == countBeforeBookmark)

    // Send MODIFIED -> worker becomes Ready.
    sendNext.signal()
    #expect(await waitForStore(store) { $0.pod("default/worker")?.readyCount == 1 })

    // Send DELETED -> web disappears.
    sendNext.signal()
    #expect(await waitForStore(store) { $0.pods.count == 1 && $0.pod("default/web") == nil })

    let recorded = requests.current
    #expect(recorded.count == 2)
    #expect(recorded[0] == "/api/v1/pods")
    #expect(recorded[1] == "/api/v1/pods?watch=1&allowWatchBookmarks=true&resourceVersion=912&timeoutSeconds=30")

    store.interest = []
}

@Test @MainActor func storeResumesWatchFromBookmarkOnCleanEOFWithoutRelisting() async throws {
    let (path, fd) = try TestSocket.bindUnix(prefix: "kat-k8s-bm")
    let requests = LockedBox<[String]>([])
    let stop = DispatchSemaphore(value: 0)

    Thread {
        defer {
            close(fd)
            unlink(path)
        }
        // 1. Initial LIST (rv=100)
        let c1 = TestSocket.acceptClient(fd, timeout: 5)
        guard c1 >= 0 else { return }
        requests.withLock { $0.append(requestTarget(TestSocket.readHTTPRequest(c1))) }
        let listBody = "{\"kind\":\"ServiceList\",\"metadata\":{\"resourceVersion\":\"100\"},\"items\":[\(serviceJSON(name: "api", uid: "s1"))]}"
        TestSocket.writeAll(c1, httpJSON(body: listBody))
        close(c1)

        // 2. Watch #1: sends BOOKMARK (rv=105) then clean chunked EOF (`0\r\n\r\n`)
        let c2 = TestSocket.acceptClient(fd, timeout: 5)
        guard c2 >= 0 else { return }
        requests.withLock { $0.append(requestTarget(TestSocket.readHTTPRequest(c2))) }
        let bm = "{\"type\":\"BOOKMARK\",\"object\":{\"kind\":\"Service\",\"metadata\":{\"resourceVersion\":\"105\"}}}\n"
        TestSocket.writeAll(c2, chunkedHead + httpChunk(bm) + "0\r\n\r\n")
        close(c2)

        // 3. Watch #2 must resume at resourceVersion=105 without another LIST!
        let c3 = TestSocket.acceptClient(fd, timeout: 5)
        guard c3 >= 0 else { return }
        defer { close(c3) }
        requests.withLock { $0.append(requestTarget(TestSocket.readHTTPRequest(c3))) }
        let added = "{\"type\":\"ADDED\",\"object\":\(serviceJSON(name: "web", uid: "s2", resourceVersion: "106"))}\n"
        TestSocket.writeAll(c3, chunkedHead + httpChunk(added))
        _ = stop.wait(timeout: .now() + 5)
    }.start()
    defer { stop.signal() }

    let store = K8sStore(config: fastWatchConfig())
    store.follow(k8sRunningStatus(proxySocket: path))
    store.interest = [.services]

    #expect(await waitForStore(store) { $0.services.count == 2 && $0.service("default/web") != nil })

    let recorded = requests.current
    #expect(recorded == [
        "/api/v1/services",
        "/api/v1/services?watch=1&allowWatchBookmarks=true&resourceVersion=100&timeoutSeconds=30",
        "/api/v1/services?watch=1&allowWatchBookmarks=true&resourceVersion=105&timeoutSeconds=30",
    ])

    store.interest = []
}

@Test @MainActor func storeRelistsOnHTTP410AndInStream410Expired() async throws {
    let (path, fd) = try TestSocket.bindUnix(prefix: "kat-k8s-exp")
    let requests = LockedBox<[String]>([])
    let stop = DispatchSemaphore(value: 0)

    Thread {
        defer {
            close(fd)
            unlink(path)
        }
        // 1. LIST #1 -> rv=10
        let c1 = TestSocket.acceptClient(fd, timeout: 5)
        guard c1 >= 0 else { return }
        requests.withLock { $0.append(requestTarget(TestSocket.readHTTPRequest(c1))) }
        let list1 = "{\"kind\":\"PodList\",\"metadata\":{\"resourceVersion\":\"10\"},\"items\":[\(podJSON(name: "p1", uid: "u1"))]}"
        TestSocket.writeAll(c1, httpJSON(body: list1))
        close(c1)

        // 2. Watch #1 (rv=10) -> HTTP 410 Gone
        let c2 = TestSocket.acceptClient(fd, timeout: 5)
        guard c2 >= 0 else { return }
        requests.withLock { $0.append(requestTarget(TestSocket.readHTTPRequest(c2))) }
        TestSocket.writeAll(c2, httpJSON("410 Gone", body: #"{"kind":"Status","code":410,"reason":"Expired","message":"too old"}"#))
        close(c2)

        // 3. LIST #2 -> rv=20
        let c3 = TestSocket.acceptClient(fd, timeout: 5)
        guard c3 >= 0 else { return }
        requests.withLock { $0.append(requestTarget(TestSocket.readHTTPRequest(c3))) }
        let list2 = "{\"kind\":\"PodList\",\"metadata\":{\"resourceVersion\":\"20\"},\"items\":[\(podJSON(name: "p1", uid: "u1")),\(podJSON(name: "p2", uid: "u2"))]}"
        TestSocket.writeAll(c3, httpJSON(body: list2))
        close(c3)

        // 4. Watch #2 (rv=20) -> HTTP 200 with in-stream ERROR 410 Expired
        let c4 = TestSocket.acceptClient(fd, timeout: 5)
        guard c4 >= 0 else { return }
        requests.withLock { $0.append(requestTarget(TestSocket.readHTTPRequest(c4))) }
        let errEvent = "{\"type\":\"ERROR\",\"object\":{\"kind\":\"Status\",\"code\":410,\"reason\":\"Expired\",\"message\":\"too old\"}}\n"
        TestSocket.writeAll(c4, chunkedHead + httpChunk(errEvent))
        // Keep c4 open briefly to confirm client cancels it on in-stream ERROR.
        _ = TestSocket.waitForPeerClose(c4, timeout: 3)
        close(c4)

        // 5. LIST #3 -> rv=30
        let c5 = TestSocket.acceptClient(fd, timeout: 5)
        guard c5 >= 0 else { return }
        requests.withLock { $0.append(requestTarget(TestSocket.readHTTPRequest(c5))) }
        let list3 = "{\"kind\":\"PodList\",\"metadata\":{\"resourceVersion\":\"30\"},\"items\":[\(podJSON(name: "p2", uid: "u2"))]}"
        TestSocket.writeAll(c5, httpJSON(body: list3))
        close(c5)

        // 6. Watch #3 (rv=30) -> ADDED p3
        let c6 = TestSocket.acceptClient(fd, timeout: 5)
        guard c6 >= 0 else { return }
        defer { close(c6) }
        requests.withLock { $0.append(requestTarget(TestSocket.readHTTPRequest(c6))) }
        let added = "{\"type\":\"ADDED\",\"object\":\(podJSON(name: "p3", uid: "u3", resourceVersion: "31"))}\n"
        TestSocket.writeAll(c6, chunkedHead + httpChunk(added))
        _ = stop.wait(timeout: .now() + 5)
    }.start()
    defer { stop.signal() }

    let store = K8sStore(config: fastWatchConfig())
    store.follow(k8sRunningStatus(proxySocket: path))
    store.interest = [.pods]

    #expect(await waitForStore(store) { $0.pod("default/p3") != nil && $0.pod("default/p1") == nil })
    #expect(store.pods.map(\.name) == ["p2", "p3"])

    let recorded = requests.current
    #expect(recorded == [
        "/api/v1/pods",
        "/api/v1/pods?watch=1&allowWatchBookmarks=true&resourceVersion=10&timeoutSeconds=30",
        "/api/v1/pods",
        "/api/v1/pods?watch=1&allowWatchBookmarks=true&resourceVersion=20&timeoutSeconds=30",
        "/api/v1/pods",
        "/api/v1/pods?watch=1&allowWatchBookmarks=true&resourceVersion=30&timeoutSeconds=30",
    ])

    store.interest = []
}

@Test @MainActor func storeRelistsAfterDroppedConnectionAndReadTimeout() async throws {
    let (path, fd) = try TestSocket.bindUnix(prefix: "kat-k8s-drop")
    let requests = LockedBox<[String]>([])
    let stop = DispatchSemaphore(value: 0)

    Thread {
        defer {
            close(fd)
            unlink(path)
        }
        // 1. LIST #1 -> rv=50
        let c1 = TestSocket.acceptClient(fd, timeout: 5)
        guard c1 >= 0 else { return }
        requests.withLock { $0.append(requestTarget(TestSocket.readHTTPRequest(c1))) }
        let list1 = "{\"kind\":\"PodList\",\"metadata\":{\"resourceVersion\":\"50\"},\"items\":[\(podJSON(name: "a", uid: "u1"))]}"
        TestSocket.writeAll(c1, httpJSON(body: list1))
        close(c1)

        // 2. Watch #1: abruptly closes without chunk terminator (dropped connection)
        let c2 = TestSocket.acceptClient(fd, timeout: 5)
        guard c2 >= 0 else { return }
        requests.withLock { $0.append(requestTarget(TestSocket.readHTTPRequest(c2))) }
        TestSocket.writeAll(c2, chunkedHead)
        close(c2)

        // 3. LIST #2 -> rv=55
        let c3 = TestSocket.acceptClient(fd, timeout: 5)
        guard c3 >= 0 else { return }
        requests.withLock { $0.append(requestTarget(TestSocket.readHTTPRequest(c3))) }
        let list2 = "{\"kind\":\"PodList\",\"metadata\":{\"resourceVersion\":\"55\"},\"items\":[\(podJSON(name: "a", uid: "u1"))]}"
        TestSocket.writeAll(c3, httpJSON(body: list2))
        close(c3)

        // 4. Watch #2: stays silent until client readTimeout fires
        let c4 = TestSocket.acceptClient(fd, timeout: 5)
        guard c4 >= 0 else { return }
        requests.withLock { $0.append(requestTarget(TestSocket.readHTTPRequest(c4))) }
        TestSocket.writeAll(c4, chunkedHead)
        _ = TestSocket.waitForPeerClose(c4, timeout: 3)
        close(c4)

        // 5. LIST #3 -> rv=60 with new pod "b"
        let c5 = TestSocket.acceptClient(fd, timeout: 5)
        guard c5 >= 0 else { return }
        requests.withLock { $0.append(requestTarget(TestSocket.readHTTPRequest(c5))) }
        let list3 = "{\"kind\":\"PodList\",\"metadata\":{\"resourceVersion\":\"60\"},\"items\":[\(podJSON(name: "a", uid: "u1")),\(podJSON(name: "b", uid: "u2"))]}"
        TestSocket.writeAll(c5, httpJSON(body: list3))
        close(c5)

        // 6. Watch #3 stays open cleanly; emit whitespace keepalive chunks so
        // the short readTimeout exercised by Watch #2 cannot fire on Watch #3
        // while the test finishes its assertions under load.
        let c6 = TestSocket.acceptClient(fd, timeout: 5)
        guard c6 >= 0 else { return }
        defer { close(c6) }
        requests.withLock { $0.append(requestTarget(TestSocket.readHTTPRequest(c6))) }
        TestSocket.writeAll(c6, chunkedHead)
        let keepalive = httpChunk("\n")
        let keepaliveDeadline = ContinuousClock.now.advanced(by: .seconds(5))
        while ContinuousClock.now < keepaliveDeadline,
              stop.wait(timeout: .now() + .milliseconds(80)) == .timedOut
        {
            if !TestSocket.writeAll(c6, keepalive) { break }
        }
    }.start()
    defer { stop.signal() }

    var cfg = fastWatchConfig()
    cfg.readTimeout = 0.35
    let store = K8sStore(config: cfg)
    store.follow(k8sRunningStatus(proxySocket: path))
    store.interest = [.pods]

    #expect(await waitForStore(store) { $0.pod("default/b") != nil })
    #expect(store.loadError(for: .pods) == nil)
    // Wait briefly so Watch #3 is recorded too.
    let deadline = Date().addingTimeInterval(2)
    while requests.current.count < 6 && Date() < deadline {
        try? await Task.sleep(for: .milliseconds(10))
    }

    let recorded = requests.current
    #expect(recorded == [
        "/api/v1/pods",
        "/api/v1/pods?watch=1&allowWatchBookmarks=true&resourceVersion=50&timeoutSeconds=30",
        "/api/v1/pods",
        "/api/v1/pods?watch=1&allowWatchBookmarks=true&resourceVersion=55&timeoutSeconds=30",
        "/api/v1/pods",
        "/api/v1/pods?watch=1&allowWatchBookmarks=true&resourceVersion=60&timeoutSeconds=30",
    ])

    store.interest = []
}

@Test @MainActor func storeKeepsPodsWatchAliveAcrossPodsToServicesPaneSwitch() async throws {
    let (path, fd) = try TestSocket.bindUnix(prefix: "kat-k8s-switch")
    let requests = LockedBox<[String]>([])
    let podWatchReady = LockedBox<Bool>(false)
    let sendPodEvent = DispatchSemaphore(value: 0)
    let svcWatchClosed = LockedBox<Bool>(false)
    let stop = DispatchSemaphore(value: 0)

    Thread {
        defer {
            close(fd)
            unlink(path)
        }
        // Accept connections and handle pods/services concurrently on per-stream helper threads.
        for _ in 0..<4 {
            let c = TestSocket.acceptClient(fd, timeout: 5)
            guard c >= 0 else { break }
            let target = requestTarget(TestSocket.readHTTPRequest(c))
            requests.withLock { $0.append(target) }
            if target == "/api/v1/pods" {
                let body = "{\"kind\":\"PodList\",\"metadata\":{\"resourceVersion\":\"1\"},\"items\":[\(podJSON(name: "p1", uid: "u1"))]}"
                TestSocket.writeAll(c, httpJSON(body: body))
                close(c)
            } else if target.hasPrefix("/api/v1/pods?watch=1") {
                TestSocket.writeAll(c, chunkedHead)
                podWatchReady.withLock { $0 = true }
                Thread {
                    defer { close(c) }
                    if sendPodEvent.wait(timeout: .now() + 5) == .success {
                        let ev = "{\"type\":\"ADDED\",\"object\":\(podJSON(name: "p2", uid: "u2", resourceVersion: "2"))}\n"
                        TestSocket.writeAll(c, httpChunk(ev))
                    }
                    _ = stop.wait(timeout: .now() + 5)
                }.start()
            } else if target == "/api/v1/services" {
                let body = "{\"kind\":\"ServiceList\",\"metadata\":{\"resourceVersion\":\"10\"},\"items\":[\(serviceJSON(name: "svc1", uid: "s1"))]}"
                TestSocket.writeAll(c, httpJSON(body: body))
                close(c)
            } else if target.hasPrefix("/api/v1/services?watch=1") {
                TestSocket.writeAll(c, chunkedHead)
                Thread {
                    defer { close(c) }
                    let res = TestSocket.waitForPeerClose(c, timeout: 5)
                    svcWatchClosed.withLock { $0 = res.peerClosed }
                }.start()
            } else {
                close(c)
            }
        }
        _ = stop.wait(timeout: .now() + 5)
    }.start()
    defer {
        sendPodEvent.signal()
        stop.signal()
    }

    let store = K8sStore(config: fastWatchConfig())
    store.follow(k8sRunningStatus(proxySocket: path))
    store.interest = [.pods]

    #expect(await waitForStore(store) { $0.loaded.contains(.pods) })
    #expect(await waitUntil { podWatchReady.current })

    // Simulate `MainWindow.show` switching PodsPane -> ServicesPane in the same turn.
    store.interest.remove(.pods)
    store.interest.formUnion([.services, .pods])

    #expect(await waitForStore(store) { $0.loaded.contains(.services) })

    // Sending a pod event on the ORIGINAL pods watch stream still arrives!
    sendPodEvent.signal()
    #expect(await waitForStore(store) { $0.pod("default/p2") != nil })

    // Switching back ServicesPane -> PodsPane closes the services watch without touching pods.
    store.interest.subtract([.services, .pods])
    store.interest.insert(.pods)

    #expect(await waitUntil(timeout: 3) { svcWatchClosed.current })

    // Pods was LISTed and watched only once across both tab switches.
    let recorded = requests.current
    #expect(recorded.filter { $0 == "/api/v1/pods" }.count == 1)
    #expect(recorded.filter { $0.hasPrefix("/api/v1/pods?watch=1") }.count == 1)
    #expect(recorded.filter { $0 == "/api/v1/services" }.count == 1)
    #expect(recorded.filter { $0.hasPrefix("/api/v1/services?watch=1") }.count == 1)

    store.interest = []
}

@Test @MainActor func storePerformDoesNotRelistWhileWatchIsActive() async throws {
    let (path, fd) = try TestSocket.bindUnix(prefix: "kat-k8s-perf")
    let requests = LockedBox<[String]>([])
    let watchReady = LockedBox<Bool>(false)
    let stop = DispatchSemaphore(value: 0)

    Thread {
        defer {
            close(fd)
            unlink(path)
        }
        var watchFD: Int32 = -1
        defer { if watchFD >= 0 { close(watchFD) } }

        for _ in 0..<3 {
            let c = TestSocket.acceptClient(fd, timeout: 5)
            guard c >= 0 else { break }
            let raw = TestSocket.readHTTPRequest(c)
            let target = requestTarget(raw)
            requests.withLock { $0.append(target) }
            if raw.hasPrefix("DELETE ") {
                TestSocket.writeAll(c, httpJSON(body: #"{"status":"Success"}"#))
                close(c)
                // Deliver DELETED over the active watch stream.
                if watchFD >= 0 {
                    let ev = "{\"type\":\"DELETED\",\"object\":\(podJSON(name: "web", uid: "u1", resourceVersion: "5"))}\n"
                    TestSocket.writeAll(watchFD, httpChunk(ev))
                }
            } else if target == "/api/v1/pods" {
                let body = "{\"kind\":\"PodList\",\"metadata\":{\"resourceVersion\":\"4\"},\"items\":[\(podJSON(name: "web", uid: "u1"))]}"
                TestSocket.writeAll(c, httpJSON(body: body))
                close(c)
            } else if target.hasPrefix("/api/v1/pods?watch=1") {
                watchFD = c
                TestSocket.writeAll(c, chunkedHead)
                watchReady.withLock { $0 = true }
            } else {
                close(c)
            }
        }
        _ = stop.wait(timeout: .now() + 5)
    }.start()
    defer { stop.signal() }

    let store = K8sStore(config: fastWatchConfig())
    store.follow(k8sRunningStatus(proxySocket: path))
    store.interest = [.pods]

    #expect(await waitForStore(store) { $0.pod("default/web") != nil })
    #expect(await waitUntil { watchReady.current })

    store.perform("Couldn’t delete web") { try $0.deletePod(namespace: "default", name: "web") }

    #expect(await waitForStore(store) { $0.pods.isEmpty })
    try? await Task.sleep(for: .milliseconds(80))

    // Only the initial LIST, the watch, and the DELETE — no post-delete re-LIST.
    let recorded = requests.current
    #expect(recorded.filter { $0 == "/api/v1/pods" }.count == 1)
    #expect(recorded.contains("/api/v1/namespaces/default/pods/web"))

    store.interest = []
}
