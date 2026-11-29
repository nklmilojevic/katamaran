import AppKit
import Testing
@testable import KatamaranApp

// MARK: Fixtures

/// What `GET /api/v1/pods` returned from k3s, trimmed: a ready nginx pod, a
/// crash-looping one, and coredns in kube-system.
private let podsJSON = """
{"kind":"PodList","apiVersion":"v1","metadata":{"resourceVersion":"912"},"items":[
 {"metadata":{"name":"web-7d4b9c8f5-abcde","namespace":"default","uid":"u1",
   "creationTimestamp":"2026-11-22T10:00:00Z","labels":{"app":"web","pod-template-hash":"7d4b9c8f5"},
   "ownerReferences":[{"apiVersion":"apps/v1","kind":"ReplicaSet","name":"web-7d4b9c8f5","uid":"r1","controller":true}]},
  "spec":{"nodeName":"katamaran","containers":[{"name":"nginx","image":"nginx:alpine","ports":[{"containerPort":80,"protocol":"TCP"}]}]},
  "status":{"phase":"Running","podIP":"10.42.0.9","startTime":"2026-11-22T10:00:00Z",
   "containerStatuses":[{"name":"nginx","ready":true,"restartCount":0,"image":"docker.io/library/nginx:alpine",
     "state":{"running":{"startedAt":"2026-11-22T10:00:02Z"}}}]}},
 {"metadata":{"name":"crashy","namespace":"default","uid":"u2","creationTimestamp":"2026-11-22T11:00:00Z"},
  "spec":{"containers":[{"name":"app","image":"busybox"},{"name":"sidecar","image":"busybox"}]},
  "status":{"phase":"Running","containerStatuses":[
     {"name":"app","ready":false,"restartCount":4,"state":{"waiting":{"reason":"CrashLoopBackOff","message":"back-off"}},
      "lastState":{"terminated":{"exitCode":1,"reason":"Error"}}},
     {"name":"sidecar","ready":true,"restartCount":1,"state":{"running":{}}}]}},
 {"metadata":{"name":"coredns-5d78c9869d-x","namespace":"kube-system","uid":"u3","creationTimestamp":"2026-11-22T09:00:00Z"},
  "spec":{"containers":[{"name":"coredns","image":"rancher/mirrored-coredns-coredns:1.12.1"}]},
  "status":{"phase":"Running","containerStatuses":[{"name":"coredns","ready":true,"restartCount":0,"state":{"running":{}}}]}}
]}
"""

private let servicesJSON = """
{"kind":"ServiceList","apiVersion":"v1","items":[
 {"metadata":{"name":"kubernetes","namespace":"default","creationTimestamp":"2026-11-22T09:00:00Z"},
  "spec":{"type":"ClusterIP","clusterIP":"10.43.0.1","ports":[{"name":"https","protocol":"TCP","port":443,"targetPort":6443}]}},
 {"metadata":{"name":"web","namespace":"default","creationTimestamp":"2026-11-22T10:00:05Z"},
  "spec":{"type":"LoadBalancer","clusterIP":"10.43.12.7","selector":{"app":"web"},
   "ports":[{"protocol":"TCP","port":8080,"targetPort":80,"nodePort":31234},
            {"name":"metrics","protocol":"UDP","port":9000,"targetPort":"metrics","nodePort":31000}]},
  "status":{"loadBalancer":{"ingress":[{"ip":"192.168.5.15","ipMode":"VIP"}]}}},
 {"metadata":{"name":"api","namespace":"shop"},
  "spec":{"type":"NodePort","ports":[{"protocol":"TCP","port":80,"targetPort":"http","nodePort":30080}]}}
]}
"""

private func decodePods() throws -> [K8sPod] {
    try JSONDecoder().decode(K8sList<K8sPod>.self, from: Data(podsJSON.utf8)).items
}

private func decodeServices() throws -> [K8sService] {
    try JSONDecoder().decode(K8sList<K8sService>.self, from: Data(servicesJSON.utf8)).items
}

private func row(_ key: String, _ title: String) -> ResourceRow {
    ResourceRow(key: key, title: title, subtitle: "", symbol: "cube.fill", tint: .systemBlue, inUse: true, deletable: true)
}

private func ns(_ key: String) -> String { String(key.split(separator: "/").first ?? "") }

// MARK: Pods

@Test func podsDecodeAndSummarizeLikeKubectl() throws {
    let pods = try decodePods()
    #expect(pods.count == 3)
    let web = pods[0]
    #expect(web.key == "default/web-7d4b9c8f5-abcde")
    #expect(web.displayStatus == "Running")
    #expect(web.readyCount == 1 && web.containerCount == 1)
    #expect(web.health == .running)
    #expect(web.owner?.kind == "ReplicaSet")
    #expect(web.status?.podIP == "10.42.0.9")

    let crashy = pods[1]
    #expect(crashy.displayStatus == "CrashLoopBackOff")
    #expect(crashy.restarts == 5)
    #expect(crashy.readyCount == 1 && crashy.containerCount == 2)
    #expect(crashy.health == .failed)
    #expect(crashy.containerNames == ["app", "sidecar"])
    #expect(crashy.owner == nil)
}

@Test func podStatusCoversTerminatingAndPending() throws {
    var pod = try decodePods()[0]
    pod.metadata.deletionTimestamp = "2026-11-22T12:00:00Z"
    #expect(pod.displayStatus == "Terminating")
    #expect(pod.health == .transitional)

    var pending = try decodePods()[0]
    pending.status = K8sPod.Status(phase: "Pending", containerStatuses: [
        K8sPod.ContainerStatus(name: "nginx", ready: false, restartCount: 0,
                               state: K8sPod.State(waiting: .init(reason: "ContainerCreating"))),
    ])
    #expect(pending.displayStatus == "ContainerCreating")
    #expect(pending.health == .transitional)

    var done = try decodePods()[0]
    done.status = K8sPod.Status(phase: "Succeeded", containerStatuses: [
        K8sPod.ContainerStatus(name: "nginx", ready: false, restartCount: 0,
                               state: K8sPod.State(terminated: .init(reason: "Completed", exitCode: 0))),
    ])
    #expect(done.displayStatus == "Succeeded")
    #expect(done.health == .stopped)
}

@Test func podSubtitleShowsStatusReadinessRestartsAndAge() throws {
    let pods = try decodePods()
    let now = parseDockerDate("2026-11-22T12:00:00Z")!
    #expect(K8sGrouping.podSubtitle(pods[0], now: now) == "Running · 1/1 · 2h")
    #expect(K8sGrouping.podSubtitle(pods[1], now: now) == "CrashLoopBackOff · 1/2 · 5 restarts · 1h")
}

@Test func compactAgeMatchesKubectlUnits() {
    let now = Date(timeIntervalSince1970: 1_000_000)
    #expect(compactAge(now.addingTimeInterval(-45), now: now) == "45s")
    #expect(compactAge(now.addingTimeInterval(-600), now: now) == "10m")
    #expect(compactAge(now.addingTimeInterval(-7200), now: now) == "2h")
    #expect(compactAge(now.addingTimeInterval(-3 * 86400), now: now) == "3d")
    #expect(compactAge(now.addingTimeInterval(30), now: now) == "0s")
    #expect(compactAge(nil) == "-")
}

// MARK: Services

@Test func servicesDecodeIntOrStringPortsAndLocalPorts() throws {
    let svcs = try decodeServices()
    #expect(svcs.count == 3)
    #expect(svcs[0].type == "ClusterIP")
    #expect(svcs[0].localPorts.isEmpty)
    #expect(svcs[0].portsLabel == "443/TCP")

    let web = svcs[1]
    #expect(web.ports[0].targetPort == .int(80))
    #expect(web.ports[1].targetPort == .string("metrics"))
    #expect(web.portsLabel == "8080:31234/TCP, 9000:31000/UDP")
    // The LoadBalancer's port and its node port, TCP only: UDP isn't forwarded.
    #expect(web.localPorts == [8080, 31234])
    #expect(K8sGrouping.serviceSubtitle(web) == "LoadBalancer · 8080:31234/TCP, 9000:31000/UDP")

    let api = svcs[2]
    #expect(api.localPorts == [30080])
    #expect(api.spec?.clusterIP == nil)
}

// MARK: Grouping and filtering

@Test func rowsGroupByNamespaceWithDefaultFirst() {
    let rows = [row("shop/api", "api"), row("default/web", "web"), row("apps/b", "B"), row("apps/a", "a")]
    let groups = K8sGrouping.byNamespace(rows, query: "", namespace: ns, search: { [$0.title] })
    #expect(groups.map(\.title) == ["default", "apps", "shop"])
    #expect(groups[1].rows.map(\.title) == ["a", "B"])
}

@Test func searchFiltersRowsAndDropsEmptyNamespaces() {
    let rows = [row("shop/api", "api"), row("default/web", "web")]
    let groups = K8sGrouping.byNamespace(rows, query: " SHOP ", namespace: ns, search: { [$0.title, ns($0.key)] })
    #expect(groups.map(\.title) == ["shop"])
}

@Test func systemNamespacesAreRecognized() {
    #expect(K8sNamespaces.isSystem("kube-system"))
    #expect(K8sNamespaces.isSystem("kube-node-lease"))
    #expect(!K8sNamespaces.isSystem("default"))
    #expect(!K8sNamespaces.isSystem("kube-flannel-custom"))
}

// MARK: Empty states

private func status(_ state: String, enabled: Bool = true, error: String? = nil) -> K8sStatus {
    K8sStatus(enabled: enabled, state: state, installed: true, error: error)
}

@Test func blockedStatesFollowTheVMAndCluster() {
    #expect(K8sGrouping.blocked(phase: .stopped, busy: false, k8s: nil, connected: false, loaded: false, loadError: nil)?.action == "Start")
    #expect(K8sGrouping.blocked(phase: .running, busy: false, k8s: status("stopped", enabled: false),
                                connected: false, loaded: false, loadError: nil)?.action == "Turn On")
    let starting = K8sGrouping.blocked(phase: .running, busy: false, k8s: status("starting"),
                                       connected: false, loaded: false, loadError: nil)
    #expect(starting?.busy == true && starting?.action == nil)
    let failed = K8sGrouping.blocked(phase: .running, busy: false, k8s: status("failed", error: "k3s exited"),
                                     connected: false, loaded: false, loadError: nil)
    #expect(failed?.action == "Try Again" && failed?.message == "k3s exited")
    // Running and fetched: the list shows.
    #expect(K8sGrouping.blocked(phase: .running, busy: false, k8s: status("running"),
                                connected: true, loaded: true, loadError: nil) == nil)
    // Running but the first fetch failed: recoverable error with Try Again.
    let failedConnect = K8sGrouping.blocked(phase: .running, busy: false, k8s: status("running"),
                                            connected: true, loaded: false, loadError: "connection refused")
    #expect(failedConnect?.busy == false && failedConnect?.action == "Try Again" && failedConnect?.message == "connection refused")
    // Running and first fetch still in flight: connecting spinner.
    let connecting = K8sGrouping.blocked(phase: .running, busy: false, k8s: status("running"),
                                         connected: true, loaded: false, loadError: nil)
    #expect(connecting?.busy == true && connecting?.action == nil)
    // A later failed poll keeps the last list rather than blanking it.
    #expect(K8sGrouping.blocked(phase: .running, busy: false, k8s: status("running"),
                                connected: true, loaded: true, loadError: "timeout") == nil)
}

@Test func daemonStatusDecodesProxySocket() throws {
    let json = #"{"enabled":true,"state":"running","installed":true,"api_port":6443,"proxy_socket":"/Users/x/.katamaran/run/k8s-proxy.sock","context":"katamaran"}"#
    let s = try JSONDecoder().decode(K8sStatus.self, from: Data(json.utf8))
    #expect(s.proxySocket == "/Users/x/.katamaran/run/k8s-proxy.sock")
    #expect(s.apiPort == 6443)
}

// MARK: HTTP

@Test func kubernetesRequestsUseLocalhostHostHeader() throws {
    let head = try DockerClient.head("DELETE", "/api/v1/namespaces/default/pods/web", host: K8sClient.host)
    #expect(head.hasPrefix("DELETE /api/v1/namespaces/default/pods/web HTTP/1.1\r\nHost: localhost\r\n"))
    #expect(try DockerClient.head("GET", "/_ping").contains("Host: docker\r\n"))
}

@Test func logPathEncodesNamesAndContainer() throws {
    #expect(try K8sClient.logPath(namespace: "default", pod: "web-1", container: nil, tail: 10)
        == "/api/v1/namespaces/default/pods/web-1/log?follow=true&tailLines=10")
    #expect(try K8sClient.logPath(namespace: "a b", pod: "p", container: "c/d", tail: 5)
        == "/api/v1/namespaces/a%20b/pods/p/log?follow=true&tailLines=5&container=c%2Fd")
}

@Test func apiErrorsUseTheStatusMessage() {
    let body = Data(#"{"kind":"Status","status":"Failure","message":"pods \"x\" not found","code":404}"#.utf8)
    if case .protocolError(let m) = K8sClient.failure(404, body) { #expect(m == "pods \"x\" not found") } else { Issue.record("wrong error") }
    if case .protocolError(let m) = K8sClient.failure(502, Data()) { #expect(m == "Kubernetes answered HTTP 502") } else { Issue.record("wrong error") }
}

@Test func podEdgeCasesHandleNilExitCodeFailureReasonsAndControllerOwner() throws {
    var pod = try decodePods()[0]
    pod.metadata.ownerReferences = [
        .init(kind: "CustomOwner", name: "first", controller: false),
        .init(kind: "StatefulSet", name: "web", controller: true),
    ]
    #expect(pod.owner?.kind == "StatefulSet")

    // Terminated with omitted exitCode (0) is not an error.
    pod.status = K8sPod.Status(phase: "Succeeded", containerStatuses: [
        K8sPod.ContainerStatus(name: "nginx", ready: false, restartCount: 0,
                               state: K8sPod.State(terminated: .init(reason: "Completed", exitCode: nil))),
    ])
    #expect(pod.displayStatus == "Succeeded")
    #expect(pod.health == .stopped)

    // CreateContainerConfigError and InvalidImageName mark health failed.
    pod.status = K8sPod.Status(phase: "Pending", containerStatuses: [
        K8sPod.ContainerStatus(name: "nginx", ready: false, restartCount: 0,
                               state: K8sPod.State(waiting: .init(reason: "CreateContainerConfigError"))),
    ])
    #expect(pod.displayStatus == "CreateContainerConfigError")
    #expect(pod.health == .failed)

    pod.status = K8sPod.Status(phase: "Running", containerStatuses: [
        K8sPod.ContainerStatus(name: "nginx", ready: false, restartCount: 0,
                               state: K8sPod.State(waiting: .init(reason: "InvalidImageName"))),
    ])
    #expect(pod.health == .failed)
}

@Test func servicesIgnoreZeroPortsAndMatchTCPCaseInsensitively() {
    let svc = K8sService(
        metadata: K8sMeta(name: "lb", namespace: "default"),
        spec: .init(type: "LoadBalancer", ports: [
            .init(port: 80, nodePort: 0, protocol: "tcp"),
            .init(port: 0, nodePort: 30080, protocol: ""),
        ])
    )
    #expect(svc.portsLabel == "80/tcp, 0:30080/TCP")
    #expect(svc.localPorts == [80, 30080])
}

@Test func blockedFailedStateDoesNotSpinWithoutErrorOrEnabled() {
    let noErr = K8sGrouping.blocked(phase: .running, busy: false, k8s: status("failed", enabled: true, error: nil),
                                    connected: false, loaded: false, loadError: nil)
    #expect(noErr?.action == "Try Again" && noErr?.busy == false)

    let disabledFailed = K8sGrouping.blocked(phase: .running, busy: false, k8s: status("failed", enabled: false, error: "boom"),
                                             connected: false, loaded: false, loadError: nil)
    #expect(disabledFailed?.action == "Try Again" && disabledFailed?.message == "boom")
}

@Test func segmentEncodesNonASCII() throws {
    #expect(try K8sClient.segment("café") == "caf%C3%A9")
    for bad in ["", ".", "..", "a\0b", "x\ny"] {
        #expect(throws: SocketError.self) { _ = try K8sClient.segment(bad) }
        #expect(throws: SocketError.self) { _ = try K8sClient.logPath(namespace: bad, pod: "p", container: nil) }
    }
}

@Test func k8sLogStreamHandlesContentLengthKeepAliveAndServiceName() async throws {
    let clock = ContinuousClock()
    let callbackQueue = DispatchQueue(label: "katamaran.test.k8s-keepalive")

    // Completed pod logs returned with Content-Length on a keep-alive socket finish promptly.
    let body = "line1\nline2"
    let (p1, close1) = try TestSocket.serveKeepAlive(
        prefix: "kat-k8s",
        response: "HTTP/1.1 200 OK\r\nContent-Length: \(body.utf8.count)\r\n\r\n\(body)"
    )
    let t0 = clock.now
    let s1 = DockerStream(
        socketPath: p1,
        path: "/log",
        host: K8sClient.host,
        service: "Kubernetes",
        callbackQueue: callbackQueue
    )
    let (collected, err1): (Data, Error?) = await withCheckedContinuation { cont in
        var data = Data()
        s1.onData = { data.append($0) }
        s1.onEnd = { cont.resume(returning: (data, $0)) }
        s1.start()
    }
    let elapsed1 = t0.duration(to: clock.now)
    try #require(err1 == nil)
    try #require(String(decoding: collected, as: UTF8.self) == body)
    let peer1 = try #require(await close1.first(where: { _ in true }))
    #expect(peer1.peerClosed)
    #expect(peer1.elapsed < .seconds(3.5))
    #expect(elapsed1 < .seconds(3.5))

    // Non-JSON error from Kubernetes stream attributes the error to Kubernetes, not Docker.
    let (p2, close2) = try TestSocket.serveKeepAlive(
        prefix: "kat-k8s",
        response: "HTTP/1.1 502 Bad Gateway\r\nContent-Length: 0\r\n\r\n",
        holdTimeout: 6
    )
    let t1 = clock.now
    let s2 = DockerStream(
        socketPath: p2,
        path: "/log",
        host: K8sClient.host,
        service: "Kubernetes",
        callbackQueue: callbackQueue,
        errorBodyTimeout: 5
    )
    let msg2: String? = await withCheckedContinuation { cont in
        s2.onEnd = { cont.resume(returning: $0?.localizedDescription) }
        s2.start()
    }
    let elapsed2 = t1.duration(to: clock.now)
    try #require(msg2 == "Kubernetes answered HTTP 502")
    let peer2 = try #require(await close2.first(where: { _ in true }))
    #expect(peer2.peerClosed)
    #expect(peer2.elapsed < .seconds(3.5))
    #expect(elapsed2 < .seconds(3.5))
}

private func runningDaemonStatus(proxySocket: String) -> DaemonStatus {
    DaemonStatus(
        state: "running",
        error: nil,
        since_ms: 0,
        uptime_s: 10,
        daemon: DaemonInfo(pid: 1, home: "/tmp", launchd_label: nil),
        versions: Versions(katamaran: "0.5.0", protocol: 1, kernel: nil),
        config: Config(cpus: 2, memory_mib: 2048, mount: false, mount_path: nil, launch_at_login: false, kubernetes: true),
        vm: nil,
        usage: nil,
        docker: DockerInfo(state: "ready", socket: "/tmp/docker.sock"),
        k8s: K8sStatus(enabled: true, state: "running", installed: true, proxySocket: proxySocket),
        mount: MountInfo(enabled: false, path: nil, mounted: false, error: nil),
        ports: []
    )
}

@Test @MainActor func storeFetchesServicesIndependentlyWhenPodsFail() async throws {
    let (path, fd) = try TestSocket.bindUnix(prefix: "kat-k8s-indep")

    let stop = DispatchSemaphore(value: 0)
    Thread {
        for _ in 0..<2 {
            let c = TestSocket.acceptClient(fd)
            if c < 0 { break }
            let req = TestSocket.readHTTPRequest(c)
            let resp: String
            if req.contains("GET /api/v1/pods ") {
                let err = #"{"message":"pods unavailable"}"#
                resp = "HTTP/1.1 500 Internal Server Error\r\nContent-Length: \(err.utf8.count)\r\nConnection: close\r\n\r\n\(err)"
            } else {
                resp = "HTTP/1.1 200 OK\r\nContent-Length: \(servicesJSON.utf8.count)\r\nConnection: close\r\n\r\n\(servicesJSON)"
            }
            TestSocket.writeAll(c, resp)
            close(c)
        }
        _ = stop.wait(timeout: .now() + 5)
        close(fd)
        unlink(path)
    }.start()
    defer { stop.signal() }

    let store = K8sStore()
    store.follow(runningDaemonStatus(proxySocket: path))
    let loaded: Bool = await withCheckedContinuation { cont in
        var done = false
        store.observe { s in
            if !done && s.loaded.contains(.services) && s.loadError(for: .pods) != nil {
                done = true
                cont.resume(returning: true)
            }
        }
        store.interest = [.pods, .services]
    }
    #expect(loaded)
    #expect(store.services.count == 3)
    #expect(store.loadError(for: .services) == nil)
    #expect(store.loadError(for: .pods) == "pods unavailable")
    #expect(!store.loaded.contains(.pods))
    store.interest = []
}

@Test @MainActor func podLogsReconnectsWhenPodUIDOrRestartCountChanges() async throws {
    let (path, fd) = try TestSocket.bindUnix(prefix: "kat-k8s-uid")

    var acceptedContinuation: AsyncStream<Void>.Continuation!
    let acceptedStream = AsyncStream<Void> { acceptedContinuation = $0 }
    let release = DispatchSemaphore(value: 0)
    Thread {
        var conns: [Int32] = []
        for _ in 0..<3 {
            let c = TestSocket.acceptClient(fd)
            if c < 0 { break }
            _ = TestSocket.readHTTPRequest(c)
            // Keep the chunked stream open so we verify cancellation & reconnect while active.
            let resp = "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n3\r\nhi\n\r\n"
            TestSocket.writeAll(c, resp)
            conns.append(c)
            acceptedContinuation.yield()
        }
        acceptedContinuation.finish()
        _ = release.wait(timeout: .now() + 5)
        for c in conns { close(c) }
        close(fd)
        unlink(path)
    }.start()
    defer { release.signal() }

    var iterator = acceptedStream.makeAsyncIterator()
    func awaitAccepted() async -> Bool {
        await withTaskGroup(of: Bool.self) { group in
            group.addTask {
                await iterator.next() != nil
            }
            group.addTask {
                try? await Task.sleep(for: .seconds(3))
                return false
            }
            let first = await group.next() ?? false
            group.cancelAll()
            return first
        }
    }

    let store = K8sStore()
    store.follow(runningDaemonStatus(proxySocket: path))
    let logs = PodLogsView(store: store)
    var pod = try decodePods()[0]
    logs.setActive(true)
    logs.show(pod)
    #expect(await awaitAccepted())

    // Same namespace/name, 0 restarts, new UID (replaced pod) -> reconnects while old stream is open.
    pod.metadata.uid = "u1-replacement"
    logs.show(pod)
    #expect(await awaitAccepted())

    // Same UID, container restarted -> reconnects while old stream is open.
    pod.status?.containerStatuses?[0].restartCount = 1
    logs.show(pod)
    #expect(await awaitAccepted())

    logs.setActive(false)
}

@Test func daemonClientCallNotifiedRefreshesIdleTimeoutAndEnforcesSilenceTimeout() throws {
    // 1. Progress notifications arriving every 0.25s over 0.75s exceed idleTimeout (0.6s)
    //    in total wall time, yet succeed because each notification refreshes the idle timeout.
    let (p1, fd1) = try TestSocket.bindUnix(prefix: "kat-rpc", backlog: 4)
    Thread {
        let c = TestSocket.acceptClient(fd1)
        if c >= 0 {
            _ = TestSocket.readLine(c)
            let notes = [
                "{\"jsonrpc\":\"2.0\",\"method\":\"k8s.progress\",\"params\":{\"message\":\"step 1\"}}\n",
                "{\"jsonrpc\":\"2.0\",\"method\":\"k8s.progress\",\"params\":{\"message\":\"step 2\"}}\n",
                "{\"jsonrpc\":\"2.0\",\"method\":\"k8s.progress\",\"params\":{\"message\":\"step 3\"}}\n",
            ]
            for n in notes {
                Thread.sleep(forTimeInterval: 0.25)
                TestSocket.writeAll(c, n)
            }
            // Send a final notification + terminal response in the same write chunk.
            let tail = "{\"jsonrpc\":\"2.0\",\"method\":\"k8s.progress\",\"params\":{\"message\":\"step 4\"}}\n{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{\"ok\":true}}\n"
            TestSocket.writeAll(c, tail)
            close(c)
        }
        close(fd1)
        unlink(p1)
    }.start()

    var received: [String] = []
    let result = try DaemonClient(socketPath: p1).callNotified("k8s.reset_images", idleTimeout: 0.6) { method, params in
        if method == "k8s.progress", let dict = params as? [String: Any], let msg = dict["message"] as? String {
            received.append(msg)
        }
    }
    #expect(received == ["step 1", "step 2", "step 3", "step 4"])
    #expect(String(decoding: result, as: UTF8.self).contains("\"ok\":true"))

    // 2. Going completely silent past idleTimeout throws a timeout error.
    let (p2, fd2) = try TestSocket.bindUnix(prefix: "kat-rpc", backlog: 4)
    let release = DispatchSemaphore(value: 0)
    Thread {
        let c = TestSocket.acceptClient(fd2)
        if c >= 0 {
            _ = TestSocket.readLine(c)
            _ = release.wait(timeout: .now() + 3)
            close(c)
        }
        close(fd2)
        unlink(p2)
    }.start()
    defer { release.signal() }

    do {
        _ = try DaemonClient(socketPath: p2).callNotified("k8s.reset_images", idleTimeout: 0.25)
        Issue.record("expected idle timeout")
    } catch SocketError.io(let code) {
        #expect(code == ETIMEDOUT)
    }
}

@Test func daemonClientCallEnforcesMaxLineMismatchedIDAndNotifications() throws {
    // 1. Skips blank lines and unsolicited notifications, verifies respId == 1.
    let (p1, fd1) = try TestSocket.bindUnix(prefix: "kat-rpc-call", backlog: 4)
    Thread {
        let c = TestSocket.acceptClient(fd1)
        if c >= 0 {
            _ = TestSocket.readLine(c)
            TestSocket.writeAll(c, "\n   \r\n{\"jsonrpc\":\"2.0\",\"method\":\"note\",\"params\":{}}\n{\"jsonrpc\":\"2.0\",\"id\":99,\"result\":{\"wrong\":true}}\n")
            close(c)
        }
        close(fd1)
        unlink(p1)
    }.start()
    do {
        _ = try DaemonClient(socketPath: p1).call("status", timeout: 2)
        Issue.record("expected mismatched response id error")
    } catch SocketError.protocolError(let msg) {
        #expect(msg == "mismatched response id")
    }

    // 2. Enforces 1 MiB max line cap.
    let (p2, fd2) = try TestSocket.bindUnix(prefix: "kat-rpc-cap", backlog: 4)
    Thread {
        let c = TestSocket.acceptClient(fd2)
        if c >= 0 {
            _ = TestSocket.readLine(c)
            let huge = Data(repeating: UInt8(ascii: "x"), count: (1 << 20) + 1024)
            _ = TestSocket.writeAll(c, huge)
            close(c)
        }
        close(fd2)
        unlink(p2)
    }.start()
    do {
        _ = try DaemonClient(socketPath: p2).call("status", timeout: 2)
        Issue.record("expected response line too long error")
    } catch SocketError.protocolError(let msg) {
        #expect(msg == "response line too long")
    }

    // 3. Trickling server (sub-timeout chunks without newline) hits overall deadline with ETIMEDOUT.
    let (p3, fd3) = try TestSocket.bindUnix(prefix: "kat-rpc-trickle", backlog: 4)
    let stopTrickle = DispatchSemaphore(value: 0)
    Thread {
        let c = TestSocket.acceptClient(fd3)
        if c >= 0 {
            _ = TestSocket.readLine(c)
            for _ in 0..<40 {
                if !TestSocket.writeAll(c, Data([0x20])) { break }
                if stopTrickle.wait(timeout: .now() + 0.05) == .success { break }
            }
            close(c)
        }
        close(fd3)
        unlink(p3)
    }.start()
    defer { stopTrickle.signal() }
    do {
        _ = try DaemonClient(socketPath: p3).call("status", timeout: 0.35)
        Issue.record("expected overall deadline timeout")
    } catch SocketError.io(let code) {
        #expect(code == ETIMEDOUT)
    }
}

@Test @MainActor func appModelK8sResetSelectsDistinctMethodAndAwaitsProgress() async throws {
    let (path, fd) = try TestSocket.bindUnix(prefix: "kat-app-reset")

    final class Recorder: @unchecked Sendable {
        let lock = NSLock()
        var methods: [String] = []
        func record(_ m: String) {
            lock.lock()
            methods.append(m)
            lock.unlock()
        }
        var snapshot: [String] {
            lock.lock()
            defer { lock.unlock() }
            return methods
        }
    }
    let recorder = Recorder()

    // Serve 4 reset calls:
    //   1. k8s.reset (plain, new daemon) -> progress notifications exceeding idleTimeout + ok
    //   2. k8s.reset (plain, pre-feature daemon ignoring params) -> ok without notifications
    //   3. k8s.reset_images (compatible daemon) -> progress + ok
    //   4. k8s.reset_images (pre-feature daemon) -> METHOD_NOT_FOUND (-32601)
    let stop = DispatchSemaphore(value: 0)
    Thread {
        var plainResetCalls = 0
        var resetImagesCalls = 0
        for _ in 0..<4 {
            let c = TestSocket.acceptClient(fd)
            if c < 0 { break }
            let line = TestSocket.readLine(c)
            let obj = (try? JSONSerialization.jsonObject(with: line)) as? [String: Any]
            let method = obj?["method"] as? String ?? ""
            let params = obj?["params"] as? [String: Any]
            recorder.record(method)
            if method == "k8s.reset" {
                plainResetCalls += 1
                #expect(params?["progress"] as? Bool == true)
                if plainResetCalls == 1 {
                    for i in 1...3 {
                        Thread.sleep(forTimeInterval: 0.3)
                        let note = "{\"jsonrpc\":\"2.0\",\"method\":\"k8s.progress\",\"params\":{\"message\":\"waiting \(i)\"}}\n"
                        TestSocket.writeAll(c, note)
                    }
                }
                TestSocket.writeAll(c, "{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":null}\n")
            } else if method == "k8s.reset_images" {
                resetImagesCalls += 1
                if resetImagesCalls == 1 {
                    for i in 1...3 {
                        Thread.sleep(forTimeInterval: 0.3)
                        let note = "{\"jsonrpc\":\"2.0\",\"method\":\"k8s.progress\",\"params\":{\"message\":\"gc \(i)\"}}\n"
                        TestSocket.writeAll(c, note)
                    }
                    TestSocket.writeAll(c, "{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":null}\n")
                } else {
                    TestSocket.writeAll(c, "{\"jsonrpc\":\"2.0\",\"id\":1,\"error\":{\"code\":-32601,\"message\":\"unknown method k8s.reset_images\"}}\n")
                }
            }
            close(c)
        }
        _ = stop.wait(timeout: .now() + 5)
        close(fd)
        unlink(path)
    }.start()
    defer { stop.signal() }

    let model = AppModel(daemon: DaemonClient(socketPath: path), startPolling: false)
    // Prevent post-action refresh() from opening extra connections on our mock socket.
    model.fake(nil)

    // Plain reset with progress notifications arriving over 0.9s succeeds with 0.8s idleTimeout.
    let okPlainNotified: Bool = await withCheckedContinuation { cont in
        model.k8sReset(images: false, idleTimeout: 0.8) { ok in cont.resume(returning: ok) }
    }
    #expect(okPlainNotified)
    #expect(model.lastError == nil)

    // Plain reset against a pre-feature daemon that ignores params and sends no notifications.
    let okPlainLegacy: Bool = await withCheckedContinuation { cont in
        model.k8sReset(images: false, idleTimeout: 0.8) { ok in cont.resume(returning: ok) }
    }
    #expect(okPlainLegacy)
    #expect(model.lastError == nil)

    let okImages: Bool = await withCheckedContinuation { cont in
        model.k8sReset(images: true, idleTimeout: 0.8) { ok in cont.resume(returning: ok) }
    }
    #expect(okImages)
    #expect(model.lastError == nil)

    let okOldDaemon: Bool = await withCheckedContinuation { cont in
        model.k8sReset(images: true, idleTimeout: 0.8) { ok in cont.resume(returning: ok) }
    }
    #expect(!okOldDaemon)
    #expect(model.lastError?.contains("unknown method k8s.reset_images") == true)

    #expect(recorder.snapshot == ["k8s.reset", "k8s.reset", "k8s.reset_images", "k8s.reset_images"])
}

@Test @MainActor func podLogsViewShowsErrorOnInvalidPodAndContainerNames() throws {
    let statusJSON = """
    {
      "state": "running",
      "since_ms": 0,
      "daemon": {"pid": 1, "home": "/tmp/k"},
      "versions": {"katamaran": "0.1.0", "protocol": 1},
      "config": {"cpus": 2, "memory_mib": 2048, "mount": false, "launch_at_login": false},
      "docker": {"state": "ready", "socket": "/tmp/d.sock"},
      "k8s": {"enabled": true, "state": "running", "installed": true, "proxy_socket": "/tmp/k8s.sock"},
      "mount": {"enabled": false, "mounted": false},
      "ports": []
    }
    """
    let daemonStatus = try JSONDecoder().decode(DaemonStatus.self, from: Data(statusJSON.utf8))
    let store = K8sStore()
    store.follow(daemonStatus)

    let badPodJSON = """
    {"metadata":{"name":"..","namespace":"default","uid":"u-bad"},
     "spec":{"containers":[{"name":"app","image":"busybox"}]}}
    """
    let badPod = try JSONDecoder().decode(K8sPod.self, from: Data(badPodJSON.utf8))
    let view = PodLogsView(store: store)
    view.show(badPod)
    view.setActive(true)
    #expect(view.renderedLogText == "- invalid path segment -\n")

    let badContainerJSON = """
    {"metadata":{"name":"web","namespace":"default","uid":"u-badc"},
     "spec":{"containers":[{"name":"..","image":"busybox"}]}}
    """
    let badContainerPod = try JSONDecoder().decode(K8sPod.self, from: Data(badContainerJSON.utf8))
    view.show(badContainerPod)
    #expect(view.renderedLogText == "- invalid path segment -\n")
}
