import AppKit

struct K8sListMeta: Decodable, Hashable, Sendable {
    var resourceVersion: String?
}

struct K8sList<T: Decodable>: Decodable {
    var metadata: K8sListMeta?
    var items: [T]
}

extension K8sList: Sendable where T: Sendable {}

protocol K8sResource: Decodable, Equatable, Sendable {
    var metadata: K8sMeta { get }
    var key: String { get }
}

struct K8sStatusError: Decodable, Hashable, Sendable {
    var code: Int?
    var reason: String?
    var message: String?

    var isExpired: Bool {
        code == 410 || reason == "Expired"
    }

    var displayMessage: String {
        if let message, !message.isEmpty { return message }
        if let reason, !reason.isEmpty { return reason }
        if let code { return "Kubernetes watch error (HTTP \(code))" }
        return "Kubernetes watch error"
    }
}

enum K8sWatchEvent<T: Decodable & Sendable>: Decodable, Sendable {
    case added(T, resourceVersion: String?)
    case modified(T, resourceVersion: String?)
    case deleted(T, resourceVersion: String?)
    case bookmark(resourceVersion: String?)
    case error(K8sStatusError)
    case unknown(String)

    private enum CodingKeys: String, CodingKey { case type, object }
    private struct MetadataCarrier: Decodable {
        var metadata: K8sListMeta?
    }

    init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        let type = try c.decode(String.self, forKey: .type)
        switch type {
        case "ADDED":
            let obj = try c.decode(T.self, forKey: .object)
            let rv = (try? c.decode(MetadataCarrier.self, forKey: .object))?.metadata?.resourceVersion
            self = .added(obj, resourceVersion: rv)
        case "MODIFIED":
            let obj = try c.decode(T.self, forKey: .object)
            let rv = (try? c.decode(MetadataCarrier.self, forKey: .object))?.metadata?.resourceVersion
            self = .modified(obj, resourceVersion: rv)
        case "DELETED":
            let obj = try c.decode(T.self, forKey: .object)
            let rv = (try? c.decode(MetadataCarrier.self, forKey: .object))?.metadata?.resourceVersion
            self = .deleted(obj, resourceVersion: rv)
        case "BOOKMARK":
            let rv = (try? c.decode(MetadataCarrier.self, forKey: .object))?.metadata?.resourceVersion
            self = .bookmark(resourceVersion: rv)
        case "ERROR":
            let status = try c.decode(K8sStatusError.self, forKey: .object)
            self = .error(status)
        default:
            self = .unknown(type)
        }
    }
}

struct K8sMeta: Decodable, Hashable, Sendable {
    var name: String
    var namespace: String?
    var uid: String?
    var creationTimestamp: String?
    var deletionTimestamp: String?
    var labels: [String: String]?
    var ownerReferences: [OwnerRef]?

    struct OwnerRef: Decodable, Hashable, Sendable {
        var kind: String
        var name: String
        var controller: Bool?
    }

    var created: Date? { creationTimestamp.flatMap(parseDockerDate) }
}

struct K8sPod: K8sResource, Hashable {
    var metadata: K8sMeta
    var spec: Spec?
    var status: Status?

    struct Spec: Decodable, Hashable, Sendable {
        var nodeName: String?
        var containers: [Container]?
    }

    struct Container: Decodable, Hashable, Sendable {
        var name: String
        var image: String?
    }

    struct Status: Decodable, Hashable, Sendable {
        var phase: String?
        var reason: String?
        var message: String?
        var podIP: String?
        var containerStatuses: [ContainerStatus]?
    }

    struct ContainerStatus: Decodable, Hashable, Sendable {
        var name: String
        var ready: Bool?
        var restartCount: Int?
        var image: String?
        var state: State?
    }

    struct State: Decodable, Hashable, Sendable {
        var waiting: Detail?
        var running: Running?
        var terminated: Detail?

        struct Detail: Decodable, Hashable, Sendable {
            var reason: String?
            var exitCode: Int?
        }

        struct Running: Decodable, Hashable, Sendable {
            var startedAt: String?
        }

        var label: String {
            if let w = waiting { return w.reason.flatMap { $0.isEmpty ? nil : $0 } ?? "Waiting" }
            if let t = terminated { return t.reason.flatMap { $0.isEmpty ? nil : $0 } ?? "Terminated" }
            if running != nil { return "Running" }
            return "Unknown"
        }
    }

    var name: String { metadata.name }
    var namespace: String { metadata.namespace ?? "default" }
    var key: String { "\(namespace)/\(name)" }
    var containerNames: [String] { (spec?.containers ?? []).map(\.name) }
    var statuses: [ContainerStatus] { status?.containerStatuses ?? [] }
    var readyCount: Int { statuses.filter { $0.ready == true }.count }
    var containerCount: Int { max(spec?.containers?.count ?? 0, statuses.count) }
    var restarts: Int { statuses.reduce(0) { $0 + ($1.restartCount ?? 0) } }
    var owner: K8sMeta.OwnerRef? {
        metadata.ownerReferences?.first(where: { $0.controller == true }) ?? metadata.ownerReferences?.first
    }

    var displayStatus: String {
        if metadata.deletionTimestamp != nil { return "Terminating" }
        if let r = statuses.lazy.compactMap({ $0.state?.waiting?.reason }).first(where: { !$0.isEmpty }) { return r }
        if let r = statuses.lazy.compactMap({ s -> String? in
            guard let t = s.state?.terminated, (t.exitCode ?? 0) != 0 else { return nil }
            return t.reason.flatMap { $0.isEmpty ? nil : $0 } ?? "Error"
        }).first { return r }
        if let r = status?.reason, !r.isEmpty { return r }
        return status?.phase ?? "Unknown"
    }

    private static func isFailureReason(_ s: String) -> Bool {
        s.contains("BackOff") || s.hasPrefix("Err") || s.hasPrefix("Invalid") || s.hasSuffix("Error") || s == "OOMKilled"
    }

    var health: ContainerHealth {
        if metadata.deletionTimestamp != nil { return .transitional }
        switch status?.phase {
        case "Succeeded": return .stopped
        case "Failed": return .failed
        case "Running":
            if Self.isFailureReason(displayStatus) { return .failed }
            return readyCount == containerCount ? .running : .transitional
        default:
            if Self.isFailureReason(displayStatus) { return .failed }
            return .transitional
        }
    }
}

struct K8sService: K8sResource, Hashable {
    var metadata: K8sMeta
    var spec: Spec?
    var status: Status?

    struct Spec: Decodable, Hashable, Sendable {
        var type: String?
        var clusterIP: String?
        var ports: [ServicePort]?
        var selector: [String: String]?
    }

    struct ServicePort: Decodable, Hashable, Sendable {
        var name: String?
        var port: Int
        var targetPort: IntOrString?
        var nodePort: Int?
        var `protocol`: String?
    }

    struct Status: Decodable, Hashable, Sendable {
        var loadBalancer: LoadBalancer?
        struct LoadBalancer: Decodable, Hashable, Sendable {
            var ingress: [Ingress]?
        }
        struct Ingress: Decodable, Hashable, Sendable {
            var ip: String?
            var hostname: String?
        }
    }

    var name: String { metadata.name }
    var namespace: String { metadata.namespace ?? "default" }
    var key: String { "\(namespace)/\(name)" }
    var type: String { spec?.type ?? "ClusterIP" }
    var ports: [ServicePort] { spec?.ports ?? [] }

    var portsLabel: String {
        ports.map { p in
            var s = "\(p.port)"
            if let n = p.nodePort, n > 0, type == "NodePort" || type == "LoadBalancer" { s += ":\(n)" }
            let proto = p.protocol.flatMap { $0.isEmpty ? nil : $0 } ?? "TCP"
            return s + "/\(proto)"
        }.joined(separator: ", ")
    }

    var localPorts: [Int] {
        var out: [Int] = []
        for p in ports {
            let proto = p.protocol ?? ""
            guard proto.isEmpty || proto.caseInsensitiveCompare("TCP") == .orderedSame else { continue }
            if type == "LoadBalancer", p.port > 0 { out.append(p.port) }
            if let n = p.nodePort, n > 0, type == "NodePort" || type == "LoadBalancer" { out.append(n) }
        }
        var seen = Set<Int>()
        return out.filter { seen.insert($0).inserted }
    }
}

enum IntOrString: Decodable, Hashable, Sendable, CustomStringConvertible {
    case int(Int), string(String)

    init(from decoder: Decoder) throws {
        let c = try decoder.singleValueContainer()
        if let i = try? c.decode(Int.self) { self = .int(i) } else { self = .string(try c.decode(String.self)) }
    }

    var description: String {
        switch self {
        case .int(let i): "\(i)"
        case .string(let s): s
        }
    }
}

enum K8sNamespaces {
    static let system: Set<String> = ["kube-system", "kube-public", "kube-node-lease"]
    static func isSystem(_ ns: String) -> Bool { system.contains(ns) }
}

func compactAge(_ date: Date?, now: Date = Date()) -> String {
    guard let date else { return "-" }
    let s = max(0, Int(now.timeIntervalSince(date)))
    if s < 60 { return "\(s)s" }
    if s < 3600 { return "\(s / 60)m" }
    if s < 86400 { return "\(s / 3600)h" }
    return "\(s / 86400)d"
}

struct K8sClient: Sendable {
    let socketPath: String
    static let host = "localhost"

    func request(_ method: String, _ path: String, timeout: TimeInterval = 15) throws -> (Int, Data) {
        try DockerClient.exchange(socketPath, host: K8sClient.host, method, path, timeout: timeout)
    }

    static func failure(_ code: Int, _ body: Data) -> SocketError {
        DockerClient.failure(code, body, service: "Kubernetes")
    }

    func get<T: Decodable>(_ path: String, as: T.Type = T.self) throws -> T {
        let (code, body) = try request("GET", path)
        guard code == 200 else { throw K8sClient.failure(code, body) }
        return try JSONDecoder().decode(T.self, from: body)
    }

    func podList() throws -> K8sList<K8sPod> { try get("/api/v1/pods", as: K8sList<K8sPod>.self) }
    func serviceList() throws -> K8sList<K8sService> { try get("/api/v1/services", as: K8sList<K8sService>.self) }
    func pods() throws -> [K8sPod] { try podList().items }
    func services() throws -> [K8sService] { try serviceList().items }

    static func watchPath(
        resourcePath: String,
        resourceVersion: String?,
        timeoutSeconds: Int? = nil
    ) throws -> String {
        var query = "watch=1&allowWatchBookmarks=true"
        if let rv = resourceVersion, !rv.isEmpty {
            query += "&resourceVersion=\(try PathEncoding.queryValue(rv))"
        }
        if let timeoutSeconds, timeoutSeconds > 0 {
            query += "&timeoutSeconds=\(timeoutSeconds)"
        }
        return "\(resourcePath)?\(query)"
    }

    func deletePod(namespace: String, name: String) throws {
        try delete("/api/v1/namespaces/\(try K8sClient.segment(namespace))/pods/\(try K8sClient.segment(name))")
    }

    func deleteService(namespace: String, name: String) throws {
        try delete("/api/v1/namespaces/\(try K8sClient.segment(namespace))/services/\(try K8sClient.segment(name))")
    }

    private func delete(_ path: String) throws {
        let (code, body) = try request("DELETE", path, timeout: 30)
        guard (200..<300).contains(code) else { throw K8sClient.failure(code, body) }
    }

    static func logPath(namespace: String, pod: String, container: String?, tail: Int = 2000) throws -> String {
        var p = "/api/v1/namespaces/\(try segment(namespace))/pods/\(try segment(pod))/log?follow=true&tailLines=\(tail)"
        if let container { p += "&container=\(try segment(container))" }
        return p
    }

    static func segment(_ s: String) throws -> String {
        try PathEncoding.segment(s)
    }
}
