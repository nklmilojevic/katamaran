import Foundation

enum BlockingIO {
    static let daemon = DispatchQueue(label: "katamaran.io.daemon", qos: .userInitiated, attributes: .concurrent)
    static let serialConfigWrites = DispatchQueue(label: "katamaran.io.config", qos: .userInitiated, attributes: [])
    static let docker = DispatchQueue(label: "katamaran.io.docker", qos: .userInitiated, attributes: .concurrent)
    static let buildx = DispatchQueue(label: "katamaran.io.buildx", qos: .utility, attributes: .concurrent)
    static let logs = DispatchQueue(label: "katamaran.io.logs", qos: .utility, attributes: .concurrent)
    static let files = DispatchQueue(label: "katamaran.io.files", qos: .userInitiated, attributes: .concurrent)

    static func run<T>(
        on queue: DispatchQueue,
        _ work: @escaping () -> T,
        completion: @escaping @MainActor (T) -> Void
    ) {
        queue.async {
            let result = work()
            DispatchQueue.main.async {
                MainActor.assumeIsolated { completion(result) }
            }
        }
    }
}
