import Foundation
import Testing
@testable import KatamaranApp

/// Captured from `docker buildx history` (Buildx 0.37.2, Docker 29.10) against
/// a Katamaran VM, with local paths shortened.
private func fixture(_ name: String) throws -> Data {
    let url = try #require(Bundle.module.url(forResource: name, withExtension: nil, subdirectory: "Fixtures/buildx"))
    return try Data(contentsOf: url)
}

private func text(_ name: String) throws -> String { String(decoding: try fixture(name), as: UTF8.self) }

private func parse(_ log: String) -> BuildProgressParser {
    var p = BuildProgressParser()
    p.feed(log)
    return p
}

@Suite struct BuildHistoryParsing {
    @Test func listLines() throws {
        let list = BuildRecord.parseList(try fixture("ls.json"))
        #expect(list.count == 4)
        let canceled = list[0], ok = list[3]
        #expect(ok.id == "m5hfid023iprqxkinunv1w5z8")
        #expect(ok.ref == "default/default/m5hfid023iprqxkinunv1w5z8")
        #expect(ok.status == .completed)
        #expect(ok.totalSteps == 9 && ok.completedSteps == 9 && ok.cachedSteps == 0)
        let d = try #require(ok.duration)
        #expect(abs(d - 7.828) < 0.01)
        // `ls` reports a canceled build as an error; `inspect` knows better.
        #expect(canceled.status == .failed)
        #expect(list[2].status == .failed)
    }

    @Test func runningLine() throws {
        let list = BuildRecord.parseList(try fixture("ls-running.json"))
        let r = try #require(list.first)
        #expect(r.isRunning)
        #expect(r.completedAt == nil)
        #expect(r.totalSteps == 0)
        #expect(r.name == "b-slow")
    }

    @Test func badLinesAreSkipped() {
        let data = Data("{\"ref\":\"a/b/c\",\"status\":\"Completed\"}\nnot json\n\n".utf8)
        let list = BuildRecord.parseList(data)
        #expect(list.map(\.id) == ["c"])
        #expect(list[0].title == "Untitled build")
    }

    @Test func nameAndTarget() {
        #expect(BuildRecord.split("docker/sso (local)") == ("docker/sso", "local"))
        #expect(BuildRecord.split("b-ok") == ("b-ok", nil))
        #expect(BuildRecord.split("(weird)") == ("(weird)", nil))
        #expect(BuildRecord.split("web ()") == ("web", nil))
    }

    @Test func inspectCompleted() throws {
        let i = try BuildInfo.parse(try fixture("inspect-ok.json"))
        #expect(i.status == .completed)
        #expect(i.Context == "/Users/dev/src/b-ok")
        #expect(i.Dockerfile == "Dockerfile")
        #expect(i.platforms == ["linux/arm64"])
        #expect(i.baseImages == ["alpine@3.20"])
        #expect(i.BuildArgs?.map(\.Name) == ["API_TOKEN", "GREETING"])
        #expect(abs((i.seconds ?? 0) - 7.828) < 0.01)
        #expect(i.Error == nil)
    }

    @Test func inspectFailed() throws {
        let i = try BuildInfo.parse(try fixture("inspect-fail.json"))
        #expect(i.status == .failed)
        let e = try #require(i.Error)
        #expect(e.Name == #"[3/3] RUN echo "about to fail" && ls /nope"#)
        #expect(e.Message?.hasSuffix("exit code: 1") == true)
        #expect(e.Logs == ["about to fail", "ls: /nope: No such file or directory"])
        let src = try #require(e.source)
        #expect(src.hasPrefix("Dockerfile:3"))
        #expect(src.contains(">>> RUN echo \"about to fail\""))
    }

    @Test func inspectCanceledAndRunning() throws {
        #expect(try BuildInfo.parse(try fixture("inspect-canceled.json")).status == .canceled)
        let r = try BuildInfo.parse(try fixture("inspect-running.json"))
        #expect(r.status == .running)
        #expect(r.CompletedAt == nil)
        #expect(r.platforms.isEmpty)
    }

    @Test func platformAsString() throws {
        let i = try BuildInfo.parse(Data(#"{"Platform":"linux/amd64","Status":"completed"}"#.utf8))
        #expect(i.platforms == ["linux/amd64"])
        let j = try BuildInfo.parse(Data(#"{"Platform":["linux/amd64","linux/arm64"]}"#.utf8))
        #expect(j.platforms == ["linux/amd64", "linux/arm64"])
    }

    @Test func dockerfileLocation() throws {
        let i = try BuildInfo.parse(try fixture("inspect-ok.json"))
        #expect(i.dockerfileURL(exists: { $0 == "/Users/dev/src/b-ok/Dockerfile" })?.path == "/Users/dev/src/b-ok/Dockerfile")
        #expect(i.dockerfileURL(exists: { _ in false }) == nil)
        // Compose builds without a context fall back to the project's directory.
        let compose = try BuildInfo.parse(Data(#"""
            {"Dockerfile":"docker/sso/Dockerfile","Labels":[{"Name":"com.docker.compose.project","Value":"shop"}]}
            """#.utf8))
        #expect(compose.dockerfileURL(projectDirs: ["shop": "/src/shop"], exists: { _ in true })?.path == "/src/shop/docker/sso/Dockerfile")
        let remote = try BuildInfo.parse(Data(#"{"Context":"https://github.com/a/b.git","Dockerfile":"Dockerfile"}"#.utf8))
        #expect(remote.dockerfileURL(exists: { _ in true }) == nil)
    }
}

@Suite struct BuildProgressParsing {
    @Test func completedSteps() throws {
        let p = parse(try text("logs-ok.txt"))
        #expect(p.steps.map(\.number) == Array(1...9))
        #expect(p.steps.filter(\.isInternal).count == 4)
        let run = try #require(p.steps.first { $0.number == 7 })
        #expect(run.name == #"[stage-1 1/2] RUN echo "hey" && sleep 1"#)
        #expect(run.state == .done)
        #expect(run.duration == 1.2)
        #expect(run.logs == ["hey"])
        #expect(run.parts.stage == "stage-1")
        #expect(run.parts.position == "1/2")
        #expect(run.parts.instruction == #"RUN echo "hey" && sleep 1"#)
        #expect(p.steps[1].duration == 5.8)
        #expect(p.progress?.done == 4)
        #expect(p.progress?.total == 4)
        #expect(p.failed == nil)
    }

    @Test func outputTags() throws {
        let out = BuildOutput(steps: parse(try text("logs-ok.txt")).steps)
        #expect(out.tags == ["demo/ok:latest"])
        #expect(out.kind == "Docker image")
        #expect(BuildOutput.short("docker.io/library/nginx:1") == "nginx:1")
        #expect(BuildOutput.short("ghcr.io/a/b:c") == "ghcr.io/a/b:c")
    }

    @Test func failedStep() throws {
        let p = parse(try text("logs-fail.txt"))
        #expect(p.steps.first { $0.number == 4 }?.state == .cached)
        let f = try #require(p.failed)
        #expect(f.number == 6)
        #expect(f.error?.hasPrefix("process \"/bin/sh -c echo") == true)
        #expect(f.logs == ["about to fail", "ls: /nope: No such file or directory"])
        // The "------" recap repeats the step's output; it isn't a second copy of anything.
        #expect(p.trailer.isEmpty)
    }

    @Test func runningStep() throws {
        let p = parse(try text("logs-running.txt"))
        let cur = try #require(p.current)
        #expect(cur.number == 5)
        #expect(cur.state == .running)
        #expect(cur.logs.last == "tick 11")
        #expect(cur.parts.position == "2/3")
        #expect(p.progress?.done == 1)
        #expect(p.progress?.total == 3)
    }

    @Test func canceledAndOtherForms() {
        var p = BuildProgressParser()
        p.feed(line: "#0 building with \"default\" instance using docker driver")
        p.feed(line: "#3 [2/2] RUN sleep 30")
        p.feed(line: "#3 CANCELED")
        p.feed(line: "#4 [build 1/1] RUN make")
        p.feed(line: "#4 ERROR 2.5s: exit code: 2")
        p.feed(line: "\u{1B}[31m#5 exporting to image\u{1B}[0m")
        #expect(p.steps.map(\.number) == [3, 4, 5])
        #expect(p.steps[0].state == .canceled)
        #expect(p.steps[1].state == .failed)
        #expect(p.steps[1].duration == 2.5)
        #expect(p.steps[1].error == "exit code: 2")
        #expect(p.steps[2].name == "exporting to image")
        #expect(BuildStep(number: 1, name: "[internal] load .dockerignore").parts.instruction == "load .dockerignore")
    }

    @Test func linesArriveInPieces() throws {
        let whole = parse(try text("logs-ok.txt"))
        var p = BuildProgressParser()
        for line in try text("logs-ok.txt").split(separator: "\n", omittingEmptySubsequences: false) { p.feed(line: String(line)) }
        #expect(p.steps == whole.steps)
    }
}

@Suite struct BuildListGrouping {
    private let now = ISO8601DateFormatter().date(from: "2026-11-19T12:00:00Z")!
    private var utc: Calendar {
        var c = Calendar(identifier: .gregorian)
        c.timeZone = TimeZone(identifier: "UTC")!
        return c
    }

    private func rec(_ id: String, _ status: String, hoursAgo: Double, name: String? = nil) -> BuildRecord {
        BuildRecord(ref: "default/default/\(id)", name: name ?? id, status: status,
                    createdAt: now.addingTimeInterval(-hoursAgo * 3600))
    }

    @Test func runningFirstThenByDay() {
        let all = [
            rec("old", "Completed", hoursAgo: 72),
            rec("today1", "Completed", hoursAgo: 1),
            rec("run", "Running", hoursAgo: 30),
            rec("yest", "Error", hoursAgo: 20),
            rec("today2", "Error", hoursAgo: 0.5),
        ]
        let s = BuildList.sections(all, now: now, calendar: utc)
        #expect(s.map(\.kind) == [.running, .today, .yesterday, .earlier])
        #expect(s[0].builds.map(\.id) == ["run"])
        #expect(s[1].builds.map(\.id) == ["today2", "today1"])
        #expect(s[2].builds.map(\.id) == ["yest"])
        #expect(s[3].builds.map(\.id) == ["old"])
    }

    @Test func search() {
        let all = [rec("a1", "Completed", hoursAgo: 1, name: "docker/sso (local)"),
                   rec("b2", "Error", hoursAgo: 2, name: "web"),
                   rec("c3", "Running", hoursAgo: 0, name: "api")]
        #expect(BuildList.sections(all, query: "SSO", now: now, calendar: utc).flatMap(\.builds).map(\.id) == ["a1"])
        #expect(BuildList.sections(all, query: "failed", now: now, calendar: utc).flatMap(\.builds).map(\.id) == ["b2"])
        #expect(BuildList.sections(all, query: "c3", now: now, calendar: utc).flatMap(\.builds).map(\.id) == ["c3"])
        #expect(BuildList.sections(all, query: "nothing", now: now, calendar: utc).isEmpty)
    }

    @Test func statusOverride() {
        let all = [rec("x", "Error", hoursAgo: 1)]
        let s = BuildList.sections(all, query: "canceled", now: now, calendar: utc, status: { _ in .canceled })
        #expect(s.flatMap(\.builds).count == 1)
        #expect(BuildList.summary(all, status: { _ in .canceled }) == "1 build")
    }

    @Test func summaries() {
        #expect(BuildList.summary([]) == "No builds")
        let all = [rec("a", "Running", hoursAgo: 0), rec("b", "Error", hoursAgo: 1), rec("c", "Completed", hoursAgo: 2)]
        #expect(BuildList.summary(all) == "1 running · 3 builds · 1 failed")
        #expect(BuildList.cacheSummary(cached: 4, total: 9) == "4 of 9 cached")
        #expect(BuildList.cacheSummary(cached: 9, total: 9) == "all 9 cached")
        #expect(BuildList.cacheSummary(cached: 0, total: 9) == "none cached")
        #expect(BuildList.cacheSummary(cached: 0, total: 0) == nil)
    }

    @Test func durations() {
        #expect(buildDuration(0.43) == "0.4s")
        #expect(buildDuration(7.83) == "7.8s")
        #expect(buildDuration(42) == "42s")
        #expect(buildDuration(72) == "1m 12s")
        #expect(buildDuration(3720) == "1h 2m")
        #expect(elapsedClock(7) == "0:07")
        #expect(elapsedClock(750) == "12:30")
        #expect(elapsedClock(3723) == "1:02:03")
    }
}

@Suite struct BuildCommandLines {
    @Test func secretsAreMasked() {
        for n in ["API_TOKEN", "GITHUB_TOKEN", "SATIS_PASSWORD", "aws_secret_access_key", "NPM_AUTH", "SSH_PRIVATE_KEY"] {
            #expect(BuildSecrets.isSecret(n), "\(n)")
        }
        for n in ["GREETING", "NODE_VERSION", "SOURCE_DATE_EPOCH", "KEYBOARD_LAYOUT"] {
            #expect(!BuildSecrets.isSecret(n), "\(n)")
        }
        #expect(BuildSecrets.display(.init(Name: "API_TOKEN", Value: "supersecret")) == "••••••••")
        #expect(BuildSecrets.display(.init(Name: "GREETING", Value: "hey")) == "hey")
    }

    @Test func rebuild() throws {
        let i = try BuildInfo.parse(try fixture("inspect-ok.json"))
        let cmd = try #require(BuildCommands.rebuild(i, tags: ["demo/ok:latest"], socket: "/Users/me/.katamaran/run/docker.sock"))
        #expect(cmd == "docker -H unix:///Users/me/.katamaran/run/docker.sock build --build-arg API_TOKEN --build-arg GREETING=hey -t demo/ok:latest /Users/dev/src/b-ok")
        #expect(!cmd.contains("supersecret"))
        // No context in the record (Compose, Bake): nothing to rebuild from.
        let compose = try BuildInfo.parse(Data(#"{"Dockerfile":"Dockerfile"}"#.utf8))
        #expect(BuildCommands.rebuild(compose, tags: [], socket: "/s") == nil)
        #expect(BuildCommands.logs("abc", socket: "/s") == "docker -H unix:///s buildx history logs --builder default abc")
        #expect(BuildCommands.inspect("abc", socket: "/s") == "docker -H unix:///s buildx history inspect --builder default abc")
        #expect(BuildCommands.logs("a b'c", socket: "/s") == #"docker -H unix:///s buildx history logs --builder default 'a b'\''c'"#)
        #expect(BuildCommands.inspect("a b'c", socket: "/s") == #"docker -H unix:///s buildx history inspect --builder default 'a b'\''c'"#)
        // Verify copied commands match BuildxCLI's own argument placement (`--builder default` after subcommand).
        let cli = BuildxCLI(docker: "/usr/local/bin/docker", socket: "/s")
        #expect(cli.process(["history", "logs", "abc"]).arguments == ["buildx", "history", "logs", "--builder", "default", "abc"])
        #expect(cli.process(["history", "inspect", "abc"]).arguments == ["buildx", "history", "inspect", "--builder", "default", "abc"])
    }

    @Test func buildxAcceptsBuilderFlagOnHistoryLogsAndInspectWhenInstalled() throws {
        guard let docker = BuildxCLI.find() else { return }
        let cli = BuildxCLI(docker: docker, socket: "/nonexistent")
        // Only run when the local Docker CLI includes the buildx plugin with `history`.
        guard let help = try? cli.run(["history", "--help"], timeout: 10),
              String(decoding: help, as: UTF8.self).contains("logs") else { return }
        for sub in ["logs", "inspect"] {
            let out = try cli.run(["history", sub, "--help"], timeout: 10)
            let text = String(decoding: out, as: UTF8.self)
            #expect(text.contains("--builder"), "docker buildx history \(sub) --builder default --help should document --builder")
        }
    }

    @Test func nextInfoToFetchSkipsFailedInFlightAndFetchedBuilds() throws {
        let now = Date()
        let records = [
            BuildRecord(ref: "default/default/run1", name: "run", status: "Running", createdAt: now),
            BuildRecord(ref: "default/default/fail1", name: "fail", status: "Error", createdAt: now),
            BuildRecord(ref: "default/default/ok1", name: "ok", status: "Completed", createdAt: now),
            BuildRecord(ref: "default/default/ok2", name: "ok2", status: "Completed", createdAt: now),
        ]
        let runningInfo = try BuildInfo.parse(Data(#"{"Status":"running"}"#.utf8))
        let cooldown = ["fail1": now.addingTimeInterval(30)]
        // Even if run1 is running and already has info, and fail1 is in cooldown, ok1 is selected next.
        let next = BuildStore.nextInfoToFetch(
            records: records,
            infos: ["run1": runningInfo],
            fetching: [],
            failedRetryAfter: cooldown,
            now: now
        )
        #expect(next == "ok1")
        // If ok1 is in-flight, ok2 is selected.
        let next2 = BuildStore.nextInfoToFetch(
            records: records,
            infos: ["run1": runningInfo],
            fetching: ["ok1"],
            failedRetryAfter: cooldown,
            now: now
        )
        #expect(next2 == "ok2")
        // Once the retry cooldown expires, transient failures on finished builds become eligible again.
        let retry = BuildStore.nextInfoToFetch(
            records: records,
            infos: ["run1": runningInfo],
            fetching: [],
            failedRetryAfter: cooldown,
            now: now.addingTimeInterval(31)
        )
        #expect(retry == "fail1")
    }

    @MainActor
    @Test func buildStoreFollowAdvancesConnectionEpochOnReconnectToSameSocket() {
        let store = BuildStore()
        let e0 = store.connectionEpoch
        store.follow("/tmp/kat-build-test.sock")
        let e1 = store.connectionEpoch
        #expect(e1 > e0)
        store.follow(nil)
        let e2 = store.connectionEpoch
        #expect(e2 > e1)
        store.follow("/tmp/kat-build-test.sock")
        let e3 = store.connectionEpoch
        #expect(e3 > e2)
        store.follow(nil)
    }

    @Test func cliErrors() {
        #expect(BuildxCLI.message(Data("ERROR: no such build record\n".utf8)) == "no such build record")
        #expect(BuildxCLI.message(Data("docker: 'buildx' is not a docker command.\nSee 'docker --help'\n".utf8)) == "The Docker CLI has no Buildx plugin.")
        #expect(BuildxCLI.message(Data()) == nil)
    }

    @Test func streamCompletionCoordinatesEOFExitAndPostExitGrace() async throws {
        // Case 1: EOF arrives before process exit -> exit returns code immediately.
        let c1 = StreamCompletion(eofGrace: 0.1)
        #expect(c1.markEOF() == nil)
        #expect(c1.markExited(0, onTimeout: { _ in Issue.record("unexpected timeout") }) == 0)

        // Case 2: Process exits before EOF -> EOF completes immediately and suppresses timeout.
        let c2 = StreamCompletion(eofGrace: 0.15)
        #expect(c2.markExited(7, onTimeout: { _ in Issue.record("timeout should be cancelled on EOF") }) == nil)
        #expect(c2.markEOF() == 7)
        try await Task.sleep(for: .milliseconds(200))

        // Case 3: Descendant holds pipe open after process exit (no EOF) -> completes after grace.
        let c3 = StreamCompletion(eofGrace: 0.1)
        let timedOutCode: Int32 = await withCheckedContinuation { cont in
            let immediate = c3.markExited(0) { code in cont.resume(returning: code) }
            #expect(immediate == nil)
        }
        #expect(timedOutCode == 0)
        // Late EOF after grace timeout must not complete a second time.
        #expect(c3.markEOF() == nil)
    }

    @Test func buildxCLIPassesDoubleDashBeforeIDsAndCapsLogs() {
        let cli = BuildxCLI(docker: "/usr/local/bin/docker", socket: "/s")
        let inspectArgs = cli.process(["history", "inspect", "--format", "json", "--", "-malicious"]).arguments
        #expect(inspectArgs == ["buildx", "history", "inspect", "--builder", "default", "--format", "json", "--", "-malicious"])

        let rmArgs = cli.process(["history", "rm", "--", "--all", "id1"]).arguments
        #expect(rmArgs == ["buildx", "history", "rm", "--builder", "default", "--", "--all", "id1"])

        var parser = BuildProgressParser()
        parser.feed(line: "#1 RUN big")
        for i in 0..<(BuildProgressParser.maxStepLogs + 50) {
            parser.feed(line: "#1 0.1 line-\(i)")
        }
        #expect(parser.steps[0].logs.count == BuildProgressParser.maxStepLogs)
        #expect(parser.steps[0].logs.last == "line-\(BuildProgressParser.maxStepLogs + 49)")
    }

    @Test func processRunnerEscalatesToSIGKILLAndCapsOutputAndHandlesInheritedPipe() throws {
        // 1. Process ignoring SIGTERM is terminated via SIGKILL within bounded time.
        let pTerm = Process()
        pTerm.executableURL = URL(fileURLWithPath: "/bin/sh")
        pTerm.arguments = ["-c", "trap '' TERM; while true; do sleep 1; done"]
        pTerm.standardInput = FileHandle.nullDevice
        let t0 = Date()
        #expect(throws: SocketError.self) {
            _ = try ProcessRunner.run(pTerm, timeout: 0.2)
        }
        #expect(Date().timeIntervalSince(t0) < 4.5)

        // 2. Output cap bounds captured bytes without deadlocking the child pipe.
        let pCap = Process()
        pCap.executableURL = URL(fileURLWithPath: "/bin/sh")
        pCap.arguments = ["-c", "head -c 65536 /dev/zero | tr '\\0' 'a'"]
        pCap.standardInput = FileHandle.nullDevice
        let out = try ProcessRunner.run(pCap, timeout: 5, maxStdoutBytes: 1024)
        #expect(out.status == 0)
        #expect(out.stdout.count == 1024)

        // 3. Descendant holding stdout open does not hang past eofGrace.
        let pPipe = Process()
        pPipe.executableURL = URL(fileURLWithPath: "/bin/sh")
        pPipe.arguments = ["-c", "(sleep 5) & printf 'ok\\n'"]
        pPipe.standardInput = FileHandle.nullDevice
        let t1 = Date()
        let res = try ProcessRunner.run(pPipe, timeout: 5, eofGrace: 0.1)
        #expect(res.status == 0)
        #expect(Date().timeIntervalSince(t1) < 2.5)
    }

    @Test func processRunnerOverflowPoliciesAndTruncationFlags() throws {
        // 1. .keepHead sets stdoutTruncated and retains leading bytes.
        let pHead = Process()
        pHead.executableURL = URL(fileURLWithPath: "/bin/sh")
        pHead.arguments = ["-c", "printf 'HEAD-'; head -c 4096 /dev/zero | tr '\\0' 'x'; printf -- '-TAIL'"]
        pHead.standardInput = FileHandle.nullDevice
        let headOut = try ProcessRunner.run(pHead, timeout: 5, maxStdoutBytes: 16, stdoutOverflow: .keepHead)
        #expect(headOut.status == 0)
        #expect(headOut.stdoutTruncated)
        #expect(!headOut.stderrTruncated)
        #expect(headOut.truncated)
        #expect(headOut.stdout.count == 16)
        #expect(String(decoding: headOut.stdout, as: UTF8.self) == "HEAD-xxxxxxxxxxx")

        // 2. .keepTail across multiple chunks keeps trailing bytes and sets stdoutTruncated.
        let pTail = Process()
        pTail.executableURL = URL(fileURLWithPath: "/bin/sh")
        pTail.arguments = ["-c", "i=0; while [ $i -lt 200 ]; do printf 'chunk-%03d\\n' $i; i=$((i+1)); done"]
        pTail.standardInput = FileHandle.nullDevice
        let tailOut = try ProcessRunner.run(pTail, timeout: 5, maxStdoutBytes: 64, stdoutOverflow: .keepTail)
        #expect(tailOut.status == 0)
        #expect(tailOut.stdoutTruncated)
        #expect(tailOut.truncated)
        #expect(tailOut.stdout.count == 64)
        #expect(String(decoding: tailOut.stdout, as: UTF8.self).hasSuffix("chunk-199\n"))

        // 3. Exact fit does not mark truncated.
        let pExact = Process()
        pExact.executableURL = URL(fileURLWithPath: "/bin/sh")
        pExact.arguments = ["-c", "printf 'exact'"]
        pExact.standardInput = FileHandle.nullDevice
        let exactOut = try ProcessRunner.run(pExact, timeout: 5, maxStdoutBytes: 5, stdoutOverflow: .keepTail)
        #expect(!exactOut.stdoutTruncated)
        #expect(!exactOut.stderrTruncated)
        #expect(!exactOut.truncated)
        #expect(String(decoding: exactOut.stdout, as: UTF8.self) == "exact")

        // 4. Zero byte cap safely discards output and marks truncated.
        let pZero = Process()
        pZero.executableURL = URL(fileURLWithPath: "/bin/sh")
        pZero.arguments = ["-c", "printf 'abc'"]
        pZero.standardInput = FileHandle.nullDevice
        let zeroOut = try ProcessRunner.run(pZero, timeout: 5, maxStdoutBytes: 0, stdoutOverflow: .keepTail)
        #expect(zeroOut.stdoutTruncated)
        #expect(zeroOut.stdout.isEmpty)
    }

    @Test func buildxCLIRunRejectsTruncatedOutputAndRunLogsPreservesTail() throws {
        let scriptURL = FileManager.default.temporaryDirectory
            .appendingPathComponent("kat-fake-docker-\(UUID().uuidString).sh")
        let script = """
        #!/bin/sh
        case "$3" in
          ls)
            head -c 400 /dev/zero | tr '\\0' 'a'
            ;;
          fail)
            head -c 400 /dev/zero | tr '\\0' 'x' >&2
            printf '\\nERROR: tail failure\\n' >&2
            exit 1
            ;;
          logs)
            head -c 200 /dev/zero | tr '\\0' 'p'
            printf '\\nline-1\\nline-2\\n'
            ;;
        esac
        """
        try script.write(to: scriptURL, atomically: true, encoding: .utf8)
        try FileManager.default.setAttributes([.posixPermissions: 0o755], ofItemAtPath: scriptURL.path)
        defer { try? FileManager.default.removeItem(at: scriptURL) }

        let cli = BuildxCLI(docker: scriptURL.path, socket: "/s")

        do {
            _ = try cli.run(["history", "ls", "--format", "json"], timeout: 5, maxBytes: 128)
            Issue.record("expected truncated non-progress output error")
        } catch SocketError.protocolError(let msg) {
            #expect(msg.contains("exceeded"))
        }

        do {
            _ = try cli.run(["history", "fail"], timeout: 5, maxBytes: 128)
            Issue.record("expected tail stderr error message")
        } catch SocketError.protocolError(let msg) {
            #expect(msg == "tail failure")
        }

        let logs = try cli.runLogs(["history", "logs", "--progress", "plain", "--", "id1"], timeout: 5, maxBytes: 32)
        #expect(logs.truncated)
        #expect(logs.text == "line-1\nline-2\n")
    }

    @Test @MainActor func buildLogDefaultsAndClampsMaxLines() {
        #expect(BuildLog.maxLines == 10_000)
        #expect(BuildLog().maxLines == 10_000)
        #expect(BuildLog(maxLines: 0).maxLines == 1)
        #expect(BuildLog(maxLines: -5).maxLines == 1)

        let tiny = BuildLog(maxLines: 3)
        for line in ["a", "b", "c", "d", "e"] {
            tiny.add(line)
        }
        #expect(tiny.truncated)
        #expect(tiny.lines == ["c", "d", "e"])
        #expect(tiny.trimGeneration == 2)
    }

    @Test @MainActor func buildDetailReloadLogsHandlesStreamingTruncationAtAndAcrossMaxLines() {
        let cap = 50
        let notice = "- Older build output was truncated (showing tail) -"
        let dockerStore = DockerStore(active: false)
        let buildStore = BuildStore()
        let pane = BuildsPane(store: dockerStore, builds: buildStore)
        _ = pane.listVC.view
        _ = pane.detailVC.view

        // 1. Streaming past maxLines while already viewing Logs tab at shownLines == maxLines.
        let running = BuildRecord(ref: "default/default/run-1", name: "streaming", status: "Running", createdAt: Date())
        let log1 = BuildLog(maxLines: cap)
        for i in 0..<cap {
            log1.add(String(format: "line-%05d", i))
        }
        buildStore.setRecordForTesting(running, log: log1)
        pane.select(name: "run-1")
        pane.selectedTab = 1

        let beforeLines = pane.detailVC.renderedLogText.split(separator: "\n").map(String.init)
        #expect(log1.trimGeneration == 0)
        #expect(!log1.truncated)
        #expect(beforeLines.count == cap)
        #expect(beforeLines.first == "line-00000")
        #expect(beforeLines.last == String(format: "line-%05d", cap - 1))
        #expect(!beforeLines.contains(notice))

        for i in cap..<(cap + 25) {
            log1.add(String(format: "line-%05d", i))
        }
        pane.detailVC.reload()
        let batch1Lines = pane.detailVC.renderedLogText.split(separator: "\n").map(String.init)
        #expect(log1.truncated)
        #expect(log1.trimGeneration == 25)
        #expect(batch1Lines.count == cap + 1)
        #expect(batch1Lines.first == notice)
        #expect(batch1Lines.filter { $0 == notice }.count == 1)
        #expect(batch1Lines.dropFirst().first == "line-00025")
        #expect(batch1Lines.last == String(format: "line-%05d", cap + 24))

        for i in (cap + 25)..<(cap + 50) {
            log1.add(String(format: "line-%05d", i))
        }
        pane.detailVC.reload()
        let batch2Lines = pane.detailVC.renderedLogText.split(separator: "\n").map(String.init)
        #expect(log1.trimGeneration == 50)
        #expect(batch2Lines.count == cap + 1)
        #expect(batch2Lines.first == notice)
        #expect(batch2Lines.filter { $0 == notice }.count == 1)
        #expect(batch2Lines.dropFirst().first == "line-00050")
        #expect(batch2Lines.contains(String(format: "line-%05d", cap + 24)))
        #expect(batch2Lines.last == String(format: "line-%05d", cap + 49))

        // 2. Mid-burst case: shownLines < maxLines, then a burst pushes lines past maxLines.
        let initialBurst = 20
        let running2 = BuildRecord(ref: "default/default/run-2", name: "burst", status: "Running", createdAt: Date())
        let log2 = BuildLog(maxLines: cap)
        for i in 0..<initialBurst {
            log2.add(String(format: "burst-%05d", i))
        }
        buildStore.setRecordForTesting(running2, log: log2)
        pane.select(name: "run-2")
        pane.detailVC.reload()

        let midBefore = pane.detailVC.renderedLogText.split(separator: "\n").map(String.init)
        #expect(midBefore.count == initialBurst)
        #expect(midBefore.first == "burst-00000")
        #expect(midBefore.last == String(format: "burst-%05d", initialBurst - 1))

        for i in initialBurst..<(cap + 30) {
            log2.add(String(format: "burst-%05d", i))
        }
        pane.detailVC.reload()
        let midAfter = pane.detailVC.renderedLogText.split(separator: "\n").map(String.init)
        #expect(log2.truncated)
        #expect(log2.trimGeneration == 30)
        #expect(midAfter.count == cap + 1)
        #expect(midAfter.first == notice)
        #expect(midAfter.filter { $0 == notice }.count == 1)
        #expect(midAfter.dropFirst().first == "burst-00030")
        #expect(midAfter.last == String(format: "burst-%05d", cap + 29))

        // 3. BuildLog.set(_:truncated:) with < maxLines and truncated == true advances trimGeneration and keeps notice at top.
        let done = BuildRecord(ref: "default/default/done-1", name: "done", status: "Completed", createdAt: Date())
        let log3 = BuildLog(maxLines: cap)
        log3.set("tail-a\ntail-b\n", truncated: true)
        buildStore.setRecordForTesting(done, log: log3)
        pane.select(name: "done-1")
        pane.detailVC.reload()
        pane.detailVC.reload()
        let doneLines = pane.detailVC.renderedLogText.split(separator: "\n").map(String.init)
        #expect(log3.trimGeneration == 1)
        #expect(doneLines == [notice, "tail-a", "tail-b"])
    }
}
