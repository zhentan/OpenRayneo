// Copyright 2026 Tobi1chi
// SPDX-License-Identifier: Apache-2.0

import Foundation

private enum NativeStartPhase: Equatable {
    case notAdmitted, writingFirst, firstSent, writingSecond, completed, cancelled
}

private final class NativeStartOp {
    let opID = UUID()
    let wakeID: String
    let writer: RFCOMMChannelWriter
    let feed: AssistantAudioFeed
    let clientOperationID: String?
    var phase: NativeStartPhase = .notAdmitted
    let firstWrite = TrackedWriteState()
    let secondWrite = TrackedWriteState()
    var timedOutUncertain = false
    var watchdogHandling = false
    var watchdogWork: DispatchWorkItem?

    init(wakeID: String, writer: RFCOMMChannelWriter, feed: AssistantAudioFeed, clientOperationID: String?) {
        self.wakeID = wakeID; self.writer = writer; self.feed = feed; self.clientOperationID = clientOperationID
    }
}

/// Native 0x0D notifications and opt-in local audio; separate from 0xA1 AlwaysOn.
final class NativeAssistantController {
    private let queue = DispatchQueue(label: "openrayneo.native-assistant")
    private let wireQueue = DispatchQueue(label: "openrayneo.native-assistant.wire", qos: .userInitiated, attributes: .concurrent)
    private let transport: RFCOMMTransport
    private let arbitrator: SessionArbitrator
    private let sequenceLock = NSLock()
    private var wireSequence: UInt16 = 0x7000
    private var events: [[String: Any]] = []
    private var sequence = 0
    private var wakeID: String?
    private var wakeGeneration: Int?
    private var active = false
    private var capturing = false
    private var uncertain = false
    private var activeStartOp: NativeStartOp?
    private var capturingOpID: UUID?
    private var capturingGeneration: Int?
    private var activeClientOperationID: String?
    private var audioPackets = 0
    private var audioBytes = 0
    private var decodedSeconds = 0.0
    private var wakeBody: [String: Any] = [:]
    private let clientID = UUID().uuidString.replacingOccurrences(of: "-", with: "").lowercased()
    private var lastReplySID: String?
    private var lastAdvancedReplySID: String?
    private var vadActive = false
    private var decoder: OpusDecoder?
    private var feed: AssistantAudioFeed?
    private var captureID: String?
    private var failure: String?
    private var stopWork: DispatchWorkItem?
    private let pendingLock = NSLock()
    private var pendingAudio = 0
    private var overloadReported = false
    private let diagnosticRecording = NativeDiagnosticRecording()

    init(transport: RFCOMMTransport, arbitrator: SessionArbitrator = SessionArbitrator()) {
        self.transport = transport
        self.arbitrator = arbitrator
    }

    func handle(_ message: RemoteMessage) {
        guard message.protocolID == 0x0d, let type = message.messageType, type < 161 else { return }
        let generation = transport.currentConnectionGeneration
        pendingLock.lock()
        let overloaded = type == 3 && pendingAudio >= 64
        if !overloaded, type == 3 { pendingAudio += 1 }
        let reportOverload = overloaded && !overloadReported
        if reportOverload { overloadReported = true }
        pendingLock.unlock()
        if overloaded {
            if reportOverload {
                queue.async { [weak self] in
                    guard let self else { return }
                    self.failCapture("原生助手音频处理积压，已停止本轮收音。")
                    self.pendingLock.lock(); self.overloadReported = false; self.pendingLock.unlock()
                }
            }
            return
        }
        queue.async { [weak self] in
            guard let self else { return }
            if type == 3 {
                defer { self.pendingLock.lock(); self.pendingAudio -= 1; self.pendingLock.unlock() }
                self.receiveAudio(message)
                return
            }
            let kind: String
            switch type {
            case 1:
                self.cancelActiveStartOpOnQueue(reason: "next_wake", sendStopIfNeeded: true)
                self.finishCapture(reason: "next_wake")
                kind = "wake"; self.active = true; self.wakeID = UUID().uuidString; self.wakeGeneration = generation
                self.audioPackets = 0; self.audioBytes = 0; self.decodedSeconds = 0
                self.wakeBody = message.json ?? [:]; self.failure = nil
                self.lastReplySID = nil; self.lastAdvancedReplySID = nil; self.vadActive = false
            case 8:
                kind = "exit"; self.active = false
                self.cancelActiveStartOpOnQueue(reason: "glasses_exit", sendStopIfNeeded: true)
                self.finishCapture()
            case 11:
                guard self.active else { return }
                if let sid = message.json?["sid"] as? String, !sid.isEmpty {
                    guard self.lastReplySID == nil || self.lastReplySID == sid,
                          self.lastAdvancedReplySID != sid else { return }
                    self.lastAdvancedReplySID = sid
                }
                self.cancelActiveStartOpOnQueue(reason: "next_round", sendStopIfNeeded: true)
                self.finishCapture(); self.vadActive = false
                self.wakeID = UUID().uuidString; self.wakeGeneration = generation; self.active = true
                kind = "next_round"
            default: return
            }
            self.sequence += 1
            self.events.append(["sequence": self.sequence, "kind": kind, "wakeID": self.wakeID as Any? ?? NSNull(),
                                "receivedAt": message.receivedAt.timeIntervalSince1970,
                                "body": message.json as Any? ?? NSNull()])
            if self.events.count > 64 { self.events.removeFirst(self.events.count - 64) }
        }
    }

    func connectionLost(generation: Int) {
        queue.async { [weak self] in
            guard let self else { return }
            let relevant = self.wakeGeneration == generation
                || self.activeStartOp?.writer.generation == generation
                || self.capturingGeneration == generation
            guard relevant else { return }
            self.active = false
            self.cancelActiveStartOpOnQueue(reason: "connection_lost", sendStopIfNeeded: false)
            self.finishCapture(reason: "connection_lost", incomplete: true, releaseGeneration: generation)
        }
    }

    var status: [String: Any] { queue.sync { snapshot() } }
    private func snapshot() -> [String: Any] {
        ["active": active, "capturing": capturing, "wakeID": wakeID as Any? ?? NSNull(), "wake": wakeBody,
         "captureID": captureID as Any? ?? NSNull(), "audioPackets": audioPackets, "audioBytes": audioBytes,
         "decodedSeconds": decodedSeconds, "error": failure as Any? ?? NSNull(), "events": events,
         "sequence": sequence, "lastReplySID": lastReplySID as Any? ?? NSNull(), "officialCloudEnabled": OfficialCloudPolicy.enabled]
    }

    func route(method: String, path: String, body: [String: Any]) throws -> (Int, [String: Any])? {
        guard path == "/v1/assistant/native" || path.hasPrefix("/v1/assistant/native/") else { return nil }
        if method == "GET", path == "/v1/assistant/native" { return (200, queue.sync { snapshot() }) }
        if method == "GET", path == "/v1/assistant/native/diagnostic" { return (200, queue.sync { diagnosticRecording.status }) }
        guard method == "POST" else { return nil }
        switch path {
        case "/v1/assistant/native/start":
            return try handleStart(body: body)
        case "/v1/assistant/native/stop":
            return try handleStop(body: body)
        case "/v1/assistant/native/audio":
            return try queue.sync {
                guard let feed, body["wakeID"] as? String == captureID else {
                    throw BridgeError(status: 409, message: "原生助手音频轮次已变化。")
                }
                var result = feed.read(after: body["after"] as? Int ?? 0)
                result["audioStatus"] = snapshot()
                return (200, result)
            }
        case "/v1/assistant/native/asr":
            let (id, needVAD, text, isFinal): (String, Bool, String, Bool) = try queue.sync {
                guard active, let id = wakeID, body["wakeID"] as? String == id, let text = body["text"] as? String else {
                    throw BridgeError(status: 409, message: "原生助手轮次已变化或文字缺失。")
                }
                guard !text.isEmpty else { throw BridgeError(status: 400, message: "识别文字不能为空。") }
                return (id, !vadActive, text, body["final"] as? Bool ?? true)
            }
            if needVAD { try send(type: 4, body: ["rc": 1]); queue.sync { vadActive = true } }
            try send(type: 5, body: NativeAssistantPayload.asr(text: text, final: isFinal))
            if isFinal {
                try send(type: 4, body: ["rc": 2]); queue.sync { vadActive = false }
                try send(type: 9, body: ["rc": 3])
            }
            return (202, ["sent": "asr", "wakeID": id, "visible": "unverified"])
        case "/v1/assistant/native/reply":
            let (id, wasCapturing, writerToStop): (String, Bool, RFCOMMChannelWriter?) = try queue.sync {
                guard active, let id = wakeID, body["wakeID"] as? String == id else {
                    throw BridgeError(status: 409, message: "原生助手轮次已变化，未覆盖新的对话。")
                }
                guard let text = body["text"] as? String, !text.isEmpty else {
                    throw BridgeError(status: 400, message: "回复文字不能为空。")
                }
                return (id, (capturing || uncertain) && captureID == id, transport.currentWriter())
            }
            let text = body["text"] as! String
            if wasCapturing {
                if let writerToStop { _ = sendBoundedStopRC2(on: writerToStop) }
                queue.sync { finishCapture() }
            }
            let sid = id.replacingOccurrences(of: "-", with: "").lowercased()
            let reply = NativeAssistantPayload.reply(text: text, query: body["query"] as? String ?? "", sid: sid, clientID: clientID)
            try send(type: 9, body: ["rc": 3])
            try send(type: 32, body: reply)
            queue.sync { lastReplySID = sid }
            try send(type: 12, body: [:])
            return (202, ["sent": "reply", "wakeID": id, "sid": sid, "visible": "unverified"])
        default: return nil
        }
    }

    private func handleStart(body: [String: Any]) throws -> (Int, [String: Any]) {
        let clientOpID = body["clientOperationID"] as? String
        let duration = body["duration"] as? Int ?? 60
        guard (10...600).contains(duration) else { throw BridgeError(status: 400, message: "duration 应为 10–600 秒。") }
        let writer = try transport.ensureConnectedWriter()

        let op: NativeStartOp = try queue.sync {
            guard active, let id = wakeID, body["wakeID"] as? String == id, wakeGeneration == writer.generation else {
                throw BridgeError(status: 409, message: "请先唤醒眼镜，并使用当前 wakeID。")
            }
            guard activeStartOp == nil, !capturing, !uncertain else {
                throw BridgeError(status: 409, message: "原生助手正在收音。")
            }
            guard (1...6).contains(wakeBody["rc"] as? Int ?? 0) else {
                throw BridgeError(status: 409, message: "共享音频唤醒由原有功能管理，请结束该功能后再唤醒助手。")
            }
            let f = AssistantAudioFeed()
            let op = NativeStartOp(wakeID: id, writer: writer, feed: f, clientOperationID: clientOpID)
            _ = try arbitrator.acquire(.nativeAssistantStarting(op.opID, generation: writer.generation), clientOperationID: clientOpID)
            do {
                let dec = try OpusDecoder(sampleRate: 16_000, channels: 1)
                decoder = dec; feed = f; captureID = id; activeStartOp = op
                activeClientOperationID = clientOpID; capturingGeneration = writer.generation
                f.append("begin", round: id)
                return op
            } catch {
                arbitrator.release(exact: .nativeAssistantStarting(op.opID, generation: writer.generation))
                throw error
            }
        }

        // Arm independent off-queue 8 s watchdog at reservation so a hung write cannot strand native capture.
        let watchdog = DispatchWorkItem { [weak self] in self?.handleStartWatchdogTimeout(op) }
        op.watchdogWork = watchdog
        DispatchQueue.global(qos: .userInitiated).asyncAfter(deadline: .now() + 8.0, execute: watchdog)

        do {
            // Phase 1: check before type=2 rc=1
            let frame1 = try makeFrame(type: 2, body: ["rc": 1])
            let admitted1 = writer.withStateLock { _ -> Bool in
                guard op.phase == .notAdmitted else { return false }
                op.phase = .writingFirst
                return true
            }
            guard admitted1 else { throw BridgeError(status: 409, message: "原生助手启动已被取消。") }

            try transport.send(frame1, on: writer, tracked: op.firstWrite, preWriteCheck: {
                writer.withStateLock { _ in op.phase == .writingFirst }
            })

            // Phase 2: check after first write & before type=9 rc=1
            let frame2 = try makeFrame(type: 9, body: ["rc": 1])
            let admitted2 = writer.withStateLock { _ -> Bool in
                guard op.phase == .writingFirst else { return false }
                op.phase = .writingSecond
                return true
            }
            guard admitted2 else {
                throw BridgeError(status: 409, message: "原生助手启动在第一步后被取消。")
            }

            try transport.send(frame2, on: writer, tracked: op.secondWrite, preWriteCheck: {
                writer.withStateLock { _ in op.phase == .writingSecond }
            })

            // Final commit check (uses leaf-lock retired flag directly; never re-enters writerStateLock!)
            let result: [String: Any] = try queue.sync {
                let valid = writer.withStateLock { isRetired -> Bool in
                    let ok = op.phase == .writingSecond && self.activeStartOp === op
                        && self.active && self.wakeID == op.wakeID && !isRetired
                    if ok { op.phase = .completed }
                    return ok
                }
                op.watchdogWork?.cancel(); op.watchdogWork = nil
                guard valid else {
                    throw BridgeError(status: 409, message: "原生助手启动已被取消或连接已变化。")
                }
                self.activeStartOp = nil
                self.capturing = true; self.uncertain = false; self.capturingOpID = op.opID; self.failure = nil
                _ = self.arbitrator.transition(from: .nativeAssistantStarting(op.opID, generation: writer.generation),
                                               to: .nativeAssistantCapturing(op.opID, generation: writer.generation))
                self.diagnosticRecording.begin(captureID: op.wakeID)
                let work = DispatchWorkItem { [weak self] in
                    guard let self, self.captureID == op.wakeID, self.capturing else { return }
                    let w = self.transport.currentWriter()
                    let ok = w.map { self.sendBoundedStopRC2(on: $0) } ?? false
                    if !ok { self.failure = "原生助手超时停止命令未确认。" }
                    self.finishCapture(reason: "capture_duration_end", incomplete: !ok)
                }
                self.stopWork = work
                self.queue.asyncAfter(deadline: .now() + .seconds(duration), execute: work)
                return self.snapshot()
            }
            return (202, result)
        } catch let startupError {
            op.watchdogWork?.cancel(); op.watchdogWork = nil
            let (phase, wasWatchdogUncertain, watchdogOwns) = writer.withStateLock { _ -> (NativeStartPhase, Bool, Bool) in
                let p = op.phase, u = op.timedOutUncertain, w = op.watchdogHandling
                if p != .completed {
                    op.phase = .cancelled
                    op.firstWrite.abortIfNotAdmitted(); op.secondWrite.abortIfNotAdmitted()
                }
                return (p, u, w)
            }
            if watchdogOwns {
                queue.sync {
                    op.feed.append("end", round: op.wakeID); op.feed.finish()
                    guard self.activeStartOp === op, self.capturingGeneration == writer.generation else { return }
                    self.activeStartOp = nil; self.decoder = nil
                    self.failure = (startupError as? BridgeError)?.message ?? startupError.localizedDescription
                    if self.feed === op.feed { self.feed = nil }
                }
                throw startupError
            }

            var needsUncertain = wasWatchdogUncertain
            if phase == .firstSent || phase == .writingSecond {
                if !sendBoundedStopRC2(on: writer) { needsUncertain = true }
            }
            queue.sync {
                op.feed.append("end", round: op.wakeID); op.feed.finish()
                // Fence ENTIRE shared state cleanup by exact activeStartOp & generation so a late error never corrupts wake B!
                guard self.activeStartOp === op, self.capturingGeneration == writer.generation else { return }
                self.activeStartOp = nil
                self.failure = (startupError as? BridgeError)?.message ?? startupError.localizedDescription
                self.decoder = nil
                if self.feed === op.feed { self.feed = nil }
                if needsUncertain {
                    self.uncertain = true
                    self.arbitrator.transitionIfMatching({
                        $0 == .nativeAssistantStarting(op.opID, generation: writer.generation)
                    }, to: .nativeAssistantUncertain(generation: writer.generation))
                } else {
                    self.arbitrator.release(exact: .nativeAssistantStarting(op.opID, generation: writer.generation))
                }
            }
            throw startupError
        }
    }

    private func handleStartWatchdogTimeout(_ op: NativeStartOp) {
        let writer = op.writer
        let prior = writer.withStateLock { _ -> NativeStartPhase? in
            let p = op.phase
            guard p != .completed, p != .cancelled else { return nil }
            op.phase = .cancelled
            if p == .writingFirst || p == .firstSent || p == .writingSecond { op.timedOutUncertain = true; op.watchdogHandling = true }
            return p
        }
        guard let prior else { return }

        switch prior {
        case .notAdmitted:
            if case .abortedNotSent(retiredBlocker: true) = writer.timeoutAction(for: op.firstWrite) {
                transport.finalizeRetiredWriter(writer, reason: "Native start blocked by stalled write")
            }
            finishWatchdogCleanup(op, message: "原生助手启动超时（未获得写入机会）。", stopSettled: true)
        case .writingFirst:
            let settled: Bool
            switch writer.timeoutAction(for: op.firstWrite) {
            case .retiredWedged(didRetire: true): transport.finalizeRetiredWriter(writer, reason: "Native start first write timed out"); settled = true
            case .abortedNotSent(retiredBlocker: true): transport.finalizeRetiredWriter(writer, reason: "Native start blocked by stalled write"); settled = true
            case .abortedNotSent(retiredBlocker: false): settled = true
            case .completedNeedsExit: settled = sendBoundedStopRC2(on: writer)
            default: settled = writer.isRetired
            }
            finishWatchdogCleanup(op, message: "原生助手启动第一步写入超时。", stopSettled: settled)
        case .firstSent, .writingSecond:
            let settled: Bool
            switch writer.timeoutAction(for: op.secondWrite) {
            case .retiredWedged(didRetire: true): transport.finalizeRetiredWriter(writer, reason: "Native start second write timed out"); settled = true
            case .abortedNotSent(retiredBlocker: true): transport.finalizeRetiredWriter(writer, reason: "Native start blocked by stalled write"); settled = sendBoundedStopRC2(on: writer)
            default: settled = sendBoundedStopRC2(on: writer)
            }
            finishWatchdogCleanup(op, message: "原生助手启动第二步写入超时。", stopSettled: settled)
        case .completed, .cancelled: break
        }
    }

    private func finishWatchdogCleanup(_ op: NativeStartOp, message: String, stopSettled: Bool) {
        queue.async { [weak self] in
            guard let self else { return }
            let expected = SessionOwner.nativeAssistantStarting(op.opID, generation: op.writer.generation)
            if self.activeStartOp === op, self.capturingGeneration == op.writer.generation {
                self.activeStartOp = nil; self.decoder = nil; self.failure = message
                op.feed.append("end", round: op.wakeID); op.feed.finish()
                if self.feed === op.feed { self.feed = nil }
            }
            if stopSettled || op.writer.isRetired {
                self.arbitrator.release(exact: expected)
            } else {
                if self.capturingGeneration == op.writer.generation { self.uncertain = true }
                self.arbitrator.transitionIfMatching({ $0 == expected }, to: .nativeAssistantUncertain(generation: op.writer.generation))
            }
        }
    }

    private func handleStop(body: [String: Any]) throws -> (Int, [String: Any]) {
        let clientOpID = body["clientOperationID"] as? String
        if let clientOpID, !clientOpID.isEmpty { arbitrator.recordCancelledClientOperation(clientOpID) }

        let (matchedOp, shouldSendStop, writerToUse, targetCaptureID, targetOpID): (NativeStartOp?, Bool, RFCOMMChannelWriter?, String?, UUID?) = try queue.sync {
            let requestedWake = body["wakeID"] as? String
            let matchesClient = clientOpID != nil && !clientOpID!.isEmpty
                && (activeStartOp?.clientOperationID == clientOpID || activeClientOperationID == clientOpID)
            if let requestedWake {
                guard requestedWake == captureID || matchesClient else {
                    throw BridgeError(status: 409, message: "原生助手音频轮次已变化。")
                }
            } else if !matchesClient, captureID != nil, (activeStartOp != nil || capturing || uncertain) {
                throw BridgeError(status: 409, message: "原生助手音频轮次已变化。")
            }
            let op = activeStartOp
            if let op { activeStartOp = nil; op.watchdogWork?.cancel(); op.watchdogWork = nil }
            let activeOrUncertain = capturing || uncertain
            return (op, activeOrUncertain, op?.writer ?? transport.currentWriter(), captureID, op?.opID ?? capturingOpID)
        }

        var sendStop = shouldSendStop
        if let op = matchedOp {
            let (prior, watchdogOwns) = op.writer.withStateLock { _ -> (NativeStartPhase, Bool) in
                let p = op.phase, w = op.watchdogHandling
                if p != .completed {
                    op.phase = .cancelled
                    op.firstWrite.abortIfNotAdmitted(); op.secondWrite.abortIfNotAdmitted()
                }
                return (p, w)
            }
            if watchdogOwns {
                queue.sync {
                    op.feed.append("end", round: op.wakeID); op.feed.finish()
                    if self.feed === op.feed { self.feed = nil }
                    if !self.capturing { self.decoder = nil }
                }
                throw BridgeError(status: 504, message: "Native assistant stop command timed out")
            }
            if prior == .writingFirst || prior == .firstSent || prior == .writingSecond || prior == .completed {
                sendStop = true
            }
        }
        if sendStop, let writer = writerToUse, writer.isUsable {
            if !sendBoundedStopRC2(on: writer) {
                if let op = matchedOp {
                    let expected = SessionOwner.nativeAssistantStarting(op.opID, generation: op.writer.generation)
                    queue.sync {
                        op.feed.append("end", round: op.wakeID); op.feed.finish()
                        if self.feed === op.feed { self.feed = nil }
                        if !self.capturing { self.decoder = nil }
                        if writer.isRetired { self.arbitrator.release(exact: expected) }
                        else if self.arbitrator.transition(from: expected, to: .nativeAssistantUncertain(generation: op.writer.generation)) {
                            self.uncertain = true; self.capturingGeneration = op.writer.generation
                        }
                    }
                }
                throw BridgeError(status: 504, message: "Native assistant stop command timed out")
            }
        }
        return (200, queue.sync {
            if let op = matchedOp {
                op.feed.append("end", round: op.wakeID); op.feed.finish()
                if feed === op.feed { feed = nil }
                if !capturing { decoder = nil }
                arbitrator.release(exact: .nativeAssistantStarting(op.opID, generation: op.writer.generation))
            }
            if captureID == targetCaptureID, (capturingOpID == nil || capturingOpID == targetOpID) {
                finishCapture()
            }
            return snapshot()
        })
    }

    private func cancelActiveStartOpOnQueue(reason: String, sendStopIfNeeded: Bool) {
        guard let op = activeStartOp else { return }
        activeStartOp = nil; op.watchdogWork?.cancel(); op.watchdogWork = nil
        let (prior, watchdogOwns) = op.writer.withStateLock { _ -> (NativeStartPhase, Bool) in
            let p = op.phase, w = op.watchdogHandling
            if p != .completed {
                op.phase = .cancelled
                op.firstWrite.abortIfNotAdmitted(); op.secondWrite.abortIfNotAdmitted()
            }
            return (p, w)
        }
        op.feed.append("end", round: op.wakeID); op.feed.finish()
        if feed === op.feed { feed = nil }
        decoder = nil
        if watchdogOwns { return }
        let expectedOwner = SessionOwner.nativeAssistantStarting(op.opID, generation: op.writer.generation)
        if sendStopIfNeeded, (prior == .firstSent || prior == .writingSecond || prior == .writingFirst), op.writer.isUsable {
            retainOwnerUntilBoundedStop(owner: expectedOwner, writer: op.writer)
        } else {
            arbitrator.release(exact: expectedOwner)
        }
    }

    private func retainOwnerUntilBoundedStop(owner: SessionOwner, writer: RFCOMMChannelWriter) {
        let gen = writer.generation
        wireQueue.async { [weak self] in
            guard let self else { return }
            if self.sendBoundedStopRC2(on: writer) || writer.isRetired { self.arbitrator.release(exact: owner); return }
            self.queue.async { [weak self] in
                guard let self else { return }
                if self.arbitrator.transition(from: owner, to: .nativeAssistantUncertain(generation: gen)) {
                    self.uncertain = true; self.capturingGeneration = gen
                }
            }
        }
    }

    @discardableResult
    private func sendBoundedStopRC2(on writer: RFCOMMChannelWriter) -> Bool {
        guard let frame = try? makeFrame(type: 2, body: ["rc": 2]) else { return false }
        let exitState = ExitOpState(timeout: 4.0), done = DispatchSemaphore(value: 0)
        var succeeded = false
        wireQueue.async { [weak self] in
            defer { done.signal() }; guard let self else { return }
            do { try self.transport.send(frame, on: writer, exitState: exitState); succeeded = true } catch { succeeded = false }
        }
        if done.wait(timeout: .now() + 4.0) == .timedOut {
            switch writer.timeoutAction(for: exitState) {
            case .completedNeedsExit: return true
            case .retiredWedged(didRetire: true): transport.finalizeRetiredWriter(writer, reason: "Native rc=2 exit timed out")
            case .abortedNotSent(retiredBlocker: true): transport.finalizeRetiredWriter(writer, reason: "Native rc=2 exit blocked by stalled write")
            default: break
            }
            return false
        }
        return succeeded
    }

    private func receiveAudio(_ message: RemoteMessage) {
        audioPackets += 1; audioBytes += message.audioData?.count ?? 0
        guard capturing, let decoder, let feed, let id = captureID, let data = message.audioData, !data.isEmpty else { return }
        do {
            let buffer = try decoder.decode(data)
            var pcm = Data(capacity: Int(buffer.frameLength) * 2)
            for index in 0..<Int(buffer.frameLength) {
                var value = Int16(max(-32768, min(32767, Int(buffer.floatChannelData![0][index] * 32768)))).littleEndian
                withUnsafeBytes(of: &value) { pcm.append(contentsOf: $0) }
            }
            decodedSeconds += Double(buffer.frameLength) / 16_000
            diagnosticRecording.append(pcm, captureID: id)
            feed.append("pcm", round: id, pcm: pcm)
        } catch { failCapture(error.localizedDescription) }
    }

    private func failCapture(_ message: String) {
        guard capturing else { return }
        failure = message
        if let id = captureID { feed?.append("gap", round: id) }
        if let writer = transport.currentWriter(), let opID = capturingOpID, let gen = capturingGeneration, writer.generation == gen {
            stopWork?.cancel(); stopWork = nil
            if let id = captureID { diagnosticRecording.finish(captureID: id, reason: "capture_error", incomplete: true); feed?.append("end", round: id); feed?.finish() }
            capturing = false; decoder = nil; capturingOpID = nil; activeClientOperationID = nil
            retainOwnerUntilBoundedStop(owner: .nativeAssistantCapturing(opID, generation: gen), writer: writer)
            return
        }
        finishCapture(reason: "capture_error", incomplete: true)
    }

    private func finishCapture(reason: String = "capture_end", incomplete: Bool = false, releaseGeneration: Int? = nil) {
        stopWork?.cancel(); stopWork = nil
        let wasActiveOrUncertain = capturing || uncertain
        if capturing, let id = captureID { diagnosticRecording.finish(captureID: id, reason: reason, incomplete: incomplete) }
        if capturing, let id = captureID { feed?.append("end", round: id); feed?.finish() }
        let gen = releaseGeneration ?? capturingGeneration
        let opID = capturingOpID
        capturing = false; uncertain = false; decoder = nil; capturingOpID = nil; activeClientOperationID = nil
        guard wasActiveOrUncertain || releaseGeneration != nil else { return }
        capturingGeneration = nil
        arbitrator.release { owner in
            switch owner {
            case .nativeAssistantCapturing(let id, let g): return (opID != nil && id == opID) || (releaseGeneration != nil && g == releaseGeneration)
            case .nativeAssistantUncertain(let g): return gen == nil || g == gen
            case .nativeAssistantStarting(_, let g): return releaseGeneration != nil && g == releaseGeneration
            default: return false
            }
        }
    }

    private func makeFrame(type: UInt64, body: [String: Any]) throws -> Data {
        sequenceLock.lock(); wireSequence &+= 1; let seq = wireSequence; sequenceLock.unlock()
        return try ProtocolCodec.displayFrame(protocolID: 0x0d, sequence: seq, type: type, body: body)
    }

    private func send(type: UInt64, body: [String: Any]) throws { try transport.send(makeFrame(type: type, body: body)) }
}
