// Copyright 2026 Tobi1chi
// SPDX-License-Identifier: Apache-2.0

import Darwin
import Foundation

/// Experimental display messages reconstructed from the official Android APK.
/// Uses its own short-lived displayStateLock isolated from CapabilityController's operationLock.
final class DisplayController {
    static let promptLanguages = ["en-US", "fr-FR", "de-DE", "es-ES", "it-IT", "zh-CN", "yue-CN", "ja-JP", "ko-KR", "pl-PL"]

    struct Session {
        var id: String; var protocolID: UInt8; var ready: Bool; var phase = "starting"
        var startedAt = Date(); var operationID = UUID(); var writerGeneration = 0; var clientOperationID: String?
    }

    struct ConnectionRecovery {
        let id = UUID(); let sid: String; let wasListening: Bool
        var requiresBLEReport: Bool; var readyAt: Date?; var preparing = false
    }

    let eventQueue = DispatchQueue(label: "openrayneo.caption-events")
    let wireQueue = DispatchQueue(label: "openrayneo.display-wire", qos: .userInitiated, attributes: .concurrent)
    let transport: RFCOMMTransport; let lock: NSRecursiveLock; let arbitrator: SessionArbitrator
    private let sequenceLock = NSLock()
    var nextSequence: UInt16 = 0x4000
    var session: Session? {
        didSet {
            if oldValue?.id != session?.id { cancelScheduledClear() }
            if pendingPromptUpdate?.sid != session?.id { pendingPromptUpdate = nil }
            if connectionRecovery?.sid != session?.id { connectionRecovery = nil }
            speechUpdateLock.lock(); reservedTextPromptOpID = (session?.protocolID == 0x17 && !speechReserved) ? session?.operationID : nil; speechUpdateLock.unlock()
        }
    }
    var connectionRecovery: ConnectionRecovery?
    var connectionOnline = true, disconnectedBLE = false
    var promptReconciliationPending: (generation: Int, sid: String)? {
        didSet { speechUpdateLock.lock(); promptReconciliationFlag = promptReconciliationPending != nil; speechUpdateLock.unlock() }
    }
    let captionSettingsURL: URL
    var displayDraft: [String: Any] = ["font_size": 2, "content_width": 100, "max_lines": 5,
        "position": "center", "is_display": true, "straight_view": "original"]
    var effectiveDisplay: [String: Any] = [:]
    var displayRequest: (sid: String, scope: String, startedAt: Date)?
    var promptPreferences = ["language": "zh-CN", "scenario": "face_to_face"]
    var activePromptSettings: [String: Any] = [:]
    var pendingPromptUpdate: (sid: String, startedAt: Date, previous: [String: String], previousSettings: [String: Any], settings: [String: Any])?
    var pendingGlobalDisplay = false
    var lastSession: [String: Any] = ["active": false, "phase": "idle"]
    var lastCaptionResult: [String: Any] = [:]
    var scheduledClear: DispatchWorkItem?, contentRevision = UUID(), clearAt: Date?
    var speechStateHandler: ((UInt8, String, String, Int, UInt64) -> Void)?
    var speechSettingsHandler: ((String, [String: Any]) -> Void)?
    var speechRecoveryHandler: ((String, @escaping (Bool) -> Void) -> Void)?
    var reconciliationChangedHandler: (() -> Void)?
    let todoStore: TodoOwnershipStore; let todoSync: ScheduleTodoSync
    var speechReserved = false; let speechUpdateLock = NSLock(); var speechUpdateSID: String?; private var promptReconciliationFlag = false; private var reservedTextPromptOpID: UUID?
    var lifeLogObservationID: String?, lifeLogTaskID: String?, lifeLogClientOperationID: String?
    var lifeLogEnabledByProbe = false, lifeLogSwitchNeedsCleanup = false
    var lifeLogRequestedEnabled: Bool?, lifeLogSwitchRequestedAt = Date.distantPast
    var lifeLogObservedEnabled: Bool?, lifeLogObservedAt = Date.distantPast
    var lifeLogSwitchResult: [String: Any] = [:], lifeLogSwitchError: String?, lifeLogProbeError: String?
    var lifeLogAudioProbe: LifeLogAudioProbe?, lifeLogIdleTimeout = 30, lifeLogVADDelay = 2
    var lifeLogObservationDeadline: Date?, lifeLogFinalizing = false, lifeLogStopCompletion: DispatchGroup?
    let lifeLogEventsQueue = DispatchQueue(label: "openrayneo.lifelog-events")
    var assistantFeed: AssistantAudioFeed?; let dashboardPreview = DashboardPreviewStateStore()

    var canStartNativeAssistant: Bool { lock.lock(); defer { lock.unlock() }; return session == nil && !speechReserved && lifeLogObservationID == nil && !lifeLogFinalizing }
    var isSpeechReserved: Bool { lock.lock(); defer { lock.unlock() }; return speechReserved || lifeLogObservationID != nil }
    var isPromptReconciliationPending: Bool { speechUpdateLock.lock(); defer { speechUpdateLock.unlock() }; return promptReconciliationFlag }
    private func isReservedTextPrompt(_ opID: UUID) -> Bool { speechUpdateLock.lock(); defer { speechUpdateLock.unlock() }; return reservedTextPromptOpID == opID }

    init(transport: RFCOMMTransport, lock: NSRecursiveLock, arbitrator: SessionArbitrator = SessionArbitrator(),
         deviceID: String? = nil, todoStore: TodoOwnershipStore? = nil, todoSync: ScheduleTodoSync? = nil) {
        self.transport = transport
        self.lock = lock
        self.arbitrator = arbitrator
        let store = todoStore ?? TodoOwnershipStore(deviceID: deviceID ?? ProcessInfo.processInfo.environment["RAYNEO_ADDRESS"] ?? "")
        self.todoStore = store
        self.todoSync = todoSync ?? ScheduleTodoSync(transport: transport, lock: lock, todoStore: store)
        let identifier = (deviceID ?? ProcessInfo.processInfo.environment["RAYNEO_ADDRESS"] ?? "default")
            .replacingOccurrences(of: ":", with: "-").replacingOccurrences(of: "/", with: "-")
        captionSettingsURL = FileManager.default.urls(for: .applicationSupportDirectory, in: .userDomainMask)[0]
            .appendingPathComponent("OpenRayneo/CaptionSettings/\(identifier).json")
        if let data = try? Data(contentsOf: captionSettingsURL),
           let saved = (try? JSONSerialization.jsonObject(with: data)) as? [String: Any] {
            if let draft = saved["display"] as? [String: Any] { displayDraft.merge(draft) { _, new in new } }
            if let preferences = saved["prompts"] as? [String: String] { promptPreferences.merge(preferences) { _, new in new } }
            pendingGlobalDisplay = saved["pendingGlobal"] as? Bool == true
        }
    }

    func setSpeechStateHandler(_ h: ((UInt8, String, String, Int, UInt64) -> Void)?) { lock.lock(); speechStateHandler = h; lock.unlock() }
    func setSpeechSettingsHandler(_ h: ((String, [String: Any]) -> Void)?) { lock.lock(); speechSettingsHandler = h; lock.unlock() }
    func setSpeechRecoveryHandler(_ h: ((String, @escaping (Bool) -> Void) -> Void)?) { lock.lock(); speechRecoveryHandler = h; lock.unlock() }
    func setReconciliationChangedHandler(_ h: (() -> Void)?) { lock.lock(); reconciliationChangedHandler = h; lock.unlock() }

    func preemptTextOrCaptionDisplay(allowCaptions: Bool) throws {
        let target: (protocolID: UInt8, sid: String, opID: UUID, online: Bool)? = try lock.syncIfNeeded {
            guard !speechReserved, lifeLogObservationID == nil, !lifeLogFinalizing else { throw BridgeError(status: 409, message: "Stop the active audio/display session first") }
            guard let current = session else { return nil }
            if current.protocolID == 0x13 && !allowCaptions { throw BridgeError(status: 409, message: "Captions preemption is disabled") }
            return (current.protocolID, current.id, current.operationID, connectionOnline)
        }
        guard let target else { return }
        if target.online {
            guard let writer = transport.currentWriter() else { throw BridgeError(status: 503, message: "RFCOMM writer unavailable for preemption") }
            guard sendBoundedExit(protocolID: target.protocolID, sid: target.sid, reasonCode: target.protocolID == 0x13 ? 10 : 2, on: writer, markPendingOnTimeout: target.protocolID == 0x17) else {
                if target.protocolID == 0x17 { lock.lock(); promptReconciliationPending = (writer.generation, target.sid); lock.unlock(); reconciliationChangedHandler?() }
                throw BridgeError(status: 504, message: "Timed out preempting active display session")
            }
        } else if target.protocolID == 0x17 { throw BridgeError(status: 503, message: "Display session cannot be preempted while offline") }
        lock.lock()
        if let current = session, current.operationID == target.opID { lastSession = sessionInfo(current, active: false); lastSession["phase"] = "closed"; session = nil }
        let clearedRecon = promptReconciliationPending?.sid == target.sid
        if clearedRecon { promptReconciliationPending = nil }
        lock.unlock()
        if clearedRecon { reconciliationChangedHandler?() }
    }

    func startSpeechDisplay(
        languageOverride: String? = nil, expectedGeneration: Int? = nil, onSIDAssigned: ((String) -> Void)? = nil,
        preWriteCheck: (() -> Bool)? = nil, onCompensatingExitTimeout: ((BridgeError) -> Void)? = nil
    ) throws -> String {
        lock.lock()
        guard !speechReserved, session == nil, lifeLogObservationID == nil else {
            lock.unlock(); throw BridgeError(status: 409, message: "Stop the current display session before starting ASR")
        }
        speechReserved = true; lock.unlock()
        do {
            let (_, payload) = try startPromptSession(body: languageOverride.map { ["language": $0] } ?? [:], forSpeech: true,
                expectedGeneration: expectedGeneration, onSIDAssigned: onSIDAssigned, preWriteCheck: preWriteCheck,
                onCompensatingExitTimeout: onCompensatingExitTimeout)
            guard payload["accepted"] as? Bool == true, let sid = payload["sid"] as? String else {
                throw BridgeError(status: 504, message: "Glasses did not accept the audio session")
            }
            speechUpdateLock.lock(); speechUpdateSID = sid; speechUpdateLock.unlock()
            return sid
        } catch {
            do { try stopSpeechDisplay() }
            catch let e as BridgeError where e.status == 504 { onCompensatingExitTimeout?(e) } catch {}
            throw error
        }
    }

    func updateSpeechText(_ text: String) throws {
        speechUpdateLock.lock(); let id = speechUpdateSID; speechUpdateLock.unlock()
        guard let id else { throw BridgeError(status: 409, message: "Audio display is stopping") }
        _ = try updateSharedSpeechText(["text": "实时语音识别", "translation": text, "final": true], expectedSID: id)
    }

    func invalidateSpeechUpdates(expectedSID: String?) {
        speechUpdateLock.lock(); defer { speechUpdateLock.unlock() }
        if expectedSID == nil || speechUpdateSID == expectedSID { speechUpdateSID = nil }
    }

    func updateSharedSpeechText(_ body: [String: Any], expectedSID: String, clear: Bool = false) throws -> (Int, [String: Any])? {
        speechUpdateLock.lock(); let current = speechUpdateSID; speechUpdateLock.unlock()
        lock.lock(); let allowed = current == expectedSID && speechReserved && session?.id == expectedSID; lock.unlock()
        guard allowed else { throw BridgeError(status: 409, message: "Audio display changed or is stopping; reply was not sent") }
        return try route(method: "POST", path: clear ? "/v1/prompts/clear" : "/v1/prompts/text", body: body, forSpeech: true)
    }

    func stopSpeechDisplay(expectedSID: String? = nil) throws {
        let target: (opID: UUID, sid: String, online: Bool)? = lock.syncIfNeeded {
            if let expectedSID, let current = session, current.id != expectedSID { return nil }
            invalidateSpeechUpdates(expectedSID: expectedSID)
            let snap = (speechReserved && session != nil) ? (session!.operationID, session!.id, connectionOnline) : nil
            if snap == nil { speechReserved = false }
            return snap
        }
        guard let target else { return }
        defer { lock.lock(); speechReserved = false; lock.unlock() }
        if target.online, let writer = transport.currentWriter(),
           !sendBoundedExit(protocolID: 0x17, sid: target.sid, reasonCode: 2, on: writer, markPendingOnTimeout: true) {
            throw BridgeError(status: 504, message: "Timed out sending glasses stop command")
        }
        clearPromptSessionAfterStop(opID: target.opID, sid: target.sid, forSpeech: true)
    }

    func connectionLost(bleDisconnected: Bool = true, generation: Int) {
        guard generation == transport.currentConnectionGeneration else { return }
        dashboardPreview.disconnected()
        lock.lock(); defer { lock.unlock() }
        guard generation == transport.currentConnectionGeneration else { return }
        if promptReconciliationPending?.generation == generation { promptReconciliationPending = nil; reconciliationChangedHandler?() }
        if !connectionOnline {
            if bleDisconnected { disconnectedBLE = true; connectionRecovery?.requiresBLEReport = true; lifeLogTaskID = nil }
            return
        }
        connectionOnline = false; cancelScheduledClear(); disconnectedBLE = bleDisconnected
        displayRequest = nil; pendingPromptUpdate = nil
        if lifeLogTaskID != nil {
            lifeLogAudioProbe?.endAssistantRound(reason: "transport_disconnected")
            if bleDisconnected { lifeLogTaskID = nil }
        }
        guard var current = session else { return }
        let nowTicks = mach_absolute_time()
        if current.protocolID == 0x17, current.ready, ["active", "paused", "disconnected"].contains(current.phase) {
            let wasListening = connectionRecovery?.wasListening ?? (current.phase == "active")
            connectionRecovery = ConnectionRecovery(sid: current.id, wasListening: wasListening, requiresBLEReport: bleDisconnected)
            current.phase = "disconnected"; session = current; lastSession = sessionInfo(current)
            speechStateHandler?(current.protocolID, current.id, "disconnected", 4, nowTicks)
        } else {
            lastSession = sessionInfo(current, active: false); lastSession["phase"] = "disconnected"
            session = nil; invalidateSpeechUpdates(expectedSID: current.id)
            arbitrator.release { $0 == .promptText || $0 == .captions }
            speechStateHandler?(current.protocolID, current.id, "remoteIdle", 0, nowTicks)
        }
    }

    func connectionReady(generation: Int) {
        lock.lock(); defer { lock.unlock() }
        guard generation == transport.currentConnectionGeneration, !connectionOnline else { return }
        connectionOnline = true; connectionRecovery?.readyAt = Date()
        if promptReconciliationPending?.generation != generation { promptReconciliationPending = nil }
        if !disconnectedBLE, let taskID = lifeLogTaskID {
            lifeLogAudioProbe?.beginAssistantRound("\(taskID):asr:\(UUID().uuidString)", wireTaskID: taskID, boundary: "transport_reconnected")
        }
        if var recovery = connectionRecovery, !recovery.requiresBLEReport, var current = session {
            if recovery.wasListening {
                recovery.preparing = true; connectionRecovery = recovery
                prepareConnectionRecovery(recovery, attribution: "retained_spp_session")
            } else {
                current.phase = "paused"; session = current; connectionRecovery = nil
                speechStateHandler?(0x17, current.id, "paused", 4, mach_absolute_time())
            }
        }
    }

    func handle(_ message: RemoteMessage) {
        if message.protocolID == 0x0f, message.messageType == 24 {
            dashboardPreview.receive(message.json ?? [:], receivedAt: message.receivedAt, sequence: Int(message.sequence))
            return
        }
        guard [0x13, 0x17].contains(message.protocolID), message.messageType != 4 else { return }
        let eventTicks = mach_absolute_time()
        eventQueue.async { [weak self] in self?.consumeCaptionEvent(message, eventTicks: eventTicks) }
    }

    func route(method: String, path: String, body: [String: Any], forSpeech: Bool = false) throws -> (Int, [String: Any])? {
        if let result = try captionSettingsRoute(method: method, path: path, body: body, forSpeech: forSpeech) { return result }
        if let result = try lifeLogRoute(method: method, path: path, body: body) { return result }
        if let result = try weatherAndTodoRoute(method: method, path: path, body: body) { return result }
        let prefix: String, protocolID: UInt8
        if path.hasPrefix("/v1/captions/") { prefix = "/v1/captions/"; protocolID = 0x13 }
        else if path.hasPrefix("/v1/prompts/") { prefix = "/v1/prompts/"; protocolID = 0x17 }
        else { return nil }
        guard method == "POST" else { return nil }
        let action = String(path.dropFirst(prefix.count))
        if protocolID == 0x17, action == "start" {
            return try startPromptSession(body: body, forSpeech: forSpeech, preWriteCheck: nil)
        }
        if protocolID == 0x17, action == "stop" {
            return try stopTextPrompt(body: body, forSpeech: forSpeech)
        }
        lock.lock(); defer { lock.unlock() }
        if (speechReserved && !forSpeech) || lifeLogObservationID != nil {
            throw BridgeError(status: 409, message: "Stop the audio session before controlling its display session")
        }
        switch action {
        case "start":
            guard session == nil else { throw BridgeError(status: 409, message: "Stop the current text display session first") }
            let clientOpID = body["clientOperationID"] as? String
            _ = try arbitrator.acquire(.captions, clientOperationID: clientOpID)
            do {
                displayDraft = try validatedDisplayConfig(body, merging: displayDraft)
                try persistCaptionPreferences()
                let result = try applyCaptionDisplay(scope: "temporary", clientOperationID: clientOpID)
                if session == nil { arbitrator.release(exact: .captions) }
                return (200, result.merging(result["result"] as? [String: Any] ?? [:]) { _, new in new })
            } catch {
                arbitrator.release(exact: .captions); throw error
            }
        case "text":
            guard let session, session.protocolID == protocolID, session.ready, session.phase == "active" else {
                throw BridgeError(status: 409, message: "A confirmed display session is required")
            }
            guard let text = body["text"] as? String, !text.isEmpty else { throw BridgeError(status: 400, message: "text must not be empty") }
            if let requested = body["sid"] as? String, requested != session.id {
                throw BridgeError(status: 409, message: "显示会话已变化，未覆盖新的内容。")
            }
            let clearAfter = body["clear_after_ms"] as? Int ?? 0
            guard (0...600_000).contains(clearAfter) else { throw BridgeError(status: 400, message: "clear_after_ms must be between 0 and 600000") }
            var content: [String: Any] = ["source_transcript": text]
            if let translation = body["translation"] as? String { content["target_translation"] = translation }
            if protocolID == 0x17 { content["keyword_info"] = NSNull(); content["label"] = 0 }
            try send(protocolID, type: 5, body: ["sid": session.id, "mode": protocolID == 0x17 ? 4 : 3,
                "status": (body["final"] as? Bool ?? false) ? 1 : 0, "content": content])
            cancelScheduledClear()
            if clearAfter > 0 { scheduleClear(after: clearAfter, session: session) }
            lastCaptionResult = ["sid": session.id, "sent": "text", "updatedAt": Date().timeIntervalSince1970]
            return (202, ["sid": session.id, "sent": "text", "clear_after_ms": clearAfter,
                          "clearAt": clearAt?.timeIntervalSince1970 as Any? ?? NSNull(), "visible": "unverified"])
        case "clear":
            guard let current = session, current.protocolID == protocolID, current.ready, current.phase == "active" else {
                throw BridgeError(status: 409, message: "A confirmed display session is required")
            }
            if let requested = body["sid"] as? String, requested != current.id {
                throw BridgeError(status: 409, message: "显示会话已变化，未清除新的内容。")
            }
            try clearDisplay(current)
            return (202, ["sid": current.id, "sent": "clear", "session_kept": true, "visible": "unverified"])
        case "stop":
            let clientOpID = (body["clientOperationID"] as? String).flatMap { $0.isEmpty ? nil : $0 }
            if let clientOpID { arbitrator.recordCancelledClientOperation(clientOpID) }
            guard let current = session, current.protocolID == protocolID else {
                throw BridgeError(status: 409, message: "No matching text display session")
            }
            if let clientOpID, current.clientOperationID != clientOpID { throw BridgeError(status: 409, message: "显示会话已变化。") }
            if let rawSID = body["sid"] {
                guard let requested = rawSID as? String, !requested.isEmpty else {
                    throw BridgeError(status: 400, message: "sid must be a non-empty string")
                }
                guard requested == current.id else { throw BridgeError(status: 409, message: "显示会话已变化。") }
            }
            if connectionOnline { try send(protocolID, type: 3, body: ["sid": current.id, "reason_code": 10, "text": ""]) }
            lastSession = sessionInfo(current, active: false); lastSession["phase"] = "closed"
            session = nil; arbitrator.release(exact: .captions)
            return (202, ["sid": current.id, "sent": "stop", "visible": "unverified"])
        default: return nil
        }
    }

    func startPromptSession(
        body: [String: Any], forSpeech: Bool, expectedGeneration: Int? = nil,
        onSIDAssigned: ((String) -> Void)? = nil, preWriteCheck: (() -> Bool)?,
        onCompensatingExitTimeout: ((BridgeError) -> Void)? = nil
    ) throws -> (Int, [String: Any]) {
        let clientOpID = (body["clientOperationID"] as? String).flatMap { $0.isEmpty ? nil : $0 }
        if !forSpeech { _ = try arbitrator.acquire(.promptText, clientOperationID: clientOpID) }
        let myWriter: RFCOMMChannelWriter
        do { myWriter = try transport.ensureConnectedWriter() }
        catch { if !forSpeech { arbitrator.release(exact: .promptText) }; throw error }
        if let expectedGeneration, myWriter.generation != expectedGeneration {
            if !forSpeech { arbitrator.release(exact: .promptText) }
            throw BridgeError(status: 409, message: "Data link generation changed before start")
        }

        let myOpID = UUID(), id = UUID().uuidString.replacingOccurrences(of: "-", with: "").lowercased(), started = Date()
        let settings: [String: Any]
        do {
            settings = try lock.syncIfNeeded {
                if (speechReserved && !forSpeech) || lifeLogObservationID != nil {
                    throw BridgeError(status: 409, message: "Stop the audio session before controlling its display session")
                }
                if !forSpeech, arbitrator.isClientOperationCancelled(clientOpID, scope: "promptText") {
                    throw BridgeError(status: 409, message: "Request was cancelled before activation")
                }
                guard session == nil else { throw BridgeError(status: 409, message: "Stop the current text display session first") }
                var preferences = promptPreferences
                if let language = body["language"] as? String {
                    guard Self.promptLanguages.contains(language) else { throw BridgeError(status: 400, message: "不支持的实时提示语言。") }
                    preferences["language"] = language
                }
                let built = promptSettings(preferences)
                session = Session(id: id, protocolID: 0x17, ready: false, phase: "starting", startedAt: started,
                                  operationID: myOpID, writerGeneration: myWriter.generation, clientOperationID: clientOpID)
                return built
            }
        } catch {
            if !forSpeech { arbitrator.release(exact: .promptText) }
            throw error
        }
        onSIDAssigned?(id)

        let frame: Data
        do { frame = try makeDisplayFrame(0x17, type: 1, body: ["sid": id, "trigger": 1, "force": false, "code": 0, "settings": settings]) }
        catch { clearSessionIfMatching(opID: myOpID, generation: myWriter.generation, forSpeech: forSpeech); throw error }

        let effectivePreWrite: (() -> Bool)? = forSpeech ? preWriteCheck : { [weak self] in
            guard let self else { return false }
            if let preWriteCheck, !preWriteCheck() { return false }
            return !self.arbitrator.isClientOperationCancelled(clientOpID, scope: "promptText") && self.isReservedTextPrompt(myOpID)
        }
        let tracked = TrackedWriteState(), writeDone = DispatchSemaphore(value: 0)
        var writeError: Error?
        wireQueue.async { [weak self] in
            defer { writeDone.signal() }
            guard let self else { return }
            do { try self.transport.send(frame, on: myWriter, tracked: tracked, preWriteCheck: effectivePreWrite) }
            catch { writeError = error }
        }
        if writeDone.wait(timeout: .now() + 8.0) == .timedOut {
            switch myWriter.timeoutAction(for: tracked) {
            case .abortedNotSent(retiredBlocker: true): transport.finalizeRetiredWriter(myWriter, reason: "Prompt start blocked by stalled write")
            case .retiredWedged(didRetire: true): transport.finalizeRetiredWriter(myWriter, reason: "Prompt start write timed out")
            case .completedNeedsExit:
                if !sendBoundedExit(protocolID: 0x17, sid: id, reasonCode: 2, on: myWriter, markPendingOnTimeout: true) {
                    onCompensatingExitTimeout?(BridgeError(status: 504, message: "Timed out sending compensating glasses stop command"))
                }
            default: break
            }
            clearSessionIfMatching(opID: myOpID, generation: myWriter.generation, forSpeech: forSpeech)
            throw BridgeError(status: 504, message: "Timed out sending prompt start frame")
        }
        if let writeError { clearSessionIfMatching(opID: myOpID, generation: myWriter.generation, forSpeech: forSpeech); throw writeError }

        let reply = transport.waitForMessage(timeout: 8) {
            $0.protocolID == 0x17 && $0.messageType == 2 && $0.receivedAt >= started && $0.json?["sid"] as? String == id
        }
        guard let reply, let json = reply.json else {
            if forSpeech {
                if !sendBoundedExit(protocolID: 0x17, sid: id, reasonCode: 2, on: myWriter, markPendingOnTimeout: true) {
                    onCompensatingExitTimeout?(BridgeError(status: 504, message: "Timed out sending compensating glasses stop command"))
                }
                clearSessionIfMatching(opID: myOpID, generation: myWriter.generation, forSpeech: true)
                throw BridgeError(status: 504, message: "Glasses did not accept the audio session")
            }
            let stillActive: Bool = lock.syncIfNeeded {
                let ok = session?.operationID == myOpID && session?.writerGeneration == myWriter.generation
                    && !arbitrator.isClientOperationCancelled(clientOpID, scope: "promptText") && isReservedTextPrompt(myOpID)
                if ok { activePromptSettings = settings }
                return ok
            }
            guard stillActive else { throw BridgeError(status: 409, message: "Prompt start was superseded") }
            return (202, ["sid": id, "sent": "start", "acknowledged": false, "visible": "unverified"])
        }

        let code = (json["code"] as? NSNumber)?.intValue
        let stillCurrent: Bool = lock.syncIfNeeded {
            let ok = session?.operationID == myOpID && session?.writerGeneration == myWriter.generation
                && (forSpeech || (!arbitrator.isClientOperationCancelled(clientOpID, scope: "promptText") && isReservedTextPrompt(myOpID)))
            if ok {
                session?.ready = code == 1; session?.phase = code == 1 ? "active" : "failed"; activePromptSettings = settings
                if code == 1, let actual = json["final_settings"] as? [String: Any] { activePromptSettings.merge(actual) { _, r in r } }
                pendingPromptUpdate = nil
                if code != 1, let current = session {
                    lastSession = sessionInfo(current, active: false); lastSession["code"] = code as Any? ?? NSNull()
                    session = nil; if !forSpeech { arbitrator.release(exact: .promptText) }
                }
            }
            return ok
        }
        guard stillCurrent else {
            if code == 1, !sendBoundedExit(protocolID: 0x17, sid: id, reasonCode: 2, on: myWriter, markPendingOnTimeout: true) {
                onCompensatingExitTimeout?(BridgeError(status: 504, message: "Timed out sending compensating glasses stop command"))
            }
            throw BridgeError(status: 409, message: "Prompt start was superseded")
        }
        return (200, ["sid": id, "sent": "start", "acknowledged": true, "accepted": code == 1, "reply": json, "visible": "unverified"])
    }

    func stopTextPrompt(body: [String: Any], forSpeech: Bool, deadline: DispatchTime = .now() + .seconds(12)) throws -> (Int, [String: Any]) {
        let clientOpID = (body["clientOperationID"] as? String).flatMap { $0.isEmpty ? nil : $0 }
        var requestedSID: String?
        if let rawSID = body["sid"] {
            guard let s = rawSID as? String, !s.isEmpty else { throw BridgeError(status: 400, message: "sid must be a non-empty string") }
            requestedSID = s
        }
        let now0 = DispatchTime.now()
        guard now0 < deadline else { throw BridgeError(status: 504, message: "Prompt stop timed out before admission") }
        let remLock = Double(deadline.uptimeNanoseconds - now0.uptimeNanoseconds) / 1_000_000_000
        guard lock.lock(before: Date().addingTimeInterval(remLock)) else { throw BridgeError(status: 504, message: "Prompt stop timed out before admission") }
        let target: (opID: UUID, sid: String, online: Bool, writer: RFCOMMChannelWriter?)
        do {
            defer { lock.unlock() }
            guard DispatchTime.now() < deadline else { throw BridgeError(status: 504, message: "Prompt stop timed out before admission") }
            if (speechReserved && !forSpeech) || lifeLogObservationID != nil {
                if speechReserved && !forSpeech, let clientOpID, requestedSID == nil {
                    arbitrator.recordCancelledClientOperation(clientOpID, scope: "virtualMic"); arbitrator.recordCancelledClientOperation(clientOpID, scope: "assistant")
                }
                throw BridgeError(status: 409, message: "Stop the audio session before controlling its display session")
            }
            guard let current = session, current.protocolID == 0x17 else {
                if session == nil, let clientOpID, requestedSID == nil {
                    arbitrator.recordCancelledClientOperation(clientOpID, scope: "promptText")
                    if arbitrator.currentOwner != .promptText {
                        arbitrator.recordCancelledClientOperation(clientOpID, scope: "virtualMic"); arbitrator.recordCancelledClientOperation(clientOpID, scope: "assistant")
                    }
                }
                throw BridgeError(status: 409, message: "No matching text display session")
            }
            if let clientOpID, current.clientOperationID != clientOpID { throw BridgeError(status: 409, message: "显示会话已变化。") }
            if let requestedSID, requestedSID != current.id { throw BridgeError(status: 409, message: "显示会话已变化。") }
            if let clientOpID { arbitrator.recordCancelledClientOperation(clientOpID, scope: "promptText") }
            speechUpdateLock.lock(); if reservedTextPromptOpID == current.operationID { reservedTextPromptOpID = nil }; speechUpdateLock.unlock()
            target = (current.operationID, current.id, connectionOnline, transport.currentWriter())
        }
        if target.online, let writer = target.writer {
            let now1 = DispatchTime.now(), remNs = deadline.uptimeNanoseconds > now1.uptimeNanoseconds ? deadline.uptimeNanoseconds - now1.uptimeNanoseconds : 0
            guard remNs > 0 else {
                markPromptReconciliationPending(generation: writer.generation, sid: target.sid, opID: target.opID, deadline: deadline)
                throw BridgeError(status: 504, message: "Prompt stop timed out before exit send")
            }
            let exitState = ExitOpState(timeout: min(4.0, Double(remNs) / 1_000_000_000)), exitWait = min(deadline, now1 + .seconds(4))
            let frame = try makeDisplayFrame(0x17, type: 3, body: ["sid": target.sid, "reason_code": 2, "text": ""]), done = DispatchSemaphore(value: 0)
            var sendErr: Error?
            wireQueue.async { [weak self] in defer { done.signal() }; guard let self else { return }; do { try self.transport.send(frame, on: writer, exitState: exitState) } catch { sendErr = error } }
            if done.wait(timeout: exitWait) == .timedOut {
                if !handleExpiredExit(exitState: exitState, writer: writer, sid: target.sid, markPending: true, opID: target.opID, deadline: deadline) {
                    throw BridgeError(status: 504, message: "Prompt stop timed out; session clears if wire write finishes")
                }
            } else if let sendErr { throw sendErr }
        }
        if !clearPromptSessionAfterStop(opID: target.opID, sid: target.sid, forSpeech: forSpeech, deadline: deadline) {
            wireQueue.async { [weak self] in self?.clearPromptSessionAfterStop(opID: target.opID, sid: target.sid, forSpeech: forSpeech) }
            throw BridgeError(status: 504, message: "Prompt stop timed out finalizing session cleanup")
        }
        return (202, ["sid": target.sid, "sent": "stop", "visible": "unverified"])
    }

    private func lockBefore(_ deadline: DispatchTime?) -> Bool {
        guard let deadline else { lock.lock(); return true }
        let now = DispatchTime.now(); guard now < deadline else { return false }
        return lock.lock(before: Date().addingTimeInterval(Double(deadline.uptimeNanoseconds - now.uptimeNanoseconds) / 1_000_000_000))
    }

    private func markPromptReconciliationPending(generation: Int, sid: String, opID: UUID? = nil, deadline: DispatchTime? = nil) {
        if lockBefore(deadline) {
            let changed = session?.id == sid && (opID == nil || session?.operationID == opID)
            if changed { promptReconciliationPending = (generation, sid) }
            lock.unlock(); if changed { reconciliationChangedHandler?() }; return
        }
        speechUpdateLock.lock(); promptReconciliationFlag = true; speechUpdateLock.unlock(); reconciliationChangedHandler?()
        wireQueue.async { [weak self] in
            guard let self else { return }; self.lock.lock()
            let set = self.transport.currentConnectionGeneration == generation && self.session?.id == sid && (opID == nil || self.session?.operationID == opID)
            if set { self.promptReconciliationPending = (generation, sid) } else { self.speechUpdateLock.lock(); self.promptReconciliationFlag = self.promptReconciliationPending != nil; self.speechUpdateLock.unlock() }
            self.lock.unlock(); if set { self.reconciliationChangedHandler?() }
        }
    }

    @discardableResult
    private func clearPromptSessionAfterStop(opID: UUID, sid: String, forSpeech: Bool, deadline: DispatchTime? = nil) -> Bool {
        guard lockBefore(deadline) else { return false }
        if let current = session, current.operationID == opID {
            lastSession = sessionInfo(current, active: false); lastSession["phase"] = "closed"; session = nil; if !forSpeech { arbitrator.release(exact: .promptText) }
        }
        let clearedRecon = promptReconciliationPending?.sid == sid; if clearedRecon { promptReconciliationPending = nil }
        lock.unlock(); if clearedRecon { reconciliationChangedHandler?() }; return true
    }

    private func clearSessionIfMatching(opID: UUID, generation: Int, forSpeech: Bool) {
        lock.lock(); if session?.operationID == opID && session?.writerGeneration == generation { session = nil; if !forSpeech { arbitrator.release(exact: .promptText) } }; lock.unlock()
    }

    @discardableResult
    func sendBoundedExit(protocolID: UInt8, sid: String, reasonCode: Int, on writer: RFCOMMChannelWriter, markPendingOnTimeout: Bool) -> Bool {
        guard let frame = try? makeDisplayFrame(protocolID, type: 3, body: ["sid": sid, "reason_code": reasonCode, "text": ""]) else { return false }
        let exitState = ExitOpState(timeout: 4.0), done = DispatchSemaphore(value: 0); var succeeded = false
        wireQueue.async { [weak self] in defer { done.signal() }; guard let self else { return }; do { try self.transport.send(frame, on: writer, exitState: exitState); succeeded = true } catch { succeeded = false } }
        if done.wait(timeout: .now() + 4.0) == .timedOut { return handleExpiredExit(exitState: exitState, writer: writer, sid: sid, markPending: markPendingOnTimeout) }
        return succeeded
    }

    private func handleExpiredExit(exitState: ExitOpState, writer: RFCOMMChannelWriter, sid: String, markPending: Bool, opID: UUID? = nil, deadline: DispatchTime? = nil) -> Bool {
        switch writer.timeoutAction(for: exitState) {
        case .completedNeedsExit: return true
        case .retiredWedged(didRetire: true): transport.finalizeRetiredWriter(writer, reason: "Prompt exit write timed out")
        case .abortedNotSent(retiredBlocker: true): transport.finalizeRetiredWriter(writer, reason: "Prompt exit blocked by stalled write")
        default: break
        }
        if markPending { markPromptReconciliationPending(generation: writer.generation, sid: sid, opID: opID, deadline: deadline) }
        return false
    }

    func makeDisplayFrame(_ protocolID: UInt8, type: UInt64, body: [String: Any]) throws -> Data {
        sequenceLock.lock(); nextSequence &+= 1; let seq = nextSequence; sequenceLock.unlock()
        return try ProtocolCodec.displayFrame(protocolID: protocolID, sequence: seq, type: type, body: body)
    }

    func send(_ protocolID: UInt8, type: UInt64, body: [String: Any]) throws { try transport.send(makeDisplayFrame(protocolID, type: type, body: body)) }
}

extension NSRecursiveLock {
    func syncIfNeeded<T>(_ body: () throws -> T) rethrows -> T { lock(); defer { unlock() }; return try body() }
}
