// Copyright 2026 Tobi1chi
// SPDX-License-Identifier: Apache-2.0

import Darwin
import Foundation
import Speech

enum StopOwnerKind: Equatable {
    case virtualMic, assistant, asrOrRecording
    var isSharedPrompt: Bool { self == .virtualMic || self == .assistant }
}

final class SpeechStopOperation {
    let id = UUID(), completion = DispatchGroup(), ownerKind: StopOwnerKind
    let sid: String?, clientOperationID: String?
    var frozenResponse: [String: Any]?
    init(ownerKind: StopOwnerKind, sid: String?, clientOperationID: String?) {
        self.ownerKind = ownerKind; self.sid = sid; self.clientOperationID = clientOperationID
    }
}

final class PendingSpeechStart {
    let id = UUID(), ownerKind: StopOwnerKind, demandOwned: Bool, clientOperationID: String?
    let completion = DispatchGroup()
    private let cancelLock = NSLock()
    private var cancelledFlag = false
    var isCancelled: Bool { cancelLock.lock(); defer { cancelLock.unlock() }; return cancelledFlag }
    func markCancelled() { cancelLock.lock(); cancelledFlag = true; cancelLock.unlock() }
    init(ownerKind: StopOwnerKind, demandOwned: Bool, clientOperationID: String?) {
        self.ownerKind = ownerKind; self.demandOwned = demandOwned; self.clientOperationID = clientOperationID
    }
}

extension SpeechController {
    func setupVirtualMicDemandMonitor() {
        let callbacks = VirtualMicDemandMonitor.Callbacks(
            runtimeState: { [weak self] in
                guard let self else {
                    return DemandRuntimeState(linkReady: false, generation: 0, reconciliationPending: false,
                        vmRunning: false, vmDemandOwned: false, vmSID: nil, vmSessionID: nil, vmOwnershipRev: 0)
                }
                let ready = self.transport.isConnected && self.transport.isBLEReady
                let gen = self.transport.currentConnectionGeneration
                let recon = self.displays.isPromptReconciliationPending
                return self.queue.sync {
                    let active = self.running && !self.stoppingDisplay && !self.virtualMicrophones.isEmpty
                    return DemandRuntimeState(linkReady: ready, generation: gen, reconciliationPending: recon,
                        vmRunning: active, vmDemandOwned: active && self.demandOwned,
                        vmSID: active ? self.sid : nil, vmSessionID: active ? self.sessionID : nil, vmOwnershipRev: self.ownershipRev)
                }
            },
            startDemand: { [weak self] req in self?.tryStartDemandVirtualMic(request: req) ?? false },
            stopDemand: { [weak self] sid, id, rev, demandOnly in
                self?.stopDemandVirtualMic(expectedSID: sid, expectedSessionID: id, expectedOwnershipRev: rev, demandOnly: demandOnly)
            }
        )
        demandMonitor = VirtualMicDemandMonitor(callbacks: callbacks)
        displays.setReconciliationChangedHandler { [weak self] in self?.demandMonitor?.notifyRuntimeStateChanged() }
        arbitrator.setChangeHandler { [weak self] in self?.demandMonitor?.notifyRuntimeStateChanged() }
        demandMonitor.start()
    }

    func connectionReady(generation _: Int) { demandMonitor?.clearCooldownAndEvaluate() }
    func connectionLost(generation _: Int) { demandMonitor?.notifyRuntimeStateChanged() }

    func handleRemoteVirtualMicClosed(reason: Int, eventTicks: UInt64) {
        if (1...7).contains(reason) || reason == 10 || reason == 11 || reason == 14 {
            demandMonitor?.recordDismissal(at: eventTicks, downgradeOnToAuto: true)
        }
    }

    func virtualMicGetStatus() -> [String: Any] {
        let (base, isRunning, isDemand): ([String: Any], Bool, Bool) = queue.sync {
            let active = running && !virtualMicrophones.isEmpty
            return (status(), active, active && demandOwned)
        }
        var merged = base
        for (k, v) in demandMonitor.virtualMicAdditiveFields(running: isRunning, demandOwned: isDemand) { merged[k] = v }
        return merged
    }

    func routeVirtualMicAndStops(method: String, path: String, body: [String: Any], rawBody: Data, hasQuery: Bool) throws -> (Int, [String: Any])? {
        if path == "/v1/virtual-mic/mode" {
            if method == "GET" { return (200, demandMonitor.modeStatus()) }
            if method == "POST" { return (200, try demandMonitor.applyModeUpdate(rawBody: rawBody, hasQuery: hasQuery)) }
            return nil
        }
        if method == "GET", path == "/v1/virtual-mic" { return (200, virtualMicGetStatus()) }
        if method == "POST", ["/v1/assistant-audio/stop", "/v1/prompts/stop", "/v1/asr/stop", "/v1/recording/stop", "/v1/virtual-mic/stop"].contains(path) {
            return try handleUnifiedStop(path: path, body: body)
        }
        if method == "POST", path == "/v1/virtual-mic/start" { return try handleManualVirtualMicStart(body: body, isPromptsAlias: false) }
        if method == "POST", path == "/v1/prompts/start", body["microphone_enabled"] as? Bool == true {
            return try handleManualVirtualMicStart(body: body, isPromptsAlias: true)
        }
        return nil
    }

    private func parseStrictChannel(_ body: [String: Any]) throws -> Int? {
        guard let raw = body["channel"] else { return nil }
        guard let num = raw as? NSNumber, CFGetTypeID(num) != CFBooleanGetTypeID(), let ch = raw as? Int, (1...2).contains(ch) else {
            throw BridgeError(status: 400, message: "channel must be 1 (wearer) or 2 (forward)")
        }
        return ch
    }

    private func handleManualVirtualMicStart(body: [String: Any], isPromptsAlias: Bool) throws -> (Int, [String: Any]) {
        let duration = body["duration"] as? Int ?? 3_600
        guard (10...21_600).contains(duration) else { throw BridgeError(status: 400, message: "duration must be between 10 and 21600 seconds") }
        var explicitUID: String?
        if let rawUID = body["deviceUID"] {
            guard let s = rawUID as? String, !s.isEmpty else { throw BridgeError(status: 400, message: "deviceUID must be a non-empty string") }
            explicitUID = s
        }
        let explicitChannel = try parseStrictChannel(body)
        let clientOpID = body["clientOperationID"] as? String
        if arbitrator.isClientOperationCancelled(clientOpID) { throw BridgeError(status: 409, message: "Request was cancelled before activation") }

        let targetUID = explicitUID ?? VirtualMicrophone.primaryDeviceUID
        let binding: VirtualMicRouteBinding = explicitUID == nil
            ? (explicitChannel.map { .pinned($0 == 2 ? .ambient : .wearer) } ?? .followConfigured)
            : .pinned((explicitChannel ?? 1) == 2 ? .ambient : .wearer)

        let sourceProvider: () -> VirtualMicSourceMode = { [weak self] in self?.demandMonitor?.currentSourceMode ?? .wearer }
        let validatedMicrophones: [VirtualMicrophone] = try explicitUID.map {
            [try VirtualMicrophone(deviceUID: $0, channel: explicitChannel ?? 1, routeBinding: binding, sourceProvider: sourceProvider)]
        } ?? VirtualMicrophone.builtInPrimary(routeBinding: binding, sourceProvider: sourceProvider)

        let promoted: [String: Any]? = queue.sync {
            guard running, !stoppingDisplay, demandOwned, pendingStartOperation == nil,
                  let primary = virtualMicrophones.first, primary.device.id == VirtualMicrophone.primaryDeviceUID,
                  targetUID == VirtualMicrophone.primaryDeviceUID else { return nil }
            demandOwned = false; ownershipRev &+= 1
            primary.setRouteBinding(binding)
            deadline = Date().addingTimeInterval(Double(duration))
            activeClientOperationID = clientOpID
            return status()
        }
        if var response = promoted {
            demandMonitor.notifyRuntimeStateChanged()
            if isPromptsAlias { response["accepted"] = true }
            return (200, response)
        }

        let needsReplacement = queue.sync { running && !stoppingDisplay && demandOwned && targetUID != VirtualMicrophone.primaryDeviceUID }
        var replacementToken: UUID?
        if needsReplacement {
            guard let token = arbitrator.beginReplacementReservation() else {
                throw BridgeError(status: 409, message: "A virtual microphone replacement is already in progress")
            }
            replacementToken = token
        }
        defer { if let token = replacementToken { arbitrator.endReplacementReservation(token) } }

        if let token = replacementToken {
            let stopOp: SpeechStopOperation? = queue.sync {
                guard running, demandOwned else { return activeStopOperation }
                stop(); return activeStopOperation
            }
            if let stopOp, stopOp.completion.wait(timeout: .now() + 12) == .timedOut {
                throw BridgeError(status: 504, message: "Previous virtual microphone session is still closing")
            }
            guard arbitrator.isReplacementValid(token) else { throw BridgeError(status: 409, message: "Replacement was cancelled") }
        }

        var response = try startManagedAudioSession(
            ownerKind: .virtualMic, locale: "zh-CN", duration: duration, recognize: false, record: false,
            preparedMicrophones: validatedMicrophones, demandOwned: false, clientOperationID: clientOpID,
            replacementToken: replacementToken, allowPreemptCaptions: true, demandRequest: nil
        )
        if isPromptsAlias { response["accepted"] = true }
        return (200, response)
    }

    private func tryStartDemandVirtualMic(request: DemandStartRequest) -> Bool {
        guard demandMonitor.isDemandEligibleNow(request: request) else { return false }
        let sourceProvider: () -> VirtualMicSourceMode = { [weak self] in self?.demandMonitor?.currentSourceMode ?? .wearer }
        guard let mics = try? VirtualMicrophone.builtInPrimary(routeBinding: .followConfigured, sourceProvider: sourceProvider) else { return false }
        do {
            _ = try startManagedAudioSession(ownerKind: .virtualMic, locale: "zh-CN", duration: 21_600, recognize: false, record: false,
                preparedMicrophones: mics, demandOwned: true, clientOperationID: nil, replacementToken: nil,
                allowPreemptCaptions: request.preemptCaptions, demandRequest: request)
            return true
        } catch { return false }
    }

    func stopDemandVirtualMic(expectedSID: String, expectedSessionID: UUID, expectedOwnershipRev: UInt64, demandOnly: Bool) {
        queue.async { [weak self] in
            guard let self, self.running, !self.stoppingDisplay, self.sid == expectedSID, self.sessionID == expectedSessionID,
                  self.ownershipRev == expectedOwnershipRev, (!demandOnly || self.demandOwned) else { return }
            self.stop()
        }
    }

    func startManagedAudioSession(
        ownerKind: StopOwnerKind, locale: String, duration: Int, recognize: Bool, record: Bool,
        preparedMicrophones: [VirtualMicrophone], demandOwned: Bool, clientOperationID: String?,
        replacementToken: UUID?, allowPreemptCaptions: Bool, demandRequest: DemandStartRequest?,
        assistantFeed: AssistantAudioFeed? = nil, assistantChannel: Int = 0, assistantSampleRate: Int = 16000, assistantStereo: Bool = false
    ) throws -> [String: Any] {
        let limit = recognize ? 600 : 21_600
        guard (10...limit).contains(duration) else { throw BridgeError(status: 400, message: "duration must be between 10 and \(limit) seconds") }
        var recognizer: SFSpeechRecognizer?
        if recognize {
            guard SFSpeechRecognizer.authorizationStatus() == .authorized else {
                throw BridgeError(status: 403, message: "Authorize speech recognition with POST /v1/asr/authorize first")
            }
            recognizer = SFSpeechRecognizer(locale: Locale(identifier: locale))
            guard recognizer?.isAvailable == true, recognizer?.supportsOnDeviceRecognition == true else {
                throw BridgeError(status: 503, message: "On-device speech recognition is unavailable for \(locale); cloud fallback is disabled")
            }
        }
        let decoder = recognize ? try OpusDecoder() : nil
        let stereoDecoder = record || !preparedMicrophones.isEmpty || assistantFeed != nil
            ? try OpusDecoder(sampleRate: assistantFeed == nil ? 48_000 : assistantSampleRate, channels: 2) : nil

        let pending = PendingSpeechStart(ownerKind: ownerKind, demandOwned: demandOwned, clientOperationID: clientOperationID)
        let targetOwner: SessionOwner = ownerKind == .virtualMic ? .virtualMicStarting(pending.id)
            : ownerKind == .assistant ? .assistantAudio(pending.id) : (recognize ? .asr(pending.id) : .wavRecording(pending.id))
        let prior = try arbitrator.acquire(targetOwner, clientOperationID: clientOperationID, replacementToken: replacementToken, allowCurrent: { cur in
            cur == .idle || (ownerKind == .virtualMic && (cur == .promptText || (cur == .captions && allowPreemptCaptions)))
        })

        do {
            try queue.sync {
                guard !running, !stoppingDisplay, pendingStartOperation == nil else {
                    throw BridgeError(status: 409, message: "An audio session is running or its page is still closing")
                }
                pending.completion.enter(); pendingStartOperation = pending
            }
        } catch { arbitrator.release(exact: targetOwner); throw error }

        defer { queue.sync { if pendingStartOperation === pending { pendingStartOperation = nil }; pending.completion.leave() } }

        if prior == .promptText || prior == .captions {
            do { try displays.preemptTextOrCaptionDisplay(allowCaptions: allowPreemptCaptions) }
            catch { arbitrator.release(exact: targetOwner); throw error }
        }

        let preWriteCheck: () -> Bool = { [weak self] in
            guard let self else { return false }
            if let req = demandRequest, (!self.demandMonitor.isDemandEligibleNow(request: req) || self.transport.currentConnectionGeneration != req.expectedGeneration) { return false }
            if let token = replacementToken, !self.arbitrator.isReplacementValid(token) { return false }
            if let op = clientOperationID, self.arbitrator.isClientOperationCancelled(op) { return false }
            return !pending.isCancelled
        }

        do {
            let sid = try displays.startSpeechDisplay(languageOverride: recognize ? locale : nil, preWriteCheck: preWriteCheck)
            if pending.isCancelled || !preWriteCheck() {
                try? displays.stopSpeechDisplay(expectedSID: sid)
                arbitrator.release(exact: targetOwner)
                throw BridgeError(status: 409, message: "Audio session start was cancelled")
            }
            let response: [String: Any] = try queue.sync {
                try activateStartedSessionOnQueue(
                    sid: sid, sessionID: pending.id, ownerKind: ownerKind, locale: locale, duration: duration,
                    recognize: recognize, record: record, recognizer: recognizer, decoder: decoder, stereoDecoder: stereoDecoder,
                    preparedMicrophones: preparedMicrophones, demandOwned: demandOwned, clientOperationID: clientOperationID,
                    assistantFeed: assistantFeed, assistantChannel: assistantChannel, assistantSampleRate: assistantSampleRate, assistantStereo: assistantStereo
                )
                return status()
            }
            if ownerKind == .virtualMic { _ = arbitrator.transition(from: .virtualMicStarting(pending.id), to: .virtualMicActive(pending.id)) }
            demandMonitor.notifyRuntimeStateChanged()
            return response
        } catch {
            preparedMicrophones.forEach { $0.stop() }
            arbitrator.release(exact: targetOwner)
            throw error
        }
    }

    private func handleUnifiedStop(path: String, body: [String: Any]) throws -> (Int, [String: Any])? {
        var requestedSID: String?
        if let rawSID = body["sid"] {
            guard let s = rawSID as? String, !s.isEmpty else { throw BridgeError(status: 400, message: "sid must be a non-empty string") }
            requestedSID = s
        }
        let clientOpID = body["clientOperationID"] as? String
        if let clientOpID, !clientOpID.isEmpty { arbitrator.recordCancelledClientOperation(clientOpID) }

        enum StopPlan {
            case fallthroughToTextPrompt, alreadyIdle([String: Any], Bool)
            case waitPending(PendingSpeechStart, Bool), waitStop(SpeechStopOperation, Bool)
        }
        let plan: StopPlan = try queue.sync {
            let activeKind: StopOwnerKind? = running ? (activeStopOwnerKind ?? (assistantCapturing ? .assistant : !virtualMicrophones.isEmpty ? .virtualMic : .asrOrRecording))
                : (stoppingDisplay ? activeStopOperation?.ownerKind : pendingStartOperation?.ownerKind)
            let matches: (StopOwnerKind) -> Bool = { k in
                path == "/v1/prompts/stop" ? k.isSharedPrompt : path == "/v1/assistant-audio/stop" ? k == .assistant
                    : path == "/v1/virtual-mic/stop" ? k == .virtualMic : k == .asrOrRecording
            }
            guard let kind = activeKind else {
                return path == "/v1/prompts/stop" ? .fallthroughToTextPrompt : .alreadyIdle(status(), path == "/v1/virtual-mic/stop")
            }
            guard matches(kind) else { throw BridgeError(status: 409, message: "Active audio session belongs to another mode") }
            if let requestedSID, let currentSID = sid, requestedSID != currentSID {
                throw BridgeError(status: 409, message: "Audio capture SID changed; the newer session was preserved")
            }
            if let pending = pendingStartOperation { pending.markCancelled(); return .waitPending(pending, kind == .virtualMic) }
            if !stoppingDisplay { stop() }
            return activeStopOperation.map { .waitStop($0, kind == .virtualMic) } ?? .alreadyIdle(status(), kind == .virtualMic)
        }

        let recordVMStop: (Bool) -> Void = { [weak self] isVM in
            guard isVM, let self else { return }
            self.arbitrator.cancelActiveReplacement()
            self.demandMonitor.recordDismissal(at: mach_absolute_time(), downgradeOnToAuto: true)
        }
        switch plan {
        case .fallthroughToTextPrompt: return nil
        case .alreadyIdle(let snap, let isVM): recordVMStop(isVM); return (200, snap)
        case .waitPending(let pending, let isVM):
            recordVMStop(isVM)
            if pending.completion.wait(timeout: .now() + 12) == .timedOut { throw BridgeError(status: 504, message: "Pending audio start is still unwinding") }
            let followUp: SpeechStopOperation? = queue.sync { if running, !stoppingDisplay { stop() }; return activeStopOperation }
            if let op = followUp {
                if op.completion.wait(timeout: .now() + 12) == .timedOut { throw BridgeError(status: 504, message: "Audio has stopped; the glasses page is still closing") }
                return (200, queue.sync { op.frozenResponse ?? status() })
            }
            return (200, queue.sync { status() })
        case .waitStop(let op, let isVM):
            recordVMStop(isVM)
            if op.completion.wait(timeout: .now() + 12) == .timedOut { throw BridgeError(status: 504, message: "Audio has stopped; the glasses page is still closing") }
            return (200, queue.sync { op.frozenResponse ?? status() })
        }
    }

    func releaseSpeechArbitratorOwnership() {
        let id = sessionID
        sessionID = nil; demandOwned = false; activeClientOperationID = nil; activeStopOwnerKind = nil
        arbitrator.release { owner in
            switch owner {
            case .virtualMicStarting(let x), .virtualMicActive(let x), .asr(let x), .wavRecording(let x), .assistantAudio(let x):
                return id == nil || x == id
            default: return false
            }
        }
        demandMonitor?.notifyRuntimeStateChanged()
    }
}
