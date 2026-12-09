// Copyright 2026 Tobi1chi
// SPDX-License-Identifier: Apache-2.0

import Darwin
import Foundation
import Speech

extension SpeechController {
    func setupVirtualMicDemandMonitor() {
        let callbacks = VirtualMicDemandMonitor.Callbacks(
            runtimeState: { [weak self] in
                guard let self else {
                    return DemandRuntimeState(linkReady: false, generation: 0, reconciliationPending: false,
                        vmRunning: false, vmDemandOwned: false, vmSID: nil, vmSessionID: nil, vmOwnershipRev: 0)
                }
                let ready = self.transport.isConnected && self.transport.isBLEReady, gen = self.transport.currentConnectionGeneration
                let recon = self.displays.isPromptReconciliationPending
                return self.queue.sync {
                    let active = self.running && !self.stoppingDisplay && !self.virtualMicrophones.isEmpty
                    return DemandRuntimeState(linkReady: ready, generation: gen, reconciliationPending: recon,
                        vmRunning: active, vmDemandOwned: active && self.demandOwned,
                        vmSID: active ? self.sid : nil, vmSessionID: active ? self.sessionID : nil, vmOwnershipRev: self.ownershipRev)
                }
            },
            isPromptReconciliationPending: { [weak self] in self?.displays.isPromptReconciliationPending ?? false },
            startDemand: { [weak self] req in self?.tryStartDemandVirtualMic(request: req) ?? false },
            stopDemand: { [weak self] sid, id, rev, demandOnly, shouldStop in
                self?.stopDemandVirtualMic(expectedSID: sid, expectedSessionID: id, expectedOwnershipRev: rev, demandOnly: demandOnly, shouldStop: shouldStop)
            }
        )
        demandMonitor = VirtualMicDemandMonitor(callbacks: callbacks)
        displays.setReconciliationChangedHandler { [weak self] in self?.demandMonitor?.notifyReconciliationChanged() }
        arbitrator.setChangeHandler { [weak self] in self?.demandMonitor?.notifyRuntimeStateChanged() }
        demandMonitor.start()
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
        if method == "POST", path == "/v1/virtual-mic/start" { return try handleManualVirtualMicStart(body: body, rawBody: rawBody, isPromptsAlias: false) }
        if method == "POST", path == "/v1/prompts/start", body["microphone_enabled"] as? Bool == true {
            return try handleManualVirtualMicStart(body: body, rawBody: rawBody, isPromptsAlias: true)
        }
        return nil
    }

    private func parseStrictChannel(_ body: [String: Any], rawBody: Data) throws -> Int? {
        if !rawBody.isEmpty, case .object(let dict) = try StrictJSONValue.parse(rawBody) {
            guard let raw = dict["channel"] else { return nil }
            guard case .integer(let ch) = raw, (1...2).contains(ch) else { throw BridgeError(status: 400, message: "channel must be 1 (wearer) or 2 (forward)") }
            return ch
        }
        guard let raw = body["channel"] else { return nil }
        guard let num = raw as? NSNumber, CFGetTypeID(num) != CFBooleanGetTypeID(), !CFNumberIsFloatType(num as CFNumber),
              let ch = raw as? Int, (1...2).contains(ch) else { throw BridgeError(status: 400, message: "channel must be 1 (wearer) or 2 (forward)") }
        return ch
    }

    private func handleManualVirtualMicStart(body: [String: Any], rawBody: Data, isPromptsAlias: Bool) throws -> (Int, [String: Any]) {
        let duration = body["duration"] as? Int ?? 3_600
        guard (10...21_600).contains(duration) else { throw BridgeError(status: 400, message: "duration must be between 10 and 21600 seconds") }
        var explicitUID: String?
        if let rawUID = body["deviceUID"] {
            guard let s = rawUID as? String, !s.isEmpty else { throw BridgeError(status: 400, message: "deviceUID must be a non-empty string") }
            explicitUID = s
        }
        let explicitChannel = try parseStrictChannel(body, rawBody: rawBody)
        let clientOpID = (body["clientOperationID"] as? String).flatMap { $0.isEmpty ? nil : $0 }
        if arbitrator.isClientOperationCancelled(clientOpID, scope: "virtualMic") { throw BridgeError(status: 409, message: "Request was cancelled before activation") }

        let targetUID = explicitUID ?? VirtualMicrophone.primaryDeviceUID
        let binding: VirtualMicRouteBinding = explicitUID == nil
            ? (explicitChannel.map { .pinned($0 == 2 ? .ambient : .wearer) } ?? .followConfigured)
            : .pinned((explicitChannel ?? 1) == 2 ? .ambient : .wearer)

        let sourceProvider: () -> VirtualMicSourceMode = { [weak self] in self?.demandMonitor?.currentSourceMode ?? .wearer }
        let validatedMicrophones: [VirtualMicrophone] = try explicitUID.map {
            [try VirtualMicrophone(deviceUID: $0, channel: explicitChannel ?? 1, routeBinding: binding, sourceProvider: sourceProvider)]
        } ?? VirtualMicrophone.builtInPrimary(routeBinding: binding, sourceProvider: sourceProvider)

        let promoted: [String: Any]? = try queue.sync {
            if arbitrator.isClientOperationCancelled(clientOpID, scope: "virtualMic") { throw BridgeError(status: 409, message: "Request was cancelled before activation") }
            guard running, !stoppingDisplay, demandOwned, pendingStartOperation == nil,
                  let primary = virtualMicrophones.first, primary.device.id == VirtualMicrophone.primaryDeviceUID,
                  targetUID == VirtualMicrophone.primaryDeviceUID,
                  let activeID = sessionID, arbitrator.currentOwner == .virtualMicActive(activeID) else { return nil }
            demandOwned = false; ownershipRev &+= 1; primary.setRouteBinding(binding)
            deadline = Date().addingTimeInterval(Double(duration)); activeClientOperationID = clientOpID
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
            guard let token = arbitrator.beginReplacementReservation() else { throw BridgeError(status: 409, message: "A virtual microphone replacement is already in progress") }
            replacementToken = token
        }
        defer { if let token = replacementToken { arbitrator.endReplacementReservation(token) } }
        if let token = replacementToken {
            let stopOp: SpeechStopOperation? = queue.sync { guard running, demandOwned else { return activeStopOperation }; stop(); return activeStopOperation }
            if let stopOp {
                if stopOp.completion.wait(timeout: .now() + 12) == .timedOut { throw BridgeError(status: 504, message: "Previous virtual microphone session is still closing") }
                if let err = stopOp.stopTimeoutError { throw err }
            }
            guard arbitrator.isReplacementValid(token) else { throw BridgeError(status: 409, message: "Replacement was cancelled") }
        }
        var response = try startManagedAudioSession(ownerKind: .virtualMic, locale: "zh-CN", duration: duration, recognize: false, record: false,
            preparedMicrophones: validatedMicrophones, demandOwned: false, clientOperationID: clientOpID,
            replacementToken: replacementToken, allowPreemptCaptions: true, demandRequest: nil)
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

    func stopDemandVirtualMic(expectedSID: String, expectedSessionID: UUID, expectedOwnershipRev: UInt64, demandOnly: Bool, shouldStop: @escaping () -> Bool = { true }) {
        queue.async { [weak self] in
            guard let self, self.running, !self.stoppingDisplay, self.sid == expectedSID, self.sessionID == expectedSessionID,
                  self.ownershipRev == expectedOwnershipRev, (!demandOnly || self.demandOwned), shouldStop() else { return }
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
            guard SFSpeechRecognizer.authorizationStatus() == .authorized else { throw BridgeError(status: 403, message: "Authorize speech recognition with POST /v1/asr/authorize first") }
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
                guard !running, !stoppingDisplay, pendingStartOperation == nil else { throw BridgeError(status: 409, message: "An audio session is running or its page is still closing") }
                pending.completion.enter(); pendingStartOperation = pending
            }
        } catch { arbitrator.release(exact: targetOwner); throw error }
        defer {
            queue.sync {
                if pendingStartOperation === pending { pendingStartOperation = nil }
                if stoppingDisplay, let op = activeStopOperation, op.sessionID == pending.id { pending.setHandoffStopOp(op) }
                else if pending.handoffStopOp == nil, (!running || sessionID != pending.id) { pending.setTerminalResponse(status()) }
                pending.completion.leave()
            }
        }

        if prior == .promptText || prior == .captions {
            do { try displays.preemptTextOrCaptionDisplay(allowCaptions: allowPreemptCaptions) }
            catch { _ = arbitrator.transition(from: targetOwner, to: prior); throw error }
        }

        // Pure leaf-lock preWriteCheck: generation is pinned on `myWriter` in startPromptSession (never touches recoveryCondition!).
        let preWriteCheck: () -> Bool = { [weak self] in
            guard let self else { return false }
            if let req = demandRequest, !self.demandMonitor.isDemandEligibleNow(request: req) { return false }
            if let token = replacementToken, !self.arbitrator.isReplacementValid(token) { return false }
            if let op = clientOperationID, self.arbitrator.isClientOperationCancelled(op, scope: targetOwner.cancellationScope) { return false }
            return !pending.isCancelled
        }

        var acceptedSID: String?
        do {
            let sid = try displays.startSpeechDisplay(languageOverride: recognize ? locale : nil,
                expectedGeneration: demandRequest?.expectedGeneration, onSIDAssigned: { pending.setAssignedSID($0) },
                preWriteCheck: preWriteCheck, onCompensatingExitTimeout: { pending.setStopTimeoutError($0) })
            acceptedSID = sid
            let defaultPromptLanguage = ((try? displays.route(method: "GET", path: "/v1/caption-settings", body: [:]))?.1["activePromptSettings"] as? [String: Any])?["source_language"] as? String
            let cancelledNow = pending.isCancelled || !preWriteCheck()
            enum ActivateOutcome { case earlyClosed, cancelled, activated([String: Any]) }
            let outcome: ActivateOutcome = try queue.sync {
                if pending.earlyClosed != nil { return .earlyClosed }
                if cancelledNow || pending.isCancelled { return .cancelled }
                try activateStartedSessionOnQueue(
                    sid: sid, sessionID: pending.id, ownerKind: ownerKind, locale: locale, defaultPromptLanguage: defaultPromptLanguage,
                    duration: duration, recognize: recognize, record: record, recognizer: recognizer, decoder: decoder, stereoDecoder: stereoDecoder,
                    preparedMicrophones: preparedMicrophones, demandOwned: demandOwned, clientOperationID: clientOperationID,
                    assistantFeed: assistantFeed, assistantChannel: assistantChannel, assistantSampleRate: assistantSampleRate, assistantStereo: assistantStereo
                )
                return .activated(status())
            }
            switch outcome {
            case .earlyClosed: throw BridgeError(status: 409, message: "Glasses closed the audio session before activation")
            case .cancelled: throw BridgeError(status: 409, message: "Audio session start was cancelled")
            case .activated(let response):
                if ownerKind == .virtualMic { _ = arbitrator.transition(from: .virtualMicStarting(pending.id), to: .virtualMicActive(pending.id)) }
                demandMonitor.notifyRuntimeStateChanged()
                return response
            }
        } catch {
            preparedMicrophones.forEach { $0.stop() }
            if let sid = acceptedSID, !queue.sync(execute: { running && self.sid == sid }) {
                do { try displays.stopSpeechDisplay(expectedSID: sid) }
                catch let e as BridgeError where e.status == 504 { pending.setStopTimeoutError(e) } catch {}
            }
            let early: EarlySpeechClose? = queue.sync { pending.earlyClosed }
            if ownerKind == .virtualMic, let early, early.phase == "closed" {
                handleRemoteVirtualMicClosed(reason: early.reason, eventTicks: early.eventTicks)
            }
            arbitrator.release(exact: targetOwner)
            throw error
        }
    }

    private func aliasMatches(path: String, kind: StopOwnerKind) -> Bool {
        path == "/v1/prompts/stop" ? kind.isSharedPrompt : path == "/v1/assistant-audio/stop" ? kind == .assistant
            : path == "/v1/virtual-mic/stop" ? kind == .virtualMic : kind == .asrOrRecording
    }

    private func verifyStopTarget(kind: StopOwnerKind, targetOpID: String?, targetSID: String?, path: String, clientOpID: String?, requestedSID: String?) throws {
        guard aliasMatches(path: path, kind: kind) else { throw BridgeError(status: 409, message: "Active audio session belongs to another mode") }
        if let requestedSID, targetSID != requestedSID { throw BridgeError(status: 409, message: "Audio capture SID changed; the newer session was preserved") }
        if let clientOpID, targetOpID != clientOpID { throw BridgeError(status: 409, message: "Operation ID does not match active session") }
    }

    private func recordExplicitVMStop(at ticks: UInt64) { arbitrator.cancelActiveReplacement(); demandMonitor.recordDismissal(at: ticks, downgradeOnToAuto: true) }

    private func handleUnifiedStop(path: String, body: [String: Any]) throws -> (Int, [String: Any])? {
        let requestDeadline = DispatchTime.now() + .seconds(12)
        var requestedSID: String?
        if let rawSID = body["sid"] {
            guard let s = rawSID as? String, !s.isEmpty else { throw BridgeError(status: 400, message: "sid must be a non-empty string") }
            requestedSID = s
        }
        let clientOpID = (body["clientOperationID"] as? String).flatMap { $0.isEmpty ? nil : $0 }

        enum StopPlan { case fallthroughToTextPrompt, alreadyIdle([String: Any]), waitPending(PendingSpeechStart), waitStop(SpeechStopOperation) }
        let admission = PendingStopRequest<StopPlan>(deadline: requestDeadline)
        queue.async { [weak self] in
            guard admission.tryClaimAdmission() else { return }
            guard let self else { admission.complete(.failure(BridgeError(status: 503, message: "Speech controller unavailable"))); return }
            admission.complete(Result {
                if let pending = self.pendingStartOperation {
                    if let clientOpID, pending.ownerKind == .virtualMic, pending.demandOwned, pending.clientOperationID == nil,
                       (requestedSID == nil || requestedSID == pending.assignedSID), self.aliasMatches(path: path, kind: .virtualMic) {
                        self.arbitrator.recordCancelledClientOperation(clientOpID, scope: "virtualMic")
                    }
                    try self.verifyStopTarget(kind: pending.ownerKind, targetOpID: pending.clientOperationID, targetSID: pending.assignedSID, path: path, clientOpID: clientOpID, requestedSID: requestedSID)
                    if let clientOpID { self.arbitrator.recordCancelledClientOperation(clientOpID, scope: pending.ownerKind.cancellationScope) }
                    if pending.ownerKind == .virtualMic { self.recordExplicitVMStop(at: mach_absolute_time()) }
                    pending.markCancelled(); return .waitPending(pending)
                }
                if self.stoppingDisplay, let stopOp = self.activeStopOperation {
                    try self.verifyStopTarget(kind: stopOp.ownerKind, targetOpID: stopOp.clientOperationID, targetSID: stopOp.sid, path: path, clientOpID: clientOpID, requestedSID: requestedSID)
                    if let clientOpID { self.arbitrator.recordCancelledClientOperation(clientOpID, scope: stopOp.ownerKind.cancellationScope) }
                    if stopOp.ownerKind == .virtualMic { self.recordExplicitVMStop(at: mach_absolute_time()) }
                    return .waitStop(stopOp)
                }
                if self.running {
                    let kind = self.activeStopOwnerKind ?? (self.assistantCapturing ? .assistant : !self.virtualMicrophones.isEmpty ? .virtualMic : .asrOrRecording)
                    if let clientOpID, kind == .virtualMic, self.demandOwned, self.activeClientOperationID == nil,
                       (requestedSID == nil || requestedSID == self.sid), self.aliasMatches(path: path, kind: .virtualMic) {
                        self.arbitrator.recordCancelledClientOperation(clientOpID, scope: "virtualMic")
                    }
                    try self.verifyStopTarget(kind: kind, targetOpID: self.activeClientOperationID, targetSID: self.sid, path: path, clientOpID: clientOpID, requestedSID: requestedSID)
                    if let clientOpID { self.arbitrator.recordCancelledClientOperation(clientOpID, scope: kind.cancellationScope) }
                    let stopTicks = mach_absolute_time()
                    if kind == .virtualMic { self.recordExplicitVMStop(at: stopTicks) }
                    self.stop()
                    return self.activeStopOperation.map { .waitStop($0) } ?? .alreadyIdle(self.status())
                }
                if path == "/v1/prompts/stop" { return .fallthroughToTextPrompt }
                if let clientOpID { self.arbitrator.recordCancelledClientOperation(clientOpID, scope: path == "/v1/virtual-mic/stop" ? "virtualMic" : path == "/v1/assistant-audio/stop" ? "assistant" : "asrOrRecording") }
                if path == "/v1/virtual-mic/stop", clientOpID == nil { self.recordExplicitVMStop(at: mach_absolute_time()) }
                return .alreadyIdle(self.status())
            })
        }
        let plan = try admission.wait()
        let finishStopWait: (SpeechStopOperation) throws -> (Int, [String: Any]) = { op in
            if op.completion.wait(timeout: requestDeadline) == .timedOut { throw BridgeError(status: 504, message: "Audio has stopped; the glasses page is still closing") }
            if let err = op.stopTimeoutError { throw err }
            return (200, op.frozenResponse ?? self.queue.sync { self.status() })
        }
        switch plan {
        case .fallthroughToTextPrompt: return try displays.stopTextPrompt(body: body, forSpeech: false, deadline: requestDeadline)
        case .alreadyIdle(let snap): return (200, snap)
        case .waitPending(let pending):
            if pending.completion.wait(timeout: requestDeadline) == .timedOut { throw BridgeError(status: 504, message: "Pending audio start is still unwinding") }
            if let err = pending.stopTimeoutError { throw err }
            if let handoffOp = pending.handoffStopOp { return try finishStopWait(handoffOp) }
            if let snap = pending.terminalResponse { return (200, snap) }
            let followReq = PendingStopRequest<(SpeechStopOperation?, [String: Any]?)>(deadline: requestDeadline)
            queue.async { [weak self] in
                guard followReq.tryClaimAdmission() else { return }
                guard let self else { followReq.complete(.failure(BridgeError(status: 503, message: "Speech controller unavailable"))); return }
                if self.running, self.sessionID == pending.id {
                    if !self.stoppingDisplay { self.stop() }
                    followReq.complete(.success((self.activeStopOperation, self.status())))
                } else if self.stoppingDisplay, self.activeStopOperation?.sessionID == pending.id {
                    followReq.complete(.success((self.activeStopOperation, nil)))
                } else { followReq.complete(.success((nil, pending.terminalResponse ?? self.status()))) }
            }
            let (followOp, fallbackSnap) = try followReq.wait()
            if let op = followOp { return try finishStopWait(op) }
            if let err = pending.stopTimeoutError { throw err }
            return (200, fallbackSnap ?? queue.sync { status() })
        case .waitStop(let op): return try finishStopWait(op)
        }
    }
}
