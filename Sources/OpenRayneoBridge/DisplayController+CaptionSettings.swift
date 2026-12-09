// Copyright 2026 Tobi1chi
// SPDX-License-Identifier: Apache-2.0

import Darwin
import Foundation

extension DisplayController {
    static func isTerminalPromptCloseReason(_ reason: Int) -> Bool {
        (1...7).contains(reason) || reason == 10 || reason == 11 || reason == 14
    }

    func consumeCaptionEvent(_ message: RemoteMessage, eventTicks: UInt64) {
        lock.lock(); defer { lock.unlock() }
        if message.protocolID == 0x17, message.messageType == 11 {
            if let state = message.json?["state"] as? String, state.trimmingCharacters(in: .whitespacesAndNewlines) == "idle",
               let pending = promptReconciliationPending {
                let reportedSID = (message.json?["sid"] as? String ?? "").trimmingCharacters(in: .whitespacesAndNewlines)
                if reportedSID.isEmpty || reportedSID == pending.sid {
                    promptReconciliationPending = nil
                    if let current = session, current.id == pending.sid, !speechReserved {
                        lastSession = sessionInfo(current, active: false); lastSession["phase"] = "closed"
                        session = nil; arbitrator.release(exact: .promptText)
                    }
                    reconciliationChangedHandler?()
                }
            }
            consumeRecoveryReport(message, eventTicks: eventTicks); return
        }
        if message.protocolID == 0x13, message.messageType == 8, let request = displayRequest,
           message.receivedAt >= request.startedAt, let json = message.json, json["sid"] as? String == request.sid {
            if json["code"] as? Int == 1 {
                if let config = json["effective_config"] as? [String: Any] { mergeEffectiveDisplay(config) }
                if request.scope == "global", pendingGlobalDisplay { pendingGlobalDisplay = false; try? persistCaptionPreferences() }
            }
            lastCaptionResult = ["sent": true, "scope": request.scope, "acknowledged": true,
                "accepted": json["code"] as? Int == 1, "reply": json, "sid": request.sid, "visible": "unverified"]
        }
        if message.protocolID == 0x17, message.messageType == 3, let json = message.json,
           let reason = json["reason_code"] as? Int, Self.isTerminalPromptCloseReason(reason),
           let reportedSID = json["sid"] as? String, promptReconciliationPending?.sid == reportedSID {
            promptReconciliationPending = nil; reconciliationChangedHandler?()
        }
        guard var current = session, current.protocolID == message.protocolID,
              message.receivedAt >= current.startedAt, let json = message.json,
              json["sid"] as? String == current.id else { return }
        if message.messageType == 3, let reason = json["reason_code"] as? Int {
            if connectionRecovery != nil, [8, 9, 12, 13].contains(reason) { return }
            let phase: String
            switch reason {
            case 8, 12: phase = "paused"
            case 9, 13: phase = "active"
            case 1...7, 10, 11, 14: phase = "closed"
            case 17: lastCaptionResult = ["type": 3, "reason": reason, "sid": current.id, "phase": "weak_network"]; return
            default: return
            }
            current.phase = phase; session = phase == "closed" ? nil : current
            lastSession = sessionInfo(current, active: phase != "closed"); lastSession["reason"] = reason
            if phase == "closed" {
                invalidateSpeechUpdates(expectedSID: current.id)
                if !speechReserved { arbitrator.release { $0 == .promptText || $0 == .captions } }
            }
            speechStateHandler?(current.protocolID, current.id, phase, reason, eventTicks)
        } else if message.messageType == 8, current.protocolID == 0x13 {
            if json["code"] as? Int == 1 {
                if let config = json["effective_config"] as? [String: Any] { mergeEffectiveDisplay(config) }
                current.ready = true; current.phase = "active"; session = current
            } else if !current.ready {
                lastSession = sessionInfo(current, active: false); lastSession["phase"] = "failed"
                session = nil; arbitrator.release(exact: .captions)
            }
        } else if message.messageType == 2, let code = json["code"] as? Int,
                  let pending = pendingPromptUpdate, pending.sid == current.id, message.receivedAt >= pending.startedAt {
            pendingPromptUpdate = nil
            if code == 1 {
                activePromptSettings = pending.settings
                if let actual = json["final_settings"] as? [String: Any] { activePromptSettings.merge(actual) { _, r in r } }
                speechSettingsHandler?(current.id, activePromptSettings)
                lastCaptionResult = ["sent": "prompt_settings", "applicationAccepted": true, "code": code]
            } else {
                promptPreferences = pending.previous; activePromptSettings = pending.previousSettings
                try? persistCaptionPreferences(); speechSettingsHandler?(current.id, activePromptSettings)
                lastCaptionResult = ["sent": "prompt_settings", "applicationAccepted": false, "code": code, "error": "眼镜拒绝设置更新，已保留原有会话与配置。"]
            }
        } else if current.protocolID == 0x17, message.messageType == 2, json["code"] as? Int == 1, current.phase == "starting", !current.ready {
            current.ready = true; current.phase = "active"; session = current
            if let actual = json["final_settings"] as? [String: Any] { activePromptSettings.merge(actual) { _, r in r } }
            lastCaptionResult = ["sent": "start", "sid": current.id, "acknowledged": true, "accepted": true, "reply": json, "visible": "unverified"]
        } else if message.messageType == 2, let code = json["code"] as? Int, code != 1 {
            current.ready = false; current.phase = "failed"
            lastSession = sessionInfo(current, active: false); lastSession["code"] = code
            session = nil; invalidateSpeechUpdates(expectedSID: current.id)
            if !speechReserved { arbitrator.release { $0 == .promptText || $0 == .captions } }
            speechStateHandler?(current.protocolID, current.id, "remoteIdle", code, eventTicks)
        }
    }

    func consumeRecoveryReport(_ message: RemoteMessage, eventTicks: UInt64) {
        guard connectionOnline, var recovery = connectionRecovery, recovery.requiresBLEReport,
              let readyAt = recovery.readyAt, !recovery.preparing, message.receivedAt >= readyAt,
              var current = session, current.protocolID == 0x17, current.id == recovery.sid,
              let json = message.json, let state = json["state"] as? String else { return }
        let reportedSID = (json["sid"] as? String ?? "").trimmingCharacters(in: .whitespacesAndNewlines)
        guard reportedSID.isEmpty || reportedSID == current.id else { return }
        let attribution = reportedSID.isEmpty ? "unique_disconnected_session" : "explicit_sid"
        switch state.trimmingCharacters(in: .whitespacesAndNewlines) {
        case "idle":
            lastSession = sessionInfo(current, active: false); lastSession["phase"] = "closed"
            lastSession["recoveryAttribution"] = attribution; session = nil
            invalidateSpeechUpdates(expectedSID: current.id)
            if !speechReserved { arbitrator.release(exact: .promptText) }
            speechStateHandler?(0x17, current.id, "remoteIdle", 0, eventTicks)
        case "paused":
            guard recovery.wasListening else {
                current.phase = "paused"; session = current; connectionRecovery = nil
                lastSession = sessionInfo(current); lastSession["recoveryAttribution"] = attribution
                speechStateHandler?(0x17, current.id, "paused", 4, eventTicks); return
            }
            recovery.preparing = true; connectionRecovery = recovery
            prepareConnectionRecovery(recovery, attribution: attribution)
        default: return
        }
    }

    func prepareConnectionRecovery(_ recovery: ConnectionRecovery, attribution: String) {
        let complete: (Bool) -> Void = { [weak self] prepared in
            self?.eventQueue.async { [weak self] in self?.finishConnectionRecovery(token: recovery.id, prepared: prepared, attribution: attribution) }
        }
        if speechReserved, let speechRecoveryHandler { speechRecoveryHandler(recovery.sid, complete) }
        else { complete(!speechReserved) }
    }

    func finishConnectionRecovery(token: UUID, prepared: Bool, attribution: String) {
        lock.lock(); defer { lock.unlock() }
        guard connectionOnline, var recovery = connectionRecovery, recovery.id == token,
              var current = session, current.id == recovery.sid else { return }
        guard prepared else {
            recovery.preparing = false; connectionRecovery = recovery
            lastCaptionResult = ["recovery": "failed", "sid": current.id, "error": "主机音频恢复准备失败。"]; return
        }
        do {
            if recovery.requiresBLEReport {
                try send(0x17, type: 2, body: ["sid": current.id, "code": 1, "final_settings": activePromptSettings])
                try send(0x17, type: 3, body: ["sid": current.id, "reason_code": 9, "text": ""])
            }
            current.phase = "active"; session = current; connectionRecovery = nil
            lastSession = sessionInfo(current); lastSession["recoveryAttribution"] = attribution
            lastCaptionResult = ["recovery": "sent", "sid": current.id, "attribution": attribution, "visible": "unverified"]
            speechStateHandler?(0x17, current.id, "active", 9, mach_absolute_time())
        } catch {
            recovery.preparing = false; connectionRecovery = recovery
            lastCaptionResult = ["recovery": "failed", "sid": current.id, "error": error.localizedDescription]
        }
    }

    func captionSettingsRoute(method: String, path: String, body: [String: Any], forSpeech: Bool) throws -> (Int, [String: Any])? {
        guard ["/v1/caption-settings", "/v1/caption-settings/display", "/v1/captions/config", "/v1/prompts/settings"].contains(path) else { return nil }
        lock.lock(); defer { lock.unlock() }
        switch (method, path) {
        case ("GET", "/v1/caption-settings"): return (200, captionSettingsStatus())
        case ("PATCH", "/v1/caption-settings/display"):
            let proposed = try validatedDisplayConfig(body, merging: displayDraft), previous = displayDraft
            displayDraft = proposed
            do { try persistCaptionPreferences() } catch { displayDraft = previous; throw error }
            return (200, captionSettingsStatus())
        case ("POST", "/v1/captions/config"):
            guard !speechReserved, lifeLogObservationID == nil, session?.protocolID != 0x17 else {
                throw BridgeError(status: 409, message: "请先停止实时提示或收音，再应用字幕显示配置。")
            }
            let scope = body["scope"] as? String ?? "global"
            guard ["temporary", "global"].contains(scope) else { throw BridgeError(status: 400, message: "scope must be temporary or global") }
            if let requested = body["sid"] as? String, let current = session, requested != current.id {
                throw BridgeError(status: 409, message: "字幕预览会话已变化，请刷新后重试。")
            }
            if scope == "global" {
                pendingGlobalDisplay = true; try persistCaptionPreferences()
                if let current = session, current.protocolID == 0x13 {
                    try send(0x13, type: 3, body: ["sid": current.id, "reason_code": 10, "text": ""])
                    lastSession = sessionInfo(current, active: false); lastSession["phase"] = "closed"
                    session = nil; arbitrator.release(exact: .captions)
                }
            }
            do {
                let result = try applyCaptionDisplay(scope: scope)
                return (result["acknowledged"] as? Bool == true ? 200 : 202, result)
            } catch {
                if scope == "global" {
                    lastCaptionResult = ["sent": false, "deferred": true, "error": error.localizedDescription]
                    var st = captionSettingsStatus(); st["result"] = lastCaptionResult; return (202, st)
                }
                throw error
            }
        case ("POST", "/v1/prompts/settings"):
            let previous = promptPreferences; var proposed = previous
            if let language = body["language"] as? String {
                guard Self.promptLanguages.contains(language) else { throw BridgeError(status: 400, message: "不支持的实时提示语言。") }
                proposed["language"] = language
            }
            if let scenario = body["scenario"] as? String {
                guard ["group_conversation", "face_to_face"].contains(scenario) else { throw BridgeError(status: 400, message: "scenario must be group_conversation or face_to_face") }
                proposed["scenario"] = scenario
            }
            if let current = session, current.protocolID == 0x17 {
                guard current.ready, connectionRecovery == nil else { throw BridgeError(status: 409, message: "等待当前实时提示会话确认或恢复后再修改设置。") }
                if let requested = body["sid"] as? String, requested != current.id { throw BridgeError(status: 409, message: "实时提示会话已变化。") }
                let activeLanguage = activePromptSettings["source_language"] as? String ?? previous["language"]
                guard !speechReserved || forSpeech || body["language"] == nil || proposed["language"] == activeLanguage else {
                    throw BridgeError(status: 409, message: "活动收音的语言更新须经过主机 ASR 控制器。")
                }
                var settings = promptSettings(proposed)
                if body["language"] == nil, let activeLanguage { settings["source_language"] = activeLanguage; settings["target_language"] = activeLanguage }
                let started = Date(); promptPreferences = proposed
                do { try persistCaptionPreferences() } catch { promptPreferences = previous; throw error }
                do { try send(0x17, type: 2, body: ["sid": current.id, "code": 1, "final_settings": settings]) }
                catch { promptPreferences = previous; try? persistCaptionPreferences(); throw error }
                pendingPromptUpdate = (current.id, started, previous, activePromptSettings, settings)
                activePromptSettings = settings
                lastCaptionResult = ["sent": "prompt_settings", "sid": current.id, "applicationAccepted": NSNull(), "visible": "unverified"]
            } else {
                promptPreferences = proposed
                do { try persistCaptionPreferences() } catch { promptPreferences = previous; throw error }
                lastCaptionResult = ["saved": true, "sent": false]
            }
            return (200, captionSettingsStatus())
        default: return nil
        }
    }

    func persistCaptionPreferences() throws {
        try FileManager.default.createDirectory(at: captionSettingsURL.deletingLastPathComponent(), withIntermediateDirectories: true)
        try JSONSerialization.data(withJSONObject: ["display": displayDraft, "prompts": promptPreferences, "pendingGlobal": pendingGlobalDisplay])
            .write(to: captionSettingsURL, options: .atomic)
    }

    func promptSettings(_ preferences: [String: String]) -> [String: Any] {
        let language = preferences["language"] ?? "zh-CN"
        return ["mode": "conversation", "source_language": language, "target_language": language,
            "save_audio": false, "direction": preferences["scenario"] == "group_conversation" ? "around" : "ahead"]
    }

    func validatedDisplayConfig(_ input: [String: Any], merging base: [String: Any]) throws -> [String: Any] {
        var result = base
        for key in ["font_size", "content_width", "max_lines"] where input[key] != nil {
            guard let value = input[key] as? Int else { throw BridgeError(status: 400, message: "\(key) must be an integer") }
            result[key] = value
        }
        for key in ["position", "straight_view"] where input[key] != nil {
            guard let value = input[key] as? String else { throw BridgeError(status: 400, message: "\(key) must be a string") }
            if key == "straight_view", !["original", "translation"].contains(value) { throw BridgeError(status: 400, message: "straight_view must be original or translation") }
            result[key] = value
        }
        if input["is_display"] != nil {
            guard let value = input["is_display"] as? Bool else { throw BridgeError(status: 400, message: "is_display must be Boolean") }
            result["is_display"] = value
        }
        return result
    }

    func mergeEffectiveDisplay(_ config: [String: Any]) {
        for key in ["font_size", "content_width", "max_lines", "position", "is_display", "straight_view"] {
            if let value = config[key], !(value is NSNull) { effectiveDisplay[key] = value }
        }
    }

    func sessionInfo(_ value: Session, active: Bool = true) -> [String: Any] {
        ["active": active, "sid": value.id, "business": Int(value.protocolID), "ready": value.ready,
         "phase": value.phase, "startedAt": value.startedAt.timeIntervalSince1970]
    }

    func captionSettingsStatus() -> [String: Any] {
        ["displayDraft": displayDraft, "effectiveDisplay": effectiveDisplay, "prompts": promptPreferences,
         "activePromptSettings": activePromptSettings, "pendingGlobal": pendingGlobalDisplay,
         "promptUpdatePending": pendingPromptUpdate != nil, "session": session.map { sessionInfo($0) } ?? lastSession,
         "result": lastCaptionResult, "hostLanguageHotReload": true, "clearAt": clearAt?.timeIntervalSince1970 as Any? ?? NSNull()]
    }

    func applyCaptionDisplay(scope: String, clientOperationID: String? = nil) throws -> [String: Any] {
        try transport.ensureConnected()
        let id = scope == "temporary" ? session?.id ?? UUID().uuidString : UUID().uuidString
        var config = displayDraft
        config["is_display"] = scope == "temporary" && (displayDraft["is_display"] as? Bool ?? true)
        let started = Date(), opID = UUID(), gen = transport.currentConnectionGeneration, previousSession = session
        if scope == "temporary" {
            session = Session(id: id, protocolID: 0x13, ready: false, startedAt: started, operationID: opID, writerGeneration: gen, clientOperationID: clientOperationID)
        }
        displayRequest = (id, scope, started)
        do { try send(0x13, type: 7, body: ["sid": id, "force": false, "scope": scope, "config": config]) }
        catch {
            if scope == "temporary", session?.operationID == opID, session?.writerGeneration == gen { session = previousSession }
            displayRequest = nil; throw error
        }
        let reply = transport.waitForMessage(timeout: 8) {
            $0.protocolID == 0x13 && $0.messageType == 8 && $0.receivedAt >= started && $0.json?["sid"] as? String == id
        }
        var result: [String: Any] = ["sid": id, "scope": scope, "sent": true, "acknowledged": reply != nil, "visible": "unverified"]
        if let json = reply?.json {
            let accepted = json["code"] as? Int == 1
            result["accepted"] = accepted; result["reply"] = json
            if accepted {
                if let returned = json["effective_config"] as? [String: Any] { mergeEffectiveDisplay(returned) }
                if scope == "temporary", session?.operationID == opID, session?.writerGeneration == gen { session?.ready = true; session?.phase = "active" }
                else if scope == "global" { pendingGlobalDisplay = false; try persistCaptionPreferences() }
            } else if scope == "temporary", let current = session, current.operationID == opID, current.writerGeneration == gen {
                lastSession = sessionInfo(current, active: false); lastSession["phase"] = "failed"; session = previousSession
            }
        }
        lastCaptionResult = result
        var st = captionSettingsStatus(); st["result"] = result
        return st.merging(result) { _, new in new }
    }

    func cancelScheduledClear() { scheduledClear?.cancel(); scheduledClear = nil; clearAt = nil; contentRevision = UUID() }

    func clearDisplay(_ current: Session) throws {
        var content: [String: Any] = ["source_transcript": "　", "target_translation": "　"]
        if current.protocolID == 0x17 { content["keyword_info"] = NSNull(); content["label"] = 0 }
        try send(current.protocolID, type: 5, body: ["sid": current.id, "mode": current.protocolID == 0x17 ? 4 : 3, "status": 1, "content": content])
        cancelScheduledClear()
        lastCaptionResult = ["sid": current.id, "sent": "clear", "session_kept": true, "clearedAt": Date().timeIntervalSince1970, "visible": "unverified"]
    }

    func scheduleClear(after milliseconds: Int, session current: Session) {
        let revision = contentRevision; clearAt = Date().addingTimeInterval(Double(milliseconds) / 1000)
        let work = DispatchWorkItem { [weak self] in
            guard let self else { return }
            self.lock.lock(); defer { self.lock.unlock() }
            guard self.contentRevision == revision, self.session?.operationID == current.operationID,
                  self.session?.phase == "active", self.connectionOnline else { return }
            do { try self.clearDisplay(current) }
            catch { self.lastCaptionResult = ["sent": "clear", "error": error.localizedDescription, "sid": current.id] }
        }
        scheduledClear = work; eventQueue.asyncAfter(deadline: .now() + .milliseconds(milliseconds), execute: work)
    }
}
