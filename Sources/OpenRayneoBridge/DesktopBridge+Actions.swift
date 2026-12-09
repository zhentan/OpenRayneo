// Copyright 2026 Tobi1chi
// SPDX-License-Identifier: Apache-2.0

import AppKit
import Foundation
import UniformTypeIdentifiers

extension DesktopBridge {
    func showNavigation(direction: NavigationDirection, meters: Int, reopen: Bool = false) {
        perform("正在发送导航…") {
            try await self.prepareDisplay(.navigation, reopen: reopen)
            _ = try await self.request("/v1/captions/text", body: NavigationFrame.payload(direction: direction, meters: meters, compensateFirstCell: self.navigationFrameSent))
            self.navigationFrameSent = true
            self.notice = "导航已发送：\(meters == 0 ? "现在" : "\(meters)米后")\(direction.title)"
        }
    }

    func chooseVideo() {
        guard !videoImporting, !videoPlaying, !busy, !stopping else { return }
        let panel = NSOpenPanel()
        panel.allowedContentTypes = [.movie]; panel.allowsMultipleSelection = false; panel.canChooseDirectories = false
        guard panel.runModal() == .OK, let url = panel.url else { return }
        loadVideo(url)
    }

    func loadVideo(_ url: URL) {
        guard !videoImporting, !videoPlaying, !busy, !stopping else { return }
        let keepAspect = preserveVideoAspectRatio
        videoImporting = true; errorMessage = nil; notice = "正在解码视频：\(url.lastPathComponent)…"
        videoImport = Task {
            defer { videoImporting = false; videoImport = nil }
            do {
                let video = try await TextVideo.load(url, preserveAspectRatio: keepAspect)
                try Task.checkCancellation()
                lastVideoURL = url; textVideo = video; videoSeconds = 0
                videoPreview = video.frames[0].text(style: .fullWidth, inverted: false)
                notice = "视频已就绪，可选择字符模式播放。"
            } catch is CancellationError { notice = "已取消视频解码。" }
            catch { errorMessage = error.localizedDescription }
        }
    }

    func setPreserveVideoAspectRatio(_ enabled: Bool) {
        guard preserveVideoAspectRatio != enabled else { return }
        preserveVideoAspectRatio = enabled
        if let url = lastVideoURL, !videoImporting, !videoPlaying, !busy, !stopping { loadVideo(url) }
    }

    func cancelVideoImport() { videoImport?.cancel() }

    func showVideoAlignment() {
        perform("正在发送字符对齐标尺…") {
            try await self.prepareDisplay(.video, reopen: true)
            let text = TextVideoStyle.alignmentRuler
            _ = try await self.request("/v1/captions/text", body: ["text": text, "final": true])
            self.videoPreview = text
            self.notice = "请看七行左右两侧的竖线是否对齐；第二行中间为空白，这是正常的。"
        }
    }

    func playVideo(style: TextVideoStyle, fps: Int, inverted: Bool, alignUpdates: Bool, enhanceContrast: Bool = false) {
        guard let video = textVideo, !videoImporting, !videoPlaying, [5, 10].contains(fps) else { return }
        perform("正在打开字符视频…") {
            try await self.prepareDisplay(.video, reopen: true)
            self.videoPlaying = true; self.videoSeconds = 0
            self.notice = "正在播放字符视频（无声），可随时结束当前功能。"
            self.videoPlayback = Task {
                defer { self.videoPlaying = false }
                let started = ProcessInfo.processInfo.systemUptime
                var index = 0; var lastIndex: Int?
                do {
                    while !Task.isCancelled {
                        let elapsed = ProcessInfo.processInfo.systemUptime - started
                        if elapsed >= video.duration { break }
                        while index + 1 < video.frames.count, video.frames[index + 1].seconds <= elapsed { index += 1 }
                        if lastIndex != index {
                            let text = video.frames[index].text(style: style, inverted: inverted, enhanceContrast: enhanceContrast)
                            _ = try await self.request("/v1/captions/text", body: ["text": (alignUpdates && lastIndex != nil ? style.firstCellPadding : "") + text, "final": true])
                            try Task.checkCancellation()
                            self.videoPreview = text; lastIndex = index; self.videoSeconds = min(elapsed, video.duration)
                        }
                        let now = ProcessInfo.processInfo.systemUptime - started
                        let next = (floor(now * Double(fps)) + 1) / Double(fps)
                        try await Task.sleep(nanoseconds: UInt64(max(0, next - now) * 1_000_000_000))
                    }
                    try Task.checkCancellation()
                    self.videoSeconds = video.duration; self.notice = "视频播放结束，最后发送的画面保留在眼镜上。"
                } catch is CancellationError {
                } catch {
                    if !Task.isCancelled { self.errorMessage = error.localizedDescription; self.notice = "视频播放已停止，可重启连接服务后再试。" }
                }
            }
        }
    }

    func cancelVideoPlayback() async {
        let previous = videoPlayback; previous?.cancel(); await previous?.value
        videoPlayback = nil; videoPlaying = false
    }

    func showText(_ text: String, translation: String, prompt: Bool, reopen: Bool = false, final: Bool = true, clearAfterMilliseconds: Int = 0) {
        perform("正在发送文字…") {
            let mode: DesktopSession = prompt ? .prompts : .captions
            try await self.prepareDisplay(mode, reopen: reopen)
            var body: [String: Any] = ["text": text, "final": final, "clear_after_ms": clearAfterMilliseconds]
            if prompt { body["translation"] = translation }
            _ = try await self.request(prompt ? "/v1/prompts/text" : "/v1/captions/text", body: body)
            if prompt { self.lastPromptContent = body }
            self.notice = "文字已发送。"
        }
    }

    func clearDisplay(prompt: Bool) {
        perform("正在清空眼镜画面…") {
            _ = try await self.request(prompt ? "/v1/prompts/clear" : "/v1/captions/clear", body: [:])
            self.lastPromptContent = nil; self.notice = "已发送清屏，显示会话保持打开。"
        }
    }

    func notify(title: String, body: String) {
        perform("正在发送通知…") {
            try await self.ensureConnected()
            _ = try await self.request("/v1/notifications", body: ["title": title, "body": body])
            self.notice = "通知已发送。"
        }
    }

    func startTeleprompter(title: String, text: String, speed: Int) {
        perform("正在传输提词稿…") {
            try await self.ensureConnected(); try await self.stopCurrent()
            let op = InFlightOperation(stopPath: "/v1/teleprompter/stop", clientOperationID: UUID().uuidString, wakeID: nil)
            self.inFlightOperation = op
            defer { if self.inFlightOperation?.clientOperationID == op.clientOperationID { self.inFlightOperation = nil } }
            _ = try await self.request("/v1/teleprompter", body: ["title": title, "text": text, "speed": speed, "clientOperationID": op.clientOperationID])
            self.activeSession = .teleprompter; self.notice = "提词稿已发送。"
        }
    }

    func controlTeleprompter(_ action: String) {
        perform("正在控制提词器…") {
            _ = try await self.request("/v1/teleprompter/\(action)", body: [:])
            if let state = try? await self.request("/v1/teleprompter", method: "GET", timeout: 2) { self.teleprompterLibrary.ingestPlayback(state) }
            if action == "stop" { self.activeSession = nil }
            self.notice = action == "pause" ? "暂停指令已发送。" : action == "stop" ? "停止指令已发送。" : "继续指令已发送。"
        }
    }

    func synchronizeTeleprompterState() {
        perform("正在核对眼镜提词状态…") {
            let state = try await self.request("/v1/teleprompter/check-state", body: [:])
            self.teleprompterLibrary.ingestPlayback(state)
            if state["running"] as? Bool == true { self.activeSession = .teleprompter }
            else if self.activeSession == .teleprompter { self.activeSession = nil }
            self.notice = "眼镜提词状态已读回。"
        }
    }

    func startAudio(recognize: Bool, record: Bool, duration: Int, locale: String) {
        perform(recognize ? "正在启动语音识别…" : "正在启动录音…") {
            try await self.ensureConnected()
            if recognize {
                let permission = try await self.request("/v1/asr", method: "GET")
                if permission["speechAuthorization"] as? Int != 3 {
                    self.notice = "请在系统弹窗中允许语音识别。"
                    let authorized = try await self.request("/v1/asr/authorize", body: [:])
                    guard authorized["speechAuthorization"] as? Int == 3 else { throw DesktopError(message: "语音识别未获授权，请在系统隐私设置中允许 OpenRayneo。") }
                }
            }
            try await self.stopCurrent()
            let op = InFlightOperation(stopPath: "/v1/asr/stop", clientOperationID: UUID().uuidString, wakeID: nil)
            self.inFlightOperation = op
            defer { if self.inFlightOperation?.clientOperationID == op.clientOperationID { self.inFlightOperation = nil } }
            let result = try await self.request(recognize ? "/v1/asr/start" : "/v1/recording/start",
                body: ["locale": locale, "duration": duration, "record": record, "clientOperationID": op.clientOperationID])
            self.activeSession = recognize ? .asr : .recording; self.updateAudio(result)
            self.notice = recognize ? "正在使用眼镜麦克风识别语音。" : "正在录制眼镜双声道音频。"
        }
    }

    func startLifeLog(duration: Int, record: Bool) {
        perform("正在开启全天智记实验…") {
            try await self.ensureConnected(); try await self.stopCurrent()
            let op = InFlightOperation(stopPath: "/v1/lifelog/stop", clientOperationID: UUID().uuidString, wakeID: nil)
            self.inFlightOperation = op
            defer { if self.inFlightOperation?.clientOperationID == op.clientOperationID { self.inFlightOperation = nil } }
            let result = try await self.request("/v1/lifelog/observe", body: ["duration": duration, "inspect_audio": true, "record": record, "clientOperationID": op.clientOperationID])
            self.activeSession = .lifeLog; self.updateLifeLog(result)
            do {
                let reply = try await self.request("/v1/lifelog/switch", body: ["enabled": true])
                guard reply["accepted"] as? Bool == true else { throw DesktopError(message: reply["error"] as? String ?? "全天智记开关尚未确认成功。") }
            } catch { try? await self.stopCurrent(); throw error }
            self.notice = "全天智记观察已开始，可以自然说话或点击“触发一轮音频”。"
        }
    }

    func startAssistantLifeLog(duration: Int, preserveAudio: Bool = false, vadDelay: Int = 2) async throws {
        try await ensureConnected(); try await stopCurrent()
        let op = InFlightOperation(stopPath: "/v1/lifelog/stop", clientOperationID: UUID().uuidString, wakeID: nil)
        inFlightOperation = op
        defer { if inFlightOperation?.clientOperationID == op.clientOperationID { inFlightOperation = nil } }
        _ = try await request("/v1/lifelog/observe", body: ["duration": duration, "assistant_capture": true,
            "preserve_audio": preserveAudio, "vad_start_delay_sec": vadDelay, "clientOperationID": op.clientOperationID])
        activeSession = .lifeLog
        do {
            let reply = try await request("/v1/lifelog/switch", body: ["enabled": true])
            guard reply["accepted"] as? Bool == true else { throw DesktopError(message: reply["error"] as? String ?? "全天智记开关尚未确认成功。") }
        } catch { try? await stopCurrent(); throw error }
    }

    func startAssistantRealtime(duration: Int, channel: Int, sampleRate: Int = 16000, stereo: Bool = false) async throws -> String {
        try await ensureConnected(); try await stopCurrent()
        let op = InFlightOperation(stopPath: "/v1/assistant-audio/stop", clientOperationID: UUID().uuidString, wakeID: nil)
        inFlightOperation = op
        defer { if inFlightOperation?.clientOperationID == op.clientOperationID { inFlightOperation = nil } }
        let response = try await request("/v1/assistant-audio/start", body: ["duration": duration, "channel": channel, "sample_rate": sampleRate,
            "pcm_layout": stereo ? "stereo" : "mono", "save_latest": UserDefaults.standard.bool(forKey: RealtimeRecentRecordingSettings.key),
            "clientOperationID": op.clientOperationID])
        activeSession = .assistantAudio
        guard let sid = response["sid"] as? String else { throw DesktopError(message: "实时收音未返回会话标识") }
        return sid
    }

    func startAssistantNative(duration: Int) async throws -> String {
        try await ensureConnected()
        guard let id = nativeWakeID, nativeAssistantActive else {
            throw DesktopError(message: L("请先说“小雷小雷”唤醒眼镜。", "Say \"Hey RayNeo\" to wake the glasses first."))
        }
        try await stopCurrent()
        let op = InFlightOperation(stopPath: "/v1/assistant/native/stop", clientOperationID: UUID().uuidString, wakeID: id)
        inFlightOperation = op
        defer { if inFlightOperation?.clientOperationID == op.clientOperationID { inFlightOperation = nil } }
        _ = try await request("/v1/assistant/native/start", body: ["wakeID": id, "duration": duration, "clientOperationID": op.clientOperationID])
        activeSession = .nativeAssistant; nativeCaptureID = id
        return id
    }

    func assistantAudioEvents(after: Int, source: AssistantCaptureSource) async throws -> [String: Any] {
        let path = source == .native ? "/v1/assistant/native/audio" : source == .realtime ? "/v1/assistant-audio/events" : "/v1/lifelog/assistant-audio"
        var body: [String: Any] = ["after": after]
        if source == .native { body["wakeID"] = nativeCaptureID }
        return try await request(path, body: body, timeout: 3)
    }

    func stopAssistantCapture(source: AssistantCaptureSource, expectedSID: String? = nil) async throws {
        if source == .realtime, let expectedSID {
            _ = try await request("/v1/assistant-audio/stop", body: ["sid": expectedSID])
            if activeSession == .assistantAudio { activeSession = nil }
            return
        }
        if activeSession == (source == .native ? .nativeAssistant : source == .realtime ? .assistantAudio : .lifeLog) { try await stopCurrent() }
    }

    func displayAssistantReply(_ text: String, source: AssistantCaptureSource, sid: String?, clearAfterMilliseconds: Int = 0, query: String = "") async throws -> String {
        guard connected else { throw DesktopError(message: "眼镜未连接，结果已保留在 Mac") }
        if source == .native {
            guard nativeAssistantActive, let sid, sid == nativeWakeID else { throw DesktopError(message: "原生助手已退出，回复保留在 Mac。") }
            _ = try await request("/v1/assistant/native/reply", body: ["wakeID": sid, "text": text, "query": query], timeout: 5)
            return "native_assistant"
        }
        if source == .realtime {
            guard activeSession == .assistantAudio, let sid else { throw DesktopError(message: "实时提示收音会话已结束，回复保留在 Mac") }
            _ = try await request("/v1/prompts/text", body: ["sid": sid, "text": "AI 回复", "translation": text, "final": true, "clear_after_ms": clearAfterMilliseconds], timeout: 5)
            return "realtime_prompt"
        }
        guard activeSession == .lifeLog else { throw DesktopError(message: "AlwaysOn 会话已结束，回复保留在 Mac") }
        _ = try await request("/v1/notifications", body: ["title": "AI 回复", "body": text], timeout: 5)
        return "notification"
    }

    func triggerLifeLogAudio() {
        perform("正在请求一轮全天智记音频…") {
            let result = try await self.request("/v1/lifelog/record", body: [:])
            self.updateLifeLog(result); self.notice = "已请求一轮全天智记音频。"
        }
    }

    func prepareDisplay(_ mode: DesktopSession, reopen: Bool, microphone: Bool = false) async throws {
        try await ensureConnected()
        if activeSession == mode, !reopen { return }
        var promoteInPlace = false
        if mode == .prompts, microphone, builtInMicrophonesReady {
            if let vm = try? await request("/v1/virtual-mic", method: "GET", timeout: 2) {
                syncVirtualMicMode(from: vm); updateAudio(vm)
            }
            promoteInPlace = microphoneForwarding && micDemandOwned
        }
        if !promoteInPlace { try await stopCurrent() }
        let prefix = mode == .prompts ? "/v1/prompts" : "/v1/captions"
        let font = mode == .video ? 1 : 2, lines = mode == .video ? 7 : 5
        let op = InFlightOperation(stopPath: prefix + "/stop", clientOperationID: UUID().uuidString, wakeID: nil)
        inFlightOperation = op
        defer { if inFlightOperation?.clientOperationID == op.clientOperationID { inFlightOperation = nil } }
        var body: [String: Any] = ["font_size": font, "content_width": 100, "max_lines": lines, "clientOperationID": op.clientOperationID]
        if mode == .prompts {
            refreshVirtualAudioDevices()
            body["microphone_enabled"] = microphone && builtInMicrophonesReady
            body["duration"] = microphoneDuration
        }
        let response = try await request(prefix + "/start", body: body)
        guard response["accepted"] as? Bool == true else {
            var cleanup: [String: Any] = ["clientOperationID": op.clientOperationID]
            if let sid = response["sid"] as? String, !sid.isEmpty { cleanup["sid"] = sid }
            _ = try? await request(prefix + "/stop", body: cleanup, timeout: 5)
            if response["acknowledged"] as? Bool == true {
                let code = ((response["reply"] as? [String: Any])?["code"] as? NSNumber)?.intValue
                let detail = code.map { L("（错误码 \($0)）", " (code \($0))") } ?? ""
                throw DesktopError(message: L("眼镜拒绝了显示启动请求\(detail)，请确认眼镜已展开且未被其他模式占用后重试。",
                    "Glasses rejected the display start request\(detail). Ensure the glasses are unfolded and idle, then retry."))
            }
            throw DesktopError(message: L("未收到眼镜的显示启动确认（等待超时），请确认眼镜蓝牙连接正常并重试。",
                "Timed out waiting for display start confirmation from the glasses. Check Bluetooth and retry."))
        }
        activeSession = mode
        if mode == .prompts {
            updateAudio(response)
            if promoteInPlace { micDemandOwned = false }
        }
        if mode == .navigation || mode == .video {
            let config = (response["reply"] as? [String: Any])?["effective_config"] as? [String: Any]
            guard config?["font_size"] as? Int == font, config?["max_lines"] as? Int == lines, config?["content_width"] as? Int == 100 else {
                try await stopCurrent(); throw DesktopError(message: "眼镜返回了不同的布局配置，暂不发送字符网格。")
            }
        }
        try await Task.sleep(nanoseconds: 500_000_000)
    }

    func stopCurrent() async throws {
        await cancelVideoPlayback()
        guard let current = activeSession else { return }
        let result = try await request(current.stopPath, body: current == .nativeAssistant ? ["wakeID": nativeCaptureID as Any? ?? NSNull()] : [:])
        if current == .lifeLog { updateLifeLog(result) }
        else if current.isAudio { updateAudio(result) }
        else if current == .teleprompter, let state = try? await request("/v1/teleprompter", method: "GET", timeout: 2) {
            teleprompterLibrary.ingestPlayback(state)
        }
        activeSession = nil
    }

    func stopSession() {
        perform("正在结束当前功能…") { try await self.stopCurrent(); self.notice = "结束指令已发送。" }
    }

    func prepareNativeRecording() async throws {
        if assistant.active || assistant.starting || assistant.startingAudio { await assistant.stop(bridge: self) }
        try await stopCurrent()
    }

    func playTeleprompterDocument(id: String, title: String, text: String, settings: [String: Any]) async throws {
        try await prepareNativeRecording()
        let op = InFlightOperation(stopPath: "/v1/teleprompter/stop", clientOperationID: UUID().uuidString, wakeID: nil)
        inFlightOperation = op
        defer { if inFlightOperation?.clientOperationID == op.clientOperationID { inFlightOperation = nil } }
        _ = try await request("/v1/teleprompter", body: ["did": id, "title": title, "text": text, "settings": settings, "clientOperationID": op.clientOperationID])
        activeSession = .teleprompter; notice = "稿件已发送到眼镜。"
    }

    func revealRecording() { if let path = recordingPath { NSWorkspace.shared.activateFileViewerSelecting([URL(fileURLWithPath: path)]) } }
    func playRecording() { if recordingFinalized, let path = recordingPath { NSWorkspace.shared.open(URL(fileURLWithPath: path)) } }
    func copyAPIToken() { guard serviceRunning else { return }; NSPasteboard.general.clearContents(); NSPasteboard.general.setString(token, forType: .string); notice = "当前后台服务的 API 令牌已复制。" }
    func copyAPIAddress() { guard serviceRunning else { return }; NSPasteboard.general.clearContents(); NSPasteboard.general.setString(apiAddress, forType: .string); notice = "API 地址已复制。" }
    func copyAPIExample() { guard serviceRunning else { return }; NSPasteboard.general.clearContents(); NSPasteboard.general.setString(apiExample.replacingOccurrences(of: "<API_TOKEN>", with: token), forType: .string); notice = "已复制带令牌的查询命令，可在终端直接调用。" }

    func copyAgentConfiguration() {
        guard serviceRunning else { return }
        let skill = Bundle.main.resourceURL?.appendingPathComponent("AgentSkill/openrayneo-api").path ?? ""
        let payload: [String: String] = ["OPENRAYNEO_API_URL": apiAddress, "OPENRAYNEO_API_TOKEN": token, "skill_path": skill,
            "session_rule": "Check device, retain SID/wakeID; use /clear or clear_after_ms to clear without stopping.",
            "voice_input": "GET /v1/agent/events?after=CURSOR; native wake/exit: GET /v1/assistant/native; PCM: POST /v1/assistant/native/audio with wakeID/after",
            "voice_result": "Use replyTarget from ASR events: native POST /v1/assistant/native/reply {wakeID,text}; realtime POST /v1/prompts/text {sid,text,translation,final:true}",
            "records": "POST /v1/records/query {from,to,recordId,text}; POST /v1/records/derived {recordId,sourceRevision,kind,text,tags}; PATCH /v1/records/sync {peerURL,token,enabled:true}"]
        do {
            let data = try JSONSerialization.data(withJSONObject: payload, options: [.prettyPrinted, .sortedKeys])
            NSPasteboard.general.clearContents(); NSPasteboard.general.setString(String(decoding: data, as: UTF8.self), forType: .string)
            notice = "Agent 接入配置已复制，包含本机 API 令牌。"
        } catch { errorMessage = error.localizedDescription }
    }

    func checkAPI() {
        perform("正在检查 API…") {
            try await self.verifyAPI()
            self.notice = self.localServicesOnly ? "本机记录 API 健康检查与鉴权正常。" : "API 健康检查、鉴权和眼镜连接均正常。"
        }
    }
}
