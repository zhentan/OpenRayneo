// Copyright 2026 Tobi1chi
// SPDX-License-Identifier: Apache-2.0

import AppKit
import Foundation

extension DesktopBridge {
    func setApplicationRegistrationPending(_ pending: Bool, address: String) {
        var addresses = Set(UserDefaults.standard.stringArray(forKey: "pendingApplicationRegistrations") ?? [])
        if pending { addresses.insert(address) } else { addresses.remove(address) }
        UserDefaults.standard.set(Array(addresses), forKey: "pendingApplicationRegistrations")
    }

    func ensureConnected() async throws {
        try Task.checkCancellation()
        if service?.isRunning != true { try await startService() }
        let status = try await request("/v1/device", method: "GET", timeout: 3)
        connected = status["rfcommConnected"] as? Bool == true && (status["ble"] as? [String: Any])?["ready"] as? Bool == true
        if !connected {
            try await waitForBluetooth(status)
            phase = "正在建立蓝牙连接"; notice = "正在认证眼镜并建立数据通道…"
            let response: [String: Any]
            do { response = try await request("/v1/device/connect", body: [:]) }
            catch {
                let failure = error
                if !Task.isCancelled, let state = try? await request("/v1/device", method: "GET", timeout: 3),
                   let ble = state["ble"] as? [String: Any] {
                    if ble["ready"] as? Bool == true {
                        throw DesktopError(message: "眼镜已完成 BLE 认证，但数据通道未建立。请先断开并保留诊断，不要反复点击连接。\n\(failure.localizedDescription)")
                    }
                    if (ble["lastError"] as? String)?.contains("scanning") == true {
                        throw DesktopError(message: "未收到眼镜广播。请先断开，再退出并重新进入眼镜配对模式，准备好后只重试一次。\n\(failure.localizedDescription)")
                    }
                }
                throw failure
            }
            connected = response["rfcommConnected"] as? Bool == true
            guard connected else { throw DesktopError(message: "眼镜尚未连接，请保持开机并靠近 Mac。") }
        }
        phase = "已连接"
        if apiVerifiedAt == nil { try await verifyAPI() }
        verifiedPairingAddress = selectedAddress
        setApplicationRegistrationPending(false, address: selectedAddress)
        notice = "眼镜已连接，本机 API 已就绪。"
    }

    func waitForBluetooth(_ initial: [String: Any]) async throws {
        var status = initial
        let deadline = Date().addingTimeInterval(90)
        while true {
            try Task.checkCancellation()
            let ble = status["ble"] as? [String: Any] ?? [:]
            let state = ble["bluetoothState"] as? Int ?? 0
            let authorization = ble["bluetoothAuthorization"] as? Int
            if state == 3 || authorization == 1 || authorization == 2 {
                throw DesktopError(message: "蓝牙访问未获授权，请在系统设置的“隐私与安全性 → 蓝牙”中允许 OpenRayneo。")
            }
            if state == 5 { return }
            if state == 4 { throw DesktopError(message: "Mac 蓝牙已关闭，请打开系统蓝牙后重试。") }
            if state == 2 { throw DesktopError(message: "这台 Mac 未提供可用的蓝牙支持。") }
            guard Date() < deadline else { throw DesktopError(message: "系统蓝牙尚未就绪。请处理权限弹窗后重新连接。") }
            phase = "等待系统蓝牙就绪"; notice = "正在等待系统蓝牙；如有权限弹窗，请允许 OpenRayneo。"
            try await Task.sleep(nanoseconds: 500_000_000)
            status = try await request("/v1/device", method: "GET", timeout: 3)
        }
    }

    func restoreDeviceSessionIfNeeded() async throws {
        guard activeSession == nil else { return }
        await nativeRecording.refresh()
        if nativeRecording.active { notice = "眼镜正在原生录音，已恢复录音状态。"; return }
        let restored = try await request("/v1/teleprompter/check-state", body: [:], timeout: 12)
        teleprompterLibrary.ingestPlayback(restored)
        if restored["running"] as? Bool == true { activeSession = .teleprompter; notice = "已恢复眼镜上的提词会话与阅读位置。"; return }
        if restored["previewing"] as? Bool == true { notice = "眼镜正在预览稿件，已恢复稿件状态。"; return }
        notice = "眼镜已连接，Agent API 已就绪。收音与显示按需开启。"
    }

    func startService(localOnly: Bool = false) async throws {
        guard service?.isRunning != true else { throw DesktopError(message: "旧连接服务尚未退出，未启动新进程。") }
        guard localOnly || !selectedAddress.isEmpty else { throw DesktopError(message: "请先点击“添加并配对眼镜”，或刷新已配对设备列表。") }
        activeSession = nil; inFlightOperation = nil; microphoneForwarding = false; apiVerifiedAt = nil
        stderrPipe?.fileHandleForReading.readabilityHandler = nil
        monitor?.cancel(); visibilityTask?.cancel(); visibilityTask = nil; visibilityTaskID = UUID()
        lastSynchronizedGeneration = nil; appForeground = NSApp.isActive
        let port = try Self.availablePort()
        let child = Process()
        child.executableURL = Bundle.main.executableURL
        child.arguments = localOnly ? ["--headless", "--local-services-only"] : ["--headless"]
        localServicesOnly = localOnly
        token = UUID().uuidString.replacingOccurrences(of: "-", with: "")
        var environment = ProcessInfo.processInfo.environment
        environment["OPENRAYNEO_API_TOKEN"] = token; environment["OPENRAYNEO_PORT"] = String(port)
        environment["RAYNEO_ADDRESS"] = selectedAddress
        let registrationPending = UserDefaults.standard.stringArray(forKey: "pendingApplicationRegistrations")?.contains(selectedAddress) == true
        environment["OPENRAYNEO_CONNECTION_INTENT"] = (registrationPending ? ConnectionIntent.register : .reconnect).rawValue
        environment["OPENRAYNEO_APP_FOREGROUND"] = appForeground ? "1" : "0"
        child.environment = environment; child.standardInput = FileHandle.nullDevice; child.standardOutput = FileHandle.nullDevice
        let pipe = Pipe(); child.standardError = pipe; stderrText = ""
        pipe.fileHandleForReading.readabilityHandler = { [weak self, weak child] handle in
            let data = handle.availableData; guard !data.isEmpty else { return }
            Task { @MainActor in
                guard let self, let child, self.service === child else { return }
                self.stderrText = String((self.stderrText + String(decoding: data, as: UTF8.self)).suffix(4000))
            }
        }
        child.terminationHandler = { [weak self] process in
            Task { @MainActor in
                guard let self, self.service === process, !self.stopping else { return }
                self.connected = false; self.serviceRunning = false; self.serviceProcessID = nil
                self.activeSession = nil; self.inFlightOperation = nil; self.microphoneForwarding = false
                self.videoPlayback?.cancel(); self.apiVerifiedAt = nil; self.phase = "后台服务已退出"
                self.errorMessage = self.stderrText.isEmpty ? "后台服务已退出，请重新连接。" : self.stderrText
            }
        }
        try child.run()
        service = child; serviceProcessID = child.processIdentifier; stderrPipe = pipe
        apiAddress = "http://127.0.0.1:\(port)"; serviceRunning = true; phase = "正在启动后台服务"
        UserDefaults.standard.set(selectedAddress, forKey: "selectedGlasses")
        do {
            var ready = false
            for _ in 0..<40 {
                try Task.checkCancellation()
                guard child.isRunning else { throw DesktopError(message: stderrText.isEmpty ? "后台服务启动失败。" : stderrText) }
                if (try? await request("/v1/device", method: "GET", timeout: 0.5)) != nil { ready = true; break }
                try await Task.sleep(nanoseconds: 100_000_000)
            }
            guard ready else { throw DesktopError(message: "后台服务启动超时，请重试。") }
            if !localOnly { scheduleVisibilitySync(); await visibilityTask?.value }
            guard service === child else { return }
            guard child.isRunning else { throw DesktopError(message: "连接服务已退出，请重新连接。") }
            if !localOnly { startMonitoring() }
        } catch {
            let stopped = await BridgeProcessLifecycle.stop(child)
            serviceRunning = !stopped; if stopped { serviceProcessID = nil }
            throw error
        }
    }

    func startMonitoring() {
        monitor?.cancel()
        monitor = Task {
            while !Task.isCancelled, service?.isRunning == true {
                if let data = try? await request("/v1/device", method: "GET", timeout: 2) {
                    guard !Task.isCancelled else { return }
                    let deviceConnected = data["rfcommConnected"] as? Bool == true && (data["ble"] as? [String: Any])?["ready"] as? Bool == true
                    if connected != deviceConnected { connected = deviceConnected; if deviceConnected { scheduleVisibilitySync() } }
                    if !connected { apiVerifiedAt = nil }
                    if let native = data["nativeAssistant"] as? [String: Any] {
                        let wakeCode = (native["wake"] as? [String: Any])?["rc"] as? Int ?? 0
                        nativeAssistantActive = native["active"] as? Bool == true && (1...6).contains(wakeCode)
                        nativeAssistantAudioPackets = native["audioPackets"] as? Int ?? 0
                        if activeSession == .nativeAssistant, native["capturing"] as? Bool != true { activeSession = nil }
                        if let id = native["wakeID"] as? String, id != nativeWakeID {
                            nativeWakeID = id; notice = "眼镜助手已唤醒。可在 Mac 继续交互，或由本机 Agent 接管。"
                        }
                    }
                    let ble = data["ble"] as? [String: Any] ?? [:], rawPhase = ble["phase"] as? String ?? "idle"
                    let names = ["idle": "等待连接", "waitingForBluetooth": "等待系统蓝牙", "scanning": "正在寻找眼镜", "connecting": "正在连接眼镜", "discoveringServices": "正在发现蓝牙服务", "discoveringCharacteristics": "正在准备蓝牙通道", "readingIdentity": "正在核对眼镜身份", "subscribing": "正在准备通知通道", "exchangingDeviceInfo": "正在交换设备信息", "authenticating": "正在认证眼镜", "authenticated": "正在打开数据通道", "failed": "连接失败"]
                    let link = data["dataLink"] as? [String: Any] ?? [:]
                    let synchronization = data["synchronization"] as? [String: Any] ?? [:], syncPhase = synchronization["phase"] as? String ?? "idle"
                    if connected { phase = ["queued", "syncing"].contains(syncPhase) ? "已连接，正在恢复状态" : "已连接" }
                    else {
                        let phases = ["recovering": "正在恢复连接", "waitingForBLE": "正在恢复 BLE 认证", "queryingSDP": "正在查询数据通道",
                            "openingSPP": "正在恢复数据通道", "backoff": "等待重试连接", "waitingToRetry": "眼镜暂不可用，将自动重试", "suspended": "连接恢复已暂停"]
                        phase = phases[link["phase"] as? String ?? ""] ?? (ble["bluetoothState"] as? Int == 0 ? "等待系统蓝牙就绪" : names[rawPhase] ?? "连接阶段：\(rawPhase)")
                    }
                    if connected, ["ready", "partial"].contains(syncPhase), let generation = synchronization["generation"] as? Int, generation != lastSynchronizedGeneration {
                        lastSynchronizedGeneration = generation; await nativeRecording.refresh()
                    }
                    if let bytes = try? JSONSerialization.data(withJSONObject: data, options: [.prettyPrinted, .sortedKeys]) { diagnostics = String(decoding: bytes, as: UTF8.self) }
                } else if !Task.isCancelled {
                    if connected { connected = false }; apiVerifiedAt = nil; phase = "后台服务暂时无响应"
                }
                await ota.refresh()
                if let vm = try? await request("/v1/virtual-mic", method: "GET", timeout: 2) {
                    guard !Task.isCancelled else { return }
                    syncVirtualMicMode(from: vm)
                    if vm["running"] as? Bool == true {
                        let engine = vm["engine"] as? String
                        updateAudio(vm)
                        if engine == "virtual-microphone" { if activeSession == nil { activeSession = .prompts } }
                        else if engine == "apple-on-device" { activeSession = .asr }
                        else if engine == "recording-only" { activeSession = .recording }
                        else if engine == "assistant-realtime" { activeSession = .assistantAudio }
                    } else if activeSession == .prompts && microphoneForwarding {
                        updateAudio(vm)
                        if vm["stopping"] as? Bool != true { activeSession = nil }
                    }
                }
                if connected, let state = try? await request("/v1/lifelog", method: "GET", timeout: 2) {
                    guard !Task.isCancelled else { return }
                    updateLifeLog(state)
                    if state["observing"] as? Bool == true || state["finalizing"] as? Bool == true {
                        if activeSession != .lifeLog { activeSession = .lifeLog; notice = "AlwaysOn 正在采集，可在当前窗口停止。" }
                    } else if activeSession == .lifeLog {
                        activeSession = nil; notice = "全天智记观察已结束。"; recordingLibrary.refresh()
                    }
                }
                if connected, let display = try? await request("/v1/caption-settings", method: "GET", timeout: 2),
                   let session = display["session"] as? [String: Any] {
                    if session["active"] as? Bool == true, session["phase"] as? String == "active" {
                        if session["business"] as? Int == 0x17, ![.asr, .recording, .assistantAudio].contains(activeSession) { activeSession = .prompts }
                        if session["business"] as? Int == 0x13, ![.navigation, .video].contains(activeSession) { activeSession = .captions }
                    } else if activeSession == .prompts || activeSession == .captions {
                        activeSession = nil; microphoneForwarding = false
                    }
                }
                if activeSession == .asr || activeSession == .recording || activeSession == .assistantAudio,
                   let audio = try? await request("/v1/asr", method: "GET", timeout: 2) {
                    guard !Task.isCancelled else { return }
                    updateAudio(audio)
                    if audio["running"] as? Bool == false, audio["stopping"] as? Bool != true {
                        activeSession = nil; notice = "音频会话已结束。"
                    }
                }
                if connected, let state = try? await request("/v1/teleprompter", method: "GET", timeout: 2) {
                    guard !Task.isCancelled else { return }
                    teleprompterLibrary.ingestPlayback(state)
                    if state["running"] as? Bool == true {
                        if activeSession != .teleprompter { activeSession = .teleprompter; notice = "眼镜已开始提词播放。" }
                    } else if activeSession == .teleprompter {
                        activeSession = nil; notice = "提词播放已结束，阅读位置已保存在本机。"
                    }
                }
                try? await Task.sleep(nanoseconds: 1_000_000_000)
            }
        }
    }

    func updateLifeLog(_ data: [String: Any]) {
        if let enabled = data["observedEnabled"] as? Bool { lifeLogEnabled = enabled }
        let inspection = data["audioInspection"] as? [String: Any] ?? [:]
        lifeLogSeconds = inspection["decodedSeconds"] as? Double ?? 0
        lifeLogDecodeErrors = inspection["decodeErrors"] as? Int ?? 0
        let recording = inspection["recording"] as? [String: Any]
        recordingPath = recording?["path"] as? String; recordingFinalized = recording?["finalized"] as? Bool == true
        if let error = inspection["recordingError"] as? String { errorMessage = error }
        let channels = inspection["encodedChannelCounts"] as? [String: Int] ?? [:]
        lifeLogChannels = channels.isEmpty ? "尚未收到音频" : channels.keys.sorted().map { "\($0) 声道：\(channels[$0]!) 帧" }.joined(separator: "；")
        if let error = data["error"] as? String { errorMessage = error }
        if let error = inspection["captureError"] as? String { errorMessage = error }
    }

    func updateAudio(_ data: [String: Any]) {
        transcript = data["transcript"] as? String ?? ""
        audioSeconds = data["decodedSeconds"] as? Double ?? 0
        let microphones = data["virtualMicrophones"] as? [[String: Any]] ?? []
        microphoneAudioState = data["audioState"] as? String ?? "stopped"
        microphoneForwarding = data["running"] as? Bool == true && data["engine"] as? String == "virtual-microphone"
        microphoneRecovering = microphoneForwarding && microphones.contains { $0["recovering"] as? Bool == true }
        virtualMicrophoneName = microphones.compactMap { $0["deviceName"] as? String }.joined(separator: "、")
        if let recording = data["recording"] as? [String: Any] {
            recordingPath = recording["path"] as? String; recordingFinalized = recording["finalized"] as? Bool == true
        } else { recordingPath = nil; recordingFinalized = false }
        if let error = data["error"] as? String { errorMessage = error }
    }

    @discardableResult
    func shutdown(sendDeviceCommands: Bool = true) async -> Bool {
        await voiceLab.suspend(); assistant.cancelPromptTrial()
        recordingLibrary.cancel(); recordingLibrary.stopPlayback()
        memoryLibrary.cancelSummary(); currentLocationWeather.cancel()
        if assistant.active || assistant.starting || assistant.startingAudio || assistant.stopping { await assistant.stop(bridge: self) }
        guard !stopping else { return false }
        stopping = true; defer { stopping = false }
        await visibilityTask?.value
        phase = restartingService ? "正在重启连接服务" : "正在停止连接服务"
        pairing.cancel(); await cancelVideoPlayback()
        operationID = nil
        // Snapshot inFlightOperation BEFORE cancelling operation so its unwinding defer cannot erase the correlated ID.
        let pendingOp = inFlightOperation
        let previousOperation = operation, previousMonitor = monitor
        previousOperation?.cancel(); previousMonitor?.cancel()
        await previousOperation?.value; await previousMonitor?.value
        operation = nil; monitor = nil
        let cancelledOp = inFlightOperation ?? pendingOp
        inFlightOperation = nil
        if let child = service, child.isRunning {
            if sendDeviceCommands {
                await nativeRecording.refresh()
                if nativeRecording.active { await nativeRecording.command("stop") }
                if let inFlight = cancelledOp {
                    var stopBody: [String: Any] = ["clientOperationID": inFlight.clientOperationID]
                    if let wake = inFlight.wakeID { stopBody["wakeID"] = wake }
                    if let result = try? await request(inFlight.stopPath, body: stopBody, timeout: 10) {
                        if inFlight.stopPath == "/v1/lifelog/stop" { updateLifeLog(result) }
                        else { updateAudio(result) }
                        if activeSession?.stopPath == inFlight.stopPath { activeSession = nil }
                    }
                }
                if let current = activeSession {
                    let body: [String: Any] = current == .nativeAssistant ? ["wakeID": nativeCaptureID as Any? ?? NSNull()] : [:]
                    if let result = try? await request(current.stopPath, body: body, timeout: 10) {
                        if current == .lifeLog { updateLifeLog(result) }
                        else if current.isAudio { updateAudio(result) }
                        else if current == .teleprompter, let state = try? await request("/v1/teleprompter", method: "GET", timeout: 2) {
                            teleprompterLibrary.ingestPlayback(state)
                        }
                    }
                }
                _ = try? await request("/v1/device/visibility", body: ["isAppForeground": false], timeout: 3)
                _ = try? await request("/v1/device/recovery/suspend", body: [:], timeout: 3)
            }
            guard await BridgeProcessLifecycle.stop(child) else {
                connected = false; apiVerifiedAt = nil; busy = false; phase = "连接服务未能退出"
                errorMessage = "旧连接进程尚未退出，已停止重启流程。请保留诊断后重试。"; return false
            }
        }
        teleprompterLibrary.ingestPlayback([:])
        stderrPipe?.fileHandleForReading.readabilityHandler = nil; stderrPipe = nil
        service = nil; serviceProcessID = nil; connected = false; apiVerifiedAt = nil
        serviceRunning = false; activeSession = nil; inFlightOperation = nil; microphoneForwarding = false
        phase = "已断开"; busy = false; apiAddress = ""; diagnostics = ""; token = ""
        return true
    }
}
