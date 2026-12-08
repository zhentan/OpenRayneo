// Copyright 2026 Tobi1chi
// SPDX-License-Identifier: Apache-2.0

import AppKit
import Foundation

extension DesktopBridge {
    var builtInMicrophonesReady: Bool {
        virtualAudioDevices.contains { $0.id == VirtualMicrophone.primaryDeviceUID }
    }

    func enterMicrophoneMode() {
        perform("正在进入麦克风模式…") {
            self.refreshVirtualAudioDevices()
            guard self.builtInMicrophonesReady else {
                throw DesktopError(message: "请先在“设备连接”安装内置驱动并刷新设备，再进入麦克风模式。")
            }
            try await self.prepareDisplay(.prompts, reopen: true, microphone: true)
            if let content = self.lastPromptContent {
                _ = try await self.request("/v1/prompts/text", body: content)
            }
            self.notice = "已进入麦克风模式；声音设备切换期间会保留眼镜页面。"
        }
    }

    func recoverMicrophoneOutput() {
        perform("正在恢复音频输出…") {
            let result = try await self.request("/v1/virtual-mic/recover", body: [:])
            self.updateAudio(result)
            self.notice = "已重新检查音频输出，眼镜页面保持开启。"
        }
    }

    func refreshVirtualAudioDevices() {
        do { virtualAudioDevices = try VirtualMicrophone.availableDevices() }
        catch { errorMessage = error.localizedDescription }
    }

    func openVirtualMicrophoneInstaller() {
        guard let installer = Bundle.main.url(forResource: "OpenRayneoAudio", withExtension: "pkg") else {
            errorMessage = "未找到内置驱动安装包，请使用 scripts/build-app.sh 重新构建应用。"
            return
        }
        if NSWorkspace.shared.open(installer) {
            notice = "请在系统安装器中完成内置驱动安装；安装完成后会自动重载音频服务，返回点击“刷新设备”即可。"
        } else { errorMessage = "无法打开内置驱动安装包。" }
    }

    func openSoundSettings() {
        if let url = URL(string: "x-apple.systempreferences:com.apple.Sound-Settings.extension") { NSWorkspace.shared.open(url) }
    }

    func setMicDemandMode(_ mode: VirtualMicDemandMode) {
        micDemandMode = mode
        guard serviceRunning else { return }
        Task {
            do {
                let res = try await request("/v1/virtual-mic/mode", body: ["demandMode": mode.rawValue], timeout: 5)
                syncVirtualMicMode(from: res)
            } catch { errorMessage = error.localizedDescription }
        }
    }

    func setMicSourceMode(_ source: VirtualMicSourceMode) {
        micSourceMode = source
        guard serviceRunning else { return }
        Task {
            do {
                let res = try await request("/v1/virtual-mic/mode", body: ["sourceMode": source.rawValue], timeout: 5)
                syncVirtualMicMode(from: res)
            } catch { errorMessage = error.localizedDescription }
        }
    }

    func syncVirtualMicMode(from data: [String: Any]) {
        if let raw = data["demandMode"] as? String, let mode = VirtualMicDemandMode(rawValue: raw) { micDemandMode = mode }
        if let raw = data["sourceMode"] as? String, let src = VirtualMicSourceMode(rawValue: raw) { micSourceMode = src }
        if let count = data["activeConsumers"] as? Int { micActiveConsumers = count }
        if let demand = data["demandOwned"] as? Bool { micDemandOwned = demand }
    }
}
