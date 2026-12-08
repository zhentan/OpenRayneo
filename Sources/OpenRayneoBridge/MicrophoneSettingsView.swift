// Copyright 2026 Tobi1chi
// SPDX-License-Identifier: Apache-2.0

import SwiftUI

@MainActor
struct MicrophoneSettingsView: View {
    @ObservedObject var bridge: DesktopBridge
    let unavailable: Bool

    var body: some View {
        VStack(alignment: .leading, spacing: 12) {
            SectionTitle(
                L("眼镜虚拟麦克风", "Glasses Virtual Microphone"),
                detail: L("系统输入设备 OpenRayneo iO Microphone 支持按需自动开启，并可实时切换佩戴者/环境/混音通道。",
                          "OpenRayneo iO Microphone starts on demand when an app opens it and switches source live.")
            )
            HStack(spacing: 10) {
                StatusChip(
                    text: bridge.builtInMicrophonesReady
                        ? L("OpenRayneo iO Microphone 已就绪", "OpenRayneo iO Microphone Ready")
                        : L("尚未安装虚拟麦克风驱动", "Virtual Mic Driver Not Installed"),
                    active: bridge.builtInMicrophonesReady
                )
                if bridge.micActiveConsumers > 0 {
                    StatusChip(text: bridge.micDemandOwned ? L("按需收音活跃", "On-Demand Active") : L("麦克风占用中", "Mic Client Active"))
                }
                Spacer()
                Button(L("刷新设备", "Refresh")) { bridge.refreshVirtualAudioDevices() }
                    .disabled(unavailable || bridge.microphoneForwarding)
                Button(bridge.builtInMicrophonesReady ? L("重新安装驱动…", "Reinstall Driver…") : L("安装内置驱动…", "Install Driver…")) {
                    bridge.openVirtualMicrophoneInstaller()
                }.disabled(unavailable || bridge.activeSession?.isAudio == true)
            }
            HStack(spacing: 16) {
                Picker(L("按需模式", "Demand Mode"), selection: Binding(
                    get: { bridge.micDemandMode },
                    set: { bridge.setMicDemandMode($0) }
                )) {
                    Text(L("自动 (Auto)", "Auto")).tag(VirtualMicDemandMode.auto)
                    Text(L("关闭 (Off)", "Off")).tag(VirtualMicDemandMode.off)
                    Text(L("常开 (On)", "On")).tag(VirtualMicDemandMode.on)
                }.pickerStyle(.segmented).frame(maxWidth: 260)
                Picker(L("音频源", "Source"), selection: Binding(
                    get: { bridge.micSourceMode },
                    set: { bridge.setMicSourceMode($0) }
                )) {
                    Text(L("佩戴者", "Wearer")).tag(VirtualMicSourceMode.wearer)
                    Text(L("环境", "Ambient")).tag(VirtualMicSourceMode.ambient)
                    Text(L("混音", "Mix")).tag(VirtualMicSourceMode.mix)
                }.pickerStyle(.segmented).frame(maxWidth: 240)
            }
            Picker(L("手动模式自动停止", "Manual Auto-Stop"), selection: $bridge.microphoneDuration) {
                Text(L("10 分钟", "10 min")).tag(600)
                Text(L("1 小时", "1 hour")).tag(3_600)
                Text(L("6 小时", "6 hours")).tag(21_600)
            }.frame(width: 280).disabled(bridge.microphoneForwarding)
            HStack(spacing: 10) {
                Button(L("打开声音设置", "Sound Settings")) { bridge.openSoundSettings() }
                Button(L("恢复音频输出", "Recover Output")) { bridge.recoverMicrophoneOutput() }
                    .disabled(unavailable || bridge.activeSession != .prompts || !bridge.microphoneForwarding)
                Text(statusSummary).font(.caption).foregroundStyle(.secondary)
            }
        }.onAppear { bridge.refreshVirtualAudioDevices() }
    }

    private var statusSummary: String {
        if bridge.microphoneForwarding {
            if bridge.microphoneRecovering { return L("音频设备暂不可用，正在恢复", "Recovering audio output") }
            if bridge.microphoneAudioState == "waiting" { return L("等待眼镜上传音频", "Waiting for glasses audio") }
            return bridge.micDemandOwned ? L("按需转送中（空闲自动退出）", "Streaming on demand") : L("正在转送眼镜音频", "Streaming glasses audio")
        }
        return bridge.micActiveConsumers > 0
            ? L("检测到应用正在占用麦克风", "Active consumer detected on virtual mic")
            : L("当前空闲，等待应用打开或手动开启", "Idle — waiting for app demand or manual start")
    }
}
