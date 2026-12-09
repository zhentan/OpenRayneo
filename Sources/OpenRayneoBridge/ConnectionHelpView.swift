// Copyright 2026 Tobi1chi
// SPDX-License-Identifier: Apache-2.0

import SwiftUI

@MainActor
struct DeviceSetupPanel: View {
    @ObservedObject var bridge: DesktopBridge
    let unavailable: Bool

    var body: some View {
        VStack(alignment: .leading, spacing: 14) {
            VStack(alignment: .leading, spacing: 14) {
                setupStep(1, title: L("发现并配对", "Discover & Pair"), complete: bridge.verifiedPairingAddress == bridge.selectedAddress,
                          detail: bridge.selectedDevice.map { L("已选择 \($0.name)", "Selected \($0.name)") } ?? L("让眼镜进入配对模式，点击下方按钮发现并配对。", "Put glasses in pairing mode and click below to discover and pair."))
                HStack(spacing: 12) {
                    Button(L("添加并配对眼镜", "Pair New Glasses"), systemImage: "plus") { bridge.pairAndConnect() }
                        .disabled(unavailable || bridge.refreshingDevices)
                    Text(L("已有配对可保留使用；需要修复时可明确选择重新配对。", "Existing pairings can be reused; re-pair only when troubleshooting.")).font(.caption).foregroundStyle(.secondary)
                }.padding(.leading, 40)
                if bridge.pairingActive {
                    VStack(alignment: .leading, spacing: 10) {
                        Text(L("请保持眼镜开机、手机蓝牙关闭。开始后不要同时忽略 Mac 配对或重新进入眼镜配对模式；如弹出数字，请核对。", "Keep glasses awake and phone Bluetooth off. Confirm the passkey prompt if shown."))
                            .font(.callout).foregroundStyle(.secondary)
                        Button(L("取消配对流程", "Cancel Pairing")) { bridge.cancelPairing() }
                    }.padding(.leading, 40)
                }
            }.card()
            VStack(alignment: .leading, spacing: 14) {
                setupStep(2, title: L("连接眼镜", "Connect Glasses"), complete: bridge.connected,
                          detail: bridge.connected ? L("蓝牙认证与数据通道已建立。", "BLE authentication and data channel are ready.") : L("已配对的眼镜可直接连接；后台服务和鉴权令牌会自动准备。", "Paired glasses can connect directly; local API and auth token start automatically."))
                VStack(alignment: .leading, spacing: 10) {
                    HStack(spacing: 10) {
                        Button { bridge.connect() } label: { Label { Text(bridge.connected ? L("已连接", "Connected") : L("连接并启用 API", "Connect & Start API")) } icon: { GlassesGlyph() } }
                            .buttonStyle(.borderedProminent).disabled(bridge.connected || bridge.selectedAddress.isEmpty || unavailable)
                        Button(bridge.restartingService ? L("正在重启连接服务…", "Restarting Bridge…") : L("重启连接服务", "Restart Bridge"), systemImage: "arrow.clockwise") {
                            bridge.restartConnectionService()
                        }.disabled(bridge.selectedAddress.isEmpty || bridge.stopping || bridge.restartingService || bridge.pairingActive || bridge.refreshingDevices || bridge.officialDeviceOperationActive)
                    }.controlSize(.large)
                    Text(L("连接卡住时可重启服务，窗口保持打开、系统配对保留。当前显示或录音会话会结束，API 地址和令牌可能更新。", "Restart the bridge if connection stalls while keeping the window and pairing intact."))
                        .font(.caption).foregroundStyle(.secondary)
                }.padding(.leading, 40)
            }.card()
            VStack(alignment: .leading, spacing: 14) {
                setupStep(3, title: L("本机 API", "Local API"), complete: bridge.apiReady,
                          detail: bridge.apiReady ? L("健康检查和带令牌的设备查询已通过。", "Health check and authenticated device query succeeded.") : bridge.serviceRunning ? L("服务已启动，正在等待眼镜连接或 API 检查。", "Service running; waiting for glasses or API check.") : L("连接完成后，即可复制地址与调用命令。", "Address and curl example appear once connected."))
                VStack(alignment: .leading, spacing: 10) {
                    if bridge.serviceRunning {
                        Text(bridge.apiAddress).font(.system(.body, design: .monospaced)).textSelection(.enabled)
                        HStack {
                            Button(L("复制地址", "Copy URL")) { bridge.copyAPIAddress() }
                            Button(L("复制令牌", "Copy Token")) { bridge.copyAPIToken() }
                            Button(L("检查 API", "Verify API")) { bridge.checkAPI() }.disabled(unavailable)
                        }
                        Text(bridge.apiExample).font(.system(.caption, design: .monospaced)).textSelection(.enabled)
                            .padding(12).frame(maxWidth: .infinity, alignment: .leading)
                            .background(Token.textCodeBlockBackground, in: RoundedRectangle(cornerRadius: 10, style: .continuous))
                        Button(L("复制带令牌的调用示例", "Copy curl Example"), systemImage: "doc.on.doc") { bridge.copyAPIExample() }
                        if let verified = bridge.apiVerifiedAt {
                            Text(L("最近检查：\(verified.formatted(date: .omitted, time: .standard))", "Last verified: \(verified.formatted(date: .omitted, time: .standard))")).font(.caption).foregroundStyle(.secondary)
                        }
                    }
                    Text(L("API 仅供这台 Mac 调用。断开或退出后服务停止；再次连接时请以当前地址和令牌为准。", "Localhost-only API for this Mac. Stops on disconnect or quit."))
                        .font(.caption).foregroundStyle(.secondary)
                }.padding(.leading, 40)
            }.card()
            MicrophoneSettingsView(bridge: bridge, unavailable: unavailable).card()
            ConnectionHelpView(bridge: bridge)
        }
    }

    private func setupStep(_ number: Int, title: String, complete: Bool, detail: String) -> some View {
        HStack(alignment: .top, spacing: 12) {
            StepBadge(number: number, complete: complete)
            VStack(alignment: .leading, spacing: 4) {
                Text(title).font(.system(size: 15, weight: .semibold))
                Text(detail).foregroundStyle(.secondary).font(.callout)
            }.padding(.top, 4)
        }
    }
}

@MainActor
struct ConnectionHelpView: View {
    @ObservedObject var bridge: DesktopBridge

    var body: some View {
        DisclosureGroup(L("连接帮助与诊断", "Connection Help & Diagnostics")) {
            VStack(alignment: .leading, spacing: 10) {
                Text(L("首次使用：让眼镜进入配对模式，点击“添加并配对眼镜”。发现目标后建立系统配对，再独立确认记录保存，最后连接数据通道。",
                       "First time: put glasses in pairing mode and click Pair New Glasses to pair and connect."))
                Text(L("已有配对日常使用请选择“连接眼镜”。“添加并配对”会询问保留还是重新配对，不再自动删除已有记录。",
                       "For daily use with an existing pairing, click Connect Glasses."))
                Button(L("打开系统蓝牙设置", "Open Bluetooth Settings")) { bridge.openBluetoothSettings() }
                if let pid = bridge.serviceProcessID { Text(L("连接服务进程：\(pid)", "Bridge PID: \(pid)")).textSelection(.enabled) }
                if !bridge.apiAddress.isEmpty {
                    Text(L("本机 API：\(bridge.apiAddress)", "Local API: \(bridge.apiAddress)")).textSelection(.enabled)
                    Button(L("复制 API 令牌", "Copy API Token")) { bridge.copyAPIToken() }
                }
                if !bridge.diagnostics.isEmpty { Text(bridge.diagnostics).font(.system(.caption, design: .monospaced)).textSelection(.enabled) }
            }.font(.callout).foregroundStyle(.secondary).padding(.top, 8).frame(maxWidth: .infinity, alignment: .leading)
        }.card(padding: 16)
    }
}
