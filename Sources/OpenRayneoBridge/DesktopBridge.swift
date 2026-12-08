// Copyright 2026 Tobi1chi
// SPDX-License-Identifier: Apache-2.0

import AppKit
import Darwin
import Foundation
import SwiftUI
import UniformTypeIdentifiers

struct PairedGlasses: Identifiable, Sendable {
    let id: String
    let name: String
    let deviceType: String?
    init(id: String, name: String, deviceType: String? = nil) {
        self.id = id; self.name = name; self.deviceType = deviceType
    }
}

enum DesktopSession: String {
    case navigation, video, captions, prompts, teleprompter, asr, recording, lifeLog, assistantAudio, nativeAssistant
    var isAudio: Bool { self == .asr || self == .recording || self == .prompts || self == .assistantAudio }
    var stopPath: String {
        switch self {
        case .navigation, .video, .captions: return "/v1/captions/stop"
        case .prompts: return "/v1/prompts/stop"
        case .teleprompter: return "/v1/teleprompter/stop"
        case .asr, .recording: return "/v1/asr/stop"
        case .lifeLog: return "/v1/lifelog/stop"
        case .assistantAudio: return "/v1/assistant-audio/stop"
        case .nativeAssistant: return "/v1/assistant/native/stop"
        }
    }
    var title: String {
        switch self {
        case .navigation: return "导航演示"
        case .video: return "字符视频"
        case .captions: return "实时字幕"
        case .prompts: return "实时提示"
        case .teleprompter: return "提词器"
        case .asr: return "语音识别"
        case .recording: return "录音"
        case .lifeLog: return "全天智记实验"
        case .assistantAudio: return "AI 实时双麦识别"
        case .nativeAssistant: return "眼镜原生助手"
        }
    }
}

struct DesktopError: LocalizedError {
    let message: String
    var errorDescription: String? { message }
}

struct InFlightOperation {
    let stopPath: String
    let clientOperationID: String
    let wakeID: String?
}

@MainActor
final class DesktopBridge: ObservableObject {
    lazy var homeContent = HomeContentModel(bridge: self)
    lazy var glassesSettings = GlassesSettingsModel(bridge: self)
    lazy var captionSettings = CaptionSettingsModel(bridge: self)
    lazy var schedules = SchedulesModel(bridge: self)
    lazy var calendarSync = CalendarSyncModel(bridge: self)
    lazy var currentLocationWeather = CurrentLocationWeatherModel(bridge: self)
    lazy var nativeRecording = NativeRecordingModel(bridge: self)
    lazy var recordingLibrary = RecordingLibraryModel(bridge: self)
    let voiceLab = LocalVoiceLab()
    let localASR = LocalASRSettings.shared
    lazy var memoryLibrary = MemoryLibraryModel(assistant: assistant)
    lazy var notificationMirror = NotificationMirrorModel(bridge: self)
    lazy var files = FileTransfersModel(bridge: self)
    lazy var dashboardCards = DashboardCardsModel(bridge: self)
    lazy var dashboardLayout = DashboardLayoutModel(bridge: self)
    lazy var mailDashboard = MailDashboardModel(bridge: self)
    lazy var maintenance = MaintenanceModel(bridge: self)
    lazy var feedback = OfficialFeedbackModel(bridge: self)
    lazy var teleprompterLibrary = TeleprompterLibraryModel(bridge: self)
    lazy var ota = OTAUpdateModel(bridge: self)
    lazy var cloudDevices = OfficialCloudDevicesModel(bridge: self)
    let assistant = DesktopAssistant()

    @Published var devices: [PairedGlasses] = []
    @Published var selectedAddress = ""
    @Published var connected = false
    @Published var serviceRunning = false
    @Published var serviceProcessID: Int32?
    @Published var restartingService = false
    @Published var refreshingDevices = false
    @Published var pairingActive = false
    @Published var officialDeviceOperationActive = false
    @Published var verifiedPairingAddress: String?
    @Published var busy = false
    @Published var stopping = false
    @Published var phase = "尚未连接"
    @Published var notice = "选择已配对的眼镜，点击连接。"
    @Published var errorMessage: String?
    @Published var activeSession: DesktopSession? {
        didSet { if activeSession != .navigation { navigationFrameSent = false } }
    }
    @Published var transcript = ""
    @Published var audioSeconds = 0.0
    @Published var lifeLogSeconds = 0.0
    @Published var lifeLogChannels = "尚未收到音频"
    @Published var lifeLogDecodeErrors = 0
    @Published var lifeLogEnabled: Bool?
    @Published var virtualAudioDevices: [VirtualAudioDevice] = []
    @Published var virtualMicrophoneName: String?
    @Published var microphoneForwarding = false
    @Published var microphoneRecovering = false
    @Published var microphoneAudioState = "stopped"
    @Published var microphoneDuration = 3_600
    @Published var micDemandMode: VirtualMicDemandMode = .auto
    @Published var micSourceMode: VirtualMicSourceMode = .wearer
    @Published var micActiveConsumers = 0
    @Published var micDemandOwned = false
    @Published var recordingPath: String?
    @Published var recordingFinalized = false
    @Published var apiAddress = ""
    @Published var diagnostics = ""
    @Published var apiVerifiedAt: Date?
    @Published var nativeWakeID: String?
    @Published var nativeAssistantActive = false
    @Published var nativeAssistantAudioPackets = 0
    @Published var textVideo: TextVideo?
    @Published var videoImporting = false
    @Published var videoPlaying = false
    @Published var videoSeconds = 0.0
    @Published var videoPreview = ""
    @Published var preserveVideoAspectRatio = false
    @Published var localServicesOnly = false

    var apiReady: Bool { serviceRunning && (connected || localServicesOnly) && apiVerifiedAt != nil }
    var selectedDevice: PairedGlasses? { devices.first { $0.id == selectedAddress } }
    var apiExample: String {
        "curl '\(apiAddress.isEmpty ? "http://127.0.0.1:8765" : apiAddress)/v1/device' \\\n  -H 'Authorization: Bearer <API_TOKEN>'"
    }

    var inFlightOperation: InFlightOperation?
    var nativeCaptureID: String?
    var service: Process?
    var navigationFrameSent = false
    var lastPromptContent: [String: Any]?
    var lastVideoURL: URL?
    var videoImport: Task<Void, Never>?
    var videoPlayback: Task<Void, Never>?
    let pairing = BluetoothPairing()
    var token = ""
    var stderrPipe: Pipe?
    var stderrText = ""
    var operation: Task<Void, Never>?
    var operationID: UUID?
    var monitor: Task<Void, Never>?
    var appForeground = false
    var visibilityRevision = 0
    var visibilityTask: Task<Void, Never>?
    var visibilityTaskID = UUID()
    var visibilityDisplayedError: String?
    var lastSynchronizedGeneration: Int?
    private var lifecycleObservers: [NSObjectProtocol] = []
    let network: URLSession = {
        let configuration = URLSessionConfiguration.ephemeral
        configuration.timeoutIntervalForRequest = 75
        configuration.timeoutIntervalForResource = 90
        return URLSession(configuration: configuration)
    }()

    init() {
        appForeground = NSApp.isActive
        _ = homeContent
        _ = currentLocationWeather
        for name in [NSApplication.didBecomeActiveNotification, NSApplication.didResignActiveNotification] {
            lifecycleObservers.append(NotificationCenter.default.addObserver(forName: name, object: nil, queue: .main) { [weak self] _ in
                Task { @MainActor [weak self] in
                    guard let self else { return }
                    self.appForeground = NSApp.isActive
                    self.scheduleVisibilitySync()
                }
            })
        }
    }

    deinit {
        for observer in lifecycleObservers { NotificationCenter.default.removeObserver(observer) }
        visibilityTask?.cancel()
    }

    func scheduleVisibilitySync() {
        guard let child = service, child.isRunning, !stopping else { return }
        visibilityRevision += 1
        guard visibilityTask == nil else { return }
        let id = UUID(); visibilityTaskID = id
        visibilityTask = Task { [weak self, weak child] in
            guard let self, let child else { return }
            defer { if self.visibilityTaskID == id { self.visibilityTask = nil } }
            while self.service === child, child.isRunning, !Task.isCancelled {
                let revision = self.visibilityRevision, foreground = self.appForeground
                do {
                    _ = try await self.request("/v1/device/visibility", body: ["isAppForeground": foreground], timeout: 8)
                    guard self.service === child, self.visibilityTaskID == id, !Task.isCancelled else { return }
                    if self.errorMessage == self.visibilityDisplayedError { self.errorMessage = nil }
                    self.visibilityDisplayedError = nil
                } catch {
                    guard self.service === child, self.visibilityTaskID == id, !Task.isCancelled else { return }
                    let message = "前后台状态同步失败：\(error.localizedDescription)"
                    self.visibilityDisplayedError = message; self.errorMessage = message
                }
                guard self.service === child, self.visibilityTaskID == id, !Task.isCancelled else { return }
                if revision == self.visibilityRevision { return }
            }
        }
    }

    func refreshDevices() {
        guard !serviceRunning, !refreshingDevices, !pairingActive else { return }
        refreshingDevices = true
        Task {
            defer { refreshingDevices = false }
            do {
                let found = try await PairedGlasses.systemInventory()
                guard !serviceRunning else { return }
                devices = found
                let preferred = (ProcessInfo.processInfo.environment["RAYNEO_ADDRESS"] ?? UserDefaults.standard.string(forKey: "selectedGlasses"))?.replacingOccurrences(of: ":", with: "-")
                if !devices.contains(where: { $0.id == selectedAddress }) {
                    selectedAddress = devices.first(where: { $0.id == preferred })?.id ?? devices.first?.id ?? ""
                }
            } catch { errorMessage = error.localizedDescription }
        }
    }

    func openBluetoothSettings() {
        NSWorkspace.shared.open(URL(string: "x-apple.systempreferences:com.apple.BluetoothSettings")!)
    }

    func pairAndConnect() {
        guard !busy, !stopping, !refreshingDevices else { return }
        if serviceRunning {
            Task { guard await shutdown() else { return }; self.pairAndConnect() }
            return
        }
        perform("准备配对眼镜…") {
            self.verifiedPairingAddress = nil; self.pairingActive = true
            defer { self.pairingActive = false }
            guard let result = try await self.pairing.pair(progress: { phase, notice in
                self.phase = phase; self.notice = notice
            }, preflight: { device in
                if OfficialCloudPolicy.enabled { try await self.cloudDevices.preflightPairing(device) }
            }, prepareSystemPairing: { device in
                self.selectedAddress = device.id
                self.setApplicationRegistrationPending(true, address: device.id)
                try await self.startService()
                _ = try await self.request("/v1/device/pairing/prepare", body: [:], timeout: 25)
            }) else {
                self.phase = "配对已取消"; self.notice = "已取消配对，未启动 API。"; return
            }
            let device = result.device
            self.devices.removeAll { $0.id == device.id }; self.devices.append(device)
            self.selectedAddress = device.id
            self.setApplicationRegistrationPending(result.intent == .register, address: device.id)
            self.verifiedPairingAddress = device.id
            if OfficialCloudPolicy.enabled { self.cloudDevices.recordPairedDevice(device) }
            UserDefaults.standard.set(device.id, forKey: "selectedGlasses")
            self.pairingActive = false
            self.notice = "配对完成，正在连接并启用 API…"
            try await self.ensureConnected()
            try await self.restoreDeviceSessionIfNeeded()
            self.notice = "配对、连接已完成，本机 API 已就绪。"
        }
    }

    func cancelPairing() { pairing.cancel(); operation?.cancel() }

    func connect() {
        guard !busy, !stopping else { return }
        setApplicationRegistrationPending(false, address: selectedAddress)
        if serviceRunning && !connected {
            Task { guard await shutdown() else { return }; self.connect() }
            return
        }
        perform("正在连接眼镜…") {
            try await self.ensureConnected()
            try await self.restoreDeviceSessionIfNeeded()
        }
    }

    func disconnect() {
        guard !officialDeviceOperationActive else { return }
        Task { if await shutdown() { notice = "已断开，后台服务已停止。" } }
    }

    func beginOfficialDeviceOperation() throws {
        guard !busy, !stopping, !pairingActive, !officialDeviceOperationActive else {
            throw DesktopError(message: "请等待当前连接操作结束后再解绑。")
        }
        officialDeviceOperationActive = true
    }
    func endOfficialDeviceOperation() { officialDeviceOperationActive = false }

    func isConnected(toOfficialMAC mac: String?) -> Bool {
        guard let mac else { return false }
        return connected && OfficialCloudDevicesModel.mac(selectedAddress) == OfficialCloudDevicesModel.mac(mac)
    }

    func eraseForOfficialUnbind(address: String) async throws {
        guard isConnected(toOfficialMAC: address) else { throw DesktopError(message: "目标眼镜未连接。") }
        try await prepareNativeRecording()
        guard isConnected(toOfficialMAC: address) else { throw DesktopError(message: "目标连接已变化，未发送清除。") }
        let response = try await request("/v1/glasses/unbind-reset", body: [:])
        guard response["accepted"] as? Bool == true else { throw DesktopError(message: "眼镜未明确确认解绑清除。") }
    }

    func removeOfficialLocalPairing(address: String) async throws {
        let selected = OfficialCloudDevicesModel.mac(selectedAddress) == OfficialCloudDevicesModel.mac(address)
        if selected, serviceRunning {
            guard await shutdown(sendDeviceCommands: false) else { throw DesktopError(message: "旧连接服务尚未停止，未移除配对。") }
        }
        try await pairing.unpair(address: address)
        devices.removeAll { OfficialCloudDevicesModel.mac($0.id) == OfficialCloudDevicesModel.mac(address) }
        if selected {
            selectedAddress = ""; verifiedPairingAddress = nil
            UserDefaults.standard.removeObject(forKey: "selectedGlasses")
        }
    }

    func restartConnectionService() {
        guard !stopping, !restartingService, !pairingActive, !refreshingDevices, !officialDeviceOperationActive, !selectedAddress.isEmpty else { return }
        restartingService = true
        Task {
            defer { restartingService = false }
            guard await shutdown() else { return }
            perform("正在重新启动连接服务…") {
                try await self.ensureConnected()
                try await self.restoreDeviceSessionIfNeeded()
                self.notice = "连接服务已重启，API 已就绪。请使用当前显示的地址与令牌。"
            }
        }
    }

    func startLocalServices() {
        perform("正在启动本机记录与 Agent 服务…") {
            try await self.startService(localOnly: true)
            try await self.verifyAPI()
            self.phase = "本机记录服务运行中"
            self.notice = "已启动本机 API，可同步和查询手机记录。连接眼镜时会切换到设备服务。"
        }
    }

    func verifyAPI() async throws {
        apiVerifiedAt = nil
        let health = try await request("/health", method: "GET", timeout: 5)
        let device = try await request("/v1/device", method: "GET", timeout: 5)
        guard health["ok"] as? Bool == true else { throw DesktopError(message: "本机 API 健康检查未通过。") }
        if localServicesOnly { apiVerifiedAt = Date(); return }
        let ble = device["ble"] as? [String: Any] ?? [:]
        connected = device["rfcommConnected"] as? Bool == true && ble["ready"] as? Bool == true
        guard connected else { throw DesktopError(message: "API 可以访问，但眼镜未连接。请重新连接眼镜。") }
        apiVerifiedAt = Date()
    }

    func perform(_ message: String, action: @escaping @MainActor () async throws -> Void) {
        guard !busy, !stopping, !officialDeviceOperationActive else { return }
        let id = UUID(); operationID = id; busy = true; errorMessage = nil; notice = message
        operation = Task {
            defer { if operationID == id { busy = false; operation = nil } }
            do { try await action() }
            catch is CancellationError {
                if operationID == id { phase = "操作已取消"; notice = "当前操作已取消。" }
            } catch {
                if operationID == id, !Task.isCancelled {
                    errorMessage = error.localizedDescription
                    if !serviceRunning { phase = "操作未完成" }
                    notice = "操作未完成，可检查连接后重试。"
                }
            }
        }
    }

    func request(_ path: String, method: String = "POST", body: [String: Any]? = nil, timeout: TimeInterval = 75) async throws -> [String: Any] {
        guard !apiAddress.isEmpty else { throw DesktopError(message: "后台服务尚未启动，请先连接眼镜。") }
        var request = URLRequest(url: URL(string: apiAddress + path)!)
        request.httpMethod = method; request.timeoutInterval = timeout
        request.setValue("Bearer \(token)", forHTTPHeaderField: "Authorization")
        if let body {
            request.httpBody = try JSONSerialization.data(withJSONObject: body)
            request.setValue("application/json", forHTTPHeaderField: "Content-Type")
        }
        let (data, response) = try await network.data(for: request)
        let json = (try? JSONSerialization.jsonObject(with: data)) as? [String: Any] ?? [:]
        guard let http = response as? HTTPURLResponse, (200..<300).contains(http.statusCode) else {
            throw DesktopError(message: json["error"] as? String ?? "后台服务没有完成请求。")
        }
        return json
    }

    static func availablePort() throws -> UInt16 {
        let fd = Darwin.socket(AF_INET, SOCK_STREAM, 0)
        guard fd >= 0 else { throw DesktopError(message: "无法创建本地服务端口。") }
        defer { Darwin.close(fd) }
        var address = sockaddr_in()
        address.sin_len = UInt8(MemoryLayout<sockaddr_in>.size)
        address.sin_family = sa_family_t(AF_INET)
        address.sin_addr = in_addr(s_addr: inet_addr("127.0.0.1"))
        address.sin_port = (UInt16(ProcessInfo.processInfo.environment["OPENRAYNEO_PORT"] ?? "8765") ?? 8765).bigEndian
        let bind = { withUnsafePointer(to: &address) { $0.withMemoryRebound(to: sockaddr.self, capacity: 1) { Darwin.bind(fd, $0, socklen_t(MemoryLayout<sockaddr_in>.size)) } } }
        if bind() != 0 { address.sin_port = 0; guard bind() == 0 else { throw DesktopError(message: "无法分配本地服务端口。") } }
        var length = socklen_t(MemoryLayout<sockaddr_in>.size)
        let result = withUnsafeMutablePointer(to: &address) { $0.withMemoryRebound(to: sockaddr.self, capacity: 1) { getsockname(fd, $0, &length) } }
        guard result == 0 else { throw DesktopError(message: "无法读取本地服务端口。") }
        return UInt16(bigEndian: address.sin_port)
    }
}
