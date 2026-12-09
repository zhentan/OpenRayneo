// Copyright 2026 Tobi1chi
// SPDX-License-Identifier: Apache-2.0

import Foundation

final class BridgeController {
    let transport: RFCOMMTransport
    let arbitrator: SessionArbitrator
    let displays: DisplayController
    let speech: SpeechController
    let settings: GlassesSettingsController
    let schedules: ScheduleController
    let todoSync: ScheduleTodoSync
    let nativeRecording: NativeRecordingController
    let files: FileTransferController
    let networkRelay: NetworkRelayController
    let capabilities: CapabilityController
    let maintenance: MaintenanceController
    let ota: OTAUpdateController
    let teleprompterFollow: TeleprompterFollowController
    let assistantRuntime = AssistantRuntimeController()
    let nativeAssistant: NativeAssistantController
    let operationLock: NSRecursiveLock
    let displayStateLock: NSRecursiveLock
    private let generationLock = NSLock()
    private var lastReadyGeneration = 0
    var nextSequence: UInt16 = 0
    var recordingForeground: Bool?
    var recordingVisibilityGeneration: Int?
    var recordingVisibilityError: String?
    let visibilityStateLock = NSLock()
    var recordingVisibilitySnapshot: [String: Any] = [:]
    var activeDocumentID: String?
    var lastDocumentID: String?
    var activeDocumentText = ""
    var activeTeleprompterSettings: [String: Any] = [:]
    var teleprompterPaused = false
    var teleprompterPageOffset = 0
    var teleprompterHighlightOffset = 0
    var teleprompterError: String?
    let teleprompterEvents = DispatchQueue(label: "openrayneo.teleprompter-events")
    let teleprompterRepository = TeleprompterRepository()
    var pendingDocumentID: String?
    var activeTeleprompterClientOperationID: String?

    private lazy var stateSynchronization = DeviceStateSynchronization(isCurrent: { [weak self] generation in
        guard let self else { return false }
        return self.transport.isConnected && self.transport.isBLEReady && self.transport.currentConnectionGeneration == generation
    }, steps: { [weak self] in self?.connectionSynchronizationSteps() ?? [] })

    init(address: String) {
        let transport = RFCOMMTransport(address: address)
        let operationLock = NSRecursiveLock()
        let displayStateLock = NSRecursiveLock()
        let arbitrator = SessionArbitrator()
        self.operationLock = operationLock
        self.displayStateLock = displayStateLock
        self.arbitrator = arbitrator
        self.transport = transport
        let nativeAssistant = NativeAssistantController(transport: transport, arbitrator: arbitrator)
        self.nativeAssistant = nativeAssistant
        transport.setNativeAssistantHandler { [weak nativeAssistant] in nativeAssistant?.handle($0) }
        let teleprompterFollow = TeleprompterFollowController(transport: transport, lock: operationLock)
        self.teleprompterFollow = teleprompterFollow
        settings = GlassesSettingsController(transport: transport, lock: operationLock)
        let todoStore = TodoOwnershipStore(deviceID: address)
        let todoSync = ScheduleTodoSync(transport: transport, lock: operationLock, todoStore: todoStore)
        self.todoSync = todoSync
        transport.setTodoStatusHandler { [weak todoSync] in todoSync?.handle($0) }
        schedules = ScheduleController(transport: transport, lock: operationLock, sync: todoSync)
        nativeRecording = NativeRecordingController(transport: transport, lock: operationLock, deviceID: address, arbitrator: arbitrator)
        let files = FileTransferController(transport: transport, lock: operationLock)
        self.files = files
        transport.setFileTransferHandlers(message: { [weak files] in files?.handle($0) }, corrupt: { [weak files] in files?.handleCorruptFrame($0) })
        let networkRelay = NetworkRelayController(transport: transport)
        self.networkRelay = networkRelay
        transport.setNetworkRelayHandler { [weak networkRelay] in networkRelay?.handle($0) }
        // CapabilityController stays untouched on legacy operationLock while DisplayController & SessionArbitrator use isolated locks.
        let capabilities = CapabilityController(transport: transport, lock: operationLock)
        self.capabilities = capabilities
        transport.setCapabilityHandler { [weak capabilities] in capabilities?.handle($0) }
        let maintenance = MaintenanceController(transport: transport, lock: operationLock)
        self.maintenance = maintenance
        transport.setMaintenanceHandler { [weak maintenance] in maintenance?.handle($0) }
        let ota = OTAUpdateController(transport: transport, lock: operationLock, deviceID: address)
        self.ota = ota
        transport.setOTAHandler { [weak ota] in ota?.handle($0) }
        let displays = DisplayController(transport: transport, lock: displayStateLock, arbitrator: arbitrator, deviceID: address, todoStore: todoStore, todoSync: todoSync)
        self.displays = displays
        transport.setDisplayControlHandler { [weak displays] message in displays?.handle(message) }
        speech = SpeechController(transport: transport, displays: displays, arbitrator: arbitrator)
        let stateSynchronization = self.stateSynchronization
        transport.setConnectionStateHandlers(ready: { [weak self, weak stateSynchronization] generation in
            guard let self, generation == self.transport.currentConnectionGeneration else { return }
            self.generationLock.lock(); self.lastReadyGeneration = generation; self.generationLock.unlock()
            self.displays.connectionReady(generation: generation)
            self.speech.connectionReady(generation: generation)
            stateSynchronization?.request(generation: generation)
        }, lost: { [weak self, weak stateSynchronization] bleDisconnected, lostGeneration in
            guard let self else { return }
            // Fence ENTIRE loss dispatch at delivery so stale generations never clear newer generation state!
            guard lostGeneration == self.transport.currentConnectionGeneration else { return }
            stateSynchronization?.connectionLost()
            self.nativeAssistant.connectionLost(generation: lostGeneration)
            self.arbitrator.connectionLost(generation: lostGeneration)
            self.displays.connectionLost(bleDisconnected: bleDisconnected, generation: lostGeneration)
            self.speech.connectionLost(generation: lostGeneration)
            self.todoSync.cancelTodoSync()
        })
        transport.setTeleprompterHandlers(message: { [weak self] message in
            guard let self else { return }
            if message.messageType == 9 { self.teleprompterFollow.handle(message) }
            else { self.teleprompterEvents.async { [weak self] in self?.receiveTeleprompterControl(message) } }
        }, disconnected: { [weak self] lostGeneration in
            guard let self, lostGeneration == self.transport.currentConnectionGeneration else { return }
            self.todoSync.cancelTodoSync()
            self.teleprompterFollow.connectionClosed()
            self.teleprompterEvents.async { [weak self] in
                guard let self, lostGeneration == self.transport.currentConnectionGeneration else { return }
                self.operationLock.lock(); defer { self.operationLock.unlock() }
                self.cacheFollowPosition()
                if self.activeDocumentID != nil { self.teleprompterError = "眼镜连接已断开" }
            }
        })
    }

    var isConnected: Bool { transport.isConnected }
    var isBLEReady: Bool { transport.isBLEReady }
    var synchronizationStatus: [String: Any] { stateSynchronization.status }
    var diagnostics: [String: Any] {
        var result = transport.diagnostics
        result["appVisibility"] = visibilityStatus
        result["synchronization"] = stateSynchronization.status
        result["nativeAssistant"] = nativeAssistant.status
        return result
    }

    var visibilityStatus: [String: Any] {
        var result = transport.appVisibilityStatus
        visibilityStateLock.lock(); let recording = recordingVisibilitySnapshot; visibilityStateLock.unlock()
        result["recordingLastSentForeground"] = recording["recordingLastSentForeground"] ?? NSNull()
        result["recordingError"] = recording["recordingError"] ?? NSNull()
        return result
    }

    func synchronizeAppVisibility(_ foreground: Bool) throws {
        operationLock.lock(); defer { operationLock.unlock() }
        defer {
            visibilityStateLock.lock()
            recordingVisibilitySnapshot = ["recordingLastSentForeground": recordingForeground as Any? ?? NSNull(),
                "recordingError": recordingVisibilityError as Any? ?? NSNull()]
            visibilityStateLock.unlock()
        }
        var failure: Error?
        do { try transport.setAppForeground(foreground) } catch { failure = error }
        let status = transport.appVisibilityStatus
        let generation = status["connectionGeneration"] as? Int
        if transport.isConnected, recordingForeground != foreground || recordingVisibilityGeneration != generation {
            do {
                try nativeRecording.reportForeground(foreground)
                recordingForeground = foreground; recordingVisibilityGeneration = generation
                recordingVisibilityError = nil
            } catch {
                recordingVisibilityError = (error as? BridgeError)?.message ?? error.localizedDescription
                if failure == nil { failure = error }
            }
        }
        if let failure { throw failure }
    }

    func connect() throws {
        try transport.ensureConnected()
        _ = stateSynchronization.request(generation: transport.currentConnectionGeneration).wait(timeout: .now() + 35)
    }

    func prepareSystemPairing() throws { try transport.prepareSystemPairing() }

    func synchronizeDeviceState() throws -> [String: Any] {
        try transport.ensureConnected()
        _ = stateSynchronization.request(generation: transport.currentConnectionGeneration, refresh: true).wait(timeout: .now() + 35)
        return stateSynchronization.status
    }

    func interruptDataChannel() { transport.interruptDataChannel() }
    func suspendConnectionRecovery() { transport.suspendRecovery() }

    private func connectionSynchronizationSteps() -> [DeviceStateSynchronization.Step] {
        [
            .init(name: "clock", confirmation: "sent", read: { [self] in
                try settings.synchronizeClock(); return ["sent": true]
            }),
            .init(name: "visibility", confirmation: "sent", read: { [self] in
                try synchronizeAppVisibility(transport.appVisibilityStatus["requestedForeground"] as? Bool ?? true)
                return visibilityStatus
            }),
            .init(name: "recording", confirmation: "read_back", read: { [self] in
                operationLock.lock(); defer { operationLock.unlock() }
                try nativeRecording.queryCurrentStatus()
                let state = try nativeRecording.route(method: "GET", path: "/v1/native-recording", body: [:])?.1 ?? [:]
                return ["activeUUID": state["activeUUID"] ?? NSNull(), "activeState": state["activeState"] ?? NSNull()]
            }),
            .init(name: "status", confirmation: "read_back", read: { [self] in
                try settings.route(method: "GET", path: "/v1/glasses/status", body: [:])?.1 ?? [:]
            }),
            .init(name: "settings", confirmation: "read_back", read: { [self] in
                try settings.route(method: "GET", path: "/v1/glasses/settings", body: [:])?.1 ?? [:]
            }),
            .init(name: "teleprompter", confirmation: "read_back", read: { [self] in
                let state = try synchronizeTeleprompterState()
                return state.filter { ["did", "state", "paused", "pageOffset", "highLightOffset", "totalBytes", "error"].contains($0.key) }
            })
        ]
    }

    func postNotification(title: String, body: String, source: [String: Any] = [:]) throws {
        operationLock.lock(); defer { operationLock.unlock() }
        let timestamp = Int64(Date().timeIntervalSince1970 * 1000)
        let payload: [String: Any] = [
            "notificationUID": source["notificationUID"] as? String ?? String(timestamp),
            "appId": source["appId"] as? String ?? "com.openrayneo.bridge",
            "appName": source["appName"] as? String ?? "OpenRayneo Bridge",
            "title": title, "subtitle": source["subtitle"] as? String as Any? ?? NSNull(),
            "content": body, "timestamp": source["timestamp"] as? String ?? String(timestamp),
            "category": source["category"] as? Int ?? 0, "reply": false, "type": 1
        ]
        try sendNotification(payload)
    }

    func startTeleprompter(title: String, text: String, speed: Int, documentID requestedID: String? = nil, options: [String: Any] = [:], clientOperationID: String? = nil) throws -> String {
        operationLock.lock(); defer { operationLock.unlock() }
        guard !text.isEmpty else { throw BridgeError(status: 400, message: "text must not be empty") }
        let documentID = requestedID ?? Self.uuidV7()
        let content = Data(text.utf8), characterCount = content.count
        let timestamp = Int64(Date().timeIntervalSince1970), timezone = TimeZone.current.secondsFromGMT()
        var settings: [String: Any] = ["countdown": 3, "scroll": 2, "speed": speed, "gear": 1, "depth": 1, "size": 18, "width": 492, "leading": 4]
        for key in ["countdown", "scroll", "speed", "gear", "depth", "size", "width", "leading"] {
            if let value = options[key] { settings[key] = value }
        }
        let pageOffset = max(0, min(content.count, options["pageOffset"] as? Int ?? 0))
        let highlightOffset = max(pageOffset, min(content.count, options["highLightOffset"] as? Int ?? pageOffset))
        // Validate playback settings BEFORE acquiring arbitrator ownership so invalid input never strands `.teleprompter`.
        let savedSettings = try JSONDecoder().decode(TeleprompterPlaybackSettings.self, from: JSONSerialization.data(withJSONObject: settings))

        _ = try arbitrator.acquire(.teleprompter, clientOperationID: clientOperationID, allowCurrent: { $0 == .idle || $0 == .teleprompter }, allowPeerBusy: "teleprompter")
        var started = false
        var sentToGlasses = false
        defer {
            if !started {
                teleprompterFollow.stop()
                if sentToGlasses, transport.isConnected { try? sendTeleprompter(type: 6, action: 1, body: ["action": 1, "did": documentID]) }
                if activeDocumentID == nil { arbitrator.release(exact: .teleprompter); arbitrator.setPeerBusy("teleprompter", active: false) }
            }
        }
        if activeDocumentID != nil { try controlTeleprompter("stop", releaseArbitrator: false) }
        pendingDocumentID = nil

        try teleprompterRepository.upsert(did: documentID, title: title, text: text, settings: savedSettings, pageOffset: pageOffset, highLightOffset: highlightOffset)

        teleprompterFollow.stop()
        if settings["scroll"] as? Int == 1 {
            try teleprompterFollow.start(did: documentID, text: text, settings: settings)
            teleprompterFollow.seek(byteOffset: highlightOffset)
        }

        var startBody: [String: Any] = settings
        startBody["action"] = 1; startBody["total"] = characterCount; startBody["did"] = documentID
        startBody["pageOffset"] = pageOffset; startBody["highLightOffset"] = highlightOffset
        let item: [String: Any] = ["did": documentID, "pin": false, "title": title.isEmpty ? "Untitled" : title,
            "offset": 0, "scroll": settings["scroll"] as? Int ?? 2, "total": characterCount,
            "timestamp": timestamp, "preview": String(text.prefix(80)), "timezone": timezone]
        try sendTeleprompter(type: 1, action: 2, body: ["action": 2, "type": 3, "total": try teleprompterRepository.listMetadata().count,
            "chunkinfo": ["chunkid": 1, "total_items": 1, "islast": true], "items": [item]])

        let handshakeStarted = Date()
        sentToGlasses = true
        try sendTeleprompter(type: 2, action: 1, body: startBody)
        try sendScriptTransfer(taskID: "task_2_\(Int64(Date().timeIntervalSince1970 * 1000))", documentID: documentID, content: content)
        try waitForTeleprompterAcceptance(type: 2, documentID: documentID, since: handshakeStarted, timeout: 30, transferFinishedAt: Date())
        usleep(350_000)

        var transferBody: [String: Any] = settings
        transferBody["action"] = 1; transferBody["did"] = documentID; transferBody["total"] = characterCount
        transferBody["pageOffset"] = pageOffset; transferBody["highLightOffset"] = highlightOffset
        transferBody["code"] = 1; transferBody["checksum"] = ProtocolCodec.fnv1a32(content)
        let playRequested = Date()
        try sendTeleprompter(type: 3, action: 1, body: transferBody)
        try waitForTeleprompterAcceptance(type: 3, documentID: documentID, since: playRequested, timeout: 15)

        activeDocumentID = documentID; pendingDocumentID = nil; lastDocumentID = documentID
        activeTeleprompterClientOperationID = clientOperationID
        activeDocumentText = text; activeTeleprompterSettings = settings
        teleprompterPageOffset = pageOffset; teleprompterHighlightOffset = highlightOffset
        teleprompterPaused = false; teleprompterError = nil; started = true
        return documentID
    }

    func controlTeleprompter(_ action: String, clientOperationID: String? = nil, releaseArbitrator: Bool = true) throws {
        let stopClientOpID = action == "stop" ? clientOperationID.flatMap { $0.isEmpty ? nil : $0 } : nil
        if let stopClientOpID { arbitrator.recordCancelledClientOperation(stopClientOpID) }
        operationLock.lock(); defer { operationLock.unlock() }
        guard let documentID = activeDocumentID ?? (action == "stop" ? pendingDocumentID : nil) else {
            throw BridgeError(status: 409, message: "No teleprompter script is active")
        }
        if let stopClientOpID, activeTeleprompterClientOperationID != stopClientOpID {
            throw BridgeError(status: 409, message: "Teleprompter session changed; successor session was preserved")
        }
        cacheFollowPosition()
        switch action {
        case "pause":
            try sendTeleprompter(type: 4, action: 1, body: ["action": 1, "did": documentID, "offset": 0, "code": 1, "isCompleted": false])
            teleprompterFollow.setPaused(true); teleprompterPaused = true
        case "resume":
            try sendTeleprompter(type: 5, action: 1, body: ["action": 1, "did": documentID])
            teleprompterFollow.setPaused(false); teleprompterPaused = false
        case "stop":
            teleprompterFollow.stop()
            try sendTeleprompter(type: 6, action: 1, body: ["action": 1, "did": documentID])
            activeDocumentID = nil; pendingDocumentID = nil; activeTeleprompterClientOperationID = nil
            if releaseArbitrator { arbitrator.release(exact: .teleprompter); arbitrator.setPeerBusy("teleprompter", active: false) }
        default:
            throw BridgeError(status: 404, message: "Unknown teleprompter action")
        }
    }

    var teleprompterStatus: [String: Any] {
        operationLock.lock(); defer { operationLock.unlock() }
        cacheFollowPosition()
        let smart = activeTeleprompterSettings["scroll"] as? Int == 1
        var result = smart ? teleprompterFollow.status : [:]
        result["running"] = activeDocumentID != nil
        result["previewing"] = pendingDocumentID != nil && activeDocumentID == nil
        result["did"] = activeDocumentID ?? lastDocumentID as Any? ?? NSNull()
        result["paused"] = teleprompterPaused
        result["pageOffset"] = teleprompterPageOffset
        result["highLightOffset"] = teleprompterHighlightOffset
        result["totalBytes"] = activeDocumentText.utf8.count
        result["offsetUnit"] = "utf8_bytes"
        result["scroll"] = activeTeleprompterSettings["scroll"] as? Int ?? 2
        result["settings"] = activeTeleprompterSettings
        result["state"] = activeDocumentID != nil ? (teleprompterPaused ? 2 : 1) : (pendingDocumentID == nil ? 3 : 4)
        result["controlEvents"] = transport.displayEvents.filter { $0["protocol"] as? Int == 0x14 }
        if let teleprompterError { result["error"] = teleprompterError }
        return result
    }

    func cacheFollowPosition() {
        guard activeTeleprompterSettings["scroll"] as? Int == 1 else { return }
        let state = teleprompterFollow.status
        teleprompterPageOffset = state["pageOffset"] as? Int ?? teleprompterPageOffset
        teleprompterHighlightOffset = state["highLightOffset"] as? Int ?? teleprompterHighlightOffset
    }

    func sendNotification(_ body: [String: Any]) throws {
        try transport.send(ProtocolCodec.notificationFrame(sequence: takeSequence(), body: body))
    }

    func sendTeleprompter(type: UInt64, action: UInt64, body: [String: Any]) throws {
        try transport.send(ProtocolCodec.teleprompterFrame(sequence: takeSequence(), type: type, action: action, body: body))
        usleep(25_000)
    }

    func waitForTeleprompterAcceptance(type: UInt64, documentID: String, since started: Date, timeout: TimeInterval, transferFinishedAt: Date? = nil) throws {
        guard let reply = transport.waitForMessage(timeout: timeout, matching: {
            guard $0.protocolID == 0x14 && $0.messageType == type && $0.receivedAt >= started &&
                $0.json?["action"] as? Int == 2 && $0.json?["did"] as? String == documentID else { return false }
            if type == 2, $0.json?["code"] as? Int == 1, let transferFinishedAt { return $0.receivedAt >= transferFinishedAt }
            return true
        })?.json else { throw BridgeError(status: 504, message: "眼镜未确认提词请求 type=\(type)") }
        guard let code = reply["code"] as? Int, code == 1 || (type == 2 && code == 7) else {
            throw BridgeError(status: 503, message: "眼镜拒绝提词请求 type=\(type)，code=\(reply["code"] ?? "missing")")
        }
    }

    func sendScriptTransfer(taskID: String, documentID: String, content: Data) throws {
        var info = ProtocolCodec.field(1, string: taskID)
        info.append(ProtocolCodec.field(2, string: documentID))
        info.append(ProtocolCodec.field(3, varint: UInt64(content.count)))
        info.append(ProtocolCodec.field(4, string: ProtocolCodec.md5(content)))
        info.append(ProtocolCodec.field(5, varint: 17))
        try transport.send(ProtocolCodec.fileTransferFrame(protobuf: ProtocolCodec.field(1, bytes: info)))
        while true {
            let message = transport.waitForMessage(timeout: 30) {
                guard $0.protocolID == 0x11, let field = ProtocolCodec.firstFieldNumber($0.protobuf),
                      [UInt64(3), 5, 6].contains(field), let payload = ProtocolCodec.nestedBytes($0.protobuf, field: field) else { return false }
                return ProtocolCodec.stringValue(payload, field: 1) == taskID
            }
            guard let message, let field = ProtocolCodec.firstFieldNumber(message.protobuf),
                  let request = ProtocolCodec.nestedBytes(message.protobuf, field: field) else {
                throw BridgeError(status: 504, message: "Glasses script transfer timed out")
            }
            if field == 6 { throw BridgeError(status: 409, message: "Glasses cancelled script transfer") }
            if field == 5 {
                guard (ProtocolCodec.varintValue(request, field: 2) ?? 0) == 0 else {
                    throw BridgeError(status: 503, message: "Glasses rejected script transfer")
                }
                fputs("[RayNeo iO transfer] Glasses confirmed \(content.count) bytes\n", stderr); return
            }
            guard let requestedSize = ProtocolCodec.varintValue(request, field: 4) else {
                throw BridgeError(status: 502, message: "Glasses requested a script chunk without its size")
            }
            let offsetValue = ProtocolCodec.varintValue(request, field: 3) ?? 0
            guard offsetValue <= UInt64(content.count) else {
                throw BridgeError(status: 502, message: "Glasses requested a script chunk outside the file")
            }
            let offset = Int(offsetValue), size = Int(min(requestedSize, UInt64(content.count) - offsetValue))
            guard size > 0 else { throw BridgeError(status: 502, message: "Glasses requested an empty script chunk") }
            let end = offset + size, chunk = content.subdata(in: offset..<end)
            var entry = ProtocolCodec.field(1, string: taskID)
            entry.append(ProtocolCodec.field(2, varint: ProtocolCodec.varintValue(request, field: 2) ?? 0))
            entry.append(ProtocolCodec.field(3, varint: UInt64(offset)))
            entry.append(ProtocolCodec.field(4, varint: UInt64(chunk.count)))
            entry.append(ProtocolCodec.field(5, bytes: chunk))
            try transport.send(ProtocolCodec.fileTransferFrame(protobuf: ProtocolCodec.field(4, bytes: entry)))
            fputs("[RayNeo iO transfer] Sent bytes \(offset)..<\(end) of \(content.count)\n", stderr)
        }
    }

    func takeSequence() -> UInt16 { nextSequence &+= 1; return nextSequence }

    static func uuidV7() -> String {
        let ms = UInt64(Date().timeIntervalSince1970 * 1000)
        var bytes = (0..<16).map { _ in UInt8.random(in: 0...255) }
        for index in 0..<6 { bytes[index] = UInt8((ms >> UInt64((5 - index) * 8)) & 0xff) }
        bytes[6] = (bytes[6] & 0x0f) | 0x70; bytes[8] = (bytes[8] & 0x3f) | 0x80
        return UUID(uuid: (bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
            bytes[8], bytes[9], bytes[10], bytes[11], bytes[12], bytes[13], bytes[14], bytes[15])).uuidString.lowercased()
    }
}
