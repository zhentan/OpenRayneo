// Copyright 2026 Tobi1chi
// SPDX-License-Identifier: Apache-2.0

import Foundation
import IOBluetooth

final class RFCOMMTransport: NSObject {
    let address: String
    let bleReadiness: BLEReadinessSession
    var appForeground = ProcessInfo.processInfo.environment["OPENRAYNEO_APP_FOREGROUND"] != "0"
    var visibilitySequence: UInt16 = 0x7800
    var connectionGeneration = 0
    let recoveryCondition = NSCondition()
    let recoveryQueue = DispatchQueue(label: "openrayneo.link-recovery", qos: .userInitiated, attributes: .concurrent)
    let connectionEvents = DispatchQueue(label: "openrayneo.link-events")
    var connectionDesired = false
    var recoverySuspended = false
    var recoveryRunning = false
    var recoveryCycle = 0
    var recoveryDeadline = Date.distantPast
    var activeRecoveryEpoch = 0
    var demandEpoch = 0
    var everConnected = false
    var linkPhase = "idle"
    var recoveryAttempt = 0
    var linkError: String?
    var recoveryReason = ""
    var nextRetryAt: Date?
    var retryWork: DispatchWorkItem?
    var selectedChannel: BluetoothRFCOMMChannelID = 26
    var selectedChannelSource = "fallback26"
    var sdpError: String?
    var sdpQueries: [Int: SDPQueryCompletion] = [:]
    var sdpQueryHistory: [SDPQueryCompletion] = []
    let maximumPendingSDPQueries = 3
    var skippedSDPQueries = 0
    var lastSkippedSDPQueryAt: Date?
    var readyHandler: ((Int) -> Void)?
    var lostHandler: ((Bool, Int) -> Void)?
    var lossNotifiedBLE: Bool?
    var channelDelegate: DataChannelDelegate?
    var channelGeneration: Int?
    var expectedOpenGeneration: Int?
    var receiveEpoch = 0
    var visibilitySentGeneration: Int?
    var visibilitySentForeground: Bool?
    var visibilitySentAt: Date?
    var visibilityAttemptAt: Date?
    var visibilityError: String?
    let visibilityStateLock = NSLock()
    var visibilitySnapshot: [String: Any] = [:]
    let acknowledgementLock = NSLock()
    var acknowledgementsSent = 0
    var acknowledgementsReceived = 0
    var acknowledgementError: String?
    let channelLock = NSLock()
    let receiveCondition = NSCondition()
    let openCondition = NSCondition()
    var device: IOBluetoothDevice?
    var activeWriter: RFCOMMChannelWriter?
    var channelOpenResult: IOReturn?
    var receiveBuffer = Data()
    var remoteMessages: [RemoteMessage] = []
    var recentDisplayMessages: [[String: Any]] = []
    var droppedDisplayAudioPackets = 0
    var audioHandler: ((RemoteMessage) -> Void)?
    var displayControlHandler: ((RemoteMessage) -> Void)?
    var nativeRecordingHandler: ((RemoteMessage) -> Void)?
    var todoStatusHandler: ((RemoteMessage) -> Void)?
    var fileTransferHandler: ((RemoteMessage) -> Void)?
    var corruptFrameHandler: ((Data) -> Void)?
    var networkRelayHandler: ((RemoteMessage) -> Void)?
    var capabilityHandler: ((RemoteMessage) -> Void)?
    var maintenanceHandler: ((RemoteMessage) -> Void)?
    var otaHandler: ((RemoteMessage) -> Void)?
    var teleprompterHandler: ((RemoteMessage) -> Void)?
    var teleprompterDisconnectHandler: ((Int) -> Void)?
    var lifeLogAudioHandler: ((RemoteMessage) -> Void)?
    var nativeAssistantHandler: ((RemoteMessage) -> Void)?
    var lifeLogWakeHandler: ((RemoteMessage) -> Void)?
    var lifeLogEvents: [[String: Any]] = []
    var lifeLogAudioCounts: [String: Int] = [:]
    var lifeLogLastAudioMetadata: [String: Any] = [:]

    func setNativeAssistantHandler(_ handler: @escaping (RemoteMessage) -> Void) {
        receiveCondition.lock(); defer { receiveCondition.unlock() }
        nativeAssistantHandler = handler
    }

    func setLifeLogAudioHandler(_ handler: ((RemoteMessage) -> Void)?) {
        receiveCondition.lock(); defer { receiveCondition.unlock() }
        lifeLogAudioHandler = handler
    }

    func observeLifeLog(_ wake: ((RemoteMessage) -> Void)?) {
        receiveCondition.lock(); defer { receiveCondition.unlock() }
        lifeLogWakeHandler = wake
        if wake != nil {
            lifeLogEvents = []; lifeLogAudioCounts = [:]; lifeLogLastAudioMetadata = [:]
        }
    }

    var lifeLogDiagnostics: [String: Any] {
        receiveCondition.lock(); defer { receiveCondition.unlock() }
        return ["events": lifeLogEvents, "audio": lifeLogAudioCounts, "lastAudioMetadata": lifeLogLastAudioMetadata]
    }

    func setAudioHandler(_ handler: ((RemoteMessage) -> Void)?) {
        receiveCondition.lock(); defer { receiveCondition.unlock() }
        audioHandler = handler
    }

    func setDisplayControlHandler(_ handler: ((RemoteMessage) -> Void)?) {
        receiveCondition.lock(); defer { receiveCondition.unlock() }
        displayControlHandler = handler
    }

    func setNativeRecordingHandler(_ handler: ((RemoteMessage) -> Void)?) {
        receiveCondition.lock(); defer { receiveCondition.unlock() }
        nativeRecordingHandler = handler
    }

    func setTodoStatusHandler(_ handler: @escaping (RemoteMessage) -> Void) {
        receiveCondition.lock(); defer { receiveCondition.unlock() }
        todoStatusHandler = handler
    }

    func setFileTransferHandlers(message: @escaping (RemoteMessage) -> Void, corrupt: @escaping (Data) -> Void) {
        receiveCondition.lock(); defer { receiveCondition.unlock() }
        fileTransferHandler = message; corruptFrameHandler = corrupt
    }

    func setNetworkRelayHandler(_ handler: @escaping (RemoteMessage) -> Void) {
        receiveCondition.lock(); defer { receiveCondition.unlock() }
        networkRelayHandler = handler
    }

    func setCapabilityHandler(_ handler: @escaping (RemoteMessage) -> Void) {
        receiveCondition.lock(); defer { receiveCondition.unlock() }
        capabilityHandler = handler
    }

    func setMaintenanceHandler(_ handler: @escaping (RemoteMessage) -> Void) {
        receiveCondition.lock(); defer { receiveCondition.unlock() }
        maintenanceHandler = handler
    }

    func setOTAHandler(_ handler: @escaping (RemoteMessage) -> Void) {
        receiveCondition.lock(); defer { receiveCondition.unlock() }
        otaHandler = handler
    }

    func setTeleprompterHandlers(message: @escaping (RemoteMessage) -> Void, disconnected: @escaping (Int) -> Void) {
        receiveCondition.lock(); defer { receiveCondition.unlock() }
        teleprompterHandler = message; teleprompterDisconnectHandler = disconnected
    }

    init(address: String) {
        self.address = address.replacingOccurrences(of: "-", with: ":")
        let intent = ConnectionIntent(rawValue: ProcessInfo.processInfo.environment["OPENRAYNEO_CONNECTION_INTENT"] ?? "") ?? .reconnect
        bleReadiness = BLEReadinessSession(address: address, intent: intent)
        super.init()
        refreshVisibilitySnapshot()
        bleReadiness.setReadinessHandlers(changed: { [weak self] ready in
            guard let self, !ready else { return }
            if let writer = self.currentWriter() {
                self.retireWriter(writer, reason: "BLE authentication link lost")
            } else {
                self.notifyLinkLost(bleDisconnected: true, lostGeneration: self.currentConnectionGeneration, reason: "BLE authentication link lost")
            }
        }, poweredOn: { [weak self] in
            _ = self?.requestRecovery(reason: "bluetoothPoweredOn")
        })
        bleReadiness.setBusinessMessageHandler { [weak self] message in
            guard let self else { return }
            guard self.bleReadiness.isReady || (message.protocolID == 0x10 && message.protobuf.first == 0x1e) else { return }
            self.receiveCondition.lock()
            self.dispatch(message)
            self.receiveCondition.broadcast()
            self.receiveCondition.unlock()
        }
    }

    func currentWriter() -> RFCOMMChannelWriter? {
        channelLock.lock(); defer { channelLock.unlock() }
        guard let writer = activeWriter, !writer.isRetired else { return nil }
        return writer
    }

    var isConnected: Bool { currentWriter()?.isUsable == true }
    var isBLEReady: Bool { bleReadiness.isReady }

    func prepareSystemPairing() throws {
        try bleReadiness.waitUntilReady(timeout: 20)
        try bleReadiness.releaseForSystemPairing()
    }

    var currentConnectionGeneration: Int {
        recoveryCondition.lock(); defer { recoveryCondition.unlock() }
        return connectionGeneration
    }

    func setConnectionStateHandlers(ready: @escaping (Int) -> Void, lost: @escaping (Bool, Int) -> Void) {
        recoveryCondition.lock(); readyHandler = ready; lostHandler = lost; recoveryCondition.unlock()
    }

    func suspendRecovery() {
        recoveryCondition.lock()
        connectionDesired = false; recoverySuspended = true; demandEpoch += 1
        retryWork?.cancel(); retryWork = nil; nextRetryAt = nil
        if !isConnected { linkPhase = "suspended" }
        recoveryCondition.broadcast(); recoveryCondition.unlock()
        openCondition.lock(); openCondition.broadcast(); openCondition.unlock()
    }

    func interruptDataChannel() {
        if let writer = currentWriter() { retireWriter(writer, reason: "Data channel interrupted for recovery") }
        else { _ = requestRecovery(reason: "manualDataChannelRecovery") }
    }

    var linkDiagnostics: [String: Any] {
        recoveryCondition.lock(); defer { recoveryCondition.unlock() }
        return ["phase": linkPhase, "generation": connectionGeneration, "desired": connectionDesired,
            "recovering": recoveryRunning, "recoveryCycle": recoveryCycle, "attempt": recoveryAttempt,
            "maximumAttempts": 3, "burstBudgetSeconds": 45, "reason": recoveryReason,
            "everConnected": everConnected, "nextRetryAt": nextRetryAt?.timeIntervalSince1970 as Any? ?? NSNull(),
            "channel": Int(selectedChannel), "channelSource": selectedChannelSource,
            "serviceUUID": "99999999-9999-9999-9999-999999999999",
            "sdpError": sdpError as Any? ?? NSNull(),
            "sdp": ["queryKind": SDPQueryCompletion.queryKind,
                "pendingCount": sdpQueries.count, "maximumPendingQueries": maximumPendingSDPQueries,
                "skippedCount": skippedSDPQueries, "lastSkippedAt": lastSkippedSDPQueryAt?.timeIntervalSince1970 as Any? ?? NSNull(),
                "pending": sdpQueries.keys.sorted().compactMap { sdpQueries[$0]?.diagnostics },
                "recent": sdpQueryHistory.map(\.diagnostics)],
            "error": linkError as Any? ?? NSNull()]
    }

    var diagnostics: [String: Any] {
        acknowledgementLock.lock()
        let receipts: [String: Any] = ["sent": acknowledgementsSent, "received": acknowledgementsReceived,
                                      "error": acknowledgementError as Any? ?? NSNull()]
        acknowledgementLock.unlock()
        return ["ble": bleReadiness.diagnostics, "rfcommConnected": isConnected, "transportAcknowledgements": receipts,
                "appVisibility": appVisibilityStatus, "dataLink": linkDiagnostics]
    }

    var appVisibilityStatus: [String: Any] {
        visibilityStateLock.lock(); var result = visibilitySnapshot; visibilityStateLock.unlock()
        let generation = currentConnectionGeneration
        result["connectionGeneration"] = generation
        if !isConnected || result["lastSentConnectionGeneration"] as? Int != generation { result["pending"] = true }
        return result
    }

    func refreshVisibilitySnapshot() {
        let generation = currentConnectionGeneration
        let connected = isConnected
        visibilityStateLock.lock()
        visibilitySnapshot = ["requestedForeground": appForeground, "connectionGeneration": generation,
            "lastSentForeground": visibilitySentForeground as Any? ?? NSNull(),
            "lastSentConnectionGeneration": visibilitySentGeneration as Any? ?? NSNull(),
            "lastSentAt": visibilitySentAt?.timeIntervalSince1970 as Any? ?? NSNull(),
            "lastAttemptAt": visibilityAttemptAt?.timeIntervalSince1970 as Any? ?? NSNull(),
            "lastSendSucceeded": visibilityAttemptAt.map { _ in visibilityError == nil } as Any? ?? NSNull(),
            "pending": !connected || visibilitySentGeneration != generation || visibilitySentForeground != appForeground,
            "applicationAccepted": NSNull(), "error": visibilityError as Any? ?? NSNull()]
        visibilityStateLock.unlock()
    }

    func nextVisibilitySequence() -> UInt16 {
        visibilityStateLock.lock(); defer { visibilityStateLock.unlock() }
        visibilitySequence &+= 1
        return visibilitySequence
    }

    func setAppForeground(_ foreground: Bool) throws {
        visibilityStateLock.lock()
        appForeground = foreground
        visibilityStateLock.unlock()
        refreshVisibilitySnapshot()
        guard let writer = currentWriter(), writer.isUsable else { return }
        scheduleVisibility(on: writer, foreground: foreground)
    }

    func scheduleVisibility(on writer: RFCOMMChannelWriter, foreground: Bool) {
        writer.requestVisibility(
            foreground: foreground,
            sequenceProvider: { [weak self] in self?.nextVisibilitySequence() ?? 0x7801 },
            onResult: { [weak self] sentForeground, gen, errMsg in
                guard let self else { return }
                self.visibilityStateLock.lock()
                self.visibilityAttemptAt = Date()
                if let errMsg { self.visibilityError = errMsg }
                else {
                    self.visibilitySentForeground = sentForeground
                    self.visibilitySentGeneration = gen
                    self.visibilitySentAt = Date()
                    self.visibilityError = nil
                }
                self.visibilityStateLock.unlock()
                self.refreshVisibilitySnapshot()
            },
            onWriteFailure: { [weak self] failedWriter, reason in
                self?.retireWriter(failedWriter, reason: "Visibility send failed: \(reason)")
            }
        )
    }

    func sendInitialVisibility(on writer: RFCOMMChannelWriter, cycle: Int, epoch: Int, deadline: Date) throws {
        visibilityStateLock.lock()
        let fg = appForeground
        let alreadySent = visibilitySentGeneration == writer.generation && visibilitySentForeground == fg
        visibilityStateLock.unlock()
        guard !alreadySent else { return }
        let frame = try ProtocolCodec.appVisibilityFrame(sequence: nextVisibilitySequence(), foreground: fg)
        visibilityStateLock.lock(); visibilityAttemptAt = Date(); visibilityStateLock.unlock()
        let tracked = TrackedWriteState(), doneLock = NSLock()
        var finished = false, writeErr: Error?
        let visDeadline = min(deadline, Date().addingTimeInterval(8))
        DispatchQueue.global(qos: .userInitiated).async { [weak self] in
            var err: Error?
            do { try writer.write(frame, tracked: tracked) } catch { err = error }
            doneLock.lock(); writeErr = err; finished = true; doneLock.unlock()
            self?.recoveryCondition.lock(); self?.recoveryCondition.broadcast(); self?.recoveryCondition.unlock()
        }
        var completedInWindow = false
        recoveryCondition.lock()
        while connectionDesired, !recoverySuspended, recoveryCycle == cycle, demandEpoch == epoch {
            if Date() >= visDeadline { break }
            doneLock.lock(); let done = finished; doneLock.unlock()
            if done { completedInWindow = true; break }
            if !recoveryCondition.wait(until: visDeadline) { break }
        }
        recoveryCondition.unlock()
        doneLock.lock(); let done = completedInWindow && finished && Date() < visDeadline; let err = writeErr; doneLock.unlock()
        if !done {
            let msg = "Initial visibility send timed out or recovery cancelled"
            _ = writer.timeoutAction(for: tracked); _ = writer.markRetired()
            visibilityStateLock.lock(); visibilityError = msg; visibilityStateLock.unlock()
            refreshVisibilitySnapshot()
            recoveryCondition.lock(); recoveryCondition.broadcast(); recoveryCondition.unlock()
            throw BridgeError(status: 504, message: msg)
        }
        if let err {
            let msg = (err as? BridgeError)?.message ?? err.localizedDescription
            visibilityStateLock.lock(); visibilityError = msg; visibilityStateLock.unlock()
            refreshVisibilitySnapshot()
            retireWriter(writer, reason: "Initial visibility send failed: \(msg)")
            throw err
        }
        visibilityStateLock.lock()
        visibilitySentForeground = fg; visibilitySentGeneration = writer.generation
        visibilitySentAt = Date(); visibilityError = nil
        visibilityStateLock.unlock()
        refreshVisibilitySnapshot()
    }

    var displayEvents: [[String: Any]] {
        receiveCondition.lock(); defer { receiveCondition.unlock() }
        return recentDisplayMessages
    }

    var displayAudioPacketCount: Int {
        receiveCondition.lock(); defer { receiveCondition.unlock() }
        return droppedDisplayAudioPackets
    }

    func ensureConnected() throws { try awaitConnection(resumeDemand: true) }

    func ensureConnectedWriter() throws -> RFCOMMChannelWriter {
        try awaitConnection(resumeDemand: false)
        guard let writer = currentWriter(), writer.isUsable, isBLEReady else {
            throw BridgeError(status: 503, message: "Data link changed before write; request was not replayed")
        }
        return writer
    }

    func send(_ bytes: Data) throws {
        let writer = try ensureConnectedWriter()
        try send(bytes, on: writer)
    }

    func send(
        _ bytes: Data,
        on writer: RFCOMMChannelWriter,
        tracked: TrackedWriteState? = nil,
        exitState: ExitOpState? = nil,
        preWriteCheck: (() -> Bool)? = nil
    ) throws {
        guard !writer.isRetired, isBLEReady else {
            throw BridgeError(status: 503, message: "Data link changed before write; request was not replayed")
        }
        do {
            try writer.write(bytes, tracked: tracked, exitState: exitState, preWriteCheck: preWriteCheck)
        } catch let err as BridgeError where err.status == 503 {
            retireWriter(writer, reason: err.message)
            throw err
        }
    }

    func waitForMessage(timeout: TimeInterval, matching predicate: (RemoteMessage) -> Bool) -> RemoteMessage? {
        let deadline = Date().addingTimeInterval(timeout)
        receiveCondition.lock(); defer { receiveCondition.unlock() }
        let epoch = receiveEpoch
        while true {
            guard epoch == receiveEpoch else { return nil }
            if let index = remoteMessages.firstIndex(where: predicate) {
                return remoteMessages.remove(at: index)
            }
            if !receiveCondition.wait(until: deadline) { return nil }
        }
    }

    func trace(_ message: String) {
        FileHandle.standardError.write(Data("[RayNeo iO RFCOMM] \(message)\n".utf8))
    }

    func invalidateReceivedState() {
        receiveCondition.lock()
        receiveEpoch += 1; receiveBuffer = Data(); remoteMessages = []; recentDisplayMessages = []
        lifeLogEvents = []; lifeLogLastAudioMetadata = [:]
        receiveCondition.broadcast(); receiveCondition.unlock()
        bleReadiness.discardPartialFrames()
    }

    func acknowledge(protocolID: UInt8, sequence: UInt16, writer: RFCOMMChannelWriter?) {
        guard let writer, !writer.isRetired else { return }
        writer.ackQueue.async { [weak self] in
            guard let self, !writer.isRetired else { return }
            do {
                let bytes = try ProtocolCodec.acknowledgement(protocolID: protocolID, sequence: sequence)
                try writer.write(bytes)
                self.acknowledgementLock.lock(); self.acknowledgementsSent += 1; self.acknowledgementLock.unlock()
            } catch {
                guard self.currentConnectionGeneration == writer.generation else { return }
                self.acknowledgementLock.lock(); self.acknowledgementError = error.localizedDescription; self.acknowledgementLock.unlock()
                self.trace("Transport acknowledgement failed: \(error.localizedDescription)")
            }
        }
    }

    func dispatch(_ message: RemoteMessage) {
        if message.protocolID == 0x10, message.protobuf.first == 0x1e {
            _ = requestRecovery(reason: "peer_spp_connect")
            return
        }
        if message.protocolID == 0x16 { todoStatusHandler?(message) }
        if message.protocolID == 0x11 || message.protocolID == 0x12 { fileTransferHandler?(message) }
        if message.protocolID == 0x19 { networkRelayHandler?(message); return }
        if message.protocolID == 0x06 { capabilityHandler?(message) }
        if message.protocolID == 9 || message.protocolID == 11 { maintenanceHandler?(message) }
        if message.protocolID == 9 { otaHandler?(message) }
        if message.protocolID == 0x14 { teleprompterHandler?(message) }
        if message.protocolID == 0x0e {
            nativeRecordingHandler?(message)
            if message.messageType == 3 { return }
        }
        if message.protocolID == 0x0d {
            nativeAssistantHandler?(message)
            if message.messageType == 3 { return }
        }
        if message.protocolID == 0x0d, let type = message.messageType, (161...168).contains(type) {
            if type == 163 || type == 164 {
                let prefix = type == 163 ? "realtime" : "cached"
                lifeLogAudioCounts[prefix + "Messages", default: 0] += 1
                lifeLogAudioCounts[prefix + "Bytes", default: 0] += message.audioData?.count ?? 0
                lifeLogLastAudioMetadata = message.json ?? [:]
                lifeLogLastAudioMetadata["receivedAt"] = message.receivedAt.timeIntervalSince1970
                if type == 163, let count = message.json?["frameCount"] as? Int {
                    let frames = max(0, min(31, count, (message.audioData?.count ?? 0) / 240))
                    lifeLogAudioCounts["realtimeFrames", default: 0] += frames
                    for key in ["vpuMask", "vadMask"] {
                        if let mask = (message.json?[key] as? NSNumber)?.uint64Value {
                            for index in 0..<frames where mask & (1 << index) != 0 {
                                lifeLogAudioCounts[key + "Frames", default: 0] += 1
                            }
                        }
                    }
                }
                if type == 163 { lifeLogAudioHandler?(message) }
                return
            }
            lifeLogEvents.append(["type": type, "receivedAt": message.receivedAt.timeIntervalSince1970,
                                  "body": message.json as Any? ?? NSNull()])
            if lifeLogEvents.count > 128 { lifeLogEvents.removeFirst() }
            if type == 161 || type == 165 { lifeLogWakeHandler?(message) }
        }
        if [0x13, 0x17].contains(message.protocolID), message.messageType == 4 {
            if let audioHandler { audioHandler(message) }
            else { droppedDisplayAudioPackets += 1 }
            return
        }
        if [0x13, 0x17].contains(message.protocolID) || (message.protocolID == 0x0f && message.messageType == 24) {
            displayControlHandler?(message)
        }
        remoteMessages.append(message)
        if remoteMessages.count > 256 { remoteMessages.removeFirst(remoteMessages.count - 256) }
        if [0x13, 0x14, 0x16, 0x17].contains(message.protocolID) ||
            (message.protocolID == 0x0f && message.messageType == 19 &&
             ["dashboard_config", "current_weather_update", "weather_update"].contains(message.json?["cmd"] as? String ?? "")) {
            recentDisplayMessages.append([
                "protocol": Int(message.protocolID), "type": message.messageType as Any? ?? NSNull(),
                "sequence": Int(message.sequence), "receivedAt": message.receivedAt.timeIntervalSince1970,
                "body": message.json as Any? ?? NSNull()
            ])
            if recentDisplayMessages.count > 64 { recentDisplayMessages.removeFirst() }
            trace("Display message protocol=\(message.protocolID) type=\(message.messageType ?? 0)")
        }
    }

    func extractMessages(writer: RFCOMMChannelWriter?) {
        let magic = Data([0xaa, 0x55])
        let acknowledgementMagic = Data([0x55, 0xaa])
        let maxFrameBytes = 65_541
        while receiveBuffer.count >= 4 {
            let candidates = [receiveBuffer.range(of: magic), receiveBuffer.range(of: acknowledgementMagic)].compactMap { $0 }
            guard let start = candidates.min(by: { $0.lowerBound < $1.lowerBound }) else {
                receiveBuffer = Data(receiveBuffer.suffix(1)); return
            }
            if start.lowerBound > receiveBuffer.startIndex {
                receiveBuffer = receiveBuffer.subdata(in: start.lowerBound..<receiveBuffer.endIndex)
            }
            guard receiveBuffer.count >= 4 else { return }
            let length = Int(receiveBuffer[2]) << 8 | Int(receiveBuffer[3])
            let headerMin = receiveBuffer.count >= 7 ? 4 + (receiveBuffer[6] & 2 == 0 ? 0 : 1) + Int(receiveBuffer[6] >> 5) : 4
            if length < 4 || (receiveBuffer.count >= 7 && length < headerMin) || (receiveBuffer[0] == 0x55 && length != 4) {
                receiveBuffer = Data(receiveBuffer.dropFirst(1)); continue
            }
            let frameLength = 4 + length + 2
            if receiveBuffer.count < frameLength {
                if receiveBuffer.count > maxFrameBytes || ProtocolCodec.containsCompleteValidFrame(in: receiveBuffer) {
                    receiveBuffer = Data(receiveBuffer.dropFirst(1)); continue
                }
                return
            }
            let frame = receiveBuffer.subdata(in: 0..<frameLength)
            if frame[0] == 0x55 {
                if ProtocolCodec.crc16XModem(frame.subdata(in: 4..<8)) == ((UInt16(frame[8]) << 8) | UInt16(frame[9])) {
                    receiveBuffer = receiveBuffer.subdata(in: frameLength..<receiveBuffer.count)
                    acknowledgementLock.lock(); acknowledgementsReceived += 1; acknowledgementLock.unlock()
                } else { receiveBuffer = Data(receiveBuffer.dropFirst(1)) }
                continue
            }
            if let message = ProtocolCodec.decodeRemoteFrame(frame) {
                receiveBuffer = receiveBuffer.subdata(in: frameLength..<receiveBuffer.count)
                if frame[6] & 1 != 0 { acknowledge(protocolID: message.protocolID, sequence: message.sequence, writer: writer) }
                dispatch(message)
            } else {
                corruptFrameHandler?(frame)
                receiveBuffer = Data(receiveBuffer.dropFirst(1))
            }
        }
        if receiveBuffer.count > maxFrameBytes * 2 {
            receiveBuffer = Data(receiveBuffer.suffix(maxFrameBytes))
        }
    }
}
