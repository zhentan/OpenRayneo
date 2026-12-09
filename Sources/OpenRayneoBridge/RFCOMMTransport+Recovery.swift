// Copyright 2026 Tobi1chi
// SPDX-License-Identifier: Apache-2.0

import Foundation
import IOBluetooth

final class SDPQueryCompletion: NSObject {
    static let queryKind = "allL2CAPServices"
    let completed = DispatchSemaphore(value: 0), generation: Int
    private let lock = NSLock()
    private var result: IOReturn?, startResult: IOReturn?
    private var startedAt: Date?, callbackAt: Date?, timedOutAt: Date?
    var didComplete: ((SDPQueryCompletion) -> Void)?

    init(generation: Int) { self.generation = generation; super.init() }
    func markStarted() { lock.lock(); startedAt = Date(); lock.unlock() }
    func recordStartResult(_ value: IOReturn) { lock.lock(); startResult = value; lock.unlock() }
    func markTimedOut() { lock.lock(); timedOutAt = Date(); lock.unlock() }

    @objc func sdpQueryComplete(_ device: IOBluetoothDevice, status: IOReturn) {
        lock.lock(); result = status; callbackAt = Date(); lock.unlock()
        completed.signal(); didComplete?(self)
    }

    var status: IOReturn? { lock.lock(); defer { lock.unlock() }; return result }

    var diagnostics: [String: Any] {
        lock.lock(); defer { lock.unlock() }
        return ["generation": generation, "queryKind": Self.queryKind,
            "startedAt": startedAt?.timeIntervalSince1970 as Any? ?? NSNull(),
            "callbackAt": callbackAt?.timeIntervalSince1970 as Any? ?? NSNull(),
            "elapsedMilliseconds": startedAt.map { (callbackAt ?? Date()).timeIntervalSince($0) * 1_000 } as Any? ?? NSNull(),
            "startStatus": startResult as Any? ?? NSNull(), "callbackStatus": result as Any? ?? NSNull(),
            "timedOutAt": timedOutAt?.timeIntervalSince1970 as Any? ?? NSNull(),
            "completedAfterTimeout": callbackAt.map { c in timedOutAt.map { c > $0 } ?? false } as Any? ?? NSNull(),
            "pending": callbackAt == nil && (startResult == nil || startResult == kIOReturnSuccess)]
    }
}

final class DataChannelDelegate: NSObject, IOBluetoothRFCOMMChannelDelegate {
    weak var owner: RFCOMMTransport?; let generation: Int
    init(owner: RFCOMMTransport, generation: Int) { self.owner = owner; self.generation = generation }
    func rfcommChannelOpenComplete(_ ch: IOBluetoothRFCOMMChannel!, status: IOReturn) { owner?.channelOpened(ch, status: status, generation: generation) }
    func rfcommChannelData(_ ch: IOBluetoothRFCOMMChannel!, data: UnsafeMutableRawPointer!, length: Int) { owner?.channelReceived(ch, data: data, length: length, generation: generation) }
    func rfcommChannelClosed(_ ch: IOBluetoothRFCOMMChannel!) { owner?.channelClosed(ch, generation: generation) }
}

extension RFCOMMTransport {
    func awaitConnection(resumeDemand: Bool) throws {
        guard !Thread.isMainThread else {
            throw BridgeError(status: 503, message: "Connection preparation must run off the main delegate thread")
        }
        let requested = requestRecovery(reason: resumeDemand ? "explicitConnect" : "send", activate: true, resume: resumeDemand, expedite: resumeDemand)
        if isConnected, isBLEReady { return }
        guard let (cycle, epoch) = requested else { throw BridgeError(status: 503, message: "Connection recovery is suspended") }
        recoveryCondition.lock(); defer { recoveryCondition.unlock() }
        let waitDeadline = recoveryDeadline
        while recoveryRunning, recoveryCycle == cycle, demandEpoch == epoch {
            if !recoveryCondition.wait(until: waitDeadline) {
                throw BridgeError(status: 504, message: linkError ?? "Connection recovery timed out")
            }
        }
        guard demandEpoch == epoch, recoveryCycle == cycle, isConnected, isBLEReady else {
            throw BridgeError(status: 503, message: linkError ?? "Connection preparation was cancelled or superseded")
        }
    }

    @discardableResult
    func requestRecovery(reason: String, activate: Bool = false, resume: Bool = false, expedite: Bool = true) -> (Int, Int)? {
        recoveryCondition.lock(); defer { recoveryCondition.unlock() }
        if resume, recoverySuspended { recoverySuspended = false }
        if activate, !recoverySuspended { connectionDesired = true }
        guard connectionDesired, !recoverySuspended else { return nil }
        if isConnected, isBLEReady { return nil }
        if recoveryRunning, activeRecoveryEpoch == demandEpoch { return (recoveryCycle, demandEpoch) }
        if !expedite, nextRetryAt != nil { return (recoveryCycle, demandEpoch) }
        retryWork?.cancel(); retryWork = nil; nextRetryAt = nil
        recoveryCycle += 1; recoveryRunning = true; recoveryAttempt = 0
        recoveryReason = reason; linkPhase = "recovering"; linkError = nil
        let cycle = recoveryCycle, epoch = demandEpoch, deadline = Date().addingTimeInterval(45)
        recoveryDeadline = deadline; activeRecoveryEpoch = epoch
        recoveryQueue.async { [weak self] in self?.recover(cycle: cycle, epoch: epoch, deadline: deadline) }
        return (cycle, epoch)
    }

    func recoveryIsCurrent(_ cycle: Int, _ epoch: Int) -> Bool {
        recoveryCondition.lock(); defer { recoveryCondition.unlock() }
        return connectionDesired && !recoverySuspended && recoveryCycle == cycle && demandEpoch == epoch
    }

    func recover(cycle: Int, epoch: Int, deadline: Date) {
        var failure: String?
        var openedWriter: RFCOMMChannelWriter?
        for attempt in 1...3 {
            guard recoveryIsCurrent(cycle, epoch), Date() < deadline else { break }
            if attempt > 1 {
                recoveryCondition.lock()
                linkPhase = "backoff"
                _ = recoveryCondition.wait(until: min(deadline, Date().addingTimeInterval(attempt == 2 ? 1 : 3)))
                recoveryCondition.unlock()
                guard recoveryIsCurrent(cycle, epoch), Date() < deadline else { break }
            }
            recoveryCondition.lock(); recoveryAttempt = attempt; linkPhase = "waitingForBLE"; recoveryCondition.unlock()
            do {
                openedWriter = try connect(cycle: cycle, epoch: epoch, deadline: deadline)
                failure = nil; break
            } catch {
                failure = (error as? BridgeError)?.message ?? error.localizedDescription
                recoveryCondition.lock()
                if recoveryCycle == cycle && demandEpoch == epoch { linkError = failure }
                recoveryCondition.unlock()
            }
        }
        recoveryCondition.lock()
        guard recoveryCycle == cycle, demandEpoch == epoch else {
            recoveryCondition.unlock()
            if let openedWriter { retireWriter(openedWriter, reason: "Recovery cycle superseded") }
            return
        }
        recoveryRunning = false
        let current = connectionDesired && !recoverySuspended
        let ready = current && openedWriter != nil && openedWriter?.isRetired == false && isConnected && isBLEReady
        let generation = openedWriter?.generation ?? connectionGeneration
        let handler = readyHandler
        if ready {
            everConnected = true; linkPhase = "ready"; linkError = nil; lossNotifiedBLE = nil
        } else if current {
            linkError = failure ?? "Connection recovery budget exhausted"
            linkPhase = everConnected ? "waitingToRetry" : "failed"
            if everConnected {
                nextRetryAt = Date().addingTimeInterval(60)
                let work = DispatchWorkItem { [weak self] in
                    guard let self else { return }
                    self.recoveryCondition.lock()
                    let valid = self.demandEpoch == epoch && self.recoveryCycle == cycle && self.connectionDesired && !self.recoverySuspended
                    self.recoveryCondition.unlock()
                    if valid { _ = self.requestRecovery(reason: "retryAfterOffline") }
                }
                retryWork = work
                recoveryQueue.asyncAfter(deadline: .now() + 60, execute: work)
            }
        } else {
            linkPhase = isConnected ? "ready" : "suspended"
        }
        if ready {
            connectionEvents.async { [weak self] in
                guard let self, self.currentConnectionGeneration == generation, self.isConnected, self.isBLEReady else { return }
                handler?(generation)
            }
        }
        recoveryCondition.broadcast(); recoveryCondition.unlock()
    }

    func resolveDataChannel(_ device: IOBluetoothDevice, generation: Int, deadline: Date) -> BluetoothRFCOMMChannelID {
        let uuid = IOBluetoothSDPUUID(data: Data(repeating: 0x99, count: 16))
        recoveryCondition.lock()
        guard sdpQueries.count < maximumPendingSDPQueries else {
            skippedSDPQueries += 1; lastSkippedSDPQueryAt = Date()
            selectedChannel = 26; selectedChannelSource = "fallback26"
            sdpError = "SDP query skipped: \(sdpQueries.count) earlier queries still await callbacks"
            recoveryCondition.unlock()
            trace("SDP query skipped at pending limit (generation \(generation)); using channel 26")
            return 26
        }
        let query = SDPQueryCompletion(generation: generation)
        sdpQueries[generation] = query; sdpQueryHistory.append(query)
        if sdpQueryHistory.count > 8 { sdpQueryHistory.removeFirst(sdpQueryHistory.count - 8) }
        linkPhase = "queryingSDP"; recoveryCondition.unlock()
        query.didComplete = { [weak self] q in
            guard let self else { return }
            self.recoveryCondition.lock(); self.sdpQueries[generation] = nil; self.recoveryCondition.unlock()
            self.trace("SDP query callback: \(q.diagnostics)")
        }
        let started = DispatchQueue.main.sync { query.markStarted(); return device.performSDPQuery(query) }
        query.recordStartResult(started)
        trace("SDP query started (generation \(generation), result \(started))")
        var reason: String?
        var chosen: BluetoothRFCOMMChannelID = 26
        if started != kIOReturnSuccess { reason = "SDP query could not start: \(started)" }
        else if query.completed.wait(timeout: .now() + max(0, min(3, deadline.timeIntervalSinceNow))) == .timedOut {
            query.markTimedOut(); reason = "SDP query timed out"
            trace("SDP query exceeded 3-second budget (generation \(generation)); delegate retained for late callback")
        } else if query.status != kIOReturnSuccess {
            reason = "SDP query failed: \(query.status ?? kIOReturnError)"
        } else {
            let result: IOReturn = DispatchQueue.main.sync {
                guard let record = device.getServiceRecord(for: uuid) else { return kIOReturnNotFound }
                return record.getRFCOMMChannelID(&chosen)
            }
            if result != kIOReturnSuccess || !(1...30).contains(chosen) {
                chosen = 26; reason = "SPP UUID has no valid RFCOMM channel: \(result)"
            }
        }
        recoveryCondition.lock()
        selectedChannel = chosen; selectedChannelSource = reason == nil ? "sdpUUID" : "fallback26"; sdpError = reason
        if started != kIOReturnSuccess { sdpQueries[generation] = nil }
        recoveryCondition.unlock()
        return chosen
    }

    func connect(cycle: Int, epoch: Int, deadline: Date) throws -> RFCOMMChannelWriter {
        try bleReadiness.waitUntilReady(timeout: max(0, min(15, deadline.timeIntervalSinceNow)))
        guard recoveryIsCurrent(cycle, epoch) else { throw BridgeError(status: 503, message: "Connection demand was cancelled") }
        let device: IOBluetoothDevice = try DispatchQueue.main.sync {
            guard let dev = self.device ?? IOBluetoothDevice(addressString: address) else {
                throw BridgeError(status: 503, message: "RayNeo device address was not found")
            }
            guard dev.isPaired() else {
                throw BridgeError(status: 409, message: "The existing Bluetooth bond is missing; recovery does not re-pair devices")
            }
            self.device = dev
            return dev
        }
        recoveryCondition.lock(); connectionGeneration += 1; let generation = connectionGeneration; recoveryCondition.unlock()
        invalidateReceivedState()
        let selected = resolveDataChannel(device, generation: generation, deadline: deadline)
        guard recoveryIsCurrent(cycle, epoch), Date() < deadline else {
            throw BridgeError(status: 503, message: "Connection demand was cancelled or timed out")
        }
        let delegate = DataChannelDelegate(owner: self, generation: generation)
        openCondition.lock(); channelOpenResult = nil; expectedOpenGeneration = generation; openCondition.unlock()

        var openedChannel: IOBluetoothRFCOMMChannel?
        let result = DispatchQueue.main.sync { device.openRFCOMMChannelAsync(&openedChannel, withChannelID: selected, delegate: delegate) }
        guard result == kIOReturnSuccess, let openedChannel else {
            openCondition.lock(); expectedOpenGeneration = nil; openCondition.unlock()
            if let openedChannel { closeCandidateChannel(openedChannel, delegate: delegate) }
            throw BridgeError(status: 503, message: "Could not start RayNeo RFCOMM channel \(selected): \(result)")
        }
        recoveryCondition.lock(); linkPhase = "openingSPP"; recoveryCondition.unlock()
        trace("Opening data channel \(selected) after BLE authentication (generation \(generation))")

        let openDeadline = min(deadline, Date().addingTimeInterval(8))
        openCondition.lock()
        while channelOpenResult == nil, recoveryIsCurrent(cycle, epoch) {
            if !openCondition.wait(until: openDeadline) {
                expectedOpenGeneration = nil; openCondition.unlock()
                closeCandidateChannel(openedChannel, delegate: delegate)
                throw BridgeError(status: 504, message: "RayNeo iO RFCOMM channel \(selected) did not finish opening")
            }
        }
        let openResult = channelOpenResult ?? kIOReturnError
        expectedOpenGeneration = nil
        openCondition.unlock()
        guard recoveryIsCurrent(cycle, epoch), openResult == kIOReturnSuccess, openedChannel.isOpen(), isBLEReady else {
            closeCandidateChannel(openedChannel, delegate: delegate)
            throw BridgeError(status: 503, message: "RayNeo iO RFCOMM channel \(selected) failed to open: \(openResult)")
        }
        let writer = RFCOMMChannelWriter(channel: openedChannel, generation: generation)
        var visFailure: Error?
        do { try sendInitialVisibility(on: writer, cycle: cycle, epoch: epoch, deadline: deadline) }
        catch { visFailure = error; trace("App visibility notification failed: \(visibilityError ?? error.localizedDescription)") }
        recoveryCondition.lock()
        let install = Date() < deadline && connectionDesired && !recoverySuspended && recoveryCycle == cycle && demandEpoch == epoch
            && isBLEReady && !writer.isRetired && openedChannel.isOpen()
        if install { channelLock.lock(); activeWriter = writer; channelGeneration = generation; channelDelegate = delegate; channelLock.unlock() }
        recoveryCondition.unlock()
        guard install else {
            _ = writer.markRetired(); closeCandidateChannel(openedChannel, delegate: delegate)
            recoveryCondition.lock(); recoveryCondition.broadcast(); recoveryCondition.unlock()
            throw visFailure ?? BridgeError(status: 503, message: "SPP link closed during initial visibility send")
        }
        return writer
    }

    private func closeCandidateChannel(_ channel: IOBluetoothRFCOMMChannel, delegate: DataChannelDelegate) {
        DispatchQueue.global(qos: .utility).async { [delegate, channel] in _ = delegate; _ = channel.setDelegate(nil); _ = channel.close() }
    }

    func channelOpened(_ rfcommChannel: IOBluetoothRFCOMMChannel!, status error: IOReturn, generation: Int) {
        trace("Data channel open completed: \(error), MTU=\(rfcommChannel?.getMTU() ?? 0)")
        openCondition.lock(); defer { openCondition.unlock() }
        guard expectedOpenGeneration == generation else { return }
        channelOpenResult = error; openCondition.broadcast()
    }

    func channelReceived(_ rfcommChannel: IOBluetoothRFCOMMChannel!, data dataPointer: UnsafeMutableRawPointer!, length dataLength: Int, generation: Int) {
        guard let dataPointer, dataLength > 0 else { return }
        receiveCondition.lock(); defer { receiveCondition.unlock() }
        channelLock.lock()
        let writer = (activeWriter?.channel === rfcommChannel && channelGeneration == generation && activeWriter?.isRetired == false) ? activeWriter : nil
        channelLock.unlock()
        guard let writer else { return }
        receiveBuffer.append(Data(bytes: dataPointer, count: dataLength))
        extractMessages(writer: writer); receiveCondition.broadcast()
    }

    func channelClosed(_ rfcommChannel: IOBluetoothRFCOMMChannel!, generation: Int) {
        openCondition.lock()
        if expectedOpenGeneration == generation, channelOpenResult == nil { channelOpenResult = kIOReturnNotOpen; openCondition.broadcast() }
        openCondition.unlock()
        channelLock.lock()
        let writer = (activeWriter?.channel === rfcommChannel && channelGeneration == generation) ? activeWriter : nil
        channelLock.unlock()
        if let writer { retireWriter(writer, reason: "SPP channel disconnected") }
    }

    func retireWriter(_ writer: RFCOMMChannelWriter, reason: String, expectedOpID: UUID? = nil) {
        guard writer.markRetired(expectedOpID: expectedOpID) else { return }
        finalizeRetiredWriter(writer, reason: reason)
    }

    func finalizeRetiredWriter(_ writer: RFCOMMChannelWriter, reason: String) {
        channelLock.lock()
        let wasActive = activeWriter === writer, previousDelegate = wasActive ? channelDelegate : nil
        if wasActive { activeWriter = nil; channelDelegate = nil; channelGeneration = nil }
        channelLock.unlock()
        openCondition.lock()
        if expectedOpenGeneration == writer.generation, channelOpenResult == nil { channelOpenResult = kIOReturnNotOpen; openCondition.broadcast() }
        openCondition.unlock()
        retireLocked(wasActive: wasActive, reason: reason)
        if wasActive {
            let bleDisconnected = !isBLEReady
            invalidateReceivedState()
            notifyLinkLost(bleDisconnected: bleDisconnected, lostGeneration: writer.generation, reason: reason)
            receiveCondition.lock(); let teleprompterLost = teleprompterDisconnectHandler; receiveCondition.unlock()
            let lostGen = writer.generation
            connectionEvents.async { teleprompterLost?(lostGen) }
        }
        DispatchQueue.global(qos: .utility).async { [previousDelegate, ch = writer.channel] in _ = previousDelegate; _ = ch.setDelegate(nil); _ = ch.close() }
        if wasActive { _ = requestRecovery(reason: reason) }
    }

    private func retireLocked(wasActive: Bool, reason: String) {
        guard wasActive else { return }
        recoveryCondition.lock()
        recoveryRunning = false; demandEpoch += 1; recoveryCycle += 1; linkError = reason
        recoveryCondition.broadcast(); recoveryCondition.unlock()
    }

    func notifyLinkLost(bleDisconnected: Bool, lostGeneration: Int, reason: String) {
        recoveryCondition.lock()
        let notify = everConnected && (lossNotifiedBLE == nil || (bleDisconnected && lossNotifiedBLE == false))
        if notify {
            lossNotifiedBLE = bleDisconnected
            let handler = lostHandler
            connectionEvents.async { handler?(bleDisconnected, lostGeneration) }
        }
        linkPhase = "disconnected"; linkError = reason
        recoveryCondition.broadcast(); recoveryCondition.unlock()
        if bleDisconnected { _ = requestRecovery(reason: reason) }
    }
}
