// Copyright 2026 Tobi1chi
// SPDX-License-Identifier: Apache-2.0

import CoreAudio
import Darwin
import Foundation

struct VirtualMicConsumerSnapshot: Equatable {
    let activeConsumers: Int; let zeroCrossings: UInt64; let epoch: UInt64
    let intervalStartTicks: UInt64; let stateSeq: UInt64; let isV4: Bool
}

struct VirtualMicModePatch {
    var demandMode: VirtualMicDemandMode?; var sourceMode: VirtualMicSourceMode?
    var startDebounceMs: Int?; var stopGraceMs: Int?; var preemptCaptions: Bool?
}

struct DemandStartRequest {
    let isAuto: Bool; let expectedGeneration: Int; let expectedConfigRev: UInt64
    let expectedEpoch: UInt64; let expectedZeroCrossings: UInt64; let preemptCaptions: Bool
    let expectedReconciliationRev: UInt64
}

struct DemandRuntimeState {
    let linkReady: Bool; let generation: Int; let reconciliationPending: Bool
    let vmRunning: Bool; let vmDemandOwned: Bool; let vmSID: String?
    let vmSessionID: UUID?; let vmOwnershipRev: UInt64
}

private struct DebounceTarget: Equatable { let epoch, zeroCrossings, configRev: UInt64; let generation: Int }
private struct GraceTarget: Equatable { let sid: String; let rev, epoch, zeroCrossings, configRev: UInt64 }

/// Observes CoreAudio primary mic demand (v0.4.0 'ORCS' + v0.3.0 IsRunningSomewhere fallback)
/// and drives debounced auto/on/off lifecycle with non-blocking rebind-safe dismissal settlement.
final class VirtualMicDemandMonitor {
    static let orcsSelector: AudioObjectPropertySelector = 0x4F524353 // 'ORCS'
    static let maxHungRebindRetries = 4
    static let settlementWatchdogSeconds: TimeInterval = 3.0
    static let failureCooldownSeconds: TimeInterval = 3.0

    struct Callbacks {
        let runtimeState: () -> DemandRuntimeState
        let isPromptReconciliationPending: () -> Bool
        let startDemand: (DemandStartRequest) -> Bool
        let stopDemand: (_ sid: String, _ sessionID: UUID, _ ownershipRev: UInt64, _ demandOnly: Bool, _ shouldStop: @escaping () -> Bool) -> Void
    }

    private let stateLock = NSLock()
    private let halNotifyQueue = DispatchQueue(label: "openrayneo.virtual-mic-hal-notify", qos: .userInitiated)
    private let evalQueue = DispatchQueue(label: "openrayneo.virtual-mic-demand")
    private let demandStartQueue = DispatchQueue(label: "openrayneo.virtual-mic-demand-start", qos: .userInitiated)
    private let callbacks: Callbacks

    private var demandMode: VirtualMicDemandMode = .auto
    private var sourceMode: VirtualMicSourceMode = .wearer
    private var startDebounceMs = 250, stopGraceMs = 3_000
    private var preemptCaptions = true
    private var configRev: UInt64 = 0, reconciliationRev: UInt64 = 0

    private var currentBindingGen: UInt64 = 0
    private var bindingQueue = DispatchQueue(label: "openrayneo.hal-read.0")
    private var boundDeviceID = AudioDeviceID(kAudioObjectUnknown), bindingInFlightDeviceID: AudioDeviceID?
    private var isV4Driver = false, degraded = false
    private var consecutiveHungRetries = 0

    private var hasV4Snapshot = false
    private var v4RunningClients: UInt64 = 0, v4ZeroCrossings: UInt64 = 0
    private var v4DriverEpoch: UInt64 = 0, v4IntervalStartTicks: UInt64 = 0, v4StateSeq: UInt64 = 0

    private var legacyEpoch: UInt64 = 0, lastAppliedLegacyReadStartTicks: UInt64 = 0
    private var legacyRunningClients: UInt64 = 0, legacyZeroCrossings: UInt64 = 0

    private var suppressedAt: (epoch: UInt64, zeroCrossings: UInt64)?
    private var pendingDismissal: (id: UUID, ticks: UInt64)?

    private var debounceGen: UInt64 = 0, graceGen: UInt64 = 0
    private var debounceWork: DispatchWorkItem?, graceWork: DispatchWorkItem?
    private var debounceTarget: DebounceTarget?, graceTarget: GraceTarget?, startInFlight = false
    private var cooldownUntil: Date?, cooldownWork: DispatchWorkItem?
    private var started = false, stopped = false

    private var systemDevicesListener: AudioObjectPropertyListenerBlock?
    private var deviceStateListener: AudioObjectPropertyListenerBlock?
    private var deviceStateListenerAddress: AudioObjectPropertyAddress?
    private var deviceAliveListener: AudioObjectPropertyListenerBlock?
    private var listenedDeviceID = AudioDeviceID(kAudioObjectUnknown)

    init(callbacks: Callbacks) { self.callbacks = callbacks }
    deinit { stop() }

    var currentSourceMode: VirtualMicSourceMode { stateLock.lock(); defer { stateLock.unlock() }; return sourceMode }
    var currentDemandMode: VirtualMicDemandMode { stateLock.lock(); defer { stateLock.unlock() }; return demandMode }

    func start() {
        stateLock.lock(); guard !started, !stopped else { stateLock.unlock(); return }; started = true; stateLock.unlock()
        installSystemDeviceListListener(); rebind(isWatchdogRetry: false)
    }

    private func clearDebounceLocked() { debounceGen += 1; debounceWork?.cancel(); debounceWork = nil; debounceTarget = nil }
    private func clearGraceLocked() { graceGen += 1; graceWork?.cancel(); graceWork = nil; graceTarget = nil }

    func stop() {
        stateLock.lock()
        guard !stopped else { stateLock.unlock(); return }
        stopped = true; currentBindingGen += 1; bindingInFlightDeviceID = nil; clearDebounceLocked(); clearGraceLocked()
        cooldownWork?.cancel(); cooldownWork = nil
        let sysListener = systemDevicesListener; systemDevicesListener = nil
        let devID = listenedDeviceID; listenedDeviceID = AudioDeviceID(kAudioObjectUnknown)
        let stateBlock = deviceStateListener; deviceStateListener = nil
        let stateAddr = deviceStateListenerAddress; deviceStateListenerAddress = nil
        let aliveBlock = deviceAliveListener; deviceAliveListener = nil
        stateLock.unlock()

        if let sysListener {
            var addr = Self.globalAddr(kAudioHardwarePropertyDevices)
            _ = AudioObjectRemovePropertyListenerBlock(AudioObjectID(kAudioObjectSystemObject), &addr, halNotifyQueue, sysListener)
        }
        removeDeviceListeners(deviceID: devID, stateBlock: stateBlock, stateAddress: stateAddr, aliveBlock: aliveBlock)
    }

    static func parseModeUpdate(rawBody: Data, hasQuery: Bool) throws -> VirtualMicModePatch {
        guard !hasQuery else { throw BridgeError(status: 400, message: "Query parameters are not allowed on POST /v1/virtual-mic/mode") }
        guard !rawBody.isEmpty else { throw BridgeError(status: 400, message: "Request body must be a JSON object") }
        guard case .object(let dict) = try StrictJSONValue.parse(rawBody) else {
            throw BridgeError(status: 400, message: "Request body must be a JSON object")
        }
        var patch = VirtualMicModePatch()
        for (key, value) in dict {
            if case .null = value { throw BridgeError(status: 400, message: "\(key) cannot be null") }
        }
        if let v = dict["demandMode"] {
            guard case .string(let s) = v, let m = VirtualMicDemandMode(rawValue: s) else { throw BridgeError(status: 400, message: "demandMode must be auto, off, or on") }
            patch.demandMode = m
        }
        if let v = dict["sourceMode"] {
            guard case .string(let s) = v, let src = VirtualMicSourceMode(rawValue: s) else { throw BridgeError(status: 400, message: "sourceMode must be wearer, ambient, or mix") }
            patch.sourceMode = src
        }
        if let v = dict["startDebounceMs"] {
            guard case .integer(let ms) = v, (0...5_000).contains(ms) else { throw BridgeError(status: 400, message: "startDebounceMs must be an integer between 0 and 5000") }
            patch.startDebounceMs = ms
        }
        if let v = dict["stopGraceMs"] {
            guard case .integer(let ms) = v, (0...30_000).contains(ms) else { throw BridgeError(status: 400, message: "stopGraceMs must be an integer between 0 and 30000") }
            patch.stopGraceMs = ms
        }
        if let v = dict["preemptCaptions"] {
            guard case .bool(let flag) = v else { throw BridgeError(status: 400, message: "preemptCaptions must be a boolean") }
            patch.preemptCaptions = flag
        }
        return patch
    }

    func applyModeUpdate(rawBody: Data, hasQuery: Bool) throws -> [String: Any] {
        let patch = try Self.parseModeUpdate(rawBody: rawBody, hasQuery: hasQuery)
        var shouldStopDemandOwned = false
        stateLock.lock()
        if let mode = patch.demandMode {
            demandMode = mode
            if mode == .on { suppressedAt = nil; cooldownUntil = nil; cooldownWork?.cancel(); cooldownWork = nil }
            else if mode == .off { shouldStopDemandOwned = true }
        }
        if let source = patch.sourceMode { sourceMode = source }
        if let ms = patch.startDebounceMs { startDebounceMs = ms }
        if let ms = patch.stopGraceMs { stopGraceMs = ms }
        if let flag = patch.preemptCaptions { preemptCaptions = flag }
        configRev += 1; clearDebounceLocked(); clearGraceLocked()
        stateLock.unlock()

        if shouldStopDemandOwned {
            let rt = callbacks.runtimeState()
            if rt.vmRunning, rt.vmDemandOwned, let sid = rt.vmSID, let sidUUID = rt.vmSessionID {
                callbacks.stopDemand(sid, sidUUID, rt.vmOwnershipRev, true, { [weak self] in self?.currentDemandMode == .off })
            }
        }
        scheduleEvaluation()
        return modeStatus()
    }

    func modeStatus() -> [String: Any] {
        let rt = callbacks.runtimeState()
        stateLock.lock(); defer { stateLock.unlock() }
        let snap = currentSnapshotLocked()
        return ["demandMode": demandMode.rawValue, "sourceMode": sourceMode.rawValue,
            "startDebounceMs": startDebounceMs, "stopGraceMs": stopGraceMs, "preemptCaptions": preemptCaptions,
            "activeConsumers": snap.activeConsumers, "demandOwned": rt.vmRunning && rt.vmDemandOwned, "running": rt.vmRunning]
    }

    func virtualMicAdditiveFields(running: Bool, demandOwned: Bool) -> [String: Any] {
        stateLock.lock(); defer { stateLock.unlock() }
        return ["demandMode": demandMode.rawValue, "sourceMode": sourceMode.rawValue,
            "activeConsumers": currentSnapshotLocked().activeConsumers, "demandOwned": running && demandOwned]
    }

    func isDemandEligibleNow(request: DemandStartRequest) -> Bool {
        guard !callbacks.isPromptReconciliationPending() else { return false }
        stateLock.lock(); defer { stateLock.unlock() }
        guard !stopped, pendingDismissal == nil, configRev == request.expectedConfigRev,
              reconciliationRev == request.expectedReconciliationRev else { return false }
        if let until = cooldownUntil, Date() < until { return false }
        if request.isAuto {
            guard demandMode == .auto else { return false }
            let snap = currentSnapshotLocked()
            return snap.activeConsumers > 0 && snap.epoch == request.expectedEpoch
                && snap.zeroCrossings == request.expectedZeroCrossings && !isSuppressedLocked(snap)
        }
        return demandMode == .on
    }

    func recordDismissal(at ticks: UInt64 = mach_absolute_time(), downgradeOnToAuto: Bool) {
        let pendingID = UUID()
        stateLock.lock()
        guard !stopped else { stateLock.unlock(); return }
        if downgradeOnToAuto, demandMode == .on { demandMode = .auto; configRev += 1 }
        clearDebounceLocked(); clearGraceLocked()
        pendingDismissal = (pendingID, ticks)
        let gen = currentBindingGen
        stateLock.unlock()
        performSettlingRead(forPendingID: pendingID, bindingGen: gen)
        armSettlementWatchdog(pendingID: pendingID, bindingGen: gen)
    }

    func notifyRuntimeStateChanged() { scheduleEvaluation() }
    func notifyReconciliationChanged() { stateLock.lock(); reconciliationRev &+= 1; clearDebounceLocked(); stateLock.unlock(); scheduleEvaluation() }

    func clearCooldownAndEvaluate() {
        stateLock.lock(); cooldownUntil = nil; cooldownWork?.cancel(); cooldownWork = nil; stateLock.unlock()
        scheduleEvaluation()
    }

    private static func globalAddr(_ selector: AudioObjectPropertySelector) -> AudioObjectPropertyAddress {
        AudioObjectPropertyAddress(mSelector: selector, mScope: kAudioObjectPropertyScopeGlobal, mElement: kAudioObjectPropertyElementMain)
    }

    private func currentSnapshotLocked() -> VirtualMicConsumerSnapshot {
        if isV4Driver {
            return VirtualMicConsumerSnapshot(activeConsumers: Int(min(v4RunningClients, UInt64(Int.max))),
                zeroCrossings: v4ZeroCrossings, epoch: v4DriverEpoch,
                intervalStartTicks: v4IntervalStartTicks, stateSeq: v4StateSeq, isV4: true)
        }
        return VirtualMicConsumerSnapshot(activeConsumers: Int(min(legacyRunningClients, UInt64(Int.max))),
            zeroCrossings: legacyZeroCrossings, epoch: legacyEpoch, intervalStartTicks: 0, stateSeq: 0, isV4: false)
    }

    private func isSuppressedLocked(_ snap: VirtualMicConsumerSnapshot) -> Bool {
        guard let sup = suppressedAt else { return false }
        if snap.activeConsumers == 0 || snap.epoch != sup.epoch || snap.zeroCrossings > sup.zeroCrossings { suppressedAt = nil; return false }
        return true
    }

    private func installSystemDeviceListListener() {
        var addr = Self.globalAddr(kAudioHardwarePropertyDevices)
        let block: AudioObjectPropertyListenerBlock = { [weak self] _, _ in
            guard let self else { return }
            let primary = VirtualMicrophone.resolvePrimaryDeviceID() ?? AudioDeviceID(kAudioObjectUnknown)
            self.stateLock.lock()
            let coalesce = self.bindingInFlightDeviceID == primary || (self.bindingInFlightDeviceID == nil && primary == self.boundDeviceID)
            self.stateLock.unlock()
            if !coalesce { self.rebind(isWatchdogRetry: false, targetDeviceID: primary) }
        }
        stateLock.lock(); systemDevicesListener = block; stateLock.unlock()
        _ = AudioObjectAddPropertyListenerBlock(AudioObjectID(kAudioObjectSystemObject), &addr, halNotifyQueue, block)
    }

    private func removeDeviceListeners(deviceID: AudioDeviceID, stateBlock: AudioObjectPropertyListenerBlock?, stateAddress: AudioObjectPropertyAddress?, aliveBlock: AudioObjectPropertyListenerBlock?) {
        guard deviceID != AudioDeviceID(kAudioObjectUnknown) else { return }
        if let stateBlock, var addr = stateAddress { _ = AudioObjectRemovePropertyListenerBlock(deviceID, &addr, halNotifyQueue, stateBlock) }
        if let aliveBlock {
            var aliveAddr = Self.globalAddr(kAudioDevicePropertyDeviceIsAlive)
            _ = AudioObjectRemovePropertyListenerBlock(deviceID, &aliveAddr, halNotifyQueue, aliveBlock)
        }
    }

    func rebind(isWatchdogRetry: Bool, targetDeviceID: AudioDeviceID? = nil, expectedBindingGen: UInt64? = nil) {
        stateLock.lock()
        guard !stopped else { stateLock.unlock(); return }
        if let expectedGen = expectedBindingGen, currentBindingGen != expectedGen { stateLock.unlock(); return }
        if !isWatchdogRetry, let target = targetDeviceID,
           bindingInFlightDeviceID == target || (bindingInFlightDeviceID == nil && boundDeviceID == target) {
            stateLock.unlock(); return
        }
        if isWatchdogRetry {
            guard consecutiveHungRetries < Self.maxHungRebindRetries else { degraded = true; stateLock.unlock(); return }
            consecutiveHungRetries += 1
        } else {
            consecutiveHungRetries = 0; degraded = false
        }
        let oldDevID = listenedDeviceID; listenedDeviceID = AudioDeviceID(kAudioObjectUnknown)
        let oldStateBlock = deviceStateListener; deviceStateListener = nil
        let oldStateAddr = deviceStateListenerAddress; deviceStateListenerAddress = nil
        let oldAliveBlock = deviceAliveListener; deviceAliveListener = nil

        currentBindingGen += 1; let gen = currentBindingGen
        let queue = DispatchQueue(label: "openrayneo.hal-read.\(gen)")
        let prevBound = boundDeviceID
        bindingQueue = queue; boundDeviceID = AudioDeviceID(kAudioObjectUnknown)
        if let targetDeviceID { bindingInFlightDeviceID = targetDeviceID }
        else if isWatchdogRetry { if bindingInFlightDeviceID == nil, prevBound != AudioDeviceID(kAudioObjectUnknown) { bindingInFlightDeviceID = prevBound } }
        else { bindingInFlightDeviceID = nil }
        isV4Driver = false; hasV4Snapshot = false
        legacyEpoch = gen; lastAppliedLegacyReadStartTicks = 0; legacyRunningClients = 0; legacyZeroCrossings = 0
        let pendingAtAlloc = pendingDismissal
        stateLock.unlock()

        if let pendingAtAlloc { armSettlementWatchdog(pendingID: pendingAtAlloc.id, bindingGen: gen) }
        DispatchQueue.global(qos: .utility).async { [weak self] in
            self?.removeDeviceListeners(deviceID: oldDevID, stateBlock: oldStateBlock, stateAddress: oldStateAddr, aliveBlock: oldAliveBlock)
        }
        queue.async { [weak self] in
            guard let self else { return }
            let primaryID = targetDeviceID ?? VirtualMicrophone.resolvePrimaryDeviceID() ?? AudioDeviceID(kAudioObjectUnknown)
            self.stateLock.lock()
            guard !self.stopped, self.currentBindingGen == gen else { self.stateLock.unlock(); return }
            self.bindingInFlightDeviceID = primaryID
            self.stateLock.unlock()
            var orcsAddr = Self.globalAddr(Self.orcsSelector)
            let supportsV4 = primaryID != AudioDeviceID(kAudioObjectUnknown) && AudioObjectHasProperty(primaryID, &orcsAddr)
            var stateAddr = Self.globalAddr(supportsV4 ? Self.orcsSelector : kAudioDevicePropertyDeviceIsRunningSomewhere)
            let stateBlock: AudioObjectPropertyListenerBlock = { [weak self] _, _ in self?.dispatchRead(bindingGen: gen, pendingID: nil) }
            let aliveBlock: AudioObjectPropertyListenerBlock = { [weak self] _, _ in
                self?.rebind(isWatchdogRetry: false, expectedBindingGen: gen)
            }
            if primaryID != AudioDeviceID(kAudioObjectUnknown) {
                _ = AudioObjectAddPropertyListenerBlock(primaryID, &stateAddr, self.halNotifyQueue, stateBlock)
                var aliveAddr = Self.globalAddr(kAudioDevicePropertyDeviceIsAlive)
                _ = AudioObjectAddPropertyListenerBlock(primaryID, &aliveAddr, self.halNotifyQueue, aliveBlock)
            }
            self.stateLock.lock()
            guard !self.stopped, self.currentBindingGen == gen else {
                self.stateLock.unlock()
                self.removeDeviceListeners(deviceID: primaryID, stateBlock: stateBlock, stateAddress: stateAddr, aliveBlock: aliveBlock)
                return
            }
            self.boundDeviceID = primaryID; self.bindingInFlightDeviceID = nil; self.isV4Driver = supportsV4
            if primaryID != AudioDeviceID(kAudioObjectUnknown) {
                self.listenedDeviceID = primaryID; self.deviceStateListener = stateBlock
                self.deviceStateListenerAddress = stateAddr; self.deviceAliveListener = aliveBlock
            }
            let pending = self.pendingDismissal
            self.stateLock.unlock()

            if let pending {
                self.performSettlingRead(forPendingID: pending.id, bindingGen: gen)
                if pending.id != pendingAtAlloc?.id { self.armSettlementWatchdog(pendingID: pending.id, bindingGen: gen) }
            } else if primaryID != AudioDeviceID(kAudioObjectUnknown) {
                self.dispatchRead(bindingGen: gen, pendingID: nil)
            } else { self.scheduleEvaluation() }
        }
    }

    private func performSettlingRead(forPendingID pendingID: UUID, bindingGen: UInt64) { dispatchRead(bindingGen: bindingGen, pendingID: pendingID) }

    private func armSettlementWatchdog(pendingID: UUID, bindingGen: UInt64) {
        DispatchQueue.global(qos: .utility).asyncAfter(deadline: .now() + Self.settlementWatchdogSeconds) { [weak self] in
            guard let self else { return }
            self.stateLock.lock()
            let shouldRebind = !self.stopped && self.pendingDismissal?.id == pendingID && self.currentBindingGen == bindingGen
            self.stateLock.unlock()
            if shouldRebind { self.rebind(isWatchdogRetry: true, expectedBindingGen: bindingGen) }
        }
    }

    private func dispatchRead(bindingGen: UInt64, pendingID: UUID?) {
        stateLock.lock()
        guard !stopped, currentBindingGen == bindingGen else { stateLock.unlock(); return }
        let queue = bindingQueue, devID = boundDeviceID, v4 = isV4Driver
        stateLock.unlock()
        guard devID != AudioDeviceID(kAudioObjectUnknown) else { return }
        queue.async { [weak self] in
            guard let self else { return }
            if v4 { self.readV4Counter(deviceID: devID, bindingGen: bindingGen, pendingID: pendingID) }
            else { self.readLegacyRunning(deviceID: devID, bindingGen: bindingGen, pendingID: pendingID) }
        }
    }

    private func readV4Counter(deviceID: AudioDeviceID, bindingGen: UInt64, pendingID: UUID?) {
        var addr = Self.globalAddr(Self.orcsSelector)
        var plist: Unmanaged<CFDictionary>?
        var size = UInt32(MemoryLayout<Unmanaged<CFDictionary>?>.size)
        guard AudioObjectGetPropertyData(deviceID, &addr, 0, nil, &size, &plist) == noErr,
              let dict = plist?.takeRetainedValue() as? [String: Any],
              let running = (dict["runningClients"] as? NSNumber)?.uint64Value,
              let zeroCrossings = (dict["zeroCrossings"] as? NSNumber)?.uint64Value,
              let driverEpoch = (dict["driverEpoch"] as? NSNumber)?.uint64Value,
              let intervalStart = (dict["intervalStartTicks"] as? NSNumber)?.uint64Value,
              let stateSeq = (dict["stateSeq"] as? NSNumber)?.uint64Value else { return }

        stateLock.lock()
        guard !stopped, bindingGen == currentBindingGen, isV4Driver else { stateLock.unlock(); return }
        guard !hasV4Snapshot || driverEpoch > v4DriverEpoch || (driverEpoch == v4DriverEpoch && stateSeq >= v4StateSeq) else {
            stateLock.unlock(); return
        }
        hasV4Snapshot = true; v4RunningClients = running; v4ZeroCrossings = zeroCrossings
        v4DriverEpoch = driverEpoch; v4IntervalStartTicks = intervalStart; v4StateSeq = stateSeq
        consecutiveHungRetries = 0; degraded = false
        if let pendingID, let pending = pendingDismissal, pending.id == pendingID {
            pendingDismissal = nil
            suppressedAt = (running > 0 && driverEpoch <= pending.ticks && intervalStart <= pending.ticks)
                ? (driverEpoch, zeroCrossings) : nil
        } else {
            _ = isSuppressedLocked(currentSnapshotLocked())
        }
        stateLock.unlock()
        scheduleEvaluation()
    }

    private func readLegacyRunning(deviceID: AudioDeviceID, bindingGen: UInt64, pendingID: UUID?) {
        let readStartTicks = mach_absolute_time()
        var addr = Self.globalAddr(kAudioDevicePropertyDeviceIsRunningSomewhere)
        var runningVal: UInt32 = 0
        var size = UInt32(MemoryLayout<UInt32>.size)
        guard AudioObjectGetPropertyData(deviceID, &addr, 0, nil, &size, &runningVal) == noErr else { return }

        stateLock.lock()
        guard !stopped, bindingGen == currentBindingGen, !isV4Driver,
              readStartTicks >= lastAppliedLegacyReadStartTicks else { stateLock.unlock(); return }
        lastAppliedLegacyReadStartTicks = readStartTicks
        let nextRunning: UInt64 = runningVal != 0 ? 1 : 0
        if legacyRunningClients > 0 && nextRunning == 0 { legacyZeroCrossings += 1 }
        legacyRunningClients = nextRunning
        consecutiveHungRetries = 0; degraded = false
        if let pendingID, let pending = pendingDismissal, pending.id == pendingID, readStartTicks >= pending.ticks {
            pendingDismissal = nil
            suppressedAt = nextRunning > 0 ? (legacyEpoch, legacyZeroCrossings) : nil
        } else {
            _ = isSuppressedLocked(currentSnapshotLocked())
        }
        stateLock.unlock()
        scheduleEvaluation()
    }

    private func scheduleEvaluation() { evalQueue.async { [weak self] in self?.evaluateDemand() } }

    private func evaluateDemand() {
        let rt = callbacks.runtimeState()
        stateLock.lock()
        guard !stopped else { stateLock.unlock(); return }
        let mode = demandMode, cfgRev = configRev, reconRev = reconciliationRev, debounceMs = startDebounceMs
        let graceMs = stopGraceMs, preempt = preemptCaptions, pending = pendingDismissal != nil
        let snap = currentSnapshotLocked(), suppressed = isSuppressedLocked(snap), now = Date()
        if let until = cooldownUntil, now < until {
            if cooldownWork == nil {
                let work = DispatchWorkItem { [weak self] in
                    guard let self else { return }
                    self.stateLock.lock(); self.cooldownWork = nil; self.stateLock.unlock()
                    self.scheduleEvaluation()
                }
                cooldownWork = work
                evalQueue.asyncAfter(deadline: .now() + until.timeIntervalSince(now), execute: work)
            }
            stateLock.unlock(); return
        }
        cooldownUntil = nil; cooldownWork?.cancel(); cooldownWork = nil

        switch mode {
        case .off:
            clearDebounceLocked(); clearGraceLocked(); stateLock.unlock()
            if rt.vmRunning, rt.vmDemandOwned, let sid = rt.vmSID, let sidUUID = rt.vmSessionID {
                callbacks.stopDemand(sid, sidUUID, rt.vmOwnershipRev, true, { [weak self] in self?.currentDemandMode == .off })
            }
        case .on:
            clearGraceLocked(); clearDebounceLocked()
            let canAttempt = !pending && !startInFlight && !rt.vmRunning && rt.linkReady && !rt.reconciliationPending
            stateLock.unlock()
            guard canAttempt else { return }
            launchDemandStart(DemandStartRequest(isAuto: false, expectedGeneration: rt.generation, expectedConfigRev: cfgRev,
                expectedEpoch: snap.epoch, expectedZeroCrossings: snap.zeroCrossings, preemptCaptions: preempt, expectedReconciliationRev: reconRev))
        case .auto:
            if snap.activeConsumers > 0 && !suppressed && !pending {
                clearGraceLocked()
                if rt.reconciliationPending || !rt.linkReady || rt.vmRunning { clearDebounceLocked(); stateLock.unlock(); return }
                guard !startInFlight else { stateLock.unlock(); return }
                let req = DemandStartRequest(isAuto: true, expectedGeneration: rt.generation, expectedConfigRev: cfgRev,
                    expectedEpoch: snap.epoch, expectedZeroCrossings: snap.zeroCrossings, preemptCaptions: preempt, expectedReconciliationRev: reconRev)
                if debounceMs == 0 { clearDebounceLocked(); stateLock.unlock(); launchDemandStart(req); return }
                let target = DebounceTarget(epoch: snap.epoch, zeroCrossings: snap.zeroCrossings, configRev: cfgRev, generation: rt.generation)
                if debounceWork != nil {
                    if debounceTarget == target { stateLock.unlock(); return }
                    clearDebounceLocked()
                }
                let capturedGen = debounceGen
                let work = DispatchWorkItem { [weak self] in
                    guard let self else { return }
                    self.stateLock.lock()
                    let ok = !self.stopped && self.debounceGen == capturedGen
                    if ok { self.debounceWork = nil; self.debounceTarget = nil }
                    self.stateLock.unlock()
                    if ok, self.isDemandEligibleNow(request: req) { self.launchDemandStart(req) }
                }
                debounceWork = work; debounceTarget = target
                evalQueue.asyncAfter(deadline: .now() + .milliseconds(debounceMs), execute: work)
                stateLock.unlock()
            } else {
                clearDebounceLocked()
                guard snap.activeConsumers == 0, rt.vmRunning, rt.vmDemandOwned,
                      let sid = rt.vmSID, let sidUUID = rt.vmSessionID else { clearGraceLocked(); stateLock.unlock(); return }
                let capturedRev = rt.vmOwnershipRev
                if graceMs == 0 {
                    clearGraceLocked(); stateLock.unlock()
                    let recheck: () -> Bool = { [weak self] in self?.canStopAutoGrace(cfgRev: cfgRev, epoch: snap.epoch, zeroCrossings: snap.zeroCrossings) ?? false }
                    callbacks.stopDemand(sid, sidUUID, capturedRev, true, recheck); return
                }
                let target = GraceTarget(sid: sid, rev: capturedRev, epoch: snap.epoch, zeroCrossings: snap.zeroCrossings, configRev: cfgRev)
                if graceWork != nil {
                    if graceTarget == target { stateLock.unlock(); return }
                    clearGraceLocked()
                }
                let capturedGrace = graceGen
                let work = DispatchWorkItem { [weak self] in
                    guard let self else { return }
                    self.stateLock.lock()
                    if self.graceGen == capturedGrace { self.graceWork = nil; self.graceTarget = nil }
                    self.stateLock.unlock()
                    let recheck: () -> Bool = { [weak self] in
                        self?.canStopAutoGrace(cfgRev: cfgRev, epoch: snap.epoch, zeroCrossings: snap.zeroCrossings, graceGen: capturedGrace) ?? false
                    }
                    if recheck() { self.callbacks.stopDemand(sid, sidUUID, capturedRev, true, recheck) }
                }
                graceWork = work; graceTarget = target
                evalQueue.asyncAfter(deadline: .now() + .milliseconds(graceMs), execute: work)
                stateLock.unlock()
            }
        }
    }

    private func canStopAutoGrace(cfgRev: UInt64, epoch: UInt64, zeroCrossings: UInt64, graceGen expected: UInt64? = nil) -> Bool {
        stateLock.lock(); defer { stateLock.unlock() }
        let cur = currentSnapshotLocked()
        return !stopped && demandMode == .auto && configRev == cfgRev && (expected == nil || graceGen == expected)
            && cur.activeConsumers == 0 && cur.epoch == epoch && cur.zeroCrossings == zeroCrossings
    }

    private func launchDemandStart(_ req: DemandStartRequest) {
        stateLock.lock(); guard !stopped, !startInFlight else { stateLock.unlock(); return }; startInFlight = true; stateLock.unlock()
        demandStartQueue.async { [weak self] in
            guard let self else { return }
            let ok = self.callbacks.startDemand(req)
            self.stateLock.lock(); self.startInFlight = false; self.stateLock.unlock()
            if !ok && self.isDemandEligibleNow(request: req) { self.setFailureCooldown() } else { self.scheduleEvaluation() }
        }
    }

    private func setFailureCooldown() {
        stateLock.lock()
        cooldownUntil = Date().addingTimeInterval(Self.failureCooldownSeconds); cooldownWork?.cancel()
        let work = DispatchWorkItem { [weak self] in
            guard let self else { return }
            self.stateLock.lock(); self.cooldownWork = nil; self.stateLock.unlock()
            self.scheduleEvaluation()
        }
        cooldownWork = work; evalQueue.asyncAfter(deadline: .now() + Self.failureCooldownSeconds, execute: work)
        stateLock.unlock()
    }
}
