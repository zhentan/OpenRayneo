// Copyright 2026 Tobi1chi
// SPDX-License-Identifier: Apache-2.0

import AudioToolbox
import AVFoundation
import CoreAudio
import Foundation

enum VirtualMicSourceMode: String, CaseIterable, Codable {
    case wearer
    case ambient
    case mix
}

enum VirtualMicDemandMode: String, CaseIterable, Codable {
    case auto
    case off
    case on
}

enum VirtualMicRouteBinding: Equatable {
    case followConfigured
    case pinned(VirtualMicSourceMode)

    func resolvedSource(configured: VirtualMicSourceMode) -> VirtualMicSourceMode {
        switch self {
        case .followConfigured: return configured
        case .pinned(let mode): return mode
        }
    }
}

enum StopOwnerKind: Equatable {
    case virtualMic, assistant, asrOrRecording
    var isSharedPrompt: Bool { self == .virtualMic || self == .assistant }
    var cancellationScope: String { self == .virtualMic ? "virtualMic" : self == .assistant ? "assistant" : "asrOrRecording" }
}

struct EarlySpeechClose { let phase: String; let reason: Int; let eventTicks: UInt64 }

final class SpeechStopOperation {
    let id = UUID(), sessionID: UUID?, completion = DispatchGroup(), ownerKind: StopOwnerKind
    let sid: String?, clientOperationID: String?
    var frozenResponse: [String: Any]?, stopTimeoutError: BridgeError?
    init(sessionID: UUID?, ownerKind: StopOwnerKind, sid: String?, clientOperationID: String?) {
        self.sessionID = sessionID; self.ownerKind = ownerKind; self.sid = sid; self.clientOperationID = clientOperationID
    }
}

final class PendingSpeechStart {
    let id = UUID(), ownerKind: StopOwnerKind, demandOwned: Bool, clientOperationID: String?
    let completion = DispatchGroup()
    private let stateLock = NSLock()
    private var cancelledFlag = false, storedSID: String?, storedEarlyClose: EarlySpeechClose?, storedStopTimeoutError: BridgeError?, storedTerminalResponse: [String: Any]?, storedStopOp: SpeechStopOperation?
    var isCancelled: Bool { stateLock.lock(); defer { stateLock.unlock() }; return cancelledFlag }
    var assignedSID: String? { stateLock.lock(); defer { stateLock.unlock() }; return storedSID }
    var earlyClosed: EarlySpeechClose? { stateLock.lock(); defer { stateLock.unlock() }; return storedEarlyClose }
    var stopTimeoutError: BridgeError? { stateLock.lock(); defer { stateLock.unlock() }; return storedStopTimeoutError }
    var terminalResponse: [String: Any]? { stateLock.lock(); defer { stateLock.unlock() }; return storedTerminalResponse }
    var handoffStopOp: SpeechStopOperation? { stateLock.lock(); defer { stateLock.unlock() }; return storedStopOp }
    func markCancelled() { stateLock.lock(); cancelledFlag = true; stateLock.unlock() }
    func setAssignedSID(_ sid: String) { stateLock.lock(); storedSID = sid; stateLock.unlock() }
    func recordEarlyClose(phase: String, reason: Int, eventTicks: UInt64) {
        stateLock.lock(); if storedEarlyClose == nil { storedEarlyClose = EarlySpeechClose(phase: phase, reason: reason, eventTicks: eventTicks) }; stateLock.unlock()
    }
    func setStopTimeoutError(_ err: BridgeError) { stateLock.lock(); storedStopTimeoutError = err; stateLock.unlock() }
    func setTerminalResponse(_ response: [String: Any]) { stateLock.lock(); storedTerminalResponse = response; stateLock.unlock() }
    func setHandoffStopOp(_ op: SpeechStopOperation) { stateLock.lock(); storedStopOp = op; stateLock.unlock() }
    init(ownerKind: StopOwnerKind, demandOwned: Bool, clientOperationID: String?) {
        self.ownerKind = ownerKind; self.demandOwned = demandOwned; self.clientOperationID = clientOperationID
    }
}

final class PendingStopRequest<T> {
    let deadline: DispatchTime
    let done = DispatchSemaphore(value: 0)
    private let lock = NSLock()
    private var admitted = false, timedOut = false, result: Result<T, Error>?
    init(deadline: DispatchTime) { self.deadline = deadline }
    func tryClaimAdmission() -> Bool {
        lock.lock(); defer { lock.unlock() }
        guard !timedOut, DispatchTime.now() < deadline else { timedOut = true; return false }
        admitted = true; return true
    }
    func complete(_ value: Result<T, Error>) { lock.lock(); result = value; lock.unlock(); done.signal() }
    func wait() throws -> T {
        if done.wait(timeout: deadline) == .timedOut {
            lock.lock()
            let res = result
            if !admitted { timedOut = true }
            lock.unlock()
            if let res { return try res.get() }
            throw BridgeError(status: 504, message: "Stop request timed out")
        }
        lock.lock(); let res = result; lock.unlock()
        guard let res else { throw BridgeError(status: 504, message: "Stop request timed out") }
        return try res.get()
    }
}

struct VirtualAudioDevice: Identifiable {
    let deviceID: AudioDeviceID
    let outputDeviceID: AudioDeviceID
    let id: String
    let name: String
    let inputChannels: Int
    let outputChannels: Int

    var json: [String: Any] {
        ["uid": id, "name": name, "inputChannels": inputChannels, "outputChannels": outputChannels]
    }
}

/// A short FIFO keeps Bluetooth bursts from building up seconds of stale speech.
final class MicrophonePCMQueue {
    private let lock = NSLock()
    private var samples = [Float](repeating: 0, count: 12_000)
    private var readIndex = 0
    private var count = 0
    private var primed = false
    private var droppedFrames = 0
    private var underrunFrames = 0

    func append(_ buffer: AVAudioPCMBuffer, channel: Int) {
        let mode: VirtualMicSourceMode = channel == 1 ? .ambient : .wearer
        _ = append(buffer, sourceMode: mode)
    }

    @discardableResult
    func append(_ buffer: AVAudioPCMBuffer, sourceMode: VirtualMicSourceMode) -> Float {
        let channelCount = Int(buffer.format.channelCount)
        let frames = Int(buffer.frameLength)
        guard frames > 0, channelCount > 0, let channelData = buffer.floatChannelData else { return 0 }
        let ch0 = channelData[0]
        let ch1 = channelCount >= 2 ? channelData[1] : nil
        var routed = [Float](repeating: 0, count: frames)
        var squareSum: Float = 0
        switch sourceMode {
        case .wearer:
            for i in 0..<frames {
                let s = ch0[i]
                routed[i] = s
                squareSum += s * s
            }
        case .ambient:
            let src = ch1 ?? ch0
            for i in 0..<frames {
                let s = src[i]
                routed[i] = s
                squareSum += s * s
            }
        case .mix:
            if let ch1 {
                for i in 0..<frames {
                    let s = max(-1.0, min(1.0, 0.5 * ch0[i] + 0.5 * ch1[i]))
                    routed[i] = s
                    squareSum += s * s
                }
            } else {
                for i in 0..<frames {
                    let s = ch0[i]
                    routed[i] = s
                    squareSum += s * s
                }
            }
        }
        lock.lock()
        defer { lock.unlock() }
        let kept = min(frames, samples.count)
        let discarded = max(0, count + kept - samples.count)
        readIndex = (readIndex + discarded) % samples.count
        count -= discarded
        droppedFrames += discarded + frames - kept
        for frame in (frames - kept)..<frames {
            samples[(readIndex + count) % samples.count] = routed[frame]
            count += 1
        }
        return sqrt(squareSum / Float(frames))
    }

    func render(into output: UnsafeMutablePointer<Float>, frames: Int) -> Bool {
        // Never wait for the producer on the audio render thread.
        guard lock.try() else {
            output.update(repeating: 0, count: frames)
            return false
        }
        defer { lock.unlock() }
        if !primed, count >= max(1_920, frames) { primed = true } // At least 40 ms and one render block.
        let available = primed ? min(count, frames) : 0
        for frame in 0..<available {
            output[frame] = samples[(readIndex + frame) % samples.count]
        }
        output.advanced(by: available).update(repeating: 0, count: frames - available)
        readIndex = (readIndex + available) % samples.count
        count -= available
        underrunFrames += frames - available
        if count == 0 { primed = false }
        return available > 0
    }

    func clear() {
        lock.lock()
        defer { lock.unlock() }
        readIndex = 0
        count = 0
        primed = false
    }

    var status: [String: Any] {
        lock.lock()
        defer { lock.unlock() }
        return ["bufferedSeconds": Double(count) / 48_000, "droppedFrames": droppedFrames,
                "underrunFrames": underrunFrames]
    }
}

/// Writes glasses PCM to the hidden sink (or loopback output side) of an installed virtual audio device.
/// Its public input side is the microphone selected by Codex or another receiving app.
final class VirtualMicrophone {
    static let primaryDeviceUID = "com.openrayneo.microphone.channel1"
    static let legacySecondaryDeviceUID = "com.openrayneo.microphone.channel2"
    static let builtInDeviceUIDs = [primaryDeviceUID]
    static let builtInSinkUIDs: [String: String] = [
        "com.openrayneo.microphone.channel1": "com.openrayneo.microphone.sink1",
        "com.openrayneo.microphone.channel2": "com.openrayneo.microphone.sink2"
    ]

    static func builtInPrimary(
        routeBinding: VirtualMicRouteBinding = .followConfigured,
        sourceProvider: @escaping () -> VirtualMicSourceMode = { .wearer }
    ) throws -> [VirtualMicrophone] {
        guard let device = resolveDevice(uid: primaryDeviceUID) else {
            throw BridgeError(status: 503, message: "Install the bundled OpenRayneo Audio driver; OpenRayneo iO Microphone must be available")
        }
        return [VirtualMicrophone(resolved: device, routeBinding: routeBinding, sourceProvider: sourceProvider)]
    }

    private(set) var device: VirtualAudioDevice
    private let routeLock = NSLock()
    private var storedRouteBinding: VirtualMicRouteBinding
    private let sourceProvider: () -> VirtualMicSourceMode
    private var graph: AUGraph?
    private var outputUnit: AudioUnit?
    private let pcm = MicrophonePCMQueue()
    private var active = false
    private var lastRecoveryAt = -Double.infinity
    private var recoveryCount = 0
    private var outputError: String?
    private var outputSampleRate = 0.0

    var routeBinding: VirtualMicRouteBinding {
        routeLock.lock(); defer { routeLock.unlock() }
        return storedRouteBinding
    }

    func setRouteBinding(_ binding: VirtualMicRouteBinding) {
        routeLock.lock(); storedRouteBinding = binding; routeLock.unlock()
    }

    var activeSourceMode: VirtualMicSourceMode {
        routeBinding.resolvedSource(configured: sourceProvider())
    }

    var channel: Int {
        activeSourceMode == .ambient ? 2 : 1
    }

    private init(
        resolved device: VirtualAudioDevice,
        routeBinding: VirtualMicRouteBinding,
        sourceProvider: @escaping () -> VirtualMicSourceMode
    ) {
        self.device = device
        self.storedRouteBinding = routeBinding
        self.sourceProvider = sourceProvider
    }

    init(
        deviceUID: String,
        channel: Int = 1,
        routeBinding: VirtualMicRouteBinding? = nil,
        sourceProvider: @escaping () -> VirtualMicSourceMode = { .wearer }
    ) throws {
        guard (1...2).contains(channel) else {
            throw BridgeError(status: 400, message: "channel must be 1 (wearer) or 2 (forward)")
        }
        guard let device = Self.resolveDevice(uid: deviceUID) else {
            throw BridgeError(status: 400, message: "Virtual audio device is unavailable; install the bundled OpenRayneo Audio driver and refresh GET /v1/virtual-mic/devices")
        }
        self.device = device
        self.storedRouteBinding = routeBinding ?? .pinned(channel == 2 ? .ambient : .wearer)
        self.sourceProvider = sourceProvider
    }

    func start() throws {
        stopOutput()
        guard let target = Self.resolveDevice(uid: device.id) else {
            throw BridgeError(status: 503, message: "Virtual microphone is unavailable: \(device.name)")
        }
        device = target
        pcm.clear()
        var created: AUGraph?
        try check(NewAUGraph(&created), "create audio graph")
        guard let graph = created else { throw BridgeError(status: 503, message: "Could not create audio graph") }
        self.graph = graph
        do {
            var outputDescription = AudioComponentDescription(componentType: kAudioUnitType_Output,
                componentSubType: kAudioUnitSubType_HALOutput, componentManufacturer: kAudioUnitManufacturer_Apple,
                componentFlags: 0, componentFlagsMask: 0)
            var mixerDescription = AudioComponentDescription(componentType: kAudioUnitType_Mixer,
                componentSubType: kAudioUnitSubType_MultiChannelMixer, componentManufacturer: kAudioUnitManufacturer_Apple,
                componentFlags: 0, componentFlagsMask: 0)
            var outputNode: AUNode = 0
            var mixerNode: AUNode = 0
            try check(AUGraphAddNode(graph, &outputDescription, &outputNode), "add HAL output")
            try check(AUGraphAddNode(graph, &mixerDescription, &mixerNode), "add PCM mixer")
            try check(AUGraphOpen(graph), "open audio graph")
            var output: AudioUnit?
            var mixer: AudioUnit?
            try check(AUGraphNodeInfo(graph, outputNode, nil, &output), "get HAL output")
            try check(AUGraphNodeInfo(graph, mixerNode, nil, &mixer), "get PCM mixer")
            guard let output, let mixer else { throw BridgeError(status: 503, message: "Audio graph units are unavailable") }
            outputUnit = output
            var enabled: UInt32 = 1
            try set(output, kAudioOutputUnitProperty_EnableIO, kAudioUnitScope_Output, 0, &enabled)
            enabled = 0
            try set(output, kAudioOutputUnitProperty_EnableIO, kAudioUnitScope_Input, 1, &enabled)
            var deviceID = target.outputDeviceID
            try set(output, kAudioOutputUnitProperty_CurrentDevice, kAudioUnitScope_Global, 0, &deviceID)
            var stream = AudioStreamBasicDescription()
            var size = UInt32(MemoryLayout<AudioStreamBasicDescription>.size)
            try check(AudioUnitGetProperty(output, kAudioUnitProperty_StreamFormat, kAudioUnitScope_Output,
                0, &stream, &size), "read device format")
            guard let hardware = AVAudioFormat(standardFormatWithSampleRate: stream.mSampleRate,
                                               channels: stream.mChannelsPerFrame) else {
                throw BridgeError(status: 503, message: "Virtual microphone format is unavailable")
            }
            outputSampleRate = hardware.sampleRate
            var sourceFormat = AudioStreamBasicDescription(mSampleRate: 48_000, mFormatID: kAudioFormatLinearPCM,
                mFormatFlags: kAudioFormatFlagIsFloat | kAudioFormatFlagIsPacked | kAudioFormatFlagIsNonInterleaved,
                mBytesPerPacket: 4, mFramesPerPacket: 1, mBytesPerFrame: 4, mChannelsPerFrame: 1,
                mBitsPerChannel: 32, mReserved: 0)
            var hardwareFormat = hardware.streamDescription.pointee
            try set(mixer, kAudioUnitProperty_StreamFormat, kAudioUnitScope_Input, 0, &sourceFormat, "set mixer source format")
            try set(mixer, kAudioUnitProperty_StreamFormat, kAudioUnitScope_Output, 0, &hardwareFormat, "set mixer output format")
            try set(output, kAudioUnitProperty_StreamFormat, kAudioUnitScope_Input, 0, &hardwareFormat, "set HAL client format")
            try check(AudioUnitSetParameter(mixer, kMultiChannelMixerParam_Enable, kAudioUnitScope_Input, 0, 1, 0), "enable mixer input")
            try check(AudioUnitSetParameter(mixer, kMultiChannelMixerParam_Volume, kAudioUnitScope_Input, 0, 1, 0), "set mixer input gain")
            try check(AudioUnitSetParameter(mixer, kMultiChannelMixerParam_Volume, kAudioUnitScope_Output, 0, 1, 0), "set mixer output gain")
            var callback = AURenderCallbackStruct(inputProc: { context, flags, _, _, frames, buffers in
                guard let buffers else { return kAudio_ParamError }
                let pcm = Unmanaged<MicrophonePCMQueue>.fromOpaque(context).takeUnretainedValue()
                let output = UnsafeMutableAudioBufferListPointer(buffers)[0].mData!.assumingMemoryBound(to: Float.self)
                if pcm.render(into: output, frames: Int(frames)) {
                    flags.pointee.remove(.unitRenderAction_OutputIsSilence)
                } else {
                    flags.pointee.insert(.unitRenderAction_OutputIsSilence)
                }
                return noErr
            }, inputProcRefCon: Unmanaged.passUnretained(pcm).toOpaque())
            try set(mixer, kAudioUnitProperty_SetRenderCallback, kAudioUnitScope_Input, 0, &callback)
            try check(AUGraphConnectNodeInput(graph, mixerNode, 0, outputNode, 0), "connect HAL output")
            try check(AUGraphInitialize(graph), "initialize audio graph")
            try check(AUGraphStart(graph), "start HAL output")
            active = true
            outputError = nil
        } catch {
            stopOutput()
            throw error
        }
    }

    func startWithRecovery() {
        active = true
        lastRecoveryAt = ProcessInfo.processInfo.systemUptime
        do { try start() }
        catch { outputError = (error as? BridgeError)?.message ?? error.localizedDescription }
    }

    func retryOutput() {
        guard active else { return }
        lastRecoveryAt = -Double.infinity
        maintainOutput()
    }

    @discardableResult
    func append(_ stereo: AVAudioPCMBuffer) -> Float {
        pcm.append(stereo, sourceMode: activeSourceMode)
    }

    private var healthy: Bool {
        guard let outputUnit,
              Self.uintProperty(device.deviceID, kAudioDevicePropertyDeviceIsAlive) == 1,
              Self.uintProperty(device.outputDeviceID, kAudioDevicePropertyDeviceIsAlive) == 1 else { return false }
        var current: AudioDeviceID = 0
        var running: UInt32 = 0
        var size = UInt32(MemoryLayout<UInt32>.size)
        guard AudioUnitGetProperty(outputUnit, kAudioOutputUnitProperty_CurrentDevice, kAudioUnitScope_Global,
                                   0, &current, &size) == noErr, current == device.outputDeviceID else { return false }
        size = UInt32(MemoryLayout<UInt32>.size)
        return AudioUnitGetProperty(outputUnit, kAudioOutputUnitProperty_IsRunning, kAudioUnitScope_Global,
                                    0, &running, &size) == noErr && running == 1
    }

    // Called on the speech queue, never from an audio callback. Keep the glasses
    // session alive while resolving the same UID after a Core Audio reconfiguration.
    func maintainOutput() {
        guard active, !healthy else { return }
        stopOutput()
        let now = ProcessInfo.processInfo.systemUptime
        guard now - lastRecoveryAt >= 1 else { return }
        lastRecoveryAt = now
        recoveryCount += 1
        do { try start() }
        catch { outputError = (error as? BridgeError)?.message ?? error.localizedDescription }
    }

    var status: [String: Any] {
        let running = healthy
        var data = pcm.status
        data["deviceUID"] = device.id
        data["deviceName"] = device.name
        data["channel"] = channel
        data["sampleRate"] = 48_000
        data["outputSampleRate"] = outputSampleRate
        data["running"] = running
        data["recovering"] = active && !running
        data["recoveryCount"] = recoveryCount
        data["error"] = outputError as Any? ?? NSNull()
        return data
    }

    func stop() {
        active = false
        stopOutput()
        pcm.clear()
    }

    private func stopOutput() {
        if let graph {
            AUGraphStop(graph)
            AUGraphUninitialize(graph)
            DisposeAUGraph(graph)
        }
        graph = nil
        outputUnit = nil
    }

    private func check(_ result: OSStatus, _ operation: String) throws {
        guard result == noErr else { throw BridgeError(status: 503, message: "Could not \(operation): \(result)") }
    }

    private func set<T>(_ unit: AudioUnit, _ property: AudioUnitPropertyID, _ scope: AudioUnitScope,
                        _ element: AudioUnitElement, _ value: inout T, _ operation: String = "configure virtual audio output") throws {
        let result = withUnsafeBytes(of: &value) {
            AudioUnitSetProperty(unit, property, scope, element, $0.baseAddress!, UInt32($0.count))
        }
        try check(result, operation)
    }

    deinit { stop() }

    static func availableDevices() throws -> [VirtualAudioDevice] {
        var address = AudioObjectPropertyAddress(mSelector: kAudioHardwarePropertyDevices,
                                                mScope: kAudioObjectPropertyScopeGlobal,
                                                mElement: kAudioObjectPropertyElementMain)
        var size: UInt32 = 0
        guard AudioObjectGetPropertyDataSize(AudioObjectID(kAudioObjectSystemObject), &address, 0, nil, &size) == noErr else {
            throw BridgeError(status: 503, message: "Could not enumerate audio devices")
        }
        var ids = [AudioDeviceID](repeating: 0, count: Int(size) / MemoryLayout<AudioDeviceID>.size)
        let result = ids.withUnsafeMutableBytes {
            AudioObjectGetPropertyData(AudioObjectID(kAudioObjectSystemObject), &address, 0, nil, &size, $0.baseAddress!)
        }
        guard result == noErr else { throw BridgeError(status: 503, message: "Could not read audio devices: \(result)") }
        return ids.compactMap { id in
            guard (uintProperty(id, kAudioDevicePropertyIsHidden) ?? 0) == 0 else { return nil }
            return inspectDevice(id)
        }.sorted { $0.name.localizedStandardCompare($1.name) == .orderedAscending }
    }

    static func resolveDevice(uid: String) -> VirtualAudioDevice? {
        guard let id = translateUIDToDevice(uid) else { return nil }
        return inspectDevice(id)
    }

    static func resolvePrimaryDeviceID() -> AudioDeviceID? {
        translateUIDToDevice(primaryDeviceUID)
    }

    private static func inspectDevice(_ id: AudioDeviceID) -> VirtualAudioDevice? {
        guard uintProperty(id, kAudioDevicePropertyTransportType) == kAudioDeviceTransportTypeVirtual,
              uintProperty(id, kAudioDevicePropertyDeviceIsAlive) == 1,
              let uid = stringProperty(id, kAudioDevicePropertyDeviceUID),
              let name = stringProperty(id, kAudioObjectPropertyName) else { return nil }
        let inputs = channels(id, scope: kAudioDevicePropertyScopeInput)
        guard inputs > 0 else { return nil }
        if let sinkUID = builtInSinkUIDs[uid] {
            guard let sinkID = translateUIDToDevice(sinkUID),
                  uintProperty(sinkID, kAudioDevicePropertyDeviceIsAlive) == 1 else { return nil }
            let sinkOutputs = channels(sinkID, scope: kAudioDevicePropertyScopeOutput)
            guard sinkOutputs > 0 else { return nil }
            return VirtualAudioDevice(
                deviceID: id,
                outputDeviceID: sinkID,
                id: uid,
                name: name,
                inputChannels: inputs,
                outputChannels: sinkOutputs
            )
        }
        let outputs = channels(id, scope: kAudioDevicePropertyScopeOutput)
        guard outputs > 0 else { return nil }
        return VirtualAudioDevice(
            deviceID: id,
            outputDeviceID: id,
            id: uid,
            name: name,
            inputChannels: inputs,
            outputChannels: outputs
        )
    }

    static func translateUIDToDevice(_ uid: String) -> AudioDeviceID? {
        var address = AudioObjectPropertyAddress(
            mSelector: kAudioHardwarePropertyTranslateUIDToDevice,
            mScope: kAudioObjectPropertyScopeGlobal,
            mElement: kAudioObjectPropertyElementMain
        )
        var cfUID: CFString = uid as CFString
        var deviceID = AudioDeviceID(kAudioObjectUnknown)
        var size = UInt32(MemoryLayout<AudioDeviceID>.size)
        let status = withUnsafePointer(to: &cfUID) { qualifierPtr in
            AudioObjectGetPropertyData(
                AudioObjectID(kAudioObjectSystemObject),
                &address,
                UInt32(MemoryLayout<CFString>.size),
                qualifierPtr,
                &size,
                &deviceID
            )
        }
        guard status == noErr, deviceID != AudioDeviceID(kAudioObjectUnknown) else {
            return nil
        }
        return deviceID
    }

    static func uintProperty(_ device: AudioDeviceID, _ selector: AudioObjectPropertySelector) -> UInt32? {
        var address = AudioObjectPropertyAddress(mSelector: selector, mScope: kAudioObjectPropertyScopeGlobal,
                                                mElement: kAudioObjectPropertyElementMain)
        var value: UInt32 = 0
        var size = UInt32(MemoryLayout<UInt32>.size)
        guard AudioObjectGetPropertyData(device, &address, 0, nil, &size, &value) == noErr else { return nil }
        return value
    }

    private static func stringProperty(_ device: AudioDeviceID, _ selector: AudioObjectPropertySelector) -> String? {
        var address = AudioObjectPropertyAddress(mSelector: selector, mScope: kAudioObjectPropertyScopeGlobal,
                                                mElement: kAudioObjectPropertyElementMain)
        var value: Unmanaged<CFString>?
        var size = UInt32(MemoryLayout<Unmanaged<CFString>?>.size)
        guard AudioObjectGetPropertyData(device, &address, 0, nil, &size, &value) == noErr else { return nil }
        return value?.takeRetainedValue() as String?
    }

    private static func channels(_ device: AudioDeviceID, scope: AudioObjectPropertyScope) -> Int {
        var address = AudioObjectPropertyAddress(mSelector: kAudioDevicePropertyStreamConfiguration,
                                                mScope: scope, mElement: kAudioObjectPropertyElementMain)
        var size: UInt32 = 0
        guard AudioObjectGetPropertyDataSize(device, &address, 0, nil, &size) == noErr, size > 0 else { return 0 }
        let memory = UnsafeMutableRawPointer.allocate(byteCount: Int(size), alignment: MemoryLayout<AudioBufferList>.alignment)
        defer { memory.deallocate() }
        guard AudioObjectGetPropertyData(device, &address, 0, nil, &size, memory) == noErr else { return 0 }
        return UnsafeMutableAudioBufferListPointer(memory.assumingMemoryBound(to: AudioBufferList.self))
            .reduce(0) { $0 + Int($1.mNumberChannels) }
    }
}
