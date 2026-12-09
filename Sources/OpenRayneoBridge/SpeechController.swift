// Copyright 2026 Tobi1chi
// SPDX-License-Identifier: Apache-2.0

import AVFoundation
import Darwin
import Foundation
import Speech

/// Optional runtime dependency: the normal display bridge works without libopus.
final class OpusDecoder {
    private typealias Create = @convention(c) (Int32, Int32, UnsafeMutablePointer<Int32>?) -> OpaquePointer?
    private typealias Decode = @convention(c) (OpaquePointer?, UnsafePointer<UInt8>?, Int32, UnsafeMutablePointer<Int16>?, Int32, Int32) -> Int32
    private typealias Destroy = @convention(c) (OpaquePointer?) -> Void
    private typealias PacketChannels = @convention(c) (UnsafePointer<UInt8>?) -> Int32
    private let library: UnsafeMutableRawPointer
    private let decoder: OpaquePointer
    private let decodePacket: Decode
    private let destroy: Destroy
    private let packetChannels: PacketChannels
    private let maxFrames: Int
    let format: AVAudioFormat

    init(sampleRate: Int = 16_000, channels: Int = 1) throws {
        format = AVAudioFormat(commonFormat: .pcmFormatFloat32, sampleRate: Double(sampleRate), channels: AVAudioChannelCount(channels), interleaved: false)!
        maxFrames = sampleRate * 120 / 1000
        let paths = [ProcessInfo.processInfo.environment["OPENRAYNEO_OPUS_LIBRARY"],
                     Bundle.main.privateFrameworksPath.map { $0 + "/libopus.dylib" },
                     "/opt/homebrew/opt/opus/lib/libopus.dylib", "/usr/local/opt/opus/lib/libopus.dylib"].compactMap { $0 }
        var loadedLibrary: UnsafeMutableRawPointer?
        for path in paths {
            if let handle = dlopen(path, RTLD_NOW | RTLD_LOCAL) { loadedLibrary = handle; break }
        }
        guard let library = loadedLibrary else {
            throw BridgeError(status: 503, message: "Glasses audio requires libopus: brew install opus, or set OPENRAYNEO_OPUS_LIBRARY")
        }
        guard let createSymbol = dlsym(library, "opus_decoder_create"),
              let decodeSymbol = dlsym(library, "opus_decode"),
              let destroySymbol = dlsym(library, "opus_decoder_destroy"),
              let channelSymbol = dlsym(library, "opus_packet_get_nb_channels") else {
            dlclose(library)
            throw BridgeError(status: 503, message: "libopus is missing decoder functions")
        }
        let create = unsafeBitCast(createSymbol, to: Create.self)
        var error: Int32 = 0
        guard let decoder = create(Int32(sampleRate), Int32(channels), &error), error == 0 else {
            dlclose(library)
            throw BridgeError(status: 503, message: "Could not initialize the Opus decoder: \(error)")
        }
        self.library = library
        self.decoder = decoder
        decodePacket = unsafeBitCast(decodeSymbol, to: Decode.self)
        destroy = unsafeBitCast(destroySymbol, to: Destroy.self)
        packetChannels = unsafeBitCast(channelSymbol, to: PacketChannels.self)
    }

    deinit { destroy(decoder); dlclose(library) }

    func encodedChannels(_ data: Data) -> Int {
        data.withUnsafeBytes { Int(packetChannels($0.bindMemory(to: UInt8.self).baseAddress)) }
    }

    func decode(_ data: Data) throws -> AVAudioPCMBuffer {
        // Opus can carry up to 120 ms. A mono decoder downmixes stereo packets.
        let channels = Int(format.channelCount)
        var samples = [Int16](repeating: 0, count: maxFrames * channels)
        let count = data.withUnsafeBytes { bytes in
            decodePacket(decoder, bytes.bindMemory(to: UInt8.self).baseAddress, Int32(data.count), &samples, Int32(maxFrames), 0)
        }
        guard count > 0 else { throw BridgeError(status: 503, message: "Opus decode failed: \(count)") }
        let buffer = AVAudioPCMBuffer(pcmFormat: format, frameCapacity: AVAudioFrameCount(count))!
        buffer.frameLength = AVAudioFrameCount(count)
        for frame in 0..<Int(count) {
            for channel in 0..<channels {
                buffer.floatChannelData![channel][frame] = Float(samples[frame * channels + channel]) / 32768
            }
        }
        return buffer
    }
}

/// Receives LifeLog rounds, feeds live ASR, and optionally preserves local audio.
final class LifeLogAudioProbe {
    private let queue = DispatchQueue(label: "openrayneo.lifelog-audio-probe")
    private let pendingLock = NSLock()
    private var pending = 0
    private var decoder: OpusDecoder
    private let assistantFeed: AssistantAudioFeed?
    private var assistantRound: String?
    private var wireTaskID: String?
    private let captureStore: LifeLogCaptureStore?
    private var captureError: String?
    private var ignoredTaskPackets = 0
    private var fallbackTaskPackets = 0
    private var unownedPackets = 0
    private var formatWarnings = 0
    private var roundStartedAt = Date.distantPast
    private var receivedMessages = 0
    private var assistantPCM = Data()
    private let recording: WAVRecording?
    private var recordingError: String?
    private var packets = 0
    private var decodedSeconds = 0.0
    private var channelCounts: [String: Int] = [:]
    private var errors = 0
    private var levels: [Float] = [0]

    init(record: Bool = false, assistantFeed: AssistantAudioFeed? = nil, captureStore: LifeLogCaptureStore? = nil) throws {
        self.assistantFeed = assistantFeed
        self.captureStore = captureStore
        let rate = assistantFeed == nil ? 48_000 : 16_000
        decoder = try OpusDecoder(sampleRate: rate, channels: 1)
        recording = record ? try WAVRecording(sampleRate: rate, channels: 1) : nil
    }

    func beginAssistantRound(_ id: String, wireTaskID: String? = nil, boundary: String = "capture_start") {
        let started = Date()
        queue.async {
            self.endAssistantRoundOnQueue(reason: "superseded")
            do {
                self.decoder = try OpusDecoder(sampleRate: self.assistantFeed == nil ? 48_000 : 16_000, channels: 1)
            } catch { self.captureError = error.localizedDescription; self.assistantFeed?.append("gap", round: id); return }
            self.assistantRound = id
            self.wireTaskID = wireTaskID ?? id
            self.roundStartedAt = started
            do { try self.captureStore?.beginRound(taskID: wireTaskID ?? id) }
            catch { self.captureError = error.localizedDescription }
            self.assistantFeed?.append("begin", round: id, metadata: ["sourceTaskID": wireTaskID ?? id, "boundary": boundary])
        }
    }

    func endAssistantRound(reason: String = "glasses_exit") { queue.async { self.endAssistantRoundOnQueue(reason: reason) } }

    private func endAssistantRoundOnQueue(reason: String) {
        guard let round = assistantRound else { return }
        if !assistantPCM.isEmpty { assistantFeed?.append("pcm", round: round, pcm: assistantPCM); assistantPCM = Data() }
        assistantFeed?.append("end", round: round, metadata: ["boundary": reason]); assistantRound = nil
        wireTaskID = nil
        do { try captureStore?.endRound(reason: reason) }
        catch { captureError = error.localizedDescription }
    }

    func consume(_ message: RemoteMessage) {
        guard let audio = message.audioData, !audio.isEmpty else { return }
        pendingLock.lock()
        guard pending < 64 else {
            pendingLock.unlock(); assistantFeed?.append("gap", round: "unknown"); return
        }
        pending += 1
        pendingLock.unlock()
        queue.async {
            defer { self.pendingLock.lock(); self.pending -= 1; self.pendingLock.unlock() }
            guard let round = self.assistantRound, let wireTaskID = self.wireTaskID,
                  message.receivedAt >= self.roundStartedAt else {
                self.unownedPackets += 1; return
            }
            let metadata = message.json ?? [:]
            let suppliedTask = (metadata["taskId"] as? String ?? "").trimmingCharacters(in: .whitespacesAndNewlines)
            if !suppliedTask.isEmpty, suppliedTask != wireTaskID {
                self.ignoredTaskPackets += 1; return
            }
            let fallback = suppliedTask.isEmpty
            self.receivedMessages += 1
            if fallback { self.fallbackTaskPackets += 1 }
            do { try self.captureStore?.append(message: message, taskID: wireTaskID, attribution: fallback ? "active_round_fallback" : "explicit_task") }
            catch { self.captureError = error.localizedDescription }
            let frames = LifeLogAudioPayload.frames(audio: audio, metadata: metadata)
            let warnings = LifeLogAudioPayload.warnings(audio: audio, metadata: metadata)
            if !warnings.isEmpty {
                self.formatWarnings += 1
                self.assistantFeed?.append("gap", round: round)
            }
            for frame in frames {
                let channels = self.decoder.encodedChannels(frame)
                self.channelCounts[String(channels), default: 0] += 1
                do {
                    let pcm = try self.decoder.decode(frame)
                    self.packets += 1
                    self.decodedSeconds += Double(pcm.frameLength) / pcm.format.sampleRate
                    if let feed = self.assistantFeed, let round = self.assistantRound {
                        for index in 0..<Int(pcm.frameLength) {
                            var value = Int16(max(-32768, min(32767, Int(pcm.floatChannelData![0][index] * 32768)))).littleEndian
                            withUnsafeBytes(of: &value) { self.assistantPCM.append(contentsOf: $0) }
                        }
                        if self.assistantPCM.count >= 6400 {
                            feed.append("pcm", round: round, pcm: self.assistantPCM); self.assistantPCM = Data()
                        }
                    }
                    self.levels = (0..<Int(pcm.format.channelCount)).map { channel in
                        var squares: Float = 0
                        for index in 0..<Int(pcm.frameLength) {
                            let value = pcm.floatChannelData![channel][index]
                            squares += value * value
                        }
                        return sqrt(squares / Float(pcm.frameLength))
                    }
                    if self.recordingError == nil {
                        do { try self.recording?.append(pcm) }
                        catch { self.recordingError = (error as? BridgeError)?.message ?? error.localizedDescription }
                    }
                } catch {
                    self.errors += 1
                    self.assistantFeed?.append("gap", round: self.assistantRound ?? "unknown")
                }
            }
        }
    }

    func finish() throws {
        try queue.sync {
            endAssistantRoundOnQueue(reason: "observation_stopped")
            try captureStore?.finish()
            try recording?.finish()
        }
    }

    var status: [String: Any] {
        queue.sync { ["decodedPackets": packets, "decodedSeconds": decodedSeconds, "audioPackets": receivedMessages,
                      "encodedChannelCounts": channelCounts, "decodeErrors": errors,
                      "audioRMS": levels, "recording": recording?.status as Any? ?? NSNull(),
                      "ignoredTaskPackets": ignoredTaskPackets, "fallbackTaskPackets": fallbackTaskPackets,
                      "unownedPackets": unownedPackets, "formatWarnings": formatWarnings,
                      "preservingAudio": captureStore != nil, "captureError": captureError as Any? ?? NSNull(),
                      "error": (captureError ?? recordingError) as Any? ?? NSNull(),
                      "recordingError": recordingError as Any? ?? NSNull()] }
    }
}

/// Owns one glasses audio session for recognition, recording, or microphone output.
final class SpeechController {
    let displayQueue = DispatchQueue(label: "openrayneo.audio-display-control")
    let speechWireQueue = DispatchQueue(label: "openrayneo.speech-wire", qos: .userInitiated, attributes: .concurrent)
    var stopCompletion: DispatchGroup?
    var activeStopOperation: SpeechStopOperation?
    var pendingStartOperation: PendingSpeechStart?
    var stoppingDisplay = false
    var stopWasAssistant = false
    var stopWasShared = false
    var sessionID: UUID?
    var demandOwned = false
    var ownershipRev: UInt64 = 0
    var activeClientOperationID: String?
    var activeStopOwnerKind: StopOwnerKind?
    var demandMonitor: VirtualMicDemandMonitor!
    private var displayUpdatePending = false
    private var desiredDisplayText = ""
    let transport: RFCOMMTransport
    let displays: DisplayController
    let arbitrator: SessionArbitrator
    let queue = DispatchQueue(label: "openrayneo.speech")
    private let pendingLock = NSLock()
    private var pendingPackets = 0
    private var overflowPackets = 0
    var running = false
    var remotePaused = false
    var transportSuspended = false
    private var audioAcceptedAfter = Date.distantPast
    private var remoteControlReason: Int?
    var sid: String?
    var decoder: OpusDecoder?
    var stereoDecoder: OpusDecoder?
    var recording: WAVRecording?
    var virtualMicrophones: [VirtualMicrophone] = []
    var recognitionEnabled = false
    private var encodedChannelCounts: [String: Int] = [:]
    private var lastAudioSequence: Int?
    private var missingAudioPackets = 0
    private var recognizer: SFSpeechRecognizer?
    private var request: SFSpeechAudioBufferRecognitionRequest?
    private var task: SFSpeechRecognitionTask?
    private var taskID = UUID()
    private var timer: DispatchSourceTimer?
    var deadline = Date.distantPast
    private var taskStarted = Date.distantPast
    var lastAudioAt = Date.distantPast
    private var lastDisplayAt = Date.distantPast
    private var audioPackets = 0
    private var decodedSeconds = 0.0
    private var decodeErrors = 0
    private var consecutiveDecodeErrors = 0
    private var level: Float = 0
    private var transcript = ""
    private var displayedText = ""
    var error: String?
    var locale = "zh-CN"
    var assistantFeed: AssistantAudioFeed?
    var assistantRoundID: String?
    var assistantCapturing = false
    var assistantChannel = 0
    var assistantStereo = false
    var assistantSampleRate = 16000
    private var assistantPCM = Data()
    var assistantStopping = false
    private var assistantSequences: [Int] = []
    /// Developer opt-in: keep the latest complete realtime capture exactly as handed to ASR/speaker analysis.
    private let realtimeRecent = NativeDiagnosticRecording(directory: FileManager.default.urls(for: .applicationSupportDirectory, in: .userDomainMask)[0]
        .appendingPathComponent("OpenRayneo/RealtimeDiagnostics", isDirectory: true), namePrefix: "realtime-recent")
    private var realtimeRecentID: String?
    // Pause/reconnect resets packet sequencing, so the dropped span must be recorded explicitly.
    private var realtimeRecentInterrupted = false

    init(transport: RFCOMMTransport, displays: DisplayController, arbitrator: SessionArbitrator = SessionArbitrator()) {
        self.transport = transport
        self.displays = displays
        self.arbitrator = arbitrator
        displays.setSpeechStateHandler { [weak self] business, sid, phase, reason, eventTicks in
            self?.queue.async { [weak self] in self?.remoteSessionChanged(business: business, sid: sid, phase: phase, reason: reason, eventTicks: eventTicks) }
        }
        displays.setSpeechSettingsHandler { [weak self] sid, settings in
            self?.queue.async { [weak self] in
                guard let self, self.running, !self.stoppingDisplay, self.sid == sid,
                      let language = settings["source_language"] as? String, language != self.locale else { return }
                do { try self.changeHostLanguage(language, reason: "settings_readback") }
                catch { self.error = error.localizedDescription; self.stop() }
            }
        }
        displays.setSpeechRecoveryHandler { [weak self] sid, completion in
            guard let self else { completion(false); return }
            self.queue.async { [weak self] in
                guard let self, self.running, !self.stoppingDisplay, self.sid == sid, self.transportSuspended else {
                    completion(false); return
                }
                do {
                    try self.prepareAudioAfterReconnect()
                    completion(true)
                } catch {
                    self.error = error.localizedDescription
                    completion(false)
                }
            }
        }
        setupVirtualMicDemandMonitor()
    }

    private func prepareAudioAfterReconnect() throws {
        if decoder != nil { decoder = try OpusDecoder() }
        if stereoDecoder != nil {
            stereoDecoder = try OpusDecoder(sampleRate: assistantCapturing ? assistantSampleRate : 48_000, channels: 2)
        }
        lastAudioSequence = nil
        assistantSequences = []
    }

    private func remoteSessionChanged(business: UInt8, sid: String, phase: String, reason: Int, eventTicks: UInt64) {
        guard business == 0x17 else { return }
        if !running, let pending = pendingStartOperation, pending.assignedSID == sid {
            if phase == "closed" || phase == "remoteIdle" {
                pending.recordEarlyClose(phase: phase, reason: reason, eventTicks: eventTicks)
            }
            return
        }
        guard running, self.sid == sid else { return }
        remoteControlReason = reason
        if phase == "disconnected" {
            transportSuspended = true
            remotePaused = true
            if assistantCapturing { endAssistantRound(reason: "transport_disconnected"); realtimeRecentInterrupted = true }
            taskID = UUID()
            request?.endAudio(); task?.cancel(); request = nil; task = nil
            desiredDisplayText = ""; transcript = ""; level = 0
        } else if phase == "paused", transportSuspended {
            do { try prepareAudioAfterReconnect(); transportSuspended = false }
            catch { self.error = error.localizedDescription }
        } else if phase == "paused", !remotePaused {
            remotePaused = true
            if assistantCapturing { endAssistantRound(reason: "remote_pause"); realtimeRecentInterrupted = true }
            taskID = UUID()
            request?.endAudio(); task?.cancel(); request = nil; task = nil
        } else if phase == "active", remotePaused {
            let boundary = transportSuspended ? "transport_reconnected" : "remote_resume"
            transportSuspended = false
            remotePaused = false
            audioAcceptedAfter = Date()
            lastAudioAt = Date()
            if assistantCapturing { beginAssistantRound(reason: boundary) }
            if recognitionEnabled { beginRecognition() }
        } else if phase == "closed" {
            if !virtualMicrophones.isEmpty { handleRemoteVirtualMicClosed(reason: reason, eventTicks: eventTicks) }
            stop()
        } else if phase == "remoteIdle" {
            stop()
        }
    }

    func route(method: String, path: String, body: [String: Any], rawBody: Data = Data(), hasQuery: Bool = false) throws -> (Int, [String: Any])? {
        if let handled = try routeVirtualMicAndStops(method: method, path: path, body: body, rawBody: rawBody, hasQuery: hasQuery) {
            return handled
        }
        if method == "POST", path == "/v1/prompts/settings" {
            let snap: (sid: String, sessionID: UUID?, locale: String, recognize: Bool)? = try queue.sync {
                guard running else { return nil }
                guard !stoppingDisplay, !assistantStopping, let sid else {
                    throw BridgeError(status: 409, message: "收音正在结束，请等待后再更新语言。")
                }
                if let requested = body["sid"] as? String, requested != sid {
                    throw BridgeError(status: 409, message: "实时提示会话已变化。")
                }
                return (sid, sessionID, locale, recognitionEnabled)
            }
            guard let snap else { return nil }
            let language = body["language"] as? String ?? snap.locale
            // Preflight Apple availability and execute wire I/O OFF SpeechController.queue so stop admission never stalls.
            let prepared = language != snap.locale ? try prepareRecognizer(language, recognitionEnabled: snap.recognize) : nil
            var update = body; update["sid"] = snap.sid
            let response = try displays.route(method: method, path: path, body: update, forSpeech: true)
            if language != snap.locale {
                try queue.sync {
                    guard running, !stoppingDisplay, !assistantStopping, sid == snap.sid, sessionID == snap.sessionID else { return }
                    try changeHostLanguage(language, reason: "language_change", prepared: prepared)
                }
            }
            return response
        }
        if method == "POST", ["/v1/prompts/text", "/v1/prompts/clear"].contains(path) {
            let expected: String? = try queue.sync {
                guard running, !virtualMicrophones.isEmpty || assistantCapturing else { return nil }
                guard !assistantStopping, !stoppingDisplay, let sid else {
                    throw BridgeError(status: 409, message: "Audio display is stopping")
                }
                if assistantCapturing {
                    guard body["sid"] as? String == sid else { throw BridgeError(status: 409, message: "Assistant audio session changed or sid is missing") }
                } else if let requested = body["sid"] as? String, requested != sid {
                    throw BridgeError(status: 409, message: "Microphone session changed")
                }
                return sid
            }
            if let expected { return try displays.updateSharedSpeechText(body, expectedSID: expected, clear: path.hasSuffix("/clear")) }
            return nil
        }
        if path.hasPrefix("/v1/assistant-audio/") {
            if method == "POST", path == "/v1/assistant-audio/start" {
                let channel = body["channel"] as? Int ?? 0
                guard (0...2).contains(channel) else { throw BridgeError(status: 400, message: "channel must be 0 (mix), 1, or 2") }
                let rate = body["sample_rate"] as? Int ?? 16000
                guard [16000, 48000].contains(rate) else { throw BridgeError(status: 400, message: "sample_rate must be 16000 or 48000") }
                let layout = body["pcm_layout"] as? String ?? "mono"
                guard ["mono", "stereo"].contains(layout) else { throw BridgeError(status: 400, message: "pcm_layout must be mono or stereo") }
                let stereo = layout == "stereo"
                let feed = AssistantAudioFeed(channels: stereo ? 2 : 1, sampleRate: rate)
                let response = try startManagedAudioSession(ownerKind: .assistant, locale: "zh-CN", duration: body["duration"] as? Int ?? 300,
                    recognize: false, record: false, preparedMicrophones: [], demandOwned: false,
                    clientOperationID: body["clientOperationID"] as? String, replacementToken: nil, allowPreemptCaptions: false,
                    demandRequest: nil, assistantFeed: feed, assistantChannel: channel, assistantSampleRate: rate, assistantStereo: stereo)
                if body["save_latest"] as? Bool == true {
                    queue.sync {
                        if let sid { realtimeRecent.begin(captureID: sid, sampleRate: rate, channels: stereo ? 2 : 1); realtimeRecentID = sid; realtimeRecentInterrupted = false }
                    }
                }
                return (200, response)
            }
            return try queue.sync {
                switch (method, path) {
                case ("GET", "/v1/assistant-audio/diagnostic"): return (200, realtimeRecent.status)
                case ("POST", "/v1/assistant-audio/events"):
                    guard let assistantFeed else { throw BridgeError(status: 409, message: "Start assistant audio first") }
                    var response = assistantFeed.read(after: body["after"] as? Int ?? 0)
                    response["audioStatus"] = status()
                    return (200, response)
                default: return nil
                }
            }
        }
        guard path == "/v1/asr" || path.hasPrefix("/v1/asr/") || path == "/v1/recording" || path.hasPrefix("/v1/recording/") || path == "/v1/virtual-mic" || path.hasPrefix("/v1/virtual-mic/") else { return nil }
        if method == "GET", path == "/v1/virtual-mic/devices" {
            return (200, ["devices": try VirtualMicrophone.availableDevices().map { $0.json }])
        }
        if method == "POST", path == "/v1/asr/authorize" {
            let completed = DispatchSemaphore(value: 0)
            SFSpeechRecognizer.requestAuthorization { _ in completed.signal() }
            guard completed.wait(timeout: .now() + 60) == .success else {
                throw BridgeError(status: 504, message: "Speech authorization is still pending; complete the macOS prompt and check GET /v1/asr")
            }
            return (200, queue.sync { status() })
        }
        if method == "POST", path == "/v1/asr/start" {
            let resp = try startManagedAudioSession(ownerKind: .asrOrRecording, locale: body["locale"] as? String ?? "zh-CN",
                duration: body["duration"] as? Int ?? 120, recognize: true, record: body["record"] as? Bool ?? false,
                preparedMicrophones: [], demandOwned: false, clientOperationID: body["clientOperationID"] as? String,
                replacementToken: nil, allowPreemptCaptions: false, demandRequest: nil)
            return (200, resp)
        }
        if method == "POST", path == "/v1/recording/start" {
            let resp = try startManagedAudioSession(ownerKind: .asrOrRecording, locale: "zh-CN",
                duration: body["duration"] as? Int ?? 300, recognize: false, record: true,
                preparedMicrophones: [], demandOwned: false, clientOperationID: body["clientOperationID"] as? String,
                replacementToken: nil, allowPreemptCaptions: false, demandRequest: nil)
            return (200, resp)
        }
        return try queue.sync {
            switch (method, path) {
            case ("GET", "/v1/asr"), ("GET", "/v1/recording"):
                return (200, status())
            case ("POST", "/v1/virtual-mic/recover"):
                guard running, !virtualMicrophones.isEmpty else {
                    throw BridgeError(status: 409, message: "Start the microphone session before recovering its outputs")
                }
                stereoDecoder = try OpusDecoder(sampleRate: 48_000, channels: 2)
                consecutiveDecodeErrors = 0
                error = nil
                virtualMicrophones.forEach { $0.retryOutput() }
                return (200, status())
            default: return nil
            }
        }
    }

    func status() -> [String: Any] {
        pendingLock.lock()
        let dropped = overflowPackets
        pendingLock.unlock()
        let outputs = virtualMicrophones.map { $0.status }
        let audioState: String
        if !running { audioState = "stopped" }
        else if transportSuspended { audioState = "disconnected" }
        else if remotePaused { audioState = "paused" }
        else if outputs.contains(where: { $0["recovering"] as? Bool == true }) { audioState = "recovering" }
        else if audioPackets == 0 || error != nil || Date().timeIntervalSince(lastAudioAt) > 10 { audioState = "waiting" }
        else { audioState = "receiving" }
        return ["running": running, "audioState": audioState, "source": "glasses", "engine": assistantCapturing ? "assistant-realtime" : !virtualMicrophones.isEmpty ? "virtual-microphone" : recognitionEnabled ? "apple-on-device" : "recording-only",
                "assistantChannel": assistantChannel, "assistantSampleRate": assistantSampleRate,
                "assistantChannels": assistantStereo ? 2 : 1, "pcmLayout": assistantStereo ? "stereo" : "mono",
                "assistantRoundID": assistantRoundID as Any? ?? NSNull(), "stopping": stoppingDisplay,
                "remotePaused": remotePaused, "remoteControlReason": remoteControlReason as Any? ?? NSNull(),
                "locale": locale, "speechAuthorization": SFSpeechRecognizer.authorizationStatus().rawValue,
                "sid": sid as Any? ?? NSNull(), "audioPackets": audioPackets,
                "decodedSeconds": decodedSeconds, "decodeErrors": decodeErrors,
                "encodedChannelCounts": encodedChannelCounts, "missingAudioPackets": missingAudioPackets,
                "recording": recording?.status as Any? ?? NSNull(),
                "virtualMicrophone": outputs.first as Any? ?? NSNull(),
                "virtualMicrophones": outputs,
                "droppedAudioPackets": dropped, "audioRMS": level,
                "transcript": transcript, "displayedText": displayedText,
                "error": error as Any? ?? NSNull()]
    }

    private func prepareRecognizer(_ language: String, recognitionEnabled enabledOverride: Bool? = nil) throws -> SFSpeechRecognizer? {
        guard DisplayController.promptLanguages.contains(language) else {
            throw BridgeError(status: 400, message: "不支持的实时提示语言。")
        }
        guard enabledOverride ?? recognitionEnabled else { return nil }
        let candidate = SFSpeechRecognizer(locale: Locale(identifier: language))
        guard candidate?.isAvailable == true, candidate?.supportsOnDeviceRecognition == true else {
            throw BridgeError(status: 503, message: "On-device speech recognition is unavailable for \(language); current language is preserved")
        }
        return candidate
    }

    private func changeHostLanguage(_ language: String, reason: String, prepared: SFSpeechRecognizer? = nil) throws {
        let candidate = try prepared ?? prepareRecognizer(language)
        if assistantCapturing { endAssistantRound(reason: reason) }
        taskID = UUID()
        request?.endAudio(); task?.cancel(); request = nil; task = nil
        locale = language
        if recognitionEnabled {
            recognizer = candidate
            transcript = ""; desiredDisplayText = ""
            if !remotePaused { beginRecognition() }
        }
        if assistantCapturing, !remotePaused { beginAssistantRound(reason: reason) }
    }

    private func beginAssistantRound(reason: String) {
        guard let sid, let assistantFeed else { return }
        let id = assistantRoundID == nil && reason == "capture_start" ? sid : "\(sid):asr:\(UUID().uuidString)"
        assistantRoundID = id
        assistantFeed.append("begin", round: id, metadata: ["sourceSID": sid, "language": locale, "boundary": reason, "sampleRate": assistantSampleRate])
    }

    private func endAssistantRound(reason: String) {
        guard let id = assistantRoundID, let assistantFeed else { return }
        if !assistantPCM.isEmpty { assistantFeed.append("pcm", round: id, pcm: assistantPCM); assistantPCM = Data() }
        assistantFeed.append("end", round: id, metadata: ["sourceSID": sid ?? "", "boundary": reason])
        assistantRoundID = nil
    }

    func activateStartedSessionOnQueue(
        sid: String, sessionID: UUID, ownerKind: StopOwnerKind, locale: String, defaultPromptLanguage: String?, duration: Int,
        recognize: Bool, record: Bool, recognizer: SFSpeechRecognizer?, decoder: OpusDecoder?, stereoDecoder: OpusDecoder?,
        preparedMicrophones: [VirtualMicrophone], demandOwned: Bool, clientOperationID: String?,
        assistantFeed: AssistantAudioFeed? = nil, assistantChannel: Int = 0, assistantSampleRate: Int = 16000, assistantStereo: Bool = false
    ) throws {
        guard !running, !stoppingDisplay else { throw BridgeError(status: 409, message: "An audio session is running or its page is still closing") }
        preparedMicrophones.forEach { $0.startWithRecovery() }
        let recording: WAVRecording?
        do { recording = record ? try WAVRecording() : nil }
        catch { preparedMicrophones.forEach { $0.stop() }; throw error }
        self.recognizer = recognizer
        self.decoder = decoder
        self.stereoDecoder = stereoDecoder
        self.recording = recording
        self.virtualMicrophones = preparedMicrophones
        recognitionEnabled = recognize
        self.sid = sid
        self.sessionID = sessionID
        self.demandOwned = demandOwned
        self.ownershipRev &+= 1
        self.activeClientOperationID = clientOperationID
        self.activeStopOwnerKind = ownerKind
        self.assistantCapturing = assistantFeed != nil
        self.assistantRoundID = nil
        self.assistantChannel = assistantChannel
        self.assistantStereo = assistantStereo
        self.assistantSampleRate = assistantSampleRate
        self.assistantPCM = Data()
        self.assistantStopping = false
        self.assistantSequences = []
        self.assistantFeed = assistantFeed
        self.locale = recognize ? locale : defaultPromptLanguage ?? locale
        if assistantFeed != nil { beginAssistantRound(reason: "capture_start") }
        error = nil
        transcript = ""
        displayedText = ""
        desiredDisplayText = ""; displayUpdatePending = false; stopCompletion = nil; activeStopOperation = nil
        audioPackets = 0
        decodedSeconds = 0
        encodedChannelCounts = [:]
        lastAudioSequence = nil
        missingAudioPackets = 0
        decodeErrors = 0
        consecutiveDecodeErrors = 0
        level = 0
        pendingLock.lock()
        overflowPackets = 0
        pendingLock.unlock()
        running = true
        remotePaused = false
        transportSuspended = false
        audioAcceptedAfter = Date()
        remoteControlReason = nil
        deadline = Date().addingTimeInterval(Double(duration))
        lastAudioAt = Date()
        if recognize { beginRecognition() }
        transport.setAudioHandler { [weak self] message in self?.enqueue(message) }
        let timer = DispatchSource.makeTimerSource(queue: queue)
        timer.schedule(deadline: .now(), repeating: .milliseconds(250))
        timer.setEventHandler { [weak self] in self?.tick() }
        self.timer = timer
        timer.resume()
    }

    private func beginRecognition() {
        taskID = UUID()
        let id = taskID
        task?.cancel()
        let request = SFSpeechAudioBufferRecognitionRequest()
        request.requiresOnDeviceRecognition = true
        request.shouldReportPartialResults = true
        request.addsPunctuation = true
        self.request = request
        taskStarted = Date()
        task = recognizer?.recognitionTask(with: request) { [weak self] result, failure in
            guard let self else { return }
            self.queue.async {
                guard self.running, self.taskID == id else { return }
                if let result {
                    self.transcript = String(result.bestTranscription.formattedString.suffix(400))
                    if result.isFinal { self.beginRecognition() }
                } else if let failure {
                    self.error = "Speech recognition failed: \(failure.localizedDescription)"
                    self.stop()
                }
            }
        }
    }

    private func enqueue(_ message: RemoteMessage) {
        pendingLock.lock()
        guard pendingPackets < 64 else {
            overflowPackets += 1
            pendingLock.unlock()
            queue.async { [weak self] in
                if let self, self.assistantCapturing { self.assistantFeed?.append("gap", round: self.assistantRoundID ?? self.sid ?? "unknown") }
            }
            return
        }
        pendingPackets += 1
        pendingLock.unlock()
        queue.async { [weak self] in
            guard let self else { return }
            defer {
                self.pendingLock.lock()
                self.pendingPackets -= 1
                self.pendingLock.unlock()
            }
            self.consume(message)
        }
    }

    private func consume(_ message: RemoteMessage) {
        guard running, !remotePaused, message.receivedAt >= audioAcceptedAfter,
              message.protocolID == 0x17, message.json?["sid"] as? String == sid,
              let audio = message.audioData, !audio.isEmpty else { return }
        audioPackets += 1
        lastAudioAt = Date()
        if let sequence = (message.json?["seq"] as? NSNumber)?.intValue {
            if assistantCapturing {
                if assistantSequences.contains(sequence) { return }
                assistantSequences.append(sequence)
                if assistantSequences.count > 128 { assistantSequences.removeFirst() }
            }
            if let previous = lastAudioSequence {
                if sequence > previous + 1 {
                    missingAudioPackets += sequence - previous - 1
                    if assistantCapturing { assistantFeed?.append("gap", round: assistantRoundID ?? sid ?? "unknown") }
                }
            }
            lastAudioSequence = sequence
        }
        let mono: AVAudioPCMBuffer?
        let stereo: AVAudioPCMBuffer?
        do {
            // Opus coded mono/stereo is per packet. The negotiated stereo decoder still
            // produces two lanes for a mono-coded packet; TOC is diagnostic, not identity.
            mono = try decoder?.decode(audio)
            stereo = try stereoDecoder?.decode(audio)
            guard let buffer = mono ?? stereo else { return }
            if let channels = (stereoDecoder ?? decoder)?.encodedChannels(audio) {
                encodedChannelCounts[String(channels), default: 0] += 1
            }
            consecutiveDecodeErrors = 0
            if !virtualMicrophones.isEmpty { error = nil }
            decodedSeconds += Double(buffer.frameLength) / buffer.format.sampleRate
            let channelIndex = min(Int(buffer.format.channelCount) - 1, max(0, (virtualMicrophones.first?.channel ?? 1) - 1))
            let samples = buffer.floatChannelData![channelIndex]
            var squareSum: Float = 0
            for i in 0..<Int(buffer.frameLength) { squareSum += samples[i] * samples[i] }
            level = sqrt(squareSum / Float(buffer.frameLength))
        } catch {
            decodeErrors += 1
            if assistantCapturing { assistantFeed?.append("gap", round: assistantRoundID ?? sid ?? "unknown"); stop(); return }
            consecutiveDecodeErrors += 1
            if consecutiveDecodeErrors >= 5 {
                self.error = "Repeated Opus decoding failures"
                if virtualMicrophones.isEmpty { stop() }
            }
            return
        }
        if let stereo {
            if assistantCapturing, let roundID = assistantRoundID, let feed = assistantFeed {
                let pcm = AssistantPCMCodec.encode(stereo, channel: assistantChannel, stereo: assistantStereo)
                assistantPCM.append(pcm)
                if let id = realtimeRecentID { realtimeRecent.append(pcm, captureID: id) }
                if assistantPCM.count >= assistantSampleRate / 5 * 2 * (assistantStereo ? 2 : 1) { feed.append("pcm", round: roundID, pcm: assistantPCM); assistantPCM = Data() }
            }
            if let primaryVM = virtualMicrophones.first {
                level = primaryVM.append(stereo)
                for vm in virtualMicrophones.dropFirst() { _ = vm.append(stereo) }
            }
            do { try recording?.append(stereo) }
            catch {
                self.error = "WAV write failed: \((error as? BridgeError)?.message ?? error.localizedDescription)"
                stop()
                return
            }
        }
        if let mono { request?.append(mono) }
    }

    private func tick() {
        guard running else { return }
        virtualMicrophones.forEach { $0.maintainOutput() }
        if Date() >= deadline { stop(); return }
        if remotePaused { return }
        if virtualMicrophones.isEmpty, !assistantCapturing, Date().timeIntervalSince(lastAudioAt) > 10 {
            error = "No glasses audio received for 10 seconds"
            if assistantCapturing { assistantFeed?.append("gap", round: sid ?? "unknown") }
            stop()
            return
        }
        let text = String(transcript.suffix(96))
        if !text.isEmpty, text != displayedText, Date().timeIntervalSince(lastDisplayAt) >= 0.25 {
            desiredDisplayText = text
            scheduleDisplayUpdate()
        }
        // Apple recognition tasks are finite; renew before a long-running limit.
        if recognitionEnabled, Date().timeIntervalSince(taskStarted) > 45 { beginRecognition() }
    }

    private func scheduleDisplayUpdate() {
        guard running, !remotePaused, !stoppingDisplay, !displayUpdatePending, let expectedSID = sid else { return }
        let text = desiredDisplayText
        displayUpdatePending = true
        displayQueue.async { [weak self, displays] in
            var failure: String?
            do { _ = try displays.updateSharedSpeechText(["text": "实时语音识别", "translation": text, "final": true], expectedSID: expectedSID) }
            catch { failure = error.localizedDescription }
            self?.queue.async { [weak self] in
                guard let self, self.running, self.sid == expectedSID else { return }
                self.displayUpdatePending = false
                guard !self.remotePaused else { return }
                if let failure { self.error = failure; self.stop() }
                else { self.displayedText = text; self.lastDisplayAt = Date() }
            }
        }
    }

    func stop() {
        guard running, !stoppingDisplay else { return }
        stoppingDisplay = true
        stopWasAssistant = assistantCapturing
        stopWasShared = assistantCapturing || !virtualMicrophones.isEmpty
        let ownerKind = activeStopOwnerKind ?? (assistantCapturing ? .assistant : !virtualMicrophones.isEmpty ? .virtualMic : .asrOrRecording)
        let stopOp = SpeechStopOperation(sessionID: sessionID, ownerKind: ownerKind, sid: sid, clientOperationID: activeClientOperationID)
        stopOp.completion.enter()
        activeStopOperation = stopOp
        stopCompletion = stopOp.completion
        displays.invalidateSpeechUpdates(expectedSID: sid)
        if assistantCapturing {
            guard !assistantStopping else { return }
            assistantStopping = true
            transport.setAudioHandler(nil)
            // Handler removal waits for prior receive callbacks. This barrier runs after their queued packets.
            queue.async { [weak self] in self?.finishStop() }
            return
        }
        finishStop()
    }

    func finishStop() {
        guard running else { return }
        running = false
        if assistantCapturing, let feed = assistantFeed {
            endAssistantRound(reason: "capture_stop"); feed.finish()
        }
        if let id = realtimeRecentID {
            // Dropped packets leave a shorter but still continuous file; mark it so it is never mistaken for complete input.
            pendingLock.lock(); let dropped = overflowPackets; pendingLock.unlock()
            let failed = missingAudioPackets > 0 || decodeErrors > 0 || dropped > 0 || error != nil
            realtimeRecent.finish(captureID: id, reason: realtimeRecentInterrupted ? "capture_interrupted" : failed ? "capture_error" : "capture_stop",
                                  incomplete: failed || realtimeRecentInterrupted)
            realtimeRecentID = nil
        }
        assistantCapturing = false
        transport.setAudioHandler(nil)
        timer?.cancel()
        timer = nil
        taskID = UUID()
        request?.endAudio()
        task?.cancel()
        task = nil
        request = nil
        decoder = nil
        stereoDecoder = nil
        recognizer = nil
        virtualMicrophones.forEach { $0.stop() }
        do { try recording?.finish() }
        catch { self.error = (self.error.map { $0 + "; " } ?? "") + "WAV finalization failed: \(error.localizedDescription)" }
        let closingSID = sid, stopOp = activeStopOperation
        speechWireQueue.async { [weak self, displays] in
            var failure: String?, timeoutError: BridgeError?
            do { try displays.stopSpeechDisplay(expectedSID: closingSID) }
            catch let err as BridgeError where err.status == 504 {
                timeoutError = err
                failure = "Could not confirm sending the glasses stop command; exit the page manually"
            } catch {
                failure = "Could not confirm sending the glasses stop command; exit the page manually"
            }
            guard let self else { stopOp?.completion.leave(); return }
            self.queue.async { [weak self] in
                defer { stopOp?.completion.leave() }
                guard let self else { return }
                if let failure { self.error = (self.error.map { $0 + "; " } ?? "") + failure }
                self.stoppingDisplay = false
                stopOp?.stopTimeoutError = timeoutError
                stopOp?.frozenResponse = self.status()
                if self.activeStopOperation === stopOp { self.activeStopOperation = nil }
                self.releaseSpeechArbitratorOwnership()
            }
        }
    }

    func stoppedSnapshot(sid: String?) -> [String: Any] {
        ["running": false, "audioState": "stopped", "source": "glasses", "stopping": false,
         "sid": sid as Any? ?? NSNull(), "virtualMicrophone": NSNull(), "virtualMicrophones": [], "error": NSNull()]
    }

    func connectionReady(generation _: Int) { demandMonitor?.clearCooldownAndEvaluate() }
    func connectionLost(generation _: Int) { demandMonitor?.notifyRuntimeStateChanged() }

    func handleRemoteVirtualMicClosed(reason: Int, eventTicks: UInt64) {
        if DisplayController.isTerminalPromptCloseReason(reason) { demandMonitor?.recordDismissal(at: eventTicks, downgradeOnToAuto: true) }
    }

    func releaseSpeechArbitratorOwnership() {
        let id = sessionID
        sessionID = nil; demandOwned = false; activeClientOperationID = nil; activeStopOwnerKind = nil
        arbitrator.release { owner in
            switch owner {
            case .virtualMicStarting(let x), .virtualMicActive(let x), .asr(let x), .wavRecording(let x), .assistantAudio(let x):
                return id == nil || x == id
            default: return false
            }
        }
        demandMonitor?.notifyRuntimeStateChanged()
    }
}
